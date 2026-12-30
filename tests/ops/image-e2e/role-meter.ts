import assert from 'node:assert/strict';
import { spawnSync, type ChildProcess } from 'node:child_process';
import type { IncomingMessage } from 'node:http';
import type { Socket } from 'node:net';
import { buckets, placement, stores } from './root-layout.ts';

export const roles = ['gateway', 'control', 'worker', 'history'] as const;
export type Role = typeof roles[number];

// All writers must use exactly the same signed endpoint (also part of the
// backend identity). Attribute each loopback connection once, not each GET.
export function roleMeter(processes: Map<Role, ChildProcess>) {
  const owners = new WeakMap<Socket, Role>();
  const cells = () => Object.fromEntries(stores.map(store => [store, {
    reads: 0, writes: 0, put: 0, post: 0, delete: 0, copy: 0, probe: 0,
  }]));
  const counts = Object.fromEntries(roles.map(role => [role, cells()]));
  let unknown = 0, connections = 0, lookupMs = 0;
  function owner(socket: Socket) {
    const cached = owners.get(socket);
    if (cached) return cached;
    if (socket.remoteAddress !== '127.0.0.1' || !socket.remotePort) return;
    const began = performance.now();
    const result = spawnSync('ss', ['-Hntp4', 'state', 'established',
      `( dst 127.0.0.1 and dport = :19001 and sport = :${socket.remotePort} )`],
      { encoding: 'utf8', timeout: 2000, maxBuffer: 8192, env: { PATH: process.env.PATH } });
    lookupMs += performance.now() - began;
    if (result.status !== 0) return;
    const pids = [...result.stdout.matchAll(/\bpid=(\d+),/g)];
    if (pids.length !== 1) return;
    const role = roles.find(r => processes.get(r)?.pid === Number(pids[0]![1]));
    if (role) { owners.set(socket, role); connections++; }
    return role;
  }
  return {
    observe(req: IncomingMessage, bucket: string, key: string) {
      const role = owner(req.socket);
      const store = stores.find(s => buckets[s] === bucket);
      if (!role || !store) { unknown++; return false; }
      const cell = counts[role]![store]!;
      if (req.method === 'GET' || req.method === 'HEAD') cell.reads++;
      else {
        cell.writes++;
        if (req.method === 'PUT') cell.put++;
        if (req.method === 'POST') cell.post++;
        if (req.method === 'DELETE') cell.delete++;
        if (req.headers['x-amz-copy-source']) cell.copy++;
        if (placement(key) === 'canary') cell.probe++;
      }
      return true;
    },
    report() {
      const idle = roles.filter(role => !Object.values(counts[role]!).some(c => c.writes || c.reads));
      return { counts, idle, unknown, connections, lookupMs: Math.round(lookupMs) };
    },
    verify() {
      assert.equal(unknown, 0);
      for (const role of roles) {
        const byStore = counts[role]!;
        assert(byStore.historical!.writes === 0 && byStore.legacy!.writes === 0);
        if (role !== 'history') assert(byStore.active!.probe > 0 && byStore.staging!.probe > 0);
      }
    },
  };
}
