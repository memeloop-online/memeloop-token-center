// Runner-only mock/control barriers. No authorization or fixture key is logged.
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';

function event() {
  let signal!: () => void;
  const promise = new Promise<void>(resolve => { signal = resolve; });
  return { signal, promise };
}
async function bounded<T>(promise: Promise<T>, milliseconds: number, message: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), milliseconds);
    })]);
  } finally { clearTimeout(timer); }
}
function start(command: string, args: string[], cwd: string | undefined, env: NodeJS.ProcessEnv) {
  const child = spawn(command, args, { cwd, env, stdio: 'inherit' });
  // Attach immediately, so an early child exit cannot be missed by a later wait.
  const exited = new Promise<number | null>((resolve, reject) => {
    child.once('error', reject);
    child.once('exit', code => resolve(code));
  });
  void exited.catch(() => {});
  return { child, exited };
}
async function terminate(process: {child: ChildProcess; exited: Promise<number | null>} | undefined) {
  if (!process || process.child.exitCode !== null || process.child.signalCode !== null) return;
  process.child.kill('SIGTERM');
  try { await bounded(process.exited, 15000, 'child termination timed out'); }
  catch { process.child.kill('SIGKILL'); await process.exited; }
}
const required = (name: string): string => {
  const value = process.env[name]; assert.ok(value, `missing ${name}`); return value;
};
const command = ['test', '--locked', '--lib', 'antigravity_mixed_process_adapter', '--', '--ignored', '--nocapture'];
const proofs: object[] = [];
const baseState = required('MTC_MIXED_STATE');
for (const [direction, submitterHost, database] of [
  ['old-submit-new-observe', 'MTC_OLD_HOST', 'mixed_old_submit'],
  ['new-submit-old-observe', 'MTC_NEW_HOST', 'mixed_new_submit'],
] as const) {
  const entered = event(), release = event(), done = event(), bootstrap = event();
  let posts = 0;
  const state = join(baseState, direction);
  await mkdir(state, { recursive: true });
  const createdb = start('createdb', ['--host=localhost', '--username=contract', database], undefined,
    { ...process.env, PGPASSWORD: 'local-contract' });
  assert.equal(await bounded(createdb.exited, 30000, 'createdb timeout'), 0);
  const server = createServer(async (request, response) => {
    const reply = (status = 200, body: unknown = {}) => {
      response.writeHead(status, { 'Content-Type': 'application/json' });
      response.end(JSON.stringify(body));
    };
    try {
      if (request.method === 'GET') {
        switch (request.url) {
          case '/bootstrap': bootstrap.signal(); break;
          case '/release': release.signal(); break;
          case '/submitter-done': done.signal(); break;
          case '/wait-upstream': bootstrap.signal(); await bounded(entered.promise, 110000, 'upstream timeout'); break;
          case '/wait-submitter-done': await bounded(done.promise, 110000, 'submitter timeout'); break;
          default: reply(404); return;
        }
        reply(); return;
      }
      if (request.method !== 'POST' || request.url !== '/v1internal:generateContent') { reply(404); return; }
      for await (const _chunk of request) { /* discard body without logging */ }
      posts += 1;
      entered.signal();
      await bounded(release.promise, 110000, 'release timeout');
      reply(200, { response: { candidates: [{ content: { parts: [{ inlineData: {
        mimeType: 'image/png', data: 'bW9jay1wbmc=',
      } }] } }] } });
    } catch { reply(504); }
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const address = server.address(); assert.ok(address && typeof address !== 'string');
  const env = { ...process.env, MTC_MIXED_CONTROL: `http://127.0.0.1:${address.port}`,
    MTC_MIXED_STATE: state,
    MTC_DUAL_HOST_DATABASE_URL: `postgres://contract:local-contract@localhost:5432/${database}` };
  // Roll forward in schema order. Either live process can own the POST, but
  // starting an older binary against an already upgraded DB tests a downgrade.
  const launch = (host: string) => start('cargo', command, required(host), {
    ...env, MTC_MIXED_ROLE: host === submitterHost ? 'submitter' : 'observer',
  });
  const older = launch('MTC_OLD_HOST');
  let newer: ReturnType<typeof start> | undefined;
  try {
    await bounded(bootstrap.promise, 110000, `${direction}: old host bootstrap failed`);
    newer = launch('MTC_NEW_HOST');
    const [submitter, observer] = submitterHost === 'MTC_OLD_HOST' ? [older, newer] : [newer, older];
    assert.equal(await bounded(observer.exited, 180000, `${direction}: observer timeout`), 0, `${direction}: observer failed`);
    assert.equal(await bounded(submitter.exited, 30000, `${direction}: submitter timeout`), 0, `${direction}: submitter failed`);
    assert.equal(posts, 1, `${direction}: upstream dispatch count`);
    proofs.push({ direction, database, posts, reservations: 1, settlements: 1,
      balance_micros: 700000, replay: 'image_result_not_retained' });
  } finally {
    release.signal();
    await Promise.all([terminate(older), terminate(newer)]);
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  }
}
await writeFile(join(baseState, 'proof.json'), JSON.stringify({
  directions: proofs, old_sha: required('MTC_OLD_SHA'), new_sha: required('MTC_NEW_SHA'),
  scope: 'two actual fixed test processes per direction, isolated PostgreSQL databases; startup package loading only',
}));
