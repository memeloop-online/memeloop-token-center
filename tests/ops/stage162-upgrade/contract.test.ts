import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import { mkdtempSync, readFileSync, statSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { writeSeedIdentity } from './seed.ts';
import { verifyHistoricalIdentity } from './read.ts';
import { sha256 } from '../image-e2e/image-contract.ts';

test('identity is exclusive mode 0600 and an existing identity is never overwritten', () => {
  const dir = mkdtempSync(join(tmpdir(), 'stage162-'));
  try {
    const path = join(dir, 'identity.json');
    const fixture = { requestId: 'same-rid', key: 'synthetic-key', archives: { request: Buffer.from('request'), response: Buffer.from('response') } };
    writeSeedIdentity(path, fixture);
    const original = readFileSync(path);
    assert.equal(statSync(path).mode & 0o777, 0o600);
    assert.throws(() => writeSeedIdentity(path, { ...fixture, key: 'different-key' }));
    assert.deepEqual(readFileSync(path), original);
  } finally { rmSync(dir, { recursive: true }); }
});

test('rollback base is actually read and wrong identity, digest or 409 cannot pass', async () => {
  const wire = { request: Buffer.from('request'), response: Buffer.from('response') };
  let mode = 'ok', calls = 0;
  const server = createServer((request, response) => {
    calls++;
    assert.equal(request.headers.authorization, 'Bearer synthetic-key');
    if (mode === '409') { response.writeHead(409).end('{}'); return; }
    if (request.url?.endsWith('/archive/request')) response.end(wire.request);
    else if (request.url?.endsWith('/archive/response')) response.end(wire.response);
    else response.end(JSON.stringify({ request_id: mode === 'wrong-rid' ? 'other' : 'same-rid', archive_complete: true }));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const address = server.address(); assert(address && typeof address !== 'string');
    const rollbackBase = `http://127.0.0.1:${address.port}`;
    const identity = { request_id: 'same-rid', key: 'synthetic-key', sha256: { request: sha256(wire.request), response: sha256(wire.response) } };
    await verifyHistoricalIdentity(rollbackBase, identity);
    assert.equal(calls, 3);
    mode = 'wrong-rid'; await assert.rejects(verifyHistoricalIdentity(rollbackBase, identity));
    mode = 'ok'; await assert.rejects(verifyHistoricalIdentity(rollbackBase, { ...identity, sha256: { ...identity.sha256, response: 'wrong' } }));
    mode = '409'; await assert.rejects(verifyHistoricalIdentity(rollbackBase, identity));
  } finally { await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve())); }
});
