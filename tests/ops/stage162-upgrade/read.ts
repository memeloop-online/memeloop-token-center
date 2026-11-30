/** Read the same historical identity on candidate and rollback user APIs. */
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { client, evidence, object, segment, sha256 } from '../image-e2e/image-contract.ts';

export async function verifyHistoricalIdentity(base: string, identity: { request_id: string; key: string; sha256: { request: string; response: string } }): Promise<void> {
  assert(typeof identity.request_id === 'string' && identity.request_id);
  assert(typeof identity.key === 'string' && identity.key);
  const http = client(base, identity.key), path = `/self/v1/requests/${segment(identity.request_id)}`;
  const record = object((await http.request(path)).raw);
  assert.equal(record.request_id, identity.request_id);
  assert.equal(record.archive_complete, true);
  for (const side of ['request', 'response'] as const) {
    const result = await http.request(`${path}/archive/${side}`);
    assert.equal(result.status, 200);
    assert.equal(sha256(result.raw), identity.sha256[side], `archive digest mismatch: ${side}`);
  }
  evidence({ request_id: identity.request_id, original_request_and_archives: 'matched' });
}

if (import.meta.main) {
  const path = process.env.E2E_IDENTITY_FILE; assert(path, 'E2E_IDENTITY_FILE required');
  await verifyHistoricalIdentity(process.env.E2E_BASE ?? 'http://127.0.0.1:18080', object(readFileSync(path)) as { request_id: string; key: string; sha256: { request: string; response: string } });
}
