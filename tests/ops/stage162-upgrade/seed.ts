/** Historical strict-live-raw seed; shares the original HTTP/SSE oracle. */
import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { runImageContract, sha256 } from '../image-e2e/image-contract.ts';

export function writeSeedIdentity(path: string, fixture: { requestId: string; key: string; archives: { request: Buffer; response: Buffer } }): void {
  writeFileSync(path, JSON.stringify({ request_id: fixture.requestId, key: fixture.key, sha256: { request: sha256(fixture.archives.request), response: sha256(fixture.archives.response) } }), { flag: 'wx', mode: 0o600 });
}

if (import.meta.main) {
  const path = process.env.E2E_IDENTITY_FILE;
  assert(path, 'E2E_IDENTITY_FILE required');
  const fixture = await runImageContract({ contract: 'strict-live-raw' });
  writeSeedIdentity(path, fixture);
}
