import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

const scope = await readFile(new URL('../src/operator/hooks/useOperatorScope.ts', import.meta.url), 'utf8');
const operator = await readFile(new URL('../src/operator/Operator.tsx', import.meta.url), 'utf8');
const storage = await readFile(new URL('../src/credentialStorage.ts', import.meta.url), 'utf8');

test('operator browser authentication has no credential candidate, bearer marker or remembered secret', () => {
  assert.doesNotMatch(scope, /mtc:authentik|Authorization|credentialInput|readRememberedCredential|rememberCredential|localStorage/);
  assert.doesNotMatch(operator, /OperatorAccessSettings|setCredentialInput|scope\.authenticate\(/);
  assert.match(storage, /RememberedCredentialKind = 'self'/);
  assert.match(scope, /clearLegacyOperatorCredential\(\)/);
});

test('operator sign-in is a same-origin user action and logout requires a confirmed server response', () => {
  assert.match(operator, /const loginHref = operatorLoginHref\(activeRoute,/);
  assert.match(operator, /href=\{loginHref\}/);
  assert.doesNotMatch(operator, /location\.(assign|replace)|history\.back/);
  assert.match(scope, /fetch\('\/operator\/auth\/logout'/);
  assert.match(scope, /method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error'/);
  assert.match(scope, /response\.status !== 204/);
});
