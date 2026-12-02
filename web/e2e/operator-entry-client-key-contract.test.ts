import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { clientCredentialPortalUrl, isOrdinaryClientCredential } from '../src/operator/clientCredentialGuidance.js';

const scope = readFileSync(new URL('../src/operator/hooks/useOperatorScope.ts', import.meta.url), 'utf8');
const access = readFileSync(new URL('../src/operator/OperatorAccessSettings.tsx', import.meta.url), 'utf8');
const operator = readFileSync(new URL('../src/operator/Operator.tsx', import.meta.url), 'utf8');
const i18n = readFileSync(new URL('../src/i18n.tsx', import.meta.url), 'utf8');

const keyId = 'a1b2c3d4e5f60718293a4b5c6d7e8f90';
const material = 'Aa0-_'.repeat(9);

test('only the issued client-key shape is redirected to the portal guidance', () => {
  assert.equal(isOrdinaryClientCredential(`mtc_${keyId}_${material}`), true);
  assert.equal(isOrdinaryClientCredential(`  mtc_${keyId}_${material}  `), true);
  assert.equal(isOrdinaryClientCredential(`mtc_${keyId.toUpperCase()}_${material}`), true);
  assert.equal(isOrdinaryClientCredential(`mts_${keyId}_${material}`), false);
  assert.equal(isOrdinaryClientCredential('isolated-custom-bootstrap-token-at-least-32-bytes'), false);
  assert.equal(isOrdinaryClientCredential(`mtc_${keyId}_short`), false);
  assert.equal(isOrdinaryClientCredential('mtc_not-a-client-key'), false);
  assert.equal(isOrdinaryClientCredential(''), false);
});

test('every candidate attempts tenant discovery and success still remembers the credential', () => {
  const requestAt = scope.indexOf("loadAllControlPages<TenantView>('/internal/v1/tenants'");
  const rememberAt = scope.indexOf("rememberCredential('operator', candidate)");
  const guidanceAt = scope.indexOf("t('operator.clientKeyRejected')");
  assert.ok(requestAt > -1 && rememberAt > -1 && guidanceAt > -1);
  assert.ok(requestAt < guidanceAt, 'guidance may only follow the server response');
  assert.ok(requestAt < rememberAt, 'a successful discovery still remembers the credential');
  assert.equal(scope.indexOf('isOrdinaryClientCredential(candidate)') > requestAt, true);
});

test('only a server 401 against the client-key shape shows the portal guidance', () => {
  const catchAt = scope.indexOf('} catch (reason)');
  const guidanceAt = scope.indexOf("t('operator.clientKeyRejected')");
  assert.ok(catchAt > -1 && guidanceAt > catchAt);
  assert.match(scope, /reason instanceof ApiError && reason\.status === 401/);
  assert.match(scope, /isOrdinaryClientCredential\(candidate\)\s*\?\s*t\('operator\.clientKeyRejected'\)/);
  assert.match(scope, /messageOf\(reason, t\('common\.connectionFailed'\)\)/);
});

test('a rejected credential is never stored and never shown as signed in', () => {
  assert.match(scope, /return \{ credential: '', validated: false, remembered: false, credentialInput: state\.credentialInput, tenant: '', tenants: \[\], status: \{ kind: 'failed', message: action\.message \} \};/);
  assert.match(scope, /dispatch\(\{ type: 'authentication-failed', message, outcome: 'reject' \}\)/);
});

test('a 403 is a definitive denial, never an outage and never an active session', () => {
  assert.match(scope, /reason instanceof ApiError && reason\.status === 403/);
  // A validated identity is deactivated: validated flips false so pages and
  // streams lose authorization, while the saved credential is kept.
  assert.match(scope, /if \(action\.outcome === 'denied'\) return \{ \.\.\.state, validated: false, loginCycle: undefined, status: \{ kind: 'failed', message: action\.message \} \};/);
  assert.match(scope, /reason\.status === 403\) \{\s*clearOperatorLoginCycle\(\);\s*dispatch\(\{ type: 'authentication-failed', message: messageOf\(reason, t\('common\.connectionFailed'\)\), outcome: 'denied' \}\);\s*return;\s*\}/);
  // An unproven candidate is dropped with its saved value, never promoted.
  assert.match(scope, /if \(before\.validated\) \{\s*clearOperatorLoginCycle\(\);\s*dispatch\(\{ type: 'authentication-failed', message, outcome: 'denied' \}\);\s*return;\s*\}\s*if \(before\.remembered && before\.credential === candidate && ownsRememberedIdentity\(before\)\) clearRememberedCredential\('operator'\);\s*dispatch\(\{ type: 'authentication-failed', message, outcome: 'reject' \}\)/);
  assert.doesNotMatch(scope, /preserve:/);
});

test('a failed replacement candidate proves nothing about the validated session', () => {
  assert.match(scope, /const replacement = before\.validated && Boolean\(before\.credential\) && candidate !== before\.credential;/);
  assert.match(scope, /if \(replacement\) \{\s*dispatch\(\{ type: 'authentication-failed', message, outcome: 'session-kept' \}\);\s*return;\s*\}/);
  assert.match(scope, /if \(action\.outcome === 'session-kept'\) return \{ \.\.\.state, status: \{ kind: 'failed', message: action\.message \} \};/);
});

test('tenant selection never masquerades as recovery; only a successful read recovers', () => {
  const selectAt = scope.indexOf("case 'select-tenant':");
  const clearAt = scope.indexOf("case 'clear':");
  assert.ok(selectAt > -1 && clearAt > selectAt);
  const selectCase = scope.slice(selectAt, clearAt);
  assert.match(selectCase, /return \{ \.\.\.state, tenant: action\.tenant \};/);
  assert.doesNotMatch(selectCase, /kind: 'ready'/);
  assert.match(scope, /return \{ \.\.\.state, tenants: action\.tenants, tenant: action\.tenant, status: \{ kind: 'ready' \} \};/);
});

test('rejections, explicit clear and switching to browser authentication remove the remembered credential', () => {
  const clearSites = [...scope.matchAll(/clearRememberedCredential\('operator'\)/g)].map((match) => match.index ?? 0);
  assert.equal(clearSites.length, 5, 'authenticate rejections, refresh rejection, identity-guarded explicit clear and browser-mode migration');
  assert.match(scope, /if \(settings\.unified\) \{\s*clearRememberedCredential\('operator'\);/);
  assert.equal([...scope.matchAll(/if \(before\.remembered && before\.credential === candidate && ownsRememberedIdentity\(before\)\) clearRememberedCredential/g)].length, 2, 'authentication rejections only clear the owned identity that was actually rejected');
  assert.match(scope, /if \(current\.credential && ownsRememberedIdentity\(current\)\) clearRememberedCredential\('operator'\)/);
  const authenticate = scope.slice(scope.indexOf('async function authenticate('), scope.indexOf('  useEffect(() => {'));
  for (const [status, endMarker] of [[401, '// A 403'], [403, '// A network failure']] as const) {
    const rejectionAt = authenticate.indexOf(`if (reason instanceof ApiError && reason.status === ${status})`);
    const endAt = authenticate.indexOf(endMarker, rejectionAt);
    assert.ok(rejectionAt >= 0 && endAt > rejectionAt);
    const branch = authenticate.slice(rejectionAt, endAt);
    assert.equal([...branch.matchAll(/clearRememberedCredential\('operator'\)/g)].length, 1, `only the ${status} branch's owned rejection clears its credential`);
    assert.match(branch, /if \(before\.remembered && before\.credential === candidate && ownsRememberedIdentity\(before\)\) clearRememberedCredential\('operator'\);/);
  }
  const refresh = scope.slice(scope.indexOf('async function refreshTenants()'));
  assert.match(refresh, /if \(reason instanceof ApiError && reason\.status === 401\) \{\s*clearRememberedCredential\('operator'\);/);
});

test('a network, 502, 503 or database outage preserves the session, page and draft', () => {
  assert.match(scope, /\{ \.\.\.state, status: \{ kind: 'unavailable', message: action\.message, candidate: action\.candidate \} \}/);
  assert.match(scope, /dispatch\(\{ type: 'authentication-unavailable', message: outageMessage\(reason\), candidate \}\)/);
  assert.match(scope, /state\.validated && \(\s*state\.status\.kind === 'ready'\s*\|\| state\.status\.kind === 'failed'\s*\|\| state\.status\.kind === 'unavailable'\s*\|\| \(state\.status\.kind === 'authenticating' && state\.status\.candidate === state\.credential\)\s*\) \? state\.credential : '';/);
  assert.match(scope, /t\('operator\.serviceUnavailable'\)/);
  assert.match(scope, /apiDiagnosticMessage\(reason, t\('common\.connectionFailed'\)/);
});

test('a failed tenant refresh is classified the same way instead of surfacing as a logout', () => {
  const refreshAt = scope.indexOf('async function refreshTenants()');
  assert.ok(refreshAt > -1);
  const refresh = scope.slice(refreshAt);
  assert.match(refresh, /\} catch \(reason\) \{/);
  assert.match(refresh, /reason instanceof ApiError && reason\.status === 401/);
  assert.match(refresh, /reason instanceof ApiError && reason\.status === 403/);
  assert.match(refresh, /dispatch\(\{ type: 'authentication-unavailable', message: outageMessage\(reason\), candidate: credential \}\)/);
});

test('retry re-attempts the preserved candidate without new side effects', () => {
  assert.match(scope, /if \(current\.status\.kind !== 'unavailable'\) return;/);
  assert.match(scope, /void authenticate\(current\.status\.candidate\)/);
  assert.match(operator, /scope\.serviceFault && <div className="notice error" role="alert">\{scope\.serviceFault\}<Button appearance="secondary" onClick=\{scope\.retry\} disabled=\{scope\.authenticating \|\| scope\.signingOut\}>/);
  // Retrying the session's own credential keeps the mounted page and its
  // drafts; only a scope without an active credential falls back to the
  // loading page.
  assert.match(operator, /\{scope\.authenticating && !scope\.activeCredential && activeRoute !== 'system-settings'/);
});

test('the access card reuses Fluent controls and drops scoped native buttons', () => {
  assert.match(access, /<SecretInput fluent id="operator-access-credential"/);
  assert.match(access, /<Button appearance="primary" type="submit"/);
  assert.match(access, /<Button appearance="secondary" type="button" onClick=\{onClear\}>/);
  assert.match(access, /<CopyButton fluent value=\{credentialInput\}/);
  assert.doesNotMatch(access, /<button/);
});

test('portal guidance is a bare link that never carries the credential', () => {
  const portal = clientCredentialPortalUrl('https://token-operator.example.test');
  assert.equal(portal, 'https://token.example.test/portal');
  assert.equal(clientCredentialPortalUrl('https://mtc.example.test'), 'https://mtc.example.test/portal');
  assert.equal(clientCredentialPortalUrl('http://localhost:8080'), 'http://localhost:8080/portal');
  assert.equal(clientCredentialPortalUrl('https://token-operator.example.test/operator?view=requests#fragment'), portal);
  assert.doesNotMatch(portal, /[?#]/);
  assert.match(access, /<a href=\{clientCredentialPortalUrl\(window\.location\.origin\)\} target="_blank" rel="noopener noreferrer">/);
  assert.match(access, /t\('operator\.openPortal'\)/);
  assert.match(access, /t\('operator\.clientCredentialPortalHint'\)/);
  assert.doesNotMatch(access, /clientCredentialPortalUrl\s*\+|\$\{[^}]*credential/i);
  assert.doesNotMatch(access, /URLSearchParams|location\.(?:href|search|hash)|history\./);
});

test('rejection and portal-guidance copy exists in both locales', () => {
  assert.equal(i18n.match(/'operator\.clientKeyRejected': '/g)?.length, 2);
  assert.equal(i18n.match(/'operator\.clientCredentialPortalHint': '/g)?.length, 2);
  assert.equal(i18n.match(/'operator\.serviceUnavailable': '/g)?.length, 2);
  assert.match(i18n, /'operator\.clientKeyRejected': '[^']*mts_[^']*个人中心[^']*'/);
  assert.match(i18n, /'operator\.clientKeyRejected': '[^']*service credential[^']*portal[^']*'/);
  assert.match(i18n, /'operator\.clientCredentialPortalHint': '[^']*mtc_[^']*个人中心[^']*'/);
  assert.match(i18n, /'operator\.clientCredentialPortalHint': '[^']*mtc_[^']*portal[^']*'/);
});
