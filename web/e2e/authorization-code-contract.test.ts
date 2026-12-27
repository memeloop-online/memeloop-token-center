import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { ApiError } from '../src/api.js';
import { authorizationStartError, canReauthorizeAccount, isAuthorizationIdentityMismatch, isFragmentManualCodeRejection, validAuthorizationCallback, validFragmentManualCode } from '../src/operator/authorizationCode.js';
import { authorizationCodeCopy } from '../src/operator/authorizationCodeCopy.js';
import { authorizationJourneyCopy } from '../src/operator/authorizationJourneyCopy.js';
import { providerAccountStatus } from '../src/operator/providerAccountState.js';

test('account status derives expiry independently of enabled state and keeps missing expiry uncertain', () => {
  const account = { status: 'active', auth_kind: 'oauth', credential_expires_at: null } as const;
  assert.equal(providerAccountStatus(account, 1000).accountLabel, 'providers.accountEnabledUnknown');
  assert.equal(providerAccountStatus(account, 1000).tone, 'pending');
  assert.equal(providerAccountStatus({ ...account, credential_expires_at: 1000 }, 1000).accountLabel, 'providers.accessTokenExpired');
  assert.equal(providerAccountStatus({ ...account, credential_expires_at: 999 }, 1000).expired, true);
  assert.equal(providerAccountStatus({ ...account, credential_expires_at: 1001 }, 1000).accountLabel, 'providers.accountEnabled');
  assert.equal(providerAccountStatus({ ...account, status: 'disabled', credential_expires_at: 999 }, 1000).accountLabel, 'status.disabled');
  assert.equal(providerAccountStatus({ ...account, credential_expires_at: NaN }, 1000).credentialLabel, 'providers.credentialExpiryUnknown');
  assert.equal(providerAccountStatus({ ...account, auth_kind: 'api_key', credential_expires_at: 999 }, 1000).credentialLabel, 'providers.credentialExpired');
  assert.equal(providerAccountStatus({ ...account, auth_kind: 'api_key' }, 1000).accountLabel, 'providers.accountEnabled');
});

test('bilingual Kimi reauthorization distinguishes the MTC connection name from unverified provider identity', () => {
  for (const locale of ['zh-CN', 'en']) {
    const kimi = authorizationJourneyCopy(locale, 'kimi-oauth');
    assert.equal(kimi.purpose, locale === 'en' ? 'Signing in replaces the current authorization.' : '新登录会替换当前授权。');
    assert.equal(kimi.identityHelp, locale === 'en' ? 'Unavailable' : '未获取');
    assert.doesNotMatch(kimi.purpose, /Sign in to the original account|账号必须与原账号一致/);
    assert.match(authorizationJourneyCopy(locale, 'google-antigravity').identityHelp, /Google/);
    assert.equal(authorizationJourneyCopy(locale, 'fixture-plugin').identityHelp, '');
  }
});

test('generic OAuth help does not assume Google and continuation uses user-facing wording', () => {
  for (const locale of ['zh-CN', 'en']) {
    assert.doesNotMatch(authorizationCodeCopy(locale, 'fixture-plugin').help, /Google/);
    assert.match(authorizationCodeCopy(locale, 'google-antigravity').help, /Google/);
    assert.doesNotMatch(authorizationCodeCopy(locale).recoveryExpires, /已签发|恢复截止|Issued|recovery/);
    assert.doesNotMatch(authorizationCodeCopy(locale, 'fixture-plugin', true).reauthorizeHelp, /Google/);
    assert.match(authorizationCodeCopy(locale, 'google-antigravity', true).reauthorizeHelp, /Google/);
    assert.doesNotMatch(authorizationCodeCopy(locale, 'fixture-plugin', true).identityMismatch, /Google/);
    assert.match(authorizationCodeCopy(locale, 'google-antigravity', true).identityMismatch, /Google/);
    assert.match(authorizationCodeCopy(locale, 'fixture-plugin').codePasteHelp, locale === 'en' ? /code#state/ : /授权码#状态/);
    assert.doesNotMatch(authorizationCodeCopy(locale, 'fixture-plugin').codeRejected, /invalid_request|OAuth completion must be/);
  }
});

test('complete callback requires an unambiguous full URL, not a code fragment', () => {
  assert.equal(validAuthorizationCallback('http://localhost:8080/callback?code=fixture&state=fixture'), true);
  for (const value of ['fixture#state', '/callback?code=x&state=y', 'javascript:alert(1)', 'https://cb.test/?code=x', 'https://cb.test/?code=x&code=y&state=z', 'https://cb.test/?code=x&state=y&state=z']) {
    assert.equal(validAuthorizationCallback(value), false);
  }
});

test('fragment-manual paste requires exactly one non-empty bounded code#state pair', () => {
  assert.equal(validFragmentManualCode('fixture-code#fixture-state'), true);
  for (const value of ['', 'no-separator', '#state-only', 'code-only#', 'code#state#extra', `code#${'s'.repeat(8193)}`, `${'c'.repeat(8193)}#state`]) {
    assert.equal(validFragmentManualCode(value), false);
  }
  assert.equal(validFragmentManualCode(`  code#state  `), true, 'surrounding paste whitespace is tolerated');
});

test('generic reauthorization needs both authoritative capability and the supported account provider', () => {
  const adapter = { api_version: 'oauth-adapter-v1', flow_kind: 'authorization_code_pkce', login_url: '', poll_url: '', refresh_url: '' } as const;
  const provider = { id: 'google-antigravity', oauth_adapter: adapter };
  assert.equal(canReauthorizeAccount({ driver: provider.id, can_reauthorize: true }, provider), true);
  assert.equal(canReauthorizeAccount({ driver: provider.id, can_reauthorize: false }, provider), false);
  assert.equal(canReauthorizeAccount({ driver: 'other-plugin', can_reauthorize: true }, { ...provider, id: 'other-plugin' }), true, 'the server gates generic PKCE reauthorization through can_reauthorize');
  assert.equal(canReauthorizeAccount({ driver: 'other-plugin', can_reauthorize: true }, provider), false);
  assert.equal(canReauthorizeAccount({ driver: provider.id, can_reauthorize: true }), false);
  assert.equal(canReauthorizeAccount({ driver: 'native', can_reauthorize: true }, { id: 'native', oauth_adapter: { ...adapter, flow_kind: 'openai_device' } }), true);
});

test('missing deployment client and authority errors get actionable safe copy', () => {
  assert.equal(authorizationStartError(new ApiError('default OAuth client configuration is not provisioned for this provider', 409)), 'admin');
  assert.equal(authorizationStartError(new ApiError('Forbidden', 403)), 'forbidden');
  assert.equal(authorizationStartError(new Error('sensitive-callback-and-token')), 'failed');
  assert.equal(isAuthorizationIdentityMismatch(new ApiError('safe', 409, 'oauth_identity_mismatch')), true);
  assert.equal(isAuthorizationIdentityMismatch(new ApiError('no issued result yet', 409)), false);
  assert.equal(isAuthorizationIdentityMismatch(new ApiError('safe', 502, 'oauth_identity_mismatch')), false);
  assert.equal(isFragmentManualCodeRejection(new ApiError('invalid request: OAuth completion must be code#state', 400, 'invalid_request')), true);
  for (const reason of [
    new ApiError('invalid request: OAuth completion must be code#state: secret-code-state', 400, 'invalid_request'),
    new ApiError('invalid request: OAuth completion must be code#state', 409, 'invalid_request'),
    new ApiError('invalid request: OAuth completion must be code#state', 400, 'conflict'),
    new ApiError('sensitive-code-state', 400, 'invalid_request'),
    new Error('invalid request: OAuth completion must be code#state'),
  ]) {
    assert.equal(isFragmentManualCodeRejection(reason), false);
  }
});

test('host flow is catalog selected and has no replay, storage, or raw error display', () => {
  const component = readFileSync(new URL('../src/operator/AuthorizationCodeConnection.tsx', import.meta.url), 'utf8');
  const management = readFileSync(new URL('../src/operator/pages/ManagementPages.tsx', import.meta.url), 'utf8');
  assert.match(management, /flow_kind === 'authorization_code_pkce' \? <AuthorizationCodeConnection/);
  assert.match(component, /callback_url: callbackUrl/);
  assert.match(component, /consumed\.current = true/);
  assert.match(component, /setCallback\(''\)/);
  assert.match(component, /widgets=\{fluentFormWidgets\}/);
  assert.doesNotMatch(component, /<input\b|<select\b/);
  assert.match(component, /saved\.current = true/);
  assert.match(component, /try \{ await onChanged\(result\); \}/);
  assert.match(component, /await onChanged\(savedAccount\.current\)/);
  assert.match(component, /copy\.savedButReadFailed/);
  assert.match(component, /setRecoveryDeadline\(result\.recovery_expires_at\)/);
  assert.match(component, /proxy_network_scope: 'private'/);
  assert.match(component, /const callbackUrl = continueIssued \? '' : callback\.trim\(\)/);
  assert.match(component, /Date\.now\(\) >= recoveryDeadline/);
  assert.doesNotMatch(component, /proxy_network_scope: 'public'/);
  assert.doesNotMatch(component, /localStorage|sessionStorage|console\.|apiRead|setInterval|setTimeout|reason\.message/);
  assert.doesNotMatch(component, /google-antigravity|provider-adapter/);
});
