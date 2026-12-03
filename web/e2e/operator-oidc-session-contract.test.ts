import assert from 'node:assert/strict';
import test from 'node:test';
import { ApiError, api } from '../src/api.js';
import { networkProxyCopy } from '../src/operator/NetworkProxyCopy.js';
import { networkProxyError, proxyCatalogReadFailure } from '../src/operator/NetworkProxies.js';
import {
  oauthStartProxyBody,
  operatorOidcNavigation,
  operatorSessionToken,
} from '../src/operator/operatorSession.js';

test('an unauthorized proxy catalog does not show the permission denial on reauthorization', () => {
  const denied = networkProxyCopy('zh-CN').errors.denied;
  for (const status of [401, 403]) {
    const reason = new ApiError('需要先通过身份验证', status);
    const embedded = proxyCatalogReadFailure(reason, 'zh-CN', true);
    assert.equal(embedded.permissionDenied, false);
    assert.equal(embedded.message, networkProxyCopy('zh-CN').errors.catalogUnavailable);
    assert.equal(embedded.message.includes(denied), false);
    assert.equal(embedded.message.includes('没有管理网络代理的权限'), false);
    const english = proxyCatalogReadFailure(reason, 'en', true);
    assert.equal(english.message.includes('does not allow network proxy management'), false);
  }
  const managed = proxyCatalogReadFailure(new ApiError('forbidden', 403), 'zh-CN', false);
  assert.equal(managed.permissionDenied, true);
  assert.equal(managed.message, networkProxyError(new ApiError('forbidden', 403), 'zh-CN', 'read'));
  assert.equal(managed.message, denied);
});

test('existing account login omits proxy_url and keeps the saved exit', () => {
  assert.deepEqual(oauthStartProxyBody(true, true, 'socks5h://10.0.0.8:1080'), {});
  assert.deepEqual(oauthStartProxyBody(true, false, ''), {});
  assert.deepEqual(oauthStartProxyBody(false, false, 'socks5h://10.0.0.8:1080'), {});
  assert.deepEqual(oauthStartProxyBody(false, true, ' socks5h://10.0.0.8:1080 '), { proxy_url: 'socks5h://10.0.0.8:1080' });
});

test('operator identity navigation uses the session and does not require a pasted credential', () => {
  assert.equal(operatorOidcNavigation({ authenticated: false, oidc_enabled: true }), 'redirect');
  assert.equal(operatorOidcNavigation({ authenticated: true, oidc_enabled: true }), 'session');
  assert.equal(operatorOidcNavigation({ authenticated: false, oidc_enabled: true }, '?oidc=failed'), 'credential');
  assert.equal(operatorOidcNavigation({ authenticated: false, oidc_enabled: false }), 'credential');
});

test('the operator session is sent as a cookie and not as a bearer credential', async () => {
  const original = globalThis.fetch;
  let authorization: string | null = null;
  let credentials: RequestCredentials | undefined;
  globalThis.fetch = async (_input, init) => {
    authorization = new Headers(init?.headers).get('authorization');
    credentials = init?.credentials;
    return new Response('[]', { status: 200, headers: { 'content-type': 'application/json' } });
  };
  try {
    await api('/internal/v1/tenants', operatorSessionToken, { credentials: 'omit' });
    assert.equal(authorization, null);
    assert.equal(credentials, 'same-origin');
  } finally {
    globalThis.fetch = original;
  }
});
