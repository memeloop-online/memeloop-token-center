// Synthetic, process-local protocol fixture. Never use this IdP outside E2E.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash, generateKeyPairSync, randomBytes, sign } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { createServer } from 'node:https';
import { join } from 'node:path';

export const fixtureSubject = 'synthetic-operator-subject';
export const fixtureGroup = 'synthetic-stable-operator-group-id';
const managementScopes = ['requests:read', 'providers:read', 'providers:write', 'plugins:read', 'plugins:write', 'schemas:read', 'keys:read', 'keys:write', 'routes:read', 'routes:write', 'prices:read', 'prices:write', 'oauth:write', 'credits:read'];
const clientId = 'synthetic-operator-client';
const clientSecret = 'synthetic-operator-client-secret';
const opaque = () => randomBytes(32).toString('base64url');
const encoded = value => Buffer.from(JSON.stringify(value)).toString('base64url');
const sha256 = value => createHash('sha256').update(value).digest('base64url');
const listen = (server, port) => new Promise((resolve, reject) => {
  server.once('error', reject); server.listen(port, '127.0.0.1', resolve);
});
const close = server => new Promise(resolve => {
  server.close(resolve); server.closeAllConnections();
});

export async function startOidcHttpsFixture({ directory, controlPort, operatorPort = 0, issuerPort = 0, readerIds = [], responseGate }) {
  // The image experiment uses only its enumerated readers, never an admin identity.
  assert.ok(readerIds.every(id => /^image-reader-[0-9]+$/.test(id)));
  const identities = readerIds.length ? readerIds : ['reader', 'tenant-admin', 'global-admin'];
  const tlsDirectory = join(directory, 'oidc-tls');
  const chromiumHome = join(tlsDirectory, 'chromium-home');
  const nss = join(chromiumHome, '.pki', 'nssdb');
  mkdirSync(nss, { recursive: true, mode: 0o700 });
  const ca = join(tlsDirectory, 'ca.pem');
  const caKey = join(tlsDirectory, 'ca.key');
  const leafKey = join(tlsDirectory, 'leaf.key');
  const leaf = join(tlsDirectory, 'leaf.pem');
  const csr = join(tlsDirectory, 'leaf.csr');
  const extensions = join(tlsDirectory, 'leaf.ext');
  const run = (command, args) => execFileSync(command, args, { stdio: ['ignore', 'ignore', 'pipe'] });
  run('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=MTC synthetic E2E CA', '-keyout', caKey, '-out', ca]);
  run('openssl', ['req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', leafKey, '-out', csr]);
  writeFileSync(extensions, 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n', { mode: 0o600 });
  run('openssl', ['x509', '-req', '-in', csr, '-CA', ca, '-CAkey', caKey, '-CAcreateserial', '-days', '1', '-extfile', extensions, '-out', leaf]);
  // A private NSS HOME scopes Chromium trust to this fixture, not the runner user.
  run('certutil', ['-N', '--empty-password', '-d', `sql:${nss}`]);
  run('certutil', ['-A', '-d', `sql:${nss}`, '-n', 'MTC synthetic E2E CA', '-t', 'C,,', '-i', ca]);
  const tls = { key: readFileSync(leafKey), cert: readFileSync(leaf) };
  const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const jwk = { ...publicKey.export({ format: 'jwk' }), kid: 'synthetic-key', use: 'sig', alg: 'RS256' };
  const codes = new Map();
  const receipts = [];
  const json = (response, status, value) => {
    response.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    response.end(JSON.stringify(value));
  };
  const idp = createServer(tls, async (request, response) => {
    try {
      const url = new URL(request.url, issuer);
      receipts.push({ path: url.pathname, method: request.method });
      if (request.method === 'GET' && url.pathname === '/.well-known/openid-configuration') {
        return json(response, 200, { issuer, authorization_endpoint: `${issuer}authorize`, token_endpoint: `${issuer}token`, jwks_uri: `${issuer}jwks`, response_types_supported: ['code'], subject_types_supported: ['public'], id_token_signing_alg_values_supported: ['RS256'], code_challenge_methods_supported: ['S256'], token_endpoint_auth_methods_supported: ['client_secret_basic'] });
      }
      if (request.method === 'GET' && url.pathname === '/jwks') return json(response, 200, { keys: [jwk] });
      if (request.method === 'GET' && url.pathname === '/authorize') {
        const p = url.searchParams;
        assert.equal(p.get('client_id'), clientId); assert.equal(p.get('redirect_uri'), callback);
        assert.equal(p.get('response_type'), 'code'); assert.equal(p.get('code_challenge_method'), 'S256');
        assert.ok(p.get('scope')?.split(' ').includes('openid'));
        assert.ok(p.get('state')); assert.ok(p.get('nonce')); assert.ok(p.get('code_challenge'));
        const code = opaque();
        const identity = request.headers.cookie?.split(';').map(value => value.trim()).find(value => value.startsWith('synthetic_identity='))?.split('=')[1] ?? 'reader';
        assert.ok(identities.includes(identity));
        codes.set(code, { identity, nonce: p.get('nonce'), challenge: p.get('code_challenge'), expires: Date.now() + 60_000 });
        const target = new URL(callback); target.searchParams.set('code', code); target.searchParams.set('state', p.get('state'));
        response.writeHead(302, { location: target.href, 'cache-control': 'no-store' }); return response.end();
      }
      if (request.method === 'POST' && url.pathname === '/token') {
        const chunks = []; let size = 0;
        for await (const chunk of request) { size += chunk.length; assert.ok(size <= 8192); chunks.push(chunk); }
        const p = new URLSearchParams(Buffer.concat(chunks).toString('utf8'));
        assert.equal(request.headers.authorization, `Basic ${Buffer.from(`${clientId}:${clientSecret}`).toString('base64')}`);
        assert.equal(p.get('grant_type'), 'authorization_code'); assert.equal(p.get('redirect_uri'), callback);
        const flow = codes.get(p.get('code')); codes.delete(p.get('code'));
        assert.ok(flow && flow.expires > Date.now()); assert.equal(sha256(p.get('code_verifier') ?? ''), flow.challenge);
        const now = Math.floor(Date.now() / 1000);
        const claims = { iss: issuer, aud: clientId, sub: flow.identity === 'reader' ? fixtureSubject : `${fixtureSubject}-${flow.identity}`, nonce: flow.nonce, iat: now, exp: now + 300, mtc_group_ids: [flow.identity === 'reader' ? fixtureGroup : `${fixtureGroup}-${flow.identity}`], mtc_role_ids: [] };
        const unsigned = `${encoded({ alg: 'RS256', kid: jwk.kid, typ: 'JWT' })}.${encoded(claims)}`;
        const idToken = `${unsigned}.${sign('RSA-SHA256', Buffer.from(unsigned), privateKey).toString('base64url')}`;
        return json(response, 200, { token_type: 'Bearer', expires_in: 300, id_token: idToken, access_token: opaque() });
      }
      json(response, 404, { error: 'not_found' });
    } catch { json(response, 400, { error: 'invalid_synthetic_oidc_request' }); }
  });
  let watchRead;
  const operator = createServer(tls, (request, response) => {
    const proxy = httpRequest({ hostname: '127.0.0.1', port: controlPort, path: request.url, method: request.method, headers: request.headers }, async upstream => {
      // Withhold only real control replies selected by an isolated cancellation test.
      // Do not expose cookies, authorization headers, query strings or bodies to the gate.
      const wait = responseGate?.(request.method, new URL(request.url, origin).pathname, upstream.statusCode);
      if (wait) {
        response.once('close', () => upstream.destroy());
        await wait;
        if (response.destroyed) return;
      }
      response.writeHead(upstream.statusCode, upstream.headers);
      // A quiet event stream must open before the browser triggers its first event.
      if (upstream.headers['content-type']?.startsWith('text/event-stream')) {
        response.flushHeaders();
        response.once('close', () => upstream.destroy());
      }
      upstream.pipe(response);
    });
    // Forward a real browser disconnect even before Control has sent headers.
    const trace = watchRead?.(request, proxy);
    response.once('close', () => {
      if (!response.writableFinished) {
        proxy.destroy();
        if (trace) trace.destroyCalled = true;
      }
    });
    proxy.on('error', () => {
      if (response.destroyed) return;
      if (!response.headersSent) response.writeHead(502);
      response.end();
    });
    request.pipe(proxy);
  });
  await listen(operator, operatorPort);
  // Host cookies ignore ports: localhost and 127.0.0.1 intentionally differ.
  const origin = `https://localhost:${operator.address().port}`;
  const callback = `${origin}/operator/auth/callback`;
  try { await listen(idp, issuerPort); } catch (error) { await close(operator); throw error; }
  const issuer = `https://127.0.0.1:${idp.address().port}/`;
  return {
    origin, issuer, chromiumHome, ca, receipts,
    // Observe just the two blocked reads. Socket references stay inside the fixture.
    watchCancellation() {
      const browser = {}, control = {}, reads = {};
      watchRead = (request, proxy) => {
        const path = new URL(request.url, origin).pathname;
        const role = request.method === 'POST' && path === '/internal/v1/requests/query' ? 'requests'
          : request.method === 'GET' && path === '/internal/v1/upstreams' ? 'upstreams' : null;
        if (!role) return;
        if (reads[role]) { reads[role].count++; return; }
        browser[role] = request.socket;
        const trace = reads[role] = { count: 1, browserHttp: request.httpVersion, destroyCalled: false, controlReused: null };
        proxy.once('socket', socket => {
          control[role] = socket;
          trace.controlReused = proxy.reusedSocket;
        });
        return trace;
      };
      return () => {
        watchRead = undefined;
        const same = sockets => sockets.requests && sockets.upstreams ? sockets.requests === sockets.upstreams : null;
        for (const [role, trace] of Object.entries(reads)) {
          trace.browserClosed = browser[role].closed;
          trace.controlClosed = control[role]?.closed ?? null;
        }
        return { reads, sameBrowserSocket: same(browser), sameControlSocket: same(control) };
      };
    },
    environment: { MTC_OPERATOR_ORIGIN: `${origin}/`, MTC_OPERATOR_OIDC_ISSUER: issuer, MTC_OPERATOR_OIDC_CLIENT_ID: clientId, MTC_OPERATOR_OIDC_CLIENT_SECRET: clientSecret, MTC_OPERATOR_OIDC_GROUP_IDS_CLAIM: 'mtc_group_ids', MTC_OPERATOR_OIDC_ROLE_IDS_CLAIM: 'mtc_role_ids', SSL_CERT_FILE: ca, NODE_EXTRA_CA_CERTS: ca },
    async close() { await Promise.all([close(operator), close(idp)]); },
  };
}

// This server-side setup credential never enters a browser context or report.
export async function seedOidcIdentity({ controlOrigin, bootstrapToken, tenant }) {
  const call = async (path, method, body) => {
    const response = await fetch(`${controlOrigin}${path}`, { method, headers: { authorization: `Bearer ${bootstrapToken}`, 'content-type': 'application/json' }, body: JSON.stringify(body) });
    assert.ok(response.ok, `synthetic identity setup ${method} ${path}: ${response.status}`);
    return response.status === 204 ? undefined : response.json();
  };
  const scopes = ['requests:read', 'providers:read', 'plugins:read', 'schemas:read', 'oauth:write', 'credits:read'];
  const principal = await call('/internal/v1/service-tokens', 'POST', { name: 'Synthetic OIDC tenant operator', tenant_external_id: tenant, scopes: ['requests:read'] });
  await call('/internal/v1/operator/identity-link', 'PUT', { subject: fixtureGroup, kind: 'group', service_principal_id: principal.service_id, tenant_external_id: tenant, scopes });
  for (const identity of ['tenant-admin', 'global-admin']) {
    const tenantScope = identity === 'tenant-admin' ? { tenant_external_id: tenant } : {};
    const anchor = await call('/internal/v1/service-tokens', 'POST', { name: `Synthetic OIDC ${identity}`, ...tenantScope, scopes: ['requests:read'] });
    await call('/internal/v1/operator/identity-link', 'PUT', { subject: `${fixtureGroup}-${identity}`, kind: 'group', service_principal_id: anchor.service_id, ...tenantScope, scopes: managementScopes });
  }
  return { subject: fixtureSubject, tenant };
}
