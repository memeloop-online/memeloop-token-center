import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn } from 'node:child_process';
import { DatabaseSync } from 'node:sqlite';
import { startOidcHttpsFixture } from './support/oidc-https-fixture.mjs';

const webRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const repositoryRoot = resolve(webRoot, '..');
const baseURL = new URL(process.env.MTC_E2E_BASE_URL ?? 'http://127.0.0.1:41739');
const listenHost = baseURL.hostname;
const listenPort = baseURL.port || '80';
let mockPort;
// Keep SQLite, its WAL and the spool on the job volume, as in the Rust suite.
const testDirectory = mkdtempSync(join(process.env.RUNNER_TEMP || tmpdir(), 'memeloop-token-center-e2e-'));
const requestSpoolPath = join(testDirectory, 'request-spool');
mkdirSync(requestSpoolPath, { mode: 0o700 });
const pluginRoot = join(testDirectory, 'plugins');
const configurablePlugin = join(pluginRoot, 'browser-configuration');
mkdirSync(configurablePlugin, { recursive: true });
writeFileSync(join(configurablePlugin, 'plugin.json'), JSON.stringify({
  id: 'browser-configuration',
  version: '1.0.0',
  wit_version: '0.2.0',
  wasm: null,
  capabilities: [],
  contributions: {
    configuration: {
      schema: {
        type: 'object',
        additionalProperties: false,
        required: ['mode'],
        properties: { mode: { type: 'string', title: 'Mode', enum: ['default', 'configured'] } },
      },
      default: { mode: 'default' },
    },
    providers: [],
  },
}));
let application;
let oidcFixture;
let stopping = false;
let stopPromise;
let comfySequence = 0;
let seedanceCreateCount = 0;
const generationBlockers = new Map();
function releaseGenerationBlocker(id) {
  const blocker = generationBlockers.get(id);
  // A release may precede dispatch if the client lost the creation response.
  generationBlockers.set(id, null);
  if (!blocker) return false;
  blocker.writeHead(400, { 'content-type': 'application/json' });
  blocker.end(JSON.stringify({ error: { message: 'deterministic worker blocker released' } }));
  return true;
}
const pendingSessionResponses = new Set();
const pendingSessionWaiters = new Set();
let sessionFixtureReleased = false;

function sendPendingSessionCount(response) {
  response.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  response.end(JSON.stringify({ pending: pendingSessionResponses.size }));
}

function releasePendingSessionWaiters() {
  for (const waiter of [...pendingSessionWaiters]) {
    if (pendingSessionResponses.size < waiter.expected) continue;
    pendingSessionWaiters.delete(waiter);
    if (!waiter.response.destroyed && !waiter.response.writableEnded) sendPendingSessionCount(waiter.response);
  }
}

function sendSessionResponse(response, fail, body) {
  response.writeHead(fail ? 429 : 200, { 'content-type': 'application/json' });
  response.end(JSON.stringify(fail ? {
    error: { type: 'rate_limit_error', message: 'mock gated session rate limit' },
  } : {
    id: `chatcmpl-browser-session-live-${randomUUID()}`,
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model: body.model,
    choices: [{ index: 0, message: { role: 'assistant', content: 'browser gated session response' }, finish_reason: 'stop' }],
    usage: { prompt_tokens: 8, completion_tokens: 4, total_tokens: 12 },
  }));
}

function releasePendingSessionResponses() {
  const pending = [...pendingSessionResponses];
  pendingSessionResponses.clear();
  sessionFixtureReleased = true;
  for (const { response, fail, body } of pending) {
    if (response.destroyed || response.writableEnded) continue;
    sendSessionResponse(response, fail, body);
  }
  return pending.length;
}

function directoryContains(root, needle) {
  try {
    return readdirSync(root).some((entry) => {
      const path = join(root, entry);
      return statSync(path).isDirectory()
        ? directoryContains(path, needle)
        : readFileSync(path).includes(needle);
    });
  } catch (error) {
    if (error?.code === 'ENOENT') return false;
    throw error;
  }
}

function databaseContains(needle) {
  return readdirSync(testDirectory)
    .filter((entry) => entry.startsWith('browser.db'))
    .some((entry) => readFileSync(join(testDirectory, entry)).includes(needle));
}

let oidcOAuthExchanges = 0;
const upstream = createServer((request, response) => {
  const chunks = [];
  request.on('data', (chunk) => chunks.push(chunk));
  request.on('end', () => {
    const requestUrl = new URL(request.url ?? '/', `http://127.0.0.1:${mockPort}`);
    if (process.env.MTC_E2E_OIDC_FIXTURE === '1' && requestUrl.pathname.startsWith('/__e2e/oidc-oauth/')) {
      response.setHeader('content-type', 'application/json');
      response.setHeader('cache-control', 'no-store');
      if (request.method === 'GET' && requestUrl.pathname === '/__e2e/oidc-oauth/count') {
        response.end(JSON.stringify({ exchanges: oidcOAuthExchanges }));
      } else if (request.method === 'GET' && requestUrl.pathname === '/__e2e/oidc-oauth/poll') {
        response.end(JSON.stringify({ accessToken: 'synthetic-managed-access-before', refreshToken: 'synthetic-managed-refresh-before', accountId: 'synthetic-managed-account' }));
      } else if (request.method === 'POST' && requestUrl.pathname === '/__e2e/oidc-oauth/refresh'
        && request.headers.authorization === 'Bearer synthetic-managed-refresh-before'
        && Buffer.concat(chunks).toString() === '{}') {
        oidcOAuthExchanges += 1;
        response.end(JSON.stringify({ accessToken: 'synthetic-managed-access-after', refreshToken: 'synthetic-managed-refresh-after', accountId: 'synthetic-managed-account' }));
      } else {
        response.statusCode = 400;
        response.end(JSON.stringify({ error: 'invalid_synthetic_oauth_request' }));
      }
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/__e2e/prices') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{}');
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/v1/models') {
      response.writeHead(200, { 'content-type': 'application/json' });
      const filler = Array.from({ length: 205 }, (_, index) => ({ id: `mock-filler-model-${String(index).padStart(3, '0')}` }));
      response.end(JSON.stringify({ data: [{ id: 'mock-provider-model' }, ...filler, { id: 'mock-provider-model-v2' }] }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/__e2e/blocker-active') {
      response.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      response.end(JSON.stringify({ active: Boolean(generationBlockers.get(requestUrl.searchParams.get('id'))) }));
      return;
    }
    if (request.method === 'POST' && requestUrl.pathname === '/__e2e/blocker-release') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ released: releaseGenerationBlocker(requestUrl.searchParams.get('id')) }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/__e2e/generation-counts') {
      response.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      response.end(JSON.stringify({ image: comfySequence, video: seedanceCreateCount }));
      return;
    }
    if (request.method === 'POST' && requestUrl.pathname === '/__e2e/session-fixture/release') {
      response.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      response.end(JSON.stringify({ released: releasePendingSessionResponses() }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/__e2e/session-fixture/pending') {
      const expected = Number(requestUrl.searchParams.get('expected'));
      if (!Number.isInteger(expected) || expected < 1 || expected > 32) {
        response.writeHead(400, { 'content-type': 'application/json' });
        response.end(JSON.stringify({ error: { message: 'expected must be an integer from 1 to 32' } }));
        return;
      }
      if (pendingSessionResponses.size >= expected) {
        sendPendingSessionCount(response);
        return;
      }
      const waiter = { expected, response };
      pendingSessionWaiters.add(waiter);
      response.once('close', () => pendingSessionWaiters.delete(waiter));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/__e2e/never-persist-state') {
      const needle = Buffer.from('never-persist');
      const database = new DatabaseSync(join(testDirectory, 'browser.db'), { readOnly: true });
      let references;
      try {
        references = database.prepare(
          'SELECT job.id, job.key_id, job.tenant_id, job.result_json, credential.tenant_id AS owner_tenant_id FROM generation_jobs job JOIN key_records credential ON credential.id = job.key_id WHERE job.result_json LIKE ? ORDER BY job.id',
        ).all('%never-persist%').map((row) => {
          const result = JSON.parse(row.result_json);
          const reference = result.provider_reference;
          delete result.provider_reference;
          return {
            job_id: row.id,
            key_id: row.key_id,
            owner_matches: row.tenant_id === row.owner_tenant_id,
            plaintext: typeof reference === 'string' && reference.startsWith('provider-reference-json:') && reference.includes('never-persist'),
            public_clean: !JSON.stringify(result).includes('never-persist'),
          };
        });
      } finally {
        database.close();
      }
      response.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      response.end(JSON.stringify({
        database: databaseContains(needle),
        archive: directoryContains(join(testDirectory, 'archive'), needle),
        references,
      }));
      return;
    }
    if (request.method === 'POST' && requestUrl.pathname === '/api/v3/contents/generations/tasks') {
      let body;
      try { body = JSON.parse(Buffer.concat(chunks).toString('utf8')); }
      catch { body = undefined; }
      if (request.headers.authorization !== 'Bearer browser-seedance-secret-not-real'
        || body?.model !== 'seedance-browser-v1'
        || body?.duration !== 5
        || body?.content?.[0]?.text !== '一只狐狸跑过草地') {
        response.writeHead(400, { 'content-type': 'application/json' });
        response.end(JSON.stringify({ error: { message: 'invalid browser Seedance request' } }));
        return;
      }
      seedanceCreateCount += 1;
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ id: 'browser-seedance-video' }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/api/v3/contents/generations/tasks/browser-seedance-video') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({
        id: 'browser-seedance-video',
        status: 'succeeded',
        duration: '5',
        content: { video_url: `http://127.0.0.1:${mockPort}/assets/browser-video.mp4?provider_secret=never-persist` },
      }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/assets/browser-video.mp4') {
      const asset = Buffer.from('browser-video-asset');
      if (request.headers.range === 'bytes=0-0') {
        response.writeHead(206, {
          'content-type': 'video/mp4',
          'content-range': `bytes 0-0/${asset.length}`,
          'content-length': '1',
        });
        response.end(asset.subarray(0, 1));
        return;
      }
      response.writeHead(200, { 'content-type': 'video/mp4', 'content-length': `${asset.length}` });
      response.end(asset);
      return;
    }
    if (request.method === 'POST' && requestUrl.pathname === '/prompt') {
      let body;
      try { body = JSON.parse(Buffer.concat(chunks).toString('utf8')); }
      catch { body = undefined; }
      const prompt = body?.prompt?.['9']?.inputs?.filename_prefix;
      if (typeof prompt !== 'string' || !prompt) {
        response.writeHead(400, { 'content-type': 'application/json' });
        response.end(JSON.stringify({ error: { message: 'invalid browser ComfyUI workflow' } }));
        return;
      }
      if (prompt.startsWith('browser-worker-blocker-')) {
        // Hold the single worker until the portal DELETE settles, not for a guessed UI latency.
        if (stopping || generationBlockers.has(prompt)) return response.writeHead(400).end();
        generationBlockers.set(prompt, response);
        response.once('close', () => generationBlockers.set(prompt, null));
        return;
      }
      comfySequence += 1;
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ prompt_id: `browser-comfy-${comfySequence}` }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname.startsWith('/history/browser-comfy-')) {
      const promptId = requestUrl.pathname.slice('/history/'.length);
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({
        [promptId]: {
          status: { status_str: 'success', completed: true },
          outputs: { '9': { images: [{ filename: 'browser-result.png', subfolder: '', type: 'output' }] } },
        },
      }));
      return;
    }
    if (request.method === 'GET' && requestUrl.pathname === '/view') {
      const asset = Buffer.from('browser-png-asset');
      if (request.headers.range === 'bytes=0-0') {
        response.writeHead(206, {
          'content-type': 'image/png',
          'content-range': `bytes 0-0/${asset.length}`,
          'content-length': '1',
        });
        response.end(asset.subarray(0, 1));
        return;
      }
      response.writeHead(200, { 'content-type': 'image/png', 'content-length': `${asset.length}` });
      response.end(asset);
      return;
    }
    if (request.method !== 'POST' || requestUrl.pathname !== '/v1/chat/completions') {
      response.writeHead(404, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ error: { message: 'mock route not found' } }));
      return;
    }
    let body;
    try {
      body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch {
      response.writeHead(400, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ error: { message: 'invalid mock request' } }));
      return;
    }
    const prompt = Array.isArray(body.messages)
      ? body.messages.map((message) => String(message?.content ?? '')).join('\n')
      : '';
    if (prompt.includes('force session active success') || prompt.includes('force session active error')) {
      const fail = prompt.includes('force session active error');
      if (sessionFixtureReleased) {
        sendSessionResponse(response, fail, body);
        return;
      }
      const pending = { response, fail, body };
      pendingSessionResponses.add(pending);
      releasePendingSessionWaiters();
      response.once('close', () => pendingSessionResponses.delete(pending));
      return;
    }
    if (prompt.includes('force observable error')) {
      response.writeHead(429, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ error: { type: 'rate_limit_error', message: 'mock observable rate limit' } }));
      return;
    }
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end(JSON.stringify({
      id: 'chatcmpl-browser-e2e',
      object: 'chat.completion',
      created: Math.floor(Date.now() / 1000),
      model: body.model,
      choices: [{ index: 0, message: { role: 'assistant', content: 'browser e2e response' }, finish_reason: 'stop' }],
      usage: { prompt_tokens: 8, completion_tokens: 4, total_tokens: 12 },
    }));
  });
});

function closeUpstream() {
  for (const id of generationBlockers.keys()) releaseGenerationBlocker(id);
  return new Promise((resolveClose) => upstream.close(() => resolveClose()));
}

function signalApplication(signal) {
  if (!application || application.exitCode !== null || application.signalCode !== null) return;
  try {
    if (process.platform === 'win32') application.kill(signal);
    else process.kill(-application.pid, signal);
  } catch (error) {
    if (error?.code !== 'ESRCH') throw error;
  }
}

function waitForApplication(timeoutMilliseconds) {
  if (!application || application.exitCode !== null || application.signalCode !== null) return Promise.resolve(true);
  return Promise.race([
    new Promise((resolveExit) => application.once('exit', () => resolveExit(true))),
    new Promise((resolveTimeout) => setTimeout(() => resolveTimeout(false), timeoutMilliseconds)),
  ]);
}

function stop(exitCode = 0) {
  if (stopPromise) return stopPromise;
  stopping = true;
  stopPromise = (async () => {
    const closingUpstream = closeUpstream();
    signalApplication('SIGTERM');
    if (!(await waitForApplication(10_000))) {
      signalApplication('SIGKILL');
      await waitForApplication(5_000);
    }
    await closingUpstream;
    await oidcFixture?.close();
    rmSync(testDirectory, { recursive: true, force: true });
    process.exitCode = exitCode;
  })().catch((error) => {
    process.stderr.write(`browser e2e cleanup failed: ${error.message}\n`);
    process.exitCode = 1;
  });
  return stopPromise;
}

upstream.on('error', (error) => {
  process.stderr.write(`browser e2e mock upstream failed: ${error.message}\n`);
  stop(1);
});

upstream.listen(Number(process.env.MTC_E2E_MOCK_PORT ?? 0), '127.0.0.1', async () => {
  mockPort = upstream.address().port;
  process.send?.({ type: 'mock-listening', mockPort, databasePath: join(testDirectory, 'browser.db') });
  if (process.env.MTC_E2E_OIDC_FIXTURE === '1') {
    const origin = `http://127.0.0.1:${mockPort}/__e2e/oidc-oauth`;
    const manifest = join(configurablePlugin, 'plugin.json');
    const fixture = JSON.parse(readFileSync(manifest, 'utf8'));
    fixture.contributions.providers.push({
      id: 'browser-polling', display_name: 'Synthetic polling', protocols: ['openai'], modalities: ['text'],
      config_schema: { type: 'object', properties: { base_url: { type: 'string' } } },
      credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } },
      oauth_adapter: {
        api_version: 'oauth-adapter-v1', flow_kind: 'polling_pkce',
        login_url: `${origin}/login`, poll_url: `${origin}/poll`, refresh_url: `${origin}/refresh`,
        polling: JSON.parse(readFileSync(join(repositoryRoot, 'tests/fixtures/polling-wire.json'), 'utf8')),
      },
    });
    writeFileSync(manifest, JSON.stringify(fixture));
    try {
      oidcFixture = await startOidcHttpsFixture({ directory: testDirectory, controlPort: Number(listenPort) });
      process.send?.({ type: 'oidc-fixture', origin: oidcFixture.origin, issuer: oidcFixture.issuer, chromiumHome: oidcFixture.chromiumHome, ca: oidcFixture.ca });
    } catch { process.stderr.write('synthetic OIDC HTTPS fixture initialization failed (requires openssl and certutil)\n'); await stop(1); return; }
  }
  const prebuiltBinary = process.env.MTC_E2E_BINARY;
  application = spawn(
    prebuiltBinary || 'cargo',
    prebuiltBinary
      ? ['serve', '--role', 'all']
      : ['run', '--quiet', '--manifest-path', join(repositoryRoot, 'Cargo.toml'), '--features', 'experimental-plugin-revisions', '--bin', 'memeloop-token-center', '--', 'serve', '--role', 'all'],
    {
      cwd: repositoryRoot,
      env: {
        ...process.env,
        ...oidcFixture?.environment,
        MTC_LISTEN: `${listenHost}:${listenPort}`,
        MTC_DATABASE_URL: `sqlite://${join(testDirectory, 'browser.db')}?mode=rwc`,
        MTC_DATABASE_MAX_CONNECTIONS: '2',
        // The all-role fixture shares SQLite's single writer with settlement.
        // Drain conversation archives serially without disabling the worker.
        MTC_CONVERSATION_PROJECTION_CONCURRENCY: '1',
        MTC_KEY_PEPPER: 'browser-e2e-pepper-is-not-a-real-secret-value',
        MTC_SERVICE_TOKEN: process.env.MTC_E2E_SERVICE_TOKEN ?? 'browser-e2e-bootstrap-not-a-real-token',
        MTC_ARCHIVE_BACKEND: 'filesystem',
        MTC_ARCHIVE_PATH: join(testDirectory, 'archive'),
        MTC_RESPONSES_REQUEST_SPOOL_PATH: requestSpoolPath,
        MTC_PLUGIN_DIR: pluginRoot,
        MTC_WEB_ROOT: join(webRoot, 'dist'),
        MTC_ALLOW_OAUTH_LOOPBACK: 'true',
        MTC_PRICING_MODELS_DEV_URL: `http://127.0.0.1:${mockPort}/__e2e/prices`,
        MTC_PRICING_LITELLM_URL: `http://127.0.0.1:${mockPort}/__e2e/prices`,
        MTC_PRICING_OPENROUTER_URL: `http://127.0.0.1:${mockPort}/v1/models`,
        RUST_LOG: process.env.RUST_LOG ?? 'warn',
      },
      stdio: 'inherit',
      detached: process.platform !== 'win32',
    },
  );
  application.on('exit', (code, signal) => {
    if (!stopping) {
      process.stderr.write(`browser e2e application exited (${code ?? signal})\n`);
      stop(code ?? 1);
    }
  });
});

process.on('SIGINT', () => stop());
process.on('SIGTERM', () => stop());
process.on('exit', () => {
  if (!stopping) rmSync(testDirectory, { recursive: true, force: true });
});
