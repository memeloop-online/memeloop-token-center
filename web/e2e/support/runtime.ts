import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { on } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { readFile } from 'node:fs/promises';
import { getCACertificates, setDefaultCACertificates } from 'node:tls';
import { dirname, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { chromium, type Browser } from 'playwright';
import { seedOidcIdentity } from './oidc-https-fixture.mjs';
import { ApiError, consumeSseResponse } from '../../src/api.js';
import type { RequestEvent } from '../../src/types.js';

const bootstrapToken = process.env.MTC_E2E_SERVICE_TOKEN
  ?? `browser-e2e-bootstrap-not-a-real-token-${randomUUID()}`;
export const baseURL = new URL(process.env.MTC_E2E_BASE_URL ?? 'http://127.0.0.1:41739');
export const tenant = 'browser-e2e-tenant';
export const model = 'browser-e2e-model';
export const sessionModel = 'browser-e2e-session-model';

export interface GenerationMockCounts {
  image: number;
  video: number;
}

export async function generationMockCounts(): Promise<GenerationMockCounts> {
  const response = await fetch(`${runtime.mockOrigin}/__e2e/generation-counts`, {
    signal: AbortSignal.timeout(2_000),
  });
  assert.equal(response.status, 200, 'generation mock count endpoint must be available');
  return await response.json() as GenerationMockCounts;
}

export async function releaseSessionFixture(): Promise<number> {
  const response = await fetch(`${runtime.mockOrigin}/__e2e/session-fixture/release`, {
    method: 'POST',
    signal: AbortSignal.timeout(2_000),
  });
  assert.equal(response.status, 200, 'session fixture release endpoint must be available');
  const { released } = await response.json() as { released: number };
  assert.ok(Number.isInteger(released) && released >= 0, 'session fixture release count must be a non-negative integer');
  return released;
}

export async function waitForPendingSessionRequests(expected: number, signal: AbortSignal): Promise<void> {
  const response = await fetch(
    `${runtime.mockOrigin}/__e2e/session-fixture/pending?expected=${expected}`,
    { signal },
  );
  assert.equal(response.status, 200, 'session fixture pending endpoint must be available');
  const { pending } = await response.json() as { pending: number };
  assert.ok(pending >= expected, `session fixture observed ${pending} of ${expected} pending requests`);
}

export interface SessionReadyObservation {
  opened: Promise<void>;
  completed: Promise<SessionReadyRequests>;
}

export interface SessionReadyRequests {
  requestIds: ReadonlySet<string>;
  sessionId: string;
}

export function observeSessionReadyRequests({
  credential,
  keyId,
  requestModel,
  sessionName,
  expected,
}: {
  credential: string;
  keyId: string;
  requestModel: string;
  sessionName: string;
  expected: number;
}): SessionReadyObservation {
  const controller = new AbortController();
  const deadline = AbortSignal.timeout(30_000);
  const signal = AbortSignal.any([controller.signal, deadline]);
  const requestIds = new Set<string>();
  const observed = new Map<string, string[]>();
  const readyEventIds = new Set<string>();
  const readyTerminals = new Map<string, Pick<RequestEvent, 'status_code' | 'error_code' | 'duration_ms'>>();
  let ready: SessionReadyRequests | undefined;
  let eventAt: number | undefined;
  let eventId: string | undefined;
  let openedResolve!: () => void;
  let openedReject!: (reason: unknown) => void;
  let completedResolve!: (requests: SessionReadyRequests) => void;
  let completedReject!: (reason: unknown) => void;
  let settled = false;
  const opened = new Promise<void>((resolve, reject) => {
    openedResolve = resolve;
    openedReject = reject;
  });
  const completed = new Promise<SessionReadyRequests>((resolve, reject) => {
    completedResolve = resolve;
    completedReject = reject;
  });
  // The assertion is awaited in the next Cucumber step. Mark the promise as
  // observed now so a deadline cannot become an unhandled rejection between steps.
  void completed.catch(() => undefined);

  const fail = (reason: unknown) => {
    if (settled) return;
    settled = true;
    openedReject(reason);
    completedReject(reason);
  };
  deadline.addEventListener('abort', () => {
    if (settled) return;
    const durable = runtime.sessionEventSnapshot(keyId);
    fail(new Error(`observed ${requestIds.size} of ${expected} session-ready requests before the deadline; `
      + `received=${JSON.stringify(Object.fromEntries(observed))}; durable=${JSON.stringify(durable)}`));
  }, { once: true });
  void (async () => {
    while (!settled && !signal.aborted) {
      const url = new URL('/internal/v1/request-events', baseURL);
      url.searchParams.set('tenant_external_id', tenant);
      if (eventAt !== undefined && eventId !== undefined) {
        url.searchParams.set('after_event_at', String(eventAt));
        url.searchParams.set('after_event_id', eventId);
      }
      try {
        const response = await fetch(url, {
          headers: { Authorization: `Bearer ${credential}` },
          signal, redirect: 'error', cache: 'no-store',
        });
        await consumeSseResponse<RequestEvent>(
          response,
          signal,
          ({ id, event: eventName, data: event }) => {
            assert.equal(id, event.event_id, 'request-event SSE id must match its durable event id');
            assert.equal(eventName, `request.${event.event_kind}`, 'request-event SSE name must match its event kind');
            if (eventAt !== undefined && eventId !== undefined) {
              assert.ok(event.event_at > eventAt || (event.event_at === eventAt && id > eventId),
                `request-event cursor did not advance: ${eventAt}/${eventId} -> ${event.event_at}/${id}`);
            }
            const inScope = event.key_id === keyId && event.model === requestModel;
            const isReady = inScope && matchesReadySessionEvent(event, sessionName);
            if (inScope) {
              const events = observed.get(event.request_id) ?? [];
              events.push(`${event.event_at}/${id}/${event.event_kind}/${event.session_context?.association ?? 'none'}/${isReady}`);
              observed.set(event.request_id, events);
            }
            if (!isReady) {
              eventAt = event.event_at;
              eventId = id;
              return;
            }
            const eventSessionId = event.session_context?.session_id;
            assert.ok(eventSessionId, 'confirmed session-ready events must name their logical session');
            assert.ok(!readyEventIds.has(id), `request-event stream repeated ready event ${id}`);
            const terminal = {
              status_code: event.status_code,
              error_code: event.error_code,
              duration_ms: event.duration_ms,
            };
            assert.ok(event.status_code === 200 || event.status_code === 429,
              'session-ready event must retain the fixture response status');
            const previousTerminal = readyTerminals.get(event.request_id);
            if (previousTerminal) {
              assert.deepEqual(terminal, previousTerminal,
                'independent update events must retain the same operational terminal');
            }
            readyTerminals.set(event.request_id, terminal);
            readyEventIds.add(id);
            eventAt = event.event_at;
            eventId = id;
            // Deferred statistics and conversation archiving each publish a
            // distinct committed event. Both can carry the same confirmed
            // session when the bounded event batch is enriched after replay.
            // Count requests once; a public kind is not a producer revision.
            // Durable event IDs and ordered cursors detect stream replay; each
            // projector's exact ACK contract proves publication idempotence.
            if (requestIds.has(event.request_id)) return;
            requestIds.add(event.request_id);
            if (requestIds.size !== expected || settled) return;
            // A child can commit to an isolated cluster before its declared parent, then be merged
            // by a later terminal transaction. The final event's session is the reconciliation
            // candidate; do not publish readiness until its detail has converged to the exact set.
            ready = { requestIds: new Set(requestIds), sessionId: eventSessionId };
            controller.abort();
          },
          openedResolve,
        );
      } catch (reason) {
        if (ready) break;
        if (settled || signal.aborted) return;
        if (!(reason instanceof ApiError) || reason.code !== 'sse_response_interrupted') throw reason;
      }
      if (ready) break;
      if (!settled && !signal.aborted) {
        await delay(100);
      }
    }
    if (!ready || settled) return;
    const candidate = ready;
    const detailParams = new URLSearchParams({
      tenant_external_id: tenant,
      key_id: keyId,
      limit: '100',
    });
    while (!settled && !deadline.aborted) {
      try {
        const detail = await requestJson<{ requests: Array<{ request_id: string }> }>(
          `/internal/v1/sessions/${encodeURIComponent(candidate.sessionId)}?${detailParams}`,
          { credential, signal: deadline },
        );
        assert.deepEqual(
          new Set(detail.requests.map((request) => request.request_id)),
          candidate.requestIds,
          'the final logical session must converge to the exact observed request set',
        );
        break;
      } catch {
        if (settled || deadline.aborted) return;
        await delay(100, deadline);
      }
    }
    if (settled || deadline.aborted) return;
    settled = true;
    completedResolve(candidate);
  })().catch(fail);
  return { opened, completed };
}

function matchesReadySessionEvent(event: RequestEvent, sessionName: string): boolean {
  // Legacy inline finalization and durable terminal/conversation projectors
  // can expose confirmed semantics on finished or projected events. Distinct
  // event kinds for one request do not represent another completed request.
  return (event.event_kind === 'finished' || event.event_kind === 'projected')
    && event.session_context?.association === 'confirmed'
    && event.session_context.session_name === sessionName;
}

export interface SeedState {
  clientCredential: string;
  clientKeyId: string;
  sessionClientCredential: string;
  sessionClientKeyId: string;
  otherClientCredential: string;
  otherClientKeyId: string;
  globalServiceCredential: string;
  serviceCredential: string;
  sessionObserverCredential: string;
  upstreamId: string;
  upstreamName: string;
  otherUpstreamId: string;
  otherUpstreamName: string;
  routeId: string;
}

interface JsonRequest {
  credential?: string;
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  body?: unknown;
  headers?: Record<string, string>;
  signal?: AbortSignal;
}

class E2ERuntime {
  private databasePath?: string;

  // Failure diagnostics only: compare committed cursors with the public stream.
  // Never use a database read to satisfy the browser's readiness contract.
  sessionEventSnapshot(keyId: string) {
    if (!this.databasePath) return 'unavailable';
    try {
      const db = new DatabaseSync(this.databasePath, { readOnly: true });
      try {
        return db.prepare(`
          SELECT r.id, r.status_code, r.conversation_cluster_id IS NOT NULL AS linked,
                 o.session_name IS NOT NULL AS named, q.attempts, q.projected_at,
                 e.event_at, e.event_id, e.event_kind
            FROM request_records r
            LEFT JOIN conversation_observations o ON o.request_id = r.id
            LEFT JOIN conversation_projection_outbox q ON q.request_id = r.id
            LEFT JOIN request_events e ON e.request_id = r.id
           WHERE r.key_id = ? ORDER BY e.event_at, e.event_id
        `).all(keyId);
      } finally { db.close(); }
    } catch { return 'unavailable'; }
  }

  browser?: Browser;
  seed?: SeedState;
  oidcOAuthAccount?: { id: string; credential_generation: number };
  oidcOtherAccount?: { id: string; tenant_external_id: string };
  oidc?: { origin: string; issuer: string; chromiumHome: string; ca: string };
  private originalNodeCertificates?: string[];
  private server?: ChildProcess;
  private upstreamOrigin?: string;

  get mockOrigin(): string {
    assert.ok(this.upstreamOrigin, 'mock upstream is not listening');
    return this.upstreamOrigin;
  }
  private serverExit?: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;

  async start(): Promise<void> {
    assert.equal(this.server, undefined, 'the e2e runtime must start only once');
    // Existing browser journeys use the signed HTTPS fixture by default.
    // Missing binary or NSS tooling remains a startup error.
    process.env.MTC_E2E_OIDC_FIXTURE ??= '1';
    const serverPath = fileURLToPath(new URL('../server.mjs', import.meta.url));
    const webRoot = resolve(dirname(serverPath), '..');
    const needsOidc = process.env.MTC_E2E_OIDC_FIXTURE === '1';
    if (needsOidc) assert.ok(process.env.MTC_E2E_BINARY, 'OIDC browser contract requires the existing GHA-built binary');
    const startup = new AbortController();
    const server = spawn(process.execPath, [serverPath], {
      cwd: webRoot,
      env: { ...process.env, MTC_E2E_SERVICE_TOKEN: bootstrapToken },
      stdio: ['inherit', 'inherit', 'inherit', 'ipc'],
    });
    this.server = server;
    let phase = 'mock port ownership';
    const deadline = setTimeout(() => {
      startup.abort(new Error(`browser e2e startup exceeded 300 seconds: ${phase}`));
    }, 300_000);
    this.serverExit = new Promise((resolveExit) => {
      server.once('exit', (code, signal) => {
        resolveExit({ code, signal });
        startup.abort(new Error(`browser e2e server exited before readiness (${code ?? signal}): ${phase}`));
      });
      server.once('error', (error) => {
        if (!server.pid) resolveExit({ code: null, signal: null });
        startup.abort(error);
      });
    });
    const { signal } = startup;
    try {
      for await (const [raw] of on(server, 'message', { signal })) {
        if (!raw || typeof raw !== 'object') continue;
        const message = raw as Record<string, unknown>;
        if (message.type === 'mock-listening') {
          const port = message.mockPort;
          assert.ok(typeof port === 'number' && Number.isInteger(port) && port > 0 && port <= 65535, 'invalid mock listener port');
          this.upstreamOrigin = `http://127.0.0.1:${port}`;
          if (typeof message.databasePath === 'string') this.databasePath = message.databasePath;
        } else if (needsOidc && message.type === 'oidc-fixture') {
          const { origin, issuer, chromiumHome, ca } = message;
          if (typeof origin !== 'string' || typeof issuer !== 'string'
            || typeof chromiumHome !== 'string' || typeof ca !== 'string') {
            throw new Error('Invalid synthetic OIDC runtime metadata');
          }
          this.oidc = { origin, issuer, chromiumHome, ca };
        }
        if (this.upstreamOrigin && (!needsOidc || this.oidc)) break;
        if (this.upstreamOrigin) phase = 'OIDC HTTPS fixture';
      }
      if (this.oidc) {
        phase = 'OIDC certificate loading';
        // route.fetch runs in this Node process, outside Chromium's NSS store.
        this.originalNodeCertificates = getCACertificates('default');
        const ca = await readFile(this.oidc.ca, { encoding: 'utf8', signal });
        setDefaultCACertificates([...this.originalNodeCertificates, ca]);
      }
      phase = '/readyz';
      await this.waitUntilReady(signal, reason => { phase = `/readyz: ${reason}`; });
    } catch (error) {
      signal.throwIfAborted();
      throw error;
    } finally {
      clearTimeout(deadline);
    }
    assert.ok(this.databasePath, 'missing browser fixture database path');
    this.seed = await seedThroughHttp(this.databasePath);
    if (this.oidc) {
      await seedOidcIdentity({ controlOrigin: baseURL.origin, bootstrapToken, tenant });
      // The shared secondary upstream belongs to tenant A for routing tests.
      // Seed an actual tenant B account only for this isolation scenario.
      this.oidcOtherAccount = await requestJson<{ id: string; tenant_external_id: string }>('/internal/v1/upstreams', {
        method: 'POST', credential: bootstrapToken,
        body: {
          tenant_external_id: 'default', name: 'Synthetic OIDC other tenant account', driver: 'http-json',
          config: { base_url: this.mockOrigin },
          credential: { type: 'api_key', value: 'synthetic-other-tenant-not-a-secret' },
        },
      });
      assert.equal(this.oidcOtherAccount.tenant_external_id, 'default');
      assert.notEqual(this.oidcOtherAccount.tenant_external_id, tenant);
      const scopedAccounts = await requestJson<Array<{ id: string; tenant_external_id: string }>>(`/internal/v1/upstreams?tenant_external_id=${encodeURIComponent(tenant)}`, { credential: bootstrapToken });
      for (const id of [this.seed.upstreamId, this.seed.otherUpstreamId]) {
        assert.ok(scopedAccounts.some(account => account.id === id && account.tenant_external_id === tenant));
        assert.notEqual(this.oidcOtherAccount.id, id);
      }
      const mockOrigin = this.mockOrigin;
      const login = await requestJson<{ session_token: string }>('/internal/v1/oauth/provider-adapter/start', {
        method: 'POST', credential: bootstrapToken,
        body: {
          tenant_external_id: tenant, account_name: 'Synthetic managed OAuth account',
          provider_driver: 'browser-polling', provider_config: { base_url: mockOrigin },
        },
      });
      this.oidcOAuthAccount = await requestJson<{ id: string; credential_generation: number }>('/internal/v1/oauth/provider-adapter/poll', {
        method: 'POST', credential: bootstrapToken, body: { session_token: login.session_token },
      });
    }
    this.browser = await chromium.launch({ headless: true, executablePath: chromium.executablePath(),
      ...(this.oidc ? { env: { ...process.env, HOME: this.oidc.chromiumHome } } : {}),
    });
  }

  async stop(): Promise<void> {
    const browser = this.browser;
    this.browser = undefined;
    if (browser) await browser.close();
    if (this.originalNodeCertificates) {
      setDefaultCACertificates(this.originalNodeCertificates);
      this.originalNodeCertificates = undefined;
    }

    const server = this.server;
    const serverExit = this.serverExit;
    this.server = undefined;
    this.serverExit = undefined;
    if (!server || !serverExit) return;
    if (server.exitCode === null && server.signalCode === null) {
      server.kill('SIGTERM');
      const exited = await Promise.race([
        serverExit.then(() => true),
        delay(15_000).then(() => false),
      ]);
      if (!exited && server.exitCode === null && server.signalCode === null) {
        server.kill('SIGKILL');
        await Promise.race([serverExit, delay(5_000)]);
      }
    }
    await this.waitUntilPortsReleased();
  }

  requireBrowser(): Browser {
    assert.ok(this.browser, 'Cucumber browser runtime is not initialized');
    return this.browser;
  }

  requireSeed(): SeedState {
    assert.ok(this.seed, 'Cucumber HTTP fixtures are not initialized');
    return this.seed;
  }

  private async waitUntilReady(signal: AbortSignal, report: (reason: string) => void): Promise<void> {
    for (;;) {
      try {
        // Liveness can succeed while the static shell is serving initialization
        // failures. Fixture writes must wait for database/application readiness.
        const response = await fetch(new URL('/readyz', baseURL), {
          signal: AbortSignal.any([signal, AbortSignal.timeout(2_000)]),
        });
        signal.throwIfAborted();
        if (response.ok) return;
        report(`readiness endpoint returned ${response.status}`);
      } catch (reason) {
        signal.throwIfAborted();
        report(reason instanceof Error ? reason.message : String(reason));
      }
      await sleep(250, undefined, { signal });
    }
  }

  private async waitUntilPortsReleased(): Promise<void> {
    const mockURL = this.upstreamOrigin && new URL(this.upstreamOrigin);
    this.upstreamOrigin = undefined;
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      const [applicationReachable, mockReachable] = await Promise.all([
        endpointIsReachable(new URL('/healthz', baseURL)),
        mockURL ? endpointIsReachable(mockURL) : false,
      ]);
      if (!applicationReachable && !mockReachable) return;
      await delay(100);
    }
    throw new Error('browser e2e service ports remained reachable after shutdown');
  }
}

export const runtime = new E2ERuntime();

export async function requestJson<T>(path: string, options: JsonRequest = {}): Promise<T> {
  const headers = new Headers(options.headers);
  if (options.credential) headers.set('Authorization', `Bearer ${options.credential}`);
  if (options.body !== undefined) headers.set('Content-Type', 'application/json');
  const response = await fetch(new URL(path, baseURL), {
    method: options.method ?? 'GET',
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    signal: options.signal ?? AbortSignal.timeout(30_000),
  });
  const text = await response.text();
  assert.ok(response.ok, `${options.method ?? 'GET'} ${path}: ${response.status}${path.startsWith('/internal/v1/oauth/') ? '' : ` ${text}`}`);
  return (text ? JSON.parse(text) : undefined) as T;
}

const seedTimeout = 30_000;

// Back off seed checks without replaying chat requests during settlement.
function waitForSeed(check: () => Promise<void>, message: string) {
  return eventually(check, seedTimeout, message, 1_000);
}

function waitForCatalog(id: string, message: string) {
  const path = `/internal/v1/upstreams/${id}/models`;
  const query = `tenant_external_id=${encodeURIComponent(tenant)}`;
  const deadline = AbortSignal.timeout(seedTimeout);
  const grace = AbortSignal.timeout(10_000);
  let status = 'unknown';
  let attempted = false;
  return waitForSeed(async () => {
    // Creation schedules one best-effort sync. Don't spend the single fallback
    // on an active lease, or replay it if its HTTP outcome is unknown.
    const sync = !attempted && (status === 'error' || status === 'stale'
      || (grace.aborted && status !== 'syncing'));
    if (sync) attempted = true;
    const catalog = await requestJson<{ status: string; models: Array<{ id: string }> }>(
      sync ? `${path}/sync?${query}` : `${path}?${query}&limit=1`,
      {
        method: sync ? 'POST' : 'GET',
        credential: bootstrapToken,
        signal: attempted || grace.aborted ? deadline : grace,
      },
    );
    status = catalog.status;
    assert.equal(catalog.status, 'ready');
    assert.ok(catalog.models.length > 0);
  }, message);
}

async function seedThroughHttp(databasePath: string): Promise<SeedState> {
  // Keep the browser contract representative of both supported scopes: the
  // tenant-scoped service below sees only `tenant`, while the global service
  // can select between it and this empty default tenant.
  await requestJson('/internal/v1/tenant-management', {
    method: 'POST', credential: bootstrapToken,
    body: { external_id: 'default' },
  });
  const upstream = await requestJson<{ id: string }>('/internal/v1/upstreams', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      name: 'Browser mock upstream',
      driver: 'http-json',
      config: { base_url: runtime.mockOrigin },
      credential: { type: 'api_key', value: 'browser-mock-upstream-not-a-secret' },
    },
  });
  await waitForCatalog(upstream.id, 'mock upstream model catalog did not become ready');
  const otherUpstream = await requestJson<{ id: string }>('/internal/v1/upstreams', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      name: 'Browser secondary upstream',
      driver: 'http-json',
      config: { base_url: runtime.mockOrigin },
      credential: { type: 'api_key', value: 'browser-secondary-upstream-not-a-secret' },
    },
  });
  await waitForCatalog(otherUpstream.id, 'secondary mock upstream model catalog did not become ready');
  const route = await requestJson<{ id: string }>('/internal/v1/model-routes', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      public_model: model,
      upstream_account_ids: [upstream.id],
      upstream_model: 'mock-provider-model',
      protocol: 'openai',
      priority: 0,
    },
  });
  const sessionRoute = await requestJson<{ id: string }>('/internal/v1/model-routes', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      public_model: sessionModel,
      upstream_account_ids: [otherUpstream.id],
      upstream_model: 'mock-provider-model',
      protocol: 'openai',
      priority: 0,
    },
  });
  await requestJson(`/internal/v1/prices/USD/${model}`, {
    method: 'POST', credential: bootstrapToken,
    body: { input_per_million: '1', output_per_million: '2' },
  });
  await requestJson(`/internal/v1/prices/USD/${sessionModel}`, {
    method: 'POST', credential: bootstrapToken,
    body: { input_per_million: '1', output_per_million: '2' },
  });
  await requestJson('/internal/v1/prices/USD/mock-provider-model', {
    method: 'POST', credential: bootstrapToken,
    body: { input_per_million: '1', output_per_million: '2' },
  });
  for (const price of [
    { model: 'browser-image-model', billing_unit: 'image', price_per_unit: '0.4' },
    { model: 'browser-video-model', billing_unit: 'second', price_per_unit: '0.1' },
    { model: 'browser-workflow-model', billing_unit: 'job', price_per_unit: '0.25' },
    { model: 'browser-megapixel-model', billing_unit: 'megapixel', price_per_unit: '0.02' },
  ]) {
    await requestJson(`/internal/v1/generation-prices/USD/${price.model}`, {
      method: 'POST', credential: bootstrapToken,
      body: { billing_unit: price.billing_unit, price_per_unit: price.price_per_unit },
    });
  }
  const client = await requestJson<{ key: string; key_id: string }>('/internal/v1/keys', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      principal_external_id: 'browser-e2e-user',
      alias: 'Browser E2E credential',
      currency: 'USD',
      initial_balance: '1000',
      policy: {
        requests_per_minute: 1000,
        tokens_per_minute: 200000000,
        max_concurrency: 4,
        daily_budget: null,
        weekly_budget: null,
        lifetime_budget: '1000',
      },
      route_ids: [route.id],
      route_group_ids: [],
    },
  });
  const sessionClient = await requestJson<{ key: string; key_id: string }>('/internal/v1/keys', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      principal_external_id: 'browser-e2e-session-user',
      alias: 'Browser session lifecycle credential',
      currency: 'USD',
      initial_balance: '1000',
      policy: {
        requests_per_minute: 1000,
        tokens_per_minute: 200000000,
        max_concurrency: 4,
        daily_budget: null,
        weekly_budget: null,
        lifetime_budget: '1000',
      },
      route_ids: [sessionRoute.id],
      route_group_ids: [],
    },
  });
  const otherClient = await requestJson<{ key: string; key_id: string }>('/internal/v1/keys', {
    method: 'POST', credential: bootstrapToken,
    body: {
      tenant_external_id: tenant,
      principal_external_id: 'browser-e2e-other-user',
      alias: 'Browser E2E other credential',
      currency: 'USD',
      initial_balance: '1',
      policy: {
        requests_per_minute: 1,
        tokens_per_minute: 100,
        max_concurrency: 1,
        daily_budget: null,
        weekly_budget: null,
        lifetime_budget: '1',
      },
      route_ids: [route.id],
      route_group_ids: [],
    },
  });
  const service = await requestJson<{ token: string }>('/internal/v1/service-tokens', {
    method: 'POST', credential: bootstrapToken,
    body: {
      name: 'Browser E2E tenant operator',
      tenant_external_id: tenant,
      scopes: [
        'requests:read', 'providers:read', 'providers:write', 'plugins:read', 'plugins:write', 'schemas:read',
        'keys:read', 'keys:write', 'routes:read', 'routes:write', 'prices:read', 'prices:write', 'oauth:write',
      ],
    },
  });
  const globalService = await requestJson<{ token: string }>('/internal/v1/service-tokens', {
    method: 'POST', credential: bootstrapToken,
    body: {
      name: 'Browser E2E global operator',
      scopes: [
        'requests:read', 'providers:read', 'providers:write', 'plugins:read', 'plugins:write', 'schemas:read',
        'keys:read', 'keys:write', 'routes:read', 'routes:write', 'prices:read', 'prices:write', 'oauth:write',
      ],
    },
  });
  // The browser operator reuses its four-stream service quota across scenarios.
  // Give the independent durable-event observer its own tenant-scoped identity.
  const sessionObserver = await requestJson<{ token: string }>('/internal/v1/service-tokens', {
    method: 'POST', credential: bootstrapToken,
    body: {
      name: 'Browser session-ready observer',
      tenant_external_id: tenant,
      scopes: ['requests:read'],
    },
  });

  // Response delivery precedes settlement. While this key is still reserved,
  // avoid competing for the service pool with a full limits snapshot. This
  // read-only hint can only defer a check; only the real HTTP response passes it.
  const observer = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const reserved = observer.prepare("SELECT 1 FROM usage_reservations WHERE key_id = ? AND status = 'reserved' LIMIT 1");
    for (let requestNumber = 1; requestNumber <= 50; requestNumber += 1) {
      await requestJson('/v1/chat/completions', {
        method: 'POST', credential: client.key,
        body: {
          model,
          messages: [{ role: 'user', content: `Create observable browser test request ${requestNumber}.` }],
          max_tokens: 32,
        },
      });
      const deadline = AbortSignal.timeout(seedTimeout);
      await waitForSeed(async () => {
        if (reserved.all(client.key_id).length) throw new Error('seed settlement still pending');
        const limits = await requestJson<{ concurrency: { active: number } }>(
          '/self/v1/key/limits', { credential: client.key, signal: deadline },
        );
        assert.equal(limits.concurrency.active, 0, 'seed concurrency reservation is still pending');
      }, `seed request ${requestNumber} did not release its concurrency reservation`);
    }
  } finally { observer.close(); }
  const failed = await fetch(new URL('/v1/chat/completions', baseURL), {
    method: 'POST',
    headers: { Authorization: `Bearer ${client.key}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model,
      messages: [{ role: 'user', content: 'force observable error' }],
      max_tokens: 32,
    }),
    signal: AbortSignal.timeout(30_000),
  });
  assert.equal(failed.status, 429);

  await waitForSeed(async () => {
    const stats = await requestJson<{
      summary: { total_requests: number; successful_requests: number; failed_requests: number };
    }>('/self/v1/stats', { credential: client.key });
    const counts = [
      stats.summary.total_requests,
      stats.summary.successful_requests,
      stats.summary.failed_requests,
    ];
    if (counts[0] === 51 && (counts[1] !== 50 || counts[2] !== 1)) {
      const requests = await requestJson<Array<{
        request_id: string;
        status_code: number | null;
        error_code: string | null;
        input_tokens: number;
        output_tokens: number;
      }>>('/self/v1/requests?limit=100', { credential: client.key });
      const failures = requests
        .filter((request) => request.status_code === null || request.status_code >= 400)
        .map(({ request_id: _requestId, ...safe }) => safe);
      assert.deepEqual(counts, [51, 50, 1], `unexpected terminal request records: ${JSON.stringify(failures)}`);
    }
    assert.deepEqual(counts, [51, 50, 1]);
  }, 'fixture statistics did not settle');

  return {
    clientCredential: client.key,
    clientKeyId: client.key_id,
    sessionClientCredential: sessionClient.key,
    sessionClientKeyId: sessionClient.key_id,
    otherClientCredential: otherClient.key,
    globalServiceCredential: globalService.token,
    otherClientKeyId: otherClient.key_id,
    serviceCredential: service.token,
    sessionObserverCredential: sessionObserver.token,
    upstreamId: upstream.id,
    upstreamName: 'Browser mock upstream',
    otherUpstreamId: otherUpstream.id,
    otherUpstreamName: 'Browser secondary upstream',
    routeId: route.id,
  };
}

export async function eventually(
  assertion: () => void | Promise<void>,
  timeout = 10_000,
  message = 'condition did not become true',
  maxInterval = 100,
): Promise<void> {
  const deadline = Date.now() + timeout;
  let interval = 100;
  let lastError: unknown;
  do {
    try {
      await assertion();
      return;
    } catch (reason) {
      lastError = reason;
      await delay(Math.min(interval, Math.max(0, deadline - Date.now())));
      interval = Math.min(interval * 2, maxInterval);
    }
  } while (Date.now() < deadline);
  const detail = lastError instanceof Error ? lastError.message : String(lastError);
  throw new Error(`${message}: ${detail}`);
}

function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason);
  return new Promise((resolveDelay, rejectDelay) => {
    const timeout = setTimeout(finish, milliseconds);
    signal?.addEventListener('abort', abort, { once: true });
    function finish() {
      signal?.removeEventListener('abort', abort);
      resolveDelay();
    }
    function abort() {
      clearTimeout(timeout);
      rejectDelay(signal?.reason);
    }
  });
}

async function endpointIsReachable(url: URL): Promise<boolean> {
  try {
    await fetch(url, { signal: AbortSignal.timeout(250) });
    return true;
  } catch {
    return false;
  }
}

export async function oidcOAuthExchangeCount(): Promise<number> {
  const response = await fetch(`${runtime.mockOrigin}/__e2e/oidc-oauth/count`);
  assert.equal(response.status, 200);
  return ((await response.json()) as { exchanges: number }).exchanges;
}
