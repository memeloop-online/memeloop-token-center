// Manual, hosted-only experiment. The browser never receives a bootstrap or inference token.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { fixtureGroup, startOidcHttpsFixture } from '../../../web/e2e/support/oidc-https-fixture.mjs';
import { evidence } from '../image-e2e/image-contract.ts';
import { checkPages, leave, observeReads, responseGate } from './paged.ts';
import type { Thread } from './mixed.ts';
import type { Browser, Page, Locator } from '../../../web/node_modules/playwright/index.d.ts';

const { chromium } = createRequire(new URL('../../../web/package.json', import.meta.url))('playwright');
const reader = (i: number) => `image-reader-${i}`;
const scopes = ['requests:read', 'providers:read'];
export type Oidc = Awaited<ReturnType<typeof startOidcHttpsFixture>>;

export async function serve(width: number) {
  const env = process.env;
  assert.equal(env.GITHUB_REF, 'refs/heads/experiment/signed-chromium-live-1230');
  assert.equal(env.RUNNER_ENVIRONMENT, 'github-hosted');
  assert(env.RUNNER_TEMP && env.E2E_SERVICE_TOKEN && env.E2E_PG_PASSWORD && env.E2E_S3_PASSWORD && env.E2E_KEY_PEPPER);
  const oidc = await startOidcHttpsFixture({ directory: env.RUNNER_TEMP, controlPort: 18080,
    readerIds: Array.from({ length: width }, (_, i) => reader(i)), responseGate });
  try {
    // Bind just the public CA, not its key, the browser's NSS profile or the runner home.
    const service = {
      ...oidc.environment, SSL_CERT_FILE: '/fixture-ca.pem',
      MTC_LISTEN: '127.0.0.1:18080', MTC_ALLOW_OAUTH_LOOPBACK: 'true',
      MTC_DATABASE_URL: `postgres://token_center:${env.E2E_PG_PASSWORD}@127.0.0.1:5432/token_center_test`,
      MTC_KEY_PEPPER: env.E2E_KEY_PEPPER, MTC_SERVICE_TOKEN: env.E2E_SERVICE_TOKEN,
      MTC_ARCHIVE_BACKEND: 's3', MTC_S3_BUCKET: 'image-e2e', MTC_S3_ENDPOINT: 'http://127.0.0.1:19001',
      MTC_S3_REGION: 'us-east-1', MTC_S3_ALLOW_HTTP: 'true',
      MTC_S3_ACCESS_KEY: 'rustfs-test-fixture', MTC_S3_SECRET_KEY: env.E2E_S3_PASSWORD,
    };
    execFileSync('docker', ['run', '-d', '--pull=never', '--name', 'image-e2e-service', '--network', 'host',
      '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--mount', `type=bind,src=${oidc.ca},dst=/fixture-ca.pem,readonly`,
      ...Object.keys(service).filter(name => name !== 'NODE_EXTRA_CA_CERTS').flatMap(name => ['-e', name]),
      `${env.SERVICE}@${env.DIGEST}`], { env: { ...env, ...service }, timeout: 30_000 });
    for (let n = 0; n < 120; n++) {
      const result = await fetch('http://127.0.0.1:18080/readyz', { redirect: 'error', signal: AbortSignal.timeout(2000) }).catch(() => null);
      if (result?.ok) return oidc;
      await delay(2000);
    }
    assert.fail('isolated image not ready');
  } catch (err) { await oidc.close(); throw err; }
}

const owner = (t: Thread) => `image-e2e-${t.fixture.nonce}`;
const elapsed = (start: number) => Math.round(performance.now() - start);
let step = 'launch';

export function liveStep(stage?: 'gate' | 'blocked' | 'leave' | 'pg-exit' | 'read-counts' | 'billing') {
  if (stage) step = `live-${stage}`;
  return step;
}

async function verifyTenant(browser: Browser, oidc: Oidc, lane: number, pair: Thread[], foreign: Thread | undefined,
  paged: boolean, live?: (page: Page) => Promise<void>) {
  step = 'bind-reader';
  const tenant = owner(pair[0]!);
  assert(pair.every(t => owner(t) === tenant) && (live || (foreign && tenant !== owner(foreign))));
  const identity = reader(lane);
  if (!paged) {
    const { http } = pair[0]!.fixture;
    const principal = await http.post('/internal/v1/service-tokens', {
      name: `Synthetic ${identity}`, tenant_external_id: tenant, scopes,
    });
    await http.request('/internal/v1/operator/identity-link', 'PUT', {
      subject: `${fixtureGroup}-${identity}`, kind: 'group', service_principal_id: principal.service_id,
      tenant_external_id: tenant, scopes,
    });
  }
  const context = await browser.newContext({ baseURL: oidc.origin, viewport: { width: 1680, height: 1100 },
    serviceWorkers: 'block', locale: 'en-US' });
  let blocked = 0;
  try {
    // Only the synthetic IdP receives the account selector. No application cookie is injected.
    await context.addCookies([{ name: 'synthetic_identity', value: identity, url: oidc.issuer,
      secure: true, httpOnly: true, sameSite: 'Lax' }]);
    await context.route('**/*', route => {
      const req = route.request(), { origin, pathname } = new URL(req.url());
      const read = req.method() === 'GET' || req.method() === 'HEAD';
      const query = req.method() === 'POST' && ['/internal/v1/requests/query', '/internal/v1/sessions/resolve'].includes(pathname);
      if (!req.headers().authorization && ((origin === oidc.origin && (read || query))
        || (origin === new URL(oidc.issuer).origin && read && pathname === '/authorize'))) return route.continue();
      blocked++;
      return route.abort();
    });
    const page = await context.newPage();
    page.setDefaultTimeout(15_000);
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    step = 'login';
    assert.equal((await page.goto('/', { waitUntil: 'domcontentloaded' }))?.status(), 200);
    const session = () => page.evaluate(async () => {
      const r = await fetch('/operator/auth/session', { cache: 'no-store', redirect: 'error' });
      if (!r.ok) return { status: r.status };
      const s = await r.json();
      return { status: r.status, scope: s.authorization_scope, tenant: s.tenant_external_id, scopes: s.scopes.sort() };
    });
    assert.equal((await session()).status, 401);
    const [callback] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname === '/operator/auth/callback'),
      page.getByRole('link', { name: 'Sign in', exact: true }).click(),
    ]);
    assert.equal(callback.status(), 303);
    await page.locator('.app-account').waitFor();
    assert.deepEqual(await session(), { status: 200, scope: 'tenant', tenant, scopes: [...scopes].sort() });
    if (live) {
      step = 'live';
      await live(page);
      assert.equal(blocked, 0);
      return;
    }
    assert(foreign);
    step = 'requests';
    const result = await readRequests(page, pair, lane, paged);
    step = 'foreign-body';
    const f = foreign.turns[0]!;
    const params = new URLSearchParams({ tenant_external_id: owner(foreign), key_id: foreign.fixture.issued.key_id });
    const denied = await page.evaluate(async path => (await fetch(path, { redirect: 'error', cache: 'no-store' })).status,
      `/internal/v1/sessions/${f.session}/requests/${f.id}/semantic-view?${params}`);
    assert.equal(denied, 403);
    assert.equal(blocked, 0);
    evidence({ phase: paged ? 'paged_browser' : 'browser', lane, ok: true, threads: pair.length, turns: pair.flatMap(t => t.turns).length,
      callback: callback.status(), foreign: denied, blocked, ...result });
  } catch (err) {
    const page = context.pages()[0];
    if (page && !page.isClosed()) {
      const counts = await page.evaluate(() => {
        const count = (selector: string) => document.querySelectorAll(selector).length;
        return {
          rows: count('.request-page-surface .request-table tr[data-request-id]'),
          links: count('.request-page-surface .request-session-history'),
          totals: count('.session-usage strong'), options: count('[role=dialog] select option'),
          questions: count('[data-semantic-role=user]'), replies: count('[data-semantic-role=assistant]'),
          fields: count('[data-semantic-field=text]'), alerts: count('[role=alert]'),
        };
      }).catch(() => null);
      evidence({ phase: 'browser_failure', lane, step, blocked, counts });
    }
    throw err;
  } finally { await context.close(); }
}

export async function readTurn(dialog: Locator, turn: Thread['turns'][number]) {
  const previous = step;
  assert(turn.id && turn.reply);
  assert.equal(await dialog.locator('select').inputValue(), turn.id);
  for (const [role, content] of [['user', turn.question], ['assistant', turn.reply]] as const) {
    step = `body-${role}`;
    const message = dialog.locator(`[data-semantic-role="${role}"]`);
    await message.scrollIntoViewIfNeeded();
    const text = message.locator('[data-semantic-field="text"]');
    await text.waitFor();
    const more = message.getByRole('button', { name: 'More content', exact: true });
    if (await more.isVisible()) await more.click();
    await text.filter({ hasText: content }).waitFor();
    assert((await text.textContent())?.trim() === content);
    assert.equal(await more.count(), 0);
  }
  step = previous;
}

async function readRequests(page: Page, pair: Thread[], lane: number, paged: boolean) {
  // Start the full-page run on a route with no overview directory traffic.
  if (paged) await leave(page);
  const reads = paged ? observeReads(page) : undefined;
  // The overview also renders these same IDs in a RequestTable, without session access.
  const surface = page.locator('.request-page-surface');
  const rows = surface.locator('.request-table tbody tr[data-request-id]');
  assert.equal(await surface.count(), 0);
  const started = performance.now();
  const [[query, dispatched], first] = await Promise.all([
    page.waitForRequest(req => new URL(req.url()).pathname === '/internal/v1/requests/query' && req.method() === 'POST')
      .then(req => [req, performance.now()] as const),
    rows.first().waitFor().then(() => performance.now()),
    page.locator('.app-navigation a[href="/requests"]').click(),
  ]);
  const filter = query.postDataJSON();
  assert.equal(filter.limit, 100);
  assert.equal(filter.paged, true);
  assert.equal(filter.tenant_external_id, owner(pair[0]!));
  assert.deepEqual(filter.ast.conditions, []);
  const response = await query.response();
  assert(response?.ok());
  const result = await response.json();
  assert.equal(new URL(page.url()).pathname, '/requests');
  assert(first >= dispatched);
  const timings = { firstRowMs: Math.round(first - started), queryToRowMs: Math.round(first - dispatched) };
  if (reads) {
    step = 'full-page';
    evidence({ phase: 'paged_list', lane, ...timings, rows: result.requests.length, status: response.status() });
    return { ...timings, ...await checkPages(page, pair, result, reads, readTurn) };
  }
  const ids = pair.flatMap(t => t.turns.map(turn => turn.id)).sort();
  assert.deepEqual(result.requests.map((r: { request_id: string }) => r.request_id).sort(), ids);
  assert.equal(result.next_cursor, null);
  assert.deepEqual((await rows.evaluateAll(all => all.map(r => r.getAttribute('data-request-id')))).sort(), ids);
  evidence({ phase: 'browser_list', lane, ...timings, rows: ids.length, status: response.status() });
  const measurements = [];
  for (const t of pair) {
    step = 'open-history';
    const [older, latest] = t.turns;
    const row = surface.locator(`.request-table tr[data-request-id="${latest!.id}"]`);
    assert.equal(await row.locator('.request-session-identity code').getAttribute('title'), t.thread);
    const dialog = page.getByRole('dialog', { name: 'Conversation history', exact: true });
    const click = performance.now();
    await row.getByRole('button', { name: 'Conversation history', exact: true }).click();
    await dialog.waitFor();
    const openMs = elapsed(click);
    step = 'thread-tokens';
    await dialog.locator('.session-usage').getByText(t.thread, { exact: true }).waitFor();
    await dialog.getByText('Confirmed thread tokens: 6', { exact: true }).waitFor();
    await dialog.getByText('Input 4 (including cache) · Output 2', { exact: true }).waitFor();
    await dialog.getByText(/Linked: 2 · Counted: 2$/).waitFor();
    const tokensMs = elapsed(click);
    await readTurn(dialog, latest!);
    const latestMs = elapsed(click);
    step = 'thread-index';
    await dialog.getByRole('button', { name: 'View whole thread history', exact: true }).click();
    const prev = dialog.getByRole('button', { name: 'Previous request', exact: true });
    await prev.waitFor();
    assert.deepEqual(await dialog.locator('select option').evaluateAll(options => options.map(o => o.getAttribute('value'))),
      [older!.id, latest!.id]);
    await prev.click();
    await readTurn(dialog, older!);
    measurements.push({ label: t.label, openMs, tokensMs, latestMs, bothMs: elapsed(click), tokens: 6 });
    await dialog.getByRole('button', { name: 'Close', exact: true }).click();
    await dialog.waitFor({ state: 'hidden' });
  }
  return { ...timings, measurements };
}

export async function verifyBrowser(oidc: Oidc, old: Thread[], fresh: Thread[], paged = false,
  live?: (page: Page) => Promise<void>) {
  let lane = 0;
  const count = paged ? 1 : old.length;
  const start = oidc.receipts.length;
  try {
    const browser = await chromium.launch({ headless: true, executablePath: chromium.executablePath(),
      env: { HOME: oidc.chromiumHome, PATH: process.env.PATH!, LANG: 'en_US.UTF-8' } });
    try {
      for (; lane < count; lane++) {
        const pair = live ? [old[lane]!] : [old[lane]!, fresh[lane]!];
        await verifyTenant(browser, oidc, lane, pair, live ? undefined : old[(lane + 1) % old.length], paged, live);
      }
      for (const path of ['/authorize', '/token']) assert.equal(oidc.receipts.slice(start).filter(r => r.path === path).length, count);
    } finally { await browser.close(); }
  } catch (err) {
    evidence({ phase: 'browser_failure', lane, step, timeout: err instanceof Error && err.name === 'TimeoutError',
      frame: err instanceof Error ? err.stack?.match(/(?:browser|paged|live)\.ts:\d+:\d+/)?.[0] : null,
      authorize: oidc.receipts.filter(r => r.path === '/authorize').length,
      exchange: oidc.receipts.filter(r => r.path === '/token').length });
    throw new Error(`browser failed at ${step}`);
  }
}
