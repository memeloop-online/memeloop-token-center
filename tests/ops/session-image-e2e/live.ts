// One real write, with a separate read-only Chromium identity. No UI response stubs.
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import type { Page, Request } from '../../../web/node_modules/playwright/index.d.ts';
import { evidence } from '../image-e2e/image-contract.ts';
import { createObjectProxy } from '../image-e2e/object_proxy.ts';
import { liveStep, readTurn, type Oidc } from './browser.ts';
import type { Thread, Turn } from './mixed.ts';
import { leave, observeReads } from './paged.ts';

const nav = '.app-navigation a[href="/requests"]';
const list = '/internal/v1/requests/query';
const elapsed = (start: number) => Math.round(performance.now() - start);
const uuid = /^[a-f0-9-]{36}$/;
const sent = Promise.withResolvers<void>(), reply = Promise.withResolvers<void>();
const publication = Promise.withResolvers<string>(), release = Promise.withResolvers<void>();
let puts = 0, interrupted = false;
const proxy = createObjectProxy({
  async beforePut(path, signal) {
    const match = /\/semantic\/v2\/requests\/([a-f0-9-]{36})\/[1-9]\d*\.json$/.exec(path);
    if (!match) return;
    puts++;
    publication.resolve(match[1]!);
    signal.addEventListener('abort', () => { interrupted = true; }, { once: true });
    await release.promise;
  },
});

const bounded = <T>(work: Promise<T>) => Promise.race([work,
  delay(15_000, undefined, { ref: false }).then((): never => { throw new Error('missing fixture boundary'); })]);

async function observe<T extends { turn: Turn; eof: number }>(page: Page, t: Thread, send: () => Promise<T>,
  history: () => Promise<{ request_id: string; session_context?: { association: string; session_id: string } }[]>) {
  await leave(page);
  // Reuse the read-only login. Prewarm away from the list so the publication
  // barrier never waits for another sign-in or a refresh of the original tab.
  const reader = await page.context().newPage();
  reader.setDefaultTimeout(15_000);
  assert.equal((await reader.goto('/', { waitUntil: 'domcontentloaded' }))?.status(), 200);
  await leave(reader);
  const document = await page.evaluate(() => performance.timeOrigin);
  const reads = observeReads(page);
  const surface = page.locator('.request-page-surface');
  const rows = surface.locator('tbody tr[data-request-id]');
  const [initial] = await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === list),
    page.locator(nav).click(),
  ]);
  const tenant = `image-e2e-${t.fixture.nonce}`;
  const filter = initial.request().postDataJSON();
  assert.equal(filter.tenant_external_id, tenant);
  assert.deepEqual(filter.ast.conditions, []);
  assert.equal(initial.status(), 200);
  assert.deepEqual((await initial.json()).requests, []);
  await surface.locator('[data-request-read-freshness] time').waitFor();
  await surface.locator('.request-live-state.live').waitFor();
  await surface.locator('.request-refresh-slider input').press('Home');
  assert.equal(await surface.locator('.request-refresh-slider input').inputValue(), '0');
  assert.equal(await rows.count(), 0);
  const start = performance.now();
  const running = async () => {
    await bounded(sent.promise);
    await rows.locator('.request-token-pending').waitFor();
    const id = await rows.getAttribute('data-request-id');
    assert(id && uuid.test(id));
    evidence({ phase: 'live_running', visibleMs: elapsed(start), rows: await rows.count() });
    reply.resolve();
    return id;
  };
  try {
    const [result, id] = await Promise.all([send(), running()]);
    assert.equal(result.turn.id, id);
    const row = surface.locator(`tr[data-request-id="${id}"]`);
    await row.locator('.request-token-total > span').filter({ hasText: /^3$/ }).waitFor();
    const terminalMs = elapsed(result.eof);
    assert.equal(await row.locator('.request-token-pending').count(), 0);
    assert.equal(reads.queries.length, 1);
    assert.equal(await page.evaluate(() => performance.timeOrigin), document);
    evidence({ phase: 'live_terminal', sameRow: true, terminalMs, listReads: reads.queries.length });

    // The manifest PUT can precede the independent identity worker's commit.
    // Keep the PUT held and the original tab untouched; read Key history once.
    assert.equal(await bounded(publication.promise), id);
    const keyId = t.fixture.issued.key_id;
    assert(uuid.test(keyId) && uuid.test(t.thread));
    let committedSession = '';
    const requests = await bounded((async () => {
      await until(() => {
        committedSession = sql(`SELECT o.cluster_id FROM conversation_observations o
          JOIN request_records r ON r.id=o.request_id AND r.key_id=o.key_id AND r.conversation_cluster_id=o.cluster_id
          WHERE o.request_id='${id}' AND o.key_id='${keyId}' AND o.explicit_session_id='${t.thread}'`);
        return committedSession !== '';
      });
      assert(uuid.test(committedSession) && puts === 1 && !interrupted);
      return history();
    })());
    assert(requests.length === 1 && requests[0]?.request_id === id);
    const context = requests[0].session_context;
    assert(context?.association === 'confirmed' && context.session_id === committedSession);
    result.turn.session = context.session_id;
    evidence({ phase: 'live_identity', independentlyConfirmed: true, confirmedMs: elapsed(result.eof) });
    const [snapshot] = await Promise.all([
      reader.waitForResponse(r => new URL(r.url()).pathname === list),
      reader.locator(nav).click(),
    ]);
    assert.equal(snapshot.status(), 200);
    assert.equal(snapshot.request().postDataJSON().tenant_external_id, tenant);
    const items = (await snapshot.json()).requests;
    assert.equal(items.length, 1);
    const [item] = items;
    assert(item.request_id === id && item.session_context?.session_id === context.session_id &&
      item.session_context.association === 'confirmed' && item.session_context.captured?.thread_id === t.thread &&
      item.credential_identity?.key_id === t.fixture.issued.key_id && item.credential_identity.tenant_external_id === tenant);
    await recover(reader, t, result.turn, tenant);

    // After the automatic published read, the original live tab still owes
    // the same entry without a reload. Keep billing and disconnect evidence
    // even when this independent product check fails.
    const entry = row.locator(`[data-open-session="${context.session_id}"]`);
    await entry.waitFor().catch(error => { if (error.name !== 'TimeoutError') throw error; });
    const linked = await entry.isVisible() &&
      await row.locator('.request-session-identity code').getAttribute('title') === t.thread &&
      await row.getByRole('button', { name: 'Conversation history', exact: true }).isVisible();
    const sameDocument = await page.evaluate(() => performance.timeOrigin) === document;
    const original = linked && sameDocument && await rows.count() === 1 && reads.queries.length === 1;
    evidence({ phase: 'live_original', linked, sameDocument, listReads: reads.queries.length, original });
    return { ...result, original };
  } finally {
    reply.resolve();
    release.resolve();
    await reader.close();
  }
}

async function recover(page: Page, thread: Thread, turn: Turn, tenant: string) {
  const path = `/internal/v1/sessions/${turn.session}/requests/${turn.id}/semantic-view`;
  const isFirstPage = (url: URL) => url.pathname === path && ![...url.searchParams.keys()].some(k => k.includes('cursor'));
  const seen: string[] = [];
  page.on('request', req => { if (isFirstPage(new URL(req.url()))) seen.push(req.url()); });
  const read = async () => {
    const response = await page.waitForResponse(r => isFirstPage(new URL(r.url())));
    const params = new URL(response.url()).searchParams;
    assert.equal(params.get('tenant_external_id'), tenant);
    assert.equal(params.get('key_id'), thread.fixture.issued.key_id);
    assert.equal(response.status(), 200);
    assert.equal(response.headers()['cache-control'], 'private, no-store');
    return response.json();
  };
  const dialog = page.getByRole('dialog', { name: 'Conversation history', exact: true });
  const hint = dialog.getByText('The archive is still being prepared. Try again later.', { exact: true });
  const [first] = await Promise.all([read(), page.locator(`.request-page-surface tr[data-request-id="${turn.id}"]`)
    .getByRole('button', { name: 'Conversation history', exact: true }).click()]);
  assert(first.status === 'pending' && first.manifest_revision === null && first.instances.length === 0
    && first.coverage.gaps.includes('semantic_publication_pending'));
  await hint.waitFor();
  assert(puts === 1 && !interrupted);
  assert.equal(seen.length, 1);
  evidence({ phase: 'live_pending', pendingVisible: true, realPutHeld: true });
  const next = read();
  const start = performance.now();
  release.resolve();
  const second = await next;
  evidence({ phase: 'live_reread', pendingAgain: second.status === 'pending',
    published: second.status === 'published', rereadMs: elapsed(start) });
  assert(second.status === 'published' && /^[1-9]\d*$/.test(second.manifest_revision) && second.instances.length > 0);
  await hint.waitFor({ state: 'hidden' });
  await dialog.locator('[data-semantic-role=assistant]').waitFor();
  const recoveredMs = elapsed(start);
  // Full text may require expanding the published preview, never a manual retry.
  await readTurn(dialog, turn);
  await dialog.getByText('Confirmed thread tokens: 3', { exact: true }).waitFor();
  assert.equal(seen.length, 2);
  assert(seen[1] === seen[0] && puts === 1 && !interrupted);
  evidence({ phase: 'live_recovered', reads: seen.length, automatic: true, recoveredMs, exactText: true });
  await dialog.getByRole('button', { name: 'Close', exact: true }).click();
  await dialog.waitFor({ state: 'hidden' });
}

const psql = ['image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-U', 'token_center', '-d', 'token_center_test'];
function sql(query: string) {
  const result = spawnSync('docker', ['exec', ...psql, '-c', `BEGIN READ ONLY;
    SET LOCAL statement_timeout='1s'; ${query}; ROLLBACK`], { encoding: 'utf8', timeout: 2000 });
  assert.equal(result.status, 0);
  return result.stdout.trim();
}

async function until(check: () => boolean, start = performance.now()) {
  while (elapsed(start) < 5000) {
    if (check() && elapsed(start) <= 5000) return;
    await delay(100);
  }
  assert.fail('missing browser or database boundary');
}

// No traffic remains except reads of this isolated fixture. Keep the same gate
// closed until both *original* blocked backends have disappeared, not just gone idle.
async function cancelOnLeave(page: Page, watchCancellation: Oidc['watchCancellation']) {
  liveStep('gate');
  await leave(page);
  const document = await page.evaluate(() => performance.timeOrigin);
  const reads = observeReads(page);
  const aborted = new Set<Request>();
  page.on('requestfailed', req => { if (req.failure()?.errorText === 'net::ERR_ABORTED') aborted.add(req); });
  const gate = spawn('docker', ['exec', '-i', '-e', 'PGAPPNAME=live-browser-gate', ...psql],
    { stdio: ['pipe', 'ignore', 'ignore'] });
  const closed = new Promise<number | null>(resolve => gate.once('close', resolve));
  gate.stdin.on('error', () => {}); // exit code checked even on early failure
  const holder = `SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l USING(pid)
    WHERE a.application_name='live-browser-gate' AND a.datname=current_database()
      AND a.state='idle in transaction' AND l.mode='AccessExclusiveLock' AND l.granted
      AND l.relation IN ('session_archive_unlinked_requests'::regclass, 'upstream_accounts'::regclass)
    GROUP BY a.pid HAVING count(*)=2`;
  const transport = watchCancellation();
  let pg: { blockerHeld: boolean; bothAbsent: boolean; requests: string; upstreams: string; sampledMs: number } | null = null;
  try {
    gate.stdin.write(`BEGIN; SET LOCAL lock_timeout='2s'; SET LOCAL idle_in_transaction_session_timeout='30s';
      LOCK TABLE ONLY session_archive_unlinked_requests, ONLY upstream_accounts IN ACCESS EXCLUSIVE MODE;\n`);
    let pid = 0;
    await until(() => {
      pid = Number(sql(holder));
      return Number.isSafeInteger(pid) && pid > 0;
    });
    liveStep('blocked');
    await page.locator(nav).click();
    await page.locator('.request-page-surface').waitFor();
    let pair: [boolean, number][] = [];
    await until(() => {
      pair = JSON.parse(sql(`SELECT coalesce(json_agg(json_build_array(l.relation='upstream_accounts'::regclass,a.pid)), '[]')
        FROM pg_stat_activity a JOIN pg_locks l USING(pid)
        WHERE a.datname=current_database() AND a.state='active' AND a.wait_event_type='Lock'
          AND NOT l.granted AND l.mode='AccessShareLock' AND ${pid}=ANY(pg_blocking_pids(a.pid))
          AND ((l.relation='session_archive_unlinked_requests'::regclass AND a.query LIKE '%operational_completed_at%financial_state%')
            OR (l.relation='upstream_accounts'::regclass AND a.query LIKE '%WITH page AS MATERIALIZED%FROM upstream_accounts a%'))`));
      return pair.length >= 2;
    });
    const pids = pair.map(([, backend]) => backend);
    assert(pair.length === 2 && pair[0]![0] !== pair[1]![0] && pids[0] !== pids[1] && pids.every(Number.isSafeInteger));
    const pending = [reads.queries[0]!, reads.upstreams[0]!];
    assert(pending.every(r => r && !aborted.has(r)));
    assert.deepEqual(pending[0]!.postDataJSON().ast.conditions, []);
    // Keep the original PID absence test. Only the two role states leave this poll.
    const state = (upstream: boolean) => `coalesce((SELECT status FROM observed
      WHERE pid=${pair.find(([role]) => role === upstream)![1]}), 'exited')`;
    const check = `WITH observed AS MATERIALIZED (
      SELECT pid, CASE
        WHEN wait_event_type='Lock' THEN CASE WHEN ${pid}=ANY(pg_blocking_pids(pid)) THEN 'gate-lock' ELSE 'other-lock' END
        WHEN state='idle' THEN 'idle'
        WHEN state LIKE 'idle in transaction%' THEN 'idle-tx'
        WHEN state='active' THEN 'active' ELSE 'unknown' END AS status
      FROM pg_stat_activity WHERE pid IN (${pids.join(',')}))
      SELECT json_build_object('blockerHeld', ((${holder})=${pid}) IS TRUE,
        'bothAbsent', NOT EXISTS(SELECT 1 FROM observed), 'requests', ${state(false)}, 'upstreams', ${state(true)})`;
    liveStep('leave');
    const start = performance.now();
    await leave(page);
    await until(() => pending.every(r => aborted.has(r)), start);
    evidence({ phase: 'live_aborted', pgBlockedBeforeLeave: pair.length, cancelled: pending.length, elapsedMs: elapsed(start) });
    liveStep('pg-exit');
    await until(() => {
      const { blockerHeld, bothAbsent, requests, upstreams } = JSON.parse(sql(check));
      pg = { blockerHeld, bothAbsent, requests, upstreams, sampledMs: elapsed(start) };
      return blockerHeld === true && bothAbsent === true;
    }, start);
    const elapsedMs = elapsed(start);
    liveStep('read-counts');
    assert.equal(await page.evaluate(() => performance.timeOrigin), document);
    assert.equal(reads.queries.length, 1);
    assert.equal(reads.upstreams.length, 1);
    evidence({ phase: 'live_cancel', cancelled: 2, pgExited: 2, blockerHeld: true, elapsedMs, pg, transport: transport() });
  } catch (error) {
    // Capture before releasing the blocker. Never poll again to explain a timeout.
    evidence({ phase: 'browser_failure', step: liveStep(), pg, transport: transport() });
    throw error;
  } finally {
    gate.stdin.end('ROLLBACK;\n');
    assert.equal(await closed, 0);
  }
  liveStep('billing');
}

export const live = process.env.SIGNED_LIVE === 'true' ? {
  async listen() {
    assert.equal(process.env.RUNNER_ENVIRONMENT, 'github-hosted');
    assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/signed-chromium-live-1230');
    await new Promise<void>((resolve, reject) => {
      proxy.once('error', reject);
      proxy.listen(19001, '127.0.0.1', resolve);
    });
    proxy.unref();
  },
  async beforeReply() { sent.resolve(); await bounded(reply.promise); },
  bounded, observe, cancelOnLeave,
  close() { reply.resolve(); release.resolve(); proxy.closeAllConnections(); proxy.close(); },
} : undefined;
