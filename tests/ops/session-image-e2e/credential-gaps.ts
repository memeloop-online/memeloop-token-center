// Optional gap batch, never a substitute for the relay/issuance run.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { evidence, HttpFailure, keyPolicy, object, type client } from '../image-e2e/image-contract.ts';
import { alias, check, persisted, pg, source, uuid, type Receipt } from './credential.ts';
import type { Page } from '../../../web/node_modules/playwright/index.d.ts';

type Http = ReturnType<typeof client>;
type Row = Record<string, any>;
const keys = '/internal/v1/keys', notice = 'Last database failure:';
// Match the signed suite's provider_incomplete and invalid stream fixtures.
export function gapStream(body: Row) {
  const known = body.input === 'known';
  assert(body.stream && (known || body.input === 'unknown') && body.max_output_tokens === 32);
  const id = `resp-${randomUUID()}`;
  const terminal = known ? 'incomplete' : 'completed';
  const response = { id, object: 'response', status: terminal, error: null,
    incomplete_details: known ? { reason: 'max_output_tokens' } : null,
    output: [{ id: `msg-${randomUUID()}`, type: 'message', status: 'completed', role: 'assistant',
      content: [{ type: 'output_text', text: 'delivered output', annotations: [] }] }],
    usage: known ? { input_tokens: 3, output_tokens: 7, total_tokens: 10 } : { input_tokens: 1, output_tokens: -1 } };
  return [{ type: 'response.created', response: { id } }, { type: 'response.output_text.delta', delta: 'delivered output' },
    { type: `response.${terminal}`, response }].map(event => `data: ${JSON.stringify(event)}\n\n`).join('') + 'data: [DONE]\n\n';
}

const status = (page: Page) => page.evaluate(async () => {
  const r = await fetch('/ui-assets/service-status', { cache: 'no-store', redirect: 'error' });
  const body = await r.json();
  if (!r.ok || body.checks?.database !== 'ok' || r.headers.get('cache-control') !== 'no-store') throw Error();
  return { write: body.checks.database_write, incident: body.last_database_error };
});

// One SQLSTATE injection, only for this issuance, in the job's disposable PG.
// No filling disks, changing server settings, restarting services or faking HTTP.
async function recover(page: Page, http: Http, tenant: string, group: string) {
  assert.equal(process.env.RUNNER_ENVIRONMENT, 'github-hosted');
  assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/isolated-account-browser-1230');
  assert.equal(process.env.MTC_CREDENTIAL_GAPS, '1');
  const attempt = randomUUID();
  const create = () => http.request(keys, 'POST', { tenant_external_id: tenant, principal_external_id: alias,
    alias, currency: 'USD', initial_balance: '1', creation_source: 'manual', route_ids: [], route_group_ids: [group],
    // A previous response may still own its slot until asynchronous settlement.
    policy: { ...keyPolicy, enforcement_mode: 'prepaid', max_concurrency: 3 } }, undefined, 8000, attempt);
  const ddl = (sql: string) => execFileSync('docker', [...pg, `BEGIN; SET LOCAL statement_timeout='2s';
    ${sql} COMMIT;`], { timeout: 5000, stdio: 'pipe' });
  // Login is a real operator-session write. A failed credential transaction must fence it.
  assert.deepEqual(await status(page), { write: 'recently_verified', incident: null });
  ddl(`CREATE FUNCTION fixture_issue_53100() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'fixture' USING ERRCODE='53100'; END $$;
    CREATE TRIGGER fixture_issue_53100 BEFORE INSERT ON key_records FOR EACH ROW
    WHEN (NEW.provisioning_idempotency_key='${attempt}') EXECUTE FUNCTION fixture_issue_53100();`);
  try {
    await assert.rejects(create(), e => e instanceof HttpFailure && e.status === 503);
  } finally {
    ddl('DROP TRIGGER fixture_issue_53100 ON key_records; DROP FUNCTION fixture_issue_53100();');
  }
  assert(check(`NOT EXISTS (SELECT FROM key_records WHERE provisioning_idempotency_key='${attempt}')
    AND NOT EXISTS (SELECT FROM principals WHERE external_id='${alias}')`));
  const failed = await status(page);
  assert(failed.write === 'unknown' && failed.incident?.code === 'database_storage_full'
    && Number.isSafeInteger(failed.incident.observed_at));
  await page.reload({ waitUntil: 'domcontentloaded' });
  await page.getByText(/Database reads are working now/).waitFor();
  const history = page.getByText(/The database reported full storage at that time/);
  await history.waitFor();
  assert.equal(await history.locator('time').getAttribute('datetime'), new Date(failed.incident.observed_at * 1000).toISOString());
  assert.deepEqual(await status(page), failed);
  const created = await create();
  const key = object(created.raw) as Receipt;
  assert(created.status === 201 && uuid.test(key.key_id) && uuid.test(key.account_id) && key.key);
  persisted(tenant, group, key, attempt);
  assert.deepEqual(await status(page), { ...failed, write: 'recently_verified' });
  await page.getByRole('button', { name: 'Refresh status', exact: true }).click();
  await page.getByText(notice, { exact: false }).waitFor({ state: 'hidden' });
  evidence({ phase: 'gaps', stage: 'write', writeRecovery: true });
  return { key, attempt };
}

// Only the first credit may mutate the account. Never replace the UI's retry
// UUID with the first one: that would silently test a different client.
async function grantLoss(page: Page, tenant: string, group: string, key: Receipt, attempt: string) {
  // The workflow verifies the signed tuple before starting the service. Never
  // choose the legacy path by looking for a missing button on a newer build.
  const legacy = process.env.SOURCE === '819ebf0847b7519fa769f51689018446d645ef68'
    && process.env.FORMAL === '52702869755'
    && process.env.DIGEST === 'sha256:9da7ee787637d6838c53223d793060da67241611355eebf008d47f0f33f918f5';
  const url = new URL(`/internal/v1/accounts/${key.account_id}/grants`, page.url()).href;
  await page.locator('.app-navigation a[href="/credentials"]').click();
  const row = page.getByRole('group', { name: alias, exact: true });
  await row.getByRole('button', { name: 'Grant credit', exact: true }).click();
  const form = page.locator('.create-journey');
  await form.getByRole('textbox', { name: /Grant amount/ }).fill('2');
  await form.getByRole('textbox', { name: 'Grant source' }).fill(source);
  let grant = '', armed = false, calls = 0, blocked = 0, lost = false, changed = false;
  await page.route(url, async route => {
    const req = route.request(), id = req.headers()['idempotency-key'];
    if (!armed || req.frame() !== page.mainFrame() || req.headers().authorization || req.method() !== 'POST'
      || !id || !uuid.test(id) || id === attempt || !isDeepStrictEqual(req.postDataJSON(), { amount: '2', source })) {
      blocked++;
      return route.abort();
    }
    armed = false;
    calls++;
    if (!grant) grant = id;
    else if (id !== grant) { changed = true; return route.abort(); }
    await route.continue();
  });
  const normal = form.getByRole('button', { name: 'Confirm grant', exact: true });
  const previous = form.getByRole('button', { name: 'Retry previous grant', exact: true });
  const issueNew = form.getByRole('button', { name: 'Issue as a new grant', exact: true });
  const dialog = page.getByRole('dialog').filter({ hasText: alias });
  const confirm = async (retry: boolean) => {
    const replay = retry && !legacy;
    if (replay) {
      await form.getByText(/Could not confirm whether credit was granted/).waitFor();
      await issueNew.waitFor();
      assert.equal(await normal.count(), 0);
      // Inspect the distinct operation without ever arming a second grant.
      await issueNew.click();
      const warning = await dialog.locator('p').innerText();
      assert(warning.includes('Issue as a new grant') && warning.includes('may already have been credited'));
      await dialog.getByRole('button', { name: 'Cancel', exact: true }).click();
      await dialog.waitFor({ state: 'hidden' });
      assert.deepEqual([armed, calls, blocked], [false, 1, 0]);
    } else {
      await normal.waitFor();
      assert.equal(await previous.count() + await issueNew.count(), 0);
    }
    await (replay ? previous : normal).click();
    const prompt = await dialog.locator('p').innerText();
    assert.equal(prompt.includes('Retry previous grant'), replay);
    assert(!prompt.includes('Issue as a new grant') && prompt.includes(source) && prompt.includes('2 USD'));
    armed = true;
    await dialog.getByRole('button', { name: 'Confirm and continue', exact: true }).click();
  };
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: url, requestStage: 'Response' }] });
  cdp.once('Fetch.requestPaused', async ({ requestId, request, responseStatusCode }) => {
    try {
      assert(request.method === 'POST' && request.url === url && responseStatusCode === 201 && grant);
      persisted(tenant, group, key, attempt, grant);
      lost = true;
    } catch { blocked++; }
    await cdp.send('Fetch.failRequest', { requestId, errorReason: 'Failed' }).catch(() => { blocked++; });
  });
  await confirm(false);
  await form.locator('.notice.error').waitFor();
  await cdp.detach();
  assert(lost && !blocked && calls === 1);
  const [retry] = await Promise.all([page.waitForRequest(r => r.url() === url && r.method() === 'POST'), confirm(true)]);
  const reply = await retry.response();
  assert.deepEqual([calls, blocked, armed], [2, 0, false]);
  if (changed) assert(!reply && retry.failure());
  else {
    assert(reply?.status() === 201 && (await reply.json()).granted === '2');
    await page.getByText('Credit granted', { exact: true }).waitFor();
    await previous.waitFor({ state: 'hidden' });
  }
  persisted(tenant, group, key, attempt, grant);
  await page.unroute(url);
  return changed ? 'new-key-blocked-before-send' : 'same-key-one-credit';
}

async function traffic(http: Http, key: Receipt, model: string) {
  // At one synthetic micro per input/output token: 3 and 10 charged, unknown never charged.
  const ids: string[] = [];
  for (const input of ['ok', 'known', 'unknown']) {
    const chat = input === 'ok';
    const r = await http.request(chat ? '/v1/chat/completions' : '/v1/responses', 'POST',
      chat ? { model, messages: [{ role: 'user', content: 'synthetic' }], stream: false, max_tokens: 8 }
        : { model, stream: true, input, max_output_tokens: 32 }, key.key, 12000);
    const id = r.headers.get('x-mtc-request-id');
    assert(r.status === 200 && id && uuid.test(id) && !ids.includes(id));
    if (!chat) assert(r.raw.includes('delivered output'));
    ids.push(id);
  }
  const [ok, known, unknown] = ids;
  const deadline = performance.now() + 20000;
  do {
    if (check(`EXISTS (SELECT FROM conversation_projection_outbox WHERE request_id='${ok}'
        AND key_id='${key.key_id}' AND projected_at IS NOT NULL AND statistics_outcome='session_body')
      AND (SELECT count(*)=2 AND sum(amount_micros)=-13 FROM ledger_entries
        WHERE account_id='${key.account_id}' AND kind='usage')
      AND (SELECT count(*)=2 AND sum(amount_micros)=13 FROM key_budget_usage_events
        WHERE account_id='${key.account_id}')
      AND (SELECT count(*)=3 AND count(DISTINCT r.id)=3 AND count(DISTINCT u.id)=3 AND count(*) FILTER (WHERE
        (SELECT count(*)=1 AND bool_and(e.status_code=o.status_code AND e.error_code IS NOT DISTINCT FROM o.error_code)
          FROM request_events e WHERE e.request_id=r.id AND e.tenant_id=r.tenant_id
          AND e.key_id=r.key_id AND e.event_kind='finished')
        AND o.status_code=x.status_code AND o.error_code IS NOT DISTINCT FROM x.error_code
        AND NOT EXISTS (SELECT FROM metered_usage_projection_outbox WHERE reservation_id=u.id)
        AND CASE WHEN x.amount IS NULL THEN
          r.completed_at IS NULL AND r.usage_basis IS NULL
          AND u.status='reserved' AND u.reserved_micros>0 AND u.actual_micros IS NULL AND u.settled_at IS NULL
          AND p.state='pending' AND p.unknown_reason='authoritative_usage_unavailable'
          AND p.cost_micros IS NULL AND p.receipt_id IS NULL AND p.receipt_digest IS NULL
          -- Wait for the failure placeholder. Its numeric zeros are not a financial receipt.
          AND f.status_class='failure' AND f.error_code=o.error_code AND f.cost_micros=0
          AND f.input_tokens=0 AND f.output_tokens=0 AND f.cached_input_tokens=0 AND f.cache_write_tokens=0
          AND NOT EXISTS (SELECT FROM key_budget_usage_events WHERE reservation_id=u.id)
          AND NOT EXISTS (SELECT FROM ledger_entries WHERE source=u.id)
          AND a.reserved_micros=u.reserved_micros AND b.reserved_micros=u.reserved_micros
          AND a.available_micros+a.reserved_micros=3000000-13 AND b.settled_lifetime_micros=13
        ELSE u.status='settled' AND u.actual_micros=x.amount AND u.settled_at IS NOT NULL
          AND r.usage_basis='provider_reported' AND r.input_tokens=x.inputs AND r.output_tokens=x.outputs
          AND r.completed_at IS NOT NULL AND r.cost_micros=x.amount AND f.cost_micros=x.amount
          -- Prepaid links the debit and budget event by entry ID, not a metered usage key.
          AND (SELECT count(*)=1 FROM key_budget_usage_events WHERE reservation_id=u.id)
          AND (SELECT count(*)=1 AND bool_and(l.kind='usage' AND l.amount_micros=-x.amount AND l.currency='USD'
            AND l.key_id=r.key_id AND l.account_id=u.account_id AND l.idempotency_key IS NULL
            AND l.created_at=u.settled_at AND v.reservation_id=u.id AND v.key_id=r.key_id
            AND v.account_id=u.account_id AND v.amount_micros=x.amount AND v.settled_at=u.settled_at)
            FROM ledger_entries l LEFT JOIN key_budget_usage_events v ON v.usage_entry_id=l.id
            WHERE l.source=u.id) END)=3
      FROM (VALUES ('${ok}',3,200,NULL,2,1),('${known}',10,502,'upstream_incomplete_response',3,7),
          ('${unknown}',NULL,502,'upstream_invalid_usage',NULL,NULL)) x(id,amount,status_code,error_code,inputs,outputs)
      JOIN request_records r ON r.id=x.id AND r.key_id='${key.key_id}'
      JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id AND u.account_id='${key.account_id}'
        AND u.enforcement_mode='prepaid'
      JOIN credit_accounts a ON a.id=u.account_id AND a.tenant_id=r.tenant_id AND a.currency='USD'
      JOIN key_budget_state b ON b.key_id=r.key_id
      JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
        AND o.key_id=r.key_id AND o.tenant_id=r.tenant_id AND o.reservation_id=u.id AND o.account_id=u.account_id AND o.completed_at IS NOT NULL
      LEFT JOIN pending_proxy_settlements p ON p.request_id=r.id AND p.reservation_id=u.id
        AND p.tenant_id=r.tenant_id AND p.key_id=r.key_id AND p.account_id=u.account_id
      JOIN request_stats_facts f ON f.request_id=r.id AND f.created_at=r.created_at
        AND f.tenant_id=r.tenant_id AND f.key_id=r.key_id)`)) return { ok, known, unknown };
    await delay(350);
  } while (performance.now() < deadline);
  assert.fail('terminal reconciliation');
}

async function pages(page: Page, http: Http, tenant: string, key: Receipt, ids: Awaited<ReturnType<typeof traffic>>) {
  const path = '/internal/v1/requests/query';
  const start = performance.now();
  const [response] = await Promise.all([
    page.waitForResponse(r => new URL(r.url()).pathname === path && r.request().method() === 'POST'),
    page.locator('.app-navigation a[href="/requests"]').click(),
  ]);
  const query = response.request().postDataJSON(), full = await response.json();
  assert(response.ok() && query.tenant_external_id === tenant && query.limit === 100 && query.paged
    && !query.before_id && !query.before_created_at && full.next_cursor === null);
  assert.deepEqual(query.ast.conditions, []);
  const rows = page.locator('.request-page-surface .request-table tr[data-request-id]');
  await rows.nth(2).waitFor();
  const firstMs = Math.round(performance.now() - start);
  const expected = [ids.unknown, ids.known, ids.ok];
  const matches = (items: Row[], order: string[], self = false) => {
    assert.deepEqual(items.map(item => item.request_id), order);
    for (const r of items) {
      assert(Number.isSafeInteger(r.created_at));
      if (self) assert(r.credential_identity == null);
      else assert(r.credential_identity.key_id === key.key_id && r.credential_identity.tenant_external_id === tenant);
      if (r.request_id === ids.unknown) {
        assert(r.status_code === 502 && r.error_code === 'upstream_invalid_usage' && r.completed_at === null
          && r.cost === null && r.usage.tokens === null && r.operational_terminal.financial_state === 'unknown');
      } else {
        const bad = r.request_id === ids.known;
        assert(r.completed_at > 0 && r.status_code === (bad ? 502 : 200)
          && r.error_code === (bad ? 'upstream_incomplete_response' : null)
          && r.usage_basis === 'provider_reported' && r.usage.tokens.input_tokens === (bad ? 3 : 2)
          && r.usage.tokens.output_tokens === (bad ? 7 : 1)
          && r.cost === (bad ? '0.00001' : '0.000003') && r.currency === 'USD');
      }
    }
  };
  matches(full.requests, expected);
  assert.deepEqual(await rows.evaluateAll(rr => rr.map(r => r.getAttribute('data-request-id'))), expected);
  // Both streams failed. Only the one without authoritative usage is unsettled.
  assert.deepEqual(await rows.locator('.request-outcome small').allTextContents(), ['502', '502', '200']);
  const costs = rows.locator('.request-cost-cell .request-value-info');
  assert.deepEqual(await costs.evaluateAll(nodes => nodes.map(n => n.getAttribute('aria-label'))),
    ['Awaiting settlement', null, null]);
  const [pending, ...settled] = await costs.allTextContents();
  assert(pending === '—' && settled.every(text => text.trim() && text !== '—'));
  const read = (body: Row) => page.evaluate(async ({ path, body }) => {
    const start = performance.now();
    const r = await fetch(path, { method: 'POST', body: JSON.stringify(body), headers: { 'content-type': 'application/json' },
      cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(5000) });
    const data = r.ok ? await r.json() : null;
    return { data, status: r.status, ms: Math.round(performance.now() - start) };
  }, { path, body });
  const first = await read({ ...query, limit: 2 });
  matches(first.data.requests, expected.slice(0, 2));
  const cursor = { before_created_at: full.requests[1].created_at, before_id: ids.known };
  assert.deepEqual(first.data.next_cursor, cursor);
  const second = await read({ ...query, limit: 2, ...cursor });
  matches(second.data.requests, [ids.ok]);
  assert.equal(second.data.next_cursor, null);
  assert.equal((await read({ ...query, tenant_external_id: `other-${randomUUID()}` })).status, 403);
  const self = async (suffix: string) =>
    JSON.parse((await http.request(`/self/v1/${suffix}`, 'GET', undefined, key.key, 5000)).raw.toString('utf8'));
  matches(await self('requests?limit=2'), expected.slice(0, 2), true);
  matches(await self(`requests?limit=2&before_created_at=${cursor.before_created_at}&before_id=${cursor.before_id}`), [ids.ok], true);
  const { summary, key_id } = await self('stats?limit=50');
  // stats.rs suppresses the whole currency subtotal when any member has
  // unknown cost. The two exact known charges are reconciled separately above.
  assert(key_id === key.key_id && summary.total_requests === 3 && summary.successful_requests === 1
    && summary.failed_requests === 2 && summary.pending_requests === 0 && summary.input_tokens === 5
    && summary.output_tokens === 8 && summary.total_cost === null && summary.costs.length === 0);
  const then = performance.now();
  const directory = await self('sessions?limit=100');
  const sessionsMs = Math.round(performance.now() - then);
  const confirmed = full.requests.find((r: Row) => r.request_id === ids.ok).session_context;
  assert(confirmed?.association === 'confirmed' && uuid.test(confirmed.session_id));
  assert(directory.next_cursor === null && directory.sessions.some((s: Row) => s.session_id === confirmed.session_id)
    && new Set(directory.sessions.map((s: Row) => s.session_id)).size === directory.sessions.length
    && directory.sessions.every((s: Row) => s.key_id === key.key_id && (s.unlinked === true
      ? s.cluster_id === null && s.session_id === `unlinked:${key.key_id}`
      : s.unlinked === false && uuid.test(s.session_id) && s.cluster_id === s.session_id)));
  return { firstMs, secondMs: second.ms, sessionsMs, rows: full.requests.length, unknown: 1, knownFailure: 1 };
}

export async function gaps(page: Page, http: Http, tenant: string, group: string, model: string, mark: (step: string) => void) {
  mark('write-fence');
  const { key, attempt } = await recover(page, http, tenant, group);
  mark('grant-loss');
  const grant = await grantLoss(page, tenant, group, key, attempt);
  evidence({ phase: 'gaps', stage: 'grant', grant });
  mark('terminal');
  const ids = await traffic(http, key, model);
  mark('pagination');
  return pages(page, http, tenant, key, ids);
}
