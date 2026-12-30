// Only the disposable PG16 and the signed, loopback OIDC application in relay.ts.
import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual, promisify } from 'node:util';
import type { Page, Route } from '../../../web/node_modules/playwright/index.d.ts';

const pg = ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
  '-U', 'token_center', '-d', 'token_center_test', '-c'];
const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
const alias = 'Synthetic browser client', source = 'synthetic-browser-grant';
type Receipt = { key_id: string; account_id: string; key: string };
export { alias, source, pg, uuid, check, persisted, type Receipt };

function check(sql: string) {
  return execFileSync('docker', [...pg, `BEGIN READ ONLY; SET LOCAL statement_timeout='1s';
    SELECT ${sql}; ROLLBACK;`], { timeout: 2500, stdio: 'pipe' }).toString().trim() === 't';
}

// Match create_key_with_source's transaction lock, not a whole table. Require an
// actual waiter blocked by this backend; abort automatically even on browser failure.
async function contendedCreate(route: Route, tenant: string, attempt: string) {
  const lock = `hashtextextended('${tenant}:${attempt}', 734627102948312)`;
  const held = promisify(execFile)('docker', [...pg, `BEGIN;
    SET LOCAL statement_timeout='5s'; SET LOCAL idle_in_transaction_session_timeout='6s';
    SET LOCAL application_name='synthetic-${attempt}';
    SELECT pg_advisory_xact_lock(${lock});
    DO $$ BEGIN LOOP
      EXIT WHEN EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted
        AND pg_backend_pid()=ANY(pg_blocking_pids(pid)));
      PERFORM pg_sleep(0.025);
    END LOOP; END $$; ROLLBACK;`], { timeout: 8000 }).then(() => true, () => false);
  const until = performance.now() + 3000;
  while (!check(`EXISTS (SELECT FROM pg_locks JOIN pg_stat_activity USING(pid)
    WHERE application_name='synthetic-${attempt}' AND locktype='advisory' AND granted)`)) {
    assert(performance.now() < until);
    await delay(50);
  }
  await route.continue();
  return held;
}

function persisted(tenant: string, group: string, issued: Receipt, attempt: string, grant = '', status = 'active') {
  // Check the first commit before replay as well as every subsequent mutation.
  // The initial credit is keyed; an account grant deliberately has no key_id.
  assert(check(`EXISTS (
    SELECT FROM tenants t JOIN principals p ON p.tenant_id=t.id
    JOIN credit_accounts a ON a.tenant_id=t.id AND a.principal_id=p.id
    JOIN key_records k ON k.tenant_id=t.id AND k.principal_id=p.id AND k.account_id=a.id
    WHERE t.external_id='${tenant}' AND p.external_id='${alias}' AND k.alias='${alias}'
      AND k.id='${issued.key_id}' AND a.id='${issued.account_id}' AND k.status='${status}'
      AND k.creation_source='manual' AND k.provisioning_idempotency_key='${attempt}'
      AND (SELECT count(*) FROM key_records WHERE tenant_id=t.id AND
        (alias='${alias}' OR principal_id=p.id OR provisioning_idempotency_key='${attempt}'))=1
      AND (SELECT count(*) FROM credit_accounts WHERE principal_id=p.id)=1
      AND k.credential_generation=1 AND (SELECT count(*) FROM key_credentials WHERE key_id=k.id)=1
      AND (SELECT count(*)=1 AND bool_and(route_group_id='${group}' AND model_route_id IS NULL AND tenant_id=t.id)
        FROM routing_grants WHERE key_id=k.id)
      AND a.currency='USD' AND a.available_micros=${grant ? 3000000 : 1000000} AND a.reserved_micros=0
      AND (SELECT count(*)=${grant ? 2 : 1} AND bool_and(kind='grant' AND currency='USD')
        AND count(*) FILTER (WHERE source='initial' AND key_id=k.id AND amount_micros=1000000)=1
        AND count(*) FILTER (WHERE source='${source}' AND key_id IS NULL AND amount_micros=2000000
          AND idempotency_key='${grant}')=${grant ? 1 : 0}
        FROM ledger_entries WHERE account_id=a.id))`));
}

export async function credentialWrites(page: Page, origin: string, tenant: string, group: { id: string; name: string },
  catalog: (key: Receipt, suspended: boolean) => Promise<void>, mark: (stage: string) => void) {
  assert(tenant.startsWith('relay-') && uuid.test(tenant.slice(6)) && uuid.test(group.id));
  const keys = '/internal/v1/keys';
  let attempt = '', grant = '', action = '', rejected = 0, posts = 0, patches = 0;
  let first!: Receipt, draft: unknown, blocking: Promise<boolean> | undefined;
  const arm = (value: string) => { mark(value); action = value; };
  // More specific than the read-only context handler. Allow exactly one armed
  // mutation at a time, from this cookie session to this synthetic tenant only.
  await page.route(url => url.origin === origin && /^\/internal\/v1\/(keys|accounts)(\/|$)/.test(url.pathname), async route => {
    const req = route.request();
    if (req.method() === 'GET' || req.method() === 'HEAD') return route.fallback();
    const { pathname, search } = new URL(req.url());
    const step = action;
    action = '';
    try {
      assert(step && !search && !req.headers().authorization && req.frame() === page.mainFrame()
        && new URL(req.frame().url()).origin === origin);
      const body = req.postDataJSON(), id = req.headers()['idempotency-key'];
      if (step === 'issue' || step === 'replay') {
        assert(pathname === keys && req.method() === 'POST' && id && uuid.test(id));
        assert(body.tenant_external_id === tenant && body.alias === alias && body.principal_external_id === alias
          && body.currency === 'USD' && body.initial_balance === '1' && body.creation_source === 'manual'
          && isDeepStrictEqual(body.route_ids, []) && isDeepStrictEqual(body.route_group_ids, [group.id]));
        posts++;
        if (step === 'issue') {
          draft = body;
          attempt = id;
          blocking = contendedCreate(route, tenant, attempt);
          await blocking;
          return;
        }
        assert(id === attempt && isDeepStrictEqual(body, draft));
      } else if (step === 'grant') {
        assert(pathname === `/internal/v1/accounts/${first.account_id}/grants` && req.method() === 'POST'
          && id && uuid.test(id) && id !== attempt && !grant && isDeepStrictEqual(body, { amount: '2', source }));
        grant = id;
      } else {
        assert(pathname === `${keys}/${first.key_id}/status` && req.method() === 'PATCH'
          && step === ['suspended', 'active'][patches] && isDeepStrictEqual(body, { status: step }));
        patches++;
      }
      await route.continue();
    } catch {
      rejected++;
      await route.abort().catch(() => {});
    }
  });

  await page.locator('.app-navigation a[href="/credentials"]').click();
  const form = page.locator('.create-journey');
  await form.locator(':scope > .journey-heading [data-workspace-toggle]').click();
  const name = form.locator('#root_alias'), submit = form.locator('button[type="submit"]');
  await name.fill(alias);
  await form.locator('#root_initial_balance').fill('1');
  await form.getByRole('combobox', { name: 'Model groups', exact: true }).fill(group.name);
  await page.getByRole('option').filter({ hasText: group.name }).click();
  await form.locator('.credential-route-preview').getByText(`Grant source: ${group.name}`).waitFor();
  // Chromium itself makes the authenticated HTTPS request. Intercept only the
  // reply, never proxy the browser cookie through a separate HTTP client.
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: origin + keys, requestStage: 'Response' }] });
  cdp.once('Fetch.requestPaused', async ({ requestId, request, responseStatusCode }) => {
    if (responseStatusCode !== 201 || request.method !== 'POST' || request.url !== origin + keys) {
      rejected++;
      mark(`issue-http-${responseStatusCode ?? 0}`);
      await cdp.send('Fetch.continueRequest', { requestId }).catch(() => {});
      return;
    }
    try {
      mark('lock-wait');
      assert(await blocking);
      const { body, base64Encoded } = await cdp.send('Fetch.getResponseBody', { requestId });
      first = JSON.parse(base64Encoded ? Buffer.from(body, 'base64').toString('utf8') : body);
      assert(uuid.test(first.key_id) && uuid.test(first.account_id) && typeof first.key === 'string' && first.key);
      mark('initial-commit');
      persisted(tenant, group.id, first, attempt);
      mark('lost-receipt');
    } catch { rejected++; }
    await cdp.send('Fetch.failRequest', { requestId, errorReason: 'Failed' }).catch(() => { rejected++; });
  });
  arm('issue');
  await submit.click();
  await form.getByText(/Could not confirm whether the credential was created/).waitFor();
  await cdp.detach();
  assert(first && !rejected && posts === 1 && await name.inputValue() === alias && await submit.isEnabled());
  assert.equal(await page.locator('.one-time').count(), 0);
  const receipt = (path: string, method = 'POST') =>
    page.waitForResponse(r => r.url() === origin + path && r.request().method() === method);
  arm('replay');
  const [replay] = await Promise.all([receipt(keys), submit.click()]);
  assert(replay.status() === 201 && isDeepStrictEqual(await replay.json(), first));
  assert(await page.locator('.one-time code').textContent() === first.key);
  persisted(tenant, group.id, first, attempt);
  await catalog(first, false);
  page.once('dialog', dialog => dialog.accept());
  await page.locator('.one-time-close').click();
  await page.locator('.one-time').waitFor({ state: 'hidden' });
  const row = page.getByRole('group', { name: alias, exact: true });
  await row.getByRole('button', { name: 'Grant credit', exact: true }).click();
  await form.getByRole('textbox', { name: /Grant amount/ }).fill('2');
  await form.getByRole('textbox', { name: 'Grant source' }).fill(source);
  await form.getByRole('button', { name: 'Confirm grant' }).click();
  const dialog = page.getByRole('dialog').filter({ hasText: alias });
  arm('grant');
  const [credit] = await Promise.all([receipt(`/internal/v1/accounts/${first.account_id}/grants`),
    dialog.getByRole('button', { name: 'Confirm and continue' }).click()]);
  assert(credit.status() === 201 && Number((await credit.json()).granted) === 2 && grant);
  await page.getByText('Credit granted', { exact: true }).waitFor();
  persisted(tenant, group.id, first, attempt, grant);

  // Keep suspended items visible. Reload each time to exclude optimistic state.
  for (const status of ['suspended', 'active']) {
    const suspended = status === 'suspended';
    arm(status);
    const [change] = await Promise.all([receipt(`${keys}/${first.key_id}/status`, 'PATCH'),
      row.getByRole('button', { name: suspended ? 'Suspend credential' : 'Resume credential' }).click()]);
    assert(change.status() === 200 && isDeepStrictEqual(await change.json(), { key_id: first.key_id, status }));
    persisted(tenant, group.id, first, attempt, grant, status);
    await catalog(first, suspended);
    await page.reload({ waitUntil: 'domcontentloaded' });
    await page.getByRole('combobox', { name: 'Status', exact: true }).selectOption('all');
    await row.locator('.status').filter({ hasText: suspended ? /^Suspended$/ : /^Active$/ }).waitFor();
  }
  assert.deepEqual([posts, patches, rejected, action], [2, 2, 0, '']);
  return { posts, patches, rejected, lockWait: true, replay: true, ledgerGrants: 2, authorized: true };
}
