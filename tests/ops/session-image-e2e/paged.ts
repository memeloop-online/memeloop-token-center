// Only the disposable image job: follow the real UI cursors and observe actual HTTP cancellation.
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import type { Locator, Page, Request } from '../../../web/node_modules/playwright/index.d.ts';
import type { Thread, Turn } from './mixed.ts';
import { evidence } from '../image-e2e/image-contract.ts';

const list = '/internal/v1/requests/query';
const directory = '/internal/v1/upstreams';
const resolve = '/internal/v1/sessions/resolve';
const surface = '.request-page-surface';
const nav = '.app-navigation a[href="/requests"]';
type Cursor = { before_id: string; before_created_at: number };
type Result = { requests: Array<{ request_id: string; created_at: number;
  credential_identity: { key_id: string; tenant_external_id: string };
  session_context: { association: string; session_id: string; captured: { thread_id: string } } }>;
  next_cursor: Cursor | null };

export async function leave(page: Page) {
  await page.locator('.app-sidebar .app-account').click();
  await page.locator('.app-main-content[data-route="identity"]').waitFor();
  await page.locator(surface).waitFor({ state: 'detached' });
}

export function observeReads(page: Page) {
  const queries: Request[] = [], upstreams: Request[] = [], totals: Request[] = [];
  page.on('request', r => {
    const path = new URL(r.url()).pathname;
    if (path === list) queries.push(r);
    if (path === directory) upstreams.push(r);
    if (path === resolve) totals.push(r);
  });
  return { queries, upstreams, totals };
}

// Keep each real 200 pending in the HTTPS proxy; never synthesize a response or cancel a request here.
let hold: { release: ReturnType<typeof Promise.withResolvers<void>>; received: string[] } | undefined;
export function responseGate(method: string, path: string, status: number) {
  if (!hold || !((path === list && method === 'POST') || (path === directory && method === 'GET'))) return;
  hold.received.push(`${path}:${status}`);
  return hold.release.promise;
}

async function cancelOnLeave(page: Page, reads: ReturnType<typeof observeReads>) {
  await leave(page);
  const documentStart = await page.evaluate(() => performance.timeOrigin);
  const first = reads.queries.length, previous = reads.upstreams.length;
  const aborted: Request[] = [];
  page.on('requestfailed', req => {
    if (req.failure()?.errorText === 'net::ERR_ABORTED') aborted.push(req);
  });
  const gate = hold = { release: Promise.withResolvers<void>(), received: [] as string[] };
  const until = async (condition: () => boolean) => {
    const start = performance.now();
    while (!condition() && performance.now() - start < 10_000) await delay(25);
    assert(condition());
  };
  try {
    await page.locator(nav).click();
    await page.locator(surface).waitFor();
    await until(() => gate.received.length >= 2);
    assert.deepEqual(gate.received.sort(), [`${list}:200`, `${directory}:200`].sort());
    const pending = [reads.queries[first]!, reads.upstreams[previous]!];
    assert(pending.every(req => req && !aborted.includes(req)));
    assert.deepEqual(pending[0]!.postDataJSON(), reads.queries[0]!.postDataJSON());
    await leave(page);
    await until(() => pending.every(r => aborted.includes(r)));
    assert.equal(await page.evaluate(() => performance.timeOrigin), documentStart);
    assert.equal(reads.queries.length, first + 1);
    assert.equal(reads.upstreams.length, previous + 1);
    assert.equal(gate.received.length, 2);
  } finally {
    hold = undefined;
    gate.release.resolve();
  }
}

// WindowedTableBody mounts only a subset. Use the same keyboard path as the browser contracts.
async function checkWindow(table: Locator, expected: Turn[]) {
  const focused = table.locator('tbody tr[data-window-key]:focus');
  await table.locator('tbody tr[data-window-key]').first().focus();
  await focused.press('Home');
  for (const [index, turn] of expected.entries()) {
    await table.locator(`tr[aria-rowindex="${index + 2}"][data-request-id="${turn.id}"]:focus`).waitFor();
    if (index + 1 < expected.length) await focused.press('ArrowDown');
  }
  await focused.press('Home');
  await table.locator('tr[aria-rowindex="2"]:focus').waitFor();
}

function verifyPage(result: Result, turns: Turn[], pair: Thread[], more: boolean) {
  assert.deepEqual(result.requests.map(r => r.request_id), turns.map(t => t.id));
  for (const [index, row] of result.requests.entries()) {
    const turn = turns[index]!;
    const thread = pair.find(t => t.turns.includes(turn))!;
    assert.equal(row.created_at, turn.createdAt);
    assert.equal(row.credential_identity.key_id, thread.fixture.issued.key_id);
    assert.equal(row.credential_identity.tenant_external_id, `image-e2e-${thread.fixture.nonce}`);
    assert.equal(row.session_context.association, 'confirmed');
    assert.equal(row.session_context.session_id, turn.session);
    assert.equal(row.session_context.captured.thread_id, thread.thread);
  }
  const last = turns.at(-1)!;
  assert.deepEqual(result.next_cursor, more ? { before_id: last.id, before_created_at: last.createdAt } : null);
}

export async function checkPages(page: Page, pair: Thread[], initial: Result, reads: ReturnType<typeof observeReads>,
  readTurn: (dialog: Locator, turn: Turn) => Promise<void>) {
  const [older, thread] = pair;
  assert(older && thread && older.turns.length === 2 && thread.turns.length === 101);
  const turns = thread.turns;
  const newest = [...turns].reverse();
  const all = [...newest, ...[...older.turns].reverse()];
  const tenant = `image-e2e-${thread.fixture.nonce}`, key = thread.fixture.issued.key_id;
  const { queries, upstreams, totals } = reads;
  const first = queries[0]!.postDataJSON();
  assert.equal(first.before_id, undefined);
  assert.equal(first.before_created_at, undefined);
  verifyPage(initial, all.slice(0, 100), pair, true);
  const table = page.locator(`${surface} table.request-table[aria-rowcount="101"]`);
  await table.waitFor();
  await checkWindow(table, all.slice(0, 100));
  assert.deepEqual([queries.length, upstreams.length, totals.length], [1, 1, 0]);
  assert.equal((await upstreams[0]!.response())?.status(), 200);
  evidence({ phase: 'paged_window', rows: 100, listReads: queries.length, directoryReads: upstreams.length });

  const readPage = async (button: Locator, request: object, expected: Turn[], more: boolean) => {
    const index = queries.length;
    const [res] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname === list),
      button.click(),
    ]);
    assert.equal(res.status(), 200);
    assert(res.request() === queries[index]);
    assert.deepEqual(res.request().postDataJSON(), request);
    const result = await res.json() as Result;
    verifyPage(result, expected, pair, more);
    return result;
  };
  const dialog = page.getByRole('dialog', { name: 'Conversation history', exact: true });
  const row = table.locator(`tr[data-request-id="${newest[0]!.id}"]`);
  assert.equal(await row.locator('.request-session-identity code').getAttribute('title'), thread.thread);
  const click = performance.now();
  const elapsed = () => Math.round(performance.now() - click);
  await row.getByRole('button', { name: 'Conversation history', exact: true }).click();
  await dialog.waitFor();
  const openMs = elapsed();
  await dialog.locator('.session-usage').getByText(thread.thread, { exact: true }).waitFor();
  await dialog.getByText('Confirmed thread tokens: 303', { exact: true }).waitFor();
  await dialog.getByText('Input 202 (including cache) · Output 101', { exact: true }).waitFor();
  await dialog.getByText(/Linked: 101 · Counted: 101$/).waitFor();
  const tokensMs = elapsed();
  assert.deepEqual(totals[0]!.postDataJSON(), { tenant_external_id: tenant, key_id: key,
    explicit_session_ids: [thread.thread], usage_only: true });
  await readTurn(dialog, newest[0]!);
  const latestMs = elapsed();
  const scoped = { ...first, ast: { logical_operator: 'and', conditions: [
    { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: key } },
    { field: 'client_session_id', operator: 'equals', value: { type: 'text', value: thread.thread } },
  ] } };
  const index = await readPage(dialog.getByRole('button', { name: 'View whole thread history', exact: true }),
    scoped, newest.slice(0, 100), true);
  const select = dialog.locator('select');
  const options = async (expected: Turn[]) => {
    await select.locator('option').nth(expected.length - 1).waitFor({ state: 'attached' });
    assert.deepEqual(await select.locator('option').evaluateAll(list => list.map(o => o.getAttribute('value'))),
      expected.map(t => t.id));
  };
  await options(turns.slice(1));
  await select.selectOption(turns[1]!.id!);
  await readTurn(dialog, turns[1]!);
  await readPage(dialog.getByRole('button', { name: 'Load earlier requests', exact: true }),
    { ...scoped, ...index.next_cursor }, [turns[0]!], false);
  await options(turns);
  assert.equal(await select.inputValue(), turns[1]!.id);
  await dialog.getByRole('button', { name: 'Previous request', exact: true }).click();
  await readTurn(dialog, turns[0]!);
  const boundaryMs = elapsed();
  await dialog.getByText('Confirmed thread tokens: 303', { exact: true }).waitFor();
  assert.equal(await dialog.locator('.notice.warning').count(), 0);
  assert.equal(await dialog.getByRole('button', { name: 'Load earlier requests', exact: true }).count(), 0);
  await dialog.getByRole('button', { name: 'Close', exact: true }).click();
  await dialog.waitFor({ state: 'hidden' });
  await readPage(page.locator(surface).getByRole('button', { name: 'Load older requests', exact: true }),
    { ...first, ...initial.next_cursor }, all.slice(100), false);
  await page.locator(`${surface} table.request-table[aria-rowcount="104"]`).waitFor();
  assert.deepEqual([queries.length, upstreams.length, totals.length], [4, 1, 1]);
  const wrongKey = new URLSearchParams({ tenant_external_id: tenant, key_id: thread.siblingId });
  const denied = await page.evaluate(async path => (await fetch(path, { redirect: 'error', cache: 'no-store' })).status,
    `/internal/v1/sessions/${turns[0]!.session}/requests/${turns[0]!.id}/semantic-view?${wrongKey}`);
  assert.equal(denied, 404);
  evidence({ phase: 'paged_history', tokens: 303, openMs, tokensMs, latestMs, boundaryMs,
    listReads: 2, threadReads: 2, totals: totals.length, directoryReads: upstreams.length });
  await cancelOnLeave(page, reads);
  return { list: [100, 3], thread: [100, 1], tokens: 303, wrongKey: denied, cancelledList: 1, cancelledDirectory: 1 };
}
