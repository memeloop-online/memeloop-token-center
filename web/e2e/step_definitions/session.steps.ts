import assert from 'node:assert/strict';
import { Then, When } from '@cucumber/cucumber';
import type { Locator, Page } from 'playwright';
import {
  eventually,
  baseURL,
  model,
  observeSessionReadyRequests,
  releaseSessionFixture,
  requestJson,
  runtime,
  sessionModel,
  type SessionReadyRequests,
  tenant,
  waitForPendingSessionRequests,
} from '../support/runtime.js';
import { requestEventFixture } from '../support/request-event-fixture.js';
import type { DogfoodWorld } from '../support/world.js';
import { setAppPreference, openAppRoute } from './app-route.support.js';
import { clientCredentialInput, enterPortalOverview } from './dogfood.support.js';
import { defaultRequestRefreshInterval } from '../../src/operator/traffic/requestRefresh.js';

interface SessionObservation {
  liveRequests: Promise<Response>[];
  sessionReadyRequests?: Promise<SessionReadyRequests>;
  sessionListRequests: string[];
  sessionSummaryRequests: string[];
  detailRequests: string[];
  baselineSessionListRequests: number;
  baselineSessionSummaryRequests: number;
  traceStart: number;
  refreshTrace: { at: number; kind: 'list' | 'summary' | 'baseline' | 'release' | 'ready'; status?: number }[];
}

const observations = new WeakMap<DogfoodWorld, SessionObservation>();
const sharedCreatedAt = Date.UTC(2026, 7, 21, 12);

function recordSessionRefresh(observation: SessionObservation, kind: SessionObservation['refreshTrace'][number]['kind'], status?: number) {
  observation.refreshTrace.push({ at: Math.round(performance.now() - observation.traceStart), kind, ...(status === undefined ? {} : { status }) });
  if (observation.refreshTrace.length > 24) observation.refreshTrace.shift();
}

function conversationRequest(index: number, currency: 'USD' | 'CNY') {
  return {
    request_id: `session-request-${String(index).padStart(3, '0')}`,
    created_at: sharedCreatedAt,
    protocol: 'openai',
    model,
    status_code: index === 7 ? 429 : 200,
    duration_ms: 20 + index,
    input_tokens: index * 10,
    output_tokens: index * 2,
    cost: index % 2 ? '1.25' : '2.50',
    currency,
    error_code: index === 7 ? 'session_fixture_error' : null,
    source: 'live',
    provenance: 'native',
    unlinked: false,
    execution: index === 8 ? undefined : {
      session_name: '发布试用',
      trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
      span_id: `span-${index}`,
      parent_span_id: index === 1 ? null : `span-${index - 1}`,
      agent_id: index % 3 === 0 ? 'research-worker' : 'codex-root',
      parent_agent_id: index % 3 === 0 ? 'codex-root' : null,
      task_kind: index % 2 ? 'interactive' : 'background',
      labels: { workflow: 'release', environment: 'staging-fixture' },
      source: 'declared',
    },
    structure: {
      session_id: 'codex-session-browser',
      turn_id: `codex-turn-${index}`,
      parent_turn_id: index === 1 ? null : `codex-turn-${index - 1}`,
      response_id: `resp-${index}`,
      branch_id: index === 6 ? 'research-branch' : null,
      compaction: index === 7,
      client_name: 'Codex CLI',
      source: 'client_protocol',
    },
  };
}

function detailFixture(older: boolean) {
  const requests = older
    ? [conversationRequest(7, 'USD'), conversationRequest(8, 'CNY')]
    : Array.from({ length: 7 }, (_, index) => conversationRequest(index + 1, index % 2 ? 'CNY' : 'USD'));
  const relations = ['continues', 'retry', 'edit', 'branch', 'compacts', 'subagent'] as const;
  return {
    session_id: 'session-browser-detail',
    cluster_id: 'cluster-browser-detail',
    unlinked: false,
    requests,
    edges: older ? [] : [
      ...relations.map((relation, index) => ({
        from_request_id: index === 0 ? null : requests[index - 1].request_id,
        to_request_id: requests[index].request_id,
        relation,
        confidence: 0.9,
        evidence: { source: 'cucumber' },
      })),
      {
        from_request_id: requests[0].request_id,
        to_request_id: requests.at(-1)!.request_id,
        relation: 'candidate',
        confidence: 0.55,
        evidence: { source: 'cucumber-candidate' },
      },
    ],
    has_more: !older,
    next_cursor: older ? null : { before_created_at: sharedCreatedAt, before_request_id: requests.at(-1)!.request_id },
    edges_truncated: false,
  };
}

async function visible(locator: Locator) {
  await eventually(async () => assert.equal(await locator.isVisible(), true));
}

async function noHorizontalOverflow(page: Page) {
  const overflow = await page.evaluate(() => {
    const documentOverflow = document.documentElement.scrollWidth - document.documentElement.clientWidth;
    const bodyOverflow = document.body.scrollWidth - document.body.clientWidth;
    const viewport = document.documentElement.clientWidth;
    const elements = documentOverflow <= 1 && bodyOverflow <= 1 ? [] : [...document.body.querySelectorAll<HTMLElement>('*')]
      .flatMap(element => {
        const rect = element.getBoundingClientRect();
        if (rect.width === 0 || rect.height === 0 || (rect.right <= viewport + 1 && rect.left >= -1)) return [];
        const style = getComputedStyle(element);
        return [{
          element: element.tagName.toLowerCase(), className: element.className, role: element.getAttribute('role'),
          left: rect.left, right: rect.right, width: rect.width, clientWidth: element.clientWidth, scrollWidth: element.scrollWidth,
          display: style.display, minWidth: style.minWidth, maxWidth: style.maxWidth, whiteSpace: style.whiteSpace, overflowX: style.overflowX,
        }];
      }).sort((left, right) => right.right - left.right).slice(0, 24);
    return { document: documentOverflow, body: bodyOverflow, viewport, elements };
  });
  assert.ok(overflow.document <= 1 && overflow.body <= 1, `horizontal overflow: ${JSON.stringify(overflow)}`);
}

When('管理员打开实时会话聚合', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation: SessionObservation = {
    liveRequests: [], sessionListRequests: [], sessionSummaryRequests: [], detailRequests: [],
    baselineSessionListRequests: 0, baselineSessionSummaryRequests: 0, traceStart: performance.now(), refreshTrace: [],
  };
  observations.set(this, observation);
  page.on('request', (request) => {
    const url = new URL(request.url());
    if (url.pathname === '/internal/v1/sessions') { observation.sessionListRequests.push(url.toString()); recordSessionRefresh(observation, 'list'); }
    else if (url.pathname === '/internal/v1/sessions/summaries') { observation.sessionSummaryRequests.push(url.toString()); recordSessionRefresh(observation, 'summary'); }
    else if (/^\/internal\/v1\/sessions\/[^/]+$/.test(url.pathname)) observation.detailRequests.push(url.toString());
  });
  page.on('response', response => {
    const url = new URL(response.url());
    if (url.origin !== (runtime.oidc?.origin ?? baseURL.origin)) return;
    if (url.pathname === '/internal/v1/sessions') recordSessionRefresh(observation, 'list', response.status());
    else if (url.pathname === '/internal/v1/sessions/summaries') recordSessionRefresh(observation, 'summary', response.status());
  });
  await openAppRoute(page, 'operator', 'sessions');
  await visible(page.getByRole('heading', { name: '最近会话与未关联请求', exact: true }));
  await visible(page.locator('.session-live-state'));
});

Then('同时间戳会话详情分页无重复遗漏且 USD 与 CNY 分行', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.route('**/internal/v1/sessions/**', async (route) => {
    const url = new URL(route.request().url());
    if (route.request().method() !== 'GET' || !/^\/internal\/v1\/sessions\/[^/]+$/.test(url.pathname)) {
      await route.fallback();
      return;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify(detailFixture(url.searchParams.has('before_request_id'))),
    });
  });
  const firstCard = page.locator('.session-table tr[data-session-association="confirmed"]').first();
  await visible(firstCard);
  await firstCard.getByRole('button', { name: /^打开 / }).click();
  const drawer = page.locator('.session-detail-region .session-detail');
  await visible(drawer);
  await eventually(async () => assert.equal(await drawer.locator('.session-event').count(), 7));
  assert.match(await drawer.textContent() ?? '', /US\$|\$/);
  assert.match(await drawer.textContent() ?? '', /CN¥|¥/);
  await drawer.getByRole('button', { name: '加载更早请求', exact: true }).click();
  await eventually(async () => assert.equal(await drawer.locator('.session-event').count(), 8));
  const cursorUrl = new URL(observations.get(this)!.detailRequests.at(-1)!);
  assert.equal(cursorUrl.searchParams.get('before_created_at'), String(sharedCreatedAt));
  assert.equal(cursorUrl.searchParams.get('before_request_id'), 'session-request-007');
  const rows = await drawer.locator('.session-event').allTextContents();
  assert.equal(new Set(rows).size, 8, 'same-timestamp cursor must not duplicate or omit requests');
});

Then('六类可靠关系、候选关系、未关联请求和语义执行图被明确区分', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const drawer = page.locator('.session-detail-region .session-detail');
  const text = await drawer.textContent() ?? '';
  assert.match(text, /语义执行图.*发布试用/s);
  assert.match(text, /codex-root.*research-worker/s);
  assert.match(text, /interactive.*background/s);
  assert.match(text, /结构关联/);
  assert.match(text, /codex-session-browser/);
  assert.match(text, /耗时条形图/);
  assert.match(text, /任务类型费用/);
  assert.ok(await drawer.locator('.execution-lane.inferred').count() > 0, 'protocol-only Codex request must remain visible as inferred structure');
  assert.match(text, /代理费用/);
  assert.match(text, /US\$|\$/);
  assert.match(text, /CN¥|¥/);
  for (const relation of ['继续', '重试', '编辑', '分支', '压缩', '子代理']) assert.match(text, new RegExp(relation));
  for (const sentence of ['延续了', '是对', '修改了', '创建了分支', '上下文后继续', '派生的子代理请求']) {
    assert.match(text, new RegExp(sentence), `missing natural-language relationship: ${sentence}`);
  }
  const candidate = drawer.locator('.candidate-edges');
  await drawer.locator('.session-relationships').getByRole('button', { name: '已确认的关系', exact: true }).click();
  await candidate.getByRole('button', { name: /可能关联/, exact: true }).click();
  await visible(candidate.locator('.edge-list'));
  assert.match(await candidate.textContent() ?? '', /不计入会话统计/);
  await drawer.getByRole('button', { name: '关闭', exact: true }).click();
  await setAppPreference(page, 'en');
  await page.locator('.session-table tr[data-session-association="confirmed"]').first().getByRole('button', { name: /^Open / }).click();
  const englishDrawer = page.locator('.session-detail-region .session-detail');
  await visible(englishDrawer);
  const englishText = await englishDrawer.textContent() ?? '';
  for (const sentence of ['continues the conversation', 'retries', 'edits the input', 'branches from', 'compacting the context', 'subagent request spawned']) {
    assert.match(englishText, new RegExp(sentence), `missing English natural-language relationship: ${sentence}`);
  }
  await englishDrawer.getByRole('button', { name: 'Close', exact: true }).click();
  await setAppPreference(page, 'zh-CN');
  const seed = runtime.requireSeed();
  await page.route('**/internal/v1/sessions?**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        generated_at: Date.now(),
        next_cursor: null,
        sessions: [{
          session_id: `unlinked:${seed.clientKeyId}`, cluster_id: null, unlinked: true,
          key_id: seed.clientKeyId, key_alias: 'Browser E2E credential', model, protocol: 'openai',
          last_status: 'success', last_activity_at: Date.now(), active_requests: 0, requests: 1,
          errors: 0, input_tokens: 10, output_tokens: 2, avg_duration_ms: 20,
          costs: [{ currency: 'USD', cost: '0.01' }], archived_only_requests: 0,
          archived_only_errors: 0, archived_only_input_tokens: 0,
          archived_only_output_tokens: 0, archived_only_avg_duration_ms: null,
        }],
      }),
    });
  });
  const controls = page.locator('.session-controls');
  await controls.getByLabel('搜索').fill('unlinked:');
  await controls.getByRole('button', { name: '应用筛选', exact: true }).click();
  const unlinked = page.locator('.session-table tbody tr').filter({ hasText: '未关联请求' }).first();
  await visible(unlinked);
  const unlinkedText = await unlinked.textContent() ?? '';
  // The session table intentionally names this aggregation after
  // the requests it contains. It must not be presented as an unnamed session.
  assert.match(unlinkedText, /未关联请求/);
  assert.doesNotMatch(unlinkedText, /未命名会话/);
});

When('连续新请求进入活跃状态并分别完成为成功和错误', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const controls = page.locator('.session-controls');
  await controls.getByLabel('会话状态').selectOption('active');
  const configuredPage = page.waitForRequest(request => {
    const url = new URL(request.url());
    return request.method() === 'GET' && url.origin === (runtime.oidc?.origin ?? baseURL.origin)
      && url.pathname === '/internal/v1/sessions' && url.searchParams.get('tenant_external_id') === tenant
      && url.searchParams.get('state') === 'active';
  });
  await controls.getByRole('button', { name: '应用筛选', exact: true }).click();
  const configuredResponse = await (await configuredPage).response();
  assert.ok(configuredResponse, 'the configured active read must complete');
  assert.equal(configuredResponse.status(), 200);
  assert.equal(await configuredResponse.finished(), null);
  const configured = await configuredResponse.json() as { generated_at: number; sessions: unknown[] };
  assert.ok(Number.isFinite(configured.generated_at));
  assert.equal(configured.sessions.length, 0, 'the active baseline must precede the four business requests');
  await page.waitForFunction(generatedAt => {
    const count = document.querySelector('.session-result-count')?.textContent ?? '';
    const apply = document.querySelector<HTMLButtonElement>('.session-controls button[type="submit"]');
    return count.includes('已显示 0 项') && count.includes(new Date(generatedAt).toLocaleString('zh-CN')) && apply && !apply.disabled;
  }, configured.generated_at);
  await page.getByRole('checkbox', { name: '自动刷新', exact: true }).check();
  const cadence = page.getByRole('slider', { name: '刷新节奏', exact: true });
  await cadence.press('Home');
  assert.equal(await cadence.inputValue(), '0');
  assert.equal(await cadence.getAttribute('aria-valuetext'), '实时');
  // The cadence control can render before the browser's SSE subscription opens.
  await visible(page.locator('.session-live-state.live'));
  const observation = observations.get(this)!;
  observation.baselineSessionListRequests = observation.sessionListRequests.length;
  observation.baselineSessionSummaryRequests = observation.sessionSummaryRequests.length;
  recordSessionRefresh(observation, 'baseline');
  const sendCall = (index: number) => fetch(new URL('/v1/chat/completions', baseURL), {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${seed.sessionClientCredential}`,
      'Content-Type': 'application/json',
      'X-Codex-Session-Id': 'browser-codex-semantic-session',
      'X-MTC-Turn-Id': `browser-turn-${index}`,
      ...(index > 0 ? { 'X-MTC-Parent-Turn-Id': `browser-turn-${index - 1}` } : {}),
      'X-MTC-Session-Name': 'Codex release dogfood',
      'X-MTC-Agent-Id': index === 1 ? 'codex-worker' : 'codex-root',
      ...(index === 1 ? { 'X-MTC-Parent-Agent-Id': 'codex-root' } : {}),
      'X-MTC-Task-Kind': index % 2 ? 'background' : 'interactive',
      'X-MTC-Session-Labels': JSON.stringify({ workflow: 'release', environment: 'browser-e2e' }),
      traceparent: `00-4bf92f3577b34da6a3ce929d0e0e4736-${String(index + 1).padStart(16, '0')}-01`,
    },
    body: JSON.stringify({
      model: sessionModel,
      messages: [{ role: 'user', content: `force session active ${index % 2 ? 'error' : 'success'} ${index}` }],
      max_tokens: 32,
    }),
  });
  const sessionReady = observeSessionReadyRequests({
    credential: seed.sessionObserverCredential,
    keyId: seed.sessionClientKeyId,
    requestModel: sessionModel,
    sessionName: 'Codex release dogfood',
    expected: 4,
  });
  await sessionReady.opened;
  // The fixture service has two SQLite connections. Pace admission by upstream
  // arrivals so four simultaneous writers don't compete with the live readers.
  // No response is released until all four requests are in flight together.
  const activeCardTimeout = 8_000;
  const batchBudget = 5_000 + activeCardTimeout;
  const deadline = performance.now() + batchBudget;
  const signal = AbortSignal.timeout(batchBudget);
  observation.sessionReadyRequests = sessionReady.completed;
  let activeSessionConfirmed = false;
  try {
    for (let index = 0; index < 4; index++) {
      const call = sendCall(index);
      observation.liveRequests.push(call);
      const expected = index + 1;
      const earlyResponse = await Promise.race([waitForPendingSessionRequests(expected, signal), call]).catch(reason => {
        if (!signal.aborted) throw reason;
        throw new Error(`session fixture timed out waiting for upstream arrival ${expected}/4`, { cause: reason });
      });
      if (earlyResponse) assert.fail(`session request ${expected} returned HTTP ${earlyResponse.status} before release`);
    }
    const activeCard = page.locator('.session-table tbody tr').filter({ hasText: '活跃' }).first();
    const remaining = Math.ceil(deadline - performance.now());
    assert.ok(remaining > 0, 'session fixture exhausted the batch budget before checking the active card');
    try {
      await activeCard.waitFor({ state: 'visible', timeout: Math.min(activeCardTimeout, remaining) });
    } catch (cause) {
      throw new Error(`active session not visible after four arrivals; trace=${JSON.stringify(observation.refreshTrace)}`, { cause });
    }
    activeSessionConfirmed = true;
  } finally {
    recordSessionRefresh(observation, 'release');
    const released = await releaseSessionFixture();
    if (activeSessionConfirmed) assert.equal(released, 4, 'the four gated live session requests must be released after the active session is visible');
  }
});

Then('Codex 上报的会话名称、代理层级和任务分类进入真实语义视图', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const sessionReadyRequests = observations.get(this)!.sessionReadyRequests;
  assert.ok(sessionReadyRequests, 'session-ready request observation must start before the live calls');
  const ready = await sessionReadyRequests;
  assert.equal(ready.requestIds.size, 4, 'all four durable session semantics must commit');
  const seed = runtime.requireSeed();
  const detailParams = new URLSearchParams({
    tenant_external_id: tenant,
    key_id: seed.sessionClientKeyId,
    limit: '100',
  });
  const detail = await requestJson<{ requests: Array<{ request_id: string }> }>(
    `/internal/v1/sessions/${encodeURIComponent(ready.sessionId)}?${detailParams}`,
    { credential: seed.serviceCredential },
  );
  assert.deepEqual(new Set(detail.requests.map((request) => request.request_id)), ready.requestIds,
    'the committed logical-session detail must contain the exact four observed turns');
  const controls = page.locator('.session-controls');
  await controls.getByLabel('会话状态').selectOption('');
  await controls.getByLabel('搜索').fill('Codex release dogfood');
  await controls.getByRole('button', { name: '应用筛选', exact: true }).click();
  const card = page.locator('.session-table tbody tr').filter({ hasText: 'Codex release dogfood' }).first();
  await card.waitFor({ state: 'visible', timeout: 5_000 });
  await card.getByRole('button', { name: /^打开 / }).click();
  const drawer = page.locator('.session-detail-region .session-detail');
  await drawer.waitFor({ state: 'visible', timeout: 5_000 });
  assert.equal(await drawer.locator('.session-event').count(), 4);
  const text = await drawer.textContent() ?? '';
  assert.match(text, /语义执行图.*Codex release dogfood/s);
  assert.match(text, /codex-root/);
  assert.match(text, /codex-worker/);
  assert.match(text, /interactive.*background/s);
  assert.match(text, /4bf92f3577b34da6a3ce929d0e0e4736/);
  assert.match(text, /browser-e2e/);
  assert.match(text, /browser-codex-semantic-session/);
  assert.match(text, /耗时条形图/);
  await drawer.getByRole('button', { name: '关闭', exact: true }).click();
});

Then('连续事件期间会话计数有界前进且活跃筛选移除已完成会话', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = observations.get(this)!;
  await eventually(
    () => assert.ok(observation.sessionListRequests.length > observation.baselineSessionListRequests),
    1_400,
    'coalesced refresh starved under continuous events',
  );
  const responses = await Promise.all(observation.liveRequests);
  assert.deepEqual(responses.map((response) => response.status).sort(), [200, 200, 429, 429]);
  const responseIds = responses.map(response => {
    const id = response.headers.get('x-mtc-request-id');
    assert.ok(id, 'each session response must identify its request');
    return id;
  });
  const sessionReadyRequests = observation.sessionReadyRequests;
  assert.ok(sessionReadyRequests, 'session-ready request observation must cover the live calls');
  const ready = await sessionReadyRequests.catch(reason => {
    throw new Error(`session responses in turn order: ${responseIds.join(', ')}; ${String(reason)}`, { cause: reason });
  });
  assert.deepEqual(ready.requestIds, new Set(responseIds), 'session-ready events must cover the exact four HTTP responses');
  recordSessionRefresh(observation, 'ready');
  assert.equal(
    ready.requestIds.size,
    4,
    'all four live requests must be durable before the active session disappears',
  );
  await eventually(
    async () => assert.equal(await page.locator('.session-table tbody tr').count(), 0),
    defaultRequestRefreshInterval + 3_000,
    'completed session remained in the active filter',
  );
  const listRefreshes = observation.sessionListRequests.length - observation.baselineSessionListRequests;
  const summaryRefreshes = observation.sessionSummaryRequests.length - observation.baselineSessionSummaryRequests;
  // Archive and update events arrive independently on this real service.
  // A fixed batch budget is checked with SessionEventChannel's injected clock;
  // this journey proves that all four real terminal requests converge in the UI.
  assert.ok(listRefreshes + summaryRefreshes >= 1,
    `live events did not refresh the session list: lists=${listRefreshes}, summaries=${summaryRefreshes}, trace=${JSON.stringify(observation.refreshTrace)}`);
  assert.match(await page.locator('.session-result-count').textContent() ?? '', /0/);
});

Then('服务端错误筛选返回含错误的聚合结果', async function () {
  const seed = runtime.requireSeed();
  const response = await requestJson<{ sessions: Array<{ requests: number; errors: number }>; next_cursor: unknown }>(
    `/internal/v1/sessions?tenant_external_id=${encodeURIComponent(tenant)}&state=has_errors&limit=1`,
    { credential: seed.serviceCredential },
  );
  assert.equal(response.sessions.length, 1);
  assert.ok(response.sessions[0].requests >= response.sessions[0].errors);
  assert.ok(response.sessions[0].errors >= 1);
});

Then('其他凭据事件和无事件重连不会污染已打开的会话', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  // The preceding four real requests can still emit independent request and
  // response archive transitions. Those same-session transitions must refresh
  // an open detail and therefore cannot serve as a boundary for an
  // other-credential assertion. Stop that stream and install one controlled
  // event so the assertion observes exactly the scope it names.
  await openAppRoute(page, 'operator', 'usage');
  let releaseOtherEvent!: () => void;
  const otherEventReleased = new Promise<void>((resolve) => { releaseOtherEvent = resolve; });
  let resolveControlledStream!: () => void;
  const controlledStream = new Promise<void>((resolve) => { resolveControlledStream = resolve; });
  let delivered = false;
  await page.route('**/internal/v1/request-events**', async (route) => {
    if (!delivered) {
      resolveControlledStream();
      await otherEventReleased;
      delivered = true;
      const event = {
        ...requestEventFixture('browser-other-event', 'browser-other-request', Date.now(), model),
        key_id: seed.otherClientKeyId,
        session_context: {
          session_id: 'browser-other-session', association: 'confirmed' as const,
          session_name: '其他凭据会话', task_kind: null, agent_id: null, semantics_source: 'declared',
        },
      };
      await route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: `id: ${event.event_id}\nevent: request.${event.event_kind}\ndata: ${JSON.stringify(event)}\n\n`,
      });
      return;
    }
    await route.fulfill({ status: 200, contentType: 'text/event-stream', body: ': keepalive\n\n' });
  });

  await openAppRoute(page, 'operator', 'sessions');
  await controlledStream;
  const controls = page.locator('.session-controls');
  await controls.getByLabel('凭据别名', { exact: true }).fill(seed.sessionClientKeyId);
  await controls.getByRole('button', { name: '应用筛选', exact: true }).click();
  await page.getByRole('button', { name: '打开 Codex release dogfood', exact: true }).click();
  await visible(page.locator('.session-detail-region .session-detail'));
  await page.getByRole('checkbox', { name: '自动刷新', exact: true }).check();
  const observation = observations.get(this)!;
  const listCount = observation.sessionListRequests.length;
  const summaryCount = observation.sessionSummaryRequests.length;
  const detailCount = observation.detailRequests.length;
  releaseOtherEvent();
  await eventually(
    () => assert.ok(
      observation.sessionListRequests.length > listCount || observation.sessionSummaryRequests.length > summaryCount,
    ),
    defaultRequestRefreshInterval + 3_000,
    'another credential event did not refresh the bounded session list',
  );
  await page.locator('.session-live-state.reconnecting').waitFor();
  await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  assert.equal(observation.detailRequests.length, detailCount, 'another credential event refreshed the selected detail');

  await page.locator('.session-detail-region .session-detail').getByRole('button', { name: '关闭', exact: true }).click();
  await openAppRoute(page, 'operator', 'usage');
  await openAppRoute(page, 'operator', 'requests');
  await eventually(async () => assert.match(await page.locator('.session-live-state').textContent() ?? '', /正在重新连接/), 4_000);
});

Then('从自助请求列表打开较早请求时读取该条会话正文', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const credential = runtime.requireSeed().sessionClientCredential;
  const ready = await observations.get(this)!.sessionReadyRequests!;
  const path = `/self/v1/sessions/${encodeURIComponent(ready.sessionId)}`;
  const { requests } = await requestJson<{ requests: Array<{ request_id: string }> }>(path, { credential });
  assert.equal(requests.length, 4);
  const target = requests[0].request_id;
  // Exercise real cursor pagination with the four committed turns.
  await page.route(url => url.pathname === path, route => {
    const url = new URL(route.request().url());
    url.searchParams.set('limit', '2');
    return route.continue({ url: url.href });
  });
  await this.open('/portal', { theme: 'light', locale: 'zh-CN', viewport: { width: 1440, height: 900 } });
  await clientCredentialInput(page).fill(credential);
  await enterPortalOverview(page);
  await openAppRoute(page, 'portal', 'requests');
  const [response] = await Promise.all([
    page.waitForResponse(r => new URL(r.url()).pathname.startsWith(`${path}/requests/`) && r.url().endsWith('/semantic-view')),
    page.locator(`tr[data-request-id="${target}"] button[data-open-session="${ready.sessionId}"]`).click(),
  ]);
  assert.equal(new URL(response.url()).pathname, `${path}/requests/${target}/semantic-view`);
  assert.equal(response.status(), 200);
  const context = page.locator('.self-sessions .session-detail select');
  assert.equal(await context.inputValue(), target);
  assert.equal(await context.locator('option').count(), 3, 'the linked turn remains available outside the latest page');
  const earlier = page.locator('.self-sessions .session-detail').getByRole('button', { name: '加载更早请求' });
  const incomplete = page.locator('.self-sessions .session-detail').getByText(/已加载 2 条请求，还有更早的对话可查看/);
  await visible(incomplete);
  // The button changes its accessible name while loading, before the page is merged.
  const manual = requests[1].request_id;
  const manualOption = context.locator(`option[value="${manual}"]`);
  await earlier.click();
  await manualOption.waitFor({ state: 'attached' });
  await earlier.waitFor({ state: 'detached' });
  await incomplete.waitFor({ state: 'detached' });
  assert.equal(await context.inputValue(), target, 'loading earlier requests keeps the original selected');
  const labels = await context.locator('option').allTextContents();
  assert.equal(new Set(labels).size, requests.length);
  const checkContext = async (id: string, action: () => Promise<unknown>) => {
    const [read] = await Promise.all([
      page.waitForResponse(`${new URL(response.url()).origin}${path}/requests/${id}/semantic-view`),
      action(),
    ]);
    assert.equal(read.status(), 200);
    assert.equal(await context.inputValue(), id);
  };
  const latest = requests.at(-1)!.request_id;
  await checkContext(manual, () => page.getByRole('button', { name: '下一条请求', exact: true }).click());
  await checkContext(target, () => page.getByRole('button', { name: '上一条请求', exact: true }).click());
  await checkContext(manual, () => context.selectOption(manual));
  await checkContext(latest, () => page.locator('.self-sessions .session-open[aria-pressed="true"]').click());
  assert.equal(await manualOption.count(), 0);
  await earlier.click();
  await manualOption.waitFor({ state: 'attached' });
  await earlier.waitFor({ state: 'detached' });
  assert.equal(await context.inputValue(), latest);

  // Re-enter through a different off-page turn so stale list focus cannot pass.
  await openAppRoute(page, 'portal', 'requests');
  await page.locator(`tr[data-request-id="${manual}"] .table-action`).click();
  const drawer = page.locator('.drawer[role="dialog"]');
  await checkContext(manual, () => drawer.locator('.request-detail-session .request-diagnostic-session').click());
  await drawer.waitFor({ state: 'detached' });
});

Then('实际轮换后的新凭据保留旧会话历史而旧凭据和其他身份被拒', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const before = await requestJson<{ sessions: Array<{ session_id: string; key_id: string }> }>('/self/v1/sessions', {
    credential: seed.clientCredential,
  });
  assert.ok(before.sessions.length > 0, 'rotation continuity needs an existing session');
  const oldCredential = seed.clientCredential;
  // End the browser session before rotating its key through the service API.
  // The old-key rejection below remains a separate, explicit HTTP assertion.
  await page.getByRole('button', { name: '清空凭据', exact: true }).click();
  await visible(clientCredentialInput(page));
  const rotated = await requestJson<{ key: string }>(`/internal/v1/keys/${seed.clientKeyId}/rotate`, {
    method: 'POST',
    credential: seed.serviceCredential,
    headers: { 'Idempotency-Key': crypto.randomUUID() },
  });
  // This deliberately exercises an expected 401. Keep it outside the page so
  // the browser-error contract only reports errors caused by the UI itself.
  const rejected = await fetch(new URL('/self/v1/sessions', baseURL), {
    headers: { Authorization: `Bearer ${oldCredential}` },
  });
  assert.equal(rejected.status, 401);
  const after = await requestJson<{ sessions: Array<{ session_id: string; key_id: string }> }>('/self/v1/sessions', {
    credential: rotated.key,
  });
  assert.deepEqual(after.sessions.map((session) => session.session_id), before.sessions.map((session) => session.session_id));
  assert.ok(after.sessions.every((session) => session.key_id === seed.clientKeyId));
  const other = await requestJson<{ sessions: Array<{ key_id: string }> }>('/self/v1/sessions', {
    credential: seed.otherClientCredential,
  });
  assert.ok(other.sessions.every((session) => session.key_id === seed.otherClientKeyId));
  assert.ok(other.sessions.every((session) => session.key_id !== seed.clientKeyId));
  const forbiddenDetail = await fetch(new URL(
    `/self/v1/sessions/${encodeURIComponent(before.sessions[0].session_id)}`,
    baseURL,
  ), { headers: { Authorization: `Bearer ${seed.otherClientCredential}` } });
  assert.equal(forbiddenDetail.status, 404);

  seed.clientCredential = rotated.key;
  await clientCredentialInput(page).fill(rotated.key);
  await enterPortalOverview(page);
  await openAppRoute(page, 'portal', 'sessions');
  await visible(page.locator('.self-sessions tbody').getByRole('button', { name: /^打开 / }).first());
  assert.equal((await page.locator('.self-sessions').textContent() ?? '').includes(seed.clientKeyId), false);
});

Then('会话界面支持中英文亮暗主题、键盘和 320 与 375 像素视口', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.setViewportSize({ width: 320, height: 740 });
  // The first row opens automatically. Let its semantic read finish before
  // closing it, then exercise a genuine keyboard reopen.
  const detail = page.locator('.self-sessions .session-detail');
  const viewer = detail.locator('[data-semantic-theme]');
  const close = detail.getByRole('button', { name: '关闭', exact: true });
  await visible(viewer);
  await noHorizontalOverflow(page);
  await close.click();
  await detail.waitFor({ state: 'detached' });
  const timeline = page.locator('.self-sessions tbody').getByRole('button', { name: /^打开 / }).first();
  await timeline.focus();
  await page.keyboard.press('Enter');
  await visible(viewer);
  await close.click();
  await setAppPreference(page, 'en');
  await visible(page.getByRole('heading', { name: 'My sessions and requests', exact: true }));
  await setAppPreference(page, 'dark');
  assert.equal(await page.locator('html').getAttribute('data-theme'), 'dark');
  await page.setViewportSize({ width: 375, height: 812 });
  await noHorizontalOverflow(page);
  this.assertNoBrowserFailures();
});
