import assert from 'node:assert/strict';
import test from 'node:test';
import { memberQuotaScopes, quotaCreditPresentation } from '../src/operator/upstreamQuota.js';
import { formatCountdown } from '../src/format.js';
import { UPSTREAM_QUOTA_BATCH_TIMEOUT_MILLIS, UPSTREAM_QUOTA_READ_TIMEOUT_MILLIS, quotaEffectiveSnapshot, quotaHighestUsageWindow, quotaSummaryWindow, quotaObservationState, quotaRefreshDiagnostic, quotaRemaining, quotaResetCreditExpiry, quotaSummaryPresentation, quotaUnitMessage, quotaUsedPercent, quotaWindowExhausted, quotaWindowPresentation, upstreamQuotaBatchPath, upstreamQuotaPath, type UpstreamQuotaSnapshot } from '../src/operator/upstreamQuota.js';

test('quota URL requires and preserves explicit account and tenant identity', () => {
  assert.equal(UPSTREAM_QUOTA_READ_TIMEOUT_MILLIS, 85_000, 'operator deadline preserves ten seconds beyond the server read budget');
  const url = new URL(upstreamQuotaPath('account/one', 'tenant & one'), 'https://example.test');
  assert.equal(url.pathname, '/internal/v1/upstreams/account%2Fone/quota');
  assert.equal(url.searchParams.get('tenant_external_id'), 'tenant & one');
  assert.equal(url.searchParams.has('fresh'), false);
  assert.equal(url.searchParams.has('trigger'), false);
  const manual = new URL(upstreamQuotaPath('account/one', 'tenant & one', { fresh: true, trigger: 'manual' }), 'https://example.test');
  assert.equal(manual.searchParams.get('fresh'), 'true');
  assert.equal(manual.searchParams.get('trigger'), 'manual');
  const bulk = new URL(upstreamQuotaPath('account/one', 'tenant & one', { fresh: true, trigger: 'bulk' }), 'https://example.test');
  assert.equal(bulk.searchParams.get('fresh'), 'true');
  assert.equal(bulk.searchParams.get('trigger'), 'bulk');
  assert.throws(() => upstreamQuotaPath('account', ''));
});

test('quota batch URL carries no caller-selected tenant', () => {
  const url = new URL(upstreamQuotaBatchPath(), 'https://example.test');
  assert.equal(url.pathname, '/internal/v1/upstreams/quota/batch');
  assert.equal(url.search, '');
  assert.equal(UPSTREAM_QUOTA_BATCH_TIMEOUT_MILLIS, 5 * 60_000, 'the list action has a bounded total wait');
});

test('a Codex denial is scoped, never inferred from percentages or carried across reset', () => {
  const primary = {
    id: 'code:primary_window', label: 'Primary', used_percent: 20, used: null, remaining: null, limit: null, unit: null,
    reset_at: 2_000, period_seconds: 18_000, source: 'codex_usage', reset_is_estimated: true, allowed: false, limit_reached: true,
  };
  const weekly = { ...primary, id: 'code:secondary_window', used_percent: 100, reset_at: 5_000 };
  const review = { ...primary, id: 'code_review:primary_window', limit_reached: null, reset_at: null };
  const percentOnly = { ...weekly, id: 'extra:primary_window', allowed: null, limit_reached: null };
  const snapshot = { provider: 'openai-codex', windows: [primary, weekly, review, percentOnly] };
  const describe = (now: number) => memberQuotaScopes(snapshot, now).map(({ restriction, windows }) =>
    [restriction, windows.map(item => item.usedPercent)]);
  assert.deepEqual(describe(1_500), [['quota.limitReached', [20, 100]], ['groups.route.quotaRestricted', [20]], [null, [100]]]);
  assert.deepEqual(describe(2_000), [[null, [100]], ['groups.route.quotaRestricted', [20]], [null, [100]]]);
});

test('member usage keeps zero, amount ratios and positive balances distinct from unknown quota', () => {
  const base = {
    id: 'unknown', label: 'Daily', used_percent: null, used: null, remaining: null, limit: null, unit: null,
    reset_at: null, period_seconds: 86_400, source: 'provider', reset_is_estimated: false, allowed: null, limit_reached: null,
  };
  const windows = [
    base, { ...base, id: 'zero', used_percent: 0 }, { ...base, id: 'amount', used: 3, limit: 8 },
    { ...base, id: 'balance', remaining: 10 }, { ...base, id: 'no-total', used: 3, limit: 0 },
  ];
  assert.deepEqual(memberQuotaScopes({ provider: 'example', windows }, 1_500).map(scope => {
    const [{ window, usedPercent, hasBalance }] = scope.windows;
    return [window.id, usedPercent, hasBalance, scope.restriction];
  }), [['zero', 0, false, null], ['amount', 37.5, false, null], ['balance', null, true, null]]);
});

test('unknown windows stay unknown and exact usage is not rounded or capped by the summary', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'primary', label: 'Primary', used_percent: null, used: null, remaining: null, limit: null, unit: null, reset_at: null, period_seconds: null, source: 'provider', reset_is_estimated: false, allowed: null, limit_reached: null };
  assert.equal(quotaUsedPercent(window), null);
  assert.equal(quotaUsedPercent({ ...window, remaining: 25, limit: 100 }), 75);
  assert.equal(quotaUsedPercent({ ...window, remaining: 0, limit: 0 }), null);
  assert.equal(quotaUsedPercent({ ...window, used_percent: 120.25 }), 120.25);
  assert.deepEqual(quotaRemaining({ ...window, unit: null, used_percent: 0, remaining: 100, limit: 100 }), { kind: 'percent', percent: 100 });
  assert.deepEqual(quotaRemaining({ ...window, used_percent: 25.5, remaining: 100, limit: 100 }), { kind: 'percent', percent: 74.5 });
  assert.equal(quotaRemaining({ ...window, remaining: 100, limit: 100 }), null, 'unknown unit and unknown used percentage cannot imply 100 absolute credits');
  assert.equal(quotaRemaining({ ...window, used_percent: Number.NaN }), null);
  assert.equal(quotaRemaining({ ...window, used_percent: 120.25 }), null, 'out-of-range usage is not clamped into invented remaining quota');
  assert.deepEqual(quotaRemaining({ ...window, unit: 'requests', remaining: 25, limit: 100 }), { kind: 'amount', amount: 25, limit: 100, unit: 'requests' });
  assert.equal(quotaUnitMessage('requests'), 'quota.unitRequests');
  assert.equal(quotaUnitMessage('Tokens'), 'quota.unitTokens');
  assert.equal(quotaUnitMessage('Vendor Compute Units'), null, 'unrecognized supplier units stay verbatim');
});

test('quota countdown keeps minute, hour and day boundaries without sleeping or changing exact deadlines', () => {
  const now = Date.UTC(2026, 8, 15);
  for (const [milliseconds, zh, en] of [
    [0, '0分钟', '0m'], [59_999, '不到1分钟', 'less than 1 min'], [60_000, '1分钟', '1m'],
    [3_599_999, '59分钟', '59m'], [3_600_000, '1小时', '1h'],
    [86_399_999, '23小时59分钟', '23h 59m'], [86_400_000, '1天', '1d'],
    [167 * 3_600_000, '6天23小时', '6d 23h'], [90_180_000, '1天1小时3分钟', '1d 1h 3m'],
  ] as const) {
    const resetAt = now + milliseconds;
    assert.equal(formatCountdown(resetAt - now, 'zh-CN'), zh);
    assert.equal(formatCountdown(resetAt - now, 'en'), en);
  }
  for (const value of [null, undefined, Number.NaN, Infinity, -1]) assert.equal(formatCountdown(value, 'zh-CN'), '—');
});

test('compact quota selects a real named window, preserves ties and ignores unknown usage', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'code:primary_window', label: 'code:primary_window', used_percent: 51, used: null, unit: null, remaining: null, limit: null, reset_at: null, period_seconds: 18_000, source: 'codex_usage', reset_is_estimated: false, allowed: true, limit_reached: false };
  const weekly = { ...window, id: 'code:secondary_window', used_percent: 20, period_seconds: 604_800 };
  assert.equal(quotaHighestUsageWindow([weekly, window]), window);
  assert.equal(quotaHighestUsageWindow([window, { ...weekly, used_percent: 51 }]), window);
  assert.equal(quotaHighestUsageWindow([{ ...window, used_percent: null }]), undefined);
  assert.equal(quotaHighestUsageWindow([]), undefined);
  assert.equal(quotaUsedPercent({ ...window, used_percent: null, remaining: Infinity, limit: 100 }), null);
  assert.equal(quotaUsedPercent({ ...window, used_percent: null, remaining: 1, limit: Infinity }), null);
  const exceeded = { ...weekly, used_percent: 120.25 };
  assert.equal(quotaHighestUsageWindow([window, exceeded]), exceeded, 'only meter rendering clamps, never source evidence');
});

test('Codex window cadence follows supplier duration before internal primary or secondary role', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'code:primary_window', label: 'code:primary_window', used_percent: 0, used: null, remaining: null, limit: null, unit: null, reset_at: null, period_seconds: 18_000, source: 'codex_usage', reset_is_estimated: false, allowed: true, limit_reached: false };
  assert.deepEqual(quotaWindowPresentation('openai-codex', window), {
    scopeKey: 'quota.scopeCodex', periodKey: 'quota.periodFiveHour', supplierLabel: null, qualifier: null,
  });
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, id: 'code:secondary_window', period_seconds: 604_800 }).periodKey, 'quota.periodWeekly');
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, period_seconds: 604_800 }).periodKey, 'quota.periodWeekly');
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, period_seconds: null }).periodKey, 'quota.periodPrimary');
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, id: 'code_review:primary_window' }).scopeKey, 'quota.scopeCodexReview');
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, id: 'bengalfox_tokens:primary_window' }).qualifier, null, 'internal feature names are not model identities');
  assert.equal(quotaWindowPresentation('openai-codex', { ...window, id: 'legacy-primary', label: 'Supplier feature' }).qualifier, 'Supplier feature');
});

test('Kimi weekly usage is named semantically while unknown limit cadence is not guessed from reset dates', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'limit-0', label: 'limit-0', used_percent: 0, used: null, remaining: 100, limit: null, unit: null, reset_at: 1789428406870, period_seconds: null, source: 'kimi_usage', reset_is_estimated: false, allowed: null, limit_reached: null };
  assert.deepEqual(quotaWindowPresentation('kimi-oauth', window), {
    scopeKey: 'quota.scopeKimi', periodKey: 'quota.periodSupplier', supplierLabel: null, qualifier: null,
  });
  assert.equal(quotaWindowPresentation('kimi-oauth', { ...window, period_seconds: 18_000 }).periodKey, 'quota.periodFiveHour');
  for (const reset_at of [1789655206870, 1789465086257]) {
    const summary = { ...window, id: 'summary', label: 'summary', reset_at };
    assert.equal(quotaWindowPresentation('kimi-oauth', summary).periodKey, 'quota.periodWeekly');
    assert.equal(summary.reset_at, reset_at, 'presentation preserves the exact supplier reset date');
  }
  assert.equal(quotaWindowPresentation('other-provider', { ...window, id: 'summary', label: 'summary' }).periodKey, 'quota.periodSupplier');
});

test('Kimi total and calendar-month windows keep explicit semantics without inventing a reset or 30-day period', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'limit-0', label: 'limit-0', used_percent: null, used: null, remaining: null, limit: null, unit: null, reset_at: null, period_seconds: null, source: 'kimi_usage', reset_is_estimated: false, allowed: null, limit_reached: null };
  for (const [id, label, periodKey] of [
    ['total:limit-0', 'Total', 'quota.periodTotal'],
    ['calendar_month:limit-1', 'Monthly', 'quota.periodCalendarMonth'],
  ] as const) {
    const semantic = { ...window, id, label };
    assert.deepEqual(quotaWindowPresentation('kimi-oauth', semantic), {
      scopeKey: 'quota.scopeKimi', periodKey, supplierLabel: null, qualifier: null,
    });
    assert.equal(semantic.period_seconds, null);
    assert.equal(semantic.reset_at, null, 'the semantic window has no inferred reset date');
  }
  assert.equal(quotaWindowPresentation('kimi-oauth', { ...window, id: 'summary', label: 'summary' }).periodKey, 'quota.periodWeekly');
  assert.equal(quotaWindowPresentation('kimi-oauth', { ...window, period_seconds: 18_000 }).periodKey, 'quota.periodFiveHour');
});

test('quota observation state does not confuse a failed refresh or expired snapshot with current data', () => {
  const snapshot: UpstreamQuotaSnapshot = {
    contract_version: 'upstream_quota_v1', upstream_account_id: 'account', tenant_external_id: 'tenant', provider: 'openai-codex',
    status: 'ready', observed_at: 1_000, stale_after: 2_000, stale: false, freshness: 'fresh', plan_type: null, workspace: null,
    capabilities: { read: true, plan: true, workspace: false, window_amounts: false, window_amount_unit: false, window_percent: true, reset_credit_expiry: true, subscription_expiry: false, supplier_read_only: true, refreshes_credentials: false, consumes_reset_credit: false },
    subscription_active_until: null, credits: { balance: null, unlimited: null, has_credits: null, source: null }, windows: [], reset_credits: [],
    reset_capability: { provider_supported: true, implementation_available: false, prepare_available: false, confirmation_required: false, retryable: false, available_credits: null, applicable_credits: null, reason: 'quota_reset_not_supported', credit_error_code: null, evidence: 'server_driver_contract' },
    error_code: null,
  };
  assert.equal(quotaObservationState(snapshot, 1_500), 'current');
  assert.equal(quotaObservationState(snapshot, 1_500, true), 'historical');
  assert.equal(quotaObservationState({ ...snapshot, error_code: 'quota_transport_failed' }, 1_500), 'historical');
  assert.equal(quotaObservationState(snapshot, 2_000), 'historical');
  assert.equal(quotaObservationState({ ...snapshot, observed_at: null }, 1_500), 'unobserved');
  const zeroWindow = { id: 'code:primary_window', label: 'code:primary_window', used_percent: 0, used: null, remaining: null, limit: null, unit: null, reset_at: null, period_seconds: 18_000, source: 'codex_usage', reset_is_estimated: false, allowed: true, limit_reached: false };
  const exhausted = { ...snapshot, windows: [{ ...zeroWindow, used_percent: 100, allowed: false, limit_reached: true, period_seconds: 604_800 }], credits: { balance: '29792.9147550000', unlimited: false, has_credits: true, source: 'codex_usage' as const } };
  assert.equal(quotaSummaryPresentation(exhausted, 1500).key, 'providerDirectory.used');
  assert.equal(quotaWindowPresentation(exhausted.provider, exhausted.windows[0]).periodKey, 'quota.periodWeekly');
  assert.equal(quotaCreditPresentation(exhausted, 'en', 1500)?.state, 'reported', 'an exhausted plan window does not erase independent supplier credits');
  assert.match(quotaCreditPresentation(exhausted, 'en', 1500)?.explanation ?? '', /The unit is not stated yet/);
  for (const historical of [{ ...exhausted, stale: true }, { ...exhausted, status: 'error' as const }, { ...exhausted, error_code: 'quota_timeout' }]) {
    assert.match(quotaCreditPresentation(historical, 'en', 1500)?.message ?? '', /^Last observed:/);
  }
  assert.match(quotaCreditPresentation(exhausted, 'zh-CN', 2000)?.message ?? '', /^上次观测：/);
  assert.match(quotaCreditPresentation(exhausted, 'en', 1500, true)?.message ?? '', /^Last observed:/);
  assert.equal(quotaCreditPresentation({ ...exhausted, observed_at: null }, 'en', 1500), null);
  assert.equal(quotaCreditPresentation(snapshot, 'en', 1500), null);
  assert.equal(quotaCreditPresentation({ ...exhausted, credits: { ...exhausted.credits, has_credits: false } }, 'en', 1500)?.state, 'none');
  assert.equal(quotaCreditPresentation({ ...exhausted, credits: { ...exhausted.credits, has_credits: null } }, 'en', 1500)?.state, 'unknown');
  assert.deepEqual(quotaSummaryPresentation({ ...snapshot, windows: [zeroWindow], error_code: 'quota_transport_failed' }, 1_500), { key: 'providerDirectory.refreshFailedUsed', usedPercent: 0 });
  assert.deepEqual(quotaSummaryPresentation({ ...snapshot, status: 'error', observed_at: null, windows: [zeroWindow] }, 1_500), { key: 'providerDirectory.readFailed', usedPercent: null });
  const credit: UpstreamQuotaSnapshot['reset_credits'][number] = { status: 'available', granted_at: 1000, expires_at: 9000, source: 'codex_reset_credits' };
  assert.deepEqual(quotaResetCreditExpiry({ ...snapshot, reset_credits: [credit, { ...credit, expires_at: 5000 }, { ...credit, status: 'used', expires_at: 2000 }] }, 1500), { state: 'known', at: 5000 });
  assert.deepEqual(quotaResetCreditExpiry({ ...snapshot, reset_credits: [credit, { ...credit, expires_at: null }] }, 1500), { state: 'unknown' }, 'incomplete evidence cannot establish the earliest expiry');
  assert.deepEqual(quotaResetCreditExpiry(snapshot, 1500), { state: 'unknown' }, 'window reset dates cannot substitute for absent credit expiry');
  assert.deepEqual(quotaResetCreditExpiry({ ...snapshot, reset_credits: [credit] }, 10000), { state: 'none' }, 'expired credits never count as upcoming opportunities');
});

test('quota refresh diagnostics stay separate from the effective observation and remain sanitized', () => {
  const observed: UpstreamQuotaSnapshot = {
    contract_version: 'upstream_quota_v1', upstream_account_id: 'account', tenant_external_id: 'tenant', provider: 'openai-codex',
    status: 'ready', observed_at: 1_000, stale_after: 2_000, stale: false, freshness: 'fresh', plan_type: null, workspace: null,
    capabilities: { read: true, plan: true, workspace: false, window_amounts: false, window_amount_unit: false, window_percent: true, reset_credit_expiry: true, subscription_expiry: false, supplier_read_only: true, refreshes_credentials: false, consumes_reset_credit: false },
    subscription_active_until: null, credits: { balance: null, unlimited: null, has_credits: null, source: null }, windows: [], reset_credits: [], reset_capability: {
      provider_supported: true, implementation_available: false, prepare_available: false, confirmation_required: false, retryable: false, available_credits: null, applicable_credits: null, reason: 'quota_reset_not_supported', credit_error_code: null, evidence: 'server_driver_contract',
    }, error_code: null,
  };
  const failed: UpstreamQuotaSnapshot = {
    ...observed,
    status: 'error', observed_at: null, stale_after: null, freshness: 'unobserved', error_code: 'quota_timeout',
    attempts: [
      { endpoint_kind: 'usage', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'credits', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'https://secret.invalid/proxy', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'https://user:password@proxy.invalid', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'proxy.internal:1080', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'socks5h', attempt: 1, limit: 3, failure_stage: 'error', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'usage', attempt: 1, limit: 3, failure_stage: 'proxy_password', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
      { endpoint_kind: 'usage', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'proxy_password', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false },
    ],
    cache_hit: false,
  };
  const diagnostic = quotaRefreshDiagnostic(failed);
  assert.equal(diagnostic.error_code, 'quota_timeout');
  assert.equal(diagnostic.cache_hit, false);
  assert.equal(diagnostic.attempts.length, 1, 'unsafe endpoint and error fields are dropped');
  assert.deepEqual(diagnostic.attempts[0], { endpoint_kind: 'usage', attempt: 1, limit: 3, failure_stage: 'body', outcome: 'error', error_code: 'quota_timeout', elapsed_ms: 8000, retry_delay_ms: 200, trigger: 'manual', cache_hit: false });
  for (const unsafeCode of ['proxy.internal:1080', 'socks5h', 'proxy_password']) {
    assert.equal(quotaRefreshDiagnostic({ ...failed, error_code: unsafeCode }).error_code, null, `unknown top-level code ${unsafeCode} is discarded`);
  }
  const retained = quotaEffectiveSnapshot(observed, failed);
  assert.deepEqual(retained, { ...observed, stale: true, freshness: 'stale' }, 'the failed read keeps the last effective observation and marks it historical');
  assert.equal(quotaObservationState(retained), 'historical');
});

test('Kimi summary defaults to a real weekly window and honors only existing display choices', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'limit-0', label: 'limit-0', used_percent: 80, used: 80, remaining: 20, limit: 100, unit: null, reset_at: null, period_seconds: 18_000, source: 'kimi_usage', reset_is_estimated: false, allowed: null, limit_reached: null };
  const snapshot = { provider: 'kimi-oauth', windows: [window, { ...window, id: 'summary', used_percent: 10, period_seconds: 604_800 }] } as UpstreamQuotaSnapshot;
  assert.equal(quotaSummaryWindow(snapshot)?.id, 'summary');
  assert.equal(quotaSummaryWindow(snapshot, 'limit-0')?.id, 'limit-0');
  assert.equal(quotaSummaryWindow(snapshot, 'removed-window')?.id, 'summary');
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [window] })?.id, 'limit-0');
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [] }), undefined);
  assert.equal(quotaSummaryWindow({ ...snapshot, provider: 'openai-codex' })?.id, 'limit-0');
  const unknown = { ...snapshot, windows: [window, { ...window, id: 'summary', period_seconds: 604_800, used_percent: null, remaining: null }] };
  assert.equal(quotaUsedPercent(quotaSummaryWindow(unknown)!), null, 'unknown weekly use must not become a known short window');
});

test('Kimi summary prioritizes explicit exhaustion, preference, total or calendar month, then weekly and existing fallback', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'limit-0', label: 'limit-0', used_percent: 80, used: 80, remaining: 20, limit: 100, unit: null, reset_at: null, period_seconds: 18_000, source: 'kimi_usage', reset_is_estimated: false, allowed: null, limit_reached: null };
  const total = { ...window, id: 'total:limit-1', label: 'Total', used_percent: 30, used: 30, remaining: 70, period_seconds: null };
  const calendar = { ...window, id: 'calendar_month:limit-2', label: 'Monthly', used_percent: 40, used: 40, remaining: 60, period_seconds: null };
  const weekly = { ...window, id: 'summary', label: 'summary', used_percent: 10, used: 10, remaining: 90, period_seconds: null };
  const snapshot = { provider: 'kimi-oauth', windows: [window, weekly, calendar, total] } as UpstreamQuotaSnapshot;
  assert.equal(quotaSummaryWindow(snapshot)?.id, calendar.id, 'total and calendar-month windows share one supplier-ordered tier');
  assert.equal(quotaSummaryWindow(snapshot, window.id)?.id, window.id);
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [window, weekly, total] })?.id, total.id);
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [window, weekly] })?.id, weekly.id, 'legacy summary remains weekly with a null duration');
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [window] })?.id, window.id);

  const exhausted = { ...window, id: 'limit-exhausted', used_percent: 100, used: 100, remaining: 0 };
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [total, exhausted, weekly] }, total.id)?.id, exhausted.id, 'explicit exhaustion overrides a user preference');
  assert.equal(quotaSummaryWindow({ ...snapshot, windows: [total, { ...exhausted, used_percent: null, used: null, remaining: null, limit_reached: true }] })?.id, exhausted.id);
  assert.equal(quotaSummaryWindow({ ...snapshot, provider: 'openai-codex', windows: [weekly, window] }, weekly.id)?.id, weekly.id, 'other providers retain their existing preference and fallback');
});

test('Kimi exhaustion requires explicit evidence and a missing total implies neither exhaustion nor availability', () => {
  const window: UpstreamQuotaSnapshot['windows'][number] = { id: 'limit-0', label: 'limit-0', used_percent: null, used: null, remaining: 0, limit: null, unit: null, reset_at: null, period_seconds: 18_000, source: 'kimi_usage', reset_is_estimated: false, allowed: null, limit_reached: null };
  assert.equal(quotaWindowExhausted(window), false);
  assert.equal(quotaWindowExhausted({ ...window, used_percent: 100 }), false, 'a percentage without its total is not amount-based exhaustion evidence');
  assert.equal(quotaWindowExhausted({ ...window, allowed: false }), false, 'not allowed is distinct from exhausted');
  assert.equal(quotaWindowExhausted({ ...window, limit_reached: true }), true, 'an explicit supplier flag does not require a total');
  assert.equal(quotaWindowExhausted({ ...window, limit: 100 }), true);
  assert.equal(quotaWindowExhausted({ ...window, remaining: null, used: 100, limit: 100 }), true);
  assert.equal(quotaWindowExhausted({ ...window, remaining: null, used_percent: 100, limit: 100 }), true);
  assert.equal(quotaWindowExhausted({ ...window, remaining: 1, limit: 100 }), false, 'this still does not assert request availability');
  assert.equal(quotaUsedPercent(window), null);
  assert.equal(quotaRemaining(window), null);
  assert.equal(window.allowed, null);
});
