import { formatMilliseconds } from './format.js';
import type { Locale } from './i18n.js';
import { RETIRED_CREDENTIAL } from './identityPresentation.js';
import type { RequestView } from './types.js';

const tokenCount = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;

/** Nonnegative finite safe milliseconds; fractional, negative or unsafe timing telemetry is unusable. */
const timingMs = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;

export function requestIsPending(request: RequestView): boolean {
  return request.operational_terminal == null && request.status_code === null;
}

export function requestSettlementPending(request: RequestView): boolean {
  return requestIsPending(request)
    || (request.operational_terminal != null && request.operational_terminal.financial_state !== 'applied');
}

/** Recorded terminal failure evidence, including client disconnects recorded as 499. */
export function requestFailed(request: RequestView): boolean {
  return !requestIsPending(request) && (Boolean(request.error_code) || (request.status_code ?? 0) >= 400);
}

/**
 * Pending usage is never actual: it is not yet settled and must not count toward
 * aggregate traffic. Failed requests only have actual usage when the provider
 * reported it; estimates, settlement ceilings and unobserved or unrecorded counts
 * stay in details instead of being presented as actual consumption.
 */
export function requestUsageIsActual(request: RequestView): boolean {
  if (requestSettlementPending(request) || !tokenCount(request.input_tokens) || !tokenCount(request.output_tokens)) return false;
  return request.usage_basis !== 'provider_estimated'
    && request.usage_basis !== 'contract_ceiling'
    && request.usage_basis !== 'not_observed'
    && (!requestFailed(request) || request.usage_basis === 'provider_reported');
}

/** Stored input includes both cache components, including normalized Anthropic usage. */
export function nonCachedRequestInput(request: RequestView): number | null {
  if (requestSettlementPending(request)) return null;
  const { input_tokens: input, cached_input_tokens: cached, cache_write_tokens: written } = request;
  if (!tokenCount(input) || !tokenCount(cached) || !tokenCount(written) || cached + written > input) return null;
  return input - cached - written;
}

/** End-to-end output throughput for successful provider-reported requests, not an inferred model decoding speed. */
export function averageRequestOutputTps(request: RequestView): number | null {
  if (request.usage_basis !== 'provider_reported' || request.compaction === true || requestSettlementPending(request) || requestFailed(request) || !tokenCount(request.output_tokens)
    || !timingMs(request.duration_ms) || request.duration_ms <= 0) return null;
  const rate = request.output_tokens * 1000 / request.duration_ms;
  return Number.isFinite(rate) ? rate : null;
}

/** Gateway-observed output rate for successful provider-reported requests over the recorded first-to-last-output interval; never a supplier-internal model decoding measurement. */
export function generationRequestOutputTps(request: RequestView): number | null {
  const first = request.first_output_ms;
  const generation = request.generation_duration_ms;
  if (request.usage_basis !== 'provider_reported' || request.compaction === true || requestSettlementPending(request) || requestFailed(request) || !tokenCount(request.output_tokens)
    || !timingMs(first) || !timingMs(generation) || generation <= 0) return null;
  if (!timingMs(request.duration_ms) || request.duration_ms < first + generation) return null;
  const rate = request.output_tokens * 1000 / generation;
  return Number.isFinite(rate) ? rate : null;
}

export function requestUsageCopy(request: RequestView, locale: string) {
  const zh = locale === 'zh-CN';
  if (requestSettlementPending(request)) return {
    label: zh ? '用量待确认' : 'Usage awaiting confirmation',
    hint: zh ? '实际用量尚未确认。' : 'Actual usage is awaiting confirmation.',
  };
  switch (request.usage_basis) {
    case 'provider_reported': return { label: zh ? '上游报告用量' : 'Provider-reported usage', hint: zh ? '词元数量由上游报告；速率使用网关记录的时间。' : 'Token counts reported by the provider; throughput uses gateway-recorded timing.' };
    case 'provider_estimated': return { label: zh ? '估算用量' : 'Estimated usage', hint: zh ? '词元数量为估算值，实际输出速率未知。' : 'Token counts are estimated; actual output throughput is unknown.' };
    case 'contract_ceiling': return { label: zh ? '结算上限' : 'Settlement ceiling', hint: zh ? '词元数量为保守结算上限；实际用量与速率请以供应商记录为准。' : 'Token counts are conservative settlement ceilings; use provider records for actual usage and throughput.' };
    case 'not_observed': return { label: zh ? '未观测用量' : 'Usage not observed', hint: zh ? '未观测到实际词元用量；记录计数不能作为实际输出或速率。' : 'Actual token usage was not observed; recorded counts cannot represent actual output or throughput.' };
    default: return { label: zh ? '用量来源未记录' : 'Usage source not recorded', hint: zh ? '历史词元计数来源未记录，不能确认实际输出速率。' : 'The source of historical token counts was not recorded; actual output throughput cannot be confirmed.' };
  }
}

export function requestCostCopy(request: RequestView, locale: string) {
  const zh = locale === 'zh-CN';
  /** Recorded local ledger amounts stay visible in details, explicitly labelled as local settlement rather than supplier usage. */
  const ledgerLabel = zh ? '本地账本金额' : 'Local ledger amount';
  if (requestSettlementPending(request)) return {
    unknown: true,
    ledgerLabel,
    label: zh ? '待结算' : 'Awaiting settlement',
    hint: requestIsPending(request)
      ? (zh ? '请求仍在进行中，费用尚未结算。' : 'The request is still in progress; cost has not been settled.')
      : (zh ? '请求已结束，费用待确认。' : 'The request has ended. Cost awaits confirmation.'),
  };
  if (requestDisplayedCost(request) === '') return {
    unknown: true, ledgerLabel,
    label: zh ? '费用待确认' : 'Cost awaiting confirmation',
    hint: zh ? '尚无已确认的费用。' : 'No confirmed cost is available yet.',
  };
  if (request.operational_terminal?.financial_state === 'applied') return {
    unknown: false, ledgerLabel, label: '',
    hint: zh ? '费用已结算；请求结果独立记录。' : 'Cost is settled; the request outcome is recorded separately.',
  };
  if (request.usage_basis === 'contract_ceiling') return {
    unknown: false,
    ledgerLabel,
    label: '',
    hint: zh
      ? '历史本地结算采用保守合同上限；供应商实际用量与发票请以供应商记录为准。'
      : 'Historical local settlement used a conservative contract ceiling; use provider records for actual usage and invoice details.',
  };
  return {
    unknown: false,
    ledgerLabel,
    label: '',
    hint: zh
      ? '本地已结算金额；供应商实际用量请以供应商记录为准。'
      : 'Locally settled amount; consult provider records for actual usage.',
  };
}

/** Total time, the wait until the upstream starts returning, and the output interval after that. */
export function requestDurationTooltip(request: RequestView, locale: Locale): string {
  const zh = locale === 'zh-CN';
  const lines: string[] = [];
  const push = (label: string, value: number | null | undefined) => {
    if (!timingMs(value)) return;
    lines.push(`${label}: ${formatMilliseconds(value, locale)}`);
  };
  push(zh ? '总耗时' : 'Total', request.duration_ms);
  push(zh ? '等待上游开始返回' : 'Waiting for the upstream to start', request.first_output_ms);
  push(zh ? '上游返回内容' : 'Upstream output', request.generation_duration_ms);
  if (timingMs(request.duration_ms) && timingMs(request.first_output_ms) && timingMs(request.generation_duration_ms)) {
    const local = request.duration_ms - request.first_output_ms - request.generation_duration_ms;
    if (local > 0) push(zh ? '网关本地处理' : 'Gateway local work', local);
  }
  return lines.join(' · ');
}

export function requestDisplayedCost(request: RequestView): string {
  if (requestSettlementPending(request) || typeof request.cost !== 'string' || !request.cost.trim()) return '';
  return request.cost;
}

export function requestCredentialLabel(request: RequestView, fallback: string | undefined): { label: string } | { key: 'request.unnamedCredential' | 'request.missingCredential' | 'request.retiredCredential' } {
  if (request.credential_identity) {
    const label = request.credential_identity.key_alias?.trim();
    if (label === RETIRED_CREDENTIAL) return { key: 'request.retiredCredential' };
    return label ? { label } : { key: 'request.unnamedCredential' };
  }
  return request.credential_identity === undefined && fallback?.trim()
    ? { label: fallback.trim() } : { key: 'request.missingCredential' };
}

export function requestColumnFilter(id: string, label: string, locale: string): string | false {
  if (!['receivedAt', 'credential', 'model', 'session'].includes(id)) return false;
  return locale === 'zh-CN' ? `筛选${label}` : `Filter ${label}`;
}

export function requestColumnHint(locale: string) {
  return locale === 'zh-CN'
    ? '列筛选仅匹配已加载的请求。会话列也可输入 MTC 会话 ID 或客户端线程、会话 ID。清空输入框可取消筛选。'
    : 'Column filters match text in loaded requests only. In Session, you can also enter an MTC session ID or a client thread or session ID. Clear a field to remove its filter.';
}
