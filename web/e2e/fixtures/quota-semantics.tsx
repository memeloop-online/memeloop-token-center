import { createRoot } from 'react-dom/client';
import { MtcFluentProvider } from '../../src/design-system';
import { I18nProvider } from '../../src/i18n';
import { UpstreamQuotaDetails } from '../../src/operator/UpstreamQuotaPanel';
import { QuotaSummary } from '../../src/operator/QuotaSummary';
import type { UpstreamQuotaSnapshot } from '../../src/operator/upstreamQuota';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';

window.fetch = async () => { throw new Error('Network forbidden in quota semantics fixture'); };

const resetCapability: UpstreamQuotaSnapshot['reset_capability'] = {
  provider_supported: false, implementation_available: false, prepare_available: false,
  confirmation_required: false, retryable: false, available_credits: null,
  applicable_credits: null, reason: 'supplier_unsupported', credit_error_code: null, evidence: 'server_driver_contract',
};
const retained: UpstreamQuotaSnapshot = {
  contract_version: 'upstream_quota_v1', upstream_account_id: 'retained', tenant_external_id: 'default', provider: 'openai-codex',
  status: 'ready', observed_at: Date.UTC(2026, 8, 14, 12, 25, 44), stale_after: Date.UTC(2026, 8, 14, 12, 26, 14), stale: true, freshness: 'stale', plan_type: 'Plus', workspace: null,
  capabilities: { read: true, plan: true, workspace: false, window_amounts: false, window_amount_unit: false, window_percent: true, reset_credit_expiry: true, subscription_expiry: false, supplier_read_only: true, refreshes_credentials: false, consumes_reset_credit: false }, subscription_active_until: null,
  credits: { balance: '0', unlimited: false, has_credits: true, source: 'codex_usage' },
  windows: [{ id: 'code:primary_window', label: 'code:primary_window', used_percent: 0, used: null, remaining: null, limit: null, unit: null, reset_at: null, period_seconds: 18_000, source: 'codex_usage', reset_is_estimated: false, allowed: true, limit_reached: false }],
  reset_capability: resetCapability, reset_credits: [], error_code: 'quota_transport_failed',
};
const unobserved: UpstreamQuotaSnapshot = {
  ...retained, upstream_account_id: 'unobserved', status: 'error', observed_at: null, stale_after: null, stale: false, plan_type: null,
  // Defensive fixture: inconsistent zero values must remain hidden without a confirmed observation.
  credits: { balance: '0', unlimited: false, has_credits: true, source: null },
  windows: [{ ...retained.windows[0], id: 'code:secondary_window', period_seconds: 604_800 }],
};

function Preview() {
  const now = Date.now();
  const summarySnapshot: UpstreamQuotaSnapshot = { ...retained, status: 'ready', stale: false, stale_after: null, error_code: null, reset_credits: [{ status: 'available', granted_at: now - 60_000, expires_at: now + 3_600_000, source: 'codex_reset_credits' }], windows: [
    { ...retained.windows[0], used_percent: 51, reset_at: Date.UTC(2030, 0, 2, 10) },
    { ...retained.windows[0], id: 'code:secondary_window', period_seconds: 604_800, used_percent: 20, reset_at: Date.UTC(2030, 0, 3, 11), reset_is_estimated: true },
    { ...retained.windows[0], id: 'code_review:primary_window', used_percent: null, reset_at: null },
  ] };
  const kimi: UpstreamQuotaSnapshot = { ...summarySnapshot, upstream_account_id: 'kimi-7021', provider: 'kimi-oauth', windows: [
    { ...summarySnapshot.windows[0], id: 'limit-0', label: 'limit-0', source: 'kimi_usage', used_percent: 80, period_seconds: 18_000 },
    { ...summarySnapshot.windows[0], id: 'summary', label: 'summary', source: 'kimi_usage', used_percent: 10, period_seconds: 604_800 },
  ] };
  const kimiLongWindows: UpstreamQuotaSnapshot = { ...kimi, upstream_account_id: 'kimi-long-windows', windows: [
    { ...kimi.windows[0], id: 'total:limit-0', label: 'Total', used: 30, used_percent: 30, remaining: 70, limit: 100, period_seconds: null, reset_at: null },
    { ...kimi.windows[0], id: 'calendar_month:limit-1', label: 'Monthly', used: 40, used_percent: 40, remaining: 60, limit: 100, period_seconds: null, reset_at: null },
    { ...kimi.windows[1], period_seconds: null, reset_at: null },
    { ...kimi.windows[0], reset_at: null },
  ] };
  return <main className="main"><article className="panel">
    <h1>Quota semantics · no network</h1>
    <section data-case="kimi-choice"><QuotaSummary snapshot={kimi} /><UpstreamQuotaDetails snapshot={kimi} /></section>
    <section data-case="kimi-other-account"><QuotaSummary snapshot={{ ...kimi, upstream_account_id: 'another-kimi' }} /></section>
    <section data-case="kimi-long-windows"><QuotaSummary snapshot={kimiLongWindows} showWindowReset /><UpstreamQuotaDetails snapshot={kimiLongWindows} /></section>
    <section data-case="kimi-exhausted"><QuotaSummary snapshot={{ ...kimiLongWindows, upstream_account_id: 'kimi-exhausted', windows: [...kimiLongWindows.windows, { ...kimi.windows[0], id: 'limit-exhausted', label: 'limit-exhausted', used: 100, used_percent: 100, remaining: 0, limit: 100, reset_at: null }] }} showWindowReset /></section>
    <section data-case="summary"><QuotaSummary snapshot={summarySnapshot} showResetCreditExpiryInTooltip /></section>
    <section data-case="summary-no-expiry"><QuotaSummary snapshot={{ ...summarySnapshot, capabilities: { ...summarySnapshot.capabilities, reset_credit_expiry: false } }} showResetCreditExpiryInTooltip /></section>
    <section data-case="summary-credit-unknown"><QuotaSummary snapshot={{ ...summarySnapshot, reset_credits: [{ status: 'available', granted_at: now - 60_000, expires_at: null, source: 'codex_reset_credits' }] }} showResetCreditExpiryInTooltip /></section>
    <section data-case="summary-credit-none"><QuotaSummary snapshot={{ ...summarySnapshot, reset_capability: { ...summarySnapshot.reset_capability, available_credits: 0 }, reset_credits: [] }} showResetCreditExpiryInTooltip /></section>
    <section data-case="summary-retained"><QuotaSummary snapshot={retained} refreshFailed /></section>
    <section data-case="summary-expiring"><QuotaSummary snapshot={{ ...retained, error_code: null, stale: false, stale_after: Date.now() + 5_000 }} /></section>
    <section data-case="summary-unobserved"><QuotaSummary snapshot={unobserved} /></section>
    <section className="upstream-quota" aria-label="Retained failed refresh" data-case="retained"><UpstreamQuotaDetails snapshot={retained} /></section>
    <section className="upstream-quota" aria-label="Failed refresh without observation" data-case="unobserved"><UpstreamQuotaDetails snapshot={unobserved} /></section>
    <section className="upstream-quota" aria-label="Unmapped supplier feature" data-case="unmapped"><UpstreamQuotaDetails snapshot={{ ...retained, credits: { balance: '0', unlimited: false, has_credits: true, source: null }, windows: [{ ...retained.windows[0], id: 'Codex_bengalfox:primary_window', label: 'Codex_bengalfox' }] }} /></section>
    <section className="upstream-quota" aria-label="Supplier credits without balance" data-case="missing-balance"><UpstreamQuotaDetails snapshot={{ ...retained, credits: { balance: null, source: 'codex_usage', unlimited: null, has_credits: true } }} /></section>
  </article></main>;
}

createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><Preview /></MtcFluentProvider></I18nProvider>);
