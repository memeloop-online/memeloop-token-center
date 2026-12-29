import { useEffect, useState } from 'react';
import { api, ApiError } from '../api';
import { Button, LoadingState, Notice } from '../design-system';
import { formatNumber, formatPercent } from '../format';
import { useI18n } from '../i18n';
import { useQuotaWindowLabel } from './QuotaSummary';
import { UPSTREAM_QUOTA_READ_TIMEOUT_MILLIS } from './upstreamQuota';

type Scope = { accountId: string; tenant: string; token: string; provider: string };
type Cycle = {
  upstream_account_id: string; window_id: string; period_seconds: number;
  reset_at: number; observed_at: number; remaining_fraction: number | null;
  weekly_discontinuity?: 'overlap' | 'gap' | null;
  first_observation?: {
    observed_at: number; remaining_fraction: number;
    weekly: { id: string; reset_at: number; remaining_fraction: number }[];
  } | null;
  weekly: { id: string; period_seconds: number; remaining_fraction: number | null }[];
  costs: { model: string; currency: string; requests: number; cost_micros: number }[];
};
const week = 7 * 86_400_000;

export function QuotaHistory(props: Scope) {
  const { t, locale } = useI18n();
  const [end, setEnd] = useState<number>();
  const [offset, setOffset] = useState(0);
  const to = (end ?? 0) - offset * week;
  return <div className="upstream-quota-details" style={{ overflowWrap: 'anywhere' }}>
    <div className="upstream-quota-meta">
      <Button type="button" disabled={!props.tenant} aria-expanded={end !== undefined}
        onClick={() => { setOffset(0); setEnd(end === undefined ? Date.now() : undefined); }}>{t('quota.history')}</Button>
      {end !== undefined && <>
        <Button type="button" onClick={() => setOffset(offset + 1)}>{t('quota.older')}</Button>
        <Button type="button" disabled={!offset} onClick={() => setOffset(offset - 1)}>{t('quota.newer')}</Button>
      </>}
    </div>
    {end !== undefined && <>
      <p>{t('quota.historyRange', { from: new Date(to - week).toLocaleString(locale), to: new Date(to).toLocaleString(locale) })}</p>
      <HistoryPage key={to} {...props} to={to} />
    </>}
  </div>;
}

function HistoryPage({ accountId, tenant, token, provider, to }: Scope & { to: number }) {
  const { t, locale } = useI18n();
  const label = useQuotaWindowLabel();
  const [attempt, setAttempt] = useState(0);
  const [result, setResult] = useState<Cycle[] | 'quota.errorPermission' | 'quota.historyFailed'>();
  useEffect(() => {
    const controller = new AbortController();
    api<{ cost_basis: string; results: Cycle[] }>('/internal/v1/upstreams/quota/history', token, {
      method: 'POST', body: JSON.stringify({ tenant_external_id: tenant, account_ids: [accountId], from: to - week, to }),
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(UPSTREAM_QUOTA_READ_TIMEOUT_MILLIS)]),
    }).then(({ cost_basis, results }) => {
      if (controller.signal.aborted) return;
      if (cost_basis !== 'mtc_recorded' || results.some(row => row.upstream_account_id !== accountId
        || row.reset_at < to - week || row.reset_at >= to)) throw new Error('Quota history scope mismatch');
      setResult(results);
    }).catch(reason => {
      if (!controller.signal.aborted) setResult(reason instanceof ApiError && [401, 403].includes(reason.status)
        ? 'quota.errorPermission' : 'quota.historyFailed');
    });
    return () => controller.abort();
  }, [accountId, tenant, token, to, attempt]);

  if (!result) return <LoadingState label={t('common.loading')} variant="compact" />;
  if (typeof result === 'string') return <Notice><p>{t(result)}</p>
    {result === 'quota.historyFailed' && <Button type="button" onClick={() => { setResult(undefined); setAttempt(attempt + 1); }}>{t('common.retry')}</Button>}
  </Notice>;
  if (!result.length) return <p>{t('quota.historyEmpty')}</p>;
  const unknown = t('quota.historyUnknown');
  const percent = (fraction: number | null) => fraction == null || !Number.isFinite(fraction)
    ? unknown : formatPercent(fraction, locale);
  const name = (id: string, period_seconds: number) => label(provider, { id, label: id, period_seconds });
  return <>
    <p>{t('quota.historyCosts')}</p>
    <div className="upstream-quota-windows">{result.map(row =>
      <section className="upstream-quota-window" key={`${row.window_id}:${row.reset_at}`}>
        <b>{name(row.window_id, row.period_seconds)}</b>
        <p>{t('quota.historyEnd', { time: new Date(row.reset_at).toLocaleString(locale) })}</p>
        {row.weekly_discontinuity === 'overlap' && <p>{t('quota.historyOverlap')}</p>}
        {row.weekly_discontinuity === 'gap' && <p>{t('quota.historyGap')}</p>}
        <p>{t('quota.historyFirst', { time: row.first_observation
          ? new Date(row.first_observation.observed_at).toLocaleString(locale) : unknown })}</p>
        {row.first_observation && <p>{t('quota.historyFirstBalance', {
          value: percent(row.first_observation.remaining_fraction),
          weekly: row.first_observation.weekly.map(w =>
            `${name(w.id, 604800)} ${percent(w.remaining_fraction)}`).join(' · ') || unknown,
        })}</p>}
        <p>{t('quota.historyObserved', { time: new Date(row.observed_at).toLocaleString(locale) })}</p>
        <p>{t('quota.historyUsed', { value: percent(row.remaining_fraction == null ? null : 1 - row.remaining_fraction) })}</p>
        <p>{t('quota.historyWeekly', { value: row.weekly.map(w =>
          `${name(w.id, w.period_seconds)} ${percent(w.remaining_fraction)}`).join(' · ') || unknown })}</p>
        {row.costs.length ? row.costs.map(cost =>
          <p key={JSON.stringify([cost.model, cost.currency])}>{t('quota.historyCost', {
            model: cost.model || unknown, currency: cost.currency || unknown,
            amount: Number.isSafeInteger(cost.cost_micros) ? formatNumber(cost.cost_micros / 1_000_000, locale, 6) : unknown,
            count: Number.isSafeInteger(cost.requests) ? formatNumber(cost.requests, locale) : unknown,
          })}</p>) : <p>{t('quota.historyNoCost')}</p>}
      </section>)}</div>
  </>;
}
