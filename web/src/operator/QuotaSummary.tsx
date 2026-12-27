import { useQuotaWindowPreference } from './hooks/useQuotaWindowPreference';
import { DetailTooltip, ProgressBar, Select } from '../design-system';
import { formatNumber, formatPercent } from '../format';
import { useI18n } from '../i18n';
import { quotaSummaryWindow, quotaObservationState, quotaRemaining, quotaResetCreditExpiry, quotaSummaryPresentation, quotaUnitMessage, quotaUsedPercent, quotaWindowPresentation, type UpstreamQuotaSnapshot } from './upstreamQuota';
import './upstreamQuota.css';
import { useQuotaClock } from './useQuotaClock';
import { quotaCreditPresentation } from './upstreamQuota';

export function QuotaResetCreditExpiry({ snapshot, now, as: Tag = 'span' }: { snapshot: UpstreamQuotaSnapshot; now?: number; as?: 'span' | 'p' }) {
  const { t, locale } = useI18n();
  const clock = useQuotaClock();
  if (!snapshot.capabilities?.reset_credit_expiry) return null;
  const expiry = quotaResetCreditExpiry(snapshot, now ?? clock);
  return <Tag data-reset-credit-expiry={expiry.state}>{t(expiry.state === 'known' ? 'quota.creditExpiresAt' : expiry.state === 'none' ? 'quota.noUnexpiredCredits' : 'quota.creditExpiryUnknown', { time: expiry.at === undefined ? '—' : new Date(expiry.at).toLocaleString(locale) })}</Tag>;
}

export function QuotaCredits({ snapshot, now, refreshFailed = false, compact = false }: { snapshot: UpstreamQuotaSnapshot; now: number; refreshFailed?: boolean; compact?: boolean }) {
  const { t, locale } = useI18n();
  const presentation = quotaCreditPresentation(snapshot, locale, now, refreshFailed);
  if (!presentation) return null;
  const historical = quotaObservationState(snapshot, now, refreshFailed) === 'historical';
  const balance = typeof snapshot.credits.balance === 'string' && snapshot.credits.balance.trim() !== ''
    ? t(historical ? 'quota.lastObservedBalance' : 'quota.balance', { amount: snapshot.credits.balance })
    : undefined;
  const unlimited = snapshot.credits.unlimited === true ? t(historical ? 'quota.lastObservedUnlimitedCredits' : 'quota.unlimitedCredits') : undefined;
  if (compact) return <div className="upstream-quota-credit-summary" data-quota-extra-credits={presentation.state}>
    <DetailTooltip content={<><p>{presentation.message}</p><p>{presentation.explanation}</p></>}>
      <span tabIndex={0}>{[balance, unlimited].filter(Boolean).join(' · ') || presentation.message}<span className="quota-credit-info" aria-hidden="true">ⓘ</span></span>
    </DetailTooltip>
  </div>;
  return <div data-quota-extra-credits={presentation.state}>
    <p>{presentation.message}</p>
    {balance && <p>{balance}</p>}
    {unlimited && <p>{unlimited}</p>}
    <p>{presentation.explanation}</p>
  </div>;
}

/** Compact and expanded quota surfaces share the supplier-window naming contract. */
export function useQuotaWindowLabel() {
  const { t } = useI18n();
  return (provider: string, window: Parameters<typeof quotaWindowPresentation>[1]) => {
    const presentation = quotaWindowPresentation(provider, window);
    const baseScope = presentation.supplierLabel ?? t(presentation.scopeKey);
    const scope = presentation.qualifier ? t('quota.scopeWithQualifier', { scope: baseScope, qualifier: presentation.qualifier }) : baseScope;
    return t('quota.windowLabel', { scope, period: t(presentation.periodKey) });
  };
}

export function QuotaSummary({
  snapshot,
  refreshFailed = false,
  now: suppliedNow,
  mode = 'used',
  showWindowReset = false,
  showResetCreditExpiryInTooltip = false,
}: {
  snapshot?: UpstreamQuotaSnapshot;
  refreshFailed?: boolean;
  now?: number;
  mode?: 'used' | 'remaining';
  showWindowReset?: boolean;
  showResetCreditExpiryInTooltip?: boolean;
}) {
  const { t, locale } = useI18n();
  const clock = useQuotaClock();
  const now = suppliedNow ?? clock;
  const label = useQuotaWindowLabel();
  const preference = useQuotaWindowPreference(snapshot);
  const presentation = quotaSummaryPresentation(snapshot, now, refreshFailed, preference.value);
  const highest = snapshot ? quotaSummaryWindow(snapshot, preference.value) : undefined;
  const text = t(presentation.key, {
    name: highest && snapshot ? label(snapshot.provider, highest) : '',
    percent: formatPercent(presentation.usedPercent === null ? null : presentation.usedPercent / 100, locale),
  });
  if (!snapshot || quotaObservationState(snapshot, now, refreshFailed) === 'unobserved' || snapshot.status === 'unsupported' || !snapshot.windows.length) return <span className="quota-summary-status">{text}</span>;
  const historical = quotaObservationState(snapshot, now, refreshFailed) === 'historical';
  const resetText = (window: UpstreamQuotaSnapshot['windows'][number]) => {
    if (window.reset_at === null || !Number.isFinite(window.reset_at)) return undefined;
    if (window.reset_at <= now) return t('quota.resetElapsed');
    return t(window.reset_is_estimated ? 'quota.estimatedResetAt' : 'quota.resetAt', { time: new Date(window.reset_at).toLocaleString(locale) });
  };
  const windowResetAtText = (window: UpstreamQuotaSnapshot['windows'][number]) => window.reset_at === null || !Number.isFinite(window.reset_at)
    ? t('quota.resetTimeUnknown')
    : t(window.reset_is_estimated ? 'quota.estimatedResetAt' : 'quota.resetAt', { time: new Date(window.reset_at).toLocaleString(locale) });
  const remainingText = (window: UpstreamQuotaSnapshot['windows'][number]) => {
    const remaining = quotaRemaining(window);
    if (!remaining) return t('quota.remainingUnknown');
    if (remaining.kind === 'percent') return t('quota.remainingPercent', { percent: formatPercent(remaining.percent / 100, locale) });
    const unitKey = quotaUnitMessage(remaining.unit);
    return t('quota.remainingWithUnit', { amount: formatNumber(remaining.amount, locale), limit: remaining.limit === null ? '—' : formatNumber(remaining.limit, locale), unit: unitKey ? t(unitKey) : remaining.unit });
  };
  const content = <div className="quota-summary-tooltip">
    <p>{t(historical ? 'quota.lastObservedAt' : 'quota.observedAt', { time: new Date(snapshot.observed_at!).toLocaleString(locale) })}</p>
    {historical && <p>{text}</p>}
    <QuotaCredits snapshot={snapshot} now={now} refreshFailed={refreshFailed} />
    {showResetCreditExpiryInTooltip && <QuotaResetCreditExpiry snapshot={snapshot} now={now} as="p" />}
    <ul>{snapshot.windows.map(window => <li key={window.id}>
      <span>{label(snapshot.provider, window)}</span>
      <strong>{mode === 'remaining' ? t('quota.usedPercentValue', { percent: formatPercent(quotaUsedPercent(window) === null ? null : quotaUsedPercent(window)! / 100, locale) }) : formatPercent(quotaUsedPercent(window) === null ? null : quotaUsedPercent(window)! / 100, locale)}</strong>
      {mode === 'remaining' && <span>{remainingText(window)}</span>}
      <span className="quota-summary-window-reset" data-quota-window-reset={window.id}>{windowResetAtText(window)}</span>
      {window.limit_reached === true && <span>{t('quota.limitReached')}</span>}
      {window.allowed === false && window.limit_reached !== true && <span>{t('quota.notAllowed')}</span>}
    </li>)}</ul>
  </div>;
  return <DetailTooltip content={content}><span className="quota-summary" tabIndex={0}>
    {mode === 'remaining' && highest ? <>
      <span>{label(snapshot.provider, highest)}</span>
      <span className="quota-summary-value">{remainingText(highest)}</span>
      {historical && <span className="quota-summary-provenance">{text}</span>}
    </> : <>
      <span>{text}</span>
      {showWindowReset && highest && resetText(highest) && <span className="quota-summary-reset">{resetText(highest)}</span>}
    </>}
    {highest && presentation.usedPercent !== null && (mode === 'used' || quotaRemaining(highest) !== null) && <ProgressBar className="quota-summary-meter" max={100} value={Math.max(0, Math.min(100, mode === 'remaining' ? 100 - presentation.usedPercent! : presentation.usedPercent!))} role="meter" aria-valuetext={mode === 'remaining' ? `${label(snapshot.provider, highest)} ${remainingText(highest)}${historical ? ` · ${text}` : ''}` : text} aria-label={t(mode === 'remaining' ? 'quota.remainingWindow' : historical ? 'quota.lastObservedUsedPercent' : 'quota.usedPercent', { name: label(snapshot.provider, highest) })} />}
  </span></DetailTooltip>;
}

/** Only supplier-observed windows are offered; changing this never reads quota. */
export function QuotaWindowSelector({ snapshot }: { snapshot: UpstreamQuotaSnapshot }) {
  const { t } = useI18n();
  const label = useQuotaWindowLabel();
  const preference = useQuotaWindowPreference(snapshot);
  if (snapshot.windows.length < 2) return null;
  return <label className="quota-window-display-choice">
    <span>{t('quota.displayWindow')}</span>
    <Select value={preference.value ?? ''} onChange={event => preference.select(event.target.value)}>
      <option value="">{t(snapshot.provider === 'kimi-oauth' ? 'quota.displayWeeklyDefault' : 'quota.displayHighestDefault')}</option>
      {snapshot.windows.map(window => <option key={window.id} value={window.id}>{label(snapshot.provider, window)}</option>)}
    </Select>
  </label>;
}
