import { LocalSettlementNotice, localSettlementLabel } from '../LocalSettlementNotice';
import { useEffect, useState } from 'react';
import { api } from '../api';
import { DataSurface, DetailTooltip, LoadingState } from '../design-system';
import { Metric, RequestTable } from '../components';
import { formatCompactCurrency, formatMetricDisplay, formatNumber, formatPercent } from '../format';
import { useI18n } from '../i18n';
import { LimitSnapshot } from '../LimitSnapshot';
import { AnalyticsMetric } from '../operator/AnalyticsMetric';
import type { KeyLimitSnapshot, KeyView, RequestView, SelfStats } from '../types';
import { selfErrorMessage } from './errors';
import { emptyRequestFilters, requestsPath, statsPath } from './requestPaths';
import './overviewMetrics.css';

const overviewRequestCount = 5;

export function OverviewPage({ credential, credentialView, onError, onOpenRequest, onOpenSession }: {
  credential: string;
  credentialView: KeyView;
  onError: (message: string) => void;
  onOpenRequest: (request: RequestView) => void;
  onOpenSession: (sessionId: string) => void;
}) {
  const { locale, t } = useI18n();
  const [currentKey, setCurrentKey] = useState(credentialView);
  const [stats, setStats] = useState<SelfStats>();
  const [limits, setLimits] = useState<KeyLimitSnapshot>();
  const [recentRequests, setRecentRequests] = useState<RequestView[] | null>();

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    const filters = { ...emptyRequestFilters, from: new Date(Date.now() - 86_400_000).toISOString() };
    onError('');
    async function load<T>(path: string, show: (value: T) => void, failed?: () => void) {
      try {
        const value = await api<T>(path, credential, { signal });
        if (!signal.aborted) show(value);
      } catch (reason) {
        if (signal.aborted) return;
        failed?.();
        onError(selfErrorMessage(reason, t, t('common.requestFailed')));
      }
    }
    void load<KeyView>('/self/v1/key', setCurrentKey);
    void load<KeyLimitSnapshot>('/self/v1/key/limits', setLimits);
    void load<SelfStats>(statsPath(filters), setStats);
    void load<RequestView[]>(requestsPath(emptyRequestFilters, undefined, overviewRequestCount), setRecentRequests, () => setRecentRequests(null));
    return () => controller.abort();
  }, [credential]);

  const summary = stats?.summary;
  const balance = formatCompactCurrency(currentKey.available_balance, currentKey.currency, locale);
  const cost = formatCompactCurrency(summary?.total_cost, currentKey.currency, locale);
  const settledRequests = summary ? summary.successful_requests + summary.failed_requests : 0;
  const successRate = summary && settledRequests > 0
    ? summary.successful_requests / settledRequests
    : null;
  const countMetric = (label: string, value: number | undefined, tone = '') => {
    const display = formatMetricDisplay(value, locale);
    return <AnalyticsMetric label={label} tone={tone} title={display.title} value={
      <span className="metric-number"><span className="metric-exact" title={display.title ?? display.text}>{display.text}</span></span>
    } />;
  };
  return <div className="self-page self-overview" data-self-page="overview">
    <div className="self-overview-caption">{t('usage.preset.24h')}</div>
    <section className="metrics self-overview-metrics" aria-label={t('usage.preset.24h')}>
      {countMetric(t('traffic.total'), summary?.total_requests)}
      <AnalyticsMetric label={t('usage.successRate')} value={formatPercent(successRate, locale)} tone="positive" ratio={successRate} />
      {countMetric(t('traffic.failure'), summary?.failed_requests, 'negative')}
      {countMetric(t('request.tokens'), summary ? summary.input_tokens + summary.output_tokens : undefined)}
      <AnalyticsMetric label={localSettlementLabel(locale)} labelContent={<LocalSettlementNotice />} value={<DetailTooltip content={cost.title ?? cost.text}><span tabIndex={0}>{cost.text}</span></DetailTooltip>} />
    </section>
    <DataSurface className="key-summary self-account-summary">
      <div><span className="eyebrow">{t('self.stableCredential')}</span><DetailTooltip content={currentKey.key_id}><h2 tabIndex={0}>{currentKey.alias}</h2></DetailTooltip><span>{t(`enforcementMode.${currentKey.policy.enforcement_mode}`)}</span></div>
      <Metric label={t('self.balance', { currency: currentKey.currency })} value={<DetailTooltip content={balance.title ?? balance.text}><span tabIndex={0}>{balance.text}</span></DetailTooltip>} />
    </DataSurface>
    {limits && <DataSurface className="self-limit-snapshot"><LimitSnapshot value={limits} enforcementMode={currentKey.policy.enforcement_mode} /></DataSurface>}
    <DataSurface className="self-history self-overview-recent">
      <div className="panel-title"><h2>{t('self.recent')}</h2>{recentRequests && <span>{locale === 'zh-CN' ? '不限时间 · ' : 'All time · '}{t('self.loadedRequests', { count: formatNumber(recentRequests.length, locale) })}</span>}</div>
      {recentRequests === undefined && <LoadingState label={t('common.loading')} variant="detail" />}
      {recentRequests && <RequestTable requests={recentRequests} sessionAccess={{ token: credential, self: currentKey }} currency={currentKey.currency} credentialAlias={currentKey.alias} onSelect={onOpenRequest} onOpenSession={onOpenSession} />}
    </DataSurface>
  </div>;
}
