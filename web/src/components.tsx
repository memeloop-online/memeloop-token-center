import { WindowedTableBody } from './tables/WindowedTableBody';
import { requestColumnFilter, requestColumnHint } from './requestTablePresentation';
import { siteIconUrl, siteName } from './siteBrand';
import { TableColumnHeader } from './tables/TableColumnHeader';
import { useTableRows, type TableColumn } from './tables/useTableRows';
import { lazy, Suspense, useEffect, useId, useMemo, useRef, useState, type ReactNode } from 'react';
import { Popover, PopoverSurface, PopoverTrigger, PortalMountNodeProvider } from '@fluentui/react-components';
import { CopyButton } from './CopyButton.js';
import type { KeyView, RequestView, StatsBucket } from './types.js';
import type { RequestHistoryAnchor } from './RequestHistory.js';
import { confirmedThreadId } from './sessionThreadIdentity.js';
import { useI18n } from './i18n.js';
import { formatCurrency, formatCurrencyDisplay, formatDurationDisplay, formatMetricDisplay, formatMetricNumber, formatMilliseconds, formatNumber } from './format.js';
import { useAnchoredPopover } from './useAnchoredPopover.js';
import { DetailTooltip } from './design-system';
import { RequestStatus } from './RequestStatus';
import './styles/request-surfaces.css';
import { unnamedSessionName } from './sessionTitles.js';
import { averageRequestOutputTps, generationRequestOutputTps, nonCachedRequestInput, requestCostCopy, requestCredentialLabel, requestDisplayedCost, requestDurationTooltip, requestFailed, requestIsPending, requestSettlementPending, requestUsageCopy, requestUsageIsActual } from './requestTablePresentation';
import { requestCompletedAt, requestErrorCopy, requestFailureCause, requestStatusCopy, requestProviderPayload } from './requestStatusPresentation';
import { credentialDisplayName, principalDisplayName } from './identityPresentation.js';

export function Shell({ children, operator = false }: { children: ReactNode; operator?: boolean }) {
  const { t } = useI18n();
  return (
    <div className="app-shell">
      <aside className="rail">
        <div className="brand-mark"><img src={siteIconUrl} alt={siteName} /></div>
        <div className="rail-line" />
        <div className="rail-label">{t(operator ? 'shell.operator' : 'shell.selfService')}</div>
      </aside>
      <main className="main">
        {children}
      </main>
    </div>
  );
}

export function Metric({ label, labelContent, value, tone }: { label: string; labelContent?: ReactNode; value: ReactNode; tone?: string }) {
  return (
    <article className={`metric ${tone ?? ''}`}>
      <span className="metric-label">{labelContent ?? label}</span>
      <strong className="metric-value">{value}</strong>
    </article>
  );
}

export function NumberMetric({
  label,
  value,
  tone,
  showCompact = true,
}: {
  label: string;
  value: number | null | undefined;
  tone?: string;
  showCompact?: boolean;
}) {
  const { locale } = useI18n();
  const formatted = formatMetricNumber(value, locale);
  return <Metric label={label} tone={tone} value={
    <span className={`metric-number${showCompact && formatted.compact ? ' has-compact' : ''}`}>
      <span className="metric-exact" title={formatted.text}>{showCompact && formatted.compact ? formatted.compact : formatted.text}</span>
    </span>
  } />;
}

export function Buckets({ values, onSelect }: { values: StatsBucket[]; onSelect?: (value: StatsBucket) => void }) {
  const { locale, t } = useI18n();
  const maximum = Math.max(1, ...values.map((value) => value.requests));
  if (!values.length) return <div className="empty">{t('common.noData')}</div>;
  return (
    <div className="bucket-list">
      {values.map((value) => (
        <div className="bucket" key={value.name}>
          {onSelect
            ? <button className="bucket-heading" type="button" onClick={() => onSelect(value)} aria-label={t('request.filterBy', { name: value.name })}><b>{value.name}</b><span>{t('request.count', { count: formatMetricDisplay(value.requests, locale).text })} · {formatMetricDisplay(value.input_tokens + value.output_tokens, locale).text} {t('request.tokenUnit')}</span></button>
            : <div className="bucket-heading"><b>{value.name}</b><span>{t('request.count', { count: formatMetricDisplay(value.requests, locale).text })} · {formatMetricDisplay(value.input_tokens + value.output_tokens, locale).text} {t('request.tokenUnit')}</span></div>}
          <div className="bar"><i style={{ width: `${(value.requests / maximum) * 100}%` }} /></div>
        </div>
      ))}
    </div>
  );
}

function requestTokenBreakdown(request: RequestView) {
  const cachedInputTokens = request.cached_input_tokens;
  const cacheWriteTokens = request.cache_write_tokens;
  if (typeof request.input_tokens !== 'number' || typeof request.output_tokens !== 'number'
    || typeof cachedInputTokens !== 'number' || typeof cacheWriteTokens !== 'number') return undefined;
  return {
    input: Math.max(0, request.input_tokens - cachedInputTokens - cacheWriteTokens),
    cached: cachedInputTokens,
    cacheWrite: cacheWriteTokens,
    output: request.output_tokens,
  };
}

function requestTokenDetails(request: RequestView, locale: Parameters<typeof formatNumber>[1], t: ReturnType<typeof useI18n>['t']) {
  if (requestSettlementPending(request)) return requestUsageCopy(request, locale).hint;
  const breakdown = requestTokenBreakdown(request);
  if (breakdown) return t('request.tokenBreakdown', { input: formatNumber(breakdown.input, locale), cached: formatNumber(breakdown.cached, locale), cacheWrite: formatNumber(breakdown.cacheWrite, locale), output: formatNumber(breakdown.output, locale) });
  return [
    `${t('usage.inputTokens')}: ${typeof request.input_tokens === 'number' ? formatNumber(request.input_tokens, locale) : '—'}`,
    `${t('usage.outputTokens')}: ${typeof request.output_tokens === 'number' ? formatNumber(request.output_tokens, locale) : '—'}`,
    request.cached_input_tokens != null ? `${t('usage.cachedTokens')}: ${formatNumber(request.cached_input_tokens, locale)}` : '',
    request.cache_write_tokens != null ? `${t('usage.cacheWriteTokens')}: ${formatNumber(request.cache_write_tokens, locale)}` : '',
  ].filter(Boolean).join(' · ');
}

function RequestTokenSummary({ request }: { request: RequestView }) {
  const { locale, t } = useI18n();
  const pending = requestIsPending(request);
  const obscured = !pending && !requestUsageIsActual(request);
  const tokenDisplay = formatMetricDisplay(obscured ? null : request.input_tokens + request.output_tokens, locale);
  const tokenDetails = pending ? t('request.pendingUsage') : requestTokenDetails(request, locale, t);
  const uncachedInput = nonCachedRequestInput(request);
  const basis = requestUsageCopy(request, locale);
  const prefix = obscured ? '' : request.usage_basis === 'contract_ceiling' ? '≤ ' : request.usage_basis === 'provider_estimated' ? '≈ ' : '';
  const totalValue = obscured ? '—' : `${prefix}${tokenDisplay.text}`;
  return <>{!pending && request.usage_basis !== 'provider_reported' && <DetailTooltip content={basis.hint}><small className="request-usage-basis" tabIndex={0}>{basis.label}</small></DetailTooltip>}<DetailTooltip content={`${tokenDetails} ${basis.hint}`}><span className="request-value-info request-token-total" aria-label={pending ? t('request.pendingUsage') : `${t('request.totalTokens')} ${totalValue} (${tokenDetails}) ${basis.hint}`} tabIndex={0}>{pending ? t('common.running') : <>{t('request.totalTokens')} <span>{totalValue}</span></>}</span></DetailTooltip>
    {pending ? <DetailTooltip content={t('request.pendingUsage')}><span className="request-token-pending" tabIndex={0}>{locale === 'zh-CN' ? '用量待结算' : 'Usage pending settlement'}</span></DetailTooltip> : <span className="request-token-primary"><span>{t('request.uncachedInput')} <b>{obscured ? '—' : uncachedInput === null ? <DetailTooltip content={t('request.cacheMissing')}><span tabIndex={0}>{t('request.usageUnknown')}</span></DetailTooltip> : `${prefix}${formatMetricDisplay(uncachedInput, locale).text}`}</b></span><span>{t('request.outputTokens')} <b>{obscured ? '—' : `${prefix}${formatMetricDisplay(request.output_tokens, locale).text}`}</b></span></span>}
  </>;
}

function RequestIdentifier({ requestId, compact = false }: { requestId: string; compact?: boolean }) {
  const { t } = useI18n();
  return <span className={`request-id-control${compact ? ' compact' : ''}`} title={compact ? requestId : undefined} aria-label={compact ? `${t('request.request')}: ${requestId}` : undefined}>
    <code title={requestId}>{requestId}</code>
    <CopyButton value={requestId} label={t('common.copy')} />
  </span>;
}

function recordedCurrency(request: RequestView, fallbackCurrency?: string) {
  // A received null is historical data: generation and archive-only rows do
  // not inherit today's credential currency. Older streams predate the field
  // and alone may use the local credential as a presentation fallback.
  return request.currency === undefined ? fallbackCurrency : request.currency;
}

function RequestSessionMetadata({ value }: { value: string }) {
  const { t } = useI18n();
  const id = useId();
  const [open, setOpen] = useState(false);
  const { anchor, panel, position } = useAnchoredPopover(open);
  const close = (restoreFocus = false) => {
    setOpen(false);
    if (restoreFocus) anchor.current?.focus();
  };

  return <>
    <button ref={anchor} type="button" className="secondary request-session-metadata-trigger" aria-haspopup="dialog" aria-expanded={open} aria-controls={`${id}-popover`} onClick={() => open ? close() : setOpen(true)}>{t('request.sessionMetadata')}</button>
    {open && <section ref={panel} id={`${id}-popover`} className="request-session-metadata-popover" popover="auto" style={position} role="dialog" aria-modal="false" aria-label={t('request.sessionMetadata')} onKeyDown={(event) => {
      if (event.key !== 'Escape') return;
      event.preventDefault();
      event.stopPropagation();
      close(true);
    }} onToggle={(event) => {
      if (event.target === event.currentTarget && event.newState === 'closed') setOpen(false);
    }}>
      <code>{value}</code>
      <CopyButton value={value} label={t('common.copy')} />
    </section>}
  </>;
}

/**
 * The raw-request API deliberately exposes only fields that were durably
 * recorded for the request. Keep its diagnostics in one surface so the self
 * portal and operator request drawer cannot drift or turn absent telemetry
 * into inferred values.
 */
function RequestOutputRate({ request }: { request: RequestView }) {
  const { locale, t } = useI18n();
  const excludedFailure = requestFailed(request);
  const generation = generationRequestOutputTps(request);
  const average = averageRequestOutputTps(request);
  const first = request.first_output_ms;
  const wait = typeof first === 'number' && Number.isFinite(first) && first >= 0
    ? `${t('request.firstOutputWait')}: ${formatMilliseconds(first, locale)}. ${t('request.firstOutputWaitHint')}` : t('request.firstOutputMissing');
  return <span className="request-output-rates">{([
    ['generation', generation, t('request.generationTps'), t('request.generationTpsHint')],
    ['average', average, t('request.averageTps'), t('request.averageTpsHint')],
  ] as const).map(([kind, rate, label, explanation]) => {
    const exclusion = excludedFailure ? (locale === 'zh-CN' ? '失败请求不计入速率统计。' : 'Failed requests are excluded from throughput statistics.') : request.compaction === true ? (locale === 'zh-CN' ? '上下文压缩不计入生成速率。' : 'Context compaction is excluded from generation throughput.') : '';
    const hint = `${explanation} ${requestUsageCopy(request, locale).hint} ${exclusion || (rate === null ? t(requestIsPending(request) ? 'request.tpsRunning' : 'request.tpsMissing') : '')} ${wait}`;
    return <DetailTooltip key={kind} content={hint}><span className="request-output-rate" data-rate={kind} tabIndex={0} aria-label={`${label}: ${rate === null ? t('request.usageUnknown') : formatNumber(rate, locale, 2)}. ${hint}`}><small>{label}</small> {rate === null ? '—' : formatNumber(rate, locale, 2)}</span></DetailTooltip>;
  })}</span>;
}

/** Technical values remain available on touch and keyboard without occupying a column. */
function RequestMetadata({ label, fields }: { label: string; fields: [string, string | null | undefined][] }) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(false);
  const recorded = fields.filter((field): field is [string, string] => Boolean(field[1]));
  if (!recorded.length) return <span>{label}</span>;
  return <Popover positioning="below-start" trapFocus open={open} onOpenChange={(_, data) => setOpen(data.open)}>
    <PopoverTrigger disableButtonEnhancement><button type="button" className="table-link request-metadata-trigger" onKeyDown={(event) => { if (event.key === 'Escape' && open) event.stopPropagation(); }} aria-label={`${label} · ${locale === 'zh-CN' ? '详细信息' : 'Details'}`}>{label}</button></PopoverTrigger>
    <PopoverSurface className="request-metadata-surface" aria-label={label} onKeyDown={(event) => { if (event.key === 'Escape') event.stopPropagation(); }}>
      <dl>{recorded.map(([name, value]) => <div key={name}><dt>{name}</dt><dd><code>{value}</code><CopyButton value={value} label={`${t('common.copy')} ${name}`} /></dd></div>)}</dl>
    </PopoverSurface>
  </Popover>;
}

function RequestCompaction({ request }: { request: RequestView }) {
  const { locale } = useI18n();
  if (request.compaction !== true) return null;
  return <DetailTooltip content={locale === 'zh-CN' ? '客户端明确标记了本次请求用于上下文压缩。' : 'The client explicitly marked this request as context compaction.'}><span className="request-compaction" tabIndex={0}>{locale === 'zh-CN' ? '上下文压缩' : 'Context compaction'}</span></DetailTooltip>;
}

export function RequestDiagnostics({
  request,
  currency,
  onOpenSession,
  upstreamName,
  sessionParent,
}: {
  request: RequestView;
  currency?: string;
  onOpenSession?: (sessionId: string, keyId?: string, requestId?: string, request?: RequestView) => void;
  upstreamName?: string;
  /** Resolved parent session of a confirmed sub-session, loaded on demand by the owner layer. */
  sessionParent?: { label: string; sessionId: string; keyId?: string };
}) {
  const { locale, t } = useI18n();
  const pending = requestIsPending(request);
  const currencyForRequest = recordedCurrency(request, currency);
  const context = request.session_context;
  const sessionCredential = request.credential_identity ? credentialDisplayName(request.credential_identity.key_alias, t) : undefined;
  const sessionLabel = context?.session_name?.trim() || unnamedSessionName(t, locale, request.created_at, sessionCredential);
  const zh = locale === 'zh-CN';
  const missing = zh ? '未记录' : 'Not recorded';
  const credential = requestCredentialLabel(request, undefined);
  const credentialLabel = 'label' in credential ? credential.label : t(credential.key);
  const duration = formatDurationDisplay(request.duration_ms, locale);
  const completedAt = requestCompletedAt(request);
  const timingDetails = [
    `${t('request.receivedAt')}: ${new Date(request.created_at).toLocaleString(locale)}`,
    `${t('request.completedAt')}: ${completedAt == null ? (pending ? (zh ? '尚未结束' : 'Still running') : missing) : new Date(completedAt).toLocaleString(locale)}`,
    requestDurationTooltip(request, locale) || `${t('request.duration')}: ${duration.title ?? missing}`,
  ].join(' · ');
  const cost = currencyForRequest ? formatCurrencyDisplay(requestDisplayedCost(request), currencyForRequest, locale) : { text: missing };
  const costCopy = requestCostCopy(request, locale);
  const settlement = <DetailTooltip content={costCopy.hint}><span tabIndex={0}>{costCopy.label}</span></DetailTooltip>;
  const failureCause = pending || requestStatusCopy(request, locale).cause ? null : requestFailureCause(request, locale) ?? (request.error_code ? requestErrorCopy(request.error_code, locale) : null);
  const statusCopy = requestStatusCopy(request, locale);
  const failureDetails = requestFailed(request) ? statusCopy.details : [];
  const providerPayload = requestFailed(request) ? requestProviderPayload(request) : null;

  return <div className="request-diagnostics request-detail-surface request-detail-summary">
    {sessionParent && <p className="request-session-parent"><b>{t('request.parentSession')}</b>
      {onOpenSession
        ? <button type="button" className="table-link request-diagnostic-session" onClick={() => onOpenSession(sessionParent.sessionId, sessionParent.keyId)}>{sessionParent.label}</button>
        : <span>{sessionParent.label}</span>}
    </p>}
    <section className="request-detail-group request-detail-primary" aria-label={zh ? '模型与用量' : 'Model and usage'}>
      <div className="request-detail-wide"><b>{t('request.model')}</b><RequestMetadata label={request.model} fields={[[t('request.routeId'), request.route_id], [t('request.protocol'), request.protocol]]} /><RequestCompaction request={request} /></div>
      <div className="request-detail-wide"><b>{zh ? '凭据' : 'Credential'}</b><RequestMetadata label={credentialLabel} fields={[[zh ? '凭据 ID' : 'Credential ID', request.credential_identity?.key_id], [zh ? '主体' : 'Principal', principalDisplayName(request.credential_identity?.principal_external_id, t)], [zh ? '租户' : 'Tenant', request.credential_identity?.tenant_external_id]]} /></div>
      <div className="request-token-cell"><b>{t('request.tokens')}</b><RequestTokenSummary request={request} /></div>
      <div><b>{t('request.cost')}</b>{requestSettlementPending(request) ? settlement : <DetailTooltip content={costCopy.unknown ? costCopy.hint : `${cost.title ?? missing} ${costCopy.hint}`}><span tabIndex={0} aria-label={costCopy.unknown ? costCopy.label : undefined}>{costCopy.unknown ? '—' : cost.text}</span></DetailTooltip>}</div>
    </section>
    <section className="request-detail-group" aria-label={zh ? '交付与性能' : 'Delivery and performance'}>
      <div><b>{zh ? '最终上游' : 'Final upstream'}</b><RequestMetadata label={upstreamName || (request.upstream_account_id ? (zh ? '未命名上游' : 'Unnamed upstream') : missing)} fields={[[t('request.upstreamId'), request.upstream_account_id]]} /></div>
      <div><b>{t('request.status')}</b><RequestStatus request={request} /></div>
      <div><b>{t('request.request')}</b><RequestMetadata label={zh ? '记录标识' : 'Record identifiers'} fields={[[zh ? '请求 ID' : 'Request ID', request.request_id]]} /></div>
      {failureCause && <div className="request-detail-wide"><b>{t('request.error')}</b><span>{failureCause}</span></div>}
      {statusCopy.upstreamNote && <div className="request-detail-wide"><b>{zh ? '上游说明' : 'Upstream message'}</b><span>{statusCopy.upstreamNote.replace(/^(上游说明|Upstream message): /, '')}</span></div>}
      {statusCopy.nextAction && <div className="request-detail-wide"><b>{statusCopy.labels.nextStep}</b><span>{statusCopy.nextAction}</span></div>}
      {failureDetails.length > 0 && <div className="request-detail-wide request-supplier-detail"><b>{statusCopy.labels.technicalDetails}</b><span>{failureDetails.map((entry) => `${entry.label}: ${entry.value}`).join(' · ')}</span></div>}
      {providerPayload !== null && <details className="request-detail-wide request-provider-payload"><summary>{zh ? '完整供应商错误详情' : 'Complete provider error details'}</summary><pre>{providerPayload}</pre></details>}
      <div><b>{t('request.duration')}</b><DetailTooltip content={timingDetails}><span className="request-detail-timing" tabIndex={0}>{duration.text === '—' ? missing : duration.text}</span></DetailTooltip></div>
      <div><RequestOutputRate request={request} /></div>
    </section>
      {context && <section className="request-detail-group request-detail-session" aria-label={t('request.session')}><div className="request-detail-wide"><b>{t('request.session')}</b>
      {context.association === 'confirmed'
        ? context.session_id && onOpenSession
          ? <button type="button" className="table-link request-diagnostic-session" onClick={() => onOpenSession(context.session_id!, request.credential_identity?.key_id, request.request_id, request)}>{sessionLabel}</button>
          : <span>{sessionLabel}</span>
        : <span className="request-session-unlinked">{t('sessions.unlinkedRequests')}</span>}
      <RequestMetadata label={zh ? '会话信息' : 'Session details'} fields={[
        [t('filter.field.session_id'), context.association === 'confirmed' ? context.session_id : null],
        [t('sessions.clientThread'), context.captured?.thread_id],
        [t('sessions.reportedSession'), context.captured?.declared_id],
        [t('sessions.clientSharedSession'), context.captured?.client_session_id],
        [t('sessions.parentThread'), context.captured?.parent_thread_id],
        [zh ? '任务类型' : 'Task kind', context.task_kind], [zh ? '代理 ID' : 'Agent ID', context.agent_id],
      ]} />
    </div></section>}
  </div>;
}

const requestTableKey = (request: RequestView) => request.request_id;
const RequestHistory = lazy(() => import('./RequestHistory.js'));
type SessionAccess = { token: string; tenant: string }
  | { token: string; self: KeyView };

export function RequestTable({
  requests,
  onSelect,
  onOpenSession,
  sessionAccess,
  currency,
  credentialAlias,
  upstreamNames,
}: {
  requests: RequestView[];
  onSelect?: (request: RequestView) => void;
  onOpenSession?: (sessionId: string, keyId?: string, requestId?: string, request?: RequestView) => void;
  sessionAccess?: SessionAccess;
  currency?: string;
  credentialAlias?: string;
  upstreamNames?: ReadonlyMap<string, string>;
}) {
  const { locale, t } = useI18n();
  const showsSession = Boolean(sessionAccess) || requests.some(request => request.session_context !== undefined);
  const self = sessionAccess && 'self' in sessionAccess ? sessionAccess.self : undefined;
  const operator = sessionAccess && 'tenant' in sessionAccess ? sessionAccess : undefined;
  const scope = useMemo(() => ({}), [sessionAccess?.token, operator?.tenant, self?.key_id, self?.tenant_external_id, self?.credential_generation]);
  const [history, setHistory] = useState<{ scope: typeof scope; anchor: RequestHistoryAnchor }>();
  const sessionContext = (request: RequestView) => {
    const owner = request.credential_identity;
    if (owner && (self || (operator && owner.tenant_external_id !== operator.tenant))) return;
    return request.session_context;
  };
  const threadFor = (request: RequestView, context: RequestView['session_context']) => {
    if (!sessionAccess || !(self || operator?.tenant) || !context?.captured?.source || !context.captured.thread_id) return;
    if (context.association === 'confirmed' ? context.session_id : context.association === 'unlinked' && context.session_id == null) {
      return confirmedThreadId(request);
    }
  };
  // The usage API counts linked members only. Even an older row can be missing
  // from it, so check the already loaded page only while this drawer is open.
  const anchor = history?.scope === scope ? history.anchor : undefined;
  const hasUnlinked = !!anchor?.threadId && requests.some(request =>
    (self?.key_id ?? request.credential_identity?.key_id) === anchor.keyId
    && request.session_context?.association === 'unlinked' && threadFor(request, sessionContext(request)) === anchor.threadId);
  const sessionTitle = (request: RequestView) => {
    const context = sessionContext(request);
    const sessionCredential = request.credential_identity ? credentialDisplayName(request.credential_identity.key_alias, t) : undefined;
    return context?.association === 'confirmed'
      ? context.session_name?.trim() || unnamedSessionName(t, locale, request.created_at, sessionCredential)
      : t('sessions.unlinkedRequests');
  };
  const columns = useMemo<TableColumn<RequestView>[]>(() => [
    { id: 'receivedAt', label: t('request.receivedAt'), value: request => request.created_at, search: request => new Date(request.created_at).toLocaleString(locale) },
    { id: 'credential', label: t('self.credential'), value: request => { const value = requestCredentialLabel(request, credentialAlias); return 'label' in value ? value.label : t(value.key); } },
    { id: 'model', label: t('request.model'), value: request => request.model },
    { id: 'tokens', label: t('request.tokens'), value: request => requestUsageIsActual(request) ? request.input_tokens + request.output_tokens : null },
    { id: 'cost', label: t('request.cost'), value: request => requestIsPending(request) || requestCostCopy(request, locale).unknown ? null : Number(requestDisplayedCost(request)) },
    ...(showsSession ? [{ id: 'session', label: t('request.session'), value: sessionTitle,
      search: (request: RequestView) => {
        const context = sessionContext(request);
        return [sessionTitle(request), context?.association === 'confirmed' ? context.session_id : null, context?.captured?.thread_id,
          context?.captured?.declared_id, context?.captured?.client_session_id].filter(Boolean).join(' ');
      },
    }] : []),
    { id: 'status', label: t('request.status'), value: request => request.status_code },
    { id: 'duration', label: t('request.duration'), value: request => request.duration_ms },
    { id: 'tps', label: 'TPS', value: request => generationRequestOutputTps(request) },
  ], [t, locale, credentialAlias, showsSession, scope]);
  const table = useTableRows(requests, columns, requestTableKey, locale);
  const filterHintId = useId();
  if (!requests.length) return <div className="empty">{t('common.noRequests')}</div>;

  const copy = {
    tpsHint: `${t('request.generationTpsHint')} ${t('request.averageTpsHint')}`,
    pendingUsage: t('request.pendingUsage'),
  };
  return (
    <>
    <p id={filterHintId} className="request-column-hint">{requestColumnHint(locale)}</p>
    <div className="table-scroll request-table-scroll" role="region" aria-label={t('request.table')} tabIndex={0}>
      <table className="request-table">
        <thead><tr>{columns.map(column => <TableColumnHeader key={column.id} column={column} table={table}
          filterLabel={requestColumnFilter(column.id, column.label, locale)} filterHintId={filterHintId}
          hint={column.id === 'tps' ? copy.tpsHint : undefined} />)}{onSelect && <th><span className="visually-hidden">{t('request.actions')}</span></th>}</tr></thead>
        <WindowedTableBody rows={table.values} rowKey={requestTableKey} columnCount={columns.length + Number(Boolean(onSelect))}>
          {(request) => {
            const context = sessionContext(request);
            const sessionCredential = request.credential_identity ? credentialDisplayName(request.credential_identity.key_alias, t) : undefined;
            const sessionLabel = sessionTitle(request);
            const contextualSession = context?.association === 'confirmed' && !context.session_name?.trim();
            const sessionDisplay = contextualSession ? unnamedSessionName(t, locale, request.created_at, sessionCredential, true) : sessionLabel;
            const keyId = self?.key_id ?? request.credential_identity?.key_id;
            const sessionId = context?.association === 'confirmed' ? context.session_id : undefined;
            const threadId = keyId ? threadFor(request, context) : undefined;
            const displayId = threadId ?? sessionId;
            const sessionMeta = [context?.task_kind, context?.agent_id].filter(Boolean).join(' · ');
            const currencyForRequest = recordedCurrency(request, currency);
            const technicalSummary = [
              `${t('request.protocol')}: ${['openai', 'anthropic', 'openai-image', 'audio-transcription', 'generation'].includes(request.protocol) ? t(`usage.protocol.${request.protocol}`) : request.protocol}`,
              request.upstream_account_id
                ? `${locale === 'zh-CN' ? '服务账号' : 'Service account'}: ${upstreamNames?.get(request.upstream_account_id)?.trim() || (locale === 'zh-CN' ? '账号名称不可用' : 'Account name unavailable')}`
                : '',
            ].filter(Boolean).join(' · ');
            const completedAt = requestCompletedAt(request);
            const durationSummary = completedAt != null
              ? `${t('request.completedAt')}: ${new Date(completedAt).toLocaleString(locale)}`
              : '';
            const pending = requestIsPending(request);
            const cost = pending ? { text: '—', title: copy.pendingUsage } : currencyForRequest ? formatCurrencyDisplay(requestDisplayedCost(request), currencyForRequest, locale) : { text: '—' };
            const costCopy = requestCostCopy(request, locale);
            const duration = formatDurationDisplay(request.duration_ms, locale);
            const durationDetails = [requestDurationTooltip(request, locale) || duration.title, durationSummary].filter(Boolean).join(' · ');
            const durationValue = <span className="request-duration-info" aria-label={durationDetails ? [duration.text, durationDetails].join(' · ') : undefined} tabIndex={durationDetails ? 0 : undefined}>{duration.text}</span>;
            const credential = requestCredentialLabel(request, credentialAlias);
            const credentialLabel = 'label' in credential ? credential.label : t(credential.key);
            const credentialDetails = request.credential_identity ? [request.credential_identity.key_id, principalDisplayName(request.credential_identity.principal_external_id, t)].filter(Boolean).join(' · ') : credentialLabel;
            const upstreamName = request.upstream_account_id ? upstreamNames?.get(request.upstream_account_id) : undefined;
            return <tr key={request.request_id} data-request-id={request.request_id}>
              <td className="request-time-cell" data-label={t('request.receivedAt')}><time>{new Date(request.created_at).toLocaleString(locale)}</time><RequestIdentifier requestId={request.request_id} compact /></td>
              <td className="request-credential-cell" data-label={t('self.credential')}><DetailTooltip content={credentialDetails}><strong tabIndex={0}>{credentialLabel}</strong></DetailTooltip></td>
              <td className="request-model-cell"><DetailTooltip content={technicalSummary}><span className="request-routing-info" tabIndex={0}><code>{request.model}</code>{upstreamName && <small className="request-upstream-name">{upstreamName}</small>}</span></DetailTooltip><RequestCompaction request={request} /></td>
              <td className="request-token-cell" data-label={t('request.tokens')}><RequestTokenSummary request={request} /></td>
              <td className="request-cost-cell" data-label={t('request.cost')}><DetailTooltip content={pending ? copy.pendingUsage : costCopy.unknown ? costCopy.hint : `${cost.title ?? cost.text} ${costCopy.hint}`}><span className="request-value-info" tabIndex={0} aria-label={costCopy.unknown ? costCopy.label : undefined}>{pending ? cost.text : costCopy.unknown ? '—' : cost.text}</span></DetailTooltip></td>
              {showsSession && <td className="request-session-cell" data-label={t('request.session')}>
                {!context
                  ? sessionAccess ? <span className="muted">{t('request.sessionUnavailable')}</span> : '—'
                  : context.association === 'confirmed'
                    ? context.session_id && onOpenSession && (!sessionAccess || keyId)
                      ? <DetailTooltip content={sessionLabel}><button type="button" data-open-session={context.session_id} className={`table-link${contextualSession ? ' request-session-context' : ''}`} onClick={() => onOpenSession(context.session_id!, request.credential_identity?.key_id, request.request_id, request)}>{sessionDisplay}</button></DetailTooltip>
                      : <DetailTooltip content={sessionLabel}><span className={`request-session-name${contextualSession ? ' request-session-context' : ''}`} tabIndex={0}>{sessionDisplay}</span></DetailTooltip>
                    : <span className="request-session-unlinked">{t('sessions.unlinkedRequests')}</span>}
                {sessionAccess && keyId && displayId && <>
                  <small className="request-session-identity">
                    {t(threadId ? 'sessions.thread' : 'sessions.logicalSession')} · <DetailTooltip content={displayId}>
                      <code tabIndex={0} title={displayId}>{displayId.length > 12 ? `…${displayId.slice(-8)}` : displayId}</code>
                    </DetailTooltip>
                  </small>
                  <button type="button" className="table-link request-session-history" onClick={() => setHistory({ scope,
                    anchor: sessionId ? { keyId, sessionId, threadId, request_id: request.request_id, created_at: request.created_at, model: request.model }
                      : { keyId, threadId: displayId, created_at: request.created_at },
                  })}>{t(sessionId ? 'request.sessionHistory' : 'sessions.threadShow')}</button>
                </>}
                {sessionMeta && <RequestSessionMetadata value={sessionMeta} />}
              </td>}
              <td className="request-status-cell" data-label={t('request.status')}><RequestStatus request={request} /></td>
              <td className="request-duration-cell" data-label={t('request.duration')}>{durationDetails ? <DetailTooltip content={durationDetails}>{durationValue}</DetailTooltip> : durationValue}</td>
              <td className="request-tps-cell" data-label="TPS"><RequestOutputRate request={request} /></td>
              {onSelect && <td className="request-actions-cell"><button className="secondary table-action" type="button" onClick={() => onSelect(request)} aria-label={t('request.openDetail', { model: request.model })}>{t('request.inspect')}</button></td>}
            </tr>
          }}
        </WindowedTableBody>
      </table>
      {!table.values.length && <div className="empty" role="status">{t('common.noRequests')}</div>}
    </div>
    {sessionAccess && anchor && <DrawerFrame title={t('request.sessionHistory')}
      eyebrow={anchor.threadId ?? anchor.sessionId ?? ''} onClose={() => setHistory(undefined)}>
      <Suspense fallback={<div role="status">{t('common.loading')}</div>}>
        <RequestHistory anchor={anchor} token={sessionAccess.token} tenant={operator?.tenant} hasUnlinked={hasUnlinked} />
      </Suspense>
    </DrawerFrame>}
    </>
  );
}

export function DrawerFrame({
  title,
  eyebrow,
  onClose,
  returnFocus,
  children,
}: {
  title: string;
  eyebrow: string;
  onClose: () => void;
  /** Resolves the opening control when the element focused at mount is gone
   * (async open after the trigger unmounted) or was never a real control. */
  returnFocus?: () => HTMLElement | null;
  children: ReactNode;
}) {
  const { t } = useI18n();
  const titleId = useId();
  const drawerRef = useRef<HTMLElement>(null);
  // Owned floating content must stay inside the modal subtree. The default
  // body portal is background content and is intentionally made inert below.
  const [portalMountNode, setPortalMountNode] = useState<HTMLDivElement | null>(null);
  const previousFocus = useRef<HTMLElement | null>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const returnFocusRef = useRef(returnFocus);
  returnFocusRef.current = returnFocus;
  useEffect(() => {
    previousFocus.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    drawerRef.current?.focus();
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    const restoredBackground = new Map<HTMLElement, { inert: boolean; ariaHidden: string | null }>();
    const branches: Array<{ parent: HTMLElement; branch: HTMLElement }> = [];
    let branch: HTMLElement | null = drawerRef.current?.parentElement ?? null;
    while (branch?.parentElement) {
      const parent: HTMLElement = branch.parentElement;
      branches.push({ parent, branch });
      branch = parent;
      if (parent === document.body) break;
    }
    const restore = (element: HTMLElement, previous: { inert: boolean; ariaHidden: string | null }) => {
      element.inert = previous.inert;
      if (previous.ariaHidden === null) element.removeAttribute('aria-hidden');
      else element.setAttribute('aria-hidden', previous.ariaHidden);
    };
    const isolateBackground = () => {
      const siblings = new Set<HTMLElement>();
      for (const { parent, branch } of branches) for (const sibling of Array.from(parent.children)) {
        if (sibling instanceof HTMLElement && sibling !== branch && sibling.tagName !== 'SCRIPT') siblings.add(sibling);
      }
      for (const [element, previous] of restoredBackground) if (!siblings.has(element)) {
        restore(element, previous);
        restoredBackground.delete(element);
      }
      for (const element of siblings) if (!restoredBackground.has(element)) {
        restoredBackground.set(element, { inert: element.inert, ariaHidden: element.getAttribute('aria-hidden') });
        element.inert = true;
        element.setAttribute('aria-hidden', 'true');
      }
    };
    isolateBackground();
    // Only direct sibling insertions/removals matter: descendants inherit inert.
    // No attribute observation, and drawer-owned portals are never siblings here.
    const backgroundObserver = new MutationObserver(isolateBackground);
    for (const { parent } of branches) backgroundObserver.observe(parent, { childList: true });
    const keydown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        if (event.defaultPrevented) return;
        event.preventDefault();
        onCloseRef.current();
        return;
      }
      if (event.key !== 'Tab' || !drawerRef.current) return;
      const focusable = Array.from(drawerRef.current.querySelectorAll<HTMLElement>('button:not([disabled]), a[href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [contenteditable="true"], [tabindex]:not([tabindex="-1"])'))
        .filter((element) => !element.inert && element.getAttribute('aria-hidden') !== 'true' && element.getClientRects().length > 0);
      if (!focusable.length) {
        event.preventDefault();
        drawerRef.current.focus();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && (document.activeElement === first || !drawerRef.current.contains(document.activeElement))) { event.preventDefault(); last.focus(); }
      else if (!event.shiftKey && (document.activeElement === last || !drawerRef.current.contains(document.activeElement))) { event.preventDefault(); first.focus(); }
    };
    document.addEventListener('keydown', keydown);
    return () => {
      document.removeEventListener('keydown', keydown);
      backgroundObserver.disconnect();
      document.body.style.overflow = previousOverflow;
      for (const [element, previous] of restoredBackground) restore(element, previous);
      restoredBackground.clear();
      const captured = previousFocus.current;
      const target = captured && captured !== document.body && captured.isConnected ? captured : returnFocusRef.current?.() ?? null;
      if (target && target !== document.body && target.isConnected) target.focus();
    };
  }, []);
  return <div className="drawer-backdrop" onMouseDown={(event) => { if (event.currentTarget === event.target) onCloseRef.current(); }}>
    <aside className="drawer" ref={drawerRef} role="dialog" aria-modal="true" aria-labelledby={titleId} tabIndex={-1}>
      <button className="close" type="button" onClick={() => onCloseRef.current()} aria-label={t('common.close')}>×</button>
      <span className="eyebrow">{eyebrow}</span>
      <h2 id={titleId}>{title}</h2>
      <div ref={setPortalMountNode} className="drawer-owned-portals" />
      {portalMountNode && <PortalMountNodeProvider value={portalMountNode}>{children}</PortalMountNodeProvider>}
    </aside>
  </div>;
}
