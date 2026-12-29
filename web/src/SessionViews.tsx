import { SemanticSessionPanel } from './SemanticSessionPanel.js';
import { SessionThreadHistory } from './SessionThreadHistory.js';
import { confirmedThreadId, matchedThreadOrigin, type ThreadOrigin, type ThreadReader } from './sessionThread.js';
import type { SemanticViewLoader } from './semanticViewReader.js';
import { DrawerFrame } from './components.js';
import { Button, DetailTooltip, Disclosure, LoadingState } from './design-system';
import type { CSSProperties, ReactNode } from 'react';
import { formatCurrencyDisplay, formatMetricDisplay, formatDurationDisplay, formatNumber, formatPercent } from './format.js';
import type { Locale } from './i18n.js';
import { useI18n } from './i18n.js';
import { requestCostCopy, requestDisplayedCost } from './requestTablePresentation.js';
import { requestErrorCopy, requestFailureCause } from './requestStatusPresentation.js';
import { deriveSemanticExecution } from './sessionSemantics.js';
import { latestDeclaredSessionName, sessionFallback, unnamedSessionName } from './sessionTitles.js';
import { SessionReplayPanel, type SessionReplayArchiveLoader } from './sessionReplayViews.js';
import { DeferredSessionDetails, SessionContextPanel } from './SessionContextPanel.js';
import type { SessionContextLoader } from './sessionContextReader.js';
import type { ArchiveRangeLoader } from './archiveRange.js';
import type { ConversationRequest, LogicalSessionDetail, LogicalSessionSummary, RequestView, UsageAnalysisCost } from './types.js';
import { credentialDisplayName } from './identityPresentation.js';

const semanticPalette = ['#6859d9', '#18a999', '#e68a2e', '#d74f70', '#4078c0', '#8a63b8'];

function identitySourceLabel(source: string | undefined, t: (key: string) => string) {
  if (source === 'header:thread-id') return t('sessions.identityHeaderThread');
  if (source?.startsWith('body:') && source.endsWith('thread_id')) return t('sessions.identityBodyThread');
  if (source === 'header:x-mtc-conversation-id') return t('sessions.identityExplicit');
  if (source === 'body:prompt_cache_key') return t('sessions.identityCache');
  if (source === 'compatibility_session_header' || source === 'compatibility_session_body' || source === 'legacy_compatibility_hint') return t('sessions.identityCompatibility');
  return t('sessions.identityUnrecorded');
}

function executionLabelName(key: string, t: (key: string) => string) {
  if (key === 'mtc_session_identity_source') return t('sessions.identitySource');
  if (key === 'mtc_client_session_id') return t('sessions.clientSharedSession');
  if (key === 'mtc_parent_thread_id') return t('sessions.parentThread');
  return key;
}

function executionLabelValue(key: string, value: string, t: (key: string) => string) {
  return key === 'mtc_session_identity_source' ? identitySourceLabel(value, t) : value;
}

const formatMetricNumber = formatMetricDisplay;
const formatCurrency = (value: string, currency: string, locale: Locale) => formatCurrencyDisplay(value, currency, locale).text;
const formatMilliseconds = (value: number | null, locale: Locale) => formatDurationDisplay(value, locale).text;

/** A user agent is evidence, not a human actor name. Keep its raw value in detail. */
function clientLabel(value: string | null | undefined) {
  return value?.trim().split(/[\s/;(]/, 1)[0] || undefined;
}

function decimalMicros(value: string): bigint | undefined {
  const match = /^(\d+)(?:\.(\d{1,6}))?$/.exec(value);
  if (!match) return undefined;
  return BigInt(match[1]) * 1_000_000n + BigInt((match[2] ?? '').padEnd(6, '0'));
}

function microsDecimal(value: bigint) {
  const whole = value / 1_000_000n;
  const fraction = String(value % 1_000_000n).padStart(6, '0').replace(/0+$/, '');
  return fraction ? `${whole}.${fraction}` : String(whole);
}

function SemanticExecutionPanel({ detail }: { detail: LogicalSessionDetail }) {
  const { locale, t } = useI18n();
  const observations = [...detail.requests]
    .sort((left, right) => left.created_at - right.created_at || left.request_id.localeCompare(right.request_id));
  const declared = observations.filter((request) => request.execution);
  const hasStructure = observations.some((request) => request.structure);
  const confirmedEdges = detail.edges.filter((edge) => edge.relation !== 'candidate');
  if (!declared.length && !hasStructure && !confirmedEdges.length) return <div className="semantic-empty"><b>{t('sessions.semantic')}</b><span>{t('sessions.semanticFallback')}</span></div>;

  const taskCounts = new Map<string, number>();
  for (const request of observations) {
    const kind = request.execution?.task_kind || t('sessions.taskUnclassified');
    taskCounts.set(kind, (taskCounts.get(kind) ?? 0) + 1);
  }
  const taskEntries = [...taskCounts].sort((left, right) => right[1] - left[1]);
  const total = taskEntries.reduce((sum, [, count]) => sum + count, 0);
  let cursor = 0;
  const stops = taskEntries.map(([, count], index) => {
    const start = cursor;
    cursor += count / total * 100;
    return `${semanticPalette[index % semanticPalette.length]} ${start}% ${cursor}%`;
  }).join(', ');
  const timelineStart = Math.min(...observations.map((request) => request.created_at));
  const timelineEnd = Math.max(...observations.map((request) => request.created_at + Math.max(0, request.duration_ms ?? 0)));
  const timelineDuration = Math.max(1, timelineEnd - timelineStart);
  const semantics = deriveSemanticExecution(detail);
  const semanticNodes = new Map(semantics.nodes.map((node) => [node.requestId, node]));
  const depthOf = (request: LogicalSessionDetail['requests'][number]) => semanticNodes.get(request.request_id)?.depth ?? 0;
  const latestName = [...declared].reverse().find((request) => request.execution?.session_name)?.execution?.session_name;
  const latestTrace = [...declared].reverse().find((request) => request.execution?.trace_id)?.execution?.trace_id;
  const structures = [...observations].reverse().flatMap((request) => request.structure ? [request.structure] : []);
  const clientName = structures.find((structure) => structure.client_name)?.client_name;
  const turnId = structures.find((structure) => structure.turn_id)?.turn_id;
  const parentTurnId = structures.find((structure) => structure.parent_turn_id)?.parent_turn_id;
  const responseId = structures.find((structure) => structure.response_id)?.response_id;
  const branchId = structures.find((structure) => structure.branch_id)?.branch_id;
  const compacted = structures.some((structure) => structure.compaction);
  const agentCosts = new Map<string, bigint>();
  const taskCosts = new Map<string, bigint>();
  for (const request of observations) {
    const micros = decimalMicros(requestDisplayedCost(request));
    if (!micros || !request.currency) continue;
    const agent = request.execution?.agent_id || t('sessions.agentUnknown');
    const agentKey = `${request.currency}\0${agent}`;
    agentCosts.set(agentKey, (agentCosts.get(agentKey) ?? 0n) + micros);
    const task = request.execution?.task_kind || t('sessions.taskUnclassified');
    const taskKey = `${request.currency}\0${task}`;
    taskCosts.set(taskKey, (taskCosts.get(taskKey) ?? 0n) + micros);
  }
  const maxDuration = Math.max(1, ...observations.map((request) => Math.max(0, request.duration_ms ?? 0)));
  const nodeLabel = (request: LogicalSessionDetail['requests'][number], index: number) => request.execution?.agent_id
    || clientLabel(request.structure?.client_name)
    || t('sessions.executionNode', { index: index + 1 });
  const observationPositions = new Map(observations.map((request, index) => [request.request_id, { request, index }]));
  const parentLabel = (requestId: string) => {
    const parent = observationPositions.get(requestId);
    return parent ? nodeLabel(parent.request, parent.index) : t('sessions.timelineRequest');
  };

  return <section className="semantic-execution" aria-label={t('sessions.semantic')}>
    <div className="semantic-heading"><div><span className="eyebrow">{t('sessions.semantic')}</span><h3>{latestName || t('sessions.semanticEvidence')}</h3></div><div className="semantic-provenance">{declared.length > 0 && <span className="status ok">{t('sessions.declaredMetadata')}</span>}{(hasStructure || confirmedEdges.length > 0) && <span className="status pending">{t('sessions.structuralEvidence')}</span>}</div></div>
    {(latestTrace || structures.length > 0 || semantics.labels.length > 0) && <div className="semantic-chips">
      {latestTrace && <span><small>{t('sessions.trace')}</small><code>{latestTrace}</code></span>}
      {clientName && <span><small>{t('sessions.client')}</small><b>{clientName}</b></span>}
      {turnId && <span><small>{t('sessions.turn')}</small><code>{turnId}</code></span>}
      {parentTurnId && <span><small>{t('sessions.parentTurn')}</small><code>{parentTurnId}</code></span>}
      {responseId && <span><small>{t('sessions.response')}</small><code>{responseId}</code></span>}
      {branchId && <span><small>{t('sessions.branch')}</small><code>{branchId}</code></span>}
      {compacted && <span><small>{t('sessions.compaction')}</small><b>{t('sessions.compacted')}</b></span>}
      {semantics.labels.map(({ key, values, conflict }) => <span key={key} className={conflict ? 'status pending' : undefined}><small>{executionLabelName(key, t)}</small><b>{values.map(value => executionLabelValue(key, value, t)).join(conflict ? ' ≠ ' : '')}</b></span>)}
    </div>}
    <div className="semantic-grid">
      <div className="execution-lanes"><div className="execution-title"><h4>{t('sessions.executionTimeline')}</h4><small>{t('sessions.timelineRange', { duration: formatMilliseconds(timelineDuration, locale) })}</small></div>{observations.map((request, index) => {
        const execution = request.execution;
        const left = Math.min(99.5, Math.max(0, ((request.created_at - timelineStart) / timelineDuration) * 100));
        const rawWidth = (Math.max(0, request.duration_ms ?? 0) / timelineDuration) * 100;
        const width = Math.max(0.5, Math.min(100 - left, Math.max(2, rawWidth)));
        const depth = depthOf(request);
        const semanticNode = semanticNodes.get(request.request_id);
        const parent = semanticNode?.parentRequestId;
        const degraded = semanticNode?.parentSource === 'conflict' || semanticNode?.parentSource === 'cycle';
        return <div className={`execution-lane${execution ? '' : ' inferred'}`} key={request.request_id} style={{ '--agent-depth': depth } as CSSProperties}>
          <span className="execution-agent"><b>{nodeLabel(request, index)}</b>{parent && <small>← {parentLabel(parent)}</small>}{degraded && <small title={t('sessions.parentEvidenceDegraded')}>⚠</small>}</span>
          <span className="execution-track"><span className="execution-span" style={{ left: `${left}%`, width: `${width}%` }} title={`${new Date(request.created_at).toLocaleString(locale)} · ${request.duration_ms ?? 0} ms`}><span>{execution?.task_kind || t('sessions.taskUnclassified')}</span><small>{index + 1} · {formatMilliseconds(request.duration_ms ?? 0, locale)}</small></span></span>
        </div>;
      })}<div className="execution-axis" aria-hidden="true"><span>0</span><span>{formatMilliseconds(timelineDuration, locale)}</span></div></div>
      <div className="task-breakdown"><h4>{t('sessions.taskBreakdown')}</h4><div className="task-pie" style={{ background: `conic-gradient(${stops})` }} role="img" aria-label={t('sessions.taskBreakdown')} /><ul>{taskEntries.map(([kind, count], index) => <li key={kind}><i style={{ background: semanticPalette[index % semanticPalette.length] }} /><span>{kind}</span><b>{count}</b></li>)}</ul><small>{t('sessions.taskBreakdownBasis')}</small></div>
    </div>
    <div className="semantic-flame"><div className="execution-title"><h4>{t('sessions.durationBars')}</h4><small>{t('sessions.flameBasis')}</small></div><div className="flame-scroll">{observations.map((request, index) => {
      const depth = depthOf(request);
      const duration = Math.max(0, request.duration_ms ?? 0);
      return <div className={`flame-row${request.execution ? '' : ' inferred'}`} key={`flame-${request.request_id}`} style={{ '--agent-depth': depth } as CSSProperties}><span style={{ width: `${Math.max(8, duration / maxDuration * 100)}%` }} title={`${nodeLabel(request, index)} · ${duration} ms`}><b>{nodeLabel(request, index)}</b><small>{formatMilliseconds(duration, locale)}</small></span></div>;
    })}</div></div>
    {(agentCosts.size > 0 || taskCosts.size > 0) && <div className="semantic-costs">
      {agentCosts.size > 0 && <div className="agent-costs"><h4>{t('sessions.agentCosts')}</h4><div>{[...agentCosts].sort(([left], [right]) => left.localeCompare(right)).map(([key, micros]) => { const [currency, agent] = key.split('\0'); return <span key={key}><b>{agent}</b><small>{currency}</small><strong>{formatCurrency(microsDecimal(micros), currency, locale)}</strong></span>; })}</div><small>{t('sessions.agentCostsBasis')}</small></div>}
      {taskCosts.size > 0 && <div className="agent-costs"><h4>{t('sessions.taskCosts')}</h4><div>{[...taskCosts].sort(([left], [right]) => left.localeCompare(right)).map(([key, micros]) => { const [currency, task] = key.split('\0'); return <span key={key}><b>{task}</b><small>{currency}</small><strong>{formatCurrency(microsDecimal(micros), currency, locale)}</strong></span>; })}</div><small>{t('sessions.taskCostsBasis')}</small></div>}
    </div>}
  </section>;
}

function SessionCosts({ values }: { values: UsageAnalysisCost[] }) {
  const { locale } = useI18n();
  if (!values.length) return <span>—</span>;
  return <span className="session-costs">{[...values]
    .sort((left, right) => left.currency.localeCompare(right.currency))
    .map((value) => <span key={value.currency} title={`${value.cost} ${value.currency}`}>{formatCurrency(value.cost, value.currency, locale)}</span>)}</span>;
}

function statusTone(status: LogicalSessionSummary['last_status']) {
  if (status === 'success') return 'ok';
  if (status === 'error') return 'bad';
  return 'pending';
}

function CopyDiagnostic({ value, kind }: { value: string; kind: 'session' | 'credential' }) {
  const { t } = useI18n();
  return <button type="button" className="secondary session-copy" aria-label={t(`sessions.copy.${kind}`)} onClick={() => void navigator.clipboard.writeText(value)}>{t(`sessions.copy.${kind}`)}</button>;
}

function SessionMetricNumber({ value }: { value: number }) {
  const { locale } = useI18n();
  const formatted = formatMetricNumber(value, locale);
  return <span title={formatted.title}>{formatted.text}</span>;
}

function SessionUsage({ detail, summary }: { detail: LogicalSessionDetail; summary?: LogicalSessionSummary }) {
  const { locale, t } = useI18n();
  const number = (value: number) => formatNumber(value, locale);
  // The MTC summary excludes cache reads/writes and covers one cluster only.
  const usage = summary?.session_id === detail.session_id && !summary.unlinked ? summary : undefined;
  const valid = (value: number) => Number.isSafeInteger(value) && value >= 0;
  const loaded = detail.requests.length;
  return <div className="session-usage">
    {usage && usage.requests > 0 && valid(usage.input_tokens) && valid(usage.output_tokens)
      ? <div>{t('sessions.localTokens', { input: number(usage.input_tokens), output: number(usage.output_tokens) })}</div>
      : <div>{t('sessions.noTokenTotal')}</div>}
    {usage && usage.archived_only_requests > 0 && <div>{t('sessions.archiveOnlyTitle')} · {t('sessions.archiveOnlySummary', {
      requests: number(usage.archived_only_requests), errors: number(usage.archived_only_errors),
      tokens: number(usage.archived_only_input_tokens + usage.archived_only_output_tokens),
      latency: formatMilliseconds(usage.archived_only_avg_duration_ms, locale),
    })}</div>}
    {usage && usage.active_requests > 0 && <div>{t('sessions.activeUsage', { count: number(usage.active_requests) })}</div>}
    {detail.has_more
      ? <div className="muted">{t('sessions.olderAvailable', { count: number(loaded) })}</div>
      : usage && (loaded < usage.requests + usage.archived_only_requests
        || loaded > usage.requests + usage.archived_only_requests + usage.active_requests)
        && <div className="muted">{t('sessions.historyMismatch')}</div>}
  </div>;
}

export function SessionList({ values, loading, showCredential, onSelect, selected, layout = 'cards', markers }: {
  markers?: ReadonlyMap<string, string>;
  values: LogicalSessionSummary[];
  loading: boolean;
  showCredential: boolean;
  onSelect: (session: LogicalSessionSummary) => void;
  selected?: Pick<LogicalSessionSummary, 'key_id' | 'session_id'>;
  layout?: 'cards' | 'sidebar' | 'table';
}) {
  const { locale, t } = useI18n();
  if (!values.length && loading) return <LoadingState className="session-list-skeleton" label={t('common.loading')} />;
  if (!values.length) return <div className="empty">{t('sessions.empty')}</div>;
  if (layout === 'table') return <div className="table-scroll session-table-scroll" role="region" aria-label={t('sessions.recent')} tabIndex={0}>
    <table className="session-table">
      <thead><tr>
        <th scope="col">{t('request.session')}</th>
        <th scope="col">{t('request.status')}</th>
        {showCredential && <th scope="col">{t('sessions.credential')}</th>}
        <th scope="col">{t('request.model')}</th>
        <th scope="col">{t('sessions.requests')}</th>
        <th scope="col">{t('sessions.lastActivity')}</th>
      </tr></thead>
      <tbody>{values.map(session => {
        const credential = credentialDisplayName(session.key_alias, t);
        const title = (session.unlinked ? t('sessions.unlinkedRequests') : session.session_name?.trim() || unnamedSessionName(t, locale, session.last_activity_at, credential, true)) + (markers?.get(session.session_id) ?? '');
        const isSelected = selected?.session_id === session.session_id && selected?.key_id === session.key_id;
        return <tr key={`${session.key_id}:${session.session_id}`} data-session-association={session.unlinked ? 'unlinked' : 'confirmed'} className={isSelected ? 'selected' : undefined}>
          <td><Button appearance="transparent" className="table-link session-open" aria-pressed={isSelected} aria-label={t('sessions.open', { name: title })} onClick={() => onSelect(session)}>{title}</Button></td>
          <td><span className={`status ${statusTone(session.last_status)}`}>{t(`sessions.status.${session.last_status}`)}</span></td>
          {showCredential && <td title={session.key_id}>{credential}</td>}
          <td>{session.model || t('common.none')}</td>
          <td><SessionMetricNumber value={session.requests} /></td>
          <td>{new Date(session.last_activity_at).toLocaleString(locale)}</td>
        </tr>;
      })}</tbody>
    </table>
  </div>;
  if (layout === 'sidebar') return <div className="session-list session-list-sidebar" aria-label={t('sessions.recent')}>
    {values.map((session) => {
      const credential = credentialDisplayName(session.key_alias, t);
      const title = session.unlinked ? t('sessions.unlinkedRequests') : session.session_name?.trim() || unnamedSessionName(t, locale, session.last_activity_at, credential, true);
      const isSelected = selected?.session_id === session.session_id && selected?.key_id === session.key_id;
      return <article className="session-card session-sidebar-card" data-session-association={session.unlinked ? 'unlinked' : 'confirmed'} key={`${session.key_id}:${session.session_id}`}>
        <button type="button" className={`session-sidebar-item${isSelected ? ' selected' : ''}`} onClick={() => onSelect(session)} aria-pressed={isSelected} aria-label={t('sessions.open', { name: title })}>
          <span className="session-sidebar-title"><b>{title}</b><span className={`status ${statusTone(session.last_status)}`}>{t(`sessions.status.${session.last_status}`)}</span></span>
          <span className="session-sidebar-context">{showCredential && <span title={session.key_id}>{credential}</span>}<span>{session.model || t('common.none')}</span></span>
          <span className="session-sidebar-meta"><span>{new Date(session.last_activity_at).toLocaleString(locale)}</span><span>{formatMetricNumber(session.requests, locale).text}</span></span>
        </button>
      </article>;
    })}
  </div>;
  return <div className="session-list">{values.map((session) => {
    const credential = credentialDisplayName(session.key_alias, t);
    const title = session.unlinked
      ? t('sessions.unlinkedRequests')
      : session.session_name?.trim() || unnamedSessionName(t, locale, session.last_activity_at, credential);
    return <article className="session-card" data-session-association={session.unlinked ? 'unlinked' : 'confirmed'} key={`${session.key_id}:${session.session_id}`}>
      <div className="session-card-heading"><b>{title}</b><span>{session.task_kind && <span className="pill">{session.task_kind}</span>}<span className={`status ${statusTone(session.last_status)}`}>{t(`sessions.status.${session.last_status}`)}</span></span></div>
      {session.unlinked && <span className="session-unlinked-label">{t('sessions.unlinkedReason')}</span>}
      <span className="session-card-context">
        {showCredential && <span><small>{t('sessions.credential')}</small><b title={session.key_id}>{credential}</b></span>}
        <span><small>{t('request.model')}</small><b>{session.model || t('common.none')}</b><code>{session.protocol || t('common.none')}</code></span>
        <span><small>{t('sessions.lastActivity')}</small><b>{new Date(session.last_activity_at).toLocaleString(locale)}</b></span>
      </span>
      <span className="session-card-metrics">
        <span><small>{t('sessions.requests')}</small><b><SessionMetricNumber value={session.requests} /></b></span>
        <span><small>{t('sessions.archivedOnly')}</small><b><SessionMetricNumber value={session.archived_only_requests} /></b></span>
        <span><small>{t('sessions.activeRequests')}</small><b><SessionMetricNumber value={session.active_requests} /></b></span>
        <span className={session.errors > 0 ? 'session-metric-negative' : undefined}><small>{t('sessions.errors')}</small><b><SessionMetricNumber value={session.errors} /></b></span>
        <span><small>{t('sessions.tokens')}</small><b><SessionMetricNumber value={session.input_tokens + session.output_tokens} /></b></span>
        <span><small>{t('sessions.averageLatency')}</small><b>{formatMilliseconds(session.avg_duration_ms, locale)}</b></span>
        <span><small>{t('sessions.cost')}</small><b><SessionCosts values={session.costs} /></b></span>
      </span>
      {session.archived_only_requests > 0 && <div className="session-archive-metrics"><b>{t('sessions.archiveOnlyTitle')}</b><span>{t('sessions.archiveOnlySummary', { requests: formatMetricNumber(session.archived_only_requests, locale).text, errors: formatMetricNumber(session.archived_only_errors, locale).text, tokens: formatMetricNumber(session.archived_only_input_tokens + session.archived_only_output_tokens, locale).text, latency: formatMilliseconds(session.archived_only_avg_duration_ms, locale) })}</span></div>}
      <div className="session-card-actions"><button type="button" disabled={loading} onClick={() => onSelect(session)} aria-label={t('sessions.open', { name: title })}>{t('sessions.openTimeline')}</button>{(showCredential || !session.unlinked) && <Disclosure title={t('sessions.diagnostics')}><code>{session.session_id}</code><CopyDiagnostic value={session.session_id} kind="session" />{showCredential && <><code>{session.key_id}</code><CopyDiagnostic value={session.key_id} kind="credential" /></>}</Disclosure>}</div>
    </article>;
  })}</div>;
}

function SessionActivity({ detail, summary, currency, loading, onSelect }: {
  detail: LogicalSessionDetail;
  summary?: LogicalSessionSummary;
  currency?: string;
  loading: boolean;
  onSelect: (request: RequestView) => void;
}) {
  const { locale, t } = useI18n();
  const requests = [...detail.requests].sort((left, right) => left.created_at - right.created_at || left.request_id.localeCompare(right.request_id));
  const semantic = deriveSemanticExecution(detail);
  const nodes = new Map(semantic.nodes.map((node) => [node.requestId, node]));
  const byId = new Map(requests.map((request, index) => [request.request_id, { request, index }]));
  const relationsByChild = new Map<string, LogicalSessionDetail['edges']>();
  for (const edge of detail.edges) {
    if (edge.relation === 'candidate') continue;
    relationsByChild.set(edge.to_request_id, [...(relationsByChild.get(edge.to_request_id) ?? []), edge]);
  }
  const actors = new Map<string, { label: string; requestIds: string[] }>();
  const actorFor = (request: ConversationRequest, index: number) => request.execution?.agent_id
    || clientLabel(request.structure?.client_name)
    || t('sessions.executionNode', { index: index + 1 });
  for (const [index, request] of requests.entries()) {
    const label = actorFor(request, index);
    const actor = actors.get(label) ?? { label, requestIds: [] };
    actor.requestIds.push(request.request_id);
    actors.set(label, actor);
  }
  const summaryCurrency = summary?.costs.length === 1 ? summary.costs[0].currency : undefined;
  const eventMetrics = (request: ConversationRequest) => [
    `${formatMetricNumber(request.input_tokens + request.output_tokens, locale).text} ${t('request.tokenUnit')}`,
    request.duration_ms === null ? '—' : formatMilliseconds(request.duration_ms, locale),
    requestCostCopy(request, locale).unknown ? '—' : request.currency || currency || summaryCurrency ? formatCurrency(requestDisplayedCost(request), request.currency ?? currency ?? summaryCurrency ?? '', locale) : '—',
  ];
  const parentLabel = (request: ConversationRequest) => {
    const node = nodes.get(request.request_id);
    if (!node?.parentRequestId) return undefined;
    const parent = byId.get(node.parentRequestId);
    return parent ? actorFor(parent.request, parent.index) : t('sessions.timelineRequest');
  };

  return <div className="session-activity">
    <aside className="session-actor-outline" aria-label={t('sessions.semantic')}>
      <div className="session-outline-heading"><span className="eyebrow">{t('sessions.semantic')}</span><b>{actors.size}</b></div>
      <div className="session-actor-list">{[...actors.values()].map((actor) => <span className="session-actor" key={actor.label} title={actor.label}><b>{actor.label}</b><small>{formatMetricNumber(actor.requestIds.length, locale).text}</small></span>)}</div>
      {semantic.labels.length > 0 && <div className="session-labels">{semantic.labels.map((label) => <span key={label.key} className={label.conflict ? 'status pending' : undefined}><small>{executionLabelName(label.key, t)}</small><b>{label.values.map(value => executionLabelValue(label.key, value, t)).join(label.conflict ? ' ≠ ' : '')}</b></span>)}</div>}
    </aside>
    <section className="session-event-feed" aria-label={t('sessions.timeline')}>
      <div className="session-feed-heading"><div><span className="eyebrow">{t('sessions.timeline')}</span><h3>{t('sessions.executionTimeline')}</h3></div><span>{formatMetricNumber(requests.length, locale).text}</span></div>
      <ol>{requests.map((request, index) => {
        const node = nodes.get(request.request_id);
        const relations = relationsByChild.get(request.request_id) ?? [];
        const parent = parentLabel(request);
        const actor = actorFor(request, index);
        const status = request.status_code && request.status_code < 400 ? 'ok' : request.status_code ? 'bad' : 'pending';
        const task = request.execution?.task_kind;
        const failureCause = requestFailureCause(request, locale) ?? (request.error_code ? requestErrorCopy(request.error_code, locale) : null);
        return <li className={`session-event${request.unlinked ? ' inferred' : ''}`} key={request.request_id} style={{ '--session-depth': node?.depth ?? 0 } as CSSProperties}>
          <span className="session-event-rail" aria-hidden="true"><i /></span>
          <article>
            <header><div><DetailTooltip content={`${t('sessions.client')}: ${request.structure?.client_name || actor}\n${t('sessions.diagnostics')}: ${request.request_id}\n${request.protocol}`}><b className="session-event-model" tabIndex={0}>{request.model}</b></DetailTooltip><span className={`status ${status}`}>{request.status_code ?? t('common.running')}</span>{task && <span className="pill">{task}</span>}{relations.map((relation) => <span className="session-relation" key={`${relation.from_request_id ?? 'root'}-${relation.relation}`}>{t(`conversationRelation.${relation.relation}`)}</span>)}</div><time dateTime={new Date(request.created_at).toISOString()}>{new Date(request.created_at).toLocaleString(locale)}</time></header>
            <div className="session-event-request"><span>{actor}</span></div>
            {parent && <p className="session-event-parent">← {parent}</p>}
            <footer><DetailTooltip content={`${t('sessions.tokens')}: ${request.input_tokens + request.output_tokens}\n${t('sessions.averageLatency')}: ${request.duration_ms == null ? '—' : `${request.duration_ms} ms`}\n${t('sessions.cost')}: ${requestCostCopy(request, locale).unknown ? requestCostCopy(request, locale).hint : `${requestDisplayedCost(request)} ${request.currency ?? currency ?? summaryCurrency ?? ''}`}`.trim()}><span tabIndex={0}>{eventMetrics(request).join(' · ')}</span></DetailTooltip>{failureCause && <code className="error-code">{failureCause}</code>}<button type="button" className="secondary session-event-open" disabled={loading} onClick={() => onSelect(request)}>{t('request.inspect')}</button></footer>
          </article>
        </li>;
      })}</ol>
    </section>
  </div>;
}

export function SessionDetailSurface({ detail, initialRequestId, initialThread, summary, currency, showDiagnosticIds = false, loading, onLoadOlder, earlierFailure, onSelect, onClose, loadReplayArchive, loadArchiveRange, titleAction, taskRelations, backNav, parentNav, contextLoader, semanticLoader, threadReader, marker = '' }: {
  initialRequestId?: string;
  initialThread?: ThreadOrigin;
  marker?: string;
  detail: LogicalSessionDetail;
  summary?: LogicalSessionSummary;
  currency?: string;
  showDiagnosticIds?: boolean;
  loading: boolean;
  onLoadOlder: () => void;
  earlierFailure?: ReactNode;
  onSelect: (request: RequestView) => void;
  onClose?: () => void;
  /** Optional owner-scoped archive reader; the shared view never receives a credential. */
  loadReplayArchive?: SessionReplayArchiveLoader;
  loadArchiveRange?: ArchiveRangeLoader;
  titleAction?: ReactNode;
  /** Owner-scoped task relations (parent/sub/manual) between stable sessions. */
  taskRelations?: ReactNode;
  backNav?: ReactNode;
  /** Uniform top-left navigation back to the parent session. */
  parentNav?: ReactNode;
  contextLoader?: SessionContextLoader;
  semanticLoader?: SemanticViewLoader;
  threadReader?: ThreadReader;
}) {
  const { locale, t } = useI18n();
  const declaredSessionName = latestDeclaredSessionName(detail);
  const reportedSessionId = [...detail.requests].reverse().find((request) => request.structure?.session_id)?.structure?.session_id;
  // A cluster may include several client IDs. Only use the linked request (or the latest on a direct visit).
  const anchor = initialRequestId ? detail.requests.find(request => request.request_id === initialRequestId) : detail.requests.at(-1);
  const linked = matchedThreadOrigin(initialThread, threadReader, detail.session_id, initialRequestId);
  const threadId = anchor ? confirmedThreadId(anchor, linked?.threadId) : linked?.threadId;
  const reading = <>
    {!detail.unlinked && <SessionUsage detail={detail} summary={summary} />}
    {!detail.unlinked && !threadReader && threadId &&
      <p className="muted">{t('sessions.localOnly')}</p>}
    {earlierFailure ?? (detail.has_more && <div className="load-more"><Button appearance="secondary" disabled={loading} onClick={onLoadOlder}>{loading ? t('common.loading') : t('sessions.loadEarlier')}</Button></div>)}
    {semanticLoader && !detail.unlinked && <SemanticSessionPanel key={`${summary?.key_id}:${detail.session_id}:${initialRequestId ?? ''}`} initialRequestId={initialRequestId} detail={detail} loader={semanticLoader} />}
  </>;
  const reportedIdentitySources = [...new Set(detail.requests
    .filter(request => request.structure?.session_id)
    .map(request => identitySourceLabel(request.execution?.labels?.mtc_session_identity_source, t)))];
  const fallback = sessionFallback(detail, summary);
  const title = (detail.unlinked
    ? t('sessions.unlinkedRequests')
    : summary?.session_name?.trim() || declaredSessionName || unnamedSessionName(t, locale, fallback.time, fallback.credential)) + marker;
  const confirmedEdges = detail.edges.filter((edge) => edge.relation !== 'candidate');
  const candidateEdges = detail.edges.filter((edge) => edge.relation === 'candidate');
  const requestPositions = new Map(detail.requests.map((request, index) => [request.request_id, { index: index + 1, createdAt: request.created_at }]));
  const requestLabel = (requestId: string | null) => {
    if (!requestId) return t('sessions.root');
    const request = requestPositions.get(requestId);
    return request ? t('sessions.timelinePoint', { index: request.index, time: new Date(request.createdAt).toLocaleString(locale) }) : t('sessions.timelineRequest');
  };
  return <section className="session-detail" aria-label={title}>
    {backNav}
    {parentNav}
    <header className="session-detail-heading"><div><span className="eyebrow">{t('sessions.logicalSession')}</span><h2>{title}</h2>{detail.unlinked && <p className="mtc-secondary-text">{t('sessions.unlinkedDetail')}</p>}</div>{onClose && <Button appearance="secondary" onClick={onClose} aria-label={t('common.close')}>×</Button>}</header>
    {titleAction}
    {taskRelations}
    {showDiagnosticIds && <div className="session-diagnostics"><Disclosure title={t('sessions.diagnostics')}><small>{t('filter.field.session_id')}</small><code className="break-anywhere">{detail.session_id}</code><CopyDiagnostic value={detail.session_id} kind="session" />{reportedSessionId && <><small>{t('sessions.reportedSession')}</small><code className="break-anywhere">{reportedSessionId}</code><CopyDiagnostic value={reportedSessionId} kind="session" /><small>{t('sessions.identitySource')}</small><span>{reportedIdentitySources.join(' · ')}</span></>}</Disclosure></div>}
    {!detail.unlinked && threadReader && summary && threadReader.keyId === summary.key_id && summary.session_id === detail.session_id
      && threadId
      ? <SessionThreadHistory key={`${summary.key_id}:${detail.session_id}:${threadId}:${initialRequestId ?? ''}`}
          reader={threadReader} threadId={threadId} anchorTime={anchor?.created_at ?? linked?.createdAt}
          origin={initialRequestId ? { sessionId: detail.session_id, requestId: initialRequestId } : undefined}>
          {reading}
        </SessionThreadHistory> : reading}
    {!semanticLoader && contextLoader && !detail.unlinked && <SessionContextPanel key={`${summary?.key_id}:${detail.session_id}`} detail={detail} loader={contextLoader} />}
    {!semanticLoader && !(detail.unlinked && detail.session_id.startsWith('unlinked:')) && (contextLoader && !detail.unlinked
      ? <DeferredSessionDetails label={t('sessionReplay.originalArchives')}><SessionReplayPanel detail={detail} scopeKey={summary?.key_id ?? detail.session_id} loadArchiveDetail={loadReplayArchive} loadArchiveRange={loadArchiveRange} onLoadEarlierRequests={onLoadOlder} loadingEarlier={loading} /></DeferredSessionDetails>
      : <SessionReplayPanel detail={detail} scopeKey={summary?.key_id ?? detail.session_id} loadArchiveDetail={loadReplayArchive} loadArchiveRange={loadArchiveRange} onLoadEarlierRequests={onLoadOlder} loadingEarlier={loading} />)}
    <Disclosure title={t('sessions.executionTimeline')} defaultOpen={detail.unlinked}><SessionActivity detail={detail} summary={summary} currency={currency} loading={loading} onSelect={onSelect} /></Disclosure>
    {!detail.unlinked && <Disclosure title={t('sessions.semantic')}><SemanticExecutionPanel detail={detail} /></Disclosure>}
    <div className="session-relationships"><Disclosure title={t('sessions.relationships')}>{detail.edges_truncated && <div className="notice warning">{t('sessions.edgesTruncated')}</div>}<div className="edge-list">{confirmedEdges.map((edge) => <div className="edge" key={`${edge.from_request_id ?? 'root'}-${edge.to_request_id}-${edge.relation}`}>
      <span className="status ok">{t(`conversationRelation.${edge.relation}`)}</span>
      <span>{t(`sessions.relationship.${edge.relation}`, { from: requestLabel(edge.from_request_id), to: requestLabel(edge.to_request_id) })}</span>
      <small className="muted">{t('sessions.confidence', { value: formatPercent(edge.confidence, locale) })}</small>
    </div>)}{confirmedEdges.length === 0 && <div className="empty">{detail.unlinked ? t('sessions.noGuessedEdges') : t('sessions.singleObservation')}</div>}</div>
    {candidateEdges.length > 0 && <div className="candidate-edges"><Disclosure title={t('sessions.candidateRelationships', { count: candidateEdges.length })}><p className="muted">{t('sessions.candidateHint')}</p><div className="edge-list">{candidateEdges.map((edge) => <div className="edge" key={`candidate-${edge.from_request_id ?? 'root'}-${edge.to_request_id}`}><span className="status pending">{t('conversationRelation.candidate')}</span><span>{t('sessions.relationshipSentence', { from: requestLabel(edge.from_request_id), to: requestLabel(edge.to_request_id) })}</span><small className="muted">{t('sessions.confidence', { value: formatPercent(edge.confidence, locale) })}</small></div>)}</div></Disclosure></div>}
    </Disclosure></div>
  </section>;
}

export function SessionDrawer({ detail, summary, currency, showDiagnosticIds = false, loading, onLoadOlder, onSelect, onClose }: {
  detail: LogicalSessionDetail;
  summary?: LogicalSessionSummary;
  currency?: string;
  showDiagnosticIds?: boolean;
  loading: boolean;
  onLoadOlder: () => void;
  onSelect: (request: RequestView) => void;
  onClose: () => void;
}) {
  const { locale, t } = useI18n();
  const declaredSessionName = latestDeclaredSessionName(detail);
  const fallback = sessionFallback(detail, summary);
  const title = detail.unlinked
    ? t('sessions.unlinkedRequests')
    : declaredSessionName || summary?.session_name?.trim() || unnamedSessionName(t, locale, fallback.time, fallback.credential);
  return <DrawerFrame title={title} eyebrow={t('sessions.logicalSession')} onClose={onClose}>
    <SessionDetailSurface detail={detail} summary={summary} currency={currency} showDiagnosticIds={showDiagnosticIds} loading={loading} onLoadOlder={onLoadOlder} onSelect={onSelect} />
  </DrawerFrame>;
}
