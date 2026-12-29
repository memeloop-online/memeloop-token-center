import type { RequestEvent, RequestListCursor, RequestListResponse, RequestView, TypedFilterAst } from '../../types.js';
import { recordedInFlightStage, requestOutcome } from '../../requestStatusPresentation.js';
import { nonCachedRequestInput, requestDisplayedCost, requestUsageIsActual } from '../../requestTablePresentation.js';
import { confirmedThreadId } from '../../sessionThreadIdentity.js';

export const emptyTypedFilterAst: TypedFilterAst = { logical_operator: 'and', conditions: [] };

// A filtered view cannot safely decide from a partial stream event whether a
// newly arrived request matches every server-side predicate. Refresh it from
// the query endpoint instead. Keep the usual quiet-period debounce, but cap
// it so a continuous stream never leaves a pending request stale forever.
export const filteredRequestRefreshDebounceMs = 250;
export const filteredRequestRefreshMaxWaitMs = 1_500;

export function filteredRequestRefreshDelay(now: number, firstPendingAt?: number) {
  const first = firstPendingAt ?? now;
  return Math.max(0, Math.min(
    now + filteredRequestRefreshDebounceMs,
    first + filteredRequestRefreshMaxWaitMs,
  ) - now);
}

export function typedFiltersActive(ast: TypedFilterAst) {
  return ast.conditions.length > 0;
}

/**
 * A summary of the records currently visible in the operator traffic view.
 *
 * This deliberately stays a view summary: pagination and live events can
 * mean it represents fewer records than the full query result.  Terminal
 * status is the same status predicate used by the shared request table, so
 * success-rate and latency never treat an in-flight request as a failure.
 */
export interface VisibleRequestTrafficSummary {
  requests: number;
  successful: number;
  failed: number;
  running: number;
  unknown: number;
  successRate: number | null;
  cacheRate: number | null;
  averageDurationMs: number | null;
  totalTokens: number;
  /** Local settlement totals grouped by recorded currency; requests without a recorded currency never contribute and currencies are never combined. */
  localCosts: Array<{ currency: string; cost: number }>;
}

export function summarizeVisibleRequests(requests: readonly RequestView[]): VisibleRequestTrafficSummary {
  let successful = 0;
  let failed = 0;
  let running = 0;
  let unknown = 0;
  let durationTotal = 0;
  let durationCount = 0;
  let totalTokens = 0;
  let cacheableTokens = 0;
  let cachedTokens = 0;
  const localCosts = new Map<string, number>();

  for (const request of requests) {
    // RequestView input_tokens is inclusive of cached input; adding the cache
    // fields here would double-count them.
    // Only actual usage counts toward live traffic tokens: pending, estimated,
    // settlement-ceiling, not-observed and unrecorded failed counts are not
    // consumption. Failed usage is actual only when the provider reported it.
    if (requestUsageIsActual(request)) {
      if (Number.isFinite(request.input_tokens)) totalTokens += request.input_tokens;
      if (Number.isFinite(request.output_tokens)) totalTokens += request.output_tokens;
      const uncachedInput = nonCachedRequestInput(request);
      if (uncachedInput !== null) {
        const cachedInput = request.cached_input_tokens ?? 0;
        const cacheWrite = request.cache_write_tokens ?? 0;
        cacheableTokens += uncachedInput + cachedInput + cacheWrite;
        cachedTokens += cachedInput;
      }
    }
    const currency = typeof request.currency === 'string' && request.currency.trim() ? request.currency : undefined;
    const displayedCost = requestDisplayedCost(request);
    if (currency && displayedCost !== '') {
      const cost = Number(displayedCost);
      if (Number.isFinite(cost)) localCosts.set(currency, (localCosts.get(currency) ?? 0) + cost);
    }
    const outcome = requestOutcome(request);
    if (outcome === 'running' || outcome === 'waiting_upstream' || outcome === 'reading_body' || outcome === 'delivering') {
      running += 1;
      continue;
    }
    if (outcome === 'unknown') {
      unknown += 1;
      continue;
    }
    if (outcome === 'completed') successful += 1;
    else failed += 1;
    if (request.duration_ms !== null && Number.isFinite(request.duration_ms)) {
      durationTotal += request.duration_ms;
      durationCount += 1;
    }
  }

  const terminal = successful + failed;
  return {
    requests: requests.length,
    successful,
    failed,
    running,
    unknown,
    successRate: terminal > 0 ? successful / terminal : null,
    cacheRate: cacheableTokens > 0 ? cachedTokens / cacheableTokens : null,
    averageDurationMs: durationCount > 0 ? durationTotal / durationCount : null,
    totalTokens,
    localCosts: [...localCosts.entries()].map(([currency, cost]) => ({ currency, cost }))
      .sort((left, right) => left.currency.localeCompare(right.currency)),
  };
}

/** Loaded records only, grouped by reception time. This is not a global traffic query. */
export function visibleRequestMetricSeries(requests: readonly RequestView[]) {
  const valid = requests.filter(request => Number.isFinite(request.created_at));
  if (!valid.length) return [];
  const first = Math.min(...valid.map(request => request.created_at));
  const last = Math.max(...valid.map(request => request.created_at));
  const width = Math.max(1, Math.ceil((last - first + 1) / 8));
  const count = Math.min(8, Math.floor((last - first) / width) + 1);
  const buckets = Array.from({ length: count }, () => [] as RequestView[]);
  for (const request of valid) buckets[Math.min(count - 1, Math.floor((request.created_at - first) / width))].push(request);
  return buckets.map((bucket, index) => ({ timestamp: first + index * width, ...summarizeVisibleRequests(bucket) }));
}

export function typedRequestQueryBody(tenant: string, ast: TypedFilterAst, before?: RequestListCursor) {
  return {
    tenant_external_id: tenant || undefined,
    limit: 100,
    paged: true,
    before_created_at: before?.before_created_at,
    before_id: before?.before_id,
    ast,
  };
}

/**
 * Replace a refreshed filtered first page without discarding already-loaded
 * explicitly loaded older pages. The server cursor is an exclusive boundary,
 * so only rows strictly older than it are retained; stale first-page rows
 * cannot survive.
 */
export function mergeRefreshedRequestPage(current: readonly RequestView[], refreshed: RequestListResponse, preserveOlder = false) {
  const cursor = refreshed.next_cursor;
  const observed = refreshed.requests.map(request => mergeRequestObservations(request, current.find(row => row.request_id === request.request_id)));
  if (!cursor || !preserveOlder) return observed;
  const older = current.filter((request) => request.created_at < cursor.before_created_at
    || (request.created_at === cursor.before_created_at && request.request_id < cursor.before_id));
  const merged = new Map(observed.map((request) => [request.request_id, request]));
  for (const request of older) merged.set(request.request_id, request);
  return [...merged.values()].sort((left, right) => right.created_at - left.created_at
    || right.request_id.localeCompare(left.request_id));
}

export interface RequestFilters {
  from: string;
  to: string;
  keyId: string;
  model: string;
  protocol: string;
  status: string;
  errorCode: string;
  upstreamAccountId: string;
  routeId: string;
  minDurationMs: string;
  maxDurationMs: string;
  minCost: string;
  maxCost: string;
  keyAlias: string;
  principal: string;
}

export const emptyRequestFilters: RequestFilters = {
  from: '', to: '', keyId: '', model: '', protocol: '', status: '', errorCode: '', upstreamAccountId: '',
  routeId: '', minDurationMs: '', maxDurationMs: '', minCost: '', maxCost: '', keyAlias: '', principal: '',
};

export function requestQuery(tenant: string, filters: RequestFilters, before?: RequestListCursor) {
  const params = new URLSearchParams({ limit: '100', paged: 'true' });
  if (tenant) params.set('tenant_external_id', tenant);
  const from = filters.from ? Date.parse(filters.from) : Number.NaN;
  const to = filters.to ? Date.parse(filters.to) : Number.NaN;
  if (Number.isFinite(from)) params.set('from_created_at', String(from));
  if (Number.isFinite(to)) params.set('to_created_at', String(to));
  if (filters.keyId.trim()) params.set('key_id', filters.keyId.trim());
  if (filters.model.trim()) params.set('model', filters.model.trim());
  if (filters.protocol) params.set('protocol', filters.protocol);
  if (filters.status) params.set('status', filters.status);
  if (filters.errorCode.trim()) params.set('error_code', filters.errorCode.trim());
  if (filters.upstreamAccountId) params.set('upstream_account_id', filters.upstreamAccountId);
  if (filters.routeId.trim()) params.set('route_id', filters.routeId.trim());
  if (filters.minDurationMs.trim()) params.set('min_duration_ms', filters.minDurationMs.trim());
  if (filters.maxDurationMs.trim()) params.set('max_duration_ms', filters.maxDurationMs.trim());
  if (filters.minCost.trim()) params.set('min_cost', filters.minCost.trim());
  if (filters.maxCost.trim()) params.set('max_cost', filters.maxCost.trim());
  if (filters.keyAlias.trim()) params.set('key_alias', filters.keyAlias.trim());
  if (filters.principal.trim()) params.set('principal', filters.principal.trim());
  if (before) {
    params.set('before_created_at', String(before.before_created_at));
    params.set('before_id', before.before_id);
  }
  return `?${params}`;
}

export function filtersActive(filters: RequestFilters) {
  return Object.values(filters).some(Boolean);
}

function mergeArchiveState(previous: RequestView['archive_state'], event: Pick<RequestView, 'archive_state'>): RequestView['archive_state'] {
  const incoming = event.archive_state;
  // A REST snapshot can be newer than the event retained in liveEventsRef.
  // Archive terminal states are monotonic, and gap dominates bound when the
  // two terminal facts cannot be ordered by a shared cursor.
  if (previous === 'gap' || incoming === 'gap') return 'gap';
  if (previous === 'bound' || previous === 'metadata_only') return previous;
  return incoming;
}

function mergeSessionContext(row: RequestView | undefined, next: RequestView) {
  const previous = row?.session_context;
  const incoming = next.session_context;
  if (!row || !previous || !incoming) return previous ?? incoming;
  const owner = row.credential_identity;
  const sameRequest = row.request_id === next.request_id && row.created_at === next.created_at
    && owner?.key_id && owner.tenant_external_id && owner.key_id === next.credential_identity?.key_id
    && owner.tenant_external_id === next.credential_identity.tenant_external_id;
  const captured = previous.captured;
  const conflict = previous.threadConflict || incoming.threadConflict || (sameRequest && captured?.thread_id
    && incoming.captured?.thread_id && captured.thread_id !== incoming.captured.thread_id);
  const addThread = !conflict && sameRequest && !captured?.declared_id && !captured?.source && incoming.captured?.source
    && (!captured?.thread_id || captured.thread_id === incoming.captured?.thread_id)
    && confirmedThreadId(next);
  const evidence = conflict ? { threadConflict: true as const, captured: null } : addThread ? { captured: incoming.captured } : {};
  // Confirmation is a one-way ownership update. An older started or
  // unlinked event retained in the live map must not undo a newer REST
  // snapshot; a confirmed live update may still advance an unlinked row.
  if (previous?.association === 'confirmed') {
    if (incoming.association !== 'confirmed' || !previous.session_id || incoming.session_id !== previous.session_id) return previous;
    return {
      ...previous,
      ...evidence,
      session_name: previous.session_name ?? incoming.session_name,
      task_kind: previous.task_kind ?? incoming.task_kind,
      agent_id: previous.agent_id ?? incoming.agent_id,
      semantics_source: previous.semantics_source ?? incoming.semantics_source,
    };
  }
  if (incoming.association === 'confirmed') {
    if (conflict) return { ...incoming, ...evidence };
    return sameRequest && !incoming.captured && confirmedThreadId(row) ? { ...incoming, captured } : incoming;
  }
  return previous.session_id == null && incoming.session_id == null ? { ...previous, ...evidence } : previous;
}

function preservesOperationalReceipt(incoming: Pick<RequestView, 'operational_terminal'>, previous?: RequestView): boolean {
  const prior = previous?.operational_terminal;
  const next = incoming.operational_terminal;
  return !!prior && (!next || next.completed_at < prior.completed_at
    || (next.completed_at === prior.completed_at && prior.financial_state === 'applied' && next.financial_state !== 'applied'));
}

const receiptFields = ['operational_terminal', 'completed_at', 'status_code', 'duration_ms',
  'upstream_account_id', 'route_id', 'currency', 'input_tokens', 'cached_input_tokens',
  'cache_write_tokens', 'output_tokens', 'cost', 'error_code', 'terminal_cause_code',
  'first_output_ms', 'generation_duration_ms', 'usage_basis', 'in_flight_stage',
  'supplier_error', 'failure_diagnostic'] as const;

function observedValue<T>(value: T | undefined, previous: T | undefined, authoritative: boolean): T | undefined {
  return value === undefined || (value === null && !authoritative) ? previous : value;
}

/** Transport and confirmed session observations may arrive after financial settlement.
 * A sparse update must not erase observations already displayed. */
export function mergeRequestObservations<T extends RequestView>(incoming: T, previous?: RequestView, authority: Pick<RequestView, 'operational_terminal' | 'status_code'> = incoming): T {
  const incomingEgress = incoming.egress;
  const previousEgress = previous?.egress;
  const egress = incomingEgress && previousEgress
    && typeof incomingEgress.observed_at === 'number' && typeof previousEgress.observed_at === 'number'
    && incomingEgress.observed_at < previousEgress.observed_at
    ? previousEgress : incomingEgress ?? previousEgress;
  const session = mergeSessionContext(previous, incoming);
  const request = { ...incoming };
  const sparseLegacyTerminal = !authority.operational_terminal && previous?.status_code != null && authority.status_code == null;
  if (previous && (preservesOperationalReceipt(authority, previous) || sparseLegacyTerminal)) {
    for (const field of receiptFields) {
      if (field in previous) Object.assign(request, { [field]: previous[field] });
      else Reflect.deleteProperty(request, field);
    }
  }
  return {
    ...request,
    archive_state: mergeArchiveState(previous?.archive_state ?? incoming.archive_state, incoming),
    ...(egress !== undefined ? { egress } : {}),
    ...(session !== undefined ? { session_context: session } : {}),
  };
}

export function requestViewFromEvent(event: RequestEvent, previous?: RequestView): RequestView | undefined {
  const owner = previous?.credential_identity;
  if ((owner && (event.key_id !== owner.key_id || (event.credential_identity && event.credential_identity.tenant_external_id !== owner.tenant_external_id)))
    || (event.credential_identity && event.credential_identity.key_id !== event.key_id)) return previous;
  // A terminal event's time is not its receipt time. Retained legacy events
  // without a request record must wait for history rather than invent a date.
  const createdAt = event.created_at ?? previous?.created_at
    ?? (event.event_kind === 'started' ? event.event_at : undefined);
  if (createdAt === undefined) return previous;
  const authoritative = event.operational_terminal != null;
  const request: RequestView = {
    ...previous,
    request_id: event.request_id,
    created_at: createdAt,
    completed_at: observedValue(event.completed_at, previous?.completed_at, authoritative),
    upstream_account_id: observedValue(event.upstream_account_id, previous?.upstream_account_id, authoritative),
    route_id: observedValue(event.route_id, previous?.route_id, authoritative),
    currency: observedValue(event.currency, previous?.currency, authoritative),
    protocol: event.protocol,
    model: event.model,
    status_code: event.status_code,
    duration_ms: event.duration_ms,
    input_tokens: event.input_tokens,
    cached_input_tokens: observedValue(event.cached_input_tokens, previous?.cached_input_tokens, authoritative),
    cache_write_tokens: observedValue(event.cache_write_tokens, previous?.cache_write_tokens, authoritative),
    output_tokens: event.output_tokens,
    cost: event.cost,
    error_code: event.error_code,
    terminal_cause_code: observedValue(event.terminal_cause_code, previous?.terminal_cause_code, authoritative) ?? null,
    archive_state: mergeArchiveState(previous?.archive_state, event),
    session_context: event.session_context,
  };
  const eventStage = event.in_flight_stage;
  const normalizedStage = eventStage == null ? eventStage : recordedInFlightStage(event) ?? undefined;
  const inFlightStage = observedValue(normalizedStage, previous?.in_flight_stage == null ? previous?.in_flight_stage : recordedInFlightStage(previous) ?? undefined, authoritative && eventStage == null);
  if (inFlightStage !== undefined) request.in_flight_stage = inFlightStage;
  if (event.operational_terminal !== undefined) request.operational_terminal = event.operational_terminal;
  const supplierError = observedValue(event.supplier_error, previous?.supplier_error, authoritative);
  if (supplierError !== undefined || event.supplier_error === null) request.supplier_error = supplierError ?? null;
  const failureDiagnostic = observedValue(event.failure_diagnostic, previous?.failure_diagnostic, authoritative);
  if (failureDiagnostic !== undefined || event.failure_diagnostic === null) request.failure_diagnostic = failureDiagnostic ?? null;
  const credentialIdentity = observedValue(event.credential_identity, previous?.credential_identity, authoritative);
  const firstOutput = observedValue(event.first_output_ms, previous?.first_output_ms, authoritative);
  const generationDuration = observedValue(event.generation_duration_ms, previous?.generation_duration_ms, authoritative);
  if (firstOutput !== undefined) request.first_output_ms = firstOutput;
  if (generationDuration !== undefined) request.generation_duration_ms = generationDuration;
  const compaction = observedValue(event.compaction, previous?.compaction, authoritative);
  if (compaction !== undefined) request.compaction = compaction;
  const usageBasis = event.usage_basis === undefined ? previous?.usage_basis : event.usage_basis;
  if (usageBasis !== undefined) request.usage_basis = usageBasis;
  if (credentialIdentity !== undefined) request.credential_identity = credentialIdentity;
  // Absence in a partial delta means unchanged. Explicit null remains a value
  // from the authoritative producer, rather than an absent property.
  if (previous) {
    for (const field of ['protocol', 'model', 'status_code', 'duration_ms', 'input_tokens',
      'output_tokens', 'cost', 'error_code'] as const) {
      if (event[field] === undefined) Object.assign(request, { [field]: previous[field] });
    }
  }
  return mergeRequestObservations({ ...request, ...(event.egress !== undefined ? { egress: event.egress } : {}) }, previous, event);
}

export function mergeLiveRequestEvents(
  snapshot: RequestView[],
  liveEvents: Map<string, RequestEvent>,
  preserveAll = false,
) {
  const merged = new Map(snapshot.map((request) => [request.request_id, request]));
  for (const event of liveEvents.values()) {
    const request = requestViewFromEvent(event, merged.get(event.request_id));
    if (request) merged.set(event.request_id, request);
  }
  // Keep any history page the operator deliberately loaded. The original
  // first page remains bounded at 100 when another server page exists, while
  // live events can displace only its oldest visible row; callers then advance
  // their keyset cursor from that actual visible tail. When the server says
  // this is the final page, retain every row so an incoming event cannot hide
  // the old final record behind a disabled Load older action.
  const visibleLimit = preserveAll ? merged.size : Math.max(100, snapshot.length);
  return [...merged.values()]
    // Match the database's complete descending keyset order. Millisecond
    // timestamps collide under concurrent traffic, so falling back to map
    // insertion order here could advance the next page cursor past a row the
    // UI never displayed.
    .sort((left, right) => right.created_at - left.created_at
      || right.request_id.localeCompare(left.request_id))
    .slice(0, visibleLimit);
}
