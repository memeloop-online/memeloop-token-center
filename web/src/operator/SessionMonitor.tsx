import { operatorThreadReader, sessionUuid as sessionIdentityUuid } from '../sessionThread.js';
import { SessionThreadHistory } from '../SessionThreadHistory.js';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type RefObject } from 'react';
import { createSessionContextLoader } from '../sessionContextReader.js';
import { api, apiRead, ApiError, apiDiagnosticMessage } from '../api.js';
import { readArchiveRange, type ArchiveRangeLoader } from '../archiveRange.js';
import { useI18n } from '../i18n.js';
import { Notice, Button, Checkbox } from '../design-system';
import { SessionDetailSurface, SessionList } from '../SessionViews.js';
import { SessionCredentialFilter } from './SessionCredentialFilter.js';
import { SessionRelationships } from './SessionRelationships.js';
import { SessionTitleAction } from './SessionTitleAction.js';
import { enqueueSessionTitles, useSessionParentLabel } from './sessionTasks.js';
import { isUnlinkedSession, type SessionRequestOrigin } from './sessionNavigation.js';
import { credentialDisplayName } from '../identityPresentation.js';
import { unnamedSessionName } from '../sessionTitles.js';
import { RequestRefreshControl } from './traffic/RequestRefreshControl.js';
import {
  defaultSessionRefreshInterval, drainSessionEventIdentities, mergeIncrementalSessionSummaries, mergeSessionPage,
  sessionEventsRequireDetailRefresh, sessionEventTargetsSelection, sessionIdentityKey,
  sessionRefreshDelayMs, planSessionListRefresh, readSessionListRefresh,
} from './sessionRefresh.js';
import { LatestRequestGate } from './latestRequestGate.js';
import type {
  LogicalSessionCursor, LogicalSessionDetail, LogicalSessionListResponse, LogicalSessionSummary,
  LogicalSessionSummaryBatchResponse, RequestDetail, RequestView, SessionIdentity,
} from '../types.js';

interface SessionFilters {
  q: string;
  keyId: string;
  model: string;
  state: '' | 'active' | 'has_errors';
}

export interface SessionFocus {
  sessionId: string;
  keyId?: string;
  revision: number;
  origin?: SessionRequestOrigin;
}

export type SessionStreamState = 'idle' | 'connecting' | 'live' | 'reconnecting';

export { LatestRequestGate, type LatestRequest } from './latestRequestGate.js';

const emptySessionFilters: SessionFilters = { q: '', keyId: '', model: '', state: '' };
const sessionPageLimit = 50;
const titleEnqueueChunk = 100;

function sessionsPath(tenant: string, filters: SessionFilters, before?: LogicalSessionCursor) {
  const params = new URLSearchParams({ limit: String(sessionPageLimit) });
  if (tenant) params.set('tenant_external_id', tenant);
  if (filters.q.trim()) params.set('q', filters.q.trim());
  if (filters.keyId.trim()) params.set('key_id', filters.keyId.trim());
  if (filters.model.trim()) params.set('model', filters.model.trim());
  if (filters.state) params.set('state', filters.state);
  if (before) {
    params.set('before_last_activity_at', String(before.before_last_activity_at));
    params.set('before_session_id', before.before_session_id);
    params.set('before_key_id', before.before_key_id);
  }
  return `/internal/v1/sessions?${params}`;
}

function sessionSummaryBatchBody(tenant: string, filters: SessionFilters, identities: Array<{ key_id: string; session_id: string }>) {
  return JSON.stringify({
    ...(tenant ? { tenant_external_id: tenant } : {}),
    identities,
    ...(filters.keyId.trim() ? { key_id: filters.keyId.trim() } : {}),
    state: filters.state || 'all',
    ...(filters.model.trim() ? { model: filters.model.trim() } : {}),
    ...(filters.q.trim() ? { q: filters.q.trim() } : {}),
  });
}

function detailPath(tenant: string, session: LogicalSessionSummary, cursor?: LogicalSessionDetail['next_cursor']) {
  const params = new URLSearchParams({ key_id: session.key_id, limit: '100' });
  if (tenant) params.set('tenant_external_id', tenant);
  if (cursor) {
    params.set('before_created_at', String(cursor.before_created_at));
    params.set('before_request_id', cursor.before_request_id);
  }
  return `/internal/v1/sessions/${encodeURIComponent(session.session_id)}?${params}`;
}

function requestArchivePath(tenant: string, requestId: string, side?: 'request' | 'response') {
  const params = new URLSearchParams();
  if (tenant) params.set('tenant_external_id', tenant);
  const query = params.toString();
  return `/internal/v1/requests/${encodeURIComponent(requestId)}${side ? `/archive/${side}` : ''}${query ? `?${query}` : ''}`;
}

class InvalidSessionPage extends Error {}

function isRenderableSession(session: LogicalSessionSummary) {
  return typeof session?.session_id === 'string' && typeof session.key_id === 'string'
    && (session.session_name == null || typeof session.session_name === 'string')
    && (session.key_alias == null || typeof session.key_alias === 'string')
    && typeof session.model === 'string' && typeof session.unlinked === 'boolean'
    && typeof session.last_status === 'string'
    && Number.isFinite(session.last_activity_at) && Number.isFinite(session.requests)
    && Array.isArray(session.costs)
    && session.costs.every(value => typeof value?.currency === 'string' && typeof value.cost === 'string');
}

function validateSessionPage(response: LogicalSessionSummaryBatchResponse) {
  if (!Number.isFinite(response?.generated_at) || !Array.isArray(response?.sessions)
    || !response.sessions.every(isRenderableSession)) {
    throw new InvalidSessionPage();
  }
}

export function SessionMonitor({ token, tenant, revision, eventKeyIds, eventOverflowed, focus, streamState, onSelectRequest, onOpenUnlinkedRequests, onReturnOrigin, refreshCadence }: {
  token: string;
  tenant: string;
  revision: number;
  eventKeyIds: RefObject<Set<string>>;
  eventOverflowed: RefObject<boolean>;
  focus?: SessionFocus;
  streamState: SessionStreamState;
  onSelectRequest: (request: RequestView) => Promise<void>;
  onOpenUnlinkedRequests?: (sessionId: string, keyId?: string) => void;
  onReturnOrigin?: (origin: SessionRequestOrigin) => void;
  refreshCadence?: { intervalMs: number; paused: boolean; onIntervalChange: (value: number) => void };
}) {
  const { locale, t } = useI18n();
  function messageOf(reason: unknown, fallback: string) {
    if (reason instanceof InvalidSessionPage) return t('sessions.invalidResponse');
    if (reason instanceof Error && reason.name === 'TimeoutError') return t('sessions.readTimeout');
    if (reason instanceof TypeError) return t('sessions.networkFailed');
    if (!(reason instanceof ApiError)) return fallback;
    return apiDiagnosticMessage(reason, fallback, {
      requestId: t('request.correlationId'), streamInterrupted: t('request.streamInterrupted'),
    });
  }
  const scopeKey = `${tenant}\0${token}`;
  const [sessions, setSessions] = useState<LogicalSessionSummary[]>([]);
  const [listScope, setListScope] = useState('');
  const [detail, setDetail] = useState<LogicalSessionDetail>();
  const [detailScope, setDetailScope] = useState('');
  const [selected, setSelected] = useState<LogicalSessionSummary>();
  const [returnOrigin, setReturnOrigin] = useState<SessionRequestOrigin>();
  const listReturn = useRef<{ element: HTMLElement; scrollY: number } | undefined>(undefined);
  const pendingListReturn = useRef<{ element: HTMLElement; scrollY: number } | undefined>(undefined);
  const [returnTailHeight, setReturnTailHeight] = useState(0);
  useLayoutEffect(() => {
    const origin = pendingListReturn.current;
    if (!origin || selected) return;
    // Removing a tall detail can make the original list position unreachable.
    // Reserve only the missing viewport tail before restoring focus and scroll.
    const missing = origin.scrollY + window.innerHeight - document.documentElement.scrollHeight;
    if (missing > 0) { setReturnTailHeight(height => height + missing); return; }
    window.scrollTo(0, origin.scrollY);
    origin.element.focus({ preventScroll: true });
    pendingListReturn.current = undefined;
  }, [selected, returnTailHeight]);
  const [loading, setLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [nextCursor, setNextCursor] = useState<LogicalSessionCursor | null>(null);
  const [generatedAt, setGeneratedAt] = useState(0);
  const [listError, setListError] = useState<{ scope: string; message: string; full: boolean }>();
  const [detailError, setDetailError] = useState<{ scope: string; message: string }>();
  const [olderError, setOlderError] = useState<{ scope: string; message: string; cursor: LogicalSessionCursor }>();
  const [earlierError, setEarlierError] = useState<{ scope: string; message: string; cursor: NonNullable<LogicalSessionDetail['next_cursor']> }>();
  const detailRegion = useRef<HTMLDivElement>(null);
  const focusDetail = useRef(false);
  useLayoutEffect(() => {
    if (!focusDetail.current || !selected || (!detail && !detailError)) return;
    focusDetail.current = false;
    detailRegion.current?.focus({ preventScroll: true });
    detailRegion.current?.scrollIntoView({ block: 'start' });
  }, [selected, detail, detailError]);
  const hasSnapshot = useRef(false);
  const focusedFilters = useMemo<SessionFilters>(() => focus && !isUnlinkedSession(focus.sessionId)
    ? { ...emptySessionFilters, q: focus.sessionId, keyId: focus.keyId ?? '' }
    : emptySessionFilters, [focus?.revision, focus?.sessionId, focus?.keyId]);
  const [draft, setDraft] = useState<SessionFilters>(focusedFilters);
  const [lookup, setLookup] = useState<{ scope: string; threadId: string; keyId: string; revision: number }>();
  const lookupReader = useMemo(() => lookup && lookup.scope === scopeKey
    ? operatorThreadReader(token, tenant, lookup.keyId) : undefined, [lookup, scopeKey, tenant, token]);
  const [filters, setFilters] = useState<SessionFilters>(focusedFilters);
  const [refreshing, setRefreshing] = useState(false);
  const [localRefreshInterval, setLocalRefreshInterval] = useState(defaultSessionRefreshInterval);
  const [namingBatch, setNamingBatch] = useState<{ scope: string; submitted: number; failed: boolean; done: boolean }>();
  const [manualPaused, setManualPaused] = useState(false);
  const refreshInterval = refreshCadence?.intervalMs ?? localRefreshInterval;
  const backgroundPaused = refreshCadence?.paused ?? false;
  const autoRefresh = !manualPaused && !backgroundPaused;
  const autoRefreshRef = useRef(autoRefresh);
  autoRefreshRef.current = autoRefresh;
  const refreshIntervalRef = useRef(refreshInterval);
  refreshIntervalRef.current = refreshInterval;
  const backgroundPausedRef = useRef(backgroundPaused);
  const listSequence = useRef(0);
  const sessionsRef = useRef<LogicalSessionSummary[]>(sessions);
  const nextCursorRef = useRef<LogicalSessionCursor | null>(nextCursor);
  sessionsRef.current = sessions;
  nextCursorRef.current = nextCursor;
  const listRequests = useRef(new LatestRequestGate());
  const listInFlight = useRef(false);
  const detailRequests = useRef(new LatestRequestGate());
  const detailInFlight = useRef(false);
  const handledFocus = useRef(0);
  const firstPageSize = useRef(0);
  const loadedOlderList = useRef(false);
  const loadedOlderDetail = useRef(false);
  const refreshTimer = useRef<number | undefined>(undefined);
  const refreshDirty = useRef(false);
  const refreshInFlight = useRef(false);
  const refreshCancelled = useRef(false);
  // A user-requested refresh owns a point-in-time snapshot of the pending
  // stream work.  Do not let the automatic lane start another list read
  // between its list and detail confirmations.
  const manualRefreshInFlight = useRef(false);
  const dirtyEventIdentities = useRef(new Set<string>());
  const dirtyDetailEvents = useRef(new Set<string>());
  const detailRefreshDirty = useRef(false);
  const forceDetailRefresh = useRef(false);
  const forceListRefresh = useRef(false);
  const scopeGeneration = useRef(0);
  const filtersRef = useRef(filters);
  const selectedRef = useRef<LogicalSessionSummary | undefined>(selected);
  const contextLoader = useMemo(() => selected ? createSessionContextLoader(selected.session_id, token, (requestId, content) => {
    const params = new URLSearchParams({ key_id: selected.key_id });
    if (tenant) params.set('tenant_external_id', tenant);
    return `/internal/v1/sessions/${encodeURIComponent(selected.session_id)}/requests/${encodeURIComponent(requestId)}/context${content ? '/content' : ''}?${params}`;
  }) : undefined, [selected?.session_id, selected?.key_id, token, tenant]);
  const threadReader = useMemo(() => selected && operatorThreadReader(token, tenant, selected.key_id),
    [selected?.key_id, token, tenant]);
  const semanticLoader = useMemo(() => selected && threadReader?.semantic(selected.session_id), [selected?.session_id, threadReader]);
  const detailRef = useRef<LogicalSessionDetail | undefined>(detail);
  filtersRef.current = filters;
  selectedRef.current = selected;
  detailRef.current = detail;
  const loadReplayArchive = useCallback((request: RequestView, signal: AbortSignal) => api<RequestDetail>(
    requestArchivePath(tenant, request.request_id), token.trim(), { signal },
  ), [tenant, token]);
  const loadArchiveRange = useCallback<ArchiveRangeLoader>((requestId, side, offset, length, etag, signal) => readArchiveRange(
    requestArchivePath(tenant, requestId, side), token.trim(), offset, length, etag, AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
  ), [tenant, token]);

  function updateListCursor(cursor: LogicalSessionCursor | null) {
    nextCursorRef.current = cursor;
    setNextCursor(cursor);
    setOlderError(failure => failure && cursor
      && failure.cursor.before_last_activity_at === cursor.before_last_activity_at
      && failure.cursor.before_session_id === cursor.before_session_id
      && failure.cursor.before_key_id === cursor.before_key_id ? failure : undefined);
  }

  async function loadSessions(older = false, selectedFilters = filters, background = false) {
    const cursor = older ? nextCursorRef.current : null;
    if (older && !cursor) return false;
    const sequence = ++listSequence.current;
    const request = listRequests.current.begin();
    const requestScope = scopeKey;
    const credential = token.trim();
    if (!credential) {
      setSessions([]); setNextCursor(null); setGeneratedAt(0);
      return false;
    }
    if (!background) setLoading(true);
    else setRefreshing(true);
    listInFlight.current = true;
    try {
      // A list read is idempotent. Retry early transient failures inside the
      // existing 15-second user-visible budget; scope/filter cancellation still
      // immediately aborts every attempt and its backoff.
      const exactFocus = !older && focus?.keyId && focus.sessionId === selectedFilters.q
        && focus.keyId === selectedFilters.keyId && !isUnlinkedSession(focus.sessionId)
        ? { key_id: focus.keyId, session_id: focus.sessionId } : undefined;
      const response: LogicalSessionListResponse = exactFocus
        ? {
            ...await api<LogicalSessionSummaryBatchResponse>('/internal/v1/sessions/summaries', credential, {
              method: 'POST',
              body: sessionSummaryBatchBody(tenant, { ...selectedFilters, q: '' }, [exactFocus]),
              signal: AbortSignal.any([request.signal, AbortSignal.timeout(15_000)]),
            }),
            next_cursor: null,
          }
        : await apiRead<LogicalSessionListResponse>(
            sessionsPath(tenant, selectedFilters, cursor ?? undefined),
            credential,
            { attempts: 3, signal: request.signal },
          );
      if (!request.isCurrent() || sequence !== listSequence.current) return false;
      validateSessionPage(response);
      if (older) setOlderError(undefined);
      else setListError(undefined);
      const page = response.sessions;
      const resetActiveTail = background && loadedOlderList.current && selectedFilters.state === 'active';
      setSessions((current) => {
        const merged = mergeSessionPage({
          current,
          page,
          firstPageSize: firstPageSize.current,
          loadedOlder: loadedOlderList.current,
          older,
          background,
          state: selectedFilters.state,
        });
        firstPageSize.current = merged.firstPageSize;
        loadedOlderList.current = merged.loadedOlder;
        sessionsRef.current = merged.sessions;
        return merged.sessions;
      });
      hasSnapshot.current = true;
      setListScope(requestScope);
      if (!background || !loadedOlderList.current || resetActiveTail) {
        updateListCursor(response.next_cursor);
      }
      setGeneratedAt(response.generated_at);
      if (!older && !background) {
        const pendingFocus = focus && handledFocus.current !== focus.revision ? focus : undefined;
        const focused = pendingFocus
          ? page.find((session) => session.session_id === pendingFocus.sessionId && (!pendingFocus.keyId || session.key_id === pendingFocus.keyId))
          : undefined;
        const currentlyVisible = selectedRef.current && page.some((session) => session.session_id === selectedRef.current?.session_id && session.key_id === selectedRef.current?.key_id);
        const target = focused ?? (!pendingFocus && !currentlyVisible
          ? page.find((session) => !isUnlinkedSession(session.session_id, session.unlinked))
          : undefined);
        if (focused && pendingFocus) handledFocus.current = pendingFocus.revision;
        if (target) void selectSession(target);
      }
      return true;
    } catch (reason) {
      if (!request.isCurrent() || sequence !== listSequence.current) return false;
      const message = messageOf(reason, t('sessions.loadFailed'));
      if (older && cursor) setOlderError({ scope: requestScope, message, cursor });
      else setListError({ scope: requestScope, message, full: true });
      // A failed live refresh is not an empty result set. Keep the current
      // scoped page (including older pages) and report the refresh failure.
      // Keep an already rendered page while a same-scope manual retry fails.
      // Scope/filter transitions clear their own state before starting a read.
      return false;
    } finally {
      if (request.isCurrent() && sequence === listSequence.current) {
        listInFlight.current = false;
        setLoading(false);
        setRefreshing(false);
        if (!background && refreshDirty.current && !manualRefreshInFlight.current) scheduleRefresh();
      }
    }
  }

  async function loadSessionSummaries(identities: Array<{ key_id: string; session_id: string }>) {
    const sequence = ++listSequence.current;
    const request = listRequests.current.begin();
    const requestScope = scopeKey;
    listInFlight.current = true;
    setRefreshing(true);
    try {
      const response = await api<LogicalSessionSummaryBatchResponse>('/internal/v1/sessions/summaries', token.trim(), {
        method: 'POST',
        body: sessionSummaryBatchBody(tenant, filtersRef.current, identities),
        signal: AbortSignal.any([request.signal, AbortSignal.timeout(15_000)]),
      });
      if (!request.isCurrent() || sequence !== listSequence.current) return undefined;
      validateSessionPage(response);
      setListError(current => current?.full ? current : undefined);
      return response;
    } catch (reason) {
      if (!request.isCurrent() || sequence !== listSequence.current) return undefined;
      const message = messageOf(reason, t('sessions.loadFailed'));
      setListError(current => current?.full ? current : { scope: requestScope, message, full: false });
      return undefined;
    } finally {
      if (request.isCurrent() && sequence === listSequence.current) {
        listInFlight.current = false;
        setRefreshing(false);
      }
    }
  }

  async function selectSession(session: LogicalSessionSummary) {
    pendingListReturn.current = undefined; setReturnTailHeight(0);
    if (isUnlinkedSession(session.session_id, session.unlinked)) {
      onOpenUnlinkedRequests?.(session.session_id, session.key_id);
      return;
    }
    const request = detailRequests.current.begin();
    detailInFlight.current = true;
    selectedRef.current = session;
    const requestScope = scopeKey;
    loadedOlderDetail.current = false;
    setEarlierError(undefined);
    setSelected(session); setDetail(undefined); setDetailScope(''); setDetailLoading(true); setDetailError(undefined);
    try {
      const next = await apiRead<LogicalSessionDetail>(detailPath(tenant, session), token.trim(), {
        attempts: 3, signal: request.signal,
      });
      if (request.isCurrent()) {
        setDetail(next);
        setDetailScope(requestScope);
      }
    } catch (reason) {
      if (request.isCurrent()) {
        setDetailError({ scope: requestScope, message: messageOf(reason, t('sessions.detailFailed')) });
      }
    } finally {
      if (request.isCurrent()) { detailInFlight.current = false; setDetailLoading(false); if (detailRefreshDirty.current) scheduleRefresh(); }
    }
  }

  async function refreshSelected(session = selectedRef.current) {
    if (!session) return false;
    if (detailInFlight.current) { detailRefreshDirty.current = true; return false; }
    const request = detailRequests.current.begin();
    detailInFlight.current = true;
    const requestScope = scopeKey;
    try {
      const page = await apiRead<LogicalSessionDetail>(detailPath(tenant, session), token.trim(), {
        attempts: 3, signal: request.signal,
      });
      if (!request.isCurrent()) return false;
      if (!loadedOlderDetail.current) {
        const cursor = page.next_cursor;
        setEarlierError(failure => failure && cursor
          && failure.cursor.before_created_at === cursor.before_created_at
          && failure.cursor.before_request_id === cursor.before_request_id ? failure : undefined);
      }
      setDetail((latest) => {
        if (!latest) return page;
        if (latest.session_id !== page.session_id) return latest;
        if (!loadedOlderDetail.current) return page;
        const requests = new Map(latest.requests.map((request) => [request.request_id, request]));
        for (const request of page.requests) requests.set(request.request_id, request);
        const edges = new Map(latest.edges.map((edge) => [`${edge.from_request_id ?? ''}:${edge.to_request_id}:${edge.relation}`, edge]));
        for (const edge of page.edges) edges.set(`${edge.from_request_id ?? ''}:${edge.to_request_id}:${edge.relation}`, edge);
        return {
          ...page,
          requests: [...requests.values()].sort((left, right) => left.created_at - right.created_at || left.request_id.localeCompare(right.request_id)),
          edges: [...edges.values()],
          has_more: latest.has_more,
          next_cursor: latest.next_cursor,
          edges_truncated: page.edges_truncated || latest.edges_truncated,
        };
      });
      setDetailScope(requestScope);
      setDetailError(undefined);
      return true;
    } catch (reason) {
      if (request.isCurrent()) {
        setDetailError({ scope: requestScope, message: messageOf(reason, t('sessions.detailFailed')) });
      }
      return false;
    } finally {
      if (request.isCurrent()) { detailInFlight.current = false; setDetailLoading(false); if (detailRefreshDirty.current) scheduleRefresh(); }
    }
  }

  async function loadEarlier() {
    const current = detail;
    const cursor = current?.next_cursor;
    const session = selected;
    if (!current || !cursor || !session || detailInFlight.current) return;
    const request = detailRequests.current.begin();
    detailInFlight.current = true;
    const requestScope = scopeKey;
    setDetailLoading(true);
    try {
      const page = await apiRead<LogicalSessionDetail>(detailPath(tenant, session, cursor), token.trim(), {
        attempts: 3, signal: request.signal,
      });
      if (!request.isCurrent()) return;
      loadedOlderDetail.current = true;
      setEarlierError(undefined);
      setDetail((latest) => {
        if (!latest || latest.session_id !== page.session_id) return latest;
        const requestIds = new Set(page.requests.map((request) => request.request_id));
        const edgeKeys = new Set(page.edges.map((edge) => `${edge.from_request_id ?? ''}:${edge.to_request_id}:${edge.relation}`));
        return {
          ...page,
          requests: [...page.requests, ...latest.requests.filter((request) => !requestIds.has(request.request_id))],
          edges: [...page.edges, ...latest.edges.filter((edge) => !edgeKeys.has(`${edge.from_request_id ?? ''}:${edge.to_request_id}:${edge.relation}`))],
          edges_truncated: page.edges_truncated || latest.edges_truncated,
        };
      });
      setDetailScope(requestScope);
    } catch (reason) {
      if (request.isCurrent()) {
        setEarlierError({ scope: requestScope, cursor, message: messageOf(reason, t('sessions.detailFailed')) });
      }
    } finally {
      if (request.isCurrent()) { detailInFlight.current = false; setDetailLoading(false); if (detailRefreshDirty.current) scheduleRefresh(); }
    }
  }

  function scheduleRefresh(delayMs = 0) {
    // Do not launch a second full list read while its initial/manual page is
    // still loading. The dirty set is drained once that read has settled.
    if (!autoRefreshRef.current || manualRefreshInFlight.current || refreshTimer.current !== undefined || refreshInFlight.current || listInFlight.current) return;
    const generation = scopeGeneration.current;
    refreshTimer.current = window.setTimeout(() => {
      refreshTimer.current = undefined;
      if (generation !== scopeGeneration.current || !autoRefreshRef.current) return;
      refreshInFlight.current = true;
      refreshDirty.current = false;
      const batchEventIdentities = new Set(dirtyEventIdentities.current);
      dirtyEventIdentities.current.clear();
      const batchDetailEvents = new Set(dirtyDetailEvents.current);
      dirtyDetailEvents.current.clear();
      const selectedAtBatchStart = selectedRef.current;
      const selectedIdentity = selectedAtBatchStart ? sessionIdentityKey(selectedAtBatchStart) : undefined;
      const forceSelectedDetail = forceDetailRefresh.current;
      const forceFullList = !hasSnapshot.current || forceListRefresh.current;
      forceListRefresh.current = false;
      const restoreBatch = () => {
        refreshDirty.current = true;
        if (forceFullList) forceListRefresh.current = true;
        for (const identity of batchEventIdentities) dirtyEventIdentities.current.add(identity);
        for (const identity of batchDetailEvents) dirtyDetailEvents.current.add(identity);
      };
      let retryDelay = 0;
      const refresh = async () => {
        const plan = planSessionListRefresh({
          events: batchEventIdentities, current: sessionsRef.current, filters: filtersRef.current,
          firstPageSize: firstPageSize.current, firstPageLimit: sessionPageLimit, forceFullList,
        });
        const listLoaded = await readSessionListRefresh(plan, {
          list: () => loadSessions(false, filtersRef.current, hasSnapshot.current),
          summaries: loadSessionSummaries,
          applySummaries: response => {
            const merged = mergeIncrementalSessionSummaries({
              current: sessionsRef.current,
              updates: response.sessions,
              requested: plan.identities,
              firstPageSize: firstPageSize.current,
              firstPageLimit: sessionPageLimit,
              loadedOlder: loadedOlderList.current,
              serverHasMore: nextCursorRef.current !== null,
            });
            if (merged.requiresFullReload) return false;
            sessionsRef.current = merged.sessions;
            setSessions(merged.sessions);
            setGeneratedAt(response.generated_at);
            const latestSelection = selectedRef.current;
            if (latestSelection) {
              const selectedUpdate = response.sessions.find((session) => sessionIdentityKey(session) === sessionIdentityKey(latestSelection));
              if (selectedUpdate) {
                selectedRef.current = selectedUpdate;
                setSelected(selectedUpdate);
              }
            }
            if (!loadedOlderList.current && nextCursorRef.current && firstPageSize.current > 0) {
              const boundary = merged.sessions[firstPageSize.current - 1];
              if (boundary) {
                const cursor = {
                  before_last_activity_at: boundary.last_activity_at,
                  before_session_id: boundary.session_id,
                  before_key_id: boundary.key_id,
                };
                updateListCursor(cursor);
              }
            }
            return true;
          },
        });
        if (generation !== scopeGeneration.current || !autoRefreshRef.current) return;
        if (!listLoaded) { restoreBatch(); retryDelay = sessionRefreshDelayMs(refreshIntervalRef.current); return; }
        const latestSelection = selectedRef.current;
        if (selectedAtBatchStart && latestSelection && sessionIdentityKey(latestSelection) === selectedIdentity
          && (forceSelectedDetail || sessionEventsRequireDetailRefresh(batchDetailEvents, latestSelection, detailRef.current))) {
          if (detailInFlight.current) {
            for (const event of batchDetailEvents) dirtyDetailEvents.current.add(event);
            detailRefreshDirty.current = true;
            refreshDirty.current = true;
            return;
          }
          detailRefreshDirty.current = false;
          if (!await refreshSelected(selectedAtBatchStart)) {
            restoreBatch();
            retryDelay = sessionRefreshDelayMs(refreshIntervalRef.current);
          } else forceDetailRefresh.current = false;
        }
      };
      void refresh().finally(() => {
        if (generation !== scopeGeneration.current) return;
        refreshInFlight.current = false;
        if (!refreshCancelled.current && !detailInFlight.current
          && (refreshDirty.current || dirtyEventIdentities.current.size > 0)) scheduleRefresh(retryDelay);
      });
    }, delayMs);
  }

  useEffect(() => {
    if (!focus) return;
    listReturn.current = undefined;
    setReturnOrigin(focus.origin);
    setLookup(undefined);
    if (isUnlinkedSession(focus.sessionId)) {
      onOpenUnlinkedRequests?.(focus.sessionId, focus.keyId);
      return;
    }
    setDraft(focusedFilters);
    setFilters(focusedFilters);
  }, [focus?.revision, focusedFilters]);

  useEffect(() => {
    pendingListReturn.current = undefined; setReturnTailHeight(0);
    scopeGeneration.current += 1;
    // A filter/scope transition starts an authoritative first-page read. Drop
    // events queued for the previous scope before issuing that snapshot;
    // otherwise the next unrelated revision drains both batches and can make
    // an old same-session event look as if it belonged to the new event.
    // Events arriving after this synchronous boundary receive a new revision
    // and are processed against the in-flight snapshot normally.
    eventKeyIds.current.clear();
    eventOverflowed.current = false;
    if (refreshTimer.current !== undefined) window.clearTimeout(refreshTimer.current);
    refreshTimer.current = undefined;
    refreshDirty.current = false;
    refreshInFlight.current = false;
    refreshCancelled.current = false;
    dirtyEventIdentities.current.clear();
    dirtyDetailEvents.current.clear();
    detailRefreshDirty.current = false;
    forceDetailRefresh.current = false;
    forceListRefresh.current = false;
    listSequence.current += 1;
    listRequests.current.invalidate();
    listInFlight.current = false;
    detailRequests.current.invalidate();
    detailInFlight.current = false;
    firstPageSize.current = 0;
    loadedOlderList.current = false;
    loadedOlderDetail.current = false;
    handledFocus.current = 0;
    setSessions([]); setListScope(''); setDetail(undefined); setDetailScope(''); setSelected(undefined); setNextCursor(null); setGeneratedAt(0);
    hasSnapshot.current = false;
    focusDetail.current = false;
    setOlderError(undefined); setEarlierError(undefined);
    setLoading(false); setDetailLoading(false); setRefreshing(false); setListError(undefined); setDetailError(undefined);
    setNamingBatch(undefined);
    if (!token.trim()) {
      setDraft(emptySessionFilters);
      setFilters(emptySessionFilters);
    }
    void loadSessions(false, filters);
    return () => {
      scopeGeneration.current += 1;
      if (refreshTimer.current !== undefined) window.clearTimeout(refreshTimer.current);
      refreshTimer.current = undefined;
      refreshDirty.current = false;
      refreshInFlight.current = false;
      refreshCancelled.current = false;
      dirtyEventIdentities.current.clear();
      dirtyDetailEvents.current.clear();
      detailRefreshDirty.current = false;
      forceDetailRefresh.current = false;
      forceListRefresh.current = false;
      listSequence.current += 1;
      listRequests.current.invalidate();
      listInFlight.current = false;
      detailRequests.current.invalidate();
    };
  }, [token, tenant, filters]);

  function queuePendingSessionEvents() {
    const overflowed = eventOverflowed.current;
    eventOverflowed.current = false;
    const eventIdentities = drainSessionEventIdentities(eventKeyIds.current);
    for (const identity of eventIdentities) dirtyEventIdentities.current.add(identity);
    const selectedAtEvent = selectedRef.current;
    if (selectedAtEvent && sessionEventTargetsSelection(eventIdentities, selectedAtEvent)) {
      for (const identity of eventIdentities) dirtyDetailEvents.current.add(identity);
    }
    if (overflowed && selectedAtEvent) forceDetailRefresh.current = true;
    if (overflowed) forceListRefresh.current = true;
    return eventIdentities.size;
  }

  const seenRevision = useRef(revision);
  useEffect(() => {
    if (revision === seenRevision.current) return;
    seenRevision.current = revision;
    if (!token.trim() || !autoRefreshRef.current) return;
    refreshCancelled.current = false;
    queuePendingSessionEvents();
    if (refreshIntervalRef.current > 0) {
      forceListRefresh.current = true;
      forceDetailRefresh.current = Boolean(selectedRef.current);
    }
    refreshDirty.current = true;
    scheduleRefresh();
  }, [revision, eventKeyIds]);

  function toggleAutoRefresh(enabled: boolean) {
    autoRefreshRef.current = enabled && !backgroundPaused;
    setManualPaused(!enabled);
    if (enabled && !backgroundPaused) {
      refreshCancelled.current = false;
      queuePendingSessionEvents();
      forceListRefresh.current = true;
      forceDetailRefresh.current = Boolean(selectedRef.current);
      refreshDirty.current = true;
      scheduleRefresh();
    }
    else {
      if (refreshTimer.current !== undefined) window.clearTimeout(refreshTimer.current);
      refreshTimer.current = undefined;
      refreshDirty.current = false;
      dirtyEventIdentities.current.clear();
      dirtyDetailEvents.current.clear();
      forceListRefresh.current = false;
      if (!refreshInFlight.current) setRefreshing(false);
    }
  }

  useEffect(() => {
    const resumedFromBackground = backgroundPausedRef.current && !backgroundPaused;
    backgroundPausedRef.current = backgroundPaused;
    autoRefreshRef.current = !manualPaused && !backgroundPaused;
    if (refreshTimer.current !== undefined) window.clearTimeout(refreshTimer.current);
    refreshTimer.current = undefined;
    if (!autoRefreshRef.current) {
      if (!refreshInFlight.current) setRefreshing(false);
      return;
    }
    refreshCancelled.current = false;
    if (resumedFromBackground) {
      queuePendingSessionEvents();
      forceListRefresh.current = true;
      forceDetailRefresh.current = Boolean(selectedRef.current);
      refreshDirty.current = true;
    }
    if (dirtyEventIdentities.current.size || dirtyDetailEvents.current.size || refreshDirty.current) scheduleRefresh();
  }, [refreshInterval, backgroundPaused]);

  function cancelListLoad() {
    if (!listInFlight.current) return;
    listSequence.current += 1;
    listRequests.current.invalidate();
    listInFlight.current = false;
    // Cancellation only stops the currently owned request. Events that arrived
    // in this scope still describe server state we have not observed, so keep
    // their batch for the next manual refresh or stream invalidation. Clear
    // only the scheduling latch so refresh().finally cannot immediately
    // replace a user-cancelled request with another one.
    refreshDirty.current = false;
    refreshCancelled.current = true;
    setLoading(false);
    setRefreshing(false);
  }

  async function refreshNow() {
    const generation = scopeGeneration.current;
    const selectedAtStart = selectedRef.current;
    const selectedIdentity = selectedAtStart ? sessionIdentityKey(selectedAtStart) : undefined;
    // Snapshot only work that was already dirty when the user pressed
    // Refresh. A new stream event arriving while this work is in flight
    // stays dirty and is handled by the selected refresh cadence afterwards.
    const observedListEvents = new Set(dirtyEventIdentities.current);
    const observedDetailEvents = new Set(dirtyDetailEvents.current);
    const observedForceList = forceListRefresh.current;
    forceListRefresh.current = false;
    manualRefreshInFlight.current = true;
    refreshCancelled.current = false;
    let listLoaded = false;
    try {
      listLoaded = await loadSessions(false, filtersRef.current, listScope === scopeKey && sessions.length > 0);
      if (!listLoaded || generation !== scopeGeneration.current) return;
      for (const identity of observedListEvents) dirtyEventIdentities.current.delete(identity);

      const latestSelection = selectedRef.current;
      if (!selectedAtStart || !latestSelection || sessionIdentityKey(latestSelection) !== selectedIdentity) return;
      if (!await refreshSelected(selectedAtStart) || generation !== scopeGeneration.current) return;
      const settledSelection = selectedRef.current;
      if (!settledSelection || sessionIdentityKey(settledSelection) !== selectedIdentity) return;
      for (const identity of observedDetailEvents) dirtyDetailEvents.current.delete(identity);
      if (!dirtyEventIdentities.current.size && !dirtyDetailEvents.current.size) refreshDirty.current = false;
    } finally {
      if (!listLoaded && observedForceList) forceListRefresh.current = true;
      manualRefreshInFlight.current = false;
      if (!refreshCancelled.current && generation === scopeGeneration.current
        && (refreshDirty.current || dirtyEventIdentities.current.size > 0 || dirtyDetailEvents.current.size > 0)) {
        refreshDirty.current = true;
        scheduleRefresh();
      }
    }
  }

  const namingBatchRequest = useRef<AbortController | undefined>(undefined);
  useEffect(() => () => {
    namingBatchRequest.current?.abort();
    namingBatchRequest.current = undefined;
  }, [scopeKey]);
  async function nameUnnamedSessions() {
    if (namingBatchRequest.current) return;
    const controller = new AbortController();
    namingBatchRequest.current = controller;
    const batchScope = scopeKey;
    const generation = scopeGeneration.current;
    const batchFilters = emptySessionFilters;
    setNamingBatch({ scope: batchScope, submitted: 0, failed: false, done: false });
    let submitted = 0;
    let failed = false;
    let cursor: LogicalSessionCursor | undefined;
    try {
      do {
        const page = await api<LogicalSessionListResponse>(sessionsPath(tenant, batchFilters, cursor), token.trim(), { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(30_000)]) });
        if (controller.signal.aborted || generation !== scopeGeneration.current) return;
        validateSessionPage(page);
        const candidates = page.sessions
          .filter((session) => !session.unlinked && !session.session_name?.trim() && sessionIdentityUuid.test(session.session_id))
          .map((session): SessionIdentity => ({ key_id: session.key_id, session_id: session.session_id }));
        for (let start = 0; start < candidates.length; start += titleEnqueueChunk) {
          if (controller.signal.aborted || generation !== scopeGeneration.current) return;
          const receipt = await enqueueSessionTitles(tenant, token, candidates.slice(start, start + titleEnqueueChunk), controller.signal);
          if (controller.signal.aborted || generation !== scopeGeneration.current) return;
          submitted += receipt.results.filter((result) => result.status !== 'named').length;
          setNamingBatch({ scope: batchScope, submitted, failed: false, done: false });
        }
        cursor = page.next_cursor ?? undefined;
        if (generation !== scopeGeneration.current) return;
      } while (cursor);
    } catch {
      failed = true;
    } finally {
      if (namingBatchRequest.current === controller) namingBatchRequest.current = undefined;
    }
    if (controller.signal.aborted || generation !== scopeGeneration.current) return;
    setNamingBatch({ scope: batchScope, submitted, failed, done: !failed });
  }

  const hasScope = Boolean(token.trim());
  const status = !hasScope ? 'idle' : refreshing ? 'refreshing' : streamState;
  const visibleSessions = listScope === scopeKey ? sessions : [];
  const visibleDetail = detailScope === scopeKey ? detail : undefined;
  const visibleListError = listError?.scope === scopeKey ? listError.message : '';
  const visibleDetailError = detailError?.scope === scopeKey ? detailError.message : '';
  const listUnavailable = visibleListError && listScope !== scopeKey && !loading;
  const visibleNamingBatch = namingBatch?.scope === scopeKey ? namingBatch : undefined;
  const openSessionIdentity = (target: SessionIdentity) => {
    const next: SessionFilters = { q: target.session_id, keyId: target.key_id, model: '', state: '' };
    setDraft(next);
    setFilters(next);
  };
  const clearDetail = () => {
    detailRequests.current.invalidate();
    detailInFlight.current = false;
    setDetailLoading(false);
    setDetailError(undefined);
    setEarlierError(undefined);
    setDetail(undefined);
    setDetailScope('');
    setSelected(undefined);
    selectedRef.current = undefined;
  };
  const returnFromDetail = () => {
    if (returnOrigin && onReturnOrigin) {
      onReturnOrigin(returnOrigin);
      return;
    }
    pendingListReturn.current = listReturn.current;
    clearDetail();
  };
  const selectedParent = useSessionParentLabel(tenant, token,
    selected && visibleDetail && !visibleDetail.unlinked ? selected.key_id : undefined,
    selected && visibleDetail && !visibleDetail.unlinked && sessionIdentityUuid.test(visibleDetail.session_id) ? visibleDetail.session_id : null,
    (session) => session.session_name?.trim() || unnamedSessionName(t, locale, session.last_activity_at, credentialDisplayName(session.key_alias, t), true));
  return <>
    {visibleListError && <Notice action={<Button appearance="secondary" disabled={loading || refreshing} onClick={() => void loadSessions(false, filters, listScope === scopeKey)}>{t('sessions.retryLoad')}</Button>}>{listScope === scopeKey && listError?.full && `${t('sessions.staleList')} `}{visibleListError}</Notice>}
    <RequestRefreshControl
      intervalMs={refreshInterval}
      onIntervalChange={refreshCadence?.onIntervalChange ?? setLocalRefreshInterval}
      paused={manualPaused || backgroundPaused}
      pausedHint={manualPaused ? t('sessions.paused') : undefined}
    />
    <div className="session-refresh-controls">
      <Checkbox checked={!manualPaused} onChange={(_, data) => toggleAutoRefresh(data.checked === true)} label={t('sessions.autoRefresh')} />
      <span className={`session-live-state ${status}`} role="status">{autoRefresh ? t(`sessions.live.${status}`) : t('sessions.paused')}</span>
      <Button appearance="secondary" disabled={loading || refreshing || detailLoading} onClick={() => { void refreshNow(); }}>{t('sessions.refreshNow')}</Button>
      {(loading || refreshing) && <Button appearance="secondary" onClick={cancelListLoad}>{t('common.cancel')}</Button>}
      <Button appearance="secondary" disabled={!hasScope || (visibleNamingBatch !== undefined && !visibleNamingBatch.done && !visibleNamingBatch.failed)}
        onClick={() => { void nameUnnamedSessions(); }}>{t('sessions.name.batch')}</Button>
    </div>
    {visibleNamingBatch && <p className="muted" role="status">{visibleNamingBatch.failed
      ? t('sessions.name.batchFailed')
      : visibleNamingBatch.done && visibleNamingBatch.submitted === 0
        ? t('sessions.name.batchEmpty')
        : visibleNamingBatch.done
          ? t('sessions.name.batchDone', { count: visibleNamingBatch.submitted })
          : t('sessions.name.batchProgress', { done: visibleNamingBatch.submitted })}</p>}
    <form className="session-controls" onSubmit={(event) => { event.preventDefault(); setLookup(undefined); setFilters({ ...draft }); }}>
      <label>{t('sessions.search')}<input value={draft.q} onChange={(event) => setDraft({ ...draft, q: event.target.value })} placeholder={t('sessions.searchPlaceholder')} /></label>
      <SessionCredentialFilter value={draft.keyId} sessions={visibleSessions} token={token} tenant={tenant} onChange={(keyId) => setDraft({ ...draft, keyId })} />
      <label>{t('request.model')}<input value={draft.model} onChange={(event) => setDraft({ ...draft, model: event.target.value })} /></label>
      <label>{t('sessions.state')}<select value={draft.state} onChange={(event) => setDraft({ ...draft, state: event.target.value as SessionFilters['state'] })}><option value="">{t('common.all')}</option><option value="active">{t('sessions.filter.active')}</option><option value="has_errors">{t('sessions.filter.hasErrors')}</option></select></label>
      <div className="filter-actions"><button type="submit" disabled={loading}>{t('traffic.applyFilters')}</button><button type="button" className="secondary" disabled={loading || !Object.values(filters).some(Boolean)} onClick={() => { setDraft(emptySessionFilters); setFilters(emptySessionFilters); }}>{t('traffic.clearFilters')}</button></div>
    </form>
    {sessionIdentityUuid.test(draft.q.trim()) && (sessionIdentityUuid.test(draft.keyId)
      ? <Button appearance="secondary" disabled={!hasScope} onClick={() => setLookup(previous => ({
          scope: scopeKey, threadId: draft.q.trim(), keyId: draft.keyId, revision: (previous?.revision ?? 0) + 1,
        }))}>{t('sessions.threadLookup')}</Button>
      : <p className="muted">{t('sessions.threadKey')}</p>)}
    {lookup && lookupReader && lookup.keyId === draft.keyId && lookup.threadId === draft.q.trim() &&
      <section className="session-detail" aria-label={t('sessions.thread')}>
        <Button appearance="secondary" onClick={() => setLookup(undefined)}>{t('common.close')}</Button>
        <SessionThreadHistory key={lookup.revision} reader={lookupReader} threadId={lookup.threadId} />
      </section>}
    {!listUnavailable && <>
    <p className="muted session-result-count">{loading && !visibleSessions.length ? t('common.loading') : t('sessions.serverFiltered', { count: visibleSessions.length })}{listScope === scopeKey && generatedAt > 0 && <> · {t('sessions.generatedAt', { time: new Date(generatedAt).toLocaleString(locale) })}</>}</p>
    <div className="session-workspace session-table-workspace">
      <div>
        <SessionList values={visibleSessions} loading={loading} showCredential selected={selected} layout="table" onSelect={(session) => {
          focusDetail.current = !isUnlinkedSession(session.session_id, session.unlinked);
          if (document.activeElement instanceof HTMLElement) listReturn.current = { element: document.activeElement, scrollY: window.scrollY };
          setReturnOrigin(undefined);
          void selectSession(session);
        }} />
        {olderError?.scope === scopeKey
          ? <Notice action={<Button appearance="secondary" disabled={loading || refreshing} onClick={() => void loadSessions(true, filters)}>{t('sessions.retryOlder')}</Button>}>{olderError.message}</Notice>
          : listScope === scopeKey && nextCursor && <div className="load-more"><Button appearance="secondary" disabled={loading || refreshing} onClick={() => void loadSessions(true, filters)}>{loading ? t('common.loading') : t('sessions.loadOlder')}</Button></div>}
      </div>
      <div className="session-detail-region" ref={detailRegion} tabIndex={-1}>
        {visibleDetailError && selected && <Notice action={<Button appearance="secondary" disabled={detailLoading} onClick={() => visibleDetail ? void refreshSelected(selected) : void selectSession(selected)}>{t('sessions.retryDetail')}</Button>}>{visibleDetailError}</Notice>}
        {!visibleDetail && detailLoading && <div className="session-detail-skeleton" role="status" aria-label={t('common.loading')}><i /><i /><i /><i /></div>}
        {!visibleDetail && !detailLoading && !visibleDetailError && visibleSessions.length > 0 && <div className="empty">{t('sessions.selectHint')}</div>}
        {visibleDetail && <SessionDetailSurface detail={visibleDetail} summary={selected} showDiagnosticIds loading={detailLoading} onLoadOlder={() => void loadEarlier()} loadReplayArchive={loadReplayArchive} loadArchiveRange={loadArchiveRange} contextLoader={contextLoader} semanticLoader={semanticLoader}
          threadReader={threadReader}
          initialThread={returnOrigin?.thread}
          initialRequestId={focus?.sessionId === visibleDetail.session_id && focus.keyId && focus.keyId === selected?.key_id ? returnOrigin?.requestId : undefined}
          earlierFailure={earlierError?.scope === scopeKey ? <Notice action={<Button appearance="secondary" disabled={detailLoading} onClick={() => void loadEarlier()}>{t('sessions.retryEarlier')}</Button>}>{earlierError.message}</Notice> : undefined}
          backNav={<p className="session-origin-nav"><Button appearance="transparent" className="table-link" onClick={returnFromDetail}><span aria-hidden="true">←</span> {t(returnOrigin ? 'sessions.backToRequest' : 'sessions.backToList')}</Button></p>}
          parentNav={selectedParent ? <p className="session-parent-nav"><Button appearance="transparent" className="table-link"
            onClick={() => openSessionIdentity(selectedParent.identity)}>{t('sessions.rel.backToParent', { name: selectedParent.label })}</Button></p> : undefined}
          taskRelations={selected && !visibleDetail.unlinked && sessionIdentityUuid.test(visibleDetail.session_id)
            ? <SessionRelationships key={`relationships:${scopeKey}\0${selected.key_id}\0${visibleDetail.session_id}`} token={token} tenant={tenant}
                identity={{ key_id: selected.key_id, session_id: visibleDetail.session_id }}
                onOpenSession={openSessionIdentity} />
            : undefined}
          titleAction={selected && !visibleDetail.unlinked ? <SessionTitleAction key={`title:${scopeKey}\0${selected.key_id}\0${visibleDetail.session_id}`}
            token={token} tenant={tenant} keyId={selected.key_id} sessionId={visibleDetail.session_id}
            onTitle={(title) => {
              const target = selected;
              setSelected((current) => current?.key_id === target.key_id && current.session_id === target.session_id ? { ...current, session_name: title } : current);
              setSessions((current) => current.map((session) => session.key_id === target.key_id && session.session_id === target.session_id ? { ...session, session_name: title } : session));
            }} /> : undefined}
          onSelect={(request) => { void onSelectRequest(request); }} onClose={returnFromDetail} />}
      </div>
    </div>
    {returnTailHeight > 0 && <div aria-hidden="true" style={{ height: returnTailHeight }} />}
    </>}
  </>;
}
