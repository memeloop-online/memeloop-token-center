import { selfThreadReader, sessionUuid, type ThreadOrigin } from '../sessionThread.js';
import { SessionThreadHistory } from '../SessionThreadHistory.js';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { createSessionContextLoader } from '../sessionContextReader.js';
import { api } from '../api';
import { readArchiveRange, type ArchiveRangeLoader } from '../archiveRange';
import { Button, Field, Input, Notice } from '../design-system';
import { formatNumber } from '../format';
import { useI18n } from '../i18n';
import { RequestRefreshControl } from '../operator/traffic/RequestRefreshControl';
import { defaultSessionRefreshInterval } from '../operator/sessionRefresh';
import { SessionDetailSurface, SessionList } from '../SessionViews';
import { portalSessionMarkers } from '../sessionTitles';
import type { KeyView, LogicalSessionCursor, LogicalSessionDetail, LogicalSessionListResponse, LogicalSessionSummary, RequestDetail, RequestView } from '../types';
import { selfErrorMessage } from './errors';
import { sessionDetailPath, sessionsPath } from './requestPaths';
import { useSelfRequestRefresh } from './useSelfRequestRefresh';
import './requestFilters.css';
import '../styles/request-surfaces.css';

export function SessionsPage({ credential, credentialView, focusSessionId, focusRequestId, initialThread, onOpenRequest }: {
  credential: string;
  credentialView: KeyView;
  focusSessionId?: string;
  focusRequestId?: string;
  initialThread?: ThreadOrigin;
  onOpenRequest: (request: RequestView) => void;
}) {
  const { locale, t } = useI18n();
  const [draft, setDraft] = useState(focusSessionId ?? '');
  const [query, setQuery] = useState(focusSessionId ?? '');
  const [threadId, setThreadId] = useState<string>();
  const [threadRevision, setThreadRevision] = useState(0);
  const [sessions, setSessions] = useState<LogicalSessionSummary[]>([]);
  const markers = useMemo(() => portalSessionMarkers(sessions), [sessions]);
  const listRegion = useRef<HTMLDivElement>(null);
  const detailRegion = useRef<HTMLDivElement>(null);
  const focusDetail = useRef(false);
  const [nextCursor, setNextCursor] = useState<LogicalSessionCursor | null>(null);
  const [generatedAt, setGeneratedAt] = useState<number>();
  const hasSnapshot = generatedAt !== undefined;
  const [selected, setSelected] = useState<LogicalSessionSummary>();
  const [detail, setDetail] = useState<LogicalSessionDetail>();
  const contextLoader = useMemo(() => detail ? createSessionContextLoader(detail.session_id, credential, (requestId, content) =>
    `/self/v1/sessions/${encodeURIComponent(detail.session_id)}/requests/${encodeURIComponent(requestId)}/context${content ? '/content' : ''}`,
  ) : undefined, [detail?.session_id, credential]);
  const threadReader = useMemo(() => selfThreadReader(credential, credentialView.key_id, credentialView.tenant_external_id),
    [credential, credentialView.key_id, credentialView.tenant_external_id, credentialView.credential_generation]);
  const semanticLoader = useMemo(() => detail && threadReader.semantic(detail.session_id), [detail?.session_id, threadReader]);
  const [listLoading, setListLoading] = useState(true);
  const [detailLoading, setDetailLoading] = useState(false);
  const loading = listLoading || detailLoading;
  const [refreshing, setRefreshing] = useState(false);
  const listSequence = useRef(0);
  const detailSequence = useRef(0);
  const [listError, setListError] = useState('');
  const [detailError, setDetailError] = useState<{ operation: 'select' | 'earlier'; message: string }>();
  const listController = useRef<AbortController | undefined>(undefined);
  const detailController = useRef<AbortController | undefined>(undefined);
  const listInFlight = useRef(false);
  const historyLoaded = useRef(false);
  const loadReplayArchive = useCallback((request: RequestView, signal: AbortSignal) => api<RequestDetail>(
    `/self/v1/requests/${encodeURIComponent(request.request_id)}`, credential, { signal },
  ), [credential]);
  const loadArchiveRange = useCallback<ArchiveRangeLoader>((requestId, side, offset, length, etag, signal) => readArchiveRange(
    `/self/v1/requests/${encodeURIComponent(requestId)}/archive/${side}`, credential, offset, length, etag, AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
  ), [credential]);

  async function fetchSessions(before?: LogicalSessionCursor, mode: 'replace' | 'append' | 'refresh' = 'replace') {
    const sequence = ++listSequence.current;
    listController.current?.abort();
    const controller = new AbortController();
    listController.current = controller;
    listInFlight.current = true;
    if (mode === 'refresh') setRefreshing(true);
    else setListLoading(true);
    try {
      const response = await api<LogicalSessionListResponse>(sessionsPath(before, query), credential, { signal: controller.signal });
      if (sequence !== listSequence.current || controller.signal.aborted) return;
      setListError('');
      if (mode === 'refresh') {
        if (historyLoaded.current) {
          const fresh = new Map(response.sessions.map((session) => [session.session_id, session]));
          setSessions((current) => current.map((session) => fresh.get(session.session_id) ?? session));
          setSelected((current) => current ? fresh.get(current.session_id) ?? current : current);
        } else {
          setSessions(response.sessions);
          setNextCursor(response.next_cursor);
          setSelected((current) => current ? response.sessions.find((session) => session.session_id === current.session_id) ?? current : current);
        }
        setGeneratedAt(response.generated_at);
        return;
      }
      setSessions((current) => {
        if (!before) return response.sessions;
        const known = new Set(current.map((session) => session.session_id));
        return [...current, ...response.sessions.filter((session) => !known.has(session.session_id))];
      });
      setNextCursor(response.next_cursor);
      setGeneratedAt(response.generated_at);
      if (mode === 'append') historyLoaded.current = true;
      else historyLoaded.current = false;
      if (!before && query) {
        // q also matches titles and aliases. Only an exact ID may open a request's session.
        const focused = response.sessions.find((session) => session.session_id.toLowerCase() === query.toLowerCase());
        if (focused) {
          focusDetail.current = true;
          void selectSession(focused);
        }
        else if (query === focusSessionId) setListError(t('self.resourceMissing'));
      } else if (!before && response.sessions[0]) {
        void selectSession(response.sessions[0]);
      }
    } catch (reason) {
      if (sequence === listSequence.current && !controller.signal.aborted) setListError(selfErrorMessage(reason, t, t('common.requestFailed')));
    } finally {
      if (listController.current === controller) listInFlight.current = false;
      if (sequence === listSequence.current) {
        setListLoading(false);
        setRefreshing(false);
      }
    }
  }

  function closeSession() {
    focusDetail.current = false;
    setThreadId(undefined);
    detailSequence.current += 1;
    detailController.current?.abort();
    setDetailError(undefined);
    setDetailLoading(false);
    setDetail(undefined);
    setSelected(undefined);
  }

  function returnToList() {
    const row = listRegion.current?.querySelector<HTMLElement>('.session-open[aria-pressed="true"]');
    closeSession();
    row?.focus();
  }

  useEffect(() => {
    if (!focusDetail.current || (!threadId && (!selected || detailLoading || (!detail && !detailError)))) return;
    focusDetail.current = false;
    detailRegion.current?.focus({ preventScroll: true });
    detailRegion.current?.scrollIntoView({ block: 'start' });
  }, [selected, detailLoading, detail, detailError, threadId, threadRevision]);

  async function selectSession(session: LogicalSessionSummary) {
    setThreadId(undefined);
    const sequence = ++detailSequence.current;
    detailController.current?.abort();
    const controller = new AbortController();
    detailController.current = controller;
    setSelected(session);
    setDetailError(undefined);
    setDetail((current) => current?.session_id === session.session_id ? current : undefined);
    setDetailLoading(true);
    try {
      const response = await api<LogicalSessionDetail>(sessionDetailPath(session.session_id), credential, { signal: controller.signal });
      if (sequence === detailSequence.current && !controller.signal.aborted) setDetail(response);
    } catch (reason) {
      if (sequence === detailSequence.current && !controller.signal.aborted) {
        setDetailError({ operation: 'select', message: selfErrorMessage(reason, t, t('common.requestFailed')) });
      }
    } finally {
      if (sequence === detailSequence.current) setDetailLoading(false);
    }
  }

  async function fetchEarlierDetail() {
    if (!selected || !detail?.next_cursor) return;
    const sequence = ++detailSequence.current;
    detailController.current?.abort();
    const controller = new AbortController();
    detailController.current = controller;
    setDetailError(undefined);
    setDetailLoading(true);
    try {
      const page = await api<LogicalSessionDetail>(sessionDetailPath(selected.session_id, detail.next_cursor), credential, { signal: controller.signal });
      if (sequence !== detailSequence.current || controller.signal.aborted) return;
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
    } catch (reason) {
      if (sequence === detailSequence.current && !controller.signal.aborted) {
        setDetailError({ operation: 'earlier', message: selfErrorMessage(reason, t, t('common.requestFailed')) });
      }
    } finally {
      if (sequence === detailSequence.current) setDetailLoading(false);
    }
  }

  useEffect(() => {
    listSequence.current += 1;
    listController.current?.abort();
    closeSession();
    setListError('');
    setSessions([]);
    setNextCursor(null);
    setGeneratedAt(undefined);
    setRefreshing(false);
    historyLoaded.current = false;
    listInFlight.current = false;
    void fetchSessions();
    return () => {
      listSequence.current += 1;
      detailSequence.current += 1;
      listController.current?.abort();
      detailController.current?.abort();
    };
  }, [credential, query]);

  const { intervalMs, paused, setIntervalMs } = useSelfRequestRefresh(() => {
    if (listInFlight.current || document.hidden) return;
    void fetchSessions(undefined, 'refresh');
  }, hasSnapshot, defaultSessionRefreshInterval);

  return <div className="self-page self-sessions-page" data-self-page="sessions">
    <article className="panel request-page-surface self-sessions">
      <div className="panel-title self-session-header">
        <div><h2>{t('sessions.selfTitle')}</h2>{hasSnapshot && <span>{t('sessions.loaded', { count: formatNumber(sessions.length, locale) })}{generatedAt > 0 && ` · ${t('sessions.generatedAt', { time: new Date(generatedAt).toLocaleString(locale) })}`}</span>}</div>
        <div className="self-request-refresh">
          <RequestRefreshControl intervalMs={intervalMs} onIntervalChange={setIntervalMs} paused={paused} supportsLive={false} refreshing={refreshing} />
          <Button appearance="secondary" type="button" disabled={loading || refreshing} onClick={() => void fetchSessions(undefined, hasSnapshot ? 'refresh' : 'replace')}>{t('sessions.refreshNow')}</Button>
        </div>
      </div>
      <form className="session-refresh-controls" onSubmit={event => {
        event.preventDefault();
        setThreadId(undefined);
        setQuery(draft.trim());
      }}>
        <Field label={t('sessions.findSession')}>
          <Input value={draft} placeholder={t('sessions.clientThread')} maxLength={128} onChange={(_, data) => setDraft(data.value)} />
        </Field>
        <Button type="submit" appearance="primary">{t('sessions.search')}</Button>
        {sessionUuid.test(draft.trim()) && <Button type="button" disabled={listLoading} onClick={() => {
          closeSession();
          focusDetail.current = true;
          setThreadId(draft.trim());
          setThreadRevision(n => n + 1);
        }}>{t('sessions.threadLookup')}</Button>}
        <Button type="button" disabled={!query && !draft && !threadId} onClick={() => { setThreadId(undefined); setDraft(''); setQuery(''); }}>{t('traffic.clearFilters')}</Button>
      </form>
      <div className="session-workspace session-table-workspace">
        <div ref={listRegion}>
          {listError && <Notice>{listError}</Notice>}
          {(hasSnapshot || listLoading) && <SessionList values={sessions} markers={markers} loading={listLoading} showCredential={false} selected={selected} layout="table" onSelect={(session) => {
            focusDetail.current = true;
            void selectSession(session);
          }} />}
          {nextCursor && <div className="load-more"><button type="button" className="secondary" disabled={loading} onClick={() => void fetchSessions(nextCursor, 'append')}>{loading ? t('common.loading') : t('sessions.loadOlder')}</button></div>}
        </div>
        <div className="session-detail-region" ref={detailRegion} tabIndex={-1}>
          {threadId && <section className="session-detail" aria-label={t('sessions.thread')}>
            <Button appearance="secondary" onClick={returnToList}>{t('common.close')}</Button>
            <SessionThreadHistory key={`${threadReader.keyId}:${threadId}:${threadRevision}`} reader={threadReader} threadId={threadId} />
          </section>}
          {detailError && selected && <Notice action={<>
            {detailError.operation === 'earlier'
              ? <Button appearance="secondary" onClick={() => void fetchEarlierDetail()}>{t('sessions.retryEarlier')}</Button>
              : <Button appearance="secondary" onClick={() => void selectSession(selected)}>{t('sessions.retryDetail')}</Button>}
            {!detail && <Button appearance="secondary" onClick={returnToList}>{t('common.close')}</Button>}
          </>}>{detailError.message}</Notice>}
          {detail && <SessionDetailSurface detail={detail} threadReader={threadReader} initialThread={initialThread}
            showDiagnosticIds={!detail.unlinked} initialRequestId={query === focusSessionId && detail.session_id === focusSessionId ? focusRequestId : undefined} marker={markers.get(detail.session_id)} summary={selected} currency={credentialView.currency} loading={detailLoading} onLoadOlder={() => void fetchEarlierDetail()} loadReplayArchive={loadReplayArchive} loadArchiveRange={loadArchiveRange} contextLoader={contextLoader} semanticLoader={semanticLoader} onSelect={(request) => { closeSession(); onOpenRequest(request); }} onClose={returnToList} />}
        </div>
      </div>
    </article>
  </div>;
}
