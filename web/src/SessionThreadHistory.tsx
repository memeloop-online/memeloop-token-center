import { useEffect, useState, type ReactNode } from 'react';
import { ApiError } from './api.js';
import { Button } from './design-system';
import { formatNumber } from './format.js';
import { useI18n } from './i18n.js';
import { SemanticSessionPanel } from './SemanticSessionPanel.js';
import { threadTokens, type ThreadPage, type ThreadReader, type ThreadUsage } from './sessionThread.js';

function lostAccess(reason: unknown) {
  return reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
}

/** The owner remounts on identity change. Only the selected request reads any message content. */
export function SessionThreadHistory({ reader, threadId, origin, anchorTime, children }: {
  reader: ThreadReader;
  threadId: string;
  origin?: { sessionId: string; requestId: string };
  anchorTime?: number;
  children?: ReactNode;
}) {
  const { locale, t } = useI18n();
  const number = (value: number) => formatNumber(value, locale);
  const [open, setOpen] = useState(!children);
  const [revision, setRevision] = useState(0);
  const [usage, setUsage] = useState<ThreadUsage | null>();
  const [denied, setDenied] = useState(false);

  useEffect(() => {
    if (denied) return;
    const controller = new AbortController();
    setUsage(undefined);
    void reader.usage(threadId, controller.signal).then(value => {
      if (!controller.signal.aborted) setUsage(value ?? null);
    }).catch(reason => {
      if (controller.signal.aborted) return;
      setUsage(null);
      if (lostAccess(reason)) setDenied(true);
    });
    return () => controller.abort();
  }, [reader, threadId, revision, denied]);

  const refresh = () => {
    setUsage(undefined);
    setDenied(false);
    setRevision(n => n + 1);
  };
  if (denied) return <div role="alert">
    {t('sessions.threadDenied')}
    <Button appearance="secondary" onClick={refresh}>{t('common.retry')}</Button>
  </div>;

  const total = usage && threadTokens(usage);
  return <>
    <div className="session-usage">
      <div>{t('sessions.thread')} · <code className="break-anywhere">{threadId}</code></div>
      {usage && total != null ? <>
        <strong>{t('sessions.threadTotal', { total: number(total) })}</strong>
        <div>{t('sessions.threadUsage', { input: number(usage.input_tokens), output: number(usage.output_tokens) })}</div>
      </> : <div role="status">{t(usage === undefined ? 'common.loading' : 'sessions.threadUnknown')}</div>}
      {usage && <>
        <div>{t('sessions.threadCoverage', {
          observed: number(usage.observed_requests), requests: number(usage.requests), clusters: number(usage.clusters),
        })}</div>
        {usage.last_activity_at !== null && <div>{t('sessions.threadLatest', { time: new Date(usage.last_activity_at).toLocaleString(locale) })}</div>}
        {(usage.requests !== usage.observed_requests || usage.last_activity_at === null
          || (anchorTime !== undefined && usage.last_activity_at < anchorTime))
          && <div className="notice warning">{t('sessions.threadPending')}</div>}
      </>}
      <div className="muted">{t('sessions.threadScope')}</div>
      <div className="button-row">
        {children && <Button appearance="secondary" onClick={() => setOpen(!open)}>
          {t(open ? 'sessions.threadHide' : 'sessions.threadShow')}
        </Button>}
        <Button appearance="secondary" onClick={refresh}>{t('sessions.threadRefresh')}</Button>
      </div>
    </div>
    {open ? <ThreadRequests key={revision} reader={reader} threadId={threadId} usage={usage} origin={origin} setDenied={setDenied} /> : children}
  </>;
}

function ThreadRequests({ reader, threadId, origin, usage, setDenied }: {
  reader: ThreadReader;
  threadId: string;
  origin?: { sessionId: string; requestId: string };
  usage?: ThreadUsage | null;
  setDenied: (denied: boolean) => void;
}) {
  const { t, locale } = useI18n();
  const [history, setHistory] = useState<ThreadPage>();
  const [failed, setFailed] = useState(false);
  const [loading, setLoading] = useState(true);
  useEffect(() => {
    if (!loading) return;
    const controller = new AbortController();
    void reader.history(threadId, history?.next ?? undefined, controller.signal).then(page => {
      if (controller.signal.aborted) return;
      const turns = [...page.turns, ...(history?.turns ?? [])];
      if (new Set(turns.map(turn => turn.request_id)).size !== turns.length
        || (origin && turns.some(turn => turn.request_id === origin.requestId && turn.session_id !== origin.sessionId))) {
        throw new Error('Invalid thread identity');
      }
      setLoading(false);
      setHistory({ ...page, turns, unavailable: page.unavailable + (history?.unavailable ?? 0) });
    }).catch(reason => {
      if (controller.signal.aborted) return;
      if (lostAccess(reason)) { setDenied(true); return; }
      setFailed(true);
      setLoading(false);
    });
    return () => controller.abort();
  }, [loading, reader, threadId, history, origin?.sessionId, origin?.requestId, setDenied]);

  const turns = history?.turns ?? [];
  const last = turns.at(-1);
  const missing = history && (history.unavailable > 0 || (!history.next && (!usage
    || turns.length !== usage.observed_requests || new Set(turns.map(turn => turn.session_id)).size !== usage.clusters
    || (last && usage.last_activity_at !== null && last.created_at > usage.last_activity_at)
    || (origin && !turns.some(turn => turn.request_id === origin.requestId)))));
  return <>
    {history && <div role="status">
      <div>{t(last || history.next || history.unavailable ? 'sessions.threadLoaded' : 'sessions.threadEmpty',
        { count: formatNumber(turns.length, locale) })}</div>
      {history.unavailable > 0 && <div>{t('sessions.threadUnlinked', { count: formatNumber(history.unavailable, locale) })}</div>}
      {missing && <div className="notice warning">{t('sessions.historyMismatch')}</div>}
    </div>}
    {failed && <p role="alert">{t('sessions.threadFailed')}</p>}
    {(loading || failed || history?.next) && <div className="load-more">
      <Button appearance="secondary" disabled={loading} onClick={() => { setFailed(false); setLoading(true); }}>
        {t(loading ? 'common.loading' : failed ? 'common.retry' : 'sessions.loadEarlier')}
      </Button>
    </div>}
    {last && <SemanticSessionPanel loader={reader.semantic} initialRequestId={origin?.requestId}
      detail={{ session_id: origin?.sessionId ?? last.session_id, requests: turns, has_more: Boolean(history?.next) }} />}
  </>;
}
