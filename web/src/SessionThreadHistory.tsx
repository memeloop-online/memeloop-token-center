import { useEffect, useState, type ReactNode } from 'react';
import { ApiError } from './api.js';
import { Button } from './design-system';
import { formatNumber } from './format.js';
import { useI18n } from './i18n.js';
import { SemanticSessionPanel } from './SemanticSessionPanel.js';
import { threadTokens, type ThreadPage, type ThreadReader, type ThreadUsage } from './sessionThread.js';

type ReadFailure = 'failed' | 'timeout';

// Each read owns its deadline, including time waiting for the operator session.
// Cancelling a stale read must not surface a failure in its replacement.
function readThread<T>(load: (signal: AbortSignal) => Promise<T>, accept: (value: T) => void,
  fail: (failure: ReadFailure) => void, setDenied: (denied: boolean) => void) {
  const controller = new AbortController();
  const timer = window.setTimeout(() => {
    controller.abort();
    fail('timeout');
  }, 15_000);
  void load(controller.signal).then(value => {
    if (!controller.signal.aborted) accept(value);
  }).catch(reason => {
    if (controller.signal.aborted) return;
    if (reason instanceof ApiError && (reason.status === 401 || reason.status === 403)) {
      setDenied(true);
      return;
    }
    const timedOut = (reason instanceof ApiError
      && (reason.status === 408 || reason.status === 504 || reason.code === 'database_pool_exhausted'))
      || (reason instanceof Error && reason.name === 'TimeoutError');
    fail(timedOut ? 'timeout' : 'failed');
  }).finally(() => window.clearTimeout(timer));
  return () => {
    window.clearTimeout(timer);
    controller.abort();
  };
}

/** The owner remounts on identity change. Only the selected request reads any message content. */
export function SessionThreadHistory({ reader, threadId, origin, anchorTime, unlinked, children }: {
  reader: ThreadReader;
  threadId: string;
  origin?: { sessionId: string; requestId: string };
  anchorTime?: number;
  unlinked?: 'current' | 'other';
  children?: ReactNode;
}) {
  const { locale, t } = useI18n();
  const number = (value: number) => formatNumber(value, locale);
  const [open, setOpen] = useState(!children);
  const [revision, setRevision] = useState(0);
  const [usageRevision, setUsageRevision] = useState(0);
  const [result, setResult] = useState<ThreadUsage | 'loading' | 'empty' | ReadFailure>('loading');
  const [denied, setDenied] = useState(false);

  useEffect(() => {
    if (denied) return;
    setResult('loading');
    return readThread(signal => reader.usage(threadId, signal), value => setResult(value ?? 'empty'), setResult, setDenied);
  }, [reader, threadId, usageRevision, denied]);

  const retryUsage = () => {
    setResult('loading');
    setUsageRevision(n => n + 1);
  };
  const refresh = () => {
    retryUsage();
    setDenied(false);
    setRevision(n => n + 1);
  };
  if (denied) return <div role="alert">
    {t('sessions.threadDenied')}
    <Button appearance="secondary" onClick={refresh}>{t('common.retry')}</Button>
  </div>;

  const usage = typeof result === 'object' ? result : undefined;
  const total = usage && threadTokens(usage);
  const unknown = usage?.failed_unknown_requests ?? 0;
  const remaining = usage ? usage.observed_requests - usage.requests - unknown : 0;
  const failed = result === 'failed' || result === 'timeout';
  return <>
    <div className="session-usage">
      <div>{t('sessions.thread')} · <code className="break-anywhere">{threadId}</code></div>
      {failed ? <div role="alert">
        {t(result === 'timeout' ? 'sessions.threadUsageTimeout' : 'sessions.threadUsageFailed')}
      </div> : usage && total != null ? <>
        <strong>{t('sessions.threadTotal', { total: number(total) })}</strong>
        <div>{t('sessions.threadUsage', { input: number(usage.input_tokens), output: number(usage.output_tokens) })}</div>
      </> : <div role="status">{t(result === 'loading' ? 'common.loading'
        : result === 'empty' ? 'sessions.threadNoRecords'
        : usage?.requests === 0 && remaining > 0 ? 'sessions.threadAwaiting' : 'sessions.threadUnknown')}</div>}
      {usage && <>
        <div>{t('sessions.threadCoverage', {
          observed: number(usage.observed_requests), requests: number(usage.requests), clusters: number(usage.clusters),
        })}</div>
        {usage.last_activity_at !== null && <div>{t('sessions.threadLatest', { time: new Date(usage.last_activity_at).toLocaleString(locale) })}</div>}
        {unknown > 0 && <div>{t('sessions.threadFailedUnknown', { count: number(unknown) })}</div>}
        {unknown > 0 && remaining > 0 && <div>{t('sessions.threadNotCounted', { count: number(remaining) })}</div>}
        {!unlinked && usage.requests > 0 && (remaining > 0 || usage.last_activity_at === null
          || (anchorTime !== undefined && usage.last_activity_at < anchorTime))
          && <div className="notice warning">{t('sessions.threadPending')}</div>}
      </>}
      {unlinked && <div className="notice warning" role="status">
        {unlinked === 'current' && t('request.threadPending')} {t('sessions.threadPartial')}
      </div>}
      <div className="muted">{t('sessions.threadScope')}</div>
      <div className="button-row">
        {failed && <Button appearance="secondary" onClick={retryUsage}>{t('sessions.threadRetryUsage')}</Button>}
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
  usage?: ThreadUsage;
  setDenied: (denied: boolean) => void;
}) {
  const { t, locale } = useI18n();
  const [history, setHistory] = useState<ThreadPage>();
  const [failure, setFailure] = useState<ReadFailure>();
  const [loading, setLoading] = useState(true);
  useEffect(() => {
    if (!loading) return;
    return readThread(signal => reader.history(threadId, history?.next ?? undefined, signal), page => {
      const turns = [...page.turns, ...(history?.turns ?? [])];
      if (new Set(turns.map(turn => turn.request_id)).size !== turns.length
        || (origin && turns.some(turn => turn.request_id === origin.requestId && turn.session_id !== origin.sessionId))) {
        throw new Error('Invalid thread identity');
      }
      setLoading(false);
      setHistory({ ...page, turns, unavailable: page.unavailable + (history?.unavailable ?? 0) });
    }, reason => {
      setFailure(reason);
      setLoading(false);
    }, setDenied);
  }, [loading, reader, threadId, history, origin?.sessionId, origin?.requestId, setDenied]);

  const turns = history?.turns ?? [];
  const last = turns.at(-1);
  const mismatch = usage && !history?.next && (turns.length !== usage.observed_requests
    || new Set(turns.map(turn => turn.session_id)).size !== usage.clusters
    || (last && usage.last_activity_at !== null && last.created_at > usage.last_activity_at));
  const missing = history && (history.unavailable > 0 || mismatch
    || (!history.next && origin && !turns.some(turn => turn.request_id === origin.requestId)));
  return <>
    {history && <div role="status">
      {last ? <div>{t('sessions.threadLoaded', { count: formatNumber(turns.length, locale) })}</div>
        : !history.next && <div>{t('sessions.threadEmpty')}</div>}
      {history.unavailable > 0 && <div>{t('sessions.threadUnlinked', { count: formatNumber(history.unavailable, locale) })}</div>}
      {missing && <div className="notice warning">{t('sessions.historyMismatch')}</div>}
    </div>}
    {failure && <p role="alert">{t(failure === 'timeout' ? 'sessions.readTimeout' : 'sessions.threadFailed')}</p>}
    {(loading || failure || history?.next) && <div className="load-more">
      <Button appearance="secondary" disabled={loading} onClick={() => { setFailure(undefined); setLoading(true); }}>
        {t(loading ? 'common.loading' : failure ? 'common.retry' : 'sessions.loadEarlier')}
      </Button>
    </div>}
    {last && <SemanticSessionPanel loader={reader.semantic} initialRequestId={origin?.requestId}
      detail={{ session_id: origin?.sessionId ?? last.session_id, requests: turns, has_more: Boolean(history?.next) }} />}
  </>;
}
