import { useMemo } from 'react';
import { SemanticSessionPanel } from './SemanticSessionPanel.js';
import { SessionThreadHistory } from './SessionThreadHistory.js';
import { operatorThreadReader, selfThreadReader } from './sessionThread.js';
import { useI18n } from './i18n.js';

export type RequestHistoryAnchor = { keyId: string; created_at: number } & ({
  sessionId: string;
  threadId?: string;
  request_id: string;
  model: string;
} | { sessionId?: never; threadId: string });

/** Read the selected context directly, even if a summary or the thread index is slow. */
export default function RequestHistory({ anchor, token, tenant }: {
  anchor: RequestHistoryAnchor; token: string; tenant?: string;
}) {
  const { t } = useI18n();
  const reader = useMemo(() => tenant === undefined
    ? selfThreadReader(token, anchor.keyId) : operatorThreadReader(token, tenant, anchor.keyId),
  [token, tenant, anchor.keyId]);
  // A client thread can precede the MTC association. Only the scoped history
  // reader can supply confirmed request/session pairs for the semantic reader.
  if (anchor.sessionId === undefined) return <>
    <p role="status">{t('request.threadPending')}</p>
    <SessionThreadHistory reader={reader} threadId={anchor.threadId} anchorTime={anchor.created_at} />
  </>;
  const body = <SemanticSessionPanel loader={reader.semantic} initialRequestId={anchor.request_id}
    detail={{ session_id: anchor.sessionId, requests: [anchor], has_more: false }} />;
  return anchor.threadId ? <SessionThreadHistory reader={reader} threadId={anchor.threadId}
    anchorTime={anchor.created_at} origin={{ sessionId: anchor.sessionId, requestId: anchor.request_id }}>
    {body}
  </SessionThreadHistory> : body;
}
