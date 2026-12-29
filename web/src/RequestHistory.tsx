import { useMemo } from 'react';
import { SemanticSessionPanel } from './SemanticSessionPanel.js';
import { SessionThreadHistory } from './SessionThreadHistory.js';
import { operatorThreadReader, selfThreadReader } from './sessionThread.js';

export interface RequestHistoryAnchor {
  keyId: string;
  sessionId: string;
  threadId?: string;
  request_id: string;
  created_at: number;
  model: string;
}

/** Read the selected context directly, even if a summary or the thread index is slow. */
export default function RequestHistory({ anchor, token, tenant }: {
  anchor: RequestHistoryAnchor; token: string; tenant?: string;
}) {
  const reader = useMemo(() => tenant === undefined
    ? selfThreadReader(token, anchor.keyId) : operatorThreadReader(token, tenant, anchor.keyId),
  [token, tenant, anchor.keyId]);
  const body = <SemanticSessionPanel loader={reader.semantic} initialRequestId={anchor.request_id}
    detail={{ session_id: anchor.sessionId, requests: [anchor], has_more: false }} />;
  return anchor.threadId ? <SessionThreadHistory reader={reader} threadId={anchor.threadId}
    anchorTime={anchor.created_at} origin={{ sessionId: anchor.sessionId, requestId: anchor.request_id }}>
    {body}
  </SessionThreadHistory> : body;
}
