import type { ConversationRequest, RequestView } from './types.js';

export const sessionUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const threadSources = new Set(['header:thread-id', 'body:client_metadata.thread_id', 'body:metadata.thread_id', 'body:thread_id']);

/** Same source allowlist as captured_identity. UUID-shaped cache and compatibility hints are not threads. */
export function confirmedThreadId(request: Pick<RequestView, 'session_context'> & Pick<ConversationRequest, 'structure' | 'execution'>, linkedId?: string) {
  if (request.session_context?.threadConflict) return;
  const captured = request.session_context?.captured;
  const source = request.execution?.labels?.mtc_session_identity_source;
  if (captured?.thread_id && captured.declared_id) return;
  if ((captured?.source && !threadSources.has(captured.source)) || (source && !threadSources.has(source))) return;
  const stored = request.structure?.session_id;
  if (captured?.thread_id && !captured.source && !source && !linkedId) return;
  const id = captured?.thread_id ?? (source && threadSources.has(source) ? stored : undefined) ?? linkedId;
  if (id && sessionUuid.test(id) && (!stored || stored === id) && (!linkedId || linkedId === id)) return id;
}
