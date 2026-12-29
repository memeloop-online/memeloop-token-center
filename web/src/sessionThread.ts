import { api } from './api.js';
import { typedRequestQueryBody } from './operator/traffic/requestTraffic.js';
import { createSemanticViewLoader } from './semanticViewReader.js';
import type { ConversationRequest, KeyView, RequestListCursor, RequestListResponse, RequestView } from './types.js';

export const sessionUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const threadSources = new Set(['header:thread-id', 'body:client_metadata.thread_id', 'body:metadata.thread_id', 'body:thread_id']);

/** Same source allowlist as captured_identity. UUID-shaped cache and compatibility hints are not threads. */
export function confirmedThreadId(request: RequestView & Pick<ConversationRequest, 'structure' | 'execution'>, linkedId?: string) {
  const captured = request.session_context?.captured;
  const source = request.execution?.labels?.mtc_session_identity_source;
  if ((captured?.source && !threadSources.has(captured.source)) || (source && !threadSources.has(source))) return;
  const stored = request.structure?.session_id;
  const id = captured?.thread_id ?? (source && threadSources.has(source) ? stored : undefined) ?? linkedId;
  if (id && sessionUuid.test(id) && (!stored || stored === id) && (!linkedId || linkedId === id)) return id;
}

export interface ThreadOrigin {
  tenant?: string;
  keyId: string;
  sessionId: string;
  requestId: string;
  createdAt: number;
  threadId: string;
}

/** Keep only the exact identity, never the request body or credential. */
export function requestThreadOrigin(request?: RequestView, self?: KeyView): ThreadOrigin | undefined {
  const context = request?.session_context;
  if (!request || context?.association !== 'confirmed' || !context.session_id) return;
  const owner = self ?? request.credential_identity;
  const threadId = confirmedThreadId(request);
  if (!owner || !threadId || (!self && !owner.tenant_external_id) || (self && request.credential_identity)) return;
  return {
    tenant: owner.tenant_external_id, keyId: owner.key_id, sessionId: context.session_id,
    requestId: request.request_id, createdAt: request.created_at, threadId,
  };
}

export function matchedThreadOrigin(origin: ThreadOrigin | undefined, reader: Pick<ThreadReader, 'keyId' | 'tenant'> | undefined,
  sessionId: string, requestId?: string) {
  return origin && reader && sessionUuid.test(origin.threadId) && origin.tenant === reader.tenant && origin.keyId === reader.keyId
    && origin.sessionId === sessionId && origin.requestId === requestId ? origin : undefined;
}

export interface ThreadUsage {
  explicit_session_id: string;
  key_id: string;
  clusters: number;
  observed_requests: number;
  requests: number;
  /** Older servers cannot distinguish these rows from unfinished accounting. */
  failed_unknown_requests?: number;
  last_activity_at: number | null;
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
}

/** Thread inputs already include cache reads and writes. Never add them again. */
export function threadTokens(usage: ThreadUsage): number | undefined {
  const total = usage.input_tokens + usage.output_tokens;
  return usage.requests > 0 && [usage.requests, usage.input_tokens, usage.output_tokens, total]
    .every(n => Number.isSafeInteger(n) && n >= 0) ? total : undefined;
}

export function checkedThreadUsage(rows: ThreadUsage[], keyId: string, threadId: string) {
  if (!Array.isArray(rows) || rows.length > 1) throw new Error('Invalid thread scope');
  if (!rows.length) return undefined;
  const row = rows[0]!;
  if (row.key_id !== keyId || row.explicit_session_id !== threadId
    || ![row.clusters, row.observed_requests, row.requests,
      row.failed_unknown_requests === undefined ? 0 : row.failed_unknown_requests,
      row.input_tokens, row.output_tokens, row.cached_input_tokens, row.cache_write_tokens]
      .every(n => Number.isSafeInteger(n) && n >= 0) || !row.clusters || row.clusters > row.observed_requests
    || row.requests > row.observed_requests - (row.failed_unknown_requests ?? 0)
    || (row.last_activity_at !== null && (!Number.isSafeInteger(row.last_activity_at)
      || !Number.isFinite(new Date(row.last_activity_at).valueOf())))) throw new Error('Invalid thread usage');
  return row;
}

export interface ThreadTurn {
  request_id: string;
  session_id: string;
  created_at: number;
  model?: string;
}
export interface ThreadPage {
  turns: ThreadTurn[];
  unavailable: number;
  next: RequestListCursor | null;
}
export interface ThreadReader {
  keyId: string;
  tenant?: string;
  usage(threadId: string, signal: AbortSignal): Promise<ThreadUsage | undefined>;
  history(threadId: string, before: RequestListCursor | undefined, signal: AbortSignal): Promise<ThreadPage>;
  semantic: ReturnType<typeof sessionSemanticReader>;
}

/** Both readers return the same descending keyset. Only operator rows include an identity. */
function checkedThreadPage(page: RequestListResponse, threadId: string, before: RequestListCursor | undefined, limit: number,
  operator: { tenant: string; keyId: string } | null): ThreadPage {
  const turns: ThreadTurn[] = [];
  if (!Array.isArray(page.requests) || page.requests.length > limit) throw new Error('Invalid thread page');
  let boundary = before;
  for (const request of page.requests) {
    const { request_id, created_at, session_context: context, credential_identity: owner } = request;
    if (operator ? !owner || owner.key_id !== operator.keyId || owner.tenant_external_id !== operator.tenant : owner != null) {
      throw new Error('Invalid thread scope');
    }
    if (!sessionUuid.test(request_id) || !Number.isSafeInteger(created_at) || (boundary && (created_at > boundary.before_created_at
      || (created_at === boundary.before_created_at && request_id >= boundary.before_id)))) throw new Error('Invalid thread request');
    boundary = { before_id: request_id, before_created_at: created_at };
    // A matching search value can also come from a compatibility or cache
    // hint. Advance past such rows without treating them as Codex turns.
    const captured = context?.captured?.thread_id;
    if (captured && captured !== threadId) throw new Error('Invalid thread identity');
    if (confirmedThreadId(request) !== threadId) continue;
    if (context?.association === 'confirmed' && context.session_id && sessionUuid.test(context.session_id)) {
      turns.push({ request_id, created_at, session_id: context.session_id, model: request.model });
    }
  }
  const next = page.next_cursor;
  if (next !== null && (!page.requests.length || next.before_id !== boundary?.before_id
    || next.before_created_at !== boundary?.before_created_at)) throw new Error('Invalid thread boundary');
  return { turns: turns.reverse(), unavailable: page.requests.length - turns.length, next };
}

export function operatorThreadReader(credential: string, tenant: string, keyId: string): ThreadReader {
  return {
    keyId, tenant,
    semantic: sessionSemanticReader(credential, { tenant, keyId }),
    async usage(threadId, signal) {
      const result = await api<{ thread_usage: ThreadUsage[] }>('/internal/v1/sessions/resolve', credential, {
        method: 'POST', signal, cache: 'no-store',
        body: JSON.stringify({ tenant_external_id: tenant, key_id: keyId, explicit_session_ids: [threadId], usage_only: true }),
      });
      return checkedThreadUsage(result.thread_usage, keyId, threadId);
    },
    async history(threadId, before, signal) {
      const body = typedRequestQueryBody(tenant, { logical_operator: 'and', conditions: [
        { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: keyId } },
        { field: 'client_session_id', operator: 'equals', value: { type: 'text', value: threadId } },
      ] }, before);
      const page = await api<RequestListResponse>('/internal/v1/requests/query', credential, {
        method: 'POST', signal, cache: 'no-store', body: JSON.stringify(body),
      });
      return checkedThreadPage(page, threadId, before, body.limit, { tenant, keyId });
    },
  };
}

/** The authenticated portal key fixes both tenant and credential. Never send operator selectors. */
export function selfThreadReader(credential: string, keyId: string, tenant?: string): ThreadReader {
  return {
    keyId, tenant,
    semantic: sessionSemanticReader(credential),
    async usage(threadId, signal) {
      const result = await api<{ thread_usage: ThreadUsage[] }>('/self/v1/sessions/resolve', credential, {
        method: 'POST', signal, cache: 'no-store', redirect: 'error',
        body: JSON.stringify({ explicit_session_ids: [threadId] }),
      });
      return checkedThreadUsage(result.thread_usage, keyId, threadId);
    },
    async history(threadId, before, signal) {
      const limit = 100;
      const params = new URLSearchParams({ explicit_session_id: threadId, limit: String(limit) });
      if (before) {
        params.set('before_created_at', String(before.before_created_at));
        params.set('before_id', before.before_id);
      }
      const page = await api<RequestListResponse>(`/self/v1/sessions/history?${params}`, credential,
        { signal, cache: 'no-store', redirect: 'error' });
      return checkedThreadPage(page, threadId, before, limit, null);
    },
  };
}

/** The authorized owner is fixed; only the session of the selected turn varies. */
export function sessionSemanticReader(credential: string, operator?: { tenant: string; keyId: string }) {
  const params = new URLSearchParams();
  if (operator) {
    params.set('key_id', operator.keyId);
    if (operator.tenant) params.set('tenant_external_id', operator.tenant);
  }
  const base = operator ? '/internal/v1/sessions' : '/self/v1/sessions';
  return (sessionId: string) => createSemanticViewLoader(credential, requestId =>
    `${base}/${encodeURIComponent(sessionId)}/requests/${encodeURIComponent(requestId)}/semantic-view${operator ? `?${params}` : ''}`);
}
