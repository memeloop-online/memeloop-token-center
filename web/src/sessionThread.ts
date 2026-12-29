import { api } from './api.js';
import { typedRequestQueryBody } from './operator/traffic/requestTraffic.js';
import { createSemanticViewLoader } from './semanticViewReader.js';
import type { RequestListCursor, RequestListResponse } from './types.js';

export const sessionUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export interface ThreadUsage {
  explicit_session_id: string;
  key_id: string;
  clusters: number;
  observed_requests: number;
  requests: number;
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
    || ![row.clusters, row.observed_requests, row.requests, row.input_tokens, row.output_tokens, row.cached_input_tokens, row.cache_write_tokens]
      .every(n => Number.isSafeInteger(n) && n >= 0) || !row.clusters || row.clusters > row.observed_requests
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
  usage(threadId: string, signal: AbortSignal): Promise<ThreadUsage | undefined>;
  history(threadId: string, before: RequestListCursor | undefined, signal: AbortSignal): Promise<ThreadPage>;
  semantic: ReturnType<typeof sessionSemanticReader>;
}

export function operatorThreadReader(credential: string, tenant: string, keyId: string): ThreadReader {
  return {
    keyId,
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
      const turns: ThreadTurn[] = [];
      if (!Array.isArray(page.requests) || page.requests.length > body.limit) throw new Error('Invalid thread page');
      let boundary = before;
      for (const request of page.requests) {
        const { request_id, created_at, session_context: context, credential_identity: owner } = request;
        if (owner?.key_id !== keyId || owner.tenant_external_id !== tenant || !sessionUuid.test(request_id)
          || !Number.isSafeInteger(created_at) || (boundary && (created_at > boundary.before_created_at
            || (created_at === boundary.before_created_at && request_id >= boundary.before_id)))) throw new Error('Invalid thread request');
        boundary = { before_id: request_id, before_created_at: created_at };
        if (context?.association === 'confirmed' && context.session_id && sessionUuid.test(context.session_id)) {
          turns.push({ request_id, created_at, session_id: context.session_id, model: request.model });
        }
      }
      const next = page.next_cursor;
      if (next !== null && (!page.requests.length || next.before_id !== boundary?.before_id
        || next.before_created_at !== boundary?.before_created_at)) throw new Error('Invalid thread boundary');
      return { turns: turns.reverse(), unavailable: page.requests.length - turns.length, next };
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
