import { useEffect, useMemo, useRef, useState } from 'react';
import { api } from '../../api.js';
import type { LogicalSessionSummaryBatchResponse, RequestView } from '../../types.js';
import { maxSessionSummaryIdentities, sessionIdentityKey, type SessionIdentity } from '../sessionRefresh.js';

type Reading = number | 'unavailable' | symbol;

// Only authoritative REST pages initiate a batch. SSE re-renders, sorting and
// scrolling must never fan out into session/detail requests.
export function useRequestSessionUsage(token: string, tenant: string) {
  const scope = useMemo(() => ({ token, tenant }), [token, tenant]);
  const [result, setResult] = useState<{ scope: typeof scope; values: Map<string, Reading> }>();
  const pending = useRef<AbortController | null>(null);
  useEffect(() => () => pending.current?.abort(), [scope]);

  function loadPage(rows: RequestView[], append: boolean) {
    if (!append) pending.current?.abort();
    const requested = new Map<string, SessionIdentity>();
    for (const { credential_identity: owner, session_context: context } of rows) {
      if (owner?.tenant_external_id !== tenant || !owner.key_id
        || context?.association !== 'confirmed' || !context.session_id) continue;
      const id = { key_id: owner.key_id, session_id: context.session_id };
      requested.set(sessionIdentityKey(id), id);
    }
    const controller = append && pending.current && !pending.current.signal.aborted ? pending.current : new AbortController();
    pending.current = controller;
    const ticket = Symbol();
    const canRead = requested.size > 0 && requested.size <= maxSessionSummaryIdentities;
    setResult(previous => {
      const values = new Map(append && previous?.scope === scope ? previous.values : []);
      for (const key of requested.keys()) values.set(key, canRead ? ticket : 'unavailable');
      return { scope, values };
    });
    if (!canRead) return;
    const finish = (totals: Map<string, number>) => {
      if (controller.signal.aborted) return;
      setResult(previous => {
        if (previous?.scope !== scope) return previous;
        const values = new Map(previous.values);
        // Older pages can finish out of order and share a session with a newer read.
        for (const key of requested.keys()) {
          if (values.get(key) === ticket) values.set(key, totals.get(key) ?? 'unavailable');
        }
        return { scope, values };
      });
    };
    void api<LogicalSessionSummaryBatchResponse>('/internal/v1/sessions/summaries', token, {
      method: 'POST', signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
      body: JSON.stringify({ tenant_external_id: tenant, identities: [...requested.values()] }),
    }).then(({ sessions }) => {
      const totals = new Map<string, number>();
      const seen = new Set<string>();
      for (const row of sessions) {
        const key = sessionIdentityKey(row);
        if (!requested.has(key) || seen.has(key) || row.unlinked !== false) throw new Error('Invalid session scope');
        seen.add(key);
        // Metered requests only: archived-only records are not additional usage.
        const total = row.input_tokens + row.output_tokens;
        if (row.requests > 0 && [row.requests, row.input_tokens, row.output_tokens, total]
          .every(n => Number.isSafeInteger(n) && n >= 0)) totals.set(key, total);
      }
      finish(totals);
    }).catch(() => finish(new Map()));
  }
  function total(id: SessionIdentity) {
    const value = result?.scope === scope ? result.values.get(sessionIdentityKey(id)) : undefined;
    return typeof value === 'symbol' ? 'loading' : value;
  }
  return { loadPage, total };
}
