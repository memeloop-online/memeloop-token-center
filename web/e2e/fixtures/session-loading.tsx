import { useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import { I18nProvider } from '../../src/i18n';
import { SessionMonitor } from '../../src/operator/SessionMonitor';
import { MtcFluentProvider } from '../../src/design-system';
import { enqueueSessionEventIdentity } from '../../src/operator/sessionRefresh';
import type { LogicalSessionDetail, LogicalSessionSummary, RequestArchiveState, RequestEventKind } from '../../src/types';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/sessionViews.css';
import '../../src/operator/operator.css';

declare global {
  interface Window {
    sessionDetailReads: number;
    sessionListReads: number;
    sessionListAborts: number;
    sessionReadTrace: Array<{ kind: 'list' | 'summary'; scope: Record<string, string | null> }>;
    unlinkedNavigations: Array<{ sessionId: string; keyId?: string }>;
    tenantDetailReads: Array<{ tenant: string; keyId: string; sessionId: string; aborted: boolean; completed: boolean }>;
    releaseTenantADetail: () => void;
    resolveSessionList: (status: boolean | number) => void;
    resolveSessionDetail: (status: boolean | number) => void;
  }
}
window.sessionListReads = 0;
window.sessionListAborts = 0;
window.sessionReadTrace = [];
window.sessionDetailReads = 0;
window.unlinkedNavigations = [];
window.tenantDetailReads = [];
const tenantMode = new URLSearchParams(location.search).has('tenant-scope');
const membershipMode = new URLSearchParams(location.search).has('membership');
let membershipPhase: 'empty' | 'active' | 'terminal' = 'empty';
const controlledDetail = new URLSearchParams(location.search).has('controlled-detail');
const pagination = new URLSearchParams(location.search).has('pagination');
const shiftBoundary = new URLSearchParams(location.search).has('shift-boundary');
const session: LogicalSessionSummary = {
  session_id: 'fixture-session', session_name: 'Retained session', task_kind: null,
  cluster_id: null, unlinked: false, key_id: 'fixture-key', key_alias: 'Fixture key',
  model: 'fixture-model', protocol: 'openai', last_status: 'success', last_activity_at: 1000,
  active_requests: 0, requests: 1, errors: 0, input_tokens: 2, output_tokens: 3,
  avg_duration_ms: 20, costs: [], archived_only_requests: 0, archived_only_errors: 0,
  archived_only_input_tokens: 0, archived_only_output_tokens: 0, archived_only_avg_duration_ms: null,
};
const unlinkedSession: LogicalSessionSummary = {
  ...session,
  session_id: 'unlinked:fixture-key', session_name: null, unlinked: true,
  last_activity_at: 900,
};
const sessionRequests: Record<string, LogicalSessionDetail['requests']> = {
  [session.session_id]: [{
    request_id: 'archived-fixture-request', created_at: 1000, completed_at: 1010,
    protocol: 'openai', model: 'fixture-model', status_code: 200, duration_ms: 10,
    input_tokens: 2, output_tokens: 3, cost: '12.34', currency: 'USD', error_code: null,
    usage_basis: 'not_observed',
    archive_state: 'pending', source: 'live', provenance: 'native', unlinked: false,
    session_context: {
      session_id: session.session_id, association: 'confirmed', session_name: session.session_name,
      task_kind: null, agent_id: null, semantics_source: 'declared',
    },
  }],
  [unlinkedSession.session_id]: [{
    request_id: 'projected-fixture-request', created_at: 900, completed_at: 910,
    protocol: 'openai', model: 'fixture-model', status_code: 200, duration_ms: 10,
    input_tokens: 2, output_tokens: 3, cost: '0', currency: 'USD', error_code: null,
    archive_state: 'pending', source: 'live', provenance: 'native', unlinked: true,
    session_context: {
      session_id: null, association: 'unlinked', session_name: null,
      task_kind: null, agent_id: null, semantics_source: null,
    },
  }],
};
if (new URLSearchParams(location.search).has('titles')) {
  session.session_name = null;
  session.last_activity_at = 2_000;
  session.requests = 2;
  const base = sessionRequests[session.session_id]![0]!;
  sessionRequests[session.session_id] = [
    { ...base, request_id: 'newer-name', created_at: 2_000, session_context: { ...base.session_context!, session_name: 'Current context name' } },
    { ...base, request_id: 'older-name', created_at: 1_000, session_context: { ...base.session_context!, session_name: null }, execution: {
      session_name: 'Older execution name', trace_id: null, span_id: null, parent_span_id: null, agent_id: null, parent_agent_id: null, task_kind: null, labels: {}, source: 'declared',
    } },
  ];
}
window.fetch = async (input, init) => {
  const url = String(input);
  const requestUrl = new URL(url, location.origin);
  if (requestUrl.pathname.endsWith('/semantic-view')) return new Response(JSON.stringify({
    status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
    coverage: { observed_terminal: false, projection_state: 'partial', gaps: ['semantic_publication_pending'], omissions: [] },
  }), { headers: { 'content-type': 'application/json' } });
  if (requestUrl.pathname.endsWith('/title')) {
    return new Response(JSON.stringify({ title: null, state: 'unavailable', error_code: null, updated_at: null }));
  }
  const dialogueMatch = /\/sessions\/([^/]+)\/requests\/([^/]+)\/dialogue$/.exec(requestUrl.pathname);
  if (dialogueMatch) {
    return new Response(JSON.stringify({
      contract_version: 'session_dialogue_v1', representation: 'session_body',
      session_id: decodeURIComponent(dialogueMatch[1]!), request_id: decodeURIComponent(dialogueMatch[2]!),
      turns: [],
    }));
  }
  const contextMatch = /\/sessions\/([^/]+)\/requests\/([^/]+)\/context$/.exec(requestUrl.pathname);
  if (contextMatch) {
    return new Response(JSON.stringify({
      contract_version: 'session_context_v1', representation: 'semantic_context',
      session_id: decodeURIComponent(contextMatch[1]!), request_id: decodeURIComponent(contextMatch[2]!),
      items: [], next_cursor: null,
    }));
  }
  if (url.includes('/keys?')) return new Response(JSON.stringify([]));
  const summaryBatch = url.includes('/sessions/summaries');
  const requestedTenant = requestUrl.searchParams.get('tenant_external_id');
  if (tenantMode && url.includes('/sessions')
    && (requestedTenant !== 'tenant-a' && requestedTenant !== 'tenant-b'
      || (!summaryBatch && url.includes('/sessions/') && requestUrl.searchParams.get('key_id') !== session.key_id))) {
    return new Response(JSON.stringify({ error: { message: 'Fixture scope denied' } }), { status: 403 });
  }
  if (summaryBatch && init?.method !== 'POST') {
    return new Response(JSON.stringify({ error: { message: 'Fixture summary batches require POST' } }), { status: 405 });
  }
  if (summaryBatch || url.includes('/sessions?')) {
    window.sessionListReads += 1;
    const selected = summaryBatch ? JSON.parse(String(init?.body ?? '{}')) as Record<string, string> : Object.fromEntries(requestUrl.searchParams);
    window.sessionReadTrace.push({ kind: summaryBatch ? 'summary' : 'list', scope: Object.fromEntries(
      ['tenant_external_id', 'state', 'key_id', 'q', 'model'].map(key => [key, selected[key] ?? null]),
    ) });
    return new Promise<Response>((resolve, reject) => {
      const signal = init?.signal;
      const abort = () => {
        window.sessionListAborts += 1;
        reject(new DOMException('The operation was aborted', 'AbortError'));
      };
      signal?.addEventListener('abort', abort, { once: true });
      window.resolveSessionList = (result) => {
        signal?.removeEventListener('abort', abort);
        const status = typeof result === 'number' ? result : result ? 200 : 503;
        const identities = summaryBatch
          ? (JSON.parse(String(init?.body ?? '{}')) as { identities?: Array<{ key_id: string; session_id: string }> }).identities ?? []
          : undefined;
        const candidates = tenantMode ? [{ ...session, session_name: requestedTenant === 'tenant-a' ? 'Tenant A session' : 'Tenant B session' }] : membershipMode ? (membershipPhase === 'empty' ? [] : [{
          ...session, session_id: 'new-active-session', session_name: 'New active session',
          active_requests: membershipPhase === 'active' ? 1 : 0,
          last_status: membershipPhase === 'active' ? 'active' : 'success',
        }]).filter(candidate => (!selected.state || selected.state !== 'active' || candidate.active_requests > 0)
          && (!selected.key_id || selected.key_id === candidate.key_id)
          && (!selected.model || selected.model === candidate.model)) : [session, unlinkedSession];
        const summaries = identities
          ? identities.flatMap(identity => candidates.filter(candidate => candidate.key_id === identity.key_id && candidate.session_id === identity.session_id))
          : candidates;
        const shifted = shiftBoundary && window.sessionListReads >= 3;
        const sessions = location.search === '?invalid-page' && window.sessionListReads === 1 ? null
          : location.search === '?invalid-title' && window.sessionListReads === 1 ? [{ ...session, session_name: 123 }]
          : shifted && !selected.before_session_id
            ? [{ ...session, session_id: 'new-session', session_name: 'Newest session', last_activity_at: 1100 }, session]
          : shifted && selected.before_session_id === session.session_id && selected.before_key_id === session.key_id && selected.before_last_activity_at === '1000'
            ? [unlinkedSession, { ...session, session_id: 'old-session', session_name: 'Earlier session', last_activity_at: 800 }]
          : pagination && selected.before_session_id === unlinkedSession.session_id && selected.before_key_id === session.key_id && selected.before_last_activity_at === '900'
            ? [{ ...session, session_id: 'old-session', session_name: 'Earlier session', last_activity_at: 800 }]
          : summaries;
        const boundary = shifted ? session : unlinkedSession;
        const next_cursor = pagination && !selected.before_session_id
          ? { before_session_id: boundary.session_id, before_key_id: boundary.key_id, before_last_activity_at: boundary.last_activity_at } : null;
        resolve(new Response(JSON.stringify(status >= 200 && status < 300
          ? { generated_at: Date.now(), sessions, ...(identities ? {} : { next_cursor }) }
          : { error: { message: 'Fixture list unavailable' } }), { status, headers: { 'x-mtc-request-id': '019f4b00-1111-7111-8111-111111111111' } }));
      };
    });
  }
  const detailSession = url.includes('/sessions/')
    ? decodeURIComponent(new URL(url, window.location.href).pathname.split('/').at(-1) ?? '')
    : session.session_id;
  if (url.includes('/sessions/')) window.sessionDetailReads += 1;
  const detailResponse = (result: boolean | number) => {
    const status = typeof result === 'number' ? result : result ? 200 : 503;
    const earlier = pagination && requestUrl.searchParams.get('before_request_id') === 'archived-fixture-request'
      && requestUrl.searchParams.get('before_created_at') === '1000';
    const shifted = shiftBoundary && window.sessionDetailReads >= 3;
    const shiftedEarlier = shifted && requestUrl.searchParams.get('before_request_id') === 'newest-request'
      && requestUrl.searchParams.get('before_created_at') === '1000';
    const next_cursor = pagination && !earlier && !shiftedEarlier
      ? { before_request_id: shifted ? 'newest-request' : 'archived-fixture-request', before_created_at: 1000 } : null;
    return new Response(JSON.stringify(status >= 200 && status < 300 ? {
    session_id: detailSession, cluster_id: null, unlinked: detailSession.startsWith('unlinked:'),
    requests: earlier ? [{ ...sessionRequests[session.session_id]![0]!, request_id: 'older-request', model: 'older-model', created_at: 800 }]
      : shifted && !shiftedEarlier ? [{ ...sessionRequests[session.session_id]![0]!, request_id: 'newest-request', model: 'newest-model' }]
      : tenantMode ? (sessionRequests[detailSession] ?? []).map(request => ({ ...request,
      request_id: `${requestedTenant}-request`, model: `${requestedTenant}-model`,
    })) : sessionRequests[detailSession] ?? [], edges: [], has_more: Boolean(next_cursor), next_cursor, edges_truncated: false,
    } : { error: { message: 'Fixture detail unavailable' } }), { status });
  };
  if (tenantMode && url.includes('/sessions/')) {
    const trace = { tenant: requestedTenant!, keyId: requestUrl.searchParams.get('key_id')!, sessionId: detailSession, aborted: false, completed: false };
    window.tenantDetailReads.push(trace);
    if (requestedTenant === 'tenant-a') {
      // Deliberately deliver after cancellation: scope fencing must also reject
      // a response already arriving when the tenant changes.
      init?.signal?.addEventListener('abort', () => { trace.aborted = true; }, { once: true });
      await new Promise<void>(resolve => { window.releaseTenantADetail = resolve; });
    }
    trace.completed = true;
    return detailResponse(true);
  }
  if (controlledDetail && url.includes('/sessions/')) {
    return new Promise<Response>((resolve, reject) => {
      const signal = init?.signal;
      const abort = () => reject(new DOMException('The operation was aborted', 'AbortError'));
      signal?.addEventListener('abort', abort, { once: true });
      window.resolveSessionDetail = (result) => {
        signal?.removeEventListener('abort', abort);
        resolve(detailResponse(result));
      };
    });
  }
  return detailResponse(true);
};
function Fixture() {
  const [revision, setRevision] = useState(0);
  const [tenant, setTenant] = useState(tenantMode ? 'tenant-a' : 'default');
  const [refreshInterval, setRefreshInterval] = useState(new URLSearchParams(location.search).has('timed') ? 300_000 : 0);
  const [backgroundPaused, setBackgroundPaused] = useState(false);
  const keys = useRef(new Set<string>());
  const overflowed = useRef(false);
  const queue = (keyId: string, sessionId: string, requestId = 'new-fixture-request',
    eventKind: RequestEventKind = 'finished', archiveState: RequestArchiveState = 'pending') => {
    enqueueSessionEventIdentity(keys.current, {
      key_id: keyId,
      request_id: requestId,
      event_kind: eventKind,
      status_code: eventKind === 'started' ? null : 200,
      archive_state: archiveState,
      session_context: { association: 'confirmed', session_id: sessionId },
    });
  };
  const emit = (keyId: string, sessionId: string, requestId = 'new-fixture-request',
    eventKind: RequestEventKind = 'finished', archiveState: RequestArchiveState = 'pending') => {
    queue(keyId, sessionId, requestId, eventKind, archiveState);
    setRevision((value) => value + 1);
  };
  return <I18nProvider><MtcFluentProvider><main className="main">
    {tenantMode && <label>Fixture tenant<select value={tenant} onChange={event => setTenant(event.target.value)}>
      <option value="tenant-a">Tenant A</option><option value="tenant-b">Tenant B</option>
    </select></label>}
    {membershipMode && <>
      <button onClick={() => { membershipPhase = 'active'; emit('fixture-key', 'new-active-session', 'new-active-request', 'started'); }}>Start new active session</button>
      <button onClick={() => { membershipPhase = 'terminal'; emit('fixture-key', 'new-active-session', 'new-active-request', 'finished'); }}>Finish new active session</button>
    </>}
    <button onClick={() => queue('fixture-key', 'fixture-session', 'queued-before-scope-change')}>Queue stale session event</button>
    <button onClick={() => emit('fixture-key', 'fixture-session')}>Simulate session event</button>
    <button onClick={() => emit('other-key', 'fixture-session')}>Simulate other credential event</button>
    <button onClick={() => emit('fixture-key', 'other-session')}>Simulate other session event</button>
    <button onClick={() => emit('fixture-key', 'fixture-session', 'archived-fixture-request', 'archive_bound', 'pending')}>Simulate archive bound event</button>
    <button onClick={() => emit('fixture-key', 'confirmed-session', 'projected-fixture-request', 'projected')}>Simulate confirmed update</button>
    <button onClick={() => { overflowed.current = true; emit('other-key', 'other-session', 'overflow-retained-event'); }}>Simulate session event overflow</button>
    <button onClick={() => setBackgroundPaused(true)}>Pause shared refresh</button>
    <button onClick={() => setBackgroundPaused(false)}>Resume shared refresh</button>
    <SessionMonitor token="fixture-only" tenant={tenant} revision={revision} eventKeyIds={keys} eventOverflowed={overflowed} streamState="live"
      onOpenUnlinkedRequests={(sessionId, keyId) => window.unlinkedNavigations.push({ sessionId, keyId })}
      refreshCadence={{ intervalMs: refreshInterval, paused: backgroundPaused, onIntervalChange: setRefreshInterval }} onSelectRequest={async () => {}} />
  </main></MtcFluentProvider></I18nProvider>;
}
activateOperatorFixtureSession('fixture-only');
createRoot(document.getElementById('root')!).render(<Fixture />);
