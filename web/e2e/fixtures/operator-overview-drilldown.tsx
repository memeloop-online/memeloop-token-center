import { createRoot } from 'react-dom/client';
import { useEffect, useState } from 'react';
import { operatorFixtureSession } from '../support/operator-session-fixture';

import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { Operator } from '../../src/operator/Operator';
import { AppBootstrap } from '../../src/app/AppBootstrap';
import type { OperatorMonitoringSnapshot, OperatorUsageAnalysis, OperatorUsageAnalysisTrends, RequestDetail, RequestView, UsageAnalysisMetrics } from '../../src/types';
import type { OperatorRouteKey } from '../../src/operator/scope/operatorRoutes';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/styles/metrics.css';
import '../../src/styles/request-table.css';
import '../../src/sessionViews.css';
import '../../src/operator/operator.css';

declare global {
  interface Window {
    overviewSessionEpoch?: string;
    overviewDrilldownFixture: {
      calls: string[];
      requestQueryBodies: unknown[];
      route: OperatorRouteKey;
      openOverview: () => void;
      openRequests: () => void;
      openAccess: () => void;
      holdNextQuery: boolean;
      releaseLateQuery: (failed: boolean) => void;
      authPending: boolean;
      releaseTenants: (tenants?: string[], status?: number) => void;
    };
  }
}

const currentSessionEpoch = () => window.overviewSessionEpoch ?? '00000000-0000-4000-8000-000000000001';
const credential = 'mts_overview_drilldown_fixture';
const tenant = 'drilldown-tenant';
const now = Date.UTC(2026, 8, 8, 12, 0, 0);
const bucketStart = now - 3_600_000;
const usageSessions = new URLSearchParams(location.search).has('usage-sessions');
let pendingFirstRead = new URLSearchParams(location.search).has('pending-first-read');
const requestSession = new URLSearchParams(location.search).has('request-session');
const threadSession = new URLSearchParams(location.search).has('thread');
const explicitThread = '12345678-1234-4123-8123-123456789AbC';
const initialSessions = new URLSearchParams(location.search).has('initial-sessions');
const initialRequests = new URLSearchParams(location.search).has('initial-requests');
const lateExtension = new URLSearchParams(location.search).has('late-extension');
const sessionKey = '5dae9b5a-6bd0-54a7-ae14-fb5aa4f61650';
const realSession = '00000000-0000-4000-8000-000000000002';

const reloadFilter = new URLSearchParams(location.search).has('reload-filter');
const holdReloadAuth = reloadFilter
  && (performance.getEntriesByType('navigation')[0] as PerformanceNavigationTiming | undefined)?.type === 'reload';

window.overviewDrilldownFixture = { calls: [], requestQueryBodies: [], route: 'overview', openOverview: () => undefined, openRequests: () => undefined, openAccess: () => undefined, holdNextQuery: false, releaseLateQuery: () => undefined, authPending: false, releaseTenants: () => undefined };

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } });
}

function metrics(): UsageAnalysisMetrics {
  return {
    requests: 7, success: 6, failed: 1, input_tokens: 84, output_tokens: 28,
    cached_input_tokens: 14, cache_write_tokens: 7, generation_units: 0,
    avg_duration_ms: 180, p95_duration_ms: 420, costs: [{ currency: 'USD', cost: '0.007' }],
  };
}

const usageAnalysis: OperatorUsageAnalysis = {
  from_created_at: bucketStart, to_created_at: now, granularity: 'hour', time_zone: 'UTC',
  p95_is_approximate: true, p95_method: 'fixture_histogram', upstream_grouping: 'stable_account',
  summary: metrics(), time_series: [{ ...metrics(), bucket_start: bucketStart }, ...(reloadFilter ? [{ ...metrics(), bucket_start: bucketStart - 3_600_000 }] : [])],
  by_model: [], by_key: [], by_session: usageSessions ? [
    { ...metrics(), id: `unlinked:${sessionKey}`, label: 'Codex credential', key_id: sessionKey, key_alias: 'Codex credential', unlinked: true },
    { ...metrics(), id: realSession, label: 'Named Codex conversation', key_id: sessionKey, key_alias: 'Codex credential', unlinked: false },
  ] : [], by_upstream: [], by_protocol: [], by_status: [], errors: [], heatmap: [],
};

const usageTrends: OperatorUsageAnalysisTrends = {
  from_created_at: usageAnalysis.from_created_at,
  to_created_at: usageAnalysis.to_created_at,
  granularity: usageAnalysis.granularity,
  time_zone: usageAnalysis.time_zone,
  p95_is_approximate: true,
  p95_method: 'fixed_histogram_upper_bound_capped_60000ms',
  summary: usageAnalysis.summary,
  time_series: usageAnalysis.time_series,
};

const monitoring: OperatorMonitoringSnapshot = {
  contract_version: 'v1', generated_at: now, scope: 'tenant', tenant_external_id: tenant,
  from_created_at: bucketStart, to_created_at: now, granularity: 'hour',
  latency_is_approximate: true, latency_method: 'fixed_histogram_upper_bound_capped_60000ms',
  summary: { requests: 7, successful_requests: 6, failed_requests: 1, avg_duration_ms: 180, p95_duration_ms: 420, costs: [{ currency: 'USD', cost: '0.007' }] },
  freshness: { latest_terminal_created_at: now, age_millis: 0 },
  health: { version: 'upstream_breaker_v1', status: 'unknown', observed_at: now },
  top_upstream_models: [],
};

const drilledRequest: RequestView = {
  request_id: 'dddddddd-dddd-4ddd-8ddd-dddddddddddd', created_at: bucketStart + 1000, completed_at: bucketStart + 1180,
  protocol: 'openai', model: 'drilled-model', status_code: 200, duration_ms: 180,
  input_tokens: 12, cached_input_tokens: 2, cache_write_tokens: 1, output_tokens: 4,
  cost: '0.001', currency: 'USD', error_code: null,
  credential_identity: { tenant_external_id: tenant, key_id: sessionKey, key_alias: 'Codex credential', principal_external_id: 'Codex user' },
  ...(requestSession ? { session_context: { session_id: realSession, association: 'confirmed' as const,
    session_name: 'Named Codex conversation', task_kind: 'interactive', agent_id: 'codex', semantics_source: 'declared',
    ...(threadSession ? { captured: { thread_id: explicitThread, source: 'header:thread-id', declared_id: null,
      client_session_id: '55555555-5555-4555-8555-555555555555', parent_thread_id: null } } : {}),
  } } : {}),
};
const drilledRequestDetail: RequestDetail = { ...drilledRequest, request_body: { model: drilledRequest.model }, response_body: { id: 'fixture-response' }, archive_complete: true };

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const source = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
  const url = new URL(source, location.origin);
  if (new Headers(init?.headers).has('Authorization')) throw new Error('Operator fixture received an authorization header');
  if (url.pathname === '/ui-assets/operator-login-mode') return Response.json({ unified: true, operator_origin: location.origin });
  if (url.pathname === '/operator/auth/session') return Response.json({ ...operatorFixtureSession, session_epoch: currentSessionEpoch() });
  if (url.pathname === '/operator/auth/logout' && init?.method === 'POST') return new Response(null, { status: 204 });
  const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
  window.overviewDrilldownFixture.calls.push(`${method} ${url.pathname}${url.search}`);
  if (url.pathname === '/internal/v1/request-events') return new Response(new ReadableStream({
    start(controller) { controller.enqueue(new TextEncoder().encode(': fixture connected\n\n')); },
  }), { headers: { 'Content-Type': 'text/event-stream' } });
  if (url.pathname === '/internal/v1/tenants') {
    const epoch = currentSessionEpoch();
    const tenantResponse = (allowed: string[]) => Response.json(allowed.map(external_id => ({ external_id })), { headers: { 'x-mtc-operator-session-epoch': epoch } });
    const tenants = [tenant, ...(new URLSearchParams(location.search).has('filter-state') ? ['second-tenant'] : [])];
    if (holdReloadAuth) {
      window.overviewDrilldownFixture.authPending = true;
      return new Promise<Response>(resolve => {
        window.overviewDrilldownFixture.releaseTenants = (allowed = tenants, status = 200) => {
          window.overviewDrilldownFixture.authPending = false;
          resolve(status === 200 ? tenantResponse(allowed)
            : json({ error: { message: 'synthetic scope denied' } }, status));
        };
      });
    }
    return tenantResponse(tenants);
  }
  if (url.pathname === '/internal/v1/plugins') {
    if (lateExtension) await new Promise<void>(resolve => window.addEventListener('release-directory', () => resolve(), { once: true }));
    return Response.json(lateExtension ? [{
      id: 'activity', version: '1.0.0', contributions: {
        service_data: [{ id: 'summary' }],
        operator_ui: [{ id: 'summary', slot: 'operator.page.before', target_route: 'requests', label: 'Late summary',
          renderer: 'typed_data_v1', icon: 'activity', data_endpoint: 'summary' }],
      },
    }] : [], { headers: { 'x-mtc-operator-session-epoch': currentSessionEpoch() } });
  }
  if (url.pathname === '/internal/v1/plugins/activity/data/summary') return json({ partial: false, data: {}, provenance: { origin: 'fixture', fetched_at: now } });
  if (url.pathname === '/internal/v1/usage-analysis/trends') return json(usageTrends);
  if (url.pathname === '/internal/v1/usage-analysis') return json(usageAnalysis);
  if (url.pathname === '/internal/v1/monitoring-snapshot') return json(monitoring);
  if (url.pathname === '/internal/v1/requests' && method === 'GET') return json([drilledRequest]);
  if (url.pathname === `/internal/v1/requests/${drilledRequest.request_id}` && method === 'GET') return json(drilledRequestDetail);
  if (url.pathname === '/internal/v1/upstreams') {
    if (lateExtension) await new Promise<void>(resolve => init?.signal?.addEventListener('abort', () => {
      window.overviewDrilldownFixture.calls.push('abort upstreams');
      resolve();
    }, { once: true }));
    return json([]);
  }
  if (url.pathname === '/internal/v1/keys') return json([]);
  if (url.pathname === '/internal/v1/filter-presets') return json({ named: [], recent: [] });
  if (url.pathname === '/internal/v1/sessions' || url.pathname === '/internal/v1/sessions/summaries') return json({
    generated_at: now, next_cursor: null,
    sessions: [...(initialSessions && url.pathname === '/internal/v1/sessions' ? [{
      session_id: `unlinked:${sessionKey}`, session_name: null, cluster_id: null,
      key_id: sessionKey, key_alias: 'Codex credential', unlinked: true,
      last_activity_at: now, model: 'drilled-model', protocol: 'openai', last_status: 'success',
      active_requests: 0, requests: 7, errors: 0, input_tokens: 84, output_tokens: 28, costs: [],
      avg_duration_ms: 180, archived_only_requests: 0, archived_only_errors: 0,
      archived_only_input_tokens: 0, archived_only_output_tokens: 0, archived_only_avg_duration_ms: null,
    }] : []), {
      session_id: realSession, session_name: 'Named Codex conversation', cluster_id: realSession,
      key_id: sessionKey, key_alias: 'Codex credential', unlinked: false,
      last_activity_at: now, model: 'drilled-model', protocol: 'openai', last_status: 'success',
      active_requests: 0, requests: 7, errors: 0, input_tokens: 84, output_tokens: 28, costs: [],
      avg_duration_ms: 180, archived_only_requests: 0, archived_only_errors: 0,
      archived_only_input_tokens: 0, archived_only_output_tokens: 0, archived_only_avg_duration_ms: null,
    }],
  });
  if (url.pathname === `/internal/v1/sessions/${realSession}`) return json({
    session_id: realSession, cluster_id: realSession, unlinked: false,
    requests: [{ ...drilledRequest, source: 'live', provenance: 'native', unlinked: false,
      ...(requestSession ? { request_id: 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee', created_at: now } : {}),
      ...(threadSession ? { structure: { session_id: '55555555-5555-4555-8555-555555555555' },
        execution: { labels: { mtc_session_identity_source: 'body:prompt_cache_key' } } } : {}),
      session_context: { session_id: realSession, association: 'confirmed', session_name: 'Named Codex conversation', task_kind: 'interactive', agent_id: 'codex', semantics_source: 'declared' } }],
    edges: [], has_more: requestSession,
    next_cursor: requestSession ? { before_request_id: 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee', before_created_at: now } : null,
    edges_truncated: false,
  });
  if (threadSession && url.pathname === '/internal/v1/sessions/resolve' && method === 'POST') {
    const body = JSON.parse(String(init?.body));
    if (body.key_id !== sessionKey || body.tenant_external_id !== tenant || body.usage_only !== true
      || JSON.stringify(body.explicit_session_ids) !== JSON.stringify([explicitThread])) return json({}, 400);
    return json({ sessions: [], thread_usage: [{ key_id: sessionKey, explicit_session_id: explicitThread,
      clusters: 11, observed_requests: 12, requests: 11, last_activity_at: drilledRequest.created_at,
      input_tokens: 132, output_tokens: 44, cached_input_tokens: 22, cache_write_tokens: 11 }] });
  }
  if (url.pathname.endsWith('/semantic-view')) {
    if (url.searchParams.has('parts_cursor')) return json({ manifest_revision: '1', instance_id: 'checklist-answer', role: 'assistant', next_cursor: null,
      parts: [{ part_index: 0, kind: 'text', fields: [{ name: 'text', format: 'text', content_cursor: 'checklist-text' }] }] });
    if (url.searchParams.has('content_cursor')) return new Response(JSON.stringify({ manifest_revision: '1', instance_id: 'checklist-answer', part_index: 0, field: 'text', format: 'text', byte_offset: 0,
      text: 'The checklist is ready for review.', next_cursor: null, complete: true }) + '\n', { headers: { 'content-type': 'application/x-ndjson' } });
    if (url.searchParams.has('atom_cursor')) return json({ role: 'assistant', parts: [{ kind: 'text', text: 'The checklist is ready for review.' }] });
    if (pendingFirstRead) {
      pendingFirstRead = false;
      return json({ status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
        coverage: { observed_terminal: true, projection_state: 'partial', gaps: ['semantic_publication_pending'], omissions: [] } });
    }
    return json({ status: 'published', manifest_revision: '1',
      coverage: { observed_terminal: true, projection_state: 'complete', gaps: [], omissions: [] },
      instances: [{ instance_id: 'checklist-answer', request_id: url.pathname.split('/').at(-2), branch_id: null,
        ordinal: 1, role: 'assistant', atom_hash: 'a'.repeat(64), node_hash: 'b'.repeat(64), origin: 'return', terminal_state: 'complete', atom_cursor: 'fixture-signed-atom' }], next_cursor: null });
  }
  if (url.pathname === `/internal/v1/sessions/${realSession}/relationships`) return json({ relationships: [] });
  if (url.pathname === `/internal/v1/sessions/${realSession}/title`) return json({ title: 'Named Codex conversation', state: 'ready', error_code: null, updated_at: now, source: 'manual', revision: 1 });
  if (url.pathname === `/internal/v1/sessions/${realSession}/requests/${drilledRequest.request_id}/context`) return json({
    contract_version: 'session_context_v1', representation: 'semantic_context', session_id: realSession,
    request_id: drilledRequest.request_id, items: [], next_cursor: null,
  });
  if (url.pathname === `/internal/v1/sessions/${realSession}/requests/${drilledRequest.request_id}/dialogue`) return json({
    contract_version: 'session_dialogue_v1', representation: 'session_body', session_id: realSession,
    request_id: drilledRequest.request_id, turns: [
      { role: 'user', origin: 'request', parts: [{ part_index: 0, kind: 'text', text: 'Review the deployment checklist.', media_type: null, byte_length: null, call_id: null, tool_call_id: null }] },
      { role: 'assistant', origin: 'return', parts: [{ part_index: 0, kind: 'text', text: 'The checklist is ready for review.', media_type: null, byte_length: null, call_id: null, tool_call_id: null }] },
    ],
  });
  if (url.pathname === '/internal/v1/requests/query' && method === 'POST') {
    const body = JSON.parse(String(init?.body ?? '{}'));
    window.overviewDrilldownFixture.requestQueryBodies.push(body);
    if (threadSession && body.ast?.conditions?.some((item: { field: string }) => item.field === 'client_session_id')) {
      const requests = [drilledRequest, ...Array.from({ length: 11 }, (_, i) => ({
        ...drilledRequest, request_id: `aaaaaaaa-aaaa-4aaa-8aaa-${String(11 - i).padStart(12, '0')}`,
        session_context: { ...drilledRequest.session_context, session_id: i === 10 ? realSession
          : `bbbbbbbb-bbbb-4bbb-8bbb-${String(10 - i).padStart(12, '0')}` },
      }))];
      return body.before_id ? json({ requests: requests.slice(1), next_cursor: null })
        : json({ requests: [drilledRequest], next_cursor: { before_id: drilledRequest.request_id, before_created_at: drilledRequest.created_at } });
    }
    if (window.overviewDrilldownFixture.holdNextQuery) {
      window.overviewDrilldownFixture.holdNextQuery = false;
      return new Promise<Response>(resolve => {
        // Deliberately complete after abort to verify the consumer's scope fence.
        window.overviewDrilldownFixture.releaseLateQuery = failed => resolve(failed
          ? json({ error: { message: 'stale-scope-error' } }, 503)
          : json({ requests: [{ ...drilledRequest, model: 'stale-scope-row' }], next_cursor: null }));
      });
    }
    const filtered = Array.isArray(body.ast?.conditions) && body.ast.conditions.length > 0;
    return json({ requests: filtered ? [drilledRequest] : [], next_cursor: null });
  }
  return json({ error: { message: `Unexpected fixture endpoint: ${url.pathname}` } }, 404);
};

function Fixture() {
  const [route, setRoute] = useState<OperatorRouteKey>(initialSessions ? 'sessions' : initialRequests ? 'requests' : usageSessions ? 'usage' : 'overview');
  window.overviewDrilldownFixture.openRequests = () => setRoute('requests');
  window.overviewDrilldownFixture.openAccess = () => setRoute('system-settings');
  window.overviewDrilldownFixture.openOverview = () => setRoute(usageSessions ? 'usage' : 'overview');
  useEffect(() => { window.overviewDrilldownFixture.route = route; }, [route]);
  return <>
    <output data-fixture-route={route}>{route}</output>
    <Operator route={route} onRouteChange={setRoute} embedded showNavigation={false} />
  </>;
}

localStorage.setItem('mtc.operator.service-credential.v1', credential);
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><AppBootstrap><Fixture /></AppBootstrap></MtcFluentProvider></I18nProvider>);
