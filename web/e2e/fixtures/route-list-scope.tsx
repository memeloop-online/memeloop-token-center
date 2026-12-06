import { useMemo, useState } from 'react';
import { RequestTable } from '../../src/components';
import type { RequestView } from '../../src/types';
import { createRoot } from 'react-dom/client';
import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { RoutesPage } from '../../src/operator/pages/ManagementPages';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';

declare global { interface Window {
  routeListWrites: number;
  tableScale: { count: number; kind: string; startedAt: number; pageReads: number; longTasks: number; longTaskMs: number; longestTaskMs: number };
} }
window.routeListWrites = 0;
const params = new URLSearchParams(location.search);
const size = Number(params.get('scale'));
const scale = Number.isSafeInteger(size) && size > 0 ? size : 0;
const requestMode = params.get('kind') === 'requests';
window.tableScale = { count: scale, kind: requestMode ? 'requests' : 'routes', startedAt: performance.now(), pageReads: 0, longTasks: 0, longTaskMs: 0, longestTaskMs: 0 };
if (PerformanceObserver.supportedEntryTypes.includes('longtask')) new PerformanceObserver(list => {
  for (const entry of list.getEntries()) { window.tableScale.longTasks++; window.tableScale.longTaskMs += entry.duration; window.tableScale.longestTaskMs = Math.max(window.tableScale.longestTaskMs, entry.duration); }
}).observe({ type: 'longtask', buffered: true });
const scaleId = (index: number) => `00000000-0000-4000-8000-${index.toString(16).padStart(12, '0')}`;
const scaleName = (index: number) => `Scale model ${String(index).padStart(6, '0')}`;
const accounts = ['personal', 'team'].map((id, index) => ({ id, tenant_external_id: 'fixture', name: id === 'personal' ? 'Kimi personal account' : 'Kimi team account', driver: 'kimi-oauth', status: 'active', config: {}, credential_generation: 1, created_at: 4 - index, updated_at: 4 }));
accounts.push(
  { ...accounts[0], id: '11111111-1111-4111-8111-111111111111', created_at: 2, name: 'Shared subscription', config: { base_url: 'https://kimi.example.invalid' } },
  { ...accounts[0], id: '22222222-2222-4222-8222-222222222222', created_at: 1, name: 'Shared subscription', driver: 'http-json', config: { base_url: 'https://provider.example.invalid' } },
);
const groups = [
  { id: 'kimi-group', tenant_external_id: 'fixture', name: 'Kimi 模型组', member_ids: ['personal', 'team'], member_count: 2, created_at: 1, updated_at: 1 },
  { id: 'excluded-group', tenant_external_id: 'fixture', name: '团队排除组', member_ids: ['team'], member_count: 1, created_at: 1, updated_at: 1 },
];
const common = { tenant_external_id: 'fixture', upstream_model: 'kimi-k2.5', protocol: 'openai', enabled: true, priority: 1, grant_revision: 1, created_at: 1, updated_at: 1, upstream_account_ids: [], route_group_ids: [] };
const routes = [
  { ...common, id: 'group-only', public_model: 'Kimi group-only', included_provider_group_ids: ['kimi-group'], candidate_upstream_account_ids: ['personal', 'team'] },
  { ...common, id: 'mixed', public_model: 'Kimi mixed', upstream_account_ids: ['personal'], included_provider_group_ids: ['kimi-group'], excluded_provider_group_ids: ['excluded-group'], candidate_upstream_account_ids: ['personal'] },
  { ...common, id: 'empty', public_model: 'Kimi empty', included_provider_group_ids: ['kimi-group'], excluded_provider_group_ids: ['kimi-group'], candidate_upstream_account_ids: [] },
  { ...common, id: 'unknown', public_model: 'Kimi unknown', included_provider_group_ids: ['missing-group'] },
  { ...common, id: 'direct', public_model: 'Kimi direct', upstream_account_ids: ['personal'], candidate_upstream_account_ids: ['personal'] },
  { ...common, id: 'duplicate-kimi', public_model: 'terra-model-7770', upstream_account_ids: ['11111111-1111-4111-8111-111111111111'], candidate_upstream_account_ids: ['11111111-1111-4111-8111-111111111111'] },
  { ...common, id: 'duplicate-other', public_model: 'terra-model-other', upstream_account_ids: ['22222222-2222-4222-8222-222222222222'], candidate_upstream_account_ids: ['22222222-2222-4222-8222-222222222222'] },
  { ...common, id: 'missing-source', public_model: 'Missing source', upstream_account_ids: ['33333333-3333-4333-8333-333333333333'], candidate_upstream_account_ids: ['33333333-3333-4333-8333-333333333333'] },
].map((route, index, rows) => ({ ...route, created_at: rows.length - index, updated_at: rows.length }));
const scaleRoutes = Array.from({ length: scale }, (_, index) => ({ ...common, id: scaleId(index), public_model: scaleName(index), created_at: scale - index, priority: index % 7, upstream_account_ids: [index % 2 ? 'personal' : 'team'], candidate_upstream_account_ids: ['personal', 'team'] }));
window.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
  const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
  if (method !== 'GET') { window.routeListWrites++; throw new Error('Route list fixture is read-only'); }
  if (scale && url.pathname === '/internal/v1/model-routes') {
    if (url.searchParams.get('tenant_external_id') !== 'fixture') throw new Error('Scale route scope mismatch');
    const before = url.searchParams.get('before_created_at');
    const offset = before === null ? 0 : scale - Number(before) + 1;
    if (before !== null && url.searchParams.get('before_id') !== scaleId(offset - 1)) throw new Error('Scale route cursor mismatch');
    const limit = Number(url.searchParams.get('limit') ?? '100');
    window.tableScale.pageReads++;
    return Response.json(scaleRoutes.slice(offset, offset + limit));
  }
  if (scale && (url.pathname === '/internal/v1/keys' || url.pathname === '/internal/v1/upstream-models')) {
    if (url.searchParams.get('tenant_external_id') !== 'fixture') throw new Error('Scale editor scope mismatch');
    return Response.json(url.pathname.endsWith('/keys') ? [] : {
      data: [{ id: 'kimi-k2.5', protocol: 'openai', supported_account_count: 1, eligible_account_count: 1, complete_coverage: true }],
      eligible_account_count: 1, unknown_account_count: 0, stale_account_count: 0,
    });
  }
  const values: Record<string, unknown> = { '/internal/v1/upstreams': accounts, '/internal/v1/provider-types': [{ id: 'kimi-oauth', display_name: 'Kimi Coding', protocols: ['openai'] }, { id: 'http-json', display_name: 'Other provider', protocols: ['openai'] }], '/internal/v1/model-routes': routes, '/internal/v1/provider-groups': groups, '/internal/v1/route-groups': [], '/internal/v1/plugins/group-routing-strategies': [] };
  if (!(url.pathname in values)) throw new Error(`Unexpected route list read: ${url.pathname}`);
  return new Response(JSON.stringify(values[url.pathname]), { headers: { 'Content-Type': 'application/json' } });
};
function ScaleRequests() {
  const [selected, setSelected] = useState('');
  const rows = useMemo<RequestView[]>(() => scaleRoutes.map((route, index) => ({
    request_id: route.id, model: route.public_model, created_at: 1_700_000_000_000 + index,
    protocol: 'openai', status_code: 200, duration_ms: 500, first_output_ms: 100, generation_duration_ms: 400,
    input_tokens: index, output_tokens: 20, cost: '0.001', currency: 'USD', error_code: null,
    archive_state: 'bound', usage_basis: 'provider_reported',
  })), []);
  return <><RequestTable requests={rows} onSelect={request => setSelected(request.request_id)} /><output data-table-selection>{selected}</output></>;
}
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><main style={{ padding: 16 }}><button type="button" data-tooltip-keyboard-anchor>Keyboard traversal anchor</button>{requestMode ? <ScaleRequests /> : <RoutesPage token="mock" tenant="fixture" />}</main></MtcFluentProvider></I18nProvider>);
