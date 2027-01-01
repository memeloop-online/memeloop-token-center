import { createRoot } from 'react-dom/client';
import { useState } from 'react';

import { Shell } from '../../src/components';
import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { OverviewPage } from '../../src/operator/pages/OperatorPages';
import type { OperatorMonitoringSnapshot, OperatorUsageAnalysisTrends, RequestView, TypedFilterAst, UsageAnalysisMetrics } from '../../src/types';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/styles/metrics.css';
import '../../src/styles/request-table.css';
import '../../src/operator/operator.css';

type FixtureTenant = 'tenant-alpha' | 'tenant-beta';

declare global {
  interface Window {
    overviewFixture: {
      calls: string[];
      delayedTenantResponsePending: boolean;
      delayedTenantResponseReleased: boolean;
      drilldowns: TypedFilterAst[];
      releaseDelayedTenantResponse: () => void;
    };
  }
}

const alpha: FixtureTenant = 'tenant-alpha';
const beta: FixtureTenant = 'tenant-beta';
const now = Date.UTC(2026, 8, 8, 12, 0, 0);

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } });
}

function metrics(requests: number, success: number, failed: number): UsageAnalysisMetrics {
  return {
    requests, success, failed, input_tokens: requests * 12, output_tokens: requests * 4,
    cached_input_tokens: requests * 2, cache_write_tokens: requests, generation_units: 0,
    avg_duration_ms: 180, p95_duration_ms: 420, costs: [{ currency: 'USD', cost: (requests / 1000).toFixed(3) }],
  };
}

function usageTrends(tenant: FixtureTenant): OperatorUsageAnalysisTrends {
  const start = now - 2 * 3_600_000;
  const points = tenant === alpha
    ? [metrics(8, 7, 1), metrics(11, 10, 1), metrics(13, 11, 2)]
    : [metrics(3, 3, 0), metrics(5, 4, 1), metrics(9, 8, 1)];
  const withoutCostSeries = new URLSearchParams(location.search).has('without-cost-series');
  const summary = metrics(points.reduce((total, point) => total + point.requests, 0), points.reduce((total, point) => total + point.success, 0), points.reduce((total, point) => total + point.failed, 0));
  return {
    from_created_at: now - 86_400_000, to_created_at: now, granularity: 'hour', time_zone: 'UTC',
    p95_is_approximate: true, p95_method: 'fixed_histogram_upper_bound_capped_60000ms',
    summary: { ...summary, costs: withoutCostSeries ? [] : summary.costs },
    time_series: points.map((point, index) => ({ ...point, costs: withoutCostSeries ? [] : point.costs, bucket_start: start + index * 3_600_000 })),
  };
}

function monitoring(tenant: FixtureTenant): OperatorMonitoringSnapshot {
  const summary = tenant === alpha ? { requests: 32, successful_requests: 28, failed_requests: 4 } : { requests: 17, successful_requests: 15, failed_requests: 2 };
  return {
    contract_version: 'v1', generated_at: now, scope: 'tenant', tenant_external_id: tenant,
    from_created_at: now - 86_400_000, to_created_at: now, granularity: 'hour',
    latency_is_approximate: true, latency_method: 'fixed_histogram_upper_bound_capped_60000ms',
    summary: { ...summary, avg_duration_ms: 180, p95_duration_ms: 420, total_tokens: 12_345, cache_rate: 0.5, costs: [{ currency: 'USD', cost: '0.017' }] },
    freshness: { latest_terminal_created_at: now, age_millis: 0 },
    health: { version: 'upstream_breaker_v1', status: 'unknown', observed_at: now },
    top_upstream_models: [],
  };
}

function requests(tenant: FixtureTenant): RequestView[] {
  return [{
    request_id: tenant === alpha ? 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa' : 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
    created_at: now, completed_at: now + 180, protocol: 'openai',
    model: tenant === alpha ? 'alpha-stale-model' : 'beta-current-model', status_code: 200, duration_ms: 180,
    credential_identity: { tenant_external_id: tenant, key_id: 'key', key_alias: 'Test', principal_external_id: 'owner' },
    session_context: { association: 'confirmed', session_id: `${tenant}-session`, session_name: 'Research', task_kind: null, agent_id: null, semantics_source: null },
    input_tokens: 12, cached_input_tokens: 2, cache_write_tokens: 1, output_tokens: 4, cost: '0.001', currency: 'USD', error_code: null,
  }];
}

let releaseDelayedTenantResponse: (() => void) | undefined;
window.overviewFixture = {
  calls: [],
  delayedTenantResponsePending: false,
  delayedTenantResponseReleased: false,
  drilldowns: [],
  releaseDelayedTenantResponse: () => {
    releaseDelayedTenantResponse?.();
    releaseDelayedTenantResponse = undefined;
    window.overviewFixture.delayedTenantResponsePending = false;
    window.overviewFixture.delayedTenantResponseReleased = true;
  },
};

globalThis.fetch = async (input: RequestInfo | URL) => {
  const source = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
  const url = new URL(source, location.origin);
  const tenant = url.searchParams.get('tenant_external_id') as FixtureTenant | null;
  window.overviewFixture.calls.push(`GET ${url.pathname}${url.search}`);
  if (!tenant || (tenant !== alpha && tenant !== beta)) return json({ error: { message: 'unexpected fixture scope' } }, 400);
  if (url.pathname === '/internal/v1/requests') {
    if (tenant === alpha) {
      window.overviewFixture.delayedTenantResponsePending = true;
      return new Promise<Response>((resolve) => { releaseDelayedTenantResponse = () => resolve(json(requests(alpha))); });
    }
    return json(requests(beta));
  }
  if (url.pathname === '/internal/v1/monitoring-snapshot') {
    if (tenant === alpha) return json({ error: { message: 'Monitoring fixture unavailable' } }, 503);
    return json(monitoring(beta));
  }
  if (url.pathname === '/internal/v1/usage-analysis/trends') return json(usageTrends(tenant));
  if (url.pathname === '/internal/v1/usage-analysis') {
    if (tenant === alpha) return new Promise<Response>(() => undefined);
    return json({ error: { message: 'Complete usage analysis fixture unavailable' } }, 500);
  }
  return json({ error: { message: 'unexpected fixture endpoint' } }, 404);
};

function Fixture() {
  const [tenant, setTenant] = useState<FixtureTenant>(alpha);
  return <Shell operator>
    <div className="hero compact">
      <div><span className="eyebrow">Fixture</span><h1>Operator overview</h1></div>
      <button type="button" className="secondary" data-fixture-tenant-switch onClick={() => setTenant((current) => current === alpha ? beta : alpha)}>Switch tenant</button>
    </div>
    <output data-fixture-tenant={tenant}>{tenant}</output>
    <OverviewPage token="mts_overview_fixture" tenant={tenant} onNavigate={() => undefined} onRequestDrilldown={(ast) => window.overviewFixture.drilldowns.push(ast)} onOpenUsageSession={() => undefined} onOpenRequest={() => undefined} onOpenSession={() => undefined} />
  </Shell>;
}

createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><Fixture /></MtcFluentProvider></I18nProvider>);
