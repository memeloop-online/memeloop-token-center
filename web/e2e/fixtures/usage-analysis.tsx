import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import { createRoot } from 'react-dom/client';

import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system/MtcFluentProvider';
import { UsageAnalysis } from '../../src/operator/UsageAnalysis';
import type { OperatorUsageAnalysis } from '../../src/types';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/styles/metrics.css';
import '../../src/operator/operator.css';

declare global {
  interface Window { usageAnalysisFixture: { calls: string[]; failSaves: boolean; holdProjection?: string; failProjection?: string; releaseProjection?: () => void; aborted: number; presets: { named: Array<{ name: string; ast: unknown; updated_at: number }>; recent: unknown[] } } }
}

const largeMetric = 1_250_000_000_000;
const metrics = {
  output_rate: { requests: 1_000, output_tokens: 125, duration_ms: 600_000 },
  requests: largeMetric,
  success: largeMetric,
  failed: largeMetric,
  input_tokens: 312_500_000_000,
  output_tokens: 312_500_000_000,
  cached_input_tokens: largeMetric,
  cache_write_tokens: largeMetric,
  generation_units: largeMetric,
  avg_duration_ms: 1200,
  p95_duration_ms: 2500,
  costs: [],
};

const analysis: OperatorUsageAnalysis = {
  from_created_at: 1_700_000_000_000,
  to_created_at: 1_700_086_400_000,
  granularity: 'day',
  time_zone: 'UTC',
  p95_is_approximate: true,
  p95_method: 'fixture',
  upstream_grouping: 'stable_account',
  summary: metrics,
  time_series: [{ ...metrics, bucket_start: 1_700_000_000_000 }],
  by_model: [],
  by_key: [],
  by_session: [],
  by_upstream: [],
  by_protocol: [],
  by_status: [],
  errors: [],
  heatmap: [],
};

const credentials = Array.from({ length: 101 }, (_, index) => ({
  alias: index === 0 ? 'client-a' : index === 100 ? 'late-client' : `client-${index}`,
  created_at: 2_000_000 - index,
  key_id: `00000000-0000-0000-0000-${String(index + 1).padStart(12, '0')}`,
}));

const fixtureParams = new URLSearchParams(location.search);
window.usageAnalysisFixture = { calls: [], failSaves: false, aborted: 0, holdProjection: fixtureParams.get('holdProjection') ?? undefined, failProjection: fixtureParams.get('failProjection') ?? undefined, presets: { named: [], recent: [] } };

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(typeof input === 'string' ? input : input.toString(), location.origin);
  window.usageAnalysisFixture.calls.push(`${url.pathname}${url.search}`);
  if (url.pathname === '/internal/v1/usage-analysis') {
    const projection = url.searchParams.get('projection');
    if (projection && window.usageAnalysisFixture.holdProjection === projection) await new Promise<void>((resolve, reject) => {
      const abort = () => { window.usageAnalysisFixture.aborted += 1; reject(new DOMException('Aborted', 'AbortError')); };
      init?.signal?.addEventListener('abort', abort, { once: true });
      window.usageAnalysisFixture.releaseProjection = () => { init?.signal?.removeEventListener('abort', abort); resolve(); };
    });
    if (projection && window.usageAnalysisFixture.failProjection === projection) return json({ error: { message: 'Projection failed' } }, 500);
    if (projection === 'output_rate') {
      const zero = { ...metrics, requests: 0, input_tokens: 0, output_tokens: 0, cached_input_tokens: 0, cache_write_tokens: 0, success: 0, failed: 0, generation_units: 0, avg_duration_ms: null, p95_duration_ms: null };
      return json({ ...analysis, summary: zero, time_series: [{ ...zero, bucket_start: analysis.time_series[0].bucket_start }] });
    }
    return json({ ...analysis, summary: { ...metrics, output_rate: undefined }, time_series: analysis.time_series.map(point => ({ ...point, output_rate: undefined })) });
  }
  if (url.pathname === '/internal/v1/keys') {
    const search = url.searchParams.get('search')?.toLowerCase() ?? '';
    const beforeCreatedAt = Number(url.searchParams.get('before_created_at') ?? Number.MAX_SAFE_INTEGER);
    const beforeId = url.searchParams.get('before_id') ?? 'ffffffff-ffff-ffff-ffff-ffffffffffff';
    const limit = Number(url.searchParams.get('limit') ?? 500);
    return json(credentials.filter((credential) => credential.alias.toLowerCase().includes(search) && (credential.created_at < beforeCreatedAt || (credential.created_at === beforeCreatedAt && credential.key_id < beforeId))).slice(0, limit));
  }
  if (url.pathname === '/internal/v1/filter-presets') {
    if (init?.method === 'POST' && window.usageAnalysisFixture.failSaves) return json({ error: { message: 'Preset storage failed' } }, 500);
    if (init?.method === 'POST' && init.body) {
      const body = JSON.parse(String(init.body)) as { name?: string; ast: unknown };
      if (body.name) window.usageAnalysisFixture.presets.named.push({ name: body.name, ast: body.ast, updated_at: Date.now() });
    }
    return json(window.usageAnalysisFixture.presets);
  }
  return json([]);
};

activateOperatorFixtureSession('mts_usage_fixture');
createRoot(document.getElementById('root')!).render(
  <I18nProvider><MtcFluentProvider><UsageAnalysis token="mts_usage_fixture" tenant="fixture-tenant" upstreams={[]} onOpenSession={() => undefined} /></MtcFluentProvider></I18nProvider>,
);
