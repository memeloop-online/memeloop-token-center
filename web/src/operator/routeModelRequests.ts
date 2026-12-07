import type { ModelRouteView } from '../types.js';

export interface ModelRequestCounts {
  authority: string;
  tenant_external_id: string | null;
  from_created_at: number;
  to_created_at: number;
  dimension: string;
  coverage: string;
  coverage_reason: string;
  as_of: number | null;
  missing_model_requests: number | null;
  observed_model_counts: Array<{ tenant_id: string; model: string; requests: number | null }>;
}

/** Adjacent displayed local midnights, including 23/25-hour DST days. */
export function modelRequestDay(now = new Date()) {
  const start = new Date(now); start.setHours(0, 0, 0, 0);
  const next = new Date(start); next.setDate(next.getDate() + 1);
  return { from: start.getTime(), to: next.getTime() - 1 };
}

export function indexModelRequestCounts(response: ModelRequestCounts, tenant: string, day: ReturnType<typeof modelRequestDay>) {
  if (response.authority !== 'native_admission_snapshot' || response.dimension !== 'tenant_model'
    || response.tenant_external_id !== (tenant || null)
    || response.from_created_at !== day.from || response.to_created_at !== day.to
    || !Array.isArray(response.observed_model_counts)) throw new Error('Model request count scope mismatch');
  const complete = response.coverage === 'complete';
  const counts = new Map<string, Map<string, number | null>>();
  for (const row of response.observed_model_counts) {
    if (!row || typeof row.tenant_id !== 'string' || !row.tenant_id || typeof row.model !== 'string'
      || (row.requests !== null && (!Number.isSafeInteger(row.requests) || row.requests < 0))) throw new Error('Invalid model request count');
    const models = counts.get(row.tenant_id) ?? new Map<string, number | null>();
    if (models.has(row.model)) throw new Error('Duplicate model request count');
    models.set(row.model, complete ? row.requests : null);
    counts.set(row.tenant_id, models);
  }
  return { counts, missing: complete && response.missing_model_requests === 0 ? 0 : null, asOf: response.as_of };
}

/** Counts describe the admission model, shared by its routes; never infer a route-specific count. */
export function routeModelRequestCount(index: ReturnType<typeof indexModelRequestCounts> | undefined, route: Pick<ModelRouteView, 'tenant_id' | 'public_model'>): number | null {
  if (!index || !route.tenant_id) return null;
  const models = index.counts.get(route.tenant_id);
  return models?.has(route.public_model) ? models.get(route.public_model)! : index.missing;
}
