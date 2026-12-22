import { controlListPages } from '../controlListPages.js';
import type { ModelRouteView } from '../types.js';

/** The same bounded keyset walk serves the complete grant catalog and focused route navigation. */
export async function loadModelRoutePages(
  tenant: string,
  signal: AbortSignal,
  fetchPage: (path: string, signal: AbortSignal) => Promise<ModelRouteView[]>,
  incompleteMessage: string,
  { focusRouteId, firstPageOnly = false, onPage }: {
    focusRouteId?: string;
    firstPageOnly?: boolean;
    onPage?: (routes: readonly ModelRouteView[]) => void;
  } = {},
) {
  const routes = new Map<string, ModelRouteView>();
  const query = new URLSearchParams();
  if (tenant) query.set('tenant_external_id', tenant);
  for await (const page of controlListPages(`/internal/v1/model-routes?${query}`, signal, fetchPage, incompleteMessage)) {
    for (const route of page) routes.set(route.id, route);
    onPage?.([...routes.values()]);
    if (firstPageOnly || (focusRouteId && page.some(route => route.id === focusRouteId))) break;
  }
  return [...routes.values()];
}
