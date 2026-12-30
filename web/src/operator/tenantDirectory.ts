import { apiResponse } from '../api';
import { controlListPages, controlListPageSize } from '../controlListPages';
import type { TenantManagementView, TenantView } from '../types';

export class OperatorSessionChangedError extends Error {}
export const managementPath = '/internal/v1/tenant-management';
export type ActiveDirectory = '/internal/v1/tenants' | `${typeof managementPath}?active_only=true`;
export type TenantPosition = { after?: string[]; exact?: never } | { exact: string; after?: never };
export type TenantPage<T extends TenantView> = { rows: T[]; position: TenantPosition; next?: string };

type ReadOptions = {
  epoch: string;
  token: string;
  signal: AbortSignal;
  failure: string;
};

export async function readTenantPage(
  source: typeof managementPath, position: TenantPosition, options: ReadOptions,
): Promise<TenantPage<TenantManagementView>>;
export async function readTenantPage(
  source: ActiveDirectory, position: TenantPosition, options: ReadOptions,
): Promise<TenantPage<TenantView>>;
export async function readTenantPage(
  source: ActiveDirectory | typeof managementPath, position: TenantPosition,
  { epoch, token, signal, failure }: ReadOptions,
): Promise<TenantPage<TenantView>> {
  const url = new URL(source, 'https://control.invalid');
  const cursor = position.after?.at(-1);
  if (position.exact !== undefined) url.searchParams.set('external_id', position.exact);
  else if (cursor) url.searchParams.set('after_external_id', cursor);
  const activeOnly = url.searchParams.has('active_only');
  const managed = url.pathname === managementPath;
  // Keep the original 101-row atomic discovery. Explicit navigation never prefetches.
  const budget = source !== managementPath && !cursor ? 2 : 1;
  const rows: TenantView[] = [];
  let pages = 0;
  const read = async (path: string) => {
    const response = await apiResponse<TenantView[]>(path, token, { signal });
    signal.throwIfAborted();
    if (response.headers.get('x-mtc-operator-session-epoch') !== epoch) throw new OperatorSessionChangedError();
    const values = response.data;
    if (!Array.isArray(values) || values.some(row => !row || typeof row.external_id !== 'string'
      || !row.external_id.trim() || (managed && (!('status' in row) || (row.status !== 'active' && row.status !== 'archived'))))
      || (position.exact !== undefined && (values.length > 1 || values.some(row => row.external_id !== position.exact)))) {
      throw new Error(failure);
    }
    return values;
  };
  const allowed = (row: TenantView) => !activeOnly || ('status' in row && row.status === 'active');
  const path = `${url.pathname}${url.search}`;
  if (position.exact !== undefined) return { rows: (await read(path)).filter(allowed), position };
  for await (const page of controlListPages(path, signal, read, failure)) {
    rows.push(...page.filter(allowed));
    if (++pages === budget) {
      const next = page.length === controlListPageSize ? page.at(-1)!.external_id : undefined;
      if (next && position.after?.includes(next)) throw new Error(failure);
      return { rows, position, next };
    }
  }
  return { rows, position };
}
