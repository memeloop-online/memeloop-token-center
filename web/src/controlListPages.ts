/** Public control-list keysets share a 100-row server page boundary. */
export const controlListPageSize = 100;

type CursorRow = { external_id?: string; id?: string; service_id?: string; created_at?: number };
type Cursor = { id: string; createdAt?: number };

function compareUtf8(left: string, right: string) {
  const a = new TextEncoder().encode(left);
  const b = new TextEncoder().encode(right);
  for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
    if (a[index] !== b[index]) return a[index]! - b[index]!;
  }
  return a.length - b.length;
}

/** Visit bounded pages; callers can stop after the first page or a focused match. */
export async function* controlListPages<T extends CursorRow>(
  path: string,
  signal: AbortSignal,
  fetchPage: (path: string, signal: AbortSignal) => Promise<T[]>,
  incompleteMessage: string,
): AsyncGenerator<T[]> {
  const url = new URL(path, 'https://control.invalid');
  const tenants = url.pathname === '/internal/v1/tenants' || url.pathname === '/internal/v1/tenant-management';
  const services = url.pathname === '/internal/v1/service-tokens';
  if (!tenants && !services && url.pathname !== '/internal/v1/model-routes' && url.pathname !== '/internal/v1/upstreams') {
    throw new Error(incompleteMessage);
  }
  const query = url.searchParams;
  query.set('limit', String(controlListPageSize));
  let previous: Cursor | undefined;
  const tenantAnchors = new Set<string>();
  if (tenants && query.has('after_external_id')) tenantAnchors.add(query.get('after_external_id')!);
  if (!tenants && (query.has('before_id') || query.has('before_created_at'))) {
    const id = query.get('before_id');
    const createdAt = Number(query.get('before_created_at'));
    if (!id || !query.has('before_created_at') || !Number.isSafeInteger(createdAt)) throw new Error(incompleteMessage);
    previous = { id, createdAt };
  }
  for (;;) {
    signal.throwIfAborted();
    const page = await fetchPage(`${url.pathname}?${query}`, signal);
    signal.throwIfAborted();
    if (page.length > controlListPageSize) throw new Error(incompleteMessage);
    if (page.length === 0) return;
    for (const row of page) {
      const id = tenants ? row.external_id : services ? row.service_id : row.id;
      const createdAt = tenants ? undefined : row.created_at;
      if (typeof id !== 'string' || !id || (!tenants && !Number.isSafeInteger(createdAt))) throw new Error(incompleteMessage);
      // Tenant ordering follows the database locale; its text cursor is opaque.
      if (tenants ? tenantAnchors.has(id) : previous && (createdAt! > previous.createdAt!
        || (createdAt === previous.createdAt && compareUtf8(id, previous.id) >= 0))) {
        throw new Error(incompleteMessage);
      }
      if (tenants) tenantAnchors.add(id);
      previous = { id, createdAt };
    }
    yield page;
    if (page.length < controlListPageSize) return;
    if (tenants) query.set('after_external_id', previous!.id);
    else {
      query.set('before_created_at', String(previous!.createdAt));
      query.set('before_id', previous!.id);
    }
  }
}

/** Explicit complete-directory reads publish only after every page succeeds. */
export async function loadAllControlPages<T extends CursorRow>(
  path: string,
  signal: AbortSignal,
  fetchPage: (path: string, signal: AbortSignal) => Promise<T[]>,
  incompleteMessage: string,
): Promise<T[]> {
  const rows: T[] = [];
  for await (const page of controlListPages(path, signal, fetchPage, incompleteMessage)) rows.push(...page);
  return rows;
}
