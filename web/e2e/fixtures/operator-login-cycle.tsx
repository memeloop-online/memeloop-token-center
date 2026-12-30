import { createRoot } from 'react-dom/client';
import { api } from '../../src/api';
import { I18nProvider } from '../../src/i18n';
import { useOperatorScope } from '../../src/operator/hooks/useOperatorScope';
import { operatorFixtureSession } from '../support/operator-session-fixture';

type Action = 'refresh' | 'logout' | 'remount' | 'replace';
declare global {
  interface Window {
    loginCycleFixture: {
      calls: number;
      directories: string[];
      writeCalls: number;
      read: () => Promise<unknown>;
      write: () => Promise<unknown>;
      previousWrite: () => Promise<unknown>;
      mismatchedPages: boolean;
      publishedCounts: number[];
      pageCalls: Array<{ cursor: string | null; authorization: boolean; signal: AbortSignal | null }>;
      release: (status: number) => void;
      previousRelease: (status: number) => void;
      invoke: (action: Action) => void;
      state: { sessionKey: string; validated: boolean; status: string; cycle?: string; tenant: string; count: number };
    };
  }
}
const fixture = window.loginCycleFixture = {
  directories: [] as string[],
  read: async (): Promise<unknown> => {},
  calls: 0, writeCalls: 0, write: async (): Promise<unknown> => {}, previousWrite: async (): Promise<unknown> => {}, mismatchedPages: new URLSearchParams(location.search).has('changed'), publishedCounts: [] as number[], pageCalls: [] as Window['loginCycleFixture']['pageCalls'],
  previousRelease: (_status: number) => {}, release: (_status: number) => {}, invoke: (_action: Action) => {},
  state: { sessionKey: '', validated: false, status: '', tenant: '', count: 0 } as Window['loginCycleFixture']['state'],
};
const rows = Array.from({ length: 101 }, (_, index) => ({ external_id: `tenant-${String(index).padStart(3, '0')}`, name: 'Synthetic tenant' }));
let session = true;
let sessionEpoch = '00000000-0000-4000-8000-000000000001';
const access = new URLSearchParams(location.search).get('access');
const role = access === 'bound' ? { authorization_scope: 'tenant', tenant_external_id: 'bound', scopes: ['providers:read'] }
  : access === 'global' ? { authorization_scope: 'global', scopes: ['service_tokens:read'] }
  : access === 'managed' ? { authorization_scope: 'global', scopes: ['tenants:read', 'providers:read'] }
  : access === 'manual' ? { authorization_scope: 'global', scopes: ['providers:read'] }
  : access === 'unknown' ? { authorization_scope: 'global', scopes: null }
  : operatorFixtureSession;
window.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
  if (new Headers(init?.headers).has('Authorization') || init?.credentials !== 'same-origin') throw new Error('Unexpected fixture authentication');
  if (url.pathname === '/operator/auth/session') return session
    ? Response.json({ ...role, scopes: access === 'downgrade' && fixture.calls >= 2 ? ['requests:read'] : role.scopes, session_epoch: sessionEpoch })
    : new Response(null, { status: 401 });
  if (url.pathname === '/operator/auth/logout' && init?.method === 'POST') { session = false; return new Response(null, { status: 204 }); }
  if (url.pathname === '/internal/v1/tenant-management' && init?.method === 'POST') { fixture.writeCalls += 1; return Response.json({}); }
  if (url.pathname === '/internal/v1/tenant-management' && new URLSearchParams(location.search).has('large')) {
    fixture.directories.push(url.pathname + url.search);
    const exact = url.searchParams.get('external_id');
    const headers = { 'x-mtc-operator-session-epoch': sessionEpoch };
    if (exact) {
      // Deliberately finish the exact read even when the owner aborts.
      return new Promise<Response>(resolve => { fixture.release = () => resolve(Response.json(
        [{ external_id: exact, status: 'active' }],
        { headers: fixture.mismatchedPages ? { 'x-mtc-operator-session-epoch': '00000000-0000-4000-8000-000000000002' } : headers },
      )); });
    }
    const start = url.searchParams.has('after_external_id') ? 100 : 0;
    return Response.json(Array.from({ length: 100 }, (_, i) => ({ external_id: `active-${start + i}`, status: 'active' })), { headers });
  }
  fixture.directories.push(url.pathname);
  if (url.pathname === '/internal/v1/tenant-management') return Response.json([
    { external_id: 'archived', status: 'archived' }, { external_id: 'managed', status: 'active' },
  ], { headers: { 'x-mtc-operator-session-epoch': sessionEpoch } });
  if (url.pathname === '/internal/v1/plugins') return Response.json([], { headers: { 'x-mtc-operator-session-epoch': sessionEpoch } });
  if (url.pathname !== '/internal/v1/tenants') throw new Error('Unexpected fixture request');
  fixture.calls++;
  fixture.pageCalls.push({ cursor: url.searchParams.get('after_external_id'), authorization: new Headers(init?.headers).has('Authorization'), signal: init?.signal ?? null });
  const epoch = sessionEpoch;
  const directory = epoch.endsWith('2') ? rows.map(row => ({ ...row, external_id: `new-${row.external_id}` })) : rows;
  if (!url.searchParams.has('after_external_id')) return Response.json(directory.slice(0, 100), { headers: { 'x-mtc-operator-session-epoch': epoch } });
  // Deliberately answer after abort so the hook must reject a late old read.
  return new Promise<Response>(resolve => { fixture.release = status => resolve(status === 200 ? Response.json(directory.slice(100), { headers: { 'x-mtc-operator-session-epoch': fixture.mismatchedPages ? '00000000-0000-4000-8000-000000000002' : epoch } }) : new Response(null, { status })); });
};
function Fixture() {
  const scope = useOperatorScope();
  fixture.publishedCounts.push(scope.tenants.length);
  fixture.state = { sessionKey: scope.sessionKey, validated: scope.validated, status: scope.status.kind, cycle: scope.loginCycle, tenant: scope.tenant, count: scope.tenants.length };
  fixture.write = () => api('/internal/v1/tenant-management', scope.sessionKey, { method: 'POST', body: '{}' });
  fixture.read = () => api('/internal/v1/providers', scope.sessionKey);
  fixture.invoke = action => {
    if (action === 'logout') void scope.signOut();
    else if (action === 'refresh') void scope.refreshTenants();
    else { if (action === 'replace') { fixture.previousRelease = fixture.release; sessionEpoch = '00000000-0000-4000-8000-000000000002'; } fixture.previousWrite = fixture.write; root.unmount(); root = createRoot(document.getElementById('root')!); render(); }
  };
  return <>
    <output data-plugin={Boolean(scope.pluginSessionKey)} data-access={Boolean(scope.sessionAccess)}>{scope.status.kind}</output>
    {scope.canSelectKnownTenant && <button onClick={() => scope.selectKnownTenant(' manual-id ')}>Choose tenant</button>}
  </>;
}
let root = createRoot(document.getElementById('root')!);
function render() { root.render(<I18nProvider><Fixture /></I18nProvider>); }
render();
