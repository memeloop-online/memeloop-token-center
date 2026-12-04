import { createRoot } from 'react-dom/client';
import { I18nProvider } from '../../src/i18n';
import { useOperatorScope } from '../../src/operator/hooks/useOperatorScope';

type Action = 'refresh' | 'logout';
declare global {
  interface Window {
    loginCycleFixture: {
      calls: number;
      mismatchedPages: boolean;
      publishedCounts: number[];
      pageCalls: Array<{ cursor: string | null; authorization: boolean; signal: AbortSignal | null }>;
      release: (status: number) => void;
      invoke: (action: Action) => void;
      state: { sessionKey: string; validated: boolean; status: string; cycle?: string; tenant: string; count: number };
    };
  }
}
const fixture = window.loginCycleFixture = {
  calls: 0, mismatchedPages: new URLSearchParams(location.search).has('changed'), publishedCounts: [] as number[], pageCalls: [] as Window['loginCycleFixture']['pageCalls'],
  release: (_status: number) => {}, invoke: (_action: Action) => {},
  state: { sessionKey: '', validated: false, status: '', tenant: '', count: 0 } as Window['loginCycleFixture']['state'],
};
const rows = Array.from({ length: 101 }, (_, index) => ({ external_id: `tenant-${String(index).padStart(3, '0')}`, name: 'Synthetic tenant' }));
let session = true;
window.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
  if (new Headers(init?.headers).has('Authorization') || init?.credentials !== 'same-origin') throw new Error('Unexpected fixture authentication');
  if (url.pathname === '/operator/auth/session') return session
    ? Response.json({ session_epoch: '00000000-0000-4000-8000-000000000001' }) : new Response(null, { status: 401 });
  if (url.pathname === '/operator/auth/logout' && init?.method === 'POST') { session = false; return new Response(null, { status: 204 }); }
  if (url.pathname !== '/internal/v1/tenants') throw new Error('Unexpected fixture request');
  fixture.calls++;
  fixture.pageCalls.push({ cursor: url.searchParams.get('after_external_id'), authorization: new Headers(init?.headers).has('Authorization'), signal: init?.signal ?? null });
  if (!url.searchParams.has('after_external_id')) return Response.json(rows.slice(0, 100), { headers: { 'x-mtc-operator-session-epoch': '00000000-0000-4000-8000-000000000001' } });
  // Deliberately answer after abort so the hook must reject a late old read.
  return new Promise<Response>(resolve => { fixture.release = status => resolve(status === 200 ? Response.json(rows.slice(100), { headers: { 'x-mtc-operator-session-epoch': fixture.mismatchedPages ? '00000000-0000-4000-8000-000000000002' : '00000000-0000-4000-8000-000000000001' } }) : new Response(null, { status })); });
};
function Fixture() {
  const scope = useOperatorScope();
  fixture.publishedCounts.push(scope.tenants.length);
  fixture.state = { sessionKey: scope.sessionKey, validated: scope.validated, status: scope.status.kind, cycle: scope.loginCycle, tenant: scope.tenant, count: scope.tenants.length };
  fixture.invoke = action => { if (action === 'logout') void scope.signOut(); else void scope.refreshTenants(); };
  return <output>{scope.status.kind}</output>;
}
createRoot(document.getElementById('root')!).render(<I18nProvider><Fixture /></I18nProvider>);
