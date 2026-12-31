import { operatorFixtureSession, operatorFixtureSessionHeaders } from '../support/operator-session-fixture';
import { createRoot } from 'react-dom/client';

import { AppShell } from '../../src/app/AppShell';
import { useAppLocation } from '../../src/app/useAppLocation';
import { configureAppRouting, isPluginRouteKey } from '../../src/app/routes';
import { isOperatorRouteKey } from '../../src/operator/scope/operatorRoutes';
import { I18nProvider } from '../../src/i18n';
import { Operator } from '../../src/operator/Operator';
import { MtcFluentProvider } from '../../src/design-system';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/app-shell.css';

type Scenario = 'default' | 'multiple' | 'large' | 'denied' | 'empty' | 'slow' | 'management-denied' | 'management-error' | 'background-refresh' | 'services-denied' | 'services-empty';

interface TenantRecord {
  external_id: string;
  status: 'active' | 'archived';
}

declare global {
  interface Window { tenantFixture: { calls: string[]; holdNext?: boolean; release?: () => void } }
}

const parameters = new URLSearchParams(location.search);
const scenario = (parameters.get('scenario') ?? sessionStorage.getItem('tenantFixtureScenario') ?? 'default') as Scenario;
sessionStorage.setItem('tenantFixtureScenario', scenario);
const fixtureCredential = 'mts_tenant_fixture';
let tenantRecords: TenantRecord[] = scenario === 'multiple'
  ? [{ external_id: 'default', status: 'active' }, { external_id: 'north', status: 'active' }]
  : [{ external_id: 'default', status: 'active' }];

window.tenantFixture = { calls: [] };

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function managementTenant(pathname: string) {
  return decodeURIComponent(pathname.slice('/internal/v1/tenant-management/'.length).split('/')[0] ?? '');
}

// A virtual 100k directory: never allocate or return the full collection.
function directory(url: URL, management: boolean) {
  let rows = tenantRecords;
  if (scenario === 'large') {
    const exact = url.searchParams.get('external_id');
    const after = url.searchParams.get('after_external_id');
    const id = (i: number) => `tenant-${String(i).padStart(6, '0')}`;
    const start = after ? Number(after.slice(7)) + 1 : 0;
    if (exact && after || !exact && url.searchParams.get('limit') !== '100') return json({}, 400);
    if (exact === 'wrong') return Response.json([{ external_id: 'unrelated', status: 'active' }], { headers: operatorFixtureSessionHeaders });
    const ids = exact ? (/^tenant-\d{6}$/.test(exact) && Number(exact.slice(7)) < 100_000 ? [exact] : [])
      : Array.from({ length: Math.min(100, 100_000 - start) }, (_, offset) => id(start + offset));
    rows = ids.map(external_id => ({ external_id, status: external_id === 'tenant-099998' ? 'archived' : 'active' }));
  }
  return Response.json(management ? rows : rows.filter(row => row.status === 'active').map(({ external_id }) => ({ external_id })), { headers: operatorFixtureSessionHeaders });
}

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(typeof input === 'string' ? input : input.toString(), location.origin);
  if (url.pathname === '/operator/auth/session') return Response.json(scenario === 'multiple' ? { ...operatorFixtureSession, scopes: [...operatorFixtureSession.scopes, 'fixture:unlisted'] } : operatorFixtureSession);
  const method = init?.method ?? 'GET';
  const call = `${method} ${url.pathname}${url.search}`;
  window.tenantFixture.calls.push(call);
  if (url.pathname === '/internal/v1/tenants') {
    if (scenario === 'denied') return json({ error: { message: 'Tenant access denied' } }, 403);
    return directory(url, false);
  }
  if (url.pathname === '/internal/v1/tenant-management') {
    if (scenario === 'management-denied') return json({ error: { message: 'Tenant management denied' } }, 403);
    if (scenario === 'management-error') return json({ error: { message: 'Tenant management temporarily unavailable' } }, 503);
    if (method === 'GET' && window.tenantFixture.holdNext) {
      window.tenantFixture.holdNext = false;
      return new Promise<Response>(resolve => { window.tenantFixture.release = () => resolve(directory(url, true)); });
    }
    if (scenario === 'slow' && method === 'GET') return new Promise<Response>(resolve => { window.tenantFixture.release = () => resolve(directory(url, true)); });
    if (scenario === 'empty' && method === 'GET') return Response.json([], { headers: operatorFixtureSessionHeaders });
    if (method === 'GET') return directory(url, true);
    if (method === 'POST') {
      const body = JSON.parse(String(init?.body ?? '{}')) as { external_id?: string };
      const created = { external_id: body.external_id?.trim() || 'unnamed', status: 'active' as const };
      tenantRecords = [...tenantRecords, created];
      return json(created);
    }
  }
  if (url.pathname === '/internal/v1/service-tokens' && scenario === 'services-denied') return json({ error: { message: 'Service credential access denied' } }, 403);
  if (url.pathname.startsWith('/internal/v1/tenant-management/')) {
    const tenantId = managementTenant(url.pathname);
    const action = url.pathname.split('/').at(-1);
    const tenant = tenantRecords.find((value) => value.external_id === tenantId);
    if (!tenant) return json({ error: { message: 'Tenant not found' } }, 404);
    if (method === 'PATCH') {
      const body = JSON.parse(String(init?.body ?? '{}')) as { external_id?: string };
      tenant.external_id = body.external_id?.trim() || tenant.external_id;
      return json(tenant);
    }
    if (method === 'POST' && (action === 'archive' || action === 'restore')) {
      tenant.status = action === 'archive' ? 'archived' : 'active';
      return json(tenant);
    }
    if (method === 'DELETE') return json({ error: { message: 'Tenant still owns resources' } }, 409);
  }
  if (url.pathname === '/internal/v1/plugins') return Response.json([], { headers: operatorFixtureSessionHeaders });
  return json([]);
};

configureAppRouting(location.origin, location.origin);

function Fixture() {
  const { route, context, navigate } = useAppLocation();
  if (!isOperatorRouteKey(route) && !isPluginRouteKey(route)) return null;
  return <AppShell surface="operator" route={route} onNavigate={navigate}>
    <Operator route={route} navigationContext={context} onRouteChange={navigate} embedded showNavigation={false} />
  </AppShell>;
}

localStorage.setItem('mtc.operator.service-credential.v1', fixtureCredential);
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><Fixture /></MtcFluentProvider></I18nProvider>);
