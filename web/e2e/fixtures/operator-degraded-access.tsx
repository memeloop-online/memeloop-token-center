import { createRoot } from 'react-dom/client';

import { AppShell } from '../../src/app/AppShell';
import { useAppLocation } from '../../src/app/useAppLocation';
import { isPluginRouteKey } from '../../src/app/routes';
import { isOperatorRouteKey } from '../../src/operator/scope/operatorRoutes';
import { I18nProvider } from '../../src/i18n';
import { Operator } from '../../src/operator/Operator';
import { MtcFluentProvider } from '../../src/design-system';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/app-shell.css';

// outage: the baseline tenant-scope read fails with a transport-style 503.
// forbidden: the baseline tenant-scope read answers a definitive 403.
// management-denied: only the tenant-management API answers 403; the
// baseline tenant-scope read stays healthy.
type Mode = 'ok' | 'outage' | 'forbidden' | 'management-denied';

interface TenantRecord {
  external_id: string;
  status: 'active' | 'archived';
}

declare global {
  interface Window { degradedStartup?: { unified: boolean; modeUnavailable: boolean }; degradedFixture: { calls: string[]; mode: Mode }; degradedOidc: { logoutRequests: Array<{ method: string; credentials: RequestCredentials | undefined; cache: RequestCache | undefined; redirect: RequestRedirect | undefined; authorization: boolean }>; logoutResponses: number; deferLogout: boolean; failLogout: boolean; networkLogout: boolean; releaseLogout: (status: number) => void; replaceSession: () => void } }
}

const parameters = new URLSearchParams(location.search);
const unified = window.degradedStartup?.unified ?? (parameters.get('unified') === '1');
const modeUnavailable = window.degradedStartup?.modeUnavailable ?? (parameters.get('login-mode') === 'unavailable');
const fixtureCredential = 'mts_degraded_fixture_alpha';
let tenantRecords: TenantRecord[] = [
  { external_id: 'default', status: 'active' },
  { external_id: 'north', status: 'active' },
];

window.degradedFixture = { calls: [], mode: parameters.get('mode') === 'outage' ? 'outage' : 'ok' };
let sessionAvailable = parameters.get('session') !== 'anonymous';
let sessionGeneration = 0;
let releaseLogout: ((status: number) => void) | undefined;
window.degradedOidc = {
  logoutRequests: [], logoutResponses: 0, deferLogout: false, failLogout: false, networkLogout: false,
  releaseLogout: status => { if (!releaseLogout) throw new Error('No pending sign-out'); releaseLogout(status); releaseLogout = undefined; },
  replaceSession: () => { sessionAvailable = true; sessionGeneration += 1; tenantRecords = [{ external_id: 'replacement', status: 'active' }]; remountFixture(); },
};

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function credentialOf(init?: RequestInit) {
  const header = new Headers(init?.headers).get('Authorization') ?? '';
  return header.replace(/^Bearer\s+/, '');
}

function credentialTag(credential: string) {
  return credential ? credential.slice(-5) : '-';
}

function managementTenant(pathname: string) {
  return decodeURIComponent(pathname.slice('/internal/v1/tenant-management/'.length).split('/')[0] ?? '');
}

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(typeof input === 'string' ? input : input.toString(), location.origin);
  if (url.pathname === '/ui-assets/operator-login-mode') return modeUnavailable
    ? new Response(null, { status: 503 }) : Response.json({ unified });
  const method = init?.method ?? 'GET';
  const credential = credentialOf(init);
  const browserIdentity = unified && credential === 'mtc:authentik-browser' && sessionAvailable;
  if (url.pathname === '/operator/auth/logout') {
    window.degradedOidc.logoutRequests.push({ method, credentials: init?.credentials, cache: init?.cache, redirect: init?.redirect, authorization: new Headers(init?.headers).has('Authorization') });
    if (window.degradedOidc.networkLogout) throw new TypeError('Synthetic sign-out transport failure');
    const generation = sessionGeneration;
    const status = window.degradedOidc.deferLogout
      ? await new Promise<number>(resolve => { releaseLogout = resolve; }) : window.degradedOidc.failLogout ? 503 : 204;
    if (status === 204 && generation === sessionGeneration) sessionAvailable = false;
    window.degradedOidc.logoutResponses += 1;
    return new Response(null, { status });
  }
  window.degradedFixture.calls.push(`${method} ${url.pathname} [${credentialTag(credential)}]`);
  if (url.pathname === '/internal/v1/tenants') {
    if (credential !== fixtureCredential && !browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
    if (window.degradedFixture.mode === 'outage') return json({ error: { message: 'Tenant store unavailable' } }, 503);
    if (window.degradedFixture.mode === 'forbidden') return json({ error: { message: 'Operator role revoked' } }, 403);
    return json(tenantRecords.filter((tenant) => tenant.status === 'active').map(({ external_id }) => ({ external_id })));
  }
  if (url.pathname === '/internal/v1/tenant-management') {
    if (credential !== fixtureCredential && !browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
    if (window.degradedFixture.mode === 'management-denied') return json({ error: { message: 'Tenant management scope missing' } }, 403);
    if (method === 'GET') return json(tenantRecords);
    if (method === 'POST') {
      const body = JSON.parse(String(init?.body ?? '{}')) as { external_id?: string };
      const created = { external_id: body.external_id?.trim() || 'unnamed', status: 'active' as const };
      tenantRecords = [...tenantRecords, created];
      return json(created);
    }
  }
  if (url.pathname.startsWith('/internal/v1/tenant-management/')) {
    if (credential !== fixtureCredential && !browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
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
  if (url.pathname === '/internal/v1/plugins') return json([]);
  if (url.pathname === '/internal/v1/model-picker-options') return json({ contract_version: 'model_picker_projection_v1', data: [], next_cursor: null });
  if (url.pathname === '/internal/v1/filter-assistant/settings' && method === 'GET') return json(null);
  return json([]);
};

function Fixture() {
  const { route, context, navigate } = useAppLocation();
  if (!isOperatorRouteKey(route) && !isPluginRouteKey(route)) return null;
  return <AppShell surface="operator" route={route} onNavigate={navigate}>
    <Operator route={route} navigationContext={context} onRouteChange={navigate} embedded showNavigation={false} />
  </AppShell>;
}

if (parameters.get('seeded') !== '0') localStorage.setItem('mtc.operator.service-credential.v1', fixtureCredential);
let root = createRoot(document.getElementById('root')!);
function renderFixture() {
  root.render(<I18nProvider><MtcFluentProvider><Fixture /></MtcFluentProvider></I18nProvider>);
}
function remountFixture() {
  // A new browser identity is observed by a fresh component, after the old
  // component's cleanup has invalidated its pending sign-out response.
  root.unmount();
  root = createRoot(document.getElementById('root')!);
  renderFixture();
}
renderFixture();
