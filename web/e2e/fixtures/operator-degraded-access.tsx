import { createRoot } from 'react-dom/client';
import { operatorFixtureSession } from '../support/operator-session-fixture';

import { AppBootstrap } from '../../src/app/AppBootstrap';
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
type Mode = 'ok' | 'outage' | 'forbidden' | 'management-denied' | 'expired';

interface TenantRecord {
  external_id: string;
  status: 'active' | 'archived';
}

declare global {
  interface Window { degradedStartup?: { modeUnavailable: boolean }; degradedFixture: { calls: string[]; mode: Mode }; degradedOidc: { sessionRequests: number; deferSession: boolean; releaseSession: (status: number) => void; switchSession: () => void; logoutRequests: Array<{ method: string; credentials: RequestCredentials | undefined; cache: RequestCache | undefined; redirect: RequestRedirect | undefined; authorization: boolean }>; logoutResponses: number; deferLogout: boolean; failLogout: boolean; networkLogout: boolean; releaseLogout: (status: number) => void; replaceSession: () => void } }
}

const parameters = new URLSearchParams(location.search);
const modeUnavailable = window.degradedStartup?.modeUnavailable ?? (parameters.get('login-mode') === 'unavailable');
let tenantRecords: TenantRecord[] = [
  { external_id: 'default', status: 'active' },
  { external_id: 'north', status: 'active' },
];

window.degradedFixture = { calls: [], mode: parameters.get('mode') === 'outage' ? 'outage' : 'ok' };
let sessionAvailable = parameters.get('session') !== 'anonymous';
let sessionGeneration = 0;
const sessionEpoch = () => `00000000-0000-4000-8000-${String(sessionGeneration + 1).padStart(12, '0')}`;
let releaseSession: ((status: number) => void) | undefined;
let releaseLogout: ((status: number) => void) | undefined;
window.degradedOidc = {
  sessionRequests: 0, deferSession: false,
  releaseSession: status => { if (!releaseSession) throw new Error('No pending session read'); releaseSession(status); releaseSession = undefined; },
  switchSession: () => { sessionAvailable = true; sessionGeneration += 1; tenantRecords = [{ external_id: 'replacement', status: 'active' }]; },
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

function managementTenant(pathname: string) {
  return decodeURIComponent(pathname.slice('/internal/v1/tenant-management/'.length).split('/')[0] ?? '');
}

globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(typeof input === 'string' ? input : input.toString(), location.origin);
  if (url.pathname === '/ui-assets/service-status') return Response.json({ status: 'ready', checks: { database: 'ok', archive: 'ok' } });
  if (url.pathname === '/ui-assets/operator-login-mode') return modeUnavailable
    ? Response.json({ unified: false, operator_origin: location.origin }, { status: 503 }) : Response.json({ unified: true, operator_origin: location.origin });
  const method = init?.method ?? 'GET';
  const browserIdentity = sessionAvailable && window.degradedFixture.mode !== 'expired'
    && !new Headers(init?.headers).has('Authorization') && init?.credentials === 'same-origin';
  if (url.pathname === '/operator/auth/session') {
    window.degradedOidc.sessionRequests += 1;
    const epoch = sessionEpoch();
    let status = browserIdentity ? 200 : 401;
    if (window.degradedOidc.deferSession) {
      window.degradedOidc.deferSession = false;
      status = await new Promise<number>(resolve => { releaseSession = resolve; });
    }
    const display_name = parameters.get('displayName') ?? operatorFixtureSession.display_name;
    return status === 200 ? Response.json({ ...operatorFixtureSession, display_name, session_epoch: epoch }) : new Response(null, { status });
  }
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
  window.degradedFixture.calls.push(`${method} ${url.pathname} [-]`);
  if (url.pathname === '/internal/v1/tenants') {
    if (!browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
    if (window.degradedFixture.mode === 'outage') return json({ error: { message: 'Tenant store unavailable' } }, 503);
    if (window.degradedFixture.mode === 'forbidden') return json({ error: { message: 'Operator role revoked' } }, 403);
    return Response.json(tenantRecords.filter((tenant) => tenant.status === 'active').map(({ external_id }) => ({ external_id })), { headers: { 'x-mtc-operator-session-epoch': sessionEpoch() } });
  }
  if (url.pathname === '/internal/v1/tenant-management') {
    if (!browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
    if (window.degradedFixture.mode === 'management-denied') return json({ error: { message: 'Tenant management scope missing' } }, 403);
    if (method === 'GET') return Response.json(tenantRecords, { headers: { 'x-mtc-operator-session-epoch': sessionEpoch() } });
    if (method === 'POST') {
      const body = JSON.parse(String(init?.body ?? '{}')) as { external_id?: string };
      const created = { external_id: body.external_id?.trim() || 'unnamed', status: 'active' as const };
      tenantRecords = [...tenantRecords, created];
      return json(created);
    }
  }
  if (url.pathname.startsWith('/internal/v1/tenant-management/')) {
    if (!browserIdentity) return json({ error: { message: 'Credential rejected' } }, 401);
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
  if (url.pathname === '/internal/v1/plugins') return Response.json([], { headers: { 'x-mtc-operator-session-epoch': sessionEpoch() } });
  if (url.pathname === '/internal/v1/model-picker-options') return json({ contract_version: 'model_picker_projection_v1', data: [], next_cursor: null });
  if (url.pathname === '/internal/v1/filter-assistant/settings' && method === 'GET') return json(null);
  return json([]);
};

function Fixture() {
  const { route, context, navigate } = useAppLocation();
  if (!isOperatorRouteKey(route) && !isPluginRouteKey(route)) return null;
  if (parameters.has('sidebar')) return <Operator route={route} navigationContext={context} onRouteChange={navigate} showNavigation={false}
    renderWorkspace={(content, pluginNavigation, allowedRoutes, account) => <AppShell surface="operator" route={route} onNavigate={navigate}
      pluginNavigation={pluginNavigation} allowedRoutes={allowedRoutes} account={account}>{content}</AppShell>} />;
  return <AppShell surface="operator" route={route} onNavigate={navigate}>
    <Operator route={route} navigationContext={context} onRouteChange={navigate} embedded showNavigation={false} />
  </AppShell>;
}

if (parameters.get('seeded') !== '0') localStorage.setItem('mtc.operator.service-credential.v1', 'synthetic-retired-secret');
let root = createRoot(document.getElementById('root')!);
function renderFixture() {
  root.render(<I18nProvider><MtcFluentProvider><AppBootstrap><Fixture /></AppBootstrap></MtcFluentProvider></I18nProvider>);
}
function remountFixture() {
  // A new browser identity is observed by a fresh component, after the old
  // component's cleanup has invalidated its pending sign-out response.
  root.unmount();
  root = createRoot(document.getElementById('root')!);
  renderFixture();
}
renderFixture();
