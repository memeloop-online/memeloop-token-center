import { operatorFixtureSession, operatorFixtureSessionHeaders } from '../support/operator-session-fixture';
import { createRoot } from 'react-dom/client';
import { AppShell } from '../../src/app/AppShell';
import { useAppLocation } from '../../src/app/useAppLocation';
import { configureAppRouting, isPluginRouteKey } from '../../src/app/routes';
import { isOperatorRouteKey } from '../../src/operator/scope/operatorRoutes';
import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { Operator } from '../../src/operator/Operator';
import { quotaBatchFixtureResponse } from '../support/quota-batch';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/app-shell.css';

declare global {
  interface Window { releaseNavigationProxyAccess?: () => void }
}

const account = {
  id: 'account-native', tenant_external_id: 'fixture', name: '研发订阅', driver: 'fixture-pkce', auth_kind: 'oauth', connection_method: 'oauth',
  status: 'active', config: { base_url: 'https://api.example.invalid' }, has_proxy: true, proxy_scheme: 'socks5h',
  proxy_remote_dns: true, can_update_transport_proxy: true, can_bind_transport_group: true, credential_generation: 7, route_count: 0, created_at: 1, updated_at: 100,
};
const slowAccess = new URL(location.href).searchParams.get('access') === 'slow';

globalThis.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
  if (url.pathname === '/operator/auth/session') return Response.json(operatorFixtureSession);
  if (url.pathname === '/internal/v1/upstreams/quota/batch') {
    return new Response(JSON.stringify(quotaBatchFixtureResponse(JSON.parse(String(init?.body ?? '{}')), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }])), { headers: { 'Content-Type': 'application/json' } });
  }
  let value: unknown = [];
  if (url.pathname === '/internal/v1/requests/egress-summary') value = {
    start: Number(url.searchParams.get('start')), end: Number(url.searchParams.get('end')),
    coverage: 'recorded_codex_attempts_only', measurement_basis: 'application_payload_estimate', wire_bytes: null, supplier_billed_bytes: null, groups: [],
  };
  if (url.pathname === '/internal/v1/tenants') value = [{ external_id: 'fixture' }];
  if (url.pathname === '/internal/v1/tenant-management') value = [{ external_id: 'fixture', status: 'active' }];
  if (url.pathname === '/internal/v1/transport-proxy-groups/access') {
    if (slowAccess) return new Promise<Response>(resolve => {
      window.releaseNavigationProxyAccess = () => resolve(new Response(JSON.stringify({ can_manage: false })));
    });
    value = { can_manage: false };
  }
  if (url.pathname === '/internal/v1/upstreams') value = [account];
  if (url.pathname === '/internal/v1/provider-types') value = [{ id: account.driver, display_name: 'Fixture PKCE', source: 'plugin', oauth_adapter: { flow_kind: 'authorization_code_pkce' }, protocols: ['openai'], credential_schema: { type: 'object', properties: {} }, config_schema: { type: 'object', properties: {} } }];
  if (url.pathname.includes('monitoring')) value = { contract_version: 'v1', top_upstream_models: [] };
  if (url.pathname.includes('availability')) value = { contract_version: 'upstream_account_availability_v1', accounts: [] };
  return new Response(JSON.stringify(value), { headers: { 'Content-Type': 'application/json', ...(['/internal/v1/tenants', '/internal/v1/plugins'].includes(url.pathname) ? operatorFixtureSessionHeaders : {}) } });
};

configureAppRouting(location.origin, location.origin);

function Fixture() {
  const { route, context, navigate } = useAppLocation();
  if (!isOperatorRouteKey(route) && !isPluginRouteKey(route)) return null;
  return <AppShell surface="operator" route={route} onNavigate={navigate}>
    <Operator route={route} navigationContext={context} onRouteChange={navigate} embedded showNavigation={false} />
  </AppShell>;
}

localStorage.setItem('mtc.operator.service-credential.v1', 'mts_navigation_fixture');
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider><Fixture /></MtcFluentProvider></I18nProvider>);
