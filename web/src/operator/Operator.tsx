import { emptyTypedFilterAst } from './traffic/requestTraffic';
import { Fragment, lazy, Suspense, useEffect, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from 'react';
import { Shell } from '../components';
import { useI18n } from '../i18n';
import { tenantDisplayName } from '../tenantDisplayName';
import type { PluginManifest, TypedFilterAst, UsageAnalysisSessionBucket } from '../types';
import { api } from '../api';
import './operator.css';
import './managementSurfaces.css';
import '../plugins/pluginUiSlot.css';
import type { SessionFocus } from './SessionMonitor';
import type { RequestDrilldown } from './overviewDrilldown';
import { isUnlinkedSession, restoreRequestSessionOrigin, unlinkedRequestFilter, type SessionRequestOrigin } from './sessionNavigation';
import { useOperatorScope } from './hooks/useOperatorScope';
import { useOperatorResource } from './hooks/useOperatorResource';
import { useOperatorRequestStream } from './hooks/useOperatorRequestStream';
import { useRequestRefreshPreference } from './hooks/useRequestRefreshPreference';
import { OperatorAccessSettings } from './OperatorAccessSettings';
import { isOperatorRouteKey, type OperatorRouteKey } from './scope/operatorRoutes';
import { isPluginRouteKey } from '../app/routes';
import { useGuardedNavigation } from '../app/NavigationGuard';
import { resolvePluginNavigationContext, type PluginNavigationContext } from './pluginNavigationContext';
import { IdentityPage } from './pages/IdentityPage';
import { identityCopy } from './identityCopy';
import { transportProxyGroupCopy } from './transportProxyGroupCopy';
import { currentProxyGroupNavigationContext, type ProxyGroupNavigationContext } from '../app/proxyGroupNavigation';
import { Button, LoadingState, PageLoadingRegion } from '../design-system';
import {
  PluginContributionPage,
  PluginModelRouteActions,
  PluginUpstreamAccountResetSettings,
  PluginOverviewCards,
  PluginPageExtensions,
  registerOperatorPluginContributions,
  type PluginNavigationSection,
} from './pluginContributions';
import type { PluginRouteKey } from '../app/routes';
import { isOperatorLoginCycleCurrent } from '../credentialStorage';
import { clearRequestFilterReload, readRequestFilterReload, rememberRequestFilterReload } from './requestFilterReload';

const CredentialsPage = lazy(() => import('./pages/ManagementPages').then((module) => ({ default: module.CredentialsPage })));
const PricingPage = lazy(() => import('./pages/ManagementPages').then((module) => ({ default: module.PricingPage })));
const ProvidersPage = lazy(() => import('./pages/ManagementPages').then((module) => ({ default: module.ProvidersPage })));
const RoutesPage = lazy(() => import('./pages/ManagementPages').then((module) => ({ default: module.RoutesPage })));
const ServiceCredentialsPage = lazy(() => import('./pages/ManagementPages').then((module) => ({ default: module.ServiceCredentialsPage })));
const OverviewPage = lazy(() => import('./pages/OperatorPages').then((module) => ({ default: module.OverviewPage })));
const UsagePage = lazy(() => import('./pages/OperatorPages').then((module) => ({ default: module.UsagePage })));
const PluginsPage = lazy(() => import('./pages/PluginsPage').then((module) => ({ default: module.PluginsPage })));
const RequestWorkspace = lazy(() => import('./RequestWorkspace').then((module) => ({ default: module.RequestWorkspace })));
const SessionsPage = lazy(() => import('./pages/SessionsPage').then((module) => ({ default: module.SessionsPage })));
const SystemSettingsPage = lazy(() => import('./pages/SystemSettingsPage').then((module) => ({ default: module.SystemSettingsPage })));
const TenantManager = lazy(() => import('./TenantManager').then((module) => ({ default: module.TenantManager })));
const ProxyGroupsPage = lazy(() => import('./pages/ProxyGroupsPage').then((module) => ({ default: module.ProxyGroupsPage })));

type OperatorApplicationRoute = OperatorRouteKey | PluginRouteKey;

export interface OperatorProps {
  route?: OperatorApplicationRoute;
  onRouteChange?: (route: OperatorApplicationRoute, context?: ProxyGroupNavigationContext) => void;
  onPluginNavigation?: (navigation: PluginNavigationSection[]) => void;
  navigationContext?: ProxyGroupNavigationContext;
  embedded?: boolean;
  showNavigation?: boolean;
}

const navigation: Array<{ route: OperatorRouteKey; label: string; domId: string }> = [
  { route: 'overview', label: 'usage.tab.overview', domId: 'overview' },
  { route: 'requests', label: 'nav.traffic', domId: 'traffic' },
  { route: 'sessions', label: 'sessions.sessionsMode', domId: 'sessions' },
  { route: 'usage', label: 'nav.usage', domId: 'usage' },
  { route: 'providers', label: 'nav.providers', domId: 'providers' },
  { route: 'proxy-groups', label: '', domId: 'proxy-groups' },
  { route: 'routes', label: 'nav.routes', domId: 'routes' },
  { route: 'pricing', label: 'nav.pricing', domId: 'pricing' },
  { route: 'tenants', label: 'nav.tenants', domId: 'tenants' },
  { route: 'credentials', label: 'nav.credentials', domId: 'credentials' },
  { route: 'plugins', label: 'nav.plugins', domId: 'plugins' },
  { route: 'system-settings', label: 'nav.settings', domId: 'system-settings' },
];

function pageId(route: OperatorApplicationRoute) {
  if (route === 'generations') return 'requests';
  if (route === 'service-credentials') return 'tenants';
  return navigation.find((item) => item.route === route)?.domId ?? route;
}

export function Operator({ route, onRouteChange, onPluginNavigation, navigationContext, embedded = false, showNavigation = true }: OperatorProps = {}) {
  const { t, locale } = useI18n();
  const scope = useOperatorScope();
  const guardedNavigation = useGuardedNavigation();
  const [proxyContext, setProxyContext] = useState<ProxyGroupNavigationContext>(currentProxyGroupNavigationContext);
  const restoredProxyContext = useRef<string | undefined>(undefined);
  const [internalRoute, setInternalRoute] = useState<OperatorApplicationRoute>('requests');
  const [sessionFocus, setSessionFocus] = useState<SessionFocus>();
  const [requestFocus, setRequestFocus] = useState<{ requestId: string; revision: number; restore?: { scrollY: number; openDetail: boolean } }>();
  const [requestDrilldown, setRequestDrilldown] = useState<(RequestDrilldown & { token: string; tenant: string })>();
  const requestDrilldownRevision = useRef(0);
  const pluginCatalog = useOperatorResource(
    Boolean(scope.activeCredential), scope.activeCredential,
    (signal) => api<PluginManifest[]>('/internal/v1/plugins', scope.activeCredential, { signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]) }),
    t('common.requestFailed'),
  );
  const pluginManifests = pluginCatalog.state.kind === 'ready' ? pluginCatalog.state.value : undefined;
  const pluginRegistry = useMemo(() => registerOperatorPluginContributions(pluginManifests ?? []), [pluginManifests]);
  const credentialScope = useRef({ credential: '', generation: 0 });
  if (credentialScope.current.credential !== scope.activeCredential) {
    credentialScope.current = {
      credential: scope.activeCredential,
      generation: credentialScope.current.generation + 1,
    };
  }
  const filterScope = `${credentialScope.current.generation}:${scope.tenant}`;
  const [reloadSnapshot] = useState(readRequestFilterReload);
  const reloadPending = useRef(true);
  const [requestFilters, setRequestFilters] = useState({ scope: filterScope, ast: emptyTypedFilterAst, revision: 0 });
  let restoredFilters: TypedFilterAst | undefined;
  if (reloadPending.current && scope.loginCycle && scope.validated && scope.status.kind === 'ready'
    && scope.tenants.some(tenant => tenant.external_id === scope.tenant)) {
    reloadPending.current = false;
    if (reloadSnapshot?.cycle === scope.loginCycle && reloadSnapshot.tenant === scope.tenant
      && isOperatorLoginCycleCurrent(scope.loginCycle)) restoredFilters = reloadSnapshot.ast;
    else clearRequestFilterReload();
  }
  if (requestFilters.scope !== filterScope || restoredFilters) {
    setRequestFilters({ scope: filterScope, ast: restoredFilters ?? emptyTypedFilterAst, revision: requestFilters.revision + 1 });
    setRequestFocus(undefined);
    setSessionFocus(undefined);
    setRequestDrilldown(undefined);
  }
  const activeRequestFilters = requestFilters.scope === filterScope ? requestFilters : { scope: filterScope, ast: emptyTypedFilterAst, revision: requestFilters.revision + 1 };
  function applyRequestFilters(ast: TypedFilterAst) {
    clearRequestFilterReload();
    setRequestFilters(current => ({ scope: filterScope, ast, revision: current.revision + 1 }));
  }
  useEffect(() => {
    if (scope.status.kind === 'disconnected' || (!scope.validated && scope.status.kind === 'failed')) {
      reloadPending.current = false;
      clearRequestFilterReload();
    }
  }, [scope.status.kind, scope.validated]);
  useEffect(() => {
    if (scope.loginCycle && scope.validated && scope.status.kind === 'ready' && requestFilters.scope === filterScope
      && scope.tenants.some(tenant => tenant.external_id === scope.tenant)) {
      rememberRequestFilterReload({ cycle: scope.loginCycle, tenant: scope.tenant, ast: requestFilters.ast });
    }
  }, [scope.loginCycle, scope.validated, scope.status.kind, scope.tenant, scope.tenants, requestFilters, filterScope]);
  const activeRoute = route ?? internalRoute;
  const [pluginNavigationContext, setPluginNavigationContext] = useState<PluginNavigationContext>();
  const pluginContext = resolvePluginNavigationContext(pluginNavigationContext, activeRoute, credentialScope.current.generation, scope.tenant);
  useEffect(() => { setPluginNavigationContext(undefined); }, [scope.activeCredential, scope.tenant]);
  useEffect(() => {
    setPluginNavigationContext(current => current?.route === activeRoute ? current : undefined);
  }, [activeRoute]);
  const pageScopeKey = `${credentialScope.current.generation}:${scope.tenant}:${activeRoute === 'service-credentials' ? 'tenants' : activeRoute}`;
  const requestRefresh = useRequestRefreshPreference();
  const stream = useOperatorRequestStream({
    token: scope.activeCredential,
    tenant: scope.tenant,
    // A credential is not a resolved resource scope. Do not open an
    // all-tenant stream while tenant discovery or a scope replacement is in
    // flight; the explicit tenant is part of the stream authorization.
    enabled: Boolean(scope.activeCredential && scope.validated && scope.tenant)
      && (activeRoute === 'requests' || activeRoute === 'sessions'),
    disconnectedMessage: t('traffic.streamDisconnected'),
    intervalMs: requestRefresh.intervalMs,
    paused: requestRefresh.paused,
  });

  useEffect(() => {
    onPluginNavigation?.(pluginRegistry.navigation);
  }, [onPluginNavigation, pluginRegistry]);

  useEffect(() => {
    setProxyContext(navigationContext ?? currentProxyGroupNavigationContext());
  }, [activeRoute, navigationContext]);

  useEffect(() => {
    if (activeRoute !== 'proxy-groups' || !proxyContext.tenant || !scope.validated) return;
    const key = `${scope.activeCredential}\0${proxyContext.tenant}\0${proxyContext.accountId ?? ''}`;
    if (restoredProxyContext.current === key || !scope.tenants.some(tenant => tenant.external_id === proxyContext.tenant)) return;
    restoredProxyContext.current = key;
    if (scope.tenant !== proxyContext.tenant) scope.setTenant(proxyContext.tenant);
  }, [activeRoute, proxyContext, scope.activeCredential, scope.validated, scope.tenants, scope.tenant, scope.setTenant]);

  async function navigate(next: OperatorApplicationRoute, context?: ProxyGroupNavigationContext, pluginContext?: Record<string, unknown>) {
    if (next === activeRoute) return false;
    return guardedNavigation(() => {
      setPluginNavigationContext(pluginContext ? { route: next, credentialGeneration: credentialScope.current.generation, tenant: scope.tenant, value: pluginContext } : undefined);
      if (route === undefined) setInternalRoute(next);
      onRouteChange?.(next, context);
      requestAnimationFrame(() => document.getElementById('app-main-content')?.focus({ preventScroll: true }));
    });
  }

  function navigateIdentityTab(next: 'tenants' | 'service-credentials') {
    if (route === undefined) setInternalRoute(next);
    onRouteChange?.(next);
  }

  function openProxyGroups(accountId?: string) {
    const context = { accountId, tenant: scope.tenant };
    setProxyContext(context);
    navigate('proxy-groups', context);
  }

  function navigateFromPlugin(next: string, context?: Record<string, unknown>) {
    if (isOperatorRouteKey(next) || (isPluginRouteKey(next) && pluginRegistry.pages.has(next))) void navigate(next, undefined, context);
  }

  function changeRouteByKeyboard(event: KeyboardEvent<HTMLButtonElement>, current: OperatorRouteKey) {
    const visibleRoutes = navigation.map(item => item.route);
    const currentIndex = visibleRoutes.indexOf(current);
    let nextIndex = currentIndex;
    if (event.key === 'ArrowRight') nextIndex = (currentIndex + 1) % visibleRoutes.length;
    else if (event.key === 'ArrowLeft') nextIndex = (currentIndex - 1 + visibleRoutes.length) % visibleRoutes.length;
    else if (event.key === 'Home') nextIndex = 0;
    else if (event.key === 'End') nextIndex = visibleRoutes.length - 1;
    else return;
    event.preventDefault();
    const next = visibleRoutes[nextIndex];
    void navigate(next).then(accepted => {
      if (accepted) requestAnimationFrame(() => document.getElementById(`operator-tab-${pageId(next)}`)?.focus());
    });
  }

  function openSession(session: UsageAnalysisSessionBucket, source?: TypedFilterAst) {
    if (isUnlinkedSession(session.id, session.unlinked)) {
      openUnlinkedRequests(session.id, session.key_id, source);
      return;
    }
    setSessionFocus({ sessionId: session.id, keyId: session.key_id, revision: Date.now() });
    navigate('sessions');
  }

  function openSessionById(sessionId: string, keyId?: string, origin?: string | SessionRequestOrigin) {
    if (isUnlinkedSession(sessionId)) {
      openUnlinkedRequests(sessionId, keyId);
      return;
    }
    const requestOrigin = activeRoute === 'overview' || activeRoute === 'requests' ? {
      route: activeRoute,
      requestId: typeof origin === 'string' ? origin : origin?.requestId,
      filters: typeof origin === 'object' ? origin.filters : undefined,
      openDetail: typeof origin === 'object' ? origin.openDetail : undefined,
      scrollY: typeof origin === 'object' ? origin.scrollY : window.scrollY,
    } satisfies SessionRequestOrigin : undefined;
    setSessionFocus({ sessionId, keyId, revision: Date.now(), origin: requestOrigin });
    navigate('sessions');
  }

  function returnFromSession(origin: SessionRequestOrigin) {
    setSessionFocus(undefined);
    if (origin.route === 'requests') {
      if (origin.filters) queueRequestDrilldown(origin.filters);
      if (origin.requestId) setRequestFocus({
        requestId: origin.requestId, revision: Date.now(),
        restore: { scrollY: origin.scrollY, openDetail: origin.openDetail === true },
      });
      void navigate('requests');
      return;
    }
    void navigate('overview').then(() => restoreRequestSessionOrigin(origin));
  }

  function openRequestById(requestId: string) {
    setRequestFocus({ requestId, revision: Date.now() });
    navigate('requests');
  }

  function queueRequestDrilldown(ast: TypedFilterAst) {
    applyRequestFilters(ast);
    setRequestDrilldown({
      ast,
      revision: ++requestDrilldownRevision.current,
      token: scope.activeCredential,
      tenant: scope.tenant,
    });
  }

  function openUnlinkedRequests(sessionId: string, keyId?: string, source?: TypedFilterAst) {
    const ast = unlinkedRequestFilter(sessionId, keyId, source);
    if (!ast) return;
    setSessionFocus(undefined);
    setRequestFocus(undefined);
    queueRequestDrilldown(ast);
    void navigate('requests');
  }

  const activeRequestDrilldown = requestDrilldown?.token === scope.activeCredential && requestDrilldown.tenant === scope.tenant
    ? requestDrilldown
    : undefined;

  const accessSettings = scope.unified === false ? <OperatorAccessSettings
    credentialInput={scope.credentialInput}
    credential={scope.credential}
    validated={scope.validated}
    authenticating={scope.authenticating}
    onCredentialInput={scope.setCredentialInput}
    onConnect={(credential) => { void scope.authenticate(credential); }}
    onClear={scope.clearCredential}
  /> : scope.unified && (scope.status.kind === 'disconnected' || scope.status.kind === 'failed') ? (
    <Button as="a" appearance="secondary" href="/operator/auth/login">{t('operator.signIn')}</Button>
  ) : null;

  const emptyTenantScope = Boolean(scope.activeCredential && scope.validated
    && scope.status.kind === 'ready' && !scope.tenant && scope.tenants.length === 0);
  const globalBootstrapPage = activeRoute === 'plugins' || activeRoute === 'tenants';
  let page: ReactNode = null;
  // Pages mount only after authentication and tenant discovery have produced
  // an exact scope. Only global bootstrap pages accept a confirmed empty list.
  // This prevents a transient empty tenant from turning a
  // tenant-scoped resource request into an accidental all-tenant read.
  if (scope.activeCredential && scope.validated && (scope.tenant || (emptyTenantScope && globalBootstrapPage))) {
    const pageProps = { token: scope.activeCredential, tenant: scope.tenant, writeTenant: scope.writeTenant, tenants: scope.tenants };
    if (isOperatorRouteKey(activeRoute)) {
      switch (activeRoute) {
        case 'overview': page = <><OverviewPage {...pageProps} onNavigate={navigate} onRequestDrilldown={queueRequestDrilldown} onOpenUsageSession={openSession} onOpenRequest={openRequestById} onOpenSession={openSessionById} /><PluginOverviewCards cards={pluginRegistry.overviewCards} token={scope.activeCredential} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} /></>; break;
        case 'requests':
        case 'generations': page = <RequestWorkspace mode={activeRoute === 'generations' ? 'generations' : 'requests'} onModeChange={(mode) => navigate(mode)} {...pageProps} requestRefresh={requestRefresh} streamOverflowRevision={stream.overflowRevision} onProtectRequests={stream.protectRequests} liveEvents={stream.events.current} streamRevision={stream.revision} streamState={stream.state} streamError={stream.error} onOpenSessions={() => navigate('sessions')} onOpenSession={openSessionById} requestFocus={requestFocus} onRequestFocusHandled={(revision) => setRequestFocus((current) => current?.revision === revision ? undefined : current)} appliedFilters={activeRequestFilters} onApplyFilters={applyRequestFilters} requestDrilldown={activeRequestDrilldown} onRequestDrilldownHandled={(revision) => setRequestDrilldown((current) => current?.revision === revision ? undefined : current)} />; break;
        case 'sessions': page = <SessionsPage {...pageProps} focus={sessionFocus} sessionEvents={stream.sessionEvents} streamState={stream.state} streamError={stream.error} requestRefresh={requestRefresh} onOpenRequests={() => navigate('requests')} onOpenUnlinkedRequests={openUnlinkedRequests} onReturnOrigin={returnFromSession} />; break;
        case 'usage': page = <UsagePage {...pageProps} onOpenSession={openSession} />; break;
        case 'providers': page = <ProvidersPage {...pageProps} renderResetSettings={(account, snapshot) => <PluginUpstreamAccountResetSettings contributions={pluginRegistry.upstreamAccountResetSettings} quotaSnapshot={snapshot} token={scope.activeCredential} accountId={account.id} accountName={account.name} provider={account.driver} tenant={account.tenant_external_id ?? scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />} onOpenProxyGroups={openProxyGroups} onOpenRequest={openRequestById} onOpenPricing={(tenant) => {
          if (!scope.tenants.some(value => value.external_id === tenant)) return;
          scope.setTenant(tenant);
          navigate('pricing');
        }} />; break;
        case 'proxy-groups': page = <ProxyGroupsPage token={scope.activeCredential} tenant={scope.tenant} initialAccountId={!proxyContext.tenant || proxyContext.tenant === scope.tenant ? proxyContext.accountId : undefined} onBack={() => navigate('providers')} />; break;
        case 'routes': page = <RoutesPage {...pageProps} renderModelRouteActions={(modelRoute) => <PluginModelRouteActions actions={pluginRegistry.modelRouteActions} modelRoute={modelRoute} token={scope.activeCredential} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />} />; break;
        case 'pricing': page = <PricingPage {...pageProps} />; break;
        case 'tenants': page = <IdentityPage tab="tenants" onNavigate={navigateIdentityTab}><TenantManager token={scope.activeCredential} onChanged={scope.refreshTenants} /></IdentityPage>; break;
        case 'credentials': page = <CredentialsPage {...pageProps} />; break;
        case 'service-credentials': page = <IdentityPage tab="service-credentials" onNavigate={navigateIdentityTab}><ServiceCredentialsPage {...pageProps} /></IdentityPage>; break;
        case 'plugins': page = <PluginsPage {...pageProps} catalog={pluginCatalog.state} reloadCatalog={pluginCatalog.reload} />; break;
        case 'system-settings': page = <>{accessSettings}<SystemSettingsPage {...pageProps} /></>; break;
      }
      const extensions = pluginRegistry.pageExtensions.get(activeRoute);
      if (page && extensions && scope.tenant) {
        page = <>
          <PluginPageExtensions extensions={extensions.before} token={scope.activeCredential} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />
          {page}
          <PluginPageExtensions extensions={extensions.after} token={scope.activeCredential} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />
        </>;
      }
    } else {
      const registered = pluginRegistry.pages.get(activeRoute);
      page = registered
        ? <PluginContributionPage registered={registered} token={scope.activeCredential} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} context={pluginContext} />
        : <div className="notice error" role="alert">This plugin page is no longer installed or available.</div>;
    }
  // A settings user may explicitly replace a credential while tenant
  // discovery is still in flight. Keep only that access form mounted; all
  // tenant-scoped pages remain withheld until discovery resolves.
  } else if (!scope.authenticating || activeRoute === 'system-settings') page = accessSettings;

  const content = <>
    {emptyTenantScope && <div className="console-context"><div><b>{t('operator.noTenants')}</b></div>{activeRoute !== 'tenants' && <Button appearance="secondary" onClick={() => void navigate('tenants')}>{t('tenants.create')}</Button>}</div>}
    {scope.activeCredential && (scope.tenants.length > 1 || activeRoute === 'credentials') && <div className="tenant-scope-switcher"><label className="tenant-picker"><span>{t('operator.tenant')}</span><select value={scope.tenant} onChange={(event) => {
      const tenant = event.target.value;
      void guardedNavigation(() => { clearRequestFilterReload(); reloadPending.current = false; setProxyContext({}); scope.setTenant(tenant); });
    }}>{scope.tenants.map((value) => <option key={value.external_id} value={value.external_id}>{tenantDisplayName(value.external_id, locale)}</option>)}</select></label></div>}
    {showNavigation && <nav className="tabs" role="tablist" aria-label={t('operator.sections')}>{navigation.map((item) => {
      const selected = activeRoute === item.route || activeRoute === 'service-credentials' && item.route === 'tenants' || activeRoute === 'generations' && item.route === 'requests';
      return <button id={`operator-tab-${item.domId}`} role="tab" aria-selected={selected} aria-controls={`operator-panel-${item.domId}`} tabIndex={selected ? 0 : -1} key={item.route} className={selected ? 'active' : ''} onClick={() => navigate(item.route)} onKeyDown={(event) => changeRouteByKeyboard(event, item.route)}>{item.route === 'tenants' ? identityCopy(locale).title : item.route === 'proxy-groups' ? transportProxyGroupCopy(locale).pageTitle : t(item.label)}</button>;
    })}</nav>}
    {scope.unified === true && scope.validated && <div className="console-context"><Button appearance="secondary" disabled={scope.signingOut} onClick={() => { void scope.signOut(); }}>{t('operator.signOut')}</Button></div>}
    {scope.modeUnavailable && <div className="notice error" role="alert">{t('operator.signInUnavailable')}<Button appearance="secondary" onClick={() => window.location.reload()}>{t('operator.retrySignIn')}</Button></div>}
    {scope.error && <div className="notice error" role="alert">{scope.error}</div>}
    {scope.serviceFault && <div className="notice error" role="alert">{scope.serviceFault}<Button appearance="secondary" onClick={scope.retry} disabled={scope.authenticating || scope.signingOut}>{t('common.retry')}</Button></div>}
    <section id={`operator-panel-${pageId(activeRoute)}`} role="tabpanel" aria-labelledby={showNavigation ? `operator-tab-${pageId(activeRoute)}` : undefined} tabIndex={0}>
      {scope.authenticating && !scope.activeCredential && activeRoute !== 'system-settings'
        ? <LoadingState label={t('common.loading')} level="page" />
        : <Fragment key={pageScopeKey}><Suspense fallback={<LoadingState label={t('common.loading')} level="page" />}>{page}</Suspense></Fragment>}
    </section>
  </>;

  const workspace = <PageLoadingRegion scopeKey={pageScopeKey} label={t('common.loading')} busy={scope.authenticating}>{content}</PageLoadingRegion>;
  return embedded ? workspace : <Shell operator>{workspace}</Shell>;
}
