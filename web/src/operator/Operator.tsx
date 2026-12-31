import { emptyTypedFilterAst } from './traffic/requestTraffic';
import { Fragment, lazy, Suspense, useEffect, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from 'react';
import { Shell } from '../components';
import { PublicLanding } from '../app/PublicLanding';
import { AppearanceSettings } from '../app/AppearanceSettings';
import { operatorRoutesFor, pricingAccessFor } from './scope/operatorAccess';
import { useI18n } from '../i18n';
import { tenantDisplayName } from '../tenantDisplayName';
import type { RequestView, TypedFilterAst, UsageAnalysisSessionBucket } from '../types';
import { requestThreadOrigin } from '../sessionThread.js';
import './operator.css';
import './managementSurfaces.css';
import '../plugins/pluginUiSlot.css';
import type { SessionFocus } from './SessionMonitor';
import type { RequestDrilldown } from './overviewDrilldown';
import { isUnlinkedSession, restoreRequestSessionOrigin, unlinkedRequestFilter, type SessionRequestOrigin } from './sessionNavigation';
import { useOperatorDirectory } from './hooks/useOperatorDirectory';
import { useOperatorScope } from './hooks/useOperatorScope';
import { TenantDirectoryControls } from './TenantDirectoryControls';
import { useOperatorRequestStream } from './hooks/useOperatorRequestStream';
import { useRequestRefreshPreference } from './hooks/useRequestRefreshPreference';
import { defaultSessionRefreshInterval, sessionRefreshPreferenceKey } from './sessionRefresh.js';
import { isOperatorRouteKey, type OperatorRouteKey } from './scope/operatorRoutes';
import { isPluginRouteKey } from '../app/routes';
import { useGuardedNavigation } from '../app/NavigationGuard';
import { resolvePluginNavigationContext, type PluginNavigationContext } from './pluginNavigationContext';
import { GuardedManagementPage, PersonalSettingsPage } from './pages/IdentityPage';
import { identityCopy } from './identityCopy';
import { transportProxyGroupCopy } from './transportProxyGroupCopy';
import { operatorLoginHref } from '../app/routes';
import type { ProxyGroupNavigationContext } from '../app/proxyGroupNavigation';
import { Notice, Button, Field, Input, LoadingState, PageLoadingRegion, Select } from '../design-system';
import {
  PluginContributionPage,
  PluginModelRouteActions,
  PluginUpstreamAccountResetSettings,
  PluginOverviewCards,
  PluginPageExtensions,
  navigationWithGenerations,
  registerOperatorPluginContributions,
  type PluginNavigationSection,
} from './pluginContributions';
import type { PluginRouteKey } from '../app/routes';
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
  renderWorkspace?: (content: ReactNode, navigation: PluginNavigationSection[], allowedRoutes: ReadonlySet<string>, account: ReactNode) => ReactNode;
  onReplaceRoute?: (route: OperatorApplicationRoute) => void;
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
  { route: 'identity', label: '', domId: 'identity' },
  { route: 'tenants', label: 'nav.tenants', domId: 'tenants' },
  { route: 'credentials', label: 'nav.credentials', domId: 'credentials' },
  { route: 'service-credentials', label: 'nav.services', domId: 'service-credentials' },
  { route: 'plugins', label: 'nav.plugins', domId: 'plugins' },
  { route: 'system-settings', label: 'nav.settings', domId: 'system-settings' },
];

function pageId(route: OperatorApplicationRoute) {
  if (route === 'generations') return 'requests';
  return navigation.find((item) => item.route === route)?.domId ?? route;
}

export function Operator({ route, onRouteChange, onReplaceRoute, onPluginNavigation, renderWorkspace, navigationContext, embedded = false, showNavigation = true }: OperatorProps = {}) {
  const { t, locale } = useI18n();
  const scope = useOperatorScope();
  const guardedNavigation = useGuardedNavigation();
  const [proxyContext, setProxyContext] = useState<ProxyGroupNavigationContext>(() => navigationContext ?? {});
  const [internalRoute, setInternalRoute] = useState<OperatorApplicationRoute>('requests');
  const [sessionFocus, setSessionFocus] = useState<SessionFocus>();
  const [requestFocus, setRequestFocus] = useState<{ requestId: string; revision: number; restore?: { scrollY: number; openDetail: boolean } }>();
  const [requestDrilldown, setRequestDrilldown] = useState<(RequestDrilldown & { token: string; tenant: string })>();
  const requestDrilldownRevision = useRef(0);
  const pluginCatalog = useOperatorDirectory(
    scope.pluginSessionKey, scope.directoryAttempt,
    scope.readDirectory,
    t('common.requestFailed'),
  );
  const pluginManifests = pluginCatalog.state.kind === 'ready' ? pluginCatalog.state.value : undefined;
  const pluginRegistry = useMemo(() => registerOperatorPluginContributions(pluginManifests ?? []), [pluginManifests]);
  const sessionScope = useRef({ key: '', generation: 0 });
  if (sessionScope.current.key !== scope.activeSessionKey) {
    sessionScope.current = {
      key: scope.activeSessionKey,
      generation: sessionScope.current.generation + 1,
    };
  }
  const filterScope = `${sessionScope.current.generation}:${scope.tenant}`;
  const [reloadSnapshot] = useState(readRequestFilterReload);
  const reloadPending = useRef(true);
  const [requestFilters, setRequestFilters] = useState({ scope: filterScope, ast: emptyTypedFilterAst, revision: 0 });
  let restoredFilters: TypedFilterAst | undefined;
  if (reloadPending.current && scope.loginCycle && scope.validated && scope.status.kind === 'ready'
    && scope.tenants.some(tenant => tenant.external_id === scope.tenant)) {
    reloadPending.current = false;
    if (reloadSnapshot?.cycle === scope.loginCycle && reloadSnapshot.tenant === scope.tenant) restoredFilters = reloadSnapshot.ast;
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
  const requestedRoute = route ?? internalRoute;
  const mountableRoutes = operatorRoutesFor(scope.sessionAccess, Boolean(scope.tenant));
  const routes = scope.canSelectKnownTenant || scope.tenantPage ? operatorRoutesFor(scope.sessionAccess, true) : mountableRoutes;
  const allowedRoutes = new Set<string>(routes);
  if (scope.activeSessionKey) allowedRoutes.add('identity');
  if (scope.activeSessionKey && renderWorkspace) {
    allowedRoutes.add('system-settings');
  }
  if (scope.tenant && allowedRoutes.has('plugins')) {
    for (const key of pluginRegistry.pages.keys()) allowedRoutes.add(key);
  }
  const canGroupGenerations = Boolean((renderWorkspace || onPluginNavigation) && scope.tenant
    && allowedRoutes.has('plugins') && allowedRoutes.has('generations'));
  const pluginNavigation = useMemo(() => canGroupGenerations
    ? navigationWithGenerations(pluginRegistry) : pluginRegistry.navigation, [canGroupGenerations, pluginRegistry]);
  const generationsInSidebar = pluginNavigation.some(section => section.includesGenerations);
  const visibleNavigation = navigation.filter(item => allowedRoutes.has(item.route));
  const pluginRoute = isPluginRouteKey(requestedRoute) && Boolean(scope.tenant) && allowedRoutes.has('plugins');
  const fallback = scope.validated && !allowedRoutes.has(requestedRoute) && !pluginRoute ? mountableRoutes[0] ?? routes[0] : undefined;
  const activeRoute = fallback ?? requestedRoute;
  // Never deliver a pending exact selection to a different workspace.
  useEffect(() => { scope.cancelTenantLookup(); }, [activeRoute]);
  useEffect(() => {
    if (!fallback) return;
    if (route === undefined) setInternalRoute(fallback);
    (onReplaceRoute ?? onRouteChange)?.(fallback);
  }, [fallback, route, onReplaceRoute, onRouteChange]);
  const [pluginNavigationContext, setPluginNavigationContext] = useState<PluginNavigationContext>();
  const pluginContext = resolvePluginNavigationContext(pluginNavigationContext, activeRoute, sessionScope.current.generation, scope.tenant);
  useEffect(() => { setPluginNavigationContext(undefined); }, [scope.activeSessionKey, scope.tenant]);
  useEffect(() => {
    setPluginNavigationContext(current => current?.route === activeRoute ? current : undefined);
  }, [activeRoute]);
  // Tenant management is global. Revalidating its own rename/archive must not
  // remount the page or lose the exact result. Explicit guarded switches still do.
  const [managerRevision, setManagerRevision] = useState(0);
  const pageScopeKey = `${sessionScope.current.generation}:${activeRoute === 'tenants' ? managerRevision : scope.tenant}:${activeRoute}`;
  const trafficRefresh = useRequestRefreshPreference();
  const sessionRefresh = useRequestRefreshPreference(sessionRefreshPreferenceKey, defaultSessionRefreshInterval);
  const requestRefresh = activeRoute === 'sessions' ? sessionRefresh : trafficRefresh;
  const stream = useOperatorRequestStream({
    token: scope.activeSessionKey,
    tenant: scope.tenant,
    // A credential is not a resolved resource scope. Do not open an
    // all-tenant stream while tenant discovery or a scope replacement is in
    // flight; the explicit tenant is part of the stream authorization.
    enabled: Boolean(scope.activeSessionKey && scope.validated && scope.tenant && allowedRoutes.has(activeRoute))
      && (activeRoute === 'requests' || activeRoute === 'sessions'),
    disconnectedMessage: t('traffic.streamDisconnected'),
    intervalMs: requestRefresh.intervalMs,
    paused: requestRefresh.paused,
  });

  useEffect(() => {
    onPluginNavigation?.(pluginNavigation);
  }, [onPluginNavigation, pluginNavigation]);

  useEffect(() => {
    if (route) setProxyContext(navigationContext ?? {});
  }, [route, navigationContext]);

  const proxyTarget = activeRoute === 'proxy-groups' && allowedRoutes.has(activeRoute) ? proxyContext.tenant : undefined;
  useEffect(() => {
    if (!proxyTarget || proxyTarget === scope.tenant || !scope.validated || scope.revalidating || scope.signingOut) return;
    if (scope.setTenant(proxyTarget) || !scope.tenantPage) return;
    let current = true;
    void scope.browseTenants({ exact: proxyTarget }, commit => { if (current) commit(); });
    return () => { current = false; };
    // The lookup itself changes progress/error state, not the target or session.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [proxyTarget, scope.activeSessionKey, scope.tenantPage, scope.tenant, scope.validated, scope.revalidating, scope.signingOut]);

  function switchTenant(commit: () => boolean) {
    void guardedNavigation(() => {
      if (!commit()) return;
      if (activeRoute === 'tenants') setManagerRevision(revision => revision + 1);
      clearRequestFilterReload();
      reloadPending.current = false;
      setProxyContext({});
    });
  }

  async function navigate(next: OperatorApplicationRoute, context?: ProxyGroupNavigationContext, pluginContext?: Record<string, unknown>) {
    if (next === activeRoute || !allowedRoutes.has(next)) return false;
    return guardedNavigation(() => {
      setPluginNavigationContext(pluginContext ? { route: next, credentialGeneration: sessionScope.current.generation, tenant: scope.tenant, value: pluginContext } : undefined);
      if (route === undefined) setInternalRoute(next);
      onRouteChange?.(next, context);
      requestAnimationFrame(() => document.getElementById('app-main-content')?.focus({ preventScroll: true }));
    });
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
    const visibleRoutes = visibleNavigation.map(item => item.route);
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

  function openSessionById(sessionId: string, keyId?: string, origin?: string | SessionRequestOrigin, request?: RequestView) {
    if (isUnlinkedSession(sessionId)) {
      openUnlinkedRequests(sessionId, keyId);
      return;
    }
    const requestOrigin = activeRoute === 'overview' || activeRoute === 'requests' ? {
      route: activeRoute,
      requestId: typeof origin === 'string' ? origin : origin?.requestId,
      thread: typeof origin === 'object' ? origin.thread : requestThreadOrigin(request),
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
      token: scope.activeSessionKey,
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

  const activeRequestDrilldown = requestDrilldown?.token === scope.activeSessionKey && requestDrilldown.tenant === scope.tenant
    ? requestDrilldown
    : undefined;

  const signOutAction = scope.sessionKey && <Button appearance="secondary" disabled={scope.signingOut} onClick={() => { void scope.signOut(); }}>{t('operator.signOut')}</Button>;
  const signOut = !scope.signOutError && signOutAction;
  const notices = <>
    {scope.signOutError && <Notice action={signOutAction}>{scope.signOutError}</Notice>}
    {scope.error && <Notice>{scope.error}</Notice>}
    {scope.serviceFault && <Notice action={<Button appearance="secondary" onClick={scope.retry} disabled={scope.authenticating || scope.signingOut}>{t('common.retry')}</Button>}>{scope.serviceFault}</Notice>}
  </>;
  if (!scope.activeSessionKey) {
    if (scope.authenticating) return <LoadingState label={t('common.loading')} level="page" />;
    const loginHref = operatorLoginHref(activeRoute, navigationContext ?? proxyContext);
    return <PublicLanding surface="operator">
      {notices}
      {scope.status.kind === 'disconnected' && loginHref && <Button as="a" appearance="primary" href={loginHref}>{t('operator.signIn')}</Button>}
      {signOut}
    </PublicLanding>;
  }
  const sessionDisplay = scope.status.kind === 'ready' && !scope.revalidating ? scope.sessionDisplay : undefined;

  const emptyTenantScope = Boolean(scope.activeSessionKey && scope.validated && scope.tenantDirectoryKnown
    && scope.status.kind === 'ready' && !scope.tenant && scope.tenants.length === 0);
  let page: ReactNode = null;
  // A known-tenant entry can be visible before the user supplies an exact ID.
  // Never turn that empty selection into an all-tenant resource request.
  if (activeRoute === 'identity') {
    page = allowedRoutes.has('identity') && <PersonalSettingsPage session={sessionDisplay}>{signOut}</PersonalSettingsPage>;
  } else if (proxyTarget && proxyTarget !== scope.tenant) {
    page = <div role="status">{scope.finding || scope.revalidating ? t('common.loading') : t('tenants.notFound')}</div>;
  } else if (activeRoute === 'system-settings' && !mountableRoutes.includes(activeRoute)) {
    page = <AppearanceSettings />;
  } else if (scope.activeSessionKey && scope.validated && (isOperatorRouteKey(activeRoute) ? mountableRoutes.includes(activeRoute) : pluginRoute)) {
    const pageProps = { token: scope.activeSessionKey, tenant: scope.tenant, writeTenant: scope.writeTenant, tenants: scope.tenants };
    if (isOperatorRouteKey(activeRoute)) {
      switch (activeRoute) {
        case 'overview': page = <><OverviewPage {...pageProps} onNavigate={navigate} onRequestDrilldown={queueRequestDrilldown} onOpenUsageSession={openSession} onOpenRequest={openRequestById} onOpenSession={openSessionById} /><PluginOverviewCards cards={pluginRegistry.overviewCards} token={scope.activeSessionKey} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} /></>; break;
        case 'requests':
        case 'generations': page = <RequestWorkspace mode={activeRoute === 'generations' ? 'generations' : 'requests'} generationsInSidebar={generationsInSidebar} onModeChange={(mode) => navigate(mode)} {...pageProps} requestRefresh={requestRefresh} streamOverflowRevision={stream.overflowRevision} onProtectRequests={stream.protectRequests} liveEvents={stream.events.current} streamRevision={stream.revision} streamState={stream.state} streamError={stream.error} onOpenSessions={() => navigate('sessions')} onOpenSession={openSessionById} requestFocus={requestFocus} onRequestFocusHandled={(revision) => setRequestFocus((current) => current?.revision === revision ? undefined : current)} appliedFilters={activeRequestFilters} onApplyFilters={applyRequestFilters} requestDrilldown={activeRequestDrilldown} onRequestDrilldownHandled={(revision) => setRequestDrilldown((current) => current?.revision === revision ? undefined : current)} />; break;
        case 'sessions': page = <SessionsPage {...pageProps} focus={sessionFocus} sessionEvents={stream.sessionEvents} streamState={stream.state} streamError={stream.error} requestRefresh={requestRefresh} onOpenRequests={() => navigate('requests')} onOpenGenerations={generationsInSidebar ? undefined : () => navigate('generations')} onOpenUnlinkedRequests={openUnlinkedRequests} onReturnOrigin={returnFromSession} />; break;
        case 'usage': page = <UsagePage {...pageProps} onOpenSession={openSession} />; break;
        case 'providers': page = <ProvidersPage {...pageProps} tenantBound={scope.sessionAccess?.authorizationScope === 'tenant'} renderResetSettings={(account, snapshot) => <PluginUpstreamAccountResetSettings contributions={pluginRegistry.upstreamAccountResetSettings} quotaSnapshot={snapshot} token={scope.activeSessionKey} accountId={account.id} accountName={account.name} provider={account.driver} tenant={account.tenant_external_id ?? scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />} onOpenProxyGroups={openProxyGroups} onOpenRequest={openRequestById} onOpenPricing={(tenant) => {
          if (!allowedRoutes.has('pricing')) return;
          if (tenant !== scope.tenant && !scope.setTenant(tenant)) {
            if (scope.tenantPage) void scope.browseTenants({ exact: tenant }, commit => { if (commit()) void navigate('pricing'); });
            return;
          }
          navigate('pricing');
        }} />; break;
        case 'proxy-groups': page = <ProxyGroupsPage token={scope.activeSessionKey} tenant={scope.tenant} initialAccountId={!proxyContext.tenant || proxyContext.tenant === scope.tenant ? proxyContext.accountId : undefined} onBack={() => navigate('providers')} />; break;
        case 'routes': page = <RoutesPage {...pageProps} renderModelRouteActions={(modelRoute) => <PluginModelRouteActions actions={pluginRegistry.modelRouteActions} modelRoute={modelRoute} token={scope.activeSessionKey} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />} />; break;
        case 'pricing': page = <PricingPage {...pageProps} pricingAccess={pricingAccessFor(scope.sessionAccess)} />; break;
        case 'tenants': page = <GuardedManagementPage><TenantManager token={scope.activeSessionKey} epoch={scope.sessionEpoch} signingOut={scope.signingOut} onSessionChanged={scope.rejectManagementSession} onChanged={scope.managementChanged} /></GuardedManagementPage>; break;
        case 'credentials': page = <CredentialsPage {...pageProps} />; break;
        case 'service-credentials': page = <GuardedManagementPage><ServiceCredentialsPage {...pageProps} writeTenant={scope.sessionAccess?.scopes?.includes('service_tokens:write') ? scope.writeTenant : ''} /></GuardedManagementPage>; break;
        case 'plugins': page = <PluginsPage {...pageProps} catalog={pluginCatalog.state} reloadCatalog={pluginCatalog.reload} />; break;
        case 'system-settings': page = <><AppearanceSettings /><SystemSettingsPage {...pageProps} /></>; break;
      }
      // The directory can arrive after the page. Keep the page in the same
      // sibling slot so adding an extension cannot remount it and repeat reads.
      if (page && scope.tenant) {
        const extensions = pluginRegistry.pageExtensions.get(activeRoute) ?? { before: [], after: [] };
        page = <>
          <PluginPageExtensions extensions={extensions.before} token={scope.activeSessionKey} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />
          {page}
          <PluginPageExtensions extensions={extensions.after} token={scope.activeSessionKey} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} />
        </>;
      }
    } else {
      const registered = pluginRegistry.pages.get(activeRoute);
      page = registered
        ? <PluginContributionPage registered={registered} token={scope.activeSessionKey} tenant={scope.tenant} locale={locale} onNavigate={navigateFromPlugin} context={pluginContext} />
        : pluginCatalog.state.kind === 'failed'
          ? <Notice action={<Button appearance="secondary" onClick={() => { void pluginCatalog.reload(); }}>{t('common.retry')}</Button>}>{t('operator.directoryFailed')}</Notice>
          : pluginCatalog.state.kind === 'ready'
            ? <div className="notice" role="status">{t('operator.directoryAbsent')}</div>
            : <div className="notice" role="status">{t('operator.directoryLoading')}</div>;
    }
  }

  // Keep the complete grant label in personal settings, not in the sidebar.
  const accountName = sessionDisplay?.displayName.trim().replace(/\s+\(authentik console\)$/i, '') ?? identityCopy(locale).sessionTitle;
  const account = <span className="operator-session-display" title={accountName}>
    <span className="app-avatar" aria-hidden="true">{Array.from(accountName)[0]?.toLocaleUpperCase(locale)}</span>
    <b>{accountName}</b>
  </span>;
  const personal = activeRoute === 'identity' || (activeRoute === 'system-settings' && !routes.includes(activeRoute));
  const content = <>
    {!personal && <>
    {emptyTenantScope && <div className="console-context"><div><b>{t('operator.noTenants')}</b></div>{activeRoute !== 'tenants' && allowedRoutes.has('tenants') && scope.sessionAccess?.scopes?.includes('tenants:write') && <Button appearance="secondary" onClick={() => void navigate('tenants')}>{t('tenants.create')}</Button>}</div>}
    {!emptyTenantScope && routes.length === 0 && <div className="notice" role="status">{scope.sessionAccess?.scopes
      ? (locale.startsWith('zh') ? '当前账号暂无可访问页面。' : 'No pages are available for this account.')
      : (locale.startsWith('zh') ? '暂时无法获取账号权限。' : 'Account permissions are unavailable.')}</div>}
    {scope.canSelectKnownTenant && <form key={`${scope.activeSessionKey}:${scope.tenant}`} className="tenant-scope-switcher" onSubmit={event => {
      event.preventDefault();
      const tenant = String(new FormData(event.currentTarget).get('tenant') ?? '').trim();
      if (!tenant || tenant === scope.tenant) return;
      void guardedNavigation(() => { clearRequestFilterReload(); reloadPending.current = false; setProxyContext({}); scope.selectKnownTenant(tenant); });
    }}>
      <Field className="tenant-picker" label={t('tenants.name')}><Input name="tenant" required defaultValue={scope.tenant} /></Field>
      <Button type="submit" appearance="primary">{locale.startsWith('zh') ? '使用此租户' : 'Use tenant'}</Button>
    </form>}
    {!scope.canSelectKnownTenant && scope.activeSessionKey && (scope.tenantPage || scope.tenants.length > 1 || activeRoute === 'credentials') && <div className="tenant-scope-switcher"><Field className="tenant-picker" label={t('operator.tenant')}><Select value={scope.tenant} disabled={scope.signingOut || scope.revalidating} onChange={(event) => {
      const tenant = event.target.value;
      switchTenant(() => scope.setTenant(tenant));
    }}>{!scope.tenant && <option disabled value="">{t('tenants.choose')}</option>}{scope.tenants.map((value) => <option key={value.external_id} value={value.external_id}>{tenantDisplayName(value.external_id, locale)}</option>)}</Select></Field>
      {scope.tenantPage && <TenantDirectoryControls key={scope.activeSessionKey} page={scope.tenantPage} switchScope={activeRoute !== 'service-credentials'} disabled={scope.finding || scope.revalidating || scope.signingOut || scope.status.kind !== 'ready'} onRead={position => void scope.browseTenants(position, activeRoute === 'service-credentials' ? undefined : switchTenant)} />}
      {scope.lookupError && <Notice>{scope.lookupError}</Notice>}
    </div>}
    </>}
    {showNavigation && visibleNavigation.length > 0 && <nav className="tabs" role="tablist" aria-label={t('operator.sections')}>{visibleNavigation.map((item) => {
      const selected = activeRoute === item.route || activeRoute === 'generations' && item.route === 'requests';
      return <button id={`operator-tab-${item.domId}`} role="tab" aria-selected={selected} aria-controls={`operator-panel-${item.domId}`} tabIndex={selected ? 0 : -1} key={item.route} className={selected ? 'active' : ''} onClick={() => navigate(item.route)} onKeyDown={(event) => changeRouteByKeyboard(event, item.route)}>{item.route === 'identity' ? identityCopy(locale).personal : item.domId === 'tenants' ? identityCopy(locale).title : item.route === 'proxy-groups' ? transportProxyGroupCopy(locale).pageTitle : t(item.label)}</button>;
    })}</nav>}
    {!renderWorkspace && activeRoute !== 'identity' && signOut}
    {scope.revalidating && scope.validated && <div className="visually-hidden" role="status">{t('operator.sessionRevalidating')}</div>}
    {notices}
    <section id={`operator-panel-${pageId(activeRoute)}`} role="tabpanel" aria-labelledby={showNavigation ? `operator-tab-${pageId(activeRoute)}` : undefined} tabIndex={0}>
      <Fragment key={pageScopeKey}><Suspense fallback={<LoadingState label={t('common.loading')} level="page" />}>{page}</Suspense></Fragment>
    </section>
  </>;

  const workspace = <PageLoadingRegion scopeKey={pageScopeKey} label={t('common.loading')} busy={scope.authenticating}>{content}</PageLoadingRegion>;
  if (renderWorkspace) return renderWorkspace(workspace, pluginNavigation, allowedRoutes, account);
  return embedded ? workspace : <Shell operator>{workspace}</Shell>;
}
