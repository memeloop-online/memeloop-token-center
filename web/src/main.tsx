import { lazy, StrictMode, Suspense, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { AppShell } from './app/AppShell';
import { NavigationGuardProvider } from './app/NavigationGuard';
import { useAppLocation } from './app/useAppLocation';
import { AppBootstrap } from './app/AppBootstrap';
import { SelfPortal, type SelfPortalRoute } from './self/SelfPortal';
import type { OperatorRouteKey } from './operator/scope/operatorRoutes';
import { I18nProvider, useI18n } from './i18n';
import { MtcFluentProvider } from './design-system/MtcFluentProvider';
import { LoadingState } from './design-system';
import type { PluginNavigationSection } from './operator/pluginContributions';
import './styles.css';
import './theme.css';
import './app-shell.css';
import './styles/metrics.css';
import './styles/request-table.css';
import './sessionViews.css';

const Operator = lazy(() => import('./operator/Operator').then((module) => ({ default: module.Operator })));

function Loading() {
  const { t } = useI18n();
  return <LoadingState label={t('common.loading')} level="page" />;
}

function Application() {
  const { surface, route, context, navigate } = useAppLocation();
  function renderWorkspace(content: ReactNode, pluginNavigation?: PluginNavigationSection[], allowedRoutes?: ReadonlySet<string>, account?: ReactNode) {
    return <AppShell surface={surface} route={route} onNavigate={navigate} pluginNavigation={pluginNavigation} allowedRoutes={allowedRoutes} account={account}>{content}</AppShell>;
  }
  return <NavigationGuardProvider controller={navigate.navigationGuard}>
    {surface === 'operator'
      ? <Suspense fallback={<Loading />}><Operator route={route as OperatorRouteKey} navigationContext={context} onRouteChange={navigate} onReplaceRoute={next => navigate(next, true)} renderWorkspace={renderWorkspace} showNavigation={false} /></Suspense>
      : <SelfPortal route={route as SelfPortalRoute} onRouteChange={navigate} renderWorkspace={renderWorkspace} showNavigation={false} />}
  </NavigationGuardProvider>;
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <I18nProvider>
      <MtcFluentProvider><AppBootstrap><Application /></AppBootstrap></MtcFluentProvider>
    </I18nProvider>
  </StrictMode>,
);
