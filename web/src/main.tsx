import { lazy, StrictMode, Suspense, useCallback, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { AppShell } from './app/AppShell';
import { useAppLocation } from './app/useAppLocation';
import { configureAppRouting } from './app/routes';
import { SelfPortal, type SelfPortalRoute } from './self/SelfPortal';
import type { OperatorRouteKey } from './operator/scope/operatorRoutes';
import { I18nProvider, useI18n } from './i18n';
import { MtcFluentProvider } from './design-system/MtcFluentProvider';
import { Button, LoadingState } from './design-system';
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
  const [pluginNavigation, setPluginNavigation] = useState<PluginNavigationSection[]>([]);
  const updatePluginNavigation = useCallback((next: PluginNavigationSection[]) => setPluginNavigation(next), []);
  return <AppShell surface={surface} route={route} onNavigate={navigate} pluginNavigation={surface === 'operator' ? pluginNavigation : []}>
    {surface === 'operator'
      ? <Suspense fallback={<Loading />}><Operator route={route as OperatorRouteKey} navigationContext={context} onRouteChange={navigate} onPluginNavigation={updatePluginNavigation} embedded showNavigation={false} /></Suspense>
      : <SelfPortal route={route as SelfPortalRoute} onRouteChange={navigate} embedded showNavigation={false} />}
  </AppShell>;
}

function Bootstrap() {
  const { t } = useI18n();
  const [status, setStatus] = useState<'loading' | 'ready' | 'unavailable'>(location.pathname === '/portal' ? 'ready' : 'loading');
  useEffect(() => {
    if (location.pathname === '/portal') return;
    const controller = new AbortController();
    void (async () => {
      try {
        const response = await fetch('/ui-assets/operator-login-mode', {
          signal: controller.signal, cache: 'no-store', credentials: 'same-origin', redirect: 'error',
        });
        if (!response.ok) throw new Error('Operator configuration unavailable');
        const value: unknown = await response.json();
        if (!value || typeof value !== 'object' || !('unified' in value) || value.unified !== true
          || !('operator_origin' in value) || typeof value.operator_origin !== 'string') throw new Error('Invalid operator configuration');
        if (controller.signal.aborted) return;
        configureAppRouting(value.operator_origin, location.origin);
        setStatus('ready');
      } catch { if (!controller.signal.aborted) setStatus('unavailable'); }
    })();
    return () => controller.abort();
  }, []);
  if (status === 'loading') return <Loading />;
  if (status === 'unavailable') return <div className="notice error" role="alert">{t('operator.signInUnavailable')}<Button onClick={() => location.reload()}>{t('operator.retrySignIn')}</Button></div>;
  return <Application />;
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <I18nProvider>
      <MtcFluentProvider><Bootstrap /></MtcFluentProvider>
    </I18nProvider>
  </StrictMode>,
);
