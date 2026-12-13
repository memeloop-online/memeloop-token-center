import { useState } from 'react';
import type { PluginNavigationSection } from '../../src/operator/pluginContributions';
import { createRoot } from 'react-dom/client';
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

// Real application consumers. The browser test supplies only HTTP fixtures.
function Fixture() {
  const { route, context, navigate } = useAppLocation();
  const [plugins, setPlugins] = useState<PluginNavigationSection[]>([]);
  if (!isOperatorRouteKey(route) && !isPluginRouteKey(route)) return null;
  return <AppShell surface="operator" route={route} onNavigate={navigate} pluginNavigation={plugins}>
    <Operator route={route} navigationContext={context} onRouteChange={navigate} onPluginNavigation={setPlugins} embedded showNavigation={false} />
  </AppShell>;
}
createRoot(document.getElementById('root')!).render(
  <I18nProvider><MtcFluentProvider><AppBootstrap><Fixture /></AppBootstrap></MtcFluentProvider></I18nProvider>,
);
