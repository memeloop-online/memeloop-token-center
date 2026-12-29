import { createRoot } from 'react-dom/client';
import { MtcFluentProvider } from '../../src/design-system';
import { I18nProvider } from '../../src/i18n';
import { RoutesPage } from '../../src/operator/pages/ManagementPages';
import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';

activateOperatorFixtureSession('fixture');
createRoot(document.getElementById('root')!).render(
  <I18nProvider><MtcFluentProvider>
    <RoutesPage token="fixture" tenant="alpha" />
  </MtcFluentProvider></I18nProvider>,
);
