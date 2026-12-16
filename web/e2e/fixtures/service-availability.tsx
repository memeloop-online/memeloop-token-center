import { createRoot } from 'react-dom/client';
import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { AppShell } from '../../src/app/AppShell';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/app-shell.css';

createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider>
  <AppShell surface="operator" route="tenants" onNavigate={() => {}}>
    <h1>Existing application shell</h1>
  </AppShell>
</MtcFluentProvider></I18nProvider>);
