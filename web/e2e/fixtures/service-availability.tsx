import { createRoot } from 'react-dom/client';
import { I18nProvider } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { ServiceStatusNotice } from '../../src/app/ServiceStatusNotice';
import '../../src/app-shell.css';

createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider>
  <main><h1>Existing application shell</h1></main><ServiceStatusNotice />
</MtcFluentProvider></I18nProvider>);
