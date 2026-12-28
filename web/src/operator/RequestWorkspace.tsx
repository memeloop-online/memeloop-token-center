import { lazy, Suspense, type ComponentProps } from 'react';
import { LoadingState } from '../design-system';
import { useI18n } from '../i18n';
import { RequestsPage } from './pages/RequestsPage';
import { RequestWorkspaceTabs } from './RequestWorkspaceTabs';
import { ImageGenerationQuarantine } from './ImageGenerationQuarantine';

const GenerationWorkspace = lazy(() => import('./GenerationWorkspace').then((module) => ({ default: module.GenerationWorkspace })));

/** Both navigation placements use the same generation management page and URL. */
export function RequestWorkspace({ mode, onModeChange, generationsInSidebar, ...props }: Omit<ComponentProps<typeof RequestsPage>, 'onOpenGenerations'> & {
  mode: 'requests' | 'generations';
  generationsInSidebar: boolean;
  onModeChange: (mode: 'requests' | 'generations') => void;
}) {
  const { t } = useI18n();
  if (mode === 'requests') return <RequestsPage {...props} onOpenGenerations={generationsInSidebar ? undefined : () => onModeChange('generations')} />;
  return <div className="request-generation-workspace">
    {!generationsInSidebar && <div className="panel-title traffic-heading"><h2>{t('sessions.requestsMode')}</h2><RequestWorkspaceTabs selected="generations" onRequests={() => onModeChange('requests')} onGenerations={() => undefined} onSessions={props.onOpenSessions} /></div>}
    <ImageGenerationQuarantine token={props.token} tenant={props.tenant} writeTenant={props.writeTenant ?? props.tenant} />
    <Suspense fallback={<LoadingState label={t('common.loading')} />}><GenerationWorkspace token={props.token} tenant={props.tenant} writeTenant={props.writeTenant} /></Suspense>
  </div>;
}
