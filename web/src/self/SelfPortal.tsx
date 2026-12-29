import { lazy, Suspense, useEffect, useLayoutEffect, useRef, useState, type FormEvent, type ReactNode } from 'react';
import { api } from '../api';
import { CopyButton } from '../CopyButton.js';
import { Shell } from '../components';
import { PublicLanding } from '../app/PublicLanding';
import { AppearanceSettings } from '../app/AppearanceSettings';
import { Notice, Button, Field, Input, LoadingState, PageLoadingRegion } from '../design-system';
import { clearRememberedCredential, readRememberedCredential, rememberCredential } from '../credentialStorage';
import { useI18n } from '../i18n';
import type { KeyView, RequestDetail, RequestView } from '../types';
import { requestThreadOrigin, type ThreadOrigin } from '../sessionThread.js';
import { selfErrorMessage, selfLoginErrorMessage } from './errors';
import { type SelfPortalRoute } from './routes';
import { SelfPortalNavigation } from './SelfPortalNavigation';
import { RequestDetailDrawer } from './SelfDrawers';
import './SelfPortal.css';

const GeneratePage = lazy(() => import('./GeneratePage').then((module) => ({ default: module.GeneratePage })));
const GenerationsPage = lazy(() => import('./GenerationsPage').then((module) => ({ default: module.GenerationsPage })));
const OverviewPage = lazy(() => import('./OverviewPage').then((module) => ({ default: module.OverviewPage })));
const RequestsPage = lazy(() => import('./RequestsPage').then((module) => ({ default: module.RequestsPage })));
const SessionsPage = lazy(() => import('./SessionsPage').then((module) => ({ default: module.SessionsPage })));
const UsagePage = lazy(() => import('./UsagePage').then((module) => ({ default: module.UsagePage })));

export type { SelfPortalRoute } from './routes';
export { isSelfPortalRoute, selfPortalRouteFromSearch, selfPortalRoutes, selfPortalSearchForRoute } from './routes';

export interface SelfPortalProps {
  /** Controlled page key. Omit it to let the portal own its active page. */
  route?: SelfPortalRoute;
  /** Receives navigation intent in both controlled and uncontrolled modes. */
  onRouteChange?: (route: SelfPortalRoute) => void;
  /** Hide local tabs when a surrounding application shell owns navigation. */
  showNavigation?: boolean;
  /** Render content only when a surrounding application shell already provides Shell. */
  embedded?: boolean;
  renderWorkspace?: (content: ReactNode) => ReactNode;
}

export function SelfPortal({ route, onRouteChange, renderWorkspace, showNavigation = true, embedded = false }: SelfPortalProps = {}) {
  const { t } = useI18n();
  const [internalRoute, setInternalRoute] = useState<SelfPortalRoute>('overview');
  const activeRoute = route ?? internalRoute;
  const [credential, setCredential] = useState(() => readRememberedCredential('self'));
  const [credentialInput, setCredentialInput] = useState('');
  const [credentialVisible, setCredentialVisible] = useState(false);
  const [credentialView, setCredentialView] = useState<KeyView>();
  const [requestDetail, setRequestDetail] = useState<RequestDetail>();
  const [sessionFocus, setSessionFocus] = useState<{ sessionId: string; requestId?: string; thread?: ThreadOrigin }>();
  const [error, setError] = useState('');
  const [authenticating, setAuthenticating] = useState(Boolean(credential));
  const [credentialScopeGeneration, setCredentialScopeGeneration] = useState(0);
  const credentialScopeRef = useRef(0);
  const authSequence = useRef(0);
  const authController = useRef<AbortController | undefined>(undefined);
  const detailSequence = useRef(0);
  const detailController = useRef<AbortController | undefined>(undefined);

  // The enclosing shell can change routes without calling navigate().
  useLayoutEffect(() => {
    setRequestDetail(undefined);
    return () => {
      detailSequence.current += 1;
      detailController.current?.abort();
    };
  }, [activeRoute]);

  function navigate(next: SelfPortalRoute) {
    if (route === undefined) setInternalRoute(next);
    setError('');
    onRouteChange?.(next);
  }

  async function authenticate(value: string, replaceCredential: boolean) {
    const nextCredential = value.trim();
    if (!nextCredential) return;
    const sequence = ++authSequence.current;
    authController.current?.abort();
    const controller = new AbortController();
    authController.current = controller;
    setAuthenticating(true);
    setError('');
    try {
      const view = await api<KeyView>('/self/v1/key', nextCredential, { signal: controller.signal });
      if (sequence !== authSequence.current || controller.signal.aborted) return;
      detailSequence.current += 1;
      detailController.current?.abort();
      setRequestDetail(undefined);
      setSessionFocus(undefined);
      rememberCredential('self', nextCredential);
      setCredential(nextCredential);
      setCredentialView(view);
      credentialScopeRef.current += 1;
      setCredentialScopeGeneration((current) => current + 1);
      if (replaceCredential) {
        setCredentialInput('');
        setCredentialVisible(false);
      }
    } catch (reason) {
      if (sequence !== authSequence.current || controller.signal.aborted) return;
      setCredentialView(undefined);
      setError(selfLoginErrorMessage(reason, t, t('common.requestFailed')));
    } finally {
      if (sequence === authSequence.current) setAuthenticating(false);
    }
  }

  function submitCredential(event: FormEvent) {
    event.preventDefault();
    void authenticate(credentialInput, true);
  }

  function clearCredential() {
    authSequence.current += 1;
    authController.current?.abort();
    detailSequence.current += 1;
    detailController.current?.abort();
    clearRememberedCredential('self');
    setCredential('');
    setCredentialInput('');
    setCredentialVisible(false);
    setCredentialView(undefined);
    setRequestDetail(undefined);
    setSessionFocus(undefined);
    setError('');
    setAuthenticating(false);
    credentialScopeRef.current += 1;
    setCredentialScopeGeneration((current) => current + 1);
  }

  async function openRequest(request: RequestView) {
    const sequence = ++detailSequence.current;
    detailController.current?.abort();
    const controller = new AbortController();
    detailController.current = controller;
    const expectedCredential = credential;
    const expectedScope = credentialScopeRef.current;
    try {
      const detail = await api<RequestDetail>(`/self/v1/requests/${request.request_id}`, expectedCredential, { signal: controller.signal });
      if (sequence === detailSequence.current && !controller.signal.aborted && expectedScope === credentialScopeRef.current) setRequestDetail(detail);
    } catch (reason) {
      if (sequence === detailSequence.current && !controller.signal.aborted) setError(selfErrorMessage(reason, t, t('self.detailFailed')));
    }
  }

  function openSession(sessionId: string, _keyId?: string, requestId?: string, request?: RequestView) {
    setSessionFocus({ sessionId, requestId, thread: credentialView ? requestThreadOrigin(request, credentialView) : undefined });
    navigate('sessions');
  }

  useEffect(() => {
    if (credential) void authenticate(credential, false);
    return () => {
      authSequence.current += 1;
      authController.current?.abort();
    };
  }, []);

  if (!credentialView) {
    if (credential && authenticating && !credentialInput) return <LoadingState label={t('common.loading')} level="page" />;
    return <PublicLanding surface="portal">
      <form className="credential" onSubmit={submitCredential}>
        <Field label={t('self.credential')}><Input autoComplete="off" type={credentialVisible ? 'text' : 'password'} value={credentialInput} onChange={(event) => setCredentialInput(event.target.value)} placeholder={t('self.placeholder')} contentAfter={<Button type="button" appearance="subtle" className="credential-visibility" aria-pressed={credentialVisible} onClick={() => setCredentialVisible((visible) => !visible)}>{t(credentialVisible ? 'common.hide' : 'common.show')}</Button>} /></Field>
        <Button appearance="primary" type="submit" disabled={authenticating || !credentialInput.trim()}>{authenticating ? t('common.loading') : t('common.load')}</Button>
        {credentialInput.trim() && <CopyButton value={credentialInput} label={t('common.copySecret')} />}
        {credential && <><CopyButton value={credential} label={t('common.copySecret')} /><Button type="button" appearance="secondary" className="clear-credential" onClick={clearCredential}>{t('common.clearCredential')}</Button></>}
      </form>
      {error && <Notice>{error}</Notice>}
    </PublicLanding>;
  }

  let page: ReactNode = null;
  const pageProps = { credential, credentialView, onError: setError };
  switch (activeRoute) {
    case 'system-settings':
      page = <AppearanceSettings />;
      break;
    case 'overview':
      page = <OverviewPage {...pageProps} onOpenRequest={(request) => void openRequest(request)} onOpenSession={openSession} />;
      break;
    case 'requests':
      page = <RequestsPage {...pageProps} onOpenRequest={(request) => void openRequest(request)} onOpenSession={openSession} />;
      break;
    case 'sessions':
      page = <SessionsPage key={sessionFocus?.requestId ?? sessionFocus?.sessionId} {...pageProps} focusSessionId={sessionFocus?.sessionId} focusRequestId={sessionFocus?.requestId} initialThread={sessionFocus?.thread} onOpenRequest={(request) => void openRequest(request)} />;
      break;
    case 'usage':
      page = <UsagePage {...pageProps} />;
      break;
    case 'generations':
      page = <GenerationsPage {...pageProps} />;
      break;
    case 'generate':
      page = <GeneratePage credential={credential} onError={setError} />;
      break;
  }
  const credentialScopeKey = `${credentialView.key_id}:${credentialView.credential_generation}:${credentialScopeGeneration}`;

  const content = <PageLoadingRegion scopeKey={`${credential}\0${credentialScopeKey}\0${activeRoute}`} label={t('common.loading')}><div className="self-portal" data-self-route={activeRoute}>
    <div className="console-context self-account-status"><div><b>{credentialView.alias}</b><span>{t('common.savedCredentialInUse')}</span></div><div className="button-row"><CopyButton value={credential} label={t('common.copySecret')} /><Button type="button" appearance="secondary" className="clear-credential" onClick={clearCredential}>{t('common.clearCredential')}</Button></div></div>
    {showNavigation && <SelfPortalNavigation activeRoute={activeRoute} onNavigate={navigate} />}
    {error && <Notice>{error}</Notice>}
    {page && <Suspense key={credentialScopeKey} fallback={<LoadingState label={t('common.loading')} level="page" />}>{page}</Suspense>}
    {requestDetail && <RequestDetailDrawer detail={requestDetail} currency={credentialView?.currency} onOpenSession={(sessionId) => { setRequestDetail(undefined); openSession(sessionId, undefined, requestDetail.request_id, requestDetail); }} onClose={() => setRequestDetail(undefined)} />}
  </div></PageLoadingRegion>;

  if (renderWorkspace) return renderWorkspace(content);
  return embedded ? content : <Shell>{content}</Shell>;
}
