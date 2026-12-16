import { useEffect, useId, useLayoutEffect, useRef, type ReactNode, type SyntheticEvent } from 'react';
import { Tab, TabList } from '../../design-system';
import { useI18n } from '../../i18n';
import { useConfirmDialog } from '../../useConfirmDialog';
import { useGuardedNavigation, useNavigationGuard } from '../../app/NavigationGuard';
import { serviceCredentialScopeGroups, supportedServiceCredentialScopes } from '../serviceCredentialScopes';
import { identityCopy } from '../identityCopy';
import type { OperatorAccess } from '../scope/operatorAccess';
import './identityWorkspace.css';

export type IdentityTab = 'identity' | 'tenants' | 'service-credentials';

export interface CurrentSessionDetails extends OperatorAccess {
  displayName: string;
  groups: readonly string[] | null;
  roles: readonly string[] | null;
}

function SessionValues({ values, empty, unavailable }: {
  values: readonly string[] | null;
  empty: string;
  unavailable: string;
}) {
  if (values === null) return <span className="muted">{unavailable}</span>;
  if (values.length === 0) return <span className="muted">{empty}</span>;
  return <ul>{[...new Set(values)].map((value) => <li key={value}>{value}</li>)}</ul>;
}

function SessionDetails({ session, headingId, locale }: {
  session: CurrentSessionDetails;
  headingId: string;
  locale: string;
}) {
  const copy = identityCopy(locale);
  const { t } = useI18n();
  const zh = locale.startsWith('zh');
  const granted = new Set(session.scopes);
  const otherScopes = [...granted].filter(scope => !supportedServiceCredentialScopes.has(scope));
  return <section className="mtc-data-surface identity-session-details" aria-labelledby={headingId}>
    <h3 id={headingId}>{copy.sessionTitle}</h3>
    <p>{t(session.authorizationScope === 'global' ? 'operator.sessionScopeGlobal' : 'operator.sessionScopeTenant')}</p>
    <dl>
      <dt>{copy.displayName}</dt><dd>{session.displayName}</dd>
      <dt>{copy.groups}</dt><dd><SessionValues values={session.groups} empty={copy.groupsEmpty} unavailable={copy.providerUnspecified} /></dd>
      <dt>{copy.roles}</dt><dd><SessionValues values={session.roles} empty={copy.rolesEmpty} unavailable={copy.providerUnspecified} /></dd>
      <dt>{copy.scopes}</dt><dd>
        {granted.size === 0
          ? <SessionValues values={session.scopes} empty={copy.scopesEmpty} unavailable={copy.scopesUnavailable} />
          : <ul>{serviceCredentialScopeGroups.map((group) => {
            const scopes = group.scopes.filter(scope => granted.has(scope.value));
            return scopes.length > 0 && <li key={group.id}>
              <h4>{zh ? group.title : group.titleEn}</h4>
              <ul>{scopes.map((scope) => <li key={scope.value}>{zh ? scope.label : scope.labelEn}</li>)}</ul>
            </li>;
          })}{otherScopes.length > 0 && <li><h4>{copy.otherScopes}</h4><ul>{otherScopes.map(scope => <li key={scope}>{scope}</li>)}</ul></li>}</ul>}
      </dd>
    </dl>
  </section>;
}

export function IdentityPage({ tab, onNavigate, session, children, allowedRoutes }: {
  tab: IdentityTab;
  allowedRoutes?: ReadonlySet<string>;
  onNavigate: (tab: IdentityTab) => void;
  session?: CurrentSessionDetails;
  children: ReactNode;
}) {
  const { locale } = useI18n();
  const copy = identityCopy(locale);
  const prefix = useId();
  const navigate = useGuardedNavigation();
  const workspace = useRef<HTMLElement>(null);
  const drafts = useRef(new WeakMap<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement, string>());
  const { confirm, confirmationDialog } = useConfirmDialog([]);
  const fieldValue = (field: HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement) => field instanceof HTMLInputElement && (field.type === 'checkbox' || field.type === 'radio') ? String(field.checked) : field.value;
  const trackDraft = (event: SyntheticEvent) => {
    if (!(event.target instanceof Element)) return;
    const form = event.target.closest('form');
    const fields = form ? Array.from(form.querySelectorAll<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>('input, select, textarea'))
      : event.target instanceof HTMLInputElement || event.target instanceof HTMLSelectElement || event.target instanceof HTMLTextAreaElement ? [event.target] : [];
    for (const field of fields) {
      if ((field instanceof HTMLInputElement || field instanceof HTMLTextAreaElement) && field.readOnly) continue;
      if (!drafts.current.has(field)) drafts.current.set(field, fieldValue(field));
    }
  };
  const dirty = () => Array.from(workspace.current?.querySelectorAll<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>('input,select,textarea') ?? [])
    .some(field => drafts.current.has(field) && fieldValue(field) !== drafts.current.get(field));
  useNavigationGuard(async () => !dirty() || await confirm(copy.leaveDraft));
  useLayoutEffect(() => {
    drafts.current = new WeakMap();
    return () => { drafts.current = new WeakMap(); };
  }, [tab]);
  useEffect(() => {
    const beforeUnload = (event: BeforeUnloadEvent) => {
      if (!dirty()) return;
      event.preventDefault();
      event.returnValue = '';
    };
    window.addEventListener('beforeunload', beforeUnload);
    return () => window.removeEventListener('beforeunload', beforeUnload);
  }, []);
  if (allowedRoutes && !allowedRoutes.has(tab)) return null;
  return <section ref={workspace} className="identity-workspace" aria-label={copy.title} onFocusCapture={trackDraft} onPointerDownCapture={trackDraft} onKeyDownCapture={trackDraft}>
    {confirmationDialog}
    <header className="panel-title"><div><h2>{copy.title}</h2>{tab !== 'identity' && <p className="muted">{copy.description}</p>}</div></header>
    <TabList selectedValue={tab} aria-label={copy.title} onTabSelect={(_, data) => {
      const next = data.value;
      if (next !== tab && (next === 'identity' || next === 'tenants' || next === 'service-credentials') && (!allowedRoutes || allowedRoutes.has(next))) void navigate(() => onNavigate(next));
    }}>
      {allowedRoutes?.has('identity') && <Tab id={`${prefix}-identity`} value="identity" aria-controls={`${prefix}-identity-panel`}>{copy.sessionTitle}</Tab>}
      {(!allowedRoutes || allowedRoutes.has('tenants')) && <Tab id={`${prefix}-tenants`} value="tenants" aria-controls={`${prefix}-tenants-panel`}>{copy.tenants}</Tab>}
      {(!allowedRoutes || allowedRoutes.has('service-credentials')) && <Tab id={`${prefix}-service-credentials`} value="service-credentials" aria-controls={`${prefix}-service-credentials-panel`}>{copy.services}</Tab>}
    </TabList>
    <div key={tab} id={`${prefix}-${tab}-panel`} role="tabpanel" aria-labelledby={`${prefix}-${tab}`} tabIndex={0}>
      {(tab === 'identity' || !allowedRoutes?.has('identity')) && session && <SessionDetails session={session} headingId={`${prefix}-session`} locale={locale} />}
      {children}
    </div>
  </section>;
}
