import { useEffect, useId, useRef, type ReactNode, type SyntheticEvent } from 'react';
import { useI18n } from '../../i18n';
import { useConfirmDialog } from '../../useConfirmDialog';
import { useNavigationGuard } from '../../app/NavigationGuard';
import { serviceCredentialScopeGroups, supportedServiceCredentialScopes } from '../serviceCredentialScopes';
import { identityCopy } from '../identityCopy';
import type { OperatorAccess } from '../scope/operatorAccess';
import './identityWorkspace.css';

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

export function PersonalSettingsPage({ session, children }: {
  session?: CurrentSessionDetails;
  children: ReactNode;
}) {
  const { locale } = useI18n();
  const prefix = useId();
  return <section className="identity-workspace" aria-labelledby={`${prefix}-title`}>
    <header className="panel-title"><h2 id={`${prefix}-title`}>{identityCopy(locale).personal}</h2></header>
    {session && <SessionDetails session={session} headingId={`${prefix}-session`} locale={locale} />}
    {children}
  </section>;
}

export function GuardedManagementPage({ children }: { children: ReactNode }) {
  const { locale } = useI18n();
  const copy = identityCopy(locale);
  const workspace = useRef<HTMLElement>(null);
  const drafts = useRef(new WeakMap<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement, string>());
  const { confirm, confirmationDialog } = useConfirmDialog([]);
  const fieldValue = (field: HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement) => field instanceof HTMLInputElement && (field.type === 'checkbox' || field.type === 'radio') ? String(field.checked) : field.value;
  const trackDraft = (event: SyntheticEvent) => {
    if (!(event.target instanceof Element)) return;
    const form = event.target.closest('form');
    if (form?.getAttribute('role') === 'search') return;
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
  useEffect(() => {
    const beforeUnload = (event: BeforeUnloadEvent) => {
      if (!dirty()) return;
      event.preventDefault();
      event.returnValue = '';
    };
    window.addEventListener('beforeunload', beforeUnload);
    return () => window.removeEventListener('beforeunload', beforeUnload);
  }, []);
  return <section ref={workspace} onFocusCapture={trackDraft} onPointerDownCapture={trackDraft} onKeyDownCapture={trackDraft}>
    {confirmationDialog}
    {children}
  </section>;
}
