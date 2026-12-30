import { useEffect, useRef, useState } from 'react';
import { ApiError, apiResponse, apiDiagnosticMessage, registerOperatorSessionWrites, setOperatorSessionWrites, unregisterOperatorSessionWrites } from '../../api';
import { OperatorSessionChangedError, readTenantPage, type ActiveDirectory, type TenantPage, type TenantPosition } from '../tenantDirectory';
import { clearLegacyOperatorCredential, readRememberedOperatorTenant, rememberOperatorTenant, tenantForCredential } from '../../credentialStorage';
import { useI18n } from '../../i18n';
import { DirectoryAttemptBridge } from './directoryAttemptBridge';
import { needsOperatorTenant, type OperatorAccess } from '../scope/operatorAccess';
import type { PluginManifest, TenantView } from '../../types';

type ScopeStatus = { kind: 'authenticating' | 'ready' | 'disconnected' }
  | { kind: 'failed' | 'unavailable'; message: string };
type SessionDisplay = OperatorAccess & {
  displayName: string;
  groups: readonly string[] | null;
  roles: readonly string[] | null;
};

function sessionList(value: unknown): readonly string[] | null {
  return Array.isArray(value) && value.every((entry: unknown) => typeof entry === 'string') ? value : null;
}

interface ScopeState {
  /** Instance-owned in-memory key; never sent to the server. */
  sessionKey: string;
  /** Server login epoch, also used by same-tab reload snapshots. */
  sessionEpoch: string;
  sessionDisplay?: SessionDisplay;
  sessionAccess?: OperatorAccess;
  boundTenant?: string;
  tenantDirectoryKnown: boolean;
  validated: boolean;
  tenant: string;
  tenants: TenantView[];
  tenantPage?: TenantPage<TenantView> & { source: ActiveDirectory };
  status: ScopeStatus;
}

function pinTenant(rows: TenantView[], selected?: TenantView) {
  return selected && !rows.some(row => row.external_id === selected.external_id) ? [selected, ...rows] : rows;
}

function sameAccess(previous: OperatorAccess | undefined, next: OperatorAccess | undefined) {
  if (previous?.authorizationScope !== next?.authorizationScope) return false;
  if (!previous?.scopes || !next?.scopes) return previous?.scopes === next?.scopes;
  const before = new Set(previous.scopes);
  const after = new Set(next.scopes);
  return before.size === after.size && next.scopes.every(scope => before.has(scope));
}

function canSelectKnownTenant(scope: ScopeState) {
  const access = scope.sessionAccess;
  return scope.validated && !scope.tenantDirectoryKnown && access?.authorizationScope === 'global'
    && Boolean(access.scopes && !access.scopes.includes('requests:read') && !access.scopes.includes('tenants:read'))
    && needsOperatorTenant(access);
}

const emptyScope = (): ScopeState => ({ sessionKey: '', sessionEpoch: '', validated: false, tenantDirectoryKnown: false, tenant: '', tenants: [], status: { kind: 'disconnected' } });

async function readSession(signal: AbortSignal) {
  const response = await fetch('/operator/auth/session', { signal, cache: 'no-store', credentials: 'same-origin', redirect: 'error' });
  if (!response.ok) throw new ApiError(`HTTP ${response.status}`, response.status);
  const value: unknown = await response.json();
  if (!value || typeof value !== 'object' || !('session_epoch' in value) || typeof value.session_epoch !== 'string'
    || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value.session_epoch)) throw new Error('Invalid operator session');
  const sessionEpoch = value.session_epoch;
  const displayName = 'display_name' in value ? value.display_name : undefined;
  const authorizationScope = 'authorization_scope' in value ? value.authorization_scope : undefined;
  const scopes = sessionList('scopes' in value ? value.scopes : null);
  const groups = sessionList('groups' in value ? value.groups : null);
  const roles = sessionList('roles' in value ? value.roles : null);
  const sessionAccess: OperatorAccess | undefined = authorizationScope === 'global' || authorizationScope === 'tenant'
    ? { authorizationScope, scopes } : undefined;
  const sessionDisplay = sessionAccess && typeof displayName === 'string' && displayName.trim()
    ? { ...sessionAccess, displayName, groups, roles } : undefined;
  const boundTenant = authorizationScope === 'tenant' && 'tenant_external_id' in value
    && typeof value.tenant_external_id === 'string' && value.tenant_external_id.trim() ? value.tenant_external_id : undefined;
  return { sessionEpoch, sessionDisplay, sessionAccess, boundTenant };
}

export function useOperatorScope() {
  const { t } = useI18n();
  const [state, setState] = useState<ScopeState>(() => ({ ...emptyScope(), tenant: readRememberedOperatorTenant(), status: { kind: 'authenticating' } }));
  const stateRef = useRef(state);
  const sequence = useRef(0);
  const writeOwner = useRef({});
  const [revalidating, setRevalidating] = useState(true);
  const identityEpoch = useRef(0);
  const directoryRecovery = useRef(false);
  const [directoryAttempt] = useState(() => new DirectoryAttemptBridge<PluginManifest[]>());
  const scopeRead = useRef<AbortController | null>(null);
  const lookup = useRef<AbortController | null>(null);
  const [finding, setFinding] = useState(false);
  const [lookupError, setLookupError] = useState('');
  const rejectedDuringRead = useRef<string | undefined>(undefined);
  const signOutRead = useRef<AbortController | null>(null);
  const [signingOut, setSigningOut] = useState(false);
  const [signOutError, setSignOutError] = useState('');
  stateRef.current = state;
  function update(next: ScopeState) { stateRef.current = next; setState(next); }
  function cancelLookup() {
    lookup.current?.abort();
    lookup.current = null;
    setFinding(false);
    setLookupError('');
  }
  function clearLocal() {
    cancelLookup();
    directoryAttempt.discard();
    setOperatorSessionWrites(writeOwner.current);
    setRevalidating(false);
    scopeRead.current?.abort();
    sequence.current += 1;
    identityEpoch.current += 1;
    update(emptyScope());
  }
  function outageMessage(reason: unknown) {
    return `${t('operator.serviceUnavailable')} · ${apiDiagnosticMessage(reason, t('common.connectionFailed'), {
      requestId: t('request.correlationId'), streamInterrupted: t('request.streamInterrupted'),
    })}`;
  }

  async function readDirectory(sessionKey: string, sessionEpoch: string, signal: AbortSignal) {
    const response = await apiResponse<PluginManifest[]>('/internal/v1/plugins', '', {
      signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
    });
    signal.throwIfAborted();
    if (stateRef.current.sessionKey !== sessionKey || stateRef.current.sessionEpoch !== sessionEpoch) {
      throw new DOMException('Directory identity superseded', 'AbortError');
    }
    if (response.headers.get('x-mtc-operator-session-epoch') !== sessionEpoch) {
      clearLocal();
      // One recovery attempt, using the existing bounded session discovery path.
      if (!directoryRecovery.current) { directoryRecovery.current = true; void refreshTenants(false); }
      throw new OperatorSessionChangedError('Operator session changed');
    }
    return response.data;
  }

  async function refreshTenants(allowSessionRefresh = true, background = false, renamed?: { from: string; to: string }) {
    if (signOutRead.current) return;
    cancelLookup();
    if (allowSessionRefresh) directoryRecovery.current = false;
    setOperatorSessionWrites(writeOwner.current);
    setRevalidating(true);
    scopeRead.current?.abort();
    const controller = new AbortController();
    scopeRead.current = controller;
    rejectedDuringRead.current = undefined;
    const request = ++sequence.current;
    // Verified-session revalidation keeps the existing directory behavior.
    const initialIdentity = !stateRef.current.validated;
    if (initialIdentity) directoryAttempt.discard();
    setSignOutError('');
    if (!stateRef.current.validated && !(background && stateRef.current.status.kind === 'disconnected')) update({ ...stateRef.current, status: { kind: 'authenticating' } });
    const owns = () => request === sequence.current && !controller.signal.aborted;
    try {
      const { sessionEpoch, sessionDisplay, sessionAccess, boundTenant } = await readSession(controller.signal);
      if (!owns()) return;
      const previous = stateRef.current;
      // Grants can change without replacing the login cookie. Invalidate the
      // old page and plugin identity before any fallible directory request.
      if (previous.sessionEpoch !== sessionEpoch || (previous.validated
        && (previous.boundTenant !== boundTenant || !sameAccess(previous.sessionAccess, sessionAccess)))) {
        directoryAttempt.discard();
        identityEpoch.current += 1;
        update({ ...emptyScope(), sessionKey: crypto.randomUUID(), sessionEpoch, status: { kind: 'authenticating' } });
      }
      const sessionKey = stateRef.current.sessionKey;
      // Session discovery establishes the cookie identity. Tenant authorization
      // remains the publication gate for this parallel, read-only directory.
      const canReadPlugins = sessionAccess?.scopes?.includes('plugins:read');
      if (!canReadPlugins) directoryAttempt.discard();
      else if (initialIdentity && allowSessionRefresh) directoryAttempt.start(sessionKey, signal => readDirectory(sessionKey, sessionEpoch, signal));
      const preferred = renamed && previous.sessionKey === sessionKey && previous.tenant === renamed.from
        ? renamed.to : stateRef.current.tenant || readRememberedOperatorTenant();
      let directory: TenantView[] | undefined;
      let tenantPage: ScopeState['tenantPage'];
      if (boundTenant) directory = [{ external_id: boundTenant }];
      else if (sessionAccess && needsOperatorTenant(sessionAccess)) {
        const source = sessionAccess.scopes?.includes('requests:read') ? '/internal/v1/tenants'
          : sessionAccess.authorizationScope === 'global' && sessionAccess.scopes?.includes('tenants:read')
            ? '/internal/v1/tenant-management?active_only=true' : undefined;
        if (source) {
          const options = { epoch: sessionEpoch, signal: controller.signal, token: '', failure: t('common.connectionFailed') };
          const first = await readTenantPage(source, {}, options);
          directory = first.rows;
          if (first.next) {
            tenantPage = { ...first, source };
            const exact = preferred || 'default';
            if (!directory.some(row => row.external_id === exact)) {
              const match = await readTenantPage(source, { exact }, options);
              directory = pinTenant(directory, match.rows[0]);
            }
          }
        }
      }
      if (!owns()) return;
      // This read may have captured a valid cookie before a later API 401.
      // Keep waiting writes fenced until a newer read confirms this identity.
      if (rejectedDuringRead.current === sessionKey) {
        return await revalidateSession();
      }
      const tenants = directory ?? [];
      // An absent remembered ID in a partial directory never authorizes a switch
      // to whichever unrelated tenant happens to sort first.
      const missing = tenantPage && preferred && !tenants.some(row => row.external_id === preferred);
      const tenant = missing ? '' : !directory && canSelectKnownTenant(stateRef.current)
        ? stateRef.current.tenant
        : tenantForCredential(tenants, preferred);
      if (missing) setLookupError(t('tenants.notFound'));
      else if (directory) rememberOperatorTenant(tenant);
      if (initialIdentity) directoryAttempt.authorize(sessionKey);
      setOperatorSessionWrites(writeOwner.current, sessionKey);
      update({ sessionKey, sessionEpoch, sessionDisplay, sessionAccess, boundTenant, tenantDirectoryKnown: Boolean(directory), validated: true, tenants, tenantPage, tenant, status: { kind: 'ready' } });
    } catch (reason) {
      if (!owns()) return;
      if (initialIdentity) directoryAttempt.discard();
      if (reason instanceof OperatorSessionChangedError) {
        clearLocal();
        update({ ...emptyScope(), status: { kind: 'authenticating' } });
        if (allowSessionRefresh) void refreshTenants(false);
        else update({ ...emptyScope(), status: { kind: 'unavailable', message: t('operator.serviceUnavailable') } });
      } else if (reason instanceof ApiError && reason.status === 401) {
        clearLocal();
      } else if (reason instanceof ApiError && reason.status === 403) {
        identityEpoch.current += 1;
        update({ ...stateRef.current, sessionDisplay: undefined, sessionAccess: undefined, boundTenant: undefined, tenantDirectoryKnown: false, validated: false, tenants: [], tenantPage: undefined, tenant: '', status: { kind: 'failed', message: t('operator.sessionNotLinked') } });
      } else update({ ...stateRef.current, status: { kind: 'unavailable', message: outageMessage(reason) } });
    } finally { if (scopeRead.current === controller) { scopeRead.current = null; setRevalidating(false); } }
  }

  function revalidateSession(): Promise<void> {
    const verified = stateRef.current.validated;
    const pending = refreshTenants(true, true);
    if (verified) setOperatorSessionWrites(writeOwner.current, undefined, pending);
    return pending;
  }

  function canBrowse() {
    return stateRef.current.sessionKey === state.sessionKey && stateRef.current.validated
      && !signOutRead.current && !scopeRead.current && stateRef.current.tenantPage === state.tenantPage;
  }

  function select(tenant: TenantView) {
    if (!canBrowse()) return false;
    cancelLookup();
    const current = stateRef.current;
    rememberOperatorTenant(tenant.external_id);
    update({ ...current, tenant: tenant.external_id, tenants: pinTenant(current.tenantPage?.rows ?? current.tenants, tenant) });
    return true;
  }

  async function browseTenants(position: TenantPosition, onMatch?: (commit: () => boolean) => void) {
    if (!canBrowse() || !state.tenantPage || state.status.kind !== 'ready') return;
    cancelLookup();
    const controller = new AbortController();
    lookup.current = controller;
    const owns = () => lookup.current === controller && !controller.signal.aborted && canBrowse();
    setFinding(true);
    try {
      const { source } = state.tenantPage;
      const page = await readTenantPage(source, position, {
        epoch: state.sessionEpoch, token: state.sessionKey, signal: controller.signal, failure: t('common.connectionFailed'),
      });
      if (!owns()) return;
      if (position.exact && !page.rows.length) {
        setLookupError(t('tenants.notFound'));
      } else if (position.exact && onMatch) {
        const match = page.rows[0];
        if (match) onMatch(() => owns() && select(match));
      } else {
        const current = stateRef.current;
        const selected = current.tenants.find(row => row.external_id === current.tenant);
        update({ ...current, tenants: pinTenant(page.rows, selected), tenantPage: { ...page, source } });
        if (!page.rows.length) setLookupError(t('tenants.noMore'));
      }
    } catch (reason) {
      if (!owns()) return;
      if (reason instanceof OperatorSessionChangedError) {
        clearLocal();
        void refreshTenants(false);
      } else if (reason instanceof ApiError && reason.status === 403) void revalidateSession();
      else setLookupError(outageMessage(reason));
    } finally {
      if (lookup.current === controller) setFinding(false);
    }
  }

  useEffect(() => {
    // Focus may arrive between pointerdown and click. Keep the sign-in link
    // mounted while checking for a login in another tab.
    const revalidate = () => {
      if (!scopeRead.current && !signOutRead.current) void revalidateSession();
    };
    registerOperatorSessionWrites(writeOwner.current, t('operator.sessionRevalidating'), key => {
      if (!stateRef.current.validated || stateRef.current.sessionKey !== key || signOutRead.current) return;
      if (scopeRead.current) rejectedDuringRead.current = key;
      else void revalidateSession();
    });
    clearLegacyOperatorCredential();
    void refreshTenants();
    window.addEventListener('focus', revalidate);
    return () => {
      directoryAttempt.discard();
      unregisterOperatorSessionWrites(writeOwner.current);
      scopeRead.current?.abort();
      lookup.current?.abort();
      signOutRead.current?.abort();
      sequence.current += 1;
      identityEpoch.current += 1;
      window.removeEventListener('focus', revalidate);
    };
    // The server session is revalidated at mount and on returning to this tab.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  async function signOut() {
    const sessionKey = stateRef.current.sessionKey;
    if (!sessionKey || signOutRead.current) return;
    cancelLookup();
    directoryAttempt.discard();
    setOperatorSessionWrites(writeOwner.current);
    scopeRead.current?.abort();
    sequence.current += 1;
    const epoch = identityEpoch.current;
    const controller = new AbortController();
    signOutRead.current = controller;
    const owns = () => signOutRead.current === controller && !controller.signal.aborted
      && identityEpoch.current === epoch && stateRef.current.sessionKey === sessionKey;
    setSigningOut(true);
    setSignOutError('');
    try {
      const response = await fetch('/operator/auth/logout', {
        method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error', signal: controller.signal,
      });
      if (!owns()) return;
      if (response.status !== 204) throw new Error('Sign-out failed');
      clearLocal();
    } catch { if (owns()) setSignOutError(t('operator.signOutFailed')); }
    finally {
      if (signOutRead.current === controller) {
        signOutRead.current = null;
        if (!controller.signal.aborted) setSigningOut(false);
      }
    }
  }

  return {
    ...state,
    browseTenants, finding, lookupError,
    cancelTenantLookup: () => { if (lookup.current) cancelLookup(); },
    directoryAttempt,
    readDirectory: (signal: AbortSignal) => readDirectory(state.sessionKey, state.sessionEpoch, signal),
    revalidating,
    loginCycle: state.validated && state.status.kind === 'ready' && state.tenants.some(tenant => tenant.external_id === state.tenant) ? state.sessionEpoch : undefined,
    activeSessionKey: state.validated ? state.sessionKey : '',
    pluginSessionKey: state.validated && state.sessionAccess?.scopes?.includes('plugins:read') ? state.sessionKey : '',
    writeTenant: state.tenant,
    authenticating: state.status.kind === 'authenticating',
    signOutError,
    error: state.status.kind === 'failed' ? state.status.message : '',
    serviceFault: state.status.kind === 'unavailable' ? state.status.message : '',
    canSelectKnownTenant: canSelectKnownTenant(state),
    selectKnownTenant: (id: string) => {
      const current = stateRef.current;
      const tenant = id.trim();
      if (!tenant || !canBrowse() || !canSelectKnownTenant(current)) return;
      // Explicit local input never asserts directory membership or survives a new identity.
      update({ ...current, tenant });
    },
    setTenant: (tenant: string) => {
      const match = stateRef.current.tenants.find(item => item.external_id === tenant);
      return match ? select(match) : false;
    },
    retry: () => { if (!signOutRead.current) void refreshTenants(); },
    signOut,
    signingOut,
    refreshTenants,
    managementChanged: async (renamed?: { from: string; to: string }) => {
      if (stateRef.current.sessionKey === state.sessionKey) await refreshTenants(true, false, renamed);
    },
    rejectManagementSession: () => {
      if (stateRef.current.sessionKey !== state.sessionKey || signOutRead.current) return;
      clearLocal();
      update({ ...emptyScope(), status: { kind: 'unavailable', message: t('operator.serviceUnavailable') } });
    },
  };
}
