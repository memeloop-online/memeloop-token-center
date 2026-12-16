import { useEffect, useRef, useState } from 'react';
import { ApiError, apiResponse, apiDiagnosticMessage, registerOperatorSessionWrites, setOperatorSessionWrites, unregisterOperatorSessionWrites } from '../../api';
import { loadAllControlPages } from '../../controlListPages';
import { clearLegacyOperatorCredential, readRememberedOperatorTenant, rememberOperatorTenant, tenantForCredential } from '../../credentialStorage';
import { useI18n } from '../../i18n';
import { DirectoryAttemptBridge } from './directoryAttemptBridge';
import { needsOperatorTenant, type OperatorAccess } from '../scope/operatorAccess';
import type { PluginManifest, TenantManagementView, TenantView } from '../../types';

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
  status: ScopeStatus;
}

class OperatorSessionChangedError extends Error {}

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
  const rejectedDuringRead = useRef<string | undefined>(undefined);
  const signOutRead = useRef<AbortController | null>(null);
  const [signingOut, setSigningOut] = useState(false);
  const [signOutError, setSignOutError] = useState('');
  stateRef.current = state;
  function update(next: ScopeState) { stateRef.current = next; setState(next); }
  function clearLocal() {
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

  async function refreshTenants(allowSessionRefresh = true, background = false) {
    if (signOutRead.current) return;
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
      async function directoryPage<T extends TenantView>(path: string, signal: AbortSignal) {
        const response = await apiResponse<T[]>(path, '', { signal });
        if (response.headers.get('x-mtc-operator-session-epoch') !== sessionEpoch) throw new OperatorSessionChangedError('Operator session changed');
        return response.data;
      }
      let directory: TenantView[] | undefined;
      if (boundTenant) directory = [{ external_id: boundTenant }];
      else if (sessionAccess && needsOperatorTenant(sessionAccess)) {
        if (sessionAccess.scopes?.includes('requests:read')) {
          directory = await loadAllControlPages<TenantView>('/internal/v1/tenants', controller.signal, directoryPage<TenantView>, t('common.connectionFailed'));
        } else if (sessionAccess.authorizationScope === 'global' && sessionAccess.scopes?.includes('tenants:read')) {
          const managed = await directoryPage<TenantManagementView>('/internal/v1/tenant-management', controller.signal);
          directory = managed.filter(item => item.status === 'active').map(({ external_id }) => ({ external_id }));
        }
      }
      if (!owns()) return;
      // This read may have captured a valid cookie before a later API 401.
      // Keep waiting writes fenced until a newer read confirms this identity.
      if (rejectedDuringRead.current === sessionKey) {
        return await revalidateSession();
      }
      const tenants = directory ?? [];
      const tenant = !directory && canSelectKnownTenant(stateRef.current)
        ? stateRef.current.tenant
        : tenantForCredential(tenants, stateRef.current.tenant || readRememberedOperatorTenant());
      if (directory) rememberOperatorTenant(tenant);
      if (initialIdentity) directoryAttempt.authorize(sessionKey);
      setOperatorSessionWrites(writeOwner.current, sessionKey);
      update({ sessionKey, sessionEpoch, sessionDisplay, sessionAccess, boundTenant, tenantDirectoryKnown: Boolean(directory), validated: true, tenants, tenant, status: { kind: 'ready' } });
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
        update({ ...stateRef.current, sessionDisplay: undefined, sessionAccess: undefined, boundTenant: undefined, tenantDirectoryKnown: false, validated: false, tenants: [], tenant: '', status: { kind: 'failed', message: t('operator.sessionNotLinked') } });
      } else update({ ...stateRef.current, status: { kind: 'unavailable', message: outageMessage(reason) } });
    } finally { if (scopeRead.current === controller) { scopeRead.current = null; setRevalidating(false); } }
  }

  function revalidateSession(): Promise<void> {
    const verified = stateRef.current.validated;
    const pending = refreshTenants(true, true);
    if (verified) setOperatorSessionWrites(writeOwner.current, undefined, pending);
    return pending;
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
      if (!tenant || current.sessionKey !== state.sessionKey || !canSelectKnownTenant(current)) return;
      // Explicit local input never asserts directory membership or survives a new identity.
      update({ ...current, tenant });
    },
    setTenant: (tenant: string) => {
      if (!stateRef.current.tenants.some(item => item.external_id === tenant)) return;
      rememberOperatorTenant(tenant);
      update({ ...stateRef.current, tenant });
    },
    retry: () => { if (!signOutRead.current) void refreshTenants(); },
    signOut,
    signingOut,
    refreshTenants,
  };
}
