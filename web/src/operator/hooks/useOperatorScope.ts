import { useEffect, useRef, useState } from 'react';
import { ApiError, apiResponse, apiDiagnosticMessage, registerOperatorSessionWrites, setOperatorSessionWrites } from '../../api';
import { loadAllControlPages } from '../../controlListPages';
import { clearLegacyOperatorCredential, readRememberedOperatorTenant, rememberOperatorTenant, tenantForCredential } from '../../credentialStorage';
import { useI18n } from '../../i18n';
import type { TenantView } from '../../types';

type ScopeStatus = { kind: 'authenticating' | 'ready' | 'disconnected' }
  | { kind: 'failed' | 'unavailable'; message: string };
type SessionDisplay = {
  displayName: string;
  authorizationScope: 'global' | 'tenant';
  scopes: readonly string[] | null;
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
  validated: boolean;
  tenant: string;
  tenants: TenantView[];
  status: ScopeStatus;
}

class OperatorSessionChangedError extends Error {}

const emptyScope = (): ScopeState => ({ sessionKey: '', sessionEpoch: '', validated: false, tenant: '', tenants: [], status: { kind: 'disconnected' } });

async function readSession(signal: AbortSignal): Promise<{ sessionEpoch: string; sessionDisplay?: SessionDisplay }> {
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
  const sessionDisplay = typeof displayName === 'string' && displayName.trim()
    && (authorizationScope === 'global' || authorizationScope === 'tenant')
    ? { displayName, authorizationScope, scopes, groups, roles } satisfies SessionDisplay : undefined;
  return { sessionEpoch, sessionDisplay };
}

export function useOperatorScope() {
  const { t } = useI18n();
  const [state, setState] = useState<ScopeState>(() => ({ ...emptyScope(), tenant: readRememberedOperatorTenant(), status: { kind: 'authenticating' } }));
  const stateRef = useRef(state);
  const sequence = useRef(0);
  const writeOwner = useRef({});
  const [revalidating, setRevalidating] = useState(true);
  const identityEpoch = useRef(0);
  const scopeRead = useRef<AbortController | null>(null);
  const signOutRead = useRef<AbortController | null>(null);
  const [signingOut, setSigningOut] = useState(false);
  const [signOutError, setSignOutError] = useState('');
  stateRef.current = state;
  function update(next: ScopeState) { stateRef.current = next; setState(next); }
  function clearLocal() {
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

  async function refreshTenants(allowSessionRefresh = true) {
    if (signOutRead.current) return;
    setOperatorSessionWrites(writeOwner.current);
    setRevalidating(true);
    scopeRead.current?.abort();
    const controller = new AbortController();
    scopeRead.current = controller;
    const request = ++sequence.current;
    setSignOutError('');
    if (!stateRef.current.validated) update({ ...stateRef.current, status: { kind: 'authenticating' } });
    const owns = () => request === sequence.current && !controller.signal.aborted;
    try {
      const { sessionEpoch, sessionDisplay } = await readSession(controller.signal);
      if (!owns()) return;
      if (stateRef.current.sessionEpoch !== sessionEpoch) {
        identityEpoch.current += 1;
        update({ ...emptyScope(), sessionKey: crypto.randomUUID(), sessionEpoch, tenant: readRememberedOperatorTenant(), status: { kind: 'authenticating' } });
      }
      const sessionKey = stateRef.current.sessionKey;
      const tenants = await loadAllControlPages<TenantView>('/internal/v1/tenants', controller.signal, async (path, signal) => {
        const response = await apiResponse<TenantView[]>(path, '', { signal });
        if (response.headers.get('x-mtc-operator-session-epoch') !== sessionEpoch) throw new OperatorSessionChangedError('Operator session changed');
        return response.data;
      }, t('common.connectionFailed'));
      if (!owns()) return;
      const tenant = tenantForCredential(tenants, stateRef.current.tenant);
      rememberOperatorTenant(tenant);
      setOperatorSessionWrites(writeOwner.current, sessionKey);
      update({ sessionKey, sessionEpoch, sessionDisplay, validated: true, tenants, tenant, status: { kind: 'ready' } });
    } catch (reason) {
      if (!owns()) return;
      if (reason instanceof OperatorSessionChangedError) {
        clearLocal();
        update({ ...emptyScope(), status: { kind: 'authenticating' } });
        if (allowSessionRefresh) void refreshTenants(false);
        else update({ ...emptyScope(), status: { kind: 'unavailable', message: t('operator.serviceUnavailable') } });
      } else if (reason instanceof ApiError && reason.status === 401) {
        clearLocal();
      } else if (reason instanceof ApiError && reason.status === 403) {
        identityEpoch.current += 1;
        update({ ...stateRef.current, sessionDisplay: undefined, validated: false, tenants: [], tenant: '', status: { kind: 'failed', message: t('operator.sessionNotLinked') } });
      } else update({ ...stateRef.current, status: { kind: 'unavailable', message: outageMessage(reason) } });
    } finally { if (scopeRead.current === controller) { scopeRead.current = null; setRevalidating(false); } }
  }

  useEffect(() => {
    registerOperatorSessionWrites(writeOwner.current, t('operator.sessionRevalidating'));
    clearLegacyOperatorCredential();
    void refreshTenants();
    const revalidate = () => { void refreshTenants(); };
    window.addEventListener('focus', revalidate);
    return () => {
      setOperatorSessionWrites(writeOwner.current);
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
    revalidating,
    loginCycle: state.validated && state.status.kind === 'ready' && state.tenants.some(tenant => tenant.external_id === state.tenant) ? state.sessionEpoch : undefined,
    activeSessionKey: state.validated ? state.sessionKey : '',
    writeTenant: state.tenant,
    authenticating: state.status.kind === 'authenticating',
    error: signOutError || (state.status.kind === 'failed' ? state.status.message : ''),
    serviceFault: state.status.kind === 'unavailable' ? state.status.message : '',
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
