import { useEffect, useReducer, useRef, useState } from 'react';
import { ApiError, api, apiDiagnosticMessage } from '../../api';
import { loadAllControlPages } from '../../controlListPages';
import {
  clearRememberedCredential,
  clearOperatorLoginCycle,
  ensureOperatorLoginCycle,
  readOperatorLoginCycle,
  operatorLoginCycleStorageKey,
  operatorCredentialStorageKey,
  readRememberedCredential,
  readRememberedOperatorTenant,
  rememberCredential,
  rememberOperatorTenant,
  tenantForCredential,
} from '../../credentialStorage';
import { useI18n } from '../../i18n';
import type { TenantView } from '../../types';
import { isOrdinaryClientCredential } from '../clientCredentialGuidance';
import { messageOf } from '../scope/operatorShared';

const browserSession = "mtc:authentik-browser";

type ScopeStatus =
  | { kind: 'disconnected' }
  | { kind: 'authenticating'; candidate: string }
  | { kind: 'ready' }
  | { kind: 'failed'; message: string }
  // A transport, gateway or database outage is not an authorization answer.
  // The remembered credential, the validated session and the user's draft all
  // stay mounted; `candidate` lets retry re-attempt the exact submission.
  | { kind: 'unavailable'; message: string; candidate: string };

interface ScopeState {
  credential: string;
  validated: boolean;
  remembered: boolean;
  loginCycle?: string;
  credentialInput: string;
  tenant: string;
  tenants: TenantView[];
  status: ScopeStatus;
}

type ScopeAction =
  | { type: 'credential-input'; value: string }
  | { type: 'authenticate'; candidate: string }
  | { type: 'authenticated'; credential: string; tenants: TenantView[]; tenant: string; loginCycle?: string; remembered: boolean }
  | { type: 'tenants-refreshed'; tenants: TenantView[]; tenant: string }
  // reject: the active identity itself is revoked, clear it. denied: the
  // validated identity got a definitive permission answer on the baseline
  // tenant-scope read; deactivate it while keeping the saved credential and
  // the server's own message visible. session-kept: a replacement candidate
  // failed, which proves nothing about the active identity, so the validated
  // session continues.
  | { type: 'authentication-failed'; message: string; outcome: 'reject' | 'denied' | 'session-kept' }
  | { type: 'authentication-unavailable'; message: string; candidate: string }
  | { type: 'select-tenant'; tenant: string }
  | { type: 'clear' };

function initialState(): ScopeState {
  const credential = readRememberedCredential('operator');
  return {
    credential,
    validated: false,
    remembered: Boolean(credential),
    loginCycle: readOperatorLoginCycle(),
    credentialInput: '',
    tenant: readRememberedOperatorTenant(),
    tenants: [],
    status: credential ? { kind: 'authenticating', candidate: credential } : { kind: 'disconnected' },
  };
}

function reducer(state: ScopeState, action: ScopeAction): ScopeState {
  switch (action.type) {
    case 'credential-input':
      return { ...state, credentialInput: action.value };
    case 'authenticate':
      return { ...state, status: { kind: 'authenticating', candidate: action.candidate } };
    case 'authenticated':
      return {
        credential: action.credential,
        validated: true,
        remembered: action.remembered,
        loginCycle: action.loginCycle,
        credentialInput: state.credentialInput.trim() === action.credential ? '' : state.credentialInput,
        tenants: action.tenants,
        tenant: action.tenant,
        status: { kind: 'ready' },
      };
    case 'tenants-refreshed':
      // A successful read is the only proof of recovery: it clears a
      // preserved fault, its retry and a stale candidate error. Tenant
      // selection alone never does.
      return { ...state, tenants: action.tenants, tenant: action.tenant, status: { kind: 'ready' } };
    case 'authentication-failed':
      if (action.outcome === 'denied') return { ...state, validated: false, loginCycle: undefined, status: { kind: 'failed', message: action.message } };
      if (action.outcome === 'session-kept') return { ...state, status: { kind: 'failed', message: action.message } };
      return { credential: '', validated: false, remembered: false, credentialInput: state.credentialInput, tenant: '', tenants: [], status: { kind: 'failed', message: action.message } };
    case 'authentication-unavailable':
      return { ...state, status: { kind: 'unavailable', message: action.message, candidate: action.candidate } };
    case 'select-tenant':
      // Switching tenants is not proof of recovery: an active fault, a
      // denial or an in-flight revalidation stays untouched until a read
      // succeeds or the identity is cleared.
      return { ...state, tenant: action.tenant };
    case 'clear':
      return { credential: '', validated: false, remembered: false, credentialInput: '', tenant: '', tenants: [], status: { kind: 'disconnected' } };
  }
}

export function useOperatorScope() {
  const { t } = useI18n();
  const [unified, setUnified] = useState<boolean>();
  const [modeUnavailable, setModeUnavailable] = useState(false);
  const [signingOut, setSigningOut] = useState(false);
  const [signOutError, setSignOutError] = useState('');
  const [state, dispatch] = useReducer(reducer, undefined, initialState);
  const stateRef = useRef(state);
  const sequence = useRef(0);
  const scopeRead = useRef<AbortController | null>(null);
  const signOutRead = useRef<AbortController | null>(null);
  stateRef.current = state;

  // Safe surface evidence only: an HTTP status, a server-supplied message and
  // a correlation ID. Never a URL, a credential or a fabricated cause.
  function outageMessage(reason: unknown) {
    const diagnostic = apiDiagnosticMessage(reason, t('common.connectionFailed'), {
      requestId: t('request.correlationId'),
      streamInterrupted: t('request.streamInterrupted'),
    });
    return `${t('operator.serviceUnavailable')} · ${diagnostic}`;
  }

  function ownsRememberedIdentity(identity: ScopeState): boolean {
    if (identity.credential === browserSession) return true;
    return readRememberedCredential('operator') === (identity.remembered ? identity.credential : '')
      && readOperatorLoginCycle() === identity.loginCycle;
  }

  function clearLocalIdentity() {
    scopeRead.current?.abort();
    sequence.current += 1;
    dispatch({ type: 'clear' });
  }

  async function authenticate(rawCandidate: string) {
    const candidate = rawCandidate.trim();
    if (!candidate) return;
    setSignOutError('');
    const before = stateRef.current;
    if (before.credential && !ownsRememberedIdentity(before)) { clearLocalIdentity(); return; }
    scopeRead.current?.abort();
    const controller = new AbortController();
    scopeRead.current = controller;
    const request = ++sequence.current;
    const rememberedBefore = before.credential
      ? (before.remembered ? before.credential : '') : readRememberedCredential('operator');
    const cycleBefore = before.credential ? before.loginCycle : readOperatorLoginCycle();
    dispatch({ type: 'authenticate', candidate });
    try {
      // Tenant discovery is the only authentication-phase request. Page data
      // stays unmounted until its route is selected, so a singleton credential
      // never performs an accidental all-tenant query.
      const tenants = await loadAllControlPages<TenantView>('/internal/v1/tenants', controller.signal, (path, signal) => {
        if (readRememberedCredential('operator') !== rememberedBefore || readOperatorLoginCycle() !== cycleBefore) { clearLocalIdentity(); }
        signal.throwIfAborted();
        return api<TenantView[]>(path, candidate, { signal });
      }, t('common.connectionFailed'));
      if (request !== sequence.current) return;
      if (readRememberedCredential('operator') !== rememberedBefore || readOperatorLoginCycle() !== cycleBefore) { clearLocalIdentity(); return; }
      // Honor the tenant the user selected while this read was in flight;
      // the snapshot from the request start must not roll their choice back.
      const tenant = tenantForCredential(tenants, stateRef.current.tenant || before.tenant);
      if (candidate !== browserSession) rememberCredential('operator', candidate);
      rememberOperatorTenant(tenant);
      const loginCycle = readRememberedCredential('operator') === candidate ? ensureOperatorLoginCycle() : undefined;
      dispatch({ type: 'authenticated', credential: candidate, tenants, tenant, loginCycle, remembered: readRememberedCredential('operator') === candidate });
    } catch (reason) {
      if (request !== sequence.current) return;
      if (readRememberedCredential('operator') !== rememberedBefore || readOperatorLoginCycle() !== cycleBefore) { clearLocalIdentity(); return; }
      // A failing replacement candidate proves nothing about the active
      // identity: the validated session, its saved credential and its pages
      // stay; only the candidate's own failure is reported.
      const replacement = before.validated && Boolean(before.credential) && candidate !== before.credential;
      if (reason instanceof ApiError && reason.status === 401) {
        const message = candidate === browserSession ? t('operator.sessionExpired') : isOrdinaryClientCredential(candidate)
          ? t('operator.clientKeyRejected')
          : messageOf(reason, t('common.connectionFailed'));
        // Only a definitive 401 against the active identity (including an
        // explicit revocation) ends the authorization and clears the saved
        // credential.
        if (replacement) {
          dispatch({ type: 'authentication-failed', message, outcome: 'session-kept' });
          return;
        }
        if (before.remembered && before.credential === candidate && ownsRememberedIdentity(before)) clearRememberedCredential('operator');
        dispatch({ type: 'authentication-failed', message, outcome: 'reject' });
        return;
      }
      // A 403 is a definitive permission answer, never a retryable outage.
      // Tenant discovery is the console's baseline authorization read, so a
      // 403 here means the identity holds no management authorization at all
      // — narrower per-API 403s surface inside their own pages and never
      // reach this hook. Against the validated identity it deactivates the
      // session: the saved credential and the server's message stay visible
      // but no longer authorize pages or streams. An unproven candidate is
      // dropped and never promoted.
      if (reason instanceof ApiError && reason.status === 403) {
        const message = candidate === browserSession ? t('operator.sessionNotLinked') : messageOf(reason, t('common.connectionFailed'));
        if (replacement) {
          dispatch({ type: 'authentication-failed', message, outcome: 'session-kept' });
          return;
        }
        if (before.validated) {
          clearOperatorLoginCycle();
          dispatch({ type: 'authentication-failed', message, outcome: 'denied' });
          return;
        }
        if (before.remembered && before.credential === candidate && ownsRememberedIdentity(before)) clearRememberedCredential('operator');
        dispatch({ type: 'authentication-failed', message, outcome: 'reject' });
        return;
      }
      // A network failure, 502/503 or an unavailable database keeps the saved
      // credential, the ready read-only page and the unsubmitted draft, and is
      // surfaced as an explicit outage with retry instead of a sign-in.
      dispatch({ type: 'authentication-unavailable', message: outageMessage(reason), candidate });
    }
  }

  useEffect(() => {
    const controller = new AbortController();
    void (async () => {
      try {
        const response = await fetch('/ui-assets/operator-login-mode', {
          signal: controller.signal,
          cache: 'no-store',
          credentials: 'same-origin',
          redirect: 'error',
        });
        // An older server or a legacy installation need not serve this route.
        const legacy = response.status === 404;
        if (!response.ok && !legacy) throw new Error('Unavailable');
        const settings = legacy ? { unified: false } : await response.json();
        if (typeof settings.unified !== 'boolean') throw new Error('Invalid configuration');
        if (controller.signal.aborted) return;
        setUnified(settings.unified);
        if (settings.unified) {
          clearRememberedCredential('operator');
          dispatch({ type: 'clear' });
          // Reducers update on the next render; discard a legacy identity
          // before evaluating the new browser session.
          stateRef.current = initialState();
          await authenticate(browserSession);
        } else if (stateRef.current.credential && stateRef.current.status.kind === 'authenticating') {
          await authenticate(stateRef.current.credential);
        }
      } catch {
        if (!controller.signal.aborted) setModeUnavailable(true);
      }
    })();
    return () => controller.abort();
    // Read the login method once when opening the management console.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    function revoked(event: StorageEvent) {
      if (event.storageArea !== window.localStorage) return;
      if (event.key !== null && event.key !== operatorLoginCycleStorageKey && event.key !== operatorCredentialStorageKey) return;
      const current = stateRef.current;
      if (current.validated && ownsRememberedIdentity(current)) return;
      scopeRead.current?.abort();
      sequence.current += 1;
      dispatch({ type: 'clear' });
    }
    window.addEventListener('storage', revoked);
    return () => { scopeRead.current?.abort(); signOutRead.current?.abort(); sequence.current += 1; window.removeEventListener('storage', revoked); };
  }, []);

  function clearCredential() {
    scopeRead.current?.abort();
    sequence.current += 1;
    const current = stateRef.current;
    if (current.credential && ownsRememberedIdentity(current)) clearRememberedCredential('operator');
    dispatch({ type: 'clear' });
  }

  async function signOut() {
    if (!unified || !stateRef.current.validated || signOutRead.current) return;
    const epoch = sequence.current;
    const controller = new AbortController();
    signOutRead.current = controller;
    const owns = () => signOutRead.current === controller && !controller.signal.aborted
      && sequence.current === epoch && stateRef.current.validated && stateRef.current.credential === browserSession;
    setSigningOut(true);
    setSignOutError('');
    try {
      const response = await fetch('/operator/auth/logout', {
        method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error', signal: controller.signal,
      });
      if (!owns()) return;
      if (response.status !== 204) throw new Error('Sign-out failed');
      clearCredential();
    } catch {
      if (owns()) setSignOutError(t('operator.signOutFailed'));
    } finally {
      if (signOutRead.current === controller) {
        signOutRead.current = null;
        if (!controller.signal.aborted) setSigningOut(false);
      }
    }
  }

  async function refreshTenants() {
    // A same-identity directory refresh must not supersede the pending sign-out.
    if (signOutRead.current) return;
    const before = stateRef.current;
    const credential = before.credential;
    if (!credential || !before.validated) return;
    if (!ownsRememberedIdentity(before)) { clearLocalIdentity(); return; }
    scopeRead.current?.abort();
    const controller = new AbortController();
    scopeRead.current = controller;
    const request = ++sequence.current;

    try {
      const tenants = await loadAllControlPages<TenantView>('/internal/v1/tenants', controller.signal, (path, signal) => {
        if (!ownsRememberedIdentity(before)) { clearLocalIdentity(); }
        signal.throwIfAborted();
        return api<TenantView[]>(path, credential, { signal });
      }, t('common.connectionFailed'));
      if (request !== sequence.current || stateRef.current.credential !== credential) return;
      if (!ownsRememberedIdentity(before)) { clearLocalIdentity(); return; }
      const tenant = tenantForCredential(tenants, stateRef.current.tenant);
      rememberOperatorTenant(tenant);
      dispatch({ type: 'tenants-refreshed', tenants, tenant });
    } catch (reason) {
      if (request !== sequence.current || stateRef.current.credential !== credential) return;
      if (!ownsRememberedIdentity(before)) { clearLocalIdentity(); return; }
      if (reason instanceof ApiError && reason.status === 401) {
        clearRememberedCredential('operator');
        dispatch({ type: 'authentication-failed', message: messageOf(reason, t('common.connectionFailed')), outcome: 'reject' });
        return;
      }
      if (reason instanceof ApiError && reason.status === 403) {
        clearOperatorLoginCycle();
        dispatch({ type: 'authentication-failed', message: messageOf(reason, t('common.connectionFailed')), outcome: 'denied' });
        return;
      }
      dispatch({ type: 'authentication-unavailable', message: outageMessage(reason), candidate: credential });
    }
  }

  // Pages and streams stay gated on a validated identity. A validated session
  // also keeps its page and drafts mounted while its own credential is being
  // revalidated (retry), while a replacement candidate, a denied identity and
  // a first connect never borrow the active credential.
  const activeCredential = state.validated && (
    state.status.kind === 'ready'
    || state.status.kind === 'failed'
    || state.status.kind === 'unavailable'
    || (state.status.kind === 'authenticating' && state.status.candidate === state.credential)
  ) ? state.credential : '';
  const writeTenant = state.tenant;

  function retry() {
    if (signOutRead.current) return;
    const current = stateRef.current;
    if (current.status.kind !== 'unavailable') return;
    void authenticate(current.status.candidate);
  }

  return {
    ...state,
    unified,
    modeUnavailable,
    activeCredential,
    loginCycle: state.validated && state.status.kind === 'ready' && state.tenants.some((tenant) => tenant.external_id === state.tenant)
      ? state.loginCycle : undefined,
    writeTenant,
    authenticating: !modeUnavailable && state.status.kind === 'authenticating',
    error: signOutError || (state.status.kind === 'failed' ? state.status.message : ''),
    serviceFault: state.status.kind === 'unavailable' ? state.status.message : '',
    setCredentialInput: (value: string) => dispatch({ type: 'credential-input', value }),
    setTenant: (tenant: string) => {
      rememberOperatorTenant(tenant);
      dispatch({ type: 'select-tenant', tenant });
    },
    authenticate,
    retry,
    clearCredential,
    signOut,
    signingOut,
    refreshTenants,
  };
}
