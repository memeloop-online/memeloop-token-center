import { ModelRouteTable } from '../ModelRouteTable';
import { lazy, Suspense, useDeferredValue } from 'react';
import { ClientCredentialValueEditor } from '../ClientCredentialValueEditor';
import { HealthProbeSettings } from '../HealthProbeSettings';
import { useConfirmDialog } from '../../useConfirmDialog';
import RjsfForm, { type FormProps } from '@rjsf/core/lib/components/Form.js';
import type { RJSFSchema } from '@rjsf/utils';
import { useCallback, useEffect, useId, useLayoutEffect, useMemo, useRef, useState, type FormEvent, type ReactNode } from 'react';
import { ApiError, api, apiRead } from '../../api';
import { loadAllControlPages } from '../../controlListPages';
import { CopyButton } from '../../CopyButton';
import { formatCurrency, formatNumber, formatPercent } from '../../format';
import { localizeSchema, useI18n } from '../../i18n';
import { tenantDisplayName } from '../../tenantDisplayName';
import { LimitSnapshot } from '../../LimitSnapshot';
import { DirectProviderSetup, ProviderPicker, ProviderProxyOptions } from '../ProviderSetup';
import { schemaFormTemplates } from '../../SchemaTemplates';
import { SecureSchemaField } from '../../SecureSchemaField';
import { prepareSecretForm } from '../../secretSchema';
import { safeValidator as validator } from '../../safeValidator';
import type {
  ConfigurationSchemas, CredentialRoutingView, GenerationPriceView, KeyLimitSnapshot, KeyListCursor, KeyView,
  ModelPriceSyncResult, ModelPriceUsageSummary, ModelPriceView, ModelRouteView, ProviderType,
  OperatorMonitoringSnapshot, ServiceTokenView, UpstreamAccount, UpstreamHealth,
  TenantView,
} from '../../types';
import { GroupManager, useGroups } from '../GroupManager';
import { TransportProxyGroups } from '../TransportProxyGroupManager';
import { RouteFields, emptyRouteDraft, explicitModels, routeRequest, validContextWindow, type RouteDraft } from '../RelayModelEditor';
import { ResourceListStatusEmpty, ResourceListStatusFilterControl, useResourceListStatusFilter } from '../ResourceListStatusFilter';
import { UpstreamNotes } from '../UpstreamNotes';
import { ProviderModelCatalog } from '../ProviderModelCatalog';
import { ResourceBoundary } from '../ResourceBoundary';
import { ManagedModelSync } from '../ManagedModelSync';
import type { CatalogRouteAction } from '../managedModelSync';
import { consumeRouteDraftPrefill, consumeRouteFocus, storeCatalogRouteAction } from '../routePrefill';
import { sharedRouteAccounts, type SharedRouteAccount } from '../sharedRouteAccounts';
import { providerDisplayName } from '../providerDisplayName';
import { ProviderAccountStatus, providerAccountStatus } from '../providerAccountStatus';
import { accountDetailFromList, accountEditorFromList, isPendingApiKey, quotaCapabilityFor } from '../providerAccountState';
import { useQuotaClock } from '../useQuotaClock';
import '../routeFormScope.css';
import {
  applyKeyPage, canLoadMoreKeys, canReadCredentialLimits, canWriteCredential,
  credentialListPresentation, keyListPath,
  ownsKeyListRequest, shouldLoadCredentialRoutes,
  type KeyListLoadState, type KeyListRequestIdentity,
} from '../keyPagination';
import { createCredential, createCredentialSchema, isKimiDeviceProvider, oauthCreationProxyMode, supportsDirectConnection } from '../providerConnectionMethods';
import { UpstreamAvailability } from '../UpstreamAvailability';
import { UpstreamQuota } from '../UpstreamQuotaPanel';
import type { UpstreamQuotaSnapshot } from '../upstreamQuota';
import { QuotaSummary } from '../QuotaSummary';
import { useUpstreamQuotaReads } from '../useUpstreamQuotaReads';
import { connectionSchema, isPrivateProxyUrl, ProxyInput, UpstreamConnection } from '../UpstreamConnection';
import { upstreamFormTemplates } from '../UpstreamFormTemplates';
import { providerConfigSchema, providerEditSchema } from '../providerEditSchema';
import { AuthorizationCodeConnection } from '../AuthorizationCodeConnection';
import { OAuthLoginLinkActions } from '../OAuthLoginLinkActions';
import { canReauthorizeAccount } from '../authorizationCode';
import { providerConnectionCopy } from '../providerConnectionCopy';
import { ProviderAccountIdentity } from '../ProviderAccountIdentity';
import { mergeProviderRenameReceipt, providerSettingsConfigChanged, providerSettingsUpdate, providerSettingsValidator } from '../providerAccountSettings';
import { providerFormWidgets } from '../ProviderFormWidgets';
import { appHref } from '../../app/routes';
import { useNavigationGuard } from '../../app/NavigationGuard';
import { credentialFormTemplates } from '../CredentialFormTemplates';
import { credentialCreatePrincipal } from '../credentialCreatePrincipal';
import { credentialAliasReady, credentialDraftIdentity, credentialEditOperations, type CredentialEditSection } from '../credentialEditPlan';
import { serviceCredentialCreatePayload, serviceCredentialScopeGroups, serviceCredentialScopeSummary, serviceCredentialStatisticsGroupId, serviceCredentialStatisticsScopes, serviceCredentialUpdatePlan } from '../serviceCredentialScopes';
import { CredentialRouteAuthorization } from '../CredentialRouteAuthorization';
import { credentialRouteOptions } from '../credentialRouteOptions';
import { Notice, Button, Checkbox, Combobox, Field, Input, Option, Select, DetailTooltip, Disclosure, FormSection, LoadingProgress, LoadingState } from '../../design-system';
import { formJourneyCopy } from '../formJourneyCopy';
import { CreateJourney } from '../CreateJourney';
import { UpstreamCredentialRotation } from '../UpstreamCredentialRotation';
import { upstreamRotationCopy } from '../upstreamRotationCopy';
import { authorizationJourneyCopy } from '../authorizationJourneyCopy';
import { DeviceAuthorizationCode } from '../DeviceAuthorizationCode';
import { clearDeviceLoginRecovery, readDeviceLoginRecovery, saveDeviceLoginRecovery } from '../deviceLoginRecovery';
import { RowActions } from '../RowActions';
import { credentialBudgetPresentation } from '../credentialListPresentation';
import { fluentFormWidgets } from '../FluentFormWidgets';
import '../formJourney.css';
import '../authorizationJourney.css';
import '../providerEditLayout.css';
import '../providerDirectory.css';
import { credentialCreateSchema, credentialCreateUiSchema, credentialFormFields, credentialPolicySchema, credentialPolicyUiSchema } from '../CredentialForm';
import { upstreamAvailabilityPath, type UpstreamAvailabilityWindow } from '../upstreamAvailabilityWindow';
import { useOperatorResource } from '../hooks/useOperatorResource';
import { loadModelPricePages } from '../pricingLoading';
import { loadModelRoutePages } from '../modelRouteLoading';
import { CredentialPolicySummary } from '../CredentialPolicySummary';
import { PricingTable } from '../PricingTable';
import { enumLabel, IssuedCredential, messageOf, queryForTenant, WriteScopeNotice } from '../scope/operatorShared';

export function OperatorSchemaForm(props: FormProps) {
  const create = props.formContext?.providerCreate === true;
  const initialData = create ? undefined : props.formData;
  const prepared = useMemo(() => prepareSecretForm(props.schema, props.validator, initialData), [props.schema, props.validator, initialData]);
  const editDefaults: FormProps['experimental_defaultFormStateBehavior'] = props.formContext?.providerEdit
    ? { emptyObjectFields: 'skipDefaults', arrayMinItems: { populate: 'never' }, constAsDefaults: 'never' }
    : undefined;
  return <RjsfForm {...props} {...prepared} formData={create ? props.formData : prepared.formData} experimental_defaultFormStateBehavior={editDefaults ?? (prepared.schema === props.schema ? props.experimental_defaultFormStateBehavior : { ...props.experimental_defaultFormStateBehavior, emptyObjectFields: 'skipEmptyDefaults', arrayMinItems: { ...props.experimental_defaultFormStateBehavior?.arrayMinItems, computeSkipPopulate: (_validator, schema) => schema.writeOnly === true || schema.format === 'password' } })} fields={{ ...props.fields, SchemaField: SecureSchemaField }} noHtml5Validate onError={() => { /* Validation is rendered inline; never log form data. */ }} />;
}

const Form = OperatorSchemaForm;

const secretResponseRequestPolicy = {
  cache: 'no-store',
  credentials: 'omit',
  referrerPolicy: 'no-referrer',
} as const;

/**
 * Keeps the credential row action independent from pagination and row layout.
 * A future virtual list only needs to provide its current row and this callback.
 */
function CredentialCopyAction({ value, canCopy, busy, secretVisible, t, onCopy, manual, dismiss }: {
  value: KeyView;
  canCopy: boolean;
  busy: boolean;
  secretVisible: boolean;
  t: (key: string) => string;
  onCopy: (value: KeyView) => Promise<boolean | undefined>;
  manual?: string;
  dismiss: () => void;
}) {
  const [copied, setCopied] = useState(false);
  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setCopied(false), 2000);
    return () => window.clearTimeout(timer);
  }, [copied]);
  const reason = !canCopy
    ? t('credentials.copyPermission')
    : value.status === 'revoked'
      ? t('credentials.copyRevoked')
      : value.status === 'suspended'
        ? t('credentials.copySuspended')
        : !value.credential_copy_available
          ? t('credentials.copyNeedsOriginal')
          : undefined;
  const enabled = !reason;
  async function copy() {
    if (await onCopy(value)) setCopied(true);
  }
  return <><DetailTooltip content={reason ?? t('credentials.copy')}>
    <span tabIndex={enabled ? undefined : 0}>
      <Button appearance="secondary" type="button" disabled={!enabled || busy || secretVisible || Boolean(manual)} onClick={() => void copy()}>
        <span aria-live="polite">{busy ? t('common.loading') : copied ? t('common.copied') : t('credentials.copy')}</span>
      </Button>
    </span>
  </DetailTooltip>
    {manual && enabled && <RevealedCredential value={manual} message={t('credentials.revealedValue')} copyFailedInitially
      onDismiss={dismiss} onCopied={() => { dismiss(); setCopied(true); }} />}
  </>;
}

function RevealedCredential({ value, message, copyFailedInitially = false, onCopied, onDismiss }: {
  value: string;
  message: string;
  copyFailedInitially?: boolean;
  onCopied: () => void;
  onDismiss: () => void;
}) {
  const { t } = useI18n();
  const [copyFailed, setCopyFailed] = useState(copyFailedInitially);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(value);
      setCopyFailed(false);
      onCopied();
    } catch {
      setCopyFailed(true);
    }
  };
  return <aside className="one-time">
    <div className="one-time-heading"><div><b>{message}</b><p>{t('credentials.revealedHint')}</p></div><button type="button" className="secondary one-time-close" aria-label={t('common.close')} onClick={onDismiss}>×</button></div>
    <code className="credential-revealed-value" tabIndex={0} aria-label={t('credentials.revealedValue')}>{value}</code>
    <div className="button-row"><button type="button" onClick={() => void copy()}>{t('credentials.copy')}</button></div>
    {copyFailed && <small className="one-time-error" role="alert">{t('credentials.copyManual')}</small>}
  </aside>;
}

function recentAvailabilityPath(tenant: string, now: number) {
  const query = new URLSearchParams({
    scope: tenant ? 'tenant' : 'global',
    from_created_at: String(now - 86_400_000),
    to_created_at: String(now),
  });
  if (tenant) query.set('tenant_external_id', tenant);
  return `/internal/v1/monitoring-snapshot?${query}`;
}

// The grant endpoint compares decimal values, not spelling. Never round money
// through Number when matching a retry or checking the committed receipt.
function grantAmount(value: string) {
  const input = value.trim();
  if (!/^(?:\d+(?:\.\d+)?|\.\d+)$/.test(input) || !/[1-9]/.test(input)) return undefined;
  const [whole = '', fraction = ''] = input.split('.');
  return [whole.replace(/^0+/, '') || '0', fraction.replace(/0+$/, '')].filter(Boolean).join('.');
}

function unconfirmedCredentialWrite(reason: unknown) {
  return reason instanceof TypeError || reason instanceof DOMException
    || (reason instanceof ApiError && (reason.status < 400 || reason.status === 408 || reason.status >= 500));
}

async function postCredentialWrite<T>(path: string, token: string, payload: unknown, key: string, controller: AbortController, policy?: RequestInit) {
  const { signal } = controller;
  const deadline = window.setTimeout(() => controller.abort(new DOMException('Credential write timed out', 'TimeoutError')), 15_000);
  try {
    // Session confirmation may still be pending before fetch. Expiry must
    // release the form and prevent that confirmation sending a late POST.
    const interrupted = new Promise<never>((_, reject) => { signal.onabort = () => reject(signal.reason); });
    return await Promise.race([
      api<T>(path, token, { ...policy, method: 'POST', headers: { 'Idempotency-Key': key }, body: JSON.stringify(payload), signal }),
      interrupted,
    ]);
  } finally {
    window.clearTimeout(deadline);
    signal.onabort = null;
  }
}

class AccountListRefreshError extends Error {}

function UpstreamProviders({ tenantBound, renderResetSettings, token, tenant, writeTenant = tenant, providers, values: loadedValues, listFailed, availabilitySnapshot, availabilityWindow, availabilityError, availabilityLoading, onOpenRequest, onOpenPricing, onOpenProxyGroups, onReadFeedbackOwnerChange, onChanged: reloadAccounts }: { tenantBound?: boolean; token: string; tenant: string; writeTenant?: string; providers: ProviderType[]; values: UpstreamAccount[]; listFailed: boolean; renderResetSettings?: (account: UpstreamAccount, snapshot?: UpstreamQuotaSnapshot) => ReactNode; availabilitySnapshot?: OperatorMonitoringSnapshot; availabilityWindow?: UpstreamAvailabilityWindow; availabilityError?: string; availabilityLoading?: boolean; onOpenRequest?: (requestId: string) => void; onOpenPricing?: (tenant: string) => void; onOpenProxyGroups?: (accountId?: string) => void; onReadFeedbackOwnerChange: (caller: boolean) => void; onChanged: (saved?: boolean, caller?: boolean) => Promise<void> }) {
  const { locale, t } = useI18n();
  const onChanged = reloadAccounts;
  const accountStatusNow = useQuotaClock();
  type AccountWorkspace = { kind: 'create' }
    | { kind: 'account' | 'settings' | 'rotation' | 'reauthorization'; account: UpstreamAccount };
  const providerScopeKey = JSON.stringify([token, tenant, writeTenant]);
  // A confirmed deletion takes precedence over any older directory snapshot.
  const [deletedProviderIds, setDeletedProviderIds] = useState<{ scope: string; ids: Set<string> }>();
  const values = useMemo(() => {
    if (deletedProviderIds?.scope !== providerScopeKey) return loadedValues;
    return loadedValues.filter(value => !deletedProviderIds.ids.has(value.id));
  }, [deletedProviderIds, loadedValues, providerScopeKey]);
  const [workspaceState, setWorkspaceState] = useState<AccountWorkspace & { scope: string }>();
  const workspace = workspaceState?.scope === providerScopeKey ? workspaceState : undefined;
  const workspaceGeneration = useRef(0);
  const renderGeneration = workspaceGeneration.current;
  const returnFocus = useRef<{ accountId: string; target: 'manage-account' | 'inline-edit' | 'reauthorization' | 'rotation'; trigger?: HTMLElement | null } | undefined>(undefined);
  const detailHeading = useRef<HTMLHeadingElement>(null);
  const editorAccount = useMemo(() => workspace?.kind === 'settings' || workspace?.kind === 'reauthorization'
    ? accountEditorFromList(workspace.account, listFailed ? [] : values, writeTenant) : undefined,
  [workspace, listFailed, values, writeTenant]);
  const editing = workspace?.kind === 'settings' ? editorAccount : undefined;
  const rotating = workspace?.kind === 'rotation' ? workspace.account : undefined;
  const reauthorizing = workspace?.kind === 'reauthorization' ? editorAccount : undefined;
  const detailAccount = workspace?.kind === 'account' ? accountDetailFromList(workspace.account, listFailed ? [] : values, writeTenant) : undefined;
  const providerWorkspaceOpen = workspace?.kind === 'create';
  const { confirm, confirmationDialog } = useConfirmDialog([token, tenant, writeTenant]);
  const [preferredMethod, setMethod] = useState<'direct' | 'authorization'>('direct');
  const directProviders = providers.filter(supportsDirectConnection);
  const hasLogin = providers.some(provider => provider.oauth_adapter);
  const hasDirect = directProviders.length > 0;
  const canChooseMethod = hasLogin && hasDirect;
  const addHint = canChooseMethod ? t('providers.addHint')
    : hasLogin ? t('providers.addLoginHint') : hasDirect ? t('providers.addDirectHint') : '';
  const method = canChooseMethod ? preferredMethod : hasLogin ? 'authorization' : 'direct';
  const workspaceAccountId = workspace && workspace.kind !== 'create' ? workspace.account.id : undefined;
  useEffect(() => { onReadFeedbackOwnerChange(false); }, [providerScopeKey, workspace?.kind, workspaceAccountId, method, onReadFeedbackOwnerChange]);
  const [driver, setDriver] = useState('');
  const quotaCapability = useMemo(() => quotaCapabilityFor(providers), [providers]);
  const quotaAccounts = useMemo(() => values.filter(quotaCapability), [values, quotaCapability]);
  const quotaReads = useUpstreamQuotaReads(token, tenant, quotaAccounts);
  const quotaReadSignature = JSON.stringify(quotaAccounts.map(account => [account.id, account.credential_generation, account.tenant_external_id, account.status]));
  const quotaReadBusy = Boolean(quotaReads.progress?.busy) || Object.values(quotaReads.entries).some(entry => entry.busy || entry.queued);
  const quotaAutoRead = useRef('');
  useEffect(() => {
    if (quotaReadBusy || !quotaAccounts.length) return;
    const requested = `${token}\0${tenant}\0${quotaReadSignature}`;
    if (quotaAutoRead.current === requested) return;
    quotaAutoRead.current = requested;
    void quotaReads.readAll();
  }, [token, tenant, quotaReadSignature, quotaReadBusy, quotaAccounts.length]);
  const [providerCreateGeneration, setProviderCreateGeneration] = useState(0);
  const [providerCreateDrafts, setProviderCreateDrafts] = useState<Record<string, Record<string, unknown>>>({});
  const providerScope = useRef({ key: providerScopeKey });
  if (providerScope.current.key !== providerScopeKey) { providerScope.current = { key: providerScopeKey }; returnFocus.current = undefined; }
  const renderScope = providerScope.current;
  const providerCreateLock = useRef<object | undefined>(undefined);
  const [providerListRetry, setProviderListRetry] = useState(false);
  const [providerAuthorizationLocked, setProviderAuthorizationLocked] = useState(false);
  const [routeCacheRevisions, setRouteCacheRevisions] = useState<Record<string, number>>({});
  const [proxyEditorOpen, setProxyEditorOpen] = useState(false);
  const proxyEditing = useRef(false);
  const updateProxyEditing = useCallback((editing: boolean) => {
    proxyEditing.current = editing;
    setProxyEditorOpen(editing);
  }, []);
  const [providerEditDraft, setProviderEditDraft] = useState<Record<string, unknown>>();
  const [notesDirty, setNotesDirty] = useState(false);
  const providerSuccess = useRef<HTMLDivElement>(null);
  const [busy, setBusy] = useState('');
  const providerList = useRef<HTMLElement>(null);
  const [health, setHealth] = useState<Record<string, UpstreamHealth>>({});
  useEffect(() => {
    if (!token || !workspaceAccountId) return;
    let cancelled = false;
    void api<UpstreamHealth | null>(`/internal/v1/upstreams/${workspaceAccountId}/health${queryForTenant(writeTenant)}`, token)
      .then(result => {
        if (cancelled || !result?.checked_at) return;
        setHealth(current => ({ ...current, [workspaceAccountId]: result }));
      })
      .catch(() => undefined);
    return () => { cancelled = true; };
  }, [token, writeTenant, workspaceAccountId]);
  const [accountActions, setAccountActions] = useState<Record<string, 'pending' | 'deleting'>>({});
  const [accountErrors, setAccountErrors] = useState<Record<string, string>>({});
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  useLayoutEffect(() => {
    if (busy || workspace?.kind === 'rotation' || workspace?.kind === 'reauthorization') return;
    const pending = returnFocus.current;
    // Keep a visible focus target while a proxy draft or write owns the workspace.
    if (proxyEditing.current) {
      const active = document.activeElement;
      if (pending && workspace?.kind === 'account' && (!active || active === document.body || active.matches(':disabled'))) detailHeading.current?.focus();
      return;
    }
    if (pending) {
      const trigger = pending.trigger?.isConnected && pending.trigger.getClientRects().length ? pending.trigger
        : Array.from(providerList.current?.querySelectorAll<HTMLButtonElement>(`[data-${pending.target}-trigger="${CSS.escape(pending.accountId)}"]`) ?? []).find(button => button.getClientRects().length && !button.disabled);
      if (trigger && trigger.getClientRects().length && !trigger.matches(':disabled')) { returnFocus.current = undefined; trigger.focus(); return; }
    }
    if (workspace?.kind === 'account') detailHeading.current?.focus();
  }, [workspace, busy, proxyEditorOpen]);
  useLayoutEffect(() => { if (message && !workspace && !returnFocus.current) providerSuccess.current?.focus(); }, [message]);
  function navigateWorkspace(next?: AccountWorkspace) {
    workspaceGeneration.current += 1;
    setWorkspaceState(next ? { ...next, scope: providerScopeKey } : undefined);
  }
  const ownsWorkspace = () => providerMounted.current && providerScope.current === renderScope && workspaceGeneration.current === renderGeneration;
  function openAccount(account: UpstreamAccount) {
    if (accountActions[account.id]) return;
    returnFocus.current = undefined;
    navigateWorkspace({ kind: 'account', account });
  }
  function returnToAccount(account: UpstreamAccount, target: 'inline-edit' | 'reauthorization' | 'rotation') {
    returnFocus.current = { accountId: account.id, target };
    navigateWorkspace({ kind: 'account', account });
  }
  function returnToAccountList(account?: UpstreamAccount) {
    if (account) returnFocus.current = { accountId: account.id, target: 'manage-account' };
    navigateWorkspace();
  }
  const providerGroups = useGroups('provider', token, writeTenant);
  const provider = directProviders.find((value) => value.id === driver)
    ?? directProviders.find(value => value.id === 'http-json') ?? directProviders[0];
  const schema = useMemo<RJSFSchema | undefined>(() => {
    if (!provider) return undefined;
    const config = connectionSchema(provider.config_schema as RJSFSchema, t('connection.endpointHint'), tenantBound) as { properties?: Record<string, unknown> };
    if (provider.id === 'http-json' && config.properties) {
      delete config.properties.oauth;
    }
    const credential = createCredentialSchema(provider);
    if (!credential) return undefined;
    return providerEditSchema(localizeSchema({ type: 'object', required: ['name', 'config', 'credential'], properties: {
      name: { type: 'string', title: t('providers.name') },
      config: { ...config, title: 'Connection configuration' },
      credential: { ...credential, title: 'Access credential' },
    } } as RJSFSchema, locale), locale);
  }, [provider, locale, tenantBound]);
  const createControlledDraft = useMemo(() => {
    const credential = schema?.properties?.credential;
    if (!credential || typeof credential !== 'object') return undefined;
    const first = credential.oneOf?.[0];
    const type = first && typeof first === 'object' ? first.properties?.type : undefined;
    return type && typeof type === 'object' && type.const !== undefined
      ? { credential: { type: type.const } } : undefined;
  }, [schema]);
  const providerDraftKey = JSON.stringify([providerScopeKey, provider?.id]);
  const providerCreateScopeKey = JSON.stringify([providerScopeKey, method, provider?.id]);
  const providerCreateScope = useRef({ key: providerCreateScopeKey });
  if (providerCreateScope.current.key !== providerCreateScopeKey) providerCreateScope.current = { key: providerCreateScopeKey };
  const providerMounted = useRef(true);
  useLayoutEffect(() => { providerMounted.current = true; return () => { providerMounted.current = false; }; }, []);
  async function createProvider(formData?: Record<string, unknown>) {
    if (providerCreateScope.current.key !== providerCreateScopeKey || !token || !writeTenant || !provider || !formData || providerCreateLock.current) return;
    const attempt = providerCreateScope.current;
    const scope = providerScope.current;
    const current = () => providerMounted.current && providerCreateScope.current === attempt && providerScope.current === scope;
    const submittedDraftKey = providerDraftKey;
    providerCreateLock.current = attempt;
    setBusy('create-provider'); setError(''); setMessage('');
    setProviderCreateDrafts(drafts => ({ ...drafts, [submittedDraftKey]: formData }));
    try {
      const credential = createCredential(provider.id, formData.credential);
      const result = await api<UpstreamAccount>('/internal/v1/upstreams', token, { method: 'POST', body: JSON.stringify({ ...formData, driver: provider.id, credential, tenant_external_id: writeTenant }) });
      if (!current()) return;
      setProviderCreateDrafts(drafts => { const remaining = { ...drafts }; delete remaining[submittedDraftKey]; return remaining; });
      setProviderCreateGeneration(generation => generation + 1);
      if (isPendingApiKey(result)) openAccount(result);
      else returnToAccountList();
      setMessage(t('providers.created', { name: result.name || String(formData.name ?? '') }));
      void reloadCreatedProviderList();
    } catch (reason) { if (current()) setError(messageOf(reason, t('common.requestFailed'))); }
    finally {
      if (providerCreateLock.current === attempt) providerCreateLock.current = undefined;
      if (current()) setBusy('');
    }
  }
  async function reloadCreatedProviderList() {
    const generation = workspaceGeneration.current;
    // Directory feedback must never clear or replace a newer action's error.
    setProviderListRetry(false);
    try { await onChanged(true); }
    catch (reason) {
      if (!sameScope() || workspaceGeneration.current !== generation || reason instanceof AccountListRefreshError) return;
      setProviderListRetry(true);
    }
  }
  const rotateProvider = rotating ? providers.find((value) => value.id === rotating.driver) : undefined;
  const editProvider = editing ? providers.find((value) => value.id === editing.driver) : undefined;
  const editSchema = useMemo<RJSFSchema | undefined>(() => editing && editProvider ? providerEditSchema(localizeSchema({
    type: 'object',
    additionalProperties: false,
    required: ['name', 'config'],
    properties: {
      name: { type: 'string', minLength: 1, maxLength: 200, title: providerConnectionCopy(locale).displayName },
      config: { ...connectionSchema(editProvider.config_schema as RJSFSchema, t('connection.endpointHint')), title: 'Connection configuration' },
    },
  } as RJSFSchema, locale), locale) : undefined, [editing, editProvider, locale]);
  const providerEditInitialData = useMemo(() => editing && editSchema
    ? prepareSecretForm(editSchema, validator, { name: editing.name, config: editing.config }).formData as Record<string, unknown>
    : undefined, [editing, editSchema]);
  const providerEditValidator = useMemo(() => providerSettingsValidator(validator, providerEditInitialData?.config), [providerEditInitialData]);
  useEffect(() => {
    returnFocus.current = undefined;
    navigateWorkspace();
    setProviderEditDraft(undefined); setMethod('direct'); setDriver(''); updateProxyEditing(false);
    setProviderCreateDrafts({}); setProviderListRetry(false); setProviderAuthorizationLocked(false); providerCreateLock.current = undefined;
    setBusy(''); setHealth({}); setAccountActions({}); setAccountErrors({}); setRouteCacheRevisions({}); setMessage(''); setError('');
  }, [token, tenant, writeTenant]);
  const recoveryScope = useRef('');
  const initialRecoveryScope = useRef(providerScopeKey);
  useEffect(() => {
    const scope = `${token}\0${tenant}\0${writeTenant}`;
    if (providerScopeKey !== initialRecoveryScope.current) return;
    if (recoveryScope.current === scope) return;
    recoveryScope.current = scope;
    const recovery = readDeviceLoginRecovery(writeTenant);
    if (!recovery) return;
    const adapter = providers.find(provider => provider.oauth_adapter?.flow_kind === 'openai_device');
    if (!adapter) return;
    const account = values.find(value => value.id === recovery.account_id && canReauthorizeAccount(value, adapter));
    if (account) navigateWorkspace({ kind: 'reauthorization', account });
    else if (!recovery.account_id) { setMethod('authorization'); navigateWorkspace({ kind: 'create' }); }
  }, [token, tenant, writeTenant, values, providers]);

  const statusFilter = useResourceListStatusFilter('upstreams', tenant, values, (value) => value.status === 'active');

  const canManage = (value: UpstreamAccount) => !accountActions[value.id] && Boolean(writeTenant) && (!value.tenant_external_id || value.tenant_external_id === writeTenant);

  function openRotation(account: UpstreamAccount) {
    returnFocus.current = { accountId: account.id, target: 'rotation' };
    setError(''); setMessage('');
    navigateWorkspace({ kind: 'rotation', account });
  }

  function returnFromRotation(account = rotating) {
    if (!account || workspace?.kind !== 'rotation' || !ownsWorkspace()) return;
    returnToAccount(account, 'rotation');
  }

  function openReauthorization(account: UpstreamAccount) {
    returnFocus.current = { accountId: account.id, target: 'reauthorization', trigger: document.activeElement instanceof HTMLElement ? document.activeElement : null };
    setError(''); setMessage('');
    navigateWorkspace({ kind: 'reauthorization', account });
  }

  function returnFromReauthorization(account = reauthorizing) {
    if (!account || workspace?.kind !== 'reauthorization' || !ownsWorkspace()) return;
    returnToAccount(account, 'reauthorization');
  }

  const openCatalogRouteAction = (account: UpstreamAccount, action: CatalogRouteAction) => {
    const target = account.tenant_external_id ?? writeTenant;
    if (!target) return;
    storeCatalogRouteAction(target, account.id, action);
    window.location.assign(appHref('operator', 'routes'));
  };

  function oauthAction(value: UpstreamAccount): 'refresh' | 'resume_local' | undefined {
    if (value.auth_kind !== 'oauth') return undefined;
    const actions = providerAccountStatus(value, accountStatusNow).allowedActions;
    if (actions?.includes('resume_local')) return 'resume_local';
    if (!Number.isSafeInteger(value.credential_generation) || value.credential_generation <= 0) return undefined;
    return (actions ? actions.includes('refresh') : value.can_refresh) ? 'refresh' : undefined;
  }

  const sameScope = () => providerMounted.current && providerScope.current === renderScope;
  async function runAccountAction(value: UpstreamAccount, perform: () => Promise<void>, action: 'pending' | 'deleting' = 'pending') {
    if (!canManage(value) || !ownsWorkspace()) return;
    setAccountActions(current => ({ ...current, [value.id]: action }));
    setAccountErrors(current => ({ ...current, [value.id]: '' }));
    setError(''); setMessage('');
    try { await perform(); }
    catch (reason) {
      if (sameScope() && !(reason instanceof AccountListRefreshError)) {
        const description = messageOf(reason, t('common.requestFailed'));
        setAccountErrors(current => ({ ...current, [value.id]: description }));
      }
    } finally {
      if (sameScope()) setAccountActions(current => { const next = { ...current }; delete next[value.id]; return next; });
    }
  }

  function checkAuthorization(value: UpstreamAccount) {
    return runAccountAction(value, async () => {
      await onChanged();
      if (ownsWorkspace()) setMessage(connectionCopy.authorizationChecked);
    });
  }

  async function refreshOAuth(value: UpstreamAccount) {
    const action = oauthAction(value);
    if (!action) return;
    await runAccountAction(value, async () => {
      const query = new URLSearchParams({ expected_credential_generation: String(value.credential_generation) });
      await api(`/internal/v1/upstreams/${encodeURIComponent(value.id)}/oauth/${action === 'resume_local' ? 'recover' : `refresh?${query}`}`, token, { method: 'POST', headers: { 'Idempotency-Key': crypto.randomUUID() } });
      if (ownsWorkspace()) setMessage(action === 'resume_local' ? connectionCopy.authorizationRecovered : t('providers.refreshed', { name: value.name }));
      if (sameScope()) await onChanged();
    });
  }

  async function disconnectOAuth(value: UpstreamAccount) {
    if (!canManage(value) || !await confirm(t('providers.confirmDisconnect', { name: value.name }))) return;
    await runAccountAction(value, async () => {
      await api(`/internal/v1/upstreams/${value.id}/oauth/disconnect`, token, {
        method: 'POST',
        body: JSON.stringify({ tenant_external_id: writeTenant, expected_updated_at: value.updated_at }),
      });
      if (ownsWorkspace()) setMessage(t('providers.disconnected', { name: value.name }));
      if (sameScope()) await onChanged();
    });
  }

  async function setStatus(value: UpstreamAccount, status: 'active' | 'disabled') {
    if (!canManage(value) || (status === 'active' && isPendingApiKey(value))) return;
    await runAccountAction(value, async () => {
      await api(`/internal/v1/upstreams/${value.id}`, token, { method: 'PATCH', body: JSON.stringify({ tenant_external_id: writeTenant, status, expected_updated_at: value.updated_at }) });
      if (!sameScope()) return;
      setHealth((current) => { const next = { ...current }; delete next[value.id]; return next; });
      if (ownsWorkspace()) setMessage(t(status === 'active' ? 'providers.enabled' : 'providers.disabled', { name: value.name }));
      await onChanged();
    });
  }

  async function checkHealth(value: UpstreamAccount) {
    await runAccountAction(value, async () => {
      const result = await api<UpstreamHealth>(`/internal/v1/upstreams/${value.id}/health${queryForTenant(writeTenant)}`, token, { method: 'POST' });
      if (sameScope()) setHealth((current) => ({ ...current, [value.id]: result }));
    });
  }

  async function remove(value: UpstreamAccount) {
    if (!canManage(value) || !ownsWorkspace()) return;
    if (!await confirm(t('providers.confirmDelete', { name: value.name })) || !ownsWorkspace()) return;
    await runAccountAction(value, async () => {
      const query = new URLSearchParams({ tenant_external_id: writeTenant, expected_updated_at: String(value.updated_at) });
      await api(`/internal/v1/upstreams/${value.id}?${query}`, token, { method: 'DELETE' });
      if (!sameScope()) return;
      setDeletedProviderIds(current => {
        const ids = current?.scope === providerScopeKey ? new Set(current.ids) : new Set<string>();
        ids.add(value.id);
        return { scope: providerScopeKey, ids };
      });
      if (ownsWorkspace()) {
        setProviderEditDraft(undefined);
        returnToAccountList();
        setMessage(t('providers.deleted', { name: value.name }));
      }
      await onChanged(false);
    }, 'deleting');
  }

  const connectionCopy = providerConnectionCopy(locale);
  async function requestLeaveProviderWorkspace() {
    if (proxyEditorOpen || busy || !ownsWorkspace()) return false;
    const authorizationOpen = Boolean(reauthorizing || (providerWorkspaceOpen && method === 'authorization'));
    const settingsDirty = (editing && providerEditDraft && (providerEditDraft.name !== editing.name || providerSettingsConfigChanged(providerEditInitialData?.config, providerEditDraft))) || notesDirty;
    const createDraft = providerCreateDrafts[providerDraftKey];
    const createDirty = providerWorkspaceOpen && method === 'direct' && createDraft && JSON.stringify(createDraft) !== JSON.stringify(createControlledDraft);
    if (authorizationOpen) {
      if (!await confirm(t('providers.confirmLeaveAuthorization'))) return false;
    } else if ((settingsDirty || createDirty || rotating) && !await confirm(connectionCopy.discard)) return false;
    return ownsWorkspace();
  }
  useNavigationGuard(requestLeaveProviderWorkspace);
  async function leaveProviderSettings(action: () => void) {
    if (!await requestLeaveProviderWorkspace()) return;
    setProviderEditDraft(undefined);
    action();
  }
  function reauthorizationAction(account: UpstreamAccount, primary = false, blocked = false) {
    const adapter = providers.find(provider => provider.id === account.driver);
    if (!canReauthorizeAccount(account, adapter)) return null;
    const open = () => openReauthorization(account);
    return <Button data-reauthorization-trigger={account.id} appearance={primary ? 'primary' : 'secondary'} type="button"
      disabled={blocked || !canManage(account) || Boolean(busy) || proxyEditorOpen}
      onClick={() => editing ? void leaveProviderSettings(open) : open()}>
      {isKimiDeviceProvider(adapter) ? connectionCopy.signInAgain : t('providers.reauthorize')}
    </Button>;
  }
  const providerFormContext = editing ? {
    providerEdit: true,
    providerIdentityTitle: connectionCopy.identity,
    providerIdentity: <ProviderAccountIdentity account={editing} editing />,
    providerConnectionTitle: connectionCopy.network,
    providerConnection: <>
      <UpstreamConnection key={`${token}\0${writeTenant}\0${editing.id}\0${editing.credential_generation}`} embedded account={editing} pollingProxy={editProvider?.oauth_adapter?.flow_kind === "polling_pkce"} token={token} tenant={writeTenant} disabled={!canManage(editing) || Boolean(busy)} onChanged={onChanged} onEditingChange={updateProxyEditing} onSaved={updated => { if (ownsWorkspace()) setWorkspaceState(current => current?.kind === 'settings' && current.account.id === updated.id ? { ...current, account: { ...updated, name: current.account.name, config: current.account.config } } : current); }} />
      {proxyEditorOpen && <p role="status">{t('connection.finishProxyFirst')}</p>}
    </>,
    providerAuthentication: <FormSection title={connectionCopy.authentication}>
      <ProviderAccountStatus account={editing} credential />
      <span>{editProvider?.display_name ?? t('providerDirectory.other')} · {editing.auth_kind === 'oauth' ? t('providers.oauth') : enumLabel(t, 'auth', editing.connection_method)}</span>
      <div className="row-actions">
        {reauthorizationAction(editing)}
        {editing.can_rotate && <Button data-rotation-trigger={editing.id} appearance="secondary" type="button" disabled={Boolean(busy) || proxyEditorOpen} onClick={() => void leaveProviderSettings(() => openRotation(editing))}>{t(isPendingApiKey(editing) ? 'providers.fillApiKey' : 'providers.rotateCredential')}</Button>}
      </div>
    </FormSection>,
    providerRouting: <FormSection title={connectionCopy.routing}>
      <p>{t('providers.routes', { count: formatNumber(editing.route_count, locale) })}</p>
      <p>{connectionCopy.routingHint}</p>
      <Button appearance="secondary" type="button" disabled={Boolean(busy) || proxyEditorOpen} onClick={() => void leaveProviderSettings(() => { window.location.assign(appHref('operator', 'routes')); })}>{connectionCopy.openRoutes}</Button>
    </FormSection>,
  } : undefined;
  async function saveProviderSettings(formData?: Record<string, unknown>) {
    if (!editing || !formData || !canManage(editing) || proxyEditorOpen || busy || !ownsWorkspace()) return;
    setBusy(`edit-${editing.id}`);
    setError('');
    try {
      const body = providerSettingsUpdate(formData, providerEditInitialData?.config, writeTenant, editing.updated_at);
      const response = await api<unknown>(`/internal/v1/upstreams/${editing.id}`, token, { method: 'PUT', body: JSON.stringify(body) });
      if (!ownsWorkspace()) return;
      const updated = Object.hasOwn(body, 'config') ? response as UpstreamAccount : mergeProviderRenameReceipt(editing, response, writeTenant, body.name);
      if (!updated) throw new Error(connectionCopy.renameResponseUncertain);
      setMessage(t('providers.updated', { name: updated.name }));
      setProviderEditDraft(undefined);
      setBusy('');
      returnToAccount(updated, 'inline-edit');
      const returnedGeneration = workspaceGeneration.current;
      try { await onChanged(true); }
      catch (reason) { if (!(reason instanceof AccountListRefreshError) && providerMounted.current && providerScope.current === renderScope && workspaceGeneration.current === returnedGeneration) setError(messageOf(reason, t('common.requestFailed'))); }
    } catch (reason) { if (ownsWorkspace()) setError(messageOf(reason, t('common.requestFailed'))); }
    finally { if (ownsWorkspace()) setBusy(''); }
  }
  const providerEditors = <>
      {editing && editSchema && <div className="inline-editor"><Form key={`${editing.id}-${locale}`} schema={editSchema} liveValidate formContext={providerFormContext} uiSchema={{ config: { probe_model: { 'ui:widget': 'hidden' }, oauth: { 'ui:disabled': true }, ...(editing.driver === 'openai-codex' && editing.auth_kind === 'oauth' ? { base_url: { 'ui:widget': 'hidden' } } : {}) } }} formData={providerEditDraft ?? providerEditInitialData} onChange={({ formData }) => setProviderEditDraft(formData)} validator={providerEditValidator} widgets={providerFormWidgets} templates={upstreamFormTemplates} onSubmit={({ formData }) => void saveProviderSettings(formData)}><Button appearance="primary" type="submit" disabled={!canManage(editing) || Boolean(busy) || proxyEditorOpen}>{t('common.save')}</Button></Form></div>}
      {editing && <HealthProbeSettings key={`probe-${editing.id}`} token={token} tenant={writeTenant} accountId={editing.id} disabled={!canManage(editing)} />}
      {editing && <ProviderModelCatalog key={`catalog-edit-${editing.id}-${editing.credential_generation}`} accountId={editing.id} tenant={editing.tenant_external_id ?? writeTenant} token={token} disabled={!editProvider || editing.status !== 'active' || Boolean(busy) || proxyEditorOpen} onRouteAction={(action) => openCatalogRouteAction(editing, action)} routeActionDisabled={!editProvider || editing.status !== 'active' || Boolean(busy) || proxyEditorOpen} routeCacheRevision={routeCacheRevisions[editing.id] ?? 0} />}
      {editing && <UpstreamNotes key={editing.id} account={editing} token={token} tenant={writeTenant} disabled={!canManage(editing) || Boolean(busy) || proxyEditorOpen} onDirtyChange={setNotesDirty} onSaved={(notes, updatedAt) => {
        if (!ownsWorkspace()) return;
        setWorkspaceState(current => current?.kind === 'settings' && current.account.id === editing.id ? { ...current, account: { ...current.account, notes, updated_at: updatedAt } } : current);
        const returnedGeneration = workspaceGeneration.current;
        void onChanged(false).catch(reason => { if (!(reason instanceof AccountListRefreshError) && providerMounted.current && providerScope.current === renderScope && workspaceGeneration.current === returnedGeneration) setError(messageOf(reason, t('common.requestFailed'))); });
      }} />}
  </>;
  function renderAccountDetails(value: UpstreamAccount) {
    const providerAvailable = providers.some(provider => provider.id === value.driver);
    const pendingApiKey = isPendingApiKey(value);
    const needsReauthorization = providerAccountStatus(value, accountStatusNow).needsReauthorization;
    const manageable = canManage(value);
    const currentHealth = providerAvailable ? health[value.id] : undefined;
    const generation = value.credential_generation;
    const cachedQuota = quotaReads.entries[value.id];
    return <section id={`provider-details-${value.id}`} className="provider-detail-workspace" aria-label={t('providerDirectory.details', { name: value.name })}>
            <nav aria-label={t('providerDirectory.close')}><Button appearance="secondary" type="button" disabled={proxyEditorOpen} onClick={() => returnToAccountList(value)}><span aria-hidden="true">← </span>{t('providerDirectory.close')}</Button></nav>
            <header className="journey-heading provider-detail-navigation"><h2 ref={detailHeading} tabIndex={-1}>{value.name}</h2></header>
            {accountErrors[value.id] && <Notice>{accountErrors[value.id]}</Notice>}
            {error && <Notice>{error}</Notice>}
            {message && <div className="notice success" role="status">{message}</div>}
            <div className="provider-detail-heading"><DetailTooltip content={`${providers.find(provider => provider.id === value.driver)?.display_name ?? t('providerDirectory.other')} · ${t('providerDirectory.account')}`}><span tabIndex={0}>{t('providerDirectory.account')}</span></DetailTooltip>{providerAvailable && !pendingApiKey && <Button appearance="secondary" type="button" data-inline-edit-trigger={value.id} disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => { setProviderEditDraft(undefined); setMessage(''); navigateWorkspace({ kind: 'settings', account: value }); }}>{t('providers.edit')}</Button>}</div>
            {!pendingApiKey && <ProviderModelCatalog key={`catalog-${value.id}-${generation}`} accountId={value.id} tenant={value.tenant_external_id ?? tenant} token={token} disabled={!manageable || !providerAvailable || value.status !== 'active' || Boolean(busy) || proxyEditorOpen} onRouteAction={(action) => openCatalogRouteAction(value, action)} routeActionDisabled={!manageable || !providerAvailable || value.status !== 'active' || Boolean(busy) || proxyEditorOpen} routeCacheRevision={routeCacheRevisions[value.id] ?? 0} />}
            <div className="account-main">
            <ProviderAccountStatus account={value} />
            {needsReauthorization && reauthorizationAction(value, true)}
            <ProviderAccountIdentity account={value} />
            <UpstreamConnection key={`connection\0${token}\0${writeTenant}\0${value.id}`} readOnOpen blockOwnerOnRead={false} account={value} pollingProxy={providers.find(provider => provider.id === value.driver)?.oauth_adapter?.flow_kind === "polling_pkce"} token={token} tenant={writeTenant} disabled={!manageable || Boolean(busy)} onChanged={onChanged} onEditingChange={updateProxyEditing} />
            <Disclosure title={t('providers.recentAvailability')}><UpstreamAvailability account={value} snapshot={availabilitySnapshot} window={availabilityWindow} loading={availabilityLoading} manualHealth={currentHealth} onOpenRequest={onOpenRequest} /></Disclosure>
            {quotaCapability(value) && <UpstreamQuota key={`${token}\0${tenant}\0${value.id}\0${generation}`} provider={value.driver} accountId={value.id} accountName={value.name} resetSettings={snapshot => renderResetSettings?.(value, snapshot)} credentialGeneration={generation} tenant={value.tenant_external_id ?? tenant} token={token} readState={cachedQuota && cachedQuota.generation === generation ? cachedQuota : undefined} onRefresh={() => void quotaReads.read(value)} refreshDisabled={Boolean(cachedQuota && cachedQuota.generation === generation && cachedQuota.busy)} canRecover={manageable} />}
          </div>
          <div className="account-meta">
            <Disclosure title={t('request.technicalDetails')}><dl><div><dt>{t('traffic.upstreamId')}</dt><dd><code>{value.id}</code><CopyButton fluent value={value.id} label={t('providers.copyAccountId')} /></dd></div><div><dt>{t('providers.provider')}</dt><dd><code>{value.driver}</code></dd></div><div><dt>{t('providers.generation')}</dt><dd>{formatNumber(value.credential_generation, locale)}</dd></div></dl></Disclosure>
            <section aria-label={t('connection.manageAccount')}><h3>{t('connection.manageAccount')}</h3><div className="row-actions">
              {providerAvailable && <>
                <Button appearance="secondary" type="button" disabled={!manageable || pendingApiKey || Boolean(busy) || proxyEditorOpen} onClick={() => void checkHealth(value)}>{t('providers.runManualHealthCheck')}</Button>
                {value.auth_kind === 'oauth' && <Button appearance="secondary" type="button" disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => void checkAuthorization(value)}>{connectionCopy.checkAuthorization}</Button>}
                {oauthAction(value) && <Button appearance="secondary" type="button" disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => void refreshOAuth(value)}>{oauthAction(value) === 'resume_local' ? connectionCopy.resumeAuthorization : t('providers.refreshAuthorization')}</Button>}
                {!needsReauthorization && reauthorizationAction(value)}
                {value.can_rotate && <Button data-rotation-trigger={value.id} appearance="secondary" type="button" disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => openRotation(value)}>{t(pendingApiKey ? 'providers.fillApiKey' : 'providers.rotateCredential')}</Button>}
              </>}
            </div></section>
            <Disclosure title={t('connection.dangerZone')}><p>{t('connection.dangerHint')}</p><div className="row-actions">
              {value.auth_kind === 'oauth' && <Button appearance="secondary" type="button" className="danger" disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => void disconnectOAuth(value)}>{t('providers.disconnect')}</Button>}
              {(value.status === 'active' || providerAvailable) && <Button appearance="secondary" type="button" className="danger" disabled={!manageable || pendingApiKey || Boolean(busy) || proxyEditorOpen} onClick={() => void setStatus(value, value.status === 'active' ? 'disabled' : 'active')}>{value.status === 'active' ? t('providers.disable') : t('providers.enable')}</Button>}
              <Button appearance="secondary" type="button" className="danger" disabled={!manageable || Boolean(busy) || proxyEditorOpen} onClick={() => void remove(value)}>{t(accountActions[value.id] === 'deleting' ? 'providers.deleting' : 'common.remove')}</Button>
            </div></Disclosure>
          </div>
    </section>;
  }
  const providerWorkspaceActive = providerWorkspaceOpen || Boolean(editing || rotating || reauthorizing);
  return <TransportProxyGroups key={`${token}\0${writeTenant}`} token={token} tenant={writeTenant} accounts={values} onChanged={onChanged} onNavigate={onOpenProxyGroups}>{confirmationDialog}<WriteScopeNotice tenant={writeTenant} /><section ref={providerList} className="provider-layout">
    <article className="panel provider-list" hidden={Boolean(workspace)}><div className="panel-title"><div><h2>{t('providers.title')}</h2><p className="muted">{t('providers.description')}</p></div><ResourceListStatusFilterControl filter={statusFilter} inactiveLabel={t('resourceList.inactive')} /></div>
      <LoadingProgress active={Boolean(availabilityLoading)} label={t('common.loading')} level="page" />
      {quotaAccounts.length > 0 && <div className="row-actions quota-read-toolbar"><Button appearance="secondary" type="button" disabled={!token || !quotaAccounts.some(account => account.status === 'active' && Boolean(account.tenant_external_id ?? tenant)) || Boolean(quotaReads.progress?.busy)} onClick={() => void quotaReads.readAll()}>{t('quota.refreshAll')}</Button>{quotaReads.progress && <span role="status">{t(quotaReads.progress.busy ? 'quota.batchProgress' : 'quota.batchComplete', { done: formatNumber(quotaReads.progress.done, locale), total: formatNumber(quotaReads.progress.total, locale) })}</span>}</div>}
      {error && !workspace && <Notice>{error}</Notice>}
      {providerListRetry && <Notice action={<Button appearance="secondary" type="button" disabled={Boolean(busy)} onClick={() => void reloadCreatedProviderList()}>{t('providers.reloadAccountList')}</Button>}>{t('providers.savedListUnavailable')}</Notice>}
      {providerGroups.error && <Notice>{providerGroups.error}</Notice>}{availabilityError && <Notice>{availabilityError}</Notice>}{message && !workspace && <div ref={providerSuccess} tabIndex={-1} className="notice success" role="status">{message}</div>}
      <div className="account-list provider-directory">{statusFilter.values.length === 0 && <ResourceListStatusEmpty totalCount={statusFilter.totalCount} normalLabel={t('status.active')} empty={t('providers.empty')} />}{statusFilter.values.map((value) => {
        const providerAvailable = providers.some((provider) => provider.id === value.driver);
        const manageable = canManage(value);
        const accountBusy = Boolean(accountActions[value.id]) || Boolean(busy) || proxyEditorOpen || providerWorkspaceActive;
        const capabilities = quotaCapability(value);
        const memberships = providerGroups.groups.filter((group) => group.member_ids.includes(value.id));
        const detailOpen = detailAccount?.id === value.id;
        const accountStatus = providerAccountStatus(value, accountStatusNow);
        const providerName = providers.find(provider => provider.id === value.driver)?.display_name ?? t('providerDirectory.other');
        const facts = availabilityWindow && availabilityWindow.tenant_external_id === (value.tenant_external_id ?? tenant) ? availabilityWindow.accounts.find(account => account.upstream_account_id === value.id) : undefined;
        const terminal = facts ? facts.metrics.successful_requests + facts.metrics.failed_requests : 0;
        const cachedQuota = quotaReads.entries[value.id];
        const generation = value.credential_generation;
        const quota = cachedQuota && cachedQuota.generation === generation ? cachedQuota.snapshot : undefined;
        const quotaRefreshFailed = Boolean(cachedQuota && cachedQuota.generation === generation && cachedQuota.refreshFailed);
        return <div className="account provider-account" data-upstream-id={value.id} key={value.id}>
          {!workspace && accountErrors[value.id] && <Notice>{accountErrors[value.id]}</Notice>}
          <div className="provider-directory-row">
            <div className="provider-directory-identity">
            <DetailTooltip content={`${providerName} · ${t('providerDirectory.account')}`}><b tabIndex={0}>{value.name}</b></DetailTooltip>
            <span>{providerName} · {value.auth_kind === 'oauth' ? t('providers.oauth') : enumLabel(t, 'auth', value.connection_method)}</span>
            {memberships.length > 0 && <div className="table-chip-list provider-group-summary" aria-label={t('groups.provider.title')}>{memberships.map((group) => <span key={group.id}>{group.name}</span>)}</div>}
            {!providerAvailable && <span className="pill">{t('providers.retired')}</span>}
            </div>
            <div className="provider-directory-summary"><ProviderAccountStatus account={value} /><span>{t('providers.routes', { count: formatNumber(value.route_count, locale) })}</span></div>
            <div className="provider-directory-summary" aria-busy={Boolean(availabilityLoading && !facts)}><small>{t('providers.recentAvailability')}</small>{availabilityLoading && !facts ? <LoadingState label={t('common.loading')} variant="inline" /> : <span>{!facts ? t('providerDirectory.unavailable') : terminal > 0 ? t('providerDirectory.successful', { percent: formatPercent(facts.metrics.successful_requests / terminal, locale) }) : t('providerDirectory.noRequests')}</span>}</div>
            {capabilities && <div className="provider-directory-summary" aria-busy={Boolean(cachedQuota && cachedQuota.generation === generation && cachedQuota.busy)}><small>{t('quota.title')}</small><span role="status">{cachedQuota && cachedQuota.generation === generation && cachedQuota.busy ? t('quota.refreshing') : cachedQuota && cachedQuota.generation === generation && cachedQuota.queued ? t('quota.queued') : <QuotaSummary snapshot={quota} refreshFailed={quotaRefreshFailed} showWindowReset showResetCreditExpiryInTooltip={capabilities.reset_credit_expiry} />}</span></div>}
            <div className="provider-directory-actions">
              {capabilities && <Button appearance="secondary" type="button" disabled={!token || !(value.tenant_external_id ?? tenant) || value.status !== 'active' || Boolean(cachedQuota && cachedQuota.generation === generation && cachedQuota.busy)} onClick={() => void quotaReads.read(value)}>{t('quota.refreshAccount')}</Button>}
              <Button data-manage-account-trigger={value.id} appearance="secondary" type="button" aria-expanded={detailOpen} aria-controls={`provider-details-${value.id}`} disabled={accountBusy} onClick={() => detailOpen ? returnToAccountList(value) : openAccount(value)}>{t(accountActions[value.id] === 'deleting' ? 'providers.deleting' : 'providerDirectory.open')}</Button>
              {accountStatus.needsReauthorization && reauthorizationAction(value, true, providerWorkspaceActive)}
            </div>
            <div className="provider-sync-slot"><ManagedModelSync accountId={value.id} tenant={value.tenant_external_id ?? tenant} token={token} disabled={!manageable || !providerAvailable || value.status !== 'active' || accountBusy} reviewModelsDisabled={accountBusy} reviewPricingDisabled={accountBusy} onReviewModels={() => openAccount(value)} onReviewPricing={onOpenPricing ? () => onOpenPricing(value.tenant_external_id ?? tenant) : undefined} onReconciled={() => {
              setRouteCacheRevisions((current) => ({ ...current, [value.id]: (current[value.id] ?? 0) + 1 }));
              void onChanged().catch(reason => { if (!(reason instanceof AccountListRefreshError) && ownsWorkspace()) setError(messageOf(reason, t('common.requestFailed'))); });
            }} /></div>
          </div>

        </div>;
      })}</div>
    </article>
    {detailAccount && renderAccountDetails(detailAccount)}
    {rotating && rotateProvider ? <UpstreamCredentialRotation key={`${token}\0${tenant}\0${writeTenant}\0${rotating.id}`} account={rotating} provider={rotateProvider} token={token} allowed={canManage(rotating)} onBack={() => returnFromRotation()} onSaved={updated => {
      if (!ownsWorkspace()) return;
      returnFromRotation(updated); setProviderEditDraft(undefined); setMessage(isPendingApiKey(rotating) ? upstreamRotationCopy(locale).firstSaved : upstreamRotationCopy(locale).saved);
      const returnedGeneration = workspaceGeneration.current;
      void onChanged(true).catch(reason => { if (!(reason instanceof AccountListRefreshError) && providerMounted.current && providerScope.current === renderScope && workspaceGeneration.current === returnedGeneration) setMessage(upstreamRotationCopy(locale).reloadFailed); });
    }} /> : <CreateJourney className={editing ? 'provider-edit-workspace' : reauthorizing ? 'provider-reauthorization-workspace' : ''}
      title={editing ? t('providers.editFor', { name: editing.name }) : reauthorizing ? t('providers.reauthorizeFor', { name: reauthorizing.name }) : t('providers.add')}
      description={editing ? connectionCopy.editHint : reauthorizing ? authorizationJourneyCopy(locale, reauthorizing.driver).purpose : addHint}
      closePlacement="start" closeLabel={editing || reauthorizing ? undefined : t('providerDirectory.close')}
      open={providerWorkspaceActive} busy={Boolean(busy) || proxyEditorOpen} showTrigger={!detailAccount} onOpenChange={(open) => { if (proxyEditorOpen) return; if (!open && reauthorizing) { returnFromReauthorization(); return; } if (!open && editing) { void leaveProviderSettings(() => { returnToAccount(editing, 'inline-edit'); }); return; } if (open) { returnFocus.current = undefined; navigateWorkspace({ kind: 'create' }); } else returnToAccountList(); }}>
      {editing && message && <div className="notice success" role="status">{message}</div>}
      {error && providerWorkspaceActive && <Notice>{error}</Notice>}
      {editing || rotating ? providerEditors : reauthorizing ? <>
      <AuthorizationConnection key={`${token}\0${writeTenant}\0reauthorize-${reauthorizing.id}`} token={token} tenant={writeTenant} providers={providers} existing={reauthorizing} onEditName={() => { if (!ownsWorkspace() || !canManage(reauthorizing) || busy || proxyEditorOpen) return; setProviderEditDraft(undefined); setError(''); setMessage(''); navigateWorkspace({ kind: 'settings', account: reauthorizing }); }} onConnectionChanged={onChanged} onAccountSaved={updated => { if (ownsWorkspace()) setWorkspaceState(current => current?.kind === 'reauthorization' && current.account.id === updated.id ? { ...current, account: updated } : current); }} onEditingChange={updateProxyEditing} onChanged={async updated => { if (!ownsWorkspace()) return; await reloadAccounts(Boolean(updated), true); if (!ownsWorkspace()) return; returnFromReauthorization(updated); setProviderEditDraft(undefined); setMessage(authorizationJourneyCopy(locale).saved); }} />
      <Button appearance="secondary" type="button" disabled={Boolean(busy) || proxyEditorOpen} onClick={() => returnFromReauthorization()}>{authorizationJourneyCopy(locale).back}</Button>
    </> : <>
      {canChooseMethod && <div className="segmented" role="group" aria-label={t('providers.method')}>
        <Button appearance="secondary" type="button" disabled={Boolean(busy) || providerAuthorizationLocked} aria-pressed={method === 'direct'} className={method === 'direct' ? 'active' : ''} onClick={() => setMethod('direct')}>{t('providers.direct')}</Button>
        <Button appearance="secondary" type="button" disabled={Boolean(busy) || providerAuthorizationLocked} aria-pressed={method === 'authorization'} className={method === 'authorization' ? 'active' : ''} onClick={() => setMethod('authorization')}>{t('providers.oauth')}</Button>
      </div>}
      {method === 'direct' ? <DirectProviderSetup key={`${providerDraftKey}-${providerCreateGeneration}`}
        Form={Form} providers={directProviders} provider={provider} schema={schema}
        busy={Boolean(busy)} saving={busy === 'create-provider'} canSave={Boolean(writeTenant && token)}
        draft={providerCreateDrafts[providerDraftKey] ?? createControlledDraft} onProvider={setDriver}
        onDraft={data => {
          if (providerCreateScope.current.key === providerCreateScopeKey && !providerCreateLock.current)
            setProviderCreateDrafts(drafts => ({ ...drafts, [providerDraftKey]: data }));
        }} onSave={createProvider} />
      : <AuthorizationConnection key={`${providerScopeKey}-${providerCreateGeneration}`} token={token} tenant={writeTenant} providers={providers} active={providerWorkspaceActive} onLock={setProviderAuthorizationLocked} onChanged={async account => {
        const attempt = providerScope.current;
        if (!ownsWorkspace() || attempt.key !== providerScopeKey) return;
        await reloadAccounts(Boolean(account), true);
        if (!ownsWorkspace() || providerScope.current !== attempt || !account) return;
        setProviderCreateGeneration(generation => generation + 1);
        openAccount(account);
        setMessage(t('providers.created', { name: account.name }));
      }} />}</>}
    </CreateJourney>}
  </section></TransportProxyGroups>;
}

type NativeAuthorizationSession = { login_url?: string; verification_url?: string; user_code?: string; session_token?: string; session_id?: string; resumed?: boolean; expires_at?: number; poll_after_seconds?: number };

function AuthorizationConnection({ token, tenant, providers, existing, active = true, onChanged, onConnectionChanged = onChanged, onAccountSaved, onEditingChange, onLock, onEditName }: { token: string; tenant: string; providers: ProviderType[]; existing?: UpstreamAccount; active?: boolean; onChanged: (account?: UpstreamAccount) => Promise<void>; onConnectionChanged?: () => Promise<void>; onAccountSaved?: (account: UpstreamAccount) => void; onEditingChange?: (editing: boolean) => void; onLock?: (locked: boolean) => void; onEditName?: () => void }) {
  const { locale, t } = useI18n();
  const [connectionEditing, setConnectionEditing] = useState(false);
  useEffect(() => { onEditingChange?.(connectionEditing); }, [connectionEditing, onEditingChange]);
  const oauthProviders = providers.filter((provider) => provider.oauth_adapter);
  const existingOAuthProvider = oauthProviders.find((provider) => provider.id === existing?.driver);
  const initialProvider = existing ? existingOAuthProvider : (readDeviceLoginRecovery(tenant) ? oauthProviders.find(provider => provider.oauth_adapter?.flow_kind === 'openai_device') : undefined) ?? oauthProviders[0];
  const [providerChoice, setProviderChoice] = useState(initialProvider?.id ?? '');
  const [nativeLocked, setNativeLocked] = useState(false);
  useEffect(() => { setNativeLocked(false); }, [token, tenant]);
  const selectedProvider = oauthProviders.find((provider) => provider.id === providerChoice);
  const journeyCopy = authorizationJourneyCopy(locale, selectedProvider?.id);
  const [name, setName] = useState(existing?.name ?? initialProvider?.display_name ?? '');
  const [session, setSession] = useState<NativeAuthorizationSession>();
  const [proxyUrl, setProxyUrl] = useState('');
  const [useProxy, setUseProxy] = useState(false);
  const proxyMode = oauthCreationProxyMode(selectedProvider);
  const needsProxy = !existing && useProxy;
  const proxyValid = !needsProxy || isPrivateProxyUrl(proxyUrl.trim());
  const [authorizing, setAuthorizing] = useState(false);
  const [polling, setPolling] = useState(false);
  const [pollStopped, setPollStopped] = useState(false);
  const pollLock = useRef(false);
  const pollRequest = useRef<AbortController | undefined>(undefined);
  const [nextPollAt, setNextPollAt] = useState(0);
  const [now, setNow] = useState(Date.now);
  const [listRetry, setListRetry] = useState(false);
  const [listLoading, setListLoading] = useState(false);
  const savedAccount = useRef<UpstreamAccount | undefined>(undefined);
  useEffect(() => { onLock?.(authorizing || polling || listLoading || Boolean(session) || nativeLocked || listRetry || Boolean(savedAccount.current)); }, [authorizing, polling, listLoading, session, nativeLocked, listRetry, onLock]);
  const scopeVersion = useRef(0);
  useEffect(() => () => { scopeVersion.current += 1; pollRequest.current?.abort(); }, [token, tenant]);
  const isKimi = isKimiDeviceProvider(selectedProvider);
  const expired = Boolean(!session?.resumed && (!session?.session_id || pollStopped) && session?.expires_at && now >= session.expires_at);
  useEffect(() => {
    if (!session) return;
    setNow(Date.now());
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, [session]);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const reset = () => { savedAccount.current = undefined; scopeVersion.current += 1; pollRequest.current?.abort(); pollLock.current = false; setSession(undefined); setProxyUrl(''); setUseProxy(false); setMessage(''); setError(''); setNextPollAt(0); setListRetry(false); setListLoading(false); setAuthorizing(false); setPolling(false); setPollStopped(false); };
  useEffect(() => {
    reset();
    const recovery = readDeviceLoginRecovery(tenant);
    if (selectedProvider?.oauth_adapter?.flow_kind === 'openai_device' && recovery && recovery.account_id === existing?.id) {
      setSession({ session_id: recovery.session_id, expires_at: recovery.expires_at, resumed: true });
      setNextPollAt(Date.now());
    }
  }, [token, tenant]);
  const start = async (providerConfig?: unknown) => {
    if (savedAccount.current || !tenant || !selectedProvider || !name.trim() || connectionEditing || authorizing || polling || listLoading || listRetry || session || !proxyValid) return;
    setAuthorizing(true);
    const attempt = scopeVersion.current;
    const begin = async (request: Promise<NativeAuthorizationSession>) => {
      const result = await request;
      if (scopeVersion.current === attempt) {
        setNow(Date.now());
        setNextPollAt(Date.now() + Math.max(1, result.poll_after_seconds ?? 5) * 1000);
        setSession(result);
        if (selectedProvider.oauth_adapter?.flow_kind === 'openai_device' && result.session_id && result.expires_at) {
          saveDeviceLoginRecovery({ session_id: result.session_id, tenant, account_id: existing?.id, expires_at: result.expires_at });
        }
      }
    };
    try {
      const target = existing ? { upstream_account_id: existing.id } : {};
      const proxy = needsProxy ? { proxy_url: proxyUrl.trim() } : {};
      const flow = selectedProvider.oauth_adapter?.flow_kind;
      if (flow === 'openai_device') {
        await begin(api<NativeAuthorizationSession>('/internal/v1/oauth/codex/start', token, { method: 'POST', body: JSON.stringify({ tenant_external_id: tenant, account_name: name, ...proxy, ...target }) }));
      } else if (flow === 'github_device_copilot') {
        await begin(api<NativeAuthorizationSession>('/internal/v1/oauth/copilot/start', token, { method: 'POST', body: JSON.stringify({ tenant_external_id: tenant, account_name: name, ...proxy, ...target }) }));
      } else if (isKimi) {
        await begin(api<NativeAuthorizationSession>('/internal/v1/oauth/kimi/start', token, { method: 'POST', body: JSON.stringify({ tenant_external_id: tenant, account_name: name, ...proxy, ...target }) }));
      } else {
        await begin(api<NativeAuthorizationSession>('/internal/v1/oauth/provider-adapter/start', token, { method: 'POST', body: JSON.stringify({ tenant_external_id: tenant, account_name: name, provider_driver: selectedProvider.id, provider_config: existing?.config ?? providerConfig, ...proxy, ...target }) }));
      }
      if (scopeVersion.current !== attempt) return;
      setProxyUrl(''); setMessage(''); setError('');
    } catch (reason) { if (scopeVersion.current === attempt) setError(reason instanceof TypeError || reason instanceof ApiError && [502, 503, 504].includes(reason.status) ? journeyCopy.startTransportFailed : messageOf(reason, t('common.requestFailed'))); }
    finally { if (scopeVersion.current === attempt) setAuthorizing(false); }
  };
  const reloadList = async () => {
    if (listLoading) return;
    setListLoading(true);
    const attempt = scopeVersion.current;
    try { await onChanged(savedAccount.current); if (scopeVersion.current === attempt) { setListRetry(false); setError(''); } }
    catch { if (scopeVersion.current === attempt) { setListRetry(true); setError(t('providers.savedListUnavailable')); } }
    finally { if (scopeVersion.current === attempt) setListLoading(false); }
  };
  const poll = async () => {
    if (!session || pollLock.current || polling || pollStopped || expired || Date.now() < nextPollAt || (!session.session_id && !session.resumed && session.expires_at !== undefined && Date.now() >= session.expires_at)) return;
    if (!selectedProvider) return;
    const flow = selectedProvider.oauth_adapter?.flow_kind;
    const path = flow === 'openai_device' ? '/internal/v1/oauth/codex/poll'
      : flow === 'github_device_copilot' ? '/internal/v1/oauth/copilot/poll'
      : isKimi ? '/internal/v1/oauth/kimi/poll'
      : '/internal/v1/oauth/provider-adapter/poll';
    pollLock.current = true;
    const request = new AbortController(); pollRequest.current = request;
    setPolling(true); setError('');
    const attempt = scopeVersion.current;
    try {
      const result = await api<UpstreamAccount | { status: string; message?: string; retry_after_seconds?: number }>(path, token, { method: 'POST', body: JSON.stringify(session.session_id ? { session_id: session.session_id } : { session_token: session.session_token }), signal: AbortSignal.any([request.signal, AbortSignal.timeout(30_000)]) });
      if (scopeVersion.current !== attempt) return;
      if ('id' in result) { savedAccount.current = result; clearDeviceLoginRecovery(session.session_id); setMessage(t(existing ? 'providers.reauthorized' : 'providers.ready', { name: result.name })); setSession(undefined); await reloadList(); }
      else {
        setNextPollAt(Date.now() + Math.max(1, result.retry_after_seconds ?? session.poll_after_seconds ?? 5) * 1000); setNow(Date.now());
        setMessage(journeyCopy.automatic);
      }
    } catch (reason) { if (scopeVersion.current === attempt) {
      const stopped = reason instanceof ApiError && [400, 401, 403, 404, 409, 410, 422].includes(reason.status);
      setPollStopped(stopped); setError(stopped ? journeyCopy.stopped : reason instanceof TypeError || reason instanceof ApiError && [502, 503, 504].includes(reason.status) ? journeyCopy.transportRetrying : journeyCopy.retrying);
      if (stopped) {
        clearDeviceLoginRecovery(session.session_id);
        if (session.expires_at && Date.now() >= session.expires_at) { setSession({ ...session, resumed: false }); setError(t('providers.deviceLoginExpired')); }
      }
      setNextPollAt(Date.now() + 15_000);
    } }
    finally { if (scopeVersion.current === attempt) { pollLock.current = false; setPolling(false); } }
  };
  const pollAction = useRef(poll);
  pollAction.current = poll;
  useEffect(() => {
    if (!session || polling || pollStopped || expired) return;
    const timer = window.setTimeout(() => void pollAction.current(), Math.max(0, nextPollAt - Date.now()));
    return () => window.clearTimeout(timer);
  }, [session, polling, pollStopped, expired, nextPollAt, selectedProvider?.oauth_adapter?.flow_kind]);
  return <div className="authorization-form"><p className="muted">{existing ? t('providers.oauthSecurity') : journeyCopy.setup}</p>
    {journeyCopy.identityHelp && !isKimi && existing && <p>{journeyCopy.identityHelp}</p>}
    {error && <Notice>{error}</Notice>}
    {existing && <>
      <p>{selectedProvider?.display_name ?? existing.driver} · {t('providers.oauth')}</p>
      <ProviderAccountIdentity account={existing} editing />
      <p>{journeyCopy.network}</p>
      <UpstreamConnection key={`${existing.id}-${existing.credential_generation}`} account={existing} pollingProxy={selectedProvider?.oauth_adapter?.flow_kind === "polling_pkce"} token={token} tenant={tenant} readOnOpen
        disabled={authorizing || Boolean(session) || nativeLocked || listLoading} onChanged={onConnectionChanged} onSaved={onAccountSaved} onEditingChange={setConnectionEditing} />
      {connectionEditing && <p role="status">{journeyCopy.proxyEditing}</p>}
    </>}
    {oauthProviders.length === 0 ? <div className="empty">{t('providers.noAdapter')}</div> : <>
    {!existing && <ProviderPicker providers={oauthProviders} value={providerChoice}
      disabled={authorizing || polling || listLoading || Boolean(session) || nativeLocked || listRetry || Boolean(savedAccount.current)}
      onChange={next => { setProviderChoice(next); setName(oauthProviders.find(value => value.id === next)?.display_name ?? ''); reset(); }} />}
    {selectedProvider?.oauth_adapter?.flow_kind === 'authorization_code_pkce' ? <AuthorizationCodeConnection key={`${token}\0${tenant}\0${selectedProvider.id}`} token={token} tenant={tenant} provider={selectedProvider} existing={existing} connectionEditing={connectionEditing} onChanged={onChanged} onLock={setNativeLocked} onEditName={onEditName} /> : <>
    {existing ? <FormSection title={providerConnectionCopy(locale).displayName}><p>{existing.name}</p>{onEditName && <Button appearance="secondary" type="button" disabled={connectionEditing || authorizing || polling || listLoading || Boolean(session) || nativeLocked || listRetry || Boolean(savedAccount.current)} onClick={() => { if (!active || connectionEditing || authorizing || polling || pollLock.current || listLoading || session || nativeLocked || listRetry || savedAccount.current) return; onEditName(); }}>{providerConnectionCopy(locale).editDisplayName}</Button>}</FormSection> : <FormSection title={t('connection.identitySection')}><label>{t('providers.connectionName')} · {t('connection.required')}<Input required maxLength={200} disabled={authorizing || polling || listLoading || Boolean(session)} value={name} onChange={(event) => setName(event.target.value)} /></label></FormSection>}
    {proxyMode !== 'none' && !existing && !session && <ProviderProxyOptions>
      <Checkbox checked={useProxy} disabled={authorizing} label={t('connection.useAccountProxy')} onChange={(_, data) => setUseProxy(data.checked === true)} />
      {needsProxy && <ProxyInput required value={proxyUrl} onChange={setProxyUrl} disabled={authorizing} hint={t('connection.oauthProxyHint')} />}
      {!useProxy && <p className="field-hint">{t('connection.directEgress')}</p>}
    </ProviderProxyOptions>}
    {selectedProvider && selectedProvider.source !== 'builtin' && !session ? <Form key={selectedProvider.id} schema={providerConfigSchema(localizeSchema(connectionSchema(selectedProvider.config_schema as RJSFSchema, t('connection.endpointHint')), locale), locale)} formData={existing?.config} readonly={Boolean(existing)} formContext={{ providerConfigRoot: true }} validator={validator} templates={upstreamFormTemplates} widgets={fluentFormWidgets} onSubmit={({ formData }) => void start(formData)}><Button appearance="primary" type="submit" disabled={!tenant || authorizing || connectionEditing || listRetry || Boolean(savedAccount.current) || !proxyValid}>{t('common.startLogin')}</Button></Form> : <div className="button-row">
      <Button appearance="primary" type="button" onClick={() => void start()} disabled={!tenant || !name.trim() || connectionEditing || authorizing || polling || listLoading || Boolean(session) || listRetry || Boolean(savedAccount.current) || !proxyValid}>{authorizing ? t('common.loading') : isKimi && existing ? providerConnectionCopy(locale).signInAgain : t('common.startLogin')}</Button>
      {session && !expired && <>
        <OAuthLoginLinkActions url={session.verification_url ?? session.login_url} />
        {!pollStopped && <p role="status">{polling ? journeyCopy.checking : journeyCopy.automatic}</p>}
      </>}
      {(expired || pollStopped) && <Button appearance="secondary" type="button" disabled={polling} onClick={reset}>{t('providers.backToLoginSetup')}</Button>}
      {listRetry && <Button appearance="secondary" type="button" disabled={listLoading} onClick={() => void reloadList()}>{t('providers.reloadAccountList')}</Button>}
    </div>}
    {session?.user_code && !expired && <div className="device-authorization"><p>{selectedProvider?.oauth_adapter?.flow_kind === 'openai_device' ? t('providers.codexSecurity') : t('providers.deviceSecurity', { provider: selectedProvider?.display_name ?? '' })}</p><DeviceAuthorizationCode key={session.user_code} value={session.user_code} /></div>}
    {isKimi && session && selectedProvider && <p role="status">{expired
      ? t('providers.deviceLoginExpired')
      : t('providers.deviceLoginHint', { provider: selectedProvider.display_name }) + (session.expires_at ? ` ${t('providers.deviceLoginValidUntil', { time: new Date(session.expires_at).toLocaleTimeString(locale) })}` : '')}</p>}
    {message && !expired && <div className={session ? 'notice' : 'notice success'} role="status">{message}</div>}
    </>}
    </>}
  </div>;
}

type PricingAccess = { models: boolean; generations: boolean };

function Pricing({ token, tenant, writeTenant = tenant, schemas, schemasLoading = false, onRequestSchemas, pricingAccess }: {
  pricingAccess: PricingAccess;
  token: string;
  tenant: string;
  writeTenant?: string;
  schemas?: ConfigurationSchemas;
  schemasLoading?: boolean;
  onRequestSchemas?: () => void;
}) {
  const { locale, t } = useI18n();
  const [prices, setPrices] = useState<ModelPriceView[]>([]);
  const [generationPrices, setGenerationPrices] = useState<GenerationPriceView[]>([]);
  const [usage, setUsage] = useState<ModelPriceUsageSummary>({ models: [] });
  const [syncResult, setSyncResult] = useState<ModelPriceSyncResult>();
  const [syncing, setSyncing] = useState(false);
  const [error, setError] = useState('');
  const initialKind = pricingAccess.models ? 'token' : 'generation';
  const [kind, setKind] = useState<'token' | 'generation'>(initialKind);
  const [model, setModel] = useState('');
  const [currency, setCurrency] = useState('USD');
  const [displayCurrency, setDisplayCurrency] = useState('USD');
  const [loadedCurrency, setLoadedCurrency] = useState('');
  const [pricingLoading, setPricingLoading] = useState(false);
  const [priceCatalogFailed, setPriceCatalogFailed] = useState(false);
  const [usageFailed, setUsageFailed] = useState(false);
  const [usageLoading, setUsageLoading] = useState(false);
  const [editorOpen, setEditorOpen] = useState(false);
  const [savingPrice, setSavingPrice] = useState(false);
  const priceSaveLock = useRef(false);
  const [basePricingScope, setBasePricingScope] = useState('');
  const [message, setMessage] = useState('');
  const loadSequence = useRef(0);
  const priceRequest = useRef<AbortController | undefined>(undefined);
  const syncSequence = useRef(0);
  const scopeRef = useRef({ token, tenant, writeTenant, displayCurrency });
  scopeRef.current = { token, tenant, writeTenant, displayCurrency };
  const load = async (requestedCurrency = displayCurrency) => {
    const sequence = ++loadSequence.current;
    const loadToken = token; const loadTenant = tenant;
    const loadScope = `${loadToken}\0${loadTenant}`;
    if (!loadToken) return;
    priceRequest.current?.abort();
    const controller = new AbortController();
    priceRequest.current = controller;
    const current = () => !controller.signal.aborted && sequence === loadSequence.current
      && scopeRef.current.token === loadToken && scopeRef.current.tenant === loadTenant
      && scopeRef.current.displayCurrency === requestedCurrency;
    // Usage is invariant for a tenant/token scope. Start its independent read
    // with the first price page rather than holding it behind a long catalog
    // walk (or re-reading it for every currency switch).
    if (pricingAccess.models) setBasePricingScope(loadScope);
    setPricingLoading(true); setPriceCatalogFailed(false); setPrices([]); setGenerationPrices([]);
    // Publish each independent price table as soon as it arrives. Usage does
    // not vary by currency and must never gate price rendering.
    const results = await Promise.allSettled([
      pricingAccess.models ? loadModelPricePages(
        requestedCurrency,
        controller.signal,
        (path, pageSignal) => api<ModelPriceView[]>(path, loadToken, { signal: AbortSignal.any([pageSignal, AbortSignal.timeout(10_000)]) }),
        (value) => { if (current()) { setPrices(value); setLoadedCurrency(requestedCurrency); } },
      ) : undefined,
      pricingAccess.generations ? api<GenerationPriceView[]>(`/internal/v1/generation-prices?currency=${encodeURIComponent(requestedCurrency)}`, loadToken, { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]) })
        .then((value) => { if (current()) setGenerationPrices(value); }) : undefined,
    ]);
    if (!current()) return;
    setLoadedCurrency(requestedCurrency); setPricingLoading(false);
    setPriceCatalogFailed(results[0].status === 'rejected');
    const failures = results.filter((result) => result.status === 'rejected');
    setError(failures.length ? t('pricing.partialLoad', { count: formatNumber(failures.length, locale) }) : '');
  };
  useEffect(() => {
    loadSequence.current += 1;
    syncSequence.current += 1;
    setPrices([]); setGenerationPrices([]); setSyncResult(undefined); setLoadedCurrency('');
    setPricingLoading(false); setSyncing(false); setError(''); setMessage(''); setKind(initialKind); setModel('');
    setUsageLoading(false); setBasePricingScope('');
  }, [token, tenant, writeTenant]);
  useEffect(() => {
    void load(displayCurrency);
    return () => { priceRequest.current?.abort(); loadSequence.current += 1; };
  }, [token, tenant, writeTenant, displayCurrency]);
  useEffect(() => {
    const controller = new AbortController();
    const scope = `${token}\0${tenant}`;
    setUsage({ models: [] }); setUsageFailed(false); setUsageLoading(false);
    if (token && basePricingScope === scope) {
      setUsageLoading(true);
      void api<ModelPriceUsageSummary>(`/internal/v1/model-prices/usage-summary${queryForTenant(tenant)}`, token, { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]) })
      .then((value) => { if (!controller.signal.aborted) setUsage(value); })
      .catch(() => { if (!controller.signal.aborted) setUsageFailed(true); })
      .finally(() => { if (!controller.signal.aborted) setUsageLoading(false); });
    }
    return () => controller.abort();
  }, [token, tenant, basePricingScope]);
  const renderCurrency = loadedCurrency || displayCurrency;
  const rows = useMemo(() => {
    const usageByModel = new Map(usage.models.map((value) => [value.model, value]));
    const pricesByModel = new Map(prices.map((value) => [value.model, value]));
    return Array.from(new Set([...usageByModel.keys(), ...pricesByModel.keys()])).sort().flatMap((name) => {
      const price = pricesByModel.get(name);
      const tiers = price?.tiers?.length ? price.tiers : price ? [{ service_tier: 'default', input_per_million: price.input_per_million, cached_input_per_million: price.input_per_million, cache_write_per_million: price.input_per_million, output_per_million: price.output_per_million, source: price.source, updated_at: price.updated_at, cache_price_estimated: true }] : [undefined];
      return tiers.map((tier) => ({ model: name, usage: usageByModel.get(name), tier }));
    });
  }, [prices, usage]);
  const schema = kind === 'generation' ? schemas?.generation_price : schemas?.model_price;
  const pricingSchema = useMemo(() => {
    if (!schema) return undefined;
    const localized = localizeSchema(schema as RJSFSchema, locale);
    const tier = localized.properties?.service_tier;
    if (tier && typeof tier === 'object' && Array.isArray(tier.enum)) {
      tier.oneOf = tier.enum.map(value => ({ const: value, title: value === 'default' ? t('pricing.tierDefault') : value === 'priority' ? t('pricing.tierPriority') : value === 'flex' ? t('pricing.tierFlex') : String(value) }));
      delete tier.enum;
    }
    if (locale === 'zh-CN') for (const [field, key] of Object.entries({ input_per_million: 'pricing.input', output_per_million: 'pricing.output', cached_input_per_million: 'pricing.cachedInput', cache_write_per_million: 'pricing.cacheWrite' })) {
      const definition = localized.properties?.[field];
      if (definition && typeof definition === 'object') definition.title = t(key);
    }
    return localized;
  }, [schema, locale, t]);
  // Prices/usage do not carry provider or account attribution. Offer known
  // models without fabricating that metadata or issuing editor-only reads.
  const modelOptions = useMemo(() => Array.from(new Set(kind === 'generation'
    ? generationPrices.map((price) => price.model)
    : [...prices.map((price) => price.model), ...usage.models.map((item) => item.model)]
  )).sort(), [kind, generationPrices, prices, usage]);
  const sync = async () => {
    if (!writeTenant) return;
    const syncToken = token; const syncTenant = tenant; const syncWriteTenant = writeTenant; const syncCurrency = displayCurrency;
    const sequence = ++syncSequence.current;
    // A pre-sync read must not overwrite newly synchronized prices.
    priceRequest.current?.abort(); loadSequence.current += 1; setPricingLoading(false);
    setSyncing(true); setError(''); setMessage('');
    try {
      const result = await api<ModelPriceSyncResult>('/internal/v1/model-prices/sync', syncToken, { method: 'POST', body: JSON.stringify({ models: usage.models.map((value) => value.model), currency: displayCurrency, tenant_external_id: syncWriteTenant }) });
      if (sequence !== syncSequence.current || scopeRef.current.token !== syncToken || scopeRef.current.tenant !== syncTenant || scopeRef.current.writeTenant !== syncWriteTenant || scopeRef.current.displayCurrency !== syncCurrency) return;
      setSyncResult(result); setPrices(result.prices); setPriceCatalogFailed(false); setLoadedCurrency(syncCurrency); setMessage(t('pricing.synced', { count: formatNumber(result.imported, locale) }));
    } catch (reason) { if (sequence === syncSequence.current && scopeRef.current.token === syncToken && scopeRef.current.tenant === syncTenant && scopeRef.current.writeTenant === syncWriteTenant && scopeRef.current.displayCurrency === syncCurrency) setError(messageOf(reason, t('common.requestFailed'))); }
    finally { if (sequence === syncSequence.current && scopeRef.current.token === syncToken && scopeRef.current.tenant === syncTenant && scopeRef.current.writeTenant === syncWriteTenant && scopeRef.current.displayCurrency === syncCurrency) setSyncing(false); }
  };
  return <div className="pricing-page"><WriteScopeNotice tenant={writeTenant} />
    <LoadingProgress active={pricingLoading || usageLoading || schemasLoading} label={t('common.loading')} level="page" />
    {usageFailed && <Notice>{t('pricing.usageUnavailable')}</Notice>}
    <article className="panel pricing-overview"><div className="panel-title"><div><h2>{t('pricing.title')}</h2><p className="muted">{t('pricing.description')}</p></div><div className="pricing-heading-actions"><label>{t('pricing.viewCurrency')}<Select aria-label={t('pricing.viewCurrency')} value={displayCurrency} onChange={(event) => { const next = event.target.value; syncSequence.current += 1; setSyncing(false); setSyncResult(undefined); setMessage(''); setDisplayCurrency(next); setCurrency(next); }}><option value="USD">USD</option><option value="CNY">CNY</option></Select></label>
      {pricingAccess.models && <DetailTooltip content={t('pricing.syncHint')}><span><Button appearance="secondary" type="button" onClick={() => void sync()} disabled={!writeTenant || syncing || usageLoading || usageFailed}>{syncing ? t('pricing.syncing') : t('pricing.sync')}</Button></span></DetailTooltip>}</div></div>
      {pricingAccess.models && <div className="pricing-summary">{usageLoading && usage.models.length === 0 ? <LoadingState label={t('pricing.usageLoading')} variant="inline" /> : <span>{usageFailed ? t('pricing.usageUnavailable') : t('pricing.usedModels', { count: formatNumber(usage.models.length, locale) })}</span>}<span>{t('pricing.saved', { count: formatNumber(prices.length, locale) })}</span><span>{t('pricing.sourceOrder')}: models.dev → LiteLLM → OpenRouter</span></div>}
      <CreateJourney className="manual-pricing" title={t('pricing.manual')} description={t('pricing.manualHint')} open={editorOpen} onOpenChange={setEditorOpen} onOpen={() => onRequestSchemas?.()} busy={savingPrice}><div className="manual-pricing-body">
        {error && <Notice>{error}</Notice>}
        <label>{t('pricing.type')}<Select value={kind} onChange={(event) => setKind(event.target.value as typeof kind)}><option value="token">{t('pricing.tokenModel')}</option><option value="generation">{t('pricing.generationModel')}</option></Select></label><label>{t('pricing.model')}<Combobox aria-label={t('pricing.model')} freeform value={model} onChange={event => setModel(event.target.value)} onOptionSelect={(_, data) => { if (data.optionValue) setModel(data.optionValue); }} disabled={savingPrice}>{modelOptions.filter(name => name.toLocaleLowerCase(locale).includes(model.toLocaleLowerCase(locale))).map(name => <Option key={name} value={name}>{name}</Option>)}</Combobox></label><label>{t('pricing.currency')}<Select value={currency} onChange={(event) => setCurrency(event.target.value)}><option value="USD">USD</option><option value="CNY">CNY</option></Select></label>{pricingSchema ? <Form key={`${kind}-${locale}`} schema={pricingSchema} validator={validator} templates={schemaFormTemplates} widgets={fluentFormWidgets} onSubmit={async ({ formData }) => { if (!writeTenant || priceSaveLock.current) return; priceSaveLock.current = true; setSavingPrice(true); setError(''); const current = () => scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant; try { const prefix = kind === 'generation' ? 'generation-prices' : 'prices'; await api(`/internal/v1/${prefix}/${encodeURIComponent(currency)}/${encodeURIComponent(model)}`, token, { method: 'POST', body: JSON.stringify(formData) }); if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || scopeRef.current.writeTenant !== writeTenant) return; setMessage(t('pricing.savedMessage')); if (currency === displayCurrency) await load(currency); else setDisplayCurrency(currency); } catch (reason) { if (current()) setError(messageOf(reason, t('common.requestFailed'))); } finally { priceSaveLock.current = false; if (current()) setSavingPrice(false); } }}><Button appearance="primary" type="submit" disabled={!writeTenant || !model.trim() || savingPrice}>{savingPrice ? t('common.loading') : t('pricing.save')}</Button></Form> : schemasLoading ? <LoadingState label={t('common.loading')} variant="detail" /> : <div className="empty">{t('providers.schemaMissing')}</div>}</div></CreateJourney>
      {error && <Notice>{error}</Notice>}{message && <div className="notice success" role="status">{message}</div>}
      {syncResult && <><div className="source-status">{syncResult.sourceResults.map((source) => <div className={`source-card ${source.error ? 'failed' : 'healthy'}`} key={source.source}><b>{source.source}</b><span>{source.error ? t('pricing.sourceFailed') : t('pricing.sourceHealthy', { count: formatNumber(source.models, locale) })}</span>{source.error && <small>{source.error}</small>}</div>)}</div><div className="notice success"><b>{t('pricing.result')}</b> · {t('pricing.imported', { count: formatNumber(syncResult.imported, locale) })} · {t('pricing.candidates', { count: formatNumber(syncResult.candidates.length, locale) })} · {t('pricing.unmatched', { count: formatNumber(syncResult.unmatched.length, locale) })} · {t('pricing.preserved', { count: formatNumber(syncResult.preserved.length, locale) })}</div>
        {(syncResult.candidates.length > 0 || syncResult.unmatched.length > 0) && <div className="sync-details"><h3>{t('pricing.candidateDetails')}</h3>{syncResult.candidates.map((candidate) => <Disclosure key={candidate.model} title={`${candidate.model} · ${t('pricing.candidateCount', { count: formatNumber(candidate.candidates.length, locale) })}`}><div className="candidate-list">{candidate.candidates.map((match) => <div key={`${match.source}-${match.sourceModelId}-${match.serviceTier}`}><b>{match.sourceModelId}</b><span>{match.source} · {match.serviceTier} · {match.reason}</span><code>{t('pricing.input')}: {formatCurrency(match.inputPerMillion, renderCurrency, locale)} · {t('pricing.output')}: {formatCurrency(match.outputPerMillion, renderCurrency, locale)}</code></div>)}</div></Disclosure>)}{syncResult.unmatched.length > 0 && <Disclosure title={t('pricing.unmatchedModels')}><div className="model-name-list">{syncResult.unmatched.map((name) => <code key={name}>{name}</code>)}</div></Disclosure>}</div>}
      </>}
      {pricingAccess.models && <PricingTable rows={rows} currency={renderCurrency} loading={pricingLoading} catalogFailed={priceCatalogFailed} usageLoading={usageLoading} usageFailed={usageFailed} />}
    </article>
    {pricingAccess.generations && <article className="panel"><div className="panel-title"><h2>{t('pricing.generationPrices')}</h2><span>{formatNumber(generationPrices.length, locale)}</span></div><div className="table-scroll"><table><thead><tr><th>{t('pricing.model')}</th><th>{t('pricing.currency')}</th><th>{t('self.units')}</th><th>{t('pricing.unitPrice')}</th></tr></thead><tbody>{generationPrices.map((price) => <tr key={`${price.currency}-${price.model}`}><td><code>{price.model}</code></td><td>{price.currency}</td><td>{enumLabel(t, 'billingUnit', price.billing_unit)}</td><td>{formatCurrency(price.price_per_unit, price.currency, locale)}</td></tr>)}</tbody></table>{pricingLoading && generationPrices.length === 0 && <LoadingState label={t('common.loading')} variant="list" />}{!pricingLoading && generationPrices.length === 0 && <div className="empty">{t('pricing.noGenerationPrices')}</div>}</div></article>}

  </div>;
}

const RouteFlow = lazy(() => import('../RouteFlow'));

function singleAccountDraft({ accountId, upstreamModel, protocol }: Pick<SharedRouteAccount, 'accountId' | 'upstreamModel' | 'protocol'>, publicModel: string, groupId?: string): RouteDraft {
  return {
    ...emptyRouteDraft, upstream_account_id: accountId, upstream_account_ids: [accountId],
    upstream_model: upstreamModel, public_model: publicModel, protocol, route_group_ids: groupId ? [groupId] : [],
  };
}

function RouteWorkspace({ token, tenant, writeTenant = tenant, upstreams, providers, catalogReady = false, catalogLoading = false, catalogError = '', onRetryCatalog, renderModelRouteActions }: {
  token: string; tenant: string; writeTenant?: string; upstreams: UpstreamAccount[]; providers: ProviderType[];
  catalogReady?: boolean; catalogLoading?: boolean; catalogError?: string; onRetryCatalog?: () => void;
  renderModelRouteActions?: (route: ModelRouteView) => ReactNode;
}) {
  const [showFlow, setShowFlow] = useState(false);
  const { locale, t } = useI18n();
  const [modelSearch, setModelSearch] = useState('');
  const focusedRoute = useRef('');
  const { confirm, confirmationDialog } = useConfirmDialog([token, tenant, writeTenant]);
  const [routes, setRoutes] = useState<ModelRouteView[]>([]);
  const [routesLoading, setRoutesLoading] = useState(false);
  const [routesComplete, setRoutesComplete] = useState(false);
  const [routeListError, setRouteListError] = useState('');
  const [credentials, setCredentials] = useState<KeyView[]>([]);
  const [credentialsRequested, setCredentialsRequested] = useState(false);
  const [credentialError, setCredentialError] = useState('');
  const providerGroups = useGroups('provider', token, writeTenant);
  const routeGroups = useGroups('route', token, writeTenant);
  const [form, setForm] = useState<RouteDraft>(emptyRouteDraft);
  const [sharedSource, setSharedSource] = useState<{ name: string; revision: number }>();
  const [formCatalog, setFormCatalog] = useState({ valid: false, allowCustom: false });
  const [editing, setEditing] = useState<ModelRouteView>();
  const [workspaceOpen, setWorkspaceOpen] = useState(false);
  const successNotice = useRef<HTMLDivElement>(null);
  const [editForm, setEditForm] = useState<RouteDraft>(emptyRouteDraft);
  const [editCatalog, setEditCatalog] = useState({ valid: false, allowCustom: false });
  const [busy, setBusy] = useState('');
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [focusRouteId, setFocusRouteId] = useState('');
  useLayoutEffect(() => { if (message && !workspaceOpen) successNotice.current?.focus(); }, [message, workspaceOpen]);
  const loadSequence = useRef(0);
  const loadAbort = useRef<AbortController | undefined>(undefined);
  const credentialLoadSequence = useRef(0);
  const credentialLoadAbort = useRef<AbortController | undefined>(undefined);
  const prefillAttemptedScope = useRef('');
  const focusConsumedScope = useRef('');
  const scopeRef = useRef({ token, tenant, writeTenant });
  scopeRef.current = { token, tenant, writeTenant };
  const load = async () => {
    loadAbort.current?.abort();
    const controller = new AbortController();
    loadAbort.current = controller;
    const sequence = ++loadSequence.current;
    const loadToken = token; const loadTenant = tenant;
    if (!loadToken) { setRoutes([]); setRoutesLoading(false); setRoutesComplete(false); setRouteListError(''); setCredentials([]); return; }
    setRoutesLoading(true); setRoutesComplete(false); setRouteListError('');
    try {
      // The table is the route page's primary content. Credential choices are
      // only used by an opened create/edit form, so never put their paged
      // read on this critical path.
      const nextRoutes = await loadModelRoutePages(loadTenant, controller.signal, (path, signal) => apiRead<ModelRouteView[]>(path, loadToken, { signal }), t('providerCatalog.routesIncomplete'), {
        onFirstPage: (firstPageRoutes) => {
          if (sequence !== loadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
          setRoutes([...firstPageRoutes]); setError('');
        },
      });
      if (sequence !== loadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
      setRoutes(nextRoutes); setError(''); setRoutesComplete(true); setRouteListError('');
    }
    catch (reason) {
      if (!controller.signal.aborted && sequence === loadSequence.current && scopeRef.current.token === loadToken && scopeRef.current.tenant === loadTenant) {
        setRoutesComplete(false); setRouteListError(messageOf(reason, t('common.requestFailed')));
      }
    }
    finally { if (sequence === loadSequence.current && scopeRef.current.token === loadToken && scopeRef.current.tenant === loadTenant) setRoutesLoading(false); }
  };
  useEffect(() => {
    credentialLoadAbort.current?.abort();
    if (!credentialsRequested || !token || !writeTenant) {
      setCredentials([]); setCredentialError('');
      return;
    }
    const controller = new AbortController();
    credentialLoadAbort.current = controller;
    const sequence = ++credentialLoadSequence.current;
    const loadToken = token; const loadTenant = tenant; const loadWriteTenant = writeTenant;
    setCredentialError('');
    void apiRead<KeyView[]>(`/internal/v1/keys${queryForTenant(loadWriteTenant)}`, loadToken, { signal: controller.signal })
      .then((nextCredentials) => {
        if (controller.signal.aborted || sequence !== credentialLoadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant || scopeRef.current.writeTenant !== loadWriteTenant) return;
        setCredentials(nextCredentials);
      })
      .catch((reason) => {
        if (controller.signal.aborted || sequence !== credentialLoadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant || scopeRef.current.writeTenant !== loadWriteTenant) return;
        setCredentialError(messageOf(reason, t('common.requestFailed')));
      });
    return () => controller.abort();
  }, [credentialsRequested, token, tenant, writeTenant, t]);
  useEffect(() => {
    loadSequence.current += 1; credentialLoadSequence.current += 1; setRoutes([]); setRoutesLoading(false); setRoutesComplete(false); setRouteListError(''); setCredentials([]); setCredentialsRequested(false); setCredentialError(''); setForm(emptyRouteDraft); setFormCatalog({ valid: false, allowCustom: false });
    setEditing(undefined); setWorkspaceOpen(false); setEditForm(emptyRouteDraft); setEditCatalog({ valid: false, allowCustom: false });
    setBusy(''); setMessage(''); setError(''); setModelSearch(''); focusedRoute.current = '';
    prefillAttemptedScope.current = '';
    setSharedSource(undefined);
    const scope = `${token}\0${tenant}\0${writeTenant}`;
    if (focusConsumedScope.current !== scope) {
      focusConsumedScope.current = scope;
      setFocusRouteId(consumeRouteFocus(writeTenant) ?? '');
    }
    void load();
    return () => { loadAbort.current?.abort(); credentialLoadAbort.current?.abort(); };
  }, [token, tenant, writeTenant]);
  useEffect(() => {
    if (!catalogReady || !writeTenant || editing || workspaceOpen) return;
    const scope = `${token}\0${tenant}\0${writeTenant}`;
    if (prefillAttemptedScope.current === scope) return;
    prefillAttemptedScope.current = scope;
    const prefill = consumeRouteDraftPrefill(writeTenant);
    const prefillAccount = prefill && upstreams.find((account) => account.id === prefill.accountId
      && (!account.tenant_external_id || account.tenant_external_id === writeTenant)
      && account.status === 'active');
    const prefillProvider = providers.find((provider) => provider.id === prefillAccount?.driver);
    if (!prefill || !prefillAccount || !prefillProvider?.protocols.includes(prefill.protocol)) return;
    setForm(singleAccountDraft(prefill, prefill.publicModel));
    setWorkspaceOpen(true); setCredentialsRequested(true); setMessage(t('routes.prefilled'));
  }, [catalogReady, token, tenant, writeTenant, upstreams, providers, editing, workspaceOpen, t]);
  const search = useDeferredValue(modelSearch.trim().toLocaleLowerCase(locale));
  const [assignedOnly, setAssignedOnly] = useState(false);
  const searchIndex = useMemo(() => routes.map(route => ({
    route,
    assigned: Boolean(route.route_group_ids?.length || route.granted_credential_ids?.length),
    names: [route.public_model, route.upstream_model, ...Object.values(route.upstream_models_by_account ?? {})].join(' ').toLocaleLowerCase(locale),
  })), [routes, locale]);
  const searchedRoutes = useMemo(() => {
    if (!assignedOnly && !search) return routes;
    return searchIndex.filter(({ route, assigned, names }) => (assigned || !assignedOnly || route.id === focusRouteId)
      && names.includes(search)).map(item => item.route);
  }, [routes, searchIndex, search, assignedOnly, focusRouteId]);
  const statusFilter = useResourceListStatusFilter('model-routes', tenant, searchedRoutes, (route) => route.enabled);

  useEffect(() => {
    if (focusRouteId && routes.some((route) => route.id === focusRouteId && !route.enabled) && !statusFilter.showInactive) {
      statusFilter.setSelection('all');
    }
  }, [focusRouteId, routes, statusFilter.showInactive, statusFilter.setSelection]);
  useLayoutEffect(() => {
    if (!focusRouteId || focusedRoute.current === focusRouteId || !statusFilter.values.some((route) => route.id === focusRouteId)) return;
    const row = document.querySelector<HTMLElement>(`[data-route-id="${CSS.escape(focusRouteId)}"]`);
    row?.focus({ preventScroll: true });
    row?.scrollIntoView({ block: 'center' });
    if (row) focusedRoute.current = focusRouteId;
  }, [focusRouteId, statusFilter.values]);
  const scopedUpstreams = useMemo(() => upstreams.filter(value => !value.tenant_external_id || value.tenant_external_id === writeTenant), [upstreams, writeTenant]);
  const manageableRoutes = useMemo(() => routes.filter(route => Boolean(writeTenant) && route.tenant_external_id === writeTenant), [routes, writeTenant]);
  const groupRouteOptions = useMemo(() => credentialRouteOptions(manageableRoutes, scopedUpstreams, providers, locale), [manageableRoutes, scopedUpstreams, providers, locale]);
  const quotaAccounts = useMemo(() => {
    const readable = quotaCapabilityFor(providers);
    return new Map(scopedUpstreams.filter(readable).map(account => [account.id, account]));
  }, [scopedUpstreams, providers]);
  const activeDraft = editing ? editForm : form;
  const draftName = activeDraft.public_model.trim();
  const priorityPeers = useMemo(() => {
    if (!workspaceOpen || !routesComplete || !draftName) return [];
    const peers = manageableRoutes.filter(route => route.id !== editing?.id
      && route.public_model === draftName && route.protocol === activeDraft.protocol);
    if (!peers.length) return [];
    const labels = new Map(groupRouteOptions.map(option => [option.value, `${option.label} · ${option.description}`]));
    return peers.map(({ id, priority }) => ({ id, priority, description: labels.get(id)! }));
  }, [workspaceOpen, routesComplete, draftName, activeDraft.protocol, manageableRoutes, editing?.id, groupRouteOptions]);
  const canManage = (route: ModelRouteView) => Boolean(writeTenant) && route.tenant_external_id === writeTenant;
  const canSubmit = (draft: RouteDraft, catalogValid: boolean) => {
    const included = providerGroups.groups.filter((group) => draft.included_provider_group_ids.includes(group.id)).flatMap((group) => group.member_ids);
    const excluded = new Set(providerGroups.groups.filter((group) => draft.excluded_provider_group_ids.includes(group.id)).flatMap((group) => group.member_ids));
    const candidates = [...new Set([...draft.upstream_account_ids, ...included])].filter((id) => !excluded.has(id));
    const compatible = candidates.every((id) => {
      const account = scopedUpstreams.find((value) => value.id === id);
      const provider = providers.find((value) => value.id === account?.driver);
      return !provider || provider.protocols.includes(draft.protocol);
    });
    return Boolean(writeTenant && catalogValid && compatible && candidates.length > 0 && draft.public_model.trim() && draft.upstream_model.trim()
      && Number.isInteger(draft.priority) && Math.abs(draft.priority) <= 1000000 && validContextWindow(draft.context_window));
  };
  const beginEdit = (route: ModelRouteView) => {
    setWorkspaceOpen(true);
    setCredentialsRequested(true);
    setEditing(route);
    setEditCatalog({ valid: false, allowCustom: false });
    const accountIds = route.upstream_account_ids ?? (route.upstream_account_id ? [route.upstream_account_id] : []);
    setEditForm({
      public_model: route.public_model,
      upstream_models_by_account: explicitModels(accountIds, route.upstream_models_by_account),
      upstream_account_id: route.upstream_account_id ?? route.upstream_account_ids?.[0] ?? '',
      upstream_account_ids: accountIds,
      upstream_model: route.upstream_model,
      protocol: route.protocol,
      priority: route.priority,
      context_window: route.context_window ?? null,
      included_provider_group_ids: route.included_provider_group_ids ?? [],
      excluded_provider_group_ids: route.excluded_provider_group_ids ?? [],
      route_group_ids: route.route_group_ids ?? [],
      route_group_names: [],
      granted_credential_ids: route.granted_credential_ids ?? [],
      custom_model_confirmed: route.custom_model_confirmed ?? false,
      custom_model_confirmed_accounts: accountIds.filter(id =>
        route.upstream_models_by_account?.[id]?.trim() && route.custom_model_confirmed_accounts?.includes(id)),
    });
    setMessage(''); setError('');
  };
  const saveEdit = async () => {
    if (!editing || !canSubmit(editForm, editCatalog.valid)) return;
    setBusy(editing.id); setMessage(''); setError('');
    try {
      await api(`/internal/v1/model-routes/${editing.id}`, token, { method: 'PUT', body: JSON.stringify({ ...routeRequest(editForm, editCatalog.allowCustom), tenant_external_id: writeTenant, expected_updated_at: editing.updated_at, expected_grant_revision: editing.grant_revision }) });
      if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || scopeRef.current.writeTenant !== writeTenant) return;
      setEditing(undefined); setWorkspaceOpen(false); await Promise.all([load(), routeGroups.load()]);
      if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setMessage(t('routes.updated'));
    } catch (reason) {
      if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || scopeRef.current.writeTenant !== writeTenant) return;
      if (reason instanceof ApiError && reason.status === 409) {
        await Promise.all([load(), routeGroups.load()]); setError(formJourneyCopy(locale).concurrentDraftPreserved);
      } else setError(messageOf(reason, t('common.requestFailed')));
    }
    finally { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setBusy(''); }
  };
  const createRoute = async () => {
    if (!canSubmit(form, formCatalog.valid) || busy) return;
    setBusy('create'); setMessage(''); setError('');
    try {
      await api('/internal/v1/model-routes', token, { method: 'POST', body: JSON.stringify({ ...routeRequest(form, formCatalog.allowCustom), tenant_external_id: writeTenant }) });
      if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || scopeRef.current.writeTenant !== writeTenant) return;
      setForm(emptyRouteDraft); setSharedSource(undefined); setFormCatalog({ valid: false, allowCustom: false }); setWorkspaceOpen(false);
      await Promise.all([load(), routeGroups.load()]);
      if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setMessage(t('routes.created'));
    } catch (reason) {
      if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setError(messageOf(reason, t('common.requestFailed')));
    } finally { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setBusy(''); }
  };
  const setEnabled = async (route: ModelRouteView, enabled: boolean) => {
    setBusy(route.id); setMessage(''); setError('');
    try {
      await api(`/internal/v1/model-routes/${route.id}`, token, { method: 'PATCH', body: JSON.stringify({ tenant_external_id: writeTenant, enabled, expected_updated_at: route.updated_at }) });
      setEditing(undefined); setMessage(t(enabled ? 'routes.enabled' : 'routes.disabled')); await load();
    } catch (reason) { setError(messageOf(reason, t('common.requestFailed'))); }
    finally { setBusy(''); }
  };
  const remove = async (route: ModelRouteView) => {
    if (route.enabled || !await confirm(t('routes.confirmDelete', { model: route.public_model }))) return;
    setBusy(route.id); setMessage(''); setError('');
    try {
      const query = new URLSearchParams({ tenant_external_id: writeTenant, expected_updated_at: String(route.updated_at) });
      await api(`/internal/v1/model-routes/${route.id}?${query}`, token, { method: 'DELETE' });
      setEditing(undefined); setMessage(t('routes.deleted')); await load();
    } catch (reason) { setError(messageOf(reason, t('common.requestFailed'))); }
    finally { setBusy(''); }
  };
  const accountCatalogComplete = catalogReady && !catalogLoading && !catalogError;
  const sharedChoices = useMemo(() => routesComplete && routeGroups.complete && routeGroups.groups.length && accountCatalogComplete
    ? sharedRouteAccounts(writeTenant, manageableRoutes, scopedUpstreams, providers) : [],
  [routesComplete, routeGroups.complete, routeGroups.groups.length, accountCatalogComplete, writeTenant, manageableRoutes, scopedUpstreams, providers]);
  const beginSingleAccount = async (choice: SharedRouteAccount, groupId: string) => {
    if (busy || workspaceOpen || !writeTenant) return;
    if (form !== emptyRouteDraft && !await confirm(t('groups.route.replaceDraft'))) return;
    // A previously closed journey keeps its picker mounted. A fresh draft must
    // verify this account's catalog without borrowing any previous consent.
    setSharedSource(previous => ({ name: choice.sourceName, revision: (previous?.revision ?? 0) + 1 }));
    setForm(singleAccountDraft(choice, '', groupId));
    setFormCatalog({ valid: false, allowCustom: false });
    setError(''); setMessage(''); setCredentialsRequested(true); setWorkspaceOpen(true);
  };
  return <>{confirmationDialog}<WriteScopeNotice tenant={writeTenant} /><LoadingProgress active={catalogLoading || routesLoading} label={t('common.loading')} level="section" />
    {routeListError && <Notice action={<Button appearance="secondary" type="button" disabled={routesLoading} onClick={() => void load()}>{t('common.retry')}</Button>}>{routeListError}</Notice>}
    {catalogError && <Notice action={onRetryCatalog && <Button appearance="secondary" type="button" onClick={onRetryCatalog}>{t('common.retry')}</Button>}>{catalogError}</Notice>}<section className="routing-group-managers">
    <GroupManager kind="provider" token={token} tenant={writeTenant} groups={providerGroups.groups} resources={scopedUpstreams.map((value) => ({ value: value.id, label: value.name, description: providerDisplayName(value.driver, providers, locale) }))} accountsComplete={accountCatalogComplete} onChanged={providerGroups.load} />
    <GroupManager kind="route" token={token} tenant={writeTenant} groups={routeGroups.groups} accounts={scopedUpstreams.map(value => ({ value: value.id, label: value.name, description: providerDisplayName(value.driver, providers, locale) }))} routes={manageableRoutes} providerGroups={providerGroups.groups} resources={groupRouteOptions} accountsComplete={accountCatalogComplete} routesComplete={routesComplete && providerGroups.complete}
      quotaAccounts={quotaAccounts}
      sharedAccount={{ choices: sharedChoices, disabled: Boolean(busy) || workspaceOpen, onCreate: beginSingleAccount }}
      onChanged={async () => { await Promise.all([routeGroups.load(), load()]); }} />
  </section>
  {writeTenant && <div>
    <Button aria-expanded={showFlow} onClick={() => { setShowFlow(!showFlow); setCredentialsRequested(true); }}>{t('routes.flow')}</Button>
    {showFlow && <Suspense fallback={<LoadingState label={t('common.loading')} variant="detail" />}>
      {routesComplete && accountCatalogComplete
        ? <RouteFlow key={writeTenant} tenant={writeTenant} token={token} routes={manageableRoutes} upstreams={scopedUpstreams}
            providers={providerGroups.groups} groups={routeGroups.groups} clients={credentials} />
        : (routesLoading || catalogLoading) && <LoadingState label={t('common.loading')} variant="detail" />}
    </Suspense>}
  </div>}
  <div className="routing-group-managers">
    <Field label={t('routes.searchModels')}><Input value={modelSearch} onChange={(_, data) => setModelSearch(data.value)} /></Field>
    <Checkbox checked={assignedOnly} onChange={(_, data) => setAssignedOnly(data.checked === true)} label={t('routes.assignedOnly')} />
  </div>
  <section className="management-layout">
    <article className="panel"><div className="panel-title"><div><h2>{t('routes.title')}</h2><p className="muted">{t('routes.description')}</p></div><ResourceListStatusFilterControl filter={statusFilter} inactiveLabel={t('resourceList.inactive')} /></div>{error && <Notice>{error}</Notice>}{providerGroups.error && <Notice>{providerGroups.error}</Notice>}{routeGroups.error && <Notice>{routeGroups.error}</Notice>}{credentialError && <Notice>{credentialError}</Notice>}{message && <div ref={successNotice} tabIndex={-1} className="notice success" role="status">{message}</div>}<ModelRouteTable token={token} routes={statusFilter.values} tenant={tenant} upstreams={upstreams} providers={providers} providerGroups={providerGroups.groups} routeGroups={routeGroups.groups}
      focusRouteId={focusRouteId} busy={busy} canManage={canManage} onEdit={beginEdit} onToggle={(route, enabled) => void setEnabled(route, enabled)} onArchive={route => void remove(route)} actions={renderModelRouteActions} />
    {statusFilter.values.length === 0 && (routes.length > 0 || !routesLoading) && <ResourceListStatusEmpty totalCount={statusFilter.totalCount} normalLabel={t('common.enabled')} empty={t(modelSearch.trim() ? 'routes.noModelMatches' : 'routes.empty')} />}
    </article>
    <CreateJourney title={editing ? t('routes.editTitle', { model: editing.public_model }) : t('routes.createTitle')} description={t('routes.description')} open={workspaceOpen} busy={Boolean(busy)} onOpenChange={(open) => { setWorkspaceOpen(open); if (!open) setEditing(undefined); }} onOpen={() => { setCredentialsRequested(true); setMessage(''); }}>
      {message && workspaceOpen && <div className="notice success" role="status">{message}</div>}
      {(error || providerGroups.error || routeGroups.error || credentialError) && <Notice>{error || providerGroups.error || routeGroups.error || credentialError}</Notice>}
      {!editing && sharedSource && <p className="field-hint" role="note">{t('groups.route.singleHint', { name: sharedSource.name })}</p>}
      <RouteFields key={editing?.id ?? `create-${sharedSource?.revision ?? 0}`} token={token} tenant={writeTenant} draft={activeDraft} priorityPeers={priorityPeers} existingSelection={Boolean(editing)} upstreams={scopedUpstreams} providers={providers} providerGroups={providerGroups.groups} routeGroups={routeGroups.groups} credentials={credentials} onChange={editing ? setEditForm : setForm} onCatalogValidity={(valid, allowCustom) => editing ? setEditCatalog({ valid, allowCustom }) : setFormCatalog({ valid, allowCustom })} />
      <div className="journey-actions"><p>{t('routes.description')}</p><Button appearance="primary" type="button" disabled={Boolean(busy) || !canSubmit(editing ? editForm : form, editing ? editCatalog.valid : formCatalog.valid)} onClick={() => void (editing ? saveEdit() : createRoute())}>{t(editing ? 'common.save' : 'routes.create')}</Button></div>
    </CreateJourney>
  </section></>;
}

interface CredentialListQuery {
  token: string;
  tenant: string;
  search: string;
  status: string;
  source: string;
}

interface CredentialListRequest {
  identity: KeyListRequestIdentity;
  controller: AbortController;
  query: CredentialListQuery;
  renderScopeGeneration: number;
}

function CredentialWorkspace({ token, tenant, writeTenant = tenant, createSchema, policySchema }: { token: string; tenant: string; writeTenant?: string; createSchema?: Record<string, unknown>; policySchema?: Record<string, unknown> }) {
  const { locale, t } = useI18n();
  const renderScope = useRef({ token, tenant, writeTenant, generation: 0 });
  if (renderScope.current.token !== token || renderScope.current.tenant !== tenant || renderScope.current.writeTenant !== writeTenant) {
    renderScope.current = { token, tenant, writeTenant, generation: renderScope.current.generation + 1 };
  }
  const [values, setValues] = useState<KeyView[]>([]);
  const [routes, setRoutes] = useState<ModelRouteView[]>([]);
  type CredentialEditor = 'edit' | 'grant' | 'limits';
  const [workspace, setWorkspace] = useState<{ kind: 'create' } | { kind: CredentialEditor; keyId: string }>();
  const [editError, setEditError] = useState('');
  const [listNotice, setListNotice] = useState('');
  const activeEditorRegion = useRef<HTMLDivElement>(null);
  const editorGeneration = useRef(0);
  const activateEditor = (kind: CredentialEditor, keyId?: string) => { editorGeneration.current += 1; setWorkspace(keyId ? { kind, keyId } : undefined); };
  const closeWorkspace = () => { editorGeneration.current += 1; setEditError(''); setWorkspace(undefined); };
  const editingEdit = workspace?.kind === 'edit' ? workspace.keyId : undefined;
  const [routingDraft, setRoutingDraft] = useState<CredentialRoutingView>();
  const routingBaseline = useRef<CredentialRoutingView | undefined>(undefined);
  const editLocks = useRef(new Map<string, symbol>());
  const [editActions, setEditActions] = useState<Record<string, CredentialEditSection>>({});
  useLayoutEffect(() => {
    if (!workspace || workspace.kind === 'create' || activeEditorRegion.current?.contains(document.activeElement)) return;
    const fields = activeEditorRegion.current?.querySelectorAll<HTMLElement>('input:not([type="hidden"]), select, button');
    [...(fields ?? [])].find(field => field.getClientRects().length > 0 && !field.hasAttribute('disabled'))?.focus();
  }, [workspace, routingDraft]);
  const [aliasDrafts, setAliasDrafts] = useState<Record<string, string>>({});
  const [policyErrors, setPolicyErrors] = useState<Record<string, FormProps['extraErrors']>>({});
  const [limitSnapshots, setLimitSnapshots] = useState<Record<string, KeyLimitSnapshot>>({});
  const granting = workspace?.kind === 'grant' ? workspace.keyId : undefined;
  const activeCredential = workspace && workspace.kind !== 'create' ? values.find(value => value.key_id === workspace.keyId) : undefined;
  const { confirm, confirmationDialog } = useConfirmDialog([token, tenant, writeTenant, granting, granting && activeCredential?.account_id]);
  const setGranting = (keyId?: string) => activateEditor('grant', keyId);
  const [grantDraft, setGrant] = useState<{ keyId: string; accountId: string; amount: string; source: string }>();
  const [busy, setBusy] = useState('');
  const [writeDenied, setWriteDenied] = useState('');
  const [newRouteIds, setNewRouteIds] = useState<string[]>([]);
  const [createCredentialDraft, setCreateCredentialDraft] = useState<Record<string, unknown>>();
  // Keep the create draft mounted, but do not read its account directory
  // until creation is actually opened in this identity and tenant scope.
  const [createAuthorizationScope, setCreateAuthorizationScope] = useState<number>();
  const [createPrincipalOverride, setCreatePrincipalOverride] = useState('');
  // A response can be lost after commit. Keep each unresolved draft's key in
  // this workspace only, including when the operator edits and then reverts it.
  const pendingWrites = useRef(new Map<string, string>());
  const writeAttempt = (draft: string, asNew = false) => {
    const prior = asNew ? undefined : pendingWrites.current.get(draft);
    return { draft, key: prior ?? crypto.randomUUID() };
  };
  const [policyDrafts, setPolicyDrafts] = useState<Record<string, KeyView['policy']>>({});
  const [newRouteGroupIds, setNewRouteGroupIds] = useState<string[]>([]);
  const [groupFilter, setGroupFilter] = useState('all');
  const [search, setSearch] = useState('');
  const [serverStatus, setServerStatus] = useState('active');
  const [creationSource, setCreationSource] = useState('all');
  const [selectedKeys, setSelectedKeys] = useState<string[]>([]);
  const deleteLock = useRef(false);
  const [nextCursor, setNextCursor] = useState<KeyListCursor>();
  const [keyListState, setKeyListState] = useState<KeyListLoadState>('idle');
  const [keyError, setKeyError] = useState('');
  const [routeError, setRouteError] = useState('');
  const [routesLoading, setRoutesLoading] = useState(false);
  const [secret, setSecret] = useState<{ value: string; kind: 'issued' | 'revealed'; alias?: string; displayId: string; scopeGeneration: number }>();
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [editNotice, setEditNotice] = useState('');
  const scopeGeneration = useRef(0);
  const keyRequestGeneration = useRef(0);
  const routeRequestGeneration = useRef(0);
  const keyRequest = useRef<CredentialListRequest | undefined>(undefined);
  const pendingKeyRefresh = useRef<{ request: CredentialListRequest; promise: Promise<void>; resolve: () => void } | undefined>(undefined);
  const routeRequest = useRef<{ generation: number; scopeGeneration: number; controller: AbortController } | undefined>(undefined);
  const secretRequest = useRef<AbortController | undefined>(undefined);
  const secretOperation = useRef<symbol | undefined>(undefined);
  const loadedKeyPages = useRef(0);
  const listQuery = useRef<CredentialListQuery>({ token, tenant, search, status: serverStatus, source: creationSource });
  listQuery.current = { token, tenant, search, status: serverStatus, source: creationSource };
  const visibleSecret = secret?.scopeGeneration === renderScope.current.generation ? secret : undefined;
  const secretPriority = useRef<HTMLDivElement>(null);
  const credentialSuccess = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    if (visibleSecret?.kind === 'issued') { secretPriority.current?.focus(); secretPriority.current?.scrollIntoView({ block: 'start' }); }
    else if (message && !workspace) credentialSuccess.current?.focus();
  }, [visibleSecret?.displayId, message, workspace]);
  const secretRef = useRef(visibleSecret);
  secretRef.current = visibleSecret;
  const scopeRef = useRef({ token, tenant, writeTenant });
  scopeRef.current = { token, tenant, writeTenant };
  const ownsSecretScope = (operationToken: string, operationTenant: string, operationWriteTenant: string, operationScopeGeneration: number) =>
    renderScope.current.generation === operationScopeGeneration
    && scopeRef.current.token === operationToken
    && scopeRef.current.tenant === operationTenant
    && scopeRef.current.writeTenant === operationWriteTenant;
  const credentialGroups = useGroups('credential', token, writeTenant);
  const routeGroups = useGroups('route', token, writeTenant);
  const createFormSchema = useMemo(() => createSchema ? credentialCreateSchema(createSchema as RJSFSchema) : undefined, [createSchema]);
  const policyFormSchema = useMemo(() => policySchema ? credentialPolicySchema(policySchema as RJSFSchema) : undefined, [policySchema]);
  const principalBindingId = useId();
  // Principals of already loaded credentials in the write scope, so binding an
  // additional credential to the same user or application reuses the exact
  // existing identity instead of a retyped variant.
  const existingPrincipals = useMemo(() => [...new Set(values
    .filter(value => !writeTenant || value.tenant_external_id === writeTenant)
    .map(value => value.principal_external_id)
    .filter((principal): principal is string => Boolean(principal)))], [values, writeTenant]);
  const principalQuery = createPrincipalOverride.trim().toLocaleLowerCase();
  const principalField = <FormSection title={t('credentials.principalBinding')} description={t('credentials.principalBindingHint')}>
    <label htmlFor={principalBindingId}>{t('schema.Principal')}
      <Combobox id={principalBindingId} freeform value={createPrincipalOverride} aria-label={t('schema.Principal')} placeholder={t('credentials.principalBindingPlaceholder')}
        input={{ maxLength: 200, autoComplete: 'off' }}
        onChange={event => setCreatePrincipalOverride(event.target.value)}
        onOptionSelect={(_, data) => { if (data.optionValue === undefined) return; setCreatePrincipalOverride(data.optionValue); }}>
        {existingPrincipals.filter(principal => !principalQuery || principal.toLocaleLowerCase().includes(principalQuery)).map(principal => <Option key={principal} value={principal} text={principal}>{principal}</Option>)}
      </Combobox>
    </label>
  </FormSection>;
  const sameListQuery = (left: CredentialListQuery, right: CredentialListQuery) => left.token === right.token
    && left.tenant === right.tenant && left.search === right.search && left.status === right.status && left.source === right.source;
  const keyRequestInScope = (request: CredentialListRequest) => scopeGeneration.current === request.identity.scopeGeneration
    && renderScope.current.generation === request.renderScopeGeneration
    && scopeRef.current.token === request.query.token && scopeRef.current.tenant === request.query.tenant;
  const ownsKeyRequest = (request: CredentialListRequest) => ownsKeyListRequest(keyRequest.current?.identity, request.identity)
    && keyRequestInScope(request)
    && sameListQuery(listQuery.current, request.query);
  const clearPendingKeyRefresh = () => {
    const pending = pendingKeyRefresh.current;
    if (!pending) return;
    pendingKeyRefresh.current = undefined;
    pending.resolve();
  };
  const startKeyRequest = (
    state: Extract<KeyListLoadState, 'initial-loading' | 'loading-more'> | undefined,
    query: CredentialListQuery = { ...listQuery.current },
  ) => {
    clearPendingKeyRefresh();
    keyRequest.current?.controller.abort();
    const request: CredentialListRequest = {
      identity: { generation: ++keyRequestGeneration.current, scopeGeneration: scopeGeneration.current },
      controller: new AbortController(),
      query,
      renderScopeGeneration: renderScope.current.generation,
    };
    keyRequest.current = request;
    if (state) setKeyListState(state);
    return request;
  };
  const finishKeyRequest = (request: CredentialListRequest) => {
    if (keyRequest.current === request) keyRequest.current = undefined;
    const pending = pendingKeyRefresh.current;
    if (!pending || pending.request !== request) return;
    pendingKeyRefresh.current = undefined;
    if (!keyRequestInScope(request) || !sameListQuery(listQuery.current, request.query)) {
      pending.resolve();
      return;
    }
    void load(true).then(pending.resolve, pending.resolve);
  };
  const loadRoutes = async (loadToken: string, loadTenant: string, currentScopeGeneration: number) => {
    routeRequest.current?.controller.abort();
    routeRequest.current = undefined;
    if (!shouldLoadCredentialRoutes(loadTenant)) { setRoutes([]); setRouteError(''); setRoutesLoading(false); return; }
    const request = {
      generation: ++routeRequestGeneration.current,
      scopeGeneration: currentScopeGeneration,
      controller: new AbortController(),
    };
    routeRequest.current = request;
    setRouteError(''); setRoutesLoading(true);
    try {
      const nextRoutes = await loadModelRoutePages(loadTenant, request.controller.signal, (path, signal) => apiRead<ModelRouteView[]>(path, loadToken, { signal }), t('providerCatalog.routesIncomplete'));
      const active = routeRequest.current;
      if (!active || active.generation !== request.generation || active.scopeGeneration !== request.scopeGeneration || scopeGeneration.current !== request.scopeGeneration || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
      routeRequest.current = undefined;
      setRoutes(nextRoutes); setRouteError(''); setRoutesLoading(false);
    } catch (reason) {
      const active = routeRequest.current;
      if (request.controller.signal.aborted || !active || active.generation !== request.generation || active.scopeGeneration !== request.scopeGeneration || scopeGeneration.current !== request.scopeGeneration || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
      routeRequest.current = undefined;
      setRouteError(messageOf(reason, t('common.requestFailed'))); setRoutesLoading(false);
    }
  };
  const load = async (preservePages = false) => {
    const query = { ...listQuery.current };
    if (!query.token) {
      clearPendingKeyRefresh();
      keyRequest.current?.controller.abort(); keyRequest.current = undefined;
      routeRequest.current?.controller.abort(); routeRequest.current = undefined;
      loadedKeyPages.current = 0;
      setValues([]); setRoutes([]); setNextCursor(undefined); setKeyListState('idle'); setKeyError(''); setRouteError(''); setRoutesLoading(false);
      return;
    }
    const activeRequest = keyRequest.current;
    if (preservePages && activeRequest && keyRequestInScope(activeRequest)) {
      const existingPending = pendingKeyRefresh.current;
      let pending = existingPending?.request === activeRequest ? existingPending : undefined;
      if (!pending) {
        let resolve!: () => void;
        const promise = new Promise<void>(done => { resolve = done; });
        pending = { request: activeRequest, promise, resolve };
        pendingKeyRefresh.current = pending;
      }
      await pending.promise;
      return;
    }
    clearPendingKeyRefresh();
    const pagesToLoad = preservePages ? loadedKeyPages.current : 1;
    if (pagesToLoad === 0) return;
    const request = startKeyRequest(preservePages ? undefined : 'initial-loading', query);
    if (!preservePages) setKeyError('');
    let collected: KeyView[] = [];
    let next: KeyListCursor | undefined;
    let cursor: KeyListCursor | undefined;
    let loadedPages = 0;
    try {
      for (let index = 0; index < pagesToLoad; index += 1) {
        const keyRows = await apiRead<KeyView[]>(keyListPath(query.tenant, cursor, { search: query.search, status: query.status, source: query.source }), query.token, { signal: request.controller.signal });
        if (!ownsKeyRequest(request) || request.controller.signal.aborted) return;
        const page = applyKeyPage(collected, keyRows, cursor);
        if (!page.ok) {
          keyRequest.current = undefined;
          if (!preservePages) { loadedKeyPages.current = 0; setNextCursor(undefined); setKeyListState('failed'); }
          setKeyError(t('credentials.paginationStalled'));
          return;
        }
        collected = page.values;
        next = page.nextCursor;
        cursor = next;
        loadedPages += 1;
        if (!cursor) break;
      }
      keyRequest.current = undefined;
      loadedKeyPages.current = loadedPages;
      setValues(collected); setNextCursor(next); setKeyListState(next ? 'more' : 'complete'); setKeyError('');
    }
    catch (reason) {
      if (!ownsKeyRequest(request) || request.controller.signal.aborted) return;
      keyRequest.current = undefined;
      if (!preservePages) { loadedKeyPages.current = 0; setKeyListState('failed'); }
      setKeyError(reason instanceof ApiError && reason.status === 403 ? `${t('credentials.listPermission')} ${messageOf(reason, t('credentials.listPermission'))}` : messageOf(reason, t('common.requestFailed')));
    } finally {
      finishKeyRequest(request);
    }
  };
  useEffect(() => {
    secretRequest.current?.abort(); secretRequest.current = undefined; secretOperation.current = undefined; secretRef.current = undefined;
    pendingWrites.current.clear();
    clearPendingKeyRefresh(); editLocks.current.clear(); setEditActions({}); loadedKeyPages.current = 0; editorGeneration.current += 1; routingBaseline.current = undefined; scopeGeneration.current += 1; setValues([]); setRoutes([]); setRoutingDraft(undefined);
    setAliasDrafts({}); setPolicyErrors({}); setLimitSnapshots({}); setGranting(undefined); setGrant(undefined); setBusy('');
    setPolicyDrafts({}); setCreateCredentialDraft(undefined); setCreatePrincipalOverride(''); setNewRouteIds([]); setNewRouteGroupIds([]); setGroupFilter('all'); setSearch(''); setNextCursor(undefined); setKeyListState('initial-loading'); setKeyError(''); setRouteError(''); setSecret(undefined); setMessage(''); setError(''); setEditError(''); setListNotice(''); setWriteDenied(''); setEditNotice('');
    void loadRoutes(token, tenant, scopeGeneration.current);
    setCreationSource('all');
    return () => { clearPendingKeyRefresh(); keyRequest.current?.controller.abort(); routeRequest.current?.controller.abort(); secretRequest.current?.abort(); };
  }, [token, tenant, writeTenant]);
  useEffect(() => {
    clearPendingKeyRefresh();
    loadedKeyPages.current = 0;
    setValues([]); setNextCursor(undefined); setKeyListState('initial-loading');
    setSelectedKeys([]);
    keyRequest.current?.controller.abort();
    const timer = window.setTimeout(() => void load(), search.trim() ? 250 : 0);
    return () => { window.clearTimeout(timer); clearPendingKeyRefresh(); keyRequest.current?.controller.abort(); };
  }, [token, tenant, writeTenant, search, serverStatus, creationSource]);
  useEffect(() => { setSelectedKeys([]); }, [groupFilter]);
  const loadMore = async () => {
    if (!canLoadMoreKeys(keyListState, Boolean(nextCursor), Boolean(keyRequest.current)) || !nextCursor || !token) return;
    const cursor = nextCursor;
    const request = startKeyRequest('loading-more');
    setKeyError('');
    try {
      const keyRows = await apiRead<KeyView[]>(keyListPath(request.query.tenant, cursor, { search: request.query.search, status: request.query.status, source: request.query.source }), request.query.token, { signal: request.controller.signal });
      if (!ownsKeyRequest(request) || request.controller.signal.aborted) return;
      const page = applyKeyPage(values, keyRows, cursor);
      keyRequest.current = undefined;
      if (!page.ok) {
        setNextCursor(undefined); setKeyListState('failed'); setKeyError(t('credentials.paginationStalled'));
        return;
      }
      loadedKeyPages.current += 1;
      setValues(page.values); setNextCursor(page.nextCursor); setKeyListState(page.nextCursor ? 'more' : 'complete');
    } catch (reason) {
      if (!ownsKeyRequest(request) || request.controller.signal.aborted) return;
      keyRequest.current = undefined;
      setKeyListState('failed'); setKeyError(reason instanceof ApiError && reason.status === 403 ? `${t('credentials.listPermission')} ${messageOf(reason, t('credentials.listPermission'))}` : messageOf(reason, t('common.requestFailed')));
    } finally {
      finishKeyRequest(request);
    }
  };
  const nonStatusFilteredValues = values.filter((value) => {
    if (groupFilter === 'all' || !writeTenant) return true;
    const memberships = credentialGroups.groups.filter((group) => group.member_ids.includes(value.key_id));
    return groupFilter === 'unassigned' ? memberships.length === 0 : memberships.some((group) => group.id === groupFilter);
  });
  const filteredValues = nonStatusFilteredValues;
  const filtersApplied = Boolean(search.trim()) || serverStatus !== 'all' || groupFilter !== 'all';
  const loadingKeys = keyListState === 'initial-loading' || keyListState === 'loading-more';
  const canLoadMore = canLoadMoreKeys(keyListState, Boolean(nextCursor), Boolean(keyRequest.current));
  const listPresentation = credentialListPresentation(keyListState, filtersApplied);
  const canReadLimits = canReadCredentialLimits(token);
  const canWrite = canWriteCredential(writeTenant) && !writeDenied;
  const writeMutationFailure = (reason: unknown) => {
    if (reason instanceof ApiError && reason.status === 403) {
      const detail = messageOf(reason, '');
      const message = detail ? `${t('credentials.writePermission')} ${detail}` : t('credentials.writePermission');
      setWriteDenied(message);
      return message;
    }
    return messageOf(reason, t('common.requestFailed'));
  };
  const canManage = (value: KeyView) => canWrite && value.tenant_external_id === writeTenant;
  const deleteKeys = async (keyIds: string[]) => {
    const deletableKeyIds = keyIds.filter(id => !editLocks.current.has(id));
    if (!canWrite || deleteLock.current || !deletableKeyIds.length || deletableKeyIds.length > 100 || deletableKeyIds.some(id => !values.some(value => value.key_id === id && canManage(value)))) return;
    const operationScope = renderScope.current.generation;
    const current = () => renderScope.current.generation === operationScope;
    deleteLock.current = true;
    try {
      if (!await confirm(t('credentials.deleteConfirmation', { count: formatNumber(deletableKeyIds.length, locale), tenant: writeTenant === 'default' ? t('operator.defaultTenant') : writeTenant })) || !current()) return;
      setBusy('delete-credentials'); setError(''); setMessage('');
      const result = await api<{ deleted_key_ids: string[] }>('/internal/v1/keys/delete', token, { method: 'POST', body: JSON.stringify({ tenant_external_id: writeTenant, key_ids: deletableKeyIds }) });
      if (!current()) return;
      setSelectedKeys([]); closeWorkspace();
      await load(true);
      if (current()) setMessage(t('credentials.deleted', { count: formatNumber(result.deleted_key_ids.length, locale) }));
    } catch (reason) {
      if (current()) setError(writeMutationFailure(reason));
    } finally {
      deleteLock.current = false;
      if (current()) setBusy('');
    }
  };
  const beginSecretOperation = () => {
    if (secretOperation.current || secretRef.current) return undefined;
    const operation = Symbol('credential-secret-operation');
    secretOperation.current = operation;
    return operation;
  };
  const finishSecretOperation = (operation: symbol) => {
    if (secretOperation.current !== operation) return;
    secretOperation.current = undefined;
    setBusy('');
  };
  const showSecret = (next: { value: string; kind: 'issued' | 'revealed'; alias?: string; displayId: string }) => {
    // Update the ref synchronously so another submit in the same browser task
    // cannot replace plaintext before React commits the state update.
    const scoped = { ...next, scopeGeneration: renderScope.current.generation };
    secretRef.current = scoped;
    closeWorkspace();
    setSecret(scoped);
  };
  const dismissSecret = () => {
    secretRef.current = undefined;
    setSecret(undefined);
  };
  const rotateCredential = async (value: KeyView) => {
    if (!canManage(value) || (value.status ?? 'active') !== 'active') return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    setBusy(`rotate-${value.key_id}`); setError(''); setMessage('');
    const controller = new AbortController();
    secretRequest.current?.abort();
    secretRequest.current = controller;
    try {
      if (!await confirm(`${t('credentials.rotate')} · ${value.alias}\n${t('credentials.rotateEffect')}`)) return;
      if (!ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
      const result = await api<{ key: string }>(`/internal/v1/keys/${value.key_id}/rotate`, operationToken, { ...secretResponseRequestPolicy, method: 'POST', headers: { 'Idempotency-Key': crypto.randomUUID() }, signal: controller.signal });
      if (!ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
      showSecret({ value: result.key, kind: 'issued', alias: value.alias, displayId: crypto.randomUUID() });
      setMessage(t('credentials.rotated', { alias: value.alias })); await load(true);
    } catch (reason) {
      if (!controller.signal.aborted && ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) setError(writeMutationFailure(reason));
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) finishSecretOperation(operation);
    }
  };
  useEffect(() => {
    if (visibleSecret?.kind === 'revealed' && !filteredValues.some(row => row.key_id === visibleSecret.displayId && row.status === 'active' && row.credential_copy_available)) dismissSecret();
  }, [visibleSecret, filteredValues]);
  const copyCredential = async (value: KeyView) => {
    if (!canManage(value) || value.status !== 'active' || !value.credential_copy_available) return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    setBusy(`copy-${value.key_id}`); setError(''); setMessage('');
    const controller = new AbortController();
    secretRequest.current?.abort();
    secretRequest.current = controller;
    try {
      const result = await api<{ key_id: string; credential_generation: number; key: string }>(`/internal/v1/keys/${value.key_id}/copy`, operationToken, {
        ...secretResponseRequestPolicy, method: 'POST', signal: controller.signal,
      });
      if (!ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
      if (result.key_id !== value.key_id || result.credential_generation !== value.credential_generation) throw new Error(t('common.requestFailed'));
      try {
        await navigator.clipboard.writeText(result.key);
        return true;
      } catch {
        if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) {
          showSecret({ value: result.key, kind: 'revealed', displayId: value.key_id });
        }
      }
    } catch (reason) {
      if (!controller.signal.aborted && ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) {
        if (reason instanceof ApiError && reason.status === 403) setWriteDenied(t('credentials.copyPermission'));
        setError(reason instanceof ApiError && reason.status === 401 ? t('credentials.copySignIn') : reason instanceof ApiError && reason.status === 403
          ? t('credentials.copyPermission')
          : reason instanceof ApiError && reason.status === 404
            ? t('credentials.copyNeedsOriginal')
            : messageOf(reason, t('common.requestFailed')));
      }
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) finishSecretOperation(operation);
    }
  };
  const routeOptions = routes.filter((route) => route.tenant_external_id === writeTenant);
  const routeGroupOptions = routeGroups.groups;
  const openCredentialEditor = async (value: KeyView) => {
    if (editLocks.current.has(value.key_id)) return;
    setError(''); setEditError(''); setMessage(''); setEditNotice(''); setListNotice('');
    activateEditor('edit', value.key_id);
    setRoutingDraft(undefined); routingBaseline.current = undefined; setPolicyErrors({});
    setAliasDrafts(drafts => drafts[value.key_id] === undefined ? { ...drafts, [value.key_id]: value.alias } : drafts);
    const generation = editorGeneration.current;
    const operationToken = token; const operationTenant = tenant;
    try {
      const routing = await api<CredentialRoutingView>(`/internal/v1/keys/${value.key_id}/routing${queryForTenant(operationTenant)}`, operationToken);
      if (scopeRef.current.token !== operationToken || scopeRef.current.tenant !== operationTenant || editorGeneration.current !== generation) return;
      routingBaseline.current = routing;
      setRoutingDraft(routing);
    } catch (reason) { if (scopeRef.current.token === operationToken && scopeRef.current.tenant === operationTenant && editorGeneration.current === generation) setEditError(messageOf(reason, t('common.requestFailed'))); }
  };
  const editSectionLabel = (section: CredentialEditSection) => section === 'alias' ? t('credentials.editSectionAlias') : section === 'policy' ? t('credentials.editSectionPolicy') : t('credentials.editSectionRouting');
  const saveCredentialEdit = async (value: KeyView) => {
    if (editLocks.current.has(value.key_id) || !canManage(value)) return;
    const alias = aliasDrafts[value.key_id] ?? value.alias;
    if (!credentialAliasReady(alias)) { setEditError(t('credentials.editAliasRequired')); return; }
    const policy = policyDrafts[value.key_id] ?? value.policy;
    const generation = editorGeneration.current;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant;
    const operationScope = renderScope.current.generation;
    const sameScope = () => renderScope.current.generation === operationScope && scopeRef.current.token === operationToken
      && scopeRef.current.tenant === operationTenant && scopeRef.current.writeTenant === operationWriteTenant;
    const current = () => sameScope() && editorGeneration.current === generation;
    const operations = credentialEditOperations(
      { alias: value.alias, policy: value.policy, routing: routingBaseline.current },
      { alias, policy, routing: routingDraft },
      operationWriteTenant,
    );
    if (operations.some(operation => operation.section === 'policy') && policyFormSchema) {
      const validation = validator.validateFormData(policy, policyFormSchema as RJSFSchema);
      if (validation.errors.length > 0) {
        setPolicyErrors({ [value.key_id]: validation.errorSchema ?? {} });
        setEditError(t('credentials.editCheckFields'));
        return;
      }
    }
    if (operations.length === 0) { setEditNotice(t('credentials.editNoChanges')); return; }
    const operation = Symbol('credential-edit-save');
    editLocks.current.set(value.key_id, operation);
    setSelectedKeys(current => current.filter(id => id !== value.key_id));
    setEditActions(currentActions => ({ ...currentActions, [value.key_id]: operations[0].section }));
    setEditError(''); setMessage(''); setEditNotice(''); setListNotice('');
    let failedSection: CredentialEditSection = operations[0].section;
    let wrote = false;
    try {
      for (const edit of operations) {
        if (!sameScope()) return;
        failedSection = edit.section;
        setEditActions(currentActions => ({ ...currentActions, [value.key_id]: edit.section }));
        await api(`/internal/v1/keys/${value.key_id}/${edit.suffix}`, operationToken, { method: edit.method, body: JSON.stringify(edit.body) });
        wrote = true;
      }
      if (!sameScope()) return;
      setPolicyDrafts(drafts => {
        const { [value.key_id]: _savedDraft, ...remaining } = drafts;
        return remaining;
      });
      setAliasDrafts(drafts => {
        const { [value.key_id]: _savedDraft, ...remaining } = drafts;
        return remaining;
      });
      if (current()) {
        setMessage(t('credentials.editSaved', { alias: alias.trim() }));
        closeWorkspace();
      }
      await load(true);
    } catch (reason) {
      if (!sameScope()) return;
      const reasonText = reason instanceof ApiError && reason.status === 409 ? formJourneyCopy(locale).concurrentDraftPreserved : writeMutationFailure(reason);
      const failure = `${t(wrote ? 'credentials.editPartialFailed' : 'credentials.editSectionFailed', { section: editSectionLabel(failedSection) })} ${reasonText}`;
      if (!current()) {
        if (wrote) {
          setListNotice(failure);
          await load(true);
        }
        return;
      }
      setEditError(failure);
      if (wrote) await load(true);
    } finally {
      if (editLocks.current.get(value.key_id) === operation) {
        editLocks.current.delete(value.key_id);
        if (sameScope()) setEditActions(currentActions => {
          const { [value.key_id]: _finished, ...remaining } = currentActions;
          return remaining;
        });
      }
    }
  };
  const editorOperationToken = token;
  const editorOperationTenant = tenant;
  const editorOperationWriteTenant = writeTenant;
  const editorOperationScope = renderScope.current.generation;
  const editorOperationGeneration = editorGeneration.current;
  const grant = granting && activeCredential?.account_id
    ? grantDraft?.keyId === granting && grantDraft.accountId === activeCredential.account_id
      ? grantDraft
      : { keyId: granting, accountId: activeCredential.account_id, amount: '', source: '' }
    : undefined;
  const normalized = grant && grantAmount(grant.amount);
  const grantIdentity = grant && normalized && grant.source.trim()
    ? credentialDraftIdentity(['grant', editorOperationScope, { keyId: grant.keyId, accountId: grant.accountId, amount: normalized, source: grant.source.trim() }])
    : undefined;
  const pendingGrant = grantIdentity && pendingWrites.current.get(grantIdentity);
  const grantDisabled = !grantIdentity || Boolean(busy) || !activeCredential || !canManage(activeCredential) || activeCredential.status === 'revoked';
  const submitGrant = async (value: KeyView, asNew = false) => {
    if (!grant || !grantIdentity || grantDisabled || (asNew && !pendingGrant)
      || value.key_id !== grant.keyId || value.account_id !== grant.accountId) return;
    const amount = grant.amount.trim(), source = grant.source.trim();
    const sameScope = () => ownsSecretScope(token, tenant, writeTenant, editorOperationScope);
    const sameEditor = () => sameScope() && editorGeneration.current === editorOperationGeneration;
    const details = `${t('credentials.grantFor', { alias: value.alias })}\n${t('credentials.grantAmount')}: ${amount} ${value.currency}\n${t('credentials.grantSource')}: ${source}`;
    const prompt = asNew ? `${t('credentials.newGrant')}\n${t('credentials.newGrantWarning')}\n${details}`
      : pendingGrant ? `${t('credentials.retryGrant')}\n${details}` : details;
    if (!await confirm(prompt) || !sameEditor() || pendingWrites.current.get(grantIdentity) !== pendingGrant) return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const controller = new AbortController();
    secretRequest.current = controller;
    setBusy(`grant-${value.key_id}`); setError(''); setMessage('');
    let attempt: ReturnType<typeof writeAttempt> | undefined;
    try {
      attempt = writeAttempt(grantIdentity, asNew);
      const receipt = await postCredentialWrite<{ granted: string }>(
        `/internal/v1/accounts/${grant.accountId}/grants`, token, { amount, source }, attempt.key, controller,
      );
      if (controller.signal.aborted || !sameScope()) return;
      if (typeof receipt?.granted !== 'string' || grantAmount(receipt.granted) !== normalized) {
        throw new TypeError('Unconfirmed credit grant');
      }
      pendingWrites.current.delete(attempt.draft);
      if (sameEditor()) {
        setGranting(undefined); setGrant(undefined); setMessage(t('credentials.granted'));
      }
      void load(true);
    } catch (reason) {
      const timedOut = controller.signal.reason?.name === 'TimeoutError';
      if (!sameScope() || (controller.signal.aborted && !timedOut)) return;
      if (attempt && (timedOut || unconfirmedCredentialWrite(reason))) {
        pendingWrites.current.set(attempt.draft, attempt.key);
        if (sameEditor()) setError(t('credentials.grantUnconfirmed'));
        void load(true);
      } else if (sameEditor()) setError(messageOf(reason, t('common.requestFailed')));
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (sameScope()) finishSecretOperation(operation);
    }
  };
  const journeyError = workspace?.kind === 'edit' ? editError : workspace?.kind === 'create' ? '' : error;
  const selectedDeletableKeys = selectedKeys.filter(id => !editActions[id] && !editLocks.current.has(id));
  const credentialEditor = (value: KeyView) => <div ref={activeEditorRegion} className="credential-active-editor">
          {editingEdit === value.key_id && <div className="inline-editor form-panel credential-edit-panel"><h3>{t('credentials.editTitle', { alias: value.alias })}</h3>
            <Field label={t('schema.Credential alias')} required validationState={credentialAliasReady(aliasDrafts[value.key_id] ?? value.alias) ? 'none' : 'error'} validationMessage={credentialAliasReady(aliasDrafts[value.key_id] ?? value.alias) ? undefined : t('credentials.editAliasRequired')}>
              <Input value={aliasDrafts[value.key_id] ?? value.alias} maxLength={200} onChange={(event) => setAliasDrafts(drafts => ({ ...drafts, [value.key_id]: event.target.value }))} />
            </Field>
            <ClientCredentialValueEditor key={`${token}\0${tenant}\0${value.key_id}\0${value.credential_generation}`} value={value} token={token} tenant={writeTenant ?? ''} disabled={!canManage(value) || Boolean(busy) || Boolean(editActions[value.key_id])} onSaved={async () => {
              if (renderScope.current.generation !== editorOperationScope || scopeRef.current.token !== editorOperationToken
                || scopeRef.current.tenant !== editorOperationTenant || scopeRef.current.writeTenant !== editorOperationWriteTenant
                || editorGeneration.current !== editorOperationGeneration) return;
              setMessage(t('credentials.valueSaved'));
              await load(true);
            }} />
            {policyFormSchema && <section className="credential-edit-section" aria-label={t('credentials.editPolicy')}><h4>{t('credentials.editPolicy')}</h4><CredentialPolicySummary policy={value.policy} currency={value.currency} /><Form key={value.key_id} schema={localizeSchema(policyFormSchema as RJSFSchema, locale)} formData={policyDrafts[value.key_id] ?? value.policy} onChange={({ formData }) => { setPolicyDrafts(current => ({ ...current, [value.key_id]: formData })); setPolicyErrors(current => { const { [value.key_id]: _cleared, ...remaining } = current; return remaining; }); }} uiSchema={credentialPolicyUiSchema} fields={credentialFormFields} validator={validator} templates={credentialFormTemplates} widgets={fluentFormWidgets} extraErrors={policyErrors[value.key_id]}><></></Form></section>}
            <section className="credential-edit-section routing-editor" aria-label={t('credentials.routing')}><h4>{t('credentials.routing')}</h4><p className="muted">{t('credentials.routingHint')}</p>
              {routingDraft ? <>
                <CredentialRouteAuthorization token={token} tenant={writeTenant} routes={routeOptions} routesLoading={routesLoading} routesError={routeError} onRetryRoutes={() => void loadRoutes(token, tenant, scopeGeneration.current)} groups={routeGroupOptions} routeIds={routingDraft.route_ids} groupIds={routingDraft.route_group_ids} onRoutes={route_ids => setRoutingDraft({ ...routingDraft, route_ids })} onGroups={route_group_ids => setRoutingDraft({ ...routingDraft, route_group_ids })} />
                {routingDraft.effective_route_ids.length > 0 && <small className="field-hint">{t('credentials.effectiveRoutes', { count: formatNumber(routingDraft.effective_route_ids.length, locale) })}</small>}
              </> : <LoadingState label={t('common.loading')} variant="detail" />}
            </section>
            {editNotice && <p className="muted" role="status">{editNotice}</p>}
            <div className="journey-actions"><Button appearance="primary" type="button" disabled={!canWrite || Boolean(editActions[value.key_id]) || !credentialAliasReady(aliasDrafts[value.key_id] ?? value.alias)} onClick={() => void saveCredentialEdit(value)}>{t('common.save')}</Button></div>
          </div>}
          {workspace?.kind === 'limits' && (limitSnapshots[value.key_id] ? <LimitSnapshot value={limitSnapshots[value.key_id]} enforcementMode={value.policy.enforcement_mode} /> : <><LoadingProgress active label={t('common.loading')} level="page" /><LoadingState label={t('common.loading')} variant="detail" /></>)}
          {grant && <div className="inline-editor form-panel">
            <h3>{t('credentials.grantFor', { alias: value.alias })}</h3>
            <Field label={<>{t('credentials.grantAmount')} ({value.currency})</>}><Input inputMode="decimal" disabled={Boolean(busy)} value={grant.amount} onChange={(event) => setGrant({ ...grant, amount: event.target.value })} /></Field>
            <Field label={t('credentials.grantSource')}><Input disabled={Boolean(busy)} value={grant.source} onChange={(event) => setGrant({ ...grant, source: event.target.value })} /></Field>
            <div className="journey-actions">
              <Button appearance="primary" type="button" disabled={grantDisabled} onClick={() => void submitGrant(value)}>{t(pendingGrant ? 'credentials.retryGrant' : 'credentials.confirmGrant')}</Button>
              {pendingGrant && <Button type="button" disabled={grantDisabled} onClick={() => void submitGrant(value, true)}>{t('credentials.newGrant')}</Button>}
            </div>
          </div>}
  </div>;
  return <>{confirmationDialog}<WriteScopeNotice tenant={writeTenant} />{visibleSecret?.kind === 'issued' && <div ref={secretPriority} tabIndex={-1} className="credential-secret-priority"><IssuedCredential key={visibleSecret.displayId} value={visibleSecret.value} filename="client-credential.txt" onDismiss={dismissSecret} message={t('credentials.issued')} /></div>}<section className="management-layout">
    <article className="panel"><div className="panel-title"><div><h2>{t('credentials.title')}</h2><p className="muted">{t('credentials.description')}</p></div><label>{t('request.status')}<Select aria-label={t('request.status')} value={serverStatus} onChange={event => setServerStatus(event.target.value)}><option value="active">{enumLabel(t, 'status', 'active')}</option><option value="all">{t('common.all')}</option><option value="suspended">{enumLabel(t, 'status', 'suspended')}</option><option value="revoked">{enumLabel(t, 'status', 'revoked')}</option></Select></label></div>
      <div className="credential-list-controls"><Field label={t('credentials.search')}><Input type="search" maxLength={200} value={search} onChange={(event) => setSearch(event.target.value)} placeholder={t('credentials.searchPlaceholder')} /></Field>{writeTenant && <Field label={t('credentials.groupFilter')}><Select value={groupFilter} onChange={(event) => setGroupFilter(event.target.value)}><option value="all">{t('common.all')}</option><option value="unassigned">{t('credentials.ungrouped')}</option>{credentialGroups.groups.map((group) => <option key={group.id} value={group.id}>{group.name}</option>)}</Select></Field>}<Field label={t('credentials.source')}><Select value={creationSource} onChange={event => setCreationSource(event.target.value)}><option value="manual">{t('credentials.sourceManual')}</option><option value="api">{t('credentials.sourceApi')}</option><option value="unknown">{t('credentials.sourceUnknown')}</option><option value="all">{t('common.all')}</option></Select></Field></div>
      {canWrite && <div className="row-actions"><Button appearance="subtle" disabled={Boolean(busy) || Boolean(visibleSecret) || !filteredValues.some(value => canManage(value) && !editActions[value.key_id])} onClick={() => setSelectedKeys(filteredValues.filter(value => canManage(value) && !editActions[value.key_id]).slice(-100).map(value => value.key_id))}>{t('credentials.selectPage')}</Button><Button appearance="subtle" disabled={Boolean(busy) || !selectedKeys.length} onClick={() => setSelectedKeys([])}>{t('credentials.clearSelection')}</Button><Button appearance="secondary" disabled={Boolean(busy) || Boolean(visibleSecret) || !selectedDeletableKeys.length} onClick={() => void deleteKeys(selectedDeletableKeys)}>{t(busy === 'delete-credentials' ? 'credentials.deleting' : 'credentials.deleteSelected', { count: formatNumber(selectedDeletableKeys.length, locale) })}</Button><span className="muted">{t('credentials.selectionHint')}</span></div>}
      <LoadingProgress active={loadingKeys} label={t('credentials.loadingList')} level="page" />
      <div className="credential-list-summary" role={listPresentation === 'loading' ? undefined : 'status'}>{listPresentation === 'loading' ? <LoadingState label={t('credentials.loadingList')} variant="inline" /> : listPresentation === 'loading-more' ? t('credentials.loadingMore', { count: formatNumber(values.length, locale) }) : listPresentation === 'failed' ? t('credentials.loadFailed', { count: formatNumber(values.length, locale) }) : listPresentation === 'filtered' ? t('credentials.filteredLoaded', { shown: formatNumber(filteredValues.length, locale), loaded: formatNumber(values.length, locale) }) : listPresentation === 'more' ? t('credentials.loadedMore', { count: formatNumber(values.length, locale) }) : t('credentials.loadedComplete', { count: formatNumber(values.length, locale) })}</div>
      {keyError && <Notice>{keyError}</Notice>}{routeError && <Notice>{routeError}</Notice>}{workspace?.kind !== 'create' && error && <Notice>{error}</Notice>}{listNotice && <Notice>{listNotice}</Notice>}{credentialGroups.error && <Notice>{credentialGroups.error}</Notice>}{routeGroups.error && <Notice>{routeGroups.error}</Notice>}{message && !workspace && <div ref={credentialSuccess} tabIndex={-1} className="notice success" role="status">{message}</div>}
      <div className="account-list credential-compact-list">{filteredValues.length === 0 && (loadingKeys ? <LoadingState label={t('credentials.loadingList')} variant="list" /> : keyListState === 'failed' ? <div className="empty">{t('credentials.loadFailed', { count: formatNumber(values.length, locale) })}</div> : <ResourceListStatusEmpty totalCount={values.length} normalLabel={t('status.active')} empty={values.length === 0 ? t('credentials.empty') : t('credentials.noFilterResults')} />)}{filteredValues.map((value) => {
        const memberships = credentialGroups.groups.filter((group) => group.member_ids.includes(value.key_id));
        const budget = credentialBudgetPresentation(value, locale, t);
        const technicalDetails = [
          t('credentials.identifierHint', { id: value.key_id }),
          t('credentials.principalHint', { principal: value.principal_external_id ?? t('common.unknownPrincipal') }),
          !tenant ? t('credentials.tenantHint', { tenant: value.tenant_external_id ?? '—' }) : '',
        ].filter(Boolean).join('\n');
        return <div className="managed-resource credential-compact-row" role="group" aria-label={value.alias} key={value.key_id}><div className="managed-resource-header">{canManage(value) && <Checkbox aria-label={t('credentials.selectCredential', { alias: value.alias })} checked={selectedKeys.includes(value.key_id)} disabled={Boolean(busy) || Boolean(visibleSecret) || Boolean(editActions[value.key_id]) || (!selectedKeys.includes(value.key_id) && selectedKeys.length >= 100)} onChange={(_, data) => setSelectedKeys(current => data.checked ? [...new Set([...current, value.key_id])] : current.filter(id => id !== value.key_id))} />}<div className="credential-row-identity"><b title={`${value.alias}\n${technicalDetails}`}>{value.alias}</b><div className="credential-row-summary"><span className="credential-budget" title={budget.title}>{budget.text}</span>{!tenant && <span className="credential-group-summary">{t('credentials.tenant')}: {value.tenant_external_id ?? '—'}</span>}{memberships.length > 0 && <span className="credential-group-summary" title={memberships.map((group) => group.name).join('\n')}>{t('credentials.groupCount', { count: memberships.length })}</span>}</div></div><div className="account-meta"><span className={`status ${value.status === 'active' ? 'ok' : value.status === 'revoked' ? 'bad' : 'pending'}`}>{enumLabel(t, 'status', value.status ?? 'active')}</span><span className="credential-generation">{t('providers.generation')} {formatNumber(value.credential_generation, locale)}</span></div></div>
          <div className="credential-row-actions">
            <CredentialCopyAction key={`${renderScope.current.generation}:${value.credential_generation}:${value.status}`} value={value} canCopy={canManage(value) && !editActions[value.key_id]} busy={busy === `copy-${value.key_id}`} secretVisible={Boolean(visibleSecret || busy)} t={t} onCopy={copyCredential}
              manual={visibleSecret?.kind === 'revealed' && visibleSecret.displayId === value.key_id ? visibleSecret.value : undefined} dismiss={dismissSecret} />
            {canManage(value) && <Button appearance="secondary" type="button" disabled={Boolean(busy || visibleSecret || editActions[value.key_id]) || value.status !== 'active'} onClick={() => void rotateCredential(value)}>{t('credentials.rotate')}</Button>}
          <RowActions disabled={Boolean(busy) || Boolean(visibleSecret)} actions={[
            { id: 'edit', label: t('credentials.edit'), disabled: !canWrite || value.status === 'revoked' || Boolean(editActions[value.key_id]), description: value.status === 'revoked' ? t('credentials.copyRevoked') : undefined, onSelect: () => void openCredentialEditor(value) },
            { id: 'limits', label: t('credentials.viewLimits'), disabled: !canReadLimits, onSelect: async () => {
              activateEditor('limits', value.key_id); const generation = editorGeneration.current;
              try { const snapshot = await api<KeyLimitSnapshot>(`/internal/v1/keys/${value.key_id}/limits`, token); if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || editorGeneration.current !== generation) return; setLimitSnapshots(current => ({ ...current, [value.key_id]: snapshot })); }
              catch (reason) { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && editorGeneration.current === generation) setEditError(messageOf(reason, t('common.requestFailed'))); }
            } },
            { id: 'grant', label: t('credentials.grant'), disabled: !canWrite || Boolean(editActions[value.key_id]) || !value.account_id || value.status === 'revoked', description: !value.account_id ? t('credentials.accountMissing') : undefined, onSelect: () => { setError(''); setMessage(''); setGranting(value.key_id); } },
            ...(value.status === 'revoked' ? [] : [{ id: 'status', label: value.status === 'active' ? t('credentials.suspend') : t('credentials.resume'), disabled: !canWrite || Boolean(editActions[value.key_id]), onSelect: async () => {
              const nextStatus = value.status === 'active' ? 'suspended' : 'active';
              try { await api(`/internal/v1/keys/${value.key_id}/status`, token, { method: 'PATCH', body: JSON.stringify({ status: nextStatus }) }); if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant) return; setMessage(t(nextStatus === 'active' ? 'credentials.resumed' : 'credentials.suspended', { alias: value.alias })); await load(true); }
              catch (reason) { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant) setError(writeMutationFailure(reason)); }
            } }]),
            { id: 'delete', label: t('credentials.delete'), disabled: !canManage(value) || Boolean(editActions[value.key_id]), onSelect: () => deleteKeys([value.key_id]) },
          ]} /></div>
        </div>})}</div>{keyListState === 'failed' ? <div className="load-more"><button type="button" className="secondary" onClick={() => void load()}>{t('credentials.retryLoad')}</button></div> : nextCursor && (keyListState === 'more' || keyListState === 'loading-more') && <div className="load-more"><button type="button" className="secondary" disabled={!canLoadMore} onClick={() => void loadMore()}>{loadingKeys ? t('common.loading') : t('credentials.loadMore')}</button></div>}</article>
    <CreateJourney title={activeCredential ? `${t('credentials.title')} · ${activeCredential.alias}` : t('credentials.createTitle')} description={formJourneyCopy(locale).credentialFlowHint} open={Boolean(workspace)} busy={Boolean(visibleSecret) || (Boolean(busy) && workspace?.kind !== 'edit')} closeLabel={workspace?.kind === 'edit' ? t('common.back') : undefined} closePlacement={workspace?.kind === 'edit' ? 'start' : 'end'} onOpenChange={(open) => {
      if (open) {
        editorGeneration.current += 1;
        setCreateAuthorizationScope(renderScope.current.generation);
        setWorkspace({ kind: 'create' });
      } else { closeWorkspace(); setEditNotice(''); }
    }}>
      {(journeyError || routeError || routeGroups.error) && <Notice>{journeyError || routeError || routeGroups.error}</Notice>}
      {message && workspace && <div className="notice success" role="status">{message}</div>}
      {activeCredential && credentialEditor(activeCredential)}
      <div hidden={workspace?.kind !== 'create'} inert={busy === 'create-credential'}>
      {createFormSchema ? <Form key={`${tenant}-${writeTenant}`} schema={localizeSchema(createFormSchema as RJSFSchema, locale)} formData={createCredentialDraft} onChange={({ formData }) => setCreateCredentialDraft(formData)} uiSchema={{ ...credentialCreateUiSchema, alias: { 'ui:help': t('credentials.aliasHelp') } }} formContext={{ principalField, authorizationFields: createAuthorizationScope === renderScope.current.generation && <FormSection title={formJourneyCopy(locale).access} description={t('credentials.createRoutingHint')}><CredentialRouteAuthorization token={token} tenant={writeTenant} routes={routeOptions} routesLoading={routesLoading} routesError={routeError} onRetryRoutes={() => void loadRoutes(token, tenant, scopeGeneration.current)} groups={routeGroupOptions} routeIds={newRouteIds} groupIds={newRouteGroupIds} onRoutes={setNewRouteIds} onGroups={setNewRouteGroupIds} /></FormSection> }} fields={credentialFormFields} validator={validator} widgets={fluentFormWidgets} templates={credentialFormTemplates} onSubmit={async ({ formData }) => {
        if (!canWrite || busy || workspace?.kind !== 'create') return;
        const operation = beginSecretOperation();
        if (!operation) return;
        const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
        setBusy('create-credential'); setError(''); setMessage('');
        const controller = new AbortController();
        secretRequest.current?.abort();
        secretRequest.current = controller;
        const { signal } = controller;
        let attempt: ReturnType<typeof writeAttempt> | undefined;
        try {
          const payload = { ...formData, tenant_external_id: operationWriteTenant, principal_external_id: credentialCreatePrincipal(formData?.alias, createPrincipalOverride), creation_source: 'manual', route_ids: newRouteIds, route_group_ids: newRouteGroupIds };
          attempt = writeAttempt(credentialDraftIdentity(['create', payload]));
          const created = await postCredentialWrite<{ key: string; key_id: string }>(
            '/internal/v1/keys', operationToken, payload, attempt.key, controller, secretResponseRequestPolicy,
          );
          if (signal.aborted || !ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
          if (typeof created?.key !== 'string' || !created.key.trim() || typeof created.key_id !== 'string' || !created.key_id.trim()) {
            throw new TypeError('Incomplete credential response');
          }
          pendingWrites.current.delete(attempt.draft);
          setCreateCredentialDraft(undefined); setCreatePrincipalOverride(''); setNewRouteIds([]); setNewRouteGroupIds([]); showSecret({ value: created.key, kind: 'issued', displayId: crypto.randomUUID() });
          setMessage(t(newRouteIds.length || newRouteGroupIds.length ? 'credentials.created' : 'credentials.createdNoRoutes'));
          void load(true);
        } catch (reason) {
          const timedOut = signal.reason?.name === 'TimeoutError';
          if ((signal.aborted && !timedOut) || !ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
          if (timedOut || unconfirmedCredentialWrite(reason)) {
            if (attempt) pendingWrites.current.set(attempt.draft, attempt.key);
            setError(`${t(timedOut ? 'credentials.createTimeout' : 'credentials.createUnconfirmed')} ${t('credentials.createRetry')}`);
            void load(true);
          } else {
            setError(reason instanceof ApiError && reason.status === 401 ? t('operator.sessionExpired') : writeMutationFailure(reason));
          }
        } finally {
          if (secretRequest.current === controller) secretRequest.current = undefined;
          if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) finishSecretOperation(operation);
        }
      }}>
        {workspace?.kind === 'create' && error && <Notice>{error}</Notice>}
        <div className="journey-actions"><p>{newRouteIds.length || newRouteGroupIds.length ? t('credentials.createRoutingHint') : formJourneyCopy(locale).draftNoRoutes}</p><Button appearance="primary" type="submit" disabled={!canWrite || Boolean(busy) || Boolean(visibleSecret)}>{busy === 'create-credential' ? t('credentials.creating') : t('credentials.create')}</Button></div>
      </Form> : <div className="empty">{t('providers.schemaMissing')}</div>}
      </div>
    </CreateJourney>
  </section>{writeTenant && <section className="credential-group-workspace"><Disclosure title={t('groups.credential.title')}><GroupManager kind="credential" token={token} tenant={writeTenant} groups={credentialGroups.groups} resources={values.filter(canManage).map((value) => ({ value: value.key_id, label: value.alias, description: value.key_id }))} onChanged={credentialGroups.load} /></Disclosure></section>}</>;
}

function ServiceCredentialScopeSelector({ scopes, onChange, showError }: { scopes: string[]; onChange: (next: string[]) => void; showError: boolean }) {
  const { locale } = useI18n();
  const zh = locale === 'zh-CN';
  return <fieldset className="service-credential-scopes">
    <legend>{zh ? '权限范围' : 'Permission scopes'} <span aria-hidden="true">*</span></legend>
    <p className="muted">{zh ? '每项权限对应一类管理接口；只勾选这个集成真正需要的能力。' : 'Each permission covers one group of management APIs; grant only what this integration needs.'}</p>
    <div className="service-credential-scope-groups">
      {serviceCredentialScopeGroups.map((group) => <section key={group.id} className="service-credential-scope-group" aria-label={zh ? group.title : group.titleEn}>
        <h3>{zh ? group.title : group.titleEn}</h3>
        {group.id === serviceCredentialStatisticsGroupId && <Button appearance="secondary" type="button" onClick={() => onChange([...serviceCredentialStatisticsScopes])}>{zh ? '仅选择只读统计权限' : 'Select read-only statistics only'}</Button>}
        <div className="service-credential-scope-options">
          {group.scopes.map((scope) => <div className="service-credential-scope-option" key={scope.value}>
            <Checkbox label={<>{zh ? scope.label : scope.labelEn} <code>{scope.value}</code></>} aria-label={`${zh ? scope.label : scope.labelEn} (${scope.value})`} checked={scopes.includes(scope.value)} onChange={(_, data) => onChange(data.checked === true ? [...new Set([...scopes, scope.value])] : scopes.filter((value) => value !== scope.value))} />
            <p className="field-hint service-credential-scope-hint">{zh ? scope.hint : scope.hintEn}</p>
          </div>)}
        </div>
      </section>)}
    </div>
    {showError && <p className="field-error" role="alert">{zh ? '至少选择一项权限。' : 'Choose at least one permission scope.'}</p>}
  </fieldset>;
}

function ServiceCredentialWorkspace({ token, tenant, writeTenant = tenant, tenants = [] }: { token: string; tenant: string; writeTenant?: string; tenants?: TenantView[] }) {
  const { locale, t } = useI18n();
  const zh = locale === 'zh-CN';
  const { confirm, confirmationDialog } = useConfirmDialog([token, tenant, writeTenant]);
  const renderScope = useRef({ token, tenant, writeTenant, generation: 0 });
  if (renderScope.current.token !== token || renderScope.current.tenant !== tenant || renderScope.current.writeTenant !== writeTenant) {
    renderScope.current = { token, tenant, writeTenant, generation: renderScope.current.generation + 1 };
  }
  const [values, setValues] = useState<ServiceTokenView[]>([]);
  const [secret, setSecret] = useState<{ value: string; kind: 'issued' | 'revealed'; name?: string; copyFailedInitially?: boolean; displayId: string; scopeGeneration: number }>();
  const [busy, setBusy] = useState('');
  const [editActions, setEditActions] = useState<Record<string, true>>({});
  const editLocks = useRef(new Map<string, symbol>());
  const editGeneration = useRef(0);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [editError, setEditError] = useState('');
  const [createName, setCreateName] = useState('');
  const [createScopes, setCreateScopes] = useState<string[]>([]);
  const [createAttempted, setCreateAttempted] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const createNameInput = useRef<HTMLInputElement>(null);
  const prepareReplacement = async (value: ServiceTokenView) => {
    if ((editing || createName || createScopes.length) && !await confirm(zh ? '用原凭据的权限替换当前草稿？' : 'Replace the current draft with the previous permissions?')) return;
    closeServiceEditor();
    setCreateName('');
    setCreateScopes([...value.scopes]);
    setCreateAttempted(false);
    setCreateOpen(true);
    requestAnimationFrame(() => createNameInput.current?.focus());
  };
  const [editing, setEditing] = useState<ServiceTokenView | undefined>(undefined);
  const [editName, setEditName] = useState('');
  const [editScopes, setEditScopes] = useState<string[]>([]);
  const [editTenant, setEditTenant] = useState('');
  const [editAttempted, setEditAttempted] = useState(false);
  const [editNotice, setEditNotice] = useState('');
  const [writeDenied, setWriteDenied] = useState('');
  const [listDenied, setListDenied] = useState('');
  const loadSequence = useRef(0);
  const listRequest = useRef<AbortController | undefined>(undefined);
  const secretRequest = useRef<AbortController | undefined>(undefined);
  const secretOperation = useRef<symbol | undefined>(undefined);
  const visibleSecret = secret?.scopeGeneration === renderScope.current.generation ? secret : undefined;
  const secretRef = useRef(visibleSecret);
  secretRef.current = visibleSecret;
  const scopeRef = useRef({ token, tenant, writeTenant });
  scopeRef.current = { token, tenant, writeTenant };
  const ownsSecretScope = (operationToken: string, operationTenant: string, operationWriteTenant: string, operationScopeGeneration: number) =>
    renderScope.current.generation === operationScopeGeneration
    && scopeRef.current.token === operationToken
    && scopeRef.current.tenant === operationTenant
    && scopeRef.current.writeTenant === operationWriteTenant;
  const load = async () => {
    listRequest.current?.abort();
    const controller = new AbortController();
    listRequest.current = controller;
    const sequence = ++loadSequence.current;
    const loadToken = scopeRef.current.token; const loadTenant = scopeRef.current.tenant;
    if (!loadToken) { setValues([]); return; }
    try {
      const all = await loadAllControlPages('/internal/v1/service-tokens', controller.signal,
        (path, signal) => api<ServiceTokenView[]>(path, loadToken, { signal }), t('common.requestFailed'));
      if (controller.signal.aborted || sequence !== loadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
      setValues(loadTenant ? all.filter((value) => !value.tenant_external_id || value.tenant_external_id === loadTenant) : all); setError(''); setListDenied('');
    } catch (reason) {
      if (controller.signal.aborted || sequence !== loadSequence.current || scopeRef.current.token !== loadToken || scopeRef.current.tenant !== loadTenant) return;
      if (reason instanceof ApiError && reason.status === 403) { setValues([]); setListDenied(`${t('services.listPermission')} ${messageOf(reason, '')}`.trim()); return; }
      setError(messageOf(reason, t('common.requestFailed')));
    }
  };
  useEffect(() => {
    secretRequest.current?.abort(); secretRequest.current = undefined; secretOperation.current = undefined; secretRef.current = undefined;
    loadSequence.current += 1; editLocks.current.clear(); setEditActions({}); editGeneration.current += 1; setValues([]); setSecret(undefined); setBusy(''); setMessage(''); setError(''); setEditError('');
    setCreateName(''); setCreateScopes([]); setCreateAttempted(false); setCreateOpen(false); setEditing(undefined); setEditNotice(''); setWriteDenied(''); setListDenied(''); void load();
    return () => { listRequest.current?.abort(); secretRequest.current?.abort(); };
  }, [token, tenant, writeTenant]);
  const statusFilter = useResourceListStatusFilter('service-credentials', tenant, values, (value) => (value.status ?? 'active') === 'active');
  const canManage = (value: ServiceTokenView) => Boolean(writeTenant) && !writeDenied && (!value.tenant_external_id || value.tenant_external_id === writeTenant);
  const writePermissionReason = writeDenied || t('services.writePermission');
  const mutationFailure = (reason: unknown) => {
    if (reason instanceof ApiError && reason.status === 403) {
      const detail = messageOf(reason, '');
      const message = detail ? `${t('services.writePermission')} ${detail}` : t('services.writePermission');
      setWriteDenied(message);
      return message;
    }
    return messageOf(reason, t('common.requestFailed'));
  };
  const beginSecretOperation = () => {
    if (secretOperation.current || secretRef.current) return undefined;
    const operation = Symbol('service-credential-secret-operation');
    secretOperation.current = operation;
    return operation;
  };
  const finishSecretOperation = (operation: symbol) => {
    if (secretOperation.current !== operation) return;
    secretOperation.current = undefined;
    setBusy('');
  };
  const showSecret = (value: string, kind: 'issued' | 'revealed', name?: string, copyFailedInitially = false) => {
    const next = { value, kind, name, copyFailedInitially, displayId: crypto.randomUUID(), scopeGeneration: renderScope.current.generation };
    secretRef.current = next;
    setSecret(next);
  };
  const dismissSecret = () => {
    secretRef.current = undefined;
    setSecret(undefined);
  };
  const copyServiceCredential = async (value: ServiceTokenView) => {
    if (!canManage(value) || !token || !value.credential_copy_available || value.status !== 'active') return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    const current = () => ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration);
    const controller = new AbortController();
    secretRequest.current?.abort(); secretRequest.current = controller;
    setBusy(`copy-${value.service_id}`); setError(''); setMessage('');
    try {
      const result = await api<{ service_id: string; credential_generation: number; token: string }>(`/internal/v1/service-tokens/${encodeURIComponent(value.service_id)}/copy`, operationToken, { ...secretResponseRequestPolicy, method: 'POST', signal: controller.signal });
      if (!current()) return;
      if (result.service_id !== value.service_id || result.credential_generation !== value.credential_generation) throw new Error(t('common.requestFailed'));
      try {
        await navigator.clipboard.writeText(result.token);
        if (current()) setMessage(t('services.copySuccess', { name: value.name }));
      } catch {
        if (!current()) return;
        showSecret(result.token, 'revealed', value.name, true); setMessage(t('services.copyReady', { name: value.name }));
      }
    } catch (reason) {
      if (!controller.signal.aborted && current()) {
        if (reason instanceof ApiError && reason.status === 403) setWriteDenied(t('services.copyPermission'));
        const status = reason instanceof ApiError ? reason.status : undefined;
        setError(status === 401 ? t('credentials.copySignIn') : status === 403 ? t('services.copyPermission')
          : status === 404 ? t('services.copyNeedsOriginal') : messageOf(reason, t('common.requestFailed')));
      }
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (current()) finishSecretOperation(operation);
    }
  };
  const rotateServiceCredential = async (value: ServiceTokenView) => {
    if (!canManage(value) || (value.status ?? 'active') !== 'active') return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    const controller = new AbortController();
    secretRequest.current?.abort(); secretRequest.current = controller;
    setBusy(`rotate-${value.service_id}`); setError(''); setMessage('');
    try {
      if (!await confirm(`${t('services.rotate')} · ${value.name}\n${value.service_id}`)) return;
      const result = await api<{ token: string }>(`/internal/v1/service-tokens/${value.service_id}/rotate`, operationToken, { ...secretResponseRequestPolicy, method: 'POST', headers: { 'Idempotency-Key': crypto.randomUUID() }, signal: controller.signal });
      if (!ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
      showSecret(result.token, 'issued', value.name); setMessage(t('services.rotated', { name: value.name })); await load();
    } catch (reason) {
      if (!controller.signal.aborted && ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) setError(mutationFailure(reason));
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) finishSecretOperation(operation);
    }
  };
  const createServiceCredential = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setError(''); setMessage('');
    setCreateAttempted(true);
    const payload = serviceCredentialCreatePayload(createName, createScopes, writeTenant);
    if (!payload) return;
    const operation = beginSecretOperation();
    if (!operation) return;
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    const controller = new AbortController();
    secretRequest.current?.abort(); secretRequest.current = controller;
    setBusy('create-service-credential');
    try {
      const created = await api<{ token: string }>('/internal/v1/service-tokens', operationToken, { ...secretResponseRequestPolicy, method: 'POST', body: JSON.stringify(payload), signal: controller.signal });
      if (!ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) return;
      showSecret(created.token, 'issued'); setMessage(t('services.created')); await load();
    } catch (reason) {
      if (!controller.signal.aborted && ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) setError(mutationFailure(reason));
    } finally {
      if (secretRequest.current === controller) secretRequest.current = undefined;
      if (ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration)) finishSecretOperation(operation);
    }
  };
  const openServiceEditor = (value: ServiceTokenView) => {
    if (!canManage(value) || value.status === 'revoked' || editLocks.current.has(value.service_id)) return;
    editGeneration.current += 1;
    setError(''); setEditError(''); setMessage(''); setEditNotice('');
    setEditing(value); setEditName(value.name); setEditScopes([...value.scopes]); setEditTenant(value.tenant_external_id ?? ''); setEditAttempted(false);
  };
  const closeServiceEditor = () => {
    editGeneration.current += 1;
    setEditing(undefined); setEditError(''); setMessage(''); setEditNotice('');
  };
  const missingEditTenant = Boolean(editTenant && editTenant !== editing?.tenant_external_id
    && !tenants.some(row => row.external_id === editTenant));
  const saveServiceEdit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const target = editing;
    if (!target || editLocks.current.has(target.service_id) || visibleSecret || missingEditTenant) return;
    setError(''); setEditError(''); setMessage(''); setEditNotice('');
    setEditAttempted(true);
    const plan = serviceCredentialUpdatePlan(target, { name: editName, scopes: editScopes, tenant: editTenant });
    if (plan.status === 'invalid') return;
    if (plan.status === 'unchanged') { setEditNotice(t('services.updateUnchanged')); return; }
    const operationToken = token; const operationTenant = tenant; const operationWriteTenant = writeTenant; const operationScopeGeneration = renderScope.current.generation;
    const generation = editGeneration.current;
    const sameScope = () => ownsSecretScope(operationToken, operationTenant, operationWriteTenant, operationScopeGeneration);
    const ownsEditor = () => sameScope() && editGeneration.current === generation;
    const operation = Symbol('service-credential-edit');
    editLocks.current.set(target.service_id, operation);
    setEditActions(current => ({ ...current, [target.service_id]: true }));
    try {
      const updated = await api<ServiceTokenView>(`/internal/v1/service-tokens/${encodeURIComponent(target.service_id)}`, operationToken, { method: 'PATCH', body: JSON.stringify(plan.payload) });
      if (!sameScope()) return;
      if (updated.service_id !== target.service_id) throw new Error(t('common.requestFailed'));
      const stillEditing = ownsEditor();
      if (stillEditing) {
        setWriteDenied('');
        editGeneration.current += 1;
        setEditError('');
        setEditing(undefined); setMessage(t('services.updated', { name: updated.name }));
      }
      await load();
    } catch (reason) {
      if (ownsEditor()) setEditError(mutationFailure(reason));
    } finally {
      if (editLocks.current.get(target.service_id) === operation) {
        editLocks.current.delete(target.service_id);
        if (sameScope()) setEditActions(current => {
          const { [target.service_id]: _finished, ...remaining } = current;
          return remaining;
        });
      }
    }
  };
  const editTenantOptions = editing
    ? [...new Set([...(editing.tenant_external_id ? [editing.tenant_external_id] : []), ...tenants.map((value) => value.external_id)])]
    : [];
  return <>{confirmationDialog}{visibleSecret && (visibleSecret.kind === 'issued'
    ? <IssuedCredential key={visibleSecret.displayId} value={visibleSecret.value} filename="service-credential.txt" onDismiss={dismissSecret} message={t('services.issued')} />
    : <RevealedCredential key={visibleSecret.displayId} value={visibleSecret.value} message={t('services.copyReady', { name: visibleSecret.name ?? '' })} copyFailedInitially={visibleSecret.copyFailedInitially} onDismiss={dismissSecret} onCopied={() => setMessage(t('services.copySuccess', { name: visibleSecret.name ?? '' }))} />)}<section className="management-layout">
    <article className="panel"><div className="panel-title"><div><h2>{t('services.title')}</h2><p className="muted">{t('services.description')}</p></div><ResourceListStatusFilterControl filter={statusFilter} inactiveLabel={t('resourceList.inactive')} /></div>{listDenied && <Notice>{listDenied}</Notice>}{error && <Notice>{error}</Notice>}{message && <div className="notice success" role="status">{message}</div>}<div className="account-list credential-compact-list">{statusFilter.values.length === 0 && <ResourceListStatusEmpty totalCount={statusFilter.totalCount} normalLabel={t('status.active')} empty={t('services.empty')} />}{statusFilter.values.map((value) => {
      const technicalDetails = [
        t('services.identifierHint', { id: value.service_id }),
        t('services.scopesHint', { scopes: value.scopes.join(' · ') || '—' }),
        t('services.tenantHint', { tenant: tenantDisplayName(value.tenant_external_id ?? t('services.globalScope'), locale) }),
      ].join('\n');
      const copyReason = !token || !canManage(value)
        ? t('services.copyPermission')
        : value.status === 'revoked'
          ? t('credentials.copyRevoked')
          : value.status === 'suspended'
            ? t('credentials.copySuspended')
            : !value.credential_copy_available
              ? t('services.copyNeedsOriginal')
              : undefined;
      const manageReason = !canManage(value) ? writePermissionReason : undefined;
      const rotateReason = manageReason ?? (value.status === 'revoked' ? t('credentials.copyRevoked') : value.status === 'suspended' ? t('credentials.rotateSuspended') : undefined);
      const editAction = Boolean(editActions[value.service_id]);
      const rowBusy = Boolean(busy) || editAction;
      const nextStatus = value.status === 'active' ? 'suspended' : 'active';
      const statusLabel = value.status === 'active' ? t('services.suspend') : t('services.resume');
      return <div className="managed-resource credential-compact-row" key={value.service_id}><div className="managed-resource-header"><div><b title={technicalDetails}>{value.name}</b><div className="credential-row-summary"><span className="credential-budget" title={t('services.notBilledHint')}>{t('services.notBilled')}</span><span className="credential-group-summary">{tenantDisplayName(value.tenant_external_id ?? t('services.globalScope'), locale)} · {value.scopes.length ? serviceCredentialScopeSummary(value.scopes, zh) : t('common.none')}</span></div></div><div className="account-meta"><span className={`status ${value.status === 'active' ? 'ok' : value.status === 'revoked' ? 'bad' : 'pending'}`}>{enumLabel(t, 'status', value.status ?? 'active')}</span><span className="pill">{t('providers.generation')} {formatNumber(value.credential_generation, locale)}</span></div></div>
        <div className="row-actions credential-row-actions">
          {value.status === 'revoked' ? <>
            <span className="muted">{zh ? '使用新名称签发凭据，原密钥保持失效。' : 'Use a new name to issue a replacement. The old key stays revoked.'}</span>
            {value.tenant_external_id && value.tenant_external_id === writeTenant && canManage(value)
              ? <Button type="button" appearance="secondary" disabled={rowBusy || Boolean(visibleSecret)} onClick={() => prepareReplacement(value)}>
                  {zh ? '按原权限重新签发' : 'Reissue with previous permissions'}
                </Button>
              : <span className="muted">{writePermissionReason}</span>}
          </> : <>
          <DetailTooltip content={copyReason ?? t('credentials.copy')}><span tabIndex={copyReason ? 0 : undefined}><Button appearance="secondary" type="button" disabled={Boolean(copyReason) || rowBusy || Boolean(visibleSecret)} onClick={() => void copyServiceCredential(value)}>{busy === `copy-${value.service_id}` ? t('common.loading') : t('credentials.copy')}</Button></span></DetailTooltip>
          <DetailTooltip content={rotateReason ?? t('services.rotate')}><span tabIndex={rotateReason ? 0 : undefined}><Button appearance="secondary" type="button" disabled={Boolean(rotateReason) || rowBusy || Boolean(visibleSecret)} onClick={() => void rotateServiceCredential(value)}>{busy === `rotate-${value.service_id}` ? t('common.loading') : t('services.rotate')}</Button></span></DetailTooltip>
          <DetailTooltip content={manageReason ?? t('services.edit')}><span tabIndex={manageReason ? 0 : undefined}><Button appearance="secondary" type="button" disabled={Boolean(manageReason) || rowBusy} onClick={() => openServiceEditor(value)}>{editAction ? t('common.loading') : t('services.edit')}</Button></span></DetailTooltip>
          <DetailTooltip content={manageReason ?? statusLabel}><span tabIndex={manageReason ? 0 : undefined}><Button appearance="secondary" type="button" disabled={Boolean(manageReason) || rowBusy} onClick={async () => { setBusy(`status-${value.service_id}`); try { await api(`/internal/v1/service-tokens/${value.service_id}/status`, token, { method: 'PATCH', body: JSON.stringify({ status: nextStatus }) }); if (scopeRef.current.token !== token || scopeRef.current.tenant !== tenant || scopeRef.current.writeTenant !== writeTenant) return; setMessage(t(nextStatus === 'active' ? 'services.resumed' : 'services.suspended', { name: value.name })); await load(); } catch (reason) { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setError(mutationFailure(reason)); } finally { if (scopeRef.current.token === token && scopeRef.current.tenant === tenant && scopeRef.current.writeTenant === writeTenant) setBusy(''); } } }>{busy === `status-${value.service_id}` ? t('common.loading') : statusLabel}</Button></span></DetailTooltip>
          </>}
        </div></div>;
    })}</div></article>
    {editing ? <CreateJourney className="service-credential-edit-workspace" title={`${t('services.editTitle')} · ${editing.name}`} description={t('services.description')} open showTrigger={false} closeLabel={t('common.back')} closePlacement="start" onOpenChange={(open) => { if (!open) closeServiceEditor(); }}>
      <form className="service-credential-create" noValidate onSubmit={(event) => void saveServiceEdit(event)}>
      {editError && <Notice>{editError}</Notice>}
      <Field label={zh ? '名称' : 'Name'} required validationState={editAttempted && (!editName.trim() || new TextEncoder().encode(editName.trim()).length > 120) ? 'error' : 'none'} validationMessage={editAttempted && !editName.trim() ? (zh ? '请输入服务凭据名称。' : 'Enter a service credential name.') : editAttempted && new TextEncoder().encode(editName.trim()).length > 120 ? (zh ? '名称不能超过 120 个 UTF-8 字节。' : 'Name must be 120 UTF-8 bytes or fewer.') : undefined}>
        <Input value={editName} onChange={(event) => setEditName(event.target.value)} />
      </Field>
      <Field label={zh ? '租户范围' : 'Tenant scope'}>
        <Select value={editTenant} onChange={(_, data) => setEditTenant(data.value)}>
          {missingEditTenant && <option disabled value={editTenant}>{editTenant} · {t('tenants.find')}</option>}
          <option value="">{t('services.globalScope')}</option>
          {editTenantOptions.map((option) => <option key={option} value={option}>{tenantDisplayName(option, locale)}</option>)}
        </Select>
      </Field>
      <ServiceCredentialScopeSelector scopes={editScopes} onChange={setEditScopes} showError={editAttempted && editScopes.length === 0} />
      {editNotice && <p className="muted" role="status">{editNotice}</p>}
      <div className="journey-actions"><DetailTooltip content={writeDenied || t('services.save')}><span tabIndex={writeDenied ? 0 : undefined}><Button appearance="primary" type="submit" aria-label={t('services.save')} disabled={missingEditTenant || Boolean(editActions[editing.service_id]) || Boolean(visibleSecret) || Boolean(writeDenied)}>{editActions[editing.service_id] ? t('common.loading') : t('services.save')}</Button></span></DetailTooltip></div>
    </form></CreateJourney> : <section className="panel create-resource">
      <Button type="button" appearance="secondary" aria-expanded={createOpen} onClick={() => setCreateOpen(open => !open)}>{zh ? '创建服务凭据表单' : 'Create service credential form'}</Button>
      {createOpen && <form className="create-resource-body form-panel service-credential-create" noValidate onSubmit={(event) => void createServiceCredential(event)}>
      <p className="muted">{t('services.description')}</p>
      <Field label={zh ? '名称' : 'Name'} required validationState={createAttempted && (!createName.trim() || new TextEncoder().encode(createName.trim()).length > 120) ? 'error' : 'none'} validationMessage={createAttempted && !createName.trim() ? (zh ? '请输入服务凭据名称。' : 'Enter a service credential name.') : createAttempted && new TextEncoder().encode(createName.trim()).length > 120 ? (zh ? '名称不能超过 120 个 UTF-8 字节。' : 'Name must be 120 UTF-8 bytes or fewer.') : undefined}>
        <Input ref={createNameInput} value={createName} onChange={(event) => setCreateName(event.target.value)} placeholder={zh ? '例如：只读统计集成' : 'e.g. Read-only analytics integration'} />
      </Field>
      <Field label={zh ? '租户范围' : 'Tenant scope'} required validationState={!writeTenant && createAttempted ? 'error' : 'none'} validationMessage={!writeTenant && createAttempted ? (zh ? '请先选择有写入权限的租户。' : 'Select a tenant with write access first.') : undefined}>
        <Input readOnly value={writeTenant} placeholder={zh ? '尚未选择租户' : 'No tenant selected'} />
      </Field>
      <ServiceCredentialScopeSelector scopes={createScopes} onChange={setCreateScopes} showError={createAttempted && createScopes.length === 0} />
      <DetailTooltip content={writeTenant ? (writeDenied || t('services.create')) : writePermissionReason}><span tabIndex={!writeTenant || Boolean(writeDenied) ? 0 : undefined}><Button appearance="primary" type="submit" aria-label={t('services.create')} disabled={!writeTenant || Boolean(writeDenied) || Boolean(busy) || Boolean(visibleSecret)}>{busy === 'create-service-credential' ? t('common.loading') : t('services.create')}</Button></span></DetailTooltip>
    </form>}</section>}
  </section></>;
}


interface OperatorPageProps {
  token: string;
  /** Selected read scope; empty only when no tenant is available. */
  tenant: string;
  /** Explicit target for every create/update action. */
  writeTenant?: string;
  tenants?: TenantView[];
}

export function ProvidersPage({ tenantBound, renderResetSettings, token, tenant, writeTenant, onOpenRequest, onOpenPricing, onOpenProxyGroups }: OperatorPageProps & { tenantBound?: boolean; renderResetSettings?: (account: UpstreamAccount, snapshot?: UpstreamQuotaSnapshot) => ReactNode; onOpenRequest?: (requestId: string) => void; onOpenPricing?: (tenant: string) => void; onOpenProxyGroups?: (accountId?: string) => void }) {
  const { t } = useI18n();
  const savedRefresh = useRef(false);
  const [callerReadFeedback, setCallerReadFeedback] = useState(false);
  // This page needs an acknowledged account-list refresh after OAuth creation.
  // The shared resource hook intentionally preserves its non-throwing semantics.
  const accountRead = useRef<{ scope: string; failed: boolean }>({ scope: '', failed: false });
  const resource = useOperatorResource(
    Boolean(token), `${token}\0${tenant}`,
    async (signal) => {
      const read = { scope: `${token}\0${tenant}`, failed: false };
      accountRead.current = read;
      try {
        const [providers, values] = await Promise.all([
          api<ProviderType[]>('/internal/v1/provider-types', token, { signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]) }),
          loadAllControlPages(`/internal/v1/upstreams${queryForTenant(tenant)}`, signal,
            (path, pageSignal) => api<UpstreamAccount[]>(path, token, { signal: AbortSignal.any([pageSignal, AbortSignal.timeout(10_000)]) }), t('common.requestFailed')),
        ]);
        return { providers, values };
      } catch (reason) { read.failed = true; throw reason; }
    },
    t('common.requestFailed'),
  );
  // Statistics are independent and non-critical. Start them only after the
  // account directory is usable so their aggregation queries cannot contend
  // with the initial account/provider reads for the small control-plane pool.
  const statistics = useOperatorResource(
    Boolean(token) && resource.state.kind === 'ready', `${token}\0${tenant}`,
    async (signal) => {
      const now = Date.now();
      const [availability, windowResult] = await Promise.all([
        api<OperatorMonitoringSnapshot>(recentAvailabilityPath(tenant, now), token, { signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]) })
          .then((availabilitySnapshot) => {
            if (!availabilitySnapshot || !Array.isArray(availabilitySnapshot.top_upstream_models)) throw new Error(t('providers.availabilityUnavailable'));
            return { availabilitySnapshot, availabilityError: undefined };
          })
          .catch((reason) => ({ availabilitySnapshot: undefined, availabilityError: messageOf(reason, t('providers.availabilityUnavailable')) })),
        tenant ? api<UpstreamAvailabilityWindow>(upstreamAvailabilityPath(tenant, now), token, { signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]) })
          .then((availabilityWindow) => ({ availabilityWindow, windowError: undefined }))
          .catch((reason) => ({ availabilityWindow: undefined, windowError: messageOf(reason, t('providers.availabilityUnavailable')) }))
          : Promise.resolve({ availabilityWindow: undefined, windowError: t('providers.accountWindowSelectTenant') }),
      ]);
      return { ...availability, availabilityWindow: windowResult.availabilityWindow, availabilityError: windowResult.windowError ?? availability.availabilityError };
    },
    t('common.requestFailed'),
  );
  const availability = statistics.state.kind === 'ready' ? statistics.state.value : {
    availabilityError: statistics.state.kind === 'failed' ? statistics.state.message : undefined,
    availabilityLoading: statistics.state.kind === 'idle' || statistics.state.kind === 'loading',
  };
  const accountResource = resource.state.kind === 'ready' && resource.state.refreshError
    ? { ...resource.state, refreshError: callerReadFeedback ? undefined : t(savedRefresh.current ? 'providers.savedListUnavailable' : 'common.requestFailed') }
    : resource.state;
  return <ResourceBoundary resource={accountResource} scopeKey={`${token}\0${tenant}`} onRetry={() => void resource.reload()}>{({ providers, values }) =>
    <UpstreamProviders tenantBound={tenantBound} renderResetSettings={renderResetSettings} token={token} tenant={tenant} writeTenant={writeTenant} providers={providers} values={values} listFailed={resource.state.kind !== 'ready' || Boolean(resource.state.refreshError)} {...availability} onOpenRequest={onOpenRequest} onOpenPricing={onOpenPricing} onOpenProxyGroups={onOpenProxyGroups} onReadFeedbackOwnerChange={setCallerReadFeedback} onChanged={async (saved = false, caller = false) => {
      savedRefresh.current = saved;
      setCallerReadFeedback(caller);
      void statistics.reload();
      const pending = resource.reload();
      const read = accountRead.current;
      await pending;
      if (accountRead.current === read && read.scope === `${token}\0${tenant}` && read.failed) throw new AccountListRefreshError();
    }} />
  }</ResourceBoundary>;
}

export function PricingPage({ token, tenant, writeTenant, pricingAccess = { models: true, generations: true } }: OperatorPageProps & { pricingAccess?: PricingAccess }) {
  const { t } = useI18n();
  const [schemasRequested, setSchemasRequested] = useState(false);
  const resource = useOperatorResource(
    Boolean(token) && schemasRequested, token,
    (signal) => api<ConfigurationSchemas>('/internal/v1/schemas', token, { signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]) }),
    t('common.requestFailed'),
  );
  // Schemas are only needed by the manual editor, not the price tables.
  // Keep it mounted while schema discovery completes or fails.
  return <>
    {resource.state.kind === 'failed' && <Notice>{resource.state.message}</Notice>}
    <Pricing key={`${token}\0${tenant}\0${pricingAccess.models}\0${pricingAccess.generations}`} pricingAccess={pricingAccess} token={token} tenant={tenant} writeTenant={writeTenant} schemas={resource.state.kind === 'ready' ? resource.state.value : undefined} schemasLoading={schemasRequested && (resource.state.kind === 'idle' || resource.state.kind === 'loading')} onRequestSchemas={() => setSchemasRequested(true)} />
  </>;
}

export function RoutesPage({ token, tenant, writeTenant, renderModelRouteActions }: OperatorPageProps & { renderModelRouteActions?: (route: ModelRouteView) => ReactNode }) {
  const { t } = useI18n();
  const scopeKey = `${token}\0${tenant}`;
  const resource = useOperatorResource(
    Boolean(token), scopeKey,
    async (signal) => {
      const [providers, upstreams] = await Promise.all([
        api<ProviderType[]>('/internal/v1/provider-types', token, { signal }),
        loadAllControlPages(`/internal/v1/upstreams${queryForTenant(tenant)}`, signal,
          (path, pageSignal) => api<UpstreamAccount[]>(path, token, { signal: pageSignal }), t('common.requestFailed')),
      ]);
      return { providers, upstreams };
    },
    t('common.requestFailed'),
  );
  const catalog = resource.state.kind === 'ready' ? resource.state.value : undefined;
  const catalogLoading = Boolean(token) && (resource.state.kind === 'idle' || resource.state.kind === 'loading'
    || (resource.state.kind === 'ready' && resource.state.refreshing === true));
  const catalogError = resource.state.kind === 'failed'
    ? resource.state.message
    : resource.state.kind === 'ready' ? resource.state.refreshError ?? '' : '';
  return <RouteWorkspace token={token} tenant={tenant} writeTenant={writeTenant} providers={catalog?.providers ?? []} upstreams={catalog?.upstreams ?? []} catalogReady={Boolean(catalog)} catalogLoading={catalogLoading} catalogError={catalogError} onRetryCatalog={() => void resource.reload()} renderModelRouteActions={renderModelRouteActions} />;
}

export function CredentialsPage({ token, tenant, writeTenant }: OperatorPageProps) {
  const { t } = useI18n();
  const resource = useOperatorResource(
    Boolean(token), token,
    () => api<ConfigurationSchemas>('/internal/v1/schemas', token),
    t('common.requestFailed'),
  );
  return <ResourceBoundary resource={resource.state} scopeKey={token}>{(schemas) =>
    <CredentialWorkspace token={token} tenant={tenant} writeTenant={writeTenant} createSchema={schemas.key_create} policySchema={schemas.key_policy} />
  }</ResourceBoundary>;
}

export function ServiceCredentialsPage({ token, tenant, writeTenant, tenants }: OperatorPageProps) {
  return <ServiceCredentialWorkspace token={token} tenant={tenant} writeTenant={writeTenant} tenants={tenants} />;
}
