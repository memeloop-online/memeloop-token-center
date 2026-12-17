import type { ProviderType, UpstreamAccount } from '../types.js';

/** Only the account listing validates both the installed adapter and the caller's authority. */
export function canBindTransportGroup(account: Pick<UpstreamAccount, 'can_bind_transport_group' | 'tenant_external_id'>, tenant: string) {
  return account.can_bind_transport_group === true && Boolean(tenant)
    && (!account.tenant_external_id || account.tenant_external_id === tenant);
}

type AccountVersion = Pick<UpstreamAccount, 'id' | 'tenant_id' | 'tenant_external_id' | 'credential_generation' | 'updated_at' | 'can_bind_transport_group' | 'can_update_transport_proxy'>;

/** Writes omit list-only permissions. Never carry one over from a previous credential or a failed refresh. */
export function accountDetailFromList<T extends AccountVersion>(receipt: T, accounts: readonly T[], tenant: string): T {
  const current = accounts.find(row => row.id === receipt.id && row.tenant_id === receipt.tenant_id
    && (row.tenant_external_id ?? tenant) === (receipt.tenant_external_id ?? tenant)
    // A policy save can advance both revisions. Replace the entire account in that case;
    // never combine permissions from one generation with data from another.
    && ((row.updated_at >= receipt.updated_at && row.credential_generation === receipt.credential_generation)
      || (row.updated_at > receipt.updated_at && row.credential_generation > receipt.credential_generation)));
  return current ?? { ...receipt, can_bind_transport_group: false, can_update_transport_proxy: false };
}

/** Preserve the editor's draft and compare-and-set revision; refresh only its transport permissions. */
export function accountEditorFromList<T extends AccountVersion>(editor: T, accounts: readonly T[], tenant: string): T {
  const current = accountDetailFromList(editor, accounts, tenant);
  const sameGeneration = current.credential_generation === editor.credential_generation;
  return {
    ...editor,
    can_bind_transport_group: sameGeneration && current.can_bind_transport_group === true,
    can_update_transport_proxy: sameGeneration && current.can_update_transport_proxy === true,
  };
}

export function quotaCapabilityFor(providers: Pick<ProviderType, 'id' | 'quota_capabilities'>[]) {
  const readable = new Map(providers.filter(p => p.quota_capabilities?.read === true).map(p => [p.id, p.quota_capabilities]));
  return (account: AccountStatusInput & { driver: string }) =>
    isPendingApiKey(account) ? undefined : readable.get(account.driver);
}

export interface OAuthRefreshStatus {
  credential_generation: number;
  access_state: 'valid' | 'expired' | 'revoked' | 'unknown';
  refresh_state: 'not_observed' | 'in_progress' | 'pending_local' | 'outcome_unknown' | 'failed' | 'reauthorization_required';
  failure_class: string | null;
  reauthorization_required: boolean;
  automatic_refresh_paused: boolean;
  allowed_actions?: string[];
  lease_expires_at?: number | null;
}

export type AccountStatusInput = Pick<UpstreamAccount, 'status' | 'auth_kind' | 'credential_expires_at'> & {
  driver?: string;
  credential_generation?: number;
  oauth_refresh?: OAuthRefreshStatus | null;
};

export function isPendingApiKey(account: AccountStatusInput) {
  return account.driver === 'http-json' && account.auth_kind === 'api_key' && account.status === 'disabled' && account.credential_generation === 0;
}

export function providerAccountStatus(account: AccountStatusInput, now: number) {
  const pending = isPendingApiKey(account);
  const expiry = account.credential_expires_at;
  const known = typeof expiry === 'number' && Number.isFinite(expiry);
  const diagnostic = account.auth_kind === 'oauth' && account.oauth_refresh?.credential_generation === account.credential_generation ? account.oauth_refresh : undefined;
  const expired = diagnostic?.access_state === 'expired' || (known && expiry <= now);
  const revoked = diagnostic?.access_state === 'revoked';
  const renewalLabel = diagnostic?.refresh_state === 'outcome_unknown'
    ? diagnostic.failure_class === 'network' ? 'providers.renewalNetworkUnknown' : diagnostic.failure_class === 'local_persistence' ? 'providers.renewalLocalUnknown' : 'providers.renewalUnknown'
    : diagnostic?.refresh_state === 'pending_local' ? 'providers.renewalPendingLocal'
      : diagnostic?.refresh_state === 'in_progress' ? 'providers.renewalInProgress'
        : diagnostic?.refresh_state === 'failed' ? 'providers.renewalFailed' : undefined;
  const credentialLabel = pending ? 'providers.pendingApiKey' : revoked ? 'providers.authorizationRevoked' : expired ? account.auth_kind === 'oauth' ? 'providers.accessTokenExpired' : 'providers.credentialExpired' : known ? 'providers.credentialExpires' : 'providers.credentialExpiryUnknown';
  return {
    expired,
    uncertain: account.status === 'active' && !revoked && diagnostic?.refresh_state === 'outcome_unknown',
    needsReauthorization: diagnostic?.reauthorization_required === true,
    allowedActions: diagnostic?.allowed_actions,
    credentialLabel,
    renewalLabel,
    paused: diagnostic?.automatic_refresh_paused === true,
    accountLabel: pending ? credentialLabel : account.status !== 'active' ? 'status.disabled' : revoked || expired ? credentialLabel : !known && account.auth_kind === 'oauth' ? 'providers.accountEnabledUnknown' : 'providers.accountEnabled',
    tone: revoked || expired ? 'bad' : renewalLabel || account.status !== 'active' || !known ? 'pending' : 'ok',
  };
}
