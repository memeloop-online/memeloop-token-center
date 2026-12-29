import { ApiError } from '../api.js';
import type { ProviderType, UpstreamAccount } from '../types.js';

export function canReauthorizeAccount(account: Pick<UpstreamAccount, 'driver' | 'can_reauthorize'> & Partial<Pick<UpstreamAccount, 'credential_generation' | 'oauth_refresh'>>, provider?: Pick<ProviderType, 'id' | 'oauth_adapter'>): boolean {
  const diagnostic = account.oauth_refresh?.credential_generation === account.credential_generation ? account.oauth_refresh : undefined;
  if (diagnostic?.allowed_actions && !diagnostic.allowed_actions.includes('reauthorize')) return false;
  if (!account.can_reauthorize || !provider || provider.id !== account.driver) return false;
  return Boolean(provider.oauth_adapter);
}

export function isAuthorizationIdentityMismatch(reason: unknown): boolean {
  return reason instanceof ApiError && reason.status === 409 && reason.code === 'oauth_identity_mismatch';
}

function rejectionText(reason: ApiError): string {
  return reason.messageEn ?? reason.message;
}

/** The one documented fragment-manual rejection; any other server text stays on the safe uncertain path. */
export function isFragmentManualCodeRejection(reason: unknown): boolean {
  return reason instanceof ApiError && reason.status === 400 && reason.code === 'invalid_request'
    && rejectionText(reason) === 'invalid request: OAuth completion must be code#state';
}

export interface AuthorizationCodeSession {
  driver: string;
  login_url: string;
  session_token: string;
  expires_at: number;
  recovery_expires_at: number;
}

export function validAuthorizationCallback(value: string): boolean {
  try {
    const url = new URL(value.trim());
    return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password
      && url.searchParams.getAll('code').length === 1 && Boolean(url.searchParams.get('code'))
      && url.searchParams.getAll('state').length === 1 && Boolean(url.searchParams.get('state'));
  } catch { return false; }
}

/** Fragment-manual paste: the provider page displays exactly code#state; both parts are non-empty and bounded. */
export function validFragmentManualCode(value: string): boolean {
  const pasted = value.trim();
  const separator = pasted.indexOf('#');
  if (separator <= 0 || separator !== pasted.lastIndexOf('#')) return false;
  const state = pasted.length - separator - 1;
  return state >= 1 && state <= 8192 && separator <= 8192;
}

// Never display arbitrary server/network errors: they may contain callback or token data.
export function authorizationStartError(reason: unknown): 'admin' | 'forbidden' | 'failed' {
  if (reason instanceof ApiError && reason.status === 403) return 'forbidden';
  if (reason instanceof ApiError && reason.message.startsWith('default OAuth client configuration')) return 'admin';
  return 'failed';
}
