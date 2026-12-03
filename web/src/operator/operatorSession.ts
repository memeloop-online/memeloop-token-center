/** In-memory marker for the HttpOnly OIDC session. It is not a service credential. */
export const operatorSessionToken = 'mtc-operator-session';
export const operatorSessionPath = '/internal/v1/operator/session';
export const operatorOidcLoginPath = '/internal/v1/operator/oidc/login';

export function isOperatorSessionToken(credential: string): boolean {
  return credential === operatorSessionToken;
}

export function operatorOidcNavigation(
  session: { authenticated?: boolean; oidc_enabled?: boolean },
  search = '',
): 'session' | 'redirect' | 'credential' {
  if (session.authenticated === true) return 'session';
  const failed = new URLSearchParams(search.startsWith('?') ? search.slice(1) : search).get('oidc') === 'failed';
  if (session.oidc_enabled === true && !failed) return 'redirect';
  return 'credential';
}

export function operatorOidcCopy(locale: string) {
  return locale.startsWith('zh') ? {
    failed: '身份登录没有完成。请再次前往身份系统。',
    redirecting: '正在前往身份系统…',
    signIn: '前往身份系统',
  } : {
    failed: 'Identity sign-in did not finish. Continue to the identity system and try again.',
    redirecting: 'Continuing to the identity system…',
    signIn: 'Continue to the identity system',
  };
}

/** Existing accounts omit proxy_url so the server keeps the saved exit. */
export function oauthStartProxyBody(existingAccount: boolean, useProxy: boolean, proxyUrl: string): { proxy_url?: string } {
  if (existingAccount || !useProxy) return {};
  return { proxy_url: proxyUrl.trim() };
}
