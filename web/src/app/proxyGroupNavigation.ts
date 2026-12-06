export interface ProxyGroupNavigationContext {
  accountId?: string;
  tenant?: string;
}

export function readProxyGroupNavigationContext(parameters: URLSearchParams): ProxyGroupNavigationContext {
  const unique = (name: string) => parameters.getAll(name).length === 1 ? parameters.get(name) : null;
  const accountId = unique('account');
  const tenant = unique('tenant');
  return {
    ...(accountId && accountId.length <= 200 ? { accountId } : {}),
    ...(tenant && tenant.length <= 200 ? { tenant } : {}),
  };
}

export function currentProxyGroupNavigationContext(): ProxyGroupNavigationContext {
  const url = new URL(window.location.href);
  return url.pathname === '/proxy-groups' || url.searchParams.get('view') === 'proxy-groups'
    ? readProxyGroupNavigationContext(url.searchParams) : {};
}

export function withProxyGroupNavigationContext(href: string, context: ProxyGroupNavigationContext): string {
  const url = new URL(href, 'https://navigation.invalid');
  if (context.accountId && context.accountId.length <= 200) url.searchParams.set('account', context.accountId);
  if (context.tenant && context.tenant.length <= 200) url.searchParams.set('tenant', context.tenant);
  return `${url.pathname}${url.search}`;
}
