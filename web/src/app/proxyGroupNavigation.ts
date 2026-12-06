export interface ProxyGroupNavigationContext {
  accountId?: string;
  tenant?: string;
}

const utf8 = new TextEncoder();

function validContextValue(value: string | null | undefined): value is string {
  return Boolean(value && !/[\p{Cc}\uFFFD\p{Cs}]/u.test(value) && utf8.encode(value).length <= 200);
}

export function readProxyGroupNavigationContext(parameters: URLSearchParams): ProxyGroupNavigationContext {
  const unique = (name: string) => parameters.getAll(name).length === 1 ? parameters.get(name) : null;
  const accountId = unique('account');
  const tenant = unique('tenant');
  return {
    ...(validContextValue(accountId) ? { accountId } : {}),
    ...(validContextValue(tenant) ? { tenant } : {}),
  };
}

export function withProxyGroupNavigationContext(href: string, context: ProxyGroupNavigationContext): string {
  const url = new URL(href, 'https://navigation.invalid');
  if (validContextValue(context.accountId)) url.searchParams.set('account', context.accountId);
  if (validContextValue(context.tenant)) url.searchParams.set('tenant', context.tenant);
  return `${url.pathname}${url.search}`;
}
