import { readProxyGroupNavigationContext, withProxyGroupNavigationContext, type ProxyGroupNavigationContext } from './proxyGroupNavigation.js';

export const portalRouteKeys = [
  'overview',
  'requests',
  'sessions',
  'usage',
  'generations',
  'generate',
] as const;

export const operatorRouteKeys = [
  'overview',
  'requests',
  'sessions',
  'usage',
  'generations',
  'providers',
  'proxy-groups',
  'routes',
  'pricing',
  'tenants',
  'credentials',
  'service-credentials',
  'plugins',
  'system-settings',
] as const;

export type PortalRouteKey = (typeof portalRouteKeys)[number];
export type OperatorRouteKey = (typeof operatorRouteKeys)[number];
/** Opaque, namespaced route generated only from a loaded plugin manifest. */
export type PluginRouteKey = `plugin--${string}--${string}`;
export type AppSurface = 'portal' | 'operator';
export type AppRouteKey = PortalRouteKey | OperatorRouteKey | PluginRouteKey;

export interface AppLocation {
  surface: AppSurface;
  route: AppRouteKey;
  context?: ProxyGroupNavigationContext;
}

const routeSets: Record<AppSurface, ReadonlySet<string>> = {
  portal: new Set(portalRouteKeys),
  operator: new Set(operatorRouteKeys),
};

export const defaultRoutes = {
  portal: 'overview',
  operator: 'overview',
} as const satisfies Record<AppSurface, AppRouteKey>;

const pluginRoutePattern = /^plugin--[a-z0-9-]{1,64}--[a-z0-9-]{1,64}$/;

export function pluginRouteKey(pluginId: string, route: string): PluginRouteKey {
  if (!/^[a-z0-9-]{1,64}$/.test(pluginId) || !/^[a-z0-9-]{1,64}$/.test(route)) {
    throw new Error('plugin route components must be bounded lowercase tokens');
  }
  return `plugin--${pluginId}--${route}` as PluginRouteKey;
}

export function isPluginRouteKey(value: string): value is PluginRouteKey {
  return pluginRoutePattern.test(value);
}

let operatorAtRoot = false;

/** Initialize from the server's non-secret origin configuration before mounting navigation. */
export function configureAppRouting(operatorOrigin: string | null, currentOrigin: string): void {
  if (operatorOrigin === null) { operatorAtRoot = false; return; }
  const configured = new URL(operatorOrigin);
  if (!['https:', 'http:'].includes(configured.protocol) || configured.origin !== operatorOrigin) throw new Error('Invalid operator origin');
  operatorAtRoot = configured.origin === currentOrigin;
}

function operatorSlug(pathname: string): OperatorRouteKey | PluginRouteKey | undefined {
  const slug = pathname.slice(1);
  if (routeSets.operator.has(slug) || isPluginRouteKey(slug)) return slug as OperatorRouteKey | PluginRouteKey;
}

export function surfaceFromPathname(pathname: string): AppSurface {
  return (operatorAtRoot && (pathname === '/' || operatorSlug(pathname) !== undefined))
    || pathname === '/operator' || pathname.startsWith('/operator/') ? 'operator' : 'portal';
}

export function readAppLocation(url: Pick<URL, 'pathname' | 'searchParams'>): AppLocation {
  const surface = surfaceFromPathname(url.pathname);
  const slug = operatorAtRoot && surface === 'operator' ? operatorSlug(url.pathname) : undefined;
  const candidate = url.searchParams.get('view');
  const route = slug ?? (candidate && (routeSets[surface].has(candidate) || (surface === 'operator' && isPluginRouteKey(candidate)))
    ? candidate as AppRouteKey
    : defaultRoutes[surface]);
  const context = surface === 'operator' && route === 'proxy-groups' ? readProxyGroupNavigationContext(url.searchParams) : {};
  return { surface, route, ...(context.accountId || context.tenant ? { context } : {}) };
}

export function appHref(surface: AppSurface, route: AppRouteKey, context: ProxyGroupNavigationContext = {}): string {
  if (!routeSets[surface].has(route) && !(surface === 'operator' && isPluginRouteKey(route))) throw new Error(`${route} is not a ${surface} route`);
  const href = surface === 'operator' && operatorAtRoot
    ? route === 'overview' ? '/' : `/${route}`
    : `/${surface}?${new URLSearchParams({ view: route })}`;
  return surface === 'operator' && route === 'proxy-groups' ? withProxyGroupNavigationContext(href, context) : href;
}

export function operatorLoginHref(route: OperatorRouteKey | PluginRouteKey, context?: ProxyGroupNavigationContext): string {
  const login = '/operator/auth/login';
  if (!operatorAtRoot || route === 'overview') return login;
  return `${login}?${new URLSearchParams({ return_to: appHref('operator', route, context) })}`;
}

export function isSameAppLocation(left: AppLocation, right: AppLocation): boolean {
  return left.surface === right.surface && left.route === right.route
    && left.context?.accountId === right.context?.accountId && left.context?.tenant === right.context?.tenant;
}
