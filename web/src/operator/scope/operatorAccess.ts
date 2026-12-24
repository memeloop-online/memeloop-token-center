import { operatorRouteKeys, type OperatorRouteKey } from '../../app/routes.js';

export type OperatorAccess = {
  authorizationScope: 'global' | 'tenant';
  scopes: readonly string[] | null;
};

// Required reads for the initial page, not optional enrichments or mutations.
const requiredReads: Record<OperatorRouteKey, readonly string[]> = {
  overview: ['requests:read'],
  requests: ['requests:read'],
  sessions: ['requests:read'],
  usage: ['requests:read'],
  generations: ['requests:read'],
  providers: ['providers:read'],
  'proxy-groups': ['providers:read', 'providers:write'],
  routes: ['routes:read', 'providers:read'],
  pricing: [],
  tenants: ['tenants:read'],
  credentials: ['keys:read', 'schemas:read'],
  'service-credentials': ['service_tokens:read'],
  plugins: ['plugins:read'],
  'system-settings': ['requests:read', 'routes:read', 'providers:read', 'keys:read'],
  identity: [],
};

function needsTenant(route: OperatorRouteKey, access: OperatorAccess | undefined) {
  // Generation prices are currency-scoped; model usage needs an exact tenant.
  if (route === 'pricing') return pricingAccessFor(access).models;
  return route !== 'tenants' && route !== 'service-credentials' && route !== 'plugins';
}

export function pricingAccessFor(access: OperatorAccess | undefined) {
  return {
    models: Boolean(access?.scopes?.includes('requests:read')),
    generations: Boolean(access?.scopes?.includes('prices:read')),
  };
}

function granted(access: OperatorAccess | undefined, route: OperatorRouteKey) {
  // The personal page is local to the signed-in session, never a resource grant.
  if (route === 'identity') return false;
  if (!access?.scopes) return false;
  if (route === 'pricing') {
    const { models, generations } = pricingAccessFor(access);
    return models || generations;
  }
  if (access.authorizationScope !== 'global' && (route === 'tenants' || route === 'service-credentials' || route === 'proxy-groups')) return false;
  const scopes = access.scopes;
  return requiredReads[route].every(scope => scopes.includes(scope));
}

export function needsOperatorTenant(access: OperatorAccess | undefined) {
  return operatorRouteKeys.some(route => needsTenant(route, access) && granted(access, route))
    || granted(access, 'plugins')
    || (granted(access, 'service-credentials') && Boolean(access?.scopes?.includes('service_tokens:write')));
}

export function operatorRoutesFor(access: OperatorAccess | undefined, hasTenant: boolean) {
  return operatorRouteKeys.filter(route => (hasTenant || !needsTenant(route, access)) && granted(access, route));
}
