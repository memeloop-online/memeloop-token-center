import type { ModelRouteView, ProviderType, UpstreamAccount } from '../types.js';
import { identitySuffixes } from './credentialRouteOptions.js';
import { inferManagedRouteProtocol, type ManagedRouteProtocol } from './managedModelSync.js';

export interface SharedRouteAccount {
  routeId: string;
  accountId: string;
  sourceName: string;
  upstreamModel: string;
  protocol: ManagedRouteProtocol;
  label: string;
}

// Call only for a resolved candidate. Provider-group members use the route
// default even when a stale override remains for a formerly direct account.
export function routeAccountModel(tenant: string, route: ModelRouteView, account: UpstreamAccount, direct: boolean) {
  if (!tenant || route.tenant_external_id !== tenant || !route.enabled || account.status !== 'active') return;
  if (route.tenant_id && account.tenant_id && account.tenant_id !== route.tenant_id) return;
  if (account.tenant_external_id ? account.tenant_external_id !== tenant
    : !route.tenant_id || account.tenant_id !== route.tenant_id) return;
  return (direct && route.upstream_models_by_account?.[account.id]?.trim()) || route.upstream_model.trim();
}

// Only the resolved range accounts for both provider-group inclusion and
// exclusion. Never reconstruct an unknown range from the explicit accounts.
export function sharedRouteAccounts(tenant: string, routes: ModelRouteView[], accounts: UpstreamAccount[], providers: ProviderType[]) {
  if (!tenant) return [];
  const byId = new Map(accounts.map(account => [account.id, account]));
  const byDriver = new Map(providers.map(provider => [provider.id, provider]));
  const choices: SharedRouteAccount[] = [];
  const labels = new Set<string>();
  const duplicates = new Set<string>();
  for (const route of routes) {
    if (!route.enabled || route.tenant_external_id !== tenant || !route.candidate_upstream_account_ids?.length) continue;
    const candidates = new Set(route.candidate_upstream_account_ids);
    if (candidates.size < 2) continue;
    const protocol = inferManagedRouteProtocol(route.protocol);
    if (!protocol || protocol !== route.protocol) continue;
    const direct = new Set(route.upstream_account_ids ?? [route.upstream_account_id]);
    for (const accountId of candidates) {
      const account = byId.get(accountId);
      if (!account) continue;
      const upstreamModel = routeAccountModel(tenant, route, account, direct.has(accountId));
      if (!upstreamModel) continue;
      const provider = byDriver.get(account.driver);
      if (!provider?.protocols.includes(protocol)) continue;
      const label = `${route.public_model} · ${account.name} (${provider.display_name}) → ${upstreamModel} · ${protocol}`;
      if (labels.has(label)) duplicates.add(label);
      labels.add(label);
      choices.push({ routeId: route.id, accountId, sourceName: route.public_model, upstreamModel, protocol, label });
    }
  }
  if (duplicates.size) {
    const accountSuffix = identitySuffixes(choices.map(choice => choice.accountId));
    const routeSuffix = identitySuffixes(choices.map(choice => choice.routeId));
    for (const choice of choices) {
      if (duplicates.has(choice.label)) choice.label += ` (${accountSuffix.get(choice.accountId)} · ${routeSuffix.get(choice.routeId)})`;
    }
  }
  return choices;
}
