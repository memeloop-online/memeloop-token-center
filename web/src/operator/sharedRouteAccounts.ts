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
      if (!account || account.status !== 'active') continue;
      if (route.tenant_id && account.tenant_id && account.tenant_id !== route.tenant_id) continue;
      if (account.tenant_external_id ? account.tenant_external_id !== tenant
        : !route.tenant_id || account.tenant_id !== route.tenant_id) continue;
      const provider = byDriver.get(account.driver);
      if (!provider?.protocols.includes(protocol)) continue;
      const override = direct.has(accountId) && route.upstream_models_by_account?.[accountId]?.trim();
      const upstreamModel = override || route.upstream_model.trim();
      if (!upstreamModel) continue;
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
