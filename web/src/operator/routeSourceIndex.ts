import type { GroupView, ProviderType, UpstreamAccount } from '../types';
import type { Locale } from '../i18n';
import { canonicalProviderDriver, providerDisplayName } from './providerDisplayName';

export interface RouteSourceIndex {
  accountNames: ReadonlyMap<string, string>;
  groupNames: ReadonlyMap<string, string>;
}

/** Build directory relationships once per scope, rather than scanning them inside every row. */
export function routeSourceIndex(accounts: readonly UpstreamAccount[], groups: readonly GroupView[], providers: readonly ProviderType[], locale: Locale): RouteSourceIndex {
  const nameCounts = new Map<string, number>();
  for (const account of accounts) nameCounts.set(account.name, (nameCounts.get(account.name) ?? 0) + 1);
  const providerById = new Map(providers.map(provider => [provider.id, provider]));
  const accountNames = new Map<string, string>();
  for (const account of accounts) {
    const provider = providerById.get(canonicalProviderDriver(account.driver) ?? '');
    let endpoint: string | undefined;
    if ((nameCounts.get(account.name) ?? 0) > 1 && typeof account.config.base_url === 'string') {
      try { endpoint = new URL(account.config.base_url).host; } catch { /* Invalid endpoints remain absent. */ }
    }
    accountNames.set(account.id, [account.name, provider && providerDisplayName(account.driver, [provider], locale), endpoint].filter(Boolean).join(' · '));
  }
  return { accountNames, groupNames: new Map(groups.map(group => [group.id, group.name])) };
}
