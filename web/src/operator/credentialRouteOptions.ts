import type { ModelRouteView, ProviderType, UpstreamAccount } from '../types.js';

/** Adjacent reversed identifiers determine the shortest unique suffix in O(n log n). */
export function identitySuffixes(ids: string[]) {
  const ordered = [...new Set(ids)].map(id => ({ id, reversed: [...id].reverse().join('') })).sort((a, b) => a.reversed < b.reversed ? -1 : a.reversed > b.reversed ? 1 : 0);
  const result = new Map<string, string>();
  for (let index = 0; index < ordered.length; index++) {
    const value = ordered[index];
    let shared = 0;
    for (const other of [ordered[index - 1], ordered[index + 1]]) {
      if (!other) continue;
      let length = 0; while (length < value.id.length && value.reversed[length] === other.reversed[length]) length++;
      shared = Math.max(shared, length);
    }
    const length = Math.max(4, shared + 1);
    result.set(value.id, length < value.id.length ? `…${value.id.slice(-length)}` : value.id);
  }
  return result;
}

export function credentialRouteOptions(routes: ModelRouteView[], accounts: UpstreamAccount[], providers: ProviderType[], locale: string) {
  const zh = locale.startsWith('zh');
  const accountById = new Map(accounts.map(account => [account.id, account]));
  const providerById = new Map(providers.map(provider => [provider.id, provider]));
  const nameCounts = new Map<string, number>();
  for (const account of accounts) { const key = `${account.driver}\0${account.name}`; nameCounts.set(key, (nameCounts.get(key) ?? 0) + 1); }
  const accountSuffixes = identitySuffixes(accounts.map(account => account.id));
  // Only stable route IDs identify grants; equal model or account names do not.
  const options = [...new Map(routes.map(route => [route.id, route])).values()].map(route => {
    const candidates = route.candidate_upstream_account_ids;
    const ids = [...new Set(candidates ?? route.upstream_account_ids ?? (route.upstream_account_id && route.upstream_account_id !== '00000000-0000-0000-0000-000000000000' ? [route.upstream_account_id] : []))];
    const candidateSuffixes = identitySuffixes(ids);
    const candidateAccounts = ids.map(id => {
      const account = accountById.get(id);
      const provider = providerById.get(account?.driver ?? '');
      const duplicateName = account && (nameCounts.get(`${account.driver}\0${account.name}`) ?? 0) > 1;
      return {
        id,
        provider: provider?.display_name ?? account?.driver ?? (zh ? '提供商未知' : 'Unknown provider'),
        name: account ? `${account.name}${duplicateName ? ` (${accountSuffixes.get(id)})` : ''}` : `${zh ? '账号' : 'Account'} ${candidateSuffixes.get(id)}`,
      };
    });
    const catalogState = candidates === undefined ? 'unknown' : candidates.length === 0 ? 'empty' : 'confirmed';
    // Availability is independent from the catalog state so disabled, empty and
    // healthy scopes never share a preview group.
    const availability = !route.enabled ? 'disabled' : candidates?.length === 0 ? 'unavailable' : 'healthy';
    const state = availability === 'disabled' ? (zh ? '已停用' : 'Disabled')
      : availability === 'unavailable' ? (zh ? '无可用候选账号' : 'No eligible accounts')
      : catalogState === 'unknown' ? (zh ? '候选目录未知' : 'Candidate catalog unknown')
      : '';
    const scope = candidates === undefined ? (zh ? '候选范围未确认' : 'Candidate scope unconfirmed')
      : ids.length > 1 ? (zh ? `共享候选 · ${ids.length} 个账号` : `Shared candidates · ${ids.length} accounts`)
      : ids.length === 1 ? (zh ? '单账号' : 'Single account')
      : (zh ? '无候选账号' : 'No candidate accounts');
    const providerNames = [...new Set(candidateAccounts.map(account => account.provider))].join(' / ');
    const accountDescription = candidateAccounts.map(account => `${account.name} · ${account.provider}`).join(' / ');
    return {
      value: route.id,
      accountIds: [...ids].sort(),
      catalogState,
      availability,
      scopeIdentity: JSON.stringify([route.public_model, candidates === undefined ? 'unknown' : 'confirmed', [...ids].sort()]),
      label: route.public_model,
      chipDescription: [scope, ids.length === 1 ? candidateAccounts[0].name : providerNames].filter(Boolean).join(' · '),
      description: [state, scope, accountDescription, route.protocol, route.upstream_model !== route.public_model ? `${zh ? '上游' : 'Upstream'}: ${route.upstream_model}` : ''].filter(Boolean).join(' · '),
      accountDescription,
      scope,
      details: [
        `${zh ? '模型' : 'Model'}: ${route.public_model}`,
        `${zh ? '账号范围' : 'Account scope'}: ${scope}`,
        ...candidateAccounts.map(account => `${zh ? '提供商' : 'Provider'}: ${account.provider}; ${zh ? '账号' : 'Account'}: ${account.name}; ID: ${account.id}`),
        `${zh ? '上游模型名' : 'Upstream model name'}: ${route.upstream_model}`,
        `${zh ? '协议' : 'Protocol'}: ${route.protocol}`,
        `${zh ? '中转模型 ID' : 'Relay model ID'}: ${route.id}`,
        state,
      ].filter(Boolean).join('\n'),
      disabled: !route.enabled || candidates?.length === 0,
    };
  });
  // Account/scope descriptions already distinguish ordinary same-model routes.
  // Reserve technical suffixes for genuinely identical human-visible choices.
  const scopes = new Map<string, { total: number; enabled: number }>();
  for (const option of options) {
    const count = scopes.get(option.scopeIdentity) ?? { total: 0, enabled: 0 };
    count.total++; if (!option.disabled) count.enabled++; scopes.set(option.scopeIdentity, count);
  }
  const routeSuffixes = identitySuffixes(options.map(option => option.value));
  return options.map(option => {
    const count = scopes.get(option.scopeIdentity)!;
    return (option.disabled ? count.total : count.enabled) > 1
      ? { ...option, label: `${option.label} (${routeSuffixes.get(option.value)})` }
      : option;
  });
}
