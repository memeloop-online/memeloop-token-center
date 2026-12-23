import { useEffect, useId, useLayoutEffect, useRef, useState } from 'react';
import { apiRead } from '../api';
import { Button, DetailTooltip, FormSection, Input, Select } from '../design-system';
import { formatNumber } from '../format';
import { useI18n } from '../i18n';
import type { GroupView, KeyView, ModelRouteView, ProviderType, UpstreamAccount } from '../types';
import { JourneyDisclosure as AdvancedFormSection } from './JourneyDisclosure';
import { MultiCombobox, type ComboboxOption } from './MultiCombobox';
import { UpstreamModelCombobox } from './UpstreamModelCombobox';
import { formJourneyCopy } from './formJourneyCopy';
import { inferManagedRouteProtocol, managedRouteProtocols } from './managedModelSync';
import { providerDisplayName } from './providerDisplayName';
import { messageOf } from './scope/operatorShared';

export interface RouteDraft extends Pick<ModelRouteView, 'public_model' | 'upstream_model' | 'protocol' | 'priority'> {
  upstream_models_by_account: Record<string, string>;
  upstream_account_id: string;
  upstream_account_ids: string[];
  included_provider_group_ids: string[];
  excluded_provider_group_ids: string[];
  route_group_ids: string[];
  route_group_names: string[];
  granted_credential_ids: string[];
  custom_model_confirmed: boolean;
}
export const emptyRouteDraft: RouteDraft = {
  upstream_models_by_account: {},
  public_model: '', upstream_account_id: '', upstream_account_ids: [], upstream_model: '', protocol: 'openai', priority: 0,
  included_provider_group_ids: [], excluded_provider_group_ids: [], route_group_ids: [], route_group_names: [], granted_credential_ids: [], custom_model_confirmed: false,
};

function selections(ids: string[], options: ComboboxOption[]) {
  const byId = new Map(options.map(option => [option.value, option]));
  return ids.map((id) => byId.get(id) ?? { value: id, label: '—' });
}

function ExactCredentialCombobox({ token, tenant, credentials, value, onChange, onSelectionLabels }: {
  token: string;
  tenant: string;
  credentials: KeyView[];
  value: string[];
  onChange: (ids: string[]) => void;
  onSelectionLabels?: (labels: Record<string, string>) => void;
}) {
  const { t } = useI18n();
  const [resolved, setResolved] = useState<KeyView[]>([]);
  const [search, setSearch] = useState({ query: '', loading: false, error: '', resultId: '' });
  const sequence = useRef(0);
  const request = useRef<AbortController | undefined>(undefined);
  const scope = useRef({ token, tenant });
  const committedScope = useRef({ token, tenant });
  scope.current = { token, tenant };
  const credentialOptions = [
    ...credentials,
    ...resolved.filter((match) => !credentials.some((credential) => credential.key_id === match.key_id)),
  ].map((credential) => ({ value: credential.key_id, label: credential.alias || t('routes.unnamedCredential') }));

  const searchCredential = (query: string) => {
    request.current?.abort();
    const currentSequence = ++sequence.current;
    const keyId = query.trim();
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(keyId) || !token || !tenant) {
      setSearch({ query: '', loading: false, error: '', resultId: '' });
      return;
    }
    const controller = new AbortController();
    request.current = controller;
    const searchScope = { token, tenant };
    const queryParameters = new URLSearchParams({ tenant_external_id: tenant, key_id: keyId, limit: '1' });
    setSearch({ query: keyId, loading: true, error: '', resultId: '' });
    void apiRead<KeyView[]>(`/internal/v1/keys?${queryParameters}`, token, {
      // An exact lookup retries on operator action.
      attempts: 1,
      signal: controller.signal,
    }).then((matches) => {
      if (controller.signal.aborted || currentSequence !== sequence.current
        || scope.current.token !== searchScope.token || scope.current.tenant !== searchScope.tenant) return;
      setResolved((current) => [
        ...matches,
        ...current.filter((credential) => value.includes(credential.key_id)
          && !matches.some((match) => match.key_id === credential.key_id)),
      ]);
      setSearch({ query: keyId, loading: false, error: '', resultId: matches[0]?.key_id ?? '' });
    }).catch((reason) => {
      if (controller.signal.aborted || currentSequence !== sequence.current
        || scope.current.token !== searchScope.token || scope.current.tenant !== searchScope.tenant) return;
      setSearch({ query: keyId, loading: false, error: messageOf(reason, t('routes.credentialSearchFailed')), resultId: '' });
    });
  };

  useLayoutEffect(() => {
    if (committedScope.current.token === token && committedScope.current.tenant === tenant) return;
    committedScope.current = { token, tenant };
    request.current?.abort();
    sequence.current += 1;
    setResolved([]);
    setSearch({ query: '', loading: false, error: '', resultId: '' });
  }, [token, tenant]);
  useLayoutEffect(() => () => {
    request.current?.abort();
    sequence.current += 1;
  }, []);
  useEffect(() => {
    setResolved((current) => current.filter((credential) => value.includes(credential.key_id) || credential.key_id === search.resultId));
  }, [value, search.resultId]);

  return <MultiCombobox label={t('routes.exactCredentials')} options={credentialOptions} value={selections(value, credentialOptions)} onChange={(selected) => { onSelectionLabels?.(Object.fromEntries(selected.filter(item => credentialOptions.some(option => option.value === item.value)).map(item => [item.value, item.label]))); onChange(selected.map((item) => item.value)); }} placeholder={t('routes.searchCredentials')} emptyText={t('groups.noMatches')} removeLabel={(name) => t('groups.removeMember', { name })} hint={t('routes.exactCredentialsHint')} onQueryChange={searchCredential} loading={search.loading} loadingText={t('routes.credentialSearchLoading')} error={search.error} retryLabel={t('common.retry')} onRetry={() => searchCredential(search.query)} />;
}

function explicitModels(ids: string[], models: Record<string, string> = {}) {
  const selected = new Set(ids);
  return Object.fromEntries(Object.entries(models).filter(([id]) => selected.has(id)));
}

export function routeRequest(draft: RouteDraft, customModelConfirmed: boolean) {
  const { upstream_account_id: _legacyAccountId, ...request } = draft;
  const upstream_model = draft.upstream_model.trim();
  const upstream_models_by_account = Object.fromEntries(
    Object.entries(explicitModels(draft.upstream_account_ids, draft.upstream_models_by_account))
      .filter(([, name]) => name.trim() && name.trim() !== upstream_model)
      .map(([id, name]) => [id, name.trim()]),
  );
  return { ...request, upstream_model, upstream_models_by_account, custom_model_confirmed: customModelConfirmed };
}

export function RouteFields({ token, tenant, draft, existingSelection, upstreams, providers, providerGroups, routeGroups, credentials, onChange, onCatalogValidity }: {
  token: string;
  tenant: string;
  draft: RouteDraft;
  existingSelection: boolean;
  upstreams: UpstreamAccount[];
  providers: ProviderType[];
  providerGroups: GroupView[];
  routeGroups: GroupView[];
  credentials: KeyView[];
  onChange: (draft: RouteDraft) => void;
  onCatalogValidity: (valid: boolean, allowCustom: boolean) => void;
}) {
  const { locale, t } = useI18n();
  const knownProtocols = managedRouteProtocols;
  const journey = formJourneyCopy(locale);
  const priorityHintId = useId();
  const protocolId = useId();
  const labelScope = JSON.stringify([token, tenant]);
  const [credentialLabels, setCredentialLabels] = useState<{ scope: string; labels: Record<string, string> }>();
  const includedAccountIds = providerGroups.filter((group) => draft.included_provider_group_ids.includes(group.id)).flatMap((group) => group.member_ids);
  const excludedAccountIds = new Set(providerGroups.filter((group) => draft.excluded_provider_group_ids.includes(group.id)).flatMap((group) => group.member_ids));
  const candidateIds = [...new Set([...draft.upstream_account_ids, ...includedAccountIds])].filter((id) => !excludedAccountIds.has(id));
  const candidateProtocolSets = candidateIds.map((id) => {
    const account = upstreams.find((value) => value.id === id);
    return providers.find((value) => value.id === account?.driver)?.protocols;
  });
  const supportedByAll = candidateIds.length === 0 || candidateProtocolSets.some((values) => !values)
    ? knownProtocols
    : knownProtocols.filter((protocol) => candidateProtocolSets.every((values) => values?.includes(protocol)));
  const selectedManagedProtocol = inferManagedRouteProtocol(draft.protocol);
  const protocolCompatible = selectedManagedProtocol !== undefined && supportedByAll.includes(selectedManagedProtocol);
  const models = draft.upstream_models_by_account;
  const defaultIds = candidateIds.filter(id => !models[id]?.trim());
  const splitCatalog = defaultIds.length !== candidateIds.length;
  const [checks, setChecks] = useState<Record<string, { valid: boolean; allowCustom: boolean }>>({});
  const report = (id: string) => (valid: boolean, allowCustom: boolean) =>
    setChecks(previous => ({ ...previous, [id]: { valid, allowCustom } }));
  const activeChecks = candidateIds.map(id => checks[models[id]?.trim() ? id : '']);
  const valid = protocolCompatible && candidateIds.length > 0 && activeChecks.every(check => check?.valid);
  const allowCustom = activeChecks.some(check => check?.allowCustom);
  const notifyValidity = useRef(onCatalogValidity);
  useLayoutEffect(() => { notifyValidity.current = onCatalogValidity; }, [onCatalogValidity]);
  useLayoutEffect(() => { notifyValidity.current(valid, allowCustom); }, [valid, allowCustom]);
  const changeDefault = (upstream_model: string) => onChange({
    ...draft, upstream_model,
    public_model: !draft.public_model.trim() || draft.public_model === draft.upstream_model ? upstream_model : draft.public_model,
    custom_model_confirmed: false,
  });
  const pickerProps = { token, tenant, upstreams, providers, protocol: draft.protocol, customModelConfirmed: draft.custom_model_confirmed };
  const defaultLabel = t('routes.defaultModel');
  const singleProtocol = candidateIds.length > 0
    ? knownProtocols.filter((protocol) => candidateProtocolSets.every((values) => values && values.length > 0 && values.includes(protocol)))
    : [];
  const singleProtocolKey = singleProtocol.join(',');
  useEffect(() => {
    if (singleProtocol.length === 1 && draft.protocol !== singleProtocol[0]) onChange({ ...draft, protocol: singleProtocol[0] });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [singleProtocolKey, draft.protocol]);
  const upstreamOptions = upstreams.map((value) => ({ value: value.id, label: value.name, description: providerDisplayName(value.driver, providers, locale), details: `${value.name} · ${providerDisplayName(value.driver, providers, locale)}` }));
  const providerGroupOptions = providerGroups.map((value) => ({ value: value.id, label: value.name, description: t('groups.memberCount', { count: formatNumber(value.member_count, locale) }) }));
  const routeGroupOptions = routeGroups.map((value) => ({ value: value.id, label: value.name, description: t('groups.memberCount', { count: formatNumber(value.member_count, locale) }) }));
  const routeGroupValue = [
    ...selections(draft.route_group_ids, routeGroupOptions),
    ...draft.route_group_names.map((name) => ({ value: `new:${name}`, label: name, created: true })),
  ];
  const priorityValid = Number.isInteger(draft.priority) && Math.abs(draft.priority) <= 1000000;
  return <div className="route-form-sections form-journey">
    <FormSection title={t('routes.identitySection')} description={t('routes.identityHint')}>
    <label>{t('routes.publicModel')} · {t('connection.required')}<Input required value={draft.public_model} onChange={(_, data) => onChange({ ...draft, public_model: data.value })} /></label>
    </FormSection><FormSection title={t('routes.upstreamSection')}>
    <MultiCombobox label={t('routes.explicitUpstreams')} options={upstreamOptions} value={selections(draft.upstream_account_ids, upstreamOptions)} onChange={(selected) => {
      const upstream_account_ids = selected.map((item) => item.value);
      const upstream_account_id = upstream_account_ids[0] ?? '';
      onChange({ ...draft, upstream_account_id, upstream_account_ids, upstream_models_by_account: explicitModels(upstream_account_ids, models) });
    }} placeholder={t('routes.searchUpstreams')} emptyText={t('groups.noMatches')} removeLabel={(name) => t('groups.removeMember', { name })} hint={t('routes.explicitUpstreamsHint')} />
    <AdvancedFormSection action title={journey.candidates} description={journey.candidatesHint}>
    <div className="route-group-grid">
      <MultiCombobox label={t('routes.includeProviderGroups')} options={providerGroupOptions} value={selections(draft.included_provider_group_ids, providerGroupOptions)} onChange={(selected) => onChange({ ...draft, included_provider_group_ids: selected.map((item) => item.value) })} placeholder={t('routes.searchProviderGroups')} emptyText={t('groups.noMatches')} removeLabel={(name) => t('groups.removeMember', { name })} />
      <MultiCombobox label={t('routes.excludeProviderGroups')} options={providerGroupOptions} value={selections(draft.excluded_provider_group_ids, providerGroupOptions)} onChange={(selected) => onChange({ ...draft, excluded_provider_group_ids: selected.map((item) => item.value) })} placeholder={t('routes.searchProviderGroups')} emptyText={t('groups.noMatches')} removeLabel={(name) => t('groups.removeMember', { name })} hint={t('routes.exclusionWins')} />
    </div>
    </AdvancedFormSection>
    <div className="route-protocol-field"><div className="route-protocol-heading"><label htmlFor={protocolId}>{t('routes.protocol')}</label><DetailTooltip content={t('routes.protocolCompatibilityHint')}><Button appearance="subtle" type="button">{journey.protocolHelp}</Button></DetailTooltip></div><Select id={protocolId} aria-invalid={!protocolCompatible} value={draft.protocol} onChange={(event) => onChange({ ...draft, protocol: event.target.value })}>{knownProtocols.map((protocol) => <option disabled={candidateIds.length > 0 && !supportedByAll.includes(protocol)} key={protocol} value={protocol}>{protocol === 'generation' ? t('routes.generation') : protocol === 'openai-audio' ? 'OpenAI Audio' : protocol === 'anthropic' ? 'Anthropic' : 'OpenAI'}</option>)}</Select></div>
    {!protocolCompatible && <p className="field-error" role="alert">{t('routes.protocolIncompatible')}</p>}
    {splitCatalog && !defaultIds.length
      ? <label>{defaultLabel}<Input required value={draft.upstream_model} onChange={(_, data) => changeDefault(data.value)} /></label>
      : <div role="group" aria-label={defaultLabel}>
        <UpstreamModelCombobox {...pickerProps} existingSelection={existingSelection}
          accountIds={splitCatalog ? defaultIds : draft.upstream_account_ids}
          includedProviderGroupIds={splitCatalog ? [] : draft.included_provider_group_ids}
          excludedProviderGroupIds={splitCatalog ? [] : draft.excluded_provider_group_ids}
          syncAccountIds={defaultIds} value={draft.upstream_model} onChange={changeDefault}
          onProtocolInferred={(protocol) => { const inferredProtocol = inferManagedRouteProtocol(protocol); if (inferredProtocol && draft.protocol !== inferredProtocol) onChange({ ...draft, protocol: inferredProtocol }); }}
          onValidityChange={report('')} />
      </div>}
    {draft.upstream_account_ids.length > 0 && <div className="route-group-grid">
      <small className="field-hint">{t('routes.accountMappingHint')}</small>
      {selections(draft.upstream_account_ids, upstreamOptions).map(({ value: id, label }) => {
        const editingModel = models[id] !== undefined;
        const update = (name?: string) => {
          const next = { ...models };
          if (name === undefined) delete next[id];
          else next[id] = name;
          onChange({ ...draft, upstream_models_by_account: next });
        };
        return <div key={id} role="group" aria-label={label}>
          <div className="route-protocol-heading">
            <strong>{label}</strong>
            <Button type="button" appearance="subtle" onClick={() => update(editingModel ? undefined : '')}>
              {t(editingModel ? 'routes.useDefault' : 'routes.setModel')}
            </Button>
          </div>
          {editingModel && <UpstreamModelCombobox {...pickerProps} accountIds={[id]} syncAccountIds={[id]}
            includedProviderGroupIds={[]} excludedProviderGroupIds={[]} value={models[id]}
            existingSelection={existingSelection && Boolean(models[id])}
            onChange={update} onValidityChange={report(id)} />}
        </div>;
      })}
    </div>}
    <AdvancedFormSection action title={journey.priority} invalid={!priorityValid}>
    <label>{t('routes.priority')}<Input type="number" required step={1} aria-invalid={!priorityValid} aria-describedby={priorityHintId} min={-1000000} max={1000000} value={Number.isNaN(draft.priority) ? '' : String(draft.priority)} onChange={(event) => onChange({ ...draft, priority: event.target.valueAsNumber })} /></label><small id={priorityHintId} className={priorityValid ? 'field-hint' : 'field-error'}>{t('routes.priorityHint')}</small>
    </AdvancedFormSection>
    </FormSection><AdvancedFormSection action title={journey.routeAccess} description={t('routes.accessHint')}>
    <MultiCombobox label={t('routes.routeGroups')} options={routeGroupOptions} value={routeGroupValue} onChange={(selected) => onChange({ ...draft, route_group_ids: selected.filter((item) => !item.created).map((item) => item.value), route_group_names: selected.filter((item) => item.created).map((item) => item.label) })} placeholder={t('routes.searchOrCreateRouteGroups')} emptyText={t('groups.noMatches')} removeLabel={(name) => t('groups.removeMember', { name })} allowCreate createLabel={(name) => t('routes.createRouteGroupNamed', { name })} hint={t('routes.routeGroupsHint')} />
    <AdvancedFormSection action title={t('routes.individualGrants', { count: draft.granted_credential_ids.length })} description={t('routes.individualGrantsHint')}>
      <ExactCredentialCombobox token={token} tenant={tenant} credentials={credentials} value={draft.granted_credential_ids} onChange={(granted_credential_ids) => onChange({ ...draft, granted_credential_ids })} onSelectionLabels={labels => setCredentialLabels({ scope: labelScope, labels })} />
    </AdvancedFormSection>
    </AdvancedFormSection>
    <section className="form-journey-preview" aria-label={journey.preview}>
      <h4>{journey.preview}</h4>
      <dl><div><dt>{t('routes.publicModel')}</dt><dd>{draft.public_model.trim() || journey.noModel}</dd></div>
        <div><dt>{splitCatalog ? defaultLabel : t('routes.upstreamModel')}</dt><dd>{draft.upstream_model.trim() || journey.noModel}</dd></div>
        <div><dt>{t('routes.upstream')}</dt><dd>{candidateIds.length ? candidateIds.map(id => {
          const account = upstreams.find(value => value.id === id);
          const model = models[id]?.trim() || draft.upstream_model.trim() || journey.noModel;
          const label = `${account?.name?.trim() || t('routes.listUnknownAccount')} · ${providerDisplayName(account?.driver, providers, locale)}${splitCatalog ? ` → ${model}` : ''}`;
          return <DetailTooltip key={id} content={label}><span tabIndex={0} className="route-scope-item">{label}</span></DetailTooltip>;
        }) : journey.noUpstream}</dd></div>
        <div><dt>{t('routes.routeGroups')} ({formatNumber(routeGroupValue.length, locale)})</dt>
          <dd>{routeGroupValue.length ? routeGroupValue.map(group => <span className="route-scope-item" key={group.value}>
            {group.created ? t('routes.newGroup', { name: group.label }) : routeGroups.find(value => value.id === group.value)?.name ?? t('routes.listUnknownGroup')}
          </span>) : '—'}</dd>
        </div>
        <div><dt>{t('routes.individualGrants', { count: draft.granted_credential_ids.length })}</dt>
          <dd>{draft.granted_credential_ids.length ? draft.granted_credential_ids.map(id => <span key={id} className="route-scope-item">
            {credentials.find(value => value.key_id === id)?.alias ?? (credentialLabels?.scope === labelScope ? credentialLabels.labels[id] : undefined) ?? t('routes.unnamedCredential')}
          </span>) : '—'}</dd>
        </div></dl>
    </section>
  </div>;
}
