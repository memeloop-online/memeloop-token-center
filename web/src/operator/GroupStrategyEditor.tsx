import { Field, Input, Notice, Select } from '../design-system';
import RjsfForm from '@rjsf/core/lib/components/Form.js';
import type { RJSFSchema } from '@rjsf/utils';
import { useEffect, useRef, useState } from 'react';
import { api, ApiError } from '../api';
import { localizeSchema, useI18n } from '../i18n';
import { schemaFormTemplates } from '../SchemaTemplates';
import { safeValidator } from '../safeValidator';
import { hasInvalidResources, resourceSelectorUiSchema, SchemaResourceSelector } from '../SchemaResourceSelector';
import { SchemaResourceChoice } from '../SchemaResourceChoice';
import { applyResourceChoice, emptyResourceChoice, matchesResourceChoice, resourceChoiceHint } from '../resourceChoice';
import { quotaChoiceLabel, useGroupQuotaChoices } from './useGroupQuotaChoices';
import type { ComboboxOption } from './MultiCombobox';
import './groupStrategy.css';
import type { GroupView } from '../types';

export interface GroupRoutingStrategyOption {
  id: string;
  version: string;
  schema: RJSFSchema;
  default: Record<string, unknown>;
}

/** Parent keys by tenant, token, kind and group. Refresh never discards edits. */
export function GroupStrategyEditor({ kind, token, tenant, group, accounts = [], resourcesComplete = true, onChanged, onSaved }: {
  kind: 'provider' | 'route'; token: string; tenant: string; group: GroupView; accounts?: ComboboxOption[]; resourcesComplete?: boolean; onChanged: () => Promise<void>; onSaved?: (group: GroupView) => void;
}) {
  const { locale, t } = useI18n();
  const [catalog, setCatalog] = useState<GroupRoutingStrategyOption[]>([]);
  const [loading, setLoading] = useState(true);
  const [catalogError, setCatalogError] = useState('');
  const [reload, setReload] = useState(0);
  const [pluginId, setPluginId] = useState(group.routing_strategy?.plugin_id ?? '');
  const [config, setConfig] = useState(group.routing_strategy?.config ?? {});
  const [priority, setPriority] = useState(String(group.routing_priority ?? 0));
  const [snapshot, setSnapshot] = useState(group);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [needsRefresh, setNeedsRefresh] = useState(false);
  const [needsListRefresh, setNeedsListRefresh] = useState(false);
  const mounted = useRef(true);
  useEffect(() => {
    // Rename/member writes advance the revision while retaining the strategy version.
    // Strategy changes retain the draft's revision for conflict detection.
    setSnapshot(current => group.updated_at > current.updated_at && (group.strategy_version ?? 0) === (current.strategy_version ?? 0) ? group : current);
  }, [group]);
  useEffect(() => { mounted.current = true; return () => { mounted.current = false; }; }, []);
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true); setCatalogError('');
    void api<GroupRoutingStrategyOption[]>('/internal/v1/plugins/group-routing-strategies', token,
      { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]) })
      .then(value => { if (!controller.signal.aborted) setCatalog(value.filter(item => item.version === 'group-routing-v1')); })
      .catch(reason => { if (!controller.signal.aborted) setCatalogError(t('groups.strategyCatalogFailed')); })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [token, reload]);
  const option = catalog.find(value => value.id === pluginId);
  const schema = localizeSchema<RJSFSchema>(option?.schema ?? { type: 'object', properties: {} }, locale);
  const choice = resourceChoiceHint(schema);
  const quotaChoices = useGroupQuotaChoices(catalog.some(item => resourceChoiceHint(item.schema)?.source === 'group-quota-windows'), choice?.source === 'group-quota-windows', accounts, token, tenant);
  const choiceOptions = choice?.source === 'group-quota-windows' ? quotaChoices.options : [];
  const savedChoiceMatches = (data: Record<string, unknown>) => Boolean(choice && pluginId === snapshot.routing_strategy?.plugin_id
    && Object.keys(choice.bindings).every(field => typeof data[field] === 'string' && (data[field] as string).length > 0 && data[field] === snapshot.routing_strategy?.config[field]));
  const savedData = Object.fromEntries(Object.entries(choice?.bindings ?? {}).map(([field, attribute]) => [attribute, String(snapshot.routing_strategy?.config[field] ?? '')]));
  const savedChoice = savedChoiceMatches(config) ? { value: JSON.stringify(savedData), data: savedData,
    label: choice?.source === 'group-quota-windows' ? quotaChoiceLabel(savedData.provider ?? '', { id: savedData.window_id ?? '', label: savedData.window_id ?? '', period_seconds: null }, t) : t('resourceChoice.saved') } : undefined;
  const selectedChoice = choice && (choiceOptions.find(item => matchesResourceChoice(choice, item, config)) ?? savedChoice);
  const visibleChoices = selectedChoice && !choiceOptions.some(item => item.value === selectedChoice.value) ? [selectedChoice, ...choiceOptions] : choiceOptions;
  const invalidChoice = Boolean(choice && !selectedChoice);
  useEffect(() => {
    if (resourcesComplete && choice?.autoSelectSingle && emptyResourceChoice(choice, config) && choiceOptions.length === 1
      && (choice.source !== 'group-quota-windows' || (quotaChoices.complete && !quotaChoices.busy && !quotaChoices.error))) {
      setConfig(current => emptyResourceChoice(choice, current) ? applyResourceChoice(choice, choiceOptions[0], current) : current);
    }
  }, [resourcesComplete, choice, choiceOptions, quotaChoices.complete, quotaChoices.busy, quotaChoices.error, config]);
  const uiSchema = { ...resourceSelectorUiSchema(schema), ...Object.fromEntries(Object.keys(choice?.bindings ?? {}).map(field => [field, { 'ui:widget': 'hidden' }])) };
  const formContext = { resources: { 'group-accounts': accounts } };
  const invalidResources = hasInvalidResources(schema, config, formContext);
  const dirty = pluginId !== (snapshot.routing_strategy?.plugin_id ?? '') || priority !== String(snapshot.routing_priority ?? 0)
    || JSON.stringify(config) !== JSON.stringify(snapshot.routing_strategy?.config ?? {});
  function restore() {
    setPluginId(snapshot.routing_strategy?.plugin_id ?? ''); setConfig(snapshot.routing_strategy?.config ?? {});
    setPriority(String(snapshot.routing_priority ?? 0)); setMessage(''); if (!needsRefresh) setError('');
  }
  const validPriority = /^-?\d+$/.test(priority) && Number(priority) >= -2147483648 && Number(priority) <= 2147483647;
  async function refresh() {
    const query = new URLSearchParams({ tenant_external_id: tenant });
    const groups = await api<GroupView[]>(`/internal/v1/${kind}-groups?${query}`, token, { signal: AbortSignal.timeout(10_000) });
    const current = groups.find(value => value.id === group.id);
    if (!current) throw new Error(t('groups.strategyMissingGroup'));
    if (!mounted.current) return;
    setSnapshot(current); onSaved?.(current);
    await onChanged();
    if (mounted.current) setNeedsRefresh(false);
  }
  async function save(formData: Record<string, unknown>) {
    if (saving || !token || !tenant || !validPriority || needsRefresh || (pluginId && (!option || loading || catalogError || (choice && !savedChoiceMatches(formData) && !choiceOptions.some(item => matchesResourceChoice(choice, item, formData))) || hasInvalidResources(schema, formData, formContext)))) return;
    setSaving(true); setError(''); setMessage('');
    try {
      const saved = await api<GroupView>(`/internal/v1/${kind}-groups/${encodeURIComponent(group.id)}/routing-strategy`, token, {
        method: 'PUT', body: JSON.stringify({ tenant_external_id: tenant, expected_updated_at: snapshot.updated_at,
          expected_strategy_version: snapshot.strategy_version ?? 0, routing_priority: Number(priority),
          routing_strategy: pluginId ? { plugin_id: pluginId, config: formData } : null }),
      });
      if (!mounted.current) return;
      setSnapshot(saved); onSaved?.(saved); setMessage(t('groups.strategySaved'));
      try { await onChanged(); if (mounted.current) setNeedsListRefresh(false); } catch { if (mounted.current) { setNeedsListRefresh(true); setError(t('groups.strategyRefreshAfterSave')); } }
    } catch (reason) {
      if (!mounted.current) return;
      if (reason instanceof ApiError && reason.status === 409) {
        setNeedsRefresh(true);
        try { await refresh(); if (mounted.current) setError(t('groups.strategyConflict')); }
        catch { if (mounted.current) setError(t('groups.strategyRefreshFailed')); }
      } else setError(t('groups.strategySaveFailed'));
    } finally { if (mounted.current) setSaving(false); }
  }
  return <section className="form-panel group-strategy-editor" aria-label={t('groups.strategy')}>
    <h3>{t('groups.strategy')}</h3>
    <p className="muted">{t('groups.strategyHelp')}</p>
    {loading && <p role="status">{t('common.loading')}</p>}
    {catalogError && <div role="alert">{catalogError}<button type="button" onClick={() => setReload(value => value + 1)}>{t('common.retry')}</button></div>}
    {error && <Notice>{error}</Notice>}
    {message && <div className="notice success" role="status">{message}</div>}
    {needsListRefresh && <button type="button" disabled={saving} onClick={async () => {
      setSaving(true);
      try { await onChanged(); if (mounted.current) { setNeedsListRefresh(false); setError(''); } }
      catch { if (mounted.current) setError(t('groups.strategyRefreshAfterSave')); }
      finally { if (mounted.current) setSaving(false); }
    }}>{t('common.retry')}</button>}
    {needsRefresh && <button type="button" disabled={saving} onClick={async () => {
      setSaving(true);
      try { await refresh(); if (mounted.current) setError(t('groups.strategyConflict')); }
      catch { if (mounted.current) setError(t('groups.strategyRefreshFailed')); }
      finally { if (mounted.current) setSaving(false); }
    }}>{t('common.retry')}</button>}
    <Field label={t('groups.strategy')}><Select disabled={saving || loading || Boolean(catalogError)} value={pluginId} onChange={event => { setPluginId(event.target.value); setConfig(catalog.find(value => value.id === event.target.value)?.default ?? {}); setMessage(''); }}>
      <option value="">{t('groups.strategyNative')}</option>
      {pluginId && !option && <option value={pluginId} disabled>{t('groups.strategyUnavailable')}</option>}
      {catalog.map((value, index) => <option key={value.id} value={value.id}>{localizeSchema(value.schema, locale).title || t('groups.strategyUnnamed', { number: index + 1 })}</option>)}
    </Select></Field>
    {pluginId && !option && !loading && <p role="alert">{t('groups.strategyUnavailable')}</p>}
    {option && schema.description && !choice && <p className="field-hint">{schema.description}</p>}
    <Field label={t('groups.strategyPriority')}><Input type="number" step="1" min={-2147483648} max={2147483647} value={priority} disabled={saving} onChange={event => { setPriority(event.target.value); setMessage(''); }} /></Field>
    <p className="muted">{t('groups.strategyPriorityHelp')}</p>
    {dirty && <button type="button" className="secondary" disabled={saving} onClick={restore}>{t('groups.strategyRestore')}</button>}
    {pluginId ? <RjsfForm key={pluginId} idPrefix={`group-strategy-${group.id}`} schema={{ ...schema, title: undefined, description: undefined }} uiSchema={uiSchema}
      fields={{ OrderedResources: SchemaResourceSelector }} formContext={formContext}
      formData={config} validator={safeValidator} templates={schemaFormTemplates} disabled={saving}
      noHtml5Validate onChange={({ formData }) => { setConfig(formData ?? {}); setMessage(''); }} onSubmit={({ formData }) => void save(formData ?? {})}>
      {choice && <SchemaResourceChoice options={visibleChoices} value={selectedChoice?.value} description={schema.description}
        busy={quotaChoices.busy} error={choice.source === 'group-quota-windows' ? quotaChoices.error : t('resourceSelector.unavailable')} disabled={saving}
        onRetry={quotaChoices.retry} onChange={item => { setConfig(current => applyResourceChoice(choice, item, current)); setMessage(''); }} />}
      <button type="submit" disabled={saving || !token || !tenant || !validPriority || invalidResources || invalidChoice || needsRefresh || Boolean(pluginId && (!option || loading || catalogError))}>{t('groups.strategySave')}</button>
    </RjsfForm> : <button type="button" disabled={saving || !token || !tenant || !validPriority || needsRefresh} onClick={() => void save({})}>{t('groups.strategySave')}</button>}
  </section>;
}
