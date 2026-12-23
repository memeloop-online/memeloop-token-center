import type { ComponentType, ReactNode } from 'react';
import type { FormProps } from '@rjsf/core/lib/components/Form.js';
import type { ProviderType } from '../types';
import { Button } from '../design-system';
import { ModelPicker } from '../ModelPicker';
import { useI18n } from '../i18n';
import { schemaFormFields } from '../SchemaTemplates';
import { safeValidator } from '../safeValidator';
import { fluentFormWidgets } from './FluentFormWidgets';
import { upstreamFormTemplates } from './UpstreamFormTemplates';
import { formJourneyCopy } from './formJourneyCopy';
import { JourneyDisclosure } from './JourneyDisclosure';

export function ProviderPicker({ providers, value, disabled, onChange }: {
  providers: ProviderType[]; value: string; disabled: boolean; onChange: (id: string) => void;
}) {
  const { t } = useI18n();
  const options = providers.map(({ id, display_name, protocols }) => {
    const label = display_name || t('providerDirectory.other');
    return { key: id, value: id, label, provider: label, upstream: '', capabilities: protocols };
  });
  return <ModelPicker label={t('providers.provider')} disabled={disabled}
    value={options.some(option => option.value === value) ? value : ''} onChange={onChange}
    groupBy="none" popupLabel={t('providers.directory')} searchPlaceholder={t('providers.searchDirectory')}
    searchAriaLabel={t('providers.searchDirectory')} emptyText={t('providers.directoryEmpty')} options={options} />;
}

export function ProviderProxyOptions({ children, invalid }: { children: ReactNode; invalid: boolean }) {
  const { t } = useI18n();
  return <JourneyDisclosure title={t('providers.proxyOptions')} invalid={invalid}>{children}</JourneyDisclosure>;
}

type Draft = Record<string, unknown>;

export function DirectProviderSetup({ Form, providers, provider, schema, draft, busy, saving, canSave, onProvider, onDraft, onSave }: {
  Form: ComponentType<FormProps>; providers: ProviderType[]; provider?: ProviderType;
  schema?: FormProps['schema']; draft?: Draft; busy: boolean; saving: boolean; canSave: boolean;
  onProvider: (id: string) => void; onDraft: (data: Draft) => void; onSave: (data: Draft) => void;
}) {
  const { t, locale } = useI18n();
  const copy = formJourneyCopy(locale);
  const keySelected = (draft?.credential as { type?: string } | undefined)?.type === 'api_key';
  const uiSchema = {
    credential: {
      ...(provider?.id === 'http-json' && keySelected ? { value: { 'ui:help': t('providers.optionalApiKey') } } : {}),
      header: { 'ui:help': copy.authenticationHeaderHint },
      prefix: { 'ui:help': copy.authenticationPrefixHint, 'ui:emptyValue': '' },
    },
    config: {
      oauth: { 'ui:widget': 'hidden' },
      ...(provider?.id === 'comfyui' ? {
        workflow_template: { 'ui:field': 'JsonObject' },
        parameter_schema: { 'ui:field': 'JsonObject' },
      } : {}),
    },
  };
  return <>
    {providers.length > 1 && <ProviderPicker providers={providers} value={provider?.id ?? ''} disabled={busy} onChange={onProvider} />}
    {schema ? <Form schema={schema} uiSchema={uiSchema} disabled={busy} formData={draft}
      onChange={({ formData }) => onDraft(formData ?? {})}
      formContext={{ providerCreate: true, fluentSecrets: true }} fields={schemaFormFields}
      validator={safeValidator} widgets={fluentFormWidgets} templates={upstreamFormTemplates}
      onSubmit={({ formData }) => { if (formData) onSave(formData); }}>
      <Button appearance="primary" type="submit" disabled={!canSave || busy}>{t(saving ? 'common.loading' : 'providers.create')}</Button>
    </Form> : <div className="empty">{t('providers.schemaMissing')}</div>}
  </>;
}
