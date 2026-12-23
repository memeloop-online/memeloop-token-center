import { createContext, useContext, type ReactNode } from 'react';
import { canExpand, type ObjectFieldTemplateProps } from '@rjsf/utils';
import ObjectFieldTemplate from '@rjsf/core/lib/components/templates/ObjectFieldTemplate.js';
import { schemaFormTemplates } from '../SchemaTemplates';
import { useI18n } from '../i18n';
import { FormSection } from '../design-system';
import { JourneyDisclosure as AdvancedFormSection } from './JourneyDisclosure';
import { formJourneyCopy } from './formJourneyCopy';
import { AdditionalPropertyTemplate, AddPropertyButton } from './AdditionalPropertyTemplate';
import './operatorFormSurfaces.css';
import './formJourney.css';

// Keep the credential at its original schema path while placing it after the endpoint.
const CreationCredential = createContext<ReactNode>(null);

function UpstreamObjectTemplate(props: ObjectFieldTemplateProps) {
  const credential = useContext(CreationCredential);
  const { t, locale } = useI18n();
  const copy = formJourneyCopy(locale);
  if (props.fieldPathId.path.length === 0 && !props.registry.formContext?.providerConfigRoot && props.schema.properties?.name && props.schema.properties?.config) {
    const identity = props.properties.filter((field) => field.name !== 'config' && field.name !== 'credential');
    return <div className="upstream-form-sections">
      <FormSection title={props.registry.formContext?.providerIdentityTitle ?? t('connection.identitySection')}>{identity.map((field) => field.content)}{props.registry.formContext?.providerIdentity}</FormSection>
      <CreationCredential.Provider value={props.properties.find(field => field.name === 'credential')?.content}>
        {props.properties.find((field) => field.name === 'config')?.content}
      </CreationCredential.Provider>
      {props.registry.formContext?.providerAuthentication}
      {props.registry.formContext?.providerRouting}
    </div>;
  }
  if (props.fieldPathId.path.at(-1) === 'credential') {
    const advancedNames = ['header', 'prefix'].filter(name => !props.schema.required?.includes(name));
    const proxyNames = ['proxy_url', 'proxy_network_scope'].filter(name => !props.schema.required?.includes(name));
    const fixedNames = ['type', 'proxy_network_scope'].filter(name => {
      const schema = props.schema.properties?.[name];
      return schema && typeof schema === 'object' && schema.const !== undefined && !props.errorSchema?.[name];
    });
    const fields = props.properties.filter(field => !fixedNames.includes(field.name));
    const advanced = fields.filter(field => !field.hidden && advancedNames.includes(field.name));
    const proxy = fields.filter(field => !field.hidden && proxyNames.includes(field.name));
    const main = fields.filter(field => !advanced.includes(field) && !proxy.includes(field));
    return <div className="upstream-form-sections">
      <div hidden>{props.properties.filter(field => fixedNames.includes(field.name)).map(field => field.content)}</div>
      <ObjectFieldTemplate {...props} title="" description={undefined} properties={main} />
      {proxy.length > 0 && <AdvancedFormSection title={t('providers.proxyOptions')} invalid={proxy.some(field => Boolean(props.errorSchema?.[field.name]))}>{proxy.map(field => field.content)}</AdvancedFormSection>}
      {advanced.length > 0 && <AdvancedFormSection title={copy.advancedAuthentication} description={copy.advancedAuthenticationHint} invalid={advanced.some(field => Boolean(props.errorSchema?.[field.name]))}>{advanced.map(field => field.content)}</AdvancedFormSection>}
    </div>;
  }
  if (props.fieldPathId.path.at(-1) === 'config' || (props.fieldPathId.path.length === 0 && props.registry.formContext?.providerConfigRoot)) {
    if (props.registry.formContext?.providerEdit) {
      const primaryNames = ['base_url'];
      const retryNames = ['transport_policy', 'timeout_seconds'];
      const primary = props.properties.filter(field => !field.hidden && primaryNames.includes(field.name));
      const retries = props.properties.filter(field => !field.hidden && retryNames.includes(field.name));
      const advanced = props.properties.filter(field => !field.hidden && !primaryNames.includes(field.name) && !retryNames.includes(field.name));
      return <div className="upstream-form-sections">
        {props.properties.filter(field => field.hidden).map(field => field.content)}
        <FormSection title={props.registry.formContext.providerConnectionTitle ?? t('connection.endpointSection')}>
          {primary.map(field => field.content)}
          {props.registry.formContext.providerConnection}
        </FormSection>
        {retries.length > 0 && <AdvancedFormSection action title={copy.timeouts} description={copy.timeoutsHint} invalid={retries.some(field => Boolean(props.errorSchema?.[field.name]))}>{retries.map(field => field.content)}</AdvancedFormSection>}
        {(advanced.length > 0 || canExpand(props.schema, props.uiSchema, props.formData)) && <AdvancedFormSection title={copy.advancedConnection} description={copy.advancedConnectionHint} invalid={advanced.some(field => Boolean(props.errorSchema?.[field.name]))}><ObjectFieldTemplate {...props} title="" description={undefined} properties={advanced} /></AdvancedFormSection>}
      </div>;
    }
    const visible = props.properties.filter(field => !field.hidden);
    const primary = (name: string) => name === 'base_url' || props.schema.required?.includes(name);
    const main = visible.filter(field => primary(field.name));
    const optional = visible.filter(field => !primary(field.name));
    return <div className="upstream-form-sections">
      {props.properties.filter(field => field.hidden).map(field => field.content)}
      {main.length > 0 && <FormSection title={t('connection.endpointSection')}>
        {main.map(field => field.content)}
      </FormSection>}
      {credential && props.fieldPathId.path.length === 1 && <FormSection title={t('providers.authentication')}>{credential}</FormSection>}
      {(optional.length > 0 || canExpand(props.schema, props.uiSchema, props.formData)) &&
        <AdvancedFormSection title={t('providers.otherOptions')} invalid={optional.some(field => Boolean(props.errorSchema?.[field.name]))}>
          <ObjectFieldTemplate {...props} title="" description={undefined} properties={optional} />
        </AdvancedFormSection>}
    </div>;
  }
  return <ObjectFieldTemplate {...props} />;
}

export const upstreamFormTemplates = { ...schemaFormTemplates, ObjectFieldTemplate: UpstreamObjectTemplate,
  WrapIfAdditionalTemplate: AdditionalPropertyTemplate, ButtonTemplates: { AddButton: AddPropertyButton } };
