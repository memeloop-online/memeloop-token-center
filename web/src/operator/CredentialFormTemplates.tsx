import type { ObjectFieldTemplateProps } from '@rjsf/utils';
import ObjectFieldTemplate from '@rjsf/core/lib/components/templates/ObjectFieldTemplate.js';
import { schemaFormTemplates } from '../SchemaTemplates';
import { useI18n } from '../i18n';
import { FormSection } from '../design-system';
import { formJourneyCopy } from './formJourneyCopy';

function CredentialObjectTemplate(props: ObjectFieldTemplateProps) {
  const { locale } = useI18n();
  const copy = formJourneyCopy(locale);
  if (props.fieldPathId.path.length === 0 && (props.schema.properties?.policy || props.registry.formContext?.authorizationFields)) {
    const funding = props.properties.filter(field => ['currency', 'initial_balance'].includes(field.name) && !props.schema.required?.includes(field.name));
    return <div className="credential-form-journey">
      <FormSection title={copy.identity}>{props.properties.filter(field => field.name !== 'policy' && !funding.includes(field)).map(field => field.content)}{props.registry.formContext?.principalField}</FormSection>
      {props.registry.formContext?.authorizationFields}
      {(props.schema.properties?.policy || funding.length > 0) && <FormSection title={copy.policy} description={copy.policyHint}>
        {funding.map(field => field.content)}
        {props.properties.find(field => field.name === 'policy')?.content}
      </FormSection>}
    </div>;
  }
  if (props.schema.properties?.enforcement_mode) {
    // Keep required and unknown plugin fields visible. Only known optional
    // limits can be collapsed, and server validation always reveals them.
    const limitNames = ['daily_budget', 'weekly_budget', 'lifetime_budget'];
    const optional = props.properties.filter(field => limitNames.includes(field.name) && !props.schema.required?.includes(field.name));
    return <div className="credential-policy-fields">
      <ObjectFieldTemplate {...props} title="" properties={props.properties.filter(field => !optional.includes(field))} />
      {optional.length > 0 && <FormSection title={copy.budget} description={copy.budgetHint}>
        {optional.map(field => field.content)}
      </FormSection>}
    </div>;
  }
  return <ObjectFieldTemplate {...props} />;
}

export const credentialFormTemplates = { ...schemaFormTemplates, ObjectFieldTemplate: CredentialObjectTemplate };
