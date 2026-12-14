import type { ProviderType } from '../types.js';

type JsonSchema = Record<string, unknown>;

/** Native Kimi device login is available only for the advertised built-in adapter. */
export function isKimiDeviceProvider(provider?: Pick<ProviderType, 'id' | 'source' | 'oauth_adapter'>): boolean {
  return provider?.source === 'builtin' && provider.id === 'kimi-oauth'
    && provider.oauth_adapter?.flow_kind === 'kimi_device';
}

/**
 * Every interactive provider uses the same optional account egress choice.
 * Adapter implementations receive the selected proxy as transport metadata;
 * users on a directly connected network simply leave it off.
 */
export function oauthCreationProxyMode(provider?: ProviderType): 'optional' | 'none' {
  return provider?.oauth_adapter ? 'optional' : 'none';
}

function objectValue(value: unknown): JsonSchema | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as JsonSchema
    : undefined;
}

function credentialKind(schema: JsonSchema): string | undefined {
  const properties = objectValue(schema.properties);
  const type = objectValue(properties?.type);
  return typeof type?.const === 'string' ? type.const : undefined;
}

export function apiKeyCredentialSchema(source: JsonSchema): JsonSchema | undefined {
  const variants = Array.isArray(source.oneOf) ? source.oneOf : [source];
  return variants.map(objectValue).find(variant => variant && credentialKind(variant) === 'api_key');
}

/**
 * Build the direct-connection credential schema advertised by a provider.
 * Interactive OAuth is provisioned through its authorization flow, while any
 * API-key or unauthenticated variants remain first-class direct methods.
 */
export function directCredentialSchema(source: Record<string, unknown>): JsonSchema | undefined {
  const schema = structuredClone(source) as JsonSchema;
  if (!Array.isArray(schema.oneOf)) {
    return credentialKind(schema) === 'oauth' ? undefined : schema;
  }
  const directVariants = schema.oneOf
    .map(objectValue)
    .filter((variant): variant is JsonSchema => variant !== undefined && credentialKind(variant) !== 'oauth');
  return directVariants.length > 0 ? { ...schema, oneOf: directVariants } : undefined;
}

export function supportsDirectConnection(provider: ProviderType): boolean {
  return directCredentialSchema(provider.credential_schema) !== undefined;
}

export function createCredentialSchema(provider: ProviderType): JsonSchema | undefined {
  const schema = directCredentialSchema(provider.credential_schema);
  if (!schema || provider.id !== 'http-json') return schema;
  // Only the creation form accepts an absent key. Keep the catalog strict for replacement.
  const key = apiKeyCredentialSchema(schema);
  if (key && Array.isArray(key.required)) key.required = key.required.filter(name => name !== 'value');
  if (key && Array.isArray(schema.oneOf)) schema.oneOf.sort((a, b) => Number(b === key) - Number(a === key));
  return schema;
}

export function createCredential(driver: string, credential: unknown) {
  const data = objectValue(credential);
  return driver === 'http-json' && data?.type === 'api_key' && (data.value === undefined || data.value === '')
    ? { type: 'api_key', pending: true } : credential;
}
