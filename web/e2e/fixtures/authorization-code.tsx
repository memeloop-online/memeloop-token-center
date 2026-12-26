import { activateOperatorFixtureSession } from '../support/operator-session-fixture';
import { createRoot } from 'react-dom/client';
import { useLayoutEffect, useState } from 'react';
import { I18nProvider, useI18n } from '../../src/i18n';
import { MtcFluentProvider } from '../../src/design-system';
import { AppShell } from '../../src/app/AppShell';
import { AuthorizationCodeConnection } from '../../src/operator/AuthorizationCodeConnection';
import { TransportProxyGroups } from '../../src/operator/TransportProxyGroupManager';
import { ProvidersPage } from '../../src/operator/pages/ManagementPages';
import { PluginUpstreamAccountResetSettings } from '../../src/operator/pluginContributions';
import type { ProviderType, UpstreamAccount } from '../../src/types';
import '../../src/styles.css';
import '../../src/theme.css';
import '../../src/operator/operator.css';
import '../../src/app-shell.css';

const fragmentMode = new URLSearchParams(location.search).has('fragment');
const provider: ProviderType = {
  id: 'fixture-plugin', display_name: 'Fixture OAuth', source: 'plugin', protocols: ['openai'], modalities: ['text'],
  config_schema: { type: 'object', properties: { base_url: { type: 'string', default: 'https://api.example.invalid' } } }, credential_schema: {},
  oauth_adapter: { api_version: 'oauth-adapter-v1', flow_kind: 'authorization_code_pkce', login_url: 'https://login.example.invalid', poll_url: '', refresh_url: 'https://token.example.invalid', ...(fragmentMode ? { response_mode: 'fragment_manual' as const } : {}) },
};
function Fixture() {
  const mode = new URLSearchParams(location.search).get('reauthorize');
  const account: UpstreamAccount | undefined = mode ? {
    id: 'original-account', tenant_id: 'tenant-id', tenant_external_id: 'fixture-a', name: 'Original account',
    driver: mode === 'other' ? 'fixture-plugin' : 'google-antigravity', auth_kind: 'oauth', connection_method: 'oauth',
    credential_generation: 4, status: 'active', credential_expires_at: null, can_refresh: true, can_rotate: false,
    can_reauthorize: mode !== 'legacy', route_count: 2, config: { project_id: 'original-project' }, created_at: 1, updated_at: 2,
    has_proxy: true, proxy_scheme: 'socks5h',
  } : undefined;
  const selectedProvider = account ? { ...provider, id: account.driver, display_name: 'Antigravity' } : provider;
  const [tenant, setTenant] = useState('fixture-a');
  const [, setLocked] = useState(false);
  const [reads, setReads] = useState(0);
  const subscription: ProviderType | undefined = fragmentMode && new URLSearchParams(location.search).has('subscription')
    ? { ...provider, id: 'anthropic-claude', display_name: 'Claude Code subscription', protocols: ['anthropic', 'openai'] }
    : undefined;
  const connection = <AuthorizationCodeConnection key={tenant} token="fixture-token" tenant={tenant} provider={subscription ?? selectedProvider}
    existing={subscription && account ? { ...account, driver: subscription.id, config: {} } : account} onLock={setLocked} onChanged={async () => {
    const response = await fetch('/internal/v1/upstreams');
    setReads(value => value + 1);
    if (!response.ok) throw new Error('fixture list read failed');
  }} />;
  return <main style={{ maxWidth: 720, margin: 'auto', padding: 16 }}><button onClick={() => setTenant('fixture-b')}>Switch scope</button><output data-testid="account-reads">{reads}</output>{new URLSearchParams(location.search).has('groups') ? <TransportProxyGroups token="fixture-token" tenant={tenant} accounts={[]} onChanged={async () => {}} onNavigate={() => {}}>{connection}</TransportProxyGroups> : connection}</main>;
}
function ScopedProvidersFixture() {
  const { locale } = useI18n();
  const [tenant, setTenant] = useState('fixture-a');
  const [token, setToken] = useState('fixture-token');
  useLayoutEffect(() => activateOperatorFixtureSession(token), [token]);
  const [writeTenant, setWriteTenant] = useState<string>();
  const content = <><button onClick={() => setTenant(current => current === 'fixture-a' ? 'fixture-b' : 'fixture-a')}>Switch tenant</button><button onClick={() => setToken('next-fixture-token')}>Switch credential</button><button onClick={() => setWriteTenant(current => current ? undefined : 'fixture-b')}>Switch write tenant</button><ProvidersPage token={token} tenant={tenant} writeTenant={writeTenant}
    renderResetSettings={(account, snapshot) => <PluginUpstreamAccountResetSettings contributions={[]} token={token}
      accountId={account.id} accountName={account.name} provider={account.driver} tenant={account.tenant_external_id ?? tenant}
      quotaSnapshot={snapshot} locale={locale} onNavigate={() => { throw new Error('Unexpected navigation'); }} />} /></>;
  return new URLSearchParams(location.search).has('app-shell') ? <AppShell surface="operator" route="providers" onNavigate={() => {}}>{content}</AppShell> : content;
}
const params = new URLSearchParams(location.search);
if (!params.has('scope-controls')) activateOperatorFixtureSession('fixture-token');
const providersPage = <ProvidersPage token="fixture-token" tenant="fixture-a" />;
createRoot(document.getElementById('root')!).render(<I18nProvider><MtcFluentProvider>{params.has('scope-controls') ? <ScopedProvidersFixture /> : params.has('full-page') ? params.has('app-shell') ? <AppShell surface="operator" route="providers" onNavigate={() => {}}>{providersPage}</AppShell> : providersPage : <Fixture />}</MtcFluentProvider></I18nProvider>);
