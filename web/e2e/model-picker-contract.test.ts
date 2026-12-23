import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { assistantRouteCatalog, routeModelOptions, type ModelPickerItem } from '../src/operator/modelCatalog.js';
import type { GroupView, ModelRouteView, UpstreamAccount } from '../src/types.js';

test('assistant accepts text-capable multimodal providers without inferring capabilities from names', () => {
  const item = (value: string, label: string, upstreamModel: string, modalities: string[], status: ModelPickerItem['sources'][number]['catalog']['status'] = 'ready', listed = true): ModelPickerItem => ({
    selection: { kind: 'route', route_id: value }, value, label,
    sources: [{
      route_id: value,
      provider: { id: 'provider', label: 'Provider', protocols: ['openai'], modalities },
      provider_groups: [{ id: 'group', label: 'Group' }],
      account: { id: 'account', label: 'Account' },
      configuration_availability: { status: 'available', reasons: [] },
      catalog: { status, model_listed: listed },
      capabilities: { route_protocol: 'openai', upstream_model: upstreamModel, catalog_model_listed: listed },
    }],
  });
  const catalog = assistantRouteCatalog([
    item('legal-text-alias', 'image-analysis-assistant', 'legal-text-alias', ['text']),
    item('multimodal-text', 'friendly-helper', 'opaque-model-id', ['image', 'text', 'embedding', 'video']),
    item('image-only', 'text-assistant', 'text-assistant', ['image']),
    item('embedding-only', 'friendly-helper', 'friendly-helper', ['embedding']),
    item('custom-name', 'custom-chat-name', 'custom-chat-name', ['text'], 'never_observed', false),
  ]);
  assert.deepEqual(catalog.options.map((option) => option.value), ['legal-text-alias', 'multimodal-text', 'custom-name'], 'text support is additive and model aliases are not capability evidence');
  assert.deepEqual(catalog.unverifiedRoutes.map((route) => route.value), ['image-only', 'embedding-only']);
  assert.ok(catalog.options.every((option) => option.health === 'unknown'), 'catalog reads do not claim to probe upstream health');

  const unavailable = item('unavailable', 'Unavailable', 'opaque-model-id', ['image', 'text']);
  unavailable.sources[0].configuration_availability = { status: 'unavailable', reasons: ['account_inactive'] };
  const wrongProtocol = item('wrong-protocol', 'Text', 'opaque-model-id', ['text', 'image']);
  wrongProtocol.sources[0].capabilities.route_protocol = 'generation';
  const unsupportedProtocol = item('unsupported-protocol', 'Text', 'opaque-model-id', ['text', 'image']);
  unsupportedProtocol.sources[0].provider.protocols = ['anthropic'];
  const restricted = assistantRouteCatalog([unavailable, wrongProtocol, unsupportedProtocol]);
  assert.equal(restricted.options.length, 1);
  assert.equal(restricted.options[0].disabled, true, 'text capability never overrides account availability');
  assert.deepEqual(restricted.unverifiedRoutes.map((route) => route.value), ['wrong-protocol', 'unsupported-protocol']);
});

test('model hierarchy uses actual account membership, excludes removed accounts, and preserves route/public IDs', () => {
  const route = { id: 'route-1', public_model: 'not-a-provider/model', upstream_model: 'native-model', protocol: 'openai', included_provider_group_ids: ['group-1'], excluded_provider_group_ids: ['group-2'] } as ModelRouteView;
  const accounts = [{ id: 'a', name: 'Account A', driver: 'actual-provider', status: 'active', credential_expires_at: null }, { id: 'b', name: 'Account B', driver: 'other-provider', status: 'disabled', credential_expires_at: null }] as UpstreamAccount[];
  const groups = [{ id: 'group-1', name: 'Preferred', member_ids: ['a', 'b'] }, { id: 'group-2', name: 'Excluded', member_ids: ['b'] }] as GroupView[];
  const options = routeModelOptions([route], accounts, groups, 'unknown');
  assert.deepEqual(options, [{
    key: 'route-1:a', value: 'not-a-provider/model', label: 'not-a-provider/model', providerGroup: 'Preferred', provider: 'actual-provider', upstream: 'Account A', description: 'native-model',
    availability: 'available', health: 'unknown', capabilities: ['openai'], disabled: false,
  }]);
  assert.equal(routeModelOptions([route], accounts, groups, 'unknown', 'route')[0].value, 'route-1');
  const unknown = routeModelOptions([route], [], [], 'unknown')[0];
  assert.equal(unknown.provider, 'unknown');
  assert.equal(unknown.availability, 'unknown');
  assert.equal(unknown.disabled, true);
});

test('all maintained model selectors share the same picker and stale catalogs remain safely restricted', async () => {
  for (const path of ['operator/TypedFilterBuilder.tsx', 'operator/UpstreamModelCombobox.tsx', 'operator/pages/SystemSettingsPage.tsx', 'self/GeneratePage.tsx']) {
    assert.match(await readFile(new URL(`../src/${path}`, import.meta.url), 'utf8'), /<ModelPicker/);
  }
  const upstream = await readFile(new URL('../src/operator/UpstreamModelCombobox.tsx', import.meta.url), 'utf8');
  assert.match(upstream, /modelConfirmationValidity\(/);
  assert.match(upstream, /routes\.catalogLastVerified/);
  assert.doesNotMatch(upstream, /confirmPartialCoverage|catalogNotReady|partialConfirmed/);
  const messages = await readFile(new URL('../src/i18n.tsx', import.meta.url), 'utf8');
  assert.match(messages, /'routes\.catalogReady': '从上游目录选择模型，或直接输入上游模型名。'/);
  assert.match(messages, /'routes\.catalogReady': 'Choose a model from the upstream catalog or enter an upstream model name\.'/);
  assert.match(upstream, /Math\.min\(4, ids\.length\)/);
  const picker = await readFile(new URL('../src/ModelPicker.tsx', import.meta.url), 'utf8');
  assert.match(picker, /popover="auto"/);
  assert.match(picker, /aria-activedescendant/);
  assert.match(picker, /event\.key === 'Escape'/);
  assert.doesNotMatch(picker, /setTimeout|aria-modal="true"/);
});

test('filter-assistant choice exposes configuration availability without probing an upstream', async () => {
  const settings = await readFile(new URL('../src/operator/pages/SystemSettingsPage.tsx', import.meta.url), 'utf8');
  assert.match(settings, /selectedRouteHasAvailableCandidate/);
  assert.match(settings, /assistantTextUnavailable/);
  assert.match(settings, /describedBy="filter-assistant-route-hint"/);
  assert.doesNotMatch(settings, /\/health|\/models\/sync|filter-assistant\/plan/);
});

test('probe settings expose a per-upstream opt-in and independent billing', async () => {
  const component = await readFile(new URL('../src/operator/HealthProbeSettings.tsx', import.meta.url), 'utf8');
  assert.match(component, /<Checkbox[^>]*checked=\{value\.enabled\}/);
  assert.match(component, /health-probe-settings/);
  assert.match(component, /billing_key_id/);
  assert.match(component, /interval_seconds/);
  assert.match(component, /value\.prompt/);
  assert.match(component, /value\.model/);
  const page = await readFile(new URL('../src/operator/pages/ManagementPages.tsx', import.meta.url), 'utf8');
  assert.match(page, /<HealthProbeSettings/);
});
