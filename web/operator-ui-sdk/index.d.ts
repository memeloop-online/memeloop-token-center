import type { ComponentType, CSSProperties } from 'react';
import type * as ReactRuntime from 'react';
import type * as ReactDOMRuntime from 'react-dom';
import type * as ReactJSXRuntime from 'react/jsx-runtime';
import type * as FluentRuntime from '@fluentui/react-components';

export declare const OPERATOR_UI_PACKAGE_API_V1: 'operator-ui-package-v1';

export interface OperatorUiContributionV1 {
  id: string;
  slot: 'operator.sidebar.tab' | 'operator.overview.card' | 'operator.page.before' | 'operator.page.after' | 'operator.model-route.action' | 'operator.upstream-account.reset-settings';
  category?: { id: string; label?: string | null } | null;
  route?: string | null;
  target_route?: string | null;
  label: string;
  icon: string;
  renderer: 'component_v1';
  module_entry: string;
  module_sha256: `sha256:${string}`;
  component_id: string;
  component_props?: Record<string, unknown> | null;
  data_endpoint?: string;
}

export interface OperatorUiServiceDataResponseV1 {
  data: Record<string, unknown>;
  partial: boolean;
  provenance: {
    plugin_id: string;
    endpoint_id: string;
    origin: string;
    fetched_at: number;
    source: 'network' | 'cache' | 'component' | 'stale_cache' | 'fallback';
    freshness: 'fresh' | 'stale' | 'unavailable';
    last_attempt_at: number | null;
    next_attempt_at: number | null;
    consecutive_failures: number;
    error_code?: 'timeout' | 'network' | 'http_status' | 'content_type' | 'body_limit' | 'invalid_json' | 'schema_validation' | 'component_execution' | 'component_output' | 'database' | null;
  };
}

export interface OperatorUiApiRequestV1 {
  /** Same-origin /internal/v1/ control path; the host supplies cookie authentication and tenant scope. */
  path: string;
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE' | 'HEAD' | 'OPTIONS';
  body?: unknown;
  signal?: AbortSignal;
}

export interface OperatorUiApiStreamV1 {
  /** Native SSE response body. Read incrementally and cancel/release the reader on early exit. */
  body: ReadableStream<Uint8Array>;
  requestId?: string;
}

export interface OperatorUiHostApiV1 {
  requestApi<T = unknown>(request: OperatorUiApiRequestV1): Promise<T>;
  /** Optional on older hosts. Same authentication/tenant rules as requestApi; signal aborts fetch. */
  requestApiStream?(request: OperatorUiApiRequestV1): Promise<OperatorUiApiStreamV1>;
  discoverApi(signal?: AbortSignal): Promise<Record<string, unknown>>;
  loadServiceData(endpointId: string, signal?: AbortSignal): Promise<OperatorUiServiceDataResponseV1>;
  navigate(route: string, context?: Record<string, unknown>): void;
}

export interface OperatorUiComponentPropsV1 {
  pluginId: string;
  pluginVersion: string;
  contribution: OperatorUiContributionV1;
  tenantExternalId: string;
  locale: string;
  compact: boolean;
  api: OperatorUiHostApiV1;
  context?: Record<string, unknown>;
}

/** Context supplied to operator.upstream-account.reset-settings components. */
export interface OperatorUiUpstreamAccountContextV1 {
  /** Existing host observation; absent until available. Does not initiate a quota read. */
  quotaSnapshot?: Record<string, unknown>;
  upstreamAccount: {
    id: string;
    name: string;
    provider: string;
    tenantExternalId: string;
  };
}

export interface OperatorUiPackageV1 {
  apiVersion: typeof OPERATOR_UI_PACKAGE_API_V1;
  pluginId: string;
  compatiblePluginVersions: readonly string[];
  components: Readonly<Record<string, ComponentType<OperatorUiComponentPropsV1>>>;
}

export interface OperatorUiEChartPropsV1 {
  ariaLabel: string;
  className?: string;
  locale: 'zh-CN' | 'en';
  onClick?: (event: { dataIndex: number; seriesIndex?: number; value: unknown }) => void;
  /** ECharts options passed to the host renderer; plugins share its runtime. */
  option: Readonly<Record<string, unknown>>;
  /** Give the chart a height within the plugin's responsive layout. */
  style?: CSSProperties;
  timeZone: string;
}

export interface OperatorUiModuleHostV1 {
  apiVersion: typeof OPERATOR_UI_PACKAGE_API_V1;
  React: typeof ReactRuntime;
  /** The host's complete React DOM namespace; available in hosts supporting shared portals. */
  ReactDOM?: typeof ReactDOMRuntime;
  /** The host's automatic JSX runtime, backed by the same React instance. */
  ReactJSXRuntime?: typeof ReactJSXRuntime;
  Fluent: typeof FluentRuntime;
  /** Shared, lazily loaded ECharts renderer with host theme and lifecycle management. */
  EChart?: ComponentType<OperatorUiEChartPropsV1>;
  defineOperatorUiPackage: typeof defineOperatorUiPackage;
}

export interface OperatorUiModuleV1 {
  activateOperatorUi(host: OperatorUiModuleHostV1): OperatorUiPackageV1 | Promise<OperatorUiPackageV1>;
}

export declare function defineOperatorUiPackage(value: OperatorUiPackageV1): OperatorUiPackageV1;
export declare function operatorUiPackageSupportsManifest(value: OperatorUiPackageV1, pluginId: string, pluginVersion: string): boolean;
