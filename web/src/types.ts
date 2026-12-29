/** Fixed semantic reason recorded by the server; never arbitrary upstream text. */
export interface SupplierError {
  code: string;
  message: string;
  /** Optional coarse kind (request/policy/authentication/quota/rate_limit/availability); absent on older records. */
  category?: string;
  /** Optional server hint that retrying the same request may succeed. */
  retryable?: boolean;
  /** Optional stable suggested next step (shorten_context/revise_request/contact_provider/retry_later/check_credentials/check_model). */
  action?: string;
  /** Optional provider identifiers kept as labeled technical details, never primary copy. */
  provider_code?: string;
  provider_message?: string;
  /** Optional provider-supplied payload kept verbatim as a labeled technical detail. */
  provider_details?: unknown;
}

/** Typed server-recorded failure evidence; a null stage means the observation phase was not recorded. */
export interface RequestFailureDiagnostic {
  stage?: string | null;
  source: string;
  reason: string;
}

export interface RequestView {
  operational_terminal?: {
    completed_at: number;
    stage: 'upstream_response_headers' | 'upstream_response_body' | 'response_delivery' | 'buffered_response_ready' | null;
    financial_state: 'pending' | 'unknown' | 'applied';
  } | null;
  /** Recorded token provenance; null/absence is historical unknown, not provider actual. */
  usage_basis?: 'provider_reported' | 'provider_estimated' | 'contract_ceiling' | 'not_observed' | null;
  /** Explicit client context-compaction evidence only; absent/null is unknown. */
  compaction?: true | null;
  first_output_ms?: number | null;
  generation_duration_ms?: number | null;
  request_id: string;
  /** Server receipt time in Unix milliseconds; it is not an upstream start time. */
  created_at: number;
  /** Financial completion time; execution can finish before settlement. */
  completed_at?: number | null;
  protocol: string;
  model: string;
  status_code: number | null;
  duration_ms: number | null;
  input_tokens: number;
  // Missing cache telemetry is unknown, never an inferred zero.
  cached_input_tokens?: number | null;
  cache_write_tokens?: number | null;
  output_tokens: number;
  cost: string | null;
  /** Stable final upstream assignment, not a routing-attempt history. */
  upstream_account_id?: string | null;
  /** Stable final model-route assignment, not a routing-attempt history. */
  route_id?: string | null;
  currency?: string | null;
  credential_identity?: RequestCredentialIdentity | null;
  error_code: string | null;
  terminal_cause_code?: string | null;
  /**
   * Stage stored on the open request row. Absence means no stage was recorded.
   * It is not a terminal cause and is not inferred.
   */
  in_flight_stage?: 'upstream_response_headers' | 'upstream_response_body' | 'response_delivery' | null;
  failure_diagnostic?: RequestFailureDiagnostic | null;
  supplier_error?: SupplierError | null;
  /**
   * Recorded network-exit snapshot for this request, captured from the egress
   * attempt selected at send time. Absence means the history source did not
   * capture or return an exit (older records, requests that ended before
   * admission); it is never the current proxy configuration.
   */
  egress?: RequestEgressObservation | null;
  /** Durable request/response archive convergence state. */
  archive_state?: RequestArchiveState;
  session_context?: RequestSessionContext | null;
}

export interface RequestCredentialIdentity {
  tenant_external_id: string;
  key_id: string;
  key_alias: string;
  principal_external_id: string;
}

/** Exclusive descending keyset cursor returned by the operator request API. */
export interface RequestListCursor {
  before_created_at: number;
  before_id: string;
}

/** Opt-in page envelope for large operator request histories. */
export interface RequestListResponse {
  requests: RequestView[];
  next_cursor: RequestListCursor | null;
}

export type TypedFilterField = 'created_at' | 'key_id' | 'model' | 'protocol' | 'status' | 'error_code'
  | 'upstream_account_id' | 'route_id' | 'duration_ms' | 'cost_micros' | 'key_alias' | 'principal' | 'session_association' | 'session_id' | 'client_session_id';
export type TypedFilterOperator = 'equals' | 'not_equals' | 'contains' | 'greater_than'
  | 'greater_than_or_equal' | 'less_than' | 'less_than_or_equal' | 'between';
export type TypedFilterValue =
  | { type: 'text'; value: string }
  | { type: 'model'; value: string }
  | { type: 'protocol'; value: 'openai' | 'anthropic' | 'openai-image' | 'audio-transcription' | 'generation' }
  | { type: 'status'; value: 'success' | 'error' | 'pending' }
  | { type: 'uuid'; value: string }
  | { type: 'integer'; value: number }
  | { type: 'timestamp'; value: number }
  | { type: 'money_micros'; value: number };
export interface TypedFilterCondition {
  field: TypedFilterField;
  operator: TypedFilterOperator;
  value: TypedFilterValue;
  upper?: TypedFilterValue;
}
export interface TypedFilterAst {
  logical_operator: 'and';
  conditions: TypedFilterCondition[];
}
export interface NamedFilterPreset { name: string; ast: TypedFilterAst; updated_at: number }
export interface FilterPresetState { named: NamedFilterPreset[]; recent: TypedFilterAst[] }
export interface FilterAssistantSettings { model_route_id: string; billing_key_id?: string | null; updated_at: number }
export interface FilterAssistantPlan { model_route_id: string; ast: TypedFilterAst }

export interface RequestSessionContext {
  /** Local merge state only. A conflict is not an absent projection that a later replay may fill. */
  threadConflict?: true;
  /** Client declarations are searchable evidence, never a logical-session link. */
  captured?: {
    thread_id: string | null;
    declared_id: string | null;
    client_session_id: string | null;
    parent_thread_id: string | null;
    source: string | null;
  } | null;
  session_id: string | null;
  association: 'confirmed' | 'unlinked';
  session_name: string | null;
  task_kind: string | null;
  agent_id: string | null;
  semantics_source: 'declared' | string | null;
}

export interface RequestDetail extends RequestView {
  egress_attempts?: RequestEgressAttempt[];
  request_body: unknown;
  response_body: unknown;
  archive_complete: boolean;
  archive?: Record<'request' | 'response', { state: RequestArchiveState; complete: boolean; reason: string | null; preview?: { kind: 'stream'; bytes: number } }>;
  provenance?: {
    source: string;
    disposition: 'exact' | 'unlinked';
    unlinked: boolean;
    external_request_id: string;
    proof_digest: string;
  };
  transport_diagnostics?: RequestTransportDiagnostic[];
}

export interface SelectedRequestEgress {
  kind: 'proxy' | 'direct' | 'unknown';
  group_id: string | null;
  group_version: number | null;
  group_name: string | null;
  member_id: string | null;
  member_name: string | null;
  scheme: string | null;
  host: string | null;
  port: number | null;
}

/** Per-request recorded exit observation; list sources may omit it for records captured before egress observation existed. */
export interface RequestEgressObservation {
  selected: SelectedRequestEgress;
  /** Server observation time of the recorded selection in Unix milliseconds; absent when the history source did not retain it. */
  observed_at?: number | null;
}

export interface RequestEgressAttempt {
  request_id: string;
  attempt_id: string;
  outbound_attempt: number;
  connect_attempt: number;
  route_id: string;
  upstream_account_id: string;
  credential_generation: number;
  transport_revision: number;
  observed_at: number;
  selected: SelectedRequestEgress;
  transport: Record<string, unknown>;
  connection_binding: Record<string, unknown> | null;
  request_payload_bytes: number | null;
  response_payload_bytes: number | null;
  completed: boolean;
  final_response: boolean;
  response_body_complete: boolean;
  measurement_basis: 'application_payload_estimate';
}

export interface RequestEgressSummary {
  selected: SelectedRequestEgress;
  recorded_attempts: number;
  completed_attempts: number;
  final_response_attempts: number;
  request_known_attempts: number;
  response_known_attempts: number;
  request_payload_bytes: number | null;
  response_payload_bytes: number | null;
  measurement_basis: 'application_payload_estimate';
  wire_bytes: null;
  supplier_billed_bytes: null;
}

export interface RequestEgressSummaryResponse {
  start: number;
  end: number;
  coverage: 'recorded_codex_attempts_only';
  measurement_basis: 'application_payload_estimate';
  wire_bytes: null;
  supplier_billed_bytes: null;
  groups: RequestEgressSummary[];
}

export interface RequestTransportDiagnostic {
  upstream_account_id: string;
  route_id: string;
  credential_generation: number;
  transport_revision: number;
  failure_kind: string;
  failure_stage: string;
  gateway_pod: string;
  gateway_node?: string;
  failure_domain: string;
  observed_at: number;
}

export type RequestEventKind = 'started' | 'finished' | 'projected' | 'archive_bound' | 'archive_gap';
export type RequestArchiveState = 'capturing' | 'pending' | 'uploading' | 'metadata_only' | 'bound' | 'gap';

export interface RequestEvent {
  egress?: RequestView['egress'];
  operational_terminal?: RequestView['operational_terminal'];
  usage_basis?: RequestView['usage_basis'];
  compaction?: true | null;
  first_output_ms?: number | null;
  generation_duration_ms?: number | null;
  event_id: string;
  request_id: string;
  event_at: number;
  event_kind: RequestEventKind;
  created_at?: number | null;
  completed_at?: number | null;
  upstream_account_id?: string | null;
  route_id?: string | null;
  currency?: string | null;
  cached_input_tokens?: number | null;
  cache_write_tokens?: number | null;
  session_context?: RequestSessionContext | null;
  key_id: string;
  protocol: string;
  model: string;
  status_code: number | null;
  duration_ms: number | null;
  input_tokens: number;
  output_tokens: number;
  cost: string | null;
  error_code: string | null;
  terminal_cause_code?: string | null;
  in_flight_stage?: RequestView['in_flight_stage'];
  failure_diagnostic?: RequestFailureDiagnostic | null;
  supplier_error?: SupplierError | null;
  archive_state: RequestArchiveState;
  credential_identity?: RequestCredentialIdentity | null;
}

export interface StatsBucket {
  name: string;
  requests: number;
  input_tokens: number;
  output_tokens: number;
  cost: string | null;
  costs: UsageAnalysisCost[];
}

export interface UsageAnalysisCost {
  currency: string;
  cost: string;
}

export interface UsageAnalysisGenerationUnitByModality {
  modality: 'image' | 'video' | string;
  currency: string;
  units: number;
}

export interface UsageAnalysisGenerationUnitByBillingUnit {
  billing_unit: 'job' | 'second' | 'image' | 'megapixel' | string;
  currency: string;
  units: number;
}

export interface UsageAnalysisMetrics {
  /** Eligible successful non-compaction text samples with provider-reported usage and positive end-to-end duration. Absent on older servers; totals must never substitute for it. */
  output_rate?: UsageAnalysisOutputRate;
  requests: number;
  success: number;
  failed: number;
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
  generation_units: number;
  avg_duration_ms: number | null;
  p95_duration_ms: number | null;
  /** Absent on older servers; never infer a precise 60-second P95 from that case. */
  p95_is_capped?: boolean;
  costs: UsageAnalysisCost[];
}

export interface UsageAnalysisOutputRate {
  requests: number;
  output_tokens: number;
  duration_ms: number;
}

export interface UsageAnalysisBucket extends UsageAnalysisMetrics {
  id: string;
  label: string;
}

export interface UsageAnalysisSessionBucket extends UsageAnalysisBucket {
  key_id: string;
  key_alias: string;
  unlinked: boolean;
}

export interface UsageAnalysisTimeBucket extends UsageAnalysisMetrics {
  bucket_start: number;
}

export interface UsageAnalysisHeatmapBucket extends UsageAnalysisMetrics {
  hour_of_week: number;
}

export interface SelfStats {
  key_id: string;
  summary: {
    total_requests: number;
    successful_requests: number;
    failed_requests: number;
    pending_requests?: number;
    input_tokens: number;
    output_tokens: number;
    cache_usage?: CacheStats;
    total_cost: string | null;
    costs: UsageAnalysisCost[];
  };
  by_model: StatsBucket[];
  by_day: StatsBucket[];
  errors: StatsBucket[];
}

export interface CacheStats {
  reported_read_tokens: number;
  reported_requests: number;
  known_read_tokens: number;
  known_input_tokens: number;
  eligible_requests: number;
  unknown_requests: number;
  hit_rate: number | null;
}

export interface OperatorStats {
  summary: SelfStats['summary'];
  by_model: StatsBucket[];
  by_day: StatsBucket[];
  errors: StatsBucket[];
}

export interface MonitoringMetrics {
  requests: number;
  successful_requests: number;
  failed_requests: number;
  /** Additive v1 fields; optional so older generated clients remain compatible. */
  total_tokens?: number;
  cache_rate?: number | null;
  avg_duration_ms: number | null;
  p95_duration_ms: number | null;
  p95_is_capped?: boolean;
  /** Amounts are currency-separated and sorted by currency by the API. */
  costs: UsageAnalysisCost[];
}

export interface MonitoringFreshness {
  latest_terminal_created_at: number | null;
  age_millis: number | null;
}

export interface MonitoringHealth {
  version: 'upstream_breaker_v1';
  status: 'healthy' | 'degraded' | 'unhealthy' | 'unknown';
  observed_at: number | null;
}

export interface MonitoringTerminalOutcome {
  id: string;
  source: 'request' | 'generation';
  created_at: number;
  status: 'success' | 'failure';
  duration_ms: number;
  error_code: string | null;
}

export interface MonitoringUpstreamModel {
  upstream_account_id: string;
  upstream_name: string;
  model: string;
  metrics: MonitoringMetrics;
  health: MonitoringHealth;
  /** API cap: five terminal outcomes; started rows are never represented. */
  terminal_outcomes: MonitoringTerminalOutcome[];
}

export interface OperatorMonitoringSnapshot {
  contract_version: 'v1';
  generated_at: number;
  scope: 'tenant' | 'global';
  tenant_external_id?: string;
  from_created_at: number;
  to_created_at: number;
  granularity: 'hour' | 'day';
  latency_is_approximate: true;
  latency_method: 'fixed_histogram_upper_bound_capped_60000ms';
  summary: MonitoringMetrics;
  freshness: MonitoringFreshness;
  health: MonitoringHealth;
  /** API cap: ten stable upstream/model pairs by terminal requests. */
  top_upstream_models: MonitoringUpstreamModel[];
}

export interface OperatorUsageAnalysis {
  from_created_at: number;
  to_created_at: number;
  granularity: 'hour' | 'day';
  time_zone: 'UTC';
  p95_is_approximate: boolean;
  p95_method: string;
  upstream_grouping: 'stable_account';
  summary: UsageAnalysisMetrics;
  generation_units_by_modality?: UsageAnalysisGenerationUnitByModality[];
  generation_units_by_billing_unit?: UsageAnalysisGenerationUnitByBillingUnit[];
  time_series: UsageAnalysisTimeBucket[];
  by_model: UsageAnalysisBucket[];
  by_key: UsageAnalysisBucket[];
  by_session: UsageAnalysisSessionBucket[];
  by_upstream: UsageAnalysisBucket[];
  by_protocol: UsageAnalysisBucket[];
  by_status: UsageAnalysisBucket[];
  errors: UsageAnalysisBucket[];
  heatmap: UsageAnalysisHeatmapBucket[];
}

export interface OperatorUsageAnalysisTrends {
  from_created_at: number;
  to_created_at: number;
  granularity: 'hour' | 'day';
  time_zone: 'UTC';
  p95_is_approximate: true;
  p95_method: 'fixed_histogram_upper_bound_capped_60000ms';
  summary: UsageAnalysisMetrics;
  time_series: UsageAnalysisTimeBucket[];
}

export interface SelfUsageAnalysis {
  from_created_at: number;
  to_created_at: number;
  granularity: 'hour' | 'day';
  time_zone: 'UTC';
  p95_is_approximate: true;
  p95_method: string;
  summary: UsageAnalysisMetrics;
  generation_units_by_modality: UsageAnalysisGenerationUnitByModality[];
  generation_units_by_billing_unit: UsageAnalysisGenerationUnitByBillingUnit[];
  time_series: UsageAnalysisTimeBucket[];
  by_model: UsageAnalysisBucket[];
  by_protocol: UsageAnalysisBucket[];
  by_status: UsageAnalysisBucket[];
  errors: UsageAnalysisBucket[];
  heatmap: UsageAnalysisHeatmapBucket[];
}

export interface TenantView { external_id: string }

export interface TenantManagementView extends TenantView {
  status: 'active' | 'archived';
  created_at: number;
  updated_at: number;
}

export interface ModelPriceView {
  model: string;
  currency: string;
  input_per_million: string;
  output_per_million: string;
  source: 'manual' | 'models.dev' | 'litellm' | 'openrouter' | string;
  updated_at: number;
  tiers: Array<{
    service_tier: string;
    input_per_million: string;
    cached_input_per_million: string;
    cache_write_per_million: string;
    output_per_million: string;
    source: 'manual' | 'models.dev' | 'litellm' | 'openrouter' | string;
    updated_at: number;
    cache_price_estimated: boolean;
  }>;
}

export interface ModelPriceUsageSummary {
  models: Array<{ model: string; calls: number; input_tokens: number; output_tokens: number }>;
}

export interface ModelPriceSyncResult {
  source: string;
  sources: string[];
  imported: number;
  matched: string[];
  candidates: Array<{ model: string; candidates: Array<{ sourceModelId: string; source: string; reason: string; inputPerMillion: string; outputPerMillion: string; serviceTier: string }> }>;
  unmatched: string[];
  preserved: string[];
  sourceResults: Array<{ source: string; models: number; skipped: number; error?: string }>;
  prices: ModelPriceView[];
}

interface UpstreamCatalogModelIdentity {
  id: string;
  protocol: string;
}

export interface UpstreamCatalogModel extends UpstreamCatalogModelIdentity {
  context_window: number | null;
  reservation_token_bound: number | null;
  reservation_bound_source: 'mtc_context_window_bound' | 'administrator_override' | null;
}

export interface DisabledUpstreamCatalogModel extends UpstreamCatalogModelIdentity {
  status: 'disabled';
  disabled_at: number;
  reason: 'removed_from_upstream';
}

export interface UpstreamModelCatalogResponse {
  account_id: string;
  status: 'unknown' | 'syncing' | 'ready' | 'stale' | 'error';
  credential_generation: number;
  last_attempt_at: number | null;
  last_success_at: number | null;
  expires_at: number | null;
  error_code: 'unsupported' | 'destination_invalid' | 'credential_invalid' | 'connection_failed'
    | 'authentication_failed' | 'rate_limited' | 'upstream_unavailable' | 'redirect_rejected'
    | 'response_too_large' | 'invalid_response' | 'codex_no_trusted_models' | null;
  models: UpstreamCatalogModel[];
  disabled_models: DisabledUpstreamCatalogModel[];
}

export interface UpstreamModelPriceSyncResult {
  status: 'ready' | 'partial' | 'error' | 'skipped';
  currency: 'USD';
  imported: number;
  preserved: number;
  unmatched: number;
  ambiguous: number;
  failed_sources: string[];
  error_code: 'price_sync_failed' | null;
}

export type UpstreamCatalogPriceSync = UpstreamModelPriceSyncResult;

export interface UpstreamModelCatalogSyncResponse extends UpstreamModelCatalogResponse {
  price_sync: UpstreamCatalogPriceSync;
}

export interface ManagedRouteSyncCounts {
  added: number;
  disabled: number;
  restored: number;
  unchanged: number;
  skipped: number;
  warnings: string[];
}

export interface LegacyManagedRoutePriceSync {
  status: 'deferred';
  currency: 'USD';
  imported: 0;
  preserved: 0;
  unmatched: 0;
  ambiguous: 0;
  failed_sources: [];
  error_code: 'managed_route_price_sync_deferred';
}

export type ManagedRoutePriceSync = UpstreamModelPriceSyncResult | LegacyManagedRoutePriceSync;

export interface ManagedModelSyncResponse {
  catalog: UpstreamModelCatalogResponse;
  routes: ManagedRouteSyncCounts;
  price_sync: ManagedRoutePriceSync;
}

export interface KeyView {
  key_id: string;
  account_id?: string;
  tenant_external_id?: string;
  principal_external_id?: string;
  alias: string;
  status?: string;
  currency: string;
  credential_generation: number;
  created_at: number;
  policy: {
    requests_per_minute: number;
    tokens_per_minute: number;
    max_concurrency: number;
    enforcement_mode: 'prepaid' | 'metered_unlimited';
    daily_budget: string | null;
    weekly_budget: string | null;
    lifetime_budget: string | null;
  };
  available_balance: string;
  reserved_balance?: string;
  updated_at?: number;
  fingerprint?: string | null;
  /** Plaintext is never listed; this only enables the explicit copy action. */
  credential_copy_available?: boolean;
  creation_source?: 'manual' | 'api' | 'unknown';
  archived_at?: number | null;
}

/** Public fields accepted by the managed-key keyset endpoint. */
export interface KeyListCursor {
  before_created_at: number;
  before_id: string;
}

/** A browser page derived from the array response and its look-ahead row. */
export interface KeyListPage {
  values: KeyView[];
  nextCursor?: KeyListCursor;
}

export interface ModelCatalogItem {
  id: string;
  object: 'model';
  owned_by: string;
  modalities?: Array<'text' | 'image' | 'video' | 'embedding' | string>;
  generation_schema?: Record<string, unknown>;
  /** Generation transport selected by the authorized route, when it is unambiguous. */
  driver?: string;
  generation_driver?: string;
  /** Capability envelope used by newer catalog responses. */
  capabilities?: {
    generation_driver?: string;
    generation_input?: 'parameters' | 'content';
    [key: string]: unknown;
  };
}

export interface ModelCatalogResponse {
  object: 'list';
  data: ModelCatalogItem[];
}

export type GroupKind = 'provider' | 'route' | 'credential';

export interface GroupView {
  id: string;
  tenant_id?: string;
  tenant_external_id?: string;
  name: string;
  member_count: number;
  member_ids: string[];
  created_at: number;
  updated_at: number;
  routing_strategy?: { plugin_id: string; config: Record<string, unknown> } | null;
  routing_priority?: number;
  strategy_version?: number;
}

export interface CredentialRoutingView {
  key_id: string;
  route_ids: string[];
  route_group_ids: string[];
  effective_route_ids: string[];
  updated_at: number;
  grant_revision: number;
}

export interface KeyLimitSnapshot {
  key_id: string;
  captured_at: number;
  currency: string;
  available_balance: string;
  reserved_balance: string;
  rpm: { limit: number; used: number; remaining: number; reset_at: number };
  tpm: { limit: number; used: number; remaining: number; reset_at: number };
  concurrency: { limit: number; active: number; remaining: number };
  daily_budget: BudgetLimitSnapshot;
  weekly_budget: BudgetLimitSnapshot;
  lifetime_budget: BudgetLimitSnapshot;
}

export interface BudgetLimitSnapshot {
  limit: string | null;
  settled: string;
  reserved: string;
  remaining: string | null;
  reset_at: number | null;
}

export interface ServiceTokenView {
  service_id: string;
  name: string;
  credential_generation: number;
  credential_copy_available?: boolean;
  fingerprint: string;
  scopes: string[];
  tenant_external_id: string | null;
  status?: string;
  created_at?: number;
}

export interface ModelRouteView {
  upstream_models_by_account?: Record<string, string>;
  id: string;
  tenant_id?: string;
  tenant_external_id?: string;
  public_model: string;
  upstream_account_id?: string;
  upstream_account_ids?: string[];
  candidate_upstream_account_ids?: string[];
  included_provider_group_ids?: string[];
  excluded_provider_group_ids?: string[];
  route_group_ids?: string[];
  granted_credential_ids?: string[];
  custom_model_confirmed?: boolean;
  custom_model_confirmed_accounts?: string[];
  upstream_model: string;
  protocol: string;
  priority: number;
  context_window?: number | null;
  enabled: boolean;
  created_at: number;
  updated_at: number;
  grant_revision: number;
}

export interface GenerationPriceView {
  id?: string;
  model: string;
  currency: string;
  billing_unit: string;
  price_per_unit: string;
}

export interface ConversationCluster {
  cluster_id: string;
  explicit_session_id: string | null;
  updated_at: number;
  request_count: number;
  candidate_edge_count: number;
}

export interface ConversationEdge {
  from_request_id: string | null;
  to_request_id: string;
  relation: 'continues' | 'retry' | 'edit' | 'branch' | 'compacts' | 'subagent' | 'candidate';
  confidence: number;
  evidence: unknown;
}

export interface ConversationRequest extends RequestView {
  source: 'live' | 'session_archive';
  provenance: 'native' | 'archive_unlinked';
  unlinked: boolean;
  archive_source?: string;
  external_request_id?: string;
  execution?: ExecutionMetadata;
  structure?: ExecutionStructure;
}

export interface ExecutionMetadata {
  session_name: string | null;
  trace_id: string | null;
  span_id: string | null;
  parent_span_id: string | null;
  agent_id: string | null;
  parent_agent_id: string | null;
  task_kind: string | null;
  labels: Record<string, string>;
  source: 'declared';
}

export interface ExecutionStructure {
  session_id: string | null;
  turn_id: string | null;
  parent_turn_id: string | null;
  response_id: string | null;
  branch_id: string | null;
  compaction: boolean;
  client_name: string | null;
  source: 'client_protocol';
}

export interface ConversationDetail {
  cluster: ConversationCluster;
  requests: ConversationRequest[];
  edges: ConversationEdge[];
  has_more: boolean;
  next_cursor: { before_created_at: number; before_request_id: string } | null;
  edges_truncated: boolean;
}

export interface LogicalSessionSummary {
  session_id: string;
  session_name: string | null;
  task_kind: string | null;
  cluster_id: string | null;
  unlinked: boolean;
  key_id: string;
  key_alias: string;
  model: string;
  protocol: string;
  last_status: 'active' | 'success' | 'error' | 'unknown';
  last_activity_at: number;
  active_requests: number;
  requests: number;
  archived_only_requests: number;
  archived_only_errors: number;
  archived_only_input_tokens: number;
  archived_only_output_tokens: number;
  archived_only_avg_duration_ms: number | null;
  errors: number;
  input_tokens: number;
  output_tokens: number;
  avg_duration_ms: number | null;
  costs: UsageAnalysisCost[];
}

export interface LogicalSessionCursor {
  before_last_activity_at: number;
  before_session_id: string;
  before_key_id: string;
}

export interface LogicalSessionListResponse {
  generated_at: number;
  sessions: LogicalSessionSummary[];
  next_cursor: LogicalSessionCursor | null;
}

export interface LogicalSessionSummaryBatchResponse {
  generated_at: number;
  sessions: LogicalSessionSummary[];
}

/** Stable session identity is always the credential/session pair, never a title. */
export interface SessionIdentity {
  key_id: string;
  session_id: string;
}

export interface SessionTitleState {
  title: string | null;
  state: 'unavailable' | 'pending' | 'running' | 'ready' | 'failed' | 'waiting_config';
  error_code: string | null;
  updated_at?: number | null;
  /** Absent on deployments before title provenance: treat as generated. */
  source?: string;
  /** Absent on deployments before title provenance: treat as 0. */
  revision?: number;
}

export interface SessionNameUpdate {
  title: string;
  source: 'manual' | 'codex';
  explicit_session_id?: string;
  expected_revision: number;
  expected_unnamed?: boolean;
  idempotency_key?: string;
}

export type SessionTaskScope = 'session' | 'subtree' | 'related';

export interface SessionTaskUsage {
  requests: number;
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
  request_duration_sum_ms: number;
  unknown_cost_requests: number;
  /** Currency → cost in millionths of the currency unit. */
  costs: Record<string, number>;
}

export interface SessionTaskDailyBucket {
  day_bucket: number;
  day_start_at: number;
  usage: SessionTaskUsage;
}

export interface SessionTaskAnalysis {
  scope: SessionTaskScope;
  include_subtrees: boolean;
  identities: SessionIdentity[];
  /** Day-bucket boundary zone reported by the backend, e.g. UTC. */
  timezone: string;
  timezone_offset_minutes: number | null;
  first_request_at: number | null;
  last_request_at: number | null;
  calendar_span_days: number;
  active_days: number;
  totals: SessionTaskUsage;
  daily: SessionTaskDailyBucket[];
  coverage: string;
}

export interface SessionRelationship {
  key_id: string;
  session_id: string;
  target: SessionIdentity;
  kind: 'parent' | 'related';
  evidence: string | null;
}

export interface SessionRelationshipsResponse {
  relationships: SessionRelationship[];
}

export interface LogicalSessionDetail {
  session_id: string;
  cluster_id: string | null;
  unlinked: boolean;
  requests: ConversationRequest[];
  edges: ConversationEdge[];
  has_more: boolean;
  next_cursor: { before_created_at: number; before_request_id: string } | null;
  edges_truncated: boolean;
}

export interface GenerationJob {
  job_id: string;
  created_at: number;
  updated_at: number;
  completed_at: number | null;
  model: string;
  driver: string;
  billing_unit: 'job' | 'second' | 'image' | 'megapixel' | 'million_tokens';
  status: 'preparing' | 'queued' | 'submitting' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled';
  can_cancel: boolean;
  upstream_job_id: string | null;
  estimated_units: number;
  billed_units: number | null;
  cost: string;
  error_code: string | null;
  result: unknown | null;
  assets: GenerationAsset[];
}

export interface OperatorGenerationJob extends GenerationJob {
  tenant_external_id: string;
  key_id: string;
  key_alias: string;
  currency: string;
}

export interface GenerationAsset {
  asset_id: string;
  index: number;
  mime_type: string;
  size_bytes: number;
  filename: string;
}

export interface ProviderType {
  quota_capabilities?: { read: boolean; reset_credit_expiry: boolean };
  id: string;
  display_name: string;
  protocols: string[];
  modalities: string[];
  config_schema: Record<string, unknown>;
  credential_schema: Record<string, unknown>;
  oauth_adapter?: {
    api_version: 'oauth-adapter-v1';
    flow_kind: 'polling_pkce' | 'openai_device' | 'github_device_copilot' | 'kimi_device' | 'authorization_code_pkce';
    login_url: string;
    poll_url: string;
    refresh_url: string;
    /** Absent means the standard query-parameter callback; fragment_manual declares the provider page displays code#state for manual paste. */
    response_mode?: 'fragment_manual';
  };
  component_adapter?: {
    api_version: 'buffered-v1';
    max_response_bytes: number;
  };
  request_compatibility?: {
    third_party: boolean;
    responses_via_chat_v1: boolean;
    responses_via_chat_dialect?: 'openai_chat_v1' | 'kimi_v1';
    responses_transport_configurable: boolean;
    codex_multi_agent_v2: boolean;
  };
  codex_model_capabilities?: {
    version: 'codex-model-capabilities-v1';
    agent_instructions_template: 'codex-generic-agent-v1';
    shell_type: 'disabled' | 'unified_exec';
    apply_patch_tool_type?: 'freeform' | null;
    fallback_context_window?: number | null;
    input_modalities: Array<'text' | 'image'>;
    supports_image_detail_original?: boolean;
    include_skills_usage_instructions?: boolean;
    include_plugin_usage_instructions?: boolean;
    include_apps_usage_instructions?: boolean;
    supported_reasoning_levels?: Array<{
      effort: 'none' | 'low' | 'medium' | 'high' | 'xhigh' | 'max' | 'ultra';
      description: string;
    }>;
    default_reasoning_level?: 'none' | 'low' | 'medium' | 'high' | 'xhigh' | 'max' | 'ultra' | null;
  };
  source: string;
}

export interface PluginManifest {
  id: string;
  version: string;
  wit_version: string;
  capabilities: Array<
    | { kind: 'log' | 'kv' | 'group_routing_quota' | 'quota_reset_credit' }
    | { kind: 'http'; allowed_origins: string[] }
  >;
  contributions: {
    traffic_policy?: boolean;
    request_rewrite?: boolean;
    configuration?: {
      schema: Record<string, unknown>;
      default: unknown;
    } | null;
    providers?: ProviderType[];
    operator_ui?: PluginOperatorUiContribution[];
    service_data?: PluginServiceDataEndpoint[];
  };
}

export type PluginOperatorUiSlot =
  | 'operator.sidebar.tab'
  | 'operator.overview.card'
  | 'operator.page.before'
  | 'operator.page.after'
  | 'operator.model-route.action'
  | 'operator.upstream-account.reset-settings';
export type PluginOperatorUiIcon = 'activity' | 'chart' | 'database' | 'heart' | 'plug' | 'shield';
export type PluginOperatorUiPresentation = 'health_intelligence_v1' | 'projection_v1';
export type PluginOperatorUiRenderer = 'typed_data_v1' | 'component_v1';

export interface PluginOperatorUiContribution {
  id: string;
  slot: PluginOperatorUiSlot;
  category?: { id: string; label?: string | null } | null;
  route?: string | null;
  target_route?: string | null;
  label: string;
  icon: PluginOperatorUiIcon;
  /** Select a core renderer or a component from a signed runtime module. */
  renderer: PluginOperatorUiRenderer;
  /** Signed package-relative ESM entry for component_v1. */
  module_entry?: string | null;
  /** Digest of the exact module bytes in the active runtime snapshot. */
  module_sha256?: string | null;
  /** Component export key when renderer is component_v1. */
  component_id?: string | null;
  /** Plugin-defined JSON passed through as part of the contribution contract. */
  component_props?: Record<string, unknown> | null;
  /** Optional core presentation used by typed_data_v1. */
  presentation?: PluginOperatorUiPresentation | null;
  /** Optional primary service-data endpoint. Components may load any endpoint declared by their manifest. */
  data_endpoint?: string;
}

export interface PluginServiceDataEndpoint {
  id: string;
  url?: string | null;
  component_adapter?: {
    api_version: 'component-v1';
    collector: string;
    normalizer: string;
    config: Record<string, unknown>;
  } | null;
  required_scope: string;
  response_schema: Record<string, unknown>;
  fallback: Record<string, unknown>;
  cache_ttl_seconds: number;
  timeout_millis: number;
  max_body_bytes: number;
}

export interface PluginServiceDataResponse {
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

export interface PluginConfiguration {
  plugin_id: string;
  tenant_external_id: string | null;
  value: unknown;
  source: 'default' | 'global' | 'tenant';
  scope_version: number;
  updated_at: number | null;
  schema_digest: string;
}

export interface UpstreamAccount {
  oauth_refresh?: import('./operator/providerAccountState.js').OAuthRefreshStatus | null;
  can_update_transport_proxy?: boolean;
  can_bind_transport_group?: boolean;
  has_proxy?: boolean;
  proxy_scheme?: 'socks5' | 'socks5h' | null;
  proxy_remote_dns?: boolean;
  proxy_label?: string | null;
  proxy_fingerprint?: string | null;
  id: string;
  tenant_id: string;
  tenant_external_id?: string;
  name: string;
  /** Markdown notes; null when cleared. Absent until the backend view ships the field. */
  notes?: string | null;
  driver: string;
  auth_kind: string;
  connection_method: 'api_key' | 'oauth' | 'legacy' | 'none' | string;
  credential_generation: number;
  status: string;
  credential_expires_at: number | null;
  can_refresh: boolean;
  can_rotate: boolean;
  can_reauthorize: boolean;
  route_count: number;
  config: Record<string, unknown>;
  created_at: number;
  updated_at: number;
}

export interface UpstreamAccountNotes {
  id: string;
  notes: string | null;
  notes_format: 'markdown';
  updated_at: number;
}

export interface UpstreamDeletionReadiness {
  requires_disabled: boolean;
  model_route_count: number;
  request_history_count: number;
  generation_history_count: number;
  imported_for_audit: boolean;
  can_delete: boolean;
}

export interface UpstreamHealth {
  account_id: string;
  status: 'healthy' | 'unhealthy' | 'skipped';
  error_code?: string | null;
  upstream_status?: number;
  latency_ms?: number;
  checked_at: number;
  retry_at?: number;
  source?: 'routing_state' | 'connection_probe' | 'model_probe' | 'local_state';
}

export interface ConfigurationSchemas {
  core_config: Record<string, unknown>;
  key_create: Record<string, unknown>;
  key_policy: Record<string, unknown>;
  model_route: Record<string, unknown>;
  plugin_manifest: Record<string, unknown>;
  provider_account: Record<string, unknown>;
  service_token: Record<string, unknown>;
  generation_create: Record<string, unknown>;
  generation_price: Record<string, unknown>;
  model_price: Record<string, unknown>;
}
