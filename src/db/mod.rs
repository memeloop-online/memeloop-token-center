pub mod capability;
use std::time::Duration;

mod allocation_history;
// Pending import infrastructure is not enabled before its schema track is installed.
#[cfg(test)]
mod exact_import_receipt;
mod history_immutable_outbox;
mod quota_observations;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{
    Any, AnyConnection, Row, Transaction,
    any::{AnyPoolOptions, AnyQueryResult, AnyRow},
};
use uuid::Uuid;

use crate::{
    conversation::{
        ConversationHints, PrefixNode, RelationKind, SemanticAtom, build_prefix, extract_atoms,
    },
    crypto,
    error::{AppError, LimitReason},
    model::{
        AccountSettlementCursor, AccountSettlementKind, AccountSettlementPage,
        AccountSettlementView, ArchivedGenerationAsset, AuthenticatedKey, AuthenticatedService,
        ConversationClusterDetail, ConversationClusterView, ConversationCursor,
        ConversationEdgeView, ConversationRequestView, CopiedClientCredential,
        CopiedServiceCredential, EnforcementMode, EntitlementReconcileResult, EntitlementView,
        GenerationAssetDownload, GenerationAssetProviderOwner, GenerationAssetSource,
        GenerationAssetView, GenerationJobView, GenerationJobWork, GenerationPrice,
        GenerationStagedAssets, IssuedKey, IssuedServiceToken, JSON_SAFE_INTEGER_MAX, KeyAliasView,
        KeyBudgetSnapshot, KeyConcurrencySnapshot, KeyLimitSnapshot, KeyPolicy,
        KeyRateLimitSnapshot, KeyView, LedgerEntryView, ManagedKeyView, ModelPrice, ModelPriceTier,
        ModelPriceTierView, ModelPriceView, OperatorGenerationJobView, OperatorStats,
        ProviderGenerationAsset, RequestArchiveRefs, RequestArchiveState, RequestBillingView,
        RequestCredentialIdentityView, RequestEventView, RequestGenerationUsageView,
        RequestLifecycleState, RequestProvenanceView, RequestSessionAssociation,
        RequestSessionContext, RequestTokenUsageView, RequestUsageView, RequestView, SelfStats,
        ServiceTokenView, SettlementCorrectionEvidenceView, SettlementCorrectionFeedState,
        SettlementCorrectionInvariantsView, SettlementCorrectionOriginalView,
        SettlementCorrectionPendingView, SettlementCorrectionPreviewCursor,
        SettlementCorrectionPreviewPage, SettlementCorrectionPreviewView,
        SettlementCorrectionReviewState, StatsBucket, StatsSummary, TenantManagementView,
        TenantView, TokenUsage, UsageReservation, micros_to_decimal_string, priced_tokens,
    },
    provider::{
        ModelRouteView, ResolvedUpstream, UpstreamAccountView, UpstreamCredential, open_credential,
        seal_credential, validate_config,
    },
};

mod archive_spool;
mod archive_staging;
mod gateway_persistence;
mod request_connection;
mod request_pool;
mod request_record_locator;
pub(crate) use archive_spool::ArchiveSpoolChunk;
pub(crate) use archive_spool::{ArchiveSpoolIdentity, ArchiveSpoolTask};
use request_pool::RequestPool as AnyPool;
pub(crate) mod allocation;
mod billing;
mod constants;
mod credentials;
mod effective_cost;
mod failed_request_cost_backfill;
mod filter_assistant;
mod generation;
mod group_routing;
pub(crate) use group_routing::CandidateGroupStrategy;
mod groups;
mod history_delivery;
mod history_source_snapshot;
mod history_watermark;
mod http_settings;
mod migrations;
mod monitoring_snapshot;
mod oauth_sessions;
pub(crate) mod plugin_background_actions;
mod plugin_configurations;
#[cfg(feature = "experimental-plugin-revisions")]
mod plugin_installations;
#[cfg(feature = "experimental-plugin-revisions")]
pub(crate) mod plugin_installer_network;
mod plugin_kv;
#[cfg(feature = "experimental-plugin-revisions")]
pub(crate) mod plugin_release_resolutions;
#[cfg(feature = "experimental-plugin-revisions")]
mod plugin_revisions;
mod plugin_service_data;
mod providers;
mod request_history;
mod requests;
mod stats_lock;
mod usage_rollup_sql;
pub(crate) use requests::EarlyRequestTerminal;
pub(crate) use requests::pending_settlement::{
    DispatchPlan, FirstDispatch, PendingProxySettlementAck, PendingProxySettlementClaim,
    PendingProxySettlementEvidence, PendingProxySettlementRecovery,
    PendingProxySettlementRecoveryScan,
};
#[allow(unused_imports)] // Separately owned API journal integration.
pub(crate) use requests::{PendingProxyOperationalTerminal, PendingProxyOperationalTerminalAck};
mod queued_reads;
mod rotation;
mod routing;
pub use routing::egress;
mod object_bodies;
mod rows;
mod session_analytics;
mod session_archive_anchor;
pub use object_bodies::ExactRequestArchiveCopy;
pub use requests::conversations::ExactSecondaryBodyClaim;
pub use session_archive_anchor::ExistingSessionActivation;
mod session_reading;
mod session_reading_lifecycle;
pub(crate) use session_reading_lifecycle::merge_session_reading_in_transaction;
mod session_responses;
pub(crate) use session_reading::{SessionContextNode, SessionContextScope};
pub(crate) use session_responses::SessionResponseTask;
mod session_rollup;
pub(crate) mod session_tasks;
mod session_titles;
pub(crate) use session_titles::{
    SessionTitleTask, SessionTitleView, enqueue_initial_session_title,
};
pub(crate) mod network_proxies;
mod tenants;
pub(crate) use tenants::validate_tenant_external_id;
pub(crate) mod transport_proxy_groups;
pub(crate) mod transport_proxy_management;
pub(crate) use transport_proxy_groups::{ProxySelection, TransportProxyGroups};
mod time;
mod upstream_account_availability;
pub(crate) mod upstream_concurrency;
mod upstream_quota_reset;
pub(crate) mod upstream_service_probes;
pub(crate) use routing::SupplierAvailabilityDecision;
pub(crate) use upstream_service_probes::{SupplierQuotaEvidence, SupplierQuotaScope};
mod usage_analysis;
mod validation;

use constants::*;
pub(crate) use requests::owner::{
    ProxyRequestOwner, REQUEST_OWNER_HEARTBEAT_MILLIS, REQUEST_OWNER_LEASE_MILLIS, RenewalStatus,
};
use rotation::*;
use rows::generation_asset_download;
pub use session_analytics::{LogicalSessionListFilter, MAX_SESSION_SUMMARY_IDENTITIES};
#[cfg(test)]
pub(crate) use session_rollup::add_request_fact_to_session_rollup_in_transaction;
pub(crate) use session_rollup::{
    merge_request_session_rollup_in_transaction, rebuild_request_session_rollup_in_transaction,
    reclassify_request_session_in_transaction,
};
pub(crate) use stats_lock::{
    lock_generation_jobs_stats_source_in_transaction,
    lock_request_records_stats_source_in_transaction, lock_request_stats_rebuild_in_transaction,
    lock_request_stats_writer_in_transaction,
};
pub use time::unix_millis;
pub(crate) use time::{
    format_legacy_stats_day, format_rfc3339_millis, parse_rfc2822_millis, parse_rfc3339_millis,
};
pub(crate) use upstream_quota_reset::{PrepareQuotaReset, QuotaResetClaim, QuotaResetOperation};
use validation::*;

// One startup round trip per new socket. Session settings are not re-applied
// on request checkout; transaction-local overrides retain their original scope.
async fn initialize_postgres_connection(
    connection: &mut sqlx::AnyConnection,
    application_name: &str,
    profile: ConnectionProfile,
) -> Result<(), sqlx::Error> {
    let (statement, lock, idle) = match profile {
        ConnectionProfile::Serve => (Some("0"), "0", "30000"),
        // Analytics must respect the deployment's statement_timeout.
        ConnectionProfile::Observation => (None, "0", "30000"),
        // Deep prefix reads and inserts use the database's statement budget.
        ConnectionProfile::ConversationProjector => (None, "1000", "15000"),
        ConnectionProfile::Migration => (Some("900000"), "60000", "300000"),
    };
    // Interactive aggregates over many partitions can spend more time compiling
    // expressions than reading rows. Leave all other pools at their server default.
    sqlx::query(
        "SELECT set_config('application_name', CASE WHEN current_setting('application_name') = '' THEN $1 ELSE current_setting('application_name') END, false),
                set_config('statement_timeout', COALESCE($2, current_setting('statement_timeout')), false),
                set_config('lock_timeout', $3, false),
                set_config('idle_in_transaction_session_timeout', $4, false),
                set_config('client_connection_check_interval', '1000', false),
                CASE WHEN $5 THEN set_config('jit', 'off', false) END",
    )
    .bind(application_name)
    .bind(statement)
    .bind(lock)
    .bind(idle)
    .bind(matches!(profile, ConnectionProfile::Observation))
    .execute(connection)
    .await?;
    Ok(())
}

async fn wait_for_initial_postgres_connection(pool: &AnyPool) -> Result<(), sqlx::Error> {
    let mut timeouts = 0_u64;
    loop {
        match pool.acquire().await {
            Ok(connection) => {
                connection.finish();
                return Ok(());
            }
            Err(sqlx::Error::PoolTimedOut) => {
                timeouts += 1;
                if timeouts == 1 || timeouts.is_multiple_of(6) {
                    tracing::warn!(timeouts, "waiting for initial PostgreSQL connection");
                }
            }
            Err(error) => return Err(error),
        }
    }
}

#[derive(Clone, Copy)]
enum ConnectionProfile {
    Serve,
    Observation,
    Migration,
    ConversationProjector,
}

pub(crate) use billing::validate_entitlement_operation;
pub use billing::{
    ApplyCloudEntitlementInput, ApplyCloudEntitlementResult, CancelEntitlementInput,
    CloudRoutingGrantSnapshot, CloudSubscriptionEventInput, CloudSubscriptionEventView,
    EntitlementOperation, ReconcileEntitlementInput, ReconcileSettlementAdjustmentInput,
    ReplaceEntitlementInput, SettlementAdjustmentReconcileResult,
};
pub(crate) use credentials::{
    CloudCredentialProvisioningInput, OperatorGrantSelector,
    replace_key_routing_grants_in_transaction, validate_key_policy,
};
pub use credentials::{CreateKeyInput, CreateServiceTokenInput, ProvisionedCloudCredential};
pub use failed_request_cost_backfill::{
    FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE, FAILED_REQUEST_COST_CORRECTION_VERSION,
    FailedRequestCostBackfillCursor, FailedRequestCostBackfillExactManifest,
    FailedRequestCostBackfillExactReport, FailedRequestCostBackfillExpectedRequest,
    FailedRequestCostBackfillInput, FailedRequestCostBackfillReport,
    FailedRequestCostCorrectionPreview,
};
pub use generation::{
    AttachGenerationJobResult, CreateGenerationJobInput, CreateGenerationJobResult,
    FinishGenerationJobInput, FinishSynchronousImageRequest, FinishSynchronousImageResult,
    GenerationJobIdempotency, GenerationQuarantineResolution, GenerationQuarantineView,
    ImageGenerationQuarantineResolution, ImageGenerationQuarantineView,
    ResolveGenerationQuarantine, ResolveImageGenerationQuarantine, StartGenerationJobInput,
    StartSynchronousImageRequest, StartSynchronousImageResult, SynchronousImageIdempotencyClaim,
};
pub use groups::{
    CreateGroupInput, GroupKind, GroupRoutingStrategy, GroupView, ReplaceGroupMembersInput,
    UpdateGroupInput, UpdateGroupRoutingStrategyInput,
};
pub use migrations::{BlockedPartition, PartitionMaintenanceReport};
#[cfg(test)]
pub(crate) use migrations::{POSTGRES_MIGRATIONS, SQLITE_MIGRATIONS};
#[cfg(test)]
use migrations::{apply_migration_range, maintain_postgres_partitions};
pub use monitoring_snapshot::{MonitoringScope, MonitoringSnapshotFilter};
pub use oauth_sessions::{BeginOAuthLoginSession, OAuthLoginClaim, OAuthLoginSessionReference};
pub(crate) use plugin_service_data::PluginServiceDataRefreshErrorCode;
pub(crate) use providers::OAuthScanCursor;
pub use providers::{
    AggregatedUpstreamModelCatalogView, AggregatedUpstreamModelView,
    BatchUpstreamAccountCredential, ClaimUpstreamOAuthRefreshResult, ClaimedUpstreamOAuthRefresh,
    CreateModelRouteInput, CreateUpstreamAccountInput, DiscoveredUpstreamModel,
    MODEL_PICKER_GROUP_LIMIT, MODEL_PICKER_ITEM_LIMIT, MODEL_PICKER_SOURCE_LIMIT,
    ModelPickerCatalogEvidence, ModelPickerConfigurationAvailability, ModelPickerFilter,
    ModelPickerHealthEvidence, ModelPickerItem, ModelPickerNamedIdentity,
    ModelPickerProviderIdentity, ModelPickerSelectionIdentity, ModelPickerSelectionKind,
    ModelPickerSource, ModelPickerSourceCapabilities, NativeOAuthImportAccountInput,
    NativeOAuthImportApproval, NativeOAuthImportCohortResult, PollingImportInput,
    PollingImportResult, ReauthorizeUpstreamAccountInput, ReplaceModelCatalogResult,
    UpdateModelRouteInput, UpdateUpstreamAccountInput, UpstreamModelCatalogView, UpstreamModelView,
};
pub use requests::{
    AttachProxyArchiveResult, ConversationArchiveTask, ConversationDetailFilter,
    ConversationListFilter, FinishMeteredSynchronousRequest, FinishProxyRequest,
    FinishProxyRequestResult, FinishRequest, MeteredUsageWriteTask, NewRequest,
    ProxyConversationInput, RequestListFilter, StartMeteredSynchronousRequest, StartProxyRequest,
    StatsFilter, TerminalRecoveryBatch, TerminalRecoveryBatchReport, TerminalRecoveryIdentity,
    TerminalRecoveryReport, normalize_proxy_usage,
};
#[cfg_attr(not(test), allow(unused_imports))]
pub(crate) use requests::{
    ConversationObservationInput, attach_conversation_upstream_response_in_transaction,
};
pub(crate) use requests::{ExpiredProxyOwnerScan, OrphanReservationScan, RequestArchiveAdmission};
#[cfg(test)]
pub(crate) use requests::{
    FILTERED_ACTIVITY_SOURCE_FACTS, FILTERED_ACTIVITY_SOURCE_PENDING,
    FILTERED_ACTIVITY_SOURCE_ROLLUPS,
};
pub(crate) use requests::{
    KeyPairSignal, KeyPairTerminalInput, MAX_STATS_RANGE_MILLIS, ProxyRequestUpstreamAttribution,
    RequestEventCursor, SessionRoutingTerminalInput, SwitchProxyCandidateInput,
    is_session_avoid_terminal, normalize_proxy_usage_with_output_limit, price_token_usage,
    record_request_finished_in_transaction, reserve_usage_in_transaction, search_prefix,
    settle_token_usage_in_transaction, validate_numeric_range,
};
#[cfg(test)]
pub(crate) use requests::{
    allocate_request_event_cursor, claim_request_event_locator, claim_request_record_locator,
};
pub use routing::{
    CreateRoutedModelRouteInput, CreateRoutedModelRouteResult, CredentialRoutingView,
    ManagedModelRouteSyncResult, ReplaceCredentialRoutingInput, ReplaceRouteRoutingInput,
    RouteCreateDisposition, RouteCreateIdempotencyKey, RouteRoutingView, RouteSelectionOptions,
    UpdateRoutedModelRouteInput,
};
pub(crate) use routing::{
    GrantedModelCapabilitySource, UpstreamFailureKind, UpstreamTransportDiagnostic,
    bounded_route_ids,
};
pub use upstream_account_availability::{
    UpstreamAccountAvailability, UpstreamAccountAvailabilityFilter,
    UpstreamAccountAvailabilityWindow,
};
pub use usage_analysis::{UsageAnalysisFilter, UsageAnalysisSection, UsageAnalysisUpstreamFilter};

fn postgres_application_name(role: &str) -> String {
    let hostname = std::env::var("HOSTNAME").unwrap_or_default();
    let suffix: String = hostname
        .chars()
        .rev()
        .take(32)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{role}/{suffix}")
}

type TerminalClaimKey = (i64, String);

#[derive(Clone, Default, PartialEq)]
struct TerminalClaimPages {
    live_before: Option<TerminalClaimKey>,
    // Rotate released account-only retries within the bounded live head.
    retry_head_before: Option<TerminalClaimKey>,
    yield_retry_head: bool,
    // Freeze the far end of each FIFO sweep so appends cannot prevent wrapping.
    fifo: Option<(TerminalClaimKey, TerminalClaimKey)>,
}

#[derive(Default)]
struct TerminalClaimLane {
    fifo_turn: std::sync::atomic::AtomicBool,
    pages: std::sync::Mutex<TerminalClaimPages>,
}

#[derive(Default)]
struct TerminalFifoTurns {
    ordered: TerminalClaimLane,
    facts: TerminalClaimLane,
    events: std::sync::Mutex<EventSweep>,
}

#[derive(Clone, Default, PartialEq)]
struct EventSweep {
    range: Option<(TerminalClaimKey, TerminalClaimKey)>,
    revisit_oldest: bool,
}

#[derive(Clone)]
pub struct Database {
    pub(crate) http_clients: std::sync::Arc<crate::http_settings::HttpClientFactory>,
    pool: AnyPool,
    archive: Option<std::sync::Arc<crate::archive::ArchiveStore>>,
    pool_role: &'static str,
    auxiliary_pool_max_connections: u32,
    backend: DatabaseBackend,
    terminal_stats_write_enabled: bool,
    deferred_request_events: crate::config::DeferredRequestEvents,
    schema_track: std::sync::Arc<std::sync::OnceLock<capability::SchemaTrack>>,
    price_reads: std::sync::Arc<queued_reads::PriceReads>,
    grant_reads: std::sync::Arc<queued_reads::GrantReads>,
    terminal_fifo_turn: std::sync::Arc<TerminalFifoTurns>,
    archive_writers: std::sync::Arc<requests::conversations::ArchiveWriters>,
    gateway_persistence: std::sync::Arc<gateway_persistence::GatewayPersistence>,
    #[cfg(test)]
    deferred_operational_events_test: (bool, bool),
    #[cfg(test)]
    pub(crate) oauth_refresh_write_phase_seam:
        std::sync::Arc<tokio::sync::Mutex<Option<OAuthRefreshWritePhaseSeam>>>,
}

#[derive(Clone, Copy)]
pub(crate) enum DatabaseBackend {
    PostgreSql,
    Sqlite,
}

/// A completed read or confirmed admission commit may hand its checkout to
/// the next operation. A skipped dispatch returns the idle socket normally; a cancelled
/// read still drops the raw RequestConnection and detaches its socket.
pub(crate) struct AdmissionConnection {
    connection: Option<Box<request_connection::RequestConnection>>,
    pool: std::sync::Arc<request_pool::PoolDiagnostics>,
}

impl Drop for AdmissionConnection {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            connection.finish();
        }
    }
}

pub(crate) enum AdmissionOwner<'a> {
    Unowned,
    Initialize(Option<AdmissionConnection>),
    Dispatch(&'a mut Option<AdmissionConnection>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DatabaseSchemaStatus {
    pub(crate) required_version: i64,
    pub(crate) latest_applied_version: Option<i64>,
    pub(crate) missing_migration_count: usize,
}

impl DatabaseSchemaStatus {
    pub(crate) const fn is_ready(self) -> bool {
        self.missing_migration_count == 0
    }
}

#[derive(Debug)]
pub(crate) enum DatabaseReadinessError {
    Dependency(AppError),
    SchemaOutdated(DatabaseSchemaStatus),
}

impl From<AppError> for DatabaseReadinessError {
    fn from(error: AppError) -> Self {
        Self::Dependency(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DatabaseReadinessStage {
    Ping,
    Schema,
    ArchiveMarker,
    ArchiveShape,
}

impl DatabaseReadinessStage {
    fn label(self) -> &'static str {
        match self {
            Self::Ping => "ping",
            Self::Schema => "schema",
            Self::ArchiveMarker => "archive_marker",
            Self::ArchiveShape => "archive_shape",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DatabaseReadinessPhase {
    Acquire,
    Query,
}

impl DatabaseReadinessPhase {
    fn label(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Query => "query",
        }
    }
}

pub(crate) struct DatabaseReadinessProgress {
    position: std::sync::Mutex<(DatabaseReadinessStage, DatabaseReadinessPhase)>,
    started_at: tokio::time::Instant,
    #[cfg(test)]
    pub(crate) stalled_at: Option<(DatabaseReadinessStage, DatabaseReadinessPhase)>,
    #[cfg(test)]
    pub(crate) stalled: tokio::sync::Notify,
}

pub(crate) struct DatabaseReadinessSnapshot {
    pub(crate) stage: &'static str,
    pub(crate) phase: &'static str,
    pub(crate) elapsed_ms: u64,
    pub(crate) pool_size: u32,
    pub(crate) pool_idle: usize,
}

impl DatabaseReadinessProgress {
    pub(crate) fn new() -> Self {
        Self {
            position: std::sync::Mutex::new((
                DatabaseReadinessStage::Ping,
                DatabaseReadinessPhase::Acquire,
            )),
            started_at: tokio::time::Instant::now(),
            #[cfg(test)]
            stalled_at: None,
            #[cfg(test)]
            stalled: tokio::sync::Notify::new(),
        }
    }

    async fn enter(&self, stage: DatabaseReadinessStage, phase: DatabaseReadinessPhase) {
        *self
            .position
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = (stage, phase);
        #[cfg(test)]
        if self.stalled_at == Some((stage, phase)) {
            self.stalled.notify_one();
            std::future::pending::<()>().await;
        }
    }

    pub(crate) fn snapshot(&self, database: &Database) -> DatabaseReadinessSnapshot {
        let (stage, phase) = *self
            .position
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        DatabaseReadinessSnapshot {
            stage: stage.label(),
            phase: phase.label(),
            elapsed_ms: self
                .started_at
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64,
            pool_size: database.pool.size(),
            pool_idle: database.pool.num_idle(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OAuthRefreshWritePhase {
    Disconnect,
    Claim,
    RequestStart,
    Stage,
    Finalize,
    Abort,
    #[cfg(test)]
    ProviderConfigUpdate,
}

#[cfg(test)]
pub(crate) struct OAuthRefreshWritePhaseSeam {
    pub(crate) account_id: Uuid,
    pub(crate) entered: tokio::sync::mpsc::UnboundedSender<OAuthRefreshWritePhase>,
    pub(crate) resume: std::sync::Arc<
        tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<OAuthRefreshWritePhase>>,
    >,
}

/// Shared SQL page boundary for public control-plane lists.
pub(crate) const CONTROL_PAGE_LIMIT: usize = 100;

pub(crate) fn control_page_limit(limit: i64) -> i64 {
    limit.clamp(1, CONTROL_PAGE_LIMIT as i64)
}

#[derive(Clone, Copy)]
pub(crate) enum TenantSelection<'a> {
    After(&'a str),
    Exact(&'a str),
}

impl Database {
    pub fn with_terminal_stats_write_enabled(mut self, enabled: bool) -> Self {
        self.terminal_stats_write_enabled = enabled;
        self
    }

    pub(crate) fn with_deferred_request_events(
        mut self,
        mode: crate::config::DeferredRequestEvents,
    ) -> Result<Self, AppError> {
        use crate::config::DeferredRequestEvents;
        let minimum = match mode {
            DeferredRequestEvents::Off => 0,
            // Archive producers must be able to retain accepted terminal predecessors.
            DeferredRequestEvents::Terminal => 175,
            DeferredRequestEvents::TerminalAndArchive => 175,
        };
        if minimum != 0
            && self
                .schema_track
                .get()
                .is_none_or(|track| track.linear_generation() < minimum)
        {
            return Err(AppError::storage("deferred_event_catalog_not_verified"));
        }
        #[cfg(test)]
        {
            self.deferred_operational_events_test = (
                self.schema_track
                    .get()
                    .is_some_and(|track| track.linear_generation() >= 174),
                mode != DeferredRequestEvents::Off,
            );
        }
        self.deferred_request_events = mode;
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) async fn pause_oauth_refresh_write_phase(
        &self,
        account_id: Uuid,
        phase: OAuthRefreshWritePhase,
    ) {
        let seam = {
            let seam = self.oauth_refresh_write_phase_seam.lock().await;
            seam.as_ref()
                .filter(|seam| seam.account_id == account_id)
                .map(|seam| (seam.entered.clone(), seam.resume.clone()))
        };
        if let Some((entered, resume)) = seam
            && entered.send(phase).is_ok()
        {
            let _ = resume.lock().await.recv().await;
        }
    }

    pub async fn readiness_check(&self) -> Result<(), AppError> {
        self.readiness_check_detailed()
            .await
            .map_err(|error| match error {
                DatabaseReadinessError::Dependency(error) => error,
                DatabaseReadinessError::SchemaOutdated(_) => {
                    AppError::internal("db_mod_readiness_check_1")
                }
            })
    }

    pub(crate) async fn readiness_check_detailed(&self) -> Result<(), DatabaseReadinessError> {
        self.readiness_check_observed(&DatabaseReadinessProgress::new())
            .await
    }

    pub(crate) async fn acquire_readiness_connection(
        &self,
        progress: &DatabaseReadinessProgress,
        stage: DatabaseReadinessStage,
    ) -> Result<request_connection::RequestConnection, sqlx::Error> {
        progress.enter(stage, DatabaseReadinessPhase::Acquire).await;
        let started = tokio::time::Instant::now();
        let connection = self.pool.acquire().await.inspect_err(|error| {
            self.observe_pool_timeout("readiness", started, error);
        })?;
        progress.enter(stage, DatabaseReadinessPhase::Query).await;
        Ok(connection)
    }

    pub(crate) async fn readiness_check_observed(
        &self,
        progress: &DatabaseReadinessProgress,
    ) -> Result<(), DatabaseReadinessError> {
        let mut connection = self
            .acquire_readiness_connection(progress, DatabaseReadinessStage::Ping)
            .await
            .map_err(AppError::from)?;
        let result = async {
            let schema = self
                .readiness_schema_and_archive(&mut connection, progress)
                .await
                .map_err(AppError::from)?;
            if !schema.is_ready() {
                return Err(DatabaseReadinessError::SchemaOutdated(schema));
            }
            Ok(())
        }
        .await;
        connection.finish();
        result
    }

    pub async fn list_tenants(&self) -> Result<Vec<TenantView>, AppError> {
        self.list_tenants_page(None, 100).await
    }

    pub async fn list_tenants_page(
        &self,
        after_external_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<TenantView>, AppError> {
        self.active_tenants(
            TenantSelection::After(after_external_id.unwrap_or_default()),
            limit,
        )
        .await
    }

    pub(crate) async fn active_tenants(
        &self,
        selection: TenantSelection<'_>,
        limit: i64,
    ) -> Result<Vec<TenantView>, AppError> {
        let rows = self
            .tenant_rows(selection, limit, true, "external_id")
            .await?;
        rows.into_iter()
            .map(|row| {
                Ok(TenantView {
                    external_id: row.try_get("external_id")?,
                })
            })
            .collect()
    }

    pub async fn connect(database_url: &str) -> Result<Self, sqlx::Error> {
        Self::connect_with_max(database_url, 8).await
    }

    #[cfg(test)]
    pub(crate) fn sqlite_database_url(database_url: &str) -> String {
        Self::normalized_sqlite_url(database_url).into_owned()
    }

    fn normalized_sqlite_url(database_url: &str) -> std::borrow::Cow<'_, str> {
        // `sqlite://C:/...` is a URL with host `C` and loses the drive. Keep the
        // drive in the path (`sqlite:///C:/...`) and accept Windows separators.
        let Some(rest) = database_url.strip_prefix("sqlite://") else {
            return std::borrow::Cow::Borrowed(database_url);
        };
        if !rest.contains('\\') && !Self::is_windows_drive_path(rest) {
            return std::borrow::Cow::Borrowed(database_url);
        }
        let rest = rest.replace('\\', "/");
        let (path, query) = rest.split_once('?').unwrap_or((rest.as_str(), ""));
        let path = if Self::is_windows_drive_path(path) {
            format!("/{path}")
        } else {
            path.to_owned()
        };
        let mut url = format!("sqlite://{path}");
        if !query.is_empty() {
            url.push('?');
            url.push_str(query);
        }
        std::borrow::Cow::Owned(url)
    }

    fn is_windows_drive_path(path: &str) -> bool {
        let bytes = path.as_bytes();
        bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'/'
    }

    pub async fn connect_with_max(
        database_url: &str,
        maximum_connections: u32,
    ) -> Result<Self, sqlx::Error> {
        Self::connect_with_max_and_auxiliary(database_url, maximum_connections, 2).await
    }

    pub(crate) async fn connect_with_max_and_auxiliary(
        database_url: &str,
        maximum_connections: u32,
        auxiliary_maximum_connections: u32,
    ) -> Result<Self, sqlx::Error> {
        Self::connect_with_profile(
            database_url,
            maximum_connections,
            auxiliary_maximum_connections,
            ConnectionProfile::Serve,
        )
        .await
    }

    pub(crate) async fn connect_for_conversation_projector(
        database_url: &str,
        maximum_connections: u32,
        auxiliary_maximum_connections: u32,
    ) -> Result<Self, sqlx::Error> {
        Self::connect_with_profile(
            database_url,
            maximum_connections,
            auxiliary_maximum_connections,
            ConnectionProfile::ConversationProjector,
        )
        .await
    }

    pub async fn connect_for_migration(
        database_url: &str,
        maximum_connections: u32,
    ) -> Result<Self, sqlx::Error> {
        Self::connect_with_profile(
            database_url,
            maximum_connections,
            2,
            ConnectionProfile::Migration,
        )
        .await
    }

    pub(crate) async fn close(&self) {
        if self.pool_role != "independent_persistence" {
            self.gateway_persistence.pool.close().await;
        }
        self.pool.close().await;
    }

    async fn connect_with_profile(
        database_url: &str,
        maximum_connections: u32,
        auxiliary_maximum_connections: u32,
        profile: ConnectionProfile,
    ) -> Result<Self, sqlx::Error> {
        // `$n` placeholders are accepted by both PostgreSQL and SQLite. `sqlx::Any` deliberately
        // does not translate `?` into PostgreSQL placeholders, so all queries in this module use
        // the shared `$n` form.
        sqlx::any::install_default_drivers();
        let backend = if database_url.starts_with("sqlite:") {
            DatabaseBackend::Sqlite
        } else {
            DatabaseBackend::PostgreSql
        };
        let diagnostics = request_pool::PoolDiagnostics::new(match profile {
            ConnectionProfile::Serve => "serve",
            ConnectionProfile::Observation => "observation",
            ConnectionProfile::Migration => "migration",
            ConnectionProfile::ConversationProjector => "conversation_projector",
        });
        let initialization_diagnostics = diagnostics.clone();
        let release_diagnostics = diagnostics.clone();
        let mut pool_options = AnyPoolOptions::new()
            .min_connections(0)
            .max_connections(maximum_connections)
            .acquire_timeout(Duration::from_secs(10))
            .idle_timeout(Some(Duration::from_secs(5 * 60)))
            .max_lifetime(Some(Duration::from_secs(30 * 60)))
            .after_release(move |connection, _metadata| {
                let reusable = request_connection::can_reuse(connection, backend);
                release_diagnostics.released(reusable);
                Box::pin(async move { Ok(reusable) })
            });
        if matches!(backend, DatabaseBackend::Sqlite) {
            // SQLite is a supported lightweight/test backend and can have a
            // background worker and an HTTP handler contend for its single
            // writer slot. Without a busy handler, SQLite returns SQLITE_BUSY
            // immediately and turns a safe, short write race into a spurious
            // HTTP 500. Install the bound on every pooled connection; this
            // changes no PostgreSQL behavior and still fails within the pool's
            // ten-second acquisition deadline.
            pool_options = pool_options.after_connect(|connection, _metadata| {
                Box::pin(async move {
                    sqlx::query("PRAGMA busy_timeout = 10000")
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            });
        } else {
            pool_options = pool_options.test_before_acquire(false);
            let application_name = postgres_application_name("mtc-serve");
            pool_options = pool_options.after_connect(move |connection, _metadata| {
                let application_name = application_name.clone();
                let mut initialization = initialization_diagnostics.initializing();
                Box::pin(async move {
                    let result =
                        initialize_postgres_connection(connection, &application_name, profile)
                            .await;
                    initialization.finish(result.is_ok());
                    result
                })
            });
        }
        // Windows test paths use `\`. SQLite's URL parser treats that as an
        // invalid URL, so the same `sqlite://...` fixtures never open a file.
        let database_url = Self::normalized_sqlite_url(database_url);
        let pool = if matches!(backend, DatabaseBackend::PostgreSql) {
            let pool: AnyPool =
                request_pool::RequestPool::from(pool_options.connect_lazy(database_url.as_ref())?)
                    .configured(profile, diagnostics.clone());
            wait_for_initial_postgres_connection(&pool).await?;
            pool
        } else {
            AnyPool::from(pool_options.connect(database_url.as_ref()).await?)
                .configured(profile, diagnostics)
        };
        if matches!(backend, DatabaseBackend::Sqlite) {
            // The control, gateway, and worker roles may be separate processes
            // over the same lightweight/test database. WAL keeps readers on a
            // stable snapshot while one process owns the single writer slot;
            // BEGIN IMMEDIATE below then serializes only competing writers.
            // The pragma is file-scoped and idempotent. In-memory databases
            // retain their SQLite-selected journal mode.
            sqlx::query("PRAGMA journal_mode = WAL")
                .fetch_one(&pool)
                .await?;
        }
        let database = Self {
            #[cfg(test)]
            archive: Some(crate::archive::ArchiveStore::memory_for_test().into()),
            #[cfg(not(test))]
            archive: None,
            http_clients: std::sync::Arc::default(),
            gateway_persistence: std::sync::Arc::new(gateway_persistence::GatewayPersistence::new(
                database_url.as_ref(),
                backend,
                auxiliary_maximum_connections,
            )?),
            pool,
            pool_role: match profile {
                ConnectionProfile::Serve => "serve",
                ConnectionProfile::Observation => "observation",
                ConnectionProfile::Migration => "migration",
                ConnectionProfile::ConversationProjector => "conversation_projector",
            },
            backend,
            terminal_stats_write_enabled: false,
            deferred_request_events: crate::config::DeferredRequestEvents::Off,
            schema_track: std::sync::Arc::new(std::sync::OnceLock::new()),
            price_reads: Default::default(),
            grant_reads: Default::default(),
            terminal_fifo_turn: Default::default(),
            archive_writers: Default::default(),
            auxiliary_pool_max_connections: auxiliary_maximum_connections,
            #[cfg(test)]
            deferred_operational_events_test: (false, false),
            #[cfg(test)]
            oauth_refresh_write_phase_seam: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
        };
        if matches!(backend, DatabaseBackend::Sqlite) && matches!(profile, ConnectionProfile::Serve)
        {
            database.verify_sqlite_runtime().await?;
        }
        Ok(database)
    }

    // Waiting for a pool slot is safe to resume: no application SQL has been
    // sent yet. Once a connection is returned, callers must not replay work.
    async fn acquire_request_connection(
        &self,
        operation: &'static str,
    ) -> Result<request_connection::RequestConnection, sqlx::Error> {
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            return self.pool.acquire_queued(operation).await;
        }
        let started = tokio::time::Instant::now();
        self.pool.acquire().await.inspect_err(|error| {
            self.observe_pool_timeout(operation, started, error);
        })
    }

    pub(crate) fn begin_write_transaction(
        &self,
    ) -> impl std::future::Future<Output = Result<Transaction<'static, Any>, sqlx::Error>> {
        self.begin_write_transaction_with(None)
    }

    fn completed_read(
        &self,
        connection: request_connection::RequestConnection,
    ) -> AdmissionConnection {
        AdmissionConnection {
            connection: Some(Box::new(connection)),
            pool: self.pool.diagnostics().clone(),
        }
    }

    fn take_admission_connection(
        &self,
        checkout: Option<AdmissionConnection>,
    ) -> Option<Box<request_connection::RequestConnection>> {
        let mut idle = checkout?;
        if std::sync::Arc::ptr_eq(&idle.pool, self.pool.diagnostics()) {
            idle.connection.take()
        } else {
            None
        }
    }

    async fn begin_write_transaction_with(
        &self,
        checkout: Option<AdmissionConnection>,
    ) -> Result<Transaction<'static, Any>, sqlx::Error> {
        self.begin_write_for_handoff(checkout, None).await
    }

    async fn begin_write_for_handoff<'a>(
        &self,
        checkout: Option<AdmissionConnection>,
        handoff: Option<&'a mut Option<sqlx::pool::PoolConnection<Any>>>,
    ) -> Result<Transaction<'a, Any>, sqlx::Error> {
        let started = tokio::time::Instant::now();
        if let Some(deadline) = self.gateway_archive_retry_deadline() {
            drop(checkout);
            return Box::pin(self.begin_gateway_archive_transaction(deadline))
                .await
                .inspect_err(|error| {
                    self.observe_pool_timeout("write_transaction", started, error);
                });
        }
        // SQLite's default deferred transaction can fail immediately with
        // SQLITE_BUSY when a read-before-write transaction races another
        // writer: the shared lock cannot be upgraded after that writer has
        // reserved the database. Claim the SQLite write reservation at BEGIN
        // so the configured busy handler can wait and serialize test/local
        // writers. PostgreSQL keeps its normal transaction semantics.
        // Keep SQLx's acquisition state out of every enclosing write future.
        // Gateway completion awaits several layers of these futures on the
        // request task; retaining acquisition inline compounds stack pressure.
        let connection = match self.take_admission_connection(checkout) {
            Some(connection) => *connection,
            None if handoff.is_some() && matches!(self.backend, DatabaseBackend::PostgreSql) => {
                Box::pin(self.pool.acquire_forwarding_billing()).await?
            }
            None => Box::pin(self.acquire_request_connection("write_transaction")).await?,
        };
        self.begin_write_on_socket(connection.into_pool(), handoff)
            .await
    }

    // A confirmed handoff starts another independent transaction on this
    // checkout. This path cannot queue for or open a replacement connection.
    async fn begin_write_on_socket<'a>(
        &self,
        connection: sqlx::pool::PoolConnection<Any>,
        handoff: Option<&'a mut Option<sqlx::pool::PoolConnection<Any>>>,
    ) -> Result<Transaction<'a, Any>, sqlx::Error> {
        let statement = match self.backend {
            DatabaseBackend::PostgreSql => "BEGIN",
            DatabaseBackend::Sqlite => "BEGIN IMMEDIATE",
        };
        let mut phase = self.pool.diagnostics().begin();
        let statement = Some(sqlx::SqlStr::from_static(statement));
        // SQLx must own the socket until BEGIN is confirmed. An unconfirmed
        // BEGIN can already be live on the server at driver depth zero.
        let result = match handoff {
            Some(slot) => {
                Box::pin(Transaction::begin_for_handoff(connection, statement, slot)).await
            }
            None => Box::pin(Transaction::begin(connection, statement)).await,
        };
        phase.finish(result.is_ok());
        result
    }

    fn observe_pool_timeout(
        &self,
        operation: &'static str,
        started: tokio::time::Instant,
        error: &sqlx::Error,
    ) {
        if matches!(error, sqlx::Error::PoolTimedOut) {
            let pool_size = self.pool.size();
            let pool_idle = self.pool.num_idle();
            let diagnostics = self.pool.diagnostics();
            tracing::warn!(
                active_pooled_transactions = self.pool.active_transactions(),
                pool_label = diagnostics.label,
                "database pooled transaction ownership"
            );
            diagnostics.observe_phases();
            let (waiters, initializing, cancelled, failed, returned, discarded) =
                diagnostics.snapshot();
            tracing::warn!(
                operation,
                pool_role = self.pool_role,
                pool_label = diagnostics.label,
                pool_acquire_waiters = waiters,
                pool_session_initializing = initializing,
                pool_session_initialization_cancelled = cancelled,
                pool_session_initialization_failed = failed,
                pool_return_callbacks = returned,
                pool_protocol_discards = discarded,
                phase = "acquire",
                error_kind = "pool_timeout",
                elapsed_ms = started.elapsed().as_millis() as u64,
                pool_max = self.pool.options().get_max_connections(),
                pool_size,
                pool_idle,
                pool_in_use = (pool_size as usize).saturating_sub(pool_idle),
                acquire_timeout_ms = self.pool.options().get_acquire_timeout().as_millis() as u64,
                "database pool acquisition timed out"
            );
        }
    }

    pub(crate) fn auxiliary_pool_max_connections(&self) -> u32 {
        self.auxiliary_pool_max_connections
    }

    pub(crate) fn with_auxiliary_pool_max_connections(mut self, maximum: u32) -> Self {
        // 调用方显式传入的规模就是最终规模，不再二次夹取上限。
        self.auxiliary_pool_max_connections = maximum;
        self
    }

    pub(crate) fn observation_reader(&self) -> Self {
        match self.backend {
            DatabaseBackend::PostgreSql => {
                self.auxiliary_pool("observation-reads", ConnectionProfile::Observation)
            }
            // A second pool would not share an in-memory SQLite database.
            DatabaseBackend::Sqlite => self.clone(),
        }
    }

    pub(crate) fn independent_persistence_pool(&self) -> Self {
        self.independent_persistence_pool_for("independent-persistence")
    }

    pub(crate) fn independent_persistence_pool_for(&self, label: &'static str) -> Self {
        self.auxiliary_pool(label, self.pool.profile)
    }

    fn auxiliary_pool(&self, label: &'static str, profile: ConnectionProfile) -> Self {
        Self {
            archive: self.archive.clone(),
            http_clients: self.http_clients.clone(),
            gateway_persistence: self.gateway_persistence.clone(),
            pool_role: "independent_persistence",
            pool: {
                let backend = self.backend;
                let application_name = postgres_application_name(&format!("mtc-{label}"));
                let diagnostics = request_pool::PoolDiagnostics::new(label);
                let initialization_diagnostics = diagnostics.clone();
                let release_diagnostics = diagnostics.clone();
                let pool: sqlx::AnyPool = self
                    .pool
                    .options()
                    .clone()
                    .min_connections(0)
                    .max_connections(self.auxiliary_pool_max_connections)
                    .after_connect(move |connection, _| {
                        let application_name = application_name.clone();
                        let mut initialization = initialization_diagnostics.initializing();
                        Box::pin(async move {
                            let result = async {
                                match backend {
                                    DatabaseBackend::Sqlite => {
                                        sqlx::query("PRAGMA busy_timeout = 10000")
                                            .execute(&mut *connection)
                                            .await?;
                                    }
                                    DatabaseBackend::PostgreSql => {
                                        initialize_postgres_connection(
                                            connection,
                                            &application_name,
                                            profile,
                                        )
                                        .await?;
                                    }
                                }
                                Ok(())
                            }
                            .await;
                            initialization.finish(result.is_ok());
                            result
                        })
                    })
                    .after_release(move |connection, _| {
                        let reusable = request_connection::can_reuse(connection, backend);
                        release_diagnostics.released(reusable);
                        Box::pin(async move { Ok(reusable) })
                    })
                    .connect_lazy_with(self.pool.connect_options().as_ref().clone());
                request_pool::RequestPool::from(pool).configured(profile, diagnostics)
            },
            backend: self.backend,
            terminal_stats_write_enabled: self.terminal_stats_write_enabled,
            deferred_request_events: self.deferred_request_events,
            schema_track: self.schema_track.clone(),
            price_reads: Default::default(),
            grant_reads: Default::default(),
            terminal_fifo_turn: self.terminal_fifo_turn.clone(),
            archive_writers: self.archive_writers.clone(),
            auxiliary_pool_max_connections: self.auxiliary_pool_max_connections,
            #[cfg(test)]
            deferred_operational_events_test: self.deferred_operational_events_test,
            #[cfg(test)]
            oauth_refresh_write_phase_seam: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    pub(crate) fn refresh_closed_persistence_pool(&mut self) {
        if self.pool_role == "independent_persistence" && self.pool.is_closed() {
            *self = self.independent_persistence_pool_for(self.pool.diagnostics().label);
        }
    }

    pub async fn require_account_tenant(
        &self,
        account_id: Uuid,
        tenant_external_id: &str,
    ) -> Result<(), AppError> {
        let exists = sqlx::query(
            "SELECT a.id FROM credit_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.id = $1 AND t.external_id = $2",
        )
        .bind(account_id.to_string())
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .is_some();
        exists.then_some(()).ok_or(AppError::Forbidden)
    }
}

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;

mod semantic_archive_binding;

pub(crate) use requests::terminal_timings::{
    STAGE_NAMES as TERMINAL_STATS_STAGE_NAMES, TerminalStatsWriteBatchTimings,
};
