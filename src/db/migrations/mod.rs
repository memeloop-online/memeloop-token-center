use super::*;
use sqlx::Connection;

const TRY_MIGRATION_LOCK: &str = "SELECT pg_try_advisory_lock(734627102948311)";

#[cfg(test)]
tokio::task_local! {
    static MIGRATION_LOCK_WAIT_ATTEMPTS: std::sync::Arc<std::sync::atomic::AtomicUsize>;
}

#[cfg(test)]
mod archive_numbering_tests;
#[cfg(test)]
mod execution_lock_tests;
pub(crate) mod forward_114;
#[cfg(test)]
mod legacy_identity169_tests;
mod observation_prefix;
mod online147;
#[cfg(test)]
mod online147_tests;
mod online164;
#[cfg(test)]
mod online164_tests;
mod online165;
mod online173;
#[cfg(test)]
mod online173_tests;
mod online174;
mod online175;
mod operator_identity170;
#[cfg(test)]
mod operator_identity170_tests;
mod operator_identity_convergence;
mod plaintext_sweep;
mod post_commit_indexes;
pub(crate) mod started_duty;
#[cfg(test)]
mod transport_policy_tests;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionMaintenanceReport {
    pub ready_partitions: usize,
    pub blocked_partitions: Vec<BlockedPartition>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockedPartition {
    pub table: String,
    pub partition: String,
    pub day: super::time::UtcDay,
}

pub(crate) struct Migration {
    pub(crate) version: i64,
    pub(crate) name: &'static str,
    pub(crate) sql: &'static str,
}

// Rust data conversions share the historical ledger but are not SQL schema
// steps. Keep their identity owned by the conversion that writes the receipt.
pub(crate) fn is_data_conversion_receipt(version: i64, name: &str) -> bool {
    version == plaintext_sweep::SWEEP_VERSION && name == plaintext_sweep::SWEEP_NAME
}

pub(crate) const SQLITE_MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "initial schema",
        sql: include_str!("../../../migrations/sqlite/0001_initial.sql"),
    },
    Migration {
        version: 2,
        name: "high volume query indexes",
        sql: include_str!("../../../migrations/sqlite/0002_query_indexes.sql"),
    },
    Migration {
        version: 3,
        name: "scoped service credentials",
        sql: include_str!("../../../migrations/common/0003_service_tokens.sql"),
    },
    Migration {
        version: 4,
        name: "request event stream",
        sql: include_str!("../../../migrations/sqlite/0004_request_events.sql"),
    },
    Migration {
        version: 5,
        name: "asynchronous generation jobs",
        sql: include_str!("../../../migrations/sqlite/0005_generation_jobs.sql"),
    },
    Migration {
        version: 6,
        name: "idempotent key provisioning",
        sql: include_str!("../../../migrations/sqlite/0006_key_provisioning.sql"),
    },
    Migration {
        version: 7,
        name: "idempotent grant reversals",
        sql: include_str!("../../../migrations/sqlite/0007_grant_reversals.sql"),
    },
    Migration {
        version: 8,
        name: "bounded plugin KV",
        sql: include_str!("../../../migrations/sqlite/0008_plugin_kv.sql"),
    },
    Migration {
        version: 9,
        name: "structured conversation hints",
        sql: include_str!("../../../migrations/sqlite/0009_structured_conversation_hints.sql"),
    },
    Migration {
        version: 10,
        name: "operator aggregate indexes",
        sql: include_str!("../../../migrations/sqlite/0010_operator_aggregate_indexes.sql"),
    },
    Migration {
        version: 11,
        name: "legacy key credentials",
        sql: include_str!("../../../migrations/sqlite/0011_legacy_key_credentials.sql"),
    },
    Migration {
        version: 12,
        name: "tenant scoped idempotency",
        sql: include_str!("../../../migrations/sqlite/0012_tenant_idempotency.sql"),
    },
    Migration {
        version: 13,
        name: "generation price snapshots",
        sql: include_str!("../../../migrations/common/0013_generation_price_snapshot.sql"),
    },
    Migration {
        version: 14,
        name: "idempotent credential rotation",
        sql: include_str!("../../../migrations/common/0014_credential_rotation_idempotency.sql"),
    },
    Migration {
        version: 15,
        name: "idempotent generation jobs",
        sql: include_str!("../../../migrations/common/0015_generation_job_idempotency.sql"),
    },
    Migration {
        version: 16,
        name: "conversation upstream response ids",
        sql: include_str!("../../../migrations/common/0016_conversation_upstream_response_ids.sql"),
    },
    Migration {
        version: 17,
        name: "subscription entitlement reconciliation",
        sql: include_str!("../../../migrations/common/0017_subscription_entitlements.sql"),
    },
    Migration {
        version: 18,
        name: "model price service and cache tiers",
        sql: include_str!("../../../migrations/common/0018_model_price_tiers.sql"),
    },
    Migration {
        version: 19,
        name: "session archive import provenance",
        sql: include_str!("../../../migrations/common/0019_session_archive_import.sql"),
    },
    Migration {
        version: 20,
        name: "bounded observability query indexes",
        sql: include_str!("../../../migrations/sqlite/0020_observability_indexes.sql"),
    },
    Migration {
        version: 21,
        name: "global request and event locators",
        sql: include_str!("../../../migrations/common/0021_request_locators.sql"),
    },
    Migration {
        version: 22,
        name: "transactional budget rollups",
        sql: include_str!("../../../migrations/common/0022_budget_rollups.sql"),
    },
    Migration {
        version: 23,
        name: "generation daily aggregates",
        sql: include_str!("../../../migrations/common/0023_generation_daily_aggregates.sql"),
    },
    Migration {
        version: 24,
        name: "request statistics facts and daily aggregates",
        sql: include_str!("../../../migrations/common/0024_request_stats_rollups.sql"),
    },
    Migration {
        version: 25,
        name: "key scoped conversation projections",
        sql: include_str!("../../../migrations/common/0025_conversation_key_clusters.sql"),
    },
    Migration {
        version: 26,
        name: "authorized generation assets",
        sql: include_str!("../../../migrations/common/0026_generation_assets.sql"),
    },
    Migration {
        version: 27,
        name: "CPAMP immutable source digests",
        sql: include_str!("../../../migrations/common/0027_cpamp_source_digests.sql"),
    },
    Migration {
        version: 28,
        name: "session archive unlinked provenance",
        sql: include_str!("../../../migrations/common/0028_session_archive_unlinked.sql"),
    },
    Migration {
        version: 29,
        name: "generation worker submission and staging state",
        sql: include_str!("../../../migrations/common/0029_generation_worker_state.sql"),
    },
    Migration {
        version: 30,
        name: "generation preparation lease index",
        sql: include_str!("../../../migrations/common/0030_generation_preparing_lease.sql"),
    },
    Migration {
        version: 31,
        name: "conversation key isolation repair",
        sql: include_str!("../../../migrations/common/0031_conversation_key_isolation.sql"),
    },
    Migration {
        version: 32,
        name: "unified upstream OAuth lifecycle",
        sql: include_str!("../../../migrations/common/0032_upstream_oauth_lifecycle.sql"),
    },
    Migration {
        version: 33,
        name: "legacy credential global one-to-one mapping",
        sql: include_str!("../../../migrations/common/0033_legacy_credential_one_to_one.sql"),
    },
    Migration {
        version: 34,
        name: "CPA managed OAuth account imports",
        sql: include_str!("../../../migrations/common/0034_cpa_managed_oauth_imports.sql"),
    },
    Migration {
        version: 35,
        name: "durable archive staging attempts",
        sql: include_str!("../../../migrations/common/0035_archive_staging_attempts.sql"),
    },
    Migration {
        version: 36,
        name: "operator-only session archive quarantine",
        sql: include_str!("../../../migrations/common/0036_session_archive_quarantine.sql"),
    },
    Migration {
        version: 37,
        name: "MemeLoop Cloud subscription event audit",
        sql: include_str!("../../../migrations/common/0037_memeloop_cloud_subscription_events.sql"),
    },
    Migration {
        version: 38,
        name: "credential and billing keyset pagination",
        sql: include_str!("../../../migrations/common/0038_credential_billing_pagination.sql"),
    },
    Migration {
        version: 39,
        name: "observability currency snapshots and selective filters",
        sql: include_str!("../../../migrations/common/0039_observability_currency_and_filters.sql"),
    },
    Migration {
        version: 40,
        name: "generation cancellation claim index",
        sql: include_str!("../../../migrations/common/0040_generation_cancellation.sql"),
    },
    Migration {
        version: 41,
        name: "tenant-scoped plugin configurations",
        sql: include_str!("../../../migrations/common/0041_plugin_configurations.sql"),
    },
    Migration {
        version: 42,
        name: "bounded control list pagination indexes",
        sql: include_str!("../../../migrations/common/0042_control_list_pagination.sql"),
    },
    Migration {
        version: 43,
        name: "tenant-scoped routing groups and grants",
        sql: concat!(
            include_str!("../../../migrations/sqlite/0043_drop_model_route_legacy_unique.sql"),
            include_str!("../../../migrations/common/0043_routing_groups.sql")
        ),
    },
    Migration {
        version: 44,
        name: "atomic upstream model catalogs",
        sql: include_str!("../../../migrations/common/0044_upstream_model_catalog.sql"),
    },
    Migration {
        version: 45,
        name: "durable OAuth login sessions",
        sql: include_str!("../../../migrations/common/0045_oauth_login_sessions.sql"),
    },
    Migration {
        version: 46,
        name: "route model catalog policy",
        sql: include_str!("../../../migrations/common/0046_route_catalog_policy.sql"),
    },
    Migration {
        version: 47,
        name: "immutable generation route snapshots",
        sql: include_str!("../../../migrations/common/0047_generation_route_snapshot.sql"),
    },
    Migration {
        version: 48,
        name: "routing grant relation revisions",
        sql: include_str!("../../../migrations/common/0048_routing_grant_relation_revisions.sql"),
    },
    Migration {
        version: 49,
        name: "MemeLoop Cloud event query indexes",
        sql: include_str!("../../../migrations/common/0049_memeloop_cloud_event_queries.sql"),
    },
    Migration {
        version: 50,
        name: "generation usage modality and billing dimensions",
        sql: include_str!("../../../migrations/common/0050_generation_usage_dimensions.sql"),
    },
    Migration {
        version: 51,
        name: "logical session usage rollups",
        sql: include_str!("../../../migrations/common/0051_session_usage_rollups.sql"),
    },
    Migration {
        version: 52,
        name: "retire legacy allowed model policies",
        sql: include_str!("../../../migrations/sqlite/0052_retire_allowed_models.sql"),
    },
    Migration {
        version: 53,
        name: "distinct durable OAuth flow kinds",
        sql: include_str!("../../../migrations/sqlite/0053_oauth_flow_kinds.sql"),
    },
    Migration {
        version: 54,
        name: "complete logical session usage dimensions",
        sql: include_str!("../../../migrations/common/0054_complete_session_usage_dimensions.sql"),
    },
    Migration {
        version: 55,
        name: "semantic execution metadata",
        sql: include_str!("../../../migrations/common/0055_semantic_execution_metadata.sql"),
    },
    Migration {
        version: 56,
        name: "session archive stable snapshot schema v2",
        sql: include_str!("../../../migrations/common/0056_session_archive_snapshot_v2.sql"),
    },
    Migration {
        version: 57,
        name: "immutable session archive quarantine versions",
        sql: include_str!(
            "../../../migrations/common/0057_session_archive_quarantine_versions.sql"
        ),
    },
    Migration {
        version: 58,
        name: "session archive snapshot staging",
        sql: include_str!("../../../migrations/common/0058_session_archive_snapshot_staging.sql"),
    },
    Migration {
        version: 59,
        name: "global model-filtered request history indexes",
        sql: include_str!("../../../migrations/sqlite/0059_global_request_model_indexes.sql"),
    },
    Migration {
        version: 60,
        name: "normalize imported key credentials",
        sql: include_str!("../../../migrations/sqlite/0060_normalize_key_credentials.sql"),
    },
    Migration {
        version: 61,
        name: "metered unlimited usage projection outbox",
        sql: include_str!("../../../migrations/common/0061_metered_unlimited_usage.sql"),
    },
    Migration {
        version: 62,
        name: "durable conversation projection outbox",
        sql: include_str!("../../../migrations/common/0062_conversation_projection_outbox.sql"),
    },
    Migration {
        version: 63,
        name: "metered usage projection leases",
        sql: include_str!("../../../migrations/common/0063_metered_usage_projection_leases.sql"),
    },
    Migration {
        version: 64,
        name: "upstream account health circuit breaker",
        sql: include_str!("../../../migrations/common/0064_upstream_account_health.sql"),
    },
    Migration {
        version: 65,
        name: "model route create idempotency claims",
        sql: include_str!("../../../migrations/common/0065_model_route_create_idempotency.sql"),
    },
    Migration {
        version: 66,
        name: "fenced upstream account health probes",
        sql: include_str!("../../../migrations/common/0066_upstream_probe_lease_fence.sql"),
    },
    Migration {
        version: 67,
        name: "explicit tenant lifecycle and audit",
        sql: include_str!("../../../migrations/common/0067_tenant_lifecycle.sql"),
    },
    Migration {
        version: 68,
        name: "bounded monitoring snapshot outcome indexes",
        sql: include_str!(
            "../../../migrations/common/0068_monitoring_snapshot_outcome_indexes.sql"
        ),
    },
    Migration {
        version: 69,
        name: "deleted upstream account audit snapshots",
        sql: include_str!("../../../migrations/common/0069_deleted_upstream_account_snapshots.sql"),
    },
    Migration {
        version: 70,
        name: "durable client credential recovery envelopes",
        sql: include_str!("../../../migrations/common/0070_key_credential_recovery.sql"),
    },
    Migration {
        version: 71,
        name: "bounded encrypted response archive spool",
        sql: include_str!("../../../migrations/common/0071_response_archive_spool.sql"),
    },
    Migration {
        version: 72,
        name: "durable upstream quota reset operations",
        sql: include_str!("../../../migrations/common/0072_upstream_quota_reset_operations.sql"),
    },
    Migration {
        version: 73,
        name: "control list covering indexes",
        sql: include_str!("../../../migrations/common/0073_control_list_covering_indexes.sql"),
    },
    Migration {
        version: 74,
        name: "idempotent audited upstream quota reset confirmation",
        sql: include_str!(
            "../../../migrations/common/0074_upstream_quota_reset_idempotency_audit.sql"
        ),
    },
    Migration {
        version: 75,
        name: "audited upstream transport proxy rotation",
        sql: include_str!("../../../migrations/common/0075_upstream_transport_proxy_audit.sql"),
    },
    Migration {
        version: 76,
        name: "global request event cursor index",
        sql: include_str!("../../../migrations/sqlite/0076_request_event_global_cursor.sql"),
    },
    Migration {
        version: 77,
        name: "bounded latest request per logical session",
        sql: include_str!("../../../migrations/common/0077_request_session_latest.sql"),
    },
    Migration {
        version: 78,
        name: "native OAuth import cohorts",
        sql: include_str!("../../../migrations/common/0078_native_oauth_import_cohorts.sql"),
    },
    Migration {
        version: 79,
        name: "bounded client credential recovery access",
        sql: include_str!(
            "../../../migrations/common/0079_key_credential_recovery_access_limits.sql"
        ),
    },
    Migration {
        version: 80,
        name: "durable request archive spool",
        sql: include_str!("../../../migrations/common/0080_request_archive_spool.sql"),
    },
    Migration {
        version: 81,
        name: "durable OAuth refresh dispatch boundary",
        sql: include_str!("../../../migrations/common/0081_oauth_refresh_request_started.sql"),
    },
    Migration {
        version: 82,
        name: "bounded conversation candidate lookups",
        sql: include_str!("../../../migrations/common/0082_conversation_candidate_indexes.sql"),
    },
    Migration {
        version: 83,
        name: "global application plugin revision authority",
        sql: include_str!("../../../migrations/common/0083_application_plugin_revisions.sql"),
    },
    Migration {
        version: 84,
        name: "copyable credential plaintext",
        sql: include_str!("../../../migrations/common/0084_copyable_credential_plaintext.sql"),
    },
    Migration {
        version: 85,
        name: "model route archive",
        sql: include_str!("../../../migrations/common/0085_model_route_archive.sql"),
    },
    Migration {
        version: 86,
        name: "immutable account settlement feed",
        sql: include_str!("../../../migrations/common/0086_account_settlement_feed.sql"),
    },
    Migration {
        version: 87,
        name: "audited generation quarantine reconciliation",
        sql: include_str!("../../../migrations/common/0087_generation_quarantine_resolutions.sql"),
    },
    Migration {
        version: 88,
        name: "group routing strategy",
        sql: include_str!("../../../migrations/common/0088_group_routing_strategy.sql"),
    },
    Migration {
        version: 89,
        name: "request output timing",
        sql: include_str!("../../../migrations/common/0089_request_output_timing.sql"),
    },
    Migration {
        version: 90,
        name: "durable media group routing and submission fence",
        sql: include_str!("../../../migrations/common/0090_media_group_routing.sql"),
    },
    Migration {
        version: 91,
        name: "standard authorization code OAuth",
        sql: include_str!("../../../migrations/sqlite/0091_authorization_code_oauth.sql"),
    },
    Migration {
        version: 92,
        name: "plugin installation tasks and actor audit",
        sql: include_str!("../../../migrations/common/0092_plugin_installation_audit.sql"),
    },
    Migration {
        version: 93,
        name: "request usage provenance",
        sql: include_str!("../../../migrations/common/0093_request_usage_basis.sql"),
    },
    Migration {
        version: 94,
        name: "client credential lifecycle and creation source",
        sql: include_str!("../../../migrations/common/0094_client_credential_lifecycle.sql"),
    },
    Migration {
        version: 95,
        name: "attributed settlement adjustments",
        sql: include_str!("../../../migrations/common/0095_settlement_adjustments.sql"),
    },
    Migration {
        version: 96,
        name: "native Kimi device OAuth sessions",
        sql: include_str!("../../../migrations/sqlite/0096_kimi_device_oauth.sql"),
    },
    Migration {
        version: 97,
        name: "native OAuth single-account source bindings",
        sql: include_str!("../../../migrations/common/0097_native_oauth_source_bindings.sql"),
    },
    Migration {
        version: 98,
        name: "shared account quota observations",
        sql: include_str!("../../../migrations/common/0098_shared_quota_observations.sql"),
    },
    Migration {
        version: 99,
        name: "request generation usage units",
        sql: include_str!("../../../migrations/common/0099_request_generation_units.sql"),
    },
    Migration {
        version: 100,
        name: "quota reset accepted settlement",
        sql: include_str!("../../../migrations/common/0100_quota_reset_settlement.sql"),
    },
    Migration {
        version: 101,
        name: "unresolved explicit conversation parents",
        sql: include_str!(
            "../../../migrations/common/0101_conversation_unresolved_explicit_parents.sql"
        ),
    },
    Migration {
        version: 102,
        name: "request session routing terminals",
        sql: include_str!("../../../migrations/common/0102_request_session_routing_terminal.sql"),
    },
    Migration {
        version: 103,
        name: "persistent upstream transient health signals",
        sql: include_str!("../../../migrations/common/0103_upstream_transient_health_signals.sql"),
    },
    Migration {
        version: 104,
        name: "bounded transient health signal windows",
        sql: include_str!("../../../migrations/common/0104_transient_health_signal_windows.sql"),
    },
    Migration {
        version: 105,
        name: "OpenAI Audio metered request accounting",
        sql: include_str!("../../../migrations/common/0105_openai_audio_metered_requests.sql"),
    },
    Migration {
        version: 106,
        name: "durable archive capacity reservations",
        sql: include_str!("../../../migrations/common/0106_archive_budget_reservations.sql"),
    },
    Migration {
        version: 107,
        name: "audited historical request cost projection corrections",
        sql: include_str!(
            "../../../migrations/common/0107_request_cost_projection_corrections.sql"
        ),
    },
    Migration {
        version: 108,
        name: "gateway failure-domain connection health",
        sql: include_str!("../../../migrations/common/0108_gateway_failure_domain_health.sql"),
    },
    Migration {
        version: 109,
        name: "explicit disabled upstream catalog models",
        sql: include_str!("../../../migrations/common/0109_upstream_model_catalog_disabled.sql"),
    },
    Migration {
        version: 110,
        name: "direct credential copy",
        sql: include_str!("../../../migrations/common/0110_direct_credential_copy.sql"),
    },
    Migration {
        version: 111,
        name: "managed model route ownership",
        sql: include_str!("../../../migrations/common/0111_managed_model_routes.sql"),
    },
    Migration {
        version: 112,
        name: "request archive gap evidence",
        sql: include_str!("../../../migrations/common/0112_request_archive_gap_evidence.sql"),
    },
    Migration {
        version: 113,
        name: "durable plugin service data snapshots",
        sql: include_str!("../../../migrations/common/0113_plugin_service_data_snapshots.sql"),
    },
    Migration {
        version: 115,
        name: "recorded request terminal cause",
        sql: include_str!("../../../migrations/common/0115_request_terminal_cause_code.sql"),
    },
    Migration {
        version: 116,
        name: "sticky account transport proxy selections",
        sql: include_str!("../../../migrations/common/0116_transport_proxy_groups.sql"),
    },
    Migration {
        version: 117,
        name: "managed transport proxy groups",
        sql: include_str!("../../../migrations/common/0117_transport_proxy_management.sql"),
    },
    Migration {
        version: 118,
        name: "durable terminal projection and observability prune boundary",
        sql: include_str!("../../../migrations/common/0118_terminal_projection_outbox.sql"),
    },
    Migration {
        version: 119,
        name: "request upstream model snapshot",
        sql: include_str!("../../../migrations/common/0119_request_upstream_model_snapshot.sql"),
    },
    Migration {
        version: 120,
        name: "non-secret OAuth refresh diagnostics",
        sql: include_str!("../../../migrations/common/0120_upstream_oauth_refresh_diagnostic.sql"),
    },
    Migration {
        version: 121,
        name: "owned durable conversation semantic payload",
        sql: include_str!("../../../migrations/common/0121_conversation_semantic_payload.sql"),
    },
    Migration {
        version: 122,
        name: "observed Portal cache analytics coverage",
        sql: include_str!("../../../migrations/common/0122_portal_cache_coverage.sql"),
    },
    Migration {
        version: 123,
        name: "operator upstream account notes",
        sql: include_str!("../../../migrations/common/0123_upstream_account_notes.sql"),
    },
    Migration {
        version: 124,
        name: "request selected egress attempt payload estimates",
        sql: include_str!("../../../migrations/common/0124_request_egress_attempts.sql"),
    },
    Migration {
        version: 125,
        name: "ordinary proxy request owner lease",
        sql: include_str!("../../../migrations/common/0125_proxy_request_owner_lease.sql"),
    },
    Migration {
        version: 126,
        name: "dynamic group custom model catalog policy",
        sql: include_str!("../../../migrations/common/0126_group_custom_catalog_policy.sql"),
    },
    Migration {
        version: 127,
        name: "verified conversation prefix reference conversion",
        sql: include_str!("../../../migrations/common/0127_conversation_prefix_storage.sql"),
    },
    Migration {
        version: 128,
        name: "admitted proxy settlement recovery authority",
        sql: include_str!("../../../migrations/common/0128_pending_proxy_settlements.sql"),
    },
    Migration {
        version: 129,
        name: "encrypted installer network preferences and frozen operations",
        sql: include_str!("../../../migrations/common/0129_plugin_installer_network.sql"),
    },
    Migration {
        version: 130,
        name: "frozen browser plugin release resolutions",
        sql: include_str!("../../../migrations/common/0130_plugin_release_resolutions.sql"),
    },
    Migration {
        version: 131,
        name: "bounded generated session titles",
        sql: include_str!("../../../migrations/common/0131_session_generated_titles.sql"),
    },
    Migration {
        version: 132,
        name: "deferred session final response reading",
        sql: include_str!("../../../migrations/common/0132_session_response_summaries.sql"),
    },
    Migration {
        version: 133,
        name: "proxy operational completion independent of financial settlement",
        sql: include_str!("../../../migrations/common/0133_proxy_operational_terminals.sql"),
    },
    Migration {
        version: 134,
        name: "optional credential rate window ownership",
        sql: include_str!("../../../migrations/common/0134_optional_rate_limits.sql"),
    },
    Migration {
        version: 135,
        name: "independent transport proxy reachability probe",
        sql: include_str!("../../../migrations/common/0135_transport_proxy_probe.sql"),
    },
    Migration {
        version: 136,
        name: "independent upstream service and proxy probe results",
        sql: include_str!("../../../migrations/common/0136_independent_service_probes.sql"),
    },
    Migration {
        version: 137,
        name: "recorded in-flight proxy request stage",
        sql: include_str!("../../../migrations/common/0137_request_in_flight_stage.sql"),
    },
    Migration {
        version: 138,
        name: "会话正文归档 media purpose",
        sql: include_str!("../../../migrations/sqlite/0138_conversation_media_archive.sql"),
    },
    Migration {
        version: 139,
        name: "archive spool plain byte count follows the chunk ceiling",
        sql: include_str!("../../../migrations/sqlite/0139_archive_spool_plain_byte_count.sql"),
    },
    Migration {
        version: 140,
        name: "request list newest-page scan indexes",
        sql: include_str!("../../../migrations/common/0140_request_list_scan_indexes.sql"),
    },
    Migration {
        version: 141,
        name: "usage analysis compaction probe index",
        sql: include_str!(
            "../../../migrations/common/0141_usage_analysis_compaction_probe_index.sql"
        ),
    },
    Migration {
        version: 143,
        name: "archive spool storage accounting and ready indexes",
        sql: concat!(
            include_str!("../../../migrations/sqlite/0143_archive_spool_storage_accounting.sql"),
            "\n",
            include_str!("../../../migrations/common/0143_archive_spool_ready_indexes.sql"),
        ),
    },
    Migration {
        version: 144,
        name: "retire unused failover deadline config",
        sql: include_str!("../../../migrations/sqlite/0144_retire_failover_deadline.sql"),
    },
    Migration {
        version: 145,
        name: "request history export queue",
        sql: concat!(
            include_str!("../../../migrations/common/0145_request_history_export.sql"),
            "\n",
            include_str!("../../../migrations/sqlite/0145_request_history_export.sql"),
        ),
    },
    Migration {
        version: 146,
        name: "live request owner lease observation index",
        sql: include_str!("../../../migrations/common/0146_request_live_owner_index.sql"),
    },
    Migration {
        version: 147,
        name: "session task relationships and explicit names",
        sql: include_str!("../../../migrations/common/0147_session_task_relationships.sql"),
    },
    Migration {
        version: 148,
        name: "account-scoped plugin background action authority",
        sql: include_str!("../../../migrations/common/0148_plugin_background_actions.sql"),
    },
    Migration {
        version: 149,
        name: "scoped supplier availability and independent probe provenance",
        sql: include_str!("../../../migrations/common/0149_scoped_supplier_availability.sql"),
    },
    Migration {
        version: 150,
        name: "first class network proxies",
        sql: include_str!("../../../migrations/common/0150_network_proxies.sql"),
    },
    Migration {
        version: 151,
        name: "transport proxy member indices without four member limit",
        sql: include_str!("../../../migrations/common/0151_transport_proxy_member_indices.sql"),
    },
    Migration {
        version: 152,
        name: "group allocation usage projection",
        sql: include_str!("../../../migrations/common/0152_group_allocation_usage.sql"),
    },
    Migration {
        version: 153,
        name: "semantic payload immutable object references",
        sql: include_str!("../../../migrations/sqlite/0153_semantic_payload_object_reference.sql"),
    },
    Migration {
        version: 154,
        name: "allocation history export coverage",
        sql: include_str!("../../../migrations/common/0154_allocation_history_coverage.sql"),
    },
    Migration {
        version: 155,
        name: "archive staging durable backend identity",
        sql: include_str!("../../../migrations/common/0155_archive_staging_backend_identity.sql"),
    },
    Migration {
        version: 156,
        name: "immutable history delivery envelope",
        sql: include_str!("../../../migrations/common/0156_immutable_history_outbox.sql"),
    },
    Migration {
        version: 157,
        name: "compact history identity and delivery receipts",
        sql: include_str!("../../../migrations/common/0157_history_identity_receipts.sql"),
    },
    Migration {
        version: 158,
        name: "history delivery watermark fence",
        sql: include_str!("../../../migrations/common/0158_history_delivery_ceiling.sql"),
    },
    Migration {
        version: 159,
        name: "consistent history baseline receipts",
        sql: include_str!("../../../migrations/common/0159_history_baseline_receipts.sql"),
    },
    Migration {
        version: 160,
        name: "history_activation_horizon",
        sql: include_str!("../../../migrations/common/0160_history_activation_horizon.sql"),
    },
    Migration {
        version: 161,
        name: "supplier_quota_capacity_scope",
        sql: include_str!("../../../migrations/common/0161_supplier_quota_capacity_scope.sql"),
    },
    Migration {
        version: 162,
        name: "orphan_settled_request_candidates",
        sql: include_str!("../../../migrations/common/0162_orphan_settled_request_candidates.sql"),
    },
    Migration {
        version: 163,
        name: "history_event_backfill_cursor",
        sql: include_str!("../../../migrations/common/0163_history_event_backfill_cursor.sql"),
    },
    Migration {
        version: 164,
        name: "proxy_started_obligation",
        sql: include_str!("../../../migrations/common/0164_proxy_started_obligation.sql"),
    },
    Migration {
        version: 165,
        name: "history_watermark_proof",
        sql: include_str!("../../../migrations/common/0165_history_watermark_proof.sql"),
    },
    Migration {
        version: 166,
        name: "oauth_rejected_generation",
        sql: include_str!("../../../migrations/common/0166_oauth_rejected_generation.sql"),
    },
    Migration {
        version: 167,
        name: "key_overload_routing_signal",
        sql: include_str!("../../../migrations/common/0167_key_overload_routing_signal.sql"),
    },
    Migration {
        version: 168,
        name: "exact_import_receipt",
        sql: include_str!("../../../migrations/sqlite/0168_exact_import_receipt.sql"),
    },
    EXISTING_SESSION_ANCHOR,
    Migration {
        version: 170,
        name: "operator_identity_links",
        sql: include_str!("../../../migrations/common/0170_operator_identity_links.sql"),
    },
    Migration {
        version: 171,
        name: "operator_browser_sessions",
        sql: include_str!("../../../migrations/common/0171_operator_browser_sessions.sql"),
    },
    Migration {
        version: 172,
        name: "operator_human_grants",
        sql: include_str!("../../../migrations/common/0172_operator_human_grants.sql"),
    },
    Migration {
        version: 173,
        name: "request locator window index",
        sql: include_str!("../../../migrations/common/0173_request_locator_window.sql"),
    },
    Migration {
        version: 174,
        name: "deferred request event receipts",
        sql: concat!(
            include_str!("../../../migrations/common/0174_deferred_request_events.sql"),
            include_str!("../../../migrations/sqlite/0174_deferred_request_events_guard.sql"),
        ),
    },
    Migration {
        version: 175,
        name: "deferred archive event receipts",
        sql: concat!(
            include_str!("../../../migrations/common/0175_deferred_archive_events.sql"),
            include_str!("../../../migrations/sqlite/0175_deferred_archive_events_guard.sql"),
        ),
    },
    HISTORICAL_STAGING_RETIREMENT,
    MODEL_ROUTE_CONTEXT_WINDOW,
    UPSTREAM_QUOTA_HISTORY,
];

const UPSTREAM_QUOTA_HISTORY: Migration = Migration {
    version: 178,
    name: "upstream_quota_history",
    sql: include_str!("../../../migrations/common/0178_upstream_quota_history.sql"),
};

const EXISTING_SESSION_ANCHOR: Migration = Migration {
    version: 169,
    name: "existing_session_archive_anchor",
    sql: include_str!("../../../migrations/common/0169_existing_session_archive_anchor.sql"),
};

const HISTORICAL_STAGING_RETIREMENT: Migration = Migration {
    version: 176,
    name: "historical_staging_retirement",
    sql: include_str!("../../../migrations/common/0176_historical_staging_retirement.sql"),
};

const MODEL_ROUTE_CONTEXT_WINDOW: Migration = Migration {
    version: 177,
    name: "model_route_context_window",
    sql: include_str!("../../../migrations/common/0177_model_route_context_window.sql"),
};

pub(crate) const POSTGRES_MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "initial partitioned schema",
        sql: include_str!("../../../migrations/postgres/0001_initial.sql"),
    },
    Migration {
        version: 2,
        name: "high volume query indexes",
        sql: include_str!("../../../migrations/postgres/0002_query_indexes.sql"),
    },
    Migration {
        version: 3,
        name: "scoped service credentials",
        sql: include_str!("../../../migrations/common/0003_service_tokens.sql"),
    },
    Migration {
        version: 4,
        name: "partitioned request event stream",
        sql: include_str!("../../../migrations/postgres/0004_request_events.sql"),
    },
    Migration {
        version: 5,
        name: "asynchronous generation jobs",
        sql: include_str!("../../../migrations/postgres/0005_generation_jobs.sql"),
    },
    Migration {
        version: 6,
        name: "idempotent key provisioning",
        sql: include_str!("../../../migrations/postgres/0006_key_provisioning.sql"),
    },
    Migration {
        version: 7,
        name: "idempotent grant reversals",
        sql: include_str!("../../../migrations/postgres/0007_grant_reversals.sql"),
    },
    Migration {
        version: 8,
        name: "bounded plugin KV",
        sql: include_str!("../../../migrations/postgres/0008_plugin_kv.sql"),
    },
    Migration {
        version: 9,
        name: "structured conversation hints",
        sql: include_str!("../../../migrations/postgres/0009_structured_conversation_hints.sql"),
    },
    Migration {
        version: 10,
        name: "operator aggregate indexes",
        sql: include_str!("../../../migrations/postgres/0010_operator_aggregate_indexes.sql"),
    },
    Migration {
        version: 11,
        name: "legacy key credentials",
        sql: include_str!("../../../migrations/postgres/0011_legacy_key_credentials.sql"),
    },
    Migration {
        version: 12,
        name: "tenant scoped idempotency",
        sql: include_str!("../../../migrations/postgres/0012_tenant_idempotency.sql"),
    },
    Migration {
        version: 13,
        name: "generation price snapshots",
        sql: include_str!("../../../migrations/common/0013_generation_price_snapshot.sql"),
    },
    Migration {
        version: 14,
        name: "idempotent credential rotation",
        sql: include_str!("../../../migrations/common/0014_credential_rotation_idempotency.sql"),
    },
    Migration {
        version: 15,
        name: "idempotent generation jobs",
        sql: include_str!("../../../migrations/common/0015_generation_job_idempotency.sql"),
    },
    Migration {
        version: 16,
        name: "conversation upstream response ids",
        sql: include_str!("../../../migrations/common/0016_conversation_upstream_response_ids.sql"),
    },
    Migration {
        version: 17,
        name: "subscription entitlement reconciliation",
        sql: include_str!("../../../migrations/common/0017_subscription_entitlements.sql"),
    },
    Migration {
        version: 18,
        name: "model price service and cache tiers",
        sql: include_str!("../../../migrations/common/0018_model_price_tiers.sql"),
    },
    Migration {
        version: 19,
        name: "session archive import provenance",
        sql: include_str!("../../../migrations/common/0019_session_archive_import.sql"),
    },
    Migration {
        version: 20,
        name: "bounded observability query indexes",
        sql: include_str!("../../../migrations/postgres/0020_observability_indexes.sql"),
    },
    Migration {
        version: 21,
        name: "global request and event locators",
        sql: include_str!("../../../migrations/common/0021_request_locators.sql"),
    },
    Migration {
        version: 22,
        name: "transactional budget rollups",
        sql: include_str!("../../../migrations/common/0022_budget_rollups.sql"),
    },
    Migration {
        version: 23,
        name: "generation daily aggregates",
        sql: include_str!("../../../migrations/common/0023_generation_daily_aggregates.sql"),
    },
    Migration {
        version: 24,
        name: "request statistics facts and daily aggregates",
        sql: concat!(
            include_str!("../../../migrations/common/0024_request_stats_rollups.sql"),
            include_str!("../../../migrations/postgres/0024_history_cursor_indexes.sql")
        ),
    },
    Migration {
        version: 25,
        name: "key scoped conversation projections",
        sql: include_str!("../../../migrations/common/0025_conversation_key_clusters.sql"),
    },
    Migration {
        version: 26,
        name: "authorized generation assets",
        sql: include_str!("../../../migrations/common/0026_generation_assets.sql"),
    },
    Migration {
        version: 27,
        name: "CPAMP immutable source digests",
        sql: include_str!("../../../migrations/common/0027_cpamp_source_digests.sql"),
    },
    Migration {
        version: 28,
        name: "session archive unlinked provenance",
        sql: include_str!("../../../migrations/common/0028_session_archive_unlinked.sql"),
    },
    Migration {
        version: 29,
        name: "generation worker submission and staging state",
        sql: include_str!("../../../migrations/common/0029_generation_worker_state.sql"),
    },
    Migration {
        version: 30,
        name: "generation preparation lease index",
        sql: include_str!("../../../migrations/common/0030_generation_preparing_lease.sql"),
    },
    Migration {
        version: 31,
        name: "conversation key isolation repair",
        sql: include_str!("../../../migrations/common/0031_conversation_key_isolation.sql"),
    },
    Migration {
        version: 32,
        name: "unified upstream OAuth lifecycle",
        sql: include_str!("../../../migrations/common/0032_upstream_oauth_lifecycle.sql"),
    },
    Migration {
        version: 33,
        name: "legacy credential global one-to-one mapping",
        sql: include_str!("../../../migrations/common/0033_legacy_credential_one_to_one.sql"),
    },
    Migration {
        version: 34,
        name: "CPA managed OAuth account imports",
        sql: include_str!("../../../migrations/common/0034_cpa_managed_oauth_imports.sql"),
    },
    Migration {
        version: 35,
        name: "durable archive staging attempts",
        sql: include_str!("../../../migrations/common/0035_archive_staging_attempts.sql"),
    },
    Migration {
        version: 36,
        name: "operator-only session archive quarantine",
        sql: include_str!("../../../migrations/common/0036_session_archive_quarantine.sql"),
    },
    Migration {
        version: 37,
        name: "MemeLoop Cloud subscription event audit",
        sql: include_str!("../../../migrations/common/0037_memeloop_cloud_subscription_events.sql"),
    },
    Migration {
        version: 38,
        name: "credential and billing keyset pagination",
        sql: include_str!("../../../migrations/common/0038_credential_billing_pagination.sql"),
    },
    Migration {
        version: 39,
        name: "observability currency snapshots and selective filters",
        sql: include_str!("../../../migrations/common/0039_observability_currency_and_filters.sql"),
    },
    Migration {
        version: 40,
        name: "generation cancellation claim index",
        sql: include_str!("../../../migrations/common/0040_generation_cancellation.sql"),
    },
    Migration {
        version: 41,
        name: "tenant-scoped plugin configurations",
        sql: include_str!("../../../migrations/common/0041_plugin_configurations.sql"),
    },
    Migration {
        version: 42,
        name: "bounded control list pagination indexes",
        sql: include_str!("../../../migrations/common/0042_control_list_pagination.sql"),
    },
    Migration {
        version: 43,
        name: "tenant-scoped routing groups and grants",
        sql: concat!(
            include_str!("../../../migrations/postgres/0043_drop_model_route_legacy_unique.sql"),
            include_str!("../../../migrations/common/0043_routing_groups.sql")
        ),
    },
    Migration {
        version: 44,
        name: "atomic upstream model catalogs",
        sql: include_str!("../../../migrations/common/0044_upstream_model_catalog.sql"),
    },
    Migration {
        version: 45,
        name: "durable OAuth login sessions",
        sql: include_str!("../../../migrations/common/0045_oauth_login_sessions.sql"),
    },
    Migration {
        version: 46,
        name: "route model catalog policy",
        sql: include_str!("../../../migrations/common/0046_route_catalog_policy.sql"),
    },
    Migration {
        version: 47,
        name: "immutable generation route snapshots",
        sql: include_str!("../../../migrations/common/0047_generation_route_snapshot.sql"),
    },
    Migration {
        version: 48,
        name: "routing grant relation revisions",
        sql: include_str!("../../../migrations/common/0048_routing_grant_relation_revisions.sql"),
    },
    Migration {
        version: 49,
        name: "MemeLoop Cloud event query indexes",
        sql: include_str!("../../../migrations/common/0049_memeloop_cloud_event_queries.sql"),
    },
    Migration {
        version: 50,
        name: "generation usage modality and billing dimensions",
        sql: include_str!("../../../migrations/common/0050_generation_usage_dimensions.sql"),
    },
    Migration {
        version: 51,
        name: "logical session usage rollups",
        sql: include_str!("../../../migrations/common/0051_session_usage_rollups.sql"),
    },
    Migration {
        version: 52,
        name: "retire legacy allowed model policies",
        sql: include_str!("../../../migrations/postgres/0052_retire_allowed_models.sql"),
    },
    Migration {
        version: 53,
        name: "distinct durable OAuth flow kinds",
        sql: include_str!("../../../migrations/postgres/0053_oauth_flow_kinds.sql"),
    },
    Migration {
        version: 54,
        name: "complete logical session usage dimensions",
        sql: include_str!("../../../migrations/common/0054_complete_session_usage_dimensions.sql"),
    },
    Migration {
        version: 55,
        name: "semantic execution metadata",
        sql: include_str!("../../../migrations/common/0055_semantic_execution_metadata.sql"),
    },
    Migration {
        version: 56,
        name: "session archive stable snapshot schema v2",
        sql: include_str!("../../../migrations/common/0056_session_archive_snapshot_v2.sql"),
    },
    Migration {
        version: 57,
        name: "immutable session archive quarantine versions",
        sql: include_str!(
            "../../../migrations/common/0057_session_archive_quarantine_versions.sql"
        ),
    },
    Migration {
        version: 58,
        name: "session archive snapshot staging",
        sql: include_str!("../../../migrations/common/0058_session_archive_snapshot_staging.sql"),
    },
    Migration {
        version: 59,
        name: "global model-filtered request history indexes",
        sql: include_str!("../../../migrations/postgres/0059_global_request_model_indexes.sql"),
    },
    Migration {
        version: 60,
        name: "normalize imported key credentials",
        sql: include_str!("../../../migrations/postgres/0060_normalize_key_credentials.sql"),
    },
    Migration {
        version: 61,
        name: "metered unlimited usage projection outbox",
        sql: include_str!("../../../migrations/common/0061_metered_unlimited_usage.sql"),
    },
    Migration {
        version: 62,
        name: "durable conversation projection outbox",
        sql: include_str!("../../../migrations/common/0062_conversation_projection_outbox.sql"),
    },
    Migration {
        version: 63,
        name: "metered usage projection leases",
        sql: include_str!("../../../migrations/common/0063_metered_usage_projection_leases.sql"),
    },
    Migration {
        version: 64,
        name: "upstream account health circuit breaker",
        sql: include_str!("../../../migrations/common/0064_upstream_account_health.sql"),
    },
    Migration {
        version: 65,
        name: "model route create idempotency claims",
        sql: include_str!("../../../migrations/common/0065_model_route_create_idempotency.sql"),
    },
    Migration {
        version: 66,
        name: "fenced upstream account health probes",
        sql: include_str!("../../../migrations/common/0066_upstream_probe_lease_fence.sql"),
    },
    Migration {
        version: 67,
        name: "explicit tenant lifecycle and audit",
        sql: include_str!("../../../migrations/common/0067_tenant_lifecycle.sql"),
    },
    Migration {
        version: 68,
        name: "bounded monitoring snapshot outcome indexes",
        sql: include_str!(
            "../../../migrations/common/0068_monitoring_snapshot_outcome_indexes.sql"
        ),
    },
    Migration {
        version: 69,
        name: "deleted upstream account audit snapshots",
        sql: include_str!("../../../migrations/common/0069_deleted_upstream_account_snapshots.sql"),
    },
    Migration {
        version: 70,
        name: "durable client credential recovery envelopes",
        sql: include_str!("../../../migrations/common/0070_key_credential_recovery.sql"),
    },
    Migration {
        version: 71,
        name: "bounded encrypted response archive spool",
        sql: include_str!("../../../migrations/common/0071_response_archive_spool.sql"),
    },
    Migration {
        version: 72,
        name: "durable upstream quota reset operations",
        sql: include_str!("../../../migrations/common/0072_upstream_quota_reset_operations.sql"),
    },
    Migration {
        version: 73,
        name: "control list covering indexes",
        sql: include_str!("../../../migrations/common/0073_control_list_covering_indexes.sql"),
    },
    Migration {
        version: 74,
        name: "idempotent audited upstream quota reset confirmation",
        sql: include_str!(
            "../../../migrations/common/0074_upstream_quota_reset_idempotency_audit.sql"
        ),
    },
    Migration {
        version: 75,
        name: "audited upstream transport proxy rotation",
        sql: include_str!("../../../migrations/common/0075_upstream_transport_proxy_audit.sql"),
    },
    Migration {
        version: 76,
        name: "global request event cursor index",
        sql: include_str!("../../../migrations/postgres/0076_request_event_global_cursor.sql"),
    },
    Migration {
        version: 77,
        name: "bounded latest request per logical session",
        sql: include_str!("../../../migrations/common/0077_request_session_latest.sql"),
    },
    Migration {
        version: 78,
        name: "native OAuth import cohorts",
        sql: include_str!("../../../migrations/common/0078_native_oauth_import_cohorts.sql"),
    },
    Migration {
        version: 79,
        name: "bounded client credential recovery access",
        sql: include_str!(
            "../../../migrations/common/0079_key_credential_recovery_access_limits.sql"
        ),
    },
    Migration {
        version: 80,
        name: "durable request archive spool",
        sql: include_str!("../../../migrations/common/0080_request_archive_spool.sql"),
    },
    Migration {
        version: 81,
        name: "durable OAuth refresh dispatch boundary",
        sql: include_str!("../../../migrations/common/0081_oauth_refresh_request_started.sql"),
    },
    Migration {
        version: 82,
        name: "bounded conversation candidate lookups",
        sql: include_str!("../../../migrations/common/0082_conversation_candidate_indexes.sql"),
    },
    Migration {
        version: 83,
        name: "global application plugin revision authority",
        sql: include_str!("../../../migrations/common/0083_application_plugin_revisions.sql"),
    },
    Migration {
        version: 84,
        name: "copyable credential plaintext",
        sql: include_str!("../../../migrations/common/0084_copyable_credential_plaintext.sql"),
    },
    Migration {
        version: 85,
        name: "model route archive",
        sql: include_str!("../../../migrations/common/0085_model_route_archive.sql"),
    },
    Migration {
        version: 86,
        name: "immutable account settlement feed",
        sql: include_str!("../../../migrations/common/0086_account_settlement_feed.sql"),
    },
    Migration {
        version: 87,
        name: "audited generation quarantine reconciliation",
        sql: include_str!("../../../migrations/common/0087_generation_quarantine_resolutions.sql"),
    },
    Migration {
        version: 88,
        name: "group routing strategy",
        sql: include_str!("../../../migrations/common/0088_group_routing_strategy.sql"),
    },
    Migration {
        version: 89,
        name: "request output timing",
        sql: include_str!("../../../migrations/common/0089_request_output_timing.sql"),
    },
    Migration {
        version: 90,
        name: "durable media group routing and submission fence",
        sql: include_str!("../../../migrations/common/0090_media_group_routing.sql"),
    },
    Migration {
        version: 91,
        name: "standard authorization code OAuth",
        sql: include_str!("../../../migrations/postgres/0091_authorization_code_oauth.sql"),
    },
    Migration {
        version: 92,
        name: "plugin installation tasks and actor audit",
        sql: include_str!("../../../migrations/common/0092_plugin_installation_audit.sql"),
    },
    Migration {
        version: 93,
        name: "request usage provenance",
        sql: include_str!("../../../migrations/common/0093_request_usage_basis.sql"),
    },
    Migration {
        version: 94,
        name: "client credential lifecycle and creation source",
        sql: include_str!("../../../migrations/common/0094_client_credential_lifecycle.sql"),
    },
    Migration {
        version: 95,
        name: "attributed settlement adjustments",
        sql: include_str!("../../../migrations/common/0095_settlement_adjustments.sql"),
    },
    Migration {
        version: 96,
        name: "native Kimi device OAuth sessions",
        sql: include_str!("../../../migrations/postgres/0096_kimi_device_oauth.sql"),
    },
    Migration {
        version: 97,
        name: "native OAuth single-account source bindings",
        sql: include_str!("../../../migrations/common/0097_native_oauth_source_bindings.sql"),
    },
    Migration {
        version: 98,
        name: "shared account quota observations",
        sql: include_str!("../../../migrations/common/0098_shared_quota_observations.sql"),
    },
    Migration {
        version: 99,
        name: "request generation usage units",
        sql: include_str!("../../../migrations/common/0099_request_generation_units.sql"),
    },
    Migration {
        version: 100,
        name: "quota reset accepted settlement",
        sql: include_str!("../../../migrations/common/0100_quota_reset_settlement.sql"),
    },
    Migration {
        version: 101,
        name: "unresolved explicit conversation parents",
        sql: include_str!(
            "../../../migrations/common/0101_conversation_unresolved_explicit_parents.sql"
        ),
    },
    Migration {
        version: 102,
        name: "request session routing terminals",
        sql: include_str!("../../../migrations/common/0102_request_session_routing_terminal.sql"),
    },
    Migration {
        version: 103,
        name: "persistent upstream transient health signals",
        sql: include_str!("../../../migrations/common/0103_upstream_transient_health_signals.sql"),
    },
    Migration {
        version: 104,
        name: "bounded transient health signal windows",
        sql: include_str!("../../../migrations/common/0104_transient_health_signal_windows.sql"),
    },
    Migration {
        version: 105,
        name: "OpenAI Audio metered request accounting",
        sql: include_str!("../../../migrations/common/0105_openai_audio_metered_requests.sql"),
    },
    Migration {
        version: 106,
        name: "durable archive capacity reservations",
        sql: include_str!("../../../migrations/common/0106_archive_budget_reservations.sql"),
    },
    Migration {
        version: 107,
        name: "audited historical request cost projection corrections",
        sql: include_str!(
            "../../../migrations/common/0107_request_cost_projection_corrections.sql"
        ),
    },
    Migration {
        version: 108,
        name: "gateway failure-domain connection health",
        sql: include_str!("../../../migrations/common/0108_gateway_failure_domain_health.sql"),
    },
    Migration {
        version: 109,
        name: "explicit disabled upstream catalog models",
        sql: include_str!("../../../migrations/common/0109_upstream_model_catalog_disabled.sql"),
    },
    Migration {
        version: 110,
        name: "direct credential copy",
        sql: include_str!("../../../migrations/common/0110_direct_credential_copy.sql"),
    },
    Migration {
        version: 111,
        name: "managed model route ownership",
        sql: include_str!("../../../migrations/common/0111_managed_model_routes.sql"),
    },
    Migration {
        version: 112,
        name: "request archive gap evidence",
        sql: include_str!("../../../migrations/common/0112_request_archive_gap_evidence.sql"),
    },
    Migration {
        version: 113,
        name: "durable plugin service data snapshots",
        sql: include_str!("../../../migrations/common/0113_plugin_service_data_snapshots.sql"),
    },
    Migration {
        version: 115,
        name: "recorded request terminal cause",
        sql: include_str!("../../../migrations/common/0115_request_terminal_cause_code.sql"),
    },
    Migration {
        version: 116,
        name: "sticky account transport proxy selections",
        sql: include_str!("../../../migrations/common/0116_transport_proxy_groups.sql"),
    },
    Migration {
        version: 117,
        name: "managed transport proxy groups",
        sql: include_str!("../../../migrations/common/0117_transport_proxy_management.sql"),
    },
    Migration {
        version: 118,
        name: "durable terminal projection and observability prune boundary",
        sql: include_str!("../../../migrations/common/0118_terminal_projection_outbox.sql"),
    },
    Migration {
        version: 119,
        name: "request upstream model snapshot",
        sql: include_str!("../../../migrations/common/0119_request_upstream_model_snapshot.sql"),
    },
    Migration {
        version: 120,
        name: "non-secret OAuth refresh diagnostics",
        sql: include_str!("../../../migrations/common/0120_upstream_oauth_refresh_diagnostic.sql"),
    },
    Migration {
        version: 121,
        name: "owned durable conversation semantic payload",
        sql: include_str!("../../../migrations/common/0121_conversation_semantic_payload.sql"),
    },
    Migration {
        version: 122,
        name: "observed Portal cache analytics coverage",
        sql: include_str!("../../../migrations/common/0122_portal_cache_coverage.sql"),
    },
    Migration {
        version: 123,
        name: "operator upstream account notes",
        sql: include_str!("../../../migrations/common/0123_upstream_account_notes.sql"),
    },
    Migration {
        version: 124,
        name: "request selected egress attempt payload estimates",
        sql: include_str!("../../../migrations/common/0124_request_egress_attempts.sql"),
    },
    Migration {
        version: 125,
        name: "ordinary proxy request owner lease",
        sql: include_str!("../../../migrations/common/0125_proxy_request_owner_lease.sql"),
    },
    Migration {
        version: 126,
        name: "dynamic group custom model catalog policy",
        sql: include_str!("../../../migrations/common/0126_group_custom_catalog_policy.sql"),
    },
    Migration {
        version: 127,
        name: "verified conversation prefix reference conversion",
        sql: include_str!("../../../migrations/common/0127_conversation_prefix_storage.sql"),
    },
    Migration {
        version: 128,
        name: "admitted proxy settlement recovery authority",
        sql: include_str!("../../../migrations/common/0128_pending_proxy_settlements.sql"),
    },
    Migration {
        version: 129,
        name: "encrypted installer network preferences and frozen operations",
        sql: include_str!("../../../migrations/common/0129_plugin_installer_network.sql"),
    },
    Migration {
        version: 130,
        name: "frozen browser plugin release resolutions",
        sql: include_str!("../../../migrations/common/0130_plugin_release_resolutions.sql"),
    },
    Migration {
        version: 131,
        name: "bounded generated session titles",
        sql: include_str!("../../../migrations/common/0131_session_generated_titles.sql"),
    },
    Migration {
        version: 132,
        name: "deferred session final response reading",
        sql: include_str!("../../../migrations/common/0132_session_response_summaries.sql"),
    },
    Migration {
        version: 133,
        name: "proxy operational completion independent of financial settlement",
        sql: include_str!("../../../migrations/common/0133_proxy_operational_terminals.sql"),
    },
    Migration {
        version: 134,
        name: "optional credential rate window ownership",
        sql: include_str!("../../../migrations/common/0134_optional_rate_limits.sql"),
    },
    Migration {
        version: 135,
        name: "independent transport proxy reachability probe",
        sql: include_str!("../../../migrations/common/0135_transport_proxy_probe.sql"),
    },
    Migration {
        version: 136,
        name: "independent upstream service and proxy probe results",
        sql: include_str!("../../../migrations/common/0136_independent_service_probes.sql"),
    },
    Migration {
        version: 137,
        name: "recorded in-flight proxy request stage",
        sql: include_str!("../../../migrations/common/0137_request_in_flight_stage.sql"),
    },
    Migration {
        version: 138,
        name: "会话正文归档 media purpose",
        sql: include_str!("../../../migrations/postgres/0138_conversation_media_archive.sql"),
    },
    Migration {
        version: 139,
        name: "archive spool plain byte count follows the chunk ceiling",
        sql: include_str!("../../../migrations/postgres/0139_archive_spool_plain_byte_count.sql"),
    },
    Migration {
        version: 140,
        name: "request list newest-page scan indexes",
        sql: include_str!("../../../migrations/common/0140_request_list_scan_indexes.sql"),
    },
    Migration {
        version: 141,
        name: "usage analysis compaction probe index",
        sql: include_str!(
            "../../../migrations/common/0141_usage_analysis_compaction_probe_index.sql"
        ),
    },
    Migration {
        version: 143,
        name: "archive spool storage accounting and ready indexes",
        sql: concat!(
            include_str!("../../../migrations/postgres/0143_archive_spool_storage_accounting.sql"),
            "\n",
            include_str!("../../../migrations/common/0143_archive_spool_ready_indexes.sql"),
        ),
    },
    Migration {
        version: 144,
        name: "retire unused failover deadline config",
        sql: include_str!("../../../migrations/postgres/0144_retire_failover_deadline.sql"),
    },
    Migration {
        version: 145,
        name: "request history export queue",
        sql: concat!(
            include_str!("../../../migrations/common/0145_request_history_export.sql"),
            "\n",
            include_str!("../../../migrations/postgres/0145_request_history_export.sql"),
        ),
    },
    Migration {
        version: 146,
        name: "live request owner lease observation index",
        sql: include_str!("../../../migrations/common/0146_request_live_owner_index.sql"),
    },
    Migration {
        version: 147,
        name: "session task relationships and explicit names",
        sql: include_str!("../../../migrations/common/0147_session_task_relationships.sql"),
    },
    Migration {
        version: 148,
        name: "account-scoped plugin background action authority",
        sql: include_str!("../../../migrations/common/0148_plugin_background_actions.sql"),
    },
    Migration {
        version: 149,
        name: "scoped supplier availability and independent probe provenance",
        sql: include_str!("../../../migrations/common/0149_scoped_supplier_availability.sql"),
    },
    Migration {
        version: 150,
        name: "first class network proxies",
        sql: include_str!("../../../migrations/common/0150_network_proxies.sql"),
    },
    Migration {
        version: 151,
        name: "transport proxy member indices without four member limit",
        sql: include_str!("../../../migrations/common/0151_transport_proxy_member_indices.sql"),
    },
    Migration {
        version: 152,
        name: "group allocation usage projection",
        sql: include_str!("../../../migrations/common/0152_group_allocation_usage.sql"),
    },
    Migration {
        version: 153,
        name: "semantic payload immutable object references",
        sql: include_str!(
            "../../../migrations/postgres/0153_semantic_payload_object_reference.sql"
        ),
    },
    Migration {
        version: 154,
        name: "allocation history export coverage",
        sql: include_str!("../../../migrations/common/0154_allocation_history_coverage.sql"),
    },
    Migration {
        version: 155,
        name: "archive staging durable backend identity",
        sql: include_str!("../../../migrations/common/0155_archive_staging_backend_identity.sql"),
    },
    Migration {
        version: 156,
        name: "immutable history delivery envelope",
        sql: include_str!("../../../migrations/common/0156_immutable_history_outbox.sql"),
    },
    Migration {
        version: 157,
        name: "compact history identity and delivery receipts",
        sql: include_str!("../../../migrations/common/0157_history_identity_receipts.sql"),
    },
    Migration {
        version: 158,
        name: "history delivery watermark fence",
        sql: include_str!("../../../migrations/common/0158_history_delivery_ceiling.sql"),
    },
    Migration {
        version: 159,
        name: "consistent history baseline receipts",
        sql: include_str!("../../../migrations/common/0159_history_baseline_receipts.sql"),
    },
    Migration {
        version: 160,
        name: "history_activation_horizon",
        sql: include_str!("../../../migrations/common/0160_history_activation_horizon.sql"),
    },
    Migration {
        version: 161,
        name: "supplier_quota_capacity_scope",
        sql: include_str!("../../../migrations/common/0161_supplier_quota_capacity_scope.sql"),
    },
    Migration {
        version: 162,
        name: "orphan_settled_request_candidates",
        sql: include_str!("../../../migrations/common/0162_orphan_settled_request_candidates.sql"),
    },
    Migration {
        version: 163,
        name: "history_event_backfill_cursor",
        sql: include_str!("../../../migrations/common/0163_history_event_backfill_cursor.sql"),
    },
    Migration {
        version: 164,
        name: "proxy_started_obligation",
        sql: include_str!("../../../migrations/common/0164_proxy_started_obligation.sql"),
    },
    Migration {
        version: 165,
        name: "history_watermark_proof",
        sql: include_str!("../../../migrations/common/0165_history_watermark_proof.sql"),
    },
    Migration {
        version: 166,
        name: "oauth_rejected_generation",
        sql: include_str!("../../../migrations/common/0166_oauth_rejected_generation.sql"),
    },
    Migration {
        version: 167,
        name: "key_overload_routing_signal",
        sql: include_str!("../../../migrations/common/0167_key_overload_routing_signal.sql"),
    },
    Migration {
        version: 168,
        name: "exact_import_receipt",
        sql: include_str!("../../../migrations/postgres/0168_exact_import_receipt.sql"),
    },
    EXISTING_SESSION_ANCHOR,
    Migration {
        version: 170,
        name: "operator_identity_links",
        sql: include_str!("../../../migrations/common/0170_operator_identity_links.sql"),
    },
    Migration {
        version: 171,
        name: "operator_browser_sessions",
        sql: include_str!("../../../migrations/common/0171_operator_browser_sessions.sql"),
    },
    Migration {
        version: 172,
        name: "operator_human_grants",
        sql: include_str!("../../../migrations/common/0172_operator_human_grants.sql"),
    },
    Migration {
        version: 173,
        name: "request locator window index",
        sql: include_str!("../../../migrations/common/0173_request_locator_window.sql"),
    },
    Migration {
        version: 174,
        name: "deferred request event receipts",
        sql: concat!(
            include_str!("../../../migrations/common/0174_deferred_request_events.sql"),
            include_str!("../../../migrations/postgres/0174_deferred_request_events_guard.sql"),
        ),
    },
    Migration {
        version: 175,
        name: "deferred archive event receipts",
        sql: concat!(
            include_str!("../../../migrations/common/0175_deferred_archive_events.sql"),
            include_str!("../../../migrations/postgres/0175_deferred_archive_events_guard.sql"),
        ),
    },
    HISTORICAL_STAGING_RETIREMENT,
    MODEL_ROUTE_CONTEXT_WINDOW,
    UPSTREAM_QUOTA_HISTORY,
];

pub(super) use online174::{
    verify as validate_deferred_event_capability,
    verify_sqlite as validate_sqlite_deferred_event_capability,
};

pub(super) use online175::{
    verify as validate_archive_event_capability,
    verify_sqlite as validate_sqlite_archive_event_capability,
};

pub(super) async fn validate_locator_window_capability(
    connection: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    online173::verify(connection).await
}

pub(super) async fn validate_started_capability(
    connection: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    if started_duty::verified(connection).await? {
        return Ok(());
    }
    online164::verify(connection).await
}

fn migration_status(
    migrations: &[Migration],
    applied_versions: &[i64],
    replacement: bool,
) -> DatabaseSchemaStatus {
    let missing_migration_count = migrations
        .iter()
        .filter(|migration| !(replacement && migration.version == 164))
        .filter(|migration| applied_versions.binary_search(&migration.version).is_err())
        .count();
    DatabaseSchemaStatus {
        required_version: migrations
            .last()
            .map(|migration| migration.version)
            .unwrap_or_default(),
        latest_applied_version: applied_versions.last().copied(),
        missing_migration_count,
    }
}

impl Database {
    pub(crate) fn original_worker_schema(&self) -> bool {
        matches!(self.backend, DatabaseBackend::PostgreSql)
            && matches!(
                self.schema_track.get(),
                Some(super::capability::SchemaTrack::StartedDuty { generation })
                    if *generation == MODEL_ROUTE_CONTEXT_WINDOW.version
            )
    }

    pub(super) async fn readiness_schema_and_archive(
        &self,
        connection: &mut AnyConnection,
        progress: &DatabaseReadinessProgress,
        prior_role: Option<crate::config::RuntimeRole>,
    ) -> Result<DatabaseSchemaStatus, sqlx::Error> {
        if matches!(self.backend, DatabaseBackend::PostgreSql) && !self.legacy163_mode()? {
            // The ledger query itself proves connectivity on the acquired connection.
            progress
                .enter(
                    DatabaseReadinessStage::Schema,
                    DatabaseReadinessPhase::Query,
                )
                .await;
            use super::capability::CapabilityRole;
            use crate::config::RuntimeRole;
            let prior = self
                .schema_track
                .get()
                .copied()
                .and_then(|track| match prior_role {
                    Some(RuntimeRole::Control)
                        if track.linear_generation() == MODEL_ROUTE_CONTEXT_WINDOW.version =>
                    {
                        Some((track, CapabilityRole::Control))
                    }
                    Some(RuntimeRole::Worker) if self.original_worker_schema() => {
                        Some((track, CapabilityRole::Worker))
                    }
                    _ => None,
                });
            return started_duty::readiness(connection, progress, prior).await;
        }
        sqlx::query("SELECT 1").execute(&mut *connection).await?;
        let status = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            let mut snapshot = connection.begin().await?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *snapshot)
                .await?;
            let report = super::capability::catalog::inspect(
                &mut snapshot,
                super::capability::CapabilityRole::Gateway,
            )
            .await?;
            snapshot.commit().await?;
            if report.is_none_or(|r| r.track.linear_generation() != 163) {
                return Err(sqlx::Error::Protocol(
                    "capability track changed; restart validation required".into(),
                ));
            }
            DatabaseSchemaStatus {
                required_version: 163,
                latest_applied_version: Some(163),
                missing_migration_count: 0,
            }
        } else {
            progress
                .enter(
                    DatabaseReadinessStage::Schema,
                    DatabaseReadinessPhase::Query,
                )
                .await;
            let applied_versions = sqlx::query_scalar::<_, i64>(
                "SELECT version FROM schema_migrations ORDER BY version",
            )
            .fetch_all(&mut *connection)
            .await?;
            migration_status(SQLITE_MIGRATIONS, &applied_versions, false)
        };
        if status.is_ready() {
            self.archive_staging_readiness_check(connection, progress)
                .await?;
        }
        Ok(status)
    }

    pub async fn migrate(&self) -> Result<(), sqlx::Error> {
        self.migrate_with_started_column_wait(false).await
    }

    /// Compatibility entry for the former bounded-column migration option.
    /// PostgreSQL now installs the forward duty catalog without parent DDL;
    /// the legacy flag never reintroduces the partition-index prerequisite.
    pub async fn migrate_with_started_column_wait(
        &self,
        _wait_for_parent: bool,
    ) -> Result<(), sqlx::Error> {
        self.migrate_inner(false).await
    }

    pub(crate) async fn migrate_on_start(&self) -> Result<(), sqlx::Error> {
        self.migrate_inner(true).await
    }

    async fn migrate_inner(&self, on_start: bool) -> Result<(), sqlx::Error> {
        let mut connection = self.pool.acquire().await?;
        let initial_identity_ledger = if matches!(self.backend, DatabaseBackend::PostgreSql) {
            connection.close_on_drop();
            // A blocking advisory-lock query keeps its statement snapshot alive.
            // A concurrent index built by the lock holder can wait for that
            // snapshot, so finish each unsuccessful autocommit query before
            // waiting on the client. Keep this same session through migration.
            let mut lock_backoff = std::time::Duration::from_millis(1);
            while !sqlx::query_scalar::<_, bool>(TRY_MIGRATION_LOCK)
                .fetch_one(&mut *connection)
                .await?
            {
                #[cfg(test)]
                let _ = MIGRATION_LOCK_WAIT_ATTEMPTS.try_with(|attempts| {
                    attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                });
                tokio::time::sleep(lock_backoff).await;
                lock_backoff = (lock_backoff * 2).min(std::time::Duration::from_millis(100));
            }
            // Reject an unknown old branch before even committed online DDL.
            // The same session lock remains held through prepare and commit.
            let mut inspection = connection.begin().await?;
            let rows =
                operator_identity_convergence::read_ledger(&mut inspection, self.backend).await?;
            // A serving binary must not upgrade an existing 177 deployment
            // behind its old writers. Check under the same migration lock,
            // before any online preparation. Only explicit migrate may cross.
            if on_start
                && rows
                    .iter()
                    .any(|(v, _)| *v == MODEL_ROUTE_CONTEXT_WINDOW.version)
                && !rows.iter().any(|(v, name)| {
                    *v == UPSTREAM_QUOTA_HISTORY.version && name == UPSTREAM_QUOTA_HISTORY.name
                })
            {
                return Err(sqlx::Error::Protocol(
                    "PostgreSQL 177 requires an explicit migration".into(),
                ));
            }
            let identity = match rows.iter().find(|(version, _)| *version == 169) {
                Some((_, name)) if name == "operator_identity_links" => Some(
                    operator_identity_convergence::inspect_locked(
                        &mut inspection,
                        self.backend,
                        POSTGRES_MIGRATIONS,
                    )
                    .await?,
                ),
                Some((_, name))
                    if POSTGRES_MIGRATIONS
                        .iter()
                        .any(|migration| migration.version == 169 && migration.name == name) =>
                {
                    None
                }
                Some(_) => {
                    return Err(sqlx::Error::Protocol(
                        "unrecognized migration 169 identity".into(),
                    ));
                }
                None => None,
            };
            if identity.is_none() {
                operator_identity170::inspect(&mut inspection, POSTGRES_MIGRATIONS).await?;
            }
            inspection.rollback().await?;
            online147::prepare(&mut connection).await?;
            // The forward catalog has no partition-wide pending index. Install
            // and authenticate its own receipt, under the same migration lock.
            let mut replacement = connection.begin().await?;
            started_duty::install(&mut replacement).await?;
            replacement.commit().await?;
            online173::prepare(&mut connection).await?;
            online174::prepare(&mut connection).await?;
            online175::prepare(&mut connection).await?;
            online173::prepare_history_dependencies(&mut connection).await?;
            identity
        } else {
            None
        };
        let mut transaction = connection.begin().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SELECT pg_advisory_xact_lock(734627102948311)")
                .execute(&mut *transaction)
                .await?;
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_migrations (version BIGINT PRIMARY KEY, name TEXT NOT NULL, applied_at BIGINT NOT NULL)",
        )
        .execute(&mut *transaction)
        .await?;
        let migrations = match self.backend {
            DatabaseBackend::PostgreSql => POSTGRES_MIGRATIONS,
            DatabaseBackend::Sqlite => SQLITE_MIGRATIONS,
        };
        if let Some(initial_identity) = initial_identity_ledger {
            let identity = operator_identity_convergence::inspect_locked(
                &mut transaction,
                self.backend,
                migrations,
            )
            .await?;
            if identity != initial_identity {
                return Err(sqlx::Error::Protocol(
                    "operator identity ledger changed during online migration preparation".into(),
                ));
            }
            if identity == operator_identity_convergence::IdentityLedger::LegacyIdentity169 {
                operator_identity_convergence::preserve_legacy_receipt(
                    &mut transaction,
                    self.backend,
                )
                .await?;
                // Preserve the old tuple in its audit relation before freeing
                // 169 for the actual canonical DDL. Both receipts and all
                // missing 164..169 operations commit or roll back together.
                let removed = sqlx::query(
                    "DELETE FROM schema_migrations WHERE version=169 AND name='operator_identity_links' AND applied_at=(SELECT source_applied_at FROM operator_identity_convergence_receipts WHERE source_version=169 AND source_name='operator_identity_links')",
                )
                .execute(&mut *transaction)
                .await?;
                if removed.rows_affected() != 1 {
                    return Err(sqlx::Error::Protocol(
                        "released operator identity receipt changed during convergence".into(),
                    ));
                }
            }
        }
        if matches!(self.backend, DatabaseBackend::PostgreSql) && initial_identity_ledger.is_none()
        {
            // Hold the validated registered170 catalog through successor DDL,
            // not only during the earlier read-only online-preparation preflight.
            operator_identity170::inspect(&mut transaction, migrations).await?;
        }
        apply_migration_range(&mut transaction, migrations, i64::MIN, 1).await?;
        // The legacy `*` policy is a snapshot of routes that existed at the
        // upgrade boundary, not a standing grant for routes created later.
        // Capture this before v43 is applied so subsequent startups never
        // widen a credential's authorization.
        let routing_groups_need_backfill =
            sqlx::query("SELECT version FROM schema_migrations WHERE version = 43")
                .fetch_optional(&mut *transaction)
                .await?
                .is_none();
        for column in ["upstream_account_id", "model_route_id"] {
            let exists = match self.backend {
                DatabaseBackend::PostgreSql => sqlx::query(
                    "SELECT column_name::TEXT AS column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'request_records' AND column_name = $1",
                )
                .bind(column)
                .fetch_optional(&mut *transaction)
                .await?
                .is_some(),
                DatabaseBackend::Sqlite => sqlx::query(
                    "SELECT name FROM pragma_table_info('request_records') WHERE name = $1",
                )
                .bind(column)
                .fetch_optional(&mut *transaction)
                .await?
                .is_some(),
            };
            if !exists {
                let statement = match column {
                    "upstream_account_id" => {
                        "ALTER TABLE request_records ADD COLUMN upstream_account_id TEXT"
                    }
                    "model_route_id" => {
                        "ALTER TABLE request_records ADD COLUMN model_route_id TEXT"
                    }
                    _ => unreachable!("migration column names are a closed internal set"),
                };
                sqlx::query(statement).execute(&mut *transaction).await?;
            }
        }
        let oauth_session_column_exists = match self.backend {
            DatabaseBackend::PostgreSql => sqlx::query(
                "SELECT column_name::TEXT AS column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'upstream_accounts' AND column_name = 'oauth_session_id'",
            )
            .fetch_optional(&mut *transaction)
            .await?
            .is_some(),
            DatabaseBackend::Sqlite => sqlx::query(
                "SELECT name FROM pragma_table_info('upstream_accounts') WHERE name = 'oauth_session_id'",
            )
            .fetch_optional(&mut *transaction)
            .await?
            .is_some(),
        };
        if !oauth_session_column_exists {
            sqlx::query("ALTER TABLE upstream_accounts ADD COLUMN oauth_session_id TEXT")
                .execute(&mut *transaction)
                .await?;
        }
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS upstream_accounts_oauth_session_idx ON upstream_accounts (oauth_session_id) WHERE oauth_session_id IS NOT NULL",
        )
        .execute(&mut *transaction)
        .await?;
        // v43 freezes the legacy model-name policy into exact route IDs. It
        // must complete before v52 removes that legacy field from policy JSON.
        apply_migration_range(&mut transaction, migrations, 2, 43).await?;
        if routing_groups_need_backfill {
            backfill_routing_grants_from_legacy_policy(&mut transaction).await?;
        }
        apply_migration_range(&mut transaction, migrations, 44, 109).await?;
        apply_migration_range(&mut transaction, migrations, 110, i64::MAX).await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            online173::ensure_history_dependencies(&mut transaction).await?;
        }
        self.upgrade_generation_receipt_capture(&mut transaction)
            .await
            .map_err(|error| match error {
                crate::request_history::HistoryError::Sql(error) => error,
                other => sqlx::Error::Protocol(other.to_string()),
            })?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            maintain_postgres_partitions(&mut transaction).await?;
            if initial_identity_ledger.is_some() {
                let identity = operator_identity_convergence::inspect_locked(
                    &mut transaction,
                    self.backend,
                    migrations,
                )
                .await?;
                if identity != operator_identity_convergence::IdentityLedger::Canonical {
                    return Err(sqlx::Error::Protocol(
                        "migration did not establish the canonical identity ledger".into(),
                    ));
                }
            }
        }
        transaction.commit().await?;
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            // Release the migration connection before validation borrows the
            // pool, including single-connection in-memory databases.
            drop(connection);
            if !self.verify_sqlite_runtime().await? {
                return Err(sqlx::Error::Protocol(
                    "SQLite runtime migrations did not establish a supported schema".into(),
                ));
            }
        } else {
            online173::verify(&mut connection).await?;
            online174::verify(&mut connection).await?;
            online175::verify(&mut connection).await?;
            // The session migration lock still serializes deploys. Build outside
            // the transaction, including for fresh databases and current ledgers.
            // Concurrent builds can outlive a writer. Let statement_timeout bound
            // the whole build on this dedicated close-on-drop connection.
            sqlx::query("SET lock_timeout = 0")
                .execute(&mut *connection)
                .await?;
            for index in post_commit_indexes::INDEXES {
                index.ensure(&mut connection).await?;
            }
            self.install_schema_track(super::capability::SchemaTrack::StartedDuty {
                generation: 178,
            })?;
        }
        Ok(())
    }

    pub async fn maintain_partitions(&self) -> Result<PartitionMaintenanceReport, sqlx::Error> {
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            let mut transaction = self.pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock(734627102948311)")
                .execute(&mut *transaction)
                .await?;
            let report = maintain_postgres_partitions(&mut transaction).await?;
            transaction.commit().await?;
            return Ok(report);
        }
        Ok(PartitionMaintenanceReport::default())
    }
}

#[derive(serde::Deserialize)]
struct LegacyRoutingPolicy {
    #[serde(default)]
    allowed_models: Vec<String>,
}

/// Convert the legacy model allowlist into immutable route grants once, in the
/// same transaction that applies v43. Malformed policy JSON aborts the entire
/// migration; it must never silently turn into broader or narrower access.
pub(super) async fn backfill_routing_grants_from_legacy_policy(
    transaction: &mut sqlx::Transaction<'_, sqlx::Any>,
) -> Result<u64, sqlx::Error> {
    const PAGE_SIZE: i64 = 256;
    let mut last_key_id = String::new();
    let mut inserted = 0_u64;
    loop {
        let keys = sqlx::query(
            "SELECT id, tenant_id, policy_json, created_at FROM key_records WHERE id > $1 ORDER BY id ASC LIMIT $2",
        )
        .bind(&last_key_id)
        .bind(PAGE_SIZE)
        .fetch_all(&mut **transaction)
        .await?;
        if keys.is_empty() {
            break;
        }
        for key in &keys {
            let key_id: String = key.try_get("id")?;
            let tenant_id: String = key.try_get("tenant_id")?;
            let policy_json: String = key.try_get("policy_json")?;
            let created_at: i64 = key.try_get("created_at")?;
            let policy: LegacyRoutingPolicy =
                serde_json::from_str(&policy_json).map_err(|error| {
                    sqlx::Error::Protocol(format!(
                        "invalid legacy routing policy for key {key_id}: {error}"
                    ))
                })?;
            let allowed_models = policy
                .allowed_models
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>();
            if allowed_models.contains("*") {
                inserted += sqlx::query(
                    "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at) SELECT r.tenant_id, $2, r.id, NULL, $3 FROM model_routes r WHERE r.tenant_id = $1 ON CONFLICT DO NOTHING",
                )
                .bind(&tenant_id)
                .bind(&key_id)
                .bind(created_at)
                .execute(&mut **transaction)
                .await?
                .rows_affected();
            } else {
                for model in allowed_models {
                    inserted += sqlx::query(
                        "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at) SELECT r.tenant_id, $2, r.id, NULL, $3 FROM model_routes r WHERE r.tenant_id = $1 AND r.public_model = $4 ON CONFLICT DO NOTHING",
                    )
                    .bind(&tenant_id)
                    .bind(&key_id)
                    .bind(created_at)
                    .bind(model)
                    .execute(&mut **transaction)
                    .await?
                    .rows_affected();
                }
            }
            last_key_id = key_id;
        }
    }
    Ok(inserted)
}

pub(super) async fn apply_migration_range(
    transaction: &mut sqlx::Transaction<'_, sqlx::Any>,
    migrations: &[Migration],
    first: i64,
    last: i64,
) -> Result<(), sqlx::Error> {
    for migration in migrations
        .iter()
        .filter(|migration| (first..=last).contains(&migration.version))
    {
        let applied = sqlx::query("SELECT version FROM schema_migrations WHERE version = $1")
            .bind(migration.version)
            .fetch_optional(&mut **transaction)
            .await?
            .is_some();
        if applied {
            continue;
        }
        if migration.version == 164
            && transaction.as_mut().backend_name() == "PostgreSQL"
            && started_duty::verified(&mut *transaction).await?
        {
            // Explicitly bypass the generic ledger INSERT below. The original
            // 164 SQL has not run, so its historical receipt must remain absent.
            continue;
        }
        if migration.version == 143 && transaction.as_mut().backend_name() == "PostgreSQL" {
            if last >= 146 && migrations.iter().any(|pending| pending.version == 146) {
                sqlx::query(
                    "LOCK TABLE request_records, request_events IN ACCESS EXCLUSIVE MODE NOWAIT",
                )
                .execute(&mut **transaction)
                .await?;
            }
            sqlx::query(
                "LOCK TABLE request_archive_spools, response_archive_spools, response_archive_spool_budget, archive_budget_reservations IN ACCESS EXCLUSIVE MODE NOWAIT",
            )
            .execute(&mut **transaction)
            .await?;
        }
        let execution = if migration.version == 147
            && transaction.as_mut().backend_name() == "PostgreSQL"
        {
            online147::apply(&mut *transaction, migration.sql).await
        } else if migration.version == 164 && transaction.as_mut().backend_name() == "PostgreSQL" {
            online164::apply(&mut *transaction, migration.sql).await
        } else if migration.version == 165 && transaction.as_mut().backend_name() == "PostgreSQL" {
            online165::apply(transaction, migration.sql).await
        } else if migration.version == 170 && transaction.as_mut().backend_name() == "PostgreSQL" {
            if operator_identity170::adopt(transaction, migrations).await? {
                Ok(())
            } else {
                sqlx::raw_sql(migration.sql)
                    .execute(&mut **transaction)
                    .await
                    .map(|_| ())
            }
        } else if migration.version == 173 && transaction.as_mut().backend_name() == "PostgreSQL" {
            online173::apply(&mut *transaction, migration.sql).await
        } else if migration.version == 174 && transaction.as_mut().backend_name() == "PostgreSQL" {
            online174::apply(&mut *transaction, migration.sql).await
        } else if migration.version == 175 && transaction.as_mut().backend_name() == "PostgreSQL" {
            online175::apply(&mut *transaction, migration.sql).await
        } else {
            sqlx::raw_sql(migration.sql)
                .execute(&mut **transaction)
                .await
                .map(|_| ())
        };
        if let Err(error) = execution {
            tracing::error!(
                migration_version = migration.version,
                migration_name = migration.name,
                error_category = migration_error_category(&error),
                "database migration execution failed"
            );
            return Err(error);
        }
        if migration.version == 127 {
            observation_prefix::convert(transaction).await?;
        }
        sqlx::query(
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)",
        )
        .bind(migration.version)
        .bind(migration.name)
        .bind(unix_millis())
        .execute(&mut **transaction)
        .await?;
    }
    Ok(())
}

fn migration_error_category(error: &sqlx::Error) -> &'static str {
    match error {
        sqlx::Error::Database(_) => "database",
        sqlx::Error::Io(_) => "io",
        sqlx::Error::Protocol(_) => "protocol",
        sqlx::Error::AnyDriverError(_) => "any_driver",
        sqlx::Error::PoolTimedOut => "pool_timeout",
        sqlx::Error::PoolClosed => "pool_closed",
        _ => "other",
    }
}

pub(super) async fn maintain_postgres_partitions(
    connection: &mut AnyConnection,
) -> Result<PartitionMaintenanceReport, sqlx::Error> {
    let date_error = || sqlx::Error::Protocol("UTC partition date is not representable".into());
    let today = super::time::utc_day_from_millis(unix_millis()).ok_or_else(date_error)?;
    let mut report = PartitionMaintenanceReport::default();
    for offset in 0..=8_i64 {
        let day = super::time::utc_day_add(today, offset).ok_or_else(date_error)?;
        let next_day = super::time::utc_day_add(day, 1).ok_or_else(date_error)?;
        let start = super::time::utc_midnight_millis(day).ok_or_else(date_error)?;
        let end = super::time::utc_midnight_millis(next_day).ok_or_else(date_error)?;
        let suffix = super::time::format_utc_day(day, true).ok_or_else(date_error)?;
        for table in ["request_records", "request_events"] {
            let partition = format!("{table}_{suffix}");
            // 已存在的分区不再下发 DDL。CREATE TABLE ... PARTITION OF 需要对父表
            // 加 ACCESS EXCLUSIVE 锁，一旦有长事务持锁，这条 DDL 会排队，而排队中的
            // ACCESS EXCLUSIVE 会挡住后续所有读写，把整张热表堵死。用目录查询先判断
            // 存在性可以完全避开这把锁。
            let existing: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(&partition)
                .fetch_one(&mut *connection)
                .await?;
            if existing {
                report.ready_partitions += 1;
                continue;
            }
            let statement = format!(
                "CREATE TABLE IF NOT EXISTS {partition} PARTITION OF {table} FOR VALUES FROM ({start}) TO ({end})"
            );
            sqlx::query("SAVEPOINT memeloop_partition_maintenance")
                .execute(&mut *connection)
                .await?;
            // 真正需要建分区时也必须有界等待：拿不到锁就跳过，下一轮维护再试，
            // 绝不把 ACCESS EXCLUSIVE 排进锁队列去阻塞在线流量。
            sqlx::query("SET LOCAL lock_timeout = '3000ms'")
                .execute(&mut *connection)
                .await?;
            // SQL safety boundary: table is selected from the two literals above, suffix is a
            // library-rendered YYYYMMDD date, and bounds are server-generated i64 timestamps.
            // No request, configuration, or plugin value can enter this DDL statement.
            match sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&mut *connection)
                .await
            {
                Ok(_) => {
                    sqlx::query("RELEASE SAVEPOINT memeloop_partition_maintenance")
                        .execute(&mut *connection)
                        .await?;
                    report.ready_partitions += 1;
                }
                Err(error) => {
                    // A PostgreSQL statement error aborts the transaction until it is rolled back.
                    // Keep each partition DDL behind a savepoint so a blocked day cannot prevent
                    // the migration transaction from committing or later days from being created.
                    sqlx::query("ROLLBACK TO SAVEPOINT memeloop_partition_maintenance")
                        .execute(&mut *connection)
                        .await?;
                    sqlx::query("RELEASE SAVEPOINT memeloop_partition_maintenance")
                        .execute(&mut *connection)
                        .await?;

                    // 拿不到锁（lock_timeout）与 DEFAULT 分区重叠都属于“本轮先跳过”，
                    // 不能让一次 DDL 等待拖垮整个启动/迁移事务。
                    if !is_default_partition_overlap(&error) && !is_lock_timeout(&error) {
                        return Err(error);
                    }

                    tracing::warn!(
                        table,
                        %partition,
                        %day,
                        start,
                        end,
                        %error,
                        "partition creation skipped for now; rows were left unchanged and a later maintenance run will retry"
                    );
                    report.blocked_partitions.push(BlockedPartition {
                        table: table.to_owned(),
                        partition,
                        day,
                    });
                }
            }
        }
    }
    for table in ["request_records", "request_events"] {
        let default_partition = format!("{table}_default");
        let existing: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&default_partition)
            .fetch_one(&mut *connection)
            .await?;
        if existing {
            continue;
        }
        let statement = match table {
            "request_records" => {
                "CREATE TABLE IF NOT EXISTS request_records_default PARTITION OF request_records DEFAULT"
            }
            "request_events" => {
                "CREATE TABLE IF NOT EXISTS request_events_default PARTITION OF request_events DEFAULT"
            }
            _ => unreachable!("partitioned table names are a closed internal set"),
        };
        sqlx::query(statement).execute(&mut *connection).await?;
    }
    Ok(report)
}

/// SQLSTATE 55P03：lock_timeout 触发，代表本轮拿不到父表的 ACCESS EXCLUSIVE 锁。
fn is_lock_timeout(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database_error)
            if database_error.code().as_deref() == Some("55P03")
    )
}

fn is_default_partition_overlap(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database_error)
            if database_error.code().as_deref() == Some("23514")
    )
}

#[cfg(test)]
async fn remove_post172_fixture_schema(database: &Database) {
    sqlx::query("ALTER TABLE model_routes DROP COLUMN context_window")
        .execute(&database.pool)
        .await
        .unwrap();
    // Restore the real pre173 catalog before replaying its ledger in isolated fixtures.
    sqlx::query("ALTER TABLE archive_staging_attempts DROP COLUMN historical_retirement")
        .execute(&database.pool)
        .await
        .unwrap();
    let archive_guard = if matches!(database.backend, DatabaseBackend::PostgreSql) {
        "DROP TRIGGER request_locator_archive_event_delete_guard ON request_record_locators; DROP FUNCTION guard_request_locator_archive_event();"
    } else {
        "DROP TRIGGER request_locator_archive_event_delete_guard;"
    };
    sqlx::raw_sql(archive_guard)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("DROP INDEX request_record_locators_archive_event_pending_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE request_record_locators DROP COLUMN archive_event_envelope_json")
        .execute(&database.pool)
        .await
        .unwrap();
    let guard = if matches!(database.backend, DatabaseBackend::PostgreSql) {
        "DROP TRIGGER request_locator_finished_event_delete_guard ON request_record_locators; DROP FUNCTION guard_request_locator_finished_event();"
    } else {
        "DROP TRIGGER request_locator_finished_event_delete_guard;"
    };
    sqlx::raw_sql(guard).execute(&database.pool).await.unwrap();
    for statement in [
        "DROP INDEX proxy_operational_terminals_finished_pending_idx",
        "DROP INDEX request_record_locators_finished_pending_idx",
        "DROP INDEX generation_jobs_request_event_pending_idx",
        "ALTER TABLE proxy_operational_terminals DROP COLUMN finished_event_envelope_json",
        "ALTER TABLE proxy_operational_terminals DROP COLUMN finished_event_pending",
        "ALTER TABLE request_record_locators DROP COLUMN finished_event_envelope_json",
        "ALTER TABLE generation_jobs DROP COLUMN request_event_envelope_json",
        "DROP INDEX request_record_locators_created_tenant_id_idx",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
}

#[cfg(test)]
async fn remove_post153_fixture_schema(database: &Database) {
    remove_post172_fixture_schema(database).await;
    // These isolated fixtures replay migrations after deleting their ledger.
    // Remove later schema in dependency order, preserving real migration DDL.
    for table in [
        "operator_human_grants",
        "operator_browser_sessions",
        "operator_identity_links",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&database.pool)
            .await
            .unwrap();
    }
    sqlx::query("DROP TABLE existing_session_archive_anchors")
        .execute(&database.pool)
        .await
        .unwrap();
    let import_guards: &[&'static str] = if matches!(database.backend, DatabaseBackend::PostgreSql)
    {
        &[
            "DROP TRIGGER request_locator_exact_import_guard ON request_record_locators",
            "DROP TRIGGER unlinked_exact_import_insert_guard ON session_archive_unlinked_requests",
            "DROP TRIGGER unlinked_exact_import_update_guard ON session_archive_unlinked_requests",
            "DROP FUNCTION guard_native_exact_import_identity()",
            "DROP FUNCTION guard_unlinked_exact_import_identity()",
        ]
    } else {
        &[
            "DROP TRIGGER request_locator_exact_import_guard",
            "DROP TRIGGER unlinked_exact_import_insert_guard",
            "DROP TRIGGER unlinked_exact_import_update_guard",
        ]
    };
    for &statement in import_guards {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    let started_schema: &[&'static str] = if matches!(database.backend, DatabaseBackend::PostgreSql)
    {
        &[
            "DROP TABLE request_started_event_duties",
            "DROP TABLE request_started_duty_scan",
            "DROP TABLE request_started_duty_receipt",
        ]
    } else {
        &[
            "DROP INDEX request_records_started_pending",
            "ALTER TABLE request_records DROP COLUMN started_event_pending",
        ]
    };
    for &statement in started_schema {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    for statement in [
        "DROP TABLE exact_import_receipts",
        "DROP TABLE request_identity_claims",
        "DROP INDEX session_routing_terminals_key_pair_idx",
        "ALTER TABLE session_routing_terminals DROP COLUMN has_explicit_session",
        "ALTER TABLE session_routing_terminals DROP COLUMN key_pair_signal",
        "ALTER TABLE session_routing_terminals DROP COLUMN key_credential_generation",
        "ALTER TABLE session_routing_terminals DROP COLUMN upstream_credential_generation",
        "ALTER TABLE session_routing_terminals DROP COLUMN upstream_transport_revision",
        "ALTER TABLE session_routing_terminals DROP COLUMN upstream_model",
        "ALTER TABLE session_routing_terminals DROP COLUMN key_endpoint",
        "DROP TABLE upstream_oauth_rejected_generations",
        "DROP TABLE request_history_activation",
        "DROP TABLE request_history_baseline_chunks",
        "DROP TABLE request_history_baseline_runs",
        "DROP INDEX request_records_orphan_settled_candidates",
        "ALTER TABLE upstream_supplier_availability DROP COLUMN capacity_scope",
        "ALTER TABLE upstream_quota_observations DROP COLUMN observed_at",
        "ALTER TABLE upstream_quota_observations DROP COLUMN started_at",
        "ALTER TABLE request_history_backfill DROP COLUMN after_created_at",
        "ALTER TABLE request_history_backfill DROP COLUMN legacy_after_id",
        "DROP TABLE request_history_delivery_control",
        "DROP TABLE request_history_identities",
        "DROP TABLE request_history_immutable_outbox",
        "ALTER TABLE archive_staging_attempts DROP COLUMN backend_identity",
        "DROP TABLE group_allocation_history_hours",
        "DROP TABLE group_allocation_history_contributions",
        "DROP TABLE group_allocation_history_receipts",
        "DROP TABLE group_allocation_history_state",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod proxy_group_tests;

#[cfg(test)]
mod tests {
    use super::{Database, Migration, apply_migration_range};

    // Used only after the migration-smoke CLI failed. This opens its own empty
    // synthetic catalog, never the caller's configured database or user rows.
    #[tokio::test]
    #[ignore = "migration-smoke failure report"]
    async fn sqlite_empty_catalog_migration_failure_report() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory
                .path()
                .join("migration-failure-report.db")
                .display()
        );
        let database = Database::connect_for_migration(&url, 8).await.unwrap();
        let result = database.migrate().await;
        if let Err(error) = &result {
            match error {
                sqlx::Error::Database(error) => {
                    let code = error.code();
                    let code = code
                        .as_deref()
                        .filter(|value| {
                            !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
                        })
                        .unwrap_or("unknown");
                    let reason = match error.message() {
                        message if message.contains("duplicate column name") => "duplicate_column",
                        message if message.contains("already exists") => "object_already_exists",
                        message if message.contains("no such column") => "missing_column",
                        message if message.contains("no such table") => "missing_table",
                        message if message.contains("syntax error") => "syntax_error",
                        message if message.contains("constraint failed") => "constraint_failed",
                        _ => "unclassified",
                    };
                    eprintln!(
                        "sqlite_empty_catalog_migration type=database code={code} reason={reason}"
                    );
                }
                sqlx::Error::Protocol(_) => {
                    eprintln!("sqlite_empty_catalog_migration type=protocol code=none");
                }
                _ => eprintln!("sqlite_empty_catalog_migration type=other code=none"),
            }
        }
        database.close().await;
        assert!(
            result.is_ok(),
            "empty SQLite catalog migration failed; see safe report"
        );
    }

    #[tokio::test]
    async fn raw_sql_migrations_accept_semicolons_in_comments_and_literals() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("migration-delimiters.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, name TEXT NOT NULL, applied_at BIGINT NOT NULL)",
        )
        .execute(&database.pool)
        .await
        .unwrap();
        let migrations = [Migration {
            version: 1,
            name: "delimiter fixture",
            sql: "CREATE TABLE migration_delimiter_fixture (value TEXT NOT NULL);\n-- A semicolon in a comment; the rest of this line is still a comment.\nINSERT INTO migration_delimiter_fixture (value) VALUES ('literal; value');",
        }];
        let mut transaction = database.pool.begin().await.unwrap();
        apply_migration_range(&mut transaction, &migrations, 1, 1)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let value: String = sqlx::query_scalar("SELECT value FROM migration_delimiter_fixture")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert_eq!(value, "literal; value");
    }
}
