pub(crate) mod conversations;
mod partition;
pub(crate) use partition::request_partition;
mod early_terminal;
mod lifecycle;
mod metered_usage_write;
mod operational_terminal;
pub(crate) mod owner;
pub(crate) mod pending_settlement;
mod pricing_stats;
mod queries;
mod session_attribution;
mod session_routing;
mod settlement;
mod started_duty;
mod stats;
mod terminal_recovery;
mod terminal_stats_write;
pub use terminal_recovery::{
    TerminalRecoveryBatch, TerminalRecoveryBatchReport, TerminalRecoveryIdentity,
    TerminalRecoveryReport,
};
pub(crate) mod terminal_timings;

pub use conversations::ConversationArchiveTask;
pub use conversations::{ConversationDetailFilter, ConversationListFilter};
pub(crate) use conversations::{
    ConversationObservationInput, attach_conversation_upstream_response_in_transaction,
};
pub(crate) use early_terminal::EarlyRequestTerminal;
pub use lifecycle::{
    AttachProxyArchiveResult, FinishMeteredSynchronousRequest, FinishProxyRequest,
    FinishProxyRequestResult, FinishRequest, NewRequest, ProxyConversationInput,
    StartMeteredSynchronousRequest, StartProxyRequest,
};
pub(crate) use lifecycle::{
    ProxyRequestUpstreamAttribution, RequestArchiveAdmission, RequestEventCursor,
    StartedProxyRequest, SwitchProxyCandidateInput, insert_request_started_record_in_transaction,
    lock_request_event_cursor, publish_request_started_with_obligation_in_transaction,
    record_request_finished_in_transaction, record_request_finished_with_stats_in_transaction,
    request_event_candidate_after_lock, try_request_event_cursor,
};
#[cfg(test)]
pub(crate) use lifecycle::{
    allocate_request_event_cursor, claim_request_event_locator, claim_request_record_locator,
};
pub use metered_usage_write::MeteredUsageWriteTask;
#[cfg(test)]
pub(super) async fn project_request_usage_fixture(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    request_id: &str,
) -> Result<(), crate::error::AppError> {
    metered_usage_write::write_metered_request_fact_in_transaction(tx, request_id, false, 1).await
}
pub(crate) use operational_terminal::{
    ExpiredProxyOwnerScan, PendingProxyOperationalTerminal, PendingProxyOperationalTerminalAck,
};
pub use queries::RequestListFilter;
pub(crate) use queries::{
    request_detail_accounting_fields, request_usage_basis_from_row, search_prefix,
};
pub(crate) use session_routing::{
    KeyPairSignal, KeyPairTerminalInput, SessionRoutingTerminalInput, is_session_avoid_terminal,
};
pub use settlement::normalize_proxy_usage;
pub(crate) use settlement::{
    OrphanReservationScan, normalize_proxy_usage_with_output_limit, price_token_usage,
    reserve_usage_in_transaction, settle_confirmed_image_charge_in_transaction,
    settle_terminal_usage_in_transaction, settle_token_usage_in_transaction,
};
pub use stats::StatsFilter;
#[cfg(test)]
pub(crate) use stats::{
    FILTERED_ACTIVITY_SOURCE_FACTS, FILTERED_ACTIVITY_SOURCE_PENDING,
    FILTERED_ACTIVITY_SOURCE_ROLLUPS,
};
pub(crate) use stats::{MAX_STATS_RANGE_MILLIS, validate_numeric_range};
