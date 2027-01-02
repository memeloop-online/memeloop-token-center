#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{ProxyLifecycleActivity, finish_proxy_request_with_retry};
use crate::{
    config::RuntimeRole,
    db::{Database, FinishProxyRequest, FinishProxyRequestResult, ProxyRequestUpstreamAttribution},
    model::{AuthenticatedKey, TokenUsage, UsageReservation},
};

mod audio_rejection;
pub(crate) use audio_rejection::is_audio_rejection_status;
#[cfg(test)]
mod recovery_tests;

const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const RECOVERY_MIN_INTERVAL: Duration = Duration::from_secs(5);
const RECOVERY_MAX_INTERVAL: Duration = Duration::from_secs(300);
const DISCOVERY_MIN_INTERVAL: Duration = Duration::from_secs(60);
const RECOVERY_BATCH_SIZE: usize = 32;
const RECEIPT_PUBLICATION_CONCURRENCY: usize = 4;

// Only slow repeated arbitration of durable live receipts. Publication,
// transient failures and unacknowledged in-memory evidence keep their clocks.
fn authority_retry_delay(previous: Duration, durable_conflict: bool) -> Duration {
    if durable_conflict {
        (previous.saturating_mul(2)).clamp(RECOVERY_MIN_INTERVAL, RECOVERY_MAX_INTERVAL)
    } else {
        RETRY_INTERVAL
    }
}

async fn original_for_reconciliation(
    writes: &ReceiptWrites,
    live_reconciliation: bool,
    original: impl std::future::Future<Output = bool>,
) -> bool {
    live_reconciliation && writes.operational.initialized() && original.await
}

/// Admission rejection or explicit transport non-delivery permits a zero-cost
/// settlement. A request-stage error alone leaves provider execution unknown.
fn confirmed_not_executed(input: &FinishProxyRequest<'_>, transport_not_delivered: bool) -> bool {
    use crate::model::{RequestTerminalCause, RequestUsageBasis};
    (transport_not_delivered
        || matches!(
            input.terminal_cause,
            Some(RequestTerminalCause::GatewayPreAdmission)
        ))
        && input.usage == TokenUsage::default()
        && input.usage_basis == Some(RequestUsageBasis::NotObserved)
        && (400..=599).contains(&input.status_code)
}

fn pending_settlement_evidence(
    input: &FinishProxyRequest<'_>,
    transport_not_delivered: bool,
) -> Option<crate::db::PendingProxySettlementEvidence> {
    if input.usage_basis == Some(crate::model::RequestUsageBasis::ProviderReported) {
        Some(crate::db::PendingProxySettlementEvidence::ProviderReported)
    } else if confirmed_not_executed(input, transport_not_delivered) {
        Some(crate::db::PendingProxySettlementEvidence::ConfirmedNotExecuted)
    } else {
        None
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(remote = "UsageReservation")]
struct ReservationWire {
    id: Uuid,
    account_id: Uuid,
    key_id: Uuid,
    enforcement_mode: crate::model::EnforcementMode,
    reserved_micros: i64,
    input_micros_per_million: i64,
    output_micros_per_million: i64,
    price_tiers: Vec<crate::model::ModelPriceTier>,
    rate_window_start: i64,
    reserved_tokens: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(remote = "crate::model::KeyPolicy", deny_unknown_fields)]
struct PolicyWire {
    allowed_models: Vec<String>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    requests_per_minute: Option<u32>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    tokens_per_minute: Option<u64>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    max_concurrency: Option<u32>,
    enforcement_mode: crate::model::EnforcementMode,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    daily_budget: Option<String>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    weekly_budget: Option<String>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    lifetime_budget: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(remote = "AuthenticatedKey", deny_unknown_fields)]
struct KeyWire {
    key_id: Uuid,
    tenant_id: Uuid,
    principal_id: Uuid,
    account_id: Uuid,
    alias: String,
    currency: String,
    credential_generation: i64,
    #[serde(with = "PolicyWire")]
    policy: crate::model::KeyPolicy,
}

#[derive(Clone, Serialize, Deserialize)]
struct UsageWire {
    input_tokens: i64,
    cached_input_tokens: i64,
    cache_write_tokens: i64,
    output_tokens: i64,
    service_tier: Option<String>,
    cache_coverage: Option<(i64, Option<i64>)>,
}

impl From<TokenUsage> for UsageWire {
    fn from(usage: TokenUsage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cache_write_tokens: usage.cache_write_tokens,
            output_tokens: usage.output_tokens,
            service_tier: usage.service_tier,
            cache_coverage: usage
                .cache_coverage
                .map(|coverage| (coverage.read_tokens, coverage.inclusive_input_tokens)),
        }
    }
}

impl UsageWire {
    fn usage(&self) -> TokenUsage {
        TokenUsage {
            input_tokens: self.input_tokens,
            cached_input_tokens: self.cached_input_tokens,
            cache_write_tokens: self.cache_write_tokens,
            output_tokens: self.output_tokens,
            service_tier: self.service_tier.clone(),
            cache_coverage: self
                .cache_coverage
                .map(
                    |(read_tokens, inclusive_input_tokens)| crate::model::CacheUsageCoverage {
                        read_tokens,
                        inclusive_input_tokens,
                    },
                ),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct OwnedConversation {
    #[serde(with = "KeyWire")]
    key: AuthenticatedKey,
    request_json: serde_json::Value,
    hints: crate::conversation::ConversationHints,
    client_name: Option<String>,
    upstream_response_id: Option<String>,
}

impl OwnedConversation {
    pub(crate) fn capture(input: crate::db::ProxyConversationInput<'_>) -> Self {
        Self::capture_owned(
            input.key,
            input.request_json.clone(),
            input.hints,
            input.client_name,
            input.upstream_response_id.map(str::to_owned),
        )
    }

    pub(crate) fn capture_owned(
        key: &AuthenticatedKey,
        request_json: serde_json::Value,
        hints: &crate::conversation::ConversationHints,
        client_name: Option<&str>,
        upstream_response_id: Option<String>,
    ) -> Self {
        Self {
            key: key.clone(),
            request_json,
            hints: hints.clone(),
            client_name: client_name.map(str::to_owned),
            upstream_response_id,
        }
    }
}

pub(crate) struct PreparedConversation {
    pub(crate) conversation: OwnedConversation,
    pub(crate) retained: Box<dyn Send>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
enum ConversationState {
    #[default]
    NotRequested,
    Pending,
    Enqueued,
}

#[derive(Debug, PartialEq, Eq)]
enum ConversationSource {
    Covered,
    Original,
}

async fn conversation_source(
    recovered: bool,
    coverage: impl std::future::Future<Output = Result<bool, crate::error::AppError>>,
    original: impl std::future::Future<Output = bool>,
) -> Result<ConversationSource, crate::error::AppError> {
    let covered = if recovered {
        let proof = coverage.await;
        if !matches!(proof, Ok(true)) && original.await {
            return Ok(ConversationSource::Original);
        }
        proof?
    } else if original.await {
        return Ok(ConversationSource::Original);
    } else {
        coverage.await?
    };
    covered
        .then_some(ConversationSource::Covered)
        .ok_or_else(|| crate::error::AppError::storage("terminal_conversation_source_pending"))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    audio_rejection: Option<audio_rejection::AudioRejection>,
    pub(crate) receipt_id: Uuid,
    pub(crate) request_id: Uuid,
    tenant_id: Uuid,
    #[serde(with = "ReservationWire")]
    reservation: UsageReservation,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    requested_service_tier: Option<String>,
    status_code: i64,
    duration_ms: i64,
    first_output_ms: Option<i64>,
    generation_duration_ms: Option<i64>,
    usage: UsageWire,
    usage_basis: Option<crate::model::RequestUsageBasis>,
    terminal_cause: Option<String>,
    error_code: Option<String>,
    response_object: String,
    #[serde(default)]
    supplier_summary: Option<String>,
    routing_session_id: Option<String>,
    routing_terminal_observed_at: Option<i64>,
    conversation: Option<OwnedConversation>,
    attribution: ProxyRequestUpstreamAttribution,
    pub(crate) response_id: Option<String>,
    pub(crate) queued_billable: bool,
    claim: Option<crate::db::PendingProxySettlementClaim>,
    #[serde(default)]
    transport_not_delivered: bool,
    #[serde(default)]
    operational_terminal: Option<crate::db::PendingProxyOperationalTerminal>,
    #[serde(default)]
    financial_ack: Option<crate::db::PendingProxySettlementAck>,
    #[serde(default)]
    separate_conversation: bool,
    #[serde(default)]
    conversation_state: ConversationState,
    #[serde(default)]
    reconciliation_required: bool,
    // Only set after DB-backed verification. A wire field cannot opt in.
    #[serde(skip)]
    legacy_undelivered_digest: Option<String>,
}

impl Snapshot {
    pub(crate) fn capture(
        input: FinishProxyRequest<'_>,
        attribution: ProxyRequestUpstreamAttribution,
        response_id: Option<String>,
        queued_billable: bool,
        stage: &'static str,
    ) -> Self {
        let operational_terminal = crate::db::PendingProxyOperationalTerminal {
            status_code: input.status_code,
            error_code: input.error_code.map(str::to_owned),
            terminal_cause: input.terminal_cause.map(|cause| cause.as_str().to_owned()),
            stage: Some(stage.to_owned()),
            completed_at: crate::db::unix_millis(),
            duration_ms: input.duration_ms,
            first_output_ms: input.first_output_ms,
            generation_duration_ms: input.generation_duration_ms,
            response_object: input.response_object.to_owned(),
        };
        Self {
            version: 1,
            audio_rejection: None,
            receipt_id: Uuid::now_v7(),
            request_id: input.request_id,
            tenant_id: input.tenant_id,
            reservation: input.reservation.clone(),
            input_token_ceiling: input.input_token_ceiling,
            output_token_ceiling: input.output_token_ceiling,
            requested_service_tier: input.requested_service_tier.map(str::to_owned),
            status_code: input.status_code,
            duration_ms: input.duration_ms,
            first_output_ms: input.first_output_ms,
            generation_duration_ms: input.generation_duration_ms,
            usage: input.usage.into(),
            usage_basis: input.usage_basis,
            terminal_cause: input.terminal_cause.map(|cause| cause.as_str().to_owned()),
            error_code: input.error_code.map(str::to_owned),
            response_object: input.response_object.to_owned(),
            supplier_summary: None,
            routing_session_id: input.routing_session_id.map(str::to_owned),
            routing_terminal_observed_at: input.routing_terminal_observed_at,
            conversation: input.conversation.map(OwnedConversation::capture),
            attribution,
            response_id,
            queued_billable,
            claim: None,
            transport_not_delivered: false,
            operational_terminal: Some(operational_terminal),
            financial_ack: None,
            separate_conversation: true,
            conversation_state: ConversationState::NotRequested,
            reconciliation_required: false,
            legacy_undelivered_digest: None,
        }
    }

    pub(crate) fn with_supplier_summary(mut self, body: &[u8]) -> Self {
        if self.status_code >= 400
            && body.len() <= 2048
            && let Ok(body) = std::str::from_utf8(body)
        {
            let envelope = format!("inline-json:{body}");
            if crate::supplier_error::supplier_error_from_inline_json(Some(&envelope)).is_some() {
                self.supplier_summary = Some(envelope);
            }
        }
        self
    }

    async fn persist_supplier_summary(
        &self,
        database: &Database,
    ) -> Result<(), crate::error::AppError> {
        if let Some(summary) = &self.supplier_summary {
            database
                .body_archive()?
                .publish_supplier_summary(self.tenant_id, self.request_id, summary)
                .await?;
        }
        Ok(())
    }

    fn client_disconnected(&self) -> bool {
        self.terminal_cause.as_deref()
            == Some(crate::model::RequestTerminalCause::ClientDisconnected.as_str())
    }

    fn financial_evidence_unavailable(&self) -> bool {
        self.usage_basis != Some(crate::model::RequestUsageBasis::ProviderReported)
            && !self.transport_not_delivered
            && self.terminal_cause.as_deref()
                != Some(crate::model::RequestTerminalCause::GatewayPreAdmission.as_str())
    }

    fn operational_digest(&self) -> Result<String, crate::error::AppError> {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "version": 1, "claim": self.claim, "receipt_id": self.receipt_id,
            "terminal": self.operational_terminal, "attribution": self.attribution,
        }))
        .map_err(|_| crate::error::AppError::internal("pending_terminal_operational_digest_1"))?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    fn operational_fields_match(&self) -> bool {
        let Some(terminal) = self.operational_terminal.as_ref() else {
            return false;
        };
        self.status_code == terminal.status_code
            && self.error_code == terminal.error_code
            && self.terminal_cause == terminal.terminal_cause
            && self.duration_ms == terminal.duration_ms
            && self.first_output_ms == terminal.first_output_ms
            && self.generation_duration_ms == terminal.generation_duration_ms
            && self.response_object == terminal.response_object
    }

    fn terminal(&self) -> Result<FinishProxyRequest<'_>, crate::error::AppError> {
        use crate::model::RequestTerminalCause::*;
        let terminal_cause = self
            .terminal_cause
            .as_ref()
            .map(|value| {
                [
                    GatewayPreAdmission,
                    UpstreamHttpStatus,
                    ClientDisconnected,
                    TransportTimeout,
                    TransportOuterDeadline,
                    TransportConnectionReset,
                    TransportHttp2Reset,
                    TransportHttp2GoAway,
                    TransportBody,
                    TransportDecode,
                    TransportRequest,
                    TransportOther,
                    Http2Reset,
                    Http2GoAway,
                    ReadTimeout,
                    RequestTimeout,
                    StreamReadError,
                ]
                .into_iter()
                .find(|cause| cause.as_str() == value.as_str())
                .ok_or(crate::error::AppError::internal(
                    "pending_terminal_terminal_1",
                ))
            })
            .transpose()?;
        if !self.valid_financial_contract()
            || self
                .input_token_ceiling
                .checked_add(self.output_token_ceiling)
                != Some(self.reservation.reserved_tokens)
        {
            return Err(crate::error::AppError::internal(
                "pending_terminal_terminal_2",
            ));
        }
        Ok(FinishProxyRequest {
            terminal_cause,
            usage_basis: self.usage_basis,
            first_output_ms: self.first_output_ms,
            generation_duration_ms: self.generation_duration_ms,
            request_id: self.request_id,
            tenant_id: self.tenant_id,
            reservation: &self.reservation,
            input_token_ceiling: self.input_token_ceiling,
            output_token_ceiling: self.output_token_ceiling,
            requested_service_tier: self.requested_service_tier.as_deref(),
            status_code: self.status_code,
            duration_ms: self.duration_ms,
            usage: self.usage.usage(),
            error_code: self.error_code.as_deref(),
            response_object: &self.response_object,
            routing_session_id: self.routing_session_id.as_deref(),
            routing_terminal_observed_at: self.routing_terminal_observed_at,
            conversation: self
                .conversation
                .as_ref()
                .filter(|_| !self.separate_conversation || self.claim.is_none())
                .map(|conversation| crate::db::ProxyConversationInput {
                    key: &conversation.key,
                    request_json: &conversation.request_json,
                    hints: &conversation.hints,
                    client_name: conversation.client_name.as_deref(),
                    upstream_response_id: conversation.upstream_response_id.as_deref(),
                }),
        })
    }
}

// ACKs belong to exactly one receipt, never shared across receipts or recoveries.
// Failed and cancelled initializers leave the write retryable.
#[derive(Default)]
struct ReceiptWrites {
    // Different receipts for the same request must arbitrate independently,
    // but must not park a second connection behind the same owner row.
    owner: Arc<tokio::sync::Mutex<()>>,
    // Cache the immutable partition pin, not a mutable archive locator.
    operational: tokio::sync::OnceCell<Option<i64>>,
    unknown: tokio::sync::OnceCell<()>,
}

impl ReceiptWrites {
    async fn mark_unknown(
        &self,
        database: &Database,
        claim: &crate::db::PendingProxySettlementClaim,
    ) -> Result<(), crate::error::AppError> {
        self.unknown
            .get_or_try_init(|| database.mark_pending_proxy_settlement_unknown(claim))
            .await
            .copied()
    }
}

// Recovery borrows the journal only while its future is alive. Cancellation
// must release the in-memory claim, never the durable receipt or a successor.
struct RecoveryEntry<'a> {
    journal: &'a Journal,
    receipt_id: Uuid,
    writes: Arc<ReceiptWrites>,
}

impl Drop for RecoveryEntry<'_> {
    fn drop(&mut self) {
        let mut pending = self
            .journal
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if pending
            .get(&self.receipt_id)
            .is_some_and(|entry| entry.recovered && Arc::ptr_eq(&entry.writes, &self.writes))
        {
            pending.remove(&self.receipt_id);
        }
    }
}

type ReceiptCopies = Vec<(String, blake3::Hash)>;

struct Pending {
    copies: ReceiptCopies,
    snapshot: Arc<Snapshot>,
    activity: Option<ProxyLifecycleActivity>,
    disconnected_owner: Option<super::owner::RequestOwnerLease>,
    retained: Option<Box<dyn Send>>,
    running: bool,
    retry_after: tokio::time::Instant,
    authority_delay: Duration,
    durable: bool,
    applied: bool,
    reconcile: bool,
    operational_running: bool,
    operational_attempted: bool,
    writes: Arc<ReceiptWrites>,
    conversation_enqueued: bool,
    operational_reconcile: bool,
    preparation: Option<Preparation>,
    decode_permit_retained: Option<Box<dyn Send>>,
    /// 对话还在异步整理时，收据还不能对外比较。整理完才会带上 request_json。
    conversation_pending: bool,
    preparation_running: bool,
    recovered: bool,
    publication_running: bool,
    publication_retry_after: tokio::time::Instant,
    snapshot_revision: u64,
    published_revision: Option<u64>,
    release_on_publication: Option<u64>,
    retiring: bool,
}

type Preparation =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<PreparedConversation>> + Send>>;

const AWAITING_EVIDENCE_CAPACITY: usize = 65_536;

#[derive(Default)]
struct AwaitingEvidence {
    entries: HashMap<Uuid, ([u8; 32], Option<[u8; 32]>)>,
}

impl AwaitingEvidence {
    fn remember(&mut self, id: Uuid, digest: [u8; 32]) {
        // Keep the admitted working set stable across ordered scans. FIFO/LRU
        // eviction would turn an oversized archive into an all-miss ring.
        if !self.entries.contains_key(&id) && self.entries.len() == AWAITING_EVIDENCE_CAPACITY {
            return;
        }
        self.entries.insert(id, (digest, None));
    }
}

#[derive(Clone)]
struct ReceiptNamespaces {
    generation: u64,
    started: tokio::time::Instant,
    names: Arc<[String]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReceiptPath {
    Local,
    Orphan,
    Database,
}

struct Observation {
    digest: blake3::Hash,
    started: u64,
    path: ReceiptPath,
    seen: bool,
}

type ReceiptDiscovery = DiscoveryWindow<AWAITING_EVIDENCE_CAPACITY>;
// A receipt is not a unique DB key. Index handoffs by receipt without
// conflating requests or walking every waiter for each arriving probe.
type RecoveryKey = (Uuid, Uuid);
type RecoveryWaiters = BTreeMap<RecoveryKey, crate::db::PendingProxySettlementRecovery>;

#[derive(Default)]
struct RecoveryQueue {
    waiting: RecoveryWaiters,
    ready: VecDeque<RecoveryKey>,
    queued: HashSet<RecoveryKey>,
}

impl RecoveryQueue {
    fn schedule_inventory(&mut self) {
        self.ready.extend(
            self.waiting
                .keys()
                .copied()
                .filter(|key| self.queued.insert(*key)),
        );
    }

    fn schedule_handoffs(&mut self, ids: HashSet<Uuid>) {
        for id in ids {
            self.ready.extend(
                self.waiting
                    .range((id, Uuid::nil())..=(id, Uuid::max()))
                    .map(|(key, _)| *key)
                    .filter(|key| self.queued.insert(*key)),
            );
        }
    }

    async fn recheck_batch(
        &mut self,
        database: &Database,
        report: &mut PendingProxySettlementRecoveryReport,
    ) -> Result<Vec<crate::db::PendingProxySettlementRecovery>, crate::error::AppError> {
        let batch: Vec<_> = self
            .ready
            .drain(..self.ready.len().min(RECOVERY_BATCH_SIZE))
            .collect();
        let expected: Vec<_> = batch
            .iter()
            .filter_map(|key| self.waiting.get(key))
            .collect();
        match database.recheck_pending_proxy_settlements(&expected).await {
            Ok(confirmed) => {
                report.scanned = expected.len() as u64;
                for key in batch {
                    self.queued.remove(&key);
                    self.waiting.remove(&key);
                }
                Ok(confirmed)
            }
            Err(error) => {
                // Keep the original authority, but do not let a broken batch
                // repeatedly displace the unprocessed tail.
                self.ready.extend(batch);
                Err(error)
            }
        }
    }
}

#[derive(Default)]
struct DiscoveryWindow<const CAPACITY: usize> {
    // Advance before LIST starts, not when its result is published. An
    // already-running discovery cannot cover evidence first seen during it.
    started: u64,
    pending: HashMap<Uuid, Observation>,
    cursor: Option<Uuid>,
    priority: Option<Uuid>,
    skipped: Option<Uuid>,
    probe_generation: u64,
    probes: HashMap<Uuid, Probe>,
    handoffs: HashSet<Uuid>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Probe {
    Claimed,
    DatabaseWaiting,
    // Local/orphan validation cannot adjudicate historical-only or
    // incompatible sources. Allow the DB owner one independent validation.
    DatabaseOnly,
}

impl<const CAPACITY: usize> DiscoveryWindow<CAPACITY> {
    // Retained evidence owns its slot until rechecked. Reserve one free slot
    // for the next skipped UUID in circular order, even if the same prefix
    // keeps returning. The rest of the window can fill in scan order.
    fn admit(&mut self, id: Uuid, generation: u64) -> bool {
        if generation < self.probe_generation {
            return false;
        }
        if generation != self.probe_generation {
            self.probes.clear();
            // The complete new inventory wakes all DB waiters. Handoffs
            // only confer permission within their original probe generation.
            self.handoffs.clear();
            self.probe_generation = generation;
            self.priority = self.skipped.take();
        }
        if self.pending.contains_key(&id) {
            return true;
        }
        let reserved = usize::from(self.priority.is_some_and(|next| next != id));
        if self.pending.len() + reserved < CAPACITY {
            return true;
        }
        // Count skipped IDs on both sides of the priority's position in
        // the stream. Reverse-order scans must not keep wrapping to its head.
        let pivot = self.priority.or(self.cursor);
        let order = |candidate: Uuid| {
            (
                Some(candidate) != self.priority,
                Some(candidate) <= pivot,
                candidate,
            )
        };
        if self.skipped.is_none_or(|next| order(id) < order(next)) {
            self.skipped = Some(id);
        }
        false
    }

    // A successful full pass, not the namespace clock, establishes that
    // an observation's source disappeared. Slow scans may span many LISTs.
    fn finish_pass(&mut self, path: ReceiptPath) {
        self.pending
            .retain(|_, entry| entry.path != path || std::mem::take(&mut entry.seen));
    }

    // Coalesce before GET without retaining receipt bodies or holding a lock
    // across I/O. At capacity only this optimization is bypassed.
    fn claim(&mut self, id: Uuid, generation: u64, path: ReceiptPath) -> bool {
        if !self.admit(id, generation) {
            return false;
        }
        if let Some(entry) = self.pending.get_mut(&id)
            && entry.path == path
        {
            entry.seen = true;
        }
        if let Some(state) = self.probes.get_mut(&id) {
            if path == ReceiptPath::Database {
                if *state == Probe::DatabaseOnly {
                    *state = Probe::Claimed;
                    return true;
                }
                *state = Probe::DatabaseWaiting;
            }
            return false;
        }
        if self.probes.len() < CAPACITY {
            self.probes.insert(id, Probe::Claimed);
        }
        true
    }

    fn verified(
        &mut self,
        id: Uuid,
        digest: blake3::Hash,
        generation: u64,
        path: ReceiptPath,
    ) -> bool {
        if !self.admit(id, generation) {
            return false;
        }
        if let Some(previous) = self.pending.get(&id)
            && previous.digest == digest
        {
            if generation > previous.started {
                self.pending.remove(&id);
                return true;
            }
            return false;
        }
        if self.priority == Some(id) {
            self.cursor = self.priority.take();
            if self.skipped == Some(id) {
                self.skipped = None;
            }
        }
        self.pending.insert(
            id,
            Observation {
                digest,
                started: self.started,
                path,
                seen: true,
            },
        );
        false
    }
}

impl ReceiptNamespaces {
    fn fresh(&self) -> bool {
        self.started.elapsed() < RECOVERY_MAX_INTERVAL
    }
}

pub(crate) struct Journal {
    directory: PathBuf,
    database: Database,
    archive: Option<crate::archive::ArchiveStore>,
    receipt_namespaces: tokio::sync::watch::Sender<Option<ReceiptNamespaces>>,
    db_handoff: Notify,
    receipt_discovery: Mutex<ReceiptDiscovery>,
    pending: Mutex<HashMap<Uuid, Pending>>,
    awaiting_evidence: Mutex<AwaitingEvidence>,
    claims: Mutex<HashMap<Uuid, ClaimState>>,
    wake: Notify,
    progress: Notify,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    recovery_worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    tasks: Mutex<Vec<(Work, tokio::task::JoinHandle<()>)>>,
    publication_permits: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    publication_failures: AtomicU64,
    #[cfg(test)]
    writer_gate: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    operational_gate: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    publication_gate: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    retirement_gate: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    preparation_gate: Arc<tokio::sync::Semaphore>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PendingProxySettlementRecoveryReport {
    pub scanned: u64,
    pub settled: u64,
    pub awaiting_evidence: u64,
    pub missing_receipt: u64,
    pub incompatible_receipt: u64,
    incompatible_by_reason: std::collections::BTreeMap<ReceiptMismatch, u64>,
    pub deferred: u64,
    discovery_overflow: u64,
}

impl PendingProxySettlementRecoveryReport {
    fn defer_source<const CAPACITY: usize>(
        &mut self,
        waiting: &mut RecoveryWaiters,
        mut candidate: crate::db::PendingProxySettlementRecovery,
        error: &crate::error::AppError,
    ) {
        self.deferred += 1;
        if error.diagnostic_category() != "terminal_receipt_discovery_pending" {
            return;
        }
        // No eviction: overflow remains eligible for the periodic DB cursor.
        if waiting.len() >= CAPACITY {
            self.discovery_overflow += 1;
            return;
        }
        // Retain only the claim, receipt ID and digest. Refresh the mutable
        // annotation from the database; no receipt bytes or contract JSON.
        candidate.unknown_reason = None;
        waiting.insert(
            (candidate.receipt_id, candidate.claim.request_id),
            candidate,
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ReceiptMismatch {
    Decode,
    LegacyDispatchWithoutModel,
    Identity,
    Claim,
    OperationalFields,
    InvalidTerminal,
    OperationalDigest,
    ConflictingCopies,
}

enum RecoveryReceipt {
    Missing,
    Incompatible(ReceiptMismatch),
    Ready(Box<Snapshot>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryLane {
    Local,
    LocalOnly,
    Namespaces,
    Orphans,
}

#[derive(Default)]
struct ControlScan {
    // A failed delimiter LIST backs off the lane, not each subsequent file.
    resume: Option<(tokio::fs::ReadDir, tokio::fs::DirEntry)>,
}

impl RecoveryLane {
    fn minimum_interval(self) -> Duration {
        match self {
            Self::Local => RECOVERY_MIN_INTERVAL,
            _ => DISCOVERY_MIN_INTERVAL,
        }
    }

    fn for_role(role: RuntimeRole) -> &'static [Self] {
        match role {
            // Control neither serves proxy traffic nor runs the DB recovery
            // cursor. It can still inherit a spool from an earlier process.
            RuntimeRole::Control => &[Self::LocalOnly],
            RuntimeRole::Gateway | RuntimeRole::Worker | RuntimeRole::All => {
                &[Self::Local, Self::Namespaces, Self::Orphans]
            }
            RuntimeRole::ConversationProjector => &[],
        }
    }
}

struct ClaimState {
    writes: Arc<ReceiptWrites>,
    claim: crate::db::PendingProxySettlementClaim,
    body_backup: bool,
    transport_not_delivered: bool,
    unknown: bool,
    running: bool,
}

enum Work {
    Receipt(Uuid),
    Operational(Uuid),
    Unknown(Uuid),
    Preparation(Uuid),
    Publication(Uuid),
}

// Only DB-backed recovery can prove the old v1 attribution against a stored
// operational digest. Keep local/orphan replay and new writes on the current wire.
fn legacy_recovery_snapshot(bytes: &[u8]) -> Result<Snapshot, ReceiptMismatch> {
    use serde_json::Value;

    let Ok(Value::Object(mut fields)) =
        crate::gateway_body::unique_json::parse_unique_json_slice(bytes)
    else {
        return Err(ReceiptMismatch::Decode);
    };
    if fields.contains_key("attribution")
        || fields.get("version").and_then(Value::as_u64) != Some(1)
    {
        return Err(ReceiptMismatch::Decode);
    }
    let Some(Value::Bool(keep_selected)) = fields.remove("keep_selected") else {
        return Err(ReceiptMismatch::Decode);
    };
    let dispatch = fields
        .remove("last_dispatched")
        .ok_or(ReceiptMismatch::Decode)?;
    let ids = serde_json::from_value::<Option<(Uuid, Uuid)>>(dispatch)
        .map_err(|_| ReceiptMismatch::Decode)?;
    let attribution = match (keep_selected, ids) {
        (true, None) => ProxyRequestUpstreamAttribution::KeepSelected,
        (false, None) => ProxyRequestUpstreamAttribution::LastDispatched(None),
        // A pair cannot prove the model sent. Never substitute the selected route.
        (false, Some(_)) => return Err(ReceiptMismatch::LegacyDispatchWithoutModel),
        (true, Some(_)) => return Err(ReceiptMismatch::Decode),
    };
    fields.insert(
        "attribution".into(),
        serde_json::to_value(attribution).map_err(|_| ReceiptMismatch::Decode)?,
    );
    serde_json::from_value(Value::Object(fields)).map_err(|_| ReceiptMismatch::Decode)
}

fn recovery_snapshot(
    bytes: &[u8],
    candidate: &crate::db::PendingProxySettlementRecovery,
) -> Result<Snapshot, ReceiptMismatch> {
    let (mut snapshot, legacy) = match serde_json::from_slice::<Snapshot>(bytes) {
        Ok(snapshot) => (snapshot, false),
        Err(_) => (legacy_recovery_snapshot(bytes)?, true),
    };
    if snapshot.receipt_id != candidate.receipt_id
        || snapshot.request_id != candidate.claim.request_id
        || snapshot.tenant_id != candidate.claim.tenant_id
    {
        return Err(ReceiptMismatch::Identity);
    }
    if snapshot.claim.as_ref() != Some(&candidate.claim) {
        return Err(ReceiptMismatch::Claim);
    }
    if !snapshot.operational_fields_match() {
        return Err(ReceiptMismatch::OperationalFields);
    }
    let input = snapshot
        .terminal()
        .map_err(|_| ReceiptMismatch::InvalidTerminal)?;
    if snapshot.operational_digest().ok().as_deref() != Some(candidate.operational_digest.as_str())
    {
        return Err(ReceiptMismatch::OperationalDigest);
    }
    if legacy
        && snapshot.attribution == ProxyRequestUpstreamAttribution::LastDispatched(None)
        && snapshot.transport_not_delivered
        && confirmed_not_executed(&input, snapshot.transport_not_delivered)
    {
        snapshot.legacy_undelivered_digest = Some(candidate.operational_digest.clone());
    }
    Ok(snapshot)
}

fn verified_recovery_snapshot(
    sources: Vec<bytes::Bytes>,
    candidate: &crate::db::PendingProxySettlementRecovery,
    pinned: bool,
    copies: &mut ReceiptCopies,
) -> RecoveryReceipt {
    let mut rejected = RecoveryReceipt::Missing;
    let mut selected: Option<Snapshot> = None;
    let mut selected_value = None;
    for (index, bytes) in sources.into_iter().enumerate() {
        let mut snapshot = match recovery_snapshot(&bytes, candidate) {
            Ok(snapshot) => snapshot,
            Err(reason) if pinned => return RecoveryReceipt::Incompatible(reason),
            Err(reason) => {
                // Unpinned legacy recovery only owns the first (current) key.
                // A historical match cannot authorize retiring a rejected current copy.
                if index == 0 {
                    copies.clear();
                    rejected = RecoveryReceipt::Incompatible(reason);
                }
                continue;
            }
        };
        // The database says this settlement is still pending. A receipt-local
        // ACK is historical bookkeeping and must never suppress the guarded
        // financial transaction.
        snapshot.financial_ack = None;
        if let Some(first) = &mut selected {
            // Only overlapping receipt sources need a normalized comparison.
            let existing = selected_value.get_or_insert_with(|| serde_json::to_value(&*first));
            let (Ok(existing), Ok(value)) = (existing, serde_json::to_value(&snapshot)) else {
                return RecoveryReceipt::Incompatible(ReceiptMismatch::ConflictingCopies);
            };
            if *existing != value {
                return RecoveryReceipt::Incompatible(ReceiptMismatch::ConflictingCopies);
            }
            // A current copy must never inherit the legacy exception.
            if snapshot.legacy_undelivered_digest.is_none() {
                first.legacy_undelivered_digest = None;
            }
        } else {
            selected = Some(snapshot);
        }
    }
    match selected {
        Some(snapshot) => RecoveryReceipt::Ready(Box::new(snapshot)),
        None => rejected,
    }
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn new(directory: PathBuf, database: Database) -> Arc<Self> {
        Self::create(directory, database, None, Some(RuntimeRole::All))
    }

    #[cfg(test)]
    pub(crate) fn with_archive(
        directory: PathBuf,
        database: Database,
        archive: crate::archive::ArchiveStore,
    ) -> Arc<Self> {
        Self::create(directory, database, Some(archive), Some(RuntimeRole::All))
    }

    pub(crate) fn with_background(
        directory: PathBuf,
        database: Database,
        archive: crate::archive::ArchiveStore,
        background: Option<RuntimeRole>,
    ) -> Arc<Self> {
        Self::create(directory, database, Some(archive), background)
    }

    fn create(
        directory: PathBuf,
        database: Database,
        archive: Option<crate::archive::ArchiveStore>,
        background: Option<RuntimeRole>,
    ) -> Arc<Self> {
        Self::create_with_cadence(
            directory,
            database,
            archive,
            background,
            RecoveryLane::minimum_interval,
        )
    }

    #[cfg(test)]
    pub(crate) fn replacement_for_test(
        directory: PathBuf,
        database: Database,
        archive: crate::archive::ArchiveStore,
    ) -> Arc<Self> {
        // A replacement must observe the same bytes across distinct inventories.
        // Accelerate only its scan clocks, including local and orphan rescans.
        Self::create_with_cadence(
            directory,
            database,
            Some(archive),
            Some(RuntimeRole::All),
            |_| Duration::from_millis(50),
        )
    }

    fn create_with_cadence(
        directory: PathBuf,
        database: Database,
        archive: Option<crate::archive::ArchiveStore>,
        background: Option<RuntimeRole>,
        cadence: fn(RecoveryLane) -> Duration,
    ) -> Arc<Self> {
        let journal = Arc::new(Self {
            directory,
            database: database.clone(),
            archive,
            receipt_namespaces: tokio::sync::watch::channel(None).0,
            db_handoff: Notify::new(),
            receipt_discovery: Mutex::default(),
            pending: Mutex::new(HashMap::new()),
            awaiting_evidence: Mutex::new(AwaitingEvidence::default()),
            claims: Mutex::new(HashMap::new()),
            wake: Notify::new(),
            progress: Notify::new(),
            worker: Mutex::new(None),
            recovery_worker: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
            publication_permits: Arc::new(tokio::sync::Semaphore::new(
                RECEIPT_PUBLICATION_CONCURRENCY,
            )),
            #[cfg(test)]
            publication_failures: AtomicU64::new(0),
            #[cfg(test)]
            writer_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            operational_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            publication_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            retirement_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            preparation_gate: Arc::new(tokio::sync::Semaphore::new(1)),
        });
        let lanes = background.map(RecoveryLane::for_role).unwrap_or_default();
        if lanes.is_empty() {
            return journal;
        }
        let recovery_database = database.clone();
        let weak = Arc::downgrade(&journal);
        let worker = tokio::spawn(async move {
            while let Some(journal) = weak.upgrade() {
                journal.reap().await;
                journal.start_operational();
                journal.start_preparations();
                journal.start_pending(&database);
                journal.start_unknown(&database);
                journal.progress.notify_waiters();
                tokio::select! {
                    _ = journal.wake.notified() => {},
                    _ = tokio::time::sleep(RETRY_INTERVAL) => {},
                }
                drop(journal);
            }
        });
        *journal
            .worker
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(worker);
        let weak = Arc::downgrade(&journal);
        let recovery =
            tokio::spawn(async move {
                // One cancellation boundary, independent clocks. A paginated scan
                // can stay open for hours without delaying local or DB recovery.
                futures_util::future::join_all(lanes.iter().copied().map(|lane| {
                    Self::recovery_loop(&weak, &recovery_database, lane, cadence(lane))
                }))
                .await;
            });
        *journal
            .recovery_worker
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(recovery);
        journal
    }

    #[cfg(test)]
    pub(crate) fn background_started_for_test(&self) -> bool {
        self.worker.lock().unwrap().is_some() || self.recovery_worker.lock().unwrap().is_some()
    }

    pub(crate) async fn drain(&self) {
        self.wake.notify_one();
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            let drained = self
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .values()
                .all(|entry| {
                    entry.reconcile
                        && entry.durable
                        && entry.published_revision == Some(entry.snapshot_revision)
                        && !entry.publication_running
                        && !entry.running
                        && !entry.operational_running
                        && !entry.conversation_pending
                        && (entry.snapshot.claim.is_none()
                            || entry.writes.operational.initialized()
                            || entry.operational_reconcile)
                        && (!entry.writes.unknown.initialized() || entry.conversation_enqueued)
                })
                && self
                    .claims
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .is_empty()
                && self
                    .tasks
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .is_empty();
            if drained {
                return;
            }
            progress.await;
        }
    }

    async fn reap(&self) {
        let finished = {
            let mut tasks = self.tasks.lock().unwrap_or_else(|error| error.into_inner());
            let mut finished = Vec::new();
            let mut index = 0;
            while index < tasks.len() {
                if tasks[index].1.is_finished() {
                    finished.push(tasks.swap_remove(index));
                } else {
                    index += 1;
                }
            }
            finished
        };
        for (work, task) in finished {
            if task.await.is_err() {
                let request_id = match work {
                    Work::Receipt(receipt_id) => {
                        let mut pending = self
                            .pending
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        if let Some(entry) = pending.get_mut(&receipt_id) {
                            entry.running = false;
                            entry.snapshot.request_id
                        } else {
                            continue;
                        }
                    }
                    Work::Operational(receipt_id) => {
                        let mut pending = self
                            .pending
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        if let Some(entry) = pending.get_mut(&receipt_id) {
                            entry.operational_running = false;
                            entry.operational_attempted = true;
                            entry.disconnected_owner = None;
                            entry.snapshot.request_id
                        } else {
                            continue;
                        }
                    }
                    Work::Unknown(request_id) => {
                        if let Some(entry) = self
                            .claims
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .get_mut(&request_id)
                        {
                            entry.running = false;
                        }
                        request_id
                    }
                    Work::Preparation(receipt_id) => {
                        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                        let Some(entry) = pending.get_mut(&receipt_id) else {
                            continue;
                        };
                        entry.preparation_running = false;
                        entry.conversation_pending = false;
                        // Persisted ConversationState::Pending stays unchanged:
                        // an interrupted future is not a completed pending write.
                        entry.snapshot.request_id
                    }
                    Work::Publication(receipt_id) => {
                        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                        let Some(entry) = pending.get_mut(&receipt_id) else {
                            continue;
                        };
                        entry.publication_running = false;
                        entry.publication_retry_after =
                            tokio::time::Instant::now() + RETRY_INTERVAL;
                        entry.snapshot.request_id
                    }
                };
                tracing::error!(%request_id, financial_state = "unknown", "pending terminal worker interrupted; evidence retained for supervised retry");
            }
        }
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for entry in pending
            .values_mut()
            .filter(|entry| entry.durable && entry.reconcile && !entry.running)
        {
            if entry.snapshot.separate_conversation {
                // Keep the small recovery seed until source ownership transfers.
                continue;
            }
            // An unknown receipt keeps its parsed conversation only while
            // that is the sole copy: once the pending write outbox row holds
            // the payload, the evidence is durable and the compact disk
            // receipt identifies the financial hold. Retaining the
            // conversation after that is what made gateway memory grow
            // without bound under quota-rejection traffic, and a restart
            // already recovers from the conversation-less disk receipt, so
            // nothing after enqueue may depend on the in-memory value.
            let keep_unknown_conversation = entry.writes.unknown.initialized()
                && entry.snapshot.claim.is_some()
                && entry.snapshot.usage_basis
                    != Some(crate::model::RequestUsageBasis::ProviderReported)
                && !entry.conversation_enqueued;
            if !keep_unknown_conversation
                && let Some(snapshot) = Arc::get_mut(&mut entry.snapshot)
                && snapshot.conversation.take().is_some()
            {
                entry.snapshot_revision += 1;
            }
            // The budgeted body can leave once its pending write is durable.
            // Until then the permit stays with the unenqueued evidence.
            if !keep_unknown_conversation || entry.conversation_enqueued {
                entry.decode_permit_retained = None;
            }
        }
    }

    pub(crate) fn submit_with_preparation(
        &self,
        mut snapshot: Snapshot,
        retained: impl Send + 'static,
        conversation_seed: Option<OwnedConversation>,
        preparation: impl std::future::Future<Output = Option<PreparedConversation>> + Send + 'static,
    ) -> Uuid {
        snapshot.conversation_state = if conversation_seed.is_some() {
            ConversationState::Pending
        } else {
            ConversationState::NotRequested
        };
        let request_id = snapshot.request_id;
        let receipt_id = snapshot.receipt_id;
        let mut writes = ReceiptWrites::default();
        snapshot.claim = self.take_claim_state(request_id).map(|entry| {
            writes.owner = entry.writes.owner.clone();
            snapshot.transport_not_delivered = entry.transport_not_delivered;
            entry.claim
        });
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(existing) = pending
            .values()
            .find(|entry| entry.snapshot.request_id == request_id)
        {
            writes.owner = existing.writes.owner.clone();
            if snapshot.claim.is_none() {
                snapshot.claim = existing.snapshot.claim.clone();
                snapshot.transport_not_delivered = existing.snapshot.transport_not_delivered;
            }
            tracing::error!(%request_id, %receipt_id, financial_state = "unknown", "multiple terminal receipts retained for database arbitration");
        }
        if snapshot.claim.is_none() || self.archive.is_none() {
            snapshot.separate_conversation = false;
        } else if snapshot.separate_conversation {
            snapshot.conversation = conversation_seed;
        }
        let conversation_pending = !snapshot.separate_conversation
            || snapshot.conversation_state == ConversationState::Pending;
        pending.insert(
            receipt_id,
            Pending {
                snapshot: Arc::new(snapshot),
                copies: Vec::new(),
                activity: None,
                disconnected_owner: None,
                retained: Some(Box::new(retained)),
                running: false,
                retry_after: tokio::time::Instant::now(),
                authority_delay: RETRY_INTERVAL,
                durable: false,
                applied: false,
                reconcile: false,
                operational_running: false,
                operational_attempted: false,
                writes: Arc::new(writes),
                conversation_enqueued: false,
                operational_reconcile: false,
                preparation: Some(Box::pin(preparation)),
                decode_permit_retained: None,
                conversation_pending,
                preparation_running: false,
                recovered: false,
                publication_running: false,
                publication_retry_after: tokio::time::Instant::now(),
                snapshot_revision: 0,
                published_revision: None,
                release_on_publication: None,
                retiring: false,
            },
        );
        tracing::info!(%request_id, %receipt_id, financial_state = "pending_unacknowledged", "terminal responsibility accepted in memory; journal durability not acknowledged");
        self.wake.notify_one();
        receipt_id
    }

    async fn record_operational_receipt(
        &self,
        database: &Database,
        receipt_id: Uuid,
    ) -> Result<(), crate::error::AppError> {
        let (snapshot, writes) = {
            let pending = self
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(entry) = pending.get(&receipt_id) else {
                return Ok(());
            };
            (entry.snapshot.clone(), entry.writes.clone())
        };
        writes
            .operational
            .get_or_try_init(|| self.write_operational(database, &snapshot, &writes))
            .await
            .map(|_| ())
    }

    async fn write_operational(
        &self,
        database: &Database,
        snapshot: &Snapshot,
        writes: &ReceiptWrites,
    ) -> Result<Option<i64>, crate::error::AppError> {
        let request_id = snapshot.request_id;
        if snapshot.claim.is_none() {
            // Legacy claimless finish owns both the financial transaction and
            // conversation. Its background attempt waits for preparation.
            return Ok(None);
        }
        let receipt_id = snapshot.receipt_id;
        let claim = snapshot
            .claim
            .as_ref()
            .ok_or(crate::error::AppError::internal(
                "pending_terminal_record_operational_observation_1",
            ))?;
        let terminal = snapshot.operational_terminal.as_ref().ok_or_else(|| {
            crate::error::AppError::Conflict("operational observation unavailable".into())
        })?;
        let expected_digest = snapshot.operational_digest()?;
        let attribution = snapshot.attribution.clone();
        let ack = if snapshot.client_disconnected() {
            database
                .observe_disconnect_write(claim, receipt_id, terminal, attribution, &writes.owner, || {
                    if self.release_disconnected_owner(receipt_id) {
                        tracing::warn!(%request_id, %receipt_id, "disconnect writer stalled; released renewal");
                    }
                })
                .await?
        } else {
            let _turn = writes.owner.lock().await;
            database
                .record_pending_proxy_operational_terminal(claim, receipt_id, terminal, attribution)
                .await?
        };
        if ack.request_id != request_id
            || ack.reservation_id != claim.reservation_id
            || ack.fence != claim.fence
            || ack.receipt_id != receipt_id
            || ack.operational_digest != expected_digest
        {
            return Err(crate::error::AppError::Conflict(
                "operational acknowledgement mismatch".into(),
            ));
        }
        tracing::info!(%request_id, %receipt_id, operational_state = "acknowledged", "runtime terminal recorded independently of financial settlement");
        Ok(Some(ack.request_created_at))
    }

    pub(crate) fn register_claim(
        &self,
        claim: crate::db::PendingProxySettlementClaim,
        body_backup: bool,
    ) {
        self.claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(
                claim.request_id,
                ClaimState {
                    writes: Arc::default(),
                    claim,
                    body_backup,
                    transport_not_delivered: false,
                    unknown: false,
                    running: false,
                },
            );
    }

    pub(crate) fn has_claim(&self, request_id: Uuid) -> bool {
        self.claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains_key(&request_id)
    }

    // Capture before submission moves the claim into a receipt. Share only
    // the request's write turn, never its ACK cells or settlement authority.
    pub(crate) fn response_write_turn(
        &self,
        identity: crate::db::ArchiveSpoolIdentity,
    ) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&identity.request_id)
            .filter(|entry| {
                entry.claim.tenant_id == identity.tenant_id
                    && entry.claim.reservation_id == identity.reservation_id
            })
            .map(|entry| entry.writes.owner.clone())
    }

    fn take_claim_state(&self, request_id: Uuid) -> Option<ClaimState> {
        self.claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&request_id)
    }

    pub(crate) fn take_claim(
        &self,
        request_id: Uuid,
    ) -> Option<(crate::db::PendingProxySettlementClaim, bool)> {
        self.take_claim_state(request_id)
            .map(|entry| (entry.claim, entry.transport_not_delivered))
    }

    pub(crate) fn record_transport_non_delivery(
        &self,
        request_id: Uuid,
        all_attempts_not_delivered: bool,
    ) {
        if let Some(entry) = self
            .claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_mut(&request_id)
        {
            entry.transport_not_delivered = all_attempts_not_delivered;
        }
    }

    pub(crate) fn submit_unobserved(
        self: &Arc<Self>,
        request_id: Uuid,
        reservation: &UsageReservation,
        duration_ms: i64,
        terminal: (i64, &str, ProxyRequestUpstreamAttribution),
        cause: Option<crate::model::RequestTerminalCause>,
        stage: &'static str,
    ) {
        let claim = self
            .claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&request_id)
            .map(|entry| (entry.claim.clone(), entry.body_backup));
        let Some((claim, body_backup)) = claim else {
            return;
        };
        let response_object = if body_backup {
            format!("gap://{request_id}/response")
        } else {
            crate::BODY_BACKUP_DISABLED.to_owned()
        };
        let snapshot = Snapshot::capture(
            FinishProxyRequest {
                terminal_cause: cause,
                usage_basis: Some(crate::model::RequestUsageBasis::NotObserved),
                first_output_ms: None,
                generation_duration_ms: None,
                request_id,
                tenant_id: claim.tenant_id,
                reservation,
                input_token_ceiling: claim.input_token_ceiling,
                output_token_ceiling: claim.output_token_ceiling,
                requested_service_tier: Some(&claim.requested_service_tier),
                status_code: terminal.0,
                duration_ms,
                usage: TokenUsage::default(),
                error_code: Some(terminal.1),
                response_object: &response_object,
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            },
            terminal.2,
            None,
            false,
            stage,
        );
        let receipt_id = self.submit_with_preparation(snapshot, (), None, async { None });
        self.start_operational_observation(receipt_id);
    }

    pub(crate) fn mark_unknown(&self, request_id: Uuid) {
        if let Some(entry) = self
            .claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_mut(&request_id)
        {
            entry.unknown = true;
            tracing::error!(%request_id, financial_state = "unknown", "dispatched request has no authoritative terminal receipt; registered financial responsibility remains pending");
            self.wake.notify_one();
        }
    }

    fn start_unknown(self: &Arc<Self>, database: &Database) {
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for entry in claims
            .values_mut()
            .filter(|entry| entry.unknown && !entry.running)
        {
            entry.running = true;
            let journal = self.clone();
            let database = database.clone();
            let claim = entry.claim.clone();
            let writes = entry.writes.clone();
            let request_id = claim.request_id;
            let task = tokio::spawn(async move {
                let _turn = writes.owner.lock().await;
                let result = database.mark_pending_proxy_settlement_unknown(&claim).await;
                if let Err(error) = &result {
                    tracing::error!(%request_id, financial_state = "unknown", error_category = error.diagnostic_category(), "unknown financial responsibility annotation requires retry");
                }
                let mut claims = journal
                    .claims
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if result.is_ok() {
                    claims.remove(&claim.request_id);
                } else if let Some(entry) = claims.get_mut(&claim.request_id) {
                    entry.running = false;
                }
            });
            self.tasks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push((Work::Unknown(request_id), task));
        }
    }

    // Unknown usage can be acknowledged before the actual disconnect is
    // recorded. Keep only the renewal handle, not a dispatch or activity slot.
    pub(crate) fn retain_disconnected_owner(
        &self,
        receipt_id: Uuid,
        activity: &mut ProxyLifecycleActivity,
    ) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = pending.get_mut(&receipt_id)
            && entry.snapshot.claim.is_some()
            && !entry.operational_attempted
            && !entry.operational_reconcile
            && !entry.writes.operational.initialized()
            && let Some(owner) = activity.owner.take()
        {
            entry.disconnected_owner = Some(owner);
        }
    }

    fn release_disconnected_owner(&self, receipt_id: Uuid) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&receipt_id)
            .and_then(|entry| entry.disconnected_owner.take())
            .is_some()
    }

    pub(crate) fn attach_activity(
        &self,
        request_id: Uuid,
        activity: ProxyLifecycleActivity,
    ) -> Result<(), ProxyLifecycleActivity> {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(entry) = pending.values_mut().find(|entry| {
            entry.snapshot.request_id == request_id
                && !entry.reconcile
                && !(entry.writes.operational.initialized()
                    && entry.snapshot.usage_basis
                        != Some(crate::model::RequestUsageBasis::ProviderReported))
        }) else {
            return Err(activity);
        };
        entry.activity = Some(activity);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn warm_terminal_connections_for_test(&self) {
        // SQLx can use different connections for the operational ACK and the
        // unknown-usage annotation. Load the schema on each without writing.
        for mut writer in self.database.hold_group_snapshot_pool_for_tests().await {
            sqlx::query(
                "SELECT EXISTS(SELECT 1 FROM proxy_operational_terminals), \
                        EXISTS(SELECT 1 FROM pending_proxy_settlements)",
            )
            .fetch_one(&mut *writer)
            .await
            .unwrap();
            writer.return_to_pool().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn register_response_turn_for_test(
        &self,
        id: crate::db::ArchiveSpoolIdentity,
        key_id: Uuid,
        account_id: Uuid,
    ) -> Arc<tokio::sync::Mutex<()>> {
        self.register_claim(
            crate::db::PendingProxySettlementClaim {
                request_id: id.request_id,
                tenant_id: id.tenant_id,
                reservation_id: id.reservation_id,
                key_id,
                account_id,
                owner_token: Uuid::now_v7(),
                fence: Uuid::now_v7(),
                contract_digest: String::new(),
                input_token_ceiling: 10,
                output_token_ceiling: 10,
                requested_service_tier: "default".into(),
            },
            true,
        );
        self.response_write_turn(id).unwrap()
    }

    #[cfg(test)]
    pub(crate) async fn hold_writer_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.writer_gate.clone().acquire_owned().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) fn holds_disconnect_lease(&self, request_id: Uuid) -> bool {
        self.pending.lock().unwrap().values().any(|entry| {
            entry.snapshot.request_id == request_id && entry.disconnected_owner.is_some()
        })
    }

    #[cfg(test)]
    pub(crate) async fn hold_operational_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.operational_gate.clone().acquire_owned().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) async fn hold_operational_retry_for_test(
        &self,
        request_id: Uuid,
    ) -> tokio::sync::OwnedSemaphorePermit {
        loop {
            let progress = self.progress.notified();
            let gate = self.hold_operational_for_test().await;
            if self.pending.lock().unwrap().values().any(|entry| {
                entry.snapshot.request_id == request_id
                    && entry.operational_attempted
                    && !entry.writes.operational.initialized()
                    && !entry.operational_reconcile
            }) {
                return gate;
            }
            drop(gate);
            progress.await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn hold_publication_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.publication_gate.clone().acquire_owned().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) async fn hold_preparation_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.preparation_gate.clone().acquire_owned().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) fn directory_for_test(&self) -> &std::path::Path {
        &self.directory
    }

    #[cfg(test)]
    pub(crate) fn receipt_jsons_for_test(&self) -> Vec<serde_json::Value> {
        let mut receipts: Vec<serde_json::Value> = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .filter(|entry| !entry.conversation_pending || entry.snapshot.separate_conversation)
            .filter_map(|entry| serde_json::to_value(entry.snapshot.as_ref()).ok())
            .collect();
        if let Ok(entries) = std::fs::read_dir(&self.directory) {
            for entry in entries
                .flatten()
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            {
                if let Ok(bytes) = std::fs::read(entry.path())
                    && let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes)
                    && !receipts
                        .iter()
                        .any(|existing| existing["receipt_id"] == value["receipt_id"])
                {
                    receipts.push(value);
                }
            }
        }
        receipts
    }

    #[cfg(test)]
    pub(crate) async fn recover_snapshot_for_test(
        &self,
        database: &Database,
        snapshot: serde_json::Value,
    ) -> bool {
        self.recover_one(
            database,
            serde_json::from_value(snapshot).unwrap(),
            Vec::new(),
        )
        .await
    }

    #[cfg(test)]
    pub(crate) fn awaiting_evidence_for_test(&self, receipt_id: Uuid) -> bool {
        self.awaiting_evidence
            .lock()
            .unwrap()
            .entries
            .contains_key(&receipt_id)
    }

    #[cfg(test)]
    pub(crate) fn contains_receipt_for_test(&self, receipt_id: Uuid) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&receipt_id)
            .is_some_and(|entry| entry.durable)
            || self.directory.join(format!("{receipt_id}.json")).is_file()
    }

    #[cfg(test)]
    pub(crate) fn settled_awaiting_source_for_test(&self, receipt_id: Uuid) -> bool {
        self.pending
            .lock()
            .unwrap()
            .get(&receipt_id)
            .is_some_and(|entry| {
                entry.applied
                    && entry.snapshot.financial_ack.is_some()
                    && entry.writes.operational.initialized()
                    && !entry.operational_running
                    && entry.durable
                    && entry.published_revision == Some(entry.snapshot_revision)
                    && !entry.publication_running
                    && !entry.running
                    && entry.conversation_pending
                    && !entry.conversation_enqueued
            })
    }

    #[cfg(test)]
    pub(crate) async fn hold_retirement_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.retirement_gate.clone().acquire_owned().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) fn awaiting_arbitration_publication_for_test(&self, id: Uuid) -> bool {
        self.pending
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(|entry| entry.release_on_publication == Some(entry.snapshot_revision))
    }

    #[cfg(test)]
    pub(crate) fn resident_for_test(&self, id: Uuid) -> bool {
        self.pending.lock().unwrap().contains_key(&id)
    }

    #[cfg(test)]
    pub(crate) fn requires_arbitration_for_test(&self, receipt_id: Uuid) -> bool {
        let in_memory = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&receipt_id)
            .is_some_and(|entry| entry.reconcile || entry.operational_reconcile);
        in_memory
            || self.receipt_jsons_for_test().iter().any(|receipt| {
                receipt["receipt_id"] == receipt_id.to_string()
                    && receipt["reconciliation_required"] == true
            })
    }

    #[cfg(test)]
    pub(crate) async fn idle_conversation_retained_for_test(
        &self,
        receipt_id: Uuid,
    ) -> Option<bool> {
        self.reap().await;
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&receipt_id)
            .filter(|entry| !entry.running)
            .map(|entry| {
                if entry.snapshot.separate_conversation {
                    entry.preparation.is_some() || entry.decode_permit_retained.is_some()
                } else {
                    entry.snapshot.conversation.is_some()
                }
            })
            .or_else(|| {
                self.directory
                    .join(format!("{receipt_id}.json"))
                    .is_file()
                    .then_some(false)
            })
    }

    #[cfg(test)]
    pub(crate) fn failed_publications_for_test(&self) -> u64 {
        self.publication_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) async fn stop_for_test(&self) {
        let recovery = self
            .recovery_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(recovery) = recovery {
            recovery.abort();
            let _ = recovery.await;
        }
        let worker = self
            .worker
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(worker) = worker {
            worker.abort();
            let _ = worker.await;
        }
        let tasks =
            std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|error| error.into_inner()));
        for (_, task) in tasks {
            task.abort();
            let _ = task.await;
        }
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
        self.claims
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }

    async fn recovery_loop(
        weak: &std::sync::Weak<Self>,
        database: &Database,
        lane: RecoveryLane,
        minimum: Duration,
    ) {
        let mut interval = minimum;
        let mut control = ControlScan::default();
        while let Some(journal) = weak.upgrade() {
            if journal.archive.is_some()
                && matches!(lane, RecoveryLane::Local | RecoveryLane::Orphans)
                && journal.complete_namespaces().is_err()
            {
                let mut index = journal.receipt_namespaces.subscribe();
                drop(journal);
                if index
                    .wait_for(|value| value.as_ref().is_some_and(ReceiptNamespaces::fresh))
                    .await
                    .is_err()
                {
                    return;
                }
                continue;
            }
            let progressed = match (lane, &journal.archive) {
                (RecoveryLane::Local, _) => journal.recover_local(database).await,
                (RecoveryLane::LocalOnly, _) => {
                    journal
                        .recover_local_pass(database, Some(&mut control))
                        .await
                }
                (RecoveryLane::Namespaces, Some(archive)) => {
                    journal.refresh_namespaces(archive).await
                }
                (RecoveryLane::Orphans, Some(archive)) => {
                    journal.recover_archive(archive, database).await
                }
                (_, None) => return,
            };
            journal.wake.notify_one();
            drop(journal);
            interval = if progressed {
                minimum
            } else {
                // Leave time for refresh before the last complete inventory expires.
                let maximum = if matches!(lane, RecoveryLane::Namespaces) {
                    RECOVERY_MAX_INTERVAL / 2
                } else {
                    RECOVERY_MAX_INTERVAL
                };
                interval.saturating_mul(2).min(maximum)
            };
            tokio::time::sleep(interval).await;
        }
    }

    async fn refresh_namespaces(&self, archive: &crate::archive::ArchiveStore) -> bool {
        let generation = {
            let mut discovery = self
                .receipt_discovery
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            discovery.started += 1;
            discovery.started
        };
        let started = tokio::time::Instant::now();
        let Ok(discovered) = archive
            .terminal_receipt_namespaces(self.receipt_namespace())
            .await
        else {
            let _ = self.receipt_namespaces.send_replace(None);
            return false;
        };
        let next = ReceiptNamespaces {
            generation,
            started,
            names: discovered.into(),
        };
        let changed = !self
            .complete_namespaces()
            .is_ok_and(|prior| prior.names == next.names);
        let _ = self
            .receipt_namespaces
            .send_replace(next.fresh().then_some(next));
        changed
    }

    fn complete_namespaces(&self) -> Result<ReceiptNamespaces, crate::error::AppError> {
        self.receipt_namespaces
            .borrow()
            .as_ref()
            .filter(|index| index.fresh())
            .cloned()
            .ok_or_else(|| crate::error::AppError::storage("terminal_receipt_discovery_pending"))
    }

    /// Only a complete delimiter LIST can rule out additional namespaces.
    /// Recheck after I/O so a timeout or newly discovered source cannot turn
    /// an incomplete probe into permission to publish or settle.
    async fn verified_archive_sources(
        &self,
        archive: &crate::archive::ArchiveStore,
        receipt_id: Uuid,
        inventory: &ReceiptNamespaces,
        path: ReceiptPath,
    ) -> Result<Vec<(String, bytes::Bytes)>, crate::error::AppError> {
        if !self
            .receipt_discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .claim(receipt_id, inventory.generation, path)
        {
            return Err(crate::error::AppError::storage(
                "terminal_receipt_discovery_pending",
            ));
        }
        let mut sources = archive
            .terminal_receipt_sources(self.receipt_namespace(), &inventory.names, receipt_id)
            .await?;
        // In unpinned mode the current remote receipt supersedes its local
        // cache. With only historical copies, compare the local source too.
        let current = self.receipt_location(receipt_id);
        let fallback = (path == ReceiptPath::Database
            && archive.split_terminal_receipts()
            && archive.terminal_scope().is_none()
            && !sources
                .iter()
                .any(|(key, _)| key.rsplit(':').next() == Some(current.as_str())))
        .then(|| self.receipt_namespace());
        for name in archive
            .terminal_scope()
            .unwrap_or_default()
            .iter()
            .map(String::as_str)
            .chain(fallback)
        {
            let file = self
                .directory
                .with_file_name(name)
                .join(format!("{receipt_id}.json"));
            match crate::terminal_journal::read_copy(
                &file,
                crate::archive::TERMINAL_RECEIPT_READ_LIMIT as u64,
            )
            .await
            {
                Ok(bytes) => sources.push((format!("local:{name}"), bytes.into())),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => {
                    return Err(crate::error::AppError::storage(
                        "terminal_receipt_read_failed",
                    ));
                }
            }
        }
        if inventory.generation != self.complete_namespaces()?.generation {
            return Err(crate::error::AppError::storage(
                "terminal_receipt_discovery_pending",
            ));
        }
        Ok(sources)
    }

    // Bind pinned observations to every location, including identical copies.
    fn pinned_digest(sources: &[(String, bytes::Bytes)]) -> blake3::Hash {
        let mut hash = blake3::Hasher::new();
        for (location, bytes) in sources {
            hash.update(&(location.len() as u64).to_le_bytes());
            hash.update(location.as_bytes());
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        hash.finalize()
    }

    fn require_post_observation_discovery(
        &self,
        receipt_id: Uuid,
        digest: blake3::Hash,
        inventory: &ReceiptNamespaces,
        path: ReceiptPath,
    ) -> Result<(), crate::error::AppError> {
        // All candidates share the existing namespace lane. Neither the DB
        // cursor nor local replay issues a LIST or waits for its completion.
        if inventory.generation == self.complete_namespaces()?.generation
            && self
                .receipt_discovery
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .verified(receipt_id, digest, inventory.generation, path)
        {
            return Ok(());
        }
        Err(crate::error::AppError::storage(
            "terminal_receipt_discovery_pending",
        ))
    }

    fn finish_receipt_pass(&self, path: ReceiptPath) {
        if self.complete_namespaces().is_err() {
            return;
        }
        self.receipt_discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish_pass(path);
    }

    fn forget_missing_source(&self, id: Uuid, generation: u64, path: ReceiptPath) {
        let mut discovery = self
            .receipt_discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if discovery.probe_generation == generation
            && discovery
                .pending
                .get(&id)
                .is_some_and(|entry| entry.path == path)
        {
            discovery.pending.remove(&id);
        }
    }

    async fn recover_local(&self, database: &Database) -> bool {
        self.recover_local_pass(database, None).await
    }

    async fn recover_local_pass(
        &self,
        database: &Database,
        mut control: Option<&mut ControlScan>,
    ) -> bool {
        let mut progressed = false;
        let mut first = true;
        let (mut entries, mut retry) = if let Some((entries, entry)) =
            control.as_deref_mut().and_then(|scan| scan.resume.take())
        {
            (entries, Some(entry))
        } else {
            match crate::terminal_journal::read_directory(&self.directory).await {
                Ok(entries) => (entries, None),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    self.finish_receipt_pass(ReceiptPath::Local);
                    return progressed;
                }
                Err(error) => {
                    tracing::error!(financial_state = "unknown", io_error_kind = ?error.kind(), "pending terminal journal directory is unavailable; recovery deferred");
                    return progressed;
                }
            }
        };
        loop {
            let retrying = retry.is_some();
            let entry = if let Some(entry) = retry.take() {
                entry
            } else {
                match entries.next_entry().await {
                    Ok(Some(entry)) => entry,
                    Ok(None) => break,
                    Err(_) => return progressed,
                }
            };
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) != Some("json") {
                continue;
            }
            let Some(receipt_id) = path
                .file_stem()
                .and_then(|value| value.to_str())
                .and_then(|value| Uuid::parse_str(value).ok())
            else {
                continue;
            };
            if self
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains_key(&receipt_id)
            {
                continue;
            }
            if !entry.file_type().await.is_ok_and(|kind| kind.is_file()) {
                continue;
            }
            let bytes = match tokio::fs::read(&path).await {
                Ok(bytes) => bytes,
                Err(error) => {
                    tracing::error!(%receipt_id, financial_state = "unknown", io_error_kind = ?error.kind(), "pending terminal receipt cannot be read; recovery deferred without acknowledgement");
                    continue;
                }
            };
            let snapshot = match serde_json::from_slice::<Snapshot>(&bytes) {
                Ok(snapshot)
                    if snapshot.receipt_id == receipt_id && snapshot.terminal().is_ok() =>
                {
                    snapshot
                }
                _ => {
                    tracing::error!(%receipt_id, financial_state = "unknown", "invalid pending terminal receipt retained for reconciliation");
                    continue;
                }
            };
            if let Some(archive) = &self.archive {
                // Control has no namespace lane. Start a new generation on
                // each nonempty pass and renew it in place on long scans.
                #[cfg(test)]
                if control.is_some() {
                    tokio::task::yield_now().await;
                }
                if let Some(scan) = control.as_deref_mut()
                    && (first || self.complete_namespaces().is_err())
                {
                    first = false;
                    self.refresh_namespaces(archive).await;
                    #[cfg(test)]
                    tokio::task::yield_now().await;
                    if self.complete_namespaces().is_err() {
                        scan.resume = Some((entries, entry));
                        return false;
                    }
                }
                match self
                    .current_archive_snapshot(archive, receipt_id, Some(&bytes))
                    .await
                {
                    // Remote state is authoritative; never overwrite it from a
                    // cache that may predate its latest acknowledged update.
                    Ok(Some((remote, copies))) => {
                        progressed |= self.recover_one(database, remote, copies).await;
                        continue;
                    }
                    Err(_) => {
                        // Expiry during an exact GET also invalidates this
                        // item. Retry once in place; a permanently slow key
                        // must not prevent the next entry from being visited.
                        if !retrying && control.is_some() && self.complete_namespaces().is_err() {
                            retry = Some(entry);
                        }
                        continue;
                    }
                    Ok(None) => {
                        if let Some(copies) = self.publish_receipt(&snapshot, None).await {
                            progressed |= self.recover_one(database, snapshot, copies).await;
                        }
                        continue;
                    }
                }
            }
            progressed |= self.recover_one(database, snapshot, Vec::new()).await;
        }
        self.finish_receipt_pass(ReceiptPath::Local);
        progressed
    }

    fn start_operational_entry(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        database: &Database,
        entry: &mut Pending,
    ) {
        if entry.snapshot.claim.is_none()
            || entry.operational_running
            || entry.operational_reconcile
            || (entry.writes.operational.initialized()
                && (!entry.snapshot.financial_evidence_unavailable()
                    || entry.writes.unknown.initialized()))
        {
            return;
        }
        entry.operational_running = true;
        let journal = self.clone();
        let database = database.clone();
        let snapshot = entry.snapshot.clone();
        let writes = entry.writes.clone();
        let first_attempt = !entry.operational_attempted;
        let receipt_id = snapshot.receipt_id;
        let task = runtime.spawn(async move {
            #[cfg(test)]
            let _operational = journal.operational_gate.acquire().await.unwrap();
            let request_id = snapshot.request_id;
            let result = async {
                let claim = snapshot
                    .claim
                    .as_ref()
                    .ok_or(crate::error::AppError::internal(
                        "pending_terminal_start_operational_1",
                    ))?;
                writes
                    .operational
                    .get_or_try_init(|| journal.write_operational(&database, &snapshot, &writes))
                    .await?;
                if snapshot.client_disconnected() {
                    journal.release_disconnected_owner(receipt_id);
                }
                if snapshot.financial_evidence_unavailable() {
                    let _turn = writes.owner.lock().await;
                    writes.mark_unknown(&database, claim).await?;
                }
                Ok(())
            }
            .await;
            let acknowledged = result.is_ok();
            let mut pending = journal
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(entry) = pending.get_mut(&receipt_id) {
                entry.operational_running = false;
                entry.operational_attempted = true;
                // Renewal covers the original writer, not a loop of fast failures.
                entry.disconnected_owner = None;
                match result {
                    Ok(()) => {
                        if snapshot.financial_evidence_unavailable() {
                            entry.activity = None;
                        }
                    }
                    Err(crate::error::AppError::Conflict(_)) => {
                        entry.operational_reconcile = true;
                        tracing::error!(%request_id, %receipt_id, operational_acknowledged = writes.operational.initialized(), financial_state = "unknown", "terminal observation authority conflict; receipt retained for arbitration");
                    }
                    Err(error) => {
                        tracing::error!(%request_id, %receipt_id, operational_acknowledged = writes.operational.initialized(), error_category = error.diagnostic_category(), "runtime terminal or unknown annotation requires supervised retry");
                    }
                }
            }
            if acknowledged || first_attempt {
                journal.wake.notify_one();
            }
        });
        self.tasks
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push((Work::Operational(receipt_id), task));
    }

    /// Queue the shared background operational writer for one receipt without
    /// waiting for its database acknowledgement on the calling task.
    pub(crate) fn start_operational_observation(self: &Arc<Self>, receipt_id: Uuid) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.wake.notify_one();
            return;
        };
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(entry) = pending.get_mut(&receipt_id) {
            self.start_operational_entry(&runtime, &self.database, entry);
        }
    }

    fn start_operational(self: &Arc<Self>) {
        let runtime = tokio::runtime::Handle::current();
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for entry in pending.values_mut() {
            self.start_operational_entry(&runtime, &self.database, entry);
        }
    }

    fn start_preparations(self: &Arc<Self>) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for entry in pending.values_mut() {
            // Claimed requests already have a durable-source metadata seed.
            // Keep the original future/body owned until source publication and
            // enqueue succeed, without rereading/parsing it on the settlement lane.
            if entry.snapshot.separate_conversation && entry.snapshot.claim.is_some() {
                continue;
            }
            let Some(preparation) = entry.preparation.take() else {
                continue;
            };
            entry.preparation_running = true;
            let receipt_id = entry.snapshot.receipt_id;
            let journal = self.clone();
            let task = tokio::spawn(async move {
                #[cfg(test)]
                let _preparation = journal.preparation_gate.acquire().await.unwrap();
                let prepared = preparation.await;
                let mut pending = journal.pending.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = pending.get_mut(&receipt_id) {
                    if let Some(prepared) = prepared {
                        Arc::make_mut(&mut entry.snapshot).conversation =
                            Some(prepared.conversation);
                        entry.decode_permit_retained = Some(prepared.retained);
                        entry.snapshot_revision += 1;
                    }
                    entry.conversation_pending = false;
                    entry.preparation_running = false;
                }
                journal.wake.notify_one();
            });
            self.tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((Work::Preparation(receipt_id), task));
        }
    }

    fn start_pending(self: &Arc<Self>, database: &Database) {
        self.start_preparations();
        self.start_publications();
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for entry in pending.values_mut().filter(|entry| {
            !entry.running
                && !entry.recovered
                // Only publication is outstanding for this revision. Its own
                // retry clock remains active even after a failed PUT.
                && entry.release_on_publication != Some(entry.snapshot_revision)
                // Don't spawn a second pool waiter behind a queued first
                // writer. A failed/cancelled attempt still unlocks finance;
                // the fallback clock covers a missing writer, not an active one.
                && (entry.snapshot.claim.is_none()
                    || entry.writes.operational.initialized()
                    || entry.operational_attempted
                    || (!entry.operational_running
                        && tokio::time::Instant::now() >= entry.retry_after + RETRY_INTERVAL))
                && (entry.snapshot.claim.is_some() || !entry.conversation_pending)
                && tokio::time::Instant::now() >= entry.retry_after
        }) {
            entry.running = true;
            let journal = self.clone();
            let database = database.clone();
            let snapshot = entry.snapshot.clone();
            let applied = entry.applied;
            let writes = entry.writes.clone();
            let receipt_id = snapshot.receipt_id;
            let task = tokio::spawn(async move {
                journal.attempt(database, snapshot, applied, writes).await;
            });
            self.tasks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push((Work::Receipt(receipt_id), task));
        }
    }

    fn start_publications(self: &Arc<Self>) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for entry in pending.values_mut().filter(|entry| {
            !entry.recovered
                && !entry.retiring
                && !entry.publication_running
                && entry.published_revision != Some(entry.snapshot_revision)
                && (entry.snapshot.separate_conversation || !entry.conversation_pending)
                && tokio::time::Instant::now() >= entry.publication_retry_after
        }) {
            // Background storage work stays in the existing responsibility map.
            // No waiting task or request-admission limit is created here.
            let Ok(permit) = self.publication_permits.clone().try_acquire_owned() else {
                break;
            };
            entry.publication_running = true;
            let snapshot = entry.snapshot.clone();
            let receipt_id = snapshot.receipt_id;
            let revision = entry.snapshot_revision;
            let journal = self.clone();
            let task = tokio::spawn(async move {
                let _permit = permit;
                #[cfg(test)]
                {
                    let _writer = journal.writer_gate.acquire().await.unwrap();
                }
                #[cfg(test)]
                let _publication = journal.publication_gate.acquire().await.unwrap();
                let published = journal
                    .publish_receipt(&snapshot, Some(revision))
                    .await
                    .is_some();
                let mut pending = journal.pending.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = pending.get_mut(&receipt_id) {
                    entry.publication_running = false;
                    entry.publication_retry_after = tokio::time::Instant::now()
                        + if published {
                            Duration::ZERO
                        } else {
                            RETRY_INTERVAL
                        };
                    // Arbitration finished first. Only its exact revision can
                    // release ownership, without replaying the financial write.
                    if published
                        && entry.snapshot_revision == revision
                        && entry.release_on_publication == Some(revision)
                    {
                        pending.remove(&receipt_id);
                    }
                }
                drop(pending);
                journal.wake.notify_one();
            });
            self.tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((Work::Publication(receipt_id), task));
        }
    }

    fn acknowledge_publication(
        &self,
        snapshot: &Snapshot,
        revision: Option<u64>,
        copies: &ReceiptCopies,
    ) {
        if let Some(revision) = revision
            && let Some(entry) = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_mut(&snapshot.receipt_id)
        {
            entry.durable = true;
            entry.copies.clone_from(copies);
            entry.published_revision = Some(revision);
        }
        tracing::info!(request_id = %snapshot.request_id, receipt_id = %snapshot.receipt_id,
            financial_state = "pending_durable",
            "terminal receipt persisted independently of financial settlement");
    }

    fn receipt_namespace(&self) -> &str {
        self.directory
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("local")
    }

    fn receipt_location(&self, receipt_id: Uuid) -> String {
        format!(
            "terminal-receipts/v1/{}/{}.json",
            self.receipt_namespace(),
            receipt_id
        )
    }

    async fn publish_receipt(
        &self,
        snapshot: &Snapshot,
        revision: Option<u64>,
    ) -> Option<ReceiptCopies> {
        let compact = snapshot.clone();
        let mut copies = Vec::new();
        // New claimed receipts contain only the small source metadata seed;
        // legacy receipts preserve their original conversation/digest.
        let result = async {
            let bytes = serde_json::to_vec(&compact)
                .map_err(|_| crate::error::AppError::internal("terminal_receipt_encode"))?;
            if let Some(archive) = &self.archive {
                let source = archive
                    .put_terminal_receipt(
                        self.receipt_namespace(),
                        snapshot.receipt_id,
                        bytes.clone().into(),
                    )
                    .await?;
                copies.push((source, blake3::hash(&bytes)));
                self.acknowledge_publication(snapshot, revision, &copies);
                // A compact local cache preserves existing process-restart
                // recovery. Remote publication, not this cache, is the ACK.
                let _ = write_compact_receipt(&self.directory, &bytes, snapshot.receipt_id).await;
            } else {
                write_compact_receipt(&self.directory, &bytes, snapshot.receipt_id)
                    .await
                    .map_err(|_| crate::error::AppError::storage("terminal_receipt_write"))?;
                self.acknowledge_publication(snapshot, revision, &copies);
            }
            Ok::<(), crate::error::AppError>(())
        }
        .await;
        if let Err(error) = result {
            #[cfg(test)]
            self.publication_failures
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(request_id = %snapshot.request_id, receipt_id = %snapshot.receipt_id,
                error_category = error.diagnostic_category(), "terminal receipt publication failed; in-memory responsibility retained");
            None
        } else {
            Some(copies)
        }
    }

    async fn recover_archive(
        &self,
        archive: &crate::archive::ArchiveStore,
        database: &Database,
    ) -> bool {
        let Ok(entries) = archive.terminal_receipts(self.receipt_namespace()) else {
            return false;
        };
        self.recover_orphan_stream(archive, database, entries).await
    }

    async fn recover_orphan_stream(
        &self,
        archive: &crate::archive::ArchiveStore,
        database: &Database,
        entries: impl futures_util::Stream<
            Item = Result<(String, Option<[u8; 32]>), crate::error::AppError>,
        >,
    ) -> bool {
        tokio::pin!(entries);
        let mut progressed = false;
        let mut incomplete = false;
        let mut visited = 0;
        while let Some(entry) = entries.next().await {
            visited += 1;
            if visited % RECOVERY_BATCH_SIZE == 0 {
                // Keep the backend's pagination stream alive across batches.
                // A new scan from its first unknown receipt would starve later work.
                tokio::time::sleep(RECOVERY_MIN_INTERVAL).await;
            }
            let Ok((location, version)) = entry else {
                // Some backends can continue after an item error. A terminal
                // page error ends the stream; back off even after a busy prefix.
                if !incomplete {
                    tracing::warn!(
                        visited,
                        "terminal orphan scan incomplete; retaining recovery obligations"
                    );
                }
                incomplete = true;
                continue;
            };
            let Some(receipt_id) = location
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".json"))
                .and_then(|id| Uuid::parse_str(id).ok())
            else {
                continue;
            };
            if location != self.receipt_location(receipt_id)
                || self
                    .pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains_key(&receipt_id)
            {
                continue;
            }
            if self
                .awaiting_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .get(&receipt_id)
                .is_some_and(|(_, known)| version.is_some() && *known == version)
            {
                continue;
            }
            let Ok(Some((snapshot, copies))) = self
                .current_archive_snapshot(archive, receipt_id, None)
                .await
            else {
                continue;
            };
            progressed |= self.recover_one(database, snapshot, copies).await;
            if let Some((_, known)) = self
                .awaiting_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .get_mut(&receipt_id)
            {
                *known = version;
            }
        }
        if incomplete {
            // The LIST stream exposes no continuation token. A terminal
            // error must not hide already observed IDs beyond the bad page.
            // Snapshot IDs only; every retry still goes through exact reads.
            if let Ok(inventory) = self.complete_namespaces() {
                let retained = {
                    let discovery = self
                        .receipt_discovery
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    discovery
                        .pending
                        .iter()
                        .filter_map(|(&id, observation)| {
                            (observation.path == ReceiptPath::Orphan
                                && observation.started < inventory.generation
                                && (discovery.probe_generation != inventory.generation
                                    || !discovery.probes.contains_key(&id)))
                            .then_some(id)
                        })
                        .collect::<Vec<_>>()
                };
                for (index, id) in retained.into_iter().enumerate() {
                    if index > 0 && index % RECOVERY_BATCH_SIZE == 0 {
                        tokio::time::sleep(RECOVERY_MIN_INTERVAL).await;
                    }
                    if self
                        .pending
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .contains_key(&id)
                    {
                        continue;
                    }
                    if let Ok(Some((snapshot, copies))) =
                        self.current_archive_snapshot(archive, id, None).await
                    {
                        self.recover_one(database, snapshot, copies).await;
                    }
                }
            }
            return false;
        }
        self.finish_receipt_pass(ReceiptPath::Orphan);
        progressed
    }

    fn defer_probe_to_database(&self, receipt_id: Uuid, generation: u64) {
        let mut discovery = self
            .receipt_discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if discovery.probe_generation != generation {
            return;
        }
        let Some(state) = discovery.probes.get_mut(&receipt_id) else {
            return;
        };
        let waiting = *state == Probe::DatabaseWaiting;
        *state = Probe::DatabaseOnly;
        if waiting {
            discovery.handoffs.insert(receipt_id);
            self.db_handoff.notify_one();
        }
    }

    /// A LIST hit is not settlement authority. Re-read the current key and
    /// reject divergent copies before the orphan path can race the DB page.
    async fn current_archive_snapshot(
        &self,
        archive: &crate::archive::ArchiveStore,
        receipt_id: Uuid,
        local: Option<&[u8]>,
    ) -> Result<Option<(Snapshot, ReceiptCopies)>, crate::error::AppError> {
        let inventory = self.complete_namespaces()?;
        let path = if local.is_some() {
            ReceiptPath::Local
        } else {
            ReceiptPath::Orphan
        };
        let sources = self
            .verified_archive_sources(archive, receipt_id, &inventory, path)
            .await?;
        let defer_to_database = || {
            self.defer_probe_to_database(receipt_id, inventory.generation);
            crate::error::AppError::storage("terminal_receipt_replay_deferred")
        };
        let digest = archive
            .terminal_scope()
            .map(|_| Self::pinned_digest(&sources));
        if let (Some(digest), Some(local)) = (digest, local) {
            let active = format!("local:{}", self.receipt_namespace());
            if !sources
                .iter()
                .any(|(name, bytes)| *name == active && bytes.as_ref() == local)
            {
                return Err(defer_to_database());
            }
            if sources.len() == 1 {
                self.require_post_observation_discovery(receipt_id, digest, &inventory, path)?;
                return Ok(None);
            }
        }
        let copies = self.retirement_proofs(archive, receipt_id, &sources);
        let digest = digest.or_else(|| {
            archive
                .split_terminal_receipts()
                .then(|| Self::pinned_digest(&sources))
        });
        let mut sources = sources.into_iter();
        let Some((location, bytes)) = sources.next() else {
            if let Some(local) = local {
                self.require_post_observation_discovery(
                    receipt_id,
                    blake3::hash(local),
                    &inventory,
                    path,
                )?;
            } else {
                // Even a permanently truncated LIST can retire a vanished
                // orphan from the window after a successful exact miss.
                self.forget_missing_source(receipt_id, inventory.generation, path);
                return Err(defer_to_database());
            }
            return Ok(None);
        };
        // A historical-only copy belongs to the DB-driven recovery path.
        // Never publish a stale local cache over that authority.
        if location.rsplit(':').next() != Some(self.receipt_location(receipt_id).as_str()) {
            return Err(defer_to_database());
        }
        let snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(|_| defer_to_database())?;
        if snapshot.receipt_id != receipt_id || snapshot.terminal().is_err() {
            return Err(defer_to_database());
        }
        for (_, other) in sources {
            let mut other: Snapshot =
                serde_json::from_slice(&other).map_err(|_| defer_to_database())?;
            other.financial_ack.clone_from(&snapshot.financial_ack);
            if serde_json::to_value(&snapshot).map_err(|_| defer_to_database())?
                != serde_json::to_value(other).map_err(|_| defer_to_database())?
            {
                return Err(defer_to_database());
            }
        }
        self.require_post_observation_discovery(
            receipt_id,
            digest.unwrap_or_else(|| blake3::hash(&bytes)),
            &inventory,
            path,
        )?;
        Ok(Some((snapshot, copies)))
    }

    /// One recovery attempt at a time. The object/local stream remains the
    /// checkpoint while waiting; unknown predecessors never fill an in-memory
    /// backlog or prevent later receipts from being visited.
    async fn recover_one(
        &self,
        database: &Database,
        snapshot: Snapshot,
        copies: ReceiptCopies,
    ) -> bool {
        if !snapshot.valid_financial_contract() {
            return false;
        }
        let digest = serde_json::to_vec(&snapshot)
            .ok()
            .map(|bytes| *blake3::hash(&bytes).as_bytes());
        if digest.is_some_and(|digest| {
            self.awaiting_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .get(&snapshot.receipt_id)
                .is_some_and(|(known, _)| *known == digest)
        }) {
            return false;
        }
        self.awaiting_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .remove(&snapshot.receipt_id);
        let snapshot = Arc::new(snapshot);
        let receipt_id = snapshot.receipt_id;
        let applied = snapshot.financial_ack.as_ref().is_some_and(|ack| {
            snapshot.claim.as_ref().is_some_and(|claim| {
                ack.request_id == snapshot.request_id
                    && ack.receipt_id == receipt_id
                    && ack.reservation_id == claim.reservation_id
                    && ack.fence == claim.fence
                    && !ack.receipt_digest.is_empty()
            })
        });
        let writes = Arc::<ReceiptWrites>::default();
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let std::collections::hash_map::Entry::Vacant(entry) = pending.entry(receipt_id) else {
                return false;
            };
            entry.insert(Pending {
                copies,
                snapshot: snapshot.clone(),
                activity: None,
                disconnected_owner: None,
                retained: None,
                running: true,
                retry_after: tokio::time::Instant::now(),
                authority_delay: RETRY_INTERVAL,
                durable: true,
                applied,
                reconcile: false,
                operational_running: true,
                operational_attempted: false,
                writes: writes.clone(),
                conversation_enqueued: snapshot.conversation_state == ConversationState::Enqueued,
                operational_reconcile: false,
                preparation: None,
                decode_permit_retained: None,
                conversation_pending: snapshot.separate_conversation
                    && snapshot.conversation_state == ConversationState::Pending
                    && snapshot.conversation.is_none(),
                preparation_running: false,
                recovered: true,
                publication_running: false,
                publication_retry_after: tokio::time::Instant::now(),
                snapshot_revision: 0,
                published_revision: Some(0),
                release_on_publication: None,
                retiring: false,
            });
        }
        let _recovery = RecoveryEntry {
            journal: self,
            receipt_id,
            writes: writes.clone(),
        };
        let financial_applied = Database::replay_terminal_without_waiting(async {
            if let Err(error) = self.record_operational_receipt(database, receipt_id).await {
                // Another writer owns this request. Leave the durable receipt
                // intact for the next scan instead of queuing a second writer.
                if Database::terminal_replay_busy(&error) {
                    return false;
                }
                tracing::warn!(request_id = %snapshot.request_id, error_category = error.diagnostic_category(),
                    "recovered terminal observation remains pending");
            }
            self.attempt(database.clone(), snapshot, applied, writes).await
        })
        .await;
        // Only attempt's own retirement counts as completion, not guard cleanup.
        let completed = !self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&receipt_id);
        if digest.is_some_and(|digest| {
            self.awaiting_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .get(&receipt_id)
                .is_some_and(|(known, _)| *known == digest)
        }) {
            return false;
        }
        completed && financial_applied
    }

    fn retirement_proofs(
        &self,
        archive: &crate::archive::ArchiveStore,
        id: Uuid,
        sources: &[(String, bytes::Bytes)],
    ) -> ReceiptCopies {
        let current = self.receipt_location(id);
        let split = archive.split_terminal_receipts();
        sources
            .iter()
            .filter(|(name, _)| !name.starts_with("local:") && (split || *name == current))
            .map(|(name, bytes)| (name.clone(), blake3::hash(bytes)))
            .collect()
    }

    async fn recovery_receipt_sources(
        &self,
        receipt_id: Uuid,
    ) -> Result<(Vec<bytes::Bytes>, ReceiptCopies), crate::error::AppError> {
        let mut sources = Vec::new();
        let inventory = if let Some(archive) = &self.archive {
            let names = self.complete_namespaces()?;
            let remote = self
                .verified_archive_sources(archive, receipt_id, &names, ReceiptPath::Database)
                .await?;
            let copies = self.retirement_proofs(archive, receipt_id, &remote);
            if archive.terminal_scope().is_some() || archive.split_terminal_receipts() {
                if remote.is_empty() {
                    self.forget_missing_source(receipt_id, names.generation, ReceiptPath::Database);
                } else {
                    self.require_post_observation_discovery(
                        receipt_id,
                        Self::pinned_digest(&remote),
                        &names,
                        ReceiptPath::Database,
                    )?;
                }
                return Ok((remote.into_iter().map(|(_, bytes)| bytes).collect(), copies));
            }
            sources.extend(remote.into_iter().map(|(_, bytes)| bytes));
            // The current remote key supersedes its own local cache. Without
            // it, compare local evidence with any historical copies instead.
            if let Some((_, digest)) = copies.first() {
                self.require_post_observation_discovery(
                    receipt_id,
                    *digest,
                    &names,
                    ReceiptPath::Database,
                )?;
                return Ok((sources, copies));
            }
            Some(names)
        } else {
            None
        };
        match tokio::fs::read(self.directory.join(format!("{receipt_id}.json"))).await {
            Ok(bytes) => {
                if let Some(index) = &inventory {
                    self.require_post_observation_discovery(
                        receipt_id,
                        blake3::hash(&bytes),
                        index,
                        ReceiptPath::Database,
                    )?;
                }
                sources.push(bytes.into());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if let (Some(index), Some(bytes)) = (&inventory, sources.first()) {
                    self.require_post_observation_discovery(
                        receipt_id,
                        blake3::hash(bytes),
                        index,
                        ReceiptPath::Database,
                    )?;
                }
            }
            Err(error) => {
                tracing::error!(%receipt_id, io_error_kind = ?error.kind(), "pending terminal receipt cannot be read; recovery deferred");
                return Err(crate::error::AppError::storage(
                    "terminal_receipt_read_failed",
                ));
            }
        }
        if let Some(names) = inventory {
            if names.generation != self.complete_namespaces()?.generation {
                return Err(crate::error::AppError::storage(
                    "terminal_receipt_discovery_pending",
                ));
            }
            if sources.is_empty() {
                self.forget_missing_source(receipt_id, names.generation, ReceiptPath::Database);
            }
        }
        Ok((sources, Vec::new()))
    }

    async fn annotate_recovery_unknown(
        &self,
        database: &Database,
        candidate: &crate::db::PendingProxySettlementRecovery,
    ) {
        if candidate.unknown_reason.is_some() {
            return;
        }
        if let Err(error) = database
            .mark_pending_proxy_settlement_unknown(&candidate.claim)
            .await
        {
            tracing::error!(request_id = %candidate.claim.request_id, receipt_id = %candidate.receipt_id,
                error_category = error.diagnostic_category(), "pending terminal receipt is unavailable or conflicts; unknown annotation deferred");
        }
    }

    /// Historical and legacy receipts require DB authority on both sides of a
    /// complete LIST. Resume the same serial worker on discovery, not a second
    /// writer or an extra LIST. Keep the periodic sweep for newly pending rows.
    pub(crate) async fn run_settlement_recovery(
        &self,
        database: &Database,
        period: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let mut ticks = tokio::time::interval(period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut inventory = self.receipt_namespaces.subscribe();
        let mut handoff_delay = RETRY_INTERVAL;
        let mut handoff_at = None;
        let mut retry_at = tokio::time::Instant::now();
        let mut queue = RecoveryQueue::default();
        let mut scan = crate::db::PendingProxySettlementRecoveryScan::default();
        let mut sweep = PendingProxySettlementRecoveryReport::default();
        let mut more = false;
        let mut just_rechecked = false;
        loop {
            let periodic = tokio::select! {
                biased;
                _ = crate::worker::wait_for_shutdown(&mut shutdown) => return,
                _ = ticks.tick(), if !more => true,
                // Let a ready recheck run between pages, never ahead of two
                // consecutive pages. Both paths keep the same serial writer.
                _ = std::future::ready(()), if more && just_rechecked => true,
                Ok(()) = inventory.changed() => {
                    if self.complete_namespaces().is_ok() {
                        queue.schedule_inventory();
                        handoff_delay = RETRY_INTERVAL;
                    }
                    continue;
                }
                _ = self.db_handoff.notified(), if handoff_at.is_none() => {
                    handoff_at = Some(tokio::time::Instant::now() + handoff_delay);
                    continue;
                }
                _ = tokio::time::sleep_until(handoff_at.unwrap_or_else(tokio::time::Instant::now)), if handoff_at.is_some() => {
                    handoff_at = None;
                    let ids = std::mem::take(&mut self.receipt_discovery.lock()
                        .unwrap_or_else(|e| e.into_inner()).handoffs);
                    queue.schedule_handoffs(ids);
                    handoff_delay = handoff_delay.saturating_mul(2).min(RECOVERY_MIN_INTERVAL);
                    continue;
                }
                _ = tokio::time::sleep_until(retry_at), if !queue.ready.is_empty() => false,
                _ = std::future::ready(()), if more => true,
            };
            just_rechecked = !periodic;
            let mut report;
            if periodic {
                match self
                    .recover_periodic_page(database, 100, &mut scan, &mut queue.waiting, &mut sweep)
                    .await
                {
                    Ok(()) if scan.has_more() => {
                        more = true;
                        continue;
                    }
                    Ok(()) => {}
                    Err(error) => tracing::error!(
                        error_category = error.diagnostic_category(),
                        "worker failed to recover pending proxy settlements from durable operational terminals"
                    ),
                }
                more = false;
                // A slow sweep must not immediately run again on a missed tick.
                ticks.reset();
                report = std::mem::take(&mut sweep);
                queue.ready.retain(|key| queue.waiting.contains_key(key));
                queue.queued.retain(|key| queue.waiting.contains_key(key));
            } else {
                report = PendingProxySettlementRecoveryReport::default();
                // Never borrow the periodic cursor or finish a pass here. Leave
                // the rest queued and return to select between bounded batches.
                let confirmed = match queue.recheck_batch(database, &mut report).await {
                    Ok(confirmed) => confirmed,
                    Err(error) => {
                        tracing::error!(
                            error_category = error.diagnostic_category(),
                            "worker deferred exact terminal receipt recheck"
                        );
                        retry_at = tokio::time::Instant::now() + RECOVERY_MIN_INTERVAL;
                        continue;
                    }
                };
                self.recover_candidates(database, confirmed, &mut queue.waiting, &mut report)
                    .await;
            }
            if report.scanned > 0 {
                tracing::info!(
                    scanned = report.scanned,
                    settled = report.settled,
                    awaiting_evidence = report.awaiting_evidence,
                    missing_receipt = report.missing_receipt,
                    incompatible_receipt = report.incompatible_receipt,
                    reasons = ?report.incompatible_by_reason,
                    deferred = report.deferred,
                    discovery_pending = queue.waiting.len(),
                    discovery_overflow_to_periodic = report.discovery_overflow,
                    periodic,
                    "worker inspected pending proxy settlements from durable operational terminals"
                );
            }
        }
    }

    /// Recover terminal settlements from durable database authority instead of
    /// discovering receipts only by a process-local directory or namespace.
    /// The cursor advances after at most `limit` pending rows and remains
    /// stable while rows are marked unknown.
    async fn recover_periodic_page(
        &self,
        database: &Database,
        limit: i64,
        scan: &mut crate::db::PendingProxySettlementRecoveryScan,
        waiting: &mut RecoveryWaiters,
        report: &mut PendingProxySettlementRecoveryReport,
    ) -> Result<(), crate::error::AppError> {
        let page = database
            .pending_proxy_settlement_operational_recovery_page(limit, scan)
            .await?;
        report.scanned += page.scanned;
        self.recover_candidates(database, page.candidates, waiting, report)
            .await;
        if let Err(error) = database
            .close_unknown_proxy_owners(&page.unknown_without_terminal)
            .await
        {
            // Keep the sweep moving. Unresolved rows remain pending and
            // will be rediscovered from the database on the next pass.
            tracing::warn!(%error, "unknown settlement owner checks deferred");
        }
        if !scan.has_more() {
            self.finish_receipt_pass(ReceiptPath::Database);
        }
        Ok(())
    }

    async fn recover_candidates(
        &self,
        database: &Database,
        candidates: Vec<crate::db::PendingProxySettlementRecovery>,
        waiting: &mut RecoveryWaiters,
        report: &mut PendingProxySettlementRecoveryReport,
    ) {
        for candidate in candidates {
            waiting.remove(&(candidate.receipt_id, candidate.claim.request_id));
            let (sources, mut copies) =
                match self.recovery_receipt_sources(candidate.receipt_id).await {
                    Ok(sources) => sources,
                    Err(error) => {
                        report
                            .defer_source::<AWAITING_EVIDENCE_CAPACITY>(waiting, candidate, &error);
                        continue;
                    }
                };
            let pinned = self
                .archive
                .as_ref()
                .is_some_and(|a| a.terminal_scope().is_some() || a.split_terminal_receipts());
            match verified_recovery_snapshot(sources, &candidate, pinned, &mut copies) {
                RecoveryReceipt::Missing => {
                    report.missing_receipt += 1;
                    self.annotate_recovery_unknown(database, &candidate).await;
                }
                RecoveryReceipt::Incompatible(reason) => {
                    report.incompatible_receipt += 1;
                    *report.incompatible_by_reason.entry(reason).or_default() += 1;
                    self.annotate_recovery_unknown(database, &candidate).await;
                }
                RecoveryReceipt::Ready(snapshot) => {
                    let authoritative_evidence = snapshot
                        .terminal()
                        .ok()
                        .and_then(|input| {
                            pending_settlement_evidence(&input, snapshot.transport_not_delivered)
                        })
                        .is_some();
                    if self.recover_one(database, *snapshot, copies).await {
                        report.settled += 1;
                    } else if authoritative_evidence {
                        report.deferred += 1;
                    } else {
                        report.awaiting_evidence += 1;
                    }
                }
            }
        }
    }

    async fn retire_acknowledged(&self, receipt_id: Uuid, copies: &ReceiptCopies) -> bool {
        if let Some(archive) = &self.archive
            && let Err(error) = archive.retire_terminal_receipts(receipt_id, copies).await
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if error.diagnostic_category() == "terminal_receipt_source_changed" {
                // Release the stale owner, not the evidence. Re-enabling its
                // publisher here could overwrite the conflicting receipt.
                tracing::warn!(%receipt_id, "terminal receipt changed; retaining evidence for rediscovery");
                pending.remove(&receipt_id);
            } else if let Some(entry) = pending.get_mut(&receipt_id) {
                // Retry with a fresh exact observation, without repeating finance.
                entry.running = false;
                entry.applied = true;
                entry.retry_after = tokio::time::Instant::now() + RETRY_INTERVAL;
            }
            return false;
        }
        let _ = tokio::fs::remove_file(self.directory.join(format!("{receipt_id}.json"))).await;
        true
    }

    async fn attempt(
        &self,
        database: Database,
        snapshot: Arc<Snapshot>,
        mut applied: bool,
        writes: Arc<ReceiptWrites>,
    ) -> bool {
        let request_id = snapshot.request_id;
        let receipt_id = snapshot.receipt_id;
        #[cfg(test)]
        {
            let _writer = self.writer_gate.acquire().await.unwrap();
        }
        let mut financial_ack = snapshot.financial_ack.clone();
        let mut reconcile = false;
        let mut authority_conflict = false;
        if !applied {
            let _turn = writes.owner.lock().await;
            let attribution = snapshot.attribution.clone();
            let result = match snapshot.terminal() {
                Ok(input) => {
                    if let Some(claim) = snapshot.claim.as_ref() {
                        let evidence =
                            pending_settlement_evidence(&input, snapshot.transport_not_delivered);
                        if let Some(evidence) = evidence {
                            database
                                .finish_pending_proxy_settlement_with_legacy_proof(
                                    claim,
                                    receipt_id,
                                    evidence,
                                    input,
                                    attribution,
                                    snapshot.legacy_undelivered_digest.as_deref(),
                                )
                                .await
                                .and_then(|ack| {
                                    if ack.request_id == request_id
                                        && ack.receipt_id == receipt_id
                                        && ack.reservation_id == claim.reservation_id
                                        && ack.fence == claim.fence
                                        && !ack.receipt_digest.is_empty()
                                    {
                                        financial_ack = Some(ack.clone());
                                        Ok(Some(FinishProxyRequestResult::Finished {
                                            cost_micros: ack.cost_micros,
                                            usage_invalid: false,
                                        }))
                                    } else {
                                        Err(crate::error::AppError::internal(
                                            "pending_terminal_attempt_1",
                                        ))
                                    }
                                })
                        } else {
                            match writes.mark_unknown(&database, claim).await {
                                Ok(()) => {
                                    reconcile = true;
                                    if let Some(entry) = self
                                        .pending
                                        .lock()
                                        .unwrap_or_else(|error| error.into_inner())
                                        .get_mut(&receipt_id)
                                    {
                                        entry.reconcile = true;
                                        entry.activity = None;
                                    }
                                    Ok(None)
                                }
                                Err(error) => Err(error),
                            }
                        }
                    } else if let Some(rejection) = &snapshot.audio_rejection {
                        Box::pin(rejection.reconcile(&database, &snapshot))
                            .await
                            .map(Some)
                    } else {
                        finish_proxy_request_with_retry(&database, input, None, attribution)
                            .await
                            .map(Some)
                    }
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(Some(FinishProxyRequestResult::Finished { .. })) => applied = true,
                Ok(None) => {
                    reconcile = true;
                    tracing::info!(%request_id, %receipt_id, financial_state = "awaiting_evidence", "terminal awaits authoritative provider usage; receipt retained without zero-usage settlement");
                }
                Ok(Some(FinishProxyRequestResult::AlreadyFinished { .. })) => {
                    reconcile = true;
                    tracing::error!(%request_id, %receipt_id, financial_state = "unknown", "terminal already finished without receipt acknowledgement; durable evidence retained for arbitration");
                }
                // Ownership can change again between operational and financial
                // transactions. A busy replay has no ACK or arbitration outcome.
                Err(error) if Database::terminal_replay_busy(&error) => return false,
                Err(crate::error::AppError::Conflict(_)) => {
                    reconcile = true;
                    authority_conflict = true;
                    tracing::error!(%request_id, %receipt_id, financial_state = "unknown", "pending terminal authority conflict; receipt retained without acknowledgement");
                }
                Err(error) => {
                    tracing::error!(%request_id, %receipt_id, financial_state = "pending_durable", error_category = error.diagnostic_category(), "terminal settlement requires retry")
                }
            }
        }
        // The DB transaction already owns authoritative usage and its outbox.
        // Publish its ACK before any source, metadata or object-store await.
        if let Some(entry) = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&receipt_id)
        {
            if entry.snapshot.financial_ack.is_none() && financial_ack.is_some() {
                Arc::make_mut(&mut entry.snapshot).financial_ack = financial_ack.clone();
                entry.snapshot_revision += 1;
            }
            if entry.snapshot.reconciliation_required != reconcile {
                Arc::make_mut(&mut entry.snapshot).reconciliation_required = reconcile;
                entry.snapshot_revision += 1;
            }
            if applied && !entry.applied {
                tracing::info!(%request_id, %receipt_id, financial_state = "acknowledged", "terminal settlement acknowledged independently of receipt publication");
            }
            entry.applied |= applied;
            entry.reconcile = reconcile;
            if applied || reconcile {
                entry.activity = None;
            }
        }
        let mut source_durable = false;
        let mut replay_covered = false;
        let pending_write = {
            let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending
                .get(&receipt_id)
                .filter(|entry| {
                    entry.snapshot.audio_rejection.is_none()
                        && !entry.conversation_enqueued
                        && (!entry.conversation_pending
                            || (entry.snapshot.separate_conversation
                                && entry.snapshot.conversation.is_some()))
                })
                .map(|entry| (entry.snapshot.clone(), entry.recovered))
        };
        if let Some((pending_write, recovered)) = pending_write {
            let mut pending_stage = "settlement";
            let result = if !pending_write.separate_conversation || pending_write.claim.is_none() {
                if applied {
                    Ok(())
                } else {
                    Err(crate::error::AppError::NotFound)
                }
            } else {
                pending_stage = "preparation";
                match (&pending_write.claim, &pending_write.conversation) {
                    (Some(claim), Some(conversation)) => {
                        let input = crate::db::ProxyConversationInput {
                            key: &conversation.key,
                            request_json: &conversation.request_json,
                            hints: &conversation.hints,
                            client_name: conversation.client_name.as_deref(),
                            upstream_response_id: conversation.upstream_response_id.as_deref(),
                        };
                        // Identity is bounded receipt metadata, not archive
                        // content. Publish it even while the durable source is
                        // pending, without acknowledging conversation completion
                        // or releasing receipt/body ownership below.
                        let mut source = None;
                        let identity_enqueued = {
                            let _turn = writes.owner.lock().await;
                            database
                                .enqueue_operational_conversation_archive(
                                    claim,
                                    receipt_id,
                                    &input,
                                    writes
                                        .operational
                                        .get()
                                        .copied()
                                        .flatten()
                                        .map(|at| (at, &mut source)),
                                )
                                .await
                        };
                        // A recovered receipt can predate raw retirement. Check
                        // the exact coverage ACK only after validating identity.
                        // Live requests still take the source-first path.
                        let raw_exists = async {
                            // The same bare key can exist on a different backend. Only
                            // probe the exact admission binding, never today's default.
                            match (&self.archive, source.as_deref()) {
                                (Some(archive), Some(source)) => Box::pin(
                                    database.terminal_original_exists(archive, claim, source),
                                )
                                .await
                                .unwrap_or(false),
                                _ => false,
                            }
                        };
                        // A durable original releases RAM even if another owner
                        // won settlement. Keep the receipt for reconciliation.
                        if let Err(error) = identity_enqueued {
                            pending_stage = "identity";
                            // An original cannot replace the operational ACK.
                            // Only probe if its presence could release memory.
                            source_durable = original_for_reconciliation(
                                &writes,
                                !recovered
                                    && reconcile
                                    && !snapshot.financial_evidence_unavailable(),
                                raw_exists,
                            )
                            .await;
                            Err(error)
                        } else {
                            pending_stage = "source";
                            let source = conversation_source(
                                recovered,
                                database.conversation_source_archived(request_id),
                                raw_exists,
                            )
                            .await;
                            replay_covered =
                                recovered && matches!(source, Ok(ConversationSource::Covered));
                            source_durable = source.is_ok();
                            source.map(|_| ())
                        }
                    }
                    (_, None) if pending_write.conversation_state != ConversationState::Pending => {
                        Ok(())
                    }
                    (_, None) => Err(crate::error::AppError::NotFound),
                    (None, Some(_)) => Err(crate::error::AppError::Conflict(
                        "conversation receipt has no settlement claim".into(),
                    )),
                }
            };
            if let Err(error) = result {
                tracing::error!(%request_id, %receipt_id, pending_stage, recovered, error_category = error.diagnostic_category(), "conversation archive remains pending independently of financial settlement");
            } else if let Some(entry) = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_mut(&receipt_id)
            {
                entry.conversation_enqueued = true;
                entry.conversation_pending = false;
                entry.preparation = None;
                Arc::make_mut(&mut entry.snapshot).conversation_state = ConversationState::Enqueued;
                entry.snapshot_revision += 1;
                entry.decode_permit_retained = None;
            }
        }
        // The durable snapshot retains the complete supplier explanation until
        // its independently published summary can be acknowledged.
        let summary_published = match snapshot.persist_supplier_summary(&database).await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%request_id, %receipt_id, error_category = error.diagnostic_category(),
                    "supplier summary publication deferred; terminal receipt retained");
                false
            }
        };
        let operational_acknowledged = snapshot.claim.is_none() || writes.operational.initialized();
        #[cfg(test)]
        if applied && operational_acknowledged {
            let _retirement = self.retirement_gate.acquire().await.unwrap();
        }
        // An audio rejection has no conversation duty. A conflicting terminal
        // (e.g. request_expired) can release memory after arbitration is
        // published, but only a verified financial outcome may retire it.
        let conversation_complete = snapshot.audio_rejection.is_some()
            || self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&receipt_id)
                .is_some_and(|entry| !entry.conversation_pending && entry.conversation_enqueued);
        // A publication owns its PUT and local-cache write until completion.
        // Pin retirement under the same lock used to start publishers so no
        // late writer can recreate a receipt after deletion.
        let retirement =
            if applied && operational_acknowledged && conversation_complete && summary_published {
                let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                pending.get_mut(&receipt_id).and_then(|entry| {
                    if entry.publication_running {
                        return None;
                    }
                    entry.retiring = true;
                    Some(entry.copies.clone())
                })
            } else {
                None
            };
        let removed = retirement.is_some();
        if let Some(copies) = retirement
            && !self.retire_acknowledged(receipt_id, &copies).await
        {
            return false;
        }
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let preparation_failed = pending.get(&receipt_id).is_some_and(|entry| {
            !entry.conversation_pending
                && !entry.preparation_running
                && entry.snapshot.conversation_state == ConversationState::Pending
                && entry.snapshot.conversation.is_none()
                && entry.preparation.is_none()
        });
        let compact_published = pending.get(&receipt_id).is_some_and(|entry| {
            entry.durable
                && !entry.publication_running
                && entry.published_revision == Some(entry.snapshot_revision)
        });
        let ready_to_release = summary_published
            && (reconcile || applied)
            && operational_acknowledged
            && (conversation_complete
                || preparation_failed
                || (reconcile && source_durable && !snapshot.financial_evidence_unavailable()));
        let evict_unknown = compact_published && ready_to_release;
        // Recovery never republishes in-memory revisions. Cache the original
        // durable digest only after all independent ACKs. An old Pending seed
        // needs confirmed coverage, not just the presence of the raw object.
        if ready_to_release
            && !removed
            && conversation_complete
            && (compact_published
                || replay_covered
                || snapshot.conversation_state == ConversationState::Enqueued)
            && pending.get(&receipt_id).is_some_and(|entry| {
                entry.recovered
                    && entry.durable
                    && entry.writes.unknown.initialized()
                    && entry.snapshot.claim.is_some()
                    && entry.snapshot.financial_ack.is_none()
                    && entry.snapshot.financial_evidence_unavailable()
            })
            && let Ok(bytes) = serde_json::to_vec(snapshot.as_ref())
        {
            self.awaiting_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remember(receipt_id, *blake3::hash(&bytes).as_bytes());
        }
        if removed || evict_unknown {
            pending.remove(&receipt_id);
            if removed {
                tracing::info!(%request_id, %receipt_id, financial_state = "settled", "terminal settlement acknowledged and receipt retired");
            } else {
                tracing::info!(%request_id, %receipt_id, financial_state = "unknown", "terminal reconciliation retained in durable storage; memory released");
            }
        } else if let Some(entry) = pending.get_mut(&receipt_id) {
            entry.running = false;
            if ready_to_release && reconcile && !applied && !entry.recovered {
                entry.release_on_publication = Some(entry.snapshot_revision);
            }
            entry.authority_delay = authority_retry_delay(
                entry.authority_delay,
                authority_conflict
                    && entry.operational_reconcile
                    && !operational_acknowledged
                    && compact_published
                    && !entry.recovered,
            );
            entry.retry_after = tokio::time::Instant::now() + entry.authority_delay;
            if (entry.durable || applied) && conversation_complete {
                entry.retained = None;
            }
            if reconcile || applied {
                entry.activity = None;
            }
        }
        applied
    }
}

async fn write_compact_receipt(
    directory: &std::path::Path,
    bytes: &[u8],
    receipt_id: Uuid,
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    tokio::fs::create_dir_all(directory).await?;
    let final_path = directory.join(format!("{receipt_id}.json"));
    let temporary = directory.join(format!("{receipt_id}.json.tmp"));
    let mut file = tokio::fs::File::create(&temporary).await?;
    file.write_all(bytes).await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(&temporary, final_path).await?;
    tokio::fs::File::open(directory).await?.sync_all().await
}

impl Drop for Journal {
    fn drop(&mut self) {
        if let Some(worker) = self
            .recovery_worker
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            worker.abort();
        }
        if let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        {
            worker.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replay_checks_coverage_before_probing_a_retired_original() {
        assert_eq!(
            conversation_source(true, async { Ok(true) }, async {
                panic!("retired source probed")
            })
            .await
            .unwrap(),
            ConversationSource::Covered
        );
        assert_eq!(
            conversation_source(
                false,
                async { panic!("unnecessary coverage lookup") },
                async { true }
            )
            .await
            .unwrap(),
            ConversationSource::Original
        );
        for coverage in [Ok(false), Err(crate::error::AppError::NotFound)] {
            assert_eq!(
                conversation_source(true, async { coverage }, async { true })
                    .await
                    .unwrap(),
                ConversationSource::Original
            );
        }
        assert!(
            conversation_source(true, async { Ok(false) }, async { false })
                .await
                .is_err()
        );
        assert!(matches!(
            conversation_source(
                true,
                async { Err(crate::error::AppError::NotFound) },
                async { false }
            )
            .await,
            Err(crate::error::AppError::NotFound)
        ));
    }

    #[test]
    fn awaiting_evidence_keeps_a_bounded_stable_working_set_and_accepts_updates() {
        let mut cache = AwaitingEvidence::default();
        for index in 0..AWAITING_EVIDENCE_CAPACITY {
            cache.remember(Uuid::from_u128(index as u128 + 1), [1; 32]);
        }
        let first = Uuid::from_u128(1);
        cache.remember(Uuid::from_u128(u128::MAX), [2; 32]);
        assert_eq!(cache.entries.len(), AWAITING_EVIDENCE_CAPACITY);
        assert_eq!(cache.entries.get(&first).unwrap().0, [1; 32]);
        cache.remember(first, [3; 32]);
        assert_eq!(cache.entries.get(&first).unwrap().0, [3; 32]);
        assert!(!cache.entries.contains_key(&Uuid::from_u128(u128::MAX)));
    }

    #[tokio::test]
    async fn identity_failure_only_probes_an_original_that_can_release_memory() {
        let writes = ReceiptWrites::default();
        assert!(
            !original_for_reconciliation(&writes, true, async {
                panic!("an unacknowledged conflict must not issue HEAD")
            })
            .await
        );
        writes.operational.set(None).unwrap();
        assert!(
            !original_for_reconciliation(&writes, false, async { panic!("not reconciling") }).await
        );
        assert!(original_for_reconciliation(&writes, true, async { true }).await);
        assert!(!original_for_reconciliation(&writes, true, async { false }).await);
    }

    #[test]
    fn durable_authority_conflicts_back_off_but_transient_retries_reset() {
        let mut delay = authority_retry_delay(RETRY_INTERVAL, true);
        assert_eq!(delay, RECOVERY_MIN_INTERVAL);
        for _ in 0..10 {
            delay = authority_retry_delay(delay, true);
        }
        assert_eq!(delay, RECOVERY_MAX_INTERVAL);
        assert_eq!(authority_retry_delay(delay, false), RETRY_INTERVAL);
    }

    fn retry_snapshot() -> Snapshot {
        let reservation = UsageReservation {
            id: Uuid::now_v7(),
            account_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            enforcement_mode: crate::model::EnforcementMode::MeteredUnlimited,
            reserved_micros: 0,
            input_micros_per_million: 1,
            output_micros_per_million: 1,
            price_tiers: Vec::new(),
            rate_window_start: 0,
            reserved_tokens: 16,
        };
        Snapshot::capture(
            FinishProxyRequest {
                request_id: Uuid::now_v7(),
                tenant_id: Uuid::now_v7(),
                reservation: &reservation,
                input_token_ceiling: 8,
                output_token_ceiling: 8,
                requested_service_tier: None,
                status_code: 200,
                duration_ms: 1,
                first_output_ms: None,
                generation_duration_ms: None,
                usage: TokenUsage {
                    input_tokens: 3,
                    output_tokens: 2,
                    ..Default::default()
                },
                usage_basis: Some(crate::model::RequestUsageBasis::ProviderReported),
                terminal_cause: None,
                error_code: None,
                response_object: "gap://retry-test/response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            },
            ProxyRequestUpstreamAttribution::KeepSelected,
            None,
            false,
            "buffered_response_ready",
        )
    }

    #[tokio::test]
    async fn changed_receipt_releases_stale_owner_without_republishing_or_removing_evidence() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect("sqlite::memory:").await.unwrap();
        let archive = crate::archive::ArchiveStore::memory_for_test();
        let journal = Journal::create(
            directory.path().join("current"),
            database,
            Some(archive.clone()),
            None,
        );
        let id = journal.submit_with_preparation(retry_snapshot(), (), None, async { None });
        let (snapshot, revision) = {
            let pending = journal.pending.lock().unwrap();
            let entry = &pending[&id];
            (entry.snapshot.clone(), entry.snapshot_revision)
        };
        journal
            .publish_receipt(&snapshot, Some(revision))
            .await
            .unwrap();
        let copies = {
            let mut pending = journal.pending.lock().unwrap();
            let entry = pending.get_mut(&id).unwrap();
            assert!(entry.durable);
            assert_eq!(entry.published_revision, Some(revision));
            entry.retiring = true;
            entry.copies.clone()
        };
        let local = journal.directory.join(format!("{id}.json"));
        let original = tokio::fs::read(&local).await.unwrap();
        let changed = bytes::Bytes::from_static(b"conflicting evidence");
        archive
            .put_terminal_receipt("current", id, changed.clone())
            .await
            .unwrap();
        assert!(!journal.retire_acknowledged(id, &copies).await);
        // The local file is still evidence, not a live publication owner.
        assert!(!journal.pending.lock().unwrap().contains_key(&id));
        journal.start_publications();
        assert!(journal.tasks.lock().unwrap().is_empty());
        assert!(journal.contains_receipt_for_test(id));
        assert_eq!(
            archive.get(&journal.receipt_location(id)).await.unwrap(),
            changed
        );
        assert_eq!(tokio::fs::read(local).await.unwrap(), original);
    }

    #[tokio::test]
    async fn terminal_write_turn_keeps_receipt_acks_independent() {
        use futures_util::FutureExt;

        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect("sqlite::memory:").await.unwrap();
        let journal = Journal::create(directory.path().to_owned(), database, None, None);
        let mut snapshot = retry_snapshot();
        let first = journal.submit_with_preparation(snapshot.clone(), (), None, async { None });
        snapshot.receipt_id = Uuid::now_v7();
        let second = journal.submit_with_preparation(snapshot, (), None, async { None });
        let (a, b) = {
            let pending = journal.pending.lock().unwrap();
            (
                pending[&first].writes.clone(),
                pending[&second].writes.clone(),
            )
        };
        let operational = a.owner.lock().await;
        let mut finance = Box::pin(a.owner.lock());
        let mut duplicate = Box::pin(b.owner.lock());
        assert!(finance.as_mut().now_or_never().is_none());
        assert!(duplicate.as_mut().now_or_never().is_none());
        drop(finance);
        a.operational.set(None).unwrap();
        drop(operational);
        let next = duplicate.as_mut().now_or_never().unwrap();
        assert!(!b.operational.initialized());
        drop(next);
    }

    #[tokio::test]
    async fn queued_operational_writer_does_not_spawn_finance_until_attempt_or_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect("sqlite::memory:").await.unwrap();
        let journal = Journal::create(directory.path().to_owned(), database.clone(), None, None);
        let snapshot = retry_snapshot();
        journal.register_claim(
            crate::db::PendingProxySettlementClaim {
                request_id: snapshot.request_id,
                tenant_id: snapshot.tenant_id,
                key_id: snapshot.reservation.key_id,
                account_id: snapshot.reservation.account_id,
                reservation_id: snapshot.reservation.id,
                owner_token: Uuid::now_v7(),
                fence: Uuid::now_v7(),
                contract_digest: String::new(),
                input_token_ceiling: 8,
                output_token_ceiling: 8,
                requested_service_tier: "default".to_owned(),
            },
            false,
        );
        let identity = crate::db::ArchiveSpoolIdentity {
            request_id: snapshot.request_id,
            tenant_id: snapshot.tenant_id,
            reservation_id: snapshot.reservation.id,
        };
        let response_turn = journal.response_write_turn(identity).unwrap();
        for wrong in [
            crate::db::ArchiveSpoolIdentity {
                tenant_id: Uuid::now_v7(),
                ..identity
            },
            crate::db::ArchiveSpoolIdentity {
                reservation_id: Uuid::now_v7(),
                ..identity
            },
        ] {
            assert!(journal.response_write_turn(wrong).is_none());
        }
        let _held = journal.hold_operational_for_test().await;
        let _finance = journal.hold_writer_for_test().await;
        let id = journal.submit_with_preparation(snapshot, (), None, async { None });
        assert!(journal.response_write_turn(identity).is_none());
        {
            let mut pending = journal.pending.lock().unwrap();
            let entry = pending.get_mut(&id).unwrap();
            assert!(Arc::ptr_eq(&entry.writes.owner, &response_turn));
            entry.conversation_pending = false;
            entry.preparation = None;
            entry.published_revision = Some(entry.snapshot_revision);
            entry.durable = true;
            entry.retry_after = tokio::time::Instant::now() - RETRY_INTERVAL * 2;
        }
        journal.start_operational_observation(id);
        journal.start_pending(&database);
        assert!(!journal.pending.lock().unwrap()[&id].running);
        let handle = {
            let tasks = journal.tasks.lock().unwrap();
            assert_eq!(tasks.len(), 1);
            tasks[0].1.abort_handle()
        };
        handle.abort();
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }
        journal.reap().await;
        journal.start_pending(&database);
        {
            let pending = journal.pending.lock().unwrap();
            let entry = &pending[&id];
            assert!(entry.running && entry.operational_attempted);
            assert!(!entry.applied && !entry.writes.operational.initialized());
        }
        journal.stop_for_test().await;
    }

    #[tokio::test]
    async fn arbitration_waits_across_slow_and_failed_publication_without_replaying_finance() {
        async fn finish_only_publication(journal: &Journal, id: Uuid) {
            let mut tasks = std::mem::take(&mut *journal.tasks.lock().unwrap());
            assert_eq!(tasks.len(), 1);
            let (work, task) = tasks.pop().unwrap();
            assert!(matches!(work, Work::Publication(receipt) if receipt == id));
            task.await.unwrap();
        }

        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("arbitration.db").display()
        ))
        .await
        .unwrap();
        let path = directory.path().join("journal");
        std::fs::write(&path, b"not a directory").unwrap();
        let journal = Journal::new(path.clone(), database.clone());
        journal.stop_for_test().await;
        let gate = journal.hold_publication_for_test().await;
        tokio::time::pause();
        let id = journal.submit_with_preparation(retry_snapshot(), (), None, async { None });
        // Start at the handoff exercised by the provider authority route test.
        {
            let mut pending = journal.pending.lock().unwrap();
            let entry = pending.get_mut(&id).unwrap();
            entry.preparation = None;
            entry.conversation_pending = false;
            entry.reconcile = true;
            Arc::make_mut(&mut entry.snapshot).reconciliation_required = true;
            entry.release_on_publication = Some(entry.snapshot_revision);
            entry.retry_after = tokio::time::Instant::now() + RETRY_INTERVAL;
        }
        journal.start_pending(&database);
        tokio::time::advance(RETRY_INTERVAL * 2).await;
        journal.start_pending(&database);
        assert!(journal.awaiting_arbitration_publication_for_test(id));
        assert!(!journal.pending.lock().unwrap()[&id].running);
        drop(gate);
        finish_only_publication(&journal, id).await;
        assert_eq!(journal.failed_publications_for_test(), 1);
        assert!(journal.awaiting_arbitration_publication_for_test(id));
        journal.start_pending(&database);
        assert!(journal.tasks.lock().unwrap().is_empty());

        std::fs::rename(&path, directory.path().join("blocked")).unwrap();
        tokio::time::advance(RETRY_INTERVAL).await;
        journal.start_pending(&database);
        finish_only_publication(&journal, id).await;
        assert!(!journal.resident_for_test(id));
        assert!(journal.contains_receipt_for_test(id));
        tokio::time::resume();
        database.close().await;
    }

    #[tokio::test]
    async fn unavailable_journal_never_acknowledges_memory_as_durable_or_hot_loops() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("retry.db").display()
        ))
        .await
        .unwrap();
        let unavailable = directory.path().join("journal-is-a-file");
        std::fs::write(&unavailable, b"not a directory").unwrap();
        let journal = Journal::new(unavailable, database.clone());
        journal.stop_for_test().await;
        let snapshot = retry_snapshot();
        // Keep paused time fixed while SQLite/filesystem blocking I/O completes.
        // Otherwise auto-advance can legitimately expire an earlier publication
        // retry while the independent receipt attempt is still finishing.
        async fn finish_io_at(journal: &Journal, expected: tokio::time::Instant) {
            let tasks = std::mem::take(&mut *journal.tasks.lock().unwrap());
            for (_, task) in tasks {
                while !task.is_finished() {
                    tokio::task::yield_now().await;
                }
                task.await.unwrap();
                assert_eq!(tokio::time::Instant::now(), expected);
            }
        }

        fn assert_retries_are_future(journal: &Journal) {
            let now = tokio::time::Instant::now();
            for pending in journal.pending.lock().unwrap().values() {
                assert!(pending.retry_after > now);
                assert!(pending.publication_retry_after > now);
            }
        }

        tokio::time::pause();
        let frozen = tokio::time::Instant::now();
        journal.submit_with_preparation(snapshot.clone(), (), None, async { None });
        journal.start_pending(&database);
        finish_io_at(&journal, frozen).await;
        journal.start_pending(&database);
        finish_io_at(&journal, frozen).await;
        assert_eq!(journal.failed_publications_for_test(), 1);
        assert_retries_are_future(&journal);
        for _ in 0..100 {
            journal.start_pending(&database);
            assert!(journal.tasks.lock().unwrap().is_empty());
        }
        let mut second = snapshot.clone();
        second.request_id = Uuid::now_v7();
        second.receipt_id = Uuid::now_v7();
        journal.submit_with_preparation(second, (), None, async { None });
        journal.start_pending(&database);
        finish_io_at(&journal, frozen).await;
        journal.start_pending(&database);
        finish_io_at(&journal, frozen).await;
        assert_eq!(journal.failed_publications_for_test(), 2);
        assert_retries_are_future(&journal);
        tokio::time::advance(RETRY_INTERVAL).await;
        journal.start_pending(&database);
        finish_io_at(&journal, frozen + RETRY_INTERVAL).await;
        assert_eq!(journal.failed_publications_for_test(), 4);
        {
            let pending = journal.pending.lock().unwrap();
            assert_eq!(pending.len(), 2);
            let retained = pending.get(&snapshot.receipt_id).unwrap();
            assert!(!retained.durable);
            assert!(!retained.applied);
            assert!(retained.retained.is_some());
            assert_eq!(serde_json::to_value(&*retained.snapshot).unwrap(), {
                let mut snapshot = snapshot;
                snapshot.separate_conversation = false;
                serde_json::to_value(snapshot).unwrap()
            });
        }
        tokio::time::resume();
        journal.stop_for_test().await;
        database.close().await;
    }

    fn owned_conversation() -> OwnedConversation {
        let mut key = AuthenticatedKey {
            key_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            principal_id: Uuid::now_v7(),
            account_id: Uuid::now_v7(),
            alias: "original alias".into(),
            currency: "USD".into(),
            credential_generation: 17,
            policy: crate::model::KeyPolicy {
                allowed_models: vec!["legacy-snapshot-only".into()],
                requests_per_minute: Some(23),
                tokens_per_minute: Some(4567),
                max_concurrency: Some(8),
                enforcement_mode: crate::model::EnforcementMode::MeteredUnlimited,
                daily_budget: Some("12.34".into()),
                weekly_budget: Some("56.78".into()),
                lifetime_budget: Some("90.12".into()),
            },
        };
        let request_json = serde_json::json!({"input": "original input"});
        let hints = crate::conversation::ConversationHints {
            session_id: Some("original session".into()),
            ..Default::default()
        };
        let captured = OwnedConversation::capture(crate::db::ProxyConversationInput {
            key: &key,
            request_json: &request_json,
            hints: &hints,
            client_name: Some("original client"),
            upstream_response_id: Some("original response"),
        });
        key.alias = "current alias".into();
        key.currency = "EUR".into();
        key.credential_generation += 1;
        key.policy = crate::model::KeyPolicy::default();
        assert_ne!(captured.key.alias, key.alias);
        captured
    }

    #[test]
    fn owned_conversation_capture_moves_json_and_preserves_wire_shape() {
        let borrowed = owned_conversation();
        let request_json = borrowed.request_json.clone();
        let input_allocation = request_json["input"].as_str().unwrap().as_ptr();
        let moved = OwnedConversation::capture_owned(
            &borrowed.key,
            request_json,
            &borrowed.hints,
            borrowed.client_name.as_deref(),
            borrowed.upstream_response_id.clone(),
        );

        assert_eq!(
            moved.request_json["input"].as_str().unwrap().as_ptr(),
            input_allocation
        );
        assert_eq!(
            serde_json::to_value(&moved).unwrap(),
            serde_json::to_value(&borrowed).unwrap()
        );
    }

    #[test]
    fn owned_key_roundtrip_preserves_every_original_snapshot_field() {
        let captured = owned_conversation();
        let original = serde_json::to_value(&captured).unwrap();
        let restored: OwnedConversation = serde_json::from_value(original.clone()).unwrap();
        assert_eq!(serde_json::to_value(&restored).unwrap(), original);
        assert_eq!(restored.key.key_id, captured.key.key_id);
        assert_eq!(restored.key.tenant_id, captured.key.tenant_id);
        assert_eq!(restored.key.principal_id, captured.key.principal_id);
        assert_eq!(restored.key.account_id, captured.key.account_id);
        assert_eq!(restored.key.alias, "original alias");
        assert_eq!(restored.key.currency, "USD");
        assert_eq!(restored.key.credential_generation, 17);
        assert_eq!(restored.key.policy.allowed_models, ["legacy-snapshot-only"]);
        assert_eq!(restored.key.policy.requests_per_minute, Some(23));
        assert_eq!(restored.key.policy.tokens_per_minute, Some(4567));
        assert_eq!(restored.key.policy.max_concurrency, Some(8));
        assert_eq!(
            restored.key.policy.enforcement_mode,
            crate::model::EnforcementMode::MeteredUnlimited
        );
        assert_eq!(restored.key.policy.daily_budget.as_deref(), Some("12.34"));
        assert_eq!(restored.key.policy.weekly_budget.as_deref(), Some("56.78"));
        assert_eq!(
            restored.key.policy.lifetime_budget.as_deref(),
            Some("90.12")
        );
    }

    #[test]
    fn owned_key_roundtrip_retains_unconfigured_rates_as_null() {
        let mut captured = owned_conversation();
        captured.key.policy.requests_per_minute = None;
        captured.key.policy.tokens_per_minute = None;
        captured.key.policy.max_concurrency = None;
        let encoded = serde_json::to_value(&captured).unwrap();
        for field in [
            "requests_per_minute",
            "tokens_per_minute",
            "max_concurrency",
        ] {
            assert!(encoded["key"]["policy"][field].is_null());
        }
        let restored: OwnedConversation = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), encoded);
    }

    #[test]
    fn incomplete_owned_key_does_not_reconstruct_identity_or_policy_defaults() {
        let original = serde_json::to_value(owned_conversation()).unwrap();
        for field in ["alias", "currency", "credential_generation", "policy"] {
            let mut incomplete = original.clone();
            incomplete["key"].as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<OwnedConversation>(incomplete).is_err());
        }
        for field in [
            "allowed_models",
            "requests_per_minute",
            "tokens_per_minute",
            "max_concurrency",
            "enforcement_mode",
            "daily_budget",
            "weekly_budget",
            "lifetime_budget",
        ] {
            let mut incomplete = original.clone();
            incomplete["key"]["policy"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(serde_json::from_value::<OwnedConversation>(incomplete).is_err());
        }
    }

    #[test]
    fn owned_usage_roundtrip_retains_cache_evidence_and_service_tier() {
        let original = TokenUsage {
            input_tokens: 19,
            cached_input_tokens: 7,
            cache_write_tokens: 3,
            output_tokens: 11,
            service_tier: Some("priority".into()),
            cache_coverage: Some(crate::model::CacheUsageCoverage {
                read_tokens: 7,
                inclusive_input_tokens: Some(26),
            }),
        };
        let bytes = serde_json::to_vec(&UsageWire::from(original)).unwrap();
        let restored = serde_json::from_slice::<UsageWire>(&bytes).unwrap().usage();
        assert_eq!(restored.input_tokens, 19);
        assert_eq!(restored.cached_input_tokens, 7);
        assert_eq!(restored.cache_write_tokens, 3);
        assert_eq!(restored.output_tokens, 11);
        assert_eq!(restored.service_tier.as_deref(), Some("priority"));
        let coverage = restored.cache_coverage.unwrap();
        assert_eq!(coverage.read_tokens, 7);
        assert_eq!(coverage.inclusive_input_tokens, Some(26));
    }
}
