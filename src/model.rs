use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod request_terminal_cause;
pub use request_terminal_cause::RequestTerminalCause;
pub(crate) use request_terminal_cause::failure_diagnostic;

pub const MONEY_SCALE: i64 = 1_000_000;
pub const JSON_SAFE_INTEGER_MAX: u64 = 9_007_199_254_740_991;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EnforcementMode {
    #[default]
    Prepaid,
    /// Records exact priced usage without synchronously reserving a shared
    /// balance, budget, rate-window, or per-key concurrency counter. This is
    /// the postpaid path for credentials whose spend is intentionally
    /// unlimited while their usage remains fully auditable.
    MeteredUnlimited,
}

impl EnforcementMode {
    pub const fn enforces_prepaid_limits(self) -> bool {
        matches!(self, Self::Prepaid)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prepaid => "prepaid",
            Self::MeteredUnlimited => "metered_unlimited",
        }
    }

    pub fn from_storage(value: &str) -> Option<Self> {
        match value {
            "prepaid" => Some(Self::Prepaid),
            "metered_unlimited" => Some(Self::MeteredUnlimited),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPolicy {
    /// Migration-only source retained so old in-tree fixtures keep compiling.
    /// It is deliberately absent from every serialized or deserialized public
    /// policy contract; normalized routing grants are the sole authority.
    #[doc(hidden)]
    #[serde(default, skip_serializing)]
    pub allowed_models: Vec<String>,
    #[serde(default)]
    pub requests_per_minute: Option<u32>,
    #[serde(default)]
    pub tokens_per_minute: Option<u64>,
    #[serde(default)]
    pub max_concurrency: Option<u32>,
    #[serde(default)]
    pub enforcement_mode: EnforcementMode,
    pub daily_budget: Option<String>,
    pub weekly_budget: Option<String>,
    pub lifetime_budget: Option<String>,
}

/// Strict public policy input. Routing authorization is intentionally absent:
/// callers grant stable route or route-group IDs alongside the credential.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPolicyInput {
    #[serde(default)]
    pub requests_per_minute: Option<u32>,
    #[serde(default)]
    pub tokens_per_minute: Option<u64>,
    #[serde(default)]
    pub max_concurrency: Option<u32>,
    #[serde(default)]
    pub enforcement_mode: EnforcementMode,
    pub daily_budget: Option<String>,
    pub weekly_budget: Option<String>,
    pub lifetime_budget: Option<String>,
}

impl Default for KeyPolicyInput {
    fn default() -> Self {
        KeyPolicy::default().into()
    }
}

impl From<KeyPolicyInput> for KeyPolicy {
    fn from(value: KeyPolicyInput) -> Self {
        Self {
            allowed_models: Vec::new(),
            requests_per_minute: value.requests_per_minute,
            tokens_per_minute: value.tokens_per_minute,
            max_concurrency: value.max_concurrency,
            enforcement_mode: value.enforcement_mode,
            daily_budget: value.daily_budget,
            weekly_budget: value.weekly_budget,
            lifetime_budget: value.lifetime_budget,
        }
    }
}

impl From<KeyPolicy> for KeyPolicyInput {
    fn from(value: KeyPolicy) -> Self {
        Self {
            requests_per_minute: value.requests_per_minute,
            tokens_per_minute: value.tokens_per_minute,
            max_concurrency: value.max_concurrency,
            enforcement_mode: value.enforcement_mode,
            daily_budget: value.daily_budget,
            weekly_budget: value.weekly_budget,
            lifetime_budget: value.lifetime_budget,
        }
    }
}

impl Default for KeyPolicy {
    fn default() -> Self {
        Self {
            allowed_models: Vec::new(),
            requests_per_minute: None,
            tokens_per_minute: None,
            max_concurrency: None,
            enforcement_mode: EnforcementMode::Prepaid,
            daily_budget: None,
            weekly_budget: None,
            lifetime_budget: None,
        }
    }
}

#[cfg(test)]
mod key_policy_contract_tests {
    use serde_json::json;

    use super::{EnforcementMode, KeyPolicy, KeyPolicyInput};

    #[test]
    fn optional_rate_limits_preserve_explicit_limits_without_injecting_defaults() {
        for value in [
            json!({}),
            json!({
                "requests_per_minute": null,
                "tokens_per_minute": null,
                "max_concurrency": null
            }),
        ] {
            let policy: KeyPolicyInput = serde_json::from_value(value.clone()).unwrap();
            let encoded = serde_json::to_value(policy).unwrap();
            assert_eq!(
                encoded,
                serde_json::to_value(KeyPolicyInput::default()).unwrap()
            );
            let stored: KeyPolicy = serde_json::from_value(value).unwrap();
            let encoded = serde_json::to_value(stored).unwrap();
            assert_eq!(encoded, serde_json::to_value(KeyPolicy::default()).unwrap());
            for field in [
                "requests_per_minute",
                "tokens_per_minute",
                "max_concurrency",
            ] {
                assert!(encoded[field].is_null());
            }
        }
        let numeric = json!({
            "requests_per_minute": 60,
            "tokens_per_minute": 100000,
            "max_concurrency": 4
        });
        let stored: KeyPolicy = serde_json::from_value(numeric.clone()).unwrap();
        let public: KeyPolicyInput = serde_json::from_value(numeric.clone()).unwrap();
        assert_eq!(stored.requests_per_minute, Some(60));
        assert_eq!(stored.tokens_per_minute, Some(100000));
        assert_eq!(stored.max_concurrency, Some(4));
        let encoded = serde_json::to_value(stored).unwrap();
        assert_eq!(
            serde_json::to_value(KeyPolicy::from(public)).unwrap(),
            encoded
        );
        for field in [
            "requests_per_minute",
            "tokens_per_minute",
            "max_concurrency",
        ] {
            assert_eq!(encoded[field], numeric[field]);
        }
    }

    #[test]
    fn public_policy_defaults_to_prepaid_and_round_trips_metered_unlimited() {
        let defaulted: KeyPolicyInput = serde_json::from_value(json!({})).unwrap();
        assert_eq!(defaulted.enforcement_mode, EnforcementMode::Prepaid);

        let unlimited: KeyPolicyInput = serde_json::from_value(json!({
            "enforcement_mode": "metered_unlimited"
        }))
        .unwrap();
        assert_eq!(
            unlimited.enforcement_mode,
            EnforcementMode::MeteredUnlimited
        );
        assert_eq!(
            serde_json::to_value(unlimited)
                .unwrap()
                .get("enforcement_mode"),
            Some(&json!("metered_unlimited"))
        );
    }

    #[test]
    fn public_policy_rejects_legacy_model_names_and_views_never_emit_them() {
        assert!(
            serde_json::from_value::<KeyPolicyInput>(json!({
                "allowed_models": ["*"] ,
                "requests_per_minute": 60,
                "tokens_per_minute": 100_000,
                "max_concurrency": 4,
                "daily_budget": null,
                "weekly_budget": null,
                "lifetime_budget": null
            }))
            .is_err()
        );

        let legacy: KeyPolicy = serde_json::from_value(json!({
            "allowed_models": ["legacy-model"],
            "requests_per_minute": 60,
            "tokens_per_minute": 100_000,
            "max_concurrency": 4,
            "daily_budget": null,
            "weekly_budget": null,
            "lifetime_budget": null
        }))
        .unwrap();
        assert_eq!(legacy.allowed_models, ["legacy-model"]);
        assert!(
            serde_json::to_value(legacy)
                .unwrap()
                .get("allowed_models")
                .is_none()
        );
    }
}

#[derive(Clone, Debug)]
pub struct AuthenticatedKey {
    pub key_id: Uuid,
    pub tenant_id: Uuid,
    pub principal_id: Uuid,
    pub account_id: Uuid,
    pub alias: String,
    pub currency: String,
    pub credential_generation: i64,
    pub policy: KeyPolicy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IssuedKey {
    pub key_id: Uuid,
    pub account_id: Uuid,
    pub alias: String,
    pub currency: String,
    pub credential_generation: i64,
    pub key: String,
    pub fingerprint: String,
}

/// A credential that an explicitly authorized management caller requested to
/// copy. This is never included in a list or self-service representation.
#[derive(Serialize)]
pub struct CopiedClientCredential {
    pub key_id: Uuid,
    pub credential_generation: i64,
    pub key: String,
}

/// A service credential that an explicitly authorized global management caller
/// requested to copy. This is never included in service-token lists.
#[derive(Serialize)]
pub struct CopiedServiceCredential {
    pub service_id: Uuid,
    pub credential_generation: i64,
    pub token: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyView {
    pub key_id: Uuid,
    pub alias: String,
    pub currency: String,
    pub credential_generation: i64,
    pub created_at: i64,
    pub policy: KeyPolicy,
    pub available_balance: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyAliasView {
    pub key_id: Uuid,
    pub alias: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyRateLimitSnapshot {
    pub limit: Option<u64>,
    pub used: u64,
    pub remaining: Option<u64>,
    pub reset_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyConcurrencySnapshot {
    pub limit: Option<u32>,
    pub active: u64,
    pub remaining: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyBudgetSnapshot {
    pub limit: Option<String>,
    pub settled: String,
    pub reserved: String,
    pub remaining: Option<String>,
    pub reset_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyLimitSnapshot {
    pub key_id: Uuid,
    pub captured_at: i64,
    pub currency: String,
    pub available_balance: String,
    pub reserved_balance: String,
    pub rpm: KeyRateLimitSnapshot,
    pub tpm: KeyRateLimitSnapshot,
    pub concurrency: KeyConcurrencySnapshot,
    pub daily_budget: KeyBudgetSnapshot,
    pub weekly_budget: KeyBudgetSnapshot,
    pub lifetime_budget: KeyBudgetSnapshot,
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedKeyView {
    pub key_id: Uuid,
    pub account_id: Uuid,
    pub tenant_external_id: String,
    pub principal_external_id: String,
    pub alias: String,
    pub currency: String,
    pub status: String,
    pub creation_source: String,
    pub archived_at: Option<i64>,
    pub credential_generation: i64,
    pub fingerprint: Option<String>,
    pub credential_copy_available: bool,
    pub created_at: i64,
    pub updated_at: i64,
    pub policy: KeyPolicy,
    pub available_balance: String,
    pub reserved_balance: String,
}

#[derive(Clone, Debug)]
pub struct AuthenticatedService {
    pub service_id: Option<Uuid>,
    /// Exact credential which authenticated this request; evidence-bearing
    /// mutations fence this generation again inside their transaction.
    pub credential_generation: Option<i64>,
    pub scopes: Vec<String>,
    pub tenant_external_id: Option<String>,
}

impl AuthenticatedService {
    pub fn bootstrap() -> Self {
        Self {
            service_id: None,
            credential_generation: None,
            scopes: vec!["*".to_owned()],
            tenant_external_id: None,
        }
    }

    pub fn allows(&self, required: &str) -> bool {
        self.scopes
            .iter()
            .any(|scope| scope == required || (self.service_id.is_none() && scope.as_str() == "*"))
    }
}

#[cfg(test)]
mod authenticated_service_tests {
    use super::AuthenticatedService;

    #[test]
    fn only_bootstrap_identity_can_use_the_global_scope() {
        assert!(AuthenticatedService::bootstrap().allows("keys:write"));

        let managed = AuthenticatedService {
            service_id: Some(uuid::Uuid::now_v7()),
            credential_generation: Some(1),
            scopes: vec!["*".to_owned(), "keys:*".to_owned(), "keys:read".to_owned()],
            tenant_external_id: None,
        };
        assert!(managed.allows("keys:read"));
        assert!(!managed.allows("keys:write"));
        assert!(!managed.allows("prices:read"));
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct IssuedServiceToken {
    pub service_id: Uuid,
    pub name: String,
    pub credential_generation: i64,
    pub token: String,
    pub fingerprint: String,
    pub scopes: Vec<String>,
    pub tenant_external_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ServiceTokenView {
    pub service_id: Uuid,
    pub name: String,
    pub status: String,
    pub credential_generation: i64,
    pub fingerprint: String,
    pub credential_copy_available: bool,
    pub scopes: Vec<String>,
    pub tenant_external_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct LedgerEntryView {
    pub entry_id: Uuid,
    pub kind: String,
    pub amount: String,
    pub currency: String,
    pub source: String,
    pub idempotency_key: Option<String>,
    pub created_at: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AccountSettlementKind {
    Text,
    Generation,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct AccountSettlementView {
    pub settlement_id: Uuid,
    pub settlement_sequence: i64,
    pub request_id: Uuid,
    pub kind: AccountSettlementKind,
    pub account_id: Uuid,
    pub key_id: Uuid,
    pub model: String,
    pub cost: String,
    pub currency: String,
    pub settled_at: i64,
    pub completed_at: i64,
    pub input_tokens: Option<i64>,
    pub cached_input_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub usage_basis: Option<RequestUsageBasis>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct AccountSettlementCursor {
    pub after_sequence: i64,
    pub after_id: Uuid,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct AccountSettlementPage {
    pub items: Vec<AccountSettlementView>,
    pub next_cursor: Option<AccountSettlementCursor>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SettlementCorrectionFeedState {
    Matched,
    NotApplicableMetered,
    Missing,
    Mismatch,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SettlementCorrectionReviewState {
    ReadyForEvidence,
    InvariantMismatch,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionOriginalView {
    pub usage_basis: RequestUsageBasis,
    pub cost: String,
    pub input_tokens: i64,
    pub cached_input_tokens: i64,
    pub cache_write_tokens: i64,
    pub output_tokens: i64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionEvidenceView {
    pub archive_state: RequestArchiveState,
    pub response_available: bool,
    pub provider_usage: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionInvariantsView {
    pub reservation_settled: bool,
    pub reservation_actual_matches_cost: bool,
    pub token_counts_non_negative: bool,
    pub token_ceiling_matches_reservation: bool,
    pub usage_ledger_unique: bool,
    pub usage_ledger_matches_cost: bool,
    pub settlement_feed: SettlementCorrectionFeedState,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionPendingView {
    pub corrected_usage_basis: Option<RequestUsageBasis>,
    pub corrected_cost: Option<String>,
    pub maximum_possible_rebate: String,
    pub required_confirmation: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionPreviewView {
    pub request_id: Uuid,
    pub reservation_id: Uuid,
    pub usage_ledger_entry_id: Option<Uuid>,
    pub account_id: Uuid,
    pub key_id: Uuid,
    pub protocol: String,
    pub model: String,
    pub status_code: i64,
    pub error_code: Option<String>,
    pub created_at: i64,
    pub completed_at: i64,
    pub currency: String,
    pub original: SettlementCorrectionOriginalView,
    pub evidence: SettlementCorrectionEvidenceView,
    pub invariants: SettlementCorrectionInvariantsView,
    pub review_state: SettlementCorrectionReviewState,
    pub pending_correction: SettlementCorrectionPendingView,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionPreviewCursor {
    pub after_created_at: i64,
    pub after_request_id: Uuid,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SettlementCorrectionPreviewPage {
    pub items: Vec<SettlementCorrectionPreviewView>,
    pub next_cursor: Option<SettlementCorrectionPreviewCursor>,
}

/// Desired-state adjustment for one attributed settlement namespace.  Amounts
/// are stored as integer micros so reconciliation is exact and does not depend
/// on decimal serialization at the internal boundary.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReconcileSettlementAdjustmentInput {
    pub account_id: Uuid,
    pub settlement_id: Uuid,
    pub namespace: String,
    pub request_kind: AccountSettlementKind,
    pub request_id: Uuid,
    pub currency: String,
    pub desired_rebate_micros: i64,
    pub version: i64,
    pub decision_digest: String,
    pub source: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SettlementAdjustmentReconcileResult {
    pub account_id: Uuid,
    pub settlement_id: Uuid,
    pub namespace: String,
    pub request_kind: AccountSettlementKind,
    pub request_id: Uuid,
    pub currency: String,
    pub desired_rebate_micros: i64,
    pub applied_delta_micros: i64,
    pub cumulative_rebate_micros: i64,
    pub remaining_rebate_micros: i64,
    pub version: i64,
    pub adjustment_entry_id: Option<Uuid>,
    pub event_id: Uuid,
    pub created_at: i64,
    pub replayed: bool,
}

/// Stable subscription identity plus the currently effective billing-cycle
/// entitlement. Rotating downstream credentials never changes either ID.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntitlementView {
    pub entitlement_id: Uuid,
    pub cycle_id: Uuid,
    pub tenant_external_id: String,
    pub account_id: Uuid,
    pub provider: String,
    pub external_subscription_id: String,
    pub external_cycle_id: String,
    pub period_start: i64,
    pub period_end: i64,
    pub currency: String,
    pub desired: String,
    pub consumed: String,
    pub remaining: String,
    pub status: String,
    pub version: i64,
    pub replaced_by_entitlement_id: Option<Uuid>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntitlementReconcileResult {
    #[serde(flatten)]
    pub entitlement: EntitlementView,
    /// Net credit-account movement caused by this atomic operation. A negative
    /// value is the unused entitlement that was revoked.
    pub ledger_delta: String,
    /// Populated by `replace`; it identifies the old stable subscription.
    pub replaced_entitlement_id: Option<Uuid>,
}

/// Stages a live proxy request can have recorded. Anything else, including a
/// delivery-contract marker, is not an in-flight stage.
pub(crate) fn recorded_in_flight_stage(value: Option<String>) -> Option<String> {
    match value.as_deref() {
        Some("upstream_response_headers" | "upstream_response_body" | "response_delivery") => value,
        _ => None,
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct RequestView {
    /// Independently acknowledged execution outcome; accounting may remain unknown.
    pub operational_terminal: Option<RequestOperationalTerminalView>,
    pub egress: Option<RequestEgressObservation>,
    pub usage_basis: Option<RequestUsageBasis>,
    /// Only an explicitly persisted context-compaction marker is true.
    /// Absence (including legacy false/default observations) remains unknown.
    pub compaction: Option<bool>,
    pub first_output_ms: Option<i64>,
    pub generation_duration_ms: Option<i64>,
    pub request_id: Uuid,
    pub created_at: i64,
    /// Time at which terminal accounting was committed. An execution may already
    /// be terminal while this remains absent; see `operational_terminal`.
    pub completed_at: Option<i64>,
    /// Completion timestamp reported by an imported source. Native request
    /// records do not synthesize this field from their local completion time.
    pub source_completed_at: Option<i64>,
    /// Request execution lifecycle. This is deliberately separate from
    /// `error_code`, which remains the persisted failure classification.
    pub lifecycle_state: RequestLifecycleState,
    pub protocol: String,
    pub model: String,
    pub upstream_model: Option<String>,
    /// Stable upstream identity assigned to this request. For text traffic
    /// this is the final pending assignment after any pre-delivery failover,
    /// not an attempt history.
    pub upstream_account_id: Option<Uuid>,
    /// Stable route identity assigned to this request. Historical generation
    /// jobs can lack a route snapshot.
    pub route_id: Option<Uuid>,
    pub status_code: Option<i64>,
    pub duration_ms: Option<i64>,
    /// Compatibility fields retained as scalar Rust values for existing
    /// in-process callers. Serialization reads their nullable wire values from
    /// `usage` and `billing`, so an unknown observation is never exposed as
    /// zero to API clients.
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub input_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cached_input_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cache_write_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub output_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cost: String,
    /// Historical request currency when it was durably captured. It remains
    /// absent for generation history whose currency cannot be recovered
    /// without consulting mutable key state.
    pub currency: Option<String>,
    /// Protocol-specific usage avoids overloading text-token fields for
    /// asynchronous generation jobs.
    pub usage: RequestUsageView,
    /// Billing is a separate nullable observation. Archive-only records are
    /// explicitly non-billable and never enter request or generation totals.
    pub billing: RequestBillingView,
    pub error_code: Option<String>,
    pub terminal_cause_code: Option<String>,
    /// Stage recorded while the request was still open. Absence means no stage
    /// was stored. A finished row may still carry the last stage; the operator
    /// label uses it only while `status_code` is absent.
    pub in_flight_stage: Option<String>,
    /// Fixed supplier reason reconstructed from a bounded native inline envelope.
    pub supplier_error: Option<crate::supplier_error::SupplierError>,
    /// Current durable archive workflow state. Terminal spool transitions are
    /// also emitted on the request event stream so an open view can converge.
    pub archive_state: RequestArchiveState,
    /// Present only on operator-scoped writes. Self-service responses do
    /// not need to repeat or broaden credential identity metadata.
    pub credential_identity: Option<RequestCredentialIdentityView>,
    /// Bounded, persisted conversation semantics for this request. A missing
    /// value means this request kind has no request/session write (for
    /// example a generation job); it is never synthesized from model or prompt
    /// text while serving history.
    pub session_context: Option<RequestSessionContext>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestOperationalTerminalView {
    pub completed_at: i64,
    pub stage: Option<String>,
    pub financial_state: RequestFinancialState,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestFinancialState {
    Pending,
    Unknown,
    Applied,
}

impl Serialize for RequestView {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let tokens = self.usage.tokens.as_ref();
        let mut state = serializer.serialize_struct("RequestView", 34)?;
        state.serialize_field("operational_terminal", &self.operational_terminal)?;
        state.serialize_field("egress", &self.egress)?;
        state.serialize_field("usage_basis", &self.usage_basis)?;
        state.serialize_field("compaction", &self.compaction.filter(|value| *value))?;
        state.serialize_field("request_id", &self.request_id)?;
        state.serialize_field("created_at", &self.created_at)?;
        state.serialize_field("completed_at", &self.completed_at)?;
        state.serialize_field("source_completed_at", &self.source_completed_at)?;
        state.serialize_field("lifecycle_state", &self.lifecycle_state)?;
        state.serialize_field("protocol", &self.protocol)?;
        state.serialize_field("model", &self.model)?;
        state.serialize_field("upstream_model", &self.upstream_model)?;
        state.serialize_field("upstream_account_id", &self.upstream_account_id)?;
        state.serialize_field("route_id", &self.route_id)?;
        state.serialize_field("status_code", &self.status_code)?;
        state.serialize_field("first_output_ms", &self.first_output_ms)?;
        state.serialize_field("generation_duration_ms", &self.generation_duration_ms)?;
        state.serialize_field("duration_ms", &self.duration_ms)?;
        state.serialize_field("input_tokens", &tokens.and_then(|value| value.input_tokens))?;
        state.serialize_field(
            "cached_input_tokens",
            &tokens.and_then(|value| value.cached_input_tokens),
        )?;
        state.serialize_field(
            "cache_write_tokens",
            &tokens.and_then(|value| value.cache_write_tokens),
        )?;
        state.serialize_field(
            "output_tokens",
            &tokens.and_then(|value| value.output_tokens),
        )?;
        state.serialize_field("cost", &self.billing.cost)?;
        state.serialize_field("currency", &self.currency)?;
        state.serialize_field("usage", &self.usage)?;
        state.serialize_field("billing", &self.billing)?;
        state.serialize_field("error_code", &self.error_code)?;
        state.serialize_field("terminal_cause_code", &self.terminal_cause_code)?;
        state.serialize_field("in_flight_stage", &self.in_flight_stage)?;
        let diagnostic = failure_diagnostic(self.terminal_cause_code.as_deref());
        let diagnostic = diagnostic.map(|value| {
            // An operational terminal records a phase the request reached, and
            // that phase is finer evidence than the typed cause. A buffered
            // request ends with "buffered_response_ready", which marks the
            // start of finalization rather than a phase reached, so it must
            // not overwrite the typed stage. An absent stage stays absent.
            let stage = match self.operational_terminal.as_ref() {
                None => value.stage,
                Some(terminal) => match terminal.stage.as_deref() {
                    Some("buffered_response_ready") => value.stage,
                    other => other,
                },
            };
            serde_json::json!({
                "stage": stage,
                "source": value.source,
                "reason": value.reason,
            })
        });
        state.serialize_field("failure_diagnostic", &diagnostic)?;
        state.serialize_field("supplier_error", &self.supplier_error)?;
        state.serialize_field("archive_state", &self.archive_state)?;
        state.serialize_field("credential_identity", &self.credential_identity)?;
        state.serialize_field("session_context", &self.session_context)?;
        state.end()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestEgressObservation {
    pub selected: crate::db::egress::SelectedEgress,
    pub observed_at: i64,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestLifecycleState {
    Preparing,
    Queued,
    Submitting,
    Running,
    Cancelling,
    Pending,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestArchiveState {
    Capturing,
    Pending,
    Uploading,
    MetadataOnly,
    Bound,
    Gap,
}

impl RequestArchiveState {
    pub(crate) fn from_storage(value: &str) -> Option<Self> {
        match value {
            "capturing" => Some(Self::Capturing),
            "pending" => Some(Self::Pending),
            "uploading" => Some(Self::Uploading),
            "metadata_only" => Some(Self::MetadataOnly),
            "bound" => Some(Self::Bound),
            "gap" => Some(Self::Gap),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestTokenUsageView {
    pub input_tokens: Option<i64>,
    pub cached_input_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestGenerationUsageView {
    pub billed_units: Option<i64>,
    pub billing_unit: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestUsageView {
    pub tokens: Option<RequestTokenUsageView>,
    pub generation: Option<RequestGenerationUsageView>,
}

/// Provenance of recorded text-token quantities, not proof of a provider bill.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RequestUsageBasis {
    ProviderReported,
    ProviderEstimated,
    ContractCeiling,
    NotObserved,
}

impl RequestUsageBasis {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ProviderReported => "provider_reported",
            Self::ProviderEstimated => "provider_estimated",
            Self::ContractCeiling => "contract_ceiling",
            Self::NotObserved => "not_observed",
        }
    }

    pub(crate) fn from_storage(value: &str) -> Option<Self> {
        match value {
            "provider_reported" => Some(Self::ProviderReported),
            "provider_estimated" => Some(Self::ProviderEstimated),
            "contract_ceiling" => Some(Self::ContractCeiling),
            "not_observed" => Some(Self::NotObserved),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestBillingView {
    pub billable: bool,
    pub cost: Option<String>,
    pub currency: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestCredentialIdentityView {
    pub tenant_external_id: String,
    pub key_id: Uuid,
    pub key_alias: String,
    pub principal_external_id: String,
}

/// Exclusive keyset cursor for the operator request history.  A timestamp is
/// not unique at production write rates, so the stable request id is part of
/// the cursor and callers must pass both fields together.
#[derive(Clone, Debug, Serialize)]
pub struct RequestListCursor {
    pub before_created_at: i64,
    pub before_id: Uuid,
}

/// Optional envelope for operator request history.  The original array
/// response remains supported for API clients which have not opted into this
/// cursor contract.
#[derive(Clone, Debug, Serialize)]
pub struct RequestListResponse {
    pub requests: Vec<RequestView>,
    pub next_cursor: Option<RequestListCursor>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestSessionAssociation {
    Confirmed,
    Unlinked,
}

/// Client declarations captured at ingress; these do not confirm a logical session.
#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct CapturedRequestSessionIdentity {
    pub thread_id: Option<String>,
    pub declared_id: Option<String>,
    pub client_session_id: Option<String>,
    pub parent_thread_id: Option<String>,
    pub source: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Deserialize)]
pub struct RequestSessionContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captured: Option<CapturedRequestSessionIdentity>,
    /// Internal logical-session identifier used by the session detail API.
    /// Unlinked request records deliberately keep this null.
    pub session_id: Option<String>,
    pub association: RequestSessionAssociation,
    pub session_name: Option<String>,
    pub task_kind: Option<String>,
    pub agent_id: Option<String>,
    /// Provenance of the optional human/execution semantics, currently
    /// `declared` when a compatible downstream client supplied them.
    pub semantics_source: Option<String>,
}

impl RequestSessionContext {
    pub fn unlinked(session_id: Option<String>) -> Self {
        Self {
            session_id,
            association: RequestSessionAssociation::Unlinked,
            captured: None,
            session_name: None,
            task_kind: None,
            agent_id: None,
            semantics_source: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct RequestEventView {
    #[serde(default)]
    pub operational_terminal: Option<RequestOperationalTerminalView>,
    #[serde(default)]
    pub egress: Option<RequestEgressObservation>,
    pub usage_basis: Option<RequestUsageBasis>,
    pub compaction: Option<bool>,
    pub first_output_ms: Option<i64>,
    pub generation_duration_ms: Option<i64>,
    pub event_id: Uuid,
    pub request_id: Uuid,
    pub event_at: i64,
    pub event_kind: String,
    /// Receipt time from the tenant/key-owned request record, not event time.
    pub created_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub source_completed_at: Option<i64>,
    pub lifecycle_state: RequestLifecycleState,
    pub upstream_model: Option<String>,
    pub upstream_account_id: Option<Uuid>,
    pub route_id: Option<Uuid>,
    pub currency: Option<String>,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cached_input_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cache_write_tokens: i64,
    pub session_context: Option<RequestSessionContext>,
    pub key_id: Uuid,
    pub protocol: String,
    pub model: String,
    pub status_code: Option<i64>,
    pub duration_ms: Option<i64>,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub input_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub output_tokens: i64,
    #[serde(deserialize_with = "deserialize_nullable_default")]
    pub cost: String,
    pub usage: RequestUsageView,
    pub billing: RequestBillingView,
    pub error_code: Option<String>,
    pub terminal_cause_code: Option<String>,
    /// Current open-request stage joined from the request row when the event is read.
    pub in_flight_stage: Option<String>,
    /// Fixed supplier reason reconstructed from a bounded native inline envelope.
    pub supplier_error: Option<crate::supplier_error::SupplierError>,
    pub archive_state: RequestArchiveState,
    pub credential_identity: Option<RequestCredentialIdentityView>,
}

impl Serialize for RequestEventView {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let tokens = self.usage.tokens.as_ref();
        let mut state = serializer.serialize_struct("RequestEventView", 36)?;
        state.serialize_field("operational_terminal", &self.operational_terminal)?;
        state.serialize_field("egress", &self.egress)?;
        state.serialize_field("usage_basis", &self.usage_basis)?;
        state.serialize_field("compaction", &self.compaction.filter(|value| *value))?;
        state.serialize_field("event_id", &self.event_id)?;
        state.serialize_field("request_id", &self.request_id)?;
        state.serialize_field("event_at", &self.event_at)?;
        state.serialize_field("event_kind", &self.event_kind)?;
        state.serialize_field("created_at", &self.created_at)?;
        state.serialize_field("completed_at", &self.completed_at)?;
        state.serialize_field("source_completed_at", &self.source_completed_at)?;
        state.serialize_field("lifecycle_state", &self.lifecycle_state)?;
        state.serialize_field("upstream_model", &self.upstream_model)?;
        state.serialize_field("upstream_account_id", &self.upstream_account_id)?;
        state.serialize_field("route_id", &self.route_id)?;
        state.serialize_field("currency", &self.currency)?;
        state.serialize_field(
            "cached_input_tokens",
            &tokens.and_then(|value| value.cached_input_tokens),
        )?;
        state.serialize_field(
            "cache_write_tokens",
            &tokens.and_then(|value| value.cache_write_tokens),
        )?;
        state.serialize_field("session_context", &self.session_context)?;
        state.serialize_field("key_id", &self.key_id)?;
        state.serialize_field("protocol", &self.protocol)?;
        state.serialize_field("model", &self.model)?;
        state.serialize_field("status_code", &self.status_code)?;
        state.serialize_field("first_output_ms", &self.first_output_ms)?;
        state.serialize_field("generation_duration_ms", &self.generation_duration_ms)?;
        state.serialize_field("duration_ms", &self.duration_ms)?;
        state.serialize_field("input_tokens", &tokens.and_then(|value| value.input_tokens))?;
        state.serialize_field(
            "output_tokens",
            &tokens.and_then(|value| value.output_tokens),
        )?;
        state.serialize_field("cost", &self.billing.cost)?;
        state.serialize_field("usage", &self.usage)?;
        state.serialize_field("billing", &self.billing)?;
        state.serialize_field("error_code", &self.error_code)?;
        state.serialize_field("terminal_cause_code", &self.terminal_cause_code)?;
        state.serialize_field("in_flight_stage", &self.in_flight_stage)?;
        state.serialize_field(
            "failure_diagnostic",
            &failure_diagnostic(self.terminal_cause_code.as_deref()),
        )?;
        state.serialize_field("supplier_error", &self.supplier_error)?;
        state.serialize_field("archive_state", &self.archive_state)?;
        state.serialize_field("credential_identity", &self.credential_identity)?;
        state.end()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RequestArchiveRefs {
    /// Permanent semantic body authority. Raw locators below are legacy
    /// provenance while their consumers migrate; they are not semantic roots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_archive: Option<crate::archive::SemanticArchiveAuthority>,
    pub view: RequestView,
    pub request_object: String,
    pub response_object: Option<String>,
    pub response_json: Option<serde_json::Value>,
    pub provenance: Option<RequestProvenanceView>,
    pub request_archive_state: RequestArchiveState,
    pub request_archive_reason: Option<String>,
    pub response_archive_state: RequestArchiveState,
    pub response_archive_reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestProvenanceView {
    pub source: String,
    pub disposition: String,
    pub unlinked: bool,
    pub external_request_id: String,
    pub proof_digest: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct SemanticArchiveView {
    /// Hash-derived revisions are decimal strings on the JSON/JavaScript wire.
    pub manifest_revision: String,
    #[serde(rename = "projection_version")]
    pub archive_format_version: u32,
    pub semantic_head: crate::archive::SemanticHead,
    pub coverage: crate::archive::SemanticCoverage,
}

#[derive(Clone, Debug, Serialize)]
pub struct RequestDetail {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub semantic_archive: Option<SemanticArchiveView>,
    #[serde(flatten)]
    pub view: RequestView,
    pub request_body: serde_json::Value,
    pub response_body: serde_json::Value,
    pub archive_complete: bool,
    pub archive: RequestArchiveCompletenessView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provenance: Option<RequestProvenanceView>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub transport_diagnostics: Vec<RequestTransportDiagnosticView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub egress_attempts: Option<Vec<crate::db::egress::RequestEgressAttempt>>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestTransportDiagnosticView {
    pub upstream_account_id: Uuid,
    pub route_id: Uuid,
    pub credential_generation: i64,
    pub transport_revision: i64,
    pub failure_kind: String,
    pub failure_stage: String,
    pub gateway_pod: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gateway_node: Option<String>,
    pub failure_domain: String,
    pub observed_at: i64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestArchivePreviewView {
    Stream { bytes: u64 },
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RequestArchiveSideView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<RequestArchivePreviewView>,
    pub state: RequestArchiveState,
    pub complete: bool,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RequestArchiveCompletenessView {
    pub request: RequestArchiveSideView,
    pub response: RequestArchiveSideView,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversationClusterView {
    pub cluster_id: Uuid,
    pub explicit_session_id: Option<String>,
    pub updated_at: i64,
    pub request_count: i64,
    pub candidate_edge_count: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversationCursor {
    pub before_created_at: i64,
    pub before_request_id: Uuid,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversationEdgeView {
    pub from_request_id: Option<Uuid>,
    pub to_request_id: Uuid,
    pub relation: String,
    pub confidence: f64,
    pub evidence: serde_json::Value,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversationRequestView {
    #[serde(flatten)]
    pub request: RequestView,
    pub source: String,
    pub provenance: String,
    pub unlinked: bool,
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::conversation::ExecutionMetadata>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub structure: Option<crate::conversation::ExecutionStructure>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversationClusterDetail {
    pub cluster: ConversationClusterView,
    pub requests: Vec<ConversationRequestView>,
    pub edges: Vec<ConversationEdgeView>,
    pub has_more: bool,
    pub next_cursor: Option<ConversationCursor>,
    pub edges_truncated: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogicalSessionSummary {
    pub session_id: String,
    pub session_name: Option<String>,
    pub task_kind: Option<String>,
    pub cluster_id: Option<Uuid>,
    pub unlinked: bool,
    pub key_id: Uuid,
    pub key_alias: String,
    pub model: String,
    pub upstream_model: Option<String>,
    pub protocol: String,
    pub last_status: String,
    pub last_activity_at: i64,
    pub active_requests: i64,
    pub requests: i64,
    pub errors: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub avg_duration_ms: Option<f64>,
    pub costs: Vec<UsageAnalysisCost>,
    /// Imported archive entries that have no authoritative request fact.
    pub archived_only_requests: i64,
    pub archived_only_errors: i64,
    pub archived_only_input_tokens: i64,
    pub archived_only_output_tokens: i64,
    pub archived_only_avg_duration_ms: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogicalSessionListCursor {
    pub before_last_activity_at: i64,
    pub before_session_id: String,
    pub before_key_id: Uuid,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogicalSessionListResponse {
    pub generated_at: i64,
    pub sessions: Vec<LogicalSessionSummary>,
    pub next_cursor: Option<LogicalSessionListCursor>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogicalSessionSummaryBatchResponse {
    pub generated_at: i64,
    pub sessions: Vec<LogicalSessionSummary>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogicalSessionDetail {
    pub session_id: String,
    pub cluster_id: Option<Uuid>,
    pub unlinked: bool,
    pub requests: Vec<ConversationRequestView>,
    pub edges: Vec<ConversationEdgeView>,
    pub has_more: bool,
    pub next_cursor: Option<ConversationCursor>,
    pub edges_truncated: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StatsSummary {
    pub total_requests: i64,
    pub successful_requests: i64,
    pub failed_requests: i64,
    pub pending_requests: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_usage: CacheStats,
    /// Single-currency compatibility value. `None` means the write spans currencies.
    pub total_cost: Option<String>,
    pub costs: Vec<UsageAnalysisCost>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CacheStats {
    pub reported_read_tokens: i64,
    pub reported_requests: i64,
    pub known_read_tokens: i64,
    pub known_input_tokens: i64,
    pub eligible_requests: i64,
    pub unknown_requests: i64,
    pub hit_rate: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct StatsBucket {
    pub name: String,
    pub requests: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    /// Single-currency compatibility value. `None` means the bucket spans currencies.
    pub cost: Option<String>,
    pub costs: Vec<UsageAnalysisCost>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SelfStats {
    pub key_id: Uuid,
    pub summary: StatsSummary,
    pub by_model: Vec<StatsBucket>,
    pub by_day: Vec<StatsBucket>,
    pub errors: Vec<StatsBucket>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OperatorStats {
    pub summary: StatsSummary,
    pub by_model: Vec<StatsBucket>,
    pub by_day: Vec<StatsBucket>,
    pub errors: Vec<StatsBucket>,
}

/// A compact terminal-traffic write for an operator-selected scope and
/// exact inclusive time window. It is deliberately separate from the general
/// usage-analysis response: callers get a bounded operational view rather
/// than every analytics dimension.
#[derive(Clone, Debug, Default, Serialize)]
pub struct MonitoringMetrics {
    pub requests: i64,
    pub successful_requests: i64,
    pub failed_requests: i64,
    /// Uncached input, cached reads, cache writes, and output, each counted once.
    pub total_tokens: i64,
    /// Cached reads divided by all input tokens. `None` means there was no input usage.
    pub cache_rate: Option<f64>,
    pub avg_duration_ms: Option<f64>,
    pub p95_duration_ms: Option<i64>,
    /// True when the percentile falls above the final finite histogram bound.
    pub p95_is_capped: bool,
    /// Stable ascending currency order. Unlike currencies are never added.
    pub costs: Vec<UsageAnalysisCost>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MonitoringFreshness {
    /// The newest terminal fact's original request/job creation time in this
    /// window. A fact is written only after its outcome is terminal.
    pub latest_terminal_created_at: Option<i64>,
    /// `generated_at - latest_terminal_created_at`, never negative. This is
    /// absent when the window has no terminal traffic.
    pub age_millis: Option<i64>,
}

/// Versioned interpretation of the durable upstream circuit-breaker state.
/// `unknown` is intentional whenever the selected scope has no terminal
/// traffic or its historical stable account no longer has a current row.
#[derive(Clone, Debug, Serialize)]
pub struct MonitoringHealth {
    pub version: String,
    pub status: String,
    pub observed_at: Option<i64>,
}

/// One terminal fact from a bounded top upstream/model drilldown. `source`
/// distinguishes synchronous request facts from terminal generation facts;
/// started/in-flight rows never enter this type.
#[derive(Clone, Debug, Serialize)]
pub struct MonitoringTerminalOutcome {
    pub id: String,
    pub source: String,
    pub created_at: i64,
    pub status: String,
    pub duration_ms: i64,
    pub error_code: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MonitoringUpstreamModel {
    /// Stable account identity, retained across credential rotation.
    pub upstream_account_id: String,
    pub upstream_name: String,
    pub model: String,
    pub metrics: MonitoringMetrics,
    pub health: MonitoringHealth,
    /// At most five newest terminal outcomes for this exact stable
    /// upstream/model pair and selected time window.
    pub terminal_outcomes: Vec<MonitoringTerminalOutcome>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OperatorMonitoringSnapshot {
    /// Additive payload evolution is keyed separately from the HTTP API
    /// version so an operator can identify this health interpretation.
    pub contract_version: String,
    pub generated_at: i64,
    pub scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_external_id: Option<String>,
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub granularity: String,
    pub latency_is_approximate: bool,
    pub latency_method: String,
    pub summary: MonitoringMetrics,
    pub freshness: MonitoringFreshness,
    /// Aggregate health is unknown when there was no terminal activity in the
    /// selected window. It never guesses health from started request rows.
    pub health: MonitoringHealth,
    /// Top ten stable upstream/model pairs by terminal requests. Unassigned
    /// traffic remains in the summary but has no stable upstream row.
    pub top_upstream_models: Vec<MonitoringUpstreamModel>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageAnalysisCost {
    pub currency: String,
    pub cost: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageAnalysisGenerationUnitsByModality {
    pub modality: String,
    pub currency: String,
    pub units: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageAnalysisGenerationUnitsByBillingUnit {
    pub billing_unit: String,
    pub currency: String,
    pub units: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageAnalysisMetrics {
    /// Comparable successful text requests with retained provider-reported usage.
    /// Absence means this write has no trustworthy rate source.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_rate: Option<UsageOutputRate>,
    pub requests: i64,
    pub success: i64,
    pub failed: i64,
    /// Uncached input tokens. Cached reads and cache writes are reported separately.
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cached_input_tokens: i64,
    pub cache_write_tokens: i64,
    pub generation_units: i64,
    pub avg_duration_ms: Option<f64>,
    pub p95_duration_ms: Option<i64>,
    /// The legacy numeric value is capped at 60 seconds, not an exact percentile.
    pub p95_is_capped: bool,
    pub costs: Vec<UsageAnalysisCost>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageOutputRate {
    pub requests: i64,
    pub output_tokens: i64,
    pub duration_ms: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisBucket {
    pub id: String,
    pub label: String,
    #[serde(flatten)]
    pub metrics: UsageAnalysisMetrics,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisSessionBucket {
    pub id: String,
    pub label: String,
    pub key_id: Uuid,
    pub key_alias: String,
    pub unlinked: bool,
    #[serde(flatten)]
    pub metrics: UsageAnalysisMetrics,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisTimeBucket {
    /// Inclusive UTC bucket start as Unix epoch milliseconds.
    pub bucket_start: i64,
    #[serde(flatten)]
    pub metrics: UsageAnalysisMetrics,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisHeatmapBucket {
    /// Monday 00:00 UTC is 0; Sunday 23:00 UTC is 167.
    pub hour_of_week: i64,
    #[serde(flatten)]
    pub metrics: UsageAnalysisMetrics,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisResponse {
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub granularity: String,
    pub time_zone: String,
    pub p95_is_approximate: bool,
    pub p95_method: String,
    /// `stable_account`: upstream usage stays attached to one provider account across API/OAuth
    /// credential rotations. Historical requests are never relabelled as the current generation.
    pub upstream_grouping: String,
    pub summary: UsageAnalysisMetrics,
    pub generation_units_by_modality: Vec<UsageAnalysisGenerationUnitsByModality>,
    pub generation_units_by_billing_unit: Vec<UsageAnalysisGenerationUnitsByBillingUnit>,
    pub time_series: Vec<UsageAnalysisTimeBucket>,
    pub by_model: Vec<UsageAnalysisBucket>,
    pub by_key: Vec<UsageAnalysisBucket>,
    pub by_session: Vec<UsageAnalysisSessionBucket>,
    pub by_upstream: Vec<UsageAnalysisBucket>,
    pub by_protocol: Vec<UsageAnalysisBucket>,
    pub by_status: Vec<UsageAnalysisBucket>,
    pub errors: Vec<UsageAnalysisBucket>,
    pub heatmap: Vec<UsageAnalysisHeatmapBucket>,
}

/// The bounded usage write used by the operator overview.
///
/// Keeping this response distinct from [`UsageAnalysisResponse`] prevents overview
/// refreshes from implicitly requesting dimensions, sessions, generation breakdowns,
/// or the heatmap that only the complete usage page renders.
#[derive(Clone, Debug, Serialize)]
pub struct UsageAnalysisTrendsResponse {
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub granularity: String,
    pub time_zone: String,
    pub p95_is_approximate: bool,
    pub p95_method: String,
    pub summary: UsageAnalysisMetrics,
    pub time_series: Vec<UsageAnalysisTimeBucket>,
}

/// Usage analytics safe to expose to one authenticated client credential.
///
/// The database layer always scopes this write to the stable `key_id`
/// established by authentication.  Deliberately omit tenant, key, session,
/// route, and upstream dimensions so this type cannot accidentally serialize
/// operator-only identities into the public self-service API.
#[derive(Clone, Debug, Serialize)]
pub struct SelfUsageAnalysisResponse {
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub granularity: String,
    pub time_zone: String,
    pub p95_is_approximate: bool,
    pub p95_method: String,
    pub summary: UsageAnalysisMetrics,
    pub generation_units_by_modality: Vec<UsageAnalysisGenerationUnitsByModality>,
    pub generation_units_by_billing_unit: Vec<UsageAnalysisGenerationUnitsByBillingUnit>,
    pub time_series: Vec<UsageAnalysisTimeBucket>,
    pub by_model: Vec<UsageAnalysisBucket>,
    pub by_protocol: Vec<UsageAnalysisBucket>,
    pub by_status: Vec<UsageAnalysisBucket>,
    pub errors: Vec<UsageAnalysisBucket>,
    pub heatmap: Vec<UsageAnalysisHeatmapBucket>,
}

impl From<UsageAnalysisResponse> for SelfUsageAnalysisResponse {
    fn from(value: UsageAnalysisResponse) -> Self {
        Self {
            from_created_at: value.from_created_at,
            to_created_at: value.to_created_at,
            granularity: value.granularity,
            time_zone: value.time_zone,
            p95_is_approximate: value.p95_is_approximate,
            p95_method: value.p95_method,
            summary: value.summary,
            generation_units_by_modality: value.generation_units_by_modality,
            generation_units_by_billing_unit: value.generation_units_by_billing_unit,
            time_series: value.time_series,
            by_model: value.by_model,
            by_protocol: value.by_protocol,
            by_status: value.by_status,
            errors: value.errors,
            heatmap: value.heatmap,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TenantView {
    pub external_id: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct TenantManagementView {
    pub external_id: String,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelPrice {
    pub id: Uuid,
    pub input_micros_per_million: i64,
    pub output_micros_per_million: i64,
    #[serde(default)]
    pub tiers: Vec<ModelPriceTier>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelPriceTier {
    pub service_tier: String,
    pub input_micros_per_million: i64,
    pub cached_input_micros_per_million: i64,
    pub cache_write_micros_per_million: i64,
    pub output_micros_per_million: i64,
    pub source: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// Uncached input tokens. Protocol parsers normalize OpenAI's inclusive
    /// prompt count before constructing this value.
    pub input_tokens: i64,
    pub cached_input_tokens: i64,
    pub cache_write_tokens: i64,
    pub output_tokens: i64,
    pub service_tier: Option<String>,
    pub cache_coverage: Option<CacheUsageCoverage>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheUsageCoverage {
    pub read_tokens: i64,
    pub inclusive_input_tokens: Option<i64>,
}

impl CacheUsageCoverage {
    pub fn new(read_tokens: i64, inclusive_input_tokens: i64) -> Option<Self> {
        (read_tokens >= 0
            && inclusive_input_tokens >= read_tokens
            && inclusive_input_tokens <= 3_000_000_000)
            .then_some(Self {
                read_tokens,
                inclusive_input_tokens: Some(inclusive_input_tokens),
            })
    }

    pub fn read_only(read_tokens: i64) -> Option<Self> {
        (0..=1_000_000_000).contains(&read_tokens).then_some(Self {
            read_tokens,
            inclusive_input_tokens: None,
        })
    }
}

impl TokenUsage {
    pub fn total_input_tokens(&self) -> i64 {
        self.input_tokens
            .saturating_add(self.cached_input_tokens)
            .saturating_add(self.cache_write_tokens)
    }

    pub fn total_tokens(&self) -> i64 {
        self.total_input_tokens().saturating_add(self.output_tokens)
    }

    pub fn cache_rate(&self) -> Option<f64> {
        let total_input_tokens = self.total_input_tokens();
        (total_input_tokens > 0)
            .then(|| self.cached_input_tokens as f64 / total_input_tokens as f64)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ModelPriceView {
    pub model: String,
    pub currency: String,
    pub input_per_million: String,
    pub output_per_million: String,
    pub source: String,
    pub updated_at: i64,
    pub tiers: Vec<ModelPriceTierView>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ModelPriceTierView {
    pub service_tier: String,
    pub input_per_million: String,
    pub cached_input_per_million: String,
    pub cache_write_per_million: String,
    pub output_per_million: String,
    pub source: String,
    pub updated_at: i64,
    pub cache_price_estimated: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct GenerationPrice {
    pub id: Uuid,
    pub model: String,
    pub currency: String,
    pub billing_unit: String,
    pub price_per_unit: String,
    #[serde(skip)]
    pub micros_per_unit: i64,
}

impl GenerationPrice {
    pub fn reservation_price(&self) -> Option<ModelPrice> {
        Some(ModelPrice {
            id: self.id,
            input_micros_per_million: 0,
            output_micros_per_million: if matches!(
                self.billing_unit.as_str(),
                "megapixel" | "million_tokens"
            ) {
                self.micros_per_unit
            } else {
                self.micros_per_unit.checked_mul(1_000_000)?
            },
            tiers: Vec::new(),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct GenerationAssetView {
    pub asset_id: Uuid,
    pub index: i64,
    pub mime_type: String,
    pub size_bytes: i64,
    pub filename: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ArchivedGenerationAsset {
    pub asset_id: Uuid,
    pub index: i64,
    pub object_locator: String,
    pub mime_type: String,
    pub size_bytes: i64,
    pub filename: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ProviderGenerationAsset {
    pub asset_id: Uuid,
    pub index: i64,
    pub url: String,
    pub expires_at: Option<i64>,
    pub mime_type: String,
    pub filename: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationStagedAssets {
    pub attempt_nonce: Uuid,
    pub billed_units: i64,
    pub assets: Vec<ArchivedGenerationAsset>,
}

#[derive(Clone, Debug)]
pub enum GenerationAssetProviderOwner {
    Job(Uuid),
    Request(Uuid),
}

#[derive(Clone, Debug)]
pub enum GenerationAssetSource {
    Archive {
        object_locator: String,
    },
    Provider {
        owner: GenerationAssetProviderOwner,
        url: String,
        expires_at: Option<i64>,
    },
}

#[derive(Clone, Debug)]
pub struct GenerationAssetDownload {
    pub view: GenerationAssetView,
    pub source: GenerationAssetSource,
}

/// Terminal supplier evidence, independent of the customer's settlement.
/// Missing fields mean unknown, never zero. No signed asset URLs are stored here.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationProviderReceipt {
    pub task_id: String,
    pub status: String,
    pub total_tokens: Option<i64>,
    pub quota: Option<i64>,
    pub supplier_usd_micros: Option<i64>,
    pub provider_model_name: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GenerationJobView {
    pub job_id: Uuid,
    pub created_at: i64,
    pub updated_at: i64,
    pub completed_at: Option<i64>,
    pub model: String,
    pub driver: String,
    pub billing_unit: String,
    pub status: String,
    pub can_cancel: bool,
    pub upstream_job_id: Option<String>,
    pub estimated_units: i64,
    pub billed_units: Option<i64>,
    pub cost: String,
    pub error_code: Option<String>,
    pub result: Option<serde_json::Value>,
    pub assets: Vec<GenerationAssetView>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OperatorGenerationJobView {
    #[serde(flatten)]
    pub job: GenerationJobView,
    pub tenant_external_id: String,
    pub key_id: Uuid,
    pub key_alias: String,
    pub currency: String,
}

#[derive(Clone, Debug)]
pub struct GenerationJobWork {
    pub routing_snapshot: Option<serde_json::Value>,
    pub job_id: Uuid,
    pub created_at: i64,
    /// Only evidence-confirmed quarantines receive a fresh, bounded poll window.
    pub reconciliation_deadline_at: Option<i64>,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    /// Immutable route selected at admission. Historical jobs created before
    /// the snapshot migration may not have an unambiguous route id.
    pub model_route_id: Option<Uuid>,
    pub upstream_account_id: Uuid,
    pub reservation: UsageReservation,
    pub public_model: String,
    pub upstream_model: String,
    pub driver: String,
    pub status: String,
    pub request_object: String,
    pub upstream_job_id: Option<String>,
    pub submission_nonce: Option<Uuid>,
    pub staged_assets: Option<GenerationStagedAssets>,
    pub billing_unit: String,
    pub estimated_units: i64,
    pub attempt_count: i64,
    pub failure_count: i64,
}

#[derive(Clone, Debug)]
pub struct UsageReservation {
    pub id: Uuid,
    pub account_id: Uuid,
    pub key_id: Uuid,
    pub enforcement_mode: EnforcementMode,
    pub reserved_micros: i64,
    pub input_micros_per_million: i64,
    pub output_micros_per_million: i64,
    pub price_tiers: Vec<ModelPriceTier>,
    pub rate_window_start: i64,
    pub reserved_tokens: i64,
}

/// Reservation for a synchronous request priced in provider-defined units.
/// The embedded usage reservation owns balance, budget, RPM, and concurrency
/// admission; metered quantities remain outside token fields and TPM windows.
#[derive(Clone, Debug)]
pub struct MeteredUsageReservation {
    pub reservation: UsageReservation,
    pub unit_ceiling: i64,
    pub billing_unit: String,
    pub micros_per_unit: i64,
}

pub fn micros_to_decimal_string(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let absolute = micros.unsigned_abs();
    let whole = absolute / MONEY_SCALE as u64;
    let fraction = absolute % MONEY_SCALE as u64;
    if fraction == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction:06}")
            .trim_end_matches('0')
            .to_owned()
    }
}

pub fn priced_tokens(tokens: i64, micros_per_million: i64) -> i64 {
    if tokens <= 0 || micros_per_million <= 0 {
        return 0;
    }
    let numerator = i128::from(tokens) * i128::from(micros_per_million);
    i64::try_from((numerator + 999_999) / 1_000_000).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_price_saturates_instead_of_wrapping() {
        assert_eq!(priced_tokens(i64::MAX, i64::MAX), i64::MAX);
        assert_eq!(priced_tokens(-1, i64::MAX), 0);
    }

    fn diagnostic_request(
        cause: &str,
        operational_terminal: Option<RequestOperationalTerminalView>,
    ) -> RequestView {
        let cancelled = cause == "client_disconnected";
        RequestView {
            operational_terminal,
            egress: None,
            usage_basis: None,
            compaction: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: Uuid::nil(),
            created_at: 1,
            completed_at: None,
            source_completed_at: None,
            lifecycle_state: if cancelled {
                RequestLifecycleState::Cancelled
            } else {
                RequestLifecycleState::Failed
            },
            protocol: "openai".into(),
            model: "diagnostic-regression".into(),
            upstream_model: None,
            upstream_account_id: None,
            route_id: None,
            status_code: Some(if cancelled { 499 } else { 502 }),
            duration_ms: Some(1),
            input_tokens: 0,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 0,
            cost: "0".into(),
            currency: None,
            usage: RequestUsageView {
                tokens: None,
                generation: None,
            },
            billing: RequestBillingView {
                billable: true,
                cost: None,
                currency: None,
            },
            error_code: Some(
                if cancelled {
                    "client_cancelled"
                } else {
                    "upstream_http_error"
                }
                .into(),
            ),
            terminal_cause_code: Some(cause.into()),
            in_flight_stage: None,
            supplier_error: None,
            archive_state: RequestArchiveState::Gap,
            credential_identity: None,
            session_context: None,
        }
    }

    #[test]
    fn request_serialization_preserves_unknown_operational_stage_for_recorded_causes() {
        for (cause, source) in [
            ("client_disconnected", "downstream_connection"),
            ("upstream_http_status", "upstream_http_response"),
        ] {
            let request = diagnostic_request(
                cause,
                Some(RequestOperationalTerminalView {
                    completed_at: 2,
                    stage: None,
                    financial_state: RequestFinancialState::Unknown,
                }),
            );
            let encoded = serde_json::to_value(request).unwrap();
            assert!(encoded["operational_terminal"].is_object());
            assert!(encoded["operational_terminal"]["stage"].is_null());
            assert_eq!(
                encoded["failure_diagnostic"],
                serde_json::json!({
                    "stage": null, "source": source, "reason": cause,
                })
            );
            assert_eq!(
                encoded["operational_terminal"]["financial_state"],
                "unknown"
            );
            assert!(encoded["completed_at"].is_null());
            assert!(encoded["input_tokens"].is_null());
            assert!(encoded["cost"].is_null());
        }
    }

    #[test]
    fn request_serialization_preserves_explicit_operational_stage_over_cause_defaults() {
        for (cause, source) in [
            ("client_disconnected", "downstream_connection"),
            ("upstream_http_status", "upstream_http_response"),
        ] {
            let request = diagnostic_request(
                cause,
                Some(RequestOperationalTerminalView {
                    completed_at: 2,
                    stage: Some("upstream_response_body".into()),
                    financial_state: RequestFinancialState::Pending,
                }),
            );
            let encoded = serde_json::to_value(request).unwrap();
            assert_eq!(
                encoded["operational_terminal"]["stage"],
                "upstream_response_body"
            );
            assert_eq!(
                encoded["failure_diagnostic"],
                serde_json::json!({
                    "stage": "upstream_response_body", "source": source, "reason": cause,
                })
            );
        }
    }

    #[test]
    fn request_serialization_retains_legacy_cause_stage_without_operational_record() {
        for (cause, source, stage) in [
            (
                "client_disconnected",
                "downstream_connection",
                "response_delivery",
            ),
            (
                "upstream_http_status",
                "upstream_http_response",
                "upstream_response_headers",
            ),
        ] {
            let encoded = serde_json::to_value(diagnostic_request(cause, None)).unwrap();
            assert!(encoded["operational_terminal"].is_null());
            assert_eq!(
                encoded["failure_diagnostic"],
                serde_json::json!({
                    "stage": stage, "source": source, "reason": cause,
                })
            );
        }
    }
}

fn deserialize_nullable_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Accepted native requests grouped by tenant and public model, not route attempts
/// or generation jobs. `requests` is authoritative only with complete coverage.
/// A missing model means zero only when `missing_model_requests == Some(0)`;
/// otherwise both missing models and null counts remain unknown. `as_of` is the
/// source statement snapshot time, not a promise of zero-lag delivery.
#[derive(Clone, Debug, Serialize)]
pub struct ModelRequestCounts {
    /// Native admissions, independent of the selected history presentation store.
    pub authority: String,
    pub tenant_external_id: Option<String>,
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub dimension: String,
    pub coverage: String,
    pub coverage_reason: String,
    pub as_of: Option<i64>,
    pub missing_model_requests: Option<i64>,
    pub observed_model_counts: Vec<ModelRequestCount>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ModelRequestCount {
    pub tenant_id: Uuid,
    pub model: String,
    pub observed_requests: i64,
    pub requests: Option<i64>,
}
