//! Supplier quota quota_window; mutations live in the explicit durable reset workflow.
mod amount_windows;
mod antigravity;
mod kimi;
mod normalize;
pub(crate) mod oauth_recovery;
pub(crate) mod observations;
mod period_usage;
mod proxy;
#[cfg(test)]
mod r2_tests;
pub(crate) mod reset;
pub(crate) mod reset_receipt;
mod retry;

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;

use crate::{
    AppState,
    db::unix_millis,
    provider::{UpstreamAccountView, UpstreamCredential},
};

const USAGE_URL: &str = "https://chatgpt.com/backend-api/wham/usage";
const CREDITS_URL: &str = "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits";
const FRESH_MS: i64 = 30_000;
const STALE_MS: i64 = 300_000;
const MAX_ENTRIES: usize = 128;
const BODY_LIMIT: usize = 1024 * 1024;
const QUOTA_TIMEOUT: Duration = Duration::from_secs(8);
const QUOTA_MAX_READ_BUDGET: Duration = Duration::from_secs(30);
const QUOTA_PERMIT_WAIT: Duration = Duration::from_secs(35);
const QUOTA_SINGLEFLIGHT_WAIT: Duration = Duration::from_secs(70);
// Leaves ten seconds for authorization/account lookup, response serialization,
// and browser scheduling before the operator client's 85-second deadline.
const QUOTA_TOTAL_READ_BUDGET: Duration = Duration::from_secs(75);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum QuotaRequestTrigger {
    Manual,
    Bulk,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QuotaReadTrigger {
    Manual,
    Bulk,
    BackgroundRecovery,
    /// One read after worker renewal; its rejection must not renew again.
    PostRenewalVerification,
    ResetWorkflow,
}

impl QuotaReadTrigger {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Bulk => "bulk",
            Self::BackgroundRecovery => "background_recovery",
            Self::PostRenewalVerification => "post_renewal_verification",
            Self::ResetWorkflow => "reset_workflow",
        }
    }
}

impl From<QuotaRequestTrigger> for QuotaReadTrigger {
    fn from(value: QuotaRequestTrigger) -> Self {
        match value {
            QuotaRequestTrigger::Manual => Self::Manual,
            QuotaRequestTrigger::Bulk => Self::Bulk,
        }
    }
}

pub(crate) fn log_quota_read_completed(
    account: &UpstreamAccountView,
    trigger: QuotaReadTrigger,
    outcome: &'static str,
    error_code: &'static str,
    started: tokio::time::Instant,
) {
    tracing::info!(
        operation = "quota_supplier_read",
        upstream_account_id = %account.id,
        credential_generation = account.credential_generation,
        trigger = trigger.as_str(),
        outcome,
        error_code,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "quota supplier read completed"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QuotaBudget {
    total: Duration,
    read: Duration,
    attempt_limit: usize,
    retry_delay: Duration,
}

fn codex_quota_budget(config: &Value) -> Result<QuotaBudget, &'static str> {
    let quota = config
        .get("quota_read_policy")
        .cloned()
        .unwrap_or_else(|| json!({}));
    #[derive(Deserialize)]
    #[serde(default, deny_unknown_fields)]
    struct Policy {
        max_attempts: usize,
        initial_delay_millis: u64,
        total_timeout_millis: u64,
    }
    impl Default for Policy {
        fn default() -> Self {
            Self {
                max_attempts: 3,
                initial_delay_millis: 200,
                total_timeout_millis: 20_000,
            }
        }
    }
    let quota: Policy = serde_json::from_value(quota).map_err(|_| "invalid_quota_read_policy")?;
    if !(1..=4).contains(&quota.max_attempts)
        || !(50..=2000).contains(&quota.initial_delay_millis)
        || !(1000..=30_000).contains(&quota.total_timeout_millis)
    {
        return Err("invalid_quota_read_policy");
    }
    let value = config.get("transport_policy");
    let policy = crate::provider::CodexTransportPolicy::parse(value)?;
    // Account quota policy is runtime-adjustable and entirely independent of
    // inference connect_attempts. Explicit shorter transport timeouts still win.
    let explicit_total = value.is_some_and(|p| p.get("request_timeout_millis").is_some());
    let quota_total = Duration::from_millis(quota.total_timeout_millis).min(QUOTA_MAX_READ_BUDGET);
    let total = if explicit_total {
        Duration::from_millis(policy.request_timeout_millis).min(quota_total)
    } else {
        quota_total
    };
    let read = policy
        .read_timeout_millis
        .filter(|_| value.is_some_and(|p| p.get("read_timeout_millis").is_some()))
        .map_or_else(
            || QUOTA_TIMEOUT.min(total),
            |millis| Duration::from_millis(millis).min(total),
        );
    Ok(QuotaBudget {
        total,
        read,
        attempt_limit: quota.max_attempts,
        retry_delay: Duration::from_millis(quota.initial_delay_millis),
    })
}

fn codex_quota_transport_policy(
    config: &Value,
    budget: QuotaBudget,
) -> Result<crate::provider::CodexTransportPolicy, &'static str> {
    let value = config.get("transport_policy");
    let mut policy = crate::provider::CodexTransportPolicy::parse(value)?;
    let total_millis = budget.total.as_millis() as u64;
    policy.connect_timeout_millis = Some(
        policy
            .connect_timeout_millis
            .unwrap_or(total_millis)
            .min(total_millis),
    );
    Ok(policy)
}

#[derive(Clone, Copy)]
struct QuotaRequestContext {
    account_id: Uuid,
    credential_generation: i64,
    endpoint_kind: &'static str,
    trigger: QuotaReadTrigger,
}

#[derive(Clone)]
struct CodexQuotaAuth<'a> {
    credential_header: http::HeaderName,
    credential_value: http::HeaderValue,
    account: http::HeaderValue,
    proxy_url: Option<&'a str>,
}

impl QuotaRequestContext {
    fn for_account(
        account: &UpstreamAccountView,
        endpoint_kind: &'static str,
        trigger: QuotaReadTrigger,
    ) -> Self {
        Self {
            account_id: account.id,
            credential_generation: account.credential_generation,
            endpoint_kind,
            trigger,
        }
    }
}

fn quota_transport_error_kind(
    phase: &'static str,
    is_timeout: bool,
    is_connect: bool,
) -> &'static str {
    if is_timeout {
        "timeout"
    } else if is_connect {
        "connect"
    } else if phase == "body" {
        "body"
    } else {
        "transport"
    }
}

fn quota_transport_error_code(is_timeout: bool) -> &'static str {
    if is_timeout {
        "quota_timeout"
    } else {
        "quota_transport_failed"
    }
}

fn quota_reqwest_error_kind(
    is_timeout: bool,
    is_connect: bool,
    is_body: bool,
    is_request: bool,
) -> &'static str {
    if is_timeout {
        "timeout"
    } else if is_connect {
        "connect"
    } else if is_body {
        "body"
    } else if is_request {
        "request"
    } else {
        "other"
    }
}

fn quota_reqwest_error_code(is_timeout: bool) -> &'static str {
    if is_timeout {
        "quota_timeout"
    } else {
        "quota_transport_failed"
    }
}

fn log_quota_request_error(
    context: QuotaRequestContext,
    phase: &'static str,
    error: &reqwest::Error,
    started: tokio::time::Instant,
) {
    // Do not log reqwest's error display/chain: it can include the complete
    // URL, including proxy userinfo or request-derived credentials. These
    // predicates are the deliberately allowlisted diagnostic surface.
    tracing::warn!(
        operation = "quota_supplier_read",
        upstream_account_id = %context.account_id,
        credential_generation = context.credential_generation,
        endpoint_kind = context.endpoint_kind,
        trigger = context.trigger.as_str(),
        phase,
        error_kind = quota_reqwest_error_kind(
            error.is_timeout(),
            error.is_connect(),
            error.is_body(),
            error.is_request(),
        ),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "quota supplier request failed"
    );
}

fn log_codex_quota_request_error(
    context: QuotaRequestContext,
    phase: &'static str,
    is_timeout: bool,
    is_connect: bool,
    started: tokio::time::Instant,
) {
    // Do not log the transport error display/chain: it can include the complete
    // URL, including proxy userinfo or request-derived credentials. These
    // predicates are the deliberately allowlisted diagnostic surface.
    tracing::warn!(
        operation = "quota_supplier_read",
        upstream_account_id = %context.account_id,
        credential_generation = context.credential_generation,
        endpoint_kind = context.endpoint_kind,
        trigger = context.trigger.as_str(),
        phase,
        error_kind = quota_transport_error_kind(phase, is_timeout, is_connect),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "quota supplier request failed"
    );
}
#[derive(Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    account: Uuid,
    tenant: Uuid,
    external_tenant: String,
    generation: i64,
    updated_at: i64,
}

impl CacheKey {
    fn new(account: &UpstreamAccountView, tenant: &str) -> Self {
        Self {
            account: account.id,
            tenant: account.tenant_id,
            external_tenant: tenant.to_owned(),
            generation: account.credential_generation,
            updated_at: account.updated_at,
        }
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct QuotaSnapshot {
    pub(crate) routing_availability: Option<Vec<crate::db::SupplierAvailabilityDecision>>,
    contract_version: &'static str,
    upstream_account_id: Uuid,
    tenant_external_id: String,
    provider: String,
    status: &'static str,
    observed_at: Option<i64>,
    stale_after: Option<i64>,
    stale: bool,
    freshness: &'static str,
    plan_type: Option<String>,
    /// No current native adapter has a verified supplier workspace field.
    workspace: Option<String>,
    capabilities: QuotaCapabilities,
    /// Subscription lifetime is not OAuth token lifetime. Unknown stays null.
    subscription_active_until: Option<i64>,
    reset_credits: Vec<ResetCredit>,
    windows: Vec<QuotaWindow>,
    credits: Credits,
    reset_capability: ResetCapability,
    error_code: Option<&'static str>,
    /// Low-sensitivity per-endpoint attempt history for this read (including errors).
    attempts: Vec<retry::Attempt>,
    cache_hit: bool,
    /// Internal supplier-start identity survives singleflight/cache cloning.
    /// Completion time is never a safe fence for a reset waiter.
    #[serde(skip)]
    verification_observation: Option<VerificationObservation>,
    #[serde(skip)]
    read_started_at: Option<i64>,
}

#[derive(Clone)]
struct VerificationObservation {
    account_id: Uuid,
    generation: i64,
    revision: i64,
    started_at: i64,
    legacy_fence: Option<(i64, i64)>,
}

#[derive(Clone, Serialize)]
struct QuotaWindow {
    id: String,
    label: String,
    used_percent: Option<f64>,
    used: Option<f64>,
    remaining: Option<f64>,
    limit: Option<f64>,
    /// Supplier-declared unit only. Numeric values without one remain unknown.
    unit: Option<String>,
    reset_at: Option<i64>,
    period_seconds: Option<i64>,
    source: &'static str,
    reset_is_estimated: bool,
    allowed: Option<bool>,
    limit_reached: Option<bool>,
}

#[derive(Clone, Serialize)]
pub(crate) struct QuotaCapabilities {
    read: bool,
    plan: bool,
    workspace: bool,
    window_amounts: bool,
    window_amount_unit: bool,
    window_percent: bool,
    reset_credit_expiry: bool,
    subscription_expiry: bool,
    /// These describe the quota GET itself, not the separately confirmed reset.
    supplier_read_only: bool,
    refreshes_credentials: bool,
    consumes_reset_credit: bool,
}

impl QuotaCapabilities {
    pub(crate) fn for_provider(provider: &str) -> Self {
        Self::for_reader(provider, false)
    }

    pub(crate) fn for_reader(provider: &str, period_reader: bool) -> Self {
        Self {
            read: period_reader
                || matches!(
                    provider,
                    "openai-codex" | "kimi-oauth" | "google-antigravity"
                ),
            plan: period_reader || provider == "openai-codex",
            workspace: false,
            window_amounts: provider == "kimi-oauth",
            window_amount_unit: false,
            window_percent: period_reader
                || matches!(
                    provider,
                    "openai-codex" | "kimi-oauth" | "google-antigravity"
                ),
            reset_credit_expiry: provider == "openai-codex",
            subscription_expiry: false,
            supplier_read_only: true,
            refreshes_credentials: false,
            consumes_reset_credit: false,
        }
    }
}

#[derive(Clone, Serialize)]
struct ResetCredit {
    /// Stable supplier evidence; never a credential or a consume target.
    fingerprint: String,
    status: Option<String>,
    granted_at: Option<i64>,
    expires_at: Option<i64>,
    source: &'static str,
}

#[derive(Clone, Default, Serialize)]
struct Credits {
    balance: Option<String>,
    unlimited: Option<bool>,
    has_credits: Option<bool>,
    source: Option<&'static str>,
}

#[derive(Clone, Serialize)]
struct ResetCapability {
    provider_supported: Option<bool>,
    implementation_available: bool,
    /// Preparing performs only read-only checks. Keep it retryable after a
    /// transient refresh failure instead of turning that failure into a
    /// permanent product capability decision.
    prepare_available: bool,
    confirmation_required: bool,
    retryable: bool,
    available_credits: Option<i64>,
    applicable_credits: Option<i64>,
    reason: &'static str,
    credit_error_code: Option<&'static str>,
    /// Server-held driver capability; fresh credit evidence is still required.
    evidence: &'static str,
}

impl QuotaSnapshot {
    fn empty(account: &UpstreamAccountView, tenant: &str, error: Option<&'static str>) -> Self {
        let codex = account.driver == "openai-codex";
        let known_read_adapter = QuotaCapabilities::for_provider(&account.driver).read;
        Self {
            routing_availability: None,
            contract_version: "upstream_quota_v1",
            upstream_account_id: account.id,
            tenant_external_id: tenant.to_owned(),
            provider: account.driver.clone(),
            status: if QuotaCapabilities::for_provider(&account.driver).read {
                "error"
            } else {
                "unsupported"
            },
            observed_at: None,
            stale_after: None,
            stale: false,
            freshness: "unobserved",
            plan_type: None,
            workspace: None,
            capabilities: QuotaCapabilities::for_provider(&account.driver),
            subscription_active_until: None,
            reset_credits: Vec::new(),
            windows: Vec::new(),
            credits: Credits::default(),
            reset_capability: ResetCapability {
                provider_supported: if codex {
                    Some(true)
                } else if account.driver == "kimi-oauth" {
                    Some(false)
                } else {
                    None
                },
                implementation_available: codex,
                prepare_available: codex,
                confirmation_required: codex,
                retryable: codex,
                available_credits: None,
                applicable_credits: None,
                reason: if codex {
                    "quota_refresh_required"
                } else {
                    "quota_reset_not_supported"
                },
                credit_error_code: None,
                evidence: if known_read_adapter {
                    "server_driver_contract"
                } else {
                    "unknown_provider"
                },
            },
            error_code: error,
            attempts: Vec::new(),
            cache_hit: false,
            verification_observation: None,
            read_started_at: None,
        }
    }
}

#[derive(Clone, Copy)]
enum CacheReadPolicy {
    Cached,
    Fresh,
    FreshFor(i64),
}

fn cached_snapshot_usable(
    value: &QuotaSnapshot,
    refresh_after: i64,
    policy: CacheReadPolicy,
    now: i64,
    refreshed: bool,
) -> bool {
    if refreshed {
        return true;
    }
    if now >= refresh_after || matches!(policy, CacheReadPolicy::Fresh) {
        return false;
    }
    let CacheReadPolicy::FreshFor(minimum_remaining) = policy else {
        return true;
    };
    let valid_until = value
        .windows
        .iter()
        .filter_map(|window| window.reset_at)
        .fold(value.stale_after.unwrap_or(0), i64::min);
    value.status == "ready"
        && value.error_code.is_none()
        && !value.stale
        && value.freshness == "fresh"
        && value.observed_at.is_some_and(|observed| observed <= now)
        && valid_until > now.saturating_add(minimum_remaining.max(0))
}

#[derive(Default)]
struct Cached {
    value: Option<QuotaSnapshot>,
    refresh_after: i64,
    refresh_generation: u64,
}

#[derive(Default)]
struct Entry {
    cached: Mutex<Cached>,
    flight: Mutex<()>,
}

pub(crate) struct QuotaCache {
    pub(crate) oauth_rejections: oauth_recovery::Rejections,
    entries: Mutex<HashMap<CacheKey, Arc<Entry>>>,
    permits: Semaphore,
}

impl Default for QuotaCache {
    fn default() -> Self {
        Self {
            oauth_rejections: oauth_recovery::Rejections::default(),
            entries: Mutex::new(HashMap::new()),
            permits: Semaphore::new(4),
        }
    }
}

impl QuotaCache {
    #[cfg(test)]
    pub(crate) async fn pause_reads_for_test(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.permits.acquire_many(4).await.unwrap()
    }

    pub(crate) async fn read(
        &self,
        state: &AppState,
        account: &UpstreamAccountView,
        credential: &UpstreamCredential,
        tenant: &str,
        trigger: QuotaReadTrigger,
    ) -> QuotaSnapshot {
        let snapshot = self
            .read_inner(
                state,
                account,
                credential,
                tenant,
                CacheReadPolicy::Cached,
                trigger,
            )
            .await;
        publish_operator_observation(state, account, &snapshot, trigger).await;
        snapshot
    }

    /// Performs a supplier read even when the account has a recent cached
    /// snapshot. The per-account flight lock and global permits still bound
    /// concurrency. This is reserved for accounts already isolated by a hard
    /// quota-exhaustion decision, where cached evidence cannot reveal an
    /// external reset.
    pub(crate) async fn read_fresh(
        &self,
        state: &AppState,
        account: &UpstreamAccountView,
        credential: &UpstreamCredential,
        tenant: &str,
        trigger: QuotaReadTrigger,
    ) -> QuotaSnapshot {
        let snapshot = self
            .read_inner(
                state,
                account,
                credential,
                tenant,
                CacheReadPolicy::Fresh,
                trigger,
            )
            .await;
        publish_operator_observation(state, account, &snapshot, trigger).await;
        // This effect belongs to the accepted-reset caller, not the supplier
        // read owner (which can be manual/bulk/background). Coalescing stays on.
        if trigger == QuotaReadTrigger::ResetWorkflow
            && snapshot.conclusively_allows_codex()
            && let Some(observation) = &snapshot.verification_observation
            && observation.account_id == account.id
            && observation.generation == account.credential_generation
            && observation.revision == account.updated_at
            && let Err(error) = state
                .db
                .schedule_supplier_quota_verification(
                    observation.account_id,
                    observation.generation,
                    observation.revision,
                    observation.started_at,
                )
                .await
        {
            tracing::warn!(
                upstream_account_id = %account.id,
                error_category = error.diagnostic_category(),
                "fresh reset readback could not schedule exact-model verification"
            );
        }
        snapshot
    }

    /// Keeps the background publication fresh through its next scheduling opportunity.
    pub(crate) async fn read_for_publication(
        &self,
        state: &AppState,
        account: &UpstreamAccountView,
        credential: &UpstreamCredential,
        tenant: &str,
        minimum_remaining_millis: i64,
    ) -> QuotaSnapshot {
        self.read_inner(
            state,
            account,
            credential,
            tenant,
            CacheReadPolicy::FreshFor(minimum_remaining_millis),
            QuotaReadTrigger::BackgroundRecovery,
        )
        .await
    }

    async fn read_inner(
        &self,
        state: &AppState,
        account: &UpstreamAccountView,
        credential: &UpstreamCredential,
        tenant: &str,
        policy: CacheReadPolicy,
        trigger: QuotaReadTrigger,
    ) -> QuotaSnapshot {
        let period_reader = state.providers.has_connect_reader(&account.driver);
        let empty = |error| {
            let mut snapshot = QuotaSnapshot::empty(account, tenant, error);
            if period_reader {
                snapshot.capabilities = QuotaCapabilities::for_reader(&account.driver, true);
                snapshot.status = "error";
                snapshot.reset_capability.evidence = "server_driver_contract";
            }
            snapshot
        };
        if !QuotaCapabilities::for_reader(&account.driver, period_reader).read {
            return empty(None);
        }
        // Tenant is the authorized endpoint's canonical external ID. Include it
        // even though account IDs are global: rename must not reuse old labels.
        let key = CacheKey::new(account, tenant);
        let entry = {
            let mut entries = self.entries.lock().await;
            if !entries.contains_key(&key) && entries.len() >= MAX_ENTRIES {
                let evict = entries
                    .iter()
                    .find(|(_, entry)| Arc::strong_count(entry) == 1)
                    .map(|(key, _)| key.clone());
                if let Some(evict) = evict {
                    entries.remove(&evict);
                } else {
                    return empty(Some("quota_busy"));
                }
            }
            entries.entry(key).or_default().clone()
        };
        let now = unix_millis();
        let (previous, observed_refresh_generation) = {
            let cached = entry.cached.lock().await;
            if let Some(value) = &cached.value
                && cached_snapshot_usable(value, cached.refresh_after, policy, now, false)
            {
                return retry::cached(value.clone(), trigger);
            }
            (cached.value.clone(), cached.refresh_generation)
        };
        let fallback = |error| stale_or_error(previous.clone(), empty(Some(error)), unix_millis());
        let total_deadline = tokio::time::Instant::now() + QUOTA_TOTAL_READ_BUDGET;
        let flight_deadline =
            total_deadline.min(tokio::time::Instant::now() + QUOTA_SINGLEFLIGHT_WAIT);
        #[cfg(test)]
        r2_tests::waiting_for_flight(trigger);
        let Ok(_flight) = tokio::time::timeout_at(flight_deadline, entry.flight.lock()).await
        else {
            tracing::warn!(
                operation = "quota_supplier_read",
                upstream_account_id = %account.id,
                credential_generation = account.credential_generation,
                trigger = trigger.as_str(),
                phase = "singleflight",
                error_kind = "timeout",
                "quota supplier read timed out while waiting for the account owner"
            );
            return fallback("quota_refresh_in_progress");
        };
        // Concurrent callers share the supplier result produced by the flight owner.
        {
            let cached = entry.cached.lock().await;
            if let Some(value) = &cached.value
                && cached_snapshot_usable(
                    value,
                    cached.refresh_after,
                    policy,
                    unix_millis(),
                    cached.refresh_generation != observed_refresh_generation,
                )
            {
                return retry::cached(value.clone(), trigger);
            }
        }
        let permit_deadline = total_deadline.min(tokio::time::Instant::now() + QUOTA_PERMIT_WAIT);
        let Ok(permit) = tokio::time::timeout_at(permit_deadline, self.permits.acquire()).await
        else {
            tracing::warn!(
                operation = "quota_supplier_read",
                upstream_account_id = %account.id,
                credential_generation = account.credential_generation,
                trigger = trigger.as_str(),
                phase = "permit",
                error_kind = "timeout",
                "quota supplier read timed out while waiting for global admission"
            );
            return fallback("quota_busy");
        };
        let Ok(_permit) = permit else {
            return fallback("quota_busy");
        };
        // Includes DNS/proxy setup, supplier reads and bounded body decoding.
        let read_started_at = unix_millis();
        let refresh_started = tokio::time::Instant::now();
        let budget = match codex_quota_budget(&account.config) {
            Ok(budget) => budget,
            Err(error) => return fallback(error),
        };
        let supplier_deadline = total_deadline.min(tokio::time::Instant::now() + budget.total);
        let session = retry::ReadSession::new(Some(state), supplier_deadline, budget);
        let result = match tokio::time::timeout_at(supplier_deadline, async {
            match account.driver.as_str() {
                "google-antigravity" => {
                    antigravity::read(state, account, credential, empty(None), trigger, &session)
                        .await
                }
                "kimi-oauth" => {
                    kimi::read(state, account, credential, empty(None), trigger, &session).await
                }
                _ if period_reader => {
                    period_usage::read(state, account, credential, empty(None), trigger).await
                }
                _ => read_codex(state, account, credential, empty(None), trigger, &session).await,
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!(
                    operation = "quota_supplier_read",
                    upstream_account_id = %account.id,
                    credential_generation = account.credential_generation,
                    endpoint_kind = "read",
                    trigger = trigger.as_str(),
                    phase = "overall",
                    error_kind = "timeout",
                    elapsed_ms = refresh_started.elapsed().as_millis() as u64,
                    "quota supplier request timed out"
                );
                Err("quota_timeout")
            }
        };
        let mut value = match result {
            Ok(mut value) => {
                value.finalize_reset_capability();
                if account.driver == "openai-codex"
                    && let (Some(available), Some(applicable), Some(observed_at)) = (
                        value.reset_capability.available_credits,
                        value.reset_capability.applicable_credits,
                        value.observed_at,
                    )
                    && let Err(error) = state
                        .db
                        .settle_accepted_quota_reset_from_observation(
                            account,
                            available,
                            applicable,
                            observed_at,
                        )
                        .await
                {
                    tracing::warn!(
                        upstream_account_id = %account.id,
                        credential_generation = account.credential_generation,
                        error_category = error.diagnostic_category(),
                        "fresh quota evidence could not reconcile an accepted reset"
                    );
                }
                value
            }
            Err(error) => fallback(error),
        };
        value.read_started_at = Some(read_started_at);
        value.attempts = session.attempts();
        value.cache_hit = false;
        if value.error_code.is_some() && value.reset_capability.implementation_available {
            value.reset_capability.retryable = value.reset_capability.implementation_available;
            value.reset_capability.prepare_available =
                value.reset_capability.implementation_available;
            value.reset_capability.reason = "quota_refresh_failed_retryable";
        }
        let mut cached = entry.cached.lock().await;
        cached.refresh_after = unix_millis()
            + if value.error_code.is_none() && value.reset_capability.credit_error_code.is_none() {
                FRESH_MS
            } else {
                // Coalesce current waiters via refresh_generation, but a later
                // manual click must be able to recover from a transient failure.
                0
            };
        cached.refresh_generation = cached.refresh_generation.saturating_add(1);
        cached.value = Some(value.clone());
        log_quota_read_completed(
            account,
            trigger,
            if value.error_code.is_some() {
                "error"
            } else {
                "success"
            },
            value.error_code.unwrap_or("none"),
            refresh_started,
        );
        value
    }
}

fn stale_or_error(
    previous: Option<QuotaSnapshot>,
    empty: QuotaSnapshot,
    now: i64,
) -> QuotaSnapshot {
    match previous {
        Some(mut value)
            if value
                .observed_at
                .is_some_and(|at| now.saturating_sub(at) <= STALE_MS) =>
        {
            value.stale = true;
            value.freshness = "stale";
            value.error_code = empty.error_code;
            // Admission/policy failures can return before a supplier session
            // exists. These reuse cached evidence, not the previous read's
            // attempts. A real refresh below replaces both diagnostic fields.
            value.cache_hit = true;
            value.attempts.clear();
            value.reset_capability.retryable = value.reset_capability.implementation_available;
            value.reset_capability.prepare_available =
                value.reset_capability.implementation_available;
            if value.reset_capability.implementation_available {
                value.reset_capability.reason = "quota_refresh_failed_retryable";
            }
            value
        }
        _ => empty,
    }
}

async fn publish_operator_observation(
    state: &AppState,
    account: &UpstreamAccountView,
    snapshot: &QuotaSnapshot,
    trigger: QuotaReadTrigger,
) {
    if !matches!(
        trigger,
        QuotaReadTrigger::BackgroundRecovery | QuotaReadTrigger::PostRenewalVerification
    ) && let Some(observation) = observations::project(account, snapshot, unix_millis())
        && let Err(error) = state
            .db
            .publish_manual_quota_observation(&observation)
            .await
    {
        tracing::warn!(upstream_account_id = %account.id,
            error_category = error.diagnostic_category(),
            "fresh quota observation publication failed");
    }
}

async fn read_codex(
    state: &AppState,
    account: &UpstreamAccountView,
    credential: &UpstreamCredential,
    mut snapshot: QuotaSnapshot,
    trigger: QuotaReadTrigger,
    session: &retry::ReadSession<'_>,
) -> Result<QuotaSnapshot, &'static str> {
    let selection = state
        .transport_proxy_groups
        .select_config(
            account.id,
            account.credential_generation,
            credential,
            &account.config,
        )
        .map_err(|_| "quota_transport_failed")?;
    let credential = selection.credential.clone();
    let credential = &credential;
    let routes = proxy::Routes::from_selection(selection).await?;
    let observation_started_at = unix_millis();
    #[cfg(test)]
    r2_tests::observation_started(observation_started_at);
    let recovery_fence = match state
        .db
        .upstream_quota_recovery_fence(
            account.id,
            account.credential_generation,
            account.updated_at,
        )
        .await
    {
        Ok(fence) => fence,
        Err(_) => {
            tracing::warn!(
                upstream_account_id = %account.id,
                credential_generation = account.credential_generation,
                trigger = trigger.as_str(),
                "failed to capture quota recovery fence; quota read remains read-only"
            );
            None
        }
    };
    credential
        .validate(observation_started_at)
        .map_err(|_| "credential_invalid")?;
    let account_header = crate::oauth::managed::codex::account_header_value(credential)
        .map_err(|_| "credential_invalid")?;
    #[cfg(test)]
    let fixture_transport = r2_tests::fixture_url(USAGE_URL).is_some();
    #[cfg(not(test))]
    let fixture_transport = false;
    if !fixture_transport {
        crate::network::validate_codex_transport(
            USAGE_URL,
            &json!({"network_scope":"public"}),
            credential.proxy(),
            false,
        )
        .await
        .map_err(|_| {
            tracing::warn!(
                operation = "quota_supplier_read",
                upstream_account_id = %account.id,
                credential_generation = account.credential_generation,
                endpoint_kind = "quota_client",
                trigger = trigger.as_str(),
                phase = "client",
                error_kind = "destination_invalid",
                "quota supplier client setup failed"
            );
            "quota_destination_invalid"
        })?;
    }
    let budget = codex_quota_budget(&account.config)?;
    let policy = codex_quota_transport_policy(&account.config, budget)?;
    state
        .codex_clients
        .control_snapshot(
            account.id,
            account.credential_generation,
            policy,
            credential.proxy().map(|(url, _)| url),
        )
        .map_err(|_| {
            tracing::warn!(
                operation = "quota_supplier_read",
                upstream_account_id = %account.id,
                credential_generation = account.credential_generation,
                endpoint_kind = "quota_client",
                trigger = trigger.as_str(),
                phase = "client",
                error_kind = "transport_client_unavailable",
                "quota supplier client setup failed"
            );
            "quota_transport_failed"
        })?;
    let (credential_header, credential_value) = credential
        .request_header(observation_started_at)
        .map_err(|_| "credential_invalid")?
        .ok_or("credential_invalid")?;
    let auth = CodexQuotaAuth {
        credential_header,
        credential_value,
        account: account_header,
        proxy_url: credential.proxy().map(|(url, _)| url),
    };
    let usage_url = USAGE_URL;
    let credits_url = CREDITS_URL;
    #[cfg(test)]
    let usage_fixture_url = reset::test_supplier_url(account, usage_url);
    #[cfg(test)]
    let usage_url = usage_fixture_url.as_str();
    #[cfg(test)]
    let credits_fixture_url = reset::test_supplier_url(account, credits_url);
    #[cfg(test)]
    let credits_url = credits_fixture_url.as_str();
    let (usage, reset) = tokio::join!(
        get_codex_json_with_routes(
            &state.codex_clients,
            policy,
            auth.clone(),
            usage_url,
            QuotaRequestContext::for_account(account, "usage", trigger),
            budget,
            session,
            Some(&routes),
        ),
        get_codex_json_with_routes(
            &state.codex_clients,
            policy,
            auth,
            credits_url,
            QuotaRequestContext::for_account(account, "credits", trigger),
            budget,
            session,
            Some(&routes),
        ),
    );
    let observed_at = unix_millis();
    session.validated(
        "usage",
        normalize::usage(&mut snapshot, &usage?, observed_at),
    )?;
    match reset {
        Ok(reset) => {
            if let Err(error) = session.validated(
                "credits",
                normalize::reset_credits(&mut snapshot, &reset, observed_at),
            ) {
                snapshot.reset_capability.credit_error_code = Some(error);
            }
        }
        Err(error) => snapshot.reset_capability.credit_error_code = Some(error),
    }
    snapshot.status = "ready";
    snapshot.freshness = "fresh";
    snapshot.observed_at = Some(observed_at);
    snapshot.stale_after = Some(observed_at + FRESH_MS);
    snapshot.finalize_reset_capability();
    snapshot.verification_observation = Some(VerificationObservation {
        account_id: account.id,
        generation: account.credential_generation,
        revision: account.updated_at,
        started_at: observation_started_at,
        legacy_fence: recovery_fence.map(|fence| (fence.consecutive_failures, fence.updated_at)),
    });
    #[cfg(test)]
    r2_tests::before_publish().await;
    Ok(snapshot)
}

impl QuotaSnapshot {
    fn conclusively_allows_codex(&self) -> bool {
        observations::conclusively_allows_codex(self)
    }

    fn finalize_reset_capability(&mut self) {
        let capability = &mut self.reset_capability;
        if capability.provider_supported != Some(true) || !capability.implementation_available {
            capability.prepare_available = false;
            capability.confirmation_required = false;
            capability.retryable = false;
            return;
        }
        capability.confirmation_required = true;
        if capability.credit_error_code.is_some() {
            capability.prepare_available = true;
            capability.retryable = true;
            capability.reason = "reset_credit_refresh_failed_retryable";
        } else if capability.available_credits.unwrap_or_default() >= 1
            && capability.applicable_credits.unwrap_or_default() >= 1
        {
            capability.prepare_available = true;
            capability.retryable = false;
            capability.reason = "explicit_confirmation_required";
        } else if capability.available_credits.is_some() && capability.applicable_credits.is_some()
        {
            capability.prepare_available = false;
            capability.retryable = false;
            capability.reason = "no_applicable_reset_credits";
        } else {
            capability.prepare_available = true;
            capability.retryable = true;
            capability.reason = "quota_refresh_required";
        }
    }
}

async fn decode_response(
    response: reqwest::Response,
    context: QuotaRequestContext,
    started: tokio::time::Instant,
) -> Result<Value, &'static str> {
    if !response.status().is_success() {
        return Err(match response.status().as_u16() {
            401 | 403 => "quota_not_authorized",
            429 => "quota_rate_limited",
            _ => "quota_upstream_error",
        });
    }
    if response
        .content_length()
        .is_some_and(|len| len > BODY_LIMIT as u64)
    {
        return Err("quota_response_too_large");
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            log_quota_request_error(context, "body", &error, started);
            quota_reqwest_error_code(error.is_timeout())
        })?;
        if bytes.len().saturating_add(chunk.len()) > BODY_LIMIT {
            return Err("quota_response_too_large");
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| "quota_invalid_payload")
}

async fn get_codex_json(
    clients: &crate::codex_clients::CodexClients,
    policy: crate::provider::CodexTransportPolicy,
    auth: CodexQuotaAuth<'_>,
    url: &str,
    context: QuotaRequestContext,
    budget: QuotaBudget,
    session: &retry::ReadSession<'_>,
) -> Result<Value, &'static str> {
    get_codex_json_with_routes(clients, policy, auth, url, context, budget, session, None).await
}

#[allow(clippy::too_many_arguments)]
async fn get_codex_json_with_routes(
    clients: &crate::codex_clients::CodexClients,
    policy: crate::provider::CodexTransportPolicy,
    auth: CodexQuotaAuth<'_>,
    url: &str,
    context: QuotaRequestContext,
    budget: QuotaBudget,
    session: &retry::ReadSession<'_>,
    routes: Option<&proxy::Routes>,
) -> Result<Value, &'static str> {
    #[cfg(test)]
    let fixture_url = r2_tests::fixture_url(url);
    #[cfg(test)]
    let url = fixture_url.as_deref().unwrap_or(url);
    let deadline = (!session.unbounded).then_some(session.deadline);
    let route_index = std::sync::atomic::AtomicUsize::new(0);
    let attempt = std::sync::atomic::AtomicUsize::new(0);
    session
        .run(context, || async {
            let attempt = attempt.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let route = route_index.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(routes) = routes {
                routes.log_attempt(context, route, attempt, budget);
            }
            let started = tokio::time::Instant::now();
            // read is a post-header body-inactivity budget, never a
            // connection/request deadline. The account's connection limit
            // (including a 15s SOCKS handshake) runs inside session.deadline.
            let proxy_url = routes.map_or(auth.proxy_url, |routes| routes.proxy_url(route));
            let http = clients
                .control_snapshot(
                    context.account_id,
                    context.credential_generation,
                    policy,
                    proxy_url,
                )
                .map_err(|_| retry::Failure::terminal("quota_destination_invalid", "client"))?;
            let mut request = http
                .get(url)
                .header(
                    auth.credential_header.clone(),
                    auth.credential_value.clone(),
                )
                .header(http::header::ACCEPT, "application/json")
                .header(http::header::ACCEPT_ENCODING, "identity")
                .header(
                    http::header::USER_AGENT,
                    crate::oauth::managed::codex::USER_AGENT,
                )
                .header("chatgpt-account-id", auth.account.clone())
                .header(
                    "originator",
                    if context.endpoint_kind == "credits" {
                        "Codex Desktop"
                    } else {
                        crate::oauth::managed::codex::ORIGINATOR
                    },
                );
            if let Some(deadline) = deadline {
                request = request
                    .timeout(deadline.saturating_duration_since(tokio::time::Instant::now()));
            }
            if context.endpoint_kind == "credits" {
                request = request.header("openai-beta", "codex-1");
            }
            let response = request.send().await.map_err(|error| {
                if let Some(routes) = routes {
                    routes.advance_on_failure(&route_index, &error);
                }
                if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                    retry::Failure::terminal("quota_timeout", "deadline")
                } else {
                    retry::Failure::transport(error)
                }
            })?;
            session
                .observe_bearer_rejection(
                    context,
                    response.status(),
                    auth.credential_header == http::header::AUTHORIZATION
                        && auth
                            .credential_value
                            .as_bytes()
                            .get(..7)
                            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"Bearer ")),
                )
                .await;
            if let Some(failure) =
                retry::Failure::status(response.status().as_u16(), response.headers())
            {
                return Err(failure);
            }
            decode_codex_response(response, context, started, deadline, budget.read)
                .await
                .map_err(|code| retry::Failure::terminal(code, "body"))
        })
        .await
}

async fn decode_codex_response(
    response: reqwest::Response,
    context: QuotaRequestContext,
    started: tokio::time::Instant,
    deadline: Option<tokio::time::Instant>,
    read_timeout: Duration,
) -> Result<Value, &'static str> {
    if !response.status().is_success() {
        return Err(match response.status().as_u16() {
            401 | 403 => "quota_not_authorized",
            429 => "quota_rate_limited",
            _ => "quota_upstream_error",
        });
    }
    if response
        .content_length()
        .is_some_and(|len| len > BODY_LIMIT as u64)
    {
        return Err("quota_response_too_large");
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    loop {
        let inactivity_deadline = tokio::time::Instant::now() + read_timeout;
        let read_deadline = deadline.map_or(inactivity_deadline, |deadline| {
            deadline.min(inactivity_deadline)
        });
        let chunk = tokio::time::timeout_at(read_deadline, stream.next())
            .await
            .map_err(|_| {
                log_codex_quota_request_error(context, "body", true, false, started);
                "quota_timeout"
            })?;
        let Some(chunk) = chunk else {
            break;
        };
        let chunk = chunk.map_err(|error| {
            log_codex_quota_request_error(
                context,
                "body",
                error.is_timeout(),
                error.is_connect(),
                started,
            );
            quota_transport_error_code(error.is_timeout())
        })?;
        if bytes.len().saturating_add(chunk.len()) > BODY_LIMIT {
            return Err("quota_response_too_large");
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| "quota_invalid_payload")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    #[test]
    fn reset_readback_requires_fresh_relevant_allowed_usage_not_credits_or_other_windows() {
        let account: UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1), "tenant_id":Uuid::from_u128(2), "name":"readback",
            "driver":"openai-codex", "auth_kind":"oauth", "connection_method":"native_oauth",
            "credential_generation":1, "status":"active", "config":{}, "can_refresh":true,
            "can_rotate":false, "can_reauthorize":true, "route_count":0, "created_at":0, "updated_at":10
        })).unwrap();
        for (usage, allowed) in [
            (json!({"credits":{"has_credits":true}}), false),
            (
                json!({"code_review_rate_limit":{"allowed":true,"primary_window":{}}}),
                false,
            ),
            (
                json!({"rate_limit":{"allowed":false,"limit_reached":true,"primary_window":{}}}),
                false,
            ),
            (
                json!({"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"limit_window_seconds":604800}}}),
                true,
            ),
        ] {
            let mut snapshot = QuotaSnapshot::empty(&account, "test", None);
            normalize::usage(&mut snapshot, &usage, 20).unwrap();
            snapshot.status = "ready";
            snapshot.freshness = "fresh";
            assert_eq!(snapshot.conclusively_allows_codex(), allowed);
            snapshot.stale = true;
            assert!(!snapshot.conclusively_allows_codex());
        }
    }

    #[test]
    fn cache_identity_separates_tenant_rename_and_credential_generation() {
        let mut account: UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1), "tenant_id":Uuid::from_u128(2), "name":"fixture",
            "driver":"kimi-oauth", "auth_kind":"oauth", "connection_method":"native_oauth",
            "credential_generation":1, "status":"active", "config":{}, "can_refresh":true,
            "can_rotate":false, "can_reauthorize":true, "route_count":0, "created_at":0, "updated_at":10
        })).unwrap();
        let key = CacheKey::new(&account, "before-rename");
        let renamed = CacheKey::new(&account, "after-rename");
        account.credential_generation += 1;
        let rotated = CacheKey::new(&account, "before-rename");
        account.tenant_id = Uuid::from_u128(3);
        let other_tenant = CacheKey::new(&account, "before-rename");
        let entries = HashMap::from([
            (key.clone(), 1),
            (renamed.clone(), 2),
            (rotated.clone(), 3),
            (other_tenant.clone(), 4),
        ]);
        assert_eq!(entries.len(), 4);
        assert_eq!(entries.get(&key), Some(&1));
        assert_eq!(entries.get(&renamed), Some(&2));
        assert_eq!(entries.get(&rotated), Some(&3));
        assert_eq!(entries.get(&other_tenant), Some(&4));
        let mut previous = QuotaSnapshot::empty(&account, "after-rename", None);
        previous.observed_at = Some(1000);
        previous.status = "ready";
        let fallback = stale_or_error(
            Some(previous.clone()),
            QuotaSnapshot::empty(&account, "after-rename", Some("quota_timeout")),
            1001,
        );
        assert_eq!(fallback.tenant_external_id, "after-rename");
        assert_eq!(fallback.freshness, "stale");
        assert_eq!(fallback.error_code, Some("quota_timeout"));
        assert!(fallback.cache_hit);
        assert!(fallback.attempts.is_empty());
        assert_eq!(
            fallback.reset_capability.reason,
            "quota_reset_not_supported"
        );
        let expired = stale_or_error(
            Some(previous),
            QuotaSnapshot::empty(&account, "after-rename", Some("quota_timeout")),
            STALE_MS + 1001,
        );
        assert!(expired.observed_at.is_none());
        assert_eq!(expired.status, "error");
        assert!(!expired.cache_hit);
    }

    #[test]
    fn first_read_failure_retains_server_reset_capability_without_consuming() {
        let account: UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1), "tenant_id":Uuid::from_u128(2), "name":"fixture",
            "driver":"openai-codex", "auth_kind":"oauth", "connection_method":"native_oauth",
            "credential_generation":1, "status":"active", "config":{}, "can_refresh":true,
            "can_rotate":false, "can_reauthorize":true, "route_count":0, "created_at":0, "updated_at":10
        })).unwrap();
        let first_read_failure =
            QuotaSnapshot::empty(&account, "tenant", Some("quota_transport_failed"));
        assert_eq!(first_read_failure.freshness, "unobserved");
        assert_eq!(
            first_read_failure.reset_capability.provider_supported,
            Some(true)
        );
        assert!(first_read_failure.reset_capability.implementation_available);
        assert!(first_read_failure.reset_capability.prepare_available);
        assert!(first_read_failure.reset_capability.confirmation_required);
        assert_eq!(
            first_read_failure.reset_capability.evidence,
            "server_driver_contract"
        );
        assert!(first_read_failure.capabilities.supplier_read_only);
        assert!(!first_read_failure.capabilities.refreshes_credentials);
        assert!(!first_read_failure.capabilities.consumes_reset_credit);
        assert!(first_read_failure.workspace.is_none());
    }

    #[test]
    fn quota_transport_classification_keeps_timeouts_distinct_from_transport() {
        assert_eq!(quota_reqwest_error_kind(true, true, true, true), "timeout");
        assert_eq!(quota_reqwest_error_kind(false, true, true, true), "connect");
        assert_eq!(quota_reqwest_error_kind(false, false, true, true), "body");
        assert_eq!(
            quota_reqwest_error_kind(false, false, false, true),
            "request"
        );
        assert_eq!(
            quota_reqwest_error_kind(false, false, false, false),
            "other"
        );
        assert_eq!(quota_reqwest_error_code(true), "quota_timeout");
        assert_eq!(quota_reqwest_error_code(false), "quota_transport_failed");
        assert_eq!(quota_transport_error_kind("send", true, true), "timeout");
        assert_eq!(quota_transport_error_kind("send", false, true), "connect");
        assert_eq!(quota_transport_error_kind("body", false, false), "body");
        assert_eq!(
            quota_transport_error_kind("send", false, false),
            "transport"
        );
        assert_eq!(quota_transport_error_code(true), "quota_timeout");
        assert_eq!(quota_transport_error_code(false), "quota_transport_failed");
    }

    #[test]
    fn quota_budget_is_independent_from_inference_connection_retries() {
        assert_eq!(
            codex_quota_budget(&json!({})).unwrap(),
            QuotaBudget {
                total: Duration::from_secs(20),
                read: QUOTA_TIMEOUT,
                attempt_limit: 3,
                retry_delay: Duration::from_millis(200),
            }
        );
        assert_eq!(
            codex_quota_budget(&json!({"transport_policy":{"connect_attempts":4}})).unwrap(),
            QuotaBudget {
                total: Duration::from_secs(20),
                read: QUOTA_TIMEOUT,
                attempt_limit: 3,
                retry_delay: Duration::from_millis(200),
            }
        );
        assert_eq!(
            codex_quota_budget(&json!({"transport_policy":{
                "connect_timeout_millis":1000,
                "read_timeout_millis":2000,
                "request_timeout_millis":20000
            }}))
            .unwrap(),
            QuotaBudget {
                total: Duration::from_secs(20),
                read: Duration::from_secs(2),
                attempt_limit: 3,
                retry_delay: Duration::from_millis(200),
            }
        );
        assert_eq!(
            codex_quota_budget(&json!({"transport_policy":{
                "connect_timeout_millis":1000,
                "read_timeout_millis":60000,
                "request_timeout_millis":60000
            }}))
            .unwrap()
            .total,
            Duration::from_secs(20)
        );
    }

    #[test]
    fn server_read_budget_finishes_before_the_operator_deadline() {
        let operator_deadline = Duration::from_secs(85);
        let response_slack = Duration::from_secs(10);
        assert_eq!(QUOTA_TOTAL_READ_BUDGET + response_slack, operator_deadline);
        assert!(
            QUOTA_SINGLEFLIGHT_WAIT + QUOTA_PERMIT_WAIT + QUOTA_MAX_READ_BUDGET > operator_deadline
        );
    }

    #[test]
    fn quota_connections_use_the_read_budget_without_changing_model_defaults() {
        for (config, expected_millis) in [
            (json!({}), 20_000),
            (json!({"transport_policy":{"connect_attempts":4}}), 20_000),
            (
                json!({"transport_policy":{"connect_timeout_millis":15000}}),
                15_000,
            ),
            (
                json!({"transport_policy":{"connect_timeout_millis":1000}}),
                1_000,
            ),
            (
                json!({"transport_policy":{"connect_timeout_millis":30000}}),
                20_000,
            ),
            (
                json!({"quota_read_policy":{"total_timeout_millis":10000}}),
                10_000,
            ),
        ] {
            let budget = codex_quota_budget(&config).unwrap();
            let policy = codex_quota_transport_policy(&config, budget).unwrap();
            assert_eq!(policy.connect_timeout_millis, Some(expected_millis));
            assert_eq!(budget.attempt_limit, 3);
            let model_policy =
                crate::provider::CodexTransportPolicy::parse(config.get("transport_policy"))
                    .unwrap();
            assert_eq!(
                model_policy.connect_timeout_millis,
                config["transport_policy"]["connect_timeout_millis"].as_u64()
            );
        }
    }

    #[test]
    fn quota_read_trigger_log_values_are_stable() {
        assert_eq!(
            QuotaReadTrigger::from(QuotaRequestTrigger::Manual),
            QuotaReadTrigger::Manual
        );
        assert_eq!(
            QuotaReadTrigger::from(QuotaRequestTrigger::Bulk),
            QuotaReadTrigger::Bulk
        );
        assert_eq!(QuotaReadTrigger::Manual.as_str(), "manual");
        assert_eq!(QuotaReadTrigger::Bulk.as_str(), "bulk");
        assert_eq!(
            QuotaReadTrigger::BackgroundRecovery.as_str(),
            "background_recovery"
        );
        assert_eq!(QuotaReadTrigger::ResetWorkflow.as_str(), "reset_workflow");
    }

    #[tokio::test]
    async fn default_quota_connection_budget_allows_a_slow_proxy_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("socks5h://{}", listener.local_addr().unwrap());
        let config = json!({"quota_read_policy": {"max_attempts":1}});
        let budget = codex_quota_budget(&config).unwrap();
        assert_eq!(budget.total, Duration::from_secs(20));
        assert_eq!(budget.read, Duration::from_secs(8));
        let task = tokio::spawn(async move {
            let session = retry::ReadSession::testing(budget);
            get_codex_json(
                &crate::codex_clients::CodexClients::default(),
                codex_quota_transport_policy(&config, budget).unwrap(),
                CodexQuotaAuth {
                    credential_header: http::header::AUTHORIZATION,
                    credential_value: http::HeaderValue::from_static("Bearer fixture-token"),
                    account: http::HeaderValue::from_static("fixture-account"),
                    proxy_url: Some(&proxy_url),
                },
                "http://quota.example.invalid/usage",
                QuotaRequestContext {
                    account_id: Uuid::from_u128(1),
                    credential_generation: 2,
                    endpoint_kind: "usage",
                    trigger: QuotaReadTrigger::Manual,
                },
                budget,
                &session,
            )
            .await
        });
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 2];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting[0], 5);
        let mut methods = vec![0; greeting[1] as usize];
        socket.read_exact(&mut methods).await.unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(14)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        tokio::time::resume();
        socket.write_all(&[5, 0]).await.unwrap();
        let mut connect = [0; 5];
        socket.read_exact(&mut connect).await.unwrap();
        assert_eq!(&connect[..4], &[5, 1, 0, 3]);
        let mut target_and_port = vec![0; connect[4] as usize + 2];
        socket.read_exact(&mut target_and_port).await.unwrap();
        socket
            .write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 80])
            .await
            .unwrap();
        let mut received = Vec::new();
        while !received.ends_with(b"\r\n\r\n") {
            assert!(received.len() < 4096);
            received.push(socket.read_u8().await.unwrap());
        }
        let body = br#"{"plan_type":"pro"}"#;
        socket
            .write_all(
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(body).await.unwrap();
        assert_eq!(task.await.unwrap().unwrap()["plan_type"], "pro");
    }

    #[tokio::test]
    async fn explicit_quota_budget_is_not_cut_off_by_the_legacy_six_seconds() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let context = QuotaRequestContext {
            account_id: Uuid::from_u128(1),
            credential_generation: 2,
            endpoint_kind: "usage",
            trigger: QuotaReadTrigger::Manual,
        };
        let url = format!("http://{}/usage", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            get_codex_json(
                &crate::codex_clients::CodexClients::default(),
                crate::provider::CodexTransportPolicy::default(),
                CodexQuotaAuth {
                    credential_header: http::header::AUTHORIZATION,
                    credential_value: http::HeaderValue::from_static("Bearer fixture-token"),
                    account: http::HeaderValue::from_static("fixture-account"),
                    proxy_url: None,
                },
                &url,
                context,
                QuotaBudget {
                    total: Duration::from_secs(20),
                    read: Duration::from_secs(20),
                    attempt_limit: 1,
                    retry_delay: Duration::ZERO,
                },
                &retry::ReadSession::testing(QuotaBudget {
                    total: Duration::from_secs(20),
                    read: Duration::from_secs(20),
                    attempt_limit: 1,
                    retry_delay: Duration::ZERO,
                }),
            )
            .await
        });
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut headers = [0; 4096];
        let mut received = 0;
        loop {
            assert!(
                received < headers.len(),
                "quota request headers exceed fixture bound"
            );
            let count = socket.read(&mut headers[received..]).await.unwrap();
            assert_ne!(count, 0, "quota request ended before complete headers");
            received += count;
            if headers[..received]
                .windows(4)
                .any(|window| window == b"\r\n\r\n")
            {
                break;
            }
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(!task.is_finished());
        tokio::time::resume();
        let body = br#"{"plan_type":"pro"}"#;
        socket
            .write_all(
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(body).await.unwrap();
        assert_eq!(task.await.unwrap().unwrap()["plan_type"], "pro");
    }

    #[tokio::test]
    async fn quota_transport_only_gets_and_does_not_publish_error_bodies() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/usage"))
            .and(header("authorization", "Bearer fixture-token"))
            .and(header("chatgpt-account-id", "fixture-account"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"plan_type":"pro"})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/credits"))
            .and(header("openai-beta", "codex-1"))
            .respond_with(ResponseTemplate::new(403).set_body_string("secret upstream body"))
            .expect(1)
            .mount(&server)
            .await;
        let credential = UpstreamCredential::OAuth {
            access_token: "fixture-token".into(),
            refresh_token: None,
            expires_at: None,
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: None,
            proxy_network_scope: None,
        };
        let account = http::HeaderValue::from_static("fixture-account");
        let (credential_header, credential_value) =
            credential.request_header(unix_millis()).unwrap().unwrap();
        let budget = QuotaBudget {
            total: Duration::from_secs(8),
            read: Duration::from_secs(8),
            attempt_limit: 1,
            retry_delay: Duration::ZERO,
        };
        let usage_context = QuotaRequestContext {
            account_id: Uuid::from_u128(1),
            credential_generation: 2,
            endpoint_kind: "usage",
            trigger: QuotaReadTrigger::Manual,
        };
        let credits_context = QuotaRequestContext {
            endpoint_kind: "credits",
            ..usage_context
        };
        assert_eq!(
            get_codex_json(
                &crate::codex_clients::CodexClients::default(),
                crate::provider::CodexTransportPolicy::default(),
                CodexQuotaAuth {
                    credential_header: credential_header.clone(),
                    credential_value: credential_value.clone(),
                    account: account.clone(),
                    proxy_url: None,
                },
                &format!("{}/usage", server.uri()),
                usage_context,
                budget,
                &retry::ReadSession::testing(budget),
            )
            .await
            .unwrap()["plan_type"],
            "pro"
        );
        assert_eq!(
            get_codex_json(
                &crate::codex_clients::CodexClients::default(),
                crate::provider::CodexTransportPolicy::default(),
                CodexQuotaAuth {
                    credential_header,
                    credential_value,
                    account,
                    proxy_url: None,
                },
                &format!("{}/credits", server.uri()),
                credits_context,
                budget,
                &retry::ReadSession::testing(budget),
            )
            .await
            .unwrap_err(),
            "quota_not_authorized"
        );
        assert!(
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.method.as_str() == "GET")
        );
    }

    #[tokio::test]
    async fn cache_has_a_four_account_global_bound_and_singleflight_entry() {
        let cache = QuotaCache::default();
        let first = cache.permits.try_acquire_many(4).unwrap();
        assert!(cache.permits.try_acquire().is_err());
        drop(first);
        assert!(cache.permits.try_acquire().is_ok());
        let entry = Entry::default();
        let flight = entry.flight.try_lock().unwrap();
        assert!(entry.flight.try_lock().is_err());
        drop(flight);
        assert!(entry.flight.try_lock().is_ok());
    }

    #[tokio::test]
    async fn quota_waiters_do_not_expire_at_the_old_ten_second_boundary() {
        tokio::time::pause();
        let entry = Arc::new(Entry::default());
        let owner = entry.flight.lock().await;
        let waiting_entry = Arc::clone(&entry);
        let singleflight = tokio::spawn(async move {
            tokio::time::timeout(QUOTA_SINGLEFLIGHT_WAIT, waiting_entry.flight.lock())
                .await
                .is_ok()
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(66)).await;
        assert!(!singleflight.is_finished());
        drop(owner);
        assert!(singleflight.await.unwrap());

        let permits = Arc::new(Semaphore::new(4));
        let owners = permits.clone().acquire_many_owned(4).await.unwrap();
        let waiting_permits = Arc::clone(&permits);
        let admission = tokio::spawn(async move {
            tokio::time::timeout(QUOTA_PERMIT_WAIT, waiting_permits.acquire_owned())
                .await
                .is_ok()
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(!admission.is_finished());
        drop(owners);
        assert!(admission.await.unwrap());
        tokio::time::resume();
    }
}
