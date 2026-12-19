//! Background quota publication and request-time reads of persisted routing evidence.
use crate::{AppState, error::AppError, provider::AuthorizedUpstreamCandidate};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RoutingQuotaObservation {
    pub account_id: Uuid,
    pub generation: i64,
    pub config_revision: i64,
    pub provider: String,
    #[serde(default)]
    pub started_at: i64,
    pub observed_at: i64,
    pub valid_until: i64,
    pub windows: Vec<RoutingQuotaWindow>,
    /// Absent in historical percentage-only snapshots: those are not proof
    /// that the supplier permits ordinary Codex execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinary_code_allowance: Option<OrdinaryCodeAllowance>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct OrdinaryCodeAllowance {
    pub started_at: i64,
    pub window_ids: Vec<String>,
    #[serde(default)]
    pub legacy_fence: Option<(i64, i64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RoutingQuotaWindow {
    pub id: String,
    pub period_seconds: Option<i64>,
    pub reset_at: Option<i64>,
    pub reset_is_estimated: bool,
    pub remaining_fraction: Option<f64>,
    pub exhausted: Option<bool>,
}

pub(crate) fn account_window_exhausted(id: &str, exhausted: Option<bool>) -> bool {
    exhausted == Some(true)
        && (id.starts_with("total:account:") || id.starts_with("calendar_month:account:"))
}

impl RoutingQuotaObservation {
    pub(crate) fn account_exhausted(&self, now: i64) -> bool {
        self.observed_at <= now
            && self.valid_until > now
            && self
                .windows
                .iter()
                .all(|window| window.reset_at.is_none_or(|at| at > now))
            && self
                .windows
                .iter()
                .any(|window| account_window_exhausted(&window.id, window.exhausted))
    }
}

/// Reorder only healthy slots. Keep every candidate as a fallback, including
/// when every account is exhausted. This never changes admission or health.
pub(crate) fn defer_exhausted<T>(rows: &mut [T], classify: impl Fn(&T) -> Option<bool>) {
    let mut deferred = std::collections::VecDeque::new();
    for index in 0..rows.len() {
        match classify(&rows[index]) {
            Some(true) => deferred.push_back(index),
            Some(false) => {
                if let Some(slot) = deferred.pop_front() {
                    rows.swap(slot, index);
                    deferred.push_back(index);
                }
            }
            None => {}
        }
    }
}

#[derive(Serialize)]
pub(crate) struct QuotaWindowMetadata {
    pub upstream_account_id: Uuid,
    pub provider: String,
    pub windows: Vec<QuotaWindowDescriptor>,
}

#[derive(Serialize)]
pub(crate) struct QuotaWindowDescriptor {
    pub id: String,
    pub label: String,
    pub period_seconds: Option<i64>,
}

#[derive(Clone, Debug)]
pub(crate) struct QuotaObservationTarget {
    pub account_id: Uuid,
    pub tenant_id: Uuid,
    pub tenant_external_id: String,
    pub generation: i64,
    pub config_revision: i64,
    pub recovering_quota: bool,
    pub allocation_history: bool,
    pub recovery_mark: i64,
    pub previous_attempt_at: i64,
    pub previous_next_refresh_at: i64,
}

const SCHEDULING_SLACK_MS: i64 = 1_000;

fn publication_horizon(interval_millis: i64, timeout_millis: i64) -> i64 {
    interval_millis
        .max(1_000)
        .saturating_add(timeout_millis.max(0))
        .saturating_add(SCHEDULING_SLACK_MS)
}

fn next_refresh_at(
    target: &QuotaObservationTarget,
    observation: Option<&RoutingQuotaObservation>,
    tick_at: i64,
    now: i64,
    interval_millis: i64,
    timeout_millis: i64,
) -> i64 {
    let base = interval_millis.max(1_000);
    if let Some(observation) = observation {
        let next_tick = tick_at
            .saturating_add(base)
            .saturating_sub(SCHEDULING_SLACK_MS);
        let refresh_before = observation
            .valid_until
            .saturating_sub(publication_horizon(base, timeout_millis));
        return next_tick.min(refresh_before).max(tick_at);
    }
    let previous_delay = target
        .previous_next_refresh_at
        .saturating_sub(target.previous_attempt_at);
    let delay = if previous_delay <= 0 {
        base
    } else {
        previous_delay.saturating_mul(2).max(base)
    }
    .min(base.saturating_mul(6).min(300_000).max(base));
    now.saturating_add(delay)
}

fn observation_timeout_millis(
    configured: u32,
    target: &QuotaObservationTarget,
    account: &crate::provider::UpstreamAccountView,
) -> i64 {
    let configured = i64::from(configured);
    if !target.recovering_quota || account.driver != "openai-codex" {
        return configured;
    }
    let account_budget = super::codex_quota_budget(&account.config)
        .ok()
        .and_then(|budget| i64::try_from(budget.total.as_millis()).ok())
        .unwrap_or(configured);
    configured.max(account_budget)
}

pub(super) fn project(
    account: &crate::provider::UpstreamAccountView,
    snapshot: &super::QuotaSnapshot,
    now: i64,
) -> Option<RoutingQuotaObservation> {
    if snapshot.status != "ready"
        || snapshot.error_code.is_some()
        || snapshot.stale
        || snapshot.freshness != "fresh"
    {
        return None;
    }
    if snapshot.windows.len() > 64
        || snapshot
            .windows
            .iter()
            .any(|window| window.id.is_empty() || window.id.len() > 512)
    {
        return None;
    }
    let observed_at = snapshot.observed_at?;
    let mut valid_until = snapshot.stale_after?;
    if observed_at > now || valid_until <= now {
        return None;
    }
    let windows = snapshot
        .windows
        .iter()
        .map(|window| {
            if let Some(at) = window.reset_at {
                valid_until = valid_until.min(at);
            }
            let remaining_fraction = match (window.remaining, window.limit, window.used_percent) {
                (Some(remaining), Some(limit), _)
                    if remaining.is_finite()
                        && limit.is_finite()
                        && limit > 0.0
                        && (0.0..=limit).contains(&remaining) =>
                {
                    Some(remaining / limit)
                }
                (_, _, Some(used)) if used.is_finite() && (0.0..=100.0).contains(&used) => {
                    Some(1.0 - used / 100.0)
                }
                _ => None,
            };
            let exhausted = if window.limit_reached == Some(true)
                || window.allowed == Some(false)
                || remaining_fraction == Some(0.0)
            {
                Some(true)
            } else if window.limit_reached == Some(false)
                || window.allowed == Some(true)
                || remaining_fraction.is_some_and(|left| left > 0.0)
            {
                Some(false)
            } else {
                None
            };
            RoutingQuotaWindow {
                id: window.id.clone(),
                period_seconds: window.period_seconds,
                reset_at: window.reset_at,
                reset_is_estimated: window.reset_is_estimated,
                remaining_fraction,
                exhausted,
            }
        })
        .collect::<Vec<_>>();
    if valid_until <= now || windows.is_empty() {
        return None;
    }
    let ordinary_code_allowance = ordinary_code_allowance(account, snapshot);
    Some(RoutingQuotaObservation {
        account_id: account.id,
        generation: account.credential_generation,
        config_revision: account.updated_at,
        provider: account.driver.clone(),
        started_at: snapshot.read_started_at.or_else(|| {
            snapshot
                .verification_observation
                .as_ref()
                .map(|source| source.started_at)
        })?,
        observed_at,
        valid_until,
        windows,
        ordinary_code_allowance,
    })
}

fn ordinary_code_allowance(
    account: &crate::provider::UpstreamAccountView,
    snapshot: &super::QuotaSnapshot,
) -> Option<OrdinaryCodeAllowance> {
    if account.driver != "openai-codex" || !conclusively_allows_codex(snapshot) {
        return None;
    }
    let source = snapshot.verification_observation.as_ref()?;
    if source.account_id != account.id
        || source.generation != account.credential_generation
        || source.revision != account.updated_at
        || source.started_at > snapshot.observed_at?
    {
        return None;
    }
    let windows = snapshot
        .windows
        .iter()
        .filter(|window| window.id.starts_with("code:"))
        .collect::<Vec<_>>();
    Some(OrdinaryCodeAllowance {
        started_at: source.started_at,
        window_ids: windows.iter().map(|window| window.id.clone()).collect(),
        legacy_fence: source.legacy_fence,
    })
}

pub(super) fn conclusively_allows_codex(snapshot: &super::QuotaSnapshot) -> bool {
    if snapshot.provider != "openai-codex"
        || snapshot.status != "ready"
        || snapshot.stale
        || snapshot.freshness != "fresh"
        || snapshot.error_code.is_some()
        || snapshot
            .windows
            .iter()
            .any(|window| !window.id.starts_with("code:") && !window.id.starts_with("code_review:"))
    {
        return false;
    }
    let windows = snapshot
        .windows
        .iter()
        .filter(|window| window.id.starts_with("code:"))
        .collect::<Vec<_>>();
    if windows.is_empty()
        || windows.iter().any(|window| {
            window.source != "codex_usage"
                || window.allowed != Some(true)
                || window.limit_reached != Some(false)
                || window.period_seconds.is_none_or(|period| period <= 0)
                || window.used_percent.is_some_and(|used| used >= 100.0)
        })
    {
        return false;
    }
    true
}

pub(crate) async fn run(state: AppState, mut shutdown: tokio::sync::watch::Receiver<bool>) {
    let mut ticks = tokio::time::interval(Duration::from_millis(
        state.config.quota_observation_interval_millis.into(),
    ));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_history_cleanup = 0_i64;
    loop {
        let tick = tokio::select! { biased;
            _ = crate::worker::wait_for_shutdown(&mut shutdown) => return,
            tick = ticks.tick() => tick
        };
        let elapsed = i64::try_from(tick.elapsed().as_millis()).unwrap_or(i64::MAX);
        let tick_at = crate::db::unix_millis().saturating_sub(elapsed);
        let cleanup_due = tick_at.saturating_sub(last_history_cleanup) >= 60_000;
        if cleanup_due {
            last_history_cleanup = tick_at;
        }
        tokio::select! { biased;
            _ = crate::worker::wait_for_shutdown(&mut shutdown) => return,
            result = async {
                let cleanup = async {
                    if cleanup_due
                        && let Err(error) = state.db.prune_allocation_history(tick_at).await
                    {
                        tracing::warn!(%error, operation = "allocation_history_prune",
                            "allocation history cleanup deferred");
                    }
                };
                let (result, ()) = tokio::join!(refresh_batch(&state, tick_at), cleanup);
                result
            } => if let Err(error) = result {
                tracing::warn!(%error, "quota observation batch failed");
            }
        }
    }
}

fn select_allocation_refreshes(targets: &mut [QuotaObservationTarget]) {
    let mut tenants = BTreeSet::new();
    for target in targets {
        target.allocation_history = target.allocation_history && tenants.insert(target.tenant_id);
    }
}

async fn refresh_batch(state: &AppState, tick_at: i64) -> Result<(), AppError> {
    // Core Codex recovery must remain available even when an optional
    // application-plugin snapshot cannot be pinned. In that case only the
    // plugin-owned observation targets are skipped for this batch.
    let (plugins, allocation_plugins, provider_bindings) =
        match state.clone().pin_application_plugins().await {
            Ok(pinned) => {
                let plugins = pinned.plugins.quota_observation_plugin_ids();
                let allocation = plugins
                    .iter()
                    .filter(|id| pinned.plugins.group_routing_uses_allocation_context(id))
                    .cloned()
                    .collect::<Vec<_>>();
                (
                    plugins,
                    allocation,
                    pinned.providers.quota_window_bindings(),
                )
            }
            Err(error) => {
                tracing::warn!(
                    error_category = error.diagnostic_category(),
                    "quota observation plugin snapshot unavailable; continuing core Codex recovery"
                );
                (Vec::new(), Vec::new(), Vec::new())
            }
        };
    let mut targets = state
        .db
        .quota_observation_targets(
            &plugins,
            &allocation_plugins,
            &provider_bindings,
            crate::db::unix_millis(),
            state.config.quota_observation_batch_limit.into(),
        )
        .await?;
    select_allocation_refreshes(&mut targets);
    let history_targets = targets
        .iter()
        .filter(|target| target.allocation_history)
        .map(|target| (target.tenant_id, target.account_id))
        .collect::<Vec<_>>();
    // History I/O proceeds alongside quota publication with its own bounded background budget.
    let history = stream::iter(
        history_targets
            .into_iter()
            .map(|(tenant, account)| refresh_history_target(state.clone(), tenant, account)),
    )
    .buffer_unordered(2)
    .collect::<Vec<()>>();
    let observations = stream::iter(targets)
        .map(|target| async move {
            let Ok((account, credential)) = state
                .db
                .upstream_account_with_credential(
                    target.account_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await
            else {
                return Ok(());
            };
            if account.tenant_id != target.tenant_id
                || account.credential_generation != target.generation
                || account.updated_at != target.config_revision
                || account.status != "active"
            {
                return Ok(());
            }
            let lease = Uuid::now_v7();
            let now = crate::db::unix_millis();
            let timeout_ms = observation_timeout_millis(
                state.config.quota_observation_timeout_millis,
                &target,
                &account,
            );
            if !state
                .db
                .claim_quota_observation(&target, lease, now, now + timeout_ms + 5_000)
                .await?
            {
                return Ok(());
            }
            let observation =
                tokio::time::timeout(Duration::from_millis(timeout_ms as u64), async {
                    let snapshot = if target.recovering_quota {
                        state
                            .upstream_quota
                            .read_fresh(
                                state,
                                &account,
                                &credential,
                                &target.tenant_external_id,
                                super::QuotaReadTrigger::BackgroundRecovery,
                            )
                            .await
                    } else {
                        state
                            .upstream_quota
                            .read_for_publication(
                                state,
                                &account,
                                &credential,
                                &target.tenant_external_id,
                                publication_horizon(i64::from(state.config.quota_observation_interval_millis), timeout_ms),
                            )
                            .await
                    };
                    let quota_window = project(&account, &snapshot, crate::db::unix_millis());
                    if quota_window.is_none() {
                        tracing::warn!(operation = "quota_observation_refresh", upstream_account_id = %account.id,
                            snapshot_status = snapshot.status, freshness = snapshot.freshness,
                            error_code = snapshot.error_code.unwrap_or("quota_window_unavailable"),
                            "quota observation refresh produced unavailable evidence");
                    }
                    quota_window
                })
                .await;
            let observation = match observation {
                Ok(value) => value,
                Err(_) => {
                    tracing::warn!(operation = "quota_observation_refresh", upstream_account_id = %account.id,
                        timeout_ms, error_code = "observation_timeout", "quota observation refresh timed out");
                    None
                }
            };
            let finished_at = crate::db::unix_millis();
            let next_refresh = next_refresh_at(
                &target,
                observation.as_ref(),
                tick_at,
                finished_at,
                i64::from(state.config.quota_observation_interval_millis),
                timeout_ms,
            );
            state
                .db
                .finish_quota_observation(&target, lease, observation.as_ref(), next_refresh)
                .await
        })
        .buffer_unordered(4)
        .collect::<Vec<Result<(), AppError>>>();
    let (_, results) = tokio::join!(history, observations);
    for result in results {
        result?;
    }
    Ok(())
}

async fn refresh_history_target(state: AppState, tenant: Uuid, account: Uuid) {
    let deadline = tokio::time::Instant::now() + crate::db::allocation::REFRESH_BUDGET;
    match tokio::time::timeout_at(
        deadline,
        state
            .db
            .refresh_allocation_history(tenant, account, crate::db::unix_millis(), deadline),
    )
    .await
    {
        Ok(Ok(())) => {}
        _ => tracing::warn!(
            operation = "allocation_history_refresh",
            "allocation history refresh deferred"
        ),
    }
}

pub(crate) async fn routing_observations(
    state: &AppState,
    tenant_id: Uuid,
    candidates: &[AuthorizedUpstreamCandidate],
    now_ms: i64,
) -> Result<BTreeMap<(Uuid, i64), RoutingQuotaObservation>, AppError> {
    state
        .db
        .routing_quota_observations(tenant_id, candidates, now_ms)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ordinary_allowance_requires_explicit_all_windows_and_read_identity() {
        let account: crate::provider::UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1),"tenant_id":Uuid::from_u128(2),"name":"fixture","driver":"openai-codex",
            "auth_kind":"oauth","connection_method":"native_oauth","credential_generation":2,"status":"active",
            "config":{},"can_refresh":true,"can_rotate":false,"can_reauthorize":true,"route_count":0,"created_at":0,"updated_at":10
        })).unwrap();
        let mut snapshot = super::super::QuotaSnapshot::empty(&account, "tenant", None);
        snapshot.status = "ready";
        snapshot.read_started_at = Some(90);
        snapshot.observed_at = Some(100);
        snapshot.stale_after = Some(200);
        snapshot.freshness = "fresh";
        snapshot.verification_observation = Some(super::super::VerificationObservation {
            account_id: account.id,
            generation: 2,
            revision: 10,
            started_at: 90,
            legacy_fence: None,
        });
        super::super::normalize::usage(
            &mut snapshot,
            &json!({"rate_limit": {
                "allowed": true, "limit_reached": false,
                "primary_window":{"used_percent":2,"limit_window_seconds":18000},
                "secondary_window":{"used_percent":2,"limit_window_seconds":604800}
            }}),
            100,
        )
        .unwrap();
        let value = project(&account, &snapshot, 150).unwrap();
        let proof = value.ordinary_code_allowance.as_ref().unwrap();
        assert_eq!(proof.started_at, 90);
        assert_eq!(proof.window_ids.len(), 2);

        snapshot.windows[1].used_percent = Some(100.0);
        assert!(
            project(&account, &snapshot, 150)
                .unwrap()
                .ordinary_code_allowance
                .is_none()
        );
        snapshot.windows[1].used_percent = Some(2.0);
        snapshot.windows[0].allowed = None;
        assert!(
            project(&account, &snapshot, 150)
                .unwrap()
                .ordinary_code_allowance
                .is_none(),
            "percent alone is not provider permission"
        );
        snapshot.windows[0].allowed = Some(true);
        snapshot.windows[1].id = "model-specific:secondary_window".into();
        assert!(
            project(&account, &snapshot, 150)
                .unwrap()
                .ordinary_code_allowance
                .is_none()
        );
        snapshot.windows[1].id = "code:secondary_window".into();
        snapshot
            .verification_observation
            .as_mut()
            .unwrap()
            .generation += 1;
        assert!(
            project(&account, &snapshot, 150)
                .unwrap()
                .ordinary_code_allowance
                .is_none()
        );
        snapshot
            .verification_observation
            .as_mut()
            .unwrap()
            .generation = 2;
        snapshot.verification_observation.as_mut().unwrap().revision += 1;
        assert!(
            project(&account, &snapshot, 150)
                .unwrap()
                .ordinary_code_allowance
                .is_none()
        );

        let mut historical = serde_json::to_value(value).unwrap();
        historical
            .as_object_mut()
            .unwrap()
            .remove("ordinary_code_allowance");
        let restored: RoutingQuotaObservation = serde_json::from_value(historical).unwrap();
        assert!(restored.ordinary_code_allowance.is_none());
    }

    #[test]
    fn quota_window_preserves_unknowns_and_rejects_stale_failed_or_reset_windows() {
        let account: crate::provider::UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1),"tenant_id":Uuid::from_u128(2),"name":"fixture","driver":"kimi-oauth",
            "auth_kind":"oauth","connection_method":"native_oauth","credential_generation":2,"status":"active",
            "config":{},"can_refresh":true,"can_rotate":false,"can_reauthorize":true,"route_count":0,"created_at":0,"updated_at":10
        })).unwrap();
        let mut snapshot = super::super::QuotaSnapshot::empty(&account, "tenant", None);
        snapshot.status = "ready";
        snapshot.read_started_at = Some(90);
        snapshot.observed_at = Some(100);
        snapshot.stale_after = Some(200);
        snapshot.freshness = "fresh";
        snapshot.windows.push(super::super::QuotaWindow {
            id: "weekly".into(),
            label: "Weekly".into(),
            used_percent: Some(25.0),
            used: None,
            remaining: None,
            limit: None,
            unit: None,
            reset_at: Some(180),
            period_seconds: Some(604800),
            source: "fixture",
            reset_is_estimated: false,
            allowed: None,
            limit_reached: None,
        });
        let value = project(&account, &snapshot, 150).unwrap();
        assert_eq!(value.valid_until, 180);
        assert_eq!(value.windows[0].remaining_fraction, Some(0.75));
        assert_eq!(value.windows[0].exhausted, Some(false));
        snapshot.windows[0].used_percent = None;
        let value = project(&account, &snapshot, 150).unwrap();
        assert_eq!(value.windows[0].remaining_fraction, None);
        assert_eq!(value.windows[0].exhausted, None);
        for id in ["total:limit-1", "calendar_month:limit-2"] {
            let mut extra = snapshot.windows[0].clone();
            extra.id = id.into();
            extra.period_seconds = None;
            extra.remaining = Some(0.0);
            extra.limit_reached = Some(true);
            extra.reset_at = None;
            snapshot.windows.push(extra);
        }
        let value = project(&account, &snapshot, 150).unwrap();
        assert_eq!(value.windows.len(), 3);
        assert!(
            value.windows[1..]
                .iter()
                .all(|window| window.exhausted == Some(true)
                    && window.remaining_fraction.is_none()
                    && window.period_seconds.is_none()
                    && window.reset_at.is_none())
        );
        assert!(project(&account, &snapshot, 180).is_none());
        snapshot.error_code = Some("quota_transport_failed");
        assert!(project(&account, &snapshot, 150).is_none());
        snapshot.error_code = None;
        snapshot.stale = true;
        assert!(project(&account, &snapshot, 150).is_none());
    }

    #[test]
    fn history_refresh_selects_one_opted_in_account_per_tenant() {
        let target = QuotaObservationTarget {
            account_id: Uuid::from_u128(1),
            tenant_id: Uuid::from_u128(2),
            tenant_external_id: "tenant".into(),
            generation: 1,
            config_revision: 1,
            recovering_quota: true,
            allocation_history: false,
            recovery_mark: 0,
            previous_attempt_at: 0,
            previous_next_refresh_at: 0,
        };
        let mut targets = vec![
            target.clone(),
            QuotaObservationTarget {
                allocation_history: true,
                ..target.clone()
            },
            QuotaObservationTarget {
                allocation_history: true,
                account_id: Uuid::from_u128(3),
                ..target.clone()
            },
            QuotaObservationTarget {
                allocation_history: true,
                tenant_id: Uuid::from_u128(4),
                ..target
            },
        ];
        select_allocation_refreshes(&mut targets);
        assert_eq!(
            targets
                .iter()
                .map(|target| target.allocation_history)
                .collect::<Vec<_>>(),
            [false, true, false, true]
        );
        assert!(targets.iter().all(|target| target.recovering_quota));
    }

    #[test]
    fn failed_observations_back_off_while_success_returns_to_configured_cadence() {
        let mut target = QuotaObservationTarget {
            account_id: Uuid::from_u128(1),
            tenant_id: Uuid::from_u128(2),
            tenant_external_id: "tenant".into(),
            generation: 1,
            config_revision: 10,
            recovering_quota: true,
            allocation_history: false,
            recovery_mark: 1,
            previous_attempt_at: 0,
            previous_next_refresh_at: 0,
        };
        assert_eq!(
            next_refresh_at(&target, None, 0, 100, 10_000, 10_000),
            10_100
        );
        target.previous_attempt_at = 100;
        target.previous_next_refresh_at = 10_100;
        assert_eq!(
            next_refresh_at(&target, None, 0, 200, 10_000, 10_000),
            20_200
        );
        target.previous_next_refresh_at = 300_100;
        assert_eq!(
            next_refresh_at(&target, None, 0, 300, 10_000, 10_000),
            60_300
        );
        let observation = RoutingQuotaObservation {
            account_id: target.account_id,
            generation: 1,
            config_revision: 10,
            provider: "openai-codex".into(),
            started_at: 390,
            observed_at: 400,
            valid_until: 30_400,
            windows: Vec::new(),
            ordinary_code_allowance: None,
        };
        assert_eq!(
            next_refresh_at(&target, Some(&observation), 0, 400, 10_000, 10_000),
            9_000
        );
        assert_eq!(
            next_refresh_at(&target, Some(&observation), 10_000, 10_500, 10_000, 10_000),
            10_000
        );
    }

    #[test]
    fn thirty_second_observations_stay_fresh_across_ten_second_ticks_and_slow_reads() {
        use super::super::{CacheReadPolicy, cached_snapshot_usable};
        let account: crate::provider::UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1),"tenant_id":Uuid::from_u128(2),"name":"fixture","driver":"openai-codex",
            "auth_kind":"oauth","connection_method":"native_oauth","credential_generation":1,"status":"active",
            "config":{},"can_refresh":true,"can_rotate":false,"can_reauthorize":true,"route_count":0,"created_at":0,"updated_at":10
        })).unwrap();
        let target = QuotaObservationTarget {
            account_id: account.id,
            tenant_id: account.tenant_id,
            tenant_external_id: "tenant".into(),
            generation: 1,
            config_revision: 10,
            recovering_quota: false,
            allocation_history: false,
            recovery_mark: 0,
            previous_attempt_at: 0,
            previous_next_refresh_at: 0,
        };
        let mut snapshot = super::super::QuotaSnapshot::empty(&account, "tenant", None);
        snapshot.windows.push(super::super::QuotaWindow {
            id: "weekly".into(),
            label: "Weekly".into(),
            used_percent: Some(25.0),
            used: None,
            remaining: None,
            limit: None,
            unit: None,
            reset_at: Some(1_000_000),
            period_seconds: Some(604800),
            source: "fixture",
            reset_is_estimated: false,
            allowed: None,
            limit_reached: None,
        });
        let mut next_due = 0;
        let mut valid_until = 0;
        let mut supplier_ticks = Vec::new();
        for tick_at in (0..=120_000).step_by(10_000) {
            assert!(
                tick_at == 0 || valid_until > tick_at,
                "quota_window expired before a scheduling tick"
            );
            if tick_at < next_due {
                continue;
            }
            let cached = cached_snapshot_usable(
                &snapshot,
                valid_until,
                CacheReadPolicy::FreshFor(publication_horizon(10_000, 10_000)),
                tick_at,
                false,
            );
            let finished_at = if cached { tick_at + 4 } else { tick_at + 8_000 };
            if !cached {
                assert!(
                    tick_at == 0 || valid_until > finished_at,
                    "quota_window expired while its successor was read"
                );
                supplier_ticks.push(tick_at);
                snapshot.status = "ready";
                snapshot.freshness = "fresh";
                snapshot.read_started_at = Some(tick_at);
                snapshot.observed_at = Some(finished_at);
                snapshot.stale_after = Some(finished_at + 30_000);
            }
            let observation = project(&account, &snapshot, finished_at).unwrap();
            valid_until = observation.valid_until;
            next_due = next_refresh_at(
                &target,
                Some(&observation),
                tick_at,
                finished_at,
                10_000,
                10_000,
            );
            assert!(next_due <= tick_at + 10_000);
        }
        assert_eq!(
            supplier_ticks,
            vec![0, 20_000, 40_000, 60_000, 80_000, 100_000, 120_000]
        );
        assert!(cached_snapshot_usable(
            &snapshot,
            valid_until,
            CacheReadPolicy::Cached,
            valid_until - 1,
            false
        ));
        assert!(!cached_snapshot_usable(
            &snapshot,
            valid_until,
            CacheReadPolicy::FreshFor(21_000),
            valid_until - 1,
            false
        ));
        assert!(cached_snapshot_usable(
            &snapshot,
            valid_until,
            CacheReadPolicy::FreshFor(21_000),
            valid_until - 1,
            true
        ));
        snapshot.windows[0].reset_at = Some(129_000);
        assert!(!cached_snapshot_usable(
            &snapshot,
            valid_until,
            CacheReadPolicy::FreshFor(21_000),
            128_000,
            false
        ));
    }

    #[test]
    fn recovery_timeout_honors_bounded_account_quota_budget() {
        let target = QuotaObservationTarget {
            account_id: Uuid::from_u128(1),
            tenant_id: Uuid::from_u128(2),
            tenant_external_id: "tenant".into(),
            generation: 1,
            config_revision: 10,
            recovering_quota: true,
            allocation_history: false,
            recovery_mark: 1,
            previous_attempt_at: 0,
            previous_next_refresh_at: 0,
        };
        let account: crate::provider::UpstreamAccountView = serde_json::from_value(json!({
            "id":Uuid::from_u128(1),"tenant_id":Uuid::from_u128(2),"name":"fixture","driver":"openai-codex",
            "auth_kind":"oauth","connection_method":"native_oauth","credential_generation":1,"status":"active",
            "config":{"transport_policy":{"read_timeout_millis":20000,"request_timeout_millis":20000}},
            "can_refresh":true,"can_rotate":false,
            "can_reauthorize":true,"route_count":0,"created_at":0,"updated_at":10
        })).unwrap();
        assert_eq!(
            observation_timeout_millis(10_000, &target, &account),
            20_000
        );
        let mut long = account;
        long.config = json!({"transport_policy":{"request_timeout_millis":1260000}});
        assert_eq!(observation_timeout_millis(10_000, &target, &long), 20_000);
    }

    #[tokio::test]
    async fn observation_worker_stops_before_sampling_when_shutdown_is_already_set() {
        let directory = tempfile::tempdir().unwrap();
        let config = crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("quota.db").display()
        ));
        let state = AppState::initialize(config).await.unwrap();
        let (_sender, receiver) = tokio::sync::watch::channel(true);
        tokio::time::timeout(Duration::from_secs(1), run(state, receiver))
            .await
            .unwrap();
    }
}
