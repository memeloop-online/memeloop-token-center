//! Request-owned group policy. Authorization and health leases stay in core.
mod allocation;
pub(crate) mod durable;
mod quota;
#[cfg(test)]
use crate::plugin::routing::{GroupRoutingObserveInput, GroupRoutingOutcome};
use crate::{
    AppState,
    error::AppError,
    plugin::routing::{
        GROUP_ROUTING_V2_VERSION, GroupRoutingCandidate, GroupRoutingDirective, GroupRoutingHealth,
        GroupRoutingInput, GroupRoutingTransientPolicy, GroupRoutingTransientSignal,
        transient_health_window_ms,
    },
    provider::AuthorizedUpstreamCandidate,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use uuid::Uuid;

type BucketMember = (
    usize,
    AuthorizedUpstreamCandidate,
    crate::db::GroupRoutingStrategy,
    i64,
);
type StrategyBuckets = BTreeMap<(std::cmp::Reverse<i32>, String), Vec<BucketMember>>;
type CandidateKey = (Uuid, Uuid, i64);

#[cfg(test)]
tokio::task_local! {
    pub(crate) static QUOTA_SNAPSHOT_READ_WAIT_FOR_TEST: Duration;
    pub(crate) static SNAPSHOT_READ_BARRIER: Arc<tokio::sync::Barrier>;
}

#[cfg(test)]
async fn wait_for_snapshot_peers() {
    if let Ok(barrier) = SNAPSHOT_READ_BARRIER.try_with(Arc::clone) {
        barrier.wait().await;
    }
}

/// Snapshot diagnostics deliberately exclude policy, identity and SQL data.
/// Drop records interruption when the enclosing preparation budget expires.
struct SnapshotPhase {
    request_id: Uuid,
    stage: &'static str,
    started: std::time::Instant,
    finished: bool,
}

impl SnapshotPhase {
    fn new(request_id: Uuid, stage: &'static str) -> Self {
        let phase = Self {
            request_id,
            stage,
            started: std::time::Instant::now(),
            finished: false,
        };
        phase.emit("started");
        phase
    }

    fn finish(mut self, outcome: &'static str) {
        self.emit(outcome);
        self.finished = true;
    }

    fn emit(&self, outcome: &'static str) {
        if outcome == "not_completed" {
            tracing::info!(request_id = %self.request_id, stage = self.stage,
                duration_ms = self.started.elapsed().as_millis() as u64, outcome);
        } else {
            tracing::debug!(request_id = %self.request_id, stage = self.stage,
                duration_ms = self.started.elapsed().as_millis() as u64, outcome);
        }
    }
}

impl Drop for SnapshotPhase {
    fn drop(&mut self) {
        if !self.finished {
            self.emit("not_completed");
        }
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TransientHealthScope {
    pub(crate) id: String,
    pub(crate) window_ms: u64,
}

fn hash_scope_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn transient_health_scope(
    tenant_id: Uuid,
    route_id: Uuid,
    group_id: &str,
    plugin_id: &str,
    plugin_fingerprint: &str,
    strategy_version: i64,
    config: &serde_json::Value,
) -> Result<TransientHealthScope, AppError> {
    let window_ms = transient_health_window_ms(config)?;
    let config = serde_json::to_vec(config)
        .map_err(|_| AppError::internal("group_routing_transient_health_scope_1"))?;
    let mut hasher = blake3::Hasher::new();
    hash_scope_field(&mut hasher, b"group-routing-v2-transient-health-scope-v1");
    hash_scope_field(&mut hasher, tenant_id.as_bytes());
    hash_scope_field(&mut hasher, route_id.as_bytes());
    hash_scope_field(&mut hasher, group_id.as_bytes());
    hash_scope_field(&mut hasher, plugin_id.as_bytes());
    hash_scope_field(&mut hasher, plugin_fingerprint.as_bytes());
    hash_scope_field(&mut hasher, &strategy_version.to_le_bytes());
    hash_scope_field(&mut hasher, &config);
    Ok(TransientHealthScope {
        id: hasher.finalize().to_hex().to_string(),
        window_ms,
    })
}

/// The native/no-hook entrance is synchronous: do not add an unbounded
/// configuration query before the core scheduling deadline has been frozen.
pub(crate) fn candidate_snapshot_if_enabled(
    state: &AppState,
    candidates: &[AuthorizedUpstreamCandidate],
) -> Option<Vec<AuthorizedUpstreamCandidate>> {
    state
        .plugins
        .has_group_routing_hooks()
        .then(|| candidates.to_vec())
}

fn planned_candidate<'a>(
    input: &'a GroupRoutingInput,
    directive: &GroupRoutingDirective,
) -> Option<&'a GroupRoutingCandidate> {
    input.candidates.iter().find(|candidate| {
        candidate.tenant_id == directive.tenant_id
            && candidate.route_id == directive.route_id
            && candidate.account_id == directive.account_id
            && candidate.generation == directive.generation
    })
}

fn reserve_native_bucket_ranks(
    members: &[BucketMember],
    ranks: &mut BTreeMap<CandidateKey, usize>,
    next_rank: &mut usize,
) -> usize {
    let start = *next_rank;
    for (_, candidate, _, _) in members {
        ranks.insert(
            (
                candidate.route_id,
                candidate.account_id,
                candidate.credential_generation,
            ),
            *next_rank,
        );
        *next_rank += 1;
    }
    start
}

#[cfg(test)]
fn sort_plan_candidates(selection_seed: Uuid, directives: &mut [GroupRoutingDirective]) {
    // Stable sort preserves plugin order among non-sticky candidates.
    directives.sort_by_key(|directive| {
        let rank = if directive.stickiness {
            let mut hasher = blake3::Hasher::new();
            hasher.update(selection_seed.as_bytes());
            hasher.update(directive.route_id.as_bytes());
            hasher.update(directive.account_id.as_bytes());
            u64::from_le_bytes(hasher.finalize().as_bytes()[..8].try_into().unwrap())
        } else {
            0
        };
        (!directive.stickiness, rank)
    });
}

fn sort_execution_candidates(
    selection_seed: Uuid,
    directives: &mut [crate::plugin::routing::GroupRoutingExecutionDirective],
) {
    directives.sort_by_key(|entry| {
        let directive = &entry.directive;
        let rank = if directive.stickiness {
            let mut hasher = blake3::Hasher::new();
            hasher.update(selection_seed.as_bytes());
            hasher.update(directive.route_id.as_bytes());
            hasher.update(directive.account_id.as_bytes());
            u64::from_le_bytes(hasher.finalize().as_bytes()[..8].try_into().unwrap())
        } else {
            0
        };
        (!directive.stickiness, rank)
    });
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CandidatePolicy {
    plugin_id: String,
    group_id: String,
    strategy_version: i64,
    config: serde_json::Value,
    candidate: GroupRoutingCandidate,
    directive: GroupRoutingDirective,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transient_policy: Option<GroupRoutingTransientPolicy>,
    #[serde(default, skip_serializing_if = "is_false")]
    transient_signal_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transient_signal: Option<GroupRoutingTransientSignal>,
    /// Runtime-only identity. Durable plan v1 must remain readable by older
    /// workers, so v2 policies are excluded from capture rather than adding a
    /// field to its deny-unknown CandidatePolicy payload.
    #[serde(skip)]
    transient_health_scope: Option<TransientHealthScope>,
}

pub(crate) struct RequestGroupRouting {
    pub tenant_id: Uuid,
    seed: u64,
    started: tokio::time::Instant,
    deadline: tokio::time::Instant,
    policies: BTreeMap<(Uuid, Uuid, i64), CandidatePolicy>,
}

impl RequestGroupRouting {
    pub(crate) fn policy(
        &self,
        route: Uuid,
        account: Uuid,
        generation: i64,
    ) -> Option<&CandidatePolicy> {
        self.policies.get(&(route, account, generation))
    }

    pub(crate) fn transient_health_scope(
        &self,
        route: Uuid,
        account: Uuid,
        generation: i64,
    ) -> Option<&TransientHealthScope> {
        self.policy(route, account, generation)
            .filter(|policy| policy.transient_signal_enabled)
            .and_then(|policy| policy.transient_health_scope.as_ref())
    }

    pub(crate) fn active_transient_policy(
        &self,
        route: Uuid,
        account: Uuid,
        generation: i64,
    ) -> Option<GroupRoutingTransientPolicy> {
        self.policy(route, account, generation)
            .and_then(CandidatePolicy::active_transient_policy)
    }
}

impl CandidatePolicy {
    fn health_directives_enabled(&self) -> bool {
        self.transient_policy
            .is_none_or(GroupRoutingTransientPolicy::is_active)
    }

    fn current_transient_signal(&self) -> Option<GroupRoutingTransientSignal> {
        let scope = self.transient_health_scope.as_ref()?;
        self.transient_signal
            .map(|signal| signal.in_current_window(crate::db::unix_millis(), scope.window_ms))
    }

    fn has_valid_transient_snapshot(&self) -> bool {
        if self.transient_signal_enabled {
            return self.transient_signal.is_some()
                && self
                    .transient_policy
                    .is_some_and(|policy| policy.is_valid())
                && self.transient_health_scope.as_ref().is_some_and(|scope| {
                    scope.id.len() == 64
                        && (1_000..=crate::plugin::routing::MAX_TRANSIENT_HEALTH_WINDOW_MS)
                            .contains(&scope.window_ms)
                });
        }
        self.transient_signal.is_none()
            && self.transient_policy.is_none()
            && self.transient_health_scope.is_none()
    }

    fn durable_v1_compatible(&self) -> bool {
        !self.transient_signal_enabled
    }

    pub(crate) fn transient_probe_controls(&self) -> Option<(bool, u64)> {
        self.health_directives_enabled().then_some((
            self.directive.allow_transient_probe,
            self.directive.cooldown_ms,
        ))
    }

    pub(crate) fn recovery_timing(
        &self,
        snapshot: &RequestGroupRouting,
        core: tokio::time::Instant,
        native_recheck: Duration,
    ) -> (tokio::time::Instant, Duration) {
        if !self.health_directives_enabled() {
            return (core, native_recheck);
        }
        (
            core.min(snapshot.started + Duration::from_millis(self.directive.recovery_wait_ms)),
            Duration::from_millis(self.directive.recheck_ms),
        )
    }
    pub(crate) fn active_transient_policy(&self) -> Option<GroupRoutingTransientPolicy> {
        if self.candidate.health != GroupRoutingHealth::Transient {
            return None;
        }
        self.transient_policy.filter(|policy| {
            policy.is_active()
                && self
                    .current_transient_signal()
                    .is_some_and(GroupRoutingTransientSignal::has_samples)
        })
    }
}

/// Never repin application plugins here: state.plugins is the request's fixed
/// application revision, and survives into streaming terminal guards.
pub(crate) async fn prepare(
    state: &mut AppState,
    tenant_id: Uuid,
    selection_seed: Uuid,
    request_id: Uuid,
    deadline: tokio::time::Instant,
    candidates: &mut [AuthorizedUpstreamCandidate],
    session_identity: Option<crate::db::allocation::AllocationSession<'_>>,
) -> Result<(), AppError> {
    state.group_routing = None;
    let now = tokio::time::Instant::now();
    let timeout = Duration::from_millis(state.runtime_settings.resolve(
        "group_routing_preparation_timeout_millis",
        state.config.group_routing_preparation_timeout_millis.into(),
    ));
    let stage_deadline = deadline.min(now + timeout);
    if stage_deadline <= now {
        return Ok(());
    }
    match tokio::time::timeout_at(
        stage_deadline,
        prepare_inner(
            state,
            tenant_id,
            selection_seed,
            request_id,
            (deadline, stage_deadline),
            candidates,
            session_identity,
        ),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => {
            tracing::warn!(%request_id, stage="group_routing_native_fallback", error_category=error.diagnostic_category(), "group strategy preparation failed; core routing continues");
            Ok(())
        }
        Err(_) => {
            tracing::warn!(%request_id, stage="group_routing_native_fallback", "group snapshot or execution exceeded request scheduling budget");
            Ok(())
        }
    }
}

async fn prepare_inner(
    state: &mut AppState,
    tenant_id: Uuid,
    selection_seed: Uuid,
    request_id: Uuid,
    (deadline, hook_deadline): (tokio::time::Instant, tokio::time::Instant),
    candidates: &mut [AuthorizedUpstreamCandidate],
    session_identity: Option<crate::db::allocation::AllocationSession<'_>>,
) -> Result<(), AppError> {
    let started = tokio::time::Instant::now();
    // All groups share the preparation deadline. Recovery directives still
    // use the native request deadline, which preparation cannot extend.
    let remaining_deadline_ms = deadline.saturating_duration_since(started).as_millis() as u64;
    let seed = u64::from_le_bytes(selection_seed.as_bytes()[..8].try_into().unwrap());
    let mut buckets = StrategyBuckets::new();
    if candidates.len() > 1024 {
        tracing::warn!(%request_id, stage="group_routing_native_fallback", "candidate set exceeds bounded group protocol");
        return Ok(());
    }
    let candidate_ids = candidates
        .iter()
        .map(|candidate| {
            (
                candidate.route_id,
                candidate.account_id,
                candidate.credential_generation,
            )
        })
        .collect::<Vec<_>>();
    // The authorized candidate batch already returns no bindings for native
    // groups. A tenant-wide existence preflight would add a serial DB round
    // trip inside the same preparation budget, without authorizing data.
    let binding_snapshot = SnapshotPhase::new(request_id, "group_routing_candidate_snapshot");
    let bindings = state
        .db
        .candidate_group_strategies(tenant_id, &candidate_ids)
        .await;
    binding_snapshot.finish(if bindings.is_ok() {
        "returned"
    } else {
        "error"
    });
    let bindings = bindings?
        .into_iter()
        .map(|(route, account, binding)| ((route, account, binding.generation), binding))
        .collect::<BTreeMap<_, _>>();
    if bindings.is_empty() {
        return Ok(());
    }
    let plugin_fingerprints = state.plugins.group_routing_fingerprints();
    let transient_scopes = bindings
        .iter()
        .filter_map(|(key, binding)| {
            let plugin_id = &binding.strategy.plugin_id;
            if state.plugins.group_routing_version(plugin_id) != Some(GROUP_ROUTING_V2_VERSION) {
                return None;
            }
            let fingerprint = plugin_fingerprints.get(plugin_id)?;
            transient_health_scope(
                tenant_id,
                key.0,
                &binding.id,
                plugin_id,
                fingerprint,
                binding.version,
                &binding.strategy.config,
            )
            .ok()
            .map(|scope| (*key, scope))
        })
        .collect::<BTreeMap<_, _>>();
    let scoped_signal_keys = transient_scopes
        .iter()
        .map(|(key, scope)| (key.1, key.2, scope.id.clone()))
        .collect::<Vec<_>>();
    for (index, candidate) in candidates.iter().enumerate() {
        if let Some(binding) = bindings.get(&(
            candidate.route_id,
            candidate.account_id,
            candidate.credential_generation,
        )) {
            buckets
                .entry((std::cmp::Reverse(binding.priority), binding.id.clone()))
                .or_default()
                .push((
                    index,
                    candidate.clone(),
                    binding.strategy.clone(),
                    binding.version,
                ));
        }
    }
    // Only selected manifest-opted-in buckets need quota data. One bounded
    // shared-store batch, never a supplier read on the scheduling path.
    let quota_plugins = state.plugins.quota_observation_plugin_ids();
    let quota_candidates: Vec<_> = buckets
        .values()
        .flatten()
        .filter(|member| quota_plugins.contains(&member.2.plugin_id))
        .map(|member| {
            (
                (
                    member.1.account_id,
                    member.1.credential_generation,
                    member.1.transport_revision,
                ),
                member.1.clone(),
            )
        })
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect();
    let read_signals = async {
        let phase = SnapshotPhase::new(request_id, "group_routing_transient_snapshot");
        #[cfg(test)]
        wait_for_snapshot_peers().await;
        let result = state
            .db
            .group_routing_v2_transient_signals(&scoped_signal_keys)
            .await;
        phase.finish(if result.is_ok() { "returned" } else { "error" });
        result
    };
    let read_quota = async {
        if quota_candidates.is_empty() {
            return BTreeMap::new();
        }
        let quota_snapshot = SnapshotPhase::new(request_id, "group_routing_quota_snapshot");
        #[cfg(test)]
        wait_for_snapshot_peers().await;
        let observations = crate::upstream_quota::observations::routing_observations(
            state,
            tenant_id,
            &quota_candidates,
            crate::db::unix_millis(),
        );
        #[cfg(test)]
        let observations = async {
            if let Ok(delay) = QUOTA_SNAPSHOT_READ_WAIT_FOR_TEST.try_with(|delay| *delay) {
                tokio::time::sleep(delay).await;
            }
            observations.await
        };
        let result = tokio::time::timeout_at(hook_deadline, observations).await;
        quota_snapshot.finish(match &result {
            Ok(Ok(_)) => "returned",
            Ok(Err(_)) => "error",
            Err(_) => "deadline",
        });
        match result {
            Ok(Ok(observations)) => observations,
            Ok(Err(error)) => {
                tracing::warn!(%request_id, stage="group_routing_quota_fallback", reason="read_failed", error_category=error.diagnostic_category(), accounts=quota_candidates.len(), "quota observation unavailable; native order retained");
                BTreeMap::new()
            }
            Err(_) => {
                tracing::warn!(%request_id, stage="group_routing_quota_fallback", reason="deadline", accounts=quota_candidates.len(), "quota observation unavailable; native order retained");
                BTreeMap::new()
            }
        }
    };
    let read_preference = || {
        allocation::session_preference(
            state,
            tenant_id,
            request_id,
            selection_seed,
            session_identity,
        )
    };
    let initial_preference = async {
        if buckets.values().any(|members| {
            state
                .plugins
                .group_routing_uses_allocation_context(&members[0].2.plugin_id)
        }) {
            #[cfg(test)]
            wait_for_snapshot_peers().await;
            read_preference().await
        } else {
            Ok(None)
        }
    };
    // These reads depend only on authorized bindings, not on one another.
    // Keep preference failures local to allocation-enabled buckets.
    // A queued binding read must not also hold all three SQL futures, or
    // the later allocation transaction. Native groups never need either.
    let (scoped_signals, quota_observations, preference) = tokio::join!(
        Box::pin(read_signals),
        Box::pin(read_quota),
        Box::pin(initial_preference)
    );
    let scoped_signals = scoped_signals?
        .into_iter()
        .map(|entry| {
            (
                (entry.account_id, entry.generation, entry.policy_scope),
                entry.signal,
            )
        })
        .collect::<BTreeMap<_, _>>();
    let quota_now_ms = crate::db::unix_millis();
    let mut policies = BTreeMap::new();
    let mut ranks = BTreeMap::new();
    let mut next_rank = 0usize;
    for ((_, group_id), members) in buckets {
        // A broken strategy does not demote its high-priority group behind
        // healthy lower-priority plugins. Reserve native order first, and
        // replace only this bucket's slots after a validated plan succeeds.
        let bucket_rank = reserve_native_bucket_ranks(&members, &mut ranks, &mut next_rank);
        if tokio::time::Instant::now() >= hook_deadline {
            tracing::warn!(%request_id, %group_id, stage="group_routing_native_fallback", "request group scheduling budget exhausted");
            continue;
        }
        if members.iter().any(|member| member.3 != members[0].3) {
            tracing::warn!(%request_id, %group_id, stage="group_routing_native_fallback", "group changed while preparing snapshot; native policy retained");
            continue;
        }
        let config = members[0].2.config.clone();
        let plugin_id = members[0].2.plugin_id.clone();
        let plugin_is_v2 =
            state.plugins.group_routing_version(&plugin_id) == Some(GROUP_ROUTING_V2_VERSION);
        if plugin_is_v2
            && members.iter().any(|member| {
                !transient_scopes.contains_key(&(
                    member.1.route_id,
                    member.1.account_id,
                    member.1.credential_generation,
                ))
            })
        {
            tracing::warn!(%request_id, %group_id, %plugin_id, stage="group_routing_native_fallback", reason="invalid_transient_health_scope", "group strategy has no valid scoped transient health identity; native policy retained");
            continue;
        }
        let native_health = state.plugins.group_routing_uses_native_health(&plugin_id);
        let quota_context = if state.plugins.group_routing_uses_quota_context(&plugin_id) {
            match quota::context_for_bucket(&members, &quota_observations, quota_now_ms) {
                Some(context) => Some(context),
                None if state
                    .plugins
                    .group_routing_uses_allocation_context(&plugin_id) =>
                {
                    None
                }
                None => {
                    tracing::debug!(%request_id, %group_id, stage="group_routing_quota_fallback", reason="missing_or_stale", "quota evidence incomplete; native group order retained");
                    continue;
                }
            }
        } else {
            None
        };
        let mut inputs = Vec::new();
        for (_, candidate, _, _) in &members {
            let health = match bindings
                .get(&(
                    candidate.route_id,
                    candidate.account_id,
                    candidate.credential_generation,
                ))
                .map(|binding| binding.health.as_str())
            {
                Some("healthy") => GroupRoutingHealth::Healthy,
                Some("authentication") | None => GroupRoutingHealth::Authentication,
                Some("connection" | "unavailable" | "invalid_response") => {
                    GroupRoutingHealth::Transient
                }
                Some(_) => GroupRoutingHealth::HardQuota,
            };
            inputs.push(GroupRoutingCandidate {
                tenant_id: tenant_id.to_string(),
                route_id: candidate.route_id.to_string(),
                account_id: candidate.account_id.to_string(),
                generation: candidate.credential_generation as u64,
                health,
            });
        }
        let deferred =
            quota::deferred_accounts(&members, &inputs, &quota_observations, quota_now_ms);
        let mut input = GroupRoutingInput {
            tenant_id: tenant_id.to_string(),
            seed,
            remaining_deadline_ms: remaining_deadline_ms
                .saturating_sub(started.elapsed().as_millis() as u64),
            config: config.clone(),
            candidates: inputs,
            quota_context,
            allocation_context: None,
        };
        let signal_now_ms = crate::db::unix_millis();
        let transient_signals = plugin_is_v2.then(|| {
            members
                .iter()
                .map(|member| {
                    let candidate = &member.1;
                    let key = (
                        candidate.route_id,
                        candidate.account_id,
                        candidate.credential_generation,
                    );
                    let scope = transient_scopes
                        .get(&(key.0, key.1, key.2))
                        .expect("validated v2 bucket members have frozen health scopes");
                    scoped_signals
                        .get(&(key.1, key.2, scope.id.clone()))
                        .copied()
                        .unwrap_or_default()
                        .for_group_routing_window(signal_now_ms, scope.window_ms)
                })
                .collect::<Vec<_>>()
        });
        let uses_allocation = state
            .plugins
            .group_routing_uses_allocation_context(&plugin_id);
        let result = async {
            for attempt in 0..2 {
                let reservation = if uses_allocation {
                    let refreshed;
                    let preference = if attempt == 0 {
                        preference
                            .as_ref()
                            .map_err(|_| AppError::internal("allocation_preference_read"))?
                    } else {
                        // Another writer may have established this session.
                        refreshed = read_preference().await?;
                        &refreshed
                    };
                    let read_phase = SnapshotPhase::new(request_id, "group_allocation_read");
                    let mut reservation = allocation::Reservation::read(
                        state,
                        tenant_id,
                        request_id,
                        selection_seed,
                        &input,
                        preference.as_ref().filter(|snapshot| {
                            !snapshot
                                .account
                                .as_ref()
                                .is_some_and(|(id, _)| deferred.contains(id))
                        }),
                    )
                    .await?;
                    read_phase.finish("returned");
                    input.allocation_context = reservation.context.take();
                    Some(reservation)
                } else {
                    None
                };
                let mut plan = if let Some(preferred) = reservation
                    .as_ref()
                    .and_then(|reservation| reservation.preferred.as_deref())
                {
                    state
                        .plugins
                        .validate_group_routing_configuration(&plugin_id, &input.config)?;
                    allocation::session_plan(&input, preferred)
                } else {
                    let runtime = state.plugins.clone();
                    let execute_id = plugin_id.clone();
                    let mut execute_input = input.clone();
                    let execute_signals = transient_signals.clone();
                    crate::api::plugin_execution::run_until(
                        state.metrics.clone(),
                        crate::metrics::plugin_execution::Phase::GroupRoutingPlan,
                        Some(hook_deadline),
                        move || {
                            // The native recovery window also spent time in
                            // allocation and the shared component queue.
                            execute_input.remaining_deadline_ms = deadline
                                .saturating_duration_since(tokio::time::Instant::now())
                                .as_millis()
                                as u64;
                            runtime.execute_group_routing_plan_with_health(
                                &execute_id,
                                &execute_input,
                                execute_signals.as_deref(),
                            )
                        },
                    )
                    .await?
                };
                sort_execution_candidates(selection_seed, &mut plan.candidates);
                if !deferred.is_empty() {
                    crate::upstream_quota::observations::defer_exhausted(
                        &mut plan.candidates,
                        |item| {
                            let candidate = planned_candidate(&input, &item.directive)?;
                            (candidate.health == GroupRoutingHealth::Healthy)
                                .then(|| deferred.contains(&candidate.account_id))
                        },
                    );
                }
                if let Some(reservation) = reservation {
                    if let Some(preferred) = &reservation.preferred {
                        plan.candidates
                            .sort_by_key(|item| item.directive.account_id != *preferred);
                    }
                    let selected = plan
                        .candidates
                        .iter()
                        .filter_map(|item| planned_candidate(&input, &item.directive))
                        .find(|candidate| candidate.health == GroupRoutingHealth::Healthy)
                        .ok_or_else(|| AppError::internal("allocation_healthy_candidate"))?;
                    // Explicit sessions follow their latest successful terminal.
                    // History accounts for this request without a provisional
                    // count. Seed-only callers still need binding renewal.
                    if session_identity.is_some() && reservation.preferred.is_some() {
                        return Ok(plan);
                    }
                    let commit_phase = SnapshotPhase::new(request_id, "group_allocation_commit");
                    // Only a new session needs a durable binding before dispatch.
                    // Otherwise terminal history can supply a missing count. A
                    // known revision conflict still invalidates the guest input.
                    use crate::db::allocation::AllocationOutcome;
                    let outcome = if reservation.requires_binding() {
                        reservation.commit(state, selected).await?
                    } else {
                        let established = reservation.preferred.is_some();
                        let count_deadline = hook_deadline
                            .min(tokio::time::Instant::now() + Duration::from_millis(5));
                        match tokio::time::timeout_at(
                            count_deadline,
                            reservation.commit(state, selected),
                        )
                        .await
                        {
                            Ok(Ok(AllocationOutcome::Conflict)) if !established => {
                                AllocationOutcome::Conflict
                            }
                            Ok(Ok(AllocationOutcome::Committed)) => {
                                commit_phase.finish("counted");
                                return Ok(plan);
                            }
                            _ => {
                                commit_phase.finish("background_reconciliation");
                                return Ok(plan);
                            }
                        }
                    };
                    commit_phase.finish(match outcome {
                        AllocationOutcome::Committed => "committed",
                        AllocationOutcome::Conflict => "conflict",
                        AllocationOutcome::Busy => "busy",
                    });
                    if outcome != AllocationOutcome::Committed {
                        if attempt == 0 {
                            continue;
                        }
                        return Err(AppError::internal("allocation_contention"));
                    }
                }
                return Ok(plan);
            }
            Err(AppError::internal("allocation_contention"))
        };
        let result = tokio::time::timeout_at(hook_deadline, Box::pin(result))
            .await
            .map_err(|_| AppError::internal("group_routing_site_1"))
            .and_then(|result| result);
        match result {
            Ok(plan) => {
                for (position, execution) in plan.candidates.into_iter().enumerate() {
                    let crate::plugin::routing::GroupRoutingExecutionDirective {
                        directive,
                        transient_policy,
                    } = execution;
                    let candidate = planned_candidate(&input, &directive)
                        .expect("validated exact candidate permutation")
                        .clone();
                    let key = (
                        Uuid::parse_str(&directive.route_id)
                            .map_err(|_| AppError::internal("group_routing_site_2"))?,
                        Uuid::parse_str(&directive.account_id)
                            .map_err(|_| AppError::internal("group_routing_site_3"))?,
                        directive.generation as i64,
                    );
                    ranks.insert(key, bucket_rank + position);
                    if !native_health {
                        let candidate_scope = transient_scopes.get(&key).filter(|_| plugin_is_v2);
                        let frozen_signal = candidate_scope.map(|scope| {
                            scoped_signals
                                .get(&(key.1, key.2, scope.id.clone()))
                                .copied()
                                .unwrap_or_default()
                                .for_group_routing_window(signal_now_ms, scope.window_ms)
                        });
                        policies.insert(
                            key,
                            CandidatePolicy {
                                plugin_id: plugin_id.clone(),
                                group_id: group_id.clone(),
                                strategy_version: members[0].3,
                                config: config.clone(),
                                candidate,
                                directive,
                                transient_policy,
                                transient_signal_enabled: plugin_is_v2,
                                transient_signal: frozen_signal,
                                transient_health_scope: candidate_scope.cloned(),
                            },
                        );
                    }
                }
                tracing::debug!(%request_id, %group_id, %plugin_id, strategy_version=members[0].3, stage="group_routing_plan", "group strategy snapshot applied");
            }
            Err(error) => {
                // Continue with the core ordering of this group's candidates.
                tracing::warn!(%request_id, %group_id, %plugin_id, error_category=error.diagnostic_category(), stage="group_routing_native_fallback", "group strategy failed; native policy retained for its candidates");
            }
        }
    }
    candidates.sort_by_key(|candidate| {
        ranks
            .get(&(
                candidate.route_id,
                candidate.account_id,
                candidate.credential_generation,
            ))
            .copied()
            .unwrap_or(usize::MAX)
    });
    state.group_routing = Some(Arc::new(RequestGroupRouting {
        tenant_id,
        seed,
        started,
        deadline,
        policies,
    }));
    Ok(())
}

#[cfg(test)]
pub(crate) async fn observe_with_signal(
    state: &AppState,
    request_id: Uuid,
    route: Uuid,
    account: Uuid,
    generation: i64,
    outcome: GroupRoutingOutcome,
    transient_signal: Option<GroupRoutingTransientSignal>,
) -> Option<crate::plugin::routing::GroupRoutingExecutionDirective> {
    let snapshot = state.group_routing.as_ref()?;
    let policy = snapshot.policy(route, account, generation)?;
    let mut candidate = policy.candidate.clone();
    candidate.health = match outcome {
        GroupRoutingOutcome::Success => GroupRoutingHealth::Healthy,
        GroupRoutingOutcome::TransientFailure => GroupRoutingHealth::Transient,
        GroupRoutingOutcome::HardQuota => GroupRoutingHealth::HardQuota,
        GroupRoutingOutcome::Authentication => GroupRoutingHealth::Authentication,
        GroupRoutingOutcome::Cancelled => candidate.health,
    };
    let input = GroupRoutingObserveInput {
        tenant_id: snapshot.tenant_id.to_string(),
        seed: snapshot.seed,
        remaining_deadline_ms: snapshot
            .deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_millis() as u64,
        config: policy.config.clone(),
        candidate,
        outcome,
    };
    let runtime = state.plugins.clone();
    let plugin_id = policy.plugin_id.clone();
    let execution_signal = transient_signal.or(match outcome {
        GroupRoutingOutcome::HardQuota
        | GroupRoutingOutcome::Authentication
        | GroupRoutingOutcome::Cancelled => policy.current_transient_signal(),
        GroupRoutingOutcome::Success | GroupRoutingOutcome::TransientFailure => None,
    });
    match crate::api::plugin_execution::run_until(
        state.metrics.clone(),
        crate::metrics::plugin_execution::Phase::GroupRoutingObserve,
        None,
        move || {
            runtime.execute_group_routing_observe_with_health(&plugin_id, &input, execution_signal)
        },
    )
    .await
    {
        Ok(directive) if directive.transient_policy == policy.transient_policy => Some(directive),
        Ok(_) => {
            tracing::warn!(%request_id, upstream_account_id=%account,stage="group_routing_observe_fallback",reason="policy_changed","group observe changed its frozen transient policy; native health policy retained");
            None
        }
        _ => {
            tracing::warn!(%request_id, upstream_account_id=%account,stage="group_routing_observe_fallback","group observe failed; native health policy retained");
            None
        }
    }
}

#[cfg(test)]
pub(crate) async fn observe(
    state: &AppState,
    request_id: Uuid,
    route: Uuid,
    account: Uuid,
    generation: i64,
    outcome: GroupRoutingOutcome,
) -> Option<GroupRoutingDirective> {
    observe_with_signal(state, request_id, route, account, generation, outcome, None)
        .await
        .map(|execution| execution.directive)
}

#[cfg(test)]
mod tests;
