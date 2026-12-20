//! Shared request allocations and stable session preferences.
use super::*;
use serde_json::{Value, json};

pub(super) struct Reservation {
    tenant: Uuid,
    revision: i64,
    request: Uuid,
    session: Option<Uuid>,
    now: i64,
    pub context: Option<Value>,
    pub preferred: Option<String>,
}

pub(super) async fn session_preference(
    state: &AppState,
    tenant: Uuid,
    request: Uuid,
    seed: Uuid,
    identity: Option<crate::db::allocation::AllocationSession<'_>>,
) -> Result<Option<crate::db::allocation::SessionPreference>, AppError> {
    let session = (seed != request).then_some(seed);
    let phase = SnapshotPhase::new(request, "group_allocation_preference");
    let now = crate::db::unix_millis();
    let result = match (identity, session) {
        (Some(identity), _) if identity.key.tenant_id != tenant => {
            Err(AppError::internal("allocation_session_scope"))
        }
        (Some(identity), session) => {
            state
                .db
                .allocation_preferred_session(identity, session, now)
                .await
        }
        (None, Some(session)) => state.db.allocation_session(tenant, session, now).await,
        (None, None) => {
            phase.finish("skipped");
            return Ok(None);
        }
    };
    phase.finish(if result.is_ok() { "returned" } else { "error" });
    result.map(Some)
}

impl Reservation {
    pub async fn read(
        state: &AppState,
        tenant: Uuid,
        request: Uuid,
        session: Uuid,
        input: &GroupRoutingInput,
        preference: Option<&crate::db::allocation::SessionPreference>,
    ) -> Result<Self, AppError> {
        let now = preference.map_or_else(crate::db::unix_millis, |snapshot| snapshot.observed_at);
        let session = (session != request).then_some(session);
        let preferred = preference
            .and_then(|snapshot| snapshot.account.as_ref())
            .filter(|(id, generation)| {
                input.candidates.iter().any(|candidate| {
                    candidate.account_id == *id
                        && (*generation == u64::MAX || candidate.generation == *generation)
                        && candidate.health == GroupRoutingHealth::Healthy
                })
            })
            .map(|(id, _)| id.clone());
        if preferred.is_some() {
            return Ok(Self {
                tenant,
                revision: 0,
                request,
                session,
                now,
                context: None,
                preferred,
            });
        }
        if input.quota_context.is_none() {
            return Err(AppError::internal("allocation_quota_context_unavailable"));
        }
        let identities: BTreeMap<_, _> = input
            .candidates
            .iter()
            .map(|row| (row.account_id.clone(), row.generation))
            .collect();
        let ids: Vec<_> = identities.keys().cloned().collect();
        let (revision, usage) = state
            .db
            .allocation_revision_and_usage(tenant, &ids, now)
            .await?;
        // A session may have been bound while quota or usage was loading.
        // Fence the write at the earlier preference read, even on a miss.
        let revision = preference.map_or(revision, |snapshot| snapshot.revision);
        let mut usage_by_account: BTreeMap<&str, Vec<_>> = BTreeMap::new();
        for row in &usage {
            usage_by_account
                .entry(row.account.as_str())
                .or_default()
                .push(row);
        }
        let mut quotas = BTreeMap::new();
        for row in input
            .quota_context
            .iter()
            .flat_map(|context| &context.accounts)
        {
            quotas
                .entry((row.account_id.as_str(), row.generation))
                .or_insert(row);
        }
        let mut accounts = Vec::new();
        for (id, generation) in identities {
            let rows = usage_by_account.remove(id.as_str()).unwrap_or_default();
            let requests = rows
                .iter()
                .fold(0_u64, |sum, row| sum.saturating_add(row.requests));
            let tokens = rows
                .iter()
                .fold(0_u64, |sum, row| sum.saturating_add(row.tokens));
            let mut baselines = serde_json::Map::new();
            if let Some(quota) = quotas.get(&(id.as_str(), generation)) {
                for window in &quota.windows {
                    let start = window
                        .reset_at
                        .zip(window.period_seconds)
                        .map(|(reset, seconds)| reset.saturating_sub(seconds.saturating_mul(1000)));
                    // The boundary hour is shared with the new cycle; older complete hours are excluded.
                    let baseline = start
                        .map(|start| {
                            rows.iter()
                                .filter(|row| {
                                    row.hour < start.div_euclid(crate::db::allocation::HOUR_MS)
                                })
                                .fold(0_u64, |sum, row| sum.saturating_add(row.requests))
                        })
                        .unwrap_or(0);
                    baselines.insert(
                        window.id.clone(),
                        json!({"reset_at":window.reset_at,"baseline":baseline}),
                    );
                }
            }
            accounts.push(json!({"account_id":id,"generation":generation,"recent_requests":requests,"recent_tokens":tokens,"window_baselines":baselines}));
        }
        let period_start =
            (now / crate::db::allocation::HOUR_MS - 23) * crate::db::allocation::HOUR_MS;
        let context = json!({"version":"account-history-v1","period_start":period_start,"now_ms":now,"session_account":preferred,"accounts":accounts});
        Ok(Self {
            tenant,
            revision,
            request,
            session,
            now,
            context: Some(context),
            preferred,
        })
    }

    pub fn requires_binding(&self) -> bool {
        self.session.is_some() && self.preferred.is_none()
    }

    pub async fn commit(
        self,
        state: &AppState,
        selected: &GroupRoutingCandidate,
        deadline: tokio::time::Instant,
    ) -> Result<crate::db::allocation::AllocationOutcome, AppError> {
        state
            .db
            .allocation_reserve_until(
                self.tenant,
                self.preferred.is_none().then_some(self.revision),
                (self.request, self.session),
                (&selected.account_id, selected.generation),
                self.now,
                deadline,
            )
            .await
    }
}

pub(super) fn session_plan(
    input: &GroupRoutingInput,
    preferred: &str,
) -> crate::plugin::routing::GroupRoutingExecutionPlan {
    use crate::plugin::routing::{GroupRoutingExecutionDirective, GroupRoutingExecutionPlan};
    let mut candidates: Vec<_> = input
        .candidates
        .iter()
        .map(|candidate| GroupRoutingExecutionDirective {
            directive: GroupRoutingDirective {
                tenant_id: candidate.tenant_id.clone(),
                route_id: candidate.route_id.clone(),
                account_id: candidate.account_id.clone(),
                generation: candidate.generation,
                allow_transient_probe: false,
                cooldown_ms: 0,
                recovery_wait_ms: 0,
                recheck_ms: 0,
                stickiness: false,
            },
            transient_policy: None,
        })
        .collect();
    candidates.sort_by_key(|candidate| candidate.directive.account_id != preferred);
    GroupRoutingExecutionPlan { candidates }
}
