use super::*;
#[cfg(test)]
mod observe_heartbeat_tests;
use crate::metrics::{UpstreamHealthEvent, UpstreamHealthReason};
use std::sync::OnceLock;

// Pool checkout and the write run off the request path. Give the diagnostic
// the same bounded window as the terminal job, including a cold connection.
const ROUTING_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone, Debug)]
struct GatewayFailureDomainIdentity {
    pod: String,
    node: Option<String>,
    failure_domain: String,
}

fn bounded_identity_value(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty() && value.len() <= 253)
}

fn gateway_failure_domain_identity() -> &'static GatewayFailureDomainIdentity {
    static IDENTITY: OnceLock<GatewayFailureDomainIdentity> = OnceLock::new();
    IDENTITY.get_or_init(|| {
        let pod = bounded_identity_value("MTC_GATEWAY_POD_NAME")
            .or_else(|| bounded_identity_value("HOSTNAME"))
            .unwrap_or_else(|| "unknown".to_owned());
        let node = bounded_identity_value("MTC_GATEWAY_NODE_NAME");
        let failure_domain = bounded_identity_value("MTC_GATEWAY_FAILURE_DOMAIN")
            .or_else(|| node.clone())
            // An unconfigured runtime intentionally forms one shared
            // domain: it cannot manufacture cross-domain evidence from
            // multiple processes on an unknown node.
            .unwrap_or_else(|| "unassigned".to_owned());
        GatewayFailureDomainIdentity {
            pod,
            node,
            failure_domain,
        }
    })
}

#[cfg(test)]
pub(super) fn current_gateway_failure_domain() -> &'static str {
    gateway_failure_domain_identity().failure_domain.as_str()
}

pub(super) struct PreparationFailure {
    pub request_id: Uuid,
    pub route_id: Uuid,
    pub upstream_account_id: Uuid,
    pub credential_generation: i64,
    pub transport_revision: i64,
    pub failure_stage: &'static str,
}

pub(super) fn record_preparation_failure(state: &AppState, failure: PreparationFailure) {
    let database = state.routing_persistence_db.clone();
    let identity = gateway_failure_domain_identity().clone();
    state.routing_persistence.submit(4096, async move {
        tokio::time::timeout(
            ROUTING_WRITE_TIMEOUT,
            database.record_upstream_transport_diagnostic(crate::db::UpstreamTransportDiagnostic {
                request_id: failure.request_id,
                route_id: failure.route_id,
                upstream_account_id: failure.upstream_account_id,
                credential_generation: failure.credential_generation,
                transport_revision: failure.transport_revision,
                failure_kind: "preparation",
                failure_stage: failure.failure_stage,
                gateway_pod: &identity.pod,
                gateway_node: identity.node.as_deref(),
                failure_domain: &identity.failure_domain,
            }),
        )
        .await
        .map_err(|_| {
            tracing::warn!(request_id = %failure.request_id, "preparation diagnostic write timed out");
            AppError::internal("probe_record_preparation_failure_1")
        })?
    });
}

#[cfg(test)]
mod preparation_diagnostic_tests {
    use super::*;

    #[tokio::test]
    async fn preparation_failure_is_durable_without_account_health_mutation() {
        let (state, _directory) = crate::api::tests::test_state().await;
        let request_id = Uuid::now_v7();
        let route_id = Uuid::now_v7();
        let account_id = Uuid::now_v7();
        record_preparation_failure(
            &state,
            PreparationFailure {
                request_id,
                route_id,
                upstream_account_id: account_id,
                credential_generation: 7,
                transport_revision: 42,
                failure_stage: "dns_timeout",
            },
        );
        let diagnostics = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let rows = state
                    .db
                    .request_upstream_transport_diagnostics(request_id)
                    .await
                    .unwrap();
                if !rows.is_empty() {
                    break rows;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("preparation diagnostic must survive independently of request logs");
        assert_eq!(diagnostics.len(), 1);
        let diagnostic = &diagnostics[0];
        assert_eq!(diagnostic.route_id, route_id);
        assert_eq!(diagnostic.upstream_account_id, account_id);
        assert_eq!(diagnostic.credential_generation, 7);
        assert_eq!(diagnostic.transport_revision, 42);
        assert_eq!(diagnostic.failure_kind, "preparation");
        assert_eq!(diagnostic.failure_stage, "dns_timeout");
        assert_eq!(
            diagnostic.gateway_pod,
            gateway_failure_domain_identity().pod
        );
        let pool = sqlx::AnyPool::connect(&state.config.database_url)
            .await
            .unwrap();
        let health_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_account_health WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        let domain_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_connection_failure_domains WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((health_count, domain_count), (0, 0));
        pool.close().await;
    }
}

#[cfg(test)]
mod v2_lifecycle_tests {
    use super::*;
    use crate::{
        config::UpstreamHealthConfig,
        db::{Database, UpstreamFailureKind, unix_millis},
        plugin::routing::{
            GroupRoutingTransientPolicy, GroupRoutingTransientPolicyMode,
            GroupRoutingTransientSignal,
        },
    };

    #[tokio::test]
    async fn transient_samples_reach_open_and_probe_recovery_thresholds() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("v2-lifecycle.db").display()
        );
        let database = Database::connect(&url).await.unwrap();
        let pool = sqlx::AnyPool::connect(&url).await.unwrap();
        database.migrate().await.unwrap();
        let tenant = Uuid::now_v7();
        let account = Uuid::now_v7();
        sqlx::query("INSERT INTO tenants (id,external_id,created_at) VALUES ($1,$1,0)")
            .bind(tenant.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO upstream_accounts (id,tenant_id,name,driver,auth_kind,config_json,status,credential_generation,created_at,updated_at) VALUES ($1,$2,'v2 lifecycle','http-json','none','{}','active',1,0,0)")
            .bind(account.to_string())
            .bind(tenant.to_string())
            .execute(&pool)
            .await
            .unwrap();
        let policy = GroupRoutingTransientPolicy {
            mode: GroupRoutingTransientPolicyMode::Active,
            min_samples: 2,
            open_micros: 900_000,
            recover_micros: 600_000,
            min_probe_successes: 2,
        };
        let policy_scope = "a".repeat(64);
        macro_rules! plugin_signal {
            ($value:expr) => {{
                let signal = $value;
                GroupRoutingTransientSignal {
                    sample_count: signal.sample_count as u64,
                    ewma_micros: signal.ewma_micros as u32,
                    last_observed_at: signal.last_observed_at,
                    recovery_successes: signal.recovery_successes as u64,
                    revision: signal.revision as u64,
                }
            }};
        }

        let first = plugin_signal!(
            database
                .record_transient_health_sample_at(
                    account,
                    1,
                    &policy_scope,
                    true,
                    1_000,
                    crate::plugin::routing::DEFAULT_TRANSIENT_HEALTH_WINDOW_MS,
                )
                .await
                .unwrap()
                .unwrap()
        );
        assert!(!first.should_open(policy.min_samples, policy.open_micros));
        assert!(
            database
                .claim_upstream_account_attempt_with_health_config(
                    account,
                    1,
                    UpstreamHealthConfig::DEFAULT,
                )
                .await
                .unwrap()
                .is_healthy(),
            "the first failed request is not replayed and does not open before min_samples"
        );

        let second = plugin_signal!(
            database
                .record_transient_health_sample_at(
                    account,
                    1,
                    &policy_scope,
                    true,
                    1_001,
                    crate::plugin::routing::DEFAULT_TRANSIENT_HEALTH_WINDOW_MS,
                )
                .await
                .unwrap()
                .unwrap()
        );
        assert!(second.should_open(policy.min_samples, policy.open_micros));
        database
            .record_upstream_account_failure(account, 1, UpstreamFailureKind::Connection)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0 WHERE upstream_account_id = $1",
        )
        .bind(account.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let first_probe = database
            .claim_upstream_account_attempt_with_health_config(
                account,
                1,
                UpstreamHealthConfig::DEFAULT,
            )
            .await
            .unwrap();
        let UpstreamAttemptAdmission::Probe {
            lease_token: first_lease,
        } = first_probe
        else {
            panic!("threshold crossing must admit exactly one probe")
        };
        let first_success = plugin_signal!(
            database
                .record_transient_health_sample_at(
                    account,
                    1,
                    &policy_scope,
                    false,
                    1_002,
                    crate::plugin::routing::DEFAULT_TRANSIENT_HEALTH_WINDOW_MS,
                )
                .await
                .unwrap()
                .unwrap()
        );
        assert!(!first_success.should_recover(policy.recover_micros, policy.min_probe_successes));
        assert!(
            database
                .defer_upstream_account_probe_recovery(account, 1, first_lease, 0)
                .await
                .unwrap()
        );
        let second_probe = database
            .claim_upstream_account_attempt_with_health_config(
                account,
                1,
                UpstreamHealthConfig::DEFAULT,
            )
            .await
            .unwrap();
        let UpstreamAttemptAdmission::Probe {
            lease_token: second_lease,
        } = second_probe
        else {
            panic!("deferred recovery must retain half-open state")
        };
        let second_success = plugin_signal!(
            database
                .record_transient_health_sample_at(
                    account,
                    1,
                    &policy_scope,
                    false,
                    1_003,
                    crate::plugin::routing::DEFAULT_TRANSIENT_HEALTH_WINDOW_MS,
                )
                .await
                .unwrap()
                .unwrap()
        );
        assert!(second_success.should_recover(policy.recover_micros, policy.min_probe_successes));
        assert!(
            database
                .record_upstream_account_probe_success(account, 1, second_lease)
                .await
                .unwrap()
        );

        assert!(
            database
                .claim_upstream_account_attempt_with_health_config(
                    account,
                    1,
                    UpstreamHealthConfig::DEFAULT,
                )
                .await
                .unwrap()
                .is_healthy()
        );
        assert!(unix_millis() >= second_success.last_observed_at);
        pool.close().await;
    }
}

#[derive(Clone, Copy)]
pub(crate) enum UpstreamAttemptTerminal {
    Succeeded,
    Inconclusive,
    Failed {
        kind: UpstreamFailureKind,
        reason: UpstreamHealthReason,
        failure_stage: &'static str,
    },
}

impl UpstreamAttemptTerminal {
    pub(crate) const fn invalid_response() -> Self {
        Self::Failed {
            kind: UpstreamFailureKind::InvalidResponse,
            reason: UpstreamHealthReason::InvalidResponse,
            failure_stage: "response_validation",
        }
    }
}

/// Owns the half-open circuit-breaker transition after an HTTP response has
/// been admitted. A 2xx header is not recovery: only the buffered or streaming
/// terminal path can confirm final validity and settlement. Validated,
/// durably delivered streaming output may independently release half-open
/// admission without losing this attempt's fenced terminal responsibility.
#[must_use]
pub(crate) struct UpstreamAttemptGuard {
    state: Option<AppState>,
    request_id: Uuid,
    route_id: Uuid,
    upstream_account_id: Uuid,
    credential_generation: i64,
    transport_revision: i64,
    gateway_identity: GatewayFailureDomainIdentity,
    lease_token: Option<Uuid>,
    owns_probe_lease: bool,
    observe_only: bool,
    heartbeat_stop: Option<tokio::sync::oneshot::Sender<()>>,
    delivery_recovery: Option<tokio::sync::oneshot::Receiver<bool>>,
    recovered_on_delivery: bool,
    defer_delivery_recovery: bool,
}

struct UpstreamAttemptRecord {
    state: AppState,
    request_id: Uuid,
    route_id: Uuid,
    upstream_account_id: Uuid,
    credential_generation: i64,
    transport_revision: i64,
    gateway_identity: GatewayFailureDomainIdentity,
    lease_token: Option<Uuid>,
    owns_probe_lease: bool,
    observe_only: bool,
    recovered_on_delivery: bool,
}

impl UpstreamAttemptGuard {
    pub(crate) fn new(
        state: &AppState,
        request_id: Uuid,
        route_id: Uuid,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        admission: UpstreamAttemptAdmission,
    ) -> Self {
        let lease_token = match admission {
            UpstreamAttemptAdmission::Observed | UpstreamAttemptAdmission::Healthy { .. } => None,
            UpstreamAttemptAdmission::Probe { lease_token }
            | UpstreamAttemptAdmission::SharedProbe { lease_token } => Some(lease_token),
            UpstreamAttemptAdmission::Unavailable { .. } => {
                debug_assert!(false, "unavailable upstream attempt cannot own a guard");
                None
            }
        };
        let owns_probe_lease = matches!(admission, UpstreamAttemptAdmission::Probe { .. });
        let defer_delivery_recovery = lease_token.is_some()
            && state.group_routing.as_ref().is_some_and(|snapshot| {
                snapshot
                    .active_transient_policy(route_id, upstream_account_id, credential_generation)
                    .is_some()
            });
        let heartbeat_stop = owns_probe_lease.then(|| {
            let lease_token = lease_token.expect("probe admission has a lease token");
            let (stop, mut stopped) = tokio::sync::oneshot::channel();
            let database = state.db.clone();
            let upstream_health = state.config.upstream_health;
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        _ = tokio::time::sleep(crate::db::upstream_probe_heartbeat_interval(
                            upstream_health,
                        )) => {
                            match database
                                .renew_upstream_account_probe_at_revision_with_health_config(
                                    upstream_account_id,
                                    credential_generation,
                                    transport_revision,
                                    lease_token,
                                    upstream_health,
                                )
                                .await
                            {
                                Ok(true) => {}
                                Ok(false) => break,
                                Err(error) => {
                                    tracing::warn!(
                                        %request_id,
                                        %upstream_account_id,
                                        error_category = error.diagnostic_category(),
                                        "failed to renew upstream probe lease"
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
            });
            stop
        });
        Self {
            state: Some(state.clone()),
            request_id,
            route_id,
            upstream_account_id,
            credential_generation,
            transport_revision,
            gateway_identity: gateway_failure_domain_identity().clone(),
            lease_token,
            owns_probe_lease,
            observe_only: matches!(admission, UpstreamAttemptAdmission::Observed),
            heartbeat_stop,
            delivery_recovery: None,
            recovered_on_delivery: false,
            defer_delivery_recovery,
        }
    }

    pub(crate) const fn route_assignment(&self) -> (Uuid, Uuid) {
        (self.route_id, self.upstream_account_id)
    }

    pub(crate) const fn route_epoch(&self) -> (i64, i64) {
        (self.credential_generation, self.transport_revision)
    }

    /// Call only after a protocol-validated billable frame is durably recorded
    /// and enqueued downstream. Headers, comments and usage-only frames do not
    /// establish recovery. This is not request completion or usage settlement.
    pub(in crate::api::proxy) async fn delivered_validated_output(&mut self) {
        let Some(lease_token) = self.lease_token else {
            return;
        };
        let Some(state) = self.state.as_ref() else {
            return;
        };
        if self.delivery_recovery.is_some() || self.defer_delivery_recovery {
            return;
        }
        let db = state.routing_persistence_db.clone();
        let metrics = state.metrics.clone();
        let upstream_account_id = self.upstream_account_id;
        let credential_generation = self.credential_generation;
        let transport_revision = self.transport_revision;
        let owns_probe_lease = self.owns_probe_lease;
        let (published, recovery) = tokio::sync::oneshot::channel();
        self.delivery_recovery = Some(recovery);
        state.routing_persistence.submit(4096, async move {
            let recovered = if owns_probe_lease {
                db.record_upstream_account_probe_delivery_at_revision(
                    upstream_account_id,
                    credential_generation,
                    transport_revision,
                    lease_token,
                )
                .await?
            } else {
                // A shared probe's validated delivery fences a later owner failure.
                db.record_upstream_account_probe_success_at_revision(
                    upstream_account_id,
                    credential_generation,
                    transport_revision,
                    lease_token,
                )
                .await?
            };
            if recovered {
                metrics.observe_upstream_health(
                    UpstreamHealthEvent::Recovered,
                    UpstreamHealthReason::Success,
                );
            }
            let _ = published.send(recovered);
            Ok(())
        });
    }

    pub(crate) async fn complete(&mut self, terminal: UpstreamAttemptTerminal) {
        let Some(state) = self.state.as_ref() else {
            return;
        };
        let queue = state.routing_persistence.clone();
        let mandatory = !self.observe_only
            && matches!(
                terminal,
                UpstreamAttemptTerminal::Failed {
                    kind: UpstreamFailureKind::Authentication
                        | UpstreamFailureKind::RateLimited
                        | UpstreamFailureKind::RateLimitedUntil { .. },
                    ..
                }
            );
        // take_completion owns the delivery acknowledgement and preserves
        // ordering without making the request wait for a database connection.
        if let Some(completion) = self.take_completion(terminal, !mandatory) {
            queue.submit(4096, async move {
                tokio::time::timeout(ROUTING_WRITE_TIMEOUT, completion)
                    .await
                    .map_err(|_| AppError::internal("routing_completion_timeout"))
            });
        }
    }

    fn take_completion(
        &mut self,
        terminal: UpstreamAttemptTerminal,
        optional: bool,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static + use<>> {
        let mut state = self.state.take()?;
        if optional {
            state.db = state.routing_persistence_db.clone();
        }
        let mut record = UpstreamAttemptRecord {
            state,
            request_id: self.request_id,
            route_id: self.route_id,
            upstream_account_id: self.upstream_account_id,
            credential_generation: self.credential_generation,
            transport_revision: self.transport_revision,
            gateway_identity: self.gateway_identity.clone(),
            lease_token: self.lease_token,
            owns_probe_lease: self.owns_probe_lease,
            observe_only: self.observe_only,
            recovered_on_delivery: self.recovered_on_delivery,
        };
        let delivery = self.delivery_recovery.take();
        let heartbeat = self.heartbeat_stop.take();
        Some(async move {
            if let Some(delivery) = delivery {
                record.recovered_on_delivery |= delivery.await.unwrap_or(false);
            }
            record_terminal(record, terminal).await;
            drop(heartbeat);
        })
    }

    async fn finish_delivery_recovery(&mut self) {
        if let Some(recovery) = self.delivery_recovery.as_mut() {
            self.recovered_on_delivery |= recovery.await.unwrap_or(false);
            self.delivery_recovery = None;
            if self.recovered_on_delivery {
                self.stop_heartbeat();
            }
        }
    }

    /// A successful durable CAS has ended the caller's ownership lease. Keep
    /// the already-proven terminal transition and its heartbeat alive even if
    /// that caller's timeout/cancellation drops this waiting future. The owned
    /// task performs only bounded observation and fenced health persistence;
    /// it has no authority to send or replay an upstream request.
    pub(crate) async fn complete_committed(mut self, terminal: UpstreamAttemptTerminal) {
        let Some(completion) = self.take_completion(terminal, false) else {
            return;
        };
        let completion = tokio::spawn(completion);
        if completion.await.is_err() {
            tracing::warn!(
                stage = "committed_health_completion",
                "committed upstream health completion task failed"
            );
        }
    }

    /// A lost durable job fence grants no authority to publish an observation.
    /// Release only this exact owned lease; never heal or record a failure.
    pub(crate) async fn abandon_without_observe(&mut self) {
        self.finish_delivery_recovery().await;
        let state = self.state.take();
        self.stop_heartbeat();
        if let Some(state) = state
            && self.owns_probe_lease
            && !self.recovered_on_delivery
            && let Some(token) = self.lease_token
        {
            let _ = state
                .db
                .release_upstream_account_probe_at_revision(
                    self.upstream_account_id,
                    self.credential_generation,
                    self.transport_revision,
                    token,
                )
                .await;
        }
    }

    fn stop_heartbeat(&mut self) {
        if let Some(stop) = self.heartbeat_stop.take() {
            let _ = stop.send(());
        }
    }
}

impl Drop for UpstreamAttemptGuard {
    fn drop(&mut self) {
        let Some(state) = self.state.as_ref() else {
            return;
        };
        let queue = state.routing_persistence.clone();
        if let Some(completion) = self.take_completion(UpstreamAttemptTerminal::Inconclusive, true)
        {
            queue.submit(4096, async move {
                tokio::time::timeout(ROUTING_WRITE_TIMEOUT, completion)
                    .await
                    .map_err(|_| AppError::internal("probe_drop_1"))?;
                Ok(())
            });
        }
    }
}

async fn record_terminal(record: UpstreamAttemptRecord, terminal: UpstreamAttemptTerminal) {
    let UpstreamAttemptRecord {
        state,
        request_id,
        route_id,
        upstream_account_id,
        credential_generation,
        transport_revision,
        gateway_identity,
        lease_token,
        owns_probe_lease,
        observe_only,
        recovered_on_delivery,
    } = record;
    if observe_only {
        // The customer already has its result. Keep the transport diagnostic.
        if let UpstreamAttemptTerminal::Failed {
            kind,
            failure_stage,
            ..
        } = terminal
            && let Err(error) = state
                .db
                .record_upstream_transport_diagnostic(crate::db::UpstreamTransportDiagnostic {
                    request_id,
                    route_id,
                    upstream_account_id,
                    credential_generation,
                    transport_revision,
                    failure_kind: kind.as_str(),
                    failure_stage,
                    gateway_pod: &gateway_identity.pod,
                    gateway_node: gateway_identity.node.as_deref(),
                    failure_domain: &gateway_identity.failure_domain,
                })
                .await
        {
            state.routing_persistence.record_failure_gap();
            tracing::warn!(%request_id, error_category = error.diagnostic_category(), "upstream transport observation could not be persisted");
        }
        return;
    }
    match terminal {
        UpstreamAttemptTerminal::Succeeded => {
            tracing::info!(
                %request_id,
                %upstream_account_id,
                "upstream request succeeded"
            );
        }
        UpstreamAttemptTerminal::Inconclusive => {
            if owns_probe_lease
                && !recovered_on_delivery
                && let Some(lease_token) = lease_token
                && let Err(error) = state
                    .db
                    .release_upstream_account_probe_at_revision(
                        upstream_account_id,
                        credential_generation,
                        transport_revision,
                        lease_token,
                    )
                    .await
            {
                state.routing_persistence.record_failure_gap();
                tracing::warn!(
                    %request_id,
                    %upstream_account_id,
                    error_category = error.diagnostic_category(),
                    "failed to release inconclusive upstream probe"
                );
            }
        }
        UpstreamAttemptTerminal::Failed {
            kind,
            reason,
            failure_stage,
        } => {
            let preparation_timeout =
                kind == UpstreamFailureKind::Connection && failure_stage == "preparation_timeout";
            let diagnostic_kind = if preparation_timeout {
                "preparation"
            } else {
                kind.as_str()
            };
            // A nested submission can lose the diagnostic during queue drain.
            if let Err(error) = state
                .routing_persistence_db
                .record_upstream_transport_diagnostic(crate::db::UpstreamTransportDiagnostic {
                    request_id,
                    route_id,
                    upstream_account_id,
                    credential_generation,
                    transport_revision,
                    failure_kind: diagnostic_kind,
                    failure_stage,
                    gateway_pod: &gateway_identity.pod,
                    gateway_node: gateway_identity.node.as_deref(),
                    failure_domain: &gateway_identity.failure_domain,
                })
                .await
            {
                state.routing_persistence.record_failure_gap();
                tracing::warn!(%request_id, %upstream_account_id, error_category=error.diagnostic_category(), stage="transport_diagnostic_persist", "failed to persist upstream transport diagnostic");
            }
            let failure_stage = if preparation_timeout {
                "dns"
            } else {
                failure_stage
            };
            // A shared recovery request never owns the heartbeat lease. Its
            // connection/stream failure must not cancel the primary probe or
            // overwrite a concurrent success. A complete 429 is different:
            // it is authoritative capacity evidence and may fence the epoch
            // with the provider's bounded reset deadline.
            if lease_token.is_some()
                && !owns_probe_lease
                && !matches!(
                    kind,
                    UpstreamFailureKind::RateLimited
                        | UpstreamFailureKind::RateLimitedUntil { .. }
                        | UpstreamFailureKind::Authentication
                )
            {
                return;
            }
            tracing::info!(
                %request_id,
                %upstream_account_id,
                failure_kind = kind.as_str(),
                ?reason,
                failure_stage,
                "customer request outcome is not an account health sample"
            );
        }
    }
}
