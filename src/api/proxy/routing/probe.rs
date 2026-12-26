use super::*;
#[cfg(test)]
mod observation_tests;
use crate::{api::proxy::persistence::Persistence, metrics::UpstreamHealthReason};
use std::sync::{Arc, OnceLock};

// Pool checkout and the write run off the request path. Give the diagnostic
// the same bounded window as the terminal job, including a cold connection.
const ROUTING_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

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
mod preparation_diagnostic_tests {
    use super::*;

    #[tokio::test]
    async fn preparation_failure_is_durable_without_account_health_mutation() {
        let (state, _directory) = crate::api::tests::test_state().await;
        let request_id = Uuid::now_v7();
        let route_id = Uuid::now_v7();
        let account_id = Uuid::now_v7();
        UpstreamAttemptGuard::new(&state, request_id, route_id, account_id, 7, 42)
            .record_preparation_failure("dns_timeout");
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

/// Customer traffic can publish one transport diagnostic, never a health transition.
#[must_use]
pub(crate) struct UpstreamAttemptGuard {
    writer: Option<(Arc<Persistence>, crate::db::Database)>,
    request_id: Uuid,
    route_id: Uuid,
    upstream_account_id: Uuid,
    credential_generation: i64,
    transport_revision: i64,
}

impl UpstreamAttemptGuard {
    pub(crate) fn new(
        state: &AppState,
        request_id: Uuid,
        route_id: Uuid,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
    ) -> Self {
        Self {
            writer: Some((
                state.routing_persistence.clone(),
                state.routing_persistence_db.clone(),
            )),
            request_id,
            route_id,
            upstream_account_id,
            credential_generation,
            transport_revision,
        }
    }

    pub(crate) const fn route_assignment(&self) -> (Uuid, Uuid) {
        (self.route_id, self.upstream_account_id)
    }

    pub(crate) const fn route_epoch(&self) -> (i64, i64) {
        (self.credential_generation, self.transport_revision)
    }

    pub(super) fn record_preparation_failure(mut self, stage: &'static str) {
        self.record_failure("preparation", stage, None);
    }

    pub(crate) fn complete(&mut self, terminal: UpstreamAttemptTerminal) {
        match terminal {
            UpstreamAttemptTerminal::Failed {
                kind,
                reason,
                failure_stage,
            } => {
                self.record_failure(kind.as_str(), failure_stage, Some(reason));
            }
            UpstreamAttemptTerminal::Succeeded | UpstreamAttemptTerminal::Inconclusive => {
                self.writer = None;
            }
        }
    }

    fn record_failure(
        &mut self,
        failure_kind: &'static str,
        failure_stage: &'static str,
        reason: Option<UpstreamHealthReason>,
    ) {
        let Some((queue, database)) = self.writer.take() else {
            return;
        };
        let identity = gateway_failure_domain_identity();
        let request_id = self.request_id;
        let diagnostic = crate::db::UpstreamTransportDiagnostic {
            request_id,
            route_id: self.route_id,
            upstream_account_id: self.upstream_account_id,
            credential_generation: self.credential_generation,
            transport_revision: self.transport_revision,
            failure_kind,
            failure_stage,
            gateway_pod: &identity.pod,
            gateway_node: identity.node.as_deref(),
            failure_domain: &identity.failure_domain,
        };
        queue.submit(4096, async move {
            tokio::time::timeout(
                ROUTING_WRITE_TIMEOUT,
                database.record_upstream_transport_diagnostic(diagnostic),
            )
            .await
            .map_err(|_| AppError::internal("routing_completion_timeout"))
            .and_then(|result| result)
            .inspect_err(|error| {
                tracing::warn!(%request_id, ?reason, error_category = error.diagnostic_category(),
                    "upstream transport observation could not be persisted");
            })
        });
    }
}
