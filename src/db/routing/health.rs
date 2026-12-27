use sqlx::{Any, Row, Transaction};
use uuid::Uuid;

use super::super::{AppError, Database, unix_millis};

pub(crate) struct UpstreamTransportDiagnostic<'a> {
    pub request_id: Uuid,
    pub route_id: Uuid,
    pub upstream_account_id: Uuid,
    pub credential_generation: i64,
    pub transport_revision: i64,
    pub failure_kind: &'a str,
    pub failure_stage: &'a str,
    pub gateway_pod: &'a str,
    pub gateway_node: Option<&'a str>,
    pub failure_domain: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UpstreamFailureKind {
    RateLimited,
    RateLimitedUntil { until: i64, exhausted: bool },
    Unavailable,
    Authentication,
    InvalidResponse,
    Connection,
}

/// Exact health row observed before a supplier quota read.  Recovery must
/// match both fields so a concurrent 429 wins even when two updates share the
/// same millisecond timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QuotaRecoveryFence {
    pub(crate) consecutive_failures: i64,
    pub(crate) updated_at: i64,
}

impl UpstreamFailureKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RateLimited => "rate_limited",
            Self::RateLimitedUntil {
                exhausted: true, ..
            } => "quota_exhausted",
            Self::RateLimitedUntil {
                exhausted: false, ..
            } => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::Authentication => "authentication",
            Self::InvalidResponse => "invalid_response",
            Self::Connection => "connection",
        }
    }
}

impl Database {
    pub(crate) async fn record_upstream_transport_diagnostic(
        &self,
        diagnostic: UpstreamTransportDiagnostic<'_>,
    ) -> Result<(), AppError> {
        let now = unix_millis();
        sqlx::query(
            "INSERT INTO request_upstream_transport_diagnostics (
                 request_id, route_id, upstream_account_id,
                 credential_generation, transport_revision, failure_kind,
                 failure_stage, gateway_pod, gateway_node, failure_domain,
                 observed_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             ON CONFLICT (request_id, route_id, upstream_account_id) DO UPDATE SET
                 credential_generation = excluded.credential_generation,
                 transport_revision = excluded.transport_revision,
                 failure_kind = excluded.failure_kind,
                 failure_stage = excluded.failure_stage,
                 gateway_pod = excluded.gateway_pod,
                 gateway_node = excluded.gateway_node,
                 failure_domain = excluded.failure_domain,
                 observed_at = excluded.observed_at",
        )
        .bind(diagnostic.request_id.to_string())
        .bind(diagnostic.route_id.to_string())
        .bind(diagnostic.upstream_account_id.to_string())
        .bind(diagnostic.credential_generation)
        .bind(diagnostic.transport_revision)
        .bind(diagnostic.failure_kind)
        .bind(diagnostic.failure_stage)
        .bind(diagnostic.gateway_pod)
        .bind(diagnostic.gateway_node)
        .bind(diagnostic.failure_domain)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn request_upstream_transport_diagnostics(
        &self,
        request_id: Uuid,
    ) -> Result<Vec<crate::model::RequestTransportDiagnosticView>, AppError> {
        if let Some(client) = self.history_reader().await? {
            let Some(snapshot) = client
                .request_snapshot(
                    crate::request_history::HistoryScope::GlobalOperator,
                    request_id,
                )
                .await?
            else {
                return Ok(Vec::new());
            };
            return serde_json::from_value(snapshot.read_model["transport_diagnostics"].clone())
                .map_err(|_| AppError::internal("history_transport_fields_missing"));
        }
        self.source_request_upstream_transport_diagnostics(request_id)
            .await
    }

    pub(crate) async fn source_request_upstream_transport_diagnostics(
        &self,
        request_id: Uuid,
    ) -> Result<Vec<crate::model::RequestTransportDiagnosticView>, AppError> {
        let rows = sqlx::query(
            "SELECT route_id, upstream_account_id, credential_generation,
                    transport_revision, failure_kind, failure_stage,
                    gateway_pod, gateway_node, failure_domain, observed_at
               FROM request_upstream_transport_diagnostics
              WHERE request_id = $1
              ORDER BY observed_at, route_id, upstream_account_id",
        )
        .bind(request_id.to_string())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(crate::model::RequestTransportDiagnosticView {
                    route_id: Uuid::parse_str(&row.try_get::<String, _>("route_id")?).map_err(
                        |_| AppError::storage("transport_diagnostic_route_is_malformed"),
                    )?,
                    upstream_account_id: Uuid::parse_str(
                        &row.try_get::<String, _>("upstream_account_id")?,
                    )
                    .map_err(|_| AppError::storage("transport_diagnostic_account_is_malformed"))?,
                    credential_generation: row.try_get("credential_generation")?,
                    transport_revision: row.try_get("transport_revision")?,
                    failure_kind: row.try_get("failure_kind")?,
                    failure_stage: row.try_get("failure_stage")?,
                    gateway_pod: row.try_get("gateway_pod")?,
                    gateway_node: row.try_get("gateway_node")?,
                    failure_domain: row.try_get("failure_domain")?,
                    observed_at: row.try_get("observed_at")?,
                })
            })
            .collect()
    }

    pub(crate) async fn history_transport_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        request_id: Uuid,
    ) -> Result<Vec<crate::model::RequestTransportDiagnosticView>, AppError> {
        let rows = sqlx::query(
            "SELECT route_id, upstream_account_id, credential_generation,
                    transport_revision, failure_kind, failure_stage,
                    gateway_pod, gateway_node, failure_domain, observed_at
               FROM request_upstream_transport_diagnostics
              WHERE request_id = $1
              ORDER BY observed_at, route_id, upstream_account_id",
        )
        .bind(request_id.to_string())
        .fetch_all(&mut **transaction)
        .await?;
        Self::history_transport_from_rows(&rows)
    }

    pub(crate) fn history_transport_from_rows(
        rows: &[sqlx::any::AnyRow],
    ) -> Result<Vec<crate::model::RequestTransportDiagnosticView>, AppError> {
        rows.iter()
            .map(|row| {
                Ok(crate::model::RequestTransportDiagnosticView {
                    route_id: Uuid::parse_str(&row.try_get::<String, _>("route_id")?).map_err(
                        |_| AppError::storage("transport_diagnostic_route_is_malformed"),
                    )?,
                    upstream_account_id: Uuid::parse_str(
                        &row.try_get::<String, _>("upstream_account_id")?,
                    )
                    .map_err(|_| AppError::storage("transport_diagnostic_account_is_malformed"))?,
                    credential_generation: row.try_get("credential_generation")?,
                    transport_revision: row.try_get("transport_revision")?,
                    failure_kind: row.try_get("failure_kind")?,
                    failure_stage: row.try_get("failure_stage")?,
                    gateway_pod: row.try_get("gateway_pod")?,
                    gateway_node: row.try_get("gateway_node")?,
                    failure_domain: row.try_get("failure_domain")?,
                    observed_at: row.try_get("observed_at")?,
                })
            })
            .collect()
    }

    pub(crate) async fn upstream_quota_recovery_fence(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
    ) -> Result<Option<QuotaRecoveryFence>, AppError> {
        let now = unix_millis();
        let row = sqlx::query(
            "SELECT health.consecutive_failures, health.updated_at
               FROM upstream_accounts account
               JOIN upstream_account_health health
                 ON health.upstream_account_id = account.id
                AND health.credential_generation = $2
                AND health.transport_revision = $3
              WHERE account.id = $1
                AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3
                AND health.last_failure_kind = 'quota_exhausted'
                AND health.probe_lease_until <= $4",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(QuotaRecoveryFence {
                consecutive_failures: row.try_get("consecutive_failures")?,
                updated_at: row.try_get("updated_at")?,
            })
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Database {
        /// Seed one existing failure without running an admission or retry policy.
        pub(crate) async fn seed_upstream_account_health(
            &self,
            account: Uuid,
            generation: i64,
            kind: UpstreamFailureKind,
        ) -> Result<(), AppError> {
            let now = unix_millis();
            let until = match kind {
                UpstreamFailureKind::RateLimitedUntil { until, .. } => until,
                _ => now + 60_000,
            };
            let seeded = sqlx::query(
                "INSERT INTO upstream_account_health (
                     upstream_account_id, credential_generation, transport_revision,
                     consecutive_failures, cooldown_until, last_failure_kind, updated_at
                 )
                 SELECT id, credential_generation, updated_at, 1, $3, $4, $5
                   FROM upstream_accounts WHERE id = $1 AND credential_generation = $2",
            )
            .bind(account.to_string())
            .bind(generation)
            .bind(until)
            .bind(kind.as_str())
            .bind(now)
            .execute(&self.pool)
            .await?;
            assert_eq!(seeded.rows_affected(), 1);
            Ok(())
        }

        pub(crate) async fn account_health_row_for_test(
            &self,
            account: Uuid,
        ) -> Option<sqlx::any::AnyRow> {
            sqlx::query(
                "SELECT a.tenant_id, h.credential_generation, h.consecutive_failures,
                        h.cooldown_until, h.probe_lease_until, h.last_failure_kind, h.updated_at
                   FROM upstream_account_health h
                   JOIN upstream_accounts a ON a.id = h.upstream_account_id
                  WHERE h.upstream_account_id = $1",
            )
            .bind(account.to_string())
            .fetch_optional(&self.pool)
            .await
            .unwrap()
        }
    }

    async fn fixture() -> (tempfile::TempDir, Database, Uuid) {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("upstream-health.db").display()
        );
        let database = Database::connect(&database_url).await.unwrap();
        database.migrate().await.unwrap();
        let account_id = Uuid::now_v7();
        let now = unix_millis();
        sqlx::query(
            "INSERT INTO upstream_accounts (
                 id, tenant_id, name, driver, auth_kind, config_json, status,
                 credential_generation, created_at, updated_at
             ) VALUES ($1, $2, 'health-test', 'http-json', 'none', '{}', 'active', 1, $3, $3)",
        )
        .bind(account_id.to_string())
        .bind(Uuid::now_v7().to_string())
        .bind(now)
        .execute(&database.pool)
        .await
        .unwrap();
        (directory, database, account_id)
    }

    async fn transport_revision(database: &Database, account_id: Uuid) -> i64 {
        sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
            .bind(account_id.to_string())
            .fetch_one(&database.pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn transport_diagnostics_preserve_failure_stage_and_gateway_identity() {
        let (_directory, database, account_id) = fixture().await;
        let request_id = Uuid::now_v7();
        let route_id = Uuid::now_v7();
        database
            .record_upstream_transport_diagnostic(UpstreamTransportDiagnostic {
                request_id,
                route_id,
                upstream_account_id: account_id,
                credential_generation: 1,
                transport_revision: transport_revision(&database, account_id).await,
                failure_kind: "connection",
                failure_stage: "proxy_connect",
                gateway_pod: "gateway-a",
                gateway_node: Some("node-a"),
                failure_domain: "node-a",
            })
            .await
            .unwrap();
        let diagnostics = database
            .request_upstream_transport_diagnostics(request_id)
            .await
            .unwrap();
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].route_id, route_id);
        assert_eq!(diagnostics[0].failure_stage, "proxy_connect");
        assert_eq!(diagnostics[0].gateway_pod, "gateway-a");
        assert_eq!(diagnostics[0].gateway_node.as_deref(), Some("node-a"));
        assert_eq!(diagnostics[0].failure_domain, "node-a");
    }
}
