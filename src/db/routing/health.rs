use sqlx::{Any, Row, Transaction};
use uuid::Uuid;

use super::super::{AppError, Database, unix_millis};
use crate::config::UpstreamHealthConfig;

mod delivery;
mod strategy;

#[cfg(test)]
const CONNECTION_FAILURE_DOMAIN_WINDOW_MILLIS: i64 = 60_000;
#[cfg(test)]
const CONNECTION_FAILURE_GLOBAL_DOMAIN_THRESHOLD: i64 = 2;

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

#[cfg(test)]
pub(crate) struct AdmittedConnectionFailure<'a> {
    pub request_id: Uuid,
    pub upstream_account_id: Uuid,
    pub credential_generation: i64,
    pub transport_revision: i64,
    pub failure_epoch: Uuid,
    pub failure_stage: &'a str,
    pub gateway_pod: &'a str,
    pub gateway_node: Option<&'a str>,
    pub failure_domain: &'a str,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ConnectionFailureDomainResult {
    pub distinct_failure_domains: i64,
    pub global_breaker_opened: bool,
}

pub(crate) use strategy::TransientHealthSignal;

#[cfg(test)]
mod quota_tests;

pub(crate) fn upstream_probe_heartbeat_interval(
    health: UpstreamHealthConfig,
) -> std::time::Duration {
    std::time::Duration::from_millis(health.probe_heartbeat_millis.unsigned_abs())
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UpstreamAttemptAdmission {
    /// Customer forwarding does not participate in circuit-breaker leases.
    /// Its outcome is published by the existing background observer.
    Observed,
    Healthy {
        /// Database-backed health epoch shared by every request admitted in
        /// the same healthy cohort. Success rotates it; only the first
        /// transient failure holding the current epoch can open the breaker.
        failure_epoch: Uuid,
    },
    Probe {
        lease_token: Uuid,
    },
    SharedProbe {
        lease_token: Uuid,
    },
    Unavailable {
        cooldown_until: i64,
        probe_lease_until: i64,
        shared_probe_eligible: bool,
        transient_wait_eligible: bool,
    },
}

/// Exact health row observed before a supplier quota read.  Recovery must
/// match both fields so a concurrent 429 wins even when two updates share the
/// same millisecond timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QuotaRecoveryFence {
    pub(crate) consecutive_failures: i64,
    pub(crate) updated_at: i64,
}

impl UpstreamAttemptAdmission {
    #[cfg(test)]
    pub(crate) const fn is_unavailable(self) -> bool {
        matches!(self, Self::Unavailable { .. })
    }

    #[cfg(test)]
    pub(crate) const fn is_healthy(self) -> bool {
        matches!(self, Self::Healthy { .. })
    }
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

    #[cfg(test)]
    fn base_cooldown_millis(self, health: UpstreamHealthConfig) -> i64 {
        match self {
            Self::RateLimited | Self::RateLimitedUntil { .. } => {
                health.rate_limited_cooldown_millis
            }
            Self::Unavailable | Self::Authentication => health.unavailable_cooldown_millis,
            Self::InvalidResponse => health.invalid_response_cooldown_millis,
            Self::Connection => health.connection_cooldown_millis,
        }
    }

    #[cfg(test)]
    fn explicit_deadline(self, now: i64, health: UpstreamHealthConfig) -> i64 {
        match self {
            Self::RateLimitedUntil { until, .. } => until
                .max(now.saturating_add(health.rate_limited_cooldown_millis))
                .min(now.saturating_add(7 * 24 * 60 * 60 * 1_000)),
            _ => 0,
        }
    }
}

impl Database {
    /// A pre-v108 runtime can still insert a health row with the migration's
    /// revision-0 sentinel during the first rolling phase. Adopt only hard or
    /// non-connection evidence into the current account revision. Legacy
    /// connection failures are deliberately not adopted because one old pod
    /// cannot establish the required cross-domain quorum.
    pub(super) async fn adopt_legacy_health_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
    ) -> Result<bool, AppError> {
        let result = sqlx::query(
            "UPDATE upstream_account_health
                SET transport_revision = $3
              WHERE upstream_account_id = $1
                AND credential_generation = $2
                AND transport_revision = 0
                AND last_failure_kind <> 'connection'
                AND EXISTS (
                    SELECT 1 FROM upstream_accounts account
                     WHERE account.id = upstream_account_health.upstream_account_id
                       AND account.status = 'active'
                       AND account.credential_generation = $2
                       AND account.updated_at = $3
                )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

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

    /// Connection failures are local transport evidence until two independent
    /// gateway failure domains observe the same account transport revision in
    /// a bounded window. The existing healthy-admission epoch remains the
    /// global cohort fence, so concurrent failures can open the breaker only
    /// once after the cross-domain threshold is met.
    #[cfg(test)]
    pub(crate) async fn record_admitted_connection_failure_by_domain(
        &self,
        failure: AdmittedConnectionFailure<'_>,
        health: UpstreamHealthConfig,
    ) -> Result<ConnectionFailureDomainResult, AppError> {
        let now = unix_millis();
        let window_start = now.saturating_sub(CONNECTION_FAILURE_DOMAIN_WINDOW_MILLIS);
        let mut transaction = self.begin_write_transaction().await?;
        // Serialize failure-domain observations through the admitted cohort
        // row. A half-open connection failure converts its exact lease into a
        // fresh healthy epoch, so one domain cannot extend the old global
        // cooldown by itself. Without this lock, two domains inserting
        // different keys could each observe only itself and miss the threshold.
        // The token/revision fence also makes stale terminals harmless.
        let cohort = sqlx::query(
            "UPDATE upstream_account_health
                SET consecutive_failures = 0,
                    cooldown_until = CASE WHEN consecutive_failures > 0 THEN 0 ELSE cooldown_until END,
                    probe_lease_until = CASE WHEN consecutive_failures > 0 THEN 0 ELSE probe_lease_until END,
                    last_failure_kind = CASE WHEN consecutive_failures > 0 THEN '' ELSE last_failure_kind END,
                    updated_at = CASE WHEN consecutive_failures > 0 THEN $5 ELSE updated_at END
              WHERE upstream_account_id = $1
                AND credential_generation = $2
                AND transport_revision = $4
                AND probe_lease_token = $3
                AND EXISTS (
                    SELECT 1 FROM upstream_accounts account
                     WHERE account.id = upstream_account_health.upstream_account_id
                       AND account.status = 'active'
                       AND account.credential_generation = $2
                       AND account.updated_at = $4
                )",
        )
        .bind(failure.upstream_account_id.to_string())
        .bind(failure.credential_generation)
        .bind(failure.failure_epoch.to_string())
        .bind(failure.transport_revision)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if cohort.rows_affected() == 0 {
            transaction.commit().await?;
            return Ok(ConnectionFailureDomainResult::default());
        }
        // Domain evidence is retained across successful requests and cleaned
        // only on the next connection failure. This removes a write from the
        // success hot path while keeping the bounded window/revision/epoch
        // contract exact for both databases.
        sqlx::query(
            "DELETE FROM upstream_connection_failure_domains
              WHERE upstream_account_id = $1
                AND (
                    credential_generation <> $2
                    OR transport_revision <> $3
                    OR last_failure_at < $4
                )",
        )
        .bind(failure.upstream_account_id.to_string())
        .bind(failure.credential_generation)
        .bind(failure.transport_revision)
        .bind(window_start)
        .execute(&mut *transaction)
        .await?;
        let observed = sqlx::query(
            "INSERT INTO upstream_connection_failure_domains (
                 upstream_account_id, credential_generation, transport_revision,
                 failure_domain, last_failure_epoch, last_request_id,
                 failure_stage, gateway_pod, gateway_node, first_failure_at,
                 last_failure_at
             ) SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10
               FROM upstream_accounts account
              WHERE account.id = $1 AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3
             ON CONFLICT (
                 upstream_account_id, credential_generation,
                 transport_revision, failure_domain
             ) DO UPDATE SET
                 last_failure_epoch = excluded.last_failure_epoch,
                 last_request_id = excluded.last_request_id,
                 failure_stage = excluded.failure_stage,
                 gateway_pod = excluded.gateway_pod,
                 gateway_node = excluded.gateway_node,
                 first_failure_at = CASE
                     WHEN upstream_connection_failure_domains.last_failure_at < $11
                         THEN excluded.first_failure_at
                     ELSE upstream_connection_failure_domains.first_failure_at
                 END,
                 last_failure_at = excluded.last_failure_at
             WHERE EXISTS (
                 SELECT 1 FROM upstream_accounts account
                  WHERE account.id = upstream_connection_failure_domains.upstream_account_id
                    AND account.status = 'active'
                    AND account.credential_generation = excluded.credential_generation
                    AND account.updated_at = excluded.transport_revision
             )",
        )
        .bind(failure.upstream_account_id.to_string())
        .bind(failure.credential_generation)
        .bind(failure.transport_revision)
        .bind(failure.failure_domain)
        .bind(failure.failure_epoch.to_string())
        .bind(failure.request_id.to_string())
        .bind(failure.failure_stage)
        .bind(failure.gateway_pod)
        .bind(failure.gateway_node)
        .bind(now)
        .bind(window_start)
        .execute(&mut *transaction)
        .await?;
        if observed.rows_affected() == 0 {
            transaction.commit().await?;
            return Ok(ConnectionFailureDomainResult::default());
        }
        let distinct_failure_domains: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
               FROM upstream_connection_failure_domains domains
               JOIN upstream_accounts account ON account.id = domains.upstream_account_id
              WHERE domains.upstream_account_id = $1
                AND domains.credential_generation = $2
                AND domains.transport_revision = $3
                AND domains.last_failure_at >= $4
                AND domains.last_failure_epoch = $5
                AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3",
        )
        .bind(failure.upstream_account_id.to_string())
        .bind(failure.credential_generation)
        .bind(failure.transport_revision)
        .bind(window_start)
        .bind(failure.failure_epoch.to_string())
        .fetch_one(&mut *transaction)
        .await?;
        let global_breaker_opened = if health.failure_domain_enforcement_enabled
            && distinct_failure_domains >= CONNECTION_FAILURE_GLOBAL_DOMAIN_THRESHOLD
        {
            let cooldown_until =
                now.saturating_add(UpstreamFailureKind::Connection.base_cooldown_millis(health));
            sqlx::query(
                "UPDATE upstream_account_health SET
                     consecutive_failures = 1,
                     cooldown_until = $1,
                     probe_lease_until = 0,
                     last_failure_kind = 'connection',
                     updated_at = $2
                 WHERE upstream_account_id = $3
                   AND credential_generation = $4
                   AND transport_revision = $6
                   AND consecutive_failures = 0
                   AND probe_lease_token = $5
                   AND EXISTS (
                     SELECT 1 FROM upstream_accounts account
                      WHERE account.id = upstream_account_health.upstream_account_id
                        AND account.status = 'active'
                        AND account.credential_generation = $4
                        AND account.updated_at = $6
                   )",
            )
            .bind(cooldown_until)
            .bind(now)
            .bind(failure.upstream_account_id.to_string())
            .bind(failure.credential_generation)
            .bind(failure.failure_epoch.to_string())
            .bind(failure.transport_revision)
            .execute(&mut *transaction)
            .await?
            .rows_affected()
                == 1
        } else {
            false
        };
        transaction.commit().await?;
        Ok(ConnectionFailureDomainResult {
            distinct_failure_domains,
            global_breaker_opened,
        })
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
                .map_err(|_| AppError::internal("history_transport_projection_missing"));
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

    /// Ensures healthy state has a cross-process epoch without adding schema.
    /// The existing probe token column is otherwise unused while failures are
    /// zero. Concurrent replicas either install one epoch or observe the same
    /// winner; a raced failure makes the final SELECT return no healthy epoch.
    pub(super) async fn ensure_healthy_admission_epoch(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        now: i64,
        health: UpstreamHealthConfig,
    ) -> Result<Option<Uuid>, AppError> {
        let proposed = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO upstream_account_health (
                 upstream_account_id, consecutive_failures, cooldown_until,
                 probe_lease_until, probe_lease_token, credential_generation,
                 transport_revision, last_failure_kind, updated_at
             ) SELECT $1, 0, 0, 0, $4, $2, $3, '', $5
               FROM upstream_accounts account
              WHERE account.id = $1 AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3
             ON CONFLICT (upstream_account_id) DO UPDATE SET
                 consecutive_failures = 0, cooldown_until = 0,
                 probe_lease_until = 0,
                 probe_lease_token = CASE
                     WHEN upstream_account_health.credential_generation <> excluded.credential_generation
                          OR upstream_account_health.transport_revision <> excluded.transport_revision
                          OR upstream_account_health.probe_lease_token = ''
                         THEN excluded.probe_lease_token
                     ELSE upstream_account_health.probe_lease_token
                 END,
                 credential_generation = excluded.credential_generation,
                 transport_revision = excluded.transport_revision,
                 last_failure_kind = '',
                 updated_at = CASE
                     WHEN upstream_account_health.credential_generation <> excluded.credential_generation
                          OR upstream_account_health.transport_revision <> excluded.transport_revision
                          OR upstream_account_health.probe_lease_token = ''
                         THEN excluded.updated_at
                     ELSE upstream_account_health.updated_at
                 END
             WHERE EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = excluded.credential_generation
                   AND account.updated_at = excluded.transport_revision
             )
               AND (
                 upstream_account_health.credential_generation < excluded.credential_generation
                 OR upstream_account_health.transport_revision <> excluded.transport_revision
                 OR (
                   upstream_account_health.credential_generation = excluded.credential_generation
                   AND upstream_account_health.consecutive_failures = 0
                 )
                 OR ($6 = 0 AND upstream_account_health.last_failure_kind = 'connection')
               )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(proposed.to_string())
        .bind(now)
        .bind(i64::from(health.failure_domain_enforcement_enabled))
        .execute(&self.pool)
        .await?;
        let token: Option<String> = sqlx::query_scalar(
            "SELECT health.probe_lease_token
               FROM upstream_account_health health
               JOIN upstream_accounts account ON account.id = health.upstream_account_id
              WHERE health.upstream_account_id = $1
                AND health.credential_generation = $2
                AND health.transport_revision = $3
                AND health.consecutive_failures = 0
                AND health.probe_lease_token <> ''
                AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .fetch_optional(&self.pool)
        .await?;
        token
            .map(|token| {
                Uuid::parse_str(&token)
                    .map_err(|_| AppError::storage("healthy_admission_epoch_is_malformed"))
            })
            .transpose()
    }

    /// Observe current-generation routing suppression without claiming a probe
    /// lease or changing circuit-breaker state. A catalog GET cannot prove that
    /// generation requests have recovered their quota.
    #[cfg(test)]
    pub(crate) async fn upstream_manual_health_suppression(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        now: i64,
    ) -> Result<Option<(String, i64)>, AppError> {
        let row = sqlx::query(
            "SELECT health.last_failure_kind, health.cooldown_until, health.probe_lease_until
             FROM upstream_account_health health
             JOIN upstream_accounts account ON account.id = health.upstream_account_id
             WHERE account.id = $1 AND account.credential_generation = $2
               AND health.credential_generation = $2
               AND health.transport_revision = account.updated_at
               AND health.consecutive_failures > 0
               AND (health.cooldown_until > $3 OR health.probe_lease_until > $3)",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            let cooldown: i64 = row.try_get("cooldown_until")?;
            let lease: i64 = row.try_get("probe_lease_until")?;
            Ok((row.try_get("last_failure_kind")?, cooldown.max(lease)))
        })
        .transpose()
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

    /// Clears only the exact quota-exhaustion row captured before a conclusive,
    /// fresh supplier observation. A newer 429 or half-open probe changes the
    /// row and therefore wins over stale management evidence.
    #[cfg(test)]
    pub(crate) async fn recover_upstream_quota_from_observation(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        fence: QuotaRecoveryFence,
    ) -> Result<bool, AppError> {
        let result = sqlx::query(
            "DELETE FROM upstream_account_health
             WHERE upstream_account_id = $1
               AND credential_generation = $2
               AND transport_revision = $3
               AND last_failure_kind = 'quota_exhausted'
               AND consecutive_failures = $4
               AND updated_at = $5
               AND probe_lease_until <= $6
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $2
                   AND account.updated_at = $3
               )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(fence.consecutive_failures)
        .bind(fence.updated_at)
        .bind(unix_millis())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Returns true for healthy accounts. An account recovering from cooldown
    /// is admitted only when this caller atomically owns its short half-open
    /// probe lease, preventing a concurrent request wave from stampeding it.
    /// Test-only default-policy entry point. Runtime callers must supply the
    /// configured policy so a deployment can tune recovery pressure without
    /// changing account state.
    #[cfg(test)]
    pub(crate) async fn claim_upstream_account_attempt(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.claim_upstream_account_attempt_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            UpstreamHealthConfig::DEFAULT,
            None,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn claim_upstream_account_attempt_at_revision_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        health: UpstreamHealthConfig,
        failure_domain: Option<&str>,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        self.claim_upstream_attempt_inner(
            upstream_account_id,
            credential_generation,
            transport_revision,
            health,
            false,
            failure_domain,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn claim_upstream_account_attempt_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        health: UpstreamHealthConfig,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.claim_upstream_account_attempt_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            health,
            None,
        )
        .await
    }

    pub(crate) async fn claim_transient_recovery_attempt_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        health: UpstreamHealthConfig,
        failure_domain: Option<&str>,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        self.claim_upstream_attempt_inner(
            upstream_account_id,
            credential_generation,
            transport_revision,
            health,
            true,
            failure_domain,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn claim_transient_recovery_attempt(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        health: UpstreamHealthConfig,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.claim_transient_recovery_attempt_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
            health,
            None,
        )
        .await
    }

    async fn claim_upstream_attempt_inner(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        health: UpstreamHealthConfig,
        transient_only: bool,
        failure_domain: Option<&str>,
    ) -> Result<UpstreamAttemptAdmission, AppError> {
        let mut initialized_epoch = false;
        loop {
            let now = unix_millis();
            self.adopt_legacy_health_revision(
                upstream_account_id,
                credential_generation,
                transport_revision,
            )
            .await?;
            let row = sqlx::query(
            "SELECT health.consecutive_failures, health.cooldown_until, health.probe_lease_until,
                    health.last_failure_kind, health.updated_at,
                    domain_health.last_failure_at AS local_connection_failure_at
             FROM upstream_accounts account
             LEFT JOIN upstream_account_health health
              ON health.upstream_account_id = account.id
              AND health.credential_generation = $2
              AND health.transport_revision = $3
             LEFT JOIN upstream_connection_failure_domains domain_health
              ON domain_health.upstream_account_id = health.upstream_account_id
              AND domain_health.credential_generation = health.credential_generation
              AND domain_health.transport_revision = health.transport_revision
              AND domain_health.failure_domain = $4
             WHERE account.id = $1 AND account.status = 'active'
               AND account.credential_generation = $2
               AND account.updated_at = $3",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(failure_domain.unwrap_or(""))
            .fetch_optional(&self.pool)
            .await?;
            let Some(row) = row else {
                return Ok(UpstreamAttemptAdmission::Unavailable {
                    cooldown_until: 0,
                    probe_lease_until: 0,
                    shared_probe_eligible: false,
                    transient_wait_eligible: false,
                });
            };
            let consecutive_failures = row
                .try_get::<Option<i64>, _>("consecutive_failures")?
                .unwrap_or(0);
            if consecutive_failures == 0 {
                let local_cooldown_until = row
                    .try_get::<Option<i64>, _>("local_connection_failure_at")?
                    .map(|observed_at| {
                        observed_at.saturating_add(health.connection_cooldown_millis)
                    })
                    .unwrap_or(0);
                if health.failure_domain_enforcement_enabled && local_cooldown_until > now {
                    return Ok(UpstreamAttemptAdmission::Unavailable {
                        cooldown_until: local_cooldown_until,
                        probe_lease_until: 0,
                        shared_probe_eligible: false,
                        transient_wait_eligible: false,
                    });
                }
                if let Some(failure_epoch) = self
                    .ensure_healthy_admission_epoch(
                        upstream_account_id,
                        credential_generation,
                        transport_revision,
                        now,
                        health,
                    )
                    .await?
                {
                    return Ok(UpstreamAttemptAdmission::Healthy { failure_epoch });
                }
                if initialized_epoch {
                    return Ok(UpstreamAttemptAdmission::Unavailable {
                        cooldown_until: 0,
                        probe_lease_until: 0,
                        shared_probe_eligible: false,
                        transient_wait_eligible: true,
                    });
                }
                initialized_epoch = true;
                continue;
            }
            let cooldown_until: i64 = row.try_get("cooldown_until")?;
            let probe_lease_until: i64 = row.try_get("probe_lease_until")?;
            let last_failure_kind: String = row.try_get("last_failure_kind")?;
            if last_failure_kind == "connection" && !health.failure_domain_enforcement_enabled {
                if let Some(failure_epoch) = self
                    .ensure_healthy_admission_epoch(
                        upstream_account_id,
                        credential_generation,
                        transport_revision,
                        now,
                        health,
                    )
                    .await?
                {
                    return Ok(UpstreamAttemptAdmission::Healthy { failure_epoch });
                }
                initialized_epoch = true;
                continue;
            }
            let wait_eligible = matches!(last_failure_kind.as_str(), "connection" | "unavailable");
            if cooldown_until > now || probe_lease_until > now || (transient_only && !wait_eligible)
            {
                return Ok(UpstreamAttemptAdmission::Unavailable {
                    cooldown_until,
                    probe_lease_until,
                    shared_probe_eligible: last_failure_kind == "connection"
                        && cooldown_until <= now
                        && probe_lease_until > now,
                    transient_wait_eligible: wait_eligible,
                });
            }
            let lease_token = Uuid::now_v7();
            let result = sqlx::query(
                "UPDATE upstream_account_health
                 SET probe_lease_until = $1, probe_lease_token = $2, updated_at = $3
                 WHERE upstream_account_id = $4
                   AND consecutive_failures > 0
                   AND credential_generation = $5
                   AND transport_revision = $7
                   AND cooldown_until <= $3
                   AND probe_lease_until <= $3
                   AND ($6 = 0 OR last_failure_kind IN ('connection', 'unavailable'))
                   AND EXISTS (
                     SELECT 1 FROM upstream_accounts account
                     WHERE account.id = upstream_account_health.upstream_account_id
                       AND account.status = 'active'
                       AND account.credential_generation = $5
                       AND account.updated_at = $7
                   )",
            )
            .bind(now.saturating_add(health.probe_lease_millis))
            .bind(lease_token.to_string())
            .bind(now)
            .bind(upstream_account_id.to_string())
            .bind(credential_generation)
            .bind(i64::from(transient_only))
            .bind(transport_revision)
            .execute(&self.pool)
            .await?;
            return Ok(if result.rows_affected() == 1 {
                UpstreamAttemptAdmission::Probe { lease_token }
            } else {
                UpstreamAttemptAdmission::Unavailable {
                    cooldown_until,
                    probe_lease_until,
                    shared_probe_eligible: false,
                    transient_wait_eligible: wait_eligible,
                }
            });
        }
    }

    /// Join an already-active half-open lease epoch without taking ownership
    /// of its heartbeat. Callers must impose a small process-local concurrency
    /// bound and may use this only after all other authorized candidates have
    /// proved unsendable. The shared token fences every terminal transition:
    /// the first conclusive success or failure wins, while stale followers
    /// become harmless no-ops.
    pub(crate) async fn join_upstream_account_probe_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
    ) -> Result<Option<UpstreamAttemptAdmission>, AppError> {
        let now = unix_millis();
        let token: Option<String> = sqlx::query_scalar(
            "SELECT health.probe_lease_token
               FROM upstream_accounts account
               JOIN upstream_account_health health
                ON health.upstream_account_id = account.id
                AND health.credential_generation = $2
                AND health.transport_revision = $3
              WHERE account.id = $1
                AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $3
                AND health.consecutive_failures > 0
                AND health.last_failure_kind = 'connection'
                AND health.cooldown_until <= $4
                AND health.probe_lease_until > $4
                AND health.probe_lease_token <> ''",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        token
            .map(|token| {
                Uuid::parse_str(&token)
                    .map_err(|_| AppError::storage("upstream_probe_lease_token_is_malformed"))
                    .map(|lease_token| UpstreamAttemptAdmission::SharedProbe { lease_token })
            })
            .transpose()
    }

    #[cfg(test)]
    pub(crate) async fn join_upstream_account_probe(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
    ) -> Result<Option<UpstreamAttemptAdmission>, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.join_upstream_account_probe_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_failure(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        kind: UpstreamFailureKind,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_upstream_account_failure_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            kind,
            UpstreamHealthConfig::DEFAULT,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_failure_at_revision_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
    ) -> Result<bool, AppError> {
        self.record_upstream_account_failure_inner(
            upstream_account_id,
            credential_generation,
            transport_revision,
            kind,
            health,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_failure_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_upstream_account_failure_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            kind,
            health,
        )
        .await
    }

    /// Records a failure from an attempt admitted while the account was
    /// healthy. Concurrent requests may all have crossed admission before a
    /// shared proxy/network incident becomes visible. The admission fence
    /// makes that wave one failure episode instead of exponential backoff N
    /// times: after the first writer establishes health, its siblings are
    /// stale and become no-ops. A later half-open probe remains responsible
    /// for escalating a genuinely sustained failure.
    #[cfg(test)]
    pub(crate) async fn record_admitted_upstream_account_failure_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
        failure_epoch: Uuid,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let base = kind.base_cooldown_millis(health);
        let explicit_deadline = kind.explicit_deadline(now, health);
        let result = sqlx::query(
            "UPDATE upstream_account_health SET
                 consecutive_failures = 1,
                 cooldown_until = $1,
                 probe_lease_until = 0,
                 last_failure_kind = $2,
                 updated_at = $3
             WHERE upstream_account_id = $4
               AND credential_generation = $5
               AND transport_revision = $7
               AND consecutive_failures = 0
               AND probe_lease_token = $6
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $5
                   AND account.updated_at = $7
               )",
        )
        .bind(now.saturating_add(base).max(explicit_deadline))
        .bind(kind.as_str())
        .bind(now)
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(failure_epoch.to_string())
        .bind(transport_revision)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    #[cfg(test)]
    pub(crate) async fn record_admitted_upstream_account_failure(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
        failure_epoch: Uuid,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_admitted_upstream_account_failure_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
            kind,
            health,
            failure_epoch,
        )
        .await
    }

    #[cfg(test)]
    async fn record_upstream_account_failure_inner(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let base = kind.base_cooldown_millis(health);
        let explicit_deadline = kind.explicit_deadline(now, health);
        // The conflict predicate is shared by PostgreSQL and SQLite. It keeps
        // a statement that observed an old account generation from replacing
        // newer health, and lets the current half-open probe remain the sole
        // authority while its lease is active.
        let result = sqlx::query(
            "INSERT INTO upstream_account_health (
                 upstream_account_id, consecutive_failures, cooldown_until,
                 probe_lease_until, probe_lease_token, credential_generation,
                 transport_revision, last_failure_kind, updated_at
             ) SELECT $1, 1, $3, 0, '', $2, $4, $5, $6
               FROM upstream_accounts account
              WHERE account.id = $1 AND account.status = 'active'
                AND account.credential_generation = $2
                AND account.updated_at = $4
             ON CONFLICT (upstream_account_id) DO UPDATE SET
                 consecutive_failures = CASE
                     WHEN upstream_account_health.credential_generation = excluded.credential_generation
                          AND upstream_account_health.transport_revision = excluded.transport_revision
                         THEN upstream_account_health.consecutive_failures + 1
                     ELSE 1
                 END,
                 cooldown_until = CASE
                     WHEN $8 > 0 THEN CASE
                         WHEN upstream_account_health.credential_generation = excluded.credential_generation
                              AND upstream_account_health.transport_revision = excluded.transport_revision
                              AND upstream_account_health.cooldown_until > $8
                             THEN upstream_account_health.cooldown_until
                         ELSE $8
                     END
                     WHEN upstream_account_health.credential_generation = excluded.credential_generation
                          AND upstream_account_health.cooldown_until > excluded.updated_at
                         THEN upstream_account_health.cooldown_until
                     ELSE excluded.updated_at + CASE
                         WHEN upstream_account_health.credential_generation <> excluded.credential_generation
                              OR upstream_account_health.transport_revision <> excluded.transport_revision THEN $7
                         WHEN upstream_account_health.consecutive_failures >= 6 THEN $7 * 64
                         WHEN upstream_account_health.consecutive_failures = 5 THEN $7 * 32
                         WHEN upstream_account_health.consecutive_failures = 4 THEN $7 * 16
                         WHEN upstream_account_health.consecutive_failures = 3 THEN $7 * 8
                         WHEN upstream_account_health.consecutive_failures = 2 THEN $7 * 4
                         WHEN upstream_account_health.consecutive_failures = 1 THEN $7 * 2
                         ELSE $7
                     END
                 END,
                 probe_lease_until = 0,
                 probe_lease_token = '',
                 credential_generation = excluded.credential_generation,
                 transport_revision = excluded.transport_revision,
                 last_failure_kind = CASE
                     WHEN upstream_account_health.credential_generation = excluded.credential_generation
                          AND upstream_account_health.transport_revision = excluded.transport_revision
                          AND upstream_account_health.cooldown_until > excluded.updated_at
                          AND upstream_account_health.last_failure_kind IN ('quota_exhausted', 'rate_limited', 'authentication')
                          AND excluded.last_failure_kind IN ('connection', 'unavailable', 'invalid_response')
                         THEN upstream_account_health.last_failure_kind
                     ELSE excluded.last_failure_kind
                 END,
                 updated_at = excluded.updated_at
             WHERE EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = excluded.credential_generation
                   AND account.updated_at = excluded.transport_revision
             )
               AND (
                 upstream_account_health.credential_generation < excluded.credential_generation
                 OR upstream_account_health.transport_revision <> excluded.transport_revision
                 OR (
                   upstream_account_health.credential_generation = excluded.credential_generation
                   AND upstream_account_health.transport_revision = excluded.transport_revision
                   AND upstream_account_health.probe_lease_until <= excluded.updated_at
                 )
               )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(now.saturating_add(base).max(explicit_deadline))
        .bind(transport_revision)
        .bind(kind.as_str())
        .bind(now)
        .bind(base)
        .bind(explicit_deadline)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// A fully validated success may recover only the healthy cohort in which
    /// its request was admitted. The first transient failure retains that
    /// cohort's epoch, so a successful sibling can clear it immediately. The
    /// single compare-and-swap also prevents an older success from rotating a
    /// newer cohort's epoch and suppressing that cohort's genuine failure.
    /// Hard quota/authentication isolation and half-open probe leases remain
    /// separate authorities and are intentionally not touched.
    #[cfg(test)]
    pub(crate) async fn record_upstream_account_success_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        success_epoch: Uuid,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let next_epoch = Uuid::now_v7();
        let result = sqlx::query(
            "UPDATE upstream_account_health
             SET consecutive_failures = 0, cooldown_until = 0,
                 probe_lease_until = 0, probe_lease_token = $4,
                 last_failure_kind = '', updated_at = $5
             WHERE upstream_account_id = $1 AND credential_generation = $2
               AND transport_revision = $3
               AND probe_lease_token = $6
               AND (
                 (consecutive_failures = 0 AND last_failure_kind = '')
                 OR (
                   consecutive_failures > 0
                   AND last_failure_kind IN ('connection', 'unavailable', 'invalid_response')
                 )
               )
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $2
                   AND account.updated_at = $3
               )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(next_epoch.to_string())
        .bind(now)
        .bind(success_epoch.to_string())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_success(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        success_epoch: Uuid,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_upstream_account_success_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
            success_epoch,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_probe_failure(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        lease_token: Uuid,
        kind: UpstreamFailureKind,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_upstream_account_probe_failure_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            lease_token,
            kind,
            UpstreamHealthConfig::DEFAULT,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_probe_failure_at_revision_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        lease_token: Uuid,
        kind: UpstreamFailureKind,
        health: UpstreamHealthConfig,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let base = kind.base_cooldown_millis(health);
        let explicit_deadline = kind.explicit_deadline(now, health);
        let result = sqlx::query(
            "UPDATE upstream_account_health SET
                 consecutive_failures = consecutive_failures + 1,
                 cooldown_until = CASE WHEN $7 > 0 THEN $7 ELSE $1 + CASE
                     WHEN consecutive_failures >= 6 THEN $2 * 64
                     WHEN consecutive_failures = 5 THEN $2 * 32
                     WHEN consecutive_failures = 4 THEN $2 * 16
                     WHEN consecutive_failures = 3 THEN $2 * 8
                     WHEN consecutive_failures = 2 THEN $2 * 4
                     WHEN consecutive_failures = 1 THEN $2 * 2
                     ELSE $2
                 END END,
                 probe_lease_until = 0,
                 probe_lease_token = '',
                 last_failure_kind = $3,
                 updated_at = $1
             WHERE upstream_account_id = $4 AND credential_generation = $5
               AND transport_revision = $8
               AND probe_lease_token = $6
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $5
                   AND account.updated_at = $8
               )",
        )
        .bind(now)
        .bind(base)
        .bind(kind.as_str())
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(lease_token.to_string())
        .bind(explicit_deadline)
        .bind(transport_revision)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn record_upstream_account_probe_success_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        lease_token: Uuid,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let next_epoch = Uuid::now_v7();
        let result = sqlx::query(
            "UPDATE upstream_account_health
             SET consecutive_failures = 0, cooldown_until = 0,
                 probe_lease_until = 0, probe_lease_token = $5,
                 last_failure_kind = '', updated_at = $6
             WHERE upstream_account_id = $1 AND credential_generation = $2
               AND transport_revision = $3
               AND probe_lease_token = $4
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $2
                   AND account.updated_at = $3
               )",
        )
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(lease_token.to_string())
        .bind(next_epoch.to_string())
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    #[cfg(test)]
    pub(crate) async fn record_upstream_account_probe_success(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        lease_token: Uuid,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.record_upstream_account_probe_success_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
            lease_token,
        )
        .await
    }

    pub(crate) async fn release_upstream_account_probe_at_revision(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        lease_token: Uuid,
    ) -> Result<bool, AppError> {
        let result = sqlx::query(
            "UPDATE upstream_account_health
             SET probe_lease_until = 0, probe_lease_token = '', updated_at = $1
             WHERE upstream_account_id = $2 AND credential_generation = $3
               AND transport_revision = $4
               AND probe_lease_token = $5
               AND consecutive_failures > 0 AND probe_lease_until > $1
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $3
                   AND account.updated_at = $4
               )",
        )
        .bind(unix_millis())
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(lease_token.to_string())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    #[cfg(test)]
    pub(crate) async fn release_upstream_account_probe(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        lease_token: Uuid,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.release_upstream_account_probe_at_revision(
            upstream_account_id,
            credential_generation,
            transport_revision,
            lease_token,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn renew_upstream_account_probe(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        lease_token: Uuid,
    ) -> Result<bool, AppError> {
        let transport_revision: i64 =
            sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id = $1")
                .bind(upstream_account_id.to_string())
                .fetch_one(&self.pool)
                .await?;
        self.renew_upstream_account_probe_at_revision_with_health_config(
            upstream_account_id,
            credential_generation,
            transport_revision,
            lease_token,
            UpstreamHealthConfig::DEFAULT,
        )
        .await
    }

    pub(crate) async fn renew_upstream_account_probe_at_revision_with_health_config(
        &self,
        upstream_account_id: Uuid,
        credential_generation: i64,
        transport_revision: i64,
        lease_token: Uuid,
        health: UpstreamHealthConfig,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let result = sqlx::query(
            "UPDATE upstream_account_health SET probe_lease_until = $1, updated_at = $2
             WHERE upstream_account_id = $3 AND credential_generation = $4
               AND transport_revision = $5
               AND probe_lease_token = $6
               AND consecutive_failures > 0
               AND EXISTS (
                 SELECT 1 FROM upstream_accounts account
                 WHERE account.id = upstream_account_health.upstream_account_id
                   AND account.status = 'active'
                   AND account.credential_generation = $4
                   AND account.updated_at = $5
               )",
        )
        .bind(now.saturating_add(health.probe_lease_millis))
        .bind(now)
        .bind(upstream_account_id.to_string())
        .bind(credential_generation)
        .bind(transport_revision)
        .bind(lease_token.to_string())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
mod postgres_tests;

#[cfg(test)]
mod tests {
    use super::*;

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

    fn connection_failure<'a>(
        account_id: Uuid,
        transport_revision: i64,
        failure_epoch: Uuid,
        request_id: Uuid,
        failure_domain: &'a str,
        gateway_pod: &'a str,
    ) -> AdmittedConnectionFailure<'a> {
        AdmittedConnectionFailure {
            request_id,
            upstream_account_id: account_id,
            credential_generation: 1,
            transport_revision,
            failure_epoch,
            failure_stage: "proxy_connect",
            gateway_pod,
            gateway_node: Some(failure_domain),
            failure_domain,
        }
    }

    fn enforced_failure_domains() -> UpstreamHealthConfig {
        UpstreamHealthConfig {
            failure_domain_enforcement_enabled: true,
            ..UpstreamHealthConfig::DEFAULT
        }
    }

    #[tokio::test]
    async fn connection_health_requires_two_failure_domains_and_deduplicates_one_cohort() {
        let (_directory, database, account_id) = fixture().await;
        let revision = transport_revision(&database, account_id).await;
        let UpstreamAttemptAdmission::Healthy { failure_epoch } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("healthy admission");
        };
        let first = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-a",
                    "gateway-a",
                ),
                enforced_failure_domains(),
            )
            .await
            .unwrap();
        assert_eq!(first.distinct_failure_domains, 1);
        assert!(!first.global_breaker_opened);
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    enforced_failure_domains(),
                    Some("node-a"),
                )
                .await
                .unwrap()
                .is_unavailable(),
            "the observing failure domain must briefly skip the account"
        );
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    enforced_failure_domains(),
                    Some("node-b"),
                )
                .await
                .unwrap()
                .is_healthy(),
            "another failure domain keeps the account available"
        );
        let duplicate = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-a",
                    "gateway-a-peer",
                ),
                enforced_failure_domains(),
            )
            .await
            .unwrap();
        assert_eq!(duplicate.distinct_failure_domains, 1);
        assert!(!duplicate.global_breaker_opened);
        let failures: i64 = sqlx::query_scalar(
            "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(
            failures, 0,
            "one failure domain cannot suppress the account"
        );

        let second_domain = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-b",
                    "gateway-b",
                ),
                enforced_failure_domains(),
            )
            .await
            .unwrap();
        assert_eq!(second_domain.distinct_failure_domains, 2);
        assert!(second_domain.global_breaker_opened);
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    enforced_failure_domains(),
                    None,
                )
                .await
                .unwrap()
                .is_unavailable()
        );
    }

    #[tokio::test]
    async fn concurrent_sqlite_domains_open_exactly_one_global_breaker() {
        let (_directory, database, account_id) = fixture().await;
        let revision = transport_revision(&database, account_id).await;
        let UpstreamAttemptAdmission::Healthy { failure_epoch } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("healthy admission");
        };
        let first = database.clone();
        let second = database.clone();
        let (node_a, node_b) = tokio::join!(
            first.record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-a",
                    "gateway-a",
                ),
                enforced_failure_domains(),
            ),
            second.record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-b",
                    "gateway-b",
                ),
                enforced_failure_domains(),
            ),
        );
        let outcomes = [node_a.unwrap(), node_b.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|result| result.global_breaker_opened)
                .count(),
            1
        );
        let failures: i64 = sqlx::query_scalar(
            "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(failures, 1);
    }

    #[tokio::test]
    async fn half_open_connection_failure_starts_a_new_domain_arbitration_episode() {
        let (_directory, database, account_id) = fixture().await;
        let revision = transport_revision(&database, account_id).await;
        let UpstreamAttemptAdmission::Healthy { failure_epoch } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("healthy admission");
        };
        for (domain, pod) in [("node-a", "gateway-a"), ("node-b", "gateway-b")] {
            database
                .record_admitted_connection_failure_by_domain(
                    connection_failure(
                        account_id,
                        revision,
                        failure_epoch,
                        Uuid::now_v7(),
                        domain,
                        pod,
                    ),
                    enforced_failure_domains(),
                )
                .await
                .unwrap();
        }
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let UpstreamAttemptAdmission::Probe { lease_token } = database
            .claim_upstream_account_attempt_at_revision_with_health_config(
                account_id,
                1,
                revision,
                enforced_failure_domains(),
                Some("node-c"),
            )
            .await
            .unwrap()
        else {
            panic!("half-open probe admission");
        };
        let first = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    lease_token,
                    Uuid::now_v7(),
                    "node-c",
                    "gateway-c",
                ),
                enforced_failure_domains(),
            )
            .await
            .unwrap();
        assert_eq!(first.distinct_failure_domains, 1);
        assert!(!first.global_breaker_opened);
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    enforced_failure_domains(),
                    Some("node-c"),
                )
                .await
                .unwrap()
                .is_unavailable(),
            "the failed probe domain cannot immediately extend the global cooldown"
        );
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    enforced_failure_domains(),
                    Some("node-d"),
                )
                .await
                .unwrap()
                .is_healthy(),
            "a peer domain can continue the new arbitration episode"
        );
        let second = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    revision,
                    lease_token,
                    Uuid::now_v7(),
                    "node-d",
                    "gateway-d",
                ),
                enforced_failure_domains(),
            )
            .await
            .unwrap();
        assert_eq!(second.distinct_failure_domains, 2);
        assert!(second.global_breaker_opened);
    }

    #[tokio::test]
    async fn observe_rollout_ignores_legacy_single_domain_connection_breaker() {
        let (_directory, database, account_id) = fixture().await;
        let revision = transport_revision(&database, account_id).await;
        assert!(
            database
                .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::Connection)
                .await
                .unwrap()
        );
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    revision,
                    UpstreamHealthConfig {
                        failure_domain_enforcement_enabled: false,
                        ..UpstreamHealthConfig::DEFAULT
                    },
                    None,
                )
                .await
                .unwrap()
                .is_healthy(),
            "phase-one binaries must remain available while legacy replicas can write global connection breakers"
        );
    }

    #[tokio::test]
    async fn old_revision_success_cannot_clear_current_revision_health() {
        let (_directory, database, account_id) = fixture().await;
        let old_revision = transport_revision(&database, account_id).await;
        let UpstreamAttemptAdmission::Healthy {
            failure_epoch: old_epoch,
        } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("old healthy admission");
        };
        let new_revision = old_revision + 1;
        sqlx::query("UPDATE upstream_accounts SET updated_at = $1 WHERE id = $2")
            .bind(new_revision)
            .bind(account_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        let UpstreamAttemptAdmission::Healthy {
            failure_epoch: new_epoch,
        } = database
            .claim_upstream_account_attempt_at_revision_with_health_config(
                account_id,
                1,
                new_revision,
                UpstreamHealthConfig::DEFAULT,
                None,
            )
            .await
            .unwrap()
        else {
            panic!("new healthy admission");
        };
        assert!(
            database
                .record_admitted_upstream_account_failure_at_revision(
                    account_id,
                    1,
                    new_revision,
                    UpstreamFailureKind::Unavailable,
                    UpstreamHealthConfig::DEFAULT,
                    new_epoch,
                )
                .await
                .unwrap()
        );
        assert!(
            !database
                .record_upstream_account_success_at_revision(
                    account_id,
                    1,
                    old_revision,
                    old_epoch,
                )
                .await
                .unwrap()
        );
        let row = sqlx::query(
            "SELECT transport_revision, last_failure_kind FROM upstream_account_health WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(
            row.try_get::<i64, _>("transport_revision").unwrap(),
            new_revision
        );
        assert_eq!(
            row.try_get::<String, _>("last_failure_kind").unwrap(),
            "unavailable"
        );
    }

    #[tokio::test]
    async fn connection_failure_domains_are_revision_fenced_and_lazily_cleaned() {
        let (_directory, database, account_id) = fixture().await;
        let first_revision = transport_revision(&database, account_id).await;
        let UpstreamAttemptAdmission::Healthy { failure_epoch } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("healthy admission");
        };
        database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    first_revision,
                    failure_epoch,
                    Uuid::now_v7(),
                    "node-a",
                    "gateway-a",
                ),
                UpstreamHealthConfig::DEFAULT,
            )
            .await
            .unwrap();
        let next_revision = first_revision + 1;
        sqlx::query("UPDATE upstream_accounts SET updated_at = $1 WHERE id = $2")
            .bind(next_revision)
            .bind(account_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
        let UpstreamAttemptAdmission::Healthy {
            failure_epoch: next_failure_epoch,
        } = database
            .claim_upstream_account_attempt_at_revision_with_health_config(
                account_id,
                1,
                next_revision,
                UpstreamHealthConfig::DEFAULT,
                None,
            )
            .await
            .unwrap()
        else {
            panic!("new transport revision must establish a new healthy cohort");
        };
        let next = database
            .record_admitted_connection_failure_by_domain(
                connection_failure(
                    account_id,
                    next_revision,
                    next_failure_epoch,
                    Uuid::now_v7(),
                    "node-b",
                    "gateway-b",
                ),
                UpstreamHealthConfig::DEFAULT,
            )
            .await
            .unwrap();
        assert_eq!(next.distinct_failure_domains, 1);
        assert!(!next.global_breaker_opened);
        assert!(
            database
                .record_upstream_account_success_at_revision(
                    account_id,
                    1,
                    next_revision,
                    next_failure_epoch,
                )
                .await
                .unwrap()
        );
        let retained: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_connection_failure_domains WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(
            retained, 1,
            "successful requests leave cleanup to the next connection failure"
        );
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    next_revision,
                    enforced_failure_domains(),
                    Some("node-b"),
                )
                .await
                .unwrap()
                .is_unavailable(),
            "success in another domain cannot erase this domain's short local cooldown"
        );
        assert!(
            database
                .claim_upstream_account_attempt_at_revision_with_health_config(
                    account_id,
                    1,
                    next_revision,
                    enforced_failure_domains(),
                    Some("node-c"),
                )
                .await
                .unwrap()
                .is_healthy(),
            "retained local evidence cannot suppress peer domains"
        );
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

    #[tokio::test]
    async fn transient_recovery_is_generation_fenced_single_probe_and_excludes_hard_isolation() {
        let (_directory, database, account) = fixture().await;
        database
            .record_upstream_account_failure(account, 1, UpstreamFailureKind::Unavailable)
            .await
            .unwrap();
        assert!(matches!(
            database
                .claim_transient_recovery_attempt(account, 1, UpstreamHealthConfig::DEFAULT)
                .await
                .unwrap(),
            UpstreamAttemptAdmission::Unavailable {
                transient_wait_eligible: true,
                ..
            }
        ));
        for kind in ["connection", "unavailable"] {
            sqlx::query("UPDATE upstream_account_health SET last_failure_kind = $1 WHERE upstream_account_id = $2")
                .bind(kind).bind(account.to_string()).execute(&database.pool).await.unwrap();
            assert!(matches!(
                database
                    .claim_transient_recovery_attempt(account, 1, UpstreamHealthConfig::DEFAULT)
                    .await
                    .unwrap(),
                UpstreamAttemptAdmission::Unavailable {
                    transient_wait_eligible: true,
                    ..
                }
            ));
        }
        for kind in [
            "quota_exhausted",
            "rate_limited",
            "credential",
            "invalid_response",
        ] {
            sqlx::query("UPDATE upstream_account_health SET cooldown_until = 0, last_failure_kind = $1 WHERE upstream_account_id = $2")
                .bind(kind).bind(account.to_string()).execute(&database.pool).await.unwrap();
            assert!(matches!(
                database
                    .claim_transient_recovery_attempt(account, 1, UpstreamHealthConfig::DEFAULT)
                    .await
                    .unwrap(),
                UpstreamAttemptAdmission::Unavailable {
                    transient_wait_eligible: false,
                    ..
                }
            ));
        }
        sqlx::query("UPDATE upstream_account_health SET cooldown_until = 0, last_failure_kind = 'unavailable' WHERE upstream_account_id = $1")
            .bind(account.to_string()).execute(&database.pool).await.unwrap();
        assert!(matches!(
            database
                .claim_transient_recovery_attempt(account, 2, UpstreamHealthConfig::DEFAULT)
                .await
                .unwrap(),
            UpstreamAttemptAdmission::Unavailable {
                transient_wait_eligible: false,
                ..
            }
        ));
        let (first, second) = tokio::join!(
            database.claim_transient_recovery_attempt(account, 1, UpstreamHealthConfig::DEFAULT),
            database.claim_transient_recovery_attempt(account, 1, UpstreamHealthConfig::DEFAULT),
        );
        let results = [first.unwrap(), second.unwrap()];
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, UpstreamAttemptAdmission::Probe { .. }))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(
                    result,
                    UpstreamAttemptAdmission::Unavailable {
                        transient_wait_eligible: true,
                        ..
                    }
                ))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn manual_health_observes_cooldown_without_claiming_or_clearing_it() {
        let (_directory, database, account_id) = fixture().await;
        database
            .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::RateLimited)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 2000,
             probe_lease_until = 0, last_failure_kind = 'quota_exhausted'
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        for _ in 0..2 {
            assert_eq!(
                database
                    .upstream_manual_health_suppression(account_id, 1, 1000)
                    .await
                    .unwrap(),
                Some(("quota_exhausted".to_owned(), 2000))
            );
        }
        assert_eq!(
            database
                .upstream_manual_health_suppression(account_id, 2, 1000)
                .await
                .unwrap(),
            None,
            "a stale credential generation cannot suppress the new one"
        );
        assert_eq!(
            database
                .upstream_manual_health_suppression(account_id, 1, 2000)
                .await
                .unwrap(),
            None,
            "reading health must not acquire a half-open lease"
        );
        sqlx::query(
            "UPDATE upstream_account_health SET probe_lease_until = 3000,
             last_failure_kind = 'rate_limited' WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        assert_eq!(
            database
                .upstream_manual_health_suppression(account_id, 1, 2000)
                .await
                .unwrap(),
            Some(("rate_limited".to_owned(), 3000))
        );
    }

    #[tokio::test]
    async fn cooldown_allows_only_one_half_open_probe_and_success_recovers() {
        let (_directory, database, account_id) = fixture().await;
        assert!(
            database
                .claim_upstream_account_attempt(account_id, 1)
                .await
                .unwrap()
                .is_healthy()
        );
        database
            .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::RateLimited)
            .await
            .unwrap();
        assert!(
            database
                .claim_upstream_account_attempt(account_id, 1)
                .await
                .unwrap()
                .is_unavailable()
        );
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();

        let (left, right) = tokio::join!(
            database.claim_upstream_account_attempt(account_id, 1),
            database.claim_upstream_account_attempt(account_id, 1),
        );
        let admissions = [left.unwrap(), right.unwrap()];
        let lease_token = admissions
            .iter()
            .find_map(|admission| match admission {
                UpstreamAttemptAdmission::Probe { lease_token } => Some(*lease_token),
                UpstreamAttemptAdmission::Observed
                | UpstreamAttemptAdmission::Healthy { .. }
                | UpstreamAttemptAdmission::SharedProbe { .. }
                | UpstreamAttemptAdmission::Unavailable { .. } => None,
            })
            .expect("one caller owns the probe lease");
        assert_eq!(
            admissions
                .iter()
                .filter(|admission| admission.is_unavailable())
                .count(),
            1
        );
        sqlx::query(
            "INSERT INTO upstream_service_probes (upstream_account_id, status, checked_at)
             VALUES ($1, 'unhealthy', 1)",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        assert!(
            database
                .record_upstream_account_probe_success(account_id, 1, lease_token)
                .await
                .unwrap()
        );
        let status: String = sqlx::query_scalar(
            "SELECT status FROM upstream_service_probes WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(status, "unhealthy");
        assert!(
            database
                .claim_upstream_account_attempt(account_id, 1)
                .await
                .unwrap()
                .is_healthy()
        );
    }

    #[tokio::test]
    async fn only_an_active_connection_probe_can_be_joined_by_bounded_recovery_traffic() {
        let (_directory, database, account_id) = fixture().await;
        for (kind, joinable) in [
            (UpstreamFailureKind::Connection, true),
            (UpstreamFailureKind::InvalidResponse, false),
            (UpstreamFailureKind::Unavailable, false),
            (UpstreamFailureKind::RateLimited, false),
        ] {
            sqlx::query("DELETE FROM upstream_account_health WHERE upstream_account_id = $1")
                .bind(account_id.to_string())
                .execute(&database.pool)
                .await
                .unwrap();
            assert!(
                database
                    .record_upstream_account_failure(account_id, 1, kind)
                    .await
                    .unwrap()
            );
            sqlx::query(
                "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
                 WHERE upstream_account_id = $1",
            )
            .bind(account_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();
            let UpstreamAttemptAdmission::Probe { lease_token } = database
                .claim_upstream_account_attempt(account_id, 1)
                .await
                .unwrap()
            else {
                panic!("half-open owner must be admitted");
            };
            let joined = database
                .join_upstream_account_probe(account_id, 1)
                .await
                .unwrap();
            assert_eq!(
                joined,
                joinable.then_some(UpstreamAttemptAdmission::SharedProbe { lease_token })
            );
        }
    }

    #[tokio::test]
    async fn configured_health_durations_drive_cooldown_and_half_open_lease() {
        let (_directory, database, account_id) = fixture().await;
        let health = UpstreamHealthConfig {
            connection_cooldown_millis: 321,
            probe_lease_millis: 12_345,
            ..UpstreamHealthConfig::DEFAULT
        };
        assert!(
            database
                .record_upstream_account_failure_with_health_config(
                    account_id,
                    1,
                    UpstreamFailureKind::Connection,
                    health,
                )
                .await
                .unwrap()
        );
        let cooldown: i64 = sqlx::query_scalar(
            "SELECT cooldown_until - updated_at FROM upstream_account_health
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(cooldown, health.connection_cooldown_millis);

        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let UpstreamAttemptAdmission::Probe { .. } = database
            .claim_upstream_account_attempt_with_health_config(account_id, 1, health)
            .await
            .unwrap()
        else {
            panic!("configured half-open probe lease");
        };
        let lease: i64 = sqlx::query_scalar(
            "SELECT probe_lease_until - updated_at FROM upstream_account_health
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(lease, health.probe_lease_millis);
    }

    #[tokio::test]
    async fn stale_probe_terminal_cannot_overwrite_a_renewed_or_reassigned_lease() {
        let (_directory, database, account_id) = fixture().await;
        database
            .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::Connection)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let UpstreamAttemptAdmission::Probe {
            lease_token: stale_token,
        } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("first probe lease");
        };
        assert!(
            database
                .renew_upstream_account_probe(account_id, 1, stale_token)
                .await
                .unwrap()
        );
        assert!(
            database
                .claim_upstream_account_attempt(account_id, 1)
                .await
                .unwrap()
                .is_unavailable(),
            "a renewed long-running lease remains exclusive"
        );

        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let UpstreamAttemptAdmission::Probe {
            lease_token: current_token,
        } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("replacement probe lease");
        };
        assert_ne!(stale_token, current_token);
        assert!(
            !database
                .record_upstream_account_probe_success(account_id, 1, stale_token)
                .await
                .unwrap()
        );
        assert!(
            !database
                .record_upstream_account_probe_failure(
                    account_id,
                    1,
                    stale_token,
                    UpstreamFailureKind::InvalidResponse,
                )
                .await
                .unwrap()
        );
        assert!(
            database
                .record_upstream_account_probe_success(account_id, 1, current_token)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn stale_credential_generation_cannot_poison_rotated_account_health() {
        let (_directory, database, account_id) = fixture().await;
        assert!(
            database
                .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::Connection)
                .await
                .unwrap()
        );
        sqlx::query("UPDATE upstream_accounts SET credential_generation = 2 WHERE id = $1")
            .bind(account_id.to_string())
            .execute(&database.pool)
            .await
            .unwrap();

        assert!(
            database
                .claim_upstream_account_attempt(account_id, 2)
                .await
                .unwrap()
                .is_healthy(),
            "the old generation cooldown is not inherited"
        );
        let (stale_failure, current_failure) = tokio::join!(
            database.record_upstream_account_failure(
                account_id,
                1,
                UpstreamFailureKind::InvalidResponse,
            ),
            database.record_upstream_account_failure(
                account_id,
                2,
                UpstreamFailureKind::Unavailable,
            ),
        );
        assert!(!stale_failure.unwrap());
        assert!(current_failure.unwrap());
        let row = sqlx::query(
            "SELECT credential_generation, consecutive_failures, last_failure_kind
             FROM upstream_account_health WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(row.try_get::<i64, _>("credential_generation").unwrap(), 2);
        assert_eq!(row.try_get::<i64, _>("consecutive_failures").unwrap(), 1);
        assert_eq!(
            row.try_get::<String, _>("last_failure_kind").unwrap(),
            "unavailable"
        );
    }

    #[tokio::test]
    async fn failure_upsert_cannot_downgrade_newer_conflicting_health() {
        let (_directory, database, account_id) = fixture().await;
        assert!(
            database
                .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::Connection)
                .await
                .unwrap()
        );
        // Model the conflict target observed after a stale statement took its
        // account-generation snapshot. PostgreSQL can reach this state while
        // the UPSERT waits on the row writer; this deterministic SQLite case
        // exercises the same shared conflict predicate.
        sqlx::query(
            "UPDATE upstream_account_health SET credential_generation = 2
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();

        assert!(
            !database
                .record_upstream_account_failure(
                    account_id,
                    1,
                    UpstreamFailureKind::InvalidResponse,
                )
                .await
                .unwrap()
        );
        let generation: i64 = sqlx::query_scalar(
            "SELECT credential_generation FROM upstream_account_health
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(generation, 2);
    }

    #[tokio::test]
    async fn ordinary_failure_cannot_displace_an_active_probe() {
        let (_directory, database, account_id) = fixture().await;
        assert!(
            database
                .record_upstream_account_failure(account_id, 1, UpstreamFailureKind::Connection)
                .await
                .unwrap()
        );
        sqlx::query(
            "UPDATE upstream_account_health SET cooldown_until = 0, probe_lease_until = 0
             WHERE upstream_account_id = $1",
        )
        .bind(account_id.to_string())
        .execute(&database.pool)
        .await
        .unwrap();
        let UpstreamAttemptAdmission::Probe { lease_token } = database
            .claim_upstream_account_attempt(account_id, 1)
            .await
            .unwrap()
        else {
            panic!("half-open probe lease");
        };

        let (ordinary_failure, probe_renewal) = tokio::join!(
            database.record_upstream_account_failure(
                account_id,
                1,
                UpstreamFailureKind::InvalidResponse,
            ),
            database.renew_upstream_account_probe(account_id, 1, lease_token),
        );
        assert!(
            !ordinary_failure.unwrap(),
            "a pre-probe ordinary attempt must not replace the probe owner"
        );
        assert!(
            probe_renewal.unwrap(),
            "the current probe token remains authoritative"
        );
    }
}
