use super::*;
use crate::upstream_quota::observations::QuotaObservationTarget;
use crate::{
    provider::AuthorizedUpstreamCandidate, upstream_quota::observations::RoutingQuotaObservation,
};
use futures_util::TryStreamExt;
use std::collections::BTreeMap;
mod history;

fn valid_windows(value: &RoutingQuotaObservation, now: i64) -> bool {
    !value.windows.is_empty()
        && value.windows.len() <= 64
        && value.windows.iter().all(|window| {
            !window.id.is_empty()
                && window.id.len() <= 512
                && window
                    .remaining_fraction
                    .is_none_or(|fraction| fraction.is_finite() && (0.0..=1.0).contains(&fraction))
                && window.reset_at.is_none_or(|at| at > now)
        })
}

#[derive(Clone, Default)]
pub(super) struct QuotaBatch {
    cutoff: i64,
    rows: std::sync::Arc<[(i64, RoutingQuotaObservation)]>,
}

impl Database {
    /// Reads configuration window names from persisted account observations.
    pub(crate) async fn quota_window_metadata(
        &self,
        account_ids: &[Uuid],
        tenant: &str,
    ) -> Result<Vec<crate::upstream_quota::observations::QuotaWindowMetadata>, AppError> {
        use crate::upstream_quota::observations::{QuotaWindowDescriptor, QuotaWindowMetadata};
        let ids = match self.backend {
            DatabaseBackend::PostgreSql => "SELECT jsonb_array_elements_text(CAST($1 AS jsonb))",
            DatabaseBackend::Sqlite => "SELECT value FROM json_each($1)",
        };
        let statement = format!("SELECT a.id,a.driver,q.observation_json FROM upstream_accounts a
            JOIN tenants t ON t.id=a.tenant_id
            LEFT JOIN upstream_quota_observations q ON q.upstream_account_id=a.id AND q.tenant_id=a.tenant_id
                AND q.credential_generation=a.credential_generation AND q.config_revision=a.updated_at
            WHERE a.id IN ({ids}) AND t.external_id=$2 AND a.status='active' ORDER BY a.id");
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(
                serde_json::to_string(account_ids)
                    .map_err(|_| AppError::internal("quota_window_metadata_ids"))?,
            )
            .bind(tenant)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                let account_id = Uuid::parse_str(&row.try_get::<String, _>("id")?)
                    .map_err(|_| AppError::internal("quota_window_metadata_account"))?;
                let provider: String = row.try_get("driver")?;
                let observation = row
                    .try_get::<Option<String>, _>("observation_json")?
                    .and_then(|raw| serde_json::from_str::<RoutingQuotaObservation>(&raw).ok());
                let windows = observation
                    .filter(|value| value.account_id == account_id && value.provider == provider)
                    .map(|value| {
                        value
                            .windows
                            .into_iter()
                            .take(64)
                            .filter(|window| !window.id.is_empty() && window.id.len() <= 512)
                            .map(|window| QuotaWindowDescriptor {
                                label: window.id.clone(),
                                id: window.id,
                                period_seconds: window.period_seconds,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(QuotaWindowMetadata {
                    upstream_account_id: account_id,
                    provider,
                    windows,
                })
            })
            .collect()
    }

    /// Read-only fence before quota attempts; never opens or refreshes a credential.
    pub(crate) async fn quota_read_generation_current(
        &self,
        account_id: Uuid,
        generation: i64,
    ) -> Result<bool, AppError> {
        Ok(sqlx::query("SELECT 1 FROM upstream_accounts a JOIN upstream_credentials c ON c.upstream_account_id=a.id AND c.generation=a.credential_generation WHERE a.id=$1 AND a.credential_generation=$2 AND a.status='active' AND c.revoked_at IS NULL")
            .bind(account_id.to_string())
            .bind(generation)
            .fetch_optional(&self.pool)
            .await?
            .is_some())
    }

    pub(crate) async fn quota_observation_targets(
        &self,
        plugins: &[String],
        allocation_plugins: &[String],
        provider_bindings: &[(String, String, String)],
        now: i64,
        limit: i64,
    ) -> Result<Vec<QuotaObservationTarget>, AppError> {
        let plugin_id = match self.backend {
            DatabaseBackend::PostgreSql => "CAST(g.routing_strategy AS jsonb)->>'plugin_id'",
            DatabaseBackend::Sqlite => "json_extract(g.routing_strategy,'$.plugin_id')",
        };
        let plugin_list = match self.backend {
            DatabaseBackend::PostgreSql => "SELECT jsonb_array_elements_text(CAST($1 AS jsonb))",
            DatabaseBackend::Sqlite => "SELECT value FROM json_each($1)",
        };
        let allocation_list = plugin_list.replace("$1", "$4");
        let bound_provider = match self.backend {
            DatabaseBackend::PostgreSql => "SELECT 1 FROM jsonb_array_elements(CAST($5 AS jsonb)) AS pins(pin)
                WHERE a.driver=pin->>0
                  AND CAST(a.config_json AS jsonb)->'provider_forward'->>'package_id'=pin->>1
                  AND CAST(a.config_json AS jsonb)->'provider_forward'->>'package_digest'=pin->>2",
            DatabaseBackend::Sqlite => "SELECT 1 FROM json_each($5) pins
                WHERE a.driver=json_extract(pins.value,'$[0]')
                  AND json_extract(a.config_json,'$.provider_forward.package_id')=json_extract(pins.value,'$[1]')
                  AND json_extract(a.config_json,'$.provider_forward.package_digest')=json_extract(pins.value,'$[2]')",
        };
        // Enabled route candidates opt in via strategy groups or an exact
        // signed provider recipe. Exhausted Codex accounts are also
        // observed independently so an external quota reset can restore routing
        // without an operator opening the account page. Both paths share the same
        // persisted lease and refresh cadence below.
        // Check the signed recipe before touching the route view. Two sibling
        // EXISTS can make PostgreSQL build eligibility for every tenant first.
        // The scalar lookup needs only one route for this exact tenant/account.
        let statement = format!("WITH bound AS (
            SELECT e.upstream_account_id AS id, e.tenant_id, CASE WHEN {plugin_id} IN ({allocation_list}) THEN 1 ELSE 0 END AS allocation_history FROM model_route_eligible_upstream_accounts e
            JOIN model_routes r ON r.id=e.model_route_id AND r.tenant_id=e.tenant_id AND r.enabled=1 AND r.archived_at IS NULL
            JOIN model_route_included_provider_groups i ON i.model_route_id=r.id AND i.tenant_id=r.tenant_id
            JOIN provider_groups g ON g.id=i.provider_group_id AND g.tenant_id=r.tenant_id
            JOIN upstream_account_provider_groups m ON m.provider_group_id=g.id AND m.tenant_id=g.tenant_id AND m.upstream_account_id=e.upstream_account_id
            WHERE {plugin_id} IN ({plugin_list})
            UNION
            SELECT e.upstream_account_id AS id, e.tenant_id, CASE WHEN {plugin_id} IN ({allocation_list}) THEN 1 ELSE 0 END AS allocation_history FROM model_route_eligible_upstream_accounts e
            JOIN model_routes r ON r.id=e.model_route_id AND r.tenant_id=e.tenant_id AND r.enabled=1 AND r.archived_at IS NULL
            JOIN model_route_group_memberships m ON m.model_route_id=r.id AND m.tenant_id=r.tenant_id
            JOIN route_groups g ON g.id=m.route_group_id AND g.tenant_id=r.tenant_id
            WHERE {plugin_id} IN ({plugin_list})
        ), targets AS (
            SELECT id,tenant_id,1 AS recovery_priority,0 AS recovery_mark,allocation_history FROM bound
            UNION ALL
            SELECT a.id,a.tenant_id,1,0,0 FROM upstream_accounts a
            WHERE $5 <> '[]' AND a.status='active' AND CASE WHEN EXISTS ({bound_provider}) THEN (
                SELECT 1 FROM model_route_eligible_upstream_accounts e
                JOIN model_routes r ON r.id=e.model_route_id AND r.tenant_id=e.tenant_id
                WHERE e.tenant_id=a.tenant_id AND e.upstream_account_id=a.id AND r.enabled=1 AND r.archived_at IS NULL
                LIMIT 1) END = 1
            UNION ALL
            SELECT h.upstream_account_id AS id,a.tenant_id,0 AS recovery_priority,
                h.updated_at AS recovery_mark,0 AS allocation_history
            FROM upstream_account_health h
            JOIN upstream_accounts a ON a.id=h.upstream_account_id
                AND a.credential_generation=h.credential_generation
                AND a.updated_at=h.transport_revision
            WHERE a.status='active' AND a.driver='openai-codex'
                AND h.last_failure_kind='quota_exhausted' AND h.probe_lease_until<=$2
            UNION ALL
            SELECT q.upstream_account_id,a.tenant_id,0,q.observed_at,0
            FROM upstream_supplier_availability q
            JOIN upstream_accounts a ON a.id=q.upstream_account_id
                AND a.credential_generation=q.credential_generation
                AND a.updated_at=q.transport_revision
            WHERE a.status='active' AND a.driver='openai-codex'
                AND q.failure_kind='quota_exhausted'
        ), prioritized AS (
            SELECT id,tenant_id,MIN(recovery_priority) AS recovery_priority,
                MAX(recovery_mark) AS recovery_mark,MAX(allocation_history) AS allocation_history
            FROM targets GROUP BY id,tenant_id
        ) SELECT a.id,a.tenant_id,t.external_id,a.credential_generation,a.updated_at,
                CASE WHEN p.recovery_priority=0 THEN 1 ELSE 0 END AS recovering_quota,
                p.recovery_mark,p.allocation_history,
                COALESCE(q.last_attempt_at,0) AS previous_attempt_at,
                COALESCE(q.next_refresh_at,0) AS previous_next_refresh_at
            FROM prioritized p JOIN upstream_accounts a ON a.id=p.id AND a.tenant_id=p.tenant_id
            JOIN tenants t ON t.id=a.tenant_id AND t.status='active'
            LEFT JOIN upstream_quota_observations q ON q.upstream_account_id=a.id
            WHERE a.status='active' AND a.driver IN ('openai-codex','kimi-oauth','google-antigravity')
                AND COALESCE(q.lease_until,0)<=$2
                AND (q.upstream_account_id IS NULL OR q.next_refresh_at<=$2
                    OR q.config_revision<>a.updated_at OR q.credential_generation<>a.credential_generation
                    OR (p.recovery_priority=0 AND p.recovery_mark>COALESCE(q.last_attempt_at,0)))
            ORDER BY p.recovery_priority,COALESCE(q.last_attempt_at,0),a.id LIMIT $3");
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(serde_json::to_string(plugins).map_err(|_| {
                AppError::internal("quota_observations_quota_observation_targets_1")
            })?)
            .bind(now)
            .bind(limit)
            .bind(
                serde_json::to_string(allocation_plugins)
                    .map_err(|_| AppError::internal("quota_observations_allocation_plugins"))?,
            )
            .bind(
                serde_json::to_string(provider_bindings)
                    .map_err(|_| AppError::internal("quota_provider_bindings"))?,
            )
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(|row| {
                Ok(QuotaObservationTarget {
                    account_id: Uuid::parse_str(&row.try_get::<String, _>("id")?).map_err(
                        |_| AppError::internal("quota_observations_quota_observation_targets_2"),
                    )?,
                    tenant_id: Uuid::parse_str(&row.try_get::<String, _>("tenant_id")?).map_err(
                        |_| AppError::internal("quota_observations_quota_observation_targets_3"),
                    )?,
                    tenant_external_id: row.try_get("external_id")?,
                    generation: row.try_get("credential_generation")?,
                    config_revision: row.try_get("updated_at")?,
                    recovering_quota: row.try_get::<i64, _>("recovering_quota")? == 1,
                    allocation_history: row.try_get::<i64, _>("allocation_history")? == 1,
                    recovery_mark: row.try_get("recovery_mark")?,
                    previous_attempt_at: row.try_get("previous_attempt_at")?,
                    previous_next_refresh_at: row.try_get("previous_next_refresh_at")?,
                })
            })
            .collect()
    }

    pub(crate) async fn claim_quota_observation(
        &self,
        target: &QuotaObservationTarget,
        lease: Uuid,
        now: i64,
        lease_until: i64,
    ) -> Result<bool, AppError> {
        let changed = sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,last_attempt_at,lease_id,lease_until)
            SELECT id,tenant_id,credential_generation,updated_at,
                CASE WHEN $8>$5 THEN $8 ELSE $5 END,$6,$7 FROM upstream_accounts
            WHERE id=$1 AND tenant_id=$2 AND credential_generation=$3 AND updated_at=$4 AND status='active'
                AND ($8=0 OR EXISTS (SELECT 1 FROM upstream_account_health h
                    WHERE h.upstream_account_id=$1 AND h.credential_generation=$3
                        AND h.transport_revision=$4
                        AND h.last_failure_kind='quota_exhausted' AND h.updated_at=$8
                        AND h.probe_lease_until<=$5)
                    OR EXISTS (SELECT 1 FROM upstream_supplier_availability q
                        WHERE q.upstream_account_id=$1 AND q.credential_generation=$3
                            AND q.transport_revision=$4 AND q.failure_kind='quota_exhausted' AND q.observed_at=$8))
            ON CONFLICT(upstream_account_id) DO UPDATE SET tenant_id=excluded.tenant_id,credential_generation=excluded.credential_generation,
                config_revision=excluded.config_revision,last_attempt_at=excluded.last_attempt_at,lease_id=excluded.lease_id,lease_until=excluded.lease_until
            WHERE upstream_quota_observations.lease_until<=$5 AND (upstream_quota_observations.next_refresh_at<=$5
                OR upstream_quota_observations.credential_generation<>excluded.credential_generation
                OR upstream_quota_observations.config_revision<>excluded.config_revision
                OR ($8>upstream_quota_observations.last_attempt_at
                    AND EXISTS (SELECT 1 FROM upstream_account_health h
                        WHERE h.upstream_account_id=$1 AND h.credential_generation=$3
                            AND h.transport_revision=$4
                            AND h.last_failure_kind='quota_exhausted' AND h.updated_at=$8
                            AND h.probe_lease_until<=$5)
                    OR ($8>upstream_quota_observations.last_attempt_at AND EXISTS (
                        SELECT 1 FROM upstream_supplier_availability q
                        WHERE q.upstream_account_id=$1 AND q.credential_generation=$3
                            AND q.transport_revision=$4 AND q.failure_kind='quota_exhausted' AND q.observed_at=$8))))")
            .bind(target.account_id.to_string()).bind(target.tenant_id.to_string()).bind(target.generation).bind(target.config_revision).bind(now).bind(lease.to_string()).bind(lease_until).bind(target.recovery_mark)
            .execute(&self.pool).await?.rows_affected();
        Ok(changed == 1)
    }

    pub(crate) async fn finish_quota_observation(
        &self,
        target: &QuotaObservationTarget,
        lease: Uuid,
        observation: Option<&RoutingQuotaObservation>,
        next_refresh: i64,
    ) -> Result<(), AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let claimed = sqlx::query("UPDATE upstream_quota_observations SET next_refresh_at=$1,lease_id=NULL,lease_until=0
            WHERE upstream_account_id=$2 AND tenant_id=$3 AND credential_generation=$4 AND config_revision=$5 AND lease_id=$6
                AND EXISTS (SELECT 1 FROM upstream_accounts a WHERE a.id=$2 AND a.tenant_id=$3 AND a.credential_generation=$4 AND a.updated_at=$5 AND a.status='active')")
            .bind(next_refresh).bind(target.account_id.to_string()).bind(target.tenant_id.to_string())
            .bind(target.generation).bind(target.config_revision).bind(lease.to_string())
            .execute(&mut *transaction).await?.rows_affected();
        if claimed == 1
            && let Some(observation) = observation
            && observation.account_id == target.account_id
            && observation.generation == target.generation
            && observation.config_revision == target.config_revision
        {
            self.publish_accepted_quota_observation(&mut transaction, observation)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn publish_manual_quota_observation(
        &self,
        observation: &RoutingQuotaObservation,
    ) -> Result<(), AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        self.publish_accepted_quota_observation(&mut transaction, observation)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn publish_accepted_quota_observation(
        &self,
        transaction: &mut sqlx::Transaction<'_, sqlx::Any>,
        observation: &RoutingQuotaObservation,
    ) -> Result<(), AppError> {
        let now = unix_millis();
        if observation.started_at < 0
            || observation.started_at > observation.observed_at
            || observation.observed_at > now
            || observation.valid_until <= now
            || !valid_windows(observation, now)
        {
            return Ok(());
        }
        let json = serde_json::to_string(observation)
            .map_err(|_| AppError::internal("quota_observation_serialize"))?;
        let published: Option<String> = sqlx::query_scalar("INSERT INTO upstream_quota_observations
            (upstream_account_id,tenant_id,credential_generation,config_revision,observation_json,valid_until,observed_at,started_at)
            SELECT id,tenant_id,$2,$3,$4,$5,$6,$7 FROM upstream_accounts
            WHERE id=$1 AND credential_generation=$2 AND updated_at=$3 AND status='active' AND driver=$8
            ON CONFLICT(upstream_account_id) DO UPDATE SET
                tenant_id=excluded.tenant_id,credential_generation=excluded.credential_generation,
                config_revision=excluded.config_revision,observation_json=excluded.observation_json,
                valid_until=excluded.valid_until,observed_at=excluded.observed_at,started_at=excluded.started_at
            WHERE upstream_quota_observations.credential_generation<>excluded.credential_generation
               OR upstream_quota_observations.config_revision<>excluded.config_revision
               OR (upstream_quota_observations.started_at<excluded.started_at
                   AND upstream_quota_observations.observed_at<=excluded.observed_at)
               OR (upstream_quota_observations.started_at=excluded.started_at AND upstream_quota_observations.observed_at<excluded.observed_at)
            RETURNING tenant_id")
            .bind(observation.account_id.to_string()).bind(observation.generation)
            .bind(observation.config_revision).bind(json).bind(observation.valid_until)
            .bind(observation.observed_at).bind(observation.started_at).bind(&observation.provider)
            .fetch_optional(&mut **transaction).await?;
        let Some(tenant) = published else {
            return Ok(());
        };
        self.recover_supplier_quota_from_usage(transaction, observation)
            .await?;
        // Retain the last reading even if the worker exits at the reset boundary.
        // Only quota refreshes reach this transaction; cost queries run on demand.
        if self.supports_quota_history() && history::cycles(observation).next().is_some() {
            let tenant =
                Uuid::parse_str(&tenant).map_err(|_| AppError::internal("quota_history_tenant"))?;
            history::record(transaction, tenant, observation).await?;
        }
        Ok(())
    }

    async fn recover_supplier_quota_from_usage(
        &self,
        transaction: &mut sqlx::Transaction<'_, sqlx::Any>,
        observation: &RoutingQuotaObservation,
    ) -> Result<(), AppError> {
        let Some(allowance) = &observation.ordinary_code_allowance else {
            return Ok(());
        };
        let now = unix_millis();
        if observation.provider != "openai-codex"
            || observation.valid_until <= now
            || observation.observed_at > now
            || allowance.started_at < 0
            || allowance.started_at > observation.observed_at
        {
            return Ok(());
        }
        // Only ordinary-code failures are covered. Historical unknown and
        // model-specific/code-review failures retain their independent facts.
        // A rejection received during the read wins even if publication is late.
        sqlx::query(
            "UPDATE upstream_supplier_availability SET
                failure_kind='available', reset_at=NULL, reset_source='quota_observation',
                observed_at=$5, success_at=$4, hard_observed_at=NULL,
                reset_observed_at=NULL, verification_after=NULL
            WHERE upstream_account_id=$1 AND credential_generation=$2 AND transport_revision=$3
                AND capacity_scope='ordinary_code' AND failure_kind='quota_exhausted'
                AND observed_at<$4 AND (hard_observed_at IS NULL OR hard_observed_at<$4)
                AND (reset_observed_at IS NULL OR reset_observed_at<$4)
                AND (success_at IS NULL OR success_at<$4)
                AND EXISTS (SELECT 1 FROM upstream_accounts a
                    WHERE a.id=upstream_supplier_availability.upstream_account_id
                        AND a.driver='openai-codex' AND a.status='active'
                        AND a.credential_generation=$2 AND a.updated_at=$3)",
        )
        .bind(observation.account_id.to_string())
        .bind(observation.generation)
        .bind(observation.config_revision)
        .bind(allowance.started_at)
        .bind(observation.observed_at)
        .execute(&mut **transaction)
        .await?;
        if let Some((failures, updated_at)) = allowance.legacy_fence {
            sqlx::query(
                "DELETE FROM upstream_account_health WHERE upstream_account_id=$1
                AND credential_generation=$2 AND transport_revision=$3
                AND last_failure_kind='quota_exhausted' AND consecutive_failures=$4
                AND updated_at=$5 AND probe_lease_until<=$6
                AND EXISTS (SELECT 1 FROM upstream_accounts a WHERE a.id=$1
                    AND a.status='active' AND a.credential_generation=$2 AND a.updated_at=$3)",
            )
            .bind(observation.account_id.to_string())
            .bind(observation.generation)
            .bind(observation.config_revision)
            .bind(failures)
            .bind(updated_at)
            .bind(now)
            .execute(&mut **transaction)
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn routing_quota_observations(
        &self,
        tenant_id: Uuid,
        candidates: &[AuthorizedUpstreamCandidate],
        now: i64,
    ) -> Result<BTreeMap<(Uuid, i64), RoutingQuotaObservation>, AppError> {
        let mut output = BTreeMap::new();
        if candidates.is_empty() {
            return Ok(output);
        }
        if candidates.len() > 1024 {
            return Err(AppError::BadRequest(
                "quota observation candidate limit exceeded".into(),
            ));
        }
        let mut scope: Vec<_> = candidates
            .iter()
            .map(|c| (c.account_id, c.credential_generation, c.transport_revision))
            .collect();
        scope.sort_unstable();
        scope.dedup();
        let batch = loop {
            match self
                .queued_read(&self.pool.group_reads.quota, (tenant_id, scope.clone()))
                .await?
            {
                queued_reads::Read::Query(connection, sender) => {
                    let batch = self
                        .read_quota_batch(connection, tenant_id, candidates, now)
                        .await?;
                    let _ = sender.send(batch.clone());
                    break batch;
                }
                // A caller with an earlier clock needs rows the SQL cutoff
                // might already have excluded; use a fresh read in that case.
                queued_reads::Read::Shared(batch) if batch.cutoff <= now => break batch,
                queued_reads::Read::Shared(_) => continue,
            }
        };
        for (expires, value) in batch.rows.iter() {
            if *expires > now
                && value.observed_at >= 0
                && value.observed_at <= now
                && value.valid_until > now
                && valid_windows(value, now)
                && candidates.iter().any(|candidate| {
                    candidate.account_id == value.account_id
                        && candidate.credential_generation == value.generation
                        && candidate.transport_revision == value.config_revision
                        && candidate.driver == value.provider
                })
            {
                output.insert((value.account_id, value.generation), value.clone());
            }
        }
        Ok(output)
    }

    async fn read_quota_batch(
        &self,
        mut connection: request_connection::RequestConnection,
        tenant_id: Uuid,
        candidates: &[AuthorizedUpstreamCandidate],
        now: i64,
    ) -> Result<QuotaBatch, AppError> {
        let values = (0..candidates.len())
            .map(|index| {
                format!(
                    "(${},CAST(${} AS BIGINT),CAST(${} AS BIGINT))",
                    index * 3 + 3,
                    index * 3 + 4,
                    index * 3 + 5
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let statement = format!("WITH candidates(account_id,generation,revision) AS (VALUES {values})
            SELECT DISTINCT q.valid_until,q.observation_json FROM candidates c
            JOIN upstream_accounts a ON a.id=c.account_id AND a.tenant_id=$1 AND a.status='active'
                AND a.credential_generation=c.generation AND a.updated_at=c.revision
            JOIN upstream_quota_observations q ON q.upstream_account_id=a.id AND q.tenant_id=a.tenant_id
                AND q.credential_generation=c.generation AND q.config_revision=c.revision
            WHERE q.valid_until>$2 AND q.observation_json IS NOT NULL");
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(tenant_id.to_string())
            .bind(now);
        for candidate in candidates {
            query = query
                .bind(candidate.account_id.to_string())
                .bind(candidate.credential_generation)
                .bind(candidate.transport_revision);
        }
        connection.query_phase(true);
        let mut rows = query.fetch(&mut *connection);
        let mut observations = Vec::new();
        let mut bytes = 0_usize;
        while let Some(row) = rows.try_next().await? {
            let json: String = row.try_get("observation_json")?;
            bytes = bytes.saturating_add(json.len());
            if bytes > crate::plugin::routing::MAX_GROUP_ROUTING_JSON_BYTES {
                tracing::warn!(
                    stage = "quota_observation_payload_limit",
                    bytes,
                    budget = crate::plugin::routing::MAX_GROUP_ROUTING_JSON_BYTES,
                    account_count = candidates.len(),
                    "quota observations exceed existing routing input budget; using native routing"
                );
                return Err(AppError::BadRequest(
                    "quota_observation_payload_limit".into(),
                ));
            }
            let value: RoutingQuotaObservation = serde_json::from_str(&json).map_err(|_| {
                AppError::internal("quota_observations_routing_quota_observations_1")
            })?;
            observations.push((row.try_get("valid_until")?, value));
        }
        drop(rows);
        connection.finish();
        Ok(QuotaBatch {
            cutoff: now,
            rows: observations.into(),
        })
    }
}

#[cfg(test)]
pub(super) mod tests;
