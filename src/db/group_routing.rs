//! Strategy selection follows authorization; these queries never grant routes.
use super::queued_reads::Read;
use super::{AppError, Database, GroupRoutingStrategy};
use sqlx::Row;
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct CandidateGroupStrategy {
    pub id: String,
    pub priority: i32,
    pub version: i64,
    pub strategy: GroupRoutingStrategy,
    pub health: String,
    pub generation: i64,
}

#[derive(Clone)]
pub(crate) struct ScopedTransientHealthSignal {
    pub(crate) account_id: Uuid,
    pub(crate) generation: i64,
    pub(crate) policy_scope: String,
    pub(crate) signal: TransientHealthSignal,
}

/// A stored signal only applies to its policy scope and aligned time window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TransientHealthSignal {
    sample_count: i64,
    ewma_micros: i64,
    last_observed_at: i64,
    recovery_successes: i64,
    revision: i64,
    transient_window_ms: i64,
    window_started_at: i64,
}

impl TransientHealthSignal {
    pub(crate) fn for_group_routing_window(
        self,
        now_ms: i64,
        window_ms: u64,
    ) -> crate::plugin::routing::GroupRoutingTransientSignal {
        if i64::try_from(window_ms).ok() != Some(self.transient_window_ms)
            || crate::plugin::routing::transient_health_window_start(now_ms, window_ms)
                != Some(self.window_started_at)
        {
            return crate::plugin::routing::GroupRoutingTransientSignal::default();
        }
        crate::plugin::routing::GroupRoutingTransientSignal {
            sample_count: self.sample_count.max(0) as u64,
            ewma_micros: self.ewma_micros.clamp(0, 1_000_000) as u32,
            last_observed_at: self.last_observed_at.max(0),
            recovery_successes: self.recovery_successes.max(0) as u64,
            revision: self.revision.max(0) as u64,
        }
        .in_current_window(now_ms, window_ms)
    }
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn hold_group_snapshot_pool_for_tests(
        &self,
    ) -> Vec<super::request_connection::RequestConnection> {
        let mut held = Vec::new();
        for _ in 0..self.pool.options().get_max_connections() {
            held.push(self.pool.acquire().await.expect("test pool connection"));
        }
        held
    }
    #[cfg(test)]
    pub(crate) async fn candidate_group_strategy(
        &self,
        tenant_id: Uuid,
        route_id: Uuid,
        account_id: Uuid,
    ) -> Result<Option<CandidateGroupStrategy>, AppError> {
        Ok(self
            .candidate_group_strategies(tenant_id, &[(route_id, account_id, 1)])
            .await?
            .pop()
            .map(|(_, _, binding)| binding))
    }

    /// One SQL statement pins priorities, membership, nullable configuration
    /// and versions for the entire candidate set on both database backends.
    pub(crate) async fn candidate_group_strategies(
        &self,
        tenant_id: Uuid,
        candidates: &[(Uuid, Uuid, i64)],
    ) -> Result<Vec<(Uuid, Uuid, CandidateGroupStrategy)>, AppError> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        if candidates.len() > 1024 {
            return Err(AppError::BadRequest(
                "group routing candidate limit exceeded".into(),
            ));
        }
        // The query returns a set. Never reorder a request's candidates or
        // share its selection seed, session preference or resulting plan.
        let mut scope = candidates.to_vec();
        scope.sort_unstable();
        scope.dedup();
        let (mut connection, sender) = match self
            .queued_read(&self.pool.group_reads.bindings, (tenant_id, scope))
            .await?
        {
            Read::Query(connection, sender) => (connection, sender),
            Read::Shared(bindings) => return Ok(bindings),
        };
        let values = (0..candidates.len())
            .map(|index| {
                format!(
                    "(${},${},CAST(${} AS BIGINT))",
                    index * 3 + 2,
                    index * 3 + 3,
                    index * 3 + 4
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let statement = format!("WITH input(route_id,account_id,generation) AS (VALUES {values}), candidate_scope AS (
            SELECT DISTINCT input.route_id, input.account_id, input.generation,
                CASE WHEN a.status <> 'active' OR a.credential_generation <> input.generation THEN 'authentication'
                     WHEN COALESCE(h.consecutive_failures,0) = 0 THEN 'healthy'
                     ELSE h.last_failure_kind END AS health
            FROM input
            JOIN model_routes r ON r.id = input.route_id AND r.tenant_id = $1
            JOIN upstream_accounts a ON a.id = input.account_id AND a.tenant_id = $1
            LEFT JOIN upstream_account_health h ON h.upstream_account_id = a.id AND h.credential_generation = input.generation AND h.transport_revision = a.updated_at
        ), bindings AS (
            SELECT c.route_id, c.account_id, g.id, g.routing_priority, g.strategy_version, g.routing_strategy, 'provider' AS kind, c.health, c.generation
            FROM candidate_scope c
            JOIN model_route_included_provider_groups inclusion ON inclusion.model_route_id = c.route_id AND inclusion.tenant_id = $1
            JOIN provider_groups g ON g.id = inclusion.provider_group_id AND g.tenant_id = $1
            JOIN upstream_account_provider_groups m ON m.tenant_id = $1 AND m.provider_group_id = g.id AND m.upstream_account_id = c.account_id
            WHERE g.routing_strategy IS NOT NULL
            UNION ALL
            SELECT c.route_id, c.account_id, g.id, g.routing_priority, g.strategy_version, g.routing_strategy, 'route' AS kind, c.health, c.generation
            FROM candidate_scope c
            JOIN model_route_group_memberships m ON m.model_route_id = c.route_id AND m.tenant_id = $1
            JOIN route_groups g ON g.id = m.route_group_id AND g.tenant_id = $1
            WHERE g.routing_strategy IS NOT NULL
        ), ranked AS (
            SELECT bindings.*, ROW_NUMBER() OVER (PARTITION BY route_id, account_id, generation ORDER BY routing_priority DESC, id ASC, kind ASC) AS position FROM bindings
        ) SELECT route_id, account_id, id, routing_priority, strategy_version, routing_strategy, kind, health, generation
            FROM ranked WHERE position = 1");
        // Interpolation contains only host-generated placeholder positions;
        // every identifier value remains a bound parameter.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement)).bind(tenant_id.to_string());
        for (route, account, generation) in candidates {
            query = query
                .bind(route.to_string())
                .bind(account.to_string())
                .bind(*generation);
        }
        connection.query_phase(true);
        let rows = query.fetch_all(&mut *connection).await?;
        connection.finish();
        let bindings = rows
            .into_iter()
            .map(|row| {
                Ok((
                    Uuid::parse_str(&row.try_get::<String, _>("route_id")?).map_err(|_| {
                        AppError::internal("group_routing_candidate_group_strategies_1")
                    })?,
                    Uuid::parse_str(&row.try_get::<String, _>("account_id")?).map_err(|_| {
                        AppError::internal("group_routing_candidate_group_strategies_2")
                    })?,
                    CandidateGroupStrategy {
                        id: format!(
                            "{}:{}",
                            row.try_get::<String, _>("id")?,
                            row.try_get::<String, _>("kind")?
                        ),
                        priority: row.try_get("routing_priority")?,
                        version: row.try_get("strategy_version")?,
                        health: row.try_get("health")?,
                        generation: row.try_get("generation")?,
                        strategy: serde_json::from_str(
                            &row.try_get::<String, _>("routing_strategy")?,
                        )
                        .map_err(|_| {
                            AppError::internal("group_routing_candidate_group_strategies_3")
                        })?,
                    },
                ))
            })
            .collect::<Result<Vec<_>, AppError>>()?;
        if sender.receiver_count() != 0 {
            let _ = sender.send(bindings.clone());
        }
        Ok(bindings)
    }

    /// Read only exact v2 policy scopes. The legacy schema-103 signal table is
    /// intentionally excluded so rolling old writers can never feed v2
    /// short-window decisions.
    pub(crate) async fn group_routing_v2_transient_signals(
        &self,
        scopes: &[(Uuid, i64, String)],
    ) -> Result<Vec<ScopedTransientHealthSignal>, AppError> {
        if scopes.is_empty() {
            return Ok(Vec::new());
        }
        if scopes.len() > 1024 {
            return Err(AppError::internal(
                "group_routing_group_routing_v2_transient_signals_1",
            ));
        }
        // Each policy scope already includes tenant, route, group, strategy
        // version and plugin fingerprint. Keep multiplicity intact.
        let mut key = scopes.to_vec();
        key.sort_unstable();
        let (mut connection, sender) = match self
            .queued_read(&self.pool.group_reads.signals, key)
            .await?
        {
            Read::Query(connection, sender) => (connection, sender),
            Read::Shared(signals) => return Ok(signals),
        };
        let values = (0..scopes.len())
            .map(|index| {
                format!(
                    "(${},CAST(${} AS BIGINT),${})",
                    index * 3 + 1,
                    index * 3 + 2,
                    index * 3 + 3
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let statement = format!(
            "WITH input(account_id,generation,policy_scope) AS (VALUES {values})
             SELECT input.account_id, input.generation, input.policy_scope,
                    signal.sample_count, signal.ewma_micros, signal.last_observed_at,
                    signal.recovery_successes, signal.revision,
                    signal.transient_window_ms, signal.window_started_at
               FROM input
               JOIN upstream_accounts account ON account.id = input.account_id
                    AND account.status = 'active'
                    AND account.credential_generation = input.generation
               JOIN group_routing_v2_transient_health_signals signal
                 ON signal.upstream_account_id = input.account_id
                AND signal.credential_generation = input.generation
                AND signal.policy_scope = input.policy_scope"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
        for (account, generation, policy_scope) in scopes {
            query = query
                .bind(account.to_string())
                .bind(*generation)
                .bind(policy_scope);
        }
        connection.query_phase(true);
        let rows = query.fetch_all(&mut *connection).await?;
        connection.finish();
        let signals = rows
            .into_iter()
            .map(|row| {
                Ok(ScopedTransientHealthSignal {
                    account_id: Uuid::parse_str(&row.try_get::<String, _>("account_id")?).map_err(
                        |_| {
                            AppError::internal("group_routing_group_routing_v2_transient_signals_1")
                        },
                    )?,
                    generation: row.try_get("generation")?,
                    policy_scope: row.try_get("policy_scope")?,
                    signal: TransientHealthSignal {
                        sample_count: row.try_get("sample_count")?,
                        ewma_micros: row.try_get("ewma_micros")?,
                        last_observed_at: row.try_get("last_observed_at")?,
                        recovery_successes: row.try_get("recovery_successes")?,
                        revision: row.try_get("revision")?,
                        transient_window_ms: row.try_get("transient_window_ms")?,
                        window_started_at: row.try_get("window_started_at")?,
                    },
                })
            })
            .collect::<Result<Vec<_>, AppError>>()?;
        if sender.receiver_count() != 0 {
            let _ = sender.send(signals.clone());
        }
        Ok(signals)
    }
}

#[cfg(test)]
mod tests;
