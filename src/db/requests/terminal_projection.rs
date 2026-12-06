use super::super::*;
use super::terminal_timings::{ProjectionStage, TerminalProjectionTimings};

pub(super) const TERMINAL_CLAIM_TTL_MILLIS: i64 = 300_000;

// Bind positions are selected by the two in-process callers, never input SQL.
pub(super) fn terminal_claim_eligibility(
    owner_parameter: usize,
    now_parameter: usize,
    deferred_operational_events: bool,
) -> String {
    let operational_gate = if deferred_operational_events {
        " AND NOT EXISTS (SELECT 1 FROM proxy_operational_terminals o WHERE o.request_id=terminal_projection_outbox.request_id AND o.request_created_at=terminal_projection_outbox.created_at AND o.tenant_id=terminal_projection_outbox.tenant_id AND o.key_id=terminal_projection_outbox.key_id AND o.finished_event_pending=1)"
    } else {
        ""
    };
    format!(
        "projected_at IS NULL AND (lease_owner IS NULL OR lease_owner <> ${owner_parameter}) AND (lease_expires_at IS NULL OR lease_expires_at <= ${now_parameter}){operational_gate}"
    )
}

pub(super) async fn try_fence_operational_events_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<bool, AppError> {
    if transaction.as_mut().backend_name() == "PostgreSQL" {
        let locked = sqlx::query("SELECT q.id FROM request_records q JOIN request_record_locators l ON l.id=q.id AND l.created_at=q.created_at AND l.tenant_id=q.tenant_id AND l.key_id=q.key_id WHERE l.id=$1 FOR UPDATE OF q SKIP LOCKED")
            .bind(request_id).fetch_optional(&mut **transaction).await?;
        if locked.is_none() {
            let live: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM request_records q JOIN request_record_locators l ON l.id=q.id AND l.created_at=q.created_at AND l.tenant_id=q.tenant_id AND l.key_id=q.key_id WHERE l.id=$1",
            ).bind(request_id).fetch_one(&mut **transaction).await?;
            if live != 0 {
                return Ok(false);
            }
        }
    }
    let pending: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM proxy_operational_terminals WHERE request_id=$1 AND finished_event_pending=1)
             + (SELECT COUNT(*) FROM request_record_locators WHERE id=$1 AND finished_event_envelope_json IS NOT NULL)",
    )
    .bind(request_id)
    .fetch_one(&mut **transaction)
    .await?;
    Ok(pending == 0)
}

pub(super) async fn enqueue_unknown_terminal_projection_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    sqlx::query(
        "INSERT INTO terminal_projection_outbox (request_id, reservation_id, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, terminal_cause_code, response_object, account_projected_at)
         SELECT r.id, p.reservation_id, p.tenant_id, p.key_id, p.account_id, r.created_at, o.completed_at, r.model, r.protocol, o.status_code, COALESCE(o.error_code, ''), COALESCE(o.upstream_account_id, ''), COALESCE(o.model_route_id, ''), o.duration_ms, 0, 0, 0, 0, NULL, NULL, 0, '', r.service_tier, r.currency, 0, 'not_observed', COALESCE(r.conversation_cluster_id, 'unlinked:' || r.key_id), o.terminal_cause_code, o.response_object, o.completed_at
         FROM pending_proxy_settlements p
         JOIN request_records r ON r.id = p.request_id AND r.tenant_id = p.tenant_id AND r.key_id = p.key_id AND r.reservation_id = p.reservation_id
         JOIN proxy_operational_terminals o ON o.request_id = p.request_id AND o.request_created_at = r.created_at AND o.tenant_id = p.tenant_id AND o.key_id = p.key_id AND o.account_id = p.account_id AND o.reservation_id = p.reservation_id AND o.owner_token = p.owner_token AND o.fence = p.fence AND o.contract_digest = p.contract_digest
         WHERE p.request_id = $1 AND p.state = 'pending' AND p.unknown_reason IS NOT NULL AND r.completed_at IS NULL
         ON CONFLICT(request_id) DO NOTHING",
    )
    .bind(request_id)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

pub(super) async fn enqueue_terminal_projection_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    let inserted = sqlx::query(
        "INSERT INTO terminal_projection_outbox (request_id, reservation_id, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, terminal_cause_code, response_object, account_projected_at)
         SELECT r.id, r.reservation_id, r.tenant_id, r.key_id, u.account_id, r.created_at, COALESCE(o.completed_at, r.completed_at), r.model, r.protocol, COALESCE(o.status_code, r.status_code), COALESCE(o.error_code, r.error_code, ''), COALESCE(o.upstream_account_id, r.upstream_account_id, ''), COALESCE(o.model_route_id, r.model_route_id, ''), COALESCE(o.duration_ms, r.duration_ms, 0), r.input_tokens, r.output_tokens, r.cached_input_tokens, r.cache_write_tokens, r.cache_known_read_tokens, r.cache_known_input_tokens, r.billed_units, r.billing_unit, r.service_tier, r.currency, r.cost_micros, COALESCE(r.usage_basis, ''), COALESCE(r.conversation_cluster_id, 'unlinked:' || r.key_id), COALESCE(o.terminal_cause_code, r.terminal_cause_code), COALESCE(o.response_object, r.response_object), CASE WHEN u.enforcement_mode = 'prepaid' THEN r.completed_at ELSE m.projected_at END
         FROM request_records r JOIN usage_reservations u ON u.id = r.reservation_id LEFT JOIN metered_usage_projection_outbox m ON m.reservation_id = u.id LEFT JOIN proxy_operational_terminals o ON o.request_id = r.id AND o.request_created_at = r.created_at AND o.tenant_id = r.tenant_id AND o.key_id = r.key_id AND o.reservation_id = r.reservation_id
         WHERE r.id = $1 AND r.completed_at IS NOT NULL
         ON CONFLICT(request_id) DO UPDATE SET completed_at = excluded.completed_at, status_code = excluded.status_code, error_code = excluded.error_code, upstream_account_id = excluded.upstream_account_id, model_route_id = excluded.model_route_id, duration_ms = excluded.duration_ms, input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens, cached_input_tokens = excluded.cached_input_tokens, cache_write_tokens = excluded.cache_write_tokens, cache_known_read_tokens = excluded.cache_known_read_tokens, cache_known_input_tokens = excluded.cache_known_input_tokens, generation_units = excluded.generation_units, billing_unit = excluded.billing_unit, service_tier = excluded.service_tier, cost_micros = excluded.cost_micros, usage_basis = excluded.usage_basis, session_id = excluded.session_id, terminal_cause_code = excluded.terminal_cause_code, response_object = excluded.response_object, account_projected_at = excluded.account_projected_at, projected_at = NULL, statistics_outcome = NULL, lease_owner = NULL, lease_expires_at = NULL
         WHERE terminal_projection_outbox.tenant_id = excluded.tenant_id AND terminal_projection_outbox.key_id = excluded.key_id AND terminal_projection_outbox.account_id = excluded.account_id AND terminal_projection_outbox.reservation_id = excluded.reservation_id AND terminal_projection_outbox.currency = excluded.currency AND terminal_projection_outbox.usage_basis = 'not_observed'
           AND EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id = excluded.request_id AND p.state = 'pending' AND p.unknown_reason IS NOT NULL)",
    )
    .bind(request_id)
    .execute(&mut **transaction)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "terminal projection evidence is missing".into(),
        ));
    }
    sqlx::query("UPDATE metered_usage_projection_outbox SET lease_owner = 'terminal-v118', lease_expires_at = 9223372036854775807 WHERE reservation_id IN (SELECT reservation_id FROM terminal_projection_outbox WHERE request_id = $1) AND projected_at IS NULL")
        .bind(request_id).execute(&mut **transaction).await?;
    Ok(())
}

pub(super) async fn statistics_pruned_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    created_at: i64,
) -> Result<bool, AppError> {
    let pruned: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM observability_prune_boundaries WHERE scope = 'global' AND before_day > $1",
    )
    .bind(created_at / 86_400_000)
    .fetch_one(&mut **transaction)
    .await?;
    Ok(pruned != 0)
}

impl Database {
    pub(crate) async fn publish_pending_proxy_started_events(&self) -> Result<(), AppError> {
        if self.legacy163_mode()? {
            return Ok(());
        }
        let deferred = self.can_drain_deferred_terminal_events();
        let candidates = if deferred {
            "SELECT id, created_at, tenant_id, key_id, CAST(0 AS BIGINT) AS generation FROM (
                SELECT id, created_at, tenant_id, key_id FROM request_records
                WHERE started_event_pending=1 ORDER BY created_at,id LIMIT 32
             ) starts
             UNION
             SELECT request_id, request_created_at, tenant_id, key_id, CAST(0 AS BIGINT) AS generation FROM (
                SELECT request_id, request_created_at, tenant_id, key_id FROM proxy_operational_terminals
                WHERE finished_event_pending=1 ORDER BY request_created_at,request_id LIMIT 32
             ) finishes
             UNION
             SELECT id, created_at, tenant_id, key_id, CAST(0 AS BIGINT) AS generation FROM (
                SELECT id, created_at, tenant_id, key_id FROM request_record_locators
                WHERE finished_event_envelope_json IS NOT NULL ORDER BY created_at,id LIMIT 32
             ) settled
             UNION
             SELECT id, created_at, tenant_id, key_id, CAST(1 AS BIGINT) AS generation FROM (
                SELECT id, created_at, tenant_id, key_id FROM generation_jobs
                WHERE request_event_envelope_json IS NOT NULL ORDER BY created_at,id LIMIT 32
             ) jobs
             ORDER BY created_at,id LIMIT 32"
        } else {
            "SELECT id,created_at,tenant_id,key_id,CAST(0 AS BIGINT) AS generation FROM request_records WHERE started_event_pending=1 ORDER BY created_at,id LIMIT 32"
        };
        let rows = sqlx::query(candidates).fetch_all(&self.pool).await?;
        for row in rows {
            let id: String = row.try_get("id")?;
            let created_at: i64 = row.try_get("created_at")?;
            let tenant_id: String = row.try_get("tenant_id")?;
            let key_id: String = row.try_get("key_id")?;
            let mut transaction = self.begin_write_transaction().await?;
            if row.try_get::<i64, _>("generation")? != 0 {
                use crate::db::history_immutable_outbox::{
                    FrozenGenerationEvents, FrozenOperationalEvents,
                };
                let query = match self.backend {
                    DatabaseBackend::PostgreSql => {
                        "SELECT request_event_envelope_json FROM generation_jobs WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND request_event_envelope_json IS NOT NULL FOR UPDATE SKIP LOCKED"
                    }
                    DatabaseBackend::Sqlite => {
                        "SELECT request_event_envelope_json FROM generation_jobs WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND request_event_envelope_json IS NOT NULL"
                    }
                };
                let envelope = sqlx::query_scalar::<_, String>(query)
                    .bind(&id)
                    .bind(created_at)
                    .bind(&tenant_id)
                    .bind(&key_id)
                    .fetch_optional(&mut *transaction)
                    .await?;
                let Some(envelope) = envelope else {
                    continue;
                };
                FrozenOperationalEvents::lock_mode(&mut transaction).await?;
                if !super::lifecycle::try_request_event_cursor(&mut transaction).await? {
                    transaction.rollback().await?;
                    continue;
                }
                FrozenGenerationEvents::publish(
                    &mut transaction,
                    &envelope,
                    (&tenant_id, &key_id, &id),
                )
                .await?;
                let ack = sqlx::query("UPDATE generation_jobs SET request_event_envelope_json=NULL WHERE id=$1 AND request_event_envelope_json=$2")
                    .bind(&id).bind(&envelope).execute(&mut *transaction).await?;
                if ack.rows_affected() != 1 {
                    return Err(AppError::storage("history_generation_event_ack"));
                }
                transaction.commit().await?;
                continue;
            }
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                // Never wait behind a terminal owner or hold its row while
                // waiting for the global observation cursor.
                let locked = sqlx::query("SELECT id FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED")
                    .bind(&id).bind(created_at).bind(&tenant_id).bind(&key_id)
                    .fetch_optional(&mut *transaction).await?;
                if locked.is_none() {
                    // A frozen receipt survives pruning of its request partition.
                    // Keep skipping a busy live row; a missing row has no writer
                    // to serialize with and the receipt CAS protects publication.
                    if !deferred {
                        continue;
                    }
                    let still_live: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
                        .bind(&id).bind(created_at).bind(&tenant_id).bind(&key_id)
                        .fetch_one(&mut *transaction).await?;
                    if still_live != 0 {
                        continue;
                    }
                }
            }
            if deferred {
                use crate::db::history_immutable_outbox::{
                    FrozenOperationalEvents, TerminalEventAuthority,
                };
                let locator_query = match self.backend {
                    DatabaseBackend::PostgreSql => {
                        "SELECT finished_event_envelope_json FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED"
                    }
                    DatabaseBackend::Sqlite => {
                        "SELECT finished_event_envelope_json FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4"
                    }
                };
                let settled = sqlx::query_scalar::<_, Option<String>>(locator_query)
                    .bind(&id)
                    .bind(created_at)
                    .bind(&tenant_id)
                    .bind(&key_id)
                    .fetch_optional(&mut *transaction)
                    .await?;
                if settled.is_none() && matches!(self.backend, DatabaseBackend::PostgreSql) {
                    let found: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
                        .bind(&id).bind(created_at).bind(&tenant_id).bind(&key_id)
                        .fetch_one(&mut *transaction).await?;
                    if found != 0 {
                        continue;
                    }
                }
                let settled = settled.flatten();
                let operational = sqlx::query_scalar::<_, String>(
                    "SELECT finished_event_envelope_json FROM proxy_operational_terminals WHERE request_id=$1 AND request_created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_pending=1",
                )
                    .bind(&id).bind(created_at).bind(&tenant_id).bind(&key_id)
                    .fetch_optional(&mut *transaction).await?;
                let selected = match (settled, operational) {
                    (Some(settled), Some(operational)) => {
                        if FrozenOperationalEvents::follows_operational(&settled)? {
                            Some((operational, TerminalEventAuthority::Operational))
                        } else {
                            Some((settled, TerminalEventAuthority::Settled))
                        }
                    }
                    (Some(settled), None) => Some((settled, TerminalEventAuthority::Settled)),
                    (None, Some(operational)) => {
                        Some((operational, TerminalEventAuthority::Operational))
                    }
                    (None, None) => None,
                };
                if let Some((envelope, authority)) = selected {
                    if authority == TerminalEventAuthority::Operational
                        && matches!(self.backend, DatabaseBackend::PostgreSql)
                        && sqlx::query("SELECT request_id FROM proxy_operational_terminals WHERE request_id=$1 AND finished_event_pending=1 FOR UPDATE SKIP LOCKED")
                            .bind(&id).fetch_optional(&mut *transaction).await?.is_none()
                    {
                        continue;
                    }
                    let identity = (tenant_id.as_str(), key_id.as_str(), id.as_str());
                    FrozenOperationalEvents::lock_mode(&mut transaction).await?;
                    if !super::lifecycle::try_request_event_cursor(&mut transaction).await? {
                        transaction.rollback().await?;
                        continue;
                    }
                    let ack_sql = match authority {
                        TerminalEventAuthority::Operational => {
                            FrozenOperationalEvents::publish(&mut transaction, &envelope, identity)
                                .await?;
                            "UPDATE proxy_operational_terminals SET finished_event_pending=0,finished_event_envelope_json=NULL WHERE request_id=$1 AND request_created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_pending=1"
                        }
                        TerminalEventAuthority::Settled => {
                            FrozenOperationalEvents::publish_as(
                                &mut transaction,
                                &envelope,
                                identity,
                                authority,
                            )
                            .await?;
                            "UPDATE request_record_locators SET finished_event_envelope_json=NULL WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_envelope_json IS NOT NULL"
                        }
                    };
                    let acknowledged = sqlx::query(ack_sql)
                        .bind(&id)
                        .bind(created_at)
                        .bind(&tenant_id)
                        .bind(&key_id)
                        .execute(&mut *transaction)
                        .await?;
                    if acknowledged.rows_affected() != 1 {
                        return Err(AppError::storage("history_operational_event_ack_conflict"));
                    }
                    transaction.commit().await?;
                    continue;
                }
            }
            let prepared = super::lifecycle::prepare_pending_started_in_transaction(
                &mut transaction,
                &id,
                true,
            )
            .await?;
            if !super::lifecycle::try_request_event_cursor(&mut transaction).await? {
                transaction.rollback().await?;
                continue;
            }
            crate::db::history_immutable_outbox::PreparedEventCapture::publish(
                &mut transaction,
                prepared,
                unix_millis(),
            )
            .await?;
            transaction.commit().await?;
        }
        Ok(())
    }

    pub(crate) async fn recover_unknown_terminal_projections(
        &self,
        after: Option<&str>,
    ) -> Result<Option<String>, AppError> {
        let rows = sqlx::query(
            "SELECT p.request_id,
                    CAST(CASE WHEN p.state = 'pending' AND p.unknown_reason IS NOT NULL
                         AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t WHERE t.request_id = p.request_id)
                         THEN 1 ELSE 0 END AS BIGINT) AS missing
             FROM pending_proxy_settlements p
             WHERE p.request_id > $1 ORDER BY p.request_id LIMIT 32",
        )
        .bind(after.unwrap_or(""))
        .fetch_all(&self.pool)
        .await?;
        let next = if rows.len() == 32 {
            rows.last()
                .map(|row| row.try_get::<String, _>("request_id"))
                .transpose()?
        } else {
            None
        };
        for row in rows {
            if row.try_get::<i64, _>("missing")? == 0 {
                continue;
            }
            let request_id: String = row.try_get("request_id")?;
            let mut transaction = self.begin_write_transaction().await?;
            sqlx::query("UPDATE request_records SET completed_at = completed_at WHERE id = $1 AND completed_at IS NULL")
                .bind(&request_id).execute(&mut *transaction).await?;
            enqueue_unknown_terminal_projection_in_transaction(&mut transaction, &request_id)
                .await?;
            transaction.commit().await?;
        }
        Ok(next)
    }

    pub async fn claim_terminal_projection_tasks(
        &self,
        lease_owner: Uuid,
        limit: i64,
    ) -> Result<Vec<Uuid>, AppError> {
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        let suffix = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE SKIP LOCKED",
            DatabaseBackend::Sqlite => "",
        };
        let eligibility =
            terminal_claim_eligibility(1, 3, self.can_drain_deferred_terminal_events());
        let statement = format!(
            "UPDATE terminal_projection_outbox SET lease_owner = $1, lease_expires_at = $2, attempts = attempts + 1 WHERE request_id IN (SELECT request_id FROM terminal_projection_outbox WHERE {eligibility} ORDER BY completed_at, request_id LIMIT $4{suffix}) RETURNING request_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(lease_owner.to_string())
            .bind(now.saturating_add(TERMINAL_CLAIM_TTL_MILLIS))
            .bind(now)
            .bind(limit)
            .fetch_all(&mut *transaction)
            .await
            .inspect_err(|error| {
                let sqlstate = error.as_database_error().and_then(|db| db.code());
                let sqlstate = sqlstate.as_deref().filter(|code| {
                    code.len() == 5
                        && code
                            .bytes()
                            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
                });
                tracing::error!(sqlstate, "terminal projection claim database failure");
            })?;
        transaction.commit().await?;
        rows.into_iter()
            .map(|row| parse_uuid(row.try_get("request_id")?))
            .collect()
    }

    pub async fn project_claimed_terminal_projection_task(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        self.project_claimed_terminal_projection_with_timings(lease_owner, request_id)
            .await
            .0
    }

    pub(crate) async fn project_claimed_terminal_projection_with_timings(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> (Result<bool, AppError>, TerminalProjectionTimings) {
        let mut timings = TerminalProjectionTimings::new();
        let result: Result<bool, AppError> = async {
        if !self
            .project_terminal_account_receipt(lease_owner, request_id)
            .await?
        {
            return Ok(false);
        }
        timings.enter(ProjectionStage::TxBegin);
        let mut transaction = self.begin_write_transaction().await?;
        timings.enter(ProjectionStage::StatsGate);
        lock_request_stats_projection_writer_in_transaction(&mut transaction).await?;
        let request_id = request_id.to_string();
        let owner = lease_owner.to_string();
        if self.can_drain_deferred_terminal_events()
            && !try_fence_operational_events_in_transaction(&mut transaction, &request_id).await?
        {
            transaction.rollback().await?;
            self.release_terminal_projection_lease(&request_id, &owner).await?;
            return Ok(false);
        }
        timings.enter(ProjectionStage::OutboxClaim);
        let now = unix_millis();
        let claimed = sqlx::query(
            "UPDATE terminal_projection_outbox SET lease_owner = lease_owner WHERE request_id = $1 AND projected_at IS NULL AND lease_owner = $2 AND lease_expires_at > $3 RETURNING tenant_id, key_id, account_id, reservation_id, cost_micros, account_projected_at, created_at, completed_at",
        )
        .bind(&request_id)
        .bind(&owner)
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(task) = claimed else {
            timings.enter(ProjectionStage::Commit);
            transaction.commit().await?;
            return Ok(false);
        };
        timings.enter(ProjectionStage::FactProjection);
        let created_at: i64 = task.try_get("created_at")?;
        let pruned = statistics_pruned_in_transaction(&mut transaction, created_at).await?;
        // Lock the existing contribution once without issuing a no-op UPDATE
        // (which would also run history capture triggers). Preserve the exact
        // unknown-placeholder replacement predicate while checking existence.
        let fact_lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE OF f",
            DatabaseBackend::Sqlite => "",
        };
        let existing_fact = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT CAST(CASE WHEN f.input_tokens = 0 AND f.output_tokens = 0 AND f.cached_input_tokens = 0 AND f.cache_write_tokens = 0 AND f.cost_micros = 0 AND EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id = f.request_id AND p.tenant_id = f.tenant_id AND p.key_id = f.key_id AND p.unknown_reason IS NOT NULL) THEN 1 ELSE 0 END AS BIGINT) AS replaceable FROM request_stats_facts f WHERE f.request_id = $1{fact_lock}"
        )))
        .bind(&request_id)
        .fetch_optional(&mut *transaction)
        .await?;
        let replacing_unknown = existing_fact
            .as_ref()
            .map(|row| row.try_get::<i64, _>("replaceable"))
            .transpose()?
            == Some(1);
        if existing_fact.is_some() && !replacing_unknown {
            return Err(AppError::Conflict(
                "unacknowledged terminal projection already has a fact".into(),
            ));
        }
        if !pruned {
            if replacing_unknown {
                super::metered_projection::project_metered_request_fact_in_transaction(
                    &mut transaction,
                    &request_id,
                    true,
                    -1,
                )
                .await?;
            }
            let inserted = sqlx::query(
                "INSERT INTO request_stats_facts (request_id, tenant_id, key_id, created_at, model, protocol, status_class, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, session_id)
                 SELECT request_id, tenant_id, key_id, created_at, model, protocol, CASE WHEN status_code BETWEEN 200 AND 399 AND error_code = '' THEN 'success' ELSE 'failure' END, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, CASE WHEN (status_code < 200 OR status_code >= 400 OR error_code <> '') AND usage_basis <> 'provider_reported' THEN 0 ELSE cost_micros END, session_id
                 FROM terminal_projection_outbox WHERE request_id = $1 ON CONFLICT(request_id) DO UPDATE SET status_class = excluded.status_class, error_code = excluded.error_code, upstream_account_id = excluded.upstream_account_id, model_route_id = excluded.model_route_id, duration_ms = excluded.duration_ms, input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens, cached_input_tokens = excluded.cached_input_tokens, cache_write_tokens = excluded.cache_write_tokens, cache_known_read_tokens = excluded.cache_known_read_tokens, cache_known_input_tokens = excluded.cache_known_input_tokens, generation_units = excluded.generation_units, billing_unit = excluded.billing_unit, service_tier = excluded.service_tier, cost_micros = excluded.cost_micros
                 WHERE request_stats_facts.tenant_id = excluded.tenant_id AND request_stats_facts.key_id = excluded.key_id AND request_stats_facts.currency = excluded.currency AND EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id = excluded.request_id AND p.unknown_reason IS NOT NULL)",
            )
            .bind(&request_id)
            .execute(&mut *transaction)
            .await?;
            if inserted.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "unacknowledged terminal projection already has a fact".into(),
                ));
            }
            super::metered_projection::project_metered_request_fact_in_transaction(
                &mut transaction,
                &request_id,
                true,
                1,
            )
            .await?;
        }
        timings.enter(ProjectionStage::AckUpdate);
        let _tenant_id: String = task.try_get("tenant_id")?;
        let _key_id: String = task.try_get("key_id")?;
        // The claimed outbox row and its acknowledgement are the financial
        // publication fence; semantic projections also use this event kind.
        let acknowledged = sqlx::query(
            "UPDATE terminal_projection_outbox SET projected_at = $1, statistics_outcome = $2, lease_owner = NULL, lease_expires_at = NULL WHERE request_id = $3 AND projected_at IS NULL AND lease_owner = $4 AND account_projected_at IS NOT NULL",
        )
        .bind(now)
        .bind(if pruned { "pruned" } else { "applied" })
        .bind(&request_id)
        .bind(&owner)
        .execute(&mut *transaction)
        .await?;
        if acknowledged.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "terminal projection owner changed".into(),
            ));
        }
        timings.enter(ProjectionStage::NativeCapture);
        super::super::history_immutable_outbox::capture_native_in_transaction(
            &mut transaction,
            &request_id,
        )
        .await?;
        let pending_started = super::lifecycle::prepare_pending_started_in_transaction(&mut transaction, &request_id, !self.legacy163_mode()?).await?;
        timings.enter(ProjectionStage::EventPrepare);
        let draft_cursor = crate::db::RequestEventCursor {
            event_id: Uuid::nil().to_string(),
            event_at: task.try_get("completed_at")?,
        };
        let draft_row = sqlx::query(
            r#"SELECT CAST($1 AS TEXT) AS event_id, CAST(tenant_id AS TEXT) AS tenant_id, CAST(key_id AS TEXT) AS key_id, CAST(request_id AS TEXT) AS request_id, CAST($2 AS BIGINT) AS event_at, CAST('projected' AS TEXT) AS event_kind, CAST(protocol AS TEXT) AS protocol, CAST(model AS TEXT) AS model, CAST(status_code AS BIGINT) AS status_code, CAST(duration_ms AS BIGINT) AS duration_ms, CAST(input_tokens AS BIGINT) AS input_tokens, CAST(output_tokens AS BIGINT) AS output_tokens, CAST(cost_micros AS BIGINT) AS cost_micros, CAST(NULLIF(error_code, '') AS TEXT) AS error_code FROM terminal_projection_outbox WHERE request_id = $3"#,
        )
        .bind(&draft_cursor.event_id)
        .bind(draft_cursor.event_at)
        .bind(&request_id)
        .fetch_optional(&mut *transaction)
        .await?;
        let prepared = match draft_row.as_ref() {
            Some(row) => Some(
                crate::db::history_immutable_outbox::EventDraft::from_row(row)?
                    .prepare(&mut transaction)
                    .await?,
            ),
            None => None,
        };
        if self.can_drain_deferred_terminal_events()
            && !super::lifecycle::try_request_event_cursor(&mut transaction).await?
        {
            transaction.rollback().await?;
            self.release_terminal_projection_lease(&request_id, &owner).await?;
            return Ok(false);
        }
        timings.enter(ProjectionStage::EventPublish);
        crate::db::history_immutable_outbox::PreparedEventCapture::publish_pair(
            &mut transaction, pending_started, prepared, now, task.try_get("completed_at")?,
        ).await?;
        timings.enter(ProjectionStage::Commit);
        transaction.commit().await?;
        Ok(true)
        }.await;
        timings.finish(result.is_err());
        (result, timings)
    }

    async fn release_terminal_projection_lease(
        &self,
        request_id: &str,
        owner: &str,
    ) -> Result<(), AppError> {
        sqlx::query("UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL WHERE request_id=$1 AND lease_owner=$2 AND projected_at IS NULL")
            .bind(request_id)
            .bind(owner)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn project_terminal_account_receipt(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = unix_millis();
        let task = sqlx::query("UPDATE terminal_projection_outbox SET lease_owner = lease_owner WHERE request_id = $1 AND projected_at IS NULL AND lease_owner = $2 AND lease_expires_at > $3 RETURNING reservation_id, account_id, key_id, cost_micros, account_projected_at")
            .bind(request_id.to_string()).bind(lease_owner.to_string()).bind(now).fetch_optional(&mut *transaction).await?;
        let Some(task) = task else {
            return Ok(false);
        };
        if task
            .try_get::<Option<i64>, _>("account_projected_at")?
            .is_none()
        {
            let reservation_id: String = task.try_get("reservation_id")?;
            let account_id: String = task.try_get("account_id")?;
            let key_id: String = task.try_get("key_id")?;
            let cost_micros: i64 = task.try_get("cost_micros")?;
            let matched: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM metered_usage_projection_outbox WHERE reservation_id = $1 AND account_id = $2 AND key_id = $3 AND actual_micros = $4 AND projected_at IS NULL AND lease_owner = 'terminal-v118'")
                .bind(&reservation_id).bind(&account_id).bind(&key_id).bind(cost_micros).fetch_one(&mut *transaction).await?;
            if matched != 1 {
                return Err(AppError::Conflict(
                    "terminal account receipt does not match its settlement".into(),
                ));
            }
            super::super::billing::project_account_usage_in_transaction(
                &mut transaction,
                &account_id,
                cost_micros,
                now,
            )
            .await?;
            let acknowledged = sqlx::query("UPDATE metered_usage_projection_outbox SET projected_at = $1, lease_owner = NULL, lease_expires_at = NULL WHERE reservation_id = $2 AND projected_at IS NULL AND lease_owner = 'terminal-v118'")
                .bind(now).bind(&reservation_id).execute(&mut *transaction).await?;
            if acknowledged.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "terminal account receipt ownership changed".into(),
                ));
            }
            sqlx::query("UPDATE terminal_projection_outbox SET account_projected_at = $1 WHERE request_id = $2")
                .bind(now).bind(request_id.to_string()).execute(&mut *transaction).await?;
        }
        transaction.commit().await?;
        Ok(true)
    }
}
