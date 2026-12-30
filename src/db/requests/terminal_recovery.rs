use super::super::*;
use super::terminal_stats_write::{
    ExactEventStep, TERMINAL_CLAIM_TTL_MILLIS, TerminalWriteMode, terminal_claim_eligibility,
};

// An earlier unknown placeholder can be replaced while its settlement is
// still unresolved. Its applied outcome is not a deferred notification.
pub(super) const NO_UNKNOWN_SETTLEMENT: &str = "NOT EXISTS (
    SELECT 1 FROM pending_proxy_settlements p
    WHERE p.request_id=t.request_id AND p.unknown_reason IS NOT NULL)";

// Session attribution can change after settlement; the original usage
// dimensions cannot. The inspector and notification publisher share this test.
pub(super) const SUCCESS_FACT_MATCH: &str = "
    f.request_id=t.request_id AND f.tenant_id=t.tenant_id AND f.key_id=t.key_id AND f.created_at=t.created_at
    AND t.usage_basis='provider_reported' AND t.status_code BETWEEN 200 AND 399 AND t.error_code=''
    AND f.status_class='success' AND f.error_code='' AND f.model=t.model AND f.protocol=t.protocol
    AND f.upstream_account_id=t.upstream_account_id AND f.model_route_id=t.model_route_id
    AND f.duration_ms=t.duration_ms AND f.service_tier=t.service_tier AND f.currency=t.currency
    AND f.input_tokens=t.input_tokens AND f.output_tokens=t.output_tokens AND f.cost_micros=t.cost_micros
    AND f.cached_input_tokens=t.cached_input_tokens AND f.cache_write_tokens=t.cache_write_tokens
    AND f.cache_known_read_tokens IS NOT DISTINCT FROM t.cache_known_read_tokens
    AND f.cache_known_input_tokens IS NOT DISTINCT FROM t.cache_known_input_tokens
    AND f.generation_units=t.generation_units AND f.billing_unit=t.billing_unit";

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalRecoveryIdentity {
    pub request_id: Uuid,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub account_id: Uuid,
    pub reservation_id: Uuid,
    pub created_at: i64,
}

#[derive(Debug, serde::Serialize)]
pub struct TerminalRecoveryReport {
    pub state: &'static str,
    pub account_acknowledged: bool,
    pub statistics_acknowledged: bool,
    pub fact_exists: bool,
    pub applied: bool,
    pub replay_applied: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct TerminalRecoveryBatch {
    pub from_created_at: i64,
    pub to_created_at: i64,
    pub after: Option<(i64, Uuid)>,
    pub limit: i64,
    pub events_only: bool,
    pub apply: bool,
}

#[derive(Default, Debug, serde::Serialize)]
pub struct TerminalRecoveryBatchReport {
    pub examined: usize,
    pub eligible: usize,
    pub applied: usize,
    pub events_pending: usize,
    /// Active leases skipped without waiting. Rescan this window after release.
    pub busy: usize,
    pub conflicts: usize,
    /// Last examined identity, not a completion watermark.
    pub next: Option<(i64, Uuid)>,
}

// Bound the size of each VALUES relation and the interval between a write and
// its verification. This is not a claim size: only one item is ever leased.
const INSPECTION_WINDOW: usize = 32;

enum RecoveryAttempt {
    Observed(TerminalRecoveryReport),
    Verify { applied: bool },
}

// Exact recovery is operator-initiated. Never log the manifest, envelope,
// SQL, or error Display: any of these can contain customer data.
fn recovery_failure(stage: &'static str, category: &'static str) {
    tracing::warn!(stage, category, "exact terminal recovery incomplete");
}

impl TerminalRecoveryBatchReport {
    fn record(
        &mut self,
        result: Result<TerminalRecoveryReport, AppError>,
        events_only: bool,
    ) -> Result<(), AppError> {
        match result {
            Ok(result) => {
                let target = if events_only {
                    "event_pending"
                } else {
                    "eligible"
                };
                self.eligible += usize::from(result.applied || result.state == target);
                self.applied += usize::from(result.applied);
                self.events_pending += usize::from(result.state == "event_pending");
                self.busy += usize::from(result.state == "busy");
            }
            Err(AppError::Conflict(_)) => self.conflicts += 1,
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

impl Database {
    /// One atomic, read-only inspection. A missing identity is never widened.
    pub async fn inspect_terminal_recovery(
        &self,
        identity: TerminalRecoveryIdentity,
    ) -> Result<TerminalRecoveryReport, AppError> {
        self.inspect_terminal_with_owner(identity, false, None)
            .await
            .map(|(report, _)| report)
    }

    async fn inspect_terminal_with_owner(
        &self,
        identity: TerminalRecoveryIdentity,
        require_completed: bool,
        transaction: Option<&mut Transaction<'_, Any>>,
    ) -> Result<(TerminalRecoveryReport, Option<String>), AppError> {
        let mut rows = self
            .terminal_inspection_rows(&[identity], require_completed, transaction, false)
            .await?;
        Self::decode_terminal_inspection(rows.pop().as_ref())
    }

    // Called only after the original writer locked the leased outbox row.
    // Account and fact ACKs commit separately: neither can trust the earlier
    // pool snapshot or a request_id alone.
    pub(super) async fn verify_locked_terminal_stats(
        &self,
        transaction: &mut Transaction<'_, Any>,
        identity: TerminalRecoveryIdentity,
        owner: Uuid,
    ) -> Result<(), AppError> {
        let (current, claimed_owner) = self
            .inspect_terminal_with_owner(identity, true, Some(transaction))
            .await?;
        if current.state != "busy"
            || claimed_owner != Some(owner.to_string())
            || current.statistics_acknowledged
            || current.fact_exists
        {
            return Err(AppError::Conflict(
                "terminal stats recovery source changed".into(),
            ));
        }
        Ok(())
    }

    // Each predecessor, projected ACK and queued cursor turn has its own
    // transaction. Never carry authorization from the previous snapshot.
    pub(super) async fn verify_locked_terminal_events(
        &self,
        tx: &mut Transaction<'_, Any>,
        identity: TerminalRecoveryIdentity,
        owner: Option<&str>,
    ) -> Result<(), AppError> {
        let rows = self
            .terminal_inspection_rows(&[identity], true, Some(tx), true)
            .await?;
        let (current, claimed) = Self::decode_terminal_inspection(rows.first())?;
        let expected = if owner.is_some() {
            "busy"
        } else {
            "event_pending"
        };
        if rows.len() != 1
            || current.state != expected
            || (owner.is_some() && claimed.as_deref() != owner)
            || !current.account_acknowledged
            || !current.statistics_acknowledged
            || !current.fact_exists
        {
            return Err(AppError::Conflict(
                "terminal event authority changed".into(),
            ));
        }
        Ok(())
    }

    async fn terminal_inspection_rows(
        &self,
        identities: &[TerminalRecoveryIdentity],
        require_completed: bool,
        transaction: Option<&mut Transaction<'_, Any>>,
        locked_events: bool,
    ) -> Result<Vec<AnyRow>, AppError> {
        if identities.is_empty() {
            return Ok(Vec::new());
        }
        // Literal decoded i64 timestamps enable plan-time partition pruning
        // even under force_generic_plan. Bind all five UUID dimensions.
        let mut values = Vec::with_capacity(identities.len());
        let mut times = Vec::with_capacity(identities.len());
        for (i, identity) in identities.iter().enumerate() {
            let [request, tenant, key, account, reservation] = [1, 2, 3, 4, 5].map(|n| i * 5 + n);
            let time = identity.created_at;
            values.push(format!("(CAST(${request} AS TEXT),CAST(${tenant} AS TEXT),CAST(${key} AS TEXT),CAST(${account} AS TEXT),CAST(${reservation} AS TEXT),CAST({time} AS BIGINT))"));
            times.push(time.to_string());
        }
        let values = values.join(",");
        let times = times.join(",");
        // The batch candidate query supplies these predicates for historical
        // recovery. The exact operation has no window or candidate lookup.
        let settled = if require_completed {
            " WHERE r.completed_at IS NOT NULL AND COALESCE(r.error_code,'')=''"
        } else {
            ""
        };
        let (fact, pending) = if locked_events {
            let lock = match self.backend {
                DatabaseBackend::PostgreSql => {
                    " FOR UPDATE OF t,r,o,f SKIP LOCKED FOR SHARE OF u SKIP LOCKED"
                }
                DatabaseBackend::Sqlite => "",
            };
            (
                format!("JOIN request_stats_facts f ON {SUCCESS_FACT_MATCH}"),
                format!(
                    " AND t.projected_at IS NULL AND t.account_projected_at IS NOT NULL AND t.statistics_outcome='applied'{lock}"
                ),
            )
        } else if transaction.is_some() {
            (String::new(), " AND t.statistics_outcome IS NULL".into())
        } else {
            (String::new(), String::new())
        };
        let statement = format!("WITH wanted(request_id,tenant_id,key_id,account_id,reservation_id,created_at) AS (VALUES {values})
          SELECT t.request_id,t.account_projected_at,t.projected_at,t.statistics_outcome,t.lease_owner,t.lease_expires_at,t.cost_micros,
            CAST(CASE WHEN t.usage_basis='provider_reported' AND t.status_code BETWEEN 200 AND 399
              AND t.error_code='' AND r.status_code=t.status_code AND r.input_tokens=t.input_tokens
              AND r.output_tokens=t.output_tokens AND r.cost_micros=t.cost_micros AND r.usage_basis=t.usage_basis
              AND r.cached_input_tokens=t.cached_input_tokens AND r.cache_write_tokens=t.cache_write_tokens
              AND COALESCE(r.cache_known_read_tokens,-1)=COALESCE(t.cache_known_read_tokens,-1)
              AND COALESCE(r.cache_known_input_tokens,-1)=COALESCE(t.cache_known_input_tokens,-1)
              AND r.model=t.model AND r.protocol=t.protocol AND r.currency=t.currency
              AND o.status_code=t.status_code AND COALESCE(o.error_code,'')='' AND u.status='settled' AND u.actual_micros=t.cost_micros
              AND {NO_UNKNOWN_SETTLEMENT}
              THEN 1 ELSE 0 END AS BIGINT) AS trusted,
            (SELECT COUNT(*) FROM ledger_entries l WHERE l.account_id=t.account_id AND l.key_id=t.key_id AND l.source=t.reservation_id AND l.kind='usage') AS ledger_count,
            (SELECT CAST(COALESCE(SUM(l.amount_micros),0) AS BIGINT) FROM ledger_entries l WHERE l.account_id=t.account_id AND l.key_id=t.key_id AND l.source=t.reservation_id AND l.kind='usage') AS ledger_amount,
            (SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id=t.request_id) AS facts,
            (SELECT COUNT(*) FROM request_stats_facts f WHERE {SUCCESS_FACT_MATCH}) AS matching_facts,
            (SELECT COUNT(*) FROM metered_usage_projection_outbox m WHERE m.reservation_id=t.reservation_id AND m.account_id=t.account_id AND m.key_id=t.key_id AND m.actual_micros=t.cost_micros AND m.projected_at IS NULL AND m.lease_owner='terminal-v118') AS receipts,
            (SELECT COUNT(*) FROM observability_prune_boundaries b WHERE b.scope='global' AND b.before_day > t.created_at / 86400000) AS pruned
          FROM wanted w JOIN terminal_projection_outbox t
            ON t.request_id=w.request_id AND t.tenant_id=w.tenant_id AND t.key_id=w.key_id AND t.account_id=w.account_id AND t.reservation_id=w.reservation_id AND t.created_at=w.created_at
          JOIN request_records r ON r.id=t.request_id AND r.created_at IN ({times}) AND r.created_at=t.created_at AND r.tenant_id=t.tenant_id AND r.key_id=t.key_id AND r.reservation_id=t.reservation_id
          JOIN usage_reservations u ON u.id=t.reservation_id AND u.account_id=t.account_id AND u.key_id=t.key_id
          JOIN proxy_operational_terminals o ON o.request_id=t.request_id AND o.request_created_at=t.created_at AND o.tenant_id=t.tenant_id AND o.key_id=t.key_id AND o.account_id=t.account_id AND o.reservation_id=t.reservation_id
          {fact}{settled}{pending}
          ");
        let mut query = sqlx::query(sqlx::AssertSqlSafe(statement)).persistent(false);
        for identity in identities {
            query = query
                .bind(identity.request_id.to_string())
                .bind(identity.tenant_id.to_string())
                .bind(identity.key_id.to_string())
                .bind(identity.account_id.to_string())
                .bind(identity.reservation_id.to_string());
        }
        Ok(match transaction {
            Some(tx) => query.fetch_all(&mut **tx).await?,
            None => query.fetch_all(&self.pool).await?,
        })
    }

    fn decode_terminal_inspection(
        row: Option<&AnyRow>,
    ) -> Result<(TerminalRecoveryReport, Option<String>), AppError> {
        let Some(row) = row else {
            return Err(AppError::Conflict(
                "terminal recovery identity or source is missing".into(),
            ));
        };
        let cost: i64 = row.try_get("cost_micros")?;
        if row.try_get::<i64, _>("trusted")? != 1
            || row.try_get::<i64, _>("ledger_count")? != 1
            || cost.checked_neg() != Some(row.try_get::<i64, _>("ledger_amount")?)
        {
            return Err(AppError::Conflict(
                "terminal recovery source or ledger does not match".into(),
            ));
        }
        let account_acknowledged = row
            .try_get::<Option<i64>, _>("account_projected_at")?
            .is_some();
        let published = row.try_get::<Option<i64>, _>("projected_at")?.is_some();
        let statistics_acknowledged = published
            || row
                .try_get::<Option<String>, _>("statistics_outcome")?
                .as_deref()
                == Some("applied");
        let fact_count = row.try_get::<i64, _>("facts")?;
        if fact_count != row.try_get::<i64, _>("matching_facts")?
            || fact_count > 1
            || (!account_acknowledged && row.try_get::<i64, _>("receipts")? != 1)
        {
            return Err(AppError::Conflict(
                "terminal recovery receipt or fact identity conflicts".into(),
            ));
        }
        let fact_exists = fact_count == 1;
        let pruned = row.try_get::<i64, _>("pruned")? != 0;
        let owner = row.try_get::<Option<String>, _>("lease_owner")?;
        let busy = owner.is_some()
            && row
                .try_get::<Option<i64>, _>("lease_expires_at")?
                .is_some_and(|until| until > unix_millis());
        let state = if published {
            "already_done"
        } else if pruned {
            "pruned"
        } else if busy {
            "busy"
        } else if statistics_acknowledged {
            "event_pending"
        } else {
            "eligible"
        };
        if fact_exists && !statistics_acknowledged {
            return Err(AppError::Conflict(
                "terminal recovery has an unacknowledged existing fact".into(),
            ));
        }
        if statistics_acknowledged && !fact_exists && !pruned {
            return Err(AppError::Conflict(
                "terminal recovery acknowledged fact is missing".into(),
            ));
        }
        if statistics_acknowledged && !account_acknowledged {
            return Err(AppError::Conflict(
                "terminal recovery acknowledgements conflict".into(),
            ));
        }
        Ok((
            TerminalRecoveryReport {
                state,
                account_acknowledged,
                statistics_acknowledged,
                fact_exists,
                applied: false,
                replay_applied: false,
            },
            owner,
        ))
    }

    async fn unclaimed_terminal_report(
        &self,
        identity: TerminalRecoveryIdentity,
        events_only: bool,
    ) -> Result<TerminalRecoveryReport, AppError> {
        let (mut current, _) = self
            .inspect_terminal_with_owner(identity, events_only, None)
            .await?;
        if current.state == "eligible" {
            current.state = "not_claimed";
        }
        Ok(current)
    }

    pub async fn recover_one_terminal_stats_write(
        &self,
        identity: TerminalRecoveryIdentity,
        apply: bool,
    ) -> Result<TerminalRecoveryReport, AppError> {
        self.recover_exact_terminal(identity, apply, false, &[])
            .await
    }

    /// Historical projection of one reviewed identity, without draining even
    /// its predecessors. Repeating an event_pending item is read-only.
    pub async fn recover_one_terminal_stats_only(
        &self,
        identity: TerminalRecoveryIdentity,
        apply: bool,
    ) -> Result<TerminalRecoveryReport, AppError> {
        let (before, _) = self
            .inspect_terminal_with_owner(identity, true, None)
            .await?;
        self.finish_terminal_recovery(
            identity,
            apply,
            TerminalWriteMode::HistoricalStats(Some(identity)),
            before,
        )
        .await
    }

    pub(in crate::db) async fn resume_reviewed_body_completion(
        &self,
        request_id: Uuid,
        tenant_id: Uuid,
        key_id: Uuid,
        created_at: i64,
    ) -> Result<(), AppError> {
        if !self.terminal_stats_write_enabled {
            return Ok(());
        }
        let row = sqlx::query(
            "SELECT account_id,reservation_id FROM terminal_projection_outbox
             WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4
               AND projected_at IS NULL AND account_projected_at IS NOT NULL
               AND statistics_outcome='applied'",
        )
        .bind(request_id.to_string())
        .bind(tenant_id.to_string())
        .bind(key_id.to_string())
        .bind(created_at)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(());
        };
        let identity = TerminalRecoveryIdentity {
            request_id,
            tenant_id,
            key_id,
            created_at,
            account_id: parse_uuid(row.try_get("account_id")?)?,
            reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
        };
        // The archive-only schema check does not install the event drain gates.
        self.verify_startup_capabilities(crate::db::capability::CapabilityRole::Maintenance)
            .await?;
        let publisher = self
            .clone()
            .with_deferred_request_events(self.deferred_request_events)?;
        if !publisher.can_drain_archive_events() {
            return Err(AppError::storage("reviewed_body_event_schema_unverified"));
        }
        publisher
            .recover_exact_terminal(identity, true, true, &[])
            .await?;
        Ok(())
    }

    async fn recover_exact_terminal(
        &self,
        identity: TerminalRecoveryIdentity,
        apply: bool,
        events_only: bool,
        mut cursor_backoff_ms: &[u64],
    ) -> Result<TerminalRecoveryReport, AppError> {
        let inspect = || self.inspect_terminal_with_owner(identity, events_only, None);
        let (mut before, _) = inspect()
            .await
            .inspect_err(|e| recovery_failure("inspect", e.diagnostic_category()))?;
        // Each commit may expose another ordered predecessor of projected.
        // On lock contention leave the writer lease and attempt count alone.
        while apply && matches!(before.state, "eligible" | "event_pending") {
            if events_only && before.state != "event_pending" {
                return Ok(before);
            }
            match self
                .publish_exact_request_event(identity, events_only)
                .await
                .inspect_err(|e| recovery_failure("publish", e.diagnostic_category()))?
            {
                ExactEventStep::Clear => break,
                ExactEventStep::Published => {
                    (before, _) = inspect().await.inspect_err(|e| {
                        recovery_failure("verify_publication", e.diagnostic_category())
                    })?;
                }
                ExactEventStep::CursorBusy => {
                    let Some((&delay, rest)) = cursor_backoff_ms.split_first() else {
                        recovery_failure("publish", "cursor_busy");
                        return self.unclaimed_terminal_report(identity, events_only).await;
                    };
                    // The publisher has rolled back and returned its connection.
                    // Recheck this identity, never select a replacement.
                    cursor_backoff_ms = rest;
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    (before, _) = inspect().await.inspect_err(|e| {
                        recovery_failure("recheck_cursor", e.diagnostic_category())
                    })?;
                }
                ExactEventStep::Blocked => {
                    recovery_failure("publish", "blocked");
                    return self.unclaimed_terminal_report(identity, events_only).await;
                }
            }
        }
        let mode = if events_only {
            TerminalWriteMode::ExactEvents(identity)
        } else {
            TerminalWriteMode::Exact(identity)
        };
        self.finish_terminal_recovery(identity, apply, mode, before)
            .await
            .inspect_err(|e| recovery_failure("project", e.diagnostic_category()))
    }

    #[cfg(test)]
    pub(in crate::db) async fn write_claimed_events_for_test(
        &self,
        owner: Uuid,
        id: TerminalRecoveryIdentity,
    ) -> Result<bool, AppError> {
        self.write_terminal_stats_with_recovery(
            owner,
            id.request_id.into(),
            TerminalWriteMode::ExactEvents(id),
        )
        .await
        .0
    }

    async fn finish_terminal_recovery(
        &self,
        identity: TerminalRecoveryIdentity,
        apply: bool,
        mode: TerminalWriteMode,
        before: TerminalRecoveryReport,
    ) -> Result<TerminalRecoveryReport, AppError> {
        match self
            .recover_terminal_task(identity, apply, mode, before)
            .await?
        {
            RecoveryAttempt::Observed(report) => Ok(report),
            RecoveryAttempt::Verify { applied } => {
                let (mut after, _) = self
                    .inspect_terminal_with_owner(identity, mode.requires_completed(), None)
                    .await?;
                after.applied = applied;
                Ok(after)
            }
        }
    }

    async fn inspect_terminal_window(
        &self,
        identities: &[TerminalRecoveryIdentity],
        require_completed: bool,
    ) -> Result<std::collections::HashMap<Uuid, AnyRow>, AppError> {
        let rows = self
            .terminal_inspection_rows(identities, require_completed, None, false)
            .await?;
        rows.into_iter()
            .map(|row| Ok((parse_uuid(row.try_get("request_id")?)?, row)))
            .collect()
    }

    /// The manifest is the entire selection. Never refill a completed slot
    /// from the time window, even when resuming after a partial commit.
    pub async fn recover_reviewed_terminal_events(
        &self,
        batch: TerminalRecoveryBatch,
        identities: &[TerminalRecoveryIdentity],
    ) -> Result<TerminalRecoveryBatchReport, AppError> {
        let window = batch.from_created_at..batch.to_created_at;
        let mut requests = std::collections::HashSet::new();
        let mut reservations = std::collections::HashSet::new();
        if !batch.events_only
            || batch.after.is_some()
            || identities.is_empty()
            || identities.len() > INSPECTION_WINDOW
            || batch.limit != identities.len() as i64
            || identities.iter().any(|id| {
                !window.contains(&id.created_at)
                    || !requests.insert(id.request_id)
                    || !reservations.insert(id.reservation_id)
            })
            || !identities.is_sorted_by_key(|id| (id.created_at, id.request_id))
        {
            return Err(AppError::BadRequest(
                "invalid terminal event manifest".into(),
            ));
        }

        // One snapshot checks every identity, settlement and fact before any
        // lease or event. Retain no database locks across independent writes.
        let rows = self
            .inspect_terminal_window(identities, true)
            .await
            .inspect_err(|e| recovery_failure("read_manifest", e.diagnostic_category()))?;
        let mut report = TerminalRecoveryBatchReport::default();
        let mut pending = Vec::new();
        for &id in identities {
            let (before, _) = Self::decode_terminal_inspection(rows.get(&id.request_id))
                .inspect_err(|e| recovery_failure("verify_manifest", e.diagnostic_category()))?;
            report.examined += 1;
            report.next = Some((id.created_at, id.request_id));
            match before.state {
                "already_done" => {}
                "event_pending" if batch.apply => pending.push(id),
                "event_pending" => report.record(Ok(before), true)?,
                state => {
                    recovery_failure("verify_manifest", state);
                    return Err(AppError::Conflict("terminal event not ready".into()));
                }
            }
        }
        for id in pending {
            // Only the pinned repair gets a bounded delay for a busy cursor.
            // Sharing this budget across predecessors prevents a retry loop.
            let result = self
                .recover_exact_terminal(id, true, true, &[100, 300, 900])
                .await?;
            if result.state != "already_done" {
                recovery_failure("verify_projection", result.state);
                return Err(AppError::Conflict("terminal event not confirmed".into()));
            }
            report.record(Ok(result), true)?;
        }
        Ok(report)
    }

    /// Walk successful, settled request candidates in a half-open creation window.
    /// Only the current item is leased. A failed page can restart at the same
    /// cursor; committed rows are no longer candidates for that stage.
    pub async fn recover_terminal_stats_batch(
        &self,
        batch: TerminalRecoveryBatch,
    ) -> Result<TerminalRecoveryBatchReport, AppError> {
        let window = batch.from_created_at..batch.to_created_at;
        if window.is_empty()
            || batch.limit <= 0
            || batch.after.is_some_and(|(time, _)| !window.contains(&time))
        {
            return Err(AppError::BadRequest(
                "invalid terminal recovery window".into(),
            ));
        }
        let stage = if batch.events_only {
            "t.statistics_outcome='applied'"
        } else {
            "t.statistics_outcome IS NULL"
        };
        let lower = batch.after.map_or(batch.from_created_at, |(time, _)| time);
        let upper = batch.to_created_at;
        // Keep the ordered request partition as the driver even for broad
        // windows. The outbox PK makes LIMIT 1 exact, not a candidate cap.
        // Its reservation_id is NOT NULL: null-safe equality is equivalent
        // here and keeps the reservation check residual to the request probe.
        let reservation_match = match self.backend {
            DatabaseBackend::PostgreSql => "t.reservation_id IS NOT DISTINCT FROM r.reservation_id",
            DatabaseBackend::Sqlite => "t.reservation_id=r.reservation_id",
        };
        let matched = format!(
            "t.request_id=r.id AND t.created_at=r.created_at AND t.tenant_id=r.tenant_id
             AND t.key_id=r.key_id AND {reservation_match}
             AND t.projected_at IS NULL AND {stage}"
        );
        let join = match self.backend {
            DatabaseBackend::PostgreSql => format!(
                "CROSS JOIN LATERAL (
                    SELECT request_id,tenant_id,key_id,account_id,reservation_id,created_at
                    FROM terminal_projection_outbox t WHERE {matched} LIMIT 1
                 ) t"
            ),
            DatabaseBackend::Sqlite => format!("JOIN terminal_projection_outbox t ON {matched}"),
        };
        let statement = format!(
            "SELECT t.request_id,t.tenant_id,t.key_id,t.account_id,t.reservation_id,t.created_at
             FROM request_records r {join}
             WHERE r.created_at >= {lower} AND r.created_at < {upper}
               AND (r.created_at,r.id) > ({lower},$1)
               AND r.completed_at IS NOT NULL AND r.status_code BETWEEN 200 AND 399
               AND (r.error_code IS NULL OR r.error_code='') AND r.usage_basis='provider_reported'
             ORDER BY r.created_at,r.id LIMIT $2"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .persistent(false)
            .bind(
                batch
                    .after
                    .map_or_else(String::new, |(_, id)| id.to_string()),
            )
            .bind(batch.limit)
            .fetch_all(&self.pool)
            .await?;
        let mut report = TerminalRecoveryBatchReport::default();
        let mode = if batch.events_only {
            TerminalWriteMode::Worker
        } else {
            TerminalWriteMode::HistoricalStats(None)
        };
        for window in rows.chunks(INSPECTION_WINDOW) {
            let identities = window
                .iter()
                .map(|row| {
                    Ok(TerminalRecoveryIdentity {
                        request_id: parse_uuid(row.try_get("request_id")?)?,
                        tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                        key_id: parse_uuid(row.try_get("key_id")?)?,
                        account_id: parse_uuid(row.try_get("account_id")?)?,
                        reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
                        created_at: row.try_get("created_at")?,
                    })
                })
                .collect::<Result<Vec<_>, AppError>>()?;
            if batch.events_only && batch.apply {
                // A pending finished envelope gates the ordinary worker claim.
                // Reinspect each identity and drain its ordered predecessors
                // under the exact publisher's locks. Never fall back to stats.
                for identity in identities {
                    report.next = Some((identity.created_at, identity.request_id));
                    report.examined += 1;
                    report.record(
                        self.recover_exact_terminal(identity, true, true, &[]).await,
                        true,
                    )?;
                }
                continue;
            }
            let before = self.inspect_terminal_window(&identities, false).await?;
            let mut verify = Vec::new();
            let mut outcomes = Vec::new();
            for identity in identities {
                report.next = Some((identity.created_at, identity.request_id));
                report.examined += 1;
                let result =
                    match Self::decode_terminal_inspection(before.get(&identity.request_id)) {
                        Ok((before, _)) => {
                            self.recover_terminal_task(identity, batch.apply, mode, before)
                                .await
                        }
                        Err(error) => Err(error),
                    };
                match result {
                    Ok(RecoveryAttempt::Verify { applied }) => {
                        verify.push(identity);
                        outcomes.push(applied);
                    }
                    Ok(RecoveryAttempt::Observed(current)) => {
                        report.record(Ok(current), batch.events_only)?
                    }
                    Err(error) => report.record(Err(error), batch.events_only)?,
                }
            }
            // The writer's return value, not a later observation of a receipt
            // possibly published by another worker, determines applied count.
            let after = self.inspect_terminal_window(&verify, false).await?;
            for (identity, applied) in verify.into_iter().zip(outcomes) {
                let result = Self::decode_terminal_inspection(after.get(&identity.request_id)).map(
                    |(mut current, _)| {
                        current.applied = applied;
                        current
                    },
                );
                report.record(result, batch.events_only)?;
            }
        }
        Ok(report)
    }

    async fn recover_terminal_task(
        &self,
        identity: TerminalRecoveryIdentity,
        apply: bool,
        mode: TerminalWriteMode,
        before: TerminalRecoveryReport,
    ) -> Result<RecoveryAttempt, AppError> {
        let eligible = match mode {
            TerminalWriteMode::Exact(_) => matches!(before.state, "eligible" | "event_pending"),
            TerminalWriteMode::HistoricalStats(_) => before.state == "eligible",
            TerminalWriteMode::Worker | TerminalWriteMode::ExactEvents(_) => {
                before.state == "event_pending"
            }
        };
        if !apply || !eligible {
            return Ok(RecoveryAttempt::Observed(before));
        }
        let owner = Uuid::now_v7();
        let now = unix_millis();
        let suffix = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE SKIP LOCKED",
            DatabaseBackend::Sqlite => "",
        };
        // The stats-only stage never publishes an event. The normal worker and
        // notification-only retries still fence the pending finished envelope.
        let eligibility = terminal_claim_eligibility(
            7,
            9,
            self.can_drain_deferred_terminal_events()
                && !matches!(mode, TerminalWriteMode::HistoricalStats(_)),
        );
        let stage = if before.statistics_acknowledged {
            "statistics_outcome='applied'"
        } else {
            "statistics_outcome IS NULL"
        };
        let statement = format!(
            "UPDATE terminal_projection_outbox SET lease_owner=$7,lease_expires_at=$8,attempts=attempts+1 WHERE request_id IN (SELECT request_id FROM terminal_projection_outbox WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND account_id=$4 AND reservation_id=$5 AND created_at=$6 AND {stage} AND {eligibility}{suffix}) RETURNING request_id"
        );
        let claim = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.account_id.to_string())
            .bind(identity.reservation_id.to_string())
            .bind(identity.created_at)
            .bind(owner.to_string())
            .bind(now.saturating_add(TERMINAL_CLAIM_TTL_MILLIS))
            .bind(now);
        // A single PostgreSQL UPDATE ... SKIP LOCKED is already atomic. Keep
        // SQLite's immediate writer transaction and exact recovery unchanged.
        let claimed = if matches!(self.backend, DatabaseBackend::PostgreSql)
            && !matches!(
                mode,
                TerminalWriteMode::Exact(_) | TerminalWriteMode::ExactEvents(_)
            ) {
            !claim.fetch_all(&self.pool).await?.is_empty()
        } else {
            let mut tx = self.begin_write_transaction().await?;
            let claimed = claim.fetch_optional(&mut *tx).await?.is_some();
            tx.commit().await?;
            claimed
        };
        if !claimed {
            return self
                .unclaimed_terminal_report(
                    identity,
                    matches!(mode, TerminalWriteMode::ExactEvents(_)),
                )
                .await
                .map(RecoveryAttempt::Observed);
        }
        // Recheck current authoritative source after claiming, before the
        // original writer performs any account update.
        let (current, claimed_owner) = self
            .inspect_terminal_with_owner(identity, mode.requires_completed(), None)
            .await?;
        // A changed/pruned source is read-only. The original writer still
        // independently validates ownership and expiry in its transaction.
        if current.state != "busy"
            || claimed_owner != Some(owner.to_string())
            || (before.statistics_acknowledged && !current.statistics_acknowledged)
        {
            // No manual ACK or lease rewrite: the claimed lease expires after
            // the shared five-minute TTL if the source changed after claim.
            return Ok(RecoveryAttempt::Observed(current));
        }
        let applied = self
            .write_terminal_stats_with_recovery(owner, identity.request_id.into(), mode)
            .await
            .0?;
        // A deferred or changed source is not authorization to try the writer
        // again. Verify idempotency only after a confirmed publication.
        let replay_applied = applied
            && matches!(mode, TerminalWriteMode::Exact(_))
            && self
                .write_claimed_terminal_stats_task(owner, identity.request_id)
                .await?;
        if replay_applied {
            return Err(AppError::Conflict(
                "terminal recovery replay applied twice".into(),
            ));
        }
        Ok(RecoveryAttempt::Verify { applied })
    }
}
