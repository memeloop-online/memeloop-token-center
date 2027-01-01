use super::super::*;
use super::terminal_recovery::{NO_UNKNOWN_SETTLEMENT, SUCCESS_FACT_MATCH};
use super::terminal_timings::{StatsWriteStage, TerminalStatsWriteTimings};

mod queued_notification;

pub(super) const TERMINAL_FACT_SELECT: &str =
    "SELECT request_id, tenant_id, key_id, created_at, model, protocol,
            CASE WHEN status_code BETWEEN 200 AND 399 AND error_code = '' THEN 'success' ELSE 'failure' END AS status_class,
            error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens,
            cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens,
            generation_units, billing_unit, service_tier, currency,
            CASE WHEN (status_code < 200 OR status_code >= 400 OR error_code <> '') AND usage_basis <> 'provider_reported'
                 THEN 0 ELSE cost_micros END AS cost_micros, session_id
       FROM terminal_projection_outbox WHERE request_id = $1";

pub(super) const TERMINAL_CLAIM_TTL_MILLIS: i64 = 300_000;
// Older successes remain eligible in the FIFO sweep.
const LIVE_STATS_WINDOW_MILLIS: i64 = 15 * 60 * 1_000;

fn paged_terminal_claim(
    claim: &str,
    facts_only: bool,
    live: bool,
    continuing: bool,
    direction: &str,
    marker: &str,
    replay: bool,
) -> String {
    // Match the completion/fact partial indexes. Attempts, leases and event
    // or settlement probes must not extend either index walk.
    let pending = if facts_only {
        "projected_at IS NULL AND statistics_outcome IS NULL AND usage_basis='provider_reported' AND error_code=''"
    } else {
        "projected_at IS NULL"
    };
    let seek = match (live, continuing) {
        (_, false) => "",
        (true, true) => "AND (completed_at,request_id) < ($7,$8)",
        (false, true) => {
            "AND (completed_at,request_id) > ($7,$8) AND (completed_at,request_id) <= ($9,$10)"
        }
    };
    let (end, tail) = if !live && !continuing {
        (
            ",end_at,end_id",
            format!(
                "CROSS JOIN (SELECT completed_at AS end_at, request_id AS end_id
                 FROM terminal_projection_outbox WHERE {pending}
                 ORDER BY completed_at DESC, request_id DESC LIMIT 1) tail"
            ),
        )
    } else {
        ("", String::new())
    };
    let page = if replay {
        // Exact keys from First, never a second scan of the moving head.
        "SELECT (k->>0)::bigint AS completed_at,k->>1 AS request_id
         FROM jsonb_array_elements($6::jsonb) AS keys(k)"
            .to_owned()
    } else {
        format!(
            "SELECT completed_at,request_id {marker} FROM terminal_projection_outbox AS src
             WHERE {pending} AND completed_at >= $5 {seek}
             ORDER BY src.completed_at {direction}, src.request_id {direction} LIMIT $6"
        )
    };
    // Return page boundaries even if no candidate survived the readiness checks.
    format!(
        "WITH page AS MATERIALIZED ({page}), claimed AS ({claim})
         SELECT page.*, claimed.request_id AS picked, claimed.account_projected_at {end}
         FROM page LEFT JOIN claimed USING (request_id) {tail}
         ORDER BY page.completed_at {direction}, page.request_id {direction}"
    )
}

#[derive(Clone, Copy)]
pub(crate) struct TerminalStatsClaim {
    pub(crate) request_id: Uuid,
    account_projected: bool,
    facts_only: bool,
}

impl From<Uuid> for TerminalStatsClaim {
    fn from(request_id: Uuid) -> Self {
        Self {
            request_id,
            account_projected: false,
            facts_only: false,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum TerminalWriteMode {
    Worker,
    Exact(super::TerminalRecoveryIdentity),
    ExactEvents(super::TerminalRecoveryIdentity),
    // Only recover-one carries a reviewed identity through both transactions.
    HistoricalStats(Option<super::TerminalRecoveryIdentity>),
}

impl TerminalWriteMode {
    pub(super) fn requires_completed(self) -> bool {
        matches!(self, Self::ExactEvents(_) | Self::HistoricalStats(Some(_)))
    }
}

pub(super) enum ExactEventStep {
    Clear,
    Published,
    Blocked,
    LockBusy,
}

impl ExactEventStep {
    // Only an exact repair consumes this result. Never hide a committed predecessor.
    fn rolled_back_busy(&mut self) {
        if matches!(self, Self::Blocked) {
            *self = Self::LockBusy;
        }
    }
}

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

fn pending_locator_event(archives: bool) -> &'static str {
    if archives {
        "(finished_event_envelope_json IS NOT NULL OR archive_event_envelope_json IS NOT NULL)"
    } else {
        "finished_event_envelope_json IS NOT NULL"
    }
}

// The event cursor serializes the publication attempt. A durable obligation
// visible at this boundary takes priority over projected. A producer
// concurrent with the publication can register later without waiting on
// stats write; the original drain still serializes its actual receipt and ACK.
pub(super) async fn terminal_events_are_delivered_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    archives: bool,
) -> Result<bool, AppError> {
    let locator_pending = pending_locator_event(archives);
    let clear: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CAST(CASE WHEN EXISTS (
            SELECT 1 FROM proxy_operational_terminals WHERE request_id=$1 AND finished_event_pending=1
         ) OR EXISTS (
            SELECT 1 FROM request_record_locators WHERE id=$1 AND {locator_pending}
         ) THEN 0 ELSE 1 END AS BIGINT)",
    )))
    .bind(request_id)
    .fetch_one(&mut **transaction)
    .await?;
    Ok(clear == 1)
}

pub(super) async fn enqueue_unknown_terminal_stats_write_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    locked_created_at: Option<i64>,
) -> Result<(), AppError> {
    // SQLite locks by id. PostgreSQL's owner lock supplies a decoded locator
    // timestamp; a literal lets even generic plans exclude unrelated leaves.
    let partition = if transaction.as_mut().backend_name() == "PostgreSQL" {
        let created_at = locked_created_at
            .ok_or_else(|| AppError::Conflict("terminal projection owner is missing".into()))?;
        format!(" AND r.created_at = {created_at}")
    } else {
        String::new()
    };
    let sql = format!(
        "INSERT INTO terminal_projection_outbox (request_id, reservation_id, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, terminal_cause_code, response_object, account_projected_at)
         SELECT r.id, p.reservation_id, p.tenant_id, p.key_id, p.account_id, r.created_at, o.completed_at, r.model, r.protocol, o.status_code, COALESCE(o.error_code, ''), COALESCE(o.upstream_account_id, ''), COALESCE(o.model_route_id, ''), o.duration_ms, 0, 0, 0, 0, NULL, NULL, 0, '', r.service_tier, r.currency, 0, 'not_observed', COALESCE(r.conversation_cluster_id, 'unlinked:' || r.key_id), o.terminal_cause_code, o.response_object, o.completed_at
         FROM pending_proxy_settlements p
         JOIN request_records r ON r.id = p.request_id AND r.tenant_id = p.tenant_id AND r.key_id = p.key_id AND r.reservation_id = p.reservation_id
         JOIN proxy_operational_terminals o ON o.request_id = p.request_id AND o.request_created_at = r.created_at AND o.tenant_id = p.tenant_id AND o.key_id = p.key_id AND o.account_id = p.account_id AND o.reservation_id = p.reservation_id AND o.owner_token = p.owner_token AND o.fence = p.fence AND o.contract_digest = p.contract_digest
         WHERE p.request_id = $1 AND p.state = 'pending' AND p.unknown_reason IS NOT NULL AND r.completed_at IS NULL{partition}
         ON CONFLICT(request_id) DO NOTHING",
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(false)
        .bind(request_id)
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

pub(super) async fn enqueue_terminal_stats_write_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    created_at: i64,
) -> Result<(), AppError> {
    let sql = format!(
        "INSERT INTO terminal_projection_outbox (request_id, reservation_id, tenant_id, key_id, account_id, created_at, completed_at, model, protocol, status_code, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, usage_basis, session_id, terminal_cause_code, response_object, account_projected_at)
         SELECT r.id, r.reservation_id, r.tenant_id, r.key_id, u.account_id, r.created_at, COALESCE(o.completed_at, r.completed_at), r.model, r.protocol, COALESCE(o.status_code, r.status_code), COALESCE(o.error_code, r.error_code, ''), COALESCE(o.upstream_account_id, r.upstream_account_id, ''), COALESCE(o.model_route_id, r.model_route_id, ''), COALESCE(o.duration_ms, r.duration_ms, 0), r.input_tokens, r.output_tokens, r.cached_input_tokens, r.cache_write_tokens, r.cache_known_read_tokens, r.cache_known_input_tokens, r.billed_units, r.billing_unit, r.service_tier, r.currency, r.cost_micros, COALESCE(r.usage_basis, ''), COALESCE(r.conversation_cluster_id, 'unlinked:' || r.key_id), COALESCE(o.terminal_cause_code, r.terminal_cause_code), COALESCE(o.response_object, r.response_object), CASE WHEN u.enforcement_mode = 'prepaid' THEN r.completed_at ELSE m.projected_at END
         FROM request_records r JOIN usage_reservations u ON u.id = r.reservation_id LEFT JOIN metered_usage_projection_outbox m ON m.reservation_id = u.id LEFT JOIN proxy_operational_terminals o ON o.request_id = r.id AND o.request_created_at = r.created_at AND o.tenant_id = r.tenant_id AND o.key_id = r.key_id AND o.reservation_id = r.reservation_id
         WHERE r.id = $1 AND r.created_at = {created_at} AND r.completed_at IS NOT NULL
         ON CONFLICT(request_id) DO UPDATE SET completed_at = excluded.completed_at, status_code = excluded.status_code, error_code = excluded.error_code, upstream_account_id = excluded.upstream_account_id, model_route_id = excluded.model_route_id, duration_ms = excluded.duration_ms, input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens, cached_input_tokens = excluded.cached_input_tokens, cache_write_tokens = excluded.cache_write_tokens, cache_known_read_tokens = excluded.cache_known_read_tokens, cache_known_input_tokens = excluded.cache_known_input_tokens, generation_units = excluded.generation_units, billing_unit = excluded.billing_unit, service_tier = excluded.service_tier, cost_micros = excluded.cost_micros, usage_basis = excluded.usage_basis, session_id = excluded.session_id, terminal_cause_code = excluded.terminal_cause_code, response_object = excluded.response_object, account_projected_at = excluded.account_projected_at, projected_at = NULL, statistics_outcome = NULL, lease_owner = NULL, lease_expires_at = NULL
         WHERE terminal_projection_outbox.tenant_id = excluded.tenant_id AND terminal_projection_outbox.key_id = excluded.key_id AND terminal_projection_outbox.account_id = excluded.account_id AND terminal_projection_outbox.reservation_id = excluded.reservation_id AND terminal_projection_outbox.currency = excluded.currency AND terminal_projection_outbox.usage_basis = 'not_observed'
           AND EXISTS (SELECT 1 FROM pending_proxy_settlements p WHERE p.request_id = excluded.request_id AND p.state = 'pending' AND p.unknown_reason IS NOT NULL)",
    );
    let inserted = sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(false)
        .bind(request_id)
        .execute(&mut **transaction)
        .await?;
    if inserted.rows_affected() != 1 {
        return Err(AppError::Conflict(
            "terminal statistics write evidence is missing".into(),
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
    pub(crate) fn can_drain_archive_events(&self) -> bool {
        self.can_drain_deferred_terminal_events()
            && self
                .schema_track
                .get()
                .is_some_and(|track| track.linear_generation() >= 175)
    }

    pub(crate) fn should_defer_archive_events(&self) -> bool {
        self.can_drain_archive_events()
            && self.should_defer_terminal_events()
            && (self.deferred_request_events
                == crate::config::DeferredRequestEvents::TerminalAndArchive
                || (cfg!(test)
                    && self.deferred_request_events == crate::config::DeferredRequestEvents::Off))
    }

    pub(in crate::db) async fn defer_terminal_events_for_request(
        &self,
        tx: &mut Transaction<'_, Any>,
        request_id: &str,
    ) -> Result<bool, AppError> {
        if self.should_defer_terminal_events() {
            return Ok(true);
        }
        if !self.can_drain_deferred_terminal_events() {
            return Ok(false);
        }
        self.has_pending_request_events(tx, request_id).await
    }

    pub(in crate::db) async fn has_pending_request_events(
        &self,
        tx: &mut Transaction<'_, Any>,
        request_id: &str,
    ) -> Result<bool, AppError> {
        // Only the verified 175 catalog has the archive carrier. Both producer
        // modes must honor every receipt accepted before a rollout rollback.
        let statement = if self.can_drain_archive_events() {
            "SELECT CAST(COUNT(*) AS BIGINT) FROM request_record_locators l WHERE l.id=$1 AND (l.archive_event_envelope_json IS NOT NULL OR l.finished_event_envelope_json IS NOT NULL OR EXISTS (SELECT 1 FROM proxy_operational_terminals o WHERE o.request_id=l.id AND o.finished_event_pending=1))"
        } else {
            "SELECT CAST(COUNT(*) AS BIGINT) FROM request_record_locators l WHERE l.id=$1 AND (l.finished_event_envelope_json IS NOT NULL OR EXISTS (SELECT 1 FROM proxy_operational_terminals o WHERE o.request_id=l.id AND o.finished_event_pending=1))"
        };
        let pending: i64 = sqlx::query_scalar(statement)
            .bind(request_id)
            .fetch_one(&mut **tx)
            .await?;
        Ok(pending != 0)
    }

    pub(crate) async fn publish_or_defer_archive_event_in_transaction(
        &self,
        tx: &mut Transaction<'_, Any>,
        purpose: crate::response_archive_spool::BufferedArchivePurpose,
        previous_state: &str,
        transition: crate::db::history_immutable_outbox::ArchiveEventTransition,
        prepared: Option<crate::db::history_immutable_outbox::PreparedEventCapture>,
        now: i64,
    ) -> Result<u64, AppError> {
        let Some(prepared) = prepared else {
            return Ok(0);
        };
        self.accept_archive_event(
            tx,
            (purpose, transition),
            previous_state,
            prepared,
            now,
            None,
        )
        .await
    }

    pub(in crate::db) async fn accept_archive_event(
        &self,
        tx: &mut Transaction<'_, Any>,
        (purpose, transition): (
            crate::response_archive_spool::BufferedArchivePurpose,
            crate::db::history_immutable_outbox::ArchiveEventTransition,
        ),
        previous_state: &str,
        prepared: crate::db::history_immutable_outbox::PreparedEventCapture,
        now: i64,
        pending_source_created_at: Option<i64>,
    ) -> Result<u64, AppError> {
        use crate::db::history_immutable_outbox::PreparedEventCapture;
        let mut deferred = self.should_defer_archive_events();
        if !deferred && self.can_drain_archive_events() {
            let (_, _, request) = prepared.request_identity();
            deferred = self.has_pending_request_events(tx, request).await?;
        }
        if !deferred {
            let (tenant, key, request) = prepared.request_identity();
            // A 174 consumer may drain historical terminal receipts, but has no
            // archive carrier to preserve their order. Never overtake them.
            if self.can_drain_deferred_terminal_events()
                && !self.can_drain_archive_events()
                && self.has_pending_request_events(tx, request).await?
            {
                return Err(AppError::storage("archive_event_predecessor_requires_175"));
            }
            let started = if self.can_drain_deferred_terminal_events() {
                super::lifecycle::prepare_pending_started_in_transaction(tx, request, true).await?
            } else {
                None
            };
            // Claim before allocating a cursor. Rollback also releases the receipt.
            if let Some(created_at) = pending_source_created_at {
                let claimed = sqlx::query("UPDATE request_record_locators SET request_bound_receipt='accepted' WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND request_bound_receipt='pending'")
                    .bind(request).bind(created_at).bind(tenant).bind(key).execute(&mut **tx).await?;
                if claimed.rows_affected() != 1 {
                    return Err(AppError::storage("request_bound_receipt_changed"));
                }
            }
            let (_, inserted) =
                PreparedEventCapture::publish_pair(tx, started, Some(prepared), now, now).await?;
            return Ok(inserted);
        }
        self.defer_archive_event_in_transaction(
            tx,
            purpose,
            previous_state,
            transition,
            prepared,
            pending_source_created_at,
        )
        .await?;
        Ok(1)
    }

    pub(in crate::db) async fn defer_archive_event_in_transaction(
        &self,
        tx: &mut Transaction<'_, Any>,
        purpose: crate::response_archive_spool::BufferedArchivePurpose,
        previous_state: &str,
        transition: crate::db::history_immutable_outbox::ArchiveEventTransition,
        prepared: crate::db::history_immutable_outbox::PreparedEventCapture,
        pending_source_created_at: Option<i64>,
    ) -> Result<(), AppError> {
        use crate::db::history_immutable_outbox::{ArchiveEventAcceptance, FrozenArchiveEvents};
        let (tenant, key, request) = prepared.request_identity();
        let (tenant, key, request) = (tenant.to_owned(), key.to_owned(), request.to_owned());
        // Producers have already locked the exact request row. The locator serializes
        // receipt acceptance and survives retirement of the source partition.
        let pg = matches!(self.backend, DatabaseBackend::PostgreSql);
        let locator_sql = if pg {
            "SELECT created_at,finished_event_envelope_json,archive_event_envelope_json FROM request_record_locators WHERE id=$1 AND tenant_id=$2 AND key_id=$3 FOR UPDATE"
        } else {
            "SELECT created_at,finished_event_envelope_json,archive_event_envelope_json FROM request_record_locators WHERE id=$1 AND tenant_id=$2 AND key_id=$3"
        };
        let locator = sqlx::query(sqlx::AssertSqlSafe(locator_sql))
            .bind(&request)
            .bind(&tenant)
            .bind(&key)
            .fetch_one(&mut **tx)
            .await?;
        let created_at: i64 = locator.try_get("created_at")?;
        let archive: Option<String> = locator.try_get("archive_event_envelope_json")?;
        let settled: Option<String> = locator.try_get("finished_event_envelope_json")?;
        let operational: i64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS BIGINT) FROM proxy_operational_terminals WHERE request_id=$1 AND request_created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_pending=1",
        ).bind(&request).bind(created_at).bind(&tenant).bind(&key).fetch_one(&mut **tx).await?;
        let started =
            super::lifecycle::prepare_pending_started_in_transaction(tx, &request, true).await?;
        let envelope = FrozenArchiveEvents::append(
            tx,
            archive.as_deref(),
            (&tenant, &key, &request),
            ArchiveEventAcceptance {
                purpose,
                previous_state,
                transition,
                predecessors: (operational != 0, settled.is_some()),
            },
            started,
            prepared,
        )
        .await?;
        let update = if let Some(expected) = pending_source_created_at {
            if expected != created_at {
                return Err(AppError::storage("request_bound_receipt_changed"));
            }
            "UPDATE request_record_locators SET archive_event_envelope_json=$1, request_bound_receipt='accepted' WHERE id=$2 AND created_at=$3 AND tenant_id=$4 AND key_id=$5 AND request_bound_receipt='pending'"
        } else {
            "UPDATE request_record_locators SET archive_event_envelope_json=$1 WHERE id=$2 AND created_at=$3 AND tenant_id=$4 AND key_id=$5"
        };
        let written = sqlx::query(sqlx::AssertSqlSafe(update))
            .bind(envelope)
            .bind(&request)
            .bind(created_at)
            .bind(&tenant)
            .bind(&key)
            .execute(&mut **tx)
            .await?;
        if written.rows_affected() != 1 {
            return Err(AppError::storage("history_archive_event_enqueue"));
        }
        Ok(())
    }
}

impl Database {
    pub(crate) async fn publish_pending_proxy_started_events(&self) -> Result<(), AppError> {
        self.publish_pending_request_events(self.can_drain_archive_events())
            .await
    }

    pub(in crate::db) async fn publish_pending_request_events(
        &self,
        archives: bool,
    ) -> Result<(), AppError> {
        self.require_current_schema()?;
        let deferred = self.can_drain_deferred_terminal_events();
        // Bound each scan on its pending index before ranking. Rank zero keeps
        // the full FIFO batch; equal ranks share the live batch across sources
        // even when their timestamps differ. A quiet source lends its slots.
        const PAGE: usize = 32;
        // Keep the live half on every turn. Alternate the other half between
        // the oldest duties and an indexed sweep past locked or busy heads.
        // A cursor is only a scheduling hint, never an acknowledgment.
        let pages = &self.terminal_fifo_turn.events;
        let prior = pages.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let sweep = prior.range.as_ref().filter(|_| !prior.revisit_oldest);
        let mut fifo = Vec::new();
        let mut recent = Vec::new();
        let mut source = |from: &str, time: &str, id: &str, generation: i64| {
            let scan = |direction: &str| {
                let seek = if sweep.is_some() && direction == "ASC" {
                    let predicate = if from.contains(" WHERE ") {
                        "AND"
                    } else {
                        "WHERE"
                    };
                    format!(" {predicate} ({time},{id}) > ($1,$2) AND ({time},{id}) <= ($3,$4)")
                } else {
                    String::new()
                };
                format!(
                    "SELECT {id} AS id,{time} AS created_at,tenant_id,key_id,
                            CAST({generation} AS BIGINT) AS generation FROM {from}{seek}
                     ORDER BY {time} {direction},{id} {direction} LIMIT {PAGE}"
                )
            };
            fifo.push(format!("SELECT * FROM ({}) pending", scan("ASC")));
            recent.push(format!(
                "SELECT pending.*, ROW_NUMBER() OVER (ORDER BY created_at DESC,id DESC) AS priority
                 FROM ({}) pending",
                scan("DESC")
            ));
        };
        match self.backend {
            DatabaseBackend::PostgreSql => source(
                "request_started_event_duties",
                "created_at",
                "request_id",
                -1,
            ),
            DatabaseBackend::Sqlite => source(
                "request_records WHERE started_event_pending=1",
                "created_at",
                "id",
                0,
            ),
        }
        if deferred {
            source(
                "proxy_operational_terminals WHERE finished_event_pending=1",
                "request_created_at",
                "request_id",
                0,
            );
            source(
                "request_record_locators WHERE finished_event_envelope_json IS NOT NULL",
                "created_at",
                "id",
                0,
            );
            source(
                "generation_jobs WHERE request_event_envelope_json IS NOT NULL",
                "created_at",
                "id",
                1,
            );
        }
        if archives {
            source(
                "request_record_locators WHERE archive_event_envelope_json IS NOT NULL",
                "created_at",
                "id",
                0,
            );
        }
        // Merge overlapping scans and terminal authorities before the cap.
        // Keep distinct generations, then restore publication order.
        let fifo = fifo.join(" UNION ");
        let recent = recent.join(" UNION ALL ");
        let limit = PAGE * 2;
        let candidates = format!(
            "WITH backlog AS ({fifo} ORDER BY created_at,id,generation LIMIT {PAGE}),
             candidates AS (
                SELECT backlog.*, CAST(0 AS BIGINT) AS priority FROM backlog
                UNION ALL {recent}
             ), selected AS (
                SELECT id,created_at,tenant_id,key_id,generation,MIN(priority) AS priority FROM candidates
                GROUP BY id,created_at,tenant_id,key_id,generation
                ORDER BY MIN(priority),created_at DESC,id DESC,generation LIMIT {limit}
             )
             SELECT * FROM selected ORDER BY created_at,id,generation"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(candidates));
        if let Some(((after, id), (end, last))) = sweep {
            query = query.bind(*after).bind(id).bind(*end).bind(last);
        }
        let rows = query.fetch_all(&self.pool).await?;
        let mut next = prior.clone();
        if prior.revisit_oldest {
            next.revisit_oldest = false;
        } else {
            let key = |row: &AnyRow| -> Result<TerminalClaimKey, sqlx::Error> {
                Ok((row.try_get("created_at")?, row.try_get("id")?))
            };
            next.range = None;
            if let Some(last) = rows.last() {
                let end = match sweep {
                    Some((_, end)) => end.clone(),
                    None => key(last)?,
                };
                let mut count = 0;
                for row in &rows {
                    if row.try_get::<i64, _>("priority")? == 0 {
                        count += 1;
                        if count == PAGE {
                            let after = key(row)?;
                            next.range = (after < end).then_some((after, end));
                            break;
                        }
                    }
                }
            }
            next.revisit_oldest = sweep.is_some() && next.range.is_some();
        }
        // A malformed or busy page must not pin every subsequent scan.
        {
            let mut current = pages.lock().unwrap_or_else(|e| e.into_inner());
            if *current == prior {
                *current = next;
            }
        }
        // Each duty owns its transaction. Keep a failed envelope pending and
        // report it, but let independent identities on the same page proceed.
        let mut failure = None;
        for row in rows {
            match self.publish_request_event_row(row, archives, None).await {
                Ok(_) => {}
                Err(error @ (AppError::Storage { .. } | AppError::Conflict(_))) => {
                    failure.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        failure.map_or(Ok(()), Err)
    }

    // Select only this request, never a backlog page.
    // The publisher takes the projection lock inside each publication transaction.
    pub(super) async fn publish_exact_request_event(
        &self,
        identity: super::TerminalRecoveryIdentity,
        events_only: bool,
    ) -> Result<ExactEventStep, AppError> {
        if !self.can_drain_deferred_terminal_events() {
            return Ok(ExactEventStep::Clear);
        }
        // Use the writer's own gate, including an archive-only tail after
        // finished committed.
        let archives = self.can_drain_archive_events();
        let locator_pending = pending_locator_event(archives);
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT request_id AS id,request_created_at AS created_at,tenant_id,key_id,CAST(0 AS BIGINT) AS generation
             FROM proxy_operational_terminals
             WHERE request_id=$1 AND tenant_id=$2 AND key_id=$3 AND request_created_at=$4
               AND account_id=$5 AND reservation_id=$6 AND (finished_event_pending=1
                 OR EXISTS (SELECT 1 FROM request_record_locators l
                   WHERE l.id=$1 AND l.tenant_id=$2 AND l.key_id=$3 AND l.created_at=$4
                     AND {locator_pending}))"
        )))
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string())
        .bind(identity.created_at)
        .bind(identity.account_id.to_string())
        .bind(identity.reservation_id.to_string())
        .fetch_optional(&self.pool)
        .await? else {
            return Ok(ExactEventStep::Clear);
        };
        self.publish_request_event_row(row, archives, Some((identity, events_only)))
            .await
    }

    async fn publish_request_event_row(
        &self,
        row: AnyRow,
        archives: bool,
        exact: Option<(super::TerminalRecoveryIdentity, bool)>,
    ) -> Result<ExactEventStep, AppError> {
        let deferred = self.can_drain_deferred_terminal_events();
        let mut step = ExactEventStep::Blocked;
        let mut released = Some((row, None));
        while let Some((row, expected)) = released.take() {
            let id: String = row.try_get("id")?;
            let created_at: i64 = row.try_get("created_at")?;
            let tenant_id: String = row.try_get("tenant_id")?;
            let key_id: String = row.try_get("key_id")?;
            let mut transaction = self.begin_write_transaction().await?;
            let generation = row.try_get::<i64, _>("generation")?;
            if generation == -1 {
                Self::deliver_pending_start(transaction, &id).await?;
                continue;
            }
            if generation != 0 {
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
                let Some(mode) = FrozenOperationalEvents::try_lock_mode(&mut transaction).await?
                else {
                    transaction.rollback().await?;
                    continue;
                };
                let delivery = FrozenGenerationEvents::prepare_delivery(
                    &mode,
                    &envelope,
                    (&tenant_id, &key_id, &id),
                )?;
                if !delivery.try_publish(&mut transaction).await? {
                    transaction.rollback().await?;
                    continue;
                }
                let ack = sqlx::query("UPDATE generation_jobs SET request_event_envelope_json=NULL WHERE id=$1 AND request_event_envelope_json=$2")
                    .bind(&id).bind(&envelope).execute(&mut *transaction).await?;
                if ack.rows_affected() != 1 {
                    return Err(AppError::storage("history_generation_event_ack"));
                }
                transaction.commit().await?;
                continue;
            }
            if let Some((identity, events_only)) = exact {
                if events_only
                    && !crate::db::stats_lock::try_lock_request_stats_writer_in_transaction(
                        &mut transaction,
                    )
                    .await?
                {
                    transaction.rollback().await?;
                    step.rolled_back_busy();
                    continue;
                }
                let lock = match self.backend {
                    DatabaseBackend::PostgreSql => " FOR UPDATE OF t SKIP LOCKED",
                    DatabaseBackend::Sqlite => "",
                };
                let guard = format!(
                    "SELECT t.request_id FROM terminal_projection_outbox t
                     WHERE t.request_id=$1 AND t.created_at=$2 AND t.tenant_id=$3 AND t.key_id=$4
                       AND t.account_id=$5 AND t.reservation_id=$6 AND t.projected_at IS NULL
                       AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= $7){lock}"
                );
                if sqlx::query(sqlx::AssertSqlSafe(guard))
                    .bind(&id)
                    .bind(created_at)
                    .bind(&tenant_id)
                    .bind(&key_id)
                    .bind(identity.account_id.to_string())
                    .bind(identity.reservation_id.to_string())
                    .bind(unix_millis())
                    .fetch_optional(&mut *transaction)
                    .await?
                    .is_none()
                {
                    transaction.rollback().await?;
                    continue;
                }
            }
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                // Never wait behind a terminal owner or hold its row while
                // waiting for the global observation cursor.
                // SKIP LOCKED skips rows, not unrelated partition locks. Keep
                // both probes on the same request day even in a generic plan.
                let scope = format!(
                    "FROM request_records r WHERE r.id=$1 AND r.created_at=$2 AND r.tenant_id=$3 AND r.key_id=$4{}",
                    Self::native_day_guard(created_at)
                );
                let locked = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT r.id {scope} FOR UPDATE SKIP LOCKED"
                )))
                .bind(&id)
                .bind(created_at)
                .bind(&tenant_id)
                .bind(&key_id)
                .fetch_optional(&mut *transaction)
                .await?;
                if locked.is_none() {
                    // A frozen receipt survives pruning of its request partition.
                    // Keep skipping a busy live row; a missing row has no writer
                    // to serialize with and the receipt CAS protects publication.
                    if !deferred || exact.is_some() {
                        continue;
                    }
                    let still_live: i64 =
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) {scope}")))
                            .bind(&id)
                            .bind(created_at)
                            .bind(&tenant_id)
                            .bind(&key_id)
                            .fetch_one(&mut *transaction)
                            .await?;
                    if still_live != 0 {
                        continue;
                    }
                }
            }
            if let Some((identity, true)) = exact {
                self.verify_locked_terminal_events(&mut transaction, identity, None)
                    .await?;
            }
            if deferred {
                use crate::db::history_immutable_outbox::{
                    FrozenOperationalEvents, TerminalEventAuthority,
                };
                let archive_mode = if archives {
                    let Some(mode) =
                        FrozenOperationalEvents::try_lock_mode(&mut transaction).await?
                    else {
                        transaction.rollback().await?;
                        step.rolled_back_busy();
                        continue;
                    };
                    Some(mode)
                } else {
                    None
                };
                let archive_column = if archives {
                    "archive_event_envelope_json"
                } else {
                    "CAST(NULL AS TEXT) AS archive_event_envelope_json"
                };
                let row_lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                    " FOR UPDATE SKIP LOCKED"
                } else {
                    ""
                };
                let locator_query = format!(
                    "SELECT finished_event_envelope_json,{archive_column} FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4{row_lock}"
                );
                let locator = sqlx::query(sqlx::AssertSqlSafe(locator_query))
                    .bind(&id)
                    .bind(created_at)
                    .bind(&tenant_id)
                    .bind(&key_id)
                    .fetch_optional(&mut *transaction)
                    .await?;
                if locator.is_none() && matches!(self.backend, DatabaseBackend::PostgreSql) {
                    let found: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_record_locators WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
                        .bind(&id).bind(created_at).bind(&tenant_id).bind(&key_id)
                        .fetch_one(&mut *transaction).await?;
                    if found != 0 {
                        continue;
                    }
                }
                let (settled, archive): (Option<String>, Option<String>) = match locator {
                    Some(row) => (
                        row.try_get("finished_event_envelope_json")?,
                        row.try_get("archive_event_envelope_json")?,
                    ),
                    None => (None, None),
                };
                // Fold the operational row lock into its read only when no
                // successor could mistake a skipped predecessor for a missing
                // one. PostgreSQL starts have their own generation (-1).
                let lock_on_read = matches!(self.backend, DatabaseBackend::PostgreSql)
                    && settled.is_none()
                    && archive.is_none();
                let suffix = if lock_on_read { row_lock } else { "" };
                let operational_query = format!(
                    "SELECT finished_event_envelope_json FROM proxy_operational_terminals WHERE request_id=$1 AND request_created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_pending=1{suffix}"
                );
                let operational =
                    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(operational_query))
                        .bind(&id)
                        .bind(created_at)
                        .bind(&tenant_id)
                        .bind(&key_id)
                        .fetch_optional(&mut *transaction)
                        .await?;
                // A follow-up must lock the same pending envelope. Leave any
                // changed predecessor chain to a fresh candidate scan.
                if (lock_on_read && operational.is_none())
                    || (expected.is_some() && (!lock_on_read || operational != expected))
                {
                    transaction.rollback().await?;
                    continue;
                }
                let selected = match (settled, operational) {
                    (Some(settled), Some(operational)) => {
                        if FrozenOperationalEvents::follows_operational(&settled)? {
                            Some((operational, TerminalEventAuthority::Operational))
                        } else {
                            Some((settled, TerminalEventAuthority::Settled))
                        }
                    }
                    // Only fall back to the standalone started sweep for
                    // background candidates, never for a stale exact lookup.
                    (None, None) if exact.is_some() && archive.is_none() => {
                        transaction.rollback().await?;
                        continue;
                    }
                    (Some(settled), None) => Some((settled, TerminalEventAuthority::Settled)),
                    (None, Some(operational)) => {
                        Some((operational, TerminalEventAuthority::Operational))
                    }
                    (None, None) => None,
                };
                if let (Some(archive), Some(mode)) = (archive, archive_mode.as_ref()) {
                    use crate::db::history_immutable_outbox::FrozenArchiveEvents;
                    let batch = FrozenArchiveEvents::read(&archive)?;
                    let waits_for_terminal = selected
                        .as_ref()
                        .map(|(_, authority)| batch.waits_for(*authority))
                        .transpose()?
                        .unwrap_or(false);
                    if !waits_for_terminal {
                        let (delivery, rest) =
                            batch.prepare_first(mode, (&tenant_id, &key_id, &id))?;
                        let last_archive = rest.is_none();
                        if !delivery.try_publish(&mut transaction).await? {
                            transaction.rollback().await?;
                            step.rolled_back_busy();
                            continue;
                        }
                        let ack = sqlx::query("UPDATE request_record_locators SET archive_event_envelope_json=$1 WHERE id=$2 AND archive_event_envelope_json=$3")
                            .bind(rest).bind(&id).bind(archive).execute(&mut *transaction).await?;
                        if ack.rows_affected() != 1 {
                            return Err(AppError::storage("history_archive_event_ack"));
                        }
                        transaction.commit().await?;
                        step = ExactEventStep::Published;
                        // A newer page can displace this live identity before
                        // the next scan. Give only its just-unblocked finished
                        // one fresh transaction, never another archive or retry.
                        // FIFO keeps its full page; exact recovery owns its loop.
                        if last_archive
                            && exact.is_none()
                            && matches!(self.backend, DatabaseBackend::PostgreSql)
                            && let Some((envelope, TerminalEventAuthority::Operational)) = selected
                            && row.try_get::<i64, _>("priority")? > 0
                        {
                            released = Some((row, Some(envelope)));
                        }
                        continue;
                    }
                }
                if let Some((envelope, authority)) = selected {
                    if authority == TerminalEventAuthority::Operational
                        && !lock_on_read
                        && matches!(self.backend, DatabaseBackend::PostgreSql)
                        && sqlx::query("SELECT request_id FROM proxy_operational_terminals WHERE request_id=$1 AND finished_event_pending=1 FOR UPDATE SKIP LOCKED")
                            .bind(&id).fetch_optional(&mut *transaction).await?.is_none()
                    {
                        continue;
                    }
                    let identity = (tenant_id.as_str(), key_id.as_str(), id.as_str());
                    let mode = match archive_mode {
                        Some(mode) => Some(mode),
                        None => FrozenOperationalEvents::try_lock_mode(&mut transaction).await?,
                    };
                    let Some(mode) = mode else {
                        transaction.rollback().await?;
                        step.rolled_back_busy();
                        continue;
                    };
                    let delivery = FrozenOperationalEvents::prepare_delivery(
                        &mode, &envelope, identity, authority,
                    )?;
                    if !delivery.try_publish(&mut transaction).await? {
                        transaction.rollback().await?;
                        step.rolled_back_busy();
                        continue;
                    }
                    let ack_sql = match authority {
                        TerminalEventAuthority::Operational => {
                            "UPDATE proxy_operational_terminals SET finished_event_pending=0,finished_event_envelope_json=NULL WHERE request_id=$1 AND request_created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_pending=1 AND finished_event_envelope_json=$5"
                        }
                        TerminalEventAuthority::Settled => {
                            "UPDATE request_record_locators SET finished_event_envelope_json=NULL WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND finished_event_envelope_json=$5"
                        }
                    };
                    let acknowledged = sqlx::query(ack_sql)
                        .bind(&id)
                        .bind(created_at)
                        .bind(&tenant_id)
                        .bind(&key_id)
                        .bind(&envelope)
                        .execute(&mut *transaction)
                        .await?;
                    if acknowledged.rows_affected() != 1 {
                        return Err(AppError::storage("history_operational_event_ack_conflict"));
                    }
                    transaction.commit().await?;
                    step = ExactEventStep::Published;
                    continue;
                }
            }
            Self::deliver_pending_start(transaction, &id).await?;
        }
        Ok(step)
    }

    async fn deliver_pending_start(
        mut transaction: Transaction<'_, Any>,
        id: &str,
    ) -> Result<(), AppError> {
        use crate::db::history_immutable_outbox::PreparedEventCapture;
        let prepared =
            super::lifecycle::prepare_pending_started_in_transaction(&mut transaction, id, true)
                .await?;
        if PreparedEventCapture::try_publish_taken_start(&mut transaction, prepared).await? {
            transaction.commit().await?;
        } else {
            transaction.rollback().await?;
        }
        Ok(())
    }

    // Page on the partial index alone. Already projected keys must advance
    // the cursor, but need no settlement payload or owner lookup.
    pub(in crate::db) const UNKNOWN_RECOVERY_PAGE: &str =
        "SELECT page.request_id, p.tenant_id, p.key_id, p.reservation_id,
                CAST(CASE WHEN p.request_id IS NULL THEN 0 ELSE 1 END AS BIGINT) AS missing
         FROM (SELECT request_id FROM pending_proxy_settlements
               WHERE state = 'pending' AND unknown_reason IS NOT NULL
                 AND request_id > $1 AND request_id <= $2 ORDER BY request_id LIMIT 32) page
         LEFT JOIN terminal_projection_outbox t ON t.request_id = page.request_id
         LEFT JOIN pending_proxy_settlements p
           ON p.request_id = CASE WHEN t.request_id IS NULL THEN page.request_id END
         ORDER BY page.request_id";

    pub(crate) async fn recover_unknown_terminal_stats_writes(
        &self,
        cursor: Option<(String, String)>,
    ) -> Result<Option<(String, String)>, AppError> {
        // Freeze the upper bound for a sweep. Otherwise continuous appends
        // could starve rows that become unknown behind the cursor.
        let (after, through) = match cursor {
            Some(bounds) => bounds,
            None => {
                let Some(last) = sqlx::query_scalar::<_, String>(
                    "SELECT request_id FROM pending_proxy_settlements
                     WHERE state = 'pending' AND unknown_reason IS NOT NULL
                     ORDER BY request_id DESC LIMIT 1",
                )
                .fetch_optional(&self.pool)
                .await?
                else {
                    return Ok(None);
                };
                (String::new(), last)
            }
        };
        // Projected candidates still advance the bounded page.
        let rows = sqlx::query(Self::UNKNOWN_RECOVERY_PAGE)
            .bind(after)
            .bind(&through)
            .fetch_all(&self.pool)
            .await?;
        let next = if rows.len() == 32 {
            rows.last()
                .map(|row| row.try_get::<String, _>("request_id"))
                .transpose()?
                .filter(|last| last != &through)
                .map(|last| (last, through))
        } else {
            None
        };
        for row in rows {
            if row.try_get::<i64, _>("missing")? == 0 {
                continue;
            }
            let request_id: String = row.try_get("request_id")?;
            let mut transaction = self.begin_write_transaction().await?;
            let (matched, created_at) = self
                .lock_request_terminal_owner(
                    &mut transaction,
                    parse_uuid(request_id.clone())?,
                    parse_uuid(row.try_get("tenant_id")?)?,
                    parse_uuid(row.try_get("key_id")?)?,
                    parse_uuid(row.try_get("reservation_id")?)?,
                    (None, super::owner::TerminalLockScope::Pending),
                )
                .await?;
            if matched.is_some() {
                enqueue_unknown_terminal_stats_write_in_transaction(
                    &mut transaction,
                    &request_id,
                    created_at,
                )
                .await?;
            }
            transaction.commit().await?;
        }
        Ok(next)
    }

    pub async fn claim_terminal_stats_write_tasks(
        &self,
        lease_owner: Uuid,
        limit: i64,
    ) -> Result<Vec<Uuid>, AppError> {
        Ok(self
            .claim_terminal_stats_batch(lease_owner, limit)
            .await?
            .into_iter()
            .map(|claim| claim.request_id)
            .collect())
    }

    pub(crate) async fn claim_terminal_stats_batch(
        &self,
        lease_owner: Uuid,
        limit: i64,
    ) -> Result<Vec<TerminalStatsClaim>, AppError> {
        self.claim_terminal_batch(lease_owner, limit, false).await
    }

    // Share the existing worker pool. Do not pre-lease more facts than can
    // start now, and leave at least half of the spare slots for other duties.
    pub(crate) fn terminal_fact_capacity(&self, limit: i64) -> i64 {
        if !matches!(self.backend, DatabaseBackend::PostgreSql)
            || !self.can_drain_deferred_terminal_events()
        {
            return 0;
        }
        let busy = (self.pool.size() as usize).saturating_sub(self.pool.num_idle());
        let spare = (self.pool.options().get_max_connections() as usize).saturating_sub(busy);
        limit
            .min(i64::from(self.auxiliary_pool_max_connections()))
            .min((spare / 2) as i64)
    }

    pub(crate) async fn claim_terminal_batch(
        &self,
        lease_owner: Uuid,
        limit: i64,
        facts_only: bool,
    ) -> Result<Vec<TerminalStatsClaim>, AppError> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let now = unix_millis();
        let mut transaction = self.begin_write_transaction().await?;
        let pg = matches!(self.backend, DatabaseBackend::PostgreSql);
        let require_events = !facts_only && self.can_drain_deferred_terminal_events();
        let mut eligibility = terminal_claim_eligibility(1, 3, require_events);
        let alias = if facts_only { " AS t" } else { "" };
        if facts_only {
            // Only these settled successes can subsequently pass SUCCESS_FACT_MATCH.
            // Unknown placeholders, failures and pruned rows retain the normal
            // ordered writer. No event is emitted by this lane.
            eligibility.push_str(&format!(
                " AND statistics_outcome IS NULL AND usage_basis='provider_reported'
                  AND status_code BETWEEN 200 AND 399 AND error_code=''
                  AND {NO_UNKNOWN_SETTLEMENT}
                  AND EXISTS (SELECT 1 FROM usage_reservations u WHERE u.id=t.reservation_id
                              AND u.account_id=t.account_id AND u.key_id=t.key_id
                              AND u.status='settled' AND u.actual_micros=t.cost_micros)
                  AND NOT EXISTS (SELECT 1 FROM observability_prune_boundaries b
                                  WHERE b.scope='global' AND b.before_day>t.created_at/86400000)"
            ));
        } else if require_events {
            let pending = pending_locator_event(self.can_drain_archive_events());
            eligibility.push_str(&format!(
                " AND NOT EXISTS (SELECT 1 FROM request_record_locators l WHERE l.id=terminal_projection_outbox.request_id AND {pending})"
            ));
        }
        // Always reserve FIFO progress. A single-slot worker alternates across
        // ticks, including when different Database clones service those ticks.
        let lane = if facts_only {
            &self.terminal_fifo_turn.facts
        } else {
            &self.terminal_fifo_turn.ordered
        };
        let live_limit = if limit == 1 {
            let turn = &lane.fifo_turn;
            i64::from(!turn.fetch_xor(true, std::sync::atomic::Ordering::Relaxed))
        } else {
            limit - (limit / 4).max(1)
        };
        let mut tasks = Vec::new();
        // Keep first attempts ahead of retries. Once event fences clear, a
        // receipt from the independent facts lane still needs live publication.
        let live_retry = if require_events {
            " AND (statistics_outcome IS NULL OR (statistics_outcome = 'applied' AND account_projected_at IS NOT NULL))"
        } else {
            " AND statistics_outcome IS NULL"
        };
        let previous = if pg {
            lane.pages.lock().unwrap().clone()
        } else {
            TerminalClaimPages::default()
        };
        let mut next = previous.clone();
        // Leave room for competing claims and for the live picks in this transaction.
        let window = limit.saturating_mul(2).max(32);
        // Always probe the newest first attempts. The retry and FIFO passes
        // can continue through a blocked page, independently of each other.
        // The account receipt commits before the fact. Either the fact or
        // just its notification can become ready behind the retry cursor.
        // Revisit each acknowledged first claim once at first-attempt priority.
        let first_attempt = if require_events && previous.live_before.is_some() {
            " AND ((attempts = 0 AND statistics_outcome IS NULL)
                 OR (attempts = 1 AND account_projected_at IS NOT NULL
                     AND (statistics_outcome IS NULL OR statistics_outcome = 'applied')))"
        } else {
            " AND attempts = 0 AND statistics_outcome IS NULL"
        };
        // A second cursor rollback can leave the account ACK without a fact
        // behind live_before. Rotate through that head without moving the
        // forward cursor or borrowing first-attempt or FIFO capacity. Exclude
        // the edge itself: a released last pick must yield to its siblings.
        #[derive(Clone, Copy, PartialEq)]
        enum Pass {
            First,
            RetryHead,
            Forward,
            Fifo,
            Wrap,
        }
        let track_head = pg && require_events && previous.live_before.is_some();
        let mut retry_keys = Vec::<TerminalClaimKey>::new();
        let retry_head = " AND attempts > 1 AND account_projected_at IS NOT NULL
                           AND statistics_outcome IS NULL";
        for (pass, filter) in [
            (Pass::First, first_attempt),
            (Pass::RetryHead, retry_head),
            (Pass::Forward, live_retry),
            (Pass::Fifo, ""),
            (Pass::Wrap, ""),
        ] {
            let live = matches!(pass, Pass::First | Pass::RetryHead | Pass::Forward);
            let wrap = pass == Pass::Wrap;
            // If a partial batch exhausted an old sweep, lend its unused slots
            // to one fresh FIFO page. Idle polls yield at the wrap as usual.
            if wrap && (previous.fifo.is_none() || next.fifo.is_some() || tasks.is_empty()) {
                continue;
            }
            let capacity = if pass == Pass::RetryHead {
                let spare = live_limit - tasks.len() as i64;
                if !track_head || spare == 0 || (spare == 1 && previous.yield_retry_head) {
                    continue;
                }
                if retry_keys.is_empty() {
                    next.retry_head_before = None;
                    continue;
                }
                // Leave a forward slot, alternating when only one is free.
                tasks.len() as i64 + (limit / 4).max(1).min((spare - 1).max(1))
            } else if live {
                live_limit
            } else {
                limit
            };
            let remaining = capacity - tasks.len() as i64;
            if remaining <= 0 {
                continue;
            }
            let (success, direction) = if live {
                (
                    " AND completed_at >= $5 AND status_code BETWEEN 200 AND 399 AND error_code = ''",
                    "DESC",
                )
            } else {
                ("", "ASC")
            };
            let fifo = previous.fifo.as_ref().filter(|_| !live && !wrap);
            let mark = pass == Pass::First && track_head;
            let replay = pass == Pass::RetryHead;
            let cursor = if mark || pass == Pass::Forward {
                previous.live_before.as_ref()
            } else {
                fifo.map(|(after, _)| after)
            };
            // Apply the rotation key *inside* the same newest page; never
            // turn a head revisit into a second unbounded retry sweep.
            let bound = if mark {
                previous.retry_head_before.as_ref()
            } else {
                fifo.map(|(_, end)| end)
            };
            let marker = if mark {
                let rotation = if bound.is_some() {
                    " AND (completed_at,request_id) < ($9,$10)"
                } else {
                    ""
                };
                format!(
                    ", CASE WHEN status_code BETWEEN 200 AND 399 AND error_code=''
                       AND (lease_owner IS NULL OR lease_owner <> $1)
                       AND (lease_expires_at IS NULL OR lease_expires_at <= $3)
                       AND (completed_at,request_id) > ($7,$8)
                       {retry_head}{rotation} THEN 1 ELSE 0 END AS retry_candidate"
                )
            } else {
                String::new()
            };
            let (scope, lock) = if pg {
                (
                    "request_id = ANY(ARRAY(SELECT request_id FROM page)) AND ",
                    " FOR UPDATE SKIP LOCKED",
                )
            } else {
                ("", "")
            };
            // Keep the same primary-key access path; also fence the completion
            // key used by the rotation if it changed since First.
            let same_key = if replay {
                " AND (completed_at,request_id) IN (SELECT completed_at,request_id FROM page)"
            } else {
                ""
            };
            let mut statement = format!(
                "UPDATE terminal_projection_outbox SET lease_owner=$1, lease_expires_at=$2,
                        attempts=attempts+1
                 WHERE request_id IN (
                     SELECT request_id FROM terminal_projection_outbox{alias}
                     WHERE {scope}{eligibility}{success}{filter}{same_key}
                     ORDER BY completed_at {direction}, request_id {direction} LIMIT $4{lock}
                 ) RETURNING request_id, account_projected_at"
            );
            if pg {
                statement = paged_terminal_claim(
                    &statement,
                    facts_only,
                    live,
                    cursor.is_some() && !mark,
                    direction,
                    &marker,
                    replay,
                );
            }
            let mut query = sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(lease_owner.to_string())
                .bind(now.saturating_add(TERMINAL_CLAIM_TTL_MILLIS))
                .bind(now)
                .bind(remaining);
            if live {
                query = query.bind(now.saturating_sub(LIVE_STATS_WINDOW_MILLIS));
            } else if pg {
                query = query.bind(i64::MIN);
            }
            if pg {
                query = if replay {
                    query.bind(
                        serde_json::to_string(&retry_keys)
                            .map_err(|_| AppError::internal("terminal_retry_keys"))?,
                    )
                } else {
                    query.bind(window)
                };
                if let Some((at, id)) = cursor {
                    query = query.bind(*at).bind(id);
                    if let Some((end_at, end_id)) = bound {
                        query = query.bind(*end_at).bind(end_id);
                    }
                }
            }
            let rows = query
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
                    tracing::error!(sqlstate, "terminal statistics write claim database failure");
                })?;
            let mut edge = rows.last();
            // Only a cut-short head has unseen siblings. At the end of a
            // full head page reset the rotation, even if every row was locked.
            let mut more = pass != Pass::RetryHead && rows.len() as i64 == window;
            for (index, row) in rows.iter().enumerate() {
                if mark && row.try_get::<i32, _>("retry_candidate")? == 1 {
                    retry_keys.push((row.try_get("completed_at")?, row.try_get("request_id")?));
                }
                if pg && row.try_get::<Option<String>, _>("picked")?.is_none() {
                    continue;
                }
                tasks.push((
                    row.try_get::<String, _>("request_id")?,
                    row.try_get::<Option<i64>, _>("account_projected_at")?
                        .is_some(),
                ));
                if tasks.len() as i64 == capacity {
                    // Even the first short page may have unexamined siblings.
                    // A released lease must not win every subsequent poll.
                    more |= index + 1 < rows.len();
                    edge = Some(row);
                    break;
                }
            }
            if pg && pass != Pass::First {
                let resume = if let Some(row) = edge.filter(|_| more) {
                    Some((row.try_get("completed_at")?, row.try_get("request_id")?))
                } else {
                    None
                };
                if pass == Pass::RetryHead {
                    next.retry_head_before = resume;
                    next.yield_retry_head = tasks.len() as i64 == live_limit;
                } else if live {
                    next.live_before = resume;
                    next.yield_retry_head = false;
                    if next.live_before.is_none() {
                        next.retry_head_before = None;
                    }
                } else if let Some(after) = resume {
                    let through = match fifo {
                        Some((_, end)) => end.clone(),
                        None => (rows[0].try_get("end_at")?, rows[0].try_get("end_id")?),
                    };
                    next.fifo = (after != through).then_some((after, through));
                } else {
                    next.fifo = None;
                }
            }
        }
        transaction.commit().await?;
        if pg && next != previous {
            // Never hold a scheduling lock over I/O or overwrite a concurrent advance.
            let mut current = lane.pages.lock().unwrap();
            if *current == previous {
                *current = next;
            }
        }
        // A malformed historical TEXT key keeps its normal lease for inspection
        // and retry. It must neither roll back nor hide valid sibling claims.
        let claimed = tasks.len();
        let valid: Vec<_> = tasks
            .into_iter()
            .filter_map(|(id, account_projected)| {
                Some(TerminalStatsClaim {
                    request_id: parse_uuid(id).ok()?,
                    account_projected,
                    facts_only,
                })
            })
            .collect();
        if valid.len() != claimed {
            tracing::error!(
                %lease_owner, invalid_count = claimed - valid.len(),
                "terminal statistics claims contain invalid request UUIDs; left unacknowledged"
            );
        }
        Ok(valid)
    }

    pub async fn write_claimed_terminal_stats_task(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
    ) -> Result<bool, AppError> {
        self.write_claimed_terminal_stats_with_timings(lease_owner, request_id.into())
            .await
            .0
    }

    pub(crate) async fn write_claimed_terminal_stats_with_timings(
        &self,
        lease_owner: Uuid,
        claim: TerminalStatsClaim,
    ) -> (Result<bool, AppError>, TerminalStatsWriteTimings) {
        let mode = if claim.facts_only {
            TerminalWriteMode::HistoricalStats(None)
        } else {
            TerminalWriteMode::Worker
        };
        self.write_terminal_stats_with_recovery(lease_owner, claim, mode)
            .await
    }

    pub(super) async fn write_terminal_stats_with_recovery(
        &self,
        lease_owner: Uuid,
        claim: TerminalStatsClaim,
        mode: TerminalWriteMode,
    ) -> (Result<bool, AppError>, TerminalStatsWriteTimings) {
        let request_id = claim.request_id;
        let mut timings = TerminalStatsWriteTimings::new();
        let result: Result<bool, AppError> = async {
        let (exact_stats, exact_events) = match mode {
            TerminalWriteMode::HistoricalStats(identity) => (identity, None),
            TerminalWriteMode::ExactEvents(identity) => (None, Some(identity)),
            _ => (None, None),
        };
        if exact_stats.or(exact_events).is_some_and(|identity| identity.request_id != request_id) {
            return Err(AppError::Conflict("terminal stats recovery identity changed".into()));
        }
        // A committed account receipt skips a second checkout on retries.
        // The locked stats read below still requires the live receipt and lease.
        if exact_events.is_none() && !claim.account_projected && !self
            .apply_terminal_account_receipt(lease_owner, request_id, exact_stats)
            .await?
        {
            return Ok(false);
        }
        // Retry only after confirmed rollback, never replay the account receipt.
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_millis(TERMINAL_CLAIM_TTL_MILLIS as u64);
        let mut retries = 0_u64;
        'stats_transaction: loop {
        timings.enter(StatsWriteStage::TxBegin);
        let mut transaction = self.begin_write_transaction().await?;
        timings.enter(StatsWriteStage::StatsGate);
        lock_request_stats_writer_in_transaction(&mut transaction).await?;
        let request_id = request_id.to_string();
        let owner = lease_owner.to_string();
        timings.enter(StatsWriteStage::OutboxClaim);
        let now = unix_millis();
        // The stats gate already fences retention. Read the boundary with
        // the leased row instead of issuing a second query per fact.
        macro_rules! leased_task {
            ($version:literal, $lock:literal) => {
                concat!("SELECT ", $version, "tenant_id, key_id, account_id, reservation_id, cost_micros,
                    account_projected_at, created_at, completed_at, statistics_outcome,
                    (SELECT COUNT(*) FROM observability_prune_boundaries
                     WHERE scope='global' AND before_day > t.created_at / 86400000) AS pruned
                    FROM terminal_projection_outbox t WHERE request_id=$1 AND projected_at IS NULL
                    AND lease_owner=$2 AND lease_expires_at > $3", $lock)
            };
        }
        let claimed = sqlx::query(match self.backend {
            // Keep the original tuple version as a short-lived fence if the
            // prepared notification must move to a cursor-only transaction.
            DatabaseBackend::PostgreSql => leased_task!("xmin::text AS receipt_version, ", " FOR UPDATE OF t"),
            DatabaseBackend::Sqlite => leased_task!("", ""),
        })
        .bind(&request_id)
        .bind(&owner)
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(task) = claimed else {
            timings.enter(StatsWriteStage::Commit);
            transaction.commit().await?;
            return Ok(false);
        };
        if task.try_get::<Option<i64>, _>("account_projected_at")?.is_none() {
            return Err(AppError::Conflict("terminal statistics receipt lacks account acknowledgement".into()));
        }
        timings.enter(StatsWriteStage::FactWrite);
        let pruned = task.try_get::<i64, _>("pruned")? != 0;
        if pruned && (claim.facts_only || exact_stats.is_some()) {
            // Retention advanced after claim. Only the event-fenced lane can
            // publish a pruned acknowledgement.
            transaction.rollback().await?;
            self.release_terminal_stats_write_lease(&request_id, &owner, None).await?;
            return Ok(false);
        }
        if let Some(identity) = exact_stats {
            self.verify_locked_terminal_stats(&mut transaction, identity, lease_owner).await?;
        }
        // Historical recovery commits statistics before notification. Only the
        // durable receipt plus its matching fact authorizes a publication-only retry.
        let notification_only = task.try_get::<Option<String>, _>("statistics_outcome")?.as_deref() == Some("applied");
        if let Some(identity) = exact_events {
            if !notification_only || pruned {
                return Err(AppError::Conflict("terminal event receipt changed".into()));
            }
            self.verify_locked_terminal_events(&mut transaction, identity, Some(&owner)).await?;
        }
        let mut daily_replaced = false;
        if notification_only {
            if matches!(mode, TerminalWriteMode::HistoricalStats(_)) {
                return Ok(false);
            }
            let (fact_join, lock) = if pruned {
                (String::new(), "")
            } else {
                let lock = match self.backend {
                    DatabaseBackend::PostgreSql => " FOR UPDATE OF f",
                    DatabaseBackend::Sqlite => "",
                };
                (format!("JOIN request_stats_facts f ON {SUCCESS_FACT_MATCH}"), lock)
            };
            let matched = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT t.request_id FROM terminal_projection_outbox t {fact_join}
                 WHERE t.request_id=$1 AND {NO_UNKNOWN_SETTLEMENT}{lock}"
            ))).bind(&request_id).fetch_optional(&mut *transaction).await?;
            if matched.is_none() {
                return Err(AppError::Conflict("terminal notification lacks matching settled statistics".into()));
            }
        } else {
        // Lock the existing contribution once without issuing a no-op UPDATE
        // (which would also run history capture triggers). Preserve the exact
        // unknown-placeholder replacement predicate while checking existence.
        let fact_lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR UPDATE OF f",
            DatabaseBackend::Sqlite => "",
        };
        let existing_fact = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM pending_proxy_settlements p
                WHERE p.request_id=f.request_id AND p.tenant_id=f.tenant_id AND p.key_id=f.key_id
                AND ((p.unknown_reason IS NOT NULL AND f.input_tokens=0 AND f.output_tokens=0
                      AND f.cached_input_tokens=0 AND f.cache_write_tokens=0 AND f.cost_micros=0)
                  OR (f.error_code='gateway_owner_lost' AND p.state='applied' AND EXISTS (
                      SELECT 1 FROM proxy_operational_terminals o JOIN terminal_projection_outbox t
                        ON t.request_id=o.request_id AND t.status_code=o.status_code
                      WHERE o.request_id=p.request_id AND o.receipt_id=p.receipt_id
                        AND o.fence=p.fence AND o.owner_token=p.owner_token AND o.contract_digest=p.contract_digest
                        AND t.error_code=COALESCE(o.error_code,'') AND t.error_code<>'gateway_owner_lost'))))
              THEN 1 ELSE 0 END AS BIGINT) AS replaceable FROM request_stats_facts f WHERE f.request_id = $1{fact_lock}"
        )))
        .bind(&request_id)
        .fetch_optional(&mut *transaction)
        .await?;
        let replacing_unknown = existing_fact
            .as_ref()
            .map(|row| row.try_get::<i64, _>("replaceable"))
            .transpose()?
            == Some(1);
        if existing_fact.is_some() && (exact_stats.is_some() || !replacing_unknown) {
            return Err(AppError::Conflict(
                "unacknowledged terminal statistics write already has a fact".into(),
            ));
        }
        if !pruned {
            if replacing_unknown {
                super::metered_usage_write::daily::replace_unknown(
                    &mut transaction,
                    &request_id,
                ).await?;
                daily_replaced = true;
                super::metered_usage_write::write_metered_request_fact_in_transaction(
                    &mut transaction,
                    &request_id,
                    true,
                    -1,
                )
                .await?;
            }
            static UPSERT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!(
                "INSERT INTO request_stats_facts (request_id, tenant_id, key_id, created_at, model, protocol, status_class, error_code, upstream_account_id, model_route_id, duration_ms, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, generation_units, billing_unit, service_tier, currency, cost_micros, session_id)
                 {TERMINAL_FACT_SELECT} ON CONFLICT(request_id) DO UPDATE SET status_class = excluded.status_class, error_code = excluded.error_code, upstream_account_id = excluded.upstream_account_id, model_route_id = excluded.model_route_id, duration_ms = excluded.duration_ms, input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens, cached_input_tokens = excluded.cached_input_tokens, cache_write_tokens = excluded.cache_write_tokens, cache_known_read_tokens = excluded.cache_known_read_tokens, cache_known_input_tokens = excluded.cache_known_input_tokens, generation_units = excluded.generation_units, billing_unit = excluded.billing_unit, service_tier = excluded.service_tier, cost_micros = excluded.cost_micros
                 WHERE request_stats_facts.tenant_id = excluded.tenant_id AND request_stats_facts.key_id = excluded.key_id AND request_stats_facts.currency = excluded.currency AND CAST($2 AS BIGINT)=1",
            ));
            let inserted = sqlx::query(sqlx::AssertSqlSafe(UPSERT.as_str()))
            .bind(&request_id)
            .bind(i64::from(replacing_unknown))
            .execute(&mut *transaction)
            .await?;
            if inserted.rows_affected() != 1 {
                return Err(AppError::Conflict(
                    "unacknowledged terminal statistics write already has a fact".into(),
                ));
            }
        }
        }
        timings.enter(StatsWriteStage::AckUpdate);
        let _tenant_id: String = task.try_get("tenant_id")?;
        let _key_id: String = task.try_get("key_id")?;
        // The claimed outbox row and its acknowledgement are the financial
        // publication fence; semantic archive also use this event kind.
        let mut defer_notification = matches!(mode, TerminalWriteMode::HistoricalStats(_)) && !pruned;
        // A projected ACK also advances native history. On cursor contention
        // discard that entire suffix, never undo projected_at with a second UPDATE.
        let keep_fresh_fact = matches!(mode, TerminalWriteMode::Worker)
            && matches!(self.backend, DatabaseBackend::PostgreSql)
            && self.can_drain_deferred_terminal_events()
            && !pruned && !daily_replaced && !notification_only
            && task.try_get::<Option<String>, _>("statistics_outcome")?.is_none();
        if keep_fresh_fact {
            sqlx::query("SAVEPOINT terminal_fact_written").execute(&mut *transaction).await?;
        }
        let (pending_started, prepared, cursor_busy) = loop {
        // Build the event from the exact row acknowledged by this owner.
        let draft_row = sqlx::query(
            "UPDATE terminal_projection_outbox SET projected_at = $1, statistics_outcome = $2, lease_owner = NULL, lease_expires_at = NULL WHERE request_id = $3 AND projected_at IS NULL AND lease_owner = $4 AND account_projected_at IS NOT NULL
             RETURNING CAST($5 AS TEXT) AS event_id, tenant_id, key_id, request_id,
                completed_at AS event_at, CAST('projected' AS TEXT) AS event_kind,
                protocol, model, CAST(status_code AS BIGINT) AS status_code, duration_ms,
                input_tokens, output_tokens, cost_micros, NULLIF(error_code, '') AS error_code",
        )
        .bind((!defer_notification).then_some(now))
        .bind(if pruned { "pruned" } else { "applied" })
        .bind(&request_id)
        .bind(&owner)
        .bind(Uuid::nil().to_string())
        .fetch_optional(&mut *transaction)
        .await;
        let draft_row = match draft_row {
            // The account receipt is already durable. Hand back only a rejected
            // worker ACK after a confirmed rollback, never an uncertain commit.
            Err(error @ sqlx::Error::Database(_))
                if matches!(mode, TerminalWriteMode::Worker) && !defer_notification =>
            {
                transaction.rollback().await?;
                // A persistent rejection must back off after one fast handback.
                self.release_terminal_stats_write_lease(&request_id, &owner, Some(1)).await?;
                return Err(error.into());
            }
            result => result?,
        }
        .ok_or_else(|| AppError::Conflict("terminal statistics write owner changed".into()))?;
        if !notification_only {
            timings.enter(StatsWriteStage::NativeCapture);
            super::super::history_immutable_outbox::capture_native_in_transaction(
                &mut transaction,
                &request_id,
            )
            .await?;
        }
        let (pending_started, prepared) = if defer_notification {
            (None, None)
        } else {
        let pending_started = super::lifecycle::prepare_pending_started_in_transaction(&mut transaction, &request_id, true).await?;
        timings.enter(StatsWriteStage::EventPrepare);
        let prepared = Some(crate::db::history_immutable_outbox::EventDraft::from_row(&draft_row)?
            .prepare(&mut transaction)
            .await?);
        (pending_started, prepared)
        };
        // Snapshots read the individual fact, not its aggregates. Take shared
        // day/session locks only after preparing them, still before the cursor
        // and in the same transaction as the fact and its acknowledgement.
        // Replacements already acquired both daily tables before session writes.
        if !notification_only && !pruned {
            timings.enter(StatsWriteStage::FactWrite);
            let aggregate = async {
                if !daily_replaced {
                    super::metered_usage_write::daily::apply(&mut transaction, &request_id).await?;
                }
                super::metered_usage_write::write_metered_request_fact_in_transaction(
                    &mut transaction, &request_id, true, 1,
                ).await
            }.await;
            // Concurrent requests share daily and session rows. Don't strand
            // a worker's first lock timeout for the entire crash-recovery lease.
            if retries == 0 && matches!(mode, TerminalWriteMode::Worker | TerminalWriteMode::HistoricalStats(None))
                && let Err(AppError::Internal { code: "database_operation_failed", facts }) = &aggregate
                && matches!(facts.kind, Some("lock_unavailable" | "deadlock"))
                && tokio::time::Instant::now() < deadline
            {
                transaction.rollback().await?;
                retries += 1;
                tracing::warn!(%request_id, kind=?facts.kind, "retrying rolled-back terminal aggregates");
                tokio::time::sleep(crate::worker::WRITE_INTERVAL).await;
                continue 'stats_transaction;
            }
            aggregate?;
        }
        if defer_notification {
            // Keep projected_at NULL: the normal skip-locked queue now owns
            // publication. Never acquire the event cursor with these rows held.
            timings.enter(StatsWriteStage::Commit);
            transaction.commit().await?;
            // An ordered claim is still incomplete until its notification commits.
            return Ok(matches!(mode, TerminalWriteMode::HistoricalStats(_)));
        }
        timings.enter(StatsWriteStage::EventPrepare);
        let cursor_busy = self.can_drain_deferred_terminal_events()
            && !super::lifecycle::try_request_event_cursor(&mut transaction).await?;
        if cursor_busy && keep_fresh_fact && pending_started.is_none() {
            sqlx::query("ROLLBACK TO SAVEPOINT terminal_fact_written")
                .execute(&mut *transaction).await?;
            // The original lease, stats fence and new fact predate the savepoint.
            // Recheck the facts-only contract without waiting on settlement.
            // A skipped started duty is not proof that there is no predecessor.
            let eligible = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT t.request_id FROM terminal_projection_outbox t
                 JOIN request_stats_facts f ON {SUCCESS_FACT_MATCH}
                 JOIN usage_reservations u ON u.id=t.reservation_id AND u.account_id=t.account_id
                   AND u.key_id=t.key_id AND u.status='settled' AND u.actual_micros=t.cost_micros
                 WHERE t.request_id=$1 AND t.lease_owner=$2 AND t.lease_expires_at>$3
                   AND t.account_projected_at IS NOT NULL AND t.projected_at IS NULL
                   AND t.statistics_outcome IS NULL AND {NO_UNKNOWN_SETTLEMENT}
                   AND (SELECT COUNT(*)=1 AND SUM(l.amount_micros)+t.cost_micros=0
                               AND MIN(l.currency)=t.currency
                        FROM ledger_entries l WHERE l.account_id=t.account_id AND l.key_id=t.key_id
                          AND l.source=t.reservation_id AND l.kind='usage')
                   AND NOT EXISTS (SELECT 1 FROM request_started_event_duties WHERE request_id=$1)
                   AND EXISTS (SELECT 1 FROM request_started_duty_receipt WHERE singleton=1
                               AND (NOT legacy_column OR legacy_sweep_complete))
                 FOR SHARE OF u SKIP LOCKED"
            ))).bind(&request_id).bind(&owner).bind(unix_millis())
                .fetch_optional(&mut *transaction).await?;
            if eligible.is_some() && terminal_events_are_delivered_in_transaction(
                &mut transaction, &request_id, self.can_drain_archive_events(),
            ).await? {
                timings.cursor_busy = true;
                timings.enter(StatsWriteStage::AckUpdate);
                defer_notification = true;
                continue;
            }
        }
        break (pending_started, prepared, cursor_busy);
        };
        if self.can_drain_deferred_terminal_events() {
            let events_pending = !cursor_busy && !terminal_events_are_delivered_in_transaction(
                &mut transaction, &request_id, self.can_drain_archive_events(),
            ).await?;
            if cursor_busy || events_pending {
                timings.cursor_busy = cursor_busy;
                timings.events_pending = events_pending;
                transaction.rollback().await?;
                // Only a committed fact can cross the rollback boundary. A
                // started duty still belongs to its original transaction.
                if cursor_busy && notification_only && !pruned && pending_started.is_none()
                    && let Some(event) = prepared
                {
                    timings.enter(StatsWriteStage::EventPublish);
                    let published = self.publish_queued_notification(&owner, &task, event, exact_events).await?;
                    if !published {
                        self.release_terminal_stats_write_lease(&request_id, &owner, None).await?;
                    }
                    return Ok(published);
                }
                if cursor_busy && let TerminalWriteMode::Exact(identity) = mode && tokio::time::Instant::now() < deadline {
                    retries += 1;
                    tracing::info!(%request_id, retries, reason = "event_cursor_busy", "retrying exact terminal statistics write");
                    tokio::time::sleep(crate::worker::WRITE_INTERVAL).await;
                    // The next transaction independently locks and compares
                    // the original owner and expiry before writing any facts.
                    if self.inspect_terminal_recovery(identity).await?.state == "busy" {
                        continue;
                    }
                    return Ok(false);
                }
                if matches!(mode, TerminalWriteMode::Exact(_)) {
                    let reason = if cursor_busy { "event_cursor_busy" } else { "terminal_events_pending" };
                    tracing::warn!(%request_id, reason, retries, "exact terminal statistics write deferred");
                }
                self.release_terminal_stats_write_lease(&request_id, &owner, None).await?;
                return Ok(false);
            }
        }
        timings.enter(StatsWriteStage::EventPublish);
        crate::db::history_immutable_outbox::PreparedEventCapture::publish_pair(
            &mut transaction, pending_started, prepared, now, task.try_get("completed_at")?,
        ).await?;
        timings.enter(StatsWriteStage::Commit);
        transaction.commit().await?;
        return Ok(true);
        }
        }.await;
        timings.finish(result.is_err());
        (result, timings)
    }

    async fn release_terminal_stats_write_lease(
        &self,
        request_id: &str,
        owner: &str,
        expected_attempt: Option<i64>,
    ) -> Result<(), AppError> {
        sqlx::query(
            "UPDATE terminal_projection_outbox SET lease_owner=NULL,lease_expires_at=NULL
                     WHERE request_id=$1 AND lease_owner=$2 AND projected_at IS NULL
                       AND (CAST($3 AS BIGINT) IS NULL OR attempts=$3)",
        )
        .bind(request_id)
        .bind(owner)
        .bind(expected_attempt)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn apply_terminal_account_receipt(
        &self,
        lease_owner: Uuid,
        request_id: Uuid,
        exact_stats: Option<super::TerminalRecoveryIdentity>,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let now = unix_millis();
        // Lock without rewriting the row or firing history triggers. SQLite
        // already serializes writers at BEGIN IMMEDIATE.
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => " FOR NO KEY UPDATE OF t",
            DatabaseBackend::Sqlite => "",
        };
        let task = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT t.reservation_id, t.account_id, t.key_id, t.cost_micros,
                    t.account_projected_at, t.statistics_outcome,
                    (SELECT COUNT(*) FROM metered_usage_projection_outbox m
                     WHERE m.reservation_id=t.reservation_id AND m.account_id=t.account_id
                       AND m.key_id=t.key_id AND m.actual_micros=t.cost_micros
                       AND m.projected_at IS NULL AND m.lease_owner='terminal-v118') AS matched
             FROM terminal_projection_outbox t WHERE t.request_id=$1 AND t.projected_at IS NULL
               AND t.lease_owner=$2 AND t.lease_expires_at>$3{lock}"
        )))
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(task) = task else {
            return Ok(false);
        };
        if task
            .try_get::<Option<i64>, _>("account_projected_at")?
            .is_none()
        {
            if let Some(identity) = exact_stats {
                self.verify_locked_terminal_stats(&mut transaction, identity, lease_owner)
                    .await?;
            }
            if task
                .try_get::<Option<String>, _>("statistics_outcome")?
                .is_some()
            {
                return Err(AppError::Conflict(
                    "terminal statistics receipt lacks account acknowledgement".into(),
                ));
            }
            let reservation_id: String = task.try_get("reservation_id")?;
            let account_id: String = task.try_get("account_id")?;
            let key_id: String = task.try_get("key_id")?;
            let cost_micros: i64 = task.try_get("cost_micros")?;
            if task.try_get::<i64, _>("matched")? != 1 {
                return Err(AppError::Conflict(
                    "terminal account receipt does not match its settlement".into(),
                ));
            }
            super::super::billing::apply_account_usage_in_transaction(
                &mut transaction,
                &account_id,
                cost_micros,
                now,
            )
            .await?;
            // Recheck the settlement at the write fence even if the initial
            // statement had to wait for the terminal row lock.
            let acknowledged = sqlx::query("UPDATE metered_usage_projection_outbox SET projected_at = $1, lease_owner = NULL, lease_expires_at = NULL WHERE reservation_id = $2 AND projected_at IS NULL AND lease_owner = 'terminal-v118' AND account_id=$3 AND key_id=$4 AND actual_micros=$5")
                .bind(now).bind(&reservation_id).bind(&account_id).bind(&key_id).bind(cost_micros).execute(&mut *transaction).await?;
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
