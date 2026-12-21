//! Shared request reservations, session affinity and compact hourly history.
use super::{AppError, Database, DatabaseBackend};
use sqlx::Row;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

pub(crate) const HOUR_MS: i64 = 3_600_000;
pub(crate) const DAY_MS: i64 = 24 * HOUR_MS;
pub(crate) const REFRESH_BUDGET: Duration = Duration::from_secs(2);

// Probe from the small per-tenant reservation set through each primary key.
// Scalar one-row subqueries stay correlated and preserve the fact timestamp
// used to prune request_records; EXISTS lets PostgreSQL flatten the joins.
const RECONCILE: &str = "DELETE FROM group_allocation_reservations AS allocation
    WHERE allocation.tenant_id=$1 AND (
        SELECT 1 FROM request_stats_facts f
        WHERE f.tenant_id=allocation.tenant_id AND f.request_id=allocation.request_id
        AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t
            WHERE t.request_id=f.request_id AND t.projected_at IS NULL
            AND t.statistics_outcome IS DISTINCT FROM 'applied')
        AND (SELECT 1 FROM request_records r
            WHERE r.tenant_id=f.tenant_id AND r.id=f.request_id AND r.created_at=f.created_at
            AND NOT EXISTS (SELECT 1 FROM metered_usage_projection_outbox m
                WHERE m.reservation_id=r.reservation_id AND m.projected_at IS NULL)
            LIMIT 1)=1
        LIMIT 1)=1";

// Dropping the worker future cannot interrupt a running PostgreSQL statement.
// Re-arm the server from the same deadline before each potentially blocking phase.
async fn bound_refresh_statement(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    deadline: Instant,
) -> Result<(), AppError> {
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .as_millis();
    if remaining == 0 {
        return Err(AppError::internal("allocation_history_refresh_timeout"));
    }
    sqlx::query("SELECT set_config('statement_timeout',$1,true)")
        .bind(format!("{remaining}ms"))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AllocationOutcome {
    Committed,
    Conflict,
    Busy,
}

#[derive(Clone, Copy)]
pub(crate) struct AllocationSession<'a> {
    pub key: &'a crate::model::AuthenticatedKey,
    pub session: &'a str,
    pub model: &'a str,
    pub protocol: &'a str,
}

pub(crate) struct SessionPreference {
    pub account: Option<(String, u64)>,
    pub revision: i64,
    pub observed_at: i64,
}

impl SessionPreference {
    fn from_row(row: sqlx::any::AnyRow, observed_at: i64) -> Self {
        Self {
            account: row
                .get::<Option<String>, _>("account_id")
                .map(|id| (id, row.get::<i64, _>("generation") as u64)),
            revision: row.get("revision"),
            observed_at,
        }
    }
}

pub(crate) struct AllocationUsage {
    pub account: String,
    pub hour: i64,
    pub requests: u64,
    pub tokens: u64,
}

fn allocation_usage_select(account_count: usize) -> String {
    let accounts = if account_count == 0 {
        "NULL".to_owned()
    } else {
        (3..account_count + 3)
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        "SELECT account_id,hour_bucket,CAST(SUM(requests) AS BIGINT) AS requests,CAST(SUM(tokens) AS BIGINT) AS tokens FROM (SELECT account_id,hour_bucket,requests,tokens FROM group_allocation_usage WHERE tenant_id=$1 AND hour_bucket>=$2 AND account_id IN ({accounts}) UNION ALL SELECT account_id,hour_bucket,requests,CAST(0 AS BIGINT) AS tokens FROM group_allocation_pending WHERE tenant_id=$1 AND hour_bucket>=$2 AND account_id IN ({accounts})) AS history GROUP BY account_id,hour_bucket"
    )
}

fn allocation_refresh_error(stage: &'static str, error: sqlx::Error) -> AppError {
    let code = error.as_database_error().and_then(|error| error.code());
    tracing::warn!(
        stage,
        sqlstate = code.as_deref(),
        "allocation history refresh deferred"
    );
    #[cfg(test)]
    eprintln!("allocation history refresh deferred: stage={stage} sqlstate={code:?}");
    error.into()
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn allocation_revision(&self, tenant: Uuid) -> Result<i64, AppError> {
        Ok(
            sqlx::query_scalar(
                "SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1",
            )
            .bind(tenant.to_string())
            .fetch_optional(&self.pool)
            .await?
            .unwrap_or(0),
        )
    }

    pub(crate) async fn allocation_session(
        &self,
        tenant: Uuid,
        session: Uuid,
        now: i64,
    ) -> Result<SessionPreference, AppError> {
        let row = sqlx::query("SELECT fence.revision,
            CASE WHEN t.status_code>=200 AND t.status_code<400 AND COALESCE(t.error_code,'')='' THEN COALESCE(t.upstream_account_id,s.account_id) ELSE s.account_id END AS account_id,
            CASE WHEN t.status_code>=200 AND t.status_code<400 AND COALESCE(t.error_code,'')='' AND t.upstream_account_id IS NOT NULL THEN -1 ELSE s.generation END AS generation
            FROM (SELECT COALESCE((SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1),0) AS revision) fence
            LEFT JOIN group_allocation_sessions s ON s.tenant_id=$1 AND s.session_key=$2 AND s.expires_at>$3
            LEFT JOIN session_routing_terminals t ON t.request_id=s.request_id AND t.tenant_id=s.tenant_id")
            .bind(tenant.to_string()).bind(session.to_string()).bind(now).fetch_one(&self.pool).await?;
        Ok(SessionPreference::from_row(row, now))
    }

    pub(crate) async fn allocation_preferred_session(
        &self,
        identity: AllocationSession<'_>,
        session: Option<Uuid>,
        now: i64,
    ) -> Result<SessionPreference, AppError> {
        let scope = if self.key_pair_signals_enabled() {
            "AND has_explicit_session=1"
        } else {
            ""
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH actual AS (
                SELECT upstream_account_id AS account_id,CAST(-1 AS BIGINT) AS generation
                FROM session_routing_terminals
                WHERE tenant_id=$1 AND principal_id=$2 AND key_id=$3 AND explicit_session_id=$4 {scope} AND model=$5 AND protocol=$6 AND expires_at>$7 AND status_code>=200 AND status_code<400 AND COALESCE(error_code,'')='' AND upstream_account_id IS NOT NULL
                ORDER BY observed_at DESC,request_id DESC LIMIT 1
            ), binding AS (
                SELECT CASE WHEN t.status_code>=200 AND t.status_code<400 AND COALESCE(t.error_code,'')='' THEN COALESCE(t.upstream_account_id,s.account_id) ELSE s.account_id END AS account_id,
                    CASE WHEN t.status_code>=200 AND t.status_code<400 AND COALESCE(t.error_code,'')='' AND t.upstream_account_id IS NOT NULL THEN -1 ELSE s.generation END AS generation
                FROM group_allocation_sessions s LEFT JOIN session_routing_terminals t ON t.request_id=s.request_id AND t.tenant_id=s.tenant_id
                WHERE s.tenant_id=$1 AND s.session_key=$8 AND s.expires_at>$7
            )
            SELECT fence.revision,account_id,generation
            FROM (SELECT COALESCE((SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1),0) AS revision) fence
            LEFT JOIN (
                SELECT account_id,generation,0 AS priority FROM actual
                UNION ALL SELECT account_id,generation,1 AS priority FROM binding
            ) AS preferences ON TRUE ORDER BY priority LIMIT 1"
        )))
            .bind(identity.key.tenant_id.to_string())
            .bind(identity.key.principal_id.to_string())
            .bind(identity.key.key_id.to_string())
            .bind(identity.session)
            .bind(identity.model)
            .bind(identity.protocol)
            .bind(now)
            .bind(session.map(|id| id.to_string()))
            .fetch_one(&self.pool)
            .await?;
        Ok(SessionPreference::from_row(row, now))
    }

    #[cfg(test)]
    pub(crate) async fn allocation_reserve(
        &self,
        tenant: Uuid,
        revision: Option<i64>,
        request: Uuid,
        session: Option<Uuid>,
        selected: (&str, u64),
        now: i64,
    ) -> Result<AllocationOutcome, AppError> {
        self.allocation_reserve_until(
            tenant,
            revision,
            (request, session),
            selected,
            now,
            Instant::now() + REFRESH_BUDGET,
        )
        .await
    }

    /// New-session selections share a revision fence. Established sessions append their request count.
    pub(crate) async fn allocation_reserve_until(
        &self,
        tenant: Uuid,
        revision: Option<i64>,
        (request, session): (Uuid, Option<Uuid>),
        selected: (&str, u64),
        now: i64,
        deadline: Instant,
    ) -> Result<AllocationOutcome, AppError> {
        let (account, generation) = selected;
        let mut tx = self.begin_write_transaction().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            // Include pool wait in the routing budget. PostgreSQL interprets zero as unlimited.
            let remaining = deadline
                .saturating_duration_since(Instant::now())
                .as_millis();
            if remaining == 0 {
                return Ok(AllocationOutcome::Busy);
            }
            sqlx::query(
                "SELECT set_config('lock_timeout','5ms',true),
                        set_config('statement_timeout', LEAST($1::bigint,
                            NULLIF(EXTRACT(EPOCH FROM current_setting('statement_timeout')::interval) * 1000, 0)::bigint
                        )::text, true)",
            )
                .bind(remaining.min(i32::MAX as u128) as i64)
                .execute(&mut *tx)
                .await?;
        }
        let changed = if let Some(revision) = revision {
            let acquired = if revision == 0 {
                sqlx::query("INSERT INTO group_allocation_revisions(tenant_id,revision) VALUES($1,1) ON CONFLICT(tenant_id) DO NOTHING")
                    .bind(tenant.to_string()).execute(&mut *tx).await
            } else {
                sqlx::query("UPDATE group_allocation_revisions SET revision=revision+1 WHERE tenant_id=$1 AND revision=$2")
                    .bind(tenant.to_string()).bind(revision).execute(&mut *tx).await
            };
            match acquired {
                Ok(result) => result.rows_affected(),
                Err(error)
                    if error
                        .as_database_error()
                        .and_then(|error| error.code())
                        .as_deref()
                        == Some("55P03") =>
                {
                    return Ok(AllocationOutcome::Busy);
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            1
        };
        // Return known conflicts without another await. SQLx rolls back on
        // drop; waiting for rollback could turn a conflict into a count timeout.
        if changed != 1 {
            return Ok(AllocationOutcome::Conflict);
        }
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            // Both refreshs consume the exact newly inserted reservation in this transaction.
            let inserted: i64 = sqlx::query_scalar(
                "WITH inserted AS (
                    INSERT INTO group_allocation_reservations(tenant_id,request_id,account_id,session_key,generation,created_at)
                    VALUES($1,$2,$3,$4,$5,$6)
                    ON CONFLICT(tenant_id,request_id) DO NOTHING
                    RETURNING tenant_id,request_id,account_id,session_key,generation,created_at
                ), pending AS (
                    INSERT INTO group_allocation_pending(tenant_id,account_id,hour_bucket,requests)
                    SELECT tenant_id,account_id,created_at/3600000,1 FROM inserted
                    ON CONFLICT(tenant_id,account_id,hour_bucket) DO UPDATE SET requests=group_allocation_pending.requests+1
                    RETURNING 1
                ), binding AS (
                    INSERT INTO group_allocation_sessions(tenant_id,session_key,account_id,generation,observed_at,expires_at,request_id)
                    SELECT tenant_id,session_key,account_id,generation,created_at,created_at+86400000,request_id FROM inserted CROSS JOIN pending WHERE session_key<>''
                    ON CONFLICT(tenant_id,session_key) DO UPDATE SET account_id=excluded.account_id,generation=excluded.generation,observed_at=excluded.observed_at,expires_at=excluded.expires_at,request_id=excluded.request_id WHERE group_allocation_sessions.observed_at<=excluded.observed_at
                    RETURNING 1
                ) SELECT COUNT(*) FROM inserted"
            )
                .bind(tenant.to_string())
                .bind(request.to_string())
                .bind(account)
                .bind(session.map(|id| id.to_string()).unwrap_or_default())
                .bind(generation as i64)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
            if inserted != 1 {
                return Ok(AllocationOutcome::Conflict);
            }
            tx.commit().await?;
            return Ok(AllocationOutcome::Committed);
        }
        let inserted=sqlx::query("INSERT INTO group_allocation_reservations(tenant_id,request_id,account_id,session_key,generation,created_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(tenant_id,request_id) DO NOTHING")
            .bind(tenant.to_string()).bind(request.to_string()).bind(account).bind(session.map(|id|id.to_string()).unwrap_or_default()).bind(generation as i64).bind(now).execute(&mut *tx).await?.rows_affected();
        if inserted != 1 {
            return Ok(AllocationOutcome::Conflict);
        }
        sqlx::query("INSERT INTO group_allocation_pending(tenant_id,account_id,hour_bucket,requests) VALUES($1,$2,$3,1) ON CONFLICT(tenant_id,account_id,hour_bucket) DO UPDATE SET requests=group_allocation_pending.requests+1")
            .bind(tenant.to_string()).bind(account).bind(now/HOUR_MS).execute(&mut *tx).await?;
        if let Some(session) = session {
            sqlx::query("INSERT INTO group_allocation_sessions(tenant_id,session_key,account_id,generation,observed_at,expires_at,request_id) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(tenant_id,session_key) DO UPDATE SET account_id=excluded.account_id,generation=excluded.generation,observed_at=excluded.observed_at,expires_at=excluded.expires_at,request_id=excluded.request_id WHERE group_allocation_sessions.observed_at<=excluded.observed_at")
                .bind(tenant.to_string()).bind(session.to_string()).bind(account).bind(generation as i64).bind(now).bind(now+DAY_MS).bind(request.to_string()).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(AllocationOutcome::Committed)
    }

    #[cfg(test)]
    pub(crate) async fn refresh_allocation_usage(
        &self,
        tenant: Uuid,
        _account: Uuid,
        now: i64,
    ) -> Result<(), AppError> {
        self.refresh_allocation_usage_until(tenant, now, Instant::now() + REFRESH_BUDGET)
            .await
    }

    /// Bootstrap and refresh from the existing hourly aggregate in the quota worker.
    pub(super) async fn refresh_allocation_usage_until(
        &self,
        tenant: Uuid,
        now: i64,
        deadline: Instant,
    ) -> Result<(), AppError> {
        let mut tx = self.begin_write_transaction().await?;
        let postgres = matches!(self.backend, DatabaseBackend::PostgreSql);
        let tenant = tenant.to_string();
        if postgres {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *tx)
                .await?;
            // Serialize workers without blocking foreground revision increments.
            let acquired: bool = sqlx::query_scalar(
                "SELECT pg_try_advisory_xact_lock(hashtextextended('allocation-refresh:' || $1,0))",
            )
            .bind(&tenant)
            .fetch_one(&mut *tx)
            .await?;
            if !acquired {
                return Ok(());
            }
            sqlx::query("SET LOCAL jit = off").execute(&mut *tx).await?;
            bound_refresh_statement(&mut tx, deadline).await?;
        }
        let mode_sql = if postgres {
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE"
        } else {
            "SELECT mode FROM request_history_state WHERE id=1"
        };
        let mode: String = sqlx::query_scalar(sqlx::AssertSqlSafe(mode_sql))
            .fetch_one(&mut *tx)
            .await?;
        if mode == "clickhouse" {
            return Ok(());
        }
        let last: Option<i64> = sqlx::query_scalar(
            "SELECT refreshed_at FROM group_allocation_revisions WHERE tenant_id=$1",
        )
        .bind(&tenant)
        .fetch_optional(&mut *tx)
        .await?;
        if last.is_some_and(|last| last > now - 5000) {
            return Ok(());
        }
        if postgres {
            bound_refresh_statement(&mut tx, deadline).await?;
        }
        sqlx::query("DELETE FROM group_allocation_usage WHERE tenant_id=$1")
            .bind(&tenant)
            .execute(&mut *tx)
            .await
            .map_err(|error| allocation_refresh_error("usage_clear", error))?;
        if postgres {
            bound_refresh_statement(&mut tx, deadline).await?;
        }
        sqlx::query(
            "DELETE FROM group_allocation_reservations WHERE tenant_id=$1 AND created_at<$2",
        )
        .bind(&tenant)
        .bind(now - DAY_MS)
        .execute(&mut *tx)
        .await
        .map_err(|error| allocation_refresh_error("reservation_expiry", error))?;

        // A deferred notification does not make an already aggregated request
        // pending again. The independent metered receipt must still be complete.
        const USAGE: &str = "INSERT INTO group_allocation_usage(tenant_id,account_id,hour_bucket,requests,tokens)
            SELECT tenant_id,upstream_account_id,hour_bucket,CAST(SUM(requests) AS BIGINT),CAST(SUM(input_tokens+output_tokens) AS BIGINT)
            FROM usage_analysis_hourly WHERE tenant_id=$1 AND hour_bucket>=$2
            GROUP BY tenant_id,upstream_account_id,hour_bucket";
        // Coverage and hourly totals must see the same projections. PostgreSQL
        // gives both writes one statement snapshot; SQLite already owns the writer.
        let snapshot = if postgres {
            bound_refresh_statement(&mut tx, deadline).await?;
            format!("WITH reconciled AS ({RECONCILE}) {USAGE}")
        } else {
            sqlx::query(RECONCILE)
                .bind(&tenant)
                .execute(&mut *tx)
                .await
                .map_err(|error| allocation_refresh_error("reservation_reconcile", error))?;
            USAGE.to_owned()
        };
        sqlx::query(sqlx::AssertSqlSafe(snapshot))
            .bind(&tenant)
            .bind(now / HOUR_MS - 23)
            .execute(&mut *tx)
            .await
            .map_err(|error| allocation_refresh_error("usage_snapshot", error))?;

        // Apply only the discrepancy seen in one snapshot. Concurrent established
        // sessions append to both tables atomically; never overwrite their count.
        const DELTAS: &str = "SELECT account_id,hour_bucket,CAST(SUM(delta) AS BIGINT) AS requests FROM (
                SELECT account_id,created_at/3600000 AS hour_bucket,COUNT(*) AS delta
                FROM group_allocation_reservations WHERE tenant_id=$1 AND created_at>=$2
                GROUP BY account_id,created_at/3600000
                UNION ALL
                SELECT account_id,hour_bucket,-requests FROM group_allocation_pending WHERE tenant_id=$1
            ) counts GROUP BY account_id,hour_bucket HAVING SUM(delta)<>0";
        const BUMP: &str = "ON CONFLICT(tenant_id) DO UPDATE SET
            revision=group_allocation_revisions.revision+1,refreshed_at=excluded.refreshed_at";
        let (prefix, source) = if postgres {
            bound_refresh_statement(&mut tx, deadline).await?;
            // The aggregate consumes all deltas before taking the revision lock,
            // including an empty set. RETURNING orders revision -> pending writes.
            (
                format!(
                    "WITH changes AS MATERIALIZED ({DELTAS}), fence AS (
                    INSERT INTO group_allocation_revisions(tenant_id,revision,refreshed_at)
                    SELECT $1,1,$3 FROM (SELECT COUNT(*) FROM changes) ready
                    {BUMP} RETURNING tenant_id)"
                ),
                "fence CROSS JOIN changes",
            )
        } else {
            sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO group_allocation_revisions(tenant_id,revision,refreshed_at) VALUES($1,1,$2) {BUMP}")))
                .bind(&tenant).bind(now).execute(&mut *tx).await?;
            (format!("WITH changes AS ({DELTAS})"), "changes")
        };
        let pending = format!("{prefix}
            INSERT INTO group_allocation_pending(tenant_id,account_id,hour_bucket,requests)
            SELECT $1,account_id,hour_bucket,requests FROM {source} WHERE TRUE
            ON CONFLICT(tenant_id,account_id,hour_bucket) DO UPDATE SET requests=group_allocation_pending.requests+excluded.requests");
        let mut update = sqlx::query(sqlx::AssertSqlSafe(pending))
            .bind(&tenant)
            .bind((now / HOUR_MS - 23) * HOUR_MS);
        if postgres {
            update = update.bind(now);
        }
        update
            .execute(&mut *tx)
            .await
            .map_err(|error| allocation_refresh_error("pending_snapshot", error))?;
        if postgres {
            bound_refresh_statement(&mut tx, deadline).await?;
        }
        sqlx::query("DELETE FROM group_allocation_pending WHERE tenant_id=$1 AND requests=0")
            .bind(&tenant)
            .execute(&mut *tx)
            .await?;
        // The shared allocation history sweep expires sessions outside this fence.
        tx.commit().await?;
        Ok(())
    }

    /// Read the revision fence and its usage input from one statement snapshot.
    /// Preference selection stays separate so an established session does not
    /// acquire history relations or change its existing reservation path.
    pub(crate) async fn allocation_revision_and_usage(
        &self,
        tenant: Uuid,
        accounts: &[String],
        now: i64,
    ) -> Result<(i64, Vec<AllocationUsage>), AppError> {
        let usage = allocation_usage_select(accounts.len());
        let sql = format!(
            "SELECT fence.revision,usage.account_id,usage.hour_bucket,usage.requests,usage.tokens FROM (SELECT COALESCE((SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1),CAST(0 AS BIGINT)) AS revision) AS fence LEFT JOIN ({usage}) AS usage ON 1=1"
        );
        // Only parameter indices are generated; all scope/account values bind.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(tenant.to_string())
            .bind(now / HOUR_MS - 23);
        for account in accounts {
            query = query.bind(account);
        }
        let rows = query.fetch_all(&self.pool).await?;
        let revision = rows[0].get("revision");
        let usage = rows
            .into_iter()
            .filter_map(|row| {
                let account = row.get::<Option<String>, _>("account_id")?;
                Some(AllocationUsage {
                    account,
                    hour: row.get("hour_bucket"),
                    requests: row.get::<i64, _>("requests").max(0) as u64,
                    tokens: row.get::<i64, _>("tokens").max(0) as u64,
                })
            })
            .collect();
        Ok((revision, usage))
    }

    #[cfg(test)]
    pub(crate) async fn allocation_usage(
        &self,
        tenant: Uuid,
        accounts: &[String],
        now: i64,
    ) -> Result<Vec<AllocationUsage>, AppError> {
        if accounts.is_empty() {
            return Ok(Vec::new());
        }
        let sql = allocation_usage_select(accounts.len());
        // SQL interpolation contains only generated parameter indices; account values are bound.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(tenant.to_string())
            .bind(now / HOUR_MS - 23);
        for account in accounts {
            query = query.bind(account);
        }
        Ok(query
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(|row| AllocationUsage {
                account: row.get("account_id"),
                hour: row.get("hour_bucket"),
                requests: row.get::<i64, _>("requests").max(0) as u64,
                tokens: row.get::<i64, _>("tokens").max(0) as u64,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::unix_millis;

    async fn cancelled_refresh_releases_revision(db: &Database, tenant: Uuid, now: i64) {
        let key = tenant.to_string();
        let before = db.allocation_revision(tenant).await.unwrap();
        sqlx::query("UPDATE group_allocation_pending SET requests=requests+1 WHERE tenant_id=$1")
            .bind(&key)
            .execute(&db.pool)
            .await
            .unwrap();
        let mut gate = db.pool.begin().await.unwrap();
        let blocker: i32 = sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM group_allocation_pending WHERE tenant_id=$1 FOR UPDATE",
        )
        .bind(&key)
        .fetch_one(&mut *gate)
        .await
        .unwrap();
        let deadline = Instant::now() + REFRESH_BUDGET;
        let blocked = async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
                )
                .bind(blocker)
                .fetch_one(&db.pool)
                .await
                .unwrap();
                if waiting {
                    let held = sqlx::query_scalar::<_, i64>("SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1 FOR UPDATE NOWAIT")
                        .bind(&key).fetch_one(&db.pool).await.unwrap_err();
                    assert_eq!(
                        held.as_database_error().and_then(|e| e.code()).as_deref(),
                        Some("55P03"),
                        "the blocked worker must already own the revision"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        // Drop the client future while PostgreSQL holds the revision and is
        // waiting for the pending bucket. Keep the blocker alive throughout.
        tokio::select! {
            result = db.refresh_allocation_usage_until(tenant, now, deadline) =>
                panic!("refresh did not enter pending wait: {result:?}"),
            result = tokio::time::timeout_at(deadline, blocked) => result.unwrap(),
        }
        let after: i64 = tokio::time::timeout_at(
            deadline + REFRESH_BUDGET,
            sqlx::query_scalar(
                "SELECT revision FROM group_allocation_revisions WHERE tenant_id=$1 FOR UPDATE",
            )
            .bind(&key)
            .fetch_one(&db.pool),
        )
        .await
        .expect("the server must release the revision while pending remains locked")
        .unwrap();
        assert_eq!(after, before);
        gate.rollback().await.unwrap();
    }

    async fn exercise_shared_allocations(url: &str) {
        let first = Database::connect(url).await.unwrap();
        first.migrate().await.unwrap();
        let second = Database::connect(url).await.unwrap();
        let tenant = Uuid::now_v7();
        let now = unix_millis();
        let accounts = vec!["a".to_owned(), "b".to_owned()];
        let session = Uuid::now_v7();
        let unbound = first
            .allocation_session(tenant, session, now)
            .await
            .unwrap();
        assert!(unbound.account.is_none());
        assert_eq!(unbound.revision, 0);
        let (empty_revision, empty_usage) = first
            .allocation_revision_and_usage(tenant, &accounts, now)
            .await
            .unwrap();
        assert_eq!(empty_revision, 0);
        assert!(empty_usage.is_empty());
        let (empty_revision, empty_usage) = first
            .allocation_revision_and_usage(tenant, &[], now)
            .await
            .unwrap();
        assert_eq!(empty_revision, 0);
        assert!(empty_usage.is_empty());
        let mut retries = 0;
        let mut expected_session_account = "a";
        for index in 0..32 {
            let revision = first.allocation_revision(tenant).await.unwrap();
            let left_request = Uuid::now_v7();
            let right_request = Uuid::now_v7();
            let (left, right) = tokio::join!(
                first.allocation_reserve(
                    tenant,
                    Some(revision),
                    left_request,
                    Some(session),
                    ("a", 1),
                    now + index
                ),
                second.allocation_reserve(
                    tenant,
                    Some(revision),
                    right_request,
                    None,
                    ("a", 1),
                    now + index
                ),
            );
            let left = left.unwrap() == AllocationOutcome::Committed;
            let right = right.unwrap() == AllocationOutcome::Committed;
            assert_ne!(left, right, "exactly one revision holder reserves first");
            let loser = if left { &second } else { &first };
            let request = if left { right_request } else { left_request };
            let (revision, usage) = loser
                .allocation_revision_and_usage(tenant, &accounts, now)
                .await
                .unwrap();
            let a: u64 = usage
                .iter()
                .filter(|row| row.account == "a")
                .map(|row| row.requests)
                .sum();
            let b: u64 = usage
                .iter()
                .filter(|row| row.account == "b")
                .map(|row| row.requests)
                .sum();
            assert_eq!(
                a,
                b + 1,
                "the second gateway sees the first reservation immediately"
            );
            assert_eq!(
                loser
                    .allocation_reserve(
                        tenant,
                        Some(revision),
                        request,
                        if left { None } else { Some(session) },
                        ("b", 1),
                        now + index
                    )
                    .await
                    .unwrap(),
                AllocationOutcome::Committed
            );
            expected_session_account = if left { "a" } else { "b" };
            assert_eq!(
                loser
                    .allocation_session(tenant, session, now + index)
                    .await
                    .unwrap()
                    .account,
                Some((expected_session_account.to_owned(), 1)),
                "the session-bearing request keeps its identity when retrying the revision fence"
            );
            let bound_request: String = sqlx::query_scalar(
                "SELECT request_id FROM group_allocation_sessions WHERE tenant_id=$1 AND session_key=$2"
            ).bind(tenant.to_string()).bind(session.to_string()).fetch_one(&loser.pool).await.unwrap();
            assert_eq!(bound_request, left_request.to_string());
            retries += 1;
        }
        assert_eq!(retries, 32);
        let usage = second
            .allocation_usage(tenant, &accounts, now)
            .await
            .unwrap();
        assert_eq!(
            usage
                .iter()
                .filter(|row| row.account == "a")
                .map(|row| row.requests)
                .sum::<u64>(),
            32
        );
        assert_eq!(
            usage
                .iter()
                .filter(|row| row.account == "b")
                .map(|row| row.requests)
                .sum::<u64>(),
            32
        );
        let persisted = second
            .allocation_session(tenant, session, now)
            .await
            .unwrap();
        assert_eq!(
            persisted.account,
            Some((expected_session_account.to_owned(), 1))
        );
        assert_eq!(
            persisted.revision,
            first.allocation_revision(tenant).await.unwrap()
        );
        assert_eq!(
            first
                .allocation_reserve(
                    tenant,
                    Some(unbound.revision),
                    Uuid::now_v7(),
                    Some(session),
                    ("stale", 1),
                    now + 99
                )
                .await
                .unwrap(),
            AllocationOutcome::Conflict,
            "an earlier session miss must not replace a concurrent binding"
        );
        let request = Uuid::now_v7();
        let revision = first.allocation_revision(tenant).await.unwrap();
        assert_eq!(
            first
                .allocation_reserve(
                    tenant,
                    Some(revision),
                    request,
                    Some(session),
                    ("a", 1),
                    now + 100
                )
                .await
                .unwrap(),
            AllocationOutcome::Committed
        );
        sqlx::query("INSERT INTO session_routing_terminals(tenant_id,principal_id,key_id,explicit_session_id,model,protocol,request_id,observed_at,status_code,upstream_account_id,expires_at) VALUES($1,$2,$3,'session','model','openai',$4,$5,200,'b',$6)")
            .bind(tenant.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(request.to_string()).bind(now+101).bind(now+DAY_MS).execute(&first.pool).await.unwrap();
        let key = crate::model::AuthenticatedKey {
            key_id: Uuid::now_v7(),
            tenant_id: tenant,
            principal_id: Uuid::now_v7(),
            account_id: Uuid::now_v7(),
            alias: "allocation".into(),
            currency: "USD".into(),
            credential_generation: 1,
            policy: Default::default(),
        };
        let identity = AllocationSession {
            key: &key,
            session: "conversation",
            model: "model",
            protocol: "openai",
        };
        assert_eq!(
            first
                .allocation_preferred_session(identity, Some(session), now + 102)
                .await
                .unwrap()
                .account,
            Some(("b".into(), u64::MAX))
        );
        assert!(
            first
                .allocation_preferred_session(identity, None, now + 102)
                .await
                .unwrap()
                .account
                .is_none()
        );
        sqlx::query("INSERT INTO session_routing_terminals(tenant_id,principal_id,key_id,explicit_session_id,model,protocol,request_id,observed_at,status_code,upstream_account_id,expires_at) VALUES($1,$2,$3,'conversation','model','openai',$4,$5,200,'actual',$6)")
            .bind(tenant.to_string()).bind(key.principal_id.to_string()).bind(key.key_id.to_string()).bind(Uuid::now_v7().to_string()).bind(now+102).bind(now+DAY_MS).execute(&first.pool).await.unwrap();
        for binding in [Some(session), None] {
            assert_eq!(
                first
                    .allocation_preferred_session(identity, binding, now + 103)
                    .await
                    .unwrap()
                    .account,
                Some(("actual".into(), u64::MAX))
            );
        }
        for other in [
            AllocationSession {
                session: "other",
                ..identity
            },
            AllocationSession {
                model: "other",
                ..identity
            },
            AllocationSession {
                protocol: "other",
                ..identity
            },
        ] {
            assert_eq!(
                first
                    .allocation_preferred_session(other, Some(session), now + 103)
                    .await
                    .unwrap()
                    .account,
                Some(("b".into(), u64::MAX))
            );
        }
        for other_key in [
            crate::model::AuthenticatedKey {
                key_id: Uuid::now_v7(),
                ..key.clone()
            },
            crate::model::AuthenticatedKey {
                principal_id: Uuid::now_v7(),
                ..key.clone()
            },
        ] {
            assert_eq!(
                first
                    .allocation_preferred_session(
                        AllocationSession {
                            key: &other_key,
                            ..identity
                        },
                        Some(session),
                        now + 103
                    )
                    .await
                    .unwrap()
                    .account,
                Some(("b".into(), u64::MAX))
            );
        }
        let other_tenant = crate::model::AuthenticatedKey {
            tenant_id: Uuid::now_v7(),
            ..key.clone()
        };
        assert!(
            first
                .allocation_preferred_session(
                    AllocationSession {
                        key: &other_tenant,
                        ..identity
                    },
                    Some(session),
                    now + 103
                )
                .await
                .unwrap()
                .account
                .is_none()
        );
        assert!(
            first
                .allocation_preferred_session(identity, Some(session), now + DAY_MS + 101)
                .await
                .unwrap()
                .account
                .is_none()
        );
        drop(first);
        let restarted = Database::connect(url).await.unwrap();
        assert_eq!(
            restarted
                .allocation_session(tenant, session, now + 102)
                .await
                .unwrap()
                .account
                .unwrap()
                .0,
            "b"
        );
        // Yesterday's final hour participates after midnight; expired hours drop out.
        let midnight = (now / DAY_MS + 1) * DAY_MS;
        sqlx::query("INSERT INTO group_allocation_usage(tenant_id,account_id,hour_bucket,requests,tokens) VALUES($1,'a',$2,90,90000),($1,'b',$2,10,10000),($1,'a',$3,1000,1000000)")
            .bind(tenant.to_string()).bind(midnight/HOUR_MS-1).bind(midnight/HOUR_MS-24).execute(&restarted.pool).await.unwrap();
        let usage = restarted
            .allocation_usage(tenant, &accounts, midnight + 1)
            .await
            .unwrap();
        assert!(usage.iter().all(|row| row.hour >= midnight / HOUR_MS - 23));
        assert!(usage.iter().any(|row| row.requests >= 90));
        if matches!(restarted.backend, DatabaseBackend::PostgreSql) {
            let locked_tenant = Uuid::now_v7();
            assert_eq!(
                restarted
                    .allocation_reserve_until(
                        locked_tenant,
                        Some(0),
                        (Uuid::now_v7(), None),
                        ("a", 1),
                        now,
                        Instant::now(),
                    )
                    .await
                    .unwrap(),
                AllocationOutcome::Busy
            );
            assert_eq!(
                restarted
                    .allocation_reserve(locked_tenant, Some(0), Uuid::now_v7(), None, ("a", 1), now)
                    .await
                    .unwrap(),
                AllocationOutcome::Committed
            );
            let mut holder = restarted.begin_write_transaction().await.unwrap();
            sqlx::query(
                "UPDATE group_allocation_revisions SET revision=revision WHERE tenant_id=$1",
            )
            .bind(locked_tenant.to_string())
            .execute(&mut *holder)
            .await
            .unwrap();
            let retry_request = Uuid::now_v7();
            assert_eq!(
                second
                    .allocation_reserve(locked_tenant, Some(1), retry_request, None, ("b", 1), now)
                    .await
                    .unwrap(),
                AllocationOutcome::Busy
            );
            holder.rollback().await.unwrap();
            assert_eq!(
                second
                    .allocation_reserve(locked_tenant, Some(1), retry_request, None, ("b", 1), now)
                    .await
                    .unwrap(),
                AllocationOutcome::Committed
            );
            let usage = second
                .allocation_usage(locked_tenant, &accounts, now)
                .await
                .unwrap();
            assert_eq!(usage.iter().map(|row| row.requests).sum::<u64>(), 2);
        }
        let duplicate_tenant = Uuid::now_v7();
        let duplicate_request = Uuid::now_v7();
        let duplicate_session = Uuid::now_v7();
        assert_eq!(
            restarted
                .allocation_reserve(
                    duplicate_tenant,
                    Some(0),
                    duplicate_request,
                    Some(duplicate_session),
                    ("a", 1),
                    now
                )
                .await
                .unwrap(),
            AllocationOutcome::Committed
        );
        assert_eq!(
            second
                .allocation_reserve(
                    duplicate_tenant,
                    Some(0),
                    Uuid::now_v7(),
                    None,
                    ("b", 1),
                    now
                )
                .await
                .unwrap(),
            AllocationOutcome::Conflict,
            "a stale sessionless revision is not a lock timeout"
        );
        for revision in [Some(1), None] {
            assert_eq!(
                second
                    .allocation_reserve(
                        duplicate_tenant,
                        revision,
                        duplicate_request,
                        Some(duplicate_session),
                        ("b", 1),
                        now + 1
                    )
                    .await
                    .unwrap(),
                AllocationOutcome::Conflict
            );
            assert_eq!(
                second.allocation_revision(duplicate_tenant).await.unwrap(),
                1
            );
            let usage = second
                .allocation_usage(duplicate_tenant, &accounts, now)
                .await
                .unwrap();
            assert_eq!(usage.len(), 1);
            assert_eq!(usage[0].account, "a");
            assert_eq!(usage[0].requests, 1);
            assert_eq!(
                second
                    .allocation_session(duplicate_tenant, duplicate_session, now)
                    .await
                    .unwrap()
                    .account
                    .unwrap()
                    .0,
                "a"
            );
        }
        let concurrent_tenant = Uuid::now_v7();
        let mut committed = 0_i64;
        for index in 0..16 {
            let request = Uuid::now_v7();
            let refresh_time = now + index * 5001;
            let account = format!("concurrent-account-{}", index % 2);
            let observed = now - (index / 4) * HOUR_MS;
            let (refresh, reservation) = tokio::join!(
                second.refresh_allocation_usage(concurrent_tenant, Uuid::nil(), refresh_time),
                restarted.allocation_reserve(
                    concurrent_tenant,
                    None,
                    request,
                    None,
                    (&account, 1),
                    observed
                ),
            );
            if matches!(reservation, Ok(AllocationOutcome::Committed)) {
                committed += 1;
            }
            let ledger: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM group_allocation_reservations WHERE tenant_id=$1",
            )
            .bind(concurrent_tenant.to_string())
            .fetch_one(&restarted.pool)
            .await
            .unwrap();
            let pending:i64=sqlx::query_scalar("SELECT CAST(COALESCE(SUM(requests),0) AS BIGINT) FROM group_allocation_pending WHERE tenant_id=$1")
                .bind(concurrent_tenant.to_string()).fetch_one(&restarted.pool).await.unwrap();
            assert_eq!(ledger, committed);
            assert_eq!(
                pending,
                ledger,
                "snapshot refresh and existing-session append preserve exact pending counts; refresh_ok={}",
                refresh.is_ok()
            );
        }
        let mut refreshed = false;
        for tick in 0..3 {
            if restarted
                .refresh_allocation_usage(
                    concurrent_tenant,
                    Uuid::nil(),
                    now + 100000 + tick * 5001,
                )
                .await
                .is_ok()
            {
                refreshed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            refreshed,
            "a later independent background tick reconciles pending counts"
        );
        let pending:i64=sqlx::query_scalar("SELECT CAST(COALESCE(SUM(requests),0) AS BIGINT) FROM group_allocation_pending WHERE tenant_id=$1")
            .bind(concurrent_tenant.to_string()).fetch_one(&restarted.pool).await.unwrap();
        assert_eq!(pending, committed);
        assert!(
            committed > 0,
            "at least one concurrent old-session count commits"
        );
        let backlog_tenant = Uuid::now_v7();
        sqlx::query("WITH RECURSIVE sequence(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM sequence WHERE n<25000) INSERT INTO group_allocation_reservations(tenant_id,request_id,account_id,session_key,generation,created_at) SELECT $1,CAST(n AS TEXT),'a','',1,$2 FROM sequence")
            .bind(backlog_tenant.to_string()).bind(now).execute(&restarted.pool).await.unwrap();
        sqlx::query("INSERT INTO group_allocation_pending(tenant_id,account_id,hour_bucket,requests) VALUES($1,'a',$2,25001)")
            .bind(backlog_tenant.to_string()).bind(now/HOUR_MS).execute(&restarted.pool).await.unwrap();
        let other = Uuid::now_v7();
        sqlx::query("INSERT INTO group_allocation_reservations(tenant_id,request_id,account_id,session_key,generation,created_at)
            VALUES($1,'expired','a','',1,$3),($2,'expired','a','',1,$3)")
            .bind(backlog_tenant.to_string()).bind(other.to_string()).bind(now-DAY_MS-1)
            .execute(&restarted.pool).await.unwrap();
        if matches!(restarted.backend, DatabaseBackend::PostgreSql) {
            // Exceed both former worker deadlines without depending on machine speed.
            sqlx::raw_sql(
                "CREATE FUNCTION slow_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN PERFORM pg_sleep(0.12); RETURN OLD; END $$;
                CREATE TRIGGER slow_expiry BEFORE DELETE ON group_allocation_reservations
                FOR EACH ROW WHEN (OLD.request_id='expired') EXECUTE FUNCTION slow_expiry();",
            )
            .execute(&restarted.pool)
            .await
            .unwrap();
        }
        restarted
            .refresh_allocation_history(
                backlog_tenant,
                Uuid::nil(),
                now,
                Instant::now() + REFRESH_BUDGET,
            )
            .await
            .unwrap();
        let survivors: Vec<String> = sqlx::query_scalar(
            "SELECT tenant_id FROM group_allocation_reservations WHERE request_id='expired'",
        )
        .fetch_all(&restarted.pool)
        .await
        .unwrap();
        assert_eq!(survivors, [other.to_string()]);
        // SQLx returns connections asynchronously. Populate every slot before
        // measuring so a serial read cannot race a return and open a new socket.
        if matches!(restarted.backend, DatabaseBackend::PostgreSql) {
            for mut connection in restarted.hold_group_snapshot_pool_for_tests().await {
                connection.return_to_pool().await;
            }
        }
        let started = std::time::Instant::now();
        for sample in 1..=32 {
            let pool = &restarted.pool;
            let idle_before = pool.num_idle();
            let read = restarted.allocation_revision_and_usage(backlog_tenant, &accounts, now);
            // Keep the pending read alive until its phase has been recorded.
            let mut read = std::pin::pin!(read);
            let (_, usage) = tokio::time::timeout(std::time::Duration::from_millis(25), &mut read)
                .await
                .unwrap_or_else(|_| {
                    let diagnostics = pool.diagnostics();
                    let (waiters, initializing, ..) = diagnostics.snapshot();
                    let streaming = diagnostics.direct_stream.load(std::sync::atomic::Ordering::Relaxed);
                    panic!(
                        "compact history exceeded 25ms with 25000 pending requests: sample={sample}/32 idle_before={idle_before} idle={} waiters={waiters} initializing={initializing} streaming={streaming}",
                        pool.num_idle()
                    )
                })
                .unwrap();
            assert_eq!(usage.len(), 1);
            assert_eq!(usage[0].requests, 25000);
        }
        eprintln!(
            "allocation compact reads: 32/32 in budget, 25000 pending requests, elapsed_ms={}",
            started.elapsed().as_millis()
        );
        if matches!(restarted.backend, DatabaseBackend::PostgreSql) {
            cancelled_refresh_releases_revision(&restarted, backlog_tenant, now + 5001).await;
        }
        assert!(
            restarted
                .allocation_session(tenant, session, now + DAY_MS + 102)
                .await
                .unwrap()
                .account
                .is_none()
        );
    }

    #[tokio::test]
    async fn sqlite_allocation_two_gateways_retry_share_history_and_restart() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("allocation.db").display()
        );
        exercise_shared_allocations(&url).await;
    }

    #[tokio::test]
    async fn postgres_allocation_two_gateways_retry_share_history_and_restart() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        let schema = format!("allocation_{}", Uuid::now_v7().simple());
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut isolated = url::Url::parse(&url).unwrap();
        isolated
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        exercise_shared_allocations(isolated.as_str()).await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }
}
