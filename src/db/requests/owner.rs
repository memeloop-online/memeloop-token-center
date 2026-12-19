use super::super::*;

#[cfg(test)]
mod tests;

pub(crate) const REQUEST_OWNER_LEASE_MILLIS: i64 =
    crate::archive_staging::ARCHIVE_STAGING_WRITE_LEASE_MILLIS;
pub(crate) const REQUEST_OWNER_HEARTBEAT_MILLIS: i64 =
    crate::archive_staging::ARCHIVE_STAGING_WRITE_HEARTBEAT_MILLIS;

#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct ProxyRequestOwner {
    pub(crate) request_id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) key_id: Uuid,
    pub(crate) reservation_id: Uuid,
    pub(crate) token: Uuid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RenewalStatus {
    Active,
    Finished,
    Lost,
}

pub(super) enum TerminalLockScope {
    Pending,
    Any,
}

#[derive(Debug)]
pub(super) struct LockedTerminalOwner {
    pub(super) submission_started_at: Option<i64>,
    pub(super) expires_at: Option<i64>,
}

tokio::task_local! {
    // Only durable receipt scans can yield ownership to another replica.
    // The scope follows this future, not a pooled connection or spawned task.
    static RECEIPT_REPLAY: ();
}

const REPLAY_BUSY: &str = "terminal_replay_owner_busy";

impl Database {
    pub(crate) fn replay_terminal_without_waiting<F: std::future::Future>(
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        RECEIPT_REPLAY.scope((), work)
    }

    pub(crate) fn terminal_replay_busy(error: &AppError) -> bool {
        matches!(
            error,
            AppError::Storage {
                code: REPLAY_BUSY,
                ..
            }
        )
    }

    pub(crate) fn batches_proxy_owners(&self) -> bool {
        matches!(self.backend, DatabaseBackend::PostgreSql)
    }

    /// One atomic heartbeat for the live set. A locked request is neither
    /// renewed nor declared lost; its original lease remains the deadline.
    pub(crate) async fn renew_proxy_owner_batch(
        &self,
        owners: &[ProxyRequestOwner],
    ) -> Result<Vec<(Uuid, RenewalStatus)>, AppError> {
        let input = serde_json::to_string(owners)
            .map_err(|_| AppError::internal("proxy_owner_batch_encoding"))?;
        let rows = sqlx::query(
            r#"WITH owners AS MATERIALIZED (
                 SELECT o.*,p.created_at FROM jsonb_to_recordset($1::jsonb)
                   AS o(request_id text,tenant_id text,key_id text,reservation_id text,token text)
                 LEFT JOIN request_record_locators p ON p.id=o.request_id
                   AND p.tenant_id=o.tenant_id AND p.key_id=o.key_id
               ), locked AS MATERIALIZED (
                 SELECT r.id,r.created_at,r.tenant_id,r.reservation_id,o.token
                 FROM owners o JOIN request_records r
                   ON r.id=o.request_id AND r.created_at=o.created_at AND r.tenant_id=o.tenant_id AND r.key_id=o.key_id
                  AND r.reservation_id=o.reservation_id AND r.proxy_owner_token=o.token
                 WHERE r.completed_at IS NULL AND r.submission_started_at IS NULL
                 FOR NO KEY UPDATE OF r SKIP LOCKED
               ), renewed AS (
                 UPDATE request_records r
                 SET proxy_owner_expires_at=(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint+$2
                 FROM locked l WHERE r.id=l.id AND r.created_at=l.created_at
                   AND r.proxy_owner_expires_at>(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint
                 RETURNING r.id,r.tenant_id,r.reservation_id,r.proxy_owner_token
               ), captures AS MATERIALIZED (
                 SELECT s.request_id,s.tenant_id,s.reservation_id
                 FROM response_archive_spools s JOIN renewed r
                   ON s.request_id=r.id AND s.tenant_id=r.tenant_id AND s.reservation_id=r.reservation_id
                 WHERE s.state='capturing' AND s.expires_at>(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint
                 FOR NO KEY UPDATE OF s SKIP LOCKED
               ), extended AS (
                 UPDATE response_archive_spools s SET updated_at=(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint,
                   expires_at=(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint+$3
                 FROM captures c WHERE s.request_id=c.request_id AND s.tenant_id=c.tenant_id
                   AND s.reservation_id=c.reservation_id AND s.state='capturing'
                   AND s.expires_at>(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint
               )
               SELECT o.token, CASE WHEN n.id IS NOT NULL THEN 'active'
                   WHEN r.completed_at IS NOT NULL AND r.error_code IS DISTINCT FROM 'request_expired' THEN 'finished'
                   WHEN r.id IS NULL OR r.completed_at IS NOT NULL OR r.submission_started_at IS NOT NULL
                     OR l.id IS NOT NULL THEN 'lost'
                   ELSE 'locked' END AS outcome
               FROM owners o LEFT JOIN renewed n ON n.proxy_owner_token=o.token
               LEFT JOIN locked l ON l.token=o.token
               LEFT JOIN request_records r ON r.id=o.request_id AND r.created_at=o.created_at AND r.tenant_id=o.tenant_id
                 AND r.key_id=o.key_id AND r.reservation_id=o.reservation_id AND r.proxy_owner_token=o.token"#,
        )
        .bind(input)
        .bind(REQUEST_OWNER_LEASE_MILLIS)
        .bind(super::super::archive_spool::CAPTURE_TTL)
        .fetch_all(&self.pool)
        .await?;
        let mut outcomes = Vec::with_capacity(rows.len());
        for row in rows {
            let status = match row.try_get::<String, _>("outcome")?.as_str() {
                "active" => RenewalStatus::Active,
                "finished" => RenewalStatus::Finished,
                "lost" => RenewalStatus::Lost,
                "locked" => continue,
                _ => return Err(AppError::internal("proxy_owner_batch_status")),
            };
            outcomes.push((parse_uuid(row.try_get("token")?)?, status));
        }
        Ok(outcomes)
    }

    /// Acquire the existing owner CAS without creating a PostgreSQL UPDATE
    /// event. SQLite keeps its first-statement write-lock semantics.
    pub(super) async fn lock_request_terminal_owner(
        &self,
        tx: &mut Transaction<'_, Any>,
        request_id: Uuid,
        tenant_id: Uuid,
        key_id: Uuid,
        reservation_id: Uuid,
        (created_at, scope): (Option<i64>, TerminalLockScope),
    ) -> Result<(Option<LockedTerminalOwner>, Option<i64>), AppError> {
        let pending = if matches!(scope, TerminalLockScope::Pending) {
            " AND completed_at IS NULL"
        } else {
            ""
        };
        if matches!(self.backend, DatabaseBackend::Sqlite) {
            let partition = created_at
                .map(|value| format!(" AND created_at={value}"))
                .unwrap_or_default();
            let sql = format!(
                "UPDATE request_records SET completed_at = completed_at WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4{partition}{pending} RETURNING submission_started_at, proxy_owner_expires_at"
            );
            let owner = sqlx::query_as::<_, (Option<i64>, Option<i64>)>(sqlx::AssertSqlSafe(sql))
                .bind(request_id.to_string())
                .bind(tenant_id.to_string())
                .bind(key_id.to_string())
                .bind(reservation_id.to_string())
                .fetch_optional(&mut **tx)
                .await?
                .map(|(submission_started_at, expires_at)| LockedTerminalOwner {
                    submission_started_at,
                    expires_at,
                });
            return Ok((owner, created_at));
        }
        let created_at = match created_at {
            Some(value) => value,
            None => {
                let Some(locator) = self
                    .authoritative_request_locator_in_transaction(tx, request_id, tenant_id)
                    .await?
                else {
                    return Ok((None, None));
                };
                if locator.key_id != key_id {
                    return Ok((None, None));
                }
                locator.created_at
            }
        };
        // Only the authoritative catalog integer is interpolated. An uncached
        // statement prunes the leaf even under force_generic_plan.
        let owner = format!(
            "FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4 AND created_at={created_at}{pending}"
        );
        let lock = format!(
            "SELECT submission_started_at, proxy_owner_expires_at, 0 AS busy {owner} FOR UPDATE"
        );
        // A skipped row must not be mistaken for a retired source, an applied
        // receipt or an ownership mismatch. Check visibility in the same
        // statement snapshot, only when the locking probe returned no row.
        let sql = if RECEIPT_REPLAY.try_with(|_| ()).is_ok() {
            format!(
                "WITH locked AS ({lock} SKIP LOCKED)
                 SELECT * FROM locked
                 UNION ALL SELECT NULL, NULL, 1
                 WHERE NOT EXISTS (SELECT 1 FROM locked) AND EXISTS (SELECT 1 {owner})"
            )
        } else {
            lock
        };
        let matched = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .bind(request_id.to_string())
            .bind(tenant_id.to_string())
            .bind(key_id.to_string())
            .bind(reservation_id.to_string())
            .fetch_optional(&mut **tx)
            .await?;
        let Some(row) = matched else {
            return Ok((None, Some(created_at)));
        };
        if row.try_get::<i32, _>("busy")? != 0 {
            return Err(AppError::storage(REPLAY_BUSY));
        }
        let owner = LockedTerminalOwner {
            submission_started_at: row.try_get("submission_started_at")?,
            expires_at: row.try_get("proxy_owner_expires_at")?,
        };
        Ok((Some(owner), Some(created_at)))
    }

    pub(crate) async fn proxy_request_owner_finished(
        &self,
        owner: &ProxyRequestOwner,
    ) -> Result<bool, AppError> {
        Ok(sqlx::query("SELECT 1 FROM request_records WHERE id = $1 AND tenant_id = $2 AND key_id = $3 AND reservation_id = $4 AND proxy_owner_token = $5 AND completed_at IS NOT NULL AND (error_code IS NULL OR error_code <> 'request_expired')")
            .bind(owner.request_id.to_string()).bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string()).bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string())
            .fetch_optional(&self.pool).await?.is_some())
    }

    pub(super) fn request_owner_clock_sql(&self) -> &'static str {
        match self.backend {
            DatabaseBackend::PostgreSql => {
                "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"
            }
            DatabaseBackend::Sqlite => "CAST((julianday('now') - 2440587.5) * 86400000 AS BIGINT)",
        }
    }

    pub(super) async fn request_owner_now(
        &self,
        connection: &mut AnyConnection,
    ) -> Result<i64, AppError> {
        let query = format!("SELECT {}", self.request_owner_clock_sql());
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_one(connection)
            .await?)
    }

    pub(super) async fn initialize_proxy_request_owner(
        &self,
        tx: &mut Transaction<'_, Any>,
        request: &NewRequest,
        created_at: i64,
        defer_started: bool,
        upstream_model: Option<&str>,
        key: &AuthenticatedKey,
    ) -> Result<ProxyRequestOwner, AppError> {
        // Only the transaction that created this exact request may initialize
        // its owner. No acquisition retry may take over an existing request.
        let thin_started = defer_started && matches!(self.backend, DatabaseBackend::PostgreSql);
        let owner = ProxyRequestOwner {
            request_id: request.request_id,
            tenant_id: request.tenant_id,
            key_id: request.key_id,
            reservation_id: request.reservation_id,
            token: Uuid::now_v7(),
        };
        let marker = if defer_started && !thin_started {
            ",started_event_pending=1"
        } else {
            ""
        };
        let query = format!(
            "UPDATE request_records SET proxy_owner_token=$6,proxy_owner_expires_at={} + $7{marker} WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5 AND completed_at IS NULL AND submission_started_at IS NULL AND proxy_owner_token IS NULL",
            self.request_owner_clock_sql()
        );
        let updated = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(owner.request_id.to_string())
            .bind(created_at)
            .bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string())
            .bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string())
            .bind(REQUEST_OWNER_LEASE_MILLIS)
            .execute(&mut **tx)
            .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict("new request ownership changed".into()));
        }
        if thin_started {
            super::started_duty::enqueue_proxy(tx, request, created_at, upstream_model, key)
                .await?;
        }
        Ok(owner)
    }

    #[cfg(test)]
    pub(crate) async fn acquire_proxy_request_owner(
        &self,
        owner: &ProxyRequestOwner,
    ) -> Result<bool, AppError> {
        self.write_proxy_request_owner(owner, true).await
    }

    pub(crate) async fn renew_proxy_request_owner(
        &self,
        owner: &ProxyRequestOwner,
    ) -> Result<bool, AppError> {
        self.write_proxy_request_owner(owner, false).await
    }

    async fn write_proxy_request_owner(
        &self,
        owner: &ProxyRequestOwner,
        acquire: bool,
    ) -> Result<bool, AppError> {
        let mut transaction = self.begin_write_transaction().await?;
        let locked = sqlx::query("UPDATE request_records SET proxy_owner_token = $5 WHERE id = $1 AND tenant_id = $2 AND key_id = $3 AND reservation_id = $4 AND completed_at IS NULL AND submission_started_at IS NULL AND (proxy_owner_token = $5 OR ($6 = 1 AND proxy_owner_token IS NULL))")
            .bind(owner.request_id.to_string())
            .bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string())
            .bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string())
            .bind(i64::from(acquire))
            .execute(&mut *transaction).await?;
        if locked.rows_affected() == 0 {
            return Ok(false);
        }
        let now = self.request_owner_now(&mut transaction).await?;
        sqlx::query("UPDATE request_records SET proxy_owner_expires_at = $1 WHERE id = $2 AND tenant_id = $3 AND key_id = $4 AND reservation_id = $5 AND proxy_owner_token = $6 AND completed_at IS NULL")
            .bind(now.saturating_add(REQUEST_OWNER_LEASE_MILLIS))
            .bind(owner.request_id.to_string()).bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string()).bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string()).execute(&mut *transaction).await?;
        sqlx::query("UPDATE response_archive_spools SET updated_at = $1, expires_at = $2 WHERE request_id = $3 AND tenant_id = $4 AND reservation_id = $5 AND state = 'capturing' AND expires_at > $1")
            .bind(now).bind(now.saturating_add(super::super::archive_spool::CAPTURE_TTL))
            .bind(owner.request_id.to_string()).bind(owner.tenant_id.to_string())
            .bind(owner.reservation_id.to_string()).execute(&mut *transaction).await?;
        transaction.commit().await?;
        Ok(true)
    }
}
