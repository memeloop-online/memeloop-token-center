use super::super::*;

#[cfg(test)]
mod tests;

pub(crate) const REQUEST_OWNER_LEASE_MILLIS: i64 =
    crate::archive_staging::ARCHIVE_STAGING_WRITE_LEASE_MILLIS;
pub(crate) const REQUEST_OWNER_HEARTBEAT_MILLIS: i64 =
    crate::archive_staging::ARCHIVE_STAGING_WRITE_HEARTBEAT_MILLIS;

#[derive(Clone, Debug)]
pub(crate) struct ProxyRequestOwner {
    pub(crate) request_id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) key_id: Uuid,
    pub(crate) reservation_id: Uuid,
    pub(crate) token: Uuid,
}

pub(super) enum TerminalLockScope {
    Pending,
    Any,
}

impl Database {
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
    ) -> Result<(u64, Option<i64>), AppError> {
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
                "UPDATE request_records SET completed_at = completed_at WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4{partition}{pending}"
            );
            let affected = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(request_id.to_string())
                .bind(tenant_id.to_string())
                .bind(key_id.to_string())
                .bind(reservation_id.to_string())
                .execute(&mut **tx)
                .await?
                .rows_affected();
            return Ok((affected, created_at));
        }
        let created_at = match created_at {
            Some(value) => value,
            None => {
                let Some(locator) = self
                    .authoritative_request_locator_in_transaction(tx, request_id, tenant_id)
                    .await?
                else {
                    return Ok((0, None));
                };
                if locator.key_id != key_id {
                    return Ok((0, None));
                }
                locator.created_at
            }
        };
        // Only the authoritative catalog integer is interpolated. An uncached
        // statement prunes the leaf even under force_generic_plan.
        let sql = format!(
            "SELECT 1 FROM request_records WHERE id=$1 AND tenant_id=$2 AND key_id=$3 AND reservation_id=$4 AND created_at={created_at}{pending} FOR UPDATE"
        );
        let matched = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .bind(request_id.to_string())
            .bind(tenant_id.to_string())
            .bind(key_id.to_string())
            .bind(reservation_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .is_some();
        Ok((u64::from(matched), Some(created_at)))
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
        owner: &ProxyRequestOwner,
        created_at: i64,
        defer_started: bool,
    ) -> Result<(), AppError> {
        // Only the transaction that created this exact request may initialize
        // its owner. No acquisition retry may take over an existing request.
        let thin_started = defer_started && matches!(self.backend, DatabaseBackend::PostgreSql);
        let (lease_assignment, expiry_or_duration) = if defer_started && !thin_started {
            (
                format!(
                    "proxy_owner_expires_at={} + $7,started_event_pending=1",
                    self.request_owner_clock_sql()
                ),
                REQUEST_OWNER_LEASE_MILLIS,
            )
        } else {
            let now = self.request_owner_now(tx).await?;
            (
                "proxy_owner_expires_at=$7".to_owned(),
                now.saturating_add(REQUEST_OWNER_LEASE_MILLIS),
            )
        };
        let query = format!(
            "UPDATE request_records SET proxy_owner_token=$6,{lease_assignment} WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5 AND completed_at IS NULL AND submission_started_at IS NULL AND proxy_owner_token IS NULL"
        );
        let updated = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(owner.request_id.to_string())
            .bind(created_at)
            .bind(owner.tenant_id.to_string())
            .bind(owner.key_id.to_string())
            .bind(owner.reservation_id.to_string())
            .bind(owner.token.to_string())
            .bind(expiry_or_duration)
            .execute(&mut **tx)
            .await?;
        if updated.rows_affected() != 1 {
            return Err(AppError::Conflict("new request ownership changed".into()));
        }
        if thin_started {
            let row = sqlx::query("SELECT protocol,model,request_object FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5")
                .bind(owner.request_id.to_string()).bind(created_at)
                .bind(owner.tenant_id.to_string()).bind(owner.key_id.to_string())
                .bind(owner.reservation_id.to_string()).fetch_one(&mut **tx).await?;
            let request = NewRequest {
                request_id: owner.request_id,
                tenant_id: owner.tenant_id,
                key_id: owner.key_id,
                reservation_id: owner.reservation_id,
                protocol: row.try_get("protocol")?,
                model: row.try_get("model")?,
                request_object: row.try_get("request_object")?,
                upstream_account_id: None,
                model_route_id: None,
            };
            super::started_duty::enqueue(tx, &request, created_at).await?;
        }
        Ok(())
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
