use super::super::*;

/// Serialize non-key account mutations without creating a new PostgreSQL tuple.
/// Only read columns of the locked row here: related tables need a fresh
/// statement snapshot after waiting for another writer. SQLite still needs a
/// write to acquire the writer lock in deferred transactions.
pub(crate) async fn lock_credit_account(
    tx: &mut Transaction<'_, Any>,
    account_id: &str,
    tenant_id: Option<&str>,
) -> Result<Option<AnyRow>, AppError> {
    let statement = if tx.as_mut().backend_name() == "PostgreSQL" {
        "SELECT available_micros, currency FROM credit_accounts
         WHERE id = $1 AND (CAST($2 AS TEXT) IS NULL OR tenant_id = $2)
         FOR NO KEY UPDATE"
    } else {
        "UPDATE credit_accounts SET updated_at = updated_at
         WHERE id = $1 AND ($2 IS NULL OR tenant_id = $2)
         RETURNING available_micros, currency"
    };
    Ok(sqlx::query(statement)
        .bind(account_id)
        .bind(tenant_id)
        .fetch_optional(&mut **tx)
        .await?)
}

async fn ensure_account_usage_state(
    transaction: &mut Transaction<'_, Any>,
    account_id: &str,
    now: i64,
) -> Result<(), AppError> {
    // ON CONFLICT alone does not skip the INSERT's historical SELECT. Check
    // the indexed rollup first, while preserving the original locked-account
    // initialization and conflict handling for genuinely missing rows.
    if sqlx::query("SELECT account_id FROM account_usage_state WHERE account_id = $1")
        .bind(account_id)
        .fetch_optional(&mut **transaction)
        .await?
        .is_some()
    {
        return Ok(());
    }
    // Migration-era and external importers may have created a legitimate
    // credit account without the rollup row introduced in schema v22. Repair
    // that invariant while the account is locked. Deriving the initial value
    // from already-projected and prepaid ledger entries avoids double-counting
    // metered settlements that still await their exactly-once outbox update.
    sqlx::query(
        "INSERT INTO account_usage_state (account_id, settled_lifetime_micros, updated_at) SELECT a.id, COALESCE((SELECT SUM(CASE WHEN l.amount_micros < 0 THEN -l.amount_micros ELSE 0 END) FROM ledger_entries l WHERE l.account_id = a.id AND l.kind = 'usage' AND NOT EXISTS (SELECT 1 FROM metered_usage_projection_outbox o WHERE o.reservation_id = l.source AND o.account_id = a.id AND o.projected_at IS NULL)), 0), $2 FROM credit_accounts a WHERE a.id = $1 ON CONFLICT(account_id) DO NOTHING",
    )
    .bind(account_id)
    .bind(now)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

async fn account_usage_snapshot(
    transaction: &mut Transaction<'_, Any>,
    account_id: Uuid,
    now: i64,
) -> Result<i64, AppError> {
    let account_id = account_id.to_string();
    ensure_account_usage_state(transaction, &account_id, now).await?;

    let state = sqlx::query(
        "SELECT settled_lifetime_micros + CAST(COALESCE((SELECT SUM(actual_micros) FROM metered_usage_projection_outbox WHERE account_id = $1 AND projected_at IS NULL), 0) AS BIGINT) AS settled_lifetime_micros FROM account_usage_state WHERE account_id = $1",
    )
    .bind(&account_id)
    .fetch_optional(&mut **transaction)
    .await?
    .ok_or(AppError::NotFound)?;
    Ok(state.try_get("settled_lifetime_micros")?)
}

pub(crate) async fn apply_account_usage_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    account_id: &str,
    actual_micros: i64,
    now: i64,
) -> Result<(), AppError> {
    if lock_credit_account(transaction, account_id, None)
        .await?
        .is_none()
    {
        return Err(AppError::Conflict(
            "metered usage update account no longer exists".into(),
        ));
    }
    if actual_micros < 0 {
        return Err(AppError::Conflict(
            "metered usage update amount must be non-negative".into(),
        ));
    }
    let maximum_existing_usage = i64::MAX.checked_sub(actual_micros).ok_or_else(|| {
        AppError::Conflict("metered usage update would overflow account lifetime usage".into())
    })?;
    // The guarded update is also the existence check on the common path.
    // Only a missing or overflowing rollup can reach the single repair retry.
    let increment = || {
        sqlx::query(
            "UPDATE account_usage_state SET settled_lifetime_micros = settled_lifetime_micros + $1, updated_at = $2 WHERE account_id = $3 AND settled_lifetime_micros <= $4",
        )
        .bind(actual_micros)
        .bind(now)
        .bind(account_id)
        .bind(maximum_existing_usage)
    };
    if increment()
        .execute(&mut **transaction)
        .await?
        .rows_affected()
        == 1
    {
        return Ok(());
    }
    ensure_account_usage_state(transaction, account_id, now).await?;
    if increment()
        .execute(&mut **transaction)
        .await?
        .rows_affected()
        != 1
    {
        return Err(AppError::Conflict(
            "metered usage update would overflow account lifetime usage".into(),
        ));
    }
    Ok(())
}

impl Database {
    pub async fn require_account_exists(&self, account_id: Uuid) -> Result<(), AppError> {
        let exists = sqlx::query("SELECT id FROM credit_accounts WHERE id = $1")
            .bind(account_id.to_string())
            .fetch_optional(&self.pool)
            .await?
            .is_some();
        exists.then_some(()).ok_or(AppError::NotFound)
    }

    pub async fn list_account_ledger(
        &self,
        account_id: Uuid,
        limit: i64,
    ) -> Result<Vec<LedgerEntryView>, AppError> {
        self.list_account_ledger_page(account_id, limit, None).await
    }

    /// Lists ledger entries using an exclusive descending
    /// `(created_at, entry_id)` cursor. Account ownership is checked by the
    /// HTTP boundary before this method is called; the account predicate is
    /// retained in every page query so entries cannot cross accounts.
    pub async fn list_account_ledger_page(
        &self,
        account_id: Uuid,
        limit: i64,
        before: Option<(i64, Uuid)>,
    ) -> Result<Vec<LedgerEntryView>, AppError> {
        let (before_created_at, before_id) = before
            .map(|(created_at, id)| (created_at, id.to_string()))
            .unwrap_or_else(|| (i64::MAX, "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned()));
        let rows = sqlx::query(
            "SELECT id, kind, amount_micros, currency, source, idempotency_key, created_at FROM ledger_entries WHERE account_id = $1 AND (created_at < $2 OR (created_at = $2 AND id < $3)) ORDER BY created_at DESC, id DESC LIMIT $4",
        )
        .bind(account_id.to_string())
        .bind(before_created_at)
        .bind(before_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(LedgerEntryView {
                    entry_id: parse_uuid(row.try_get("id")?)?,
                    kind: row.try_get("kind")?,
                    amount: micros_to_decimal_string(row.try_get("amount_micros")?),
                    currency: row.try_get("currency")?,
                    source: row.try_get("source")?,
                    idempotency_key: row.try_get("idempotency_key")?,
                    created_at: row.try_get("created_at")?,
                })
            })
            .collect()
    }

    pub async fn grant(
        &self,
        account_id: Uuid,
        amount: Decimal,
        source: &str,
        idempotency_key: &str,
    ) -> Result<String, AppError> {
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let source = source.trim();
        if source.is_empty() || source.len() > 200 {
            return Err(AppError::BadRequest(
                "source must contain 1 to 200 characters".into(),
            ));
        }
        let amount_micros = decimal_to_micros(amount)?;
        if amount_micros <= 0 {
            return Err(AppError::BadRequest("grant amount must be positive".into()));
        }
        let now = unix_millis();
        let mut tx = self.pool.begin().await?;
        let row = lock_credit_account(&mut tx, &account_id.to_string(), None)
            .await?
            .ok_or(AppError::NotFound)?;
        let currency: String = row.try_get("currency")?;
        super::entitlements::require_independent_wallet(&mut tx, account_id).await?;
        let usage_snapshot = account_usage_snapshot(&mut tx, account_id, now).await?;
        let inserted = sqlx::query(
            "INSERT INTO ledger_entries (id, account_id, kind, amount_micros, currency, source, idempotency_key, created_at, account_usage_micros_snapshot) VALUES ($1, $2, 'grant', $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(account_id.to_string())
        .bind(amount_micros)
        .bind(&currency)
        .bind(source)
        .bind(idempotency_key)
        .bind(now)
        .bind(usage_snapshot)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT amount_micros, source FROM ledger_entries WHERE idempotency_key = $1 AND account_id = $2 AND kind = 'grant'",
            )
            .bind(idempotency_key)
            .bind(account_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(AppError::Forbidden)?;
            let existing_amount: i64 = existing.try_get("amount_micros")?;
            let existing_source: String = existing.try_get("source")?;
            if existing_amount != amount_micros || existing_source != source {
                return Err(AppError::BadRequest(
                    "Idempotency-Key was already used for a different grant".into(),
                ));
            }
            tx.commit().await?;
            return Ok(micros_to_decimal_string(existing_amount));
        }
        sqlx::query(
            "UPDATE credit_accounts SET available_micros = available_micros + $1, updated_at = $2 WHERE id = $3",
        )
        .bind(amount_micros)
        .bind(now)
        .bind(account_id.to_string())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(micros_to_decimal_string(amount_micros))
    }

    pub async fn reverse_grant(
        &self,
        account_id: Uuid,
        grant_idempotency_key: &str,
        source: &str,
        idempotency_key: &str,
    ) -> Result<String, AppError> {
        validate_idempotency_key(grant_idempotency_key, "grant_idempotency_key")?;
        validate_idempotency_key(idempotency_key, "Idempotency-Key")?;
        let source = source.trim();
        if source.is_empty() || source.len() > 200 {
            return Err(AppError::BadRequest(
                "source must contain 1 to 200 characters".into(),
            ));
        }

        let now = unix_millis();
        let mut tx = self.pool.begin().await?;
        lock_credit_account(&mut tx, &account_id.to_string(), None)
            .await?
            .ok_or(AppError::NotFound)?;
        let original = sqlx::query(
            "SELECT id, amount_micros, currency, account_usage_micros_snapshot FROM ledger_entries WHERE account_id = $1 AND kind = 'grant' AND idempotency_key = $2",
        )
        .bind(account_id.to_string())
        .bind(grant_idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(AppError::NotFound)?;
        let original_id: String = original.try_get("id")?;
        let amount_micros: i64 = original.try_get("amount_micros")?;
        let currency: String = original.try_get("currency")?;
        let usage_snapshot: i64 = original.try_get("account_usage_micros_snapshot")?;
        let current_usage = account_usage_snapshot(&mut tx, account_id, now).await?;
        if current_usage != usage_snapshot {
            return Err(AppError::BadRequest(
                "grant cannot be automatically reversed after account usage".into(),
            ));
        }

        let inserted = sqlx::query(
            "INSERT INTO ledger_entries (id, account_id, kind, amount_micros, currency, source, idempotency_key, reference_entry_id, created_at) VALUES ($1, $2, 'grant_reversal', $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(account_id.to_string())
        .bind(-amount_micros)
        .bind(&currency)
        .bind(source)
        .bind(idempotency_key)
        .bind(&original_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            let replay = sqlx::query(
                "SELECT amount_micros, reference_entry_id FROM ledger_entries WHERE account_id = $1 AND kind = 'grant_reversal' AND idempotency_key = $2",
            )
            .bind(account_id.to_string())
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(replay) = replay {
                let replay_reference: Option<String> = replay.try_get("reference_entry_id")?;
                if replay_reference.as_deref() != Some(original_id.as_str()) {
                    return Err(AppError::BadRequest(
                        "Idempotency-Key was already used for a different grant reversal".into(),
                    ));
                }
                let replay_amount: i64 = replay.try_get("amount_micros")?;
                tx.commit().await?;
                return Ok(micros_to_decimal_string(replay_amount.saturating_abs()));
            }
            let existing_idempotency = sqlx::query(
                "SELECT kind FROM ledger_entries WHERE account_id = $1 AND idempotency_key = $2",
            )
            .bind(account_id.to_string())
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await?;
            if existing_idempotency.is_some() {
                return Err(AppError::BadRequest(
                    "Idempotency-Key was already used for a different ledger operation".into(),
                ));
            }
            return Err(AppError::BadRequest("grant was already reversed".into()));
        }

        let updated = sqlx::query(
            "UPDATE credit_accounts SET available_micros = available_micros - $1, updated_at = $2 WHERE id = $3 AND currency = $4 AND available_micros >= $5",
        )
        .bind(amount_micros)
        .bind(now)
        .bind(account_id.to_string())
        .bind(&currency)
        .bind(amount_micros)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            let exists = sqlx::query("SELECT id FROM credit_accounts WHERE id = $1")
                .bind(account_id.to_string())
                .fetch_optional(&mut *tx)
                .await?
                .is_some();
            return Err(if exists {
                AppError::QuotaExceeded
            } else {
                AppError::NotFound
            });
        }
        tx.commit().await?;
        Ok(micros_to_decimal_string(amount_micros))
    }
}

#[cfg(test)]
mod initialization_contracts {
    use super::*;

    async fn pool() -> sqlx::AnyPool {
        sqlx::any::install_default_drivers();
        let pool = sqlx::any::AnyPoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE account_usage_state (account_id TEXT PRIMARY KEY, settled_lifetime_micros BIGINT NOT NULL, updated_at BIGINT NOT NULL)").execute(&pool).await.unwrap();
        pool
    }

    #[tokio::test]
    async fn postgres_account_lock_preserves_tuple_version() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        sqlx::any::install_default_drivers();
        let pool = sqlx::AnyPool::connect(&url).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("CREATE TEMP TABLE credit_accounts (id TEXT PRIMARY KEY, tenant_id TEXT, available_micros BIGINT, currency TEXT, updated_at BIGINT) ON COMMIT DROP")
            .execute(&mut *tx).await.unwrap();
        let before: String = sqlx::query_scalar("INSERT INTO credit_accounts VALUES ('account', 'tenant', 42, 'USD', 7) RETURNING ctid::text")
            .fetch_one(&mut *tx).await.unwrap();
        let account = lock_credit_account(&mut tx, "account", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(account.get::<i64, _>("available_micros"), 42);
        let after: String = sqlx::query_scalar("SELECT ctid::text FROM credit_accounts")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(before, after);
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn locked_account_scopes_tenants_and_guards_usage_without_history() {
        let pool = pool().await;
        sqlx::query("CREATE TABLE credit_accounts (id TEXT PRIMARY KEY, tenant_id TEXT, available_micros BIGINT, currency TEXT, updated_at BIGINT)").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO credit_accounts VALUES ('account', 'tenant', 42, 'USD', 7)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO account_usage_state VALUES ('account', 321, 7)")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            lock_credit_account(&mut tx, "account", Some("other"))
                .await
                .unwrap()
                .is_none()
        );
        let row = lock_credit_account(&mut tx, "account", Some("tenant"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<i64, _>("available_micros"), 42);
        assert_eq!(row.get::<String, _>("currency"), "USD");
        apply_account_usage_in_transaction(&mut tx, "account", 100, 8)
            .await
            .unwrap();
        assert!(matches!(
            apply_account_usage_in_transaction(&mut tx, "account", i64::MAX, 9).await,
            Err(AppError::Conflict(_))
        ));
        let total: i64 = sqlx::query_scalar(
            "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id = 'account'",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(total, 421);
    }

    #[tokio::test]
    async fn existing_usage_state_never_reads_historical_ledger() {
        let pool = pool().await;
        sqlx::query("INSERT INTO account_usage_state VALUES ('account', 321, 7)")
            .execute(&pool)
            .await
            .unwrap();
        // No historical tables exist: evaluating the old INSERT/SELECT fails.
        let mut tx = pool.begin().await.unwrap();
        ensure_account_usage_state(&mut tx, "account", 99)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let row = sqlx::query("SELECT settled_lifetime_micros,updated_at FROM account_usage_state WHERE account_id='account'").fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<i64, _>("settled_lifetime_micros"), 321);
        assert_eq!(row.get::<i64, _>("updated_at"), 7);
    }

    #[tokio::test]
    async fn missing_usage_state_initializes_once_excluding_pending_settlements() {
        let pool = pool().await;
        for sql in [
            "CREATE TABLE credit_accounts (id TEXT PRIMARY KEY)",
            "CREATE TABLE ledger_entries (account_id TEXT,kind TEXT,amount_micros BIGINT,source TEXT)",
            "CREATE TABLE metered_usage_projection_outbox (reservation_id TEXT,account_id TEXT,projected_at BIGINT)",
            "INSERT INTO credit_accounts VALUES ('account')",
            "INSERT INTO ledger_entries VALUES ('account','usage',-200,'paid'),('account','usage',-300,'pending')",
            "INSERT INTO metered_usage_projection_outbox VALUES ('pending','account',NULL)",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        ensure_account_usage_state(&mut tx, "account", 10)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        ensure_account_usage_state(&mut tx, "account", 20)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let value: i64 = sqlx::query_scalar(
            "SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id='account'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(value, 200);
    }
}
