//! PostgreSQL started-event obligations. Callers hold the exact source row
//! before touching a duty; candidate enumeration must remain unlocked.
use super::super::*;

/// Freeze only the original started payload and its exact source identity.
/// In mixed mode the old marker remains authoritative until publication. The
/// thin row is its indexed claim projection, never a second independent event.
pub(super) async fn enqueue(
    tx: &mut Transaction<'_, Any>,
    request: &NewRequest,
    created_at: i64,
) -> Result<(), AppError> {
    let legacy: bool = sqlx::query_scalar(
        "SELECT legacy_column FROM request_started_duty_receipt WHERE singleton=1",
    )
    .fetch_one(&mut **tx)
    .await?;
    if legacy {
        let changed = sqlx::query("UPDATE request_records SET started_event_pending=1 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5")
            .bind(request.request_id.to_string()).bind(created_at)
            .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
            .bind(request.reservation_id.to_string()).execute(&mut **tx).await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "started duty source identity changed".into(),
            ));
        }
    }
    let inserted=sqlx::query("INSERT INTO request_started_event_duties(request_id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object,legacy_marker) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(request_id) DO NOTHING")
        .bind(request.request_id.to_string()).bind(created_at)
        .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
        .bind(request.reservation_id.to_string()).bind(&request.protocol)
        .bind(&request.model).bind(&request.request_object).bind(legacy)
        .execute(&mut **tx).await?;
    if inserted.rows_affected() == 0 {
        let identical: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 AND reservation_id=$5 AND protocol=$6 AND model=$7 AND request_object=$8 AND legacy_marker=$9)")
            .bind(request.request_id.to_string()).bind(created_at)
            .bind(request.tenant_id.to_string()).bind(request.key_id.to_string())
            .bind(request.reservation_id.to_string()).bind(&request.protocol)
            .bind(&request.model).bind(&request.request_object).bind(legacy)
            .fetch_one(&mut **tx).await?;
        if !identical {
            return Err(AppError::Conflict(
                "started duty frozen identity changed".into(),
            ));
        }
    }
    Ok(())
}

/// Read candidate identity first, then lock its exact partition row, then duty.
/// The source mutex is shared by old and new terminal publishers during rolling
/// compatibility. A marker already cleared by an old publisher is not replayed.
pub(super) async fn take(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<Option<(NewRequest, i64)>, AppError> {
    let candidate = sqlx::query(
        "SELECT created_at,tenant_id,key_id FROM request_started_event_duties WHERE request_id=$1",
    )
    .bind(request_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(candidate) = candidate else {
        return take_legacy(tx, request_id).await;
    };
    let created_at: i64 = candidate.try_get("created_at")?;
    let tenant: String = candidate.try_get("tenant_id")?;
    let key: String = candidate.try_get("key_id")?;
    let source=sqlx::query("SELECT id FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .fetch_optional(&mut **tx).await?;
    if source.is_none() {
        return Err(AppError::Conflict("started duty source unavailable".into()));
    }
    let row=sqlx::query("SELECT reservation_id,protocol,model,request_object,legacy_marker FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let legacy: bool = row.try_get("legacy_marker")?;
    let consumed = if legacy {
        let pending:i64=sqlx::query_scalar("SELECT started_event_pending FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
            .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
            .fetch_one(&mut **tx).await?;
        pending == 0
    } else {
        false
    };
    // Deletion and actual PreparedEventCapture publication commit together.
    // Any failure or cursor contention rolls back the obligation removal.
    sqlx::query("DELETE FROM request_started_event_duties WHERE request_id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
        .execute(&mut **tx).await?;
    if consumed {
        return Ok(None);
    }
    if legacy {
        sqlx::query("UPDATE request_records SET started_event_pending=0 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
            .bind(request_id).bind(created_at).bind(&tenant).bind(&key)
            .execute(&mut **tx).await?;
    }
    Ok(Some((
        NewRequest {
            request_id: parse_uuid(request_id.to_owned())?,
            tenant_id: parse_uuid(tenant)?,
            key_id: parse_uuid(key)?,
            reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
            protocol: row.try_get("protocol")?,
            model: row.try_get("model")?,
            request_object: row.try_get("request_object")?,
            upstream_account_id: None,
            model_route_id: None,
        },
        created_at,
    )))
}

// Terminal publishers can encounter an old writer's marker before the bounded
// legacy scanner has indexed it. Resolve through the existing exact locator.
async fn take_legacy(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<Option<(NewRequest, i64)>, AppError> {
    let legacy: bool = sqlx::query_scalar(
        "SELECT legacy_column FROM request_started_duty_receipt WHERE singleton=1",
    )
    .fetch_one(&mut **tx)
    .await?;
    if !legacy {
        return Ok(None);
    }
    let locator =
        sqlx::query("SELECT created_at,tenant_id,key_id FROM request_record_locators WHERE id=$1")
            .bind(request_id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(locator) = locator else {
        return Ok(None);
    };
    let created_at: i64 = locator.try_get("created_at")?;
    let tenant: String = locator.try_get("tenant_id")?;
    let key: String = locator.try_get("key_id")?;
    let row=sqlx::query("SELECT reservation_id,protocol,model,request_object,started_event_pending FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<i64, _>("started_event_pending")? == 0 {
        return Ok(None);
    }
    sqlx::query("UPDATE request_records SET started_event_pending=0 WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4")
        .bind(request_id).bind(created_at).bind(&tenant).bind(&key).execute(&mut **tx).await?;
    Ok(Some((
        NewRequest {
            request_id: parse_uuid(request_id.to_owned())?,
            tenant_id: parse_uuid(tenant)?,
            key_id: parse_uuid(key)?,
            reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
            protocol: row.try_get("protocol")?,
            model: row.try_get("model")?,
            request_object: row.try_get("request_object")?,
            upstream_account_id: None,
            model_route_id: None,
        },
        created_at,
    )))
}

impl Database {
    /// One bounded keyset page from one known leaf. No pending-index build or
    /// startup scan is needed. A busy source leaves its cursor unadvanced.
    pub(super) async fn recover_legacy_started_duty_page(&self) -> Result<(), AppError> {
        if self.backend != DatabaseBackend::PostgreSql {
            return Ok(());
        }
        let legacy: bool = sqlx::query_scalar(
            "SELECT legacy_column FROM request_started_duty_receipt WHERE singleton=1",
        )
        .fetch_one(&self.pool)
        .await?;
        if !legacy {
            return Ok(());
        }
        let checkpoint = sqlx::query(
            "SELECT leaf_oid,after_id,after_at FROM request_started_duty_scan WHERE singleton=1",
        )
        .fetch_one(&self.pool)
        .await?;
        let old_leaf: i64 = checkpoint.try_get("leaf_oid")?;
        let mut after_id: String = checkpoint.try_get("after_id")?;
        let mut after_at: i64 = checkpoint.try_get("after_at")?;
        let leaf=sqlx::query("SELECT p.oid::bigint AS oid,quote_ident(n.nspname)||'.'||quote_ident(p.relname) AS relation FROM pg_partition_tree('request_records') t JOIN pg_class p ON p.oid=t.relid JOIN pg_namespace n ON n.oid=p.relnamespace WHERE t.isleaf AND p.oid::bigint >= $1 ORDER BY p.oid LIMIT 1")
            .bind(old_leaf).fetch_optional(&self.pool).await?;
        let Some(leaf) = leaf else {
            // Repeat bounded passes while an old writer can commit an earlier
            // timestamp after a previous pass. Never declare retirement here.
            sqlx::query("UPDATE request_started_duty_scan SET leaf_oid=0,after_id='',after_at=0 WHERE singleton=1 AND leaf_oid=$1 AND after_id=$2 AND after_at=$3")
                .bind(old_leaf).bind(&after_id).bind(after_at).execute(&self.pool).await?;
            return Ok(());
        };
        let oid: i64 = leaf.try_get("oid")?;
        let relation: String = leaf.try_get("relation")?;
        if oid != old_leaf {
            let changed=sqlx::query("UPDATE request_started_duty_scan SET leaf_oid=$4,after_id='',after_at=0 WHERE singleton=1 AND leaf_oid=$1 AND after_id=$2 AND after_at=$3")
                .bind(old_leaf).bind(&after_id).bind(after_at).bind(oid).execute(&self.pool).await?;
            if changed.rows_affected() != 1 {
                return Ok(());
            }
            after_id.clear();
            after_at = 0;
        }
        // Relation text comes exclusively from quote_ident(catalog names).
        // The existing (id,created_at) PK bounds this page even without 164.
        let statement = format!(
            "SELECT id,created_at,tenant_id,key_id FROM ONLY {relation} WHERE (id,created_at)>($1,$2) ORDER BY id,created_at LIMIT 32"
        );
        let mut reader = self.pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout='500ms'")
            .execute(&mut *reader)
            .await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(&after_id)
            .bind(after_at)
            .fetch_all(&mut *reader)
            .await?;
        reader.rollback().await?;
        if rows.is_empty() {
            sqlx::query("UPDATE request_started_duty_scan SET leaf_oid=$4,after_id='',after_at=0 WHERE singleton=1 AND leaf_oid=$1 AND after_id=$2 AND after_at=$3")
                .bind(oid).bind(&after_id).bind(after_at).bind(oid+1).execute(&self.pool).await?;
            return Ok(());
        }
        let started = std::time::Instant::now();
        for row in rows {
            if started.elapsed() >= std::time::Duration::from_millis(500) {
                break;
            }
            let id: String = row.try_get("id")?;
            let at: i64 = row.try_get("created_at")?;
            let tenant: String = row.try_get("tenant_id")?;
            let key: String = row.try_get("key_id")?;
            let mut tx = self.begin_write_transaction().await?;
            sqlx::query("SET LOCAL statement_timeout='500ms'")
                .execute(&mut *tx)
                .await?;
            let source=sqlx::query("SELECT reservation_id,protocol,model,request_object,started_event_pending FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED")
                .bind(&id).bind(at).bind(&tenant).bind(&key).fetch_optional(&mut *tx).await?;
            let Some(source) = source else {
                tx.rollback().await?;
                break;
            };
            if source.try_get::<i64, _>("started_event_pending")? == 1 {
                // Do not transfer a stale snapshot after an old publisher has
                // cleared the marker. This check holds the same source mutex.
                let request = NewRequest {
                    request_id: parse_uuid(id.clone())?,
                    tenant_id: parse_uuid(tenant)?,
                    key_id: parse_uuid(key)?,
                    reservation_id: parse_uuid(source.try_get("reservation_id")?)?,
                    protocol: source.try_get("protocol")?,
                    model: source.try_get("model")?,
                    request_object: source.try_get("request_object")?,
                    upstream_account_id: None,
                    model_route_id: None,
                };
                enqueue(&mut tx, &request, at).await?;
                let prepared =
                    super::lifecycle::prepare_pending_started_in_transaction(&mut tx, &id, true)
                        .await?;
                if !super::lifecycle::try_request_event_cursor(&mut tx).await? {
                    tx.rollback().await?;
                    break;
                }
                crate::db::history_immutable_outbox::PreparedEventCapture::publish(
                    &mut tx,
                    prepared,
                    unix_millis(),
                )
                .await?;
            }
            let advanced=sqlx::query("UPDATE request_started_duty_scan SET after_id=$4,after_at=$5 WHERE singleton=1 AND leaf_oid=$1 AND after_id=$2 AND after_at=$3")
                .bind(oid).bind(&after_id).bind(after_at).bind(&id).bind(at).execute(&mut *tx).await?;
            if advanced.rows_affected() != 1 {
                tx.rollback().await?;
                break;
            }
            tx.commit().await?;
            after_id = id;
            after_at = at;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn postgres_started_duty_replaces_partial164_without_parent_or_leaf_ddl() {
        tokio::time::timeout(std::time::Duration::from_secs(90), async {
            let url=std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
            for legacy in [false,true] {
                let isolated=crate::db::test_support::PostgresTestDatabase::create(&url).await;
                let db=Database::connect_for_migration(isolated.url(),6).await.unwrap();
                sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL); INSERT INTO schema_migrations VALUES(163,'history_event_backfill_cursor',123); CREATE TABLE request_records(id TEXT NOT NULL,created_at BIGINT NOT NULL,tenant_id TEXT NOT NULL,key_id TEXT NOT NULL,reservation_id TEXT NOT NULL,protocol TEXT NOT NULL,model TEXT NOT NULL,request_object TEXT NOT NULL,PRIMARY KEY(id,created_at)) PARTITION BY RANGE(created_at); CREATE TABLE request_records_default PARTITION OF request_records DEFAULT; CREATE TABLE request_record_locators(id TEXT PRIMARY KEY,created_at BIGINT NOT NULL,tenant_id TEXT NOT NULL,key_id TEXT NOT NULL);")
                    .execute(&db.pool).await.unwrap();
                if legacy { sqlx::query("ALTER TABLE request_records ADD COLUMN started_event_pending BIGINT NOT NULL DEFAULT 0").execute(&db.pool).await.unwrap(); }
                for n in 0..109 {
                    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE day_{n} PARTITION OF request_records FOR VALUES FROM({}) TO({})",n*100,(n+1)*100))).execute(&db.pool).await.unwrap();
                }
                let mut reader=db.pool.begin().await.unwrap();
                sqlx::query("LOCK TABLE request_records IN ACCESS SHARE MODE").execute(&mut *reader).await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                sqlx::query("SET LOCAL statement_timeout='2s'").execute(&mut *tx).await.unwrap();
                crate::db::migrations::started_duty::install(&mut tx).await.unwrap();
                crate::db::migrations::apply_migration_range(&mut tx,crate::db::migrations::POSTGRES_MIGRATIONS,164,164).await.unwrap();
                tx.commit().await.unwrap();
                reader.rollback().await.unwrap();
                let receipt:i64=sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=164").fetch_one(&db.pool).await.unwrap();
                assert_eq!(receipt,0,"replacement must not forge the issued 164 receipt");
                let parent:bool=sqlx::query_scalar("SELECT to_regclass('request_records_started_pending') IS NOT NULL").fetch_one(&db.pool).await.unwrap();
                assert!(!parent);
                let request=NewRequest { request_id:Uuid::now_v7(),tenant_id:Uuid::now_v7(),key_id:Uuid::now_v7(),reservation_id:Uuid::now_v7(),protocol:"openai".into(),model:"frozen-model".into(),request_object:"legacy://synthetic-only".into(),upstream_account_id:None,model_route_id:None };
                sqlx::query("INSERT INTO request_records(id,created_at,tenant_id,key_id,reservation_id,protocol,model,request_object) VALUES($1,1,$2,$3,$4,$5,$6,$7)")
                    .bind(request.request_id.to_string()).bind(request.tenant_id.to_string()).bind(request.key_id.to_string()).bind(request.reservation_id.to_string()).bind(&request.protocol).bind(&request.model).bind(&request.request_object).execute(&db.pool).await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                enqueue(&mut tx,&request,1).await.unwrap(); tx.commit().await.unwrap();
                let mut tx=db.pool.begin().await.unwrap();
                let (claimed,at)=take(&mut tx,&request.request_id.to_string()).await.unwrap().unwrap();
                assert_eq!(claimed.model,request.model); assert_eq!(claimed.request_object,request.request_object); assert_eq!(at,1);
                tx.rollback().await.unwrap();
                let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_started_event_duties").fetch_one(&db.pool).await.unwrap(); assert_eq!(count,1);
                if legacy {
                    // Old publisher owns the same source mutex and clears its
                    // marker with its event. Its claim projection must not replay.
                    sqlx::query("UPDATE request_records SET started_event_pending=0 WHERE id=$1 AND created_at=1").bind(request.request_id.to_string()).execute(&db.pool).await.unwrap();
                    let mut tx=db.pool.begin().await.unwrap();
                    assert!(take(&mut tx,&request.request_id.to_string()).await.unwrap().is_none());
                    tx.commit().await.unwrap();
                    let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_started_event_duties").fetch_one(&db.pool).await.unwrap(); assert_eq!(count,0);
                }
                let mut tx=db.pool.begin().await.unwrap();
                sqlx::query("DELETE FROM request_started_duty_receipt").execute(&mut *tx).await.unwrap();
                assert!(crate::db::migrations::started_duty::verified(&mut tx).await.is_err());
                tx.rollback().await.unwrap();
                db.close().await; isolated.cleanup().await;
            }
        }).await.expect("bounded forward duty fixture must complete");
    }
}
