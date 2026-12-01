//! Import identity reservations are separate from native locators and billing.
use super::*;

/// Frozen identity and publication facts from the reviewed read-only plan.
/// Source SQL association is explicit; a manifest session ID is not a substitute.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImportAuthority {
    pub source_catalog: String,
    pub target_catalog: String,
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub principal_id: Uuid,
    pub request_id: Uuid,
    pub created_at: i64,
    pub source_revision: i64,
    pub source_manifest_sha256: String,
    pub request_sha256: String,
    pub request_blake3: String,
    pub request_decoded_len: i64,
    pub response_sha256: String,
    pub response_blake3: String,
    pub response_decoded_len: i64,
    pub source_leaf: String,
    pub source_cluster_id: Uuid,
    pub source_observation_sha256: String,
    pub target_revision: i64,
    pub target_manifest_sha256: String,
    pub plan_sha256: String,
    pub intent_sha256: String,
}

impl ImportAuthority {
    fn frozen(&self) -> Result<(String, String), AppError> {
        let digests = [
            &self.source_manifest_sha256,
            &self.request_sha256,
            &self.request_blake3,
            &self.response_sha256,
            &self.response_blake3,
            &self.source_leaf,
            &self.source_observation_sha256,
            &self.target_manifest_sha256,
            &self.plan_sha256,
            &self.intent_sha256,
        ];
        if self.source_catalog.is_empty()
            || self.target_catalog.is_empty()
            || self.source_catalog == self.target_catalog
            || self.created_at < 0
            || self.request_decoded_len < 0
            || self.response_decoded_len < 0
            || self.source_revision <= 0
            || self.target_revision != self.source_revision
            || digests.iter().any(|s| {
                s.len() != 64
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            })
        {
            return Err(AppError::BadRequest(
                "incomplete exact import authority".into(),
            ));
        }
        let json = serde_json::to_string(self)
            .map_err(|_| AppError::internal("exact_import_authority_serialization"))?;
        let hash = format!("{:x}", Sha256::digest(json.as_bytes()));
        Ok((json, hash))
    }
}

/// Unique-index arbitration uses ordinary row locks, not one advisory shared
/// memory lock per request. Tombstones are retained; IDs are never reclassified.
async fn claim_import_identity(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<(), AppError> {
    if tx.as_mut().backend_name() == "PostgreSQL" {
        let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
            .fetch_one(&mut **tx)
            .await?;
        if isolation != "read committed" {
            return Err(AppError::Conflict(
                "exact import identity requires read committed".into(),
            ));
        }
    }
    sqlx::query("INSERT INTO request_identity_claims(request_id,kind) VALUES($1,'exact_import') ON CONFLICT DO NOTHING")
        .bind(request_id).execute(&mut **tx).await?;
    let kind: String =
        sqlx::query_scalar("SELECT kind FROM request_identity_claims WHERE request_id=$1")
            .bind(request_id)
            .fetch_one(&mut **tx)
            .await?;
    if kind != "exact_import" {
        return Err(AppError::Conflict("request identity already exists".into()));
    }
    Ok(())
}

/// Register only a pending, invisible intent. The caller supplies the frozen
/// reviewed authority bytes; this function neither publishes nor acknowledges.
/// The transaction must commit before treating the reservation as durable.
pub(crate) async fn reserve_pending_import(
    tx: &mut Transaction<'_, Any>,
    intent_id: Uuid,
    authority: &ImportAuthority,
    now: i64,
) -> Result<bool, AppError> {
    use sqlx::Acquire;
    let mut registration = tx.begin().await?;
    match reserve_pending_import_inner(&mut registration, intent_id, authority, now).await {
        Ok(inserted) => {
            registration.commit().await?;
            Ok(inserted)
        }
        Err(error) => {
            registration.rollback().await?;
            Err(error)
        }
    }
}

async fn reserve_pending_import_inner(
    tx: &mut Transaction<'_, Any>,
    intent_id: Uuid,
    authority: &ImportAuthority,
    now: i64,
) -> Result<bool, AppError> {
    let (authority_json, authority_sha256) = authority.frozen()?;
    let request_id = authority.request_id.to_string();
    let intent_id = intent_id.to_string();
    claim_import_identity(tx, &request_id).await?;
    let existing = sqlx::query("SELECT intent_id,authority_json,authority_sha256 FROM exact_import_receipts WHERE request_id=$1")
        .bind(&request_id).fetch_optional(&mut **tx).await?;
    if let Some(existing) = existing {
        if existing.try_get::<String, _>("intent_id")? == intent_id
            && existing.try_get::<String, _>("authority_json")? == authority_json
            && existing.try_get::<String, _>("authority_sha256")? == authority_sha256
        {
            return Ok(false);
        }
        return Err(AppError::Conflict(
            "archive import authority differs".into(),
        ));
    }
    if sqlx::query("SELECT 1 FROM request_record_locators WHERE id=$1 UNION ALL SELECT 1 FROM session_archive_unlinked_requests WHERE archive_request_id=$1")
        .bind(&request_id).fetch_optional(&mut **tx).await?.is_some()
    {
        return Err(AppError::Conflict("request identity already exists".into()));
    }
    sqlx::query("INSERT INTO exact_import_receipts(request_id,intent_id,authority_json,authority_sha256,state,created_at) VALUES($1,$2,$3,$4,'pending',$5)")
        .bind(&request_id).bind(&intent_id).bind(&authority_json).bind(&authority_sha256).bind(now)
        .execute(&mut **tx).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn postgres_native_and_pending_import_share_identity_serialization() {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL required");
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
        db.migrate().await.unwrap();
        let pool = db.pool.clone();
        let mut catalog = pool.acquire().await.unwrap();
        crate::db::capability::exact_import::verify_postgres(&mut catalog)
            .await
            .unwrap();
        drop(catalog);
        let authority = ImportAuthority {
            source_catalog: "source".into(),
            target_catalog: "target".into(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            principal_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            created_at: 1,
            source_revision: 1,
            source_manifest_sha256: "a".repeat(64),
            request_sha256: "1".repeat(64),
            request_blake3: "2".repeat(64),
            request_decoded_len: 1,
            response_sha256: "3".repeat(64),
            response_blake3: "4".repeat(64),
            response_decoded_len: 2,
            source_leaf: "b".repeat(64),
            source_cluster_id: Uuid::now_v7(),
            source_observation_sha256: "c".repeat(64),
            target_revision: 1,
            target_manifest_sha256: "d".repeat(64),
            plan_sha256: "e".repeat(64),
            intent_sha256: "f".repeat(64),
        };
        // Import first: a native insertion cannot pass the pending identity,
        // including while the reservation transaction is not yet committed.
        let mut a = pool.begin().await.unwrap();
        reserve_pending_import(&mut a, Uuid::now_v7(), &authority, 1)
            .await
            .unwrap();
        let p = pool.clone();
        let rid = authority.request_id.to_string();
        let mut b = tokio::spawn(async move {
            sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'synthetic-tenant','synthetic-key')")
                .bind(rid)
                .execute(&p)
                .await
        });
        let p = pool.clone();
        let rid = authority.request_id.to_string();
        let mut unlinked = tokio::spawn(async move {
            sqlx::query(
                "INSERT INTO session_archive_unlinked_requests(archive_request_id,tenant_id,source,external_request_id,key_id,principal_id,source_started_at,protocol,model,imported_at) VALUES($1,'tenant','fixture',$1,'key','principal',1,'openai','fixture',1)",
            )
            .bind(rid)
            .execute(&p)
            .await
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut unlinked)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut b)
                .await
                .is_err()
        );
        a.commit().await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), unlinked)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), b)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        // Native first: import takes the same lock and rechecks after commit.
        let mut second = authority.clone();
        second.request_id = Uuid::now_v7();
        let mut a = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'synthetic-tenant','synthetic-key')")
            .bind(second.request_id.to_string())
            .execute(&mut *a)
            .await
            .unwrap();
        let p = pool.clone();
        let mut b = tokio::spawn(async move {
            let mut tx = p.begin().await.unwrap();
            let result = reserve_pending_import(&mut tx, Uuid::now_v7(), &second, 1).await;
            tx.rollback().await.unwrap();
            result
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut b)
                .await
                .is_err()
        );
        a.commit().await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), b)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        // Ordinary native and archive-only indexes may legitimately share ID.
        sqlx::query("INSERT INTO session_archive_unlinked_requests(archive_request_id,tenant_id,source,external_request_id,key_id,principal_id,source_started_at,protocol,model,imported_at) SELECT id,'tenant','fixture',id,'key','principal',1,'openai','fixture',1 FROM request_record_locators")
            .execute(&pool).await.unwrap();
        sqlx::query("DELETE FROM session_archive_unlinked_requests")
            .execute(&pool)
            .await
            .unwrap();
        // Simulate an existing pre168 locator (not backfilled). Even if a
        // caller catches Conflict and commits, no exact-import tombstone leaks.
        let legacy_id = Uuid::now_v7();
        sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'tenant','key')")
            .bind(legacy_id.to_string()).execute(&pool).await.unwrap();
        sqlx::query("DELETE FROM request_identity_claims WHERE request_id=$1")
            .bind(legacy_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        let mut legacy = authority.clone();
        legacy.request_id = legacy_id;
        let mut caught = pool.begin().await.unwrap();
        assert!(matches!(
            reserve_pending_import(&mut caught, Uuid::now_v7(), &legacy, 2).await,
            Err(AppError::Conflict(_))
        ));
        caught.commit().await.unwrap();
        let leaked: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_identity_claims WHERE request_id=$1")
                .bind(legacy_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(leaked, 0);
        // Block the first receipt read, which happens only after the identity
        // INSERT completed. Observe that exact lock wait before cancelling.
        let mut cancelled_authority = authority.clone();
        cancelled_authority.request_id = Uuid::now_v7();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE exact_import_receipts IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let mut outer = pool.begin().await.unwrap();
        let pid: i64 = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
            .fetch_one(&mut *outer)
            .await
            .unwrap();
        {
            let mut registration = Box::pin(reserve_pending_import(
                &mut outer,
                Uuid::now_v7(),
                &cancelled_authority,
                3,
            ));
            let observe_wait = async {
                loop {
                    let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND locktype='relation' AND relation='exact_import_receipts'::regclass AND NOT granted)")
                        .bind(pid).fetch_one(&pool).await.unwrap();
                    if waiting {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            };
            tokio::select! {
                result = &mut registration => panic!("registration passed the receipt gate: {result:?}"),
                observed = tokio::time::timeout(std::time::Duration::from_secs(3), observe_wait) => observed.expect("claim-before-receipt gate was not reached"),
            }
            // Drop the in-progress future, exercising the nested Transaction
            // destructor rather than its normal explicit error rollback.
        }
        blocker.rollback().await.unwrap();
        outer.commit().await.unwrap();
        let remaining: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM request_identity_claims WHERE request_id=$1)+(SELECT COUNT(*) FROM exact_import_receipts WHERE request_id=$1)")
            .bind(cancelled_authority.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            remaining, 0,
            "cancellation must not commit either obligation"
        );
        sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'tenant','key')")
            .bind(cancelled_authority.request_id.to_string()).execute(&pool).await.unwrap();
        let mut stale = pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *stale)
            .await
            .unwrap();
        sqlx::query("SELECT 1 FROM exact_import_receipts")
            .fetch_all(&mut *stale)
            .await
            .unwrap();
        assert!(
            matches!(reserve_pending_import(&mut stale, Uuid::now_v7(), &authority, 2).await,
            Err(AppError::Conflict(message)) if message == "exact import identity requires read committed")
        );
        stale.rollback().await.unwrap();
        let mut stale = pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *stale)
            .await
            .unwrap();
        let error = sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'synthetic-tenant','synthetic-key')")
            .bind(Uuid::now_v7().to_string())
            .execute(&mut *stale)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("25000")
        );
        stale.rollback().await.unwrap();
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM exact_import_receipts WHERE state='pending'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pending, 1);
        let visible: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM session_archive_unlinked_requests")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(visible, 0);
    }

    #[tokio::test]
    async fn sqlite_pending_import_and_native_identity_exclude_each_other() {
        sqlx::any::install_default_drivers();
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("exact-import.db").display()
        );
        let db = Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        let pool = db.pool.clone();
        let mut catalog = pool.acquire().await.unwrap();
        crate::db::capability::exact_import::verify_sqlite(&mut catalog)
            .await
            .unwrap();
        drop(catalog);
        let authority = ImportAuthority {
            source_catalog: "source-catalog".into(),
            target_catalog: "target-catalog".into(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            principal_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            created_at: 1,
            source_revision: 1,
            source_manifest_sha256: "a".repeat(64),
            request_sha256: "1".repeat(64),
            request_blake3: "2".repeat(64),
            request_decoded_len: 1,
            response_sha256: "3".repeat(64),
            response_blake3: "4".repeat(64),
            response_decoded_len: 2,
            source_leaf: "b".repeat(64),
            source_cluster_id: Uuid::now_v7(),
            source_observation_sha256: "c".repeat(64),
            target_revision: 1,
            target_manifest_sha256: "d".repeat(64),
            plan_sha256: "e".repeat(64),
            intent_sha256: "f".repeat(64),
        };
        let intent = Uuid::now_v7();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            reserve_pending_import(&mut tx, intent, &authority, 2)
                .await
                .unwrap()
        );
        tx.commit().await.unwrap();
        let native = sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'synthetic-tenant','synthetic-key')")
            .bind(authority.request_id.to_string())
            .execute(&pool)
            .await;
        assert!(
            native.is_err(),
            "pending import must exclude native creation"
        );
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !reserve_pending_import(&mut tx, intent, &authority, 3)
                .await
                .unwrap()
        );
        let mut conflict = authority.clone();
        conflict.source_observation_sha256 = "0".repeat(64);
        assert!(
            reserve_pending_import(&mut tx, intent, &conflict, 3)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert!(
            sqlx::query(
                "INSERT INTO session_archive_unlinked_requests(archive_request_id,tenant_id,source,external_request_id,key_id,principal_id,source_started_at,protocol,model,imported_at) VALUES($1,'tenant','fixture',$1,'key','principal',1,'openai','fixture',1)"
            )
            .bind(authority.request_id.to_string())
            .execute(&pool)
            .await
            .is_err()
        );
        sqlx::query(
            "INSERT INTO session_archive_unlinked_requests(archive_request_id,tenant_id,source,external_request_id,key_id,principal_id,source_started_at,protocol,model,imported_at) VALUES('different','tenant','fixture','different','key','principal',1,'openai','fixture',1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(sqlx::query("UPDATE session_archive_unlinked_requests SET archive_request_id=$1 WHERE archive_request_id='different'")
            .bind(authority.request_id.to_string()).execute(&pool).await.is_err());
        sqlx::query(
            "DELETE FROM session_archive_unlinked_requests WHERE archive_request_id='different'",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut native_first = authority.clone();
        native_first.request_id = Uuid::now_v7();
        sqlx::query("INSERT INTO request_record_locators(id,created_at,tenant_id,key_id) VALUES($1,1,'synthetic-tenant','synthetic-key')")
            .bind(native_first.request_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            reserve_pending_import(&mut tx, Uuid::now_v7(), &native_first, 3)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM exact_import_receipts WHERE state='pending' AND activated_at IS NULL")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(pending, 1);
        let visible: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM session_archive_unlinked_requests")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            visible, 0,
            "pending registration must not create reader indexes"
        );
    }
}
