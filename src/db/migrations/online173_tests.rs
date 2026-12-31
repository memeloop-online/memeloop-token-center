use super::*;

struct Fixture {
    database: Database,
    administrative: sqlx::PgPool,
    schema: String,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG fixture required");
        let administrative = sqlx::PgPool::connect(&url).await.unwrap();
        let schema = format!("migration173_online_{}", Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&administrative)
            .await
            .unwrap();
        let mut scoped = url::Url::parse(&url).unwrap();
        scoped
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let url = scoped.to_string();
        let database = Database::connect_for_migration(&url, 2).await.unwrap();
        sqlx::raw_sql("CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, name TEXT NOT NULL, applied_at BIGINT NOT NULL);
            INSERT INTO schema_migrations VALUES (172, 'operator_human_grants', 123456);
            CREATE TABLE request_record_locators (id TEXT PRIMARY KEY, created_at BIGINT NOT NULL, tenant_id TEXT NOT NULL, key_id TEXT NOT NULL);
            INSERT INTO request_record_locators VALUES ('request',123,'tenant','key')")
            .execute(&database.pool).await.unwrap();
        Self {
            database,
            administrative,
            schema,
        }
    }

    async fn indexes(&self) -> Vec<(String, i64, bool)> {
        sqlx::query_as(
            "SELECT c.relname::text, c.oid::bigint, i.indisvalid AND i.indisready AND i.indislive
            FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()
            AND c.relname IN ('request_record_locators_created_tenant_id_idx') ORDER BY c.relname",
        )
        .fetch_all(&self.database.pool)
        .await
        .unwrap()
    }

    async fn cleanup(self) {
        self.database.pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.administrative)
        .await
        .unwrap();
        self.administrative.close().await;
    }
}

#[tokio::test]
async fn postgres_semantic_retirement_uses_due_order_and_exact_writer_probe() {
    use crate::db::semantic_archive_binding::{SEMANTIC_COVERAGE_PAGE, SEMANTIC_RETIREMENT_PAGE};

    let fixture = Fixture::new().await;
    let mut connection = fixture.database.pool.acquire().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE conversation_projection_outbox (
            request_id TEXT PRIMARY KEY, tenant_id TEXT, semantic_snapshot_json TEXT,
            projected_at BIGINT, lease_owner TEXT, lease_expires_at BIGINT, observed_at BIGINT);
         INSERT INTO conversation_projection_outbox
            SELECT i::text,'t','{}',1,CASE WHEN i%10=0 THEN 'semantic-raw-retire-v1' END,i,i
            FROM generate_series(1,10000) i;
         INSERT INTO conversation_projection_outbox VALUES
            ('cover-pending','t','{}',NULL,'semantic-coverage-v2',NULL,0),
            ('cover-b','t','{}',1,'semantic-coverage-v2',NULL,1),
            ('cover-a','t','{}',1,'semantic-coverage-v2',NULL,1),
            ('cover-c','t','{}',1,'semantic-coverage-v2',NULL,2),
            ('cover-e','t','{}',1,'semantic-coverage-v2',NULL,4),
            ('cover-d','t','{}',1,'semantic-coverage-v2',NULL,3),
            ('b','t','{}',1,'semantic-raw-retire-v1',NULL,1),
            ('a','t','{}',1,'semantic-raw-retire-v1',0,1),
            ('c','t','{}',1,'semantic-raw-retire-v1',NULL,2),
            ('pending','t','{}',NULL,'semantic-raw-retire-v1',0,0);
         ALTER TABLE conversation_projection_outbox ADD COLUMN statistics_outcome TEXT DEFAULT 'session_body';
         CREATE TABLE archive_staging_attempts (owner_id TEXT, state TEXT);
         INSERT INTO archive_staging_attempts
            SELECT i::text,CASE WHEN i%2=0 THEN 'writing' ELSE 'bound' END
            FROM generate_series(1,10000) i;
         ANALYZE conversation_projection_outbox;
         ANALYZE archive_staging_attempts",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    for index in [
        post_commit_indexes::BODY_REOPEN,
        post_commit_indexes::SEMANTIC_COVERAGE,
        post_commit_indexes::SEMANTIC_RETIREMENT,
        post_commit_indexes::STAGING_WRITER,
    ] {
        index.ensure(&mut connection).await.unwrap();
        index.ensure(&mut connection).await.unwrap();
    }
    let ids: Vec<String> = sqlx::query_scalar(SEMANTIC_RETIREMENT_PAGE)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(ids, ["a", "b", "c", "10"]);
    let coverage: Vec<String> = sqlx::query_scalar(SEMANTIC_COVERAGE_PAGE)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(coverage, ["cover-a", "cover-b", "cover-c", "cover-d"]);
    for (query, expected) in [
        (
            crate::db::requests::conversations::BODY_REOPEN_HEAD,
            "conversation_body_reopen_idx",
        ),
        (
            SEMANTIC_COVERAGE_PAGE,
            "conversation_semantic_coverage_order_idx",
        ),
        (
            SEMANTIC_RETIREMENT_PAGE,
            "conversation_semantic_retirement_due_idx",
        ),
        (
            "SELECT EXISTS(SELECT 1 FROM archive_staging_attempts WHERE owner_id='absent' AND state='writing')",
            "archive_staging_writing_owner_idx",
        ),
    ] {
        let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!("EXPLAIN {query}")))
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .join("\n");
        assert!(plan.contains(expected), "{plan}");
        assert!(
            !plan.contains("Sort") && !plan.contains("Seq Scan"),
            "{plan}"
        );
    }
    drop(connection);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_terminal_claim_reuses_ordered_index_and_avoids_sort() {
    let fixture = Fixture::new().await;
    let mut connection = fixture.database.pool.acquire().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE terminal_projection_outbox (
            request_id TEXT PRIMARY KEY, completed_at BIGINT NOT NULL, projected_at BIGINT,
            tenant_id TEXT NOT NULL DEFAULT 'tenant', key_id TEXT NOT NULL DEFAULT 'key',
            session_id TEXT NOT NULL DEFAULT 'unlinked:key',
            lease_owner TEXT, lease_expires_at BIGINT);
         CREATE INDEX terminal_projection_pending_idx ON terminal_projection_outbox
            (projected_at, lease_expires_at, completed_at, request_id);
         INSERT INTO terminal_projection_outbox (request_id, completed_at)
            SELECT i::text, i/8 FROM generate_series(1,20000) i;
         ANALYZE terminal_projection_outbox",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    let oid = "SELECT 'terminal_pending_completion_order_idx'::regclass::oid::bigint";
    post_commit_indexes::TERMINAL_ORDER
        .ensure(&mut connection)
        .await
        .unwrap();
    let before: i64 = sqlx::query_scalar(oid)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    post_commit_indexes::TERMINAL_ORDER
        .ensure(&mut connection)
        .await
        .unwrap();
    let after: i64 = sqlx::query_scalar(oid)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(before, after);
    let plan = sqlx::query_scalar::<_, String>(
        "EXPLAIN SELECT request_id FROM terminal_projection_outbox
         WHERE projected_at IS NULL AND (lease_owner IS NULL OR lease_owner <> 'other')
         AND (lease_expires_at IS NULL OR lease_expires_at <= 100)
         ORDER BY completed_at, request_id LIMIT 4 FOR UPDATE SKIP LOCKED",
    )
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    assert!(
        plan.contains("terminal_pending_completion_order_idx"),
        "{plan}"
    );
    assert!(!plan.contains("Sort"), "{plan}");
    for keys in [
        "request_id, completed_at",
        "completed_at, request_id DESC",
        "completed_at NULLS FIRST, request_id",
        "completed_at, request_id text_pattern_ops",
        "completed_at, request_id COLLATE \"C\"",
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP INDEX terminal_pending_completion_order_idx;
             CREATE INDEX terminal_pending_completion_order_idx ON terminal_projection_outbox
                ({keys}) WHERE projected_at IS NULL"
        )))
        .execute(&mut *connection)
        .await
        .unwrap();
        assert!(
            post_commit_indexes::TERMINAL_ORDER
                .ensure(&mut connection)
                .await
                .is_err(),
            "{keys}"
        );
    }
    verify_terminal_session_merge_index(&mut connection).await;
    verify_unknown_recovery_index(&mut connection).await;
    drop(connection);
    fixture.cleanup().await;
}

async fn verify_terminal_session_merge_index(connection: &mut sqlx::AnyConnection) {
    sqlx::raw_sql(
        "UPDATE terminal_projection_outbox SET projected_at=completed_at, session_id='source'
         WHERE request_id IN ('1','2');
         ANALYZE terminal_projection_outbox",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    post_commit_indexes::TERMINAL_SESSION
        .ensure(connection)
        .await
        .unwrap();
    let plan = sqlx::query_scalar::<_, String>(
        "EXPLAIN UPDATE terminal_projection_outbox SET session_id = $1
         WHERE tenant_id = $2 AND key_id = $3 AND session_id = $4",
    )
    .bind("target")
    .bind("tenant")
    .bind("key")
    .bind("source")
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    assert!(plan.contains("terminal_projection_session_idx"), "{plan}");
    assert!(!plan.contains("Seq Scan"), "{plan}");
}

async fn verify_unknown_recovery_index(connection: &mut sqlx::AnyConnection) {
    sqlx::raw_sql(
        "CREATE TABLE pending_proxy_settlements (
             request_id TEXT PRIMARY KEY, state TEXT NOT NULL, unknown_reason TEXT,
             tenant_id TEXT, key_id TEXT, reservation_id TEXT);
         INSERT INTO pending_proxy_settlements (request_id, state, unknown_reason)
             SELECT i::text, CASE WHEN i % 2 = 0 THEN 'pending' ELSE 'applied' END,
                    CASE WHEN i % 100 = 0 OR i % 2 = 1 THEN 'unknown' END
             FROM generate_series(1,20000) i;
         ANALYZE pending_proxy_settlements",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    let mut ids = Vec::new();
    for _ in 0..2 {
        post_commit_indexes::UNKNOWN_RECOVERY
            .ensure(connection)
            .await
            .unwrap();
        ids.push(
            sqlx::query_scalar::<_, i64>(
                "SELECT 'pending_unknown_recovery_idx'::regclass::oid::bigint",
            )
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        );
    }
    assert_eq!(ids[0], ids[1]);
    let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "EXPLAIN {}",
        Database::UNKNOWN_RECOVERY_PAGE
    )))
    .bind("")
    .bind("99999")
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    assert!(plan.contains("pending_unknown_recovery_idx"), "{plan}");
    assert!(!plan.contains("Sort"), "{plan}");
    sqlx::raw_sql(
        "DROP INDEX pending_unknown_recovery_idx;
         CREATE INDEX pending_unknown_recovery_idx ON pending_proxy_settlements (request_id)
             WHERE state = 'pending'",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    assert!(
        post_commit_indexes::UNKNOWN_RECOVERY
            .ensure(connection)
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_edge_probe_reuses_source_index_and_rejects_partial_index() {
    let fixture = Fixture::new().await;
    let mut connection = fixture.database.pool.acquire().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE conversation_edges (cluster_id TEXT NOT NULL, from_observation_id TEXT,
            to_observation_id TEXT NOT NULL, relation_kind TEXT NOT NULL);
         CREATE INDEX conversation_edges_cluster_target_idx ON conversation_edges
            (cluster_id, to_observation_id);
         INSERT INTO conversation_edges SELECT (i/8)::text, i::text, (i+1)::text, 'parent'
            FROM generate_series(1,20000) i;
         ANALYZE conversation_edges",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    let index = post_commit_indexes::EDGE_SOURCE;
    // Hold a writer open until PostgreSQL publishes the unready index.
    let mut blocker = fixture.administrative.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {}.conversation_edges IN ROW EXCLUSIVE MODE",
        fixture.schema
    )))
    .execute(&mut *blocker)
    .await
    .unwrap();
    let mut builder = fixture.database.pool.acquire().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *builder)
        .await
        .unwrap();
    let build =
        tokio::spawn(async move { post_commit_indexes::EDGE_SOURCE.ensure(&mut builder).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_create_index
                 WHERE pid=$1 AND phase='waiting for writers before build')",
            )
            .bind(pid)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let error = index.ensure(&mut connection).await.unwrap_err();
    assert!(error.to_string().contains("not safe to rebuild"), "{error}");
    sqlx::query("SELECT pg_cancel_backend($1)")
        .bind(pid)
        .execute(&mut *connection)
        .await
        .unwrap();
    let cancelled = build.await.unwrap().unwrap_err();
    assert_eq!(
        cancelled.as_database_error().unwrap().code().as_deref(),
        Some("57014")
    );
    blocker.rollback().await.unwrap();
    let invalid: bool = sqlx::query_scalar(
        "SELECT NOT indisvalid FROM pg_index WHERE indexrelid='conversation_edges_source_idx'::regclass",
    ).fetch_one(&mut *connection).await.unwrap();
    assert!(invalid);
    index.ensure(&mut connection).await.unwrap();
    let oid = "SELECT 'conversation_edges_source_idx'::regclass::oid::bigint";
    let before: i64 = sqlx::query_scalar(oid)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    index.ensure(&mut connection).await.unwrap();
    let after: i64 = sqlx::query_scalar(oid)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(before, after);
    let plan = sqlx::query_scalar::<_, String>(
        "EXPLAIN INSERT INTO conversation_edges SELECT '1', '9', '10', 'parent'
         WHERE NOT EXISTS (SELECT 1 FROM conversation_edges WHERE from_observation_id = '9'
            AND to_observation_id = '10' AND relation_kind = 'parent')",
    )
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    assert!(plan.contains("conversation_edges_source_idx"), "{plan}");
    sqlx::raw_sql(
        "DROP INDEX conversation_edges_source_idx;
         CREATE INDEX conversation_edges_source_idx ON conversation_edges (from_observation_id)
            WHERE relation_kind = 'parent'",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    assert!(index.ensure(&mut connection).await.is_err());
    drop(connection);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres173_online_upgrade_reuses_index_and_rejects_wrong_definition() {
    let fixture = Fixture::new().await;
    let mut connection = fixture.database.pool.acquire().await.unwrap();
    online173::prepare(&mut connection).await.unwrap();
    let before = fixture.indexes().await;
    assert_eq!(before.len(), 1);
    assert!(before[0].2);
    let mut tx = connection.begin().await.unwrap();
    apply_migration_range(&mut tx, POSTGRES_MIGRATIONS, 173, 173)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    online173::prepare(&mut connection).await.unwrap();
    online173::verify(&mut connection).await.unwrap();
    assert_eq!(before, fixture.indexes().await);
    let ledger: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=173")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(ledger, 1);
    sqlx::query("DROP INDEX request_record_locators_created_tenant_id_idx")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("CREATE INDEX request_record_locators_created_tenant_id_idx ON request_record_locators(id,created_at)").execute(&mut *connection).await.unwrap();
    assert!(online173::verify(&mut connection).await.is_err());
    drop(connection);
    fixture.cleanup().await;
}

#[tokio::test]
async fn sqlite173_normal_upgrade_and_replay_verify_owned_index() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("upgrade173.db").display()
    );
    let database = Database::connect(&url).await.unwrap();
    database.migrate().await.unwrap();
    remove_post172_fixture_schema(&database).await;
    let mut connection = database.pool.acquire().await.unwrap();
    sqlx::query("DELETE FROM schema_migrations WHERE version IN (173,174,175,176,177,178,179)")
        .execute(&mut *connection)
        .await
        .unwrap();
    let before: i64 = sqlx::query_scalar("SELECT MAX(version) FROM schema_migrations")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(before, 172);
    let mut tx = connection.begin().await.unwrap();
    apply_migration_range(&mut tx, SQLITE_MIGRATIONS, 173, 173)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let first: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE name='request_record_locators_created_tenant_id_idx'",
    )
    .fetch_one(&mut *connection)
    .await
    .unwrap();
    let mut tx = connection.begin().await.unwrap();
    apply_migration_range(&mut tx, SQLITE_MIGRATIONS, 173, 173)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let repeated: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE name='request_record_locators_created_tenant_id_idx'",
    )
    .fetch_one(&mut *connection)
    .await
    .unwrap();
    assert_eq!(first, repeated);
    drop(connection);
    database.close().await;
    // The old runtime was pinned to 179; validate173 through a new runtime.
    let database = Database::connect(&url).await.unwrap();
    assert!(database.verify_sqlite_runtime().await.unwrap());
    sqlx::query("DROP INDEX request_record_locators_created_tenant_id_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(database.verify_sqlite_runtime().await.is_err());
    database.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres173_full_172_ledger_upgrade_preserves_business_and_reentry() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_for_migration(isolated.url(), 4)
        .await
        .unwrap();
    db.migrate().await.unwrap();
    remove_post172_fixture_schema(&db).await;
    sqlx::raw_sql("DELETE FROM schema_migrations WHERE version IN (173,174,175,176,177,178,179)")
        .execute(&db.pool)
        .await
        .unwrap();
    db.close().await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    let report = db
        .verify_capabilities(super::super::capability::CapabilityRole::Worker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        report.track,
        super::super::capability::SchemaTrack::StartedDuty { generation: 172 }
    );
    assert!(
        !report
            .available_capabilities
            .iter()
            .any(|id| id == "model.native_request_window.v1")
    );
    let prior: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let price = db
        .upsert_model_price(
            "upgrade173",
            "USD",
            rust_decimal::Decimal::ONE,
            rust_decimal::Decimal::ONE,
        )
        .await
        .unwrap();
    let pepper = b"upgrade173 contract";
    let issued = db
        .create_key(
            crate::db::CreateKeyInput {
                tenant_external_id: "upgrade173".into(),
                principal_external_id: "principal".into(),
                alias: "upgrade173".into(),
                currency: "USD".into(),
                policy: crate::model::KeyPolicy::default(),
                initial_balance: rust_decimal::Decimal::ONE,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let key = db.authenticate_key(&issued.key, pepper).await.unwrap();
    let before_id = Uuid::now_v7();
    let admission = |request_id| crate::db::requests::StartProxyRequest {
        request_id,
        key: &key,
        price: &price,
        input_token_ceiling: 1,
        output_token_ceiling: 1,
        protocol: "openai",
        model: "upgrade173",
        request_object: "gap://upgrade173/request",
        upstream_account_id: None,
        model_route_id: None,
    };
    db.start_proxy_request(admission(before_id)).await.unwrap();
    db.close().await;
    // A new maintenance runtime is required when changing the installed track.
    let db = Database::connect_for_migration(isolated.url(), 4)
        .await
        .unwrap();
    db.migrate().await.unwrap();
    let index_before: i64 = sqlx::query_scalar(
        "SELECT 'request_record_locators_created_tenant_id_idx'::regclass::oid::bigint",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.migrate().await.unwrap();
    let index_after: i64 = sqlx::query_scalar(
        "SELECT 'request_record_locators_created_tenant_id_idx'::regclass::oid::bigint",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(index_before, index_after);
    let preserved: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT version,name,applied_at FROM schema_migrations WHERE version<173 ORDER BY version",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(prior, preserved);
    assert!(db.authenticate_key(&issued.key, pepper).await.is_ok());
    db.start_proxy_request(admission(Uuid::now_v7()))
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_records WHERE tenant_id=$1 AND model='upgrade173'",
    )
    .bind(key.tenant_id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(count, 2);
    let report = db
        .verify_capabilities(super::super::capability::CapabilityRole::Worker)
        .await
        .unwrap()
        .unwrap();
    assert!(
        report
            .available_capabilities
            .iter()
            .any(|id| id == "model.native_request_window.v1")
    );
    db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres173_concurrent_startup_wait_releases_snapshot_before_retry() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let db = Database::connect_for_migration(isolated.url(), 4)
        .await
        .unwrap();
    db.migrate().await.unwrap();
    remove_post172_fixture_schema(&db).await;
    sqlx::query("DELETE FROM schema_migrations WHERE version IN (173,174,175,176,177,178,179)")
        .execute(&db.pool)
        .await
        .unwrap();
    let prior: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let first = Database::connect_for_migration(isolated.url(), 1)
        .await
        .unwrap();
    let second = Database::connect_for_migration(isolated.url(), 1)
        .await
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    // A real old snapshot keeps the concurrent index unfinished while the
    // second production migration entry attempts to acquire the same lock.
    let mut snapshot = db.pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *snapshot)
        .await
        .unwrap();
    sqlx::query("SELECT COUNT(*) FROM request_record_locators")
        .fetch_one(&mut *snapshot)
        .await
        .unwrap();
    let first = tokio::spawn(async move {
        let result = first.migrate().await;
        first.close().await;
        result
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let building: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_progress_create_index p JOIN pg_stat_activity a ON a.pid=p.pid WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND p.relid='request_record_locators'::regclass AND a.query LIKE 'CREATE INDEX CONCURRENTLY request_record_locators_created_tenant_id_idx%'",
            ).fetch_one(&db.pool).await.unwrap();
            if building == 1 { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("first migration must reach the real concurrent index");
    let observed = attempts.clone();
    let second = tokio::spawn(MIGRATION_LOCK_WAIT_ATTEMPTS.scope(attempts, async move {
        let result = second.migrate().await;
        second.close().await;
        result
    }));
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while observed.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second migration must finish an unsuccessful lock query");
    assert!(!first.is_finished());
    snapshot.rollback().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
    })
    .await
    .expect("both real migration entries must complete after snapshot release");
    let valid: bool = sqlx::query_scalar(
        "SELECT indisvalid AND indisready AND indislive FROM pg_index WHERE indexrelid='request_record_locators_created_tenant_id_idx'::regclass",
    ).fetch_one(&db.pool).await.unwrap();
    assert!(valid);
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM schema_migrations WHERE version>=173 ORDER BY version",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(versions, vec![173, 174, 175, 176, 177, 178, 179]);
    let preserved: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT version,name,applied_at FROM schema_migrations WHERE version<173 ORDER BY version",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(prior, preserved);
    db.close().await;
    isolated.cleanup().await;
}
