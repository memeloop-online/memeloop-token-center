use super::super::{
    POSTGRES_MIGRATIONS, apply_migration_range,
    legacy_identity169_tests::{business_snapshot, ledger, released_prefix, seed_settled_request},
    online173, started_duty,
};
use super::*;

async fn source_177(db: &Database) {
    released_prefix(db, false).await;
    seed_settled_request(db).await;
    let mut tx = db.pool.begin().await.unwrap();
    started_duty::install(&mut tx).await.unwrap();
    apply_migration_range(&mut tx, POSTGRES_MIGRATIONS, 164, 177)
        .await
        .unwrap();
    online173::ensure_history_dependencies(&mut tx)
        .await
        .unwrap();
    db.upgrade_generation_receipt_capture(&mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut connection = db.pool.acquire().await.unwrap();
    for index in INDEXES.iter().filter(|index| !index.prepare_on_177) {
        index.ensure(&mut connection).await.unwrap();
    }
}

async fn objects(db: &Database) -> Vec<(String, i64, bool)> {
    sqlx::query_as(
        "SELECT c.relname::text, c.oid::bigint, i.indisvalid AND i.indisready AND i.indislive
         FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
         WHERE c.relnamespace=to_regnamespace(current_schema())
           AND i.indrelid IN ('terminal_projection_outbox'::regclass,
             'archive_staging_attempts'::regclass,'conversation_projection_outbox'::regclass,
             'request_record_locators'::regclass,'pending_proxy_settlements'::regclass)
         ORDER BY c.relname",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

async fn blocked_before_ddl(db: &Database, setup: &Database, reason: &str) {
    let before = objects(setup).await;
    let error = tokio::time::timeout(std::time::Duration::from_secs(10), db.prepare_178_indexes())
        .await
        .expect("preparation must not wait on an existing blocker")
        .unwrap_err();
    assert!(error.to_string().contains(reason), "{error}");
    assert_eq!(objects(setup).await, before);
}

#[tokio::test]
async fn postgres_prepare_178_resumes_only_valid_indexes_without_advancing_177() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG fixture required");
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let setup = Database::connect_for_migration(fixture.url(), 3)
        .await
        .unwrap();
    let db = Database::connect_for_migration(fixture.url(), 1)
        .await
        .unwrap();
    assert!(db.prepare_178_indexes().await.is_err());
    source_177(&setup).await;
    let original = ledger(&setup).await;
    assert_eq!(original.last().unwrap().0, 177);
    let business = business_snapshot(&setup).await;

    // A real 177 ledger is insufficient when a required capability is broken.
    sqlx::query("ALTER TABLE model_routes RENAME COLUMN context_window TO fixture_window")
        .execute(&setup.pool)
        .await
        .unwrap();
    let error = db.prepare_178_indexes().await.unwrap_err();
    assert!(error.to_string().contains("context window"), "{error}");
    sqlx::query("ALTER TABLE model_routes RENAME COLUMN fixture_window TO context_window")
        .execute(&setup.pool)
        .await
        .unwrap();

    let mut gate = setup.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(734627102948311)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let error = db.prepare_178_indexes().await.unwrap_err();
    assert!(error.to_string().contains("migration lock busy"), "{error}");
    gate.rollback().await.unwrap();
    let mut blocker = setup.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE terminal_projection_outbox IN SHARE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    blocked_before_ddl(&db, &setup, "terminal_projection_outbox is unavailable").await;
    blocker.rollback().await.unwrap();

    // No target locks: even an unrelated transaction can hold an old xmin.
    let mut reader = setup.pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *reader)
        .await
        .unwrap();
    sqlx::query("SELECT version FROM schema_migrations WHERE version=177")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    blocked_before_ddl(&db, &setup, "transaction may block").await;
    reader.commit().await.unwrap();

    // A conflict on the last item must be caught before building the first.
    sqlx::query(
        "CREATE INDEX archive_staging_writing_owner_idx ON archive_staging_attempts (attempt_id)",
    )
    .execute(&setup.pool)
    .await
    .unwrap();
    let wrong = objects(&setup).await;
    let error = db.prepare_178_indexes().await.unwrap_err();
    assert!(error.to_string().contains(STAGING_WRITER.name), "{error}");
    assert_eq!(objects(&setup).await, wrong);
    sqlx::query("ALTER INDEX archive_staging_writing_owner_idx RENAME TO fixture_wrong")
        .execute(&setup.pool)
        .await
        .unwrap();

    // The prebuild must reject the existing writer before publishing anything.
    let mut writer = setup.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE terminal_projection_outbox IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .unwrap();
    blocked_before_ddl(&db, &setup, "terminal_projection_outbox is unavailable").await;

    // Independently interrupt a real concurrent build on a disposable
    // fixture connection. Only this fault injector has a short DDL timeout.
    // Keep an ordinary transaction open across that wait to exercise the
    // age check without a sleep or a lock on an indexed table.
    let ordinary = setup.pool.begin().await.unwrap();
    let mut builder = setup.pool.acquire().await.unwrap();
    builder.close_on_drop();
    sqlx::query("SET lock_timeout = '500ms'")
        .execute(&mut *builder)
        .await
        .unwrap();
    let error = TERMINAL_FACT_ORDER.ensure(&mut builder).await.unwrap_err();
    drop(builder);
    writer.rollback().await.unwrap();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55P03")
    );
    let invalid = objects(&setup).await;
    assert!(
        invalid
            .iter()
            .any(|(name, _, valid)| name == TERMINAL_FACT_ORDER.name && !valid)
    );
    let error = db.prepare_178_indexes().await.unwrap_err();
    assert!(error.to_string().contains("INVALID"), "{error}");
    assert_eq!(objects(&setup).await, invalid);
    assert_eq!(ledger(&setup).await, original);
    assert_eq!(business_snapshot(&setup).await, business);
    sqlx::query("ALTER INDEX terminal_pending_fact_order_idx RENAME TO fixture_invalid")
        .execute(&setup.pool)
        .await
        .unwrap();
    blocked_before_ddl(&db, &setup, "transaction may block").await;
    ordinary.rollback().await.unwrap();

    // Simulate a clean process exit after one completed concurrent build.
    TERMINAL_FACT_ORDER
        .ensure(&mut setup.pool.acquire().await.unwrap())
        .await
        .unwrap();
    let partial = objects(&setup).await;
    db.prepare_178_indexes().await.unwrap();
    let prepared = objects(&setup).await;
    let expected = INDEXES.iter().filter(|index| index.prepare_on_177);
    for index in expected {
        assert!(
            prepared
                .iter()
                .any(|(name, _, valid)| name == index.name && *valid),
            "missing valid {}",
            index.name
        );
    }
    assert!(partial.iter().all(|row| prepared.contains(row)));
    db.prepare_178_indexes().await.unwrap();
    assert_eq!(objects(&setup).await, prepared);
    assert_eq!(ledger(&setup).await, original);
    assert_eq!(business_snapshot(&setup).await, business);

    db.migrate().await.unwrap();
    let after = ledger(&setup).await;
    assert_eq!(&after[..original.len()], original.as_slice());
    assert!(
        after[original.len()..]
            .iter()
            .map(|row| row.0)
            .eq(POSTGRES_MIGRATIONS
                .iter()
                .map(|migration| migration.version)
                .filter(|version| *version > 177))
    );
    assert_eq!(objects(&setup).await, prepared);
    assert_eq!(business_snapshot(&setup).await, business);
    assert!(db.prepare_178_indexes().await.is_err());
    db.close().await;
    setup.close().await;
    fixture.cleanup().await;
}
