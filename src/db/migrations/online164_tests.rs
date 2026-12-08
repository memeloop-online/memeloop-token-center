use super::*;

#[tokio::test]
async fn postgres164_nowait_preserves_frontend_and_resumes_partition_indexes() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("real PG contract requires PostgreSQL");
    let admin = sqlx::PgPool::connect(&url).await.unwrap();
    let schema = format!("online164_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut scoped = url::Url::parse(&url).unwrap();
    scoped
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let db = Database::connect_for_migration(scoped.as_str(), 5)
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT,applied_at BIGINT); INSERT INTO schema_migrations VALUES(163,'history_event_backfill_cursor',123); CREATE TABLE request_records(created_at BIGINT NOT NULL,id TEXT NOT NULL) PARTITION BY RANGE(created_at); CREATE TABLE request_records_default PARTITION OF request_records DEFAULT;")
        .execute(&db.pool).await.unwrap();
    for n in 0..24 {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE request_records_p{n} PARTITION OF request_records FOR VALUES FROM ({}) TO ({})",n*100,(n+1)*100))).execute(&db.pool).await.unwrap();
    }
    sqlx::query("INSERT INTO request_records VALUES(1,'before'),(9999,'default')")
        .execute(&db.pool)
        .await
        .unwrap();
    let mut holder = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_records_p0 IN ACCESS SHARE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let mut c = db.pool.acquire().await.unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        online164::prepare(&mut c),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("55P03")
    );
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        sqlx::query("INSERT INTO request_records VALUES(2,'while-held')")
            .execute(&db.pool)
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(count, 3);
    })
    .await
    .expect("failed NOWAIT must not queue exclusive locks behind holder");
    let absent:bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='request_records'::regclass AND attname='started_event_pending')").fetch_one(&db.pool).await.unwrap();
    assert!(absent);
    holder.rollback().await.unwrap();
    // Simulate a process exit after the committed column and first leaf CIC.
    sqlx::query(
        "ALTER TABLE request_records ADD COLUMN started_event_pending BIGINT NOT NULL DEFAULT 0",
    )
    .execute(&mut *c)
    .await
    .unwrap();
    let oid: i64 = sqlx::query_scalar("SELECT 'request_records_p0'::regclass::oid::bigint")
        .fetch_one(&mut *c)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE INDEX CONCURRENTLY mtc164_{oid} ON request_records_p0(created_at,id) WHERE started_event_pending=1"))).execute(&mut *c).await.unwrap();
    let mut resumed_reader = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE request_records_p0 IN ACCESS SHARE MODE")
        .execute(&mut *resumed_reader)
        .await
        .unwrap();
    online164::prepare(&mut c).await.unwrap();
    resumed_reader.rollback().await.unwrap();
    online164::prepare(&mut c).await.unwrap();
    let mut tx = c.begin().await.unwrap();
    apply_migration_range(&mut tx, POSTGRES_MIGRATIONS, 164, 164)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=164")
        .fetch_one(&mut *c)
        .await
        .unwrap();
    assert_eq!(count, 1);
    sqlx::query("INSERT INTO request_records(created_at,id,started_event_pending) VALUES(3,'pending',1),(10000,'default-pending',1)").execute(&mut *c).await.unwrap();
    let covered:i64=sqlx::query_scalar("SELECT COUNT(*) FROM pg_inherits WHERE inhparent='request_records_started_pending'::regclass").fetch_one(&mut *c).await.unwrap();
    assert_eq!(covered, 25);
    drop(c);
    db.pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL for explicit migration164 parent wait"]
async fn postgres164_explicit_parent_wait_is_bounded_and_keeps_leaf_nowait() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let db = Database::connect_for_migration(fixture.url(), 8).await.unwrap();
        sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL); INSERT INTO schema_migrations VALUES(163,'history_event_backfill_cursor',123); CREATE TABLE request_records(created_at BIGINT NOT NULL,id TEXT NOT NULL) PARTITION BY RANGE(created_at); CREATE TABLE request_records_default PARTITION OF request_records DEFAULT; CREATE TABLE request_records_first PARTITION OF request_records FOR VALUES FROM(0) TO(100); INSERT INTO request_records VALUES(1,'kept'),(1000,'default-kept');")
            .execute(&db.pool).await.unwrap();

        // An independent DEFAULT reader cannot trap the parent in a lock queue.
        let mut leaf = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE ONLY request_records_default IN ACCESS SHARE MODE")
            .execute(&mut *leaf).await.unwrap();
        let started = std::time::Instant::now();
        let mut connection = db.pool.acquire().await.unwrap();
        connection.close_on_drop();
        sqlx::query("SELECT pg_advisory_lock(734627102948311)").execute(&mut *connection).await.unwrap();
        let failure = online164::prepare_with_column_wait(&mut connection, Some(std::time::Duration::from_millis(5000))).await.unwrap_err();
        drop(connection);
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!(failure.as_database_error().and_then(|error| error.code()).as_deref(), Some("55P03"));
        assert164_column_and_receipt_absent(&db).await;
        sqlx::query("SELECT id FROM ONLY request_records").fetch_all(&db.pool).await.unwrap();
        leaf.rollback().await.unwrap();

        // Holding the parent beyond the total budget must leave no column/receipt.
        let mut holder = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE ONLY request_records IN ACCESS SHARE MODE")
            .execute(&mut *holder).await.unwrap();
        let started = std::time::Instant::now();
        let failure = bounded164_attempt(&db).await.unwrap_err();
        assert_eq!(failure.as_database_error().and_then(|error| error.code()).as_deref(), Some("57014"));
        assert!(started.elapsed() < std::time::Duration::from_secs(4));
        holder.rollback().await.unwrap();
        assert164_column_and_receipt_absent(&db).await;

        // Once the old reader leaves, the queued parent lock commits quickly;
        // a new frontend reader resumes after that bounded column transaction.
        let mut holder = db.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE ONLY request_records IN ACCESS SHARE MODE")
            .execute(&mut *holder).await.unwrap();
        let writer_db = db.clone();
        let writer = tokio::spawn(async move {
            let mut connection = writer_db.pool.acquire().await?;
            connection.close_on_drop();
            sqlx::query("SELECT pg_advisory_lock(734627102948311)")
                .execute(&mut *connection).await?;
            online164::prepare_with_column_wait(&mut connection, Some(std::time::Duration::from_millis(5000))).await
        });
        loop {
            let queued: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND relation='request_records'::regclass AND mode='AccessExclusiveLock' AND NOT granted)")
                .fetch_one(&db.pool).await.unwrap();
            if queued { break; }
            tokio::task::yield_now().await;
        }
        let reader_db = db.clone();
        let mut reader = tokio::spawn(async move {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM request_records")
                .fetch_one(&reader_db.pool).await.unwrap()
        });
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut reader).await.is_err());
        // The explicit 5000ms budget must survive an old reader lasting beyond
        // the historical 2000ms default, without refreshing the transaction budget.
        tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
        assert!(!writer.is_finished());
        holder.rollback().await.unwrap();
        writer.await.unwrap().unwrap();
        assert_eq!(reader.await.unwrap(), 2);
        bounded164_attempt(&db).await.unwrap();
        let mut transaction = db.pool.begin().await.unwrap();
        apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 164, 164).await.unwrap();
        transaction.commit().await.unwrap();
        bounded164_attempt(&db).await.unwrap();
        let receipt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=164")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(receipt, 1);
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records WHERE started_event_pending=0")
            .fetch_one(&db.pool).await.unwrap();
        assert_eq!(count, 2);
        db.close().await;
        fixture.cleanup().await;
    }).await.expect("bounded migration164 PostgreSQL contract must finish");
}

async fn bounded164_attempt(db: &Database) -> Result<(), sqlx::Error> {
    let mut connection = db.pool.acquire().await?;
    connection.close_on_drop();
    sqlx::query("SELECT pg_advisory_lock(734627102948311)")
        .execute(&mut *connection)
        .await?;
    online164::prepare_with_column_wait(&mut connection, Some(std::time::Duration::from_secs(2)))
        .await
}

async fn assert164_column_and_receipt_absent(db: &Database) {
    let absent: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='request_records'::regclass AND attname='started_event_pending' AND NOT attisdropped) AND NOT EXISTS(SELECT 1 FROM schema_migrations WHERE version=164)")
        .fetch_one(&db.pool).await.unwrap();
    assert!(absent);
}
