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
    let database = Database::connect("sqlite::memory:").await.unwrap();
    database.migrate().await.unwrap();
    let mut connection = database.pool.acquire().await.unwrap();
    sqlx::query("DROP INDEX request_record_locators_created_tenant_id_idx")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("DELETE FROM schema_migrations WHERE version=173")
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
    assert!(database.verify_sqlite_runtime().await.unwrap());
    sqlx::query("DROP INDEX request_record_locators_created_tenant_id_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(database.verify_sqlite_runtime().await.is_err());
}
