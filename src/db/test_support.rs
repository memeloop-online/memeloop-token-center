use super::Database;

#[path = "../../tests/support/fixture_schema.rs"]
mod fixture_schema;

async fn publish_schema(template: &std::path::Path) {
    let root = template.parent().unwrap();
    if !template.exists() {
        // Cold processes can race. Publish only a closed, checkpointed
        // schema, before any AppState or test-specific data exists.
        std::fs::create_dir_all(root).unwrap();
        let scratch = tempfile::tempdir_in(root).unwrap();
        let seed = scratch.path().join("schema.db");
        let seed_url =
            Database::sqlite_database_url(&format!("sqlite://{}?mode=rwc", seed.display()));
        let db = Database::connect_for_migration(&seed_url, 1).await.unwrap();
        Box::pin(db.migrate()).await.unwrap();
        db.close().await;
        if scratch.path().join("schema.db-wal").exists() {
            return;
        }
        match std::fs::hard_link(&seed, template) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => panic!("cannot publish test schema: {e}"),
        }
    }
}

pub(crate) async fn fixture_sqlite_url(path: std::path::PathBuf) -> String {
    if let Some(template) = fixture_schema::template() {
        publish_schema(&template).await;
    }
    Database::sqlite_database_url(&fixture_schema::fixture_url(path))
}

pub(crate) async fn sqlite_database() -> (tempfile::TempDir, String) {
    let directory = tempfile::tempdir().unwrap();
    let url = fixture_sqlite_url(directory.path().join("test.db")).await;
    (directory, url)
}

pub(crate) async fn migrated_sqlite_database(filename: &str) -> (tempfile::TempDir, Database) {
    let directory = tempfile::tempdir().unwrap();
    let url = fixture_sqlite_url(directory.path().join(filename)).await;
    let database = Database::connect(&url).await.unwrap();
    // Serve connections verify the private copy on open. Without a published
    // template the file starts empty and needs the real migration instead.
    if database.schema_track.get().is_none() {
        database.migrate().await.unwrap();
    }
    database.require_current_schema().unwrap();
    (directory, database)
}

pub(crate) use super::requests::pending_settlement::tests::Fixture as DispatchFixture;

tokio::task_local! {
    pub(crate) static DISPATCH_COMMITTED: std::sync::Arc<tokio::sync::Notify>;
    // None = periodic cursor; Some(n) = recheck of n exact requests.
    pub(crate) static SETTLEMENT_READ: std::sync::Arc<dyn Fn(Option<usize>) -> Result<(), super::AppError> + Send + Sync>;
}

/// A second runtime over an already migrated fixture must verify its own track.
/// Do not share the migrating runtime's in-memory capability receipt.
pub(crate) async fn connect_verified_archive_worker(
    database_url: &str,
    maximum_connections: u32,
) -> Database {
    let database = Database::connect_with_max(database_url, maximum_connections)
        .await
        .unwrap();
    database
        .verify_startup_capabilities(super::capability::CapabilityRole::Worker)
        .await
        .unwrap()
        .expect("fields worker fixture requires an existing migrated PostgreSQL schema");
    database
}

pub(crate) struct PostgresTestDatabase {
    administrative: Database,
    name: String,
    url: url::Url,
}

impl PostgresTestDatabase {
    pub(crate) async fn create(database_url: &str) -> Self {
        let administrative = Database::connect(database_url).await.unwrap();
        let name = format!("mtc_test_{}", uuid::Uuid::now_v7().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&administrative.pool)
            .await
            .unwrap();
        let mut url = url::Url::parse(database_url).unwrap();
        url.set_path(&name);
        Self {
            administrative,
            name,
            url,
        }
    }

    pub(crate) fn url(&self) -> &str {
        self.url.as_str()
    }

    pub(crate) async fn cleanup(self) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.administrative.pool)
        .await
        .unwrap();
        self.administrative.close().await;
    }
}

#[tokio::test]
async fn postgres_fixture_databases_isolate_stats_advisory_locks() {
    use super::stats_lock::{
        lock_request_stats_rebuild_in_transaction, lock_request_stats_writer_in_transaction,
    };

    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let first_fixture = PostgresTestDatabase::create(&database_url).await;
    let second_fixture = PostgresTestDatabase::create(&database_url).await;
    let first = Database::connect(first_fixture.url()).await.unwrap();
    let second = Database::connect(second_fixture.url()).await.unwrap();
    let mut rebuild = first.begin_write_transaction().await.unwrap();
    lock_request_stats_rebuild_in_transaction(&mut rebuild)
        .await
        .unwrap();
    let mut same_database = first.begin_write_transaction().await.unwrap();
    sqlx::query("SET LOCAL search_path = pg_catalog")
        .execute(&mut *same_database)
        .await
        .unwrap();
    let acquired: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock_shared(hashtextextended('memeloop-token-center:request-stats', 734627102948314))",
    )
    .fetch_one(&mut *same_database)
    .await
    .unwrap();
    assert!(!acquired);
    let mut writer = second.begin_write_transaction().await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        lock_request_stats_writer_in_transaction(&mut writer),
    )
    .await
    .expect("another fixture's rebuild must not block this fixture's writer")
    .unwrap();
    writer.rollback().await.unwrap();
    same_database.rollback().await.unwrap();
    rebuild.rollback().await.unwrap();
    first.close().await;
    second.close().await;
    first_fixture.cleanup().await;
    second_fixture.cleanup().await;
}
