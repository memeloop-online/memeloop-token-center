use super::*;
use sha2::{Digest, Sha256};

const PRINCIPAL: &str = "00000000-0000-4000-8000-000000000005";

async fn identity_prefix(database: &Database, through: i64) {
    upgrade_fixtures::released_prefix(database).await;
    let mut tx = database.pool.begin().await.unwrap();
    started_duty::install(&mut tx).await.unwrap();
    apply_migration_range(&mut tx, POSTGRES_MIGRATIONS, 164, through)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn bindings(database: &Database) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT issuer,subject,link_id FROM operator_identity_links ORDER BY issuer,subject",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_standard172_reentry_preserves_binding_and_original170_sql() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect_for_migration(fixture.url(), 5)
        .await
        .unwrap();
    database.migrate().await.unwrap();
    let original = include_str!("../../../migrations/common/0170_operator_identity_links.sql");
    assert_eq!(
        format!("{:x}", Sha256::digest(original.as_bytes())),
        "8577250b35d7eb9271d534e6d38cf1ff033abc7717824a8fdbc350d0f3887b52"
    );
    assert_eq!(
        POSTGRES_MIGRATIONS
            .iter()
            .find(|m| m.version == 170)
            .unwrap()
            .sql,
        original
    );
    sqlx::query("INSERT INTO service_principals(id,name,status,credential_generation,created_at,updated_at) VALUES($1,'synthetic','active',1,1000,1000)")
        .bind(PRINCIPAL).execute(&database.pool).await.unwrap();
    let id = Uuid::now_v7().to_string();
    sqlx::query("INSERT INTO operator_identity_links(link_id,issuer,subject,service_principal_id) VALUES($1,'https://synthetic.invalid','standard-subject',$2)")
        .bind(&id).bind(PRINCIPAL).execute(&database.pool).await.unwrap();
    let before = bindings(&database).await;
    let ledger: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    database.migrate().await.unwrap();
    assert_eq!(bindings(&database).await, before);
    let after: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert_eq!(after, ledger);
    let defaults: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid=d.adrelid AND a.attnum=d.adnum WHERE a.attrelid='operator_identity_links'::regclass AND a.attname='link_id'")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        defaults, 0,
        "standard170 must not acquire the legacy compatibility default"
    );
    database.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_unrecognized_identity_table_is_rejected_before_migration_writes() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect_for_migration(fixture.url(), 5)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE operator_identity_links(issuer TEXT,subject TEXT,service_principal_id TEXT)",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    assert!(database.migrate().await.is_err());
    let ledger_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('schema_migrations') IS NOT NULL")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert!(
        !ledger_exists,
        "unknown entity must fail before even creating the ledger"
    );
    let columns: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_attribute WHERE attrelid='operator_identity_links'::regclass AND attnum>0 AND NOT attisdropped")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(columns, 3);
    database.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_registered170_wrong_name_or_legacy_shape_rejects_without_writing_successors() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect_for_migration(fixture.url(), 5)
        .await
        .unwrap();
    identity_prefix(&database, 170).await;
    let canonical_name: String =
        sqlx::query_scalar("SELECT name FROM schema_migrations WHERE version=170")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    sqlx::query("UPDATE schema_migrations SET name='unrecognized_identity170' WHERE version=170")
        .execute(&database.pool)
        .await
        .unwrap();
    assert_registered170_rejection_is_read_only(&database).await;
    sqlx::query("UPDATE schema_migrations SET name=$1 WHERE version=170")
        .bind(canonical_name)
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE operator_identity_links ALTER COLUMN link_id SET DEFAULT gen_random_uuid()::text")
        .execute(&database.pool).await.unwrap();
    assert_registered170_rejection_is_read_only(&database).await;
    sqlx::query("ALTER TABLE operator_identity_links DROP COLUMN link_id")
        .execute(&database.pool)
        .await
        .unwrap();
    assert_registered170_rejection_is_read_only(&database).await;
    database.close().await;
    fixture.cleanup().await;
}

async fn assert_registered170_rejection_is_read_only(database: &Database) {
    let ledger: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    let catalog: String = sqlx::query_scalar("SELECT jsonb_build_object('columns',(SELECT jsonb_agg(to_jsonb(a) ORDER BY attnum) FROM pg_attribute a WHERE attrelid='operator_identity_links'::regclass AND attnum>0),'constraints',(SELECT jsonb_agg(to_jsonb(c) ORDER BY conname) FROM pg_constraint c WHERE conrelid='operator_identity_links'::regclass))::text")
        .fetch_one(&database.pool).await.unwrap();
    assert!(database.migrate().await.is_err());
    let after: Vec<(i64, String, i64)> =
        sqlx::query_as("SELECT version,name,applied_at FROM schema_migrations ORDER BY version")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert_eq!(after, ledger);
    let after_catalog: String = sqlx::query_scalar("SELECT jsonb_build_object('columns',(SELECT jsonb_agg(to_jsonb(a) ORDER BY attnum) FROM pg_attribute a WHERE attrelid='operator_identity_links'::regclass AND attnum>0),'constraints',(SELECT jsonb_agg(to_jsonb(c) ORDER BY conname) FROM pg_constraint c WHERE conrelid='operator_identity_links'::regclass))::text")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(after_catalog, catalog);
    let successors: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_class WHERE oid IN (to_regclass('operator_browser_sessions'),to_regclass('operator_human_grants'))")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(
        successors, 0,
        "invalid170 must not create either successor table"
    );
}

#[tokio::test]
async fn postgres_optional_forward114_requires_entities_before_migration_and_capability_acceptance()
{
    use crate::db::capability::{CapabilityRole, SchemaTrack};
    let url = std::env::var("MTC_TEST_POSTGRES_URL")
        .expect("optional114 PostgreSQL contract requires PostgreSQL");
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let database = Database::connect_for_migration(fixture.url(), 5)
        .await
        .unwrap();
    identity_prefix(&database, 169).await;
    sqlx::query("INSERT INTO schema_migrations(version,name,applied_at) VALUES($1,$2,7)")
        .bind(forward_114::VERSION)
        .bind(forward_114::NAME)
        .execute(&database.pool)
        .await
        .unwrap();
    let ledger = |database: Database| async move {
        sqlx::query_as::<_, (i64, String, i64)>(
            "SELECT version,name,applied_at FROM schema_migrations ORDER BY version",
        )
        .fetch_all(&database.pool)
        .await
        .unwrap()
    };
    let before = ledger(database.clone()).await;
    assert!(
        database.migrate().await.is_err(),
        "a name alone is not entity proof"
    );
    assert_eq!(ledger(database.clone()).await, before);
    let successors: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_class WHERE oid IN (to_regclass('operator_identity_links'),to_regclass('operator_browser_sessions'),to_regclass('operator_human_grants'))")
        .fetch_one(&database.pool).await.unwrap();
    assert_eq!(successors, 0, "reject before successor DDL");
    assert!(
        database
            .verify_capabilities(CapabilityRole::Control)
            .await
            .is_err()
    );
    sqlx::raw_sql(forward_114::SQL)
        .execute(&database.pool)
        .await
        .unwrap();
    database.migrate().await.unwrap();
    database.migrate().await.unwrap();
    assert_eq!(
        database
            .verify_capabilities(CapabilityRole::Control)
            .await
            .unwrap()
            .unwrap()
            .track,
        SchemaTrack::StartedDuty { generation: 179 }
    );
    let before = ledger(database.clone()).await;
    let valid_bindings = bindings(&database).await;
    // Wrong identity, missing/reversed index, and a changed constraint each
    // reject in migration and runtime verification without rewriting receipts.
    for mutation in [
        "UPDATE schema_migrations SET name='unknown optional114' WHERE version=114",
        "DROP INDEX ledger_resource_route_switches_tenant_created_idx",
        "DROP INDEX ledger_resource_route_switches_tenant_created_idx; CREATE INDEX ledger_resource_route_switches_tenant_created_idx ON ledger_resource_route_switches(tenant_id,created_at,operation_id)",
        "ALTER TABLE ledger_resource_route_switches DROP CONSTRAINT ledger_resource_route_switches_expected_grant_revision_check",
        "ALTER TABLE ledger_resource_route_switches DROP CONSTRAINT ledger_resource_route_switches_status_check; ALTER TABLE ledger_resource_route_switches ADD CONSTRAINT ledger_resource_route_switches_status_check CHECK(status IN ('planned','ap plied','rolled_back'))",
    ] {
        sqlx::raw_sql(mutation)
            .execute(&database.pool)
            .await
            .unwrap();
        let mutated = ledger(database.clone()).await;
        assert!(
            database.migrate().await.is_err(),
            "accepted mutation: {mutation}"
        );
        assert!(
            database
                .verify_capabilities(CapabilityRole::Control)
                .await
                .is_err(),
            "runtime accepted mutation: {mutation}"
        );
        assert_eq!(ledger(database.clone()).await, mutated);
        assert_eq!(bindings(&database).await, valid_bindings);
        sqlx::query("UPDATE schema_migrations SET name=$1 WHERE version=114")
            .bind(forward_114::NAME)
            .execute(&database.pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE ledger_resource_route_switches")
            .execute(&database.pool)
            .await
            .unwrap();
        sqlx::raw_sql(forward_114::SQL)
            .execute(&database.pool)
            .await
            .unwrap();
        assert_eq!(ledger(database.clone()).await, before);
    }
    database.migrate().await.unwrap();
    assert_eq!(ledger(database.clone()).await, before);
    database.close().await;
    fixture.cleanup().await;
}
