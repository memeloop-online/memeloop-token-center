use super::*;
use sha2::{Digest, Sha256};

fn assert_released_prefix() {
    let mut digest = Sha256::new();
    let mut count = 0;
    for migration in POSTGRES_MIGRATIONS.iter().filter(|m| m.version <= 163) {
        for part in [
            migration.version.to_string().into_bytes(),
            migration.name.as_bytes().to_vec(),
            migration.sql.as_bytes().to_vec(),
        ] {
            digest.update(part);
            digest.update([0]);
        }
        count += 1;
    }
    assert_eq!(count, 161);
    assert_eq!(
        format!("{:x}", digest.finalize()),
        "0a98bf6ffa0e237d67505054d0a5be9e2649204e82edbd2a335d0e8a26cb4bc7",
        "the entire released 1..163 SQL/name prefix must stay byte-identical"
    );
}

pub(super) async fn released_prefix(database: &Database) {
    assert_released_prefix();
    let mut connection = database.pool.acquire().await.unwrap();
    connection.close_on_drop();
    sqlx::query("SELECT pg_advisory_lock(734627102948311)")
        .execute(&mut *connection)
        .await
        .unwrap();
    let mut transaction = connection.begin().await.unwrap();
    sqlx::query("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL)")
        .execute(&mut *transaction).await.unwrap();
    // Same real execution and v43 conversion as the released migrator, not a
    // current database downgraded by removing tables or stamping old receipts.
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, i64::MIN, 1)
        .await
        .unwrap();
    // This runtime-owned index was part of released migrate(), outside its SQL registry.
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS upstream_accounts_oauth_session_idx ON upstream_accounts(oauth_session_id) WHERE oauth_session_id IS NOT NULL")
        .execute(&mut *transaction).await.unwrap();
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 2, 43)
        .await
        .unwrap();
    backfill_routing_grants_from_legacy_policy(&mut transaction)
        .await
        .unwrap();
    apply_migration_range(&mut transaction, POSTGRES_MIGRATIONS, 44, 163)
        .await
        .unwrap();
    maintain_postgres_partitions(&mut transaction)
        .await
        .unwrap();
    // A real historical daily partition holds the nonempty old request.
    sqlx::query("CREATE TABLE request_records_19700101 PARTITION OF request_records FOR VALUES FROM (0) TO (86400000)")
        .execute(&mut *transaction).await.unwrap();
    sqlx::query(INSERT_HISTORICAL_RECEIPT)
        .execute(&mut *transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
}
