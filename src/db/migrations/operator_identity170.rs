//! Adopt only the identity table authenticated by the existing 169 bridge.
//! The caller retains the migration writer lock and transaction throughout.
use super::{DatabaseBackend, Migration, operator_identity_convergence};
use sqlx::{AnyConnection, Row, Transaction};

fn rejected() -> sqlx::Error {
    sqlx::Error::Protocol("operator identity 170 adoption requires the verified 169 bridge".into())
}

/// Read-only preflight also runs before online migration preparation can commit.
pub(super) async fn inspect(
    connection: &mut AnyConnection,
    migrations: &[Migration],
) -> Result<bool, sqlx::Error> {
    let ledger =
        operator_identity_convergence::read_ledger(connection, DatabaseBackend::PostgreSql).await?;
    if ledger.iter().any(|(version, _)| *version == 170) {
        return Ok(false); // Standard 170/172 re-entry never adopts or rewrites IDs.
    }
    let exists: bool =
        sqlx::query_scalar("SELECT to_regclass('operator_identity_links') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await?;
    if !exists {
        return Ok(false);
    }
    operator_identity_convergence::classify(&ledger, migrations)?;
    if !ledger
        .iter()
        .any(|(version, name)| super::is_data_conversion_receipt(*version, name))
    {
        return Err(rejected());
    }
    let canonical169 = migrations
        .iter()
        .find(|migration| migration.version == 169)
        .ok_or_else(rejected)?;
    if !ledger
        .iter()
        .any(|(version, name)| *version == 169 && name == canonical169.name)
    {
        return Err(rejected());
    }
    let receipt_exists: bool = sqlx::query_scalar(
        "SELECT to_regclass('operator_identity_convergence_receipts') IS NOT NULL",
    )
    .fetch_one(&mut *connection)
    .await?;
    if !receipt_exists {
        return Err(rejected());
    }
    let columns: Vec<(String, String, bool)> = sqlx::query("SELECT attname::text AS name, format_type(atttypid,atttypmod) AS kind, attnotnull AS required FROM pg_attribute WHERE attrelid=to_regclass('operator_identity_convergence_receipts') AND attnum>0 AND NOT attisdropped ORDER BY attname")
        .fetch_all(&mut *connection).await?.into_iter()
        .map(|row| Ok((row.try_get("name")?, row.try_get("kind")?, row.try_get("required")?)))
        .collect::<Result<_, sqlx::Error>>()?;
    if columns
        != [
            ("source_applied_at".into(), "bigint".into(), true),
            ("source_name".into(), "text".into(), true),
            ("source_version".into(), "bigint".into(), true),
        ]
    {
        return Err(rejected());
    }
    let receipt_constraints: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('operator_identity_convergence_receipts') ORDER BY pg_get_constraintdef(oid)")
        .fetch_all(&mut *connection).await?;
    if receipt_constraints != ["PRIMARY KEY (source_version)"] {
        return Err(rejected());
    }
    let receipts: Vec<(i64, String, i64)> = sqlx::query_as("SELECT source_version,source_name,source_applied_at FROM operator_identity_convergence_receipts ORDER BY source_version")
        .fetch_all(&mut *connection).await?;
    if receipts.len() != 1 || receipts[0].0 != 169 || receipts[0].1 != "operator_identity_links" {
        return Err(rejected());
    }
    sqlx::query("LOCK TABLE operator_identity_links IN ACCESS SHARE MODE NOWAIT")
        .execute(&mut *connection)
        .await?;
    operator_identity_convergence::validate_legacy_catalog(connection, DatabaseBackend::PostgreSql)
        .await?;
    let defaults: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_attrdef WHERE adrelid=to_regclass('operator_identity_links')",
    )
    .fetch_one(&mut *connection)
    .await?;
    if defaults != 0 {
        return Err(rejected());
    }
    Ok(true)
}

pub(super) async fn adopt(
    transaction: &mut Transaction<'_, sqlx::Any>,
    migrations: &[Migration],
) -> Result<bool, sqlx::Error> {
    if !inspect(transaction, migrations).await? {
        return Ok(false);
    }
    let receipt: Option<i64> = sqlx::query_scalar("SELECT source_applied_at FROM operator_identity_convergence_receipts WHERE source_version=169 AND source_name='operator_identity_links' FOR SHARE")
        .fetch_optional(&mut **transaction).await?;
    if receipt.is_none() {
        return Err(rejected());
    }
    sqlx::query("LOCK TABLE operator_identity_links IN ACCESS EXCLUSIVE MODE NOWAIT")
        .execute(&mut **transaction)
        .await?;
    // Reuse the old table and constraints. Volatile DEFAULT assigns a distinct
    // UUID to each existing row and also supports the released three-column writer.
    sqlx::query("ALTER TABLE operator_identity_links ADD COLUMN link_id TEXT DEFAULT gen_random_uuid()::text")
        .execute(&mut **transaction).await?;
    sqlx::query("ALTER TABLE operator_identity_links ALTER COLUMN link_id SET NOT NULL, ADD UNIQUE (link_id)")
        .execute(&mut **transaction).await?;
    // Keep the original receipt values byte-for-byte; catalog metadata records
    // why this table has a compatibility default absent from standard 0170 SQL.
    sqlx::query("COMMENT ON TABLE operator_identity_convergence_receipts IS 'Original released identity169 receipt retained unchanged; canonical170 adopted the same identity table with per-binding UUID and legacy three-column INSERT compatibility' ")
        .execute(&mut **transaction).await?;
    Ok(true)
}
