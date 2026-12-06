//! Recognize the two released identity ledgers without rewriting their receipts.
use super::{AnyConnection, DatabaseBackend, Migration};
use sqlx::{Row, Transaction};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum IdentityLedger {
    Canonical,
    LegacyIdentity169,
}

fn rejected() -> sqlx::Error {
    sqlx::Error::Protocol("operator identity migration ledger or catalog is unrecognized".into())
}

pub(super) fn classify(
    rows: &[(i64, String)],
    canonical: &[Migration],
    convergence_version: i64,
) -> Result<IdentityLedger, sqlx::Error> {
    if rows.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(rejected());
    }
    let schema_rows: Vec<_> = rows
        .iter()
        .filter(|(version, name)| !super::is_data_conversion_receipt(*version, name))
        .collect();
    let Some((last, _)) = schema_rows.last().copied() else {
        return if rows.is_empty() {
            Ok(IdentityLedger::Canonical)
        } else {
            Err(rejected())
        };
    };
    let legacy = rows
        .iter()
        .any(|(version, name)| *version == 169 && name == "operator_identity_links");
    let expected: Vec<_> = canonical
        .iter()
        .filter(|migration| migration.version <= *last)
        .filter_map(|migration| match migration.version {
            164..=168 if legacy && *last == 169 => None,
            169 if legacy => Some((169, "operator_identity_links")),
            170 if legacy => None,
            version => Some((version, migration.name)),
        })
        .collect();
    let exact = schema_rows.len() == expected.len()
        && schema_rows
            .into_iter()
            .zip(expected)
            .all(|((version, name), expected)| (*version, name.as_str()) == expected);
    // Only the released old prefix and the transactionally converged prefix
    // are admitted. A partially stamped bridge cannot be mistaken for either.
    if !exact || (legacy && *last != 169 && *last < convergence_version) {
        return Err(rejected());
    }
    Ok(if legacy {
        IdentityLedger::LegacyIdentity169
    } else {
        IdentityLedger::Canonical
    })
}

pub(super) async fn read_ledger(
    connection: &mut AnyConnection,
    backend: DatabaseBackend,
) -> Result<Vec<(i64, String)>, sqlx::Error> {
    let exists: i64 = match backend {
        DatabaseBackend::PostgreSql => sqlx::query_scalar(
            "SELECT CAST(CASE WHEN to_regclass('schema_migrations') IS NULL THEN 0 ELSE 1 END AS BIGINT)",
        )
        .fetch_one(&mut *connection)
        .await?,
        DatabaseBackend::Sqlite => sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'",
        )
        .fetch_one(&mut *connection)
        .await?,
    };
    if exists == 0 {
        return Ok(Vec::new());
    }
    sqlx::query("SELECT version, name FROM schema_migrations ORDER BY version")
        .fetch_all(&mut *connection)
        .await?
        .into_iter()
        .map(|row| Ok((row.try_get("version")?, row.try_get("name")?)))
        .collect()
}

/// The caller owns the existing migration advisory lock and the transaction.
/// This module never commits, acquires a second lock or runs online164 itself:
/// online164::prepare belongs before the transaction, and its apply step remains
/// owned by the existing apply_migration_range implementation.
pub(super) async fn inspect_locked(
    transaction: &mut Transaction<'_, sqlx::Any>,
    backend: DatabaseBackend,
    canonical: &[Migration],
    convergence_version: i64,
) -> Result<IdentityLedger, sqlx::Error> {
    let rows = read_ledger(transaction, backend).await?;
    let ledger = classify(&rows, canonical, convergence_version)?;
    if ledger == IdentityLedger::LegacyIdentity169 {
        validate_legacy_catalog(transaction, backend).await?;
    }
    Ok(ledger)
}

/// Validate constraints as well as column names before touching the old table.
/// PostgreSQL is the released legacy branch; SQLite remains a canonical ledger.
async fn validate_legacy_catalog(
    connection: &mut AnyConnection,
    backend: DatabaseBackend,
) -> Result<bool, sqlx::Error> {
    if !matches!(backend, DatabaseBackend::PostgreSql) {
        return Err(rejected());
    }
    let rows = sqlx::query("SELECT attname::TEXT AS name, atttypid='text'::regtype AS text_type, attnotnull AS required FROM pg_attribute WHERE attrelid=to_regclass('operator_identity_links') AND attnum>0 AND NOT attisdropped ORDER BY attname")
        .fetch_all(&mut *connection).await?;
    let mut columns = Vec::new();
    for row in rows {
        if !row.try_get::<bool, _>("text_type")? || !row.try_get::<bool, _>("required")? {
            return Err(rejected());
        }
        columns.push(row.try_get::<String, _>("name")?);
    }
    let has_link_id = columns == ["issuer", "link_id", "service_principal_id", "subject"];
    if !has_link_id && columns != ["issuer", "service_principal_id", "subject"] {
        return Err(rejected());
    }
    let invalid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_constraint WHERE conrelid=to_regclass('operator_identity_links') AND (NOT convalidated OR condeferrable)")
        .fetch_one(&mut *connection).await?;
    if invalid != 0 {
        return Err(rejected());
    }
    let mut constraints: Vec<String> = sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=to_regclass('operator_identity_links') AND convalidated AND NOT condeferrable ORDER BY pg_get_constraintdef(oid)")
        .fetch_all(&mut *connection).await?;
    constraints.sort();
    let mut expected = vec![
        "FOREIGN KEY (service_principal_id) REFERENCES service_principals(id)".to_owned(),
        "PRIMARY KEY (issuer, subject)".to_owned(),
        "UNIQUE (service_principal_id)".to_owned(),
    ];
    if has_link_id {
        expected.push("UNIQUE (link_id)".to_owned());
    }
    expected.sort();
    if constraints != expected {
        return Err(rejected());
    }
    Ok(has_link_id)
}

/// Preserve the exact released receipt before the caller converges numbering.
/// The audit copy and identity upgrade share the caller's transaction, so a
/// failure cannot leave either a partial audit receipt or partially filled IDs.
/// Existing issuer/subject/principal values are never updated.
pub(super) async fn preserve_and_upgrade_legacy_identity(
    transaction: &mut Transaction<'_, sqlx::Any>,
    backend: DatabaseBackend,
) -> Result<(), sqlx::Error> {
    if !matches!(backend, DatabaseBackend::PostgreSql) {
        return Err(rejected());
    }
    sqlx::query("LOCK TABLE operator_identity_links IN ACCESS EXCLUSIVE MODE NOWAIT")
        .execute(&mut **transaction)
        .await?;
    let has_link_id = validate_legacy_catalog(transaction, backend).await?;
    let receipt = sqlx::query("SELECT name, applied_at FROM schema_migrations WHERE version=169")
        .fetch_one(&mut **transaction)
        .await?;
    let name: String = receipt.try_get("name")?;
    let applied_at: i64 = receipt.try_get("applied_at")?;
    if name != "operator_identity_links" {
        return Err(rejected());
    }
    sqlx::query("CREATE TABLE IF NOT EXISTS operator_identity_convergence_receipts (source_version BIGINT PRIMARY KEY, source_name TEXT NOT NULL, source_applied_at BIGINT NOT NULL)")
        .execute(&mut **transaction).await?;
    sqlx::query("INSERT INTO operator_identity_convergence_receipts (source_version, source_name, source_applied_at) VALUES (169, $1, $2) ON CONFLICT (source_version) DO NOTHING")
        .bind(&name).bind(applied_at).execute(&mut **transaction).await?;
    let saved = sqlx::query("SELECT source_name, source_applied_at FROM operator_identity_convergence_receipts WHERE source_version=169")
        .fetch_one(&mut **transaction).await?;
    if saved.try_get::<String, _>("source_name")? != name
        || saved.try_get::<i64, _>("source_applied_at")? != applied_at
    {
        return Err(rejected());
    }
    if !has_link_id {
        sqlx::query("ALTER TABLE operator_identity_links ADD COLUMN link_id TEXT")
            .execute(&mut **transaction)
            .await?;
        loop {
            let rows = sqlx::query("SELECT issuer, subject FROM operator_identity_links WHERE link_id IS NULL ORDER BY issuer, subject LIMIT 1000")
                .fetch_all(&mut **transaction).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                sqlx::query("UPDATE operator_identity_links SET link_id=$1 WHERE issuer=$2 AND subject=$3 AND link_id IS NULL")
                    .bind(uuid::Uuid::now_v7().to_string())
                    .bind(row.try_get::<String, _>("issuer")?)
                    .bind(row.try_get::<String, _>("subject")?)
                    .execute(&mut **transaction).await?;
            }
        }
        sqlx::query("ALTER TABLE operator_identity_links ADD CONSTRAINT operator_identity_links_link_id_key UNIQUE (link_id)")
            .execute(&mut **transaction).await?;
        sqlx::query("ALTER TABLE operator_identity_links ALTER COLUMN link_id SET NOT NULL")
            .execute(&mut **transaction)
            .await?;
    }
    validate_legacy_catalog(transaction, backend).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migrations() -> Vec<Migration> {
        (1..=173)
            .filter(|version| *version != 142)
            .map(|version| Migration {
                version,
                name: if version == 170 {
                    "operator_identity_links"
                } else {
                    "canonical"
                },
                sql: "",
            })
            .collect()
    }

    fn old_rows(migrations: &[Migration]) -> Vec<(i64, String)> {
        migrations
            .iter()
            .filter(|step| step.version <= 163)
            .map(|step| (step.version, step.name.to_owned()))
            .chain([(169, "operator_identity_links".to_owned())])
            .collect()
    }

    #[test]
    fn recognizes_exact_legacy_prefix_and_native_conversion_receipt() {
        let migrations = migrations();
        let mut rows = old_rows(&migrations);
        rows.push((
            142,
            "plaintext state instead of sealed envelopes".to_owned(),
        ));
        rows.sort_by_key(|row| row.0);
        assert_eq!(
            classify(&rows, &migrations, 173).unwrap(),
            IdentityLedger::LegacyIdentity169
        );
        rows.iter_mut().find(|row| row.0 == 142).unwrap().1 = "unknown conversion".into();
        assert!(classify(&rows, &migrations, 173).is_err());
    }

    #[test]
    fn rejects_partial_bridge_missing_receipts_and_reordered_ledger() {
        let migrations = migrations();
        assert!(
            classify(
                &[(142, "plaintext state instead of sealed envelopes".into())],
                &migrations,
                173
            )
            .is_err()
        );
        let mut rows = old_rows(&migrations);
        rows.push((171, "canonical".into()));
        assert!(classify(&rows, &migrations, 173).is_err());
        let mut rows = old_rows(&migrations);
        rows.remove(8);
        assert!(classify(&rows, &migrations, 173).is_err());
        let mut rows = old_rows(&migrations);
        rows.swap(0, 1);
        assert!(classify(&rows, &migrations, 173).is_err());
    }

    #[test]
    fn recognizes_canonical_and_complete_converged_ledgers() {
        let migrations = migrations();
        let canonical: Vec<_> = migrations
            .iter()
            .map(|step| (step.version, step.name.to_owned()))
            .collect();
        assert_eq!(
            classify(&canonical, &migrations, 173).unwrap(),
            IdentityLedger::Canonical
        );
        let mut converged = canonical;
        converged.retain(|row| row.0 != 170);
        converged.iter_mut().find(|row| row.0 == 169).unwrap().1 = "operator_identity_links".into();
        assert_eq!(
            classify(&converged, &migrations, 173).unwrap(),
            IdentityLedger::LegacyIdentity169
        );
    }
}
