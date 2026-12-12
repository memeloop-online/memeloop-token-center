//! Recognize the two released identity ledgers without rewriting their receipts.
use super::{AnyConnection, DatabaseBackend, Migration};
use sqlx::{Row, Transaction};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum IdentityLedger {
    Canonical,
    CanonicalPrefix,
    LegacyIdentity169,
}

fn rejected() -> sqlx::Error {
    sqlx::Error::Protocol("operator identity migration ledger or catalog is unrecognized".into())
}

pub(super) fn classify(
    rows: &[(i64, String)],
    canonical: &[Migration],
) -> Result<IdentityLedger, sqlx::Error> {
    classify_with_started_replacement(rows, canonical, false)
}

fn classify_with_started_replacement(
    rows: &[(i64, String)],
    canonical: &[Migration],
    replacement: bool,
) -> Result<IdentityLedger, sqlx::Error> {
    if rows.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(rejected());
    }
    let schema_rows: Vec<_> = rows
        .iter()
        .filter(|(version, name)| {
            !super::is_data_conversion_receipt(*version, name)
                // Released optional 114 has a real receipt but is deliberately
                // absent from the fresh SQL catalog. Accept only its exact identity.
                && !super::forward_114::is_receipt(*version, name)
        })
        .collect();
    let Some((last, _)) = schema_rows.last().copied() else {
        return if rows.is_empty() {
            Ok(IdentityLedger::CanonicalPrefix)
        } else {
            Err(rejected())
        };
    };
    let legacy = rows
        .iter()
        .any(|(version, name)| *version == 169 && name == "operator_identity_links");
    if legacy
        && (*last != 169
            || !rows
                .iter()
                .any(|(version, name)| super::is_data_conversion_receipt(*version, name)))
    {
        return Err(rejected());
    }
    let expected: Vec<_> = canonical
        .iter()
        .filter(|migration| migration.version <= *last)
        .filter_map(|migration| match migration.version {
            164..=168 if legacy => None,
            164 if replacement && !rows.iter().any(|(version, _)| *version == 164) => None,
            169 if legacy => Some((169, "operator_identity_links")),
            version => Some((version, migration.name)),
        })
        .collect();
    let exact = schema_rows.len() == expected.len()
        && schema_rows
            .into_iter()
            .zip(expected)
            .all(|((version, name), expected)| (*version, name.as_str()) == expected);
    // Only the exact released old branch is legacy. Canonical prefixes are
    // recognized separately and never establish completed convergence.
    if !exact {
        return Err(rejected());
    }
    Ok(if legacy {
        IdentityLedger::LegacyIdentity169
    } else if canonical
        .last()
        .is_some_and(|migration| migration.version == *last)
    {
        IdentityLedger::Canonical
    } else {
        IdentityLedger::CanonicalPrefix
    })
}

/// Check optional receipt identity and its entity before treating it as outside the SQL sequence.
pub(super) async fn verify_optional_forward114(
    connection: &mut AnyConnection,
    ledger: &[(i64, String)],
) -> Result<(), sqlx::Error> {
    if let Some((version, name)) = ledger
        .iter()
        .find(|(version, _)| *version == super::forward_114::VERSION)
    {
        if !super::forward_114::is_receipt(*version, name) {
            return Err(rejected());
        }
        sqlx::query("LOCK TABLE ledger_resource_route_switches IN ACCESS SHARE MODE NOWAIT")
            .execute(&mut *connection)
            .await?;
        super::forward_114::verify_postgres(connection).await?;
    }
    Ok(())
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

pub(super) async fn classify_registered(
    connection: &mut AnyConnection,
    rows: &[(i64, String)],
    canonical: &[Migration],
) -> Result<IdentityLedger, sqlx::Error> {
    let replacement = super::started_duty::verified(connection).await?;
    classify_with_started_replacement(rows, canonical, replacement)
}

/// The caller owns the existing migration advisory lock and the transaction.
/// This module never commits, acquires a second lock or runs online164 itself:
/// online164::prepare belongs before the transaction, and its apply step remains
/// owned by the existing apply_migration_range implementation.
pub(super) async fn inspect_locked(
    transaction: &mut Transaction<'_, sqlx::Any>,
    backend: DatabaseBackend,
    canonical: &[Migration],
) -> Result<IdentityLedger, sqlx::Error> {
    let rows = read_ledger(transaction, backend).await?;
    verify_optional_forward114(transaction, &rows).await?;
    let ledger = if matches!(backend, DatabaseBackend::PostgreSql) {
        classify_registered(transaction, &rows, canonical).await?
    } else {
        classify(&rows, canonical)?
    };
    if ledger == IdentityLedger::LegacyIdentity169 {
        validate_legacy_catalog(transaction, backend).await?;
    }
    Ok(ledger)
}

/// Validate constraints as well as column names before touching the old table.
/// PostgreSQL is the released legacy branch; SQLite remains a canonical ledger.
pub(super) async fn validate_legacy_catalog(
    connection: &mut AnyConnection,
    backend: DatabaseBackend,
) -> Result<(), sqlx::Error> {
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
    if columns != ["issuer", "service_principal_id", "subject"] {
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
    expected.sort();
    if constraints != expected {
        return Err(rejected());
    }
    Ok(())
}

/// Preserve the exact released receipt before the caller converges numbering.
/// The audit copy shares the caller's transaction. The original three-column
/// table and its rows remain unchanged and accept the released Control writer.
pub(super) async fn preserve_legacy_receipt(
    transaction: &mut Transaction<'_, sqlx::Any>,
    backend: DatabaseBackend,
) -> Result<(), sqlx::Error> {
    if !matches!(backend, DatabaseBackend::PostgreSql) {
        return Err(rejected());
    }
    sqlx::query("LOCK TABLE operator_identity_links IN ACCESS SHARE MODE NOWAIT")
        .execute(&mut **transaction)
        .await?;
    validate_legacy_catalog(transaction, backend).await?;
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
        let mut rows: Vec<_> = migrations
            .iter()
            .filter(|step| step.version <= 163)
            .map(|step| (step.version, step.name.to_owned()))
            .chain([
                (
                    142,
                    "plaintext state instead of sealed envelopes".to_owned(),
                ),
                (169, "operator_identity_links".to_owned()),
            ])
            .collect();
        rows.sort_by_key(|row| row.0);
        rows
    }

    #[test]
    fn recognizes_exact_legacy_prefix_and_native_conversion_receipt() {
        let migrations = migrations();
        let mut rows = old_rows(&migrations);
        assert_eq!(
            classify(&rows, &migrations).unwrap(),
            IdentityLedger::LegacyIdentity169
        );
        rows.iter_mut().find(|row| row.0 == 142).unwrap().1 = "unknown conversion".into();
        assert!(classify(&rows, &migrations).is_err());
        rows.retain(|row| row.0 != 142);
        assert!(classify(&rows, &migrations).is_err());
    }

    #[test]
    fn rejects_partial_bridge_missing_receipts_and_reordered_ledger() {
        let migrations = migrations();
        assert!(
            classify(
                &[(142, "plaintext state instead of sealed envelopes".into())],
                &migrations
            )
            .is_err()
        );
        let mut rows = old_rows(&migrations);
        rows.push((171, "canonical".into()));
        assert!(classify(&rows, &migrations).is_err());
        let mut rows = old_rows(&migrations);
        rows.remove(8);
        assert!(classify(&rows, &migrations).is_err());
        let mut rows = old_rows(&migrations);
        rows.swap(0, 1);
        assert!(classify(&rows, &migrations).is_err());
    }

    #[test]
    fn accepts_only_the_released_optional_forward114_receipt() {
        let mut migrations = migrations();
        migrations.retain(|step| step.version != super::super::forward_114::VERSION);
        let mut rows: Vec<_> = migrations
            .iter()
            .map(|step| (step.version, step.name.to_owned()))
            .collect();
        rows.push((
            super::super::forward_114::VERSION,
            super::super::forward_114::NAME.to_owned(),
        ));
        rows.sort_by_key(|row| row.0);
        assert_eq!(
            classify(&rows, &migrations).unwrap(),
            IdentityLedger::Canonical
        );
        let receipt = rows.iter_mut().find(|row| row.0 == 114).unwrap();
        receipt.1 = "unknown optional migration".into();
        assert!(classify(&rows, &migrations).is_err());
        rows.iter_mut().find(|row| row.0 == 114).unwrap().1 =
            super::super::forward_114::NAME.to_owned();
        rows.retain(|row| row.0 != 115);
        assert!(classify(&rows, &migrations).is_err());
    }

    #[test]
    fn distinguishes_canonical_prefix_and_rejects_virtual_convergence() {
        let migrations = migrations();
        let canonical: Vec<_> = migrations
            .iter()
            .map(|step| (step.version, step.name.to_owned()))
            .collect();
        assert_eq!(
            classify(&canonical, &migrations).unwrap(),
            IdentityLedger::Canonical
        );
        let mut converged = canonical.clone();
        converged.retain(|row| row.0 != 170);
        converged.iter_mut().find(|row| row.0 == 169).unwrap().1 = "operator_identity_links".into();
        assert_eq!(
            classify(&canonical[..canonical.len() - 1], &migrations).unwrap(),
            IdentityLedger::CanonicalPrefix
        );
        assert!(classify(&converged, &migrations).is_err());
    }
}
