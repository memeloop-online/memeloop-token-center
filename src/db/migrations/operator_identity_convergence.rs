//! Recognize the two released identity ledgers without rewriting their receipts.
use super::{AnyConnection, DatabaseBackend, Migration};
use sqlx::Row;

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
    let Some(&(last, _)) = rows.last() else {
        return Ok(IdentityLedger::Canonical);
    };
    let legacy = rows
        .iter()
        .any(|(version, name)| *version == 169 && name == "operator_identity_links");
    let expected: Vec<_> = canonical
        .iter()
        .filter(|migration| migration.version <= last)
        .filter_map(|migration| match migration.version {
            164..=168 if legacy && last == 169 => None,
            169 if legacy => Some((169, "operator_identity_links")),
            170 if legacy => None,
            version => Some((version, migration.name)),
        })
        .collect();
    let exact = rows.len() == expected.len()
        && rows
            .iter()
            .zip(expected)
            .all(|((version, name), expected)| (*version, name.as_str()) == expected);
    // Only the released old prefix and the transactionally converged prefix
    // are admitted. A partially stamped bridge cannot be mistaken for either.
    if !exact || (legacy && last != 169 && last < convergence_version) {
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
