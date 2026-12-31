//! Verify an installed identity table; only migration 170 can create one.
use sqlx::AnyConnection;

fn rejected() -> sqlx::Error {
    sqlx::Error::Protocol("operator identity catalog differs from migration 170".into())
}

pub(super) async fn inspect(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    let ledger = crate::db::capability::catalog::verified_ledger(connection, true).await?;
    let installed = ledger.is_some_and(|(version, _)| version >= 170);
    let exists: bool =
        sqlx::query_scalar("SELECT to_regclass('operator_identity_links') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await?;
    if installed != exists {
        return Err(rejected());
    }
    if !installed {
        return Ok(());
    }
    sqlx::query("LOCK TABLE operator_identity_links IN ACCESS SHARE MODE NOWAIT")
        .execute(&mut *connection)
        .await?;
    let columns: Vec<(String, bool, bool)> = sqlx::query_as(
        "SELECT attname::text, atttypid='text'::regtype, attnotnull AND NOT atthasdef FROM pg_attribute
         WHERE attrelid='operator_identity_links'::regclass AND attnum>0
           AND NOT attisdropped ORDER BY attname",
    )
    .fetch_all(&mut *connection)
    .await?;
    if columns
        != ["issuer", "link_id", "service_principal_id", "subject"]
            .map(|name| (name.to_owned(), true, true))
    {
        return Err(rejected());
    }
    let constraints: Vec<(String, bool)> = sqlx::query_as(
        "SELECT pg_get_constraintdef(oid), convalidated AND NOT condeferrable
         FROM pg_constraint WHERE conrelid='operator_identity_links'::regclass ORDER BY 1",
    )
    .fetch_all(&mut *connection)
    .await?;
    if constraints
        != [
            "FOREIGN KEY (service_principal_id) REFERENCES service_principals(id)",
            "PRIMARY KEY (issuer, subject)",
            "UNIQUE (link_id)",
            "UNIQUE (service_principal_id)",
        ]
        .map(|definition| (definition.to_owned(), true))
    {
        return Err(rejected());
    }
    Ok(())
}
