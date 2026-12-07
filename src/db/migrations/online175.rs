use super::*;

const COMMON: &str = include_str!("../../../migrations/common/0175_deferred_archive_events.sql");
const PG_GUARD: &str =
    include_str!("../../../migrations/postgres/0175_deferred_archive_events_guard.sql");
const SQLITE_GUARD: &str =
    include_str!("../../../migrations/sqlite/0175_deferred_archive_events_guard.sql");
const INDEX: &str = "request_record_locators_archive_event_pending_idx";
const TABLE: &str = "request_record_locators";
const PREDICATE: &str = "(archive_event_envelope_json IS NOT NULL)";

fn drift() -> sqlx::Error {
    sqlx::Error::Protocol("migration175 archive event receipt catalog differs".into())
}

async fn metadata_present(connection: &mut AnyConnection) -> Result<bool, sqlx::Error> {
    let column: Option<bool> = sqlx::query_scalar(
        "SELECT atttypid='text'::regtype AND atttypmod=-1 AND NOT attnotnull AND NOT atthasdef AND attgenerated='' AND attidentity=''
         FROM pg_attribute WHERE attrelid=to_regclass('request_record_locators') AND attname='archive_event_envelope_json' AND NOT attisdropped",
    ).fetch_optional(&mut *connection).await?;
    let guard: Option<bool> = sqlx::query_scalar(
        "SELECT t.tgtype=11 AND t.tgenabled='O' AND t.tgnargs=0 AND t.tgqual IS NULL AND NOT t.tgisinternal
           AND p.proname='guard_request_locator_archive_event' AND p.pronamespace=c.relnamespace
           AND l.lanname='plpgsql' AND p.prosrc=$1 AND NOT p.prosecdef AND p.proconfig IS NULL
         FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
         JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang
         WHERE t.tgrelid=to_regclass('request_record_locators') AND t.tgname='request_locator_archive_event_delete_guard'",
    ).bind(PG_GUARD.split("$$").nth(1).ok_or_else(drift)?)
     .fetch_optional(&mut *connection).await?;
    match (column, guard) {
        (None, None) => Ok(false),
        (Some(true), Some(true)) => Ok(true),
        _ => Err(drift()),
    }
}

async fn index_status(
    connection: &mut AnyConnection,
) -> Result<Option<(bool, bool, String)>, sqlx::Error> {
    online174::index_status(connection, INDEX, TABLE, "created_at, id", PREDICATE).await
}

pub(super) async fn prepare(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    let existing: bool = sqlx::query_scalar(
        "SELECT to_regclass('schema_migrations') IS NOT NULL AND to_regclass('request_record_locators') IS NOT NULL",
    ).fetch_one(&mut *connection).await?;
    if !existing {
        return Ok(());
    }
    let registered: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=175)")
            .fetch_one(&mut *connection)
            .await?;
    if registered {
        return verify(connection).await;
    }
    if !metadata_present(connection).await? {
        let mut tx = connection.begin().await?;
        sqlx::query("LOCK TABLE request_record_locators IN ACCESS EXCLUSIVE MODE NOWAIT")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "ALTER TABLE request_record_locators ADD COLUMN archive_event_envelope_json TEXT",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::raw_sql(PG_GUARD).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    match index_status(connection).await? {
        Some((true, true, _)) => return verify(connection).await,
        Some((true, false, qualified)) => {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP INDEX CONCURRENTLY {qualified}"
            )))
            .execute(&mut *connection)
            .await?;
        }
        Some(_) => return Err(drift()),
        None => {}
    }
    sqlx::query("CREATE INDEX CONCURRENTLY request_record_locators_archive_event_pending_idx ON request_record_locators (created_at,id) WHERE archive_event_envelope_json IS NOT NULL")
        .execute(&mut *connection).await?;
    verify(connection).await
}

pub(super) async fn apply(connection: &mut AnyConnection, source: &str) -> Result<(), sqlx::Error> {
    if !metadata_present(connection).await? {
        sqlx::raw_sql(sqlx::AssertSqlSafe(source))
            .execute(&mut *connection)
            .await?;
    }
    verify(connection).await
}

pub(in crate::db) async fn verify(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    if !metadata_present(connection).await?
        || !index_status(connection)
            .await?
            .is_some_and(|(correct, usable, _)| correct && usable)
    {
        return Err(drift());
    }
    Ok(())
}

pub(in crate::db) async fn verify_sqlite(
    connection: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    let column: i64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS BIGINT) FROM pragma_table_info('request_record_locators')
         WHERE name='archive_event_envelope_json' AND upper(type)='TEXT' AND [notnull]=0 AND dflt_value IS NULL",
    ).fetch_one(&mut *connection).await?;
    if column != 1 {
        return Err(drift());
    }
    let index = COMMON
        .split_once("CREATE INDEX ")
        .map(|(_, tail)| tail.trim_end().trim_end_matches(';'))
        .ok_or_else(drift)?;
    let expected_index = format!("CREATE INDEX {index}");
    let compact = |sql: &str| sql.split_whitespace().collect::<Vec<_>>().join(" ");
    for (kind, name, expected) in [
        ("index", INDEX, expected_index.as_str()),
        (
            "trigger",
            "request_locator_archive_event_delete_guard",
            SQLITE_GUARD.trim().trim_end_matches(';'),
        ),
    ] {
        let actual: Option<String> = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type=$1 AND name=$2 AND tbl_name='request_record_locators'")
            .bind(kind).bind(name).fetch_optional(&mut *connection).await?;
        if actual.as_deref().map(compact) != Some(compact(expected)) {
            return Err(drift());
        }
    }
    Ok(())
}
