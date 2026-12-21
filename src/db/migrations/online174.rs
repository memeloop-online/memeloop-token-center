use super::*;

const COMMON: &str = include_str!("../../../migrations/common/0174_deferred_request_events.sql");
const PG_GUARD: &str =
    include_str!("../../../migrations/postgres/0174_deferred_request_events_guard.sql");
const SQLITE_GUARD: &str =
    include_str!("../../../migrations/sqlite/0174_deferred_request_events_guard.sql");

const COLUMNS: [(&str, &str, &str); 4] = [
    (
        "proxy_operational_terminals",
        "finished_event_pending",
        "bigint",
    ),
    (
        "proxy_operational_terminals",
        "finished_event_envelope_json",
        "text",
    ),
    (
        "request_record_locators",
        "finished_event_envelope_json",
        "text",
    ),
    ("generation_jobs", "request_event_envelope_json", "text"),
];
const CHECKS: [(&str, &str); 2] = [
    (
        "proxy_operational_terminal_event_state",
        "finished_event_pending = 0 OR finished_event_pending = 1",
    ),
    (
        "proxy_operational_terminal_event_envelope",
        "(COALESCE(finished_event_pending, 0) = 1 AND finished_event_envelope_json IS NOT NULL) OR (COALESCE(finished_event_pending, 0) = 0 AND finished_event_envelope_json IS NULL)",
    ),
];
const INDEXES: [(&str, &str, &str, &str); 3] = [
    (
        "proxy_operational_terminals_finished_pending_idx",
        "proxy_operational_terminals",
        "request_created_at, request_id",
        "(finished_event_pending = 1)",
    ),
    (
        "request_record_locators_finished_pending_idx",
        "request_record_locators",
        "created_at, id",
        "(finished_event_envelope_json IS NOT NULL)",
    ),
    (
        "generation_jobs_request_event_pending_idx",
        "generation_jobs",
        "created_at, id",
        "(request_event_envelope_json IS NOT NULL)",
    ),
];

fn drift() -> sqlx::Error {
    sqlx::Error::Protocol("migration174 deferred request event catalog differs".into())
}

async fn group_metadata_present(
    connection: &mut AnyConnection,
    group: usize,
) -> Result<bool, sqlx::Error> {
    let columns = match group {
        0 => &COLUMNS[..2],
        1 => &COLUMNS[2..3],
        _ => &COLUMNS[3..],
    };
    let mut count = 0;
    for &(table, column, ty) in columns {
        let status: Option<bool> = sqlx::query_scalar(
            "SELECT format_type(atttypid, atttypmod)=$3 AND NOT attnotnull AND NOT atthasdef AND attgenerated='' AND attidentity=''
             FROM pg_attribute WHERE attrelid=to_regclass($1) AND attname=$2 AND NOT attisdropped",
        )
        .bind(table).bind(column).bind(ty).fetch_optional(&mut *connection).await?;
        match status {
            Some(true) => count += 1,
            Some(false) => return Err(drift()),
            None => {}
        }
    }
    if count == 0 {
        return Ok(false);
    }
    if count != columns.len() {
        return Err(drift());
    }
    if group == 0 {
        for (name, expected) in CHECKS {
            let expression: Option<String> = sqlx::query_scalar(
                "SELECT pg_get_expr(conbin,conrelid,true) FROM pg_constraint
             WHERE conrelid='proxy_operational_terminals'::regclass AND conname=$1
               AND contype='c' AND NOT connoinherit",
            )
            .bind(name)
            .fetch_optional(&mut *connection)
            .await?;
            let normalized = |sql: &str| {
                sql.to_ascii_lowercase()
                    .replace("'0'::bigint", "0")
                    .replace("'1'::bigint", "1")
                    .replace("::bigint", "")
            };
            let expected = if name == CHECKS[1].0 {
                "COALESCE(finished_event_pending, 0) = 1 AND finished_event_envelope_json IS NOT NULL OR COALESCE(finished_event_pending, 0) = 0 AND finished_event_envelope_json IS NULL"
            } else {
                expected
            };
            if expression.as_deref().map(normalized) != Some(normalized(expected)) {
                return Err(drift());
            }
        }
    }
    if group == 1 {
        let guard: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
         JOIN pg_language l ON l.oid=p.prolang
         WHERE t.tgrelid='request_record_locators'::regclass
           AND t.tgname='request_locator_finished_event_delete_guard' AND NOT t.tgisinternal
           AND t.tgtype=11 AND t.tgenabled='O' AND t.tgnargs=0 AND t.tgqual IS NULL
           AND p.proname='guard_request_locator_finished_event' AND l.lanname='plpgsql'
           AND p.prosrc=$1 AND NOT p.prosecdef AND p.proconfig IS NULL)",
        )
        .bind(PG_GUARD.split("$$").nth(1).ok_or_else(drift)?)
        .fetch_one(&mut *connection)
        .await?;
        if !guard {
            return Err(drift());
        }
    }
    Ok(true)
}

async fn metadata_present(connection: &mut AnyConnection) -> Result<bool, sqlx::Error> {
    let mut complete = true;
    for group in 0..3 {
        complete &= group_metadata_present(connection, group).await?;
    }
    Ok(complete)
}

async fn install_metadata_group(
    connection: &mut AnyConnection,
    group: usize,
) -> Result<(), sqlx::Error> {
    let columns = match group {
        0 => &COLUMNS[..2],
        1 => &COLUMNS[2..3],
        _ => &COLUMNS[3..],
    };
    let table = columns[0].0;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT"
    )))
    .execute(&mut *connection)
    .await?;
    if group_metadata_present(connection, group).await? {
        return Ok(());
    }
    for &(table, column, ty) in columns {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {table} ADD COLUMN {column} {ty}"
        )))
        .execute(&mut *connection)
        .await?;
    }
    if group == 0 {
        for (name, predicate) in CHECKS {
            sqlx::query(sqlx::AssertSqlSafe(format!("ALTER TABLE proxy_operational_terminals ADD CONSTRAINT {name} CHECK ({predicate}) NOT VALID")))
                .execute(&mut *connection).await?;
        }
    }
    if group == 1 {
        sqlx::raw_sql(PG_GUARD).execute(connection).await?;
    }
    Ok(())
}

async fn validate_checks(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    for (name, _) in CHECKS {
        let valid: bool = sqlx::query_scalar("SELECT convalidated FROM pg_constraint WHERE conrelid='proxy_operational_terminals'::regclass AND conname=$1")
            .bind(name).fetch_one(&mut *connection).await?;
        if !valid {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE proxy_operational_terminals VALIDATE CONSTRAINT {name}"
            )))
            .execute(&mut *connection)
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn index_status(
    connection: &mut AnyConnection,
    name: &str,
    table: &str,
    keys: &str,
    predicate: &str,
) -> Result<Option<(bool, bool, String)>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT quote_ident(n.nspname)||'.'||quote_ident(c.relname) AS qualified,
         COALESCE(i.indisvalid AND i.indisready AND i.indislive,false) AS usable,
         COALESCE(i.indrelid=to_regclass($1) AND a.amname='btree' AND NOT i.indisunique
           AND NOT i.indisprimary AND NOT i.indisexclusion
           AND (i.indexprs IS NULL OR $3 LIKE '( CASE %')
           AND i.indnkeyatts=i.indnatts AND c.reloptions IS NULL
           AND NOT EXISTS (
             SELECT 1 FROM generate_series(0, i.indnkeyatts - 1) AS key_pos(pos)
             LEFT JOIN pg_attribute attr ON attr.attrelid=i.indrelid AND attr.attnum=i.indkey[pos]
             LEFT JOIN pg_opclass op ON op.oid=i.indclass[pos]
             WHERE i.indoption[pos] IS DISTINCT FROM 0
                OR op.opcdefault IS NOT TRUE OR op.opcmethod IS DISTINCT FROM c.relam
                OR (i.indkey[pos] <> 0 AND (op.opcintype IS DISTINCT FROM attr.atttypid
                    OR i.indcollation[pos] IS DISTINCT FROM attr.attcollation)))
           AND (SELECT string_agg(regexp_replace(pg_get_indexdef(c.oid,p,true), '[[:space:]]+', ' ', 'g'), ', ' ORDER BY p)
             FROM generate_series(1,i.indnkeyatts) p)=$3
           AND COALESCE(pg_get_expr(i.indpred,i.indrelid),'')=$4,false) AS correct
         FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         LEFT JOIN pg_index i ON i.indexrelid=c.oid LEFT JOIN pg_am a ON a.oid=c.relam
         WHERE c.relname=$2 AND c.relnamespace=(SELECT relnamespace FROM pg_class WHERE oid=to_regclass($1))",
    ).bind(table).bind(name).bind(keys).bind(predicate).fetch_optional(connection).await?;
    row.map(|r| {
        Ok((
            r.try_get("correct")?,
            r.try_get("usable")?,
            r.try_get("qualified")?,
        ))
    })
    .transpose()
}

async fn install_indexes(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    for (name, table, keys, predicate) in INDEXES {
        match index_status(connection, name, table, keys, predicate).await? {
            Some((true, true, _)) => continue,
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
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE INDEX CONCURRENTLY {name} ON {table} ({keys}) WHERE {predicate}"
        )))
        .execute(&mut *connection)
        .await?;
    }
    Ok(())
}

pub(super) async fn prepare(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    let ledger_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('schema_migrations') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await?;
    if !ledger_exists {
        return Ok(());
    }
    let applied: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=174)")
            .fetch_one(&mut *connection)
            .await?;
    if applied {
        return verify(connection).await;
    }
    for table in [
        "generation_jobs",
        "proxy_operational_terminals",
        "request_record_locators",
    ] {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(&mut *connection)
            .await?;
        if !exists {
            return Ok(());
        }
    }
    let mut busy = None;
    for group in 0..3 {
        if group_metadata_present(connection, group).await? {
            continue;
        }
        let mut tx = connection.begin().await?;
        match install_metadata_group(&mut tx, group).await {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                if error
                    .as_database_error()
                    .is_some_and(|e| e.code().as_deref() == Some("55P03"))
                {
                    if busy.is_none() {
                        busy = Some(error);
                    }
                } else {
                    return Err(error);
                }
            }
        }
    }
    if let Some(error) = busy {
        return Err(error);
    }
    validate_checks(connection).await?;
    install_indexes(connection).await?;
    verify(connection).await
}

pub(super) async fn apply(connection: &mut AnyConnection, source: &str) -> Result<(), sqlx::Error> {
    if !metadata_present(connection).await? {
        // A fresh database creates these same objects inside its unpublished setup transaction.
        sqlx::raw_sql(sqlx::AssertSqlSafe(source))
            .execute(&mut *connection)
            .await?;
    }
    verify(connection).await
}

pub(in crate::db) async fn verify(connection: &mut AnyConnection) -> Result<(), sqlx::Error> {
    if !metadata_present(connection).await? {
        return Err(drift());
    }
    for (name, _) in CHECKS {
        let valid: bool = sqlx::query_scalar("SELECT convalidated FROM pg_constraint WHERE conrelid='proxy_operational_terminals'::regclass AND conname=$1")
            .bind(name).fetch_one(&mut *connection).await?;
        if !valid {
            return Err(drift());
        }
    }
    for (name, table, keys, predicate) in INDEXES {
        if !index_status(connection, name, table, keys, predicate)
            .await?
            .is_some_and(|(correct, usable, _)| correct && usable)
        {
            return Err(drift());
        }
    }
    Ok(())
}

pub(in crate::db) async fn verify_sqlite(
    connection: &mut AnyConnection,
) -> Result<(), sqlx::Error> {
    // sqlite_master retains the added CHECK constraints in the table definition.
    let operational: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='proxy_operational_terminals'",
    )
    .fetch_one(&mut *connection)
    .await?;
    let compact = |sql: &str| sql.split_whitespace().collect::<Vec<_>>().join(" ");
    let tight = |sql: &str| {
        sql.chars()
            .filter(|c| !c.is_whitespace())
            .collect::<String>()
    };
    for (name, predicate) in CHECKS {
        if !tight(&operational).contains(&tight(&format!("CONSTRAINT {name} CHECK ({predicate})")))
        {
            return Err(drift());
        }
    }
    for (table, column, ty) in COLUMNS {
        let actual: Option<i64> = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS BIGINT) FROM pragma_table_info($1) WHERE name=$2 AND upper(type)=upper($3) AND [notnull]=0 AND dflt_value IS NULL",
        ).bind(table).bind(column).bind(ty).fetch_optional(&mut *connection).await?;
        if actual != Some(1) {
            return Err(drift());
        }
    }
    for (name, table, _, _) in INDEXES {
        let expected = COMMON
            .split(';')
            .filter_map(|s| s.split_once("CREATE INDEX "))
            .map(|(_, s)| s)
            .find(|s| s.starts_with(name))
            .ok_or_else(drift)?;
        let actual: Option<String> = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=$1 AND tbl_name=$2",
        )
        .bind(name)
        .bind(table)
        .fetch_optional(&mut *connection)
        .await?;
        if actual.as_deref().map(compact) != Some(compact(&format!("CREATE INDEX {expected}"))) {
            return Err(drift());
        }
    }
    let guard: Option<String> = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='trigger' AND name='request_locator_finished_event_delete_guard' AND tbl_name='request_record_locators'")
        .fetch_optional(connection).await?;
    if guard.as_deref().map(compact) != Some(compact(SQLITE_GUARD.trim().trim_end_matches(';'))) {
        return Err(drift());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn postgres174_prepares_partial_indexes_and_verifies_before_ledger_commit() {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG fixture required");
        let fixture = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let database = Database::connect_for_migration(fixture.url(), 4)
            .await
            .unwrap();
        let mut conn = database.pool.acquire().await.unwrap();
        // The three preexisting relations are sufficient to exercise the real
        // registration and reentry without unrelated setup.
        let mut tx = conn.begin().await.unwrap();
        sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL,applied_at BIGINT NOT NULL);
            INSERT INTO schema_migrations VALUES (173,'request locator window index',1);
            CREATE TABLE generation_jobs (id TEXT PRIMARY KEY,created_at BIGINT NOT NULL);
            CREATE TABLE request_record_locators (id TEXT PRIMARY KEY,created_at BIGINT NOT NULL);
            CREATE TABLE proxy_operational_terminals (request_id TEXT PRIMARY KEY,request_created_at BIGINT NOT NULL)")
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();

        let mut blocker = database.pool.acquire().await.unwrap();
        let mut blocked = blocker.begin().await.unwrap();
        sqlx::query("LOCK TABLE generation_jobs IN ACCESS SHARE MODE")
            .execute(&mut *blocked)
            .await
            .unwrap();
        let error = prepare(&mut conn).await.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("55P03")
        );
        assert!(group_metadata_present(&mut conn, 0).await.unwrap());
        assert!(group_metadata_present(&mut conn, 1).await.unwrap());
        assert!(!group_metadata_present(&mut conn, 2).await.unwrap());
        let registered: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=174")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(registered, 0);
        blocked.rollback().await.unwrap();
        let mut completed_group_reader = blocker.begin().await.unwrap();
        sqlx::query("LOCK TABLE request_record_locators IN ACCESS SHARE MODE")
            .execute(&mut *completed_group_reader)
            .await
            .unwrap();
        prepare(&mut conn).await.unwrap();
        completed_group_reader.rollback().await.unwrap();
        drop(blocker);
        let before: Vec<(String, i64)> = sqlx::query_as(
            "SELECT c.relname::text,c.oid::bigint FROM pg_class c
             JOIN pg_index i ON i.indexrelid=c.oid JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname=current_schema() AND c.relname IN
               ('proxy_operational_terminals_finished_pending_idx','request_record_locators_finished_pending_idx',
                'generation_jobs_request_event_pending_idx') ORDER BY c.relname",
        ).fetch_all(&mut *conn).await.unwrap();
        assert_eq!(before.len(), 3);
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE version=174")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(pending, 0);
        let mut tx = conn.begin().await.unwrap();
        apply_migration_range(&mut tx, POSTGRES_MIGRATIONS, 174, 174)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        prepare(&mut conn).await.unwrap();
        let after: Vec<(String, i64)> = sqlx::query_as(
            "SELECT c.relname::text,c.oid::bigint FROM pg_class c
             JOIN pg_index i ON i.indexrelid=c.oid JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname=current_schema() AND c.relname IN
               ('proxy_operational_terminals_finished_pending_idx','request_record_locators_finished_pending_idx',
                'generation_jobs_request_event_pending_idx') ORDER BY c.relname",
        ).fetch_all(&mut *conn).await.unwrap();
        assert_eq!(before, after);
        sqlx::raw_sql(
            "DROP INDEX request_record_locators_finished_pending_idx;
             CREATE INDEX request_record_locators_finished_pending_idx ON request_record_locators(created_at,id)
             WHERE finished_event_envelope_json IS NULL",
        ).execute(&mut *conn).await.unwrap();
        assert!(verify(&mut conn).await.is_err());
        drop(conn);
        database.close().await;
        fixture.cleanup().await;
    }
}
