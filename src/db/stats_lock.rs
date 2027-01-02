use sqlx::{Any, Transaction};

use crate::error::AppError;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static REQUEST_STATS_WRITER_QUERIES_FOR_TEST: std::cell::Cell<usize>;
}

async fn lock_stats_source_table_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    statement: &'static str,
) -> Result<(), AppError> {
    if transaction.as_mut().backend_name() == "PostgreSQL" {
        sqlx::query(statement).execute(&mut **transaction).await?;
    }
    Ok(())
}

pub(crate) async fn lock_request_records_stats_source_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<(), AppError> {
    lock_stats_source_table_in_transaction(
        transaction,
        "LOCK TABLE request_records IN ROW EXCLUSIVE MODE",
    )
    .await
}

pub(crate) async fn lock_generation_jobs_stats_source_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<(), AppError> {
    lock_stats_source_table_in_transaction(
        transaction,
        "LOCK TABLE generation_jobs IN ROW EXCLUSIVE MODE",
    )
    .await
}

const REQUEST_STATS_WRITER_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock_shared(hashtextextended('memeloop-token-center:request-stats', 734627102948314))";
const REQUEST_STATS_REBUILD_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock(hashtextextended('memeloop-token-center:request-stats', 734627102948314))";

/// Joins the online observability-writer cohort on PostgreSQL.
///
/// Every live writer takes this shared lock before session, conversation, key-budget, settlement,
/// source-table, fact, or aggregate locks. Shared mode keeps independent requests concurrent while
/// excluding fact backfills and authoritative replacements. The completed-day rebuild
/// prepares private rollups without this gate, then joins the shared cohort and
/// publishes only version-checked deltas. SQLite serializes writers with `BEGIN IMMEDIATE`.
pub(crate) async fn lock_request_stats_writer_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<(), sqlx::Error> {
    if transaction.as_mut().backend_name() == "PostgreSQL" {
        // Keep this identity aligned with scripts/maintenance/reconcile-observability-day.sql.
        sqlx::query(REQUEST_STATS_WRITER_LOCK_SQL)
            .execute(&mut **transaction)
            .await?;
        #[cfg(test)]
        let _ = REQUEST_STATS_WRITER_QUERIES_FOR_TEST.try_with(|count| count.set(count.get() + 1));
    }
    Ok(())
}

/// Exclusively fences online stats write writers for any aggregate replacement.
///
/// Take this at the owning transaction entry, before source/fact/session/budget locks.
/// Conversation identity changes and merges can rebuild even one session; shared mode
/// cannot protect their DELETE + INSERT snapshot from concurrent incremental writers.
/// Never upgrade an already shared transaction after it has acquired other locks.
/// This global gate pauses all stats write writers until the replacement commits.
pub(crate) async fn lock_request_stats_rebuild_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<(), AppError> {
    if transaction.as_mut().backend_name() == "PostgreSQL" {
        sqlx::query(REQUEST_STATS_REBUILD_LOCK_SQL)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}

pub(crate) async fn try_lock_request_stats_writer_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<bool, AppError> {
    if transaction.as_mut().backend_name() == "PostgreSQL" {
        return Ok(sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared(hashtextextended('memeloop-token-center:request-stats', 734627102948314))")
            .fetch_one(&mut **transaction).await?);
    }
    Ok(true)
}

/// Background replacement writers yield instead of occupying a connection
/// while an online writer owns the same authoritative stats write gate.
pub(crate) async fn try_lock_request_stats_rebuild_in_transaction(
    transaction: &mut Transaction<'_, Any>,
) -> Result<bool, AppError> {
    Ok(archive_rebuild_turn(transaction, None).await?)
}

/// Only for reviewed archive replacement in a new transaction, before taking
/// any source locks. A stream of overlapping readers can starve try-locks.
/// Space queue entries exponentially so live writers are not continually fenced.
pub(crate) async fn archive_rebuild_turn(
    transaction: &mut Transaction<'_, Any>,
    reviewed_retry: Option<u64>,
) -> Result<bool, sqlx::Error> {
    if transaction.as_mut().backend_name() != "PostgreSQL" {
        return Ok(true);
    }
    if !reviewed_retry.is_some_and(u64::is_power_of_two) {
        return sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended('memeloop-token-center:request-stats', 734627102948314))")
            .fetch_one(&mut **transaction).await;
    }
    // PostgreSQL cancels the lock request itself. The caller rolls back on
    // 55P03 before retrying and revalidates the lease after admission.
    sqlx::query("SELECT set_config('lock_timeout', CASE WHEN setting::bigint BETWEEN 1 AND $1::bigint THEN setting ELSE $1::bigint::text END, true) FROM pg_settings WHERE name='lock_timeout'")
        .bind(crate::worker::WRITE_INTERVAL.as_millis() as i64)
        .execute(&mut **transaction).await?;
    sqlx::query(REQUEST_STATS_REBUILD_LOCK_SQL)
        .execute(&mut **transaction)
        .await?;
    Ok(true)
}

#[cfg(test)]
#[tokio::test]
async fn postgres_day_rebuild_replays_late_commits_and_rollback_preserves_old_rollups() {
    use crate::db::{Database, test_support::PostgresTestDatabase};

    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let isolated = PostgresTestDatabase::create(&url).await;
    let db = Database::connect_with_max(isolated.url(), 4).await.unwrap();
    db.migrate().await.unwrap();
    let script = include_str!("../../scripts/maintenance/reconcile-observability-day.sql")
        .replace(":'day'", "'2020-01-01'");
    let (prepare, publish) = script.split_at(script.find("SELECT pg_advisory_xact_lock").unwrap());
    let mut rebuild = db.pool.acquire().await.unwrap();
    let mut writer = db.pool.begin().await.unwrap();
    lock_request_stats_writer_in_transaction(&mut writer)
        .await
        .unwrap();
    let mut queued = db.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout='50ms'")
        .execute(&mut *queued)
        .await
        .unwrap();
    for retry in [None, Some(0), Some(3)] {
        assert!(!archive_rebuild_turn(&mut queued, retry).await.unwrap());
    }
    let error = archive_rebuild_turn(&mut queued, Some(1))
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55P03")
    );
    queued.rollback().await.unwrap();
    sqlx::query(
        "INSERT INTO generation_stats_facts(job_id, tenant_id, key_id, created_at, model,
         status_class, error_code, upstream_account_id, duration_ms, cost_micros, billed_units, currency)
         VALUES ('job','tenant','key',1577836800000,'image','success','','',5,11,2,'USD')",
    )
    .execute(&mut *writer)
    .await
    .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(prepare))
        .execute(&mut *rebuild)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    let mut admitted = db.pool.begin().await.unwrap();
    assert!(archive_rebuild_turn(&mut admitted, Some(2)).await.unwrap());
    admitted.rollback().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(publish))
        .execute(&mut *rebuild)
        .await
        .unwrap();

    sqlx::query("UPDATE generation_stats_facts SET cost_micros = 17 WHERE job_id = 'job'")
        .execute(&db.pool)
        .await
        .unwrap();
    for (statement, expected) in [
        (script.replace("COMMIT;", "ROLLBACK;"), 11_i64),
        (script.clone(), 17),
        (script.clone(), 17),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
            .execute(&mut *rebuild)
            .await
            .unwrap();
        for query in [
            "SELECT SUM(cost_micros)::bigint FROM generation_daily_aggregates",
            "SELECT SUM(cost_micros)::bigint FROM usage_analysis_hourly",
            "SELECT SUM(cost_micros)::bigint FROM usage_analysis_daily",
        ] {
            let actual: i64 = sqlx::query_scalar(query).fetch_one(&db.pool).await.unwrap();
            assert_eq!(actual, expected);
        }
    }
    let version_sql = "SELECT xmin::text FROM generation_daily_aggregates";
    let version: String = sqlx::query_scalar(version_sql)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(script.clone()))
        .execute(&mut *rebuild)
        .await
        .unwrap();
    let unchanged: String = sqlx::query_scalar(version_sql)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(version, unchanged);

    // One fact, but two contributions in the baseline. A concurrent second
    // fact brings the truth to two and the live bucket to three. A replay
    // that rereads live facts could see zero delta against the old baseline.
    sqlx::query(
        "UPDATE generation_daily_aggregates SET requests=2, billed_units=4, cost_micros=34",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let (before_cas, cas) = script.split_at(script.find("DO $replay$").unwrap());
    sqlx::raw_sql(sqlx::AssertSqlSafe(before_cas))
        .execute(&mut *rebuild)
        .await
        .unwrap();
    let mut online = db.pool.begin().await.unwrap();
    assert!(
        try_lock_request_stats_writer_in_transaction(&mut online)
            .await
            .unwrap()
    );
    sqlx::query(
        "INSERT INTO generation_stats_facts(job_id, tenant_id, key_id, created_at, model,
         status_class, error_code, upstream_account_id, duration_ms, cost_micros, billed_units, currency)
         SELECT 'second', tenant_id, key_id, created_at, model, status_class, error_code,
         upstream_account_id, duration_ms, cost_micros, billed_units, currency
         FROM generation_stats_facts WHERE job_id='job'",
    )
    .execute(&mut *online)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE generation_daily_aggregates SET requests=3, billed_units=6, cost_micros=51",
    )
    .execute(&mut *online)
    .await
    .unwrap();
    online.commit().await.unwrap();
    let error = sqlx::raw_sql(sqlx::AssertSqlSafe(cas))
        .execute(&mut *rebuild)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("40001")
    );
    sqlx::query("ROLLBACK")
        .execute(&mut *rebuild)
        .await
        .unwrap();
    let live: i64 = sqlx::query_scalar("SELECT requests FROM generation_daily_aggregates")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(live, 3);
    sqlx::raw_sql(sqlx::AssertSqlSafe(script.clone()))
        .execute(&mut *rebuild)
        .await
        .unwrap();
    let repaired: i64 = sqlx::query_scalar("SELECT requests FROM generation_daily_aggregates")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(repaired, 2);
    sqlx::query("DELETE FROM generation_stats_facts WHERE job_id='second'")
        .execute(&db.pool)
        .await
        .unwrap();

    for (mutation, expected) in [
        (
            "UPDATE generation_stats_facts SET cost_micros=23",
            "tenant:23",
        ),
        (
            "UPDATE generation_stats_facts SET tenant_id='moved', key_id='other'",
            "moved:23",
        ),
        ("DELETE FROM generation_stats_facts", "empty"),
    ] {
        let mut writer = db.pool.begin().await.unwrap();
        lock_request_stats_writer_in_transaction(&mut writer)
            .await
            .unwrap();
        sqlx::query(mutation).execute(&mut *writer).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(prepare))
            .execute(&mut *rebuild)
            .await
            .unwrap();
        writer.commit().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(publish))
            .execute(&mut *rebuild)
            .await
            .unwrap();
        for table in [
            "generation_daily_aggregates",
            "usage_analysis_hourly",
            "usage_analysis_daily",
        ] {
            let actual: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COALESCE(string_agg(tenant_id || ':' || cost_micros::text, ','), 'empty') FROM {table}"
            )))
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(actual, expected);
        }
    }
    drop(rebuild);
    db.pool.close().await;
    isolated.cleanup().await;
}
