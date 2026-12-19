use crate::db::DatabaseBackend;

pub(crate) enum RequestPartition {
    Unpartitioned,
    Located(i64),
    Missing,
}

/// Resolve before planning the record query. A join or scalar subquery can
/// prune at execution time, after PostgreSQL has locked every child index.
pub(crate) async fn request_partition<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Any>,
    backend: DatabaseBackend,
    request_id: &str,
) -> Result<RequestPartition, sqlx::Error> {
    if matches!(backend, DatabaseBackend::Sqlite) {
        return Ok(RequestPartition::Unpartitioned);
    }
    Ok(
        sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id = $1")
            .bind(request_id)
            .fetch_optional(executor)
            .await?
            .map_or(RequestPartition::Missing, RequestPartition::Located),
    )
}

/// Reuse the exact timestamp persisted by admission for PostgreSQL partition
/// pruning. Rebuilt owners without that fact still resolve the locator.
pub(crate) async fn request_partition_with_created_at<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Any>,
    backend: DatabaseBackend,
    request_id: &str,
    created_at: Option<i64>,
) -> Result<RequestPartition, sqlx::Error> {
    match (backend, created_at) {
        (DatabaseBackend::PostgreSql, Some(created_at)) => {
            Ok(RequestPartition::Located(created_at))
        }
        _ => request_partition(executor, backend, request_id).await,
    }
}

impl RequestPartition {
    pub(crate) fn predicate(&self) -> String {
        self.for_column("created_at")
    }

    pub(crate) fn qualified(&self) -> String {
        self.for_column("r.created_at")
    }

    fn for_column(&self, column: &str) -> String {
        match self {
            Self::Unpartitioned => String::new(),
            Self::Located(timestamp) => format!(" AND {column} = {timestamp}"),
            Self::Missing => " AND FALSE".to_owned(),
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn postgres_request_partition_limits_relation_locks_under_generic_plans() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    let mut connection = pool.acquire().await.unwrap();
    for sql in [
        "CREATE TEMP TABLE request_record_locators (id TEXT PRIMARY KEY, created_at BIGINT)",
        "INSERT INTO request_record_locators VALUES ('target', 123)",
        "CREATE TEMP TABLE request_records (id TEXT, created_at BIGINT, response_object TEXT) PARTITION BY RANGE (created_at)",
        "CREATE TEMP TABLE hot_record PARTITION OF request_records FOR VALUES FROM (100) TO (200)",
        "CREATE TEMP TABLE unrelated_record PARTITION OF request_records DEFAULT",
        "CREATE INDEX ON request_records (id)",
        "INSERT INTO request_records VALUES ('target', 123, NULL), ('target', 456, NULL)",
        "BEGIN",
        "SET LOCAL plan_cache_mode = force_generic_plan",
    ] {
        sqlx::query(sql).execute(&mut *connection).await.unwrap();
    }
    for (id, expected) in [("target", 1), ("missing", 0)] {
        let partition = request_partition(&mut *connection, DatabaseBackend::PostgreSql, id)
            .await
            .unwrap();
        let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE request_records SET response_object = $1 WHERE id = $2{}",
            partition.predicate()
        )))
        .bind("bound")
        .bind("target")
        .execute(&mut *connection)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(), expected);
        let touched: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
             WHERE l.pid = pg_backend_pid() AND c.relnamespace = pg_my_temp_schema()
               AND c.relname LIKE 'unrelated_record%'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(touched, 0);
    }
    sqlx::query("ROLLBACK")
        .execute(&mut *connection)
        .await
        .unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn cached_created_at_skips_locator_query_and_keeps_sqlite_unpartitioned() {
    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect("sqlite::memory:").await.unwrap();
    pool.close().await;

    let location =
        request_partition_with_created_at(&pool, DatabaseBackend::PostgreSql, "missing", Some(123))
            .await
            .unwrap();
    assert!(matches!(location, RequestPartition::Located(123)));
    assert_eq!(location.predicate(), " AND created_at = 123");

    let sqlite =
        request_partition_with_created_at(&pool, DatabaseBackend::Sqlite, "missing", Some(123))
            .await
            .unwrap();
    assert!(matches!(sqlite, RequestPartition::Unpartitioned));
    assert!(sqlite.predicate().is_empty());
}
