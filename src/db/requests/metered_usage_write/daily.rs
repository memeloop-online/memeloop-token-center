use super::*;
use std::sync::LazyLock;

// Both the append fast path and a locked pre-revision snapshot use this
// projection. A reported zero and a missing cache measurement are distinct.
fn contribution(source: &str) -> String {
    format!(
        r#"
    SELECT tenant_id, key_id, created_at / 86400000 AS day_bucket, model, protocol,
           status_class, error_code, upstream_account_id, model_route_id, service_tier, currency,
           CAST(1 AS BIGINT) AS requests,
           CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE input_tokens END AS input_tokens,
           CASE WHEN protocol = 'audio-transcription' THEN 0 ELSE output_tokens END AS output_tokens,
           cost_micros, cached_input_tokens, cache_write_tokens,
           CASE WHEN eligible THEN cache_known_read_tokens ELSE 0 END AS cache_known_read_tokens,
           CASE WHEN eligible THEN cache_known_input_tokens ELSE 0 END AS cache_known_input_tokens,
           CAST(CASE WHEN eligible THEN 1 ELSE 0 END AS BIGINT) AS cache_eligible_requests,
           CAST(CASE WHEN eligible THEN 0 ELSE 1 END AS BIGINT) AS cache_unknown_requests,
           COALESCE(cache_known_read_tokens, 0) AS cache_reported_read_tokens,
           CAST(CASE WHEN cache_known_read_tokens IS NULL THEN 0 ELSE 1 END AS BIGINT) AS cache_reported_requests,
           CAST(1 AS BIGINT) AS duration_count, duration_ms AS duration_sum_ms
      FROM (SELECT *, cache_known_read_tokens IS NOT NULL AND cache_known_input_tokens IS NOT NULL AS eligible
              FROM {source} WHERE request_id = $1) AS fact"#
    )
}

static CONTRIBUTION: LazyLock<String> = LazyLock::new(|| contribution("request_stats_facts"));

async fn snapshot(tx: &mut Transaction<'_, Any>, request_id: &str) -> Result<AnyRow, AppError> {
    Ok(sqlx::query(sqlx::AssertSqlSafe(CONTRIBUTION.as_str()))
        .bind(request_id)
        .fetch_one(&mut **tx)
        .await?)
}

struct Bucket {
    dimensions: &'static [&'static str],
    measures: &'static [&'static str],
    append: String,
    append_shared: String,
    insert_snapshot: String,
    adjust: String,
}

impl Bucket {
    // Construct once from static schema identifiers. No row data enters SQL.
    fn new(
        table: &'static str,
        shared_source: &'static str,
        dimensions: &'static [&'static str],
        measures: &'static [&'static str],
    ) -> Self {
        let key = dimensions.join(", ");
        let columns = format!("{key}, {}", measures.join(", "));
        let values = (1..=dimensions.len() + measures.len())
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut additions = Vec::new();
        let mut adjustments = Vec::new();
        for (index, &measure) in measures.iter().enumerate() {
            let base = if measure == "cache_unknown_requests" {
                format!("COALESCE({table}.cache_unknown_requests, {table}.requests)")
            } else {
                format!("{table}.{measure}")
            };
            additions.push(format!("{measure} = {base} + excluded.{measure}"));
            adjustments.push(format!("{measure} = {base} + ${}", index + 1));
        }
        let predicate = dimensions
            .iter()
            .enumerate()
            .map(|(i, name)| format!("{name} = ${}", measures.len() + i + 1))
            .collect::<Vec<_>>()
            .join(" AND ");
        let append = |source: &str| {
            format!(
                "INSERT INTO {table} ({columns})
                 SELECT {columns} FROM {source} WHERE TRUE
                 ON CONFLICT ({key}) DO UPDATE SET {}",
                additions.join(", ")
            )
        };
        Self {
            dimensions,
            measures,
            insert_snapshot: format!(
                "INSERT INTO {table} ({columns}) VALUES ({values})
                 ON CONFLICT ({key}) DO UPDATE SET {}",
                additions.join(", ")
            ),
            append: append(&format!("({}) AS contribution", CONTRIBUTION.as_str())),
            append_shared: append(shared_source),
            adjust: format!(
                "UPDATE {table} SET {} WHERE {predicate}",
                adjustments.join(", ")
            ),
        }
    }

    async fn append(
        &'static self,
        tx: &mut Transaction<'_, Any>,
        id: &str,
    ) -> Result<(), AppError> {
        let result = sqlx::query(sqlx::AssertSqlSafe(self.append.as_str()))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        require_one(result.rows_affected())
    }

    async fn insert_snapshot(
        &'static self,
        tx: &mut Transaction<'_, Any>,
        new: &AnyRow,
    ) -> Result<(), AppError> {
        let mut query = sqlx::query(sqlx::AssertSqlSafe(self.insert_snapshot.as_str()));
        for &column in self.dimensions {
            query = if column == "day_bucket" {
                query.bind(new.try_get::<i64, _>(column)?)
            } else {
                query.bind(new.try_get::<String, _>(column)?)
            };
        }
        for &column in self.measures {
            query = query.bind(new.try_get::<i64, _>(column)?);
        }
        require_one(query.execute(&mut **tx).await?.rows_affected())
    }

    async fn revise(
        &'static self,
        tx: &mut Transaction<'_, Any>,
        old: &AnyRow,
        new: &AnyRow,
    ) -> Result<(), AppError> {
        use std::cmp::Ordering;
        let mut order = Ordering::Equal;
        for &column in self.dimensions {
            order = if column == "day_bucket" {
                old.try_get::<i64, _>(column)?.cmp(&new.try_get(column)?)
            } else {
                old.try_get::<String, _>(column)?.cmp(&new.try_get(column)?)
            };
            if order != Ordering::Equal {
                break;
            }
        }
        // Acquire distinct rows in deterministic key order even on inverse
        // moves. Negative deltas must UPDATE, not INSERT ... ON CONFLICT:
        // non-negative cache checks apply to the proposed insert first.
        if order == Ordering::Greater {
            self.insert_snapshot(tx, new).await?;
        }
        let mut update = sqlx::query(sqlx::AssertSqlSafe(self.adjust.as_str()));
        for &column in self.measures {
            let next: i64 = if order == Ordering::Equal {
                new.try_get(column)?
            } else {
                0
            };
            let delta = next
                .checked_sub(old.try_get(column)?)
                .ok_or_else(|| AppError::Conflict("daily contribution overflow".into()))?;
            update = update.bind(delta);
        }
        for &column in self.dimensions {
            update = if column == "day_bucket" {
                update.bind(old.try_get::<i64, _>(column)?)
            } else {
                update.bind(old.try_get::<String, _>(column)?)
            };
        }
        require_one(update.execute(&mut **tx).await?.rows_affected())?;
        if order == Ordering::Less {
            self.insert_snapshot(tx, new).await?;
        }
        Ok(())
    }
}

fn require_one(rows: u64) -> Result<(), AppError> {
    if rows != 1 {
        return Err(AppError::Conflict(
            "terminal replacement aggregate is missing".into(),
        ));
    }
    Ok(())
}

// Rolling upgrades must preserve usage -> request -> session -> analysis.
static BUCKETS: LazyLock<[Bucket; 2]> = LazyLock::new(|| {
    [
        Bucket::new(
            "usage_daily_aggregates",
            "contribution",
            &[
                "key_id",
                "day_bucket",
                "model",
                "status_class",
                "error_code",
            ],
            &["requests", "input_tokens", "output_tokens", "cost_micros"],
        ),
        Bucket::new(
            "request_daily_aggregates",
            "contribution CROSS JOIN usage_written",
            &[
                "tenant_id",
                "key_id",
                "day_bucket",
                "model",
                "protocol",
                "status_class",
                "error_code",
                "upstream_account_id",
                "model_route_id",
                "service_tier",
                "currency",
            ],
            &[
                "requests",
                "input_tokens",
                "output_tokens",
                "cost_micros",
                "cached_input_tokens",
                "cache_write_tokens",
                "cache_known_read_tokens",
                "cache_known_input_tokens",
                "cache_eligible_requests",
                "cache_unknown_requests",
                "cache_reported_read_tokens",
                "cache_reported_requests",
                "duration_count",
                "duration_sum_ms",
            ],
        ),
    ]
});

fn postgres_append_steps(projection: &str) -> (String, &'static str) {
    let [usage, request] = &*BUCKETS;
    (
        format!(
            "contribution AS MATERIALIZED ({projection}),
             usage_written AS ({} RETURNING 1 AS written)",
            usage.append_shared
        ),
        request.append_shared.as_str(),
    )
}

pub(in crate::db::requests) async fn append_terminal(
    tx: &mut Transaction<'_, Any>,
    id: &str,
) -> Result<(), AppError> {
    if tx.as_mut().backend_name() != "PostgreSQL" {
        apply(tx, id).await?;
        return super::write_metered_request_fact_in_transaction(tx, id, true, 1).await;
    }
    // The inserted fact is already fenced by this transaction. Chain the
    // existing upserts through RETURNING, including the day -> session edge.
    // Count the request bucket independently of the final protocol result.
    static APPEND: LazyLock<String> = LazyLock::new(|| {
        let (days, request) = postgres_append_steps(&contribution("fact"));
        let (analysis, last) =
            super::postgres_analysis_steps(Some("fact CROSS JOIN request_written"));
        format!(
            "WITH fact AS MATERIALIZED (SELECT * FROM request_stats_facts WHERE request_id=$1),
                  {days}, request_written AS ({request} RETURNING 1 AS written),
                  {analysis}, analyzed AS ({last})
             SELECT (SELECT COUNT(*) FROM request_written), (SELECT protocol FROM analyzed)"
        )
    });
    let (written, protocol): (i64, Option<String>) =
        sqlx::query_as(sqlx::AssertSqlSafe(APPEND.as_str()))
            .bind(id)
            .bind(1_i64)
            .fetch_one(&mut **tx)
            .await?;
    require_one(written as u64)?;
    if protocol.as_deref() == Some("audio-transcription") {
        super::write_audio_dimensions(tx, id, 1).await?;
    }
    Ok(())
}

pub(in crate::db::requests) async fn apply(
    tx: &mut Transaction<'_, Any>,
    id: &str,
) -> Result<(), AppError> {
    if tx.as_mut().backend_name() == "PostgreSQL" {
        // Consume usage_written before locking the request bucket. A missing
        // fact or suppressed usage write also leaves the final row count zero.
        static APPEND: LazyLock<String> = LazyLock::new(|| {
            let (steps, request) = postgres_append_steps(CONTRIBUTION.as_str());
            format!("WITH {steps} {request}")
        });
        let result = sqlx::query(sqlx::AssertSqlSafe(APPEND.as_str()))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        return require_one(result.rows_affected());
    }
    for bucket in BUCKETS.iter() {
        bucket.append(tx, id).await?;
    }
    Ok(())
}

pub(in crate::db::requests) async fn replace_unknown(
    tx: &mut Transaction<'_, Any>,
    id: &str,
) -> Result<(), AppError> {
    // Read the locked old fact and the same candidate used by the fact UPSERT.
    // Its conflict arm retains the original time, model and protocol.
    static PREVIEW: LazyLock<String> = LazyLock::new(|| {
        let source = format!("(SELECT f.tenant_id, f.key_id, f.created_at, f.model, f.protocol,
            f.currency, t.status_class, t.error_code, t.upstream_account_id, t.model_route_id,
            t.service_tier, t.input_tokens, t.output_tokens, t.cost_micros, t.cached_input_tokens,
            t.cache_write_tokens, t.cache_known_read_tokens, t.cache_known_input_tokens, t.duration_ms,
            f.request_id FROM request_stats_facts f JOIN ({}) t ON t.request_id = f.request_id) AS replacement",
            super::super::terminal_stats_write::TERMINAL_FACT_SELECT);
        contribution(&source)
    });
    let old = snapshot(tx, id).await?;
    let new = sqlx::query(sqlx::AssertSqlSafe(PREVIEW.as_str()))
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
    revise(tx, &old, &new).await
}

async fn revise(tx: &mut Transaction<'_, Any>, old: &AnyRow, new: &AnyRow) -> Result<(), AppError> {
    for bucket in BUCKETS.iter() {
        bucket.revise(tx, old, new).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn terminal_append_contract(tx: &mut Transaction<'_, Any>) {
        for protocol in ["openai", "audio-transcription"] {
            let key = Uuid::now_v7().to_string();
            assert!(matches!(
                append_terminal(tx, &key).await,
                Err(AppError::Conflict(_))
            ));
            for n in 1..=2 {
                let id = Uuid::now_v7().to_string();
                sqlx::query(
                    "INSERT INTO request_stats_facts (request_id, tenant_id, key_id, session_id,
                        created_at, model, protocol, status_class, error_code, upstream_account_id,
                        model_route_id, duration_ms, input_tokens, cached_input_tokens, cache_write_tokens,
                        output_tokens, currency, cost_micros, generation_units)
                     VALUES ($1,$2,$2,$2,0,'daily',$3,'success','','','',10,12,3,2,4,'USD',8,7)",
                )
                .bind(&id)
                .bind(&key)
                .bind(protocol)
                .execute(&mut **tx)
                .await
                .unwrap();
                if n == 1 {
                    // A cursor-busy retry rewinds every bucket, not the fact.
                    sqlx::query("SAVEPOINT before_rollups")
                        .execute(&mut **tx)
                        .await
                        .unwrap();
                    append_terminal(tx, &id).await.unwrap();
                    sqlx::query("ROLLBACK TO SAVEPOINT before_rollups")
                        .execute(&mut **tx)
                        .await
                        .unwrap();
                    sqlx::query("RELEASE SAVEPOINT before_rollups")
                        .execute(&mut **tx)
                        .await
                        .unwrap();
                }
                append_terminal(tx, &id).await.unwrap();
            }
            let audio = protocol == "audio-transcription";
            for table in [
                "usage_daily_aggregates",
                "request_daily_aggregates",
                "session_usage_totals",
                "session_usage_hourly",
                "session_usage_daily",
                "usage_analysis_hourly",
                "usage_analysis_daily",
            ] {
                let rows: Vec<(i64, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT requests, input_tokens, cost_micros FROM {table} WHERE key_id=$1"
                )))
                .bind(&key)
                .fetch_all(&mut **tx)
                .await
                .unwrap();
                let input = if table.ends_with("_aggregates") {
                    if audio { 0 } else { 24 }
                } else {
                    14
                };
                assert_eq!(rows, [(2, input, 16)], "{protocol} {table}");
            }
            for table in [
                "generation_usage_dimensions_hourly",
                "generation_usage_dimensions_daily",
            ] {
                let units: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT units FROM {table} WHERE key_id=$1"
                )))
                .bind(&key)
                .fetch_all(&mut **tx)
                .await
                .unwrap();
                assert_eq!(units, if audio { vec![14] } else { vec![] }, "{table}");
            }
        }
    }

    async fn revision_contract(database: &Database) {
        database.migrate().await.unwrap();
        let mut tx = database.begin_write_transaction().await.unwrap();
        terminal_append_contract(&mut tx).await;
        let id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO request_stats_facts (request_id, tenant_id, key_id, created_at, model,
                protocol, status_class, error_code, upstream_account_id, model_route_id,
                duration_ms, input_tokens, output_tokens, cost_micros)
             VALUES ($1, $1, $1, 0, 'daily', 'openai', 'failure', 'unknown', '', '', 10, 0, 0, 0)",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await
        .unwrap();
        apply(&mut tx, &id).await.unwrap();
        let previous = snapshot(&mut tx, &id).await.unwrap();
        sqlx::query(
            "UPDATE request_stats_facts SET input_tokens = 12, output_tokens = 4, cost_micros = 8,
             cache_known_read_tokens = 0, cache_known_input_tokens = 12 WHERE request_id = $1",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await
        .unwrap();
        let new = snapshot(&mut tx, &id).await.unwrap();
        revise(&mut tx, &previous, &new).await.unwrap();
        let counters: (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT requests, cache_unknown_requests, cache_eligible_requests,
                    cache_reported_requests, cost_micros FROM request_daily_aggregates WHERE key_id = $1",
        ).bind(&id).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(counters, (1, 0, 1, 1, 8));

        for error in ["another", "unknown"] {
            let previous = snapshot(&mut tx, &id).await.unwrap();
            sqlx::query("UPDATE request_stats_facts SET error_code = $1 WHERE request_id = $2")
                .bind(error)
                .bind(&id)
                .execute(&mut *tx)
                .await
                .unwrap();
            let new = snapshot(&mut tx, &id).await.unwrap();
            revise(&mut tx, &previous, &new).await.unwrap();
            for table in ["request_daily_aggregates", "usage_daily_aggregates"] {
                let rows: Vec<(String, i64, i64, i64, i64)> =
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT error_code, requests, input_tokens, output_tokens, cost_micros
                     FROM {table} WHERE key_id = $1 ORDER BY requests DESC"
                    )))
                    .bind(&id)
                    .fetch_all(&mut *tx)
                    .await
                    .unwrap();
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0], (error.to_owned(), 1, 12, 4, 8));
                assert_eq!(
                    rows[1],
                    (
                        if error == "unknown" {
                            "another"
                        } else {
                            "unknown"
                        }
                        .to_owned(),
                        0,
                        0,
                        0,
                        0
                    )
                );
            }
        }
        // Exercise INSERT and conflict-update RETURNING for both directions.
        for (protocol, sessions, direction, expected) in [
            ("openai", false, 1_i64, None),
            ("openai", false, -1, None),
            ("audio-transcription", false, 1, Some(7_i64)),
            ("audio-transcription", false, -1, Some(0)),
            ("audio-transcription", true, 1, Some(7)),
            ("audio-transcription", true, -1, Some(0)),
        ] {
            sqlx::query(
                "UPDATE request_stats_facts SET protocol = $1, generation_units = 7 WHERE request_id = $2",
            )
            .bind(protocol)
            .bind(&id)
            .execute(&mut *tx)
            .await
            .unwrap();
            super::super::write_metered_request_fact_in_transaction(
                &mut tx, &id, sessions, direction,
            )
            .await
            .unwrap();
            let rollups: Vec<(i64, i64, i64)> = sqlx::query_as(
                "SELECT requests, input_tokens, cost_micros FROM session_usage_totals WHERE key_id = $1
                 UNION ALL SELECT requests, input_tokens, cost_micros FROM session_usage_hourly WHERE key_id = $1
                 UNION ALL SELECT requests, input_tokens, cost_micros FROM session_usage_daily WHERE key_id = $1
                 UNION ALL SELECT requests, input_tokens, cost_micros FROM usage_analysis_hourly WHERE key_id = $1 AND protocol = $2
                 UNION ALL SELECT requests, input_tokens, cost_micros FROM usage_analysis_daily WHERE key_id = $1 AND protocol = $2",
            )
            .bind(&id)
            .bind(protocol)
            .fetch_all(&mut *tx)
            .await
            .unwrap();
            let row = if direction == 1 {
                (1_i64, 12_i64, 8_i64)
            } else {
                (0, 0, 0)
            };
            assert_eq!(rollups, vec![row; if sessions { 5 } else { 2 }]);
            for table in [
                "generation_usage_dimensions_hourly",
                "generation_usage_dimensions_daily",
            ] {
                let units: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT units FROM {table} WHERE key_id = $1"
                )))
                .bind(&id)
                .fetch_optional(&mut *tx)
                .await
                .unwrap();
                assert_eq!(units, expected);
            }
        }
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_daily_revision_contract() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("daily.db").display()
        ))
        .await
        .unwrap();
        revision_contract(&database).await;
    }

    #[tokio::test]
    async fn postgres_daily_revision_contract() {
        let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
            return;
        };
        let database = Database::connect(&url).await.unwrap();
        revision_contract(&database).await;
    }
}
