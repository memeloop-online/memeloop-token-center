use super::*;
use std::sync::LazyLock;

// Both the append fast path and a locked pre-revision snapshot use this
// projection. A reported zero and a missing cache measurement are distinct.
const CONTRIBUTION: &str = r#"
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
              FROM request_stats_facts WHERE request_id = $1) AS fact"#;

pub(in crate::db::requests) async fn snapshot(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
) -> Result<AnyRow, AppError> {
    Ok(sqlx::query(CONTRIBUTION)
        .bind(request_id)
        .fetch_one(&mut **tx)
        .await?)
}

struct Bucket {
    dimensions: &'static [&'static str],
    measures: &'static [&'static str],
    append: String,
    adjust: String,
}

impl Bucket {
    // Construct once from static schema identifiers. No row data enters SQL.
    fn new(
        table: &'static str,
        dimensions: &'static [&'static str],
        measures: &'static [&'static str],
    ) -> Self {
        let key = dimensions.join(", ");
        let columns = format!("{key}, {}", measures.join(", "));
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
        Self {
            dimensions,
            measures,
            append: format!(
                "INSERT INTO {table} ({columns})
                 SELECT {columns} FROM ({CONTRIBUTION}) AS contribution WHERE TRUE
                 ON CONFLICT ({key}) DO UPDATE SET {}",
                additions.join(", ")
            ),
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

    async fn revise(
        &'static self,
        tx: &mut Transaction<'_, Any>,
        id: &str,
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
            self.append(tx, id).await?;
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
            self.append(tx, id).await?;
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

// Always write the narrower contention domain first and the hottest key last.
static BUCKETS: LazyLock<[Bucket; 2]> = LazyLock::new(|| {
    [
        Bucket::new(
            "request_daily_aggregates",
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
        Bucket::new(
            "usage_daily_aggregates",
            &[
                "key_id",
                "day_bucket",
                "model",
                "status_class",
                "error_code",
            ],
            &["requests", "input_tokens", "output_tokens", "cost_micros"],
        ),
    ]
});

pub(in crate::db::requests) async fn apply(
    tx: &mut Transaction<'_, Any>,
    id: &str,
    previous: Option<&AnyRow>,
) -> Result<(), AppError> {
    if let Some(old) = previous {
        let new = snapshot(tx, id).await?;
        for bucket in BUCKETS.iter() {
            bucket.revise(tx, id, old, &new).await?;
        }
    } else {
        for bucket in BUCKETS.iter() {
            bucket.append(tx, id).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn revision_contract(database: &Database) {
        database.migrate().await.unwrap();
        let mut tx = database.begin_write_transaction().await.unwrap();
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
        apply(&mut tx, &id, None).await.unwrap();
        let previous = snapshot(&mut tx, &id).await.unwrap();
        sqlx::query(
            "UPDATE request_stats_facts SET input_tokens = 12, output_tokens = 4, cost_micros = 8,
             cache_known_read_tokens = 0, cache_known_input_tokens = 12 WHERE request_id = $1",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await
        .unwrap();
        apply(&mut tx, &id, Some(&previous)).await.unwrap();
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
            apply(&mut tx, &id, Some(&previous)).await.unwrap();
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
