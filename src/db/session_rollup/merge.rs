use super::*;
use std::sync::LazyLock;

// Run after the membership UPDATE, not as its sibling CTE: the snapshot
// must include the moved facts. The source now has no request contributions.
pub(super) async fn sync_linked(
    tx: &mut Transaction<'_, Any>,
    tenant: &str,
    key: &str,
    source: &str,
    target: &str,
) -> Result<(), AppError> {
    static SQL: LazyLock<String> = LazyLock::new(sync_sql);
    sqlx::query(sqlx::AssertSqlSafe(SQL.as_str()))
        .bind(tenant)
        .bind(key)
        .bind(target)
        .bind(source)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

const DIMENSIONS: &str =
    "model, protocol, status_class, error_code, upstream_account_id, model_route_id";
const COUNTERS: &str = "requests, input_tokens, output_tokens, cached_input_tokens,
    cache_write_tokens, generation_units, duration_count, duration_sum_ms, cost_micros";

fn qualified(alias: &str, columns: &str) -> String {
    columns
        .split(',')
        .map(|column| format!("{alias}.{}", column.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn sync_sql() -> String {
    // Presence and request counts cannot establish that an existing bucket
    // has the right counters. Derive all three shapes from one fact scan.
    let mut sql = format!(
        r#"WITH facts AS (
               SELECT created_at, created_at / 3600000 AS hour_bucket,
                      created_at / 86400000 AS day_bucket, model,
                      CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%'
                           THEN 'anthropic'
                           WHEN protocol = 'openai-image' THEN 'openai-image'
                           WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                           ELSE 'openai' END AS protocol,
                      status_class, error_code, upstream_account_id, model_route_id, currency,
                      CASE WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                           THEN input_tokens - cached_input_tokens - cache_write_tokens
                           ELSE 0 END AS input_tokens,
                      output_tokens, cached_input_tokens, cache_write_tokens,
                      generation_units, duration_ms, cost_micros
                 FROM request_stats_facts
                WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3
           ), rollups AS MATERIALIZED (
               SELECT currency, hour_bucket, day_bucket, {DIMENSIONS},
                      MAX(created_at) AS last_activity_at,
                      COUNT(*) FILTER (WHERE status_class = 'failure') AS errors,
                      COUNT(*) AS requests, SUM(input_tokens) AS input_tokens,
                      SUM(output_tokens) AS output_tokens,
                      SUM(cached_input_tokens) AS cached_input_tokens,
                      SUM(cache_write_tokens) AS cache_write_tokens,
                      SUM(generation_units) AS generation_units, COUNT(*) AS duration_count,
                      SUM(duration_ms) AS duration_sum_ms, SUM(cost_micros) AS cost_micros
                 FROM facts
                GROUP BY currency, GROUPING SETS (
                    (), (hour_bucket, {DIMENSIONS}), (day_bucket, {DIMENSIONS}))
           )"#
    );
    // created_at is non-null: only a grouping set can omit a bucket.
    let mut previous = String::from("start_merge");
    sql.push_str(", start_merge AS (SELECT 1)");
    for (name, dimensions, filter, counters) in [
        (
            "totals",
            String::new(),
            "hour_bucket IS NULL AND day_bucket IS NULL",
            format!("last_activity_at, errors, {COUNTERS}"),
        ),
        (
            "hourly",
            format!(", hour_bucket, {DIMENSIONS}"),
            "hour_bucket IS NOT NULL",
            COUNTERS.to_owned(),
        ),
        (
            "daily",
            format!(", day_bucket, {DIMENSIONS}"),
            "day_bucket IS NOT NULL",
            COUNTERS.to_owned(),
        ),
    ] {
        let keys = format!("currency{dimensions}");
        let excluded = qualified("excluded", &counters);
        let old_keys = qualified("old", &keys);
        let new_keys = qualified("e", &keys);
        // Delete only absent identities, so DELETE and UPSERT never touch
        // the same row. EXCEPT also skips locking unchanged target buckets.
        // Both operations depend on the previous table's two RETURNING
        // sets, including when that table had only deletions or only writes.
        sql.push_str(&format!(
            r#", expected_{name} AS MATERIALIZED (
                   SELECT {keys}, {counters} FROM rollups WHERE {filter}
               ), removed_{name} AS (
                   DELETE FROM session_usage_{name} old USING {previous}
                    WHERE old.tenant_id = $1 AND old.key_id = $2 AND old.session_id IN ($3, $4)
                      AND NOT EXISTS (
                          SELECT 1 FROM expected_{name} e
                           WHERE old.session_id = $3 AND ({old_keys}) = ({new_keys}))
                   RETURNING 1
               ), written_{name} AS (
                   INSERT INTO session_usage_{name} (tenant_id, key_id, session_id, {keys}, {counters})
                   SELECT $1, $2, $3, delta.* FROM (
                       SELECT * FROM expected_{name}
                       EXCEPT
                       SELECT {keys}, {counters} FROM session_usage_{name}
                        WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3
                   ) delta CROSS JOIN {previous}
                   ON CONFLICT (tenant_id, key_id, session_id, {keys})
                   DO UPDATE SET ({counters}) = ({excluded})
                   RETURNING 1
               ), finished_{name} AS MATERIALIZED (
                   SELECT (SELECT COUNT(*) FROM removed_{name}) +
                          (SELECT COUNT(*) FROM written_{name}) AS affected
               )"#,
        ));
        previous = format!("finished_{name}");
    }
    sql.push_str(&format!(" SELECT affected FROM {previous}"));
    sql
}

#[cfg(test)]
mod tests;
