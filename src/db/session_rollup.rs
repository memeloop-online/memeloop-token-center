use sqlx::{Any, Transaction};
use uuid::Uuid;

use super::*;

mod merge;

#[must_use]
pub(super) struct RequestSessionDelta {
    request_id: String,
    tenant_id: String,
    key_id: String,
    previous_session_id: String,
    authoritative_session_id: String,
    created_at: i64,
    model: String,
    protocol: String,
    status_class: String,
    error_code: String,
    upstream_account_id: String,
    model_route_id: String,
    currency: String,
    duration_ms: i64,
    input_tokens: i64,
    output_tokens: i64,
    cached_input_tokens: i64,
    cache_write_tokens: i64,
    generation_units: i64,
    cost_micros: i64,
}

#[cfg(test)]
pub(crate) async fn add_request_fact_to_session_rollup_in_transaction(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
    direction: i64,
) -> Result<(), sqlx::Error> {
    lock_request_stats_writer_in_transaction(tx).await?;
    add_request_fact_to_session_rollup_with_stats_gate_held(tx, request_id, direction).await
}

// The caller joined the writer cohort before taking request/financial locks.
pub(super) async fn add_request_fact_to_session_rollup_with_stats_gate_held(
    tx: &mut Transaction<'_, Any>,
    request_id: &str,
    direction: i64,
) -> Result<(), sqlx::Error> {
    use std::sync::LazyLock;
    static STATEMENTS: LazyLock<[String; 3]> =
        LazyLock::new(|| session_rollup_sql(["request_stats_facts"; 3]));
    for statement in STATEMENTS.iter() {
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .bind(request_id)
            .bind(direction)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) fn session_rollup_sql([fact, hourly, daily]: [&'static str; 3]) -> [String; 3] {
    let totals = format!(
        r#"INSERT INTO session_usage_totals (
               tenant_id, key_id, session_id, currency, last_activity_at,
               requests, errors, input_tokens, output_tokens, cached_input_tokens,
               cache_write_tokens, generation_units, duration_count,
               duration_sum_ms, cost_micros)
           SELECT tenant_id, key_id, session_id, currency, created_at, CAST($2 AS BIGINT) * (1),
                  CAST($2 AS BIGINT) * (CASE WHEN status_class = 'failure' THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                       THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                  CAST($2 AS BIGINT) * (output_tokens), CAST($2 AS BIGINT) * (cached_input_tokens), CAST($2 AS BIGINT) * (cache_write_tokens), CAST($2 AS BIGINT) * (generation_units),
                  CAST($2 AS BIGINT) * (1), CAST($2 AS BIGINT) * (duration_ms), CAST($2 AS BIGINT) * (cost_micros)
             FROM {fact} WHERE request_id = $1
           ON CONFLICT (tenant_id, key_id, session_id, currency) DO UPDATE SET
               last_activity_at = CASE
                   WHEN session_usage_totals.last_activity_at < excluded.last_activity_at
                   THEN excluded.last_activity_at ELSE session_usage_totals.last_activity_at END,
               requests = session_usage_totals.requests + excluded.requests,
               errors = session_usage_totals.errors + excluded.errors,
               input_tokens = session_usage_totals.input_tokens + excluded.input_tokens,
               output_tokens = session_usage_totals.output_tokens + excluded.output_tokens,
               cached_input_tokens = session_usage_totals.cached_input_tokens + excluded.cached_input_tokens,
               cache_write_tokens = session_usage_totals.cache_write_tokens + excluded.cache_write_tokens,
               generation_units = session_usage_totals.generation_units + excluded.generation_units,
               duration_count = session_usage_totals.duration_count + excluded.duration_count,
               duration_sum_ms = session_usage_totals.duration_sum_ms + excluded.duration_sum_ms,
               cost_micros = session_usage_totals.cost_micros + excluded.cost_micros"#,
    );
    let bucket = |table: &str, bucket_column: &str, divisor: i64, source: &str| {
        format!(
            r#"INSERT INTO {table} (
                   tenant_id, key_id, session_id, {bucket_column}, model, protocol,
                   status_class, error_code, upstream_account_id, model_route_id,
                   currency, requests, input_tokens, output_tokens, cached_input_tokens,
                   cache_write_tokens, generation_units, duration_count,
                   duration_sum_ms, cost_micros)
               SELECT tenant_id, key_id, session_id, created_at / {divisor}, model,
                      CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%'
                           THEN 'anthropic' WHEN protocol = 'openai-image' THEN 'openai-image'
                           WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                           ELSE 'openai' END,
                      status_class, error_code, upstream_account_id, model_route_id,
                      currency, CAST($2 AS BIGINT) * (1),
                      CAST($2 AS BIGINT) * (CASE WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                           THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                      CAST($2 AS BIGINT) * (output_tokens), CAST($2 AS BIGINT) * (cached_input_tokens), CAST($2 AS BIGINT) * (cache_write_tokens), CAST($2 AS BIGINT) * (generation_units),
                      CAST($2 AS BIGINT) * (1), CAST($2 AS BIGINT) * (duration_ms), CAST($2 AS BIGINT) * (cost_micros)
                 FROM {source} WHERE request_id = $1
               ON CONFLICT (
                   tenant_id, key_id, session_id, {bucket_column}, model, protocol,
                   status_class, error_code, upstream_account_id, model_route_id, currency)
               DO UPDATE SET
                   requests = {table}.requests + excluded.requests,
                   input_tokens = {table}.input_tokens + excluded.input_tokens,
                   output_tokens = {table}.output_tokens + excluded.output_tokens,
                   cached_input_tokens = {table}.cached_input_tokens + excluded.cached_input_tokens,
                   cache_write_tokens = {table}.cache_write_tokens + excluded.cache_write_tokens,
                   generation_units = {table}.generation_units + excluded.generation_units,
                   duration_count = {table}.duration_count + excluded.duration_count,
                   duration_sum_ms = {table}.duration_sum_ms + excluded.duration_sum_ms,
                   cost_micros = {table}.cost_micros + excluded.cost_micros"#,
        )
    };
    [
        totals,
        bucket("session_usage_hourly", "hour_bucket", 3_600_000, hourly),
        bucket("session_usage_daily", "day_bucket", 86_400_000, daily),
    ]
}

#[must_use]
pub(crate) enum SessionProjection {
    Complete,
    RequiresRebuild,
}

// The transaction owner holds the stats gate before changing membership.
// Preserve SQLSTATE through the entire delta (including savepoint recovery).
// Only the transaction owner can confirm rollback and authorize a retry.
pub(crate) async fn reclassify_request_session_in_transaction(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
    allow_rebuild: bool,
) -> Result<SessionProjection, sqlx::Error> {
    let Some(delta) = move_request_membership_with_stats_gate_held(tx, request_id).await? else {
        return Ok(SessionProjection::Complete);
    };
    apply_session_delta_in_transaction(tx, delta, allow_rebuild).await
}

/// The caller must apply the returned delta in this same transaction.
/// History needs the new fact membership, but not the aggregate rows.
pub(super) async fn move_request_membership_with_stats_gate_held(
    tx: &mut Transaction<'_, Any>,
    request_id: Uuid,
) -> Result<Option<RequestSessionDelta>, sqlx::Error> {
    let request_id = request_id.to_string();
    let row = sqlx::query(
        r#"SELECT fact.tenant_id, fact.key_id, fact.session_id, fact.created_at,
                  fact.model, fact.protocol, fact.status_class, fact.error_code,
                  fact.upstream_account_id, fact.model_route_id, fact.currency,
                  fact.duration_ms, fact.input_tokens, fact.output_tokens,
                  fact.cached_input_tokens, fact.cache_write_tokens, fact.generation_units,
                  fact.cost_micros,
                  COALESCE(record.conversation_cluster_id,
                           terminal.session_id,
                           'unlinked:' || fact.key_id) AS authoritative_session_id
             FROM request_stats_facts fact
             LEFT JOIN request_records record
               ON record.id = fact.request_id AND record.created_at = fact.created_at
             LEFT JOIN terminal_projection_outbox terminal
               ON terminal.request_id = fact.request_id AND terminal.created_at = fact.created_at
            WHERE fact.request_id = $1"#,
    )
    .bind(&request_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        // Observation-before-finish is normal. The fact insert will use the
        // authoritative request_records cluster later in the same transaction.
        return Ok(None);
    };
    let delta = RequestSessionDelta {
        request_id,
        tenant_id: row.try_get("tenant_id")?,
        key_id: row.try_get("key_id")?,
        previous_session_id: row.try_get("session_id")?,
        authoritative_session_id: row.try_get("authoritative_session_id")?,
        created_at: row.try_get("created_at")?,
        model: row.try_get("model")?,
        protocol: row.try_get("protocol")?,
        status_class: row.try_get("status_class")?,
        error_code: row.try_get("error_code")?,
        upstream_account_id: row.try_get("upstream_account_id")?,
        model_route_id: row.try_get("model_route_id")?,
        currency: row.try_get("currency")?,
        duration_ms: row.try_get("duration_ms")?,
        input_tokens: {
            let input_tokens: i64 = row.try_get("input_tokens")?;
            let cached_input_tokens: i64 = row.try_get("cached_input_tokens")?;
            let cache_write_tokens: i64 = row.try_get("cache_write_tokens")?;
            input_tokens.saturating_sub(cached_input_tokens.saturating_add(cache_write_tokens))
        },
        output_tokens: row.try_get("output_tokens")?,
        cached_input_tokens: row.try_get("cached_input_tokens")?,
        cache_write_tokens: row.try_get("cache_write_tokens")?,
        generation_units: row.try_get("generation_units")?,
        cost_micros: row.try_get("cost_micros")?,
    };
    if delta.previous_session_id == delta.authoritative_session_id {
        return Ok(None);
    }

    // The conditional update is the membership CAS. PostgreSQL waits on the
    // fact row; SQLite serializes writers. A concurrent/replayed mover therefore
    // cannot rebuild or add the stats write twice.
    let moved = sqlx::query(
        "UPDATE request_stats_facts SET session_id = $1 WHERE request_id = $2 AND session_id = $3",
    )
    .bind(&delta.authoritative_session_id)
    .bind(&delta.request_id)
    .bind(&delta.previous_session_id)
    .execute(&mut **tx)
    .await?;
    Ok((moved.rows_affected() == 1).then_some(delta))
}

pub(super) async fn apply_session_delta_in_transaction(
    tx: &mut Transaction<'_, Any>,
    delta: RequestSessionDelta,
    allow_rebuild: bool,
) -> Result<SessionProjection, sqlx::Error> {
    // Both directions of a move visit sessions in the same order. Within
    // each session every writer takes totals, hourly and then daily. A failed
    // shared subtraction requires rollback of the entire move, including a
    // destination increment performed before the subtraction savepoint.
    // The caller acquired the writer gate before the membership CAS.
    let destination_first = delta.authoritative_session_id < delta.previous_session_id;
    if destination_first {
        add_request_fact_to_session_rollup_with_stats_gate_held(tx, &delta.request_id, 1).await?;
    }
    if !delta.previous_session_id.is_empty()
        && let SessionProjection::RequiresRebuild =
            remove_request_fact_from_session_rollup_in_transaction(tx, &delta, allow_rebuild)
                .await?
    {
        return Ok(SessionProjection::RequiresRebuild);
    }
    if !destination_first {
        add_request_fact_to_session_rollup_with_stats_gate_held(tx, &delta.request_id, 1).await?;
    }
    Ok(SessionProjection::Complete)
}

pub(crate) async fn merge_request_session_rollup_in_transaction(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_id: &str,
    source_session_id: &str,
    target_session_id: &str,
) -> Result<(), AppError> {
    lock_request_stats_writer_in_transaction(tx).await?;
    if source_session_id == target_session_id {
        return Ok(());
    }
    let moved = sqlx::query(
        "UPDATE request_stats_facts SET session_id = $1 WHERE tenant_id = $2 AND key_id = $3 AND session_id = $4",
    )
    .bind(target_session_id)
    .bind(tenant_id)
    .bind(key_id)
    .bind(source_session_id)
    .execute(&mut **tx)
    .await?;
    // No request membership changed. Generation membership is always unlinked
    // and is not moved by this operation, so neither session needs replacement.
    if moved.rows_affected() == 0 {
        return Ok(());
    }
    // The owning reconciliation transaction already holds the exclusive
    // stats gate. Only linked groups are entirely defined by request facts.
    if tx.as_mut().backend_name() == "PostgreSQL"
        && !source_session_id.starts_with("unlinked:")
        && !target_session_id.starts_with("unlinked:")
    {
        return merge::sync_linked(tx, tenant_id, key_id, source_session_id, target_session_id)
            .await;
    }
    rebuild_request_session_rollup_with_stats_gate_held(tx, tenant_id, key_id, source_session_id)
        .await?;
    rebuild_request_session_rollup_with_stats_gate_held(tx, tenant_id, key_id, target_session_id)
        .await?;
    Ok(())
}

async fn remove_request_fact_from_session_rollup_in_transaction(
    tx: &mut Transaction<'_, Any>,
    delta: &RequestSessionDelta,
    allow_rebuild: bool,
) -> Result<SessionProjection, sqlx::Error> {
    // Unlinked sessions contain request and generation contributions. Subtract only
    // this request's CAS-owned delta; generation rows and buckets remain unchanged.
    sqlx::query("SAVEPOINT session_usage_delta")
        .execute(&mut **tx)
        .await?;
    let error_delta = i64::from(delta.status_class == "failure");
    let totals: Option<(i64, i64)> = sqlx::query_as(
        r#"UPDATE session_usage_totals SET
               requests = requests - 1,
               errors = errors - $1,
               input_tokens = input_tokens - $2,
               output_tokens = output_tokens - $3,
               cached_input_tokens = cached_input_tokens - $4,
               cache_write_tokens = cache_write_tokens - $5,
               generation_units = generation_units - $6,
               duration_count = duration_count - 1,
               duration_sum_ms = duration_sum_ms - $7,
               cost_micros = cost_micros - $8
           WHERE tenant_id = $9 AND key_id = $10 AND session_id = $11 AND currency = $12
             AND requests >= 1 AND errors >= $1 AND input_tokens >= $2
             AND output_tokens >= $3 AND cached_input_tokens >= $4
             AND cache_write_tokens >= $5 AND generation_units >= $6
             AND duration_count >= 1 AND duration_sum_ms >= $7 AND cost_micros >= $8
           RETURNING requests, last_activity_at"#,
    )
    .bind(error_delta)
    .bind(delta.input_tokens)
    .bind(delta.output_tokens)
    .bind(delta.cached_input_tokens)
    .bind(delta.cache_write_tokens)
    .bind(delta.generation_units)
    .bind(delta.duration_ms)
    .bind(delta.cost_micros)
    .bind(&delta.tenant_id)
    .bind(&delta.key_id)
    .bind(&delta.previous_session_id)
    .bind(&delta.currency)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((remaining, last_activity_at)) = totals else {
        return rollback_session_delta_and_rebuild(tx, delta, allow_rebuild).await;
    };
    if remaining == 0 {
        sqlx::query(
            "DELETE FROM session_usage_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3 AND currency = $4 AND requests = 0",
        )
        .bind(&delta.tenant_id)
        .bind(&delta.key_id)
        .bind(&delta.previous_session_id)
        .bind(&delta.currency)
        .execute(&mut **tx)
        .await?;
    } else if last_activity_at == delta.created_at {
        let next_activity: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(created_at) FROM (
                 SELECT MAX(created_at) AS created_at FROM request_stats_facts
                  WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3 AND currency = $4
                 UNION ALL
                 SELECT MAX(created_at) AS created_at FROM generation_stats_facts
                  WHERE tenant_id = $1 AND key_id = $2 AND $3 = 'unlinked:' || key_id AND currency = $4
             ) activity",
        )
        .bind(&delta.tenant_id)
        .bind(&delta.key_id)
        .bind(&delta.previous_session_id)
        .bind(&delta.currency)
        .fetch_one(&mut **tx)
        .await?;
        let Some(next_activity) = next_activity else {
            return rollback_session_delta_and_rebuild(tx, delta, allow_rebuild).await;
        };
        sqlx::query(
            "UPDATE session_usage_totals SET last_activity_at = $1
              WHERE tenant_id = $2 AND key_id = $3 AND session_id = $4 AND currency = $5",
        )
        .bind(next_activity)
        .bind(&delta.tenant_id)
        .bind(&delta.key_id)
        .bind(&delta.previous_session_id)
        .bind(&delta.currency)
        .execute(&mut **tx)
        .await?;
    }

    let canonical_protocol = canonical_session_protocol(&delta.protocol);
    for (table, bucket_column, divisor) in [
        ("session_usage_hourly", "hour_bucket", 3_600_000_i64),
        ("session_usage_daily", "day_bucket", 86_400_000_i64),
    ] {
        let statement = format!(
            r#"UPDATE {table} SET
                   requests = requests - 1,
                   input_tokens = input_tokens - $1,
                   output_tokens = output_tokens - $2,
                   cached_input_tokens = cached_input_tokens - $3,
                   cache_write_tokens = cache_write_tokens - $4,
                   generation_units = generation_units - $5,
                   duration_count = duration_count - 1,
                   duration_sum_ms = duration_sum_ms - $6,
                   cost_micros = cost_micros - $7
               WHERE tenant_id = $8 AND key_id = $9 AND session_id = $10
                 AND {bucket_column} = $11 AND model = $12 AND protocol = $13
                 AND status_class = $14 AND error_code = $15
                 AND upstream_account_id = $16 AND model_route_id = $17
                 AND currency = $18 AND requests >= 1 AND input_tokens >= $1
                 AND output_tokens >= $2 AND cached_input_tokens >= $3
                 AND cache_write_tokens >= $4 AND generation_units >= $5
                 AND duration_count >= 1 AND duration_sum_ms >= $6 AND cost_micros >= $7
               RETURNING requests"#,
        );
        let remaining: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
            .bind(delta.input_tokens)
            .bind(delta.output_tokens)
            .bind(delta.cached_input_tokens)
            .bind(delta.cache_write_tokens)
            .bind(delta.generation_units)
            .bind(delta.duration_ms)
            .bind(delta.cost_micros)
            .bind(&delta.tenant_id)
            .bind(&delta.key_id)
            .bind(&delta.previous_session_id)
            .bind(delta.created_at / divisor)
            .bind(&delta.model)
            .bind(canonical_protocol)
            .bind(&delta.status_class)
            .bind(&delta.error_code)
            .bind(&delta.upstream_account_id)
            .bind(&delta.model_route_id)
            .bind(&delta.currency)
            .fetch_optional(&mut **tx)
            .await?;
        let Some(remaining) = remaining else {
            return rollback_session_delta_and_rebuild(tx, delta, allow_rebuild).await;
        };
        if remaining != 0 {
            continue;
        }
        let delete = format!(
            "DELETE FROM {table} WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3 AND {bucket_column} = $4 AND model = $5 AND protocol = $6 AND status_class = $7 AND error_code = $8 AND upstream_account_id = $9 AND model_route_id = $10 AND currency = $11 AND requests = 0"
        );
        sqlx::query(sqlx::AssertSqlSafe(delete))
            .bind(&delta.tenant_id)
            .bind(&delta.key_id)
            .bind(&delta.previous_session_id)
            .bind(delta.created_at / divisor)
            .bind(&delta.model)
            .bind(canonical_protocol)
            .bind(&delta.status_class)
            .bind(&delta.error_code)
            .bind(&delta.upstream_account_id)
            .bind(&delta.model_route_id)
            .bind(&delta.currency)
            .execute(&mut **tx)
            .await?;
    }
    sqlx::query("RELEASE SAVEPOINT session_usage_delta")
        .execute(&mut **tx)
        .await?;
    Ok(SessionProjection::Complete)
}

async fn rollback_session_delta_and_rebuild(
    tx: &mut Transaction<'_, Any>,
    delta: &RequestSessionDelta,
    allow_rebuild: bool,
) -> Result<SessionProjection, sqlx::Error> {
    // Keep the earlier membership CAS, but release every aggregate lock and
    // partial subtraction before restarting at totals.
    sqlx::query("ROLLBACK TO SAVEPOINT session_usage_delta")
        .execute(&mut **tx)
        .await?;
    if !allow_rebuild {
        // Never promote a shared writer. The owner rolls back the entire
        // transaction, including the membership CAS, before retrying.
        return Ok(SessionProjection::RequiresRebuild);
    }
    rebuild_request_session_rollup_in_transaction(
        tx,
        &delta.tenant_id,
        &delta.key_id,
        &delta.previous_session_id,
    )
    .await?;
    sqlx::query("RELEASE SAVEPOINT session_usage_delta")
        .execute(&mut **tx)
        .await?;
    Ok(SessionProjection::Complete)
}

fn canonical_session_protocol(protocol: &str) -> &str {
    if protocol == "anthropic" || protocol.starts_with("anthropic-") {
        "anthropic"
    } else if protocol == "openai-image" {
        "openai-image"
    } else if protocol == "audio-transcription" {
        "audio-transcription"
    } else {
        "openai"
    }
}

pub(crate) async fn rebuild_request_session_rollup_in_transaction(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_id: &str,
    session_id: &str,
) -> Result<(), sqlx::Error> {
    lock_request_stats_writer_in_transaction(tx).await?;
    rebuild_request_session_rollup_with_stats_gate_held(tx, tenant_id, key_id, session_id).await
}

async fn rebuild_request_session_rollup_with_stats_gate_held(
    tx: &mut Transaction<'_, Any>,
    tenant_id: &str,
    key_id: &str,
    session_id: &str,
) -> Result<(), sqlx::Error> {
    // Finish each aggregate table before acquiring locks in the next one.
    // Deleting all tables first inverts this order when totals are reinserted.
    sqlx::query(
        "DELETE FROM session_usage_totals WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3",
    )
    .bind(tenant_id)
    .bind(key_id)
    .bind(session_id)
    .execute(&mut **tx)
    .await?;

    sqlx::query(
        r#"INSERT INTO session_usage_totals (
               tenant_id, key_id, session_id, currency, last_activity_at,
               requests, errors, input_tokens, output_tokens, cached_input_tokens,
               cache_write_tokens, generation_units, duration_count,
               duration_sum_ms, cost_micros)
           SELECT tenant_id, key_id, session_id, currency, MAX(created_at), COUNT(*),
                  SUM(CASE WHEN status_class = 'failure' THEN 1 ELSE 0 END),
                  SUM(CASE
                          WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                          THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                  SUM(output_tokens), SUM(cached_input_tokens), SUM(cache_write_tokens),
                  SUM(generation_units), COUNT(*), SUM(duration_ms), SUM(cost_micros)
             FROM request_stats_facts
            WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3
            GROUP BY tenant_id, key_id, session_id, currency"#,
    )
    .bind(tenant_id)
    .bind(key_id)
    .bind(session_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        r#"INSERT INTO session_usage_totals (
               tenant_id, key_id, session_id, currency, last_activity_at,
               requests, errors, input_tokens, output_tokens, cached_input_tokens,
               cache_write_tokens, generation_units, duration_count,
               duration_sum_ms, cost_micros)
           SELECT tenant_id, key_id, 'unlinked:' || key_id, currency,
                  MAX(created_at), COUNT(*),
                  SUM(CASE WHEN status_class = 'failure' THEN 1 ELSE 0 END),
                  0, 0, 0, 0, SUM(billed_units), COUNT(*), SUM(duration_ms),
                  SUM(cost_micros)
             FROM generation_stats_facts
            WHERE tenant_id = $1 AND key_id = $2
              AND $3 = 'unlinked:' || key_id
            GROUP BY tenant_id, key_id, currency
           ON CONFLICT (tenant_id, key_id, session_id, currency) DO UPDATE SET
               last_activity_at = CASE
                   WHEN session_usage_totals.last_activity_at < excluded.last_activity_at
                   THEN excluded.last_activity_at ELSE session_usage_totals.last_activity_at END,
               requests = session_usage_totals.requests + excluded.requests,
               errors = session_usage_totals.errors + excluded.errors,
               generation_units = session_usage_totals.generation_units + excluded.generation_units,
               duration_count = session_usage_totals.duration_count + excluded.duration_count,
               duration_sum_ms = session_usage_totals.duration_sum_ms + excluded.duration_sum_ms,
               cost_micros = session_usage_totals.cost_micros + excluded.cost_micros"#,
    )
    .bind(tenant_id)
    .bind(key_id)
    .bind(session_id)
    .execute(&mut **tx)
    .await?;
    for (table, bucket_column, divisor) in [
        ("session_usage_hourly", "hour_bucket", 3_600_000_i64),
        ("session_usage_daily", "day_bucket", 86_400_000_i64),
    ] {
        let delete =
            format!("DELETE FROM {table} WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3");
        sqlx::query(sqlx::AssertSqlSafe(delete))
            .bind(tenant_id)
            .bind(key_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
        let statement = format!(
            r#"INSERT INTO {table} (
                   tenant_id, key_id, session_id, {bucket_column}, model, protocol,
                   status_class, error_code, upstream_account_id, model_route_id,
                   currency, requests, input_tokens, output_tokens, cached_input_tokens,
                   cache_write_tokens, generation_units, duration_count,
                   duration_sum_ms, cost_micros)
               SELECT tenant_id, key_id, session_id, created_at / {divisor}, model,
                      CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%'
                           THEN 'anthropic'
                           WHEN protocol = 'openai-image' THEN 'openai-image'
                           WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                           ELSE 'openai' END,
                      status_class, error_code, upstream_account_id, model_route_id,
                      currency, COUNT(*),
                      SUM(CASE
                              WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                              THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                      SUM(output_tokens), SUM(cached_input_tokens), SUM(cache_write_tokens),
                      SUM(generation_units), COUNT(*), SUM(duration_ms), SUM(cost_micros)
                 FROM request_stats_facts
                WHERE tenant_id = $1 AND key_id = $2 AND session_id = $3
                GROUP BY tenant_id, key_id, session_id, created_at / {divisor}, model,
                      CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%'
                           THEN 'anthropic'
                           WHEN protocol = 'openai-image' THEN 'openai-image'
                           WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                           ELSE 'openai' END,
                      status_class, error_code, upstream_account_id, model_route_id,
                      currency"#
        );
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(tenant_id)
            .bind(key_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
        let generation_statement = format!(
            r#"INSERT INTO {table} (
                   tenant_id, key_id, session_id, {bucket_column}, model, protocol,
                   status_class, error_code, upstream_account_id, model_route_id,
                   currency, requests, input_tokens, output_tokens, cached_input_tokens,
                   cache_write_tokens, generation_units, duration_count,
                   duration_sum_ms, cost_micros)
               SELECT tenant_id, key_id, 'unlinked:' || key_id,
                      created_at / {divisor}, model, 'generation', status_class,
                      error_code, upstream_account_id, model_route_id, currency,
                      COUNT(*), 0, 0, 0, 0, SUM(billed_units), COUNT(*),
                      SUM(duration_ms), SUM(cost_micros)
                 FROM generation_stats_facts
                WHERE tenant_id = $1 AND key_id = $2
                  AND $3 = 'unlinked:' || key_id
                GROUP BY tenant_id, key_id, created_at / {divisor}, model,
                         status_class, error_code, upstream_account_id,
                         model_route_id, currency"#,
        );
        sqlx::query(sqlx::AssertSqlSafe(generation_statement))
            .bind(tenant_id)
            .bind(key_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod lock_order_tests;
