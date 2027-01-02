use uuid::Uuid;

use super::super::*;

pub(super) mod daily;

/// A lease-owned metered settlement awaiting its read-model fields.
///
/// The settlement itself has already committed. Projectors receive only the
/// durable reservation identity, so they cannot alter the charged amount or
/// the original request dimensions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MeteredUsageWriteTask {
    pub reservation_id: Uuid,
}

const METERED_USAGE_WRITE_LEASE_MILLIS: i64 = 5 * 60 * 1_000;

impl Database {
    /// Claims a bounded set of unprojected metered settlements.
    ///
    /// PostgreSQL claimers use row locks with `SKIP LOCKED`. SQLite's immediate
    /// write transaction serializes the same selector. A worker crash leaves a
    /// lease that expires into another exactly-once fields attempt.
    pub async fn claim_metered_usage_write_tasks(
        &self,
        lease_owner: Uuid,
        limit: i64,
    ) -> Result<Vec<MeteredUsageWriteTask>, AppError> {
        let now = unix_millis();
        let expires_at = now.saturating_add(METERED_USAGE_WRITE_LEASE_MILLIS);
        let mut transaction = self.begin_write_transaction().await?;
        // Keep both ranges of metered_usage_projection_claim_idx independently
        // seekable. The gap contains terminal-owned rows, not work for this
        // consumer. Lock before limiting so other consumers can skip our rows.
        let lock = match self.backend {
            DatabaseBackend::PostgreSql => "FOR UPDATE SKIP LOCKED",
            DatabaseBackend::Sqlite => "", // Serialized by BEGIN IMMEDIATE.
        };
        let statement = format!(
            "UPDATE metered_usage_projection_outbox
             SET lease_owner = $1, lease_expires_at = $2, attempts = attempts + 1
             WHERE reservation_id IN (
                 WITH expired AS MATERIALIZED (
                     SELECT reservation_id, created_at FROM metered_usage_projection_outbox
                     WHERE projected_at IS NULL AND lease_expires_at <= $3
                     ORDER BY created_at, reservation_id LIMIT $4 {lock}
                 ), fresh AS MATERIALIZED (
                     SELECT reservation_id, created_at FROM metered_usage_projection_outbox
                     WHERE projected_at IS NULL AND lease_expires_at IS NULL
                     ORDER BY projected_at, lease_expires_at, created_at, reservation_id
                     LIMIT $4 {lock}
                 )
                 SELECT reservation_id FROM (
                     SELECT * FROM fresh UNION ALL SELECT * FROM expired
                 ) candidates ORDER BY created_at, reservation_id LIMIT $4
             ) RETURNING reservation_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(lease_owner.to_string())
            .bind(expires_at)
            .bind(now)
            .bind(limit)
            .fetch_all(&mut *transaction)
            .await?;
        transaction.commit().await?;
        rows.into_iter()
            .map(|row| {
                Ok(MeteredUsageWriteTask {
                    reservation_id: parse_uuid(row.try_get("reservation_id")?)?,
                })
            })
            .collect()
    }

    /// Projects one claimed settlement and acknowledges its outbox row in the
    /// same transaction. It advances the account lifetime-usage state and the
    /// append-style usage read models; balances, prepaid key-budget state, and
    /// admission windows are never touched by this path.
    pub async fn apply_claimed_metered_usage_task(
        &self,
        lease_owner: Uuid,
        reservation_id: Uuid,
    ) -> Result<bool, AppError> {
        let reservation_id = reservation_id.to_string();
        let mut transaction = self.begin_write_transaction().await?;
        lock_request_stats_writer_in_transaction(&mut transaction).await?;
        let now = unix_millis();
        let select = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT account_id, key_id, actual_micros FROM metered_usage_projection_outbox WHERE reservation_id = $1 AND projected_at IS NULL AND lease_owner = $2 AND lease_expires_at >= $3 FOR UPDATE"
            }
            DatabaseBackend::Sqlite => {
                "SELECT account_id, key_id, actual_micros FROM metered_usage_projection_outbox WHERE reservation_id = $1 AND projected_at IS NULL AND lease_owner = $2 AND lease_expires_at >= $3"
            }
        };
        let task = sqlx::query(select)
            .bind(&reservation_id)
            .bind(lease_owner.to_string())
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await?;
        let Some(task) = task else {
            transaction.commit().await?;
            return Ok(false);
        };
        let account_id: String = task.try_get("account_id")?;
        let key_id: String = task.try_get("key_id")?;
        let actual_micros: i64 = task.try_get("actual_micros")?;

        // Verify the immutable settlement source before acknowledging it. A
        // corrupt or partially repaired row remains pending for investigation
        // instead of being silently discarded.
        let source_matches: i64 = sqlx::query(
            "SELECT COUNT(*) AS matched_rows FROM usage_reservations WHERE id = $1 AND account_id = $2 AND key_id = $3 AND actual_micros = $4 AND status = 'settled' AND enforcement_mode = 'metered_unlimited'",
        )
        .bind(&reservation_id)
        .bind(&account_id)
        .bind(&key_id)
        .bind(actual_micros)
        .fetch_one(&mut *transaction)
        .await?
        .try_get("matched_rows")?;
        if source_matches != 1 {
            return Err(AppError::Conflict(
                "metered usage update source no longer matches its settlement".into(),
            ));
        }
        super::super::billing::apply_account_usage_in_transaction(
            &mut transaction,
            &account_id,
            actual_micros,
            now,
        )
        .await?;

        // Token requests have exactly one request fact. Asynchronous generation
        // jobs have no request row and already own their generation fields,
        // so they only need the durable acknowledgement below.
        let request_ids = sqlx::query(
            "SELECT id FROM request_records WHERE reservation_id = $1 AND key_id = $2 AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox terminal WHERE terminal.reservation_id = $1) ORDER BY id ASC LIMIT 2",
        )
        .bind(&reservation_id)
        .bind(&key_id)
        .fetch_all(&mut *transaction)
        .await?;
        if request_ids.len() > 1 {
            return Err(AppError::Conflict(
                "metered settlement is attached to more than one request".into(),
            ));
        }
        if let Some(row) = request_ids.into_iter().next() {
            let request_id: String = row.try_get("id")?;
            let fact = sqlx::query(
                "SELECT fact.cost_micros, record.status_code, record.error_code, record.usage_basis FROM request_stats_facts fact JOIN request_records record ON record.id = fact.request_id AND record.created_at = fact.created_at WHERE fact.request_id = $1",
            )
            .bind(&request_id)
            .fetch_optional(&mut *transaction)
            .await?;
            let Some(fact) = fact else {
                return Err(AppError::Conflict(
                    "metered request fact is missing or does not match its settlement".into(),
                ));
            };
            let error_code: Option<String> = fact.try_get("error_code")?;
            let usage_basis: Option<String> = fact.try_get("usage_basis")?;
            let expected_fact_cost = super::super::effective_cost::effective_displayed_cost_micros(
                actual_micros,
                fact.try_get("status_code")?,
                error_code.as_deref(),
                usage_basis.as_deref(),
            );
            if fact.try_get::<i64, _>("cost_micros")? != expected_fact_cost {
                return Err(AppError::Conflict(
                    "metered request fact is missing or does not match its settlement".into(),
                ));
            }
            // conversation archive reclassifies its fact and builds the
            // session rollups atomically. Avoid adding the same fact here when
            // that durable task exists: separate worker processes may claim
            // the two outboxes in either order.
            let deferred_conversation: i64 = sqlx::query(
                "SELECT COUNT(*) AS queued FROM conversation_projection_outbox WHERE request_id = $1",
            )
            .bind(&request_id)
            .fetch_one(&mut *transaction)
            .await?
            .try_get("queued")?;
            daily::apply(&mut transaction, &request_id).await?;
            write_metered_request_fact_in_transaction(
                &mut transaction,
                &request_id,
                deferred_conversation == 0,
                1,
            )
            .await?;
        }

        let acknowledged = sqlx::query(
            "UPDATE metered_usage_projection_outbox SET projected_at = $1, lease_owner = NULL, lease_expires_at = NULL WHERE reservation_id = $2 AND projected_at IS NULL AND lease_owner = $3",
        )
        .bind(now)
        .bind(&reservation_id)
        .bind(lease_owner.to_string())
        .execute(&mut *transaction)
        .await?;
        if acknowledged.rows_affected() != 1 {
            return Err(AppError::Conflict(
                "metered usage update lease ownership changed".into(),
            ));
        }
        transaction.commit().await?;
        Ok(true)
    }
}

// Both outbox writers acquire the stats gate before locking their receipts.
// Do not round-trip for that same gate again while holding the daily rows.
pub(super) async fn write_metered_request_fact_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    project_session_rollups: bool,
    direction: i64,
) -> Result<(), AppError> {
    let audio = update_metered_request_analysis_in_transaction(
        transaction,
        request_id,
        project_session_rollups,
        direction,
    )
    .await?;
    // The daily upsert preserves audio-transcription in its conflict key.
    // Use the actual fact (including during reversal), not the incoming receipt.
    if !audio {
        return Ok(());
    }
    for (table, bucket_column, divisor) in [
        (
            "generation_usage_dimensions_hourly",
            "hour_bucket",
            3_600_000_i64,
        ),
        (
            "generation_usage_dimensions_daily",
            "day_bucket",
            86_400_000_i64,
        ),
    ] {
        let statement = format!(
            r#"INSERT INTO {table} (
                   tenant_id, key_id, {bucket_column}, model, status_class, error_code,
                   upstream_account_id, model_route_id, modality, billing_unit,
                   currency, units)
               SELECT tenant_id, key_id, created_at / {divisor}, model, status_class,
                      error_code, upstream_account_id, model_route_id, 'audio', billing_unit,
                      currency, CAST($2 AS BIGINT) * (generation_units)
                 FROM request_stats_facts
                WHERE request_id = $1 AND protocol = 'audio-transcription'
               ON CONFLICT (
                   tenant_id, key_id, {bucket_column}, model, status_class, error_code,
                   upstream_account_id, model_route_id, modality, billing_unit, currency)
               DO UPDATE SET units = {table}.units + excluded.units"#,
        );
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(request_id)
            .bind(direction)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}

async fn update_metered_request_analysis_in_transaction(
    transaction: &mut Transaction<'_, Any>,
    request_id: &str,
    project_session_rollups: bool,
    direction: i64,
) -> Result<bool, AppError> {
    use std::sync::LazyLock;
    let statement = if transaction.as_mut().backend_name() == "PostgreSQL" {
        static WITH_SESSION: LazyLock<String> = LazyLock::new(|| postgres_analysis_sql(true));
        static ANALYSIS_ONLY: LazyLock<String> = LazyLock::new(|| postgres_analysis_sql(false));
        if project_session_rollups {
            WITH_SESSION.as_str()
        } else {
            ANALYSIS_ONLY.as_str()
        }
    } else {
        if project_session_rollups {
            super::super::session_rollup::add_request_fact_to_session_rollup_with_stats_gate_held(
                transaction,
                request_id,
                direction,
            )
            .await?;
        }
        static HOURLY: LazyLock<String> = LazyLock::new(|| {
            analysis_sql(
                "usage_analysis_hourly",
                "hour_bucket",
                3_600_000,
                "request_stats_facts",
            )
        });
        static DAILY: LazyLock<String> = LazyLock::new(|| {
            analysis_sql(
                "usage_analysis_daily",
                "day_bucket",
                86_400_000,
                "request_stats_facts",
            )
        });
        sqlx::query(sqlx::AssertSqlSafe(HOURLY.as_str()))
            .bind(request_id)
            .bind(direction)
            .execute(&mut **transaction)
            .await?;
        DAILY.as_str()
    };
    let protocol: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
        .bind(request_id)
        .bind(direction)
        .fetch_optional(&mut **transaction)
        .await?;
    Ok(protocol.as_deref() == Some("audio-transcription"))
}

fn postgres_analysis_sql(project_session_rollups: bool) -> String {
    // Consume each prior RETURNING row to preserve the lock order for both
    // addition and reversal: session totals/hour/day, then analysis hour/day.
    let (session, source) = if project_session_rollups {
        let [totals, hour, day] = super::super::session_rollup::session_rollup_sql([
            "fact",
            "fact CROSS JOIN session_totals",
            "fact CROSS JOIN session_hour",
        ]);
        (
            format!(
                "session_totals AS ({totals} RETURNING 1 AS written),
                 session_hour AS ({hour} RETURNING 1 AS written),
                 session_day AS ({day} RETURNING 1 AS written),"
            ),
            "fact CROSS JOIN session_day",
        )
    } else {
        (String::new(), "fact")
    };
    let hourly = analysis_sql("usage_analysis_hourly", "hour_bucket", 3_600_000, source);
    let daily = analysis_sql(
        "usage_analysis_daily",
        "day_bucket",
        86_400_000,
        "fact CROSS JOIN hourly AS done(written_protocol)",
    );
    format!(
        "WITH fact AS MATERIALIZED (SELECT * FROM request_stats_facts WHERE request_id=$1),
              {session} hourly AS ({hourly}) {daily}"
    )
}

fn analysis_sql(table: &str, bucket_column: &str, divisor: i64, source: &str) -> String {
    format!(
        r#"INSERT INTO {table} (
               tenant_id, key_id, {bucket_column}, source_kind, model, protocol, status_class,
               error_code, upstream_account_id, model_route_id, service_tier, currency,
               requests, input_tokens, output_tokens, cached_input_tokens,
               cache_write_tokens, generation_units, duration_count, duration_sum_ms,
               duration_bucket_0, duration_bucket_1, duration_bucket_2, duration_bucket_3,
               duration_bucket_4, duration_bucket_5, duration_bucket_6, duration_bucket_7,
               duration_bucket_8, duration_bucket_9, duration_bucket_10,
               duration_bucket_11, cost_micros)
           SELECT tenant_id, key_id, created_at / {divisor},
                  CASE WHEN protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END,
                  model,
                  CASE WHEN protocol = 'anthropic' OR protocol LIKE 'anthropic-%'
                       THEN 'anthropic' WHEN protocol = 'openai-image' THEN 'openai-image'
                       WHEN protocol = 'audio-transcription' THEN 'audio-transcription'
                       ELSE 'openai' END,
                  status_class, error_code, upstream_account_id, model_route_id,
                  service_tier, currency, CAST($2 AS BIGINT) * (1),
                  CAST($2 AS BIGINT) * (CASE WHEN input_tokens >= cached_input_tokens + cache_write_tokens
                       THEN input_tokens - cached_input_tokens - cache_write_tokens ELSE 0 END),
                  CAST($2 AS BIGINT) * (output_tokens), CAST($2 AS BIGINT) * (cached_input_tokens), CAST($2 AS BIGINT) * (cache_write_tokens), CAST($2 AS BIGINT) * (generation_units),
                  CAST($2 AS BIGINT) * (1), CAST($2 AS BIGINT) * (duration_ms),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms <= 10 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 10 AND duration_ms <= 50 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 50 AND duration_ms <= 100 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 100 AND duration_ms <= 250 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 250 AND duration_ms <= 500 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 500 AND duration_ms <= 1000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 1000 AND duration_ms <= 2500 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 2500 AND duration_ms <= 5000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 5000 AND duration_ms <= 10000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 10000 AND duration_ms <= 30000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 30000 AND duration_ms <= 60000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (CASE WHEN duration_ms > 60000 THEN 1 ELSE 0 END),
                  CAST($2 AS BIGINT) * (cost_micros)
             FROM {source} WHERE request_id = $1
           ON CONFLICT (tenant_id, key_id, {bucket_column}, source_kind, model, protocol,
                        status_class, error_code, upstream_account_id, model_route_id,
                        service_tier, currency)
           DO UPDATE SET requests = {table}.requests + excluded.requests,
               input_tokens = {table}.input_tokens + excluded.input_tokens,
               output_tokens = {table}.output_tokens + excluded.output_tokens,
               cached_input_tokens = {table}.cached_input_tokens + excluded.cached_input_tokens,
               cache_write_tokens = {table}.cache_write_tokens + excluded.cache_write_tokens,
               generation_units = {table}.generation_units + excluded.generation_units,
               duration_count = {table}.duration_count + excluded.duration_count,
               duration_sum_ms = {table}.duration_sum_ms + excluded.duration_sum_ms,
               duration_bucket_0 = {table}.duration_bucket_0 + excluded.duration_bucket_0,
               duration_bucket_1 = {table}.duration_bucket_1 + excluded.duration_bucket_1,
               duration_bucket_2 = {table}.duration_bucket_2 + excluded.duration_bucket_2,
               duration_bucket_3 = {table}.duration_bucket_3 + excluded.duration_bucket_3,
               duration_bucket_4 = {table}.duration_bucket_4 + excluded.duration_bucket_4,
               duration_bucket_5 = {table}.duration_bucket_5 + excluded.duration_bucket_5,
               duration_bucket_6 = {table}.duration_bucket_6 + excluded.duration_bucket_6,
               duration_bucket_7 = {table}.duration_bucket_7 + excluded.duration_bucket_7,
               duration_bucket_8 = {table}.duration_bucket_8 + excluded.duration_bucket_8,
               duration_bucket_9 = {table}.duration_bucket_9 + excluded.duration_bucket_9,
               duration_bucket_10 = {table}.duration_bucket_10 + excluded.duration_bucket_10,
               duration_bucket_11 = {table}.duration_bucket_11 + excluded.duration_bucket_11,
               cost_micros = {table}.cost_micros + excluded.cost_micros
           RETURNING protocol"#,
    )
}
