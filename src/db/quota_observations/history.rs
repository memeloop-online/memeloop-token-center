use super::*;
use crate::upstream_quota::observations::RoutingQuotaWindow;
use serde_json::{Value, json};

#[derive(serde::Serialize, serde::Deserialize)]
struct FirstObservation {
    observed_at: i64,
    remaining_fraction: f64,
    weekly: Vec<WeeklyBalance>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct WeeklyBalance {
    id: String,
    reset_at: i64,
    remaining_fraction: f64,
}

#[derive(serde::Deserialize)]
struct HistoryEvidence {
    #[serde(flatten)]
    latest: RoutingQuotaObservation,
    #[serde(default)]
    first_observation: Value,
}

// Relative countdowns jitter between samples and cannot identify a cycle.
pub(super) fn cycles(
    sample: &RoutingQuotaObservation,
) -> impl Iterator<Item = (&RoutingQuotaWindow, i64, i64, f64)> {
    sample.windows.iter().filter_map(|window| {
        let remaining = window.remaining_fraction?;
        if !(0.0..=1.0).contains(&remaining) {
            return None;
        }
        let reset = window.reset_at?;
        let start = reset.checked_sub(window.period_seconds?.checked_mul(1000)?)?;
        (!window.reset_is_estimated && (start..reset).contains(&sample.observed_at))
            .then_some((window, start, reset, remaining))
    })
}

pub(super) async fn record(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    tenant: Uuid,
    sample: &RoutingQuotaObservation,
) -> Result<(), AppError> {
    let evidence =
        serde_json::to_string(sample).map_err(|_| AppError::internal("quota_history_serialize"))?;
    // Keep the latest sample at the root for existing readers. A legacy row's
    // first accepted sample is unknown, not its last reading before upgrade.
    let (initial, refresh) = if tx.as_mut().backend_name() == "PostgreSQL" {
        (
            "jsonb_set($7::text::jsonb, '{first_observation}', $8::text::jsonb)::text",
            "jsonb_set($7::text::jsonb, '{first_observation}',
                COALESCE(upstream_quota_history.observation_json::jsonb->'first_observation', 'null'::jsonb))::text",
        )
    } else {
        (
            "json_set($7, '$.first_observation', json($8))",
            "json_set($7, '$.first_observation',
                json_extract(upstream_quota_history.observation_json, '$.first_observation'))",
        )
    };
    let statement = format!(
        "INSERT INTO upstream_quota_history
            (tenant_id,upstream_account_id,reset_at,window_id,window_start,observed_at,observation_json)
            VALUES ($1,$2,$3,$4,$5,$6,{initial})
            ON CONFLICT(tenant_id,upstream_account_id,reset_at,window_id) DO UPDATE SET
              window_start=excluded.window_start,observed_at=excluded.observed_at,
              observation_json={refresh}
            WHERE upstream_quota_history.observed_at < excluded.observed_at"
    );
    let mut first = FirstObservation {
        observed_at: sample.observed_at,
        remaining_fraction: 0.0,
        weekly: cycles(sample)
            .filter(|(w, ..)| w.period_seconds == Some(604_800))
            .map(|(w, _, reset_at, remaining_fraction)| WeeklyBalance {
                id: w.id.clone(),
                reset_at,
                remaining_fraction,
            })
            .collect(),
    };
    for (window, start, reset, remaining) in cycles(sample) {
        first.remaining_fraction = remaining;
        let initial = serde_json::to_string(&first)
            .map_err(|_| AppError::internal("quota_history_serialize"))?;
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .bind(tenant.to_string())
            .bind(sample.account_id.to_string())
            .bind(reset)
            .bind(&window.id)
            .bind(start)
            .bind(sample.observed_at)
            .bind(&evidence)
            .bind(initial)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

impl Database {
    pub(super) fn supports_quota_history(&self) -> bool {
        self.schema_track
            .get()
            .is_some_and(|track| track.linear_generation() >= 178)
    }

    pub(crate) async fn quota_history(
        &self,
        tenant: &str,
        accounts: &[Uuid],
        from: i64,
        to: i64,
    ) -> Result<Vec<Value>, AppError> {
        if !self.supports_quota_history() {
            return Err(AppError::internal("quota_history_migration_required"));
        }
        let ids = match self.backend {
            DatabaseBackend::PostgreSql => "SELECT jsonb_array_elements_text(CAST($1 AS jsonb))",
            DatabaseBackend::Sqlite => "SELECT value FROM json_each($1)",
        };
        // Use the indexed hourly totals even for short provider windows.
        // Only the two partial hours need facts. Different windows may overlap;
        // costs belong to each interval separately, never sum across windows.
        // Match usage_analysis: request facts also contain audio transcription
        // tagged as generation. source_kind alone cannot select the fact table.
        // Look beyond this page, including the open week. An overlapping week
        // (even one ending earlier) takes precedence over a later adjacent one.
        // Only compare reported intervals: adjacency isn't proof of a reset.
        let statement = format!(
            "WITH cycles AS (
            SELECT h.*, (h.window_start+3599999)/3600000 AS first_hour,
                   h.reset_at/3600000 AS end_hour,
                   CASE WHEN h.reset_at-h.window_start=604800000 THEN (
                       SELECT n.window_start FROM upstream_quota_history n
                       WHERE n.tenant_id=h.tenant_id AND n.upstream_account_id=h.upstream_account_id
                         AND n.window_id=h.window_id AND n.reset_at>h.window_start
                         AND n.reset_at<>h.reset_at AND n.reset_at-n.window_start=604800000
                       ORDER BY n.reset_at LIMIT 1
                   ) END AS neighbor_start
            FROM upstream_quota_history h JOIN tenants t ON t.id=h.tenant_id
            WHERE h.upstream_account_id IN ({ids}) AND t.external_id=$2
              AND h.reset_at >= $3 AND h.reset_at < $4 AND h.reset_at <= $5
        ), edges AS (
            SELECT tenant_id,upstream_account_id,reset_at,window_id,window_start AS lo,
                   CASE WHEN first_hour < end_hour THEN first_hour*3600000 ELSE reset_at END AS hi
            FROM cycles
            WHERE window_start <> first_hour*3600000 OR first_hour >= end_hour
            UNION ALL
            SELECT tenant_id,upstream_account_id,reset_at,window_id,end_hour*3600000,reset_at
            FROM cycles WHERE first_hour < end_hour AND end_hour*3600000 < reset_at
        ), activity AS (
            SELECT h.upstream_account_id,h.reset_at,h.window_id,a.model,a.currency,a.requests,a.cost_micros
            FROM cycles h JOIN usage_analysis_hourly a ON a.tenant_id=h.tenant_id
              AND a.upstream_account_id=h.upstream_account_id AND a.upstream_account_id <> ''
              AND a.source_kind IN ('request','generation')
              AND a.hour_bucket >= h.first_hour AND a.hour_bucket < h.end_hour
            UNION ALL
            SELECT h.upstream_account_id,h.reset_at,h.window_id,f.model,f.currency,1,f.cost_micros
            FROM edges h JOIN request_stats_facts f ON f.tenant_id=h.tenant_id
              AND f.upstream_account_id=h.upstream_account_id AND f.upstream_account_id <> ''
              AND f.created_at >= h.lo AND f.created_at < h.hi
            UNION ALL
            SELECT h.upstream_account_id,h.reset_at,h.window_id,f.model,f.currency,1,f.cost_micros
            FROM edges h JOIN generation_stats_facts f ON f.tenant_id=h.tenant_id
              AND f.upstream_account_id=h.upstream_account_id AND f.upstream_account_id <> ''
              AND f.created_at >= h.lo AND f.created_at < h.hi
        ), costs AS (
            SELECT upstream_account_id,reset_at,window_id,model,currency,
                   CAST(SUM(requests) AS BIGINT) AS requests,CAST(SUM(cost_micros) AS BIGINT) AS amount
            FROM activity GROUP BY upstream_account_id,reset_at,window_id,model,currency
        )
        SELECT h.*,c.model,c.currency,c.requests,c.amount FROM cycles h LEFT JOIN costs c
          USING(upstream_account_id,reset_at,window_id)
        ORDER BY h.reset_at DESC,h.upstream_account_id,h.window_id,c.model,c.currency"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(
                serde_json::to_string(accounts)
                    .map_err(|_| AppError::internal("quota_history_ids"))?,
            )
            .bind(tenant)
            .bind(from)
            .bind(to)
            .bind(unix_millis())
            .fetch_all(&self.pool)
            .await?;
        let mut results: Vec<Value> = Vec::new();
        let mut previous = None;
        let mut costs = Vec::new();
        for row in rows {
            let key = (
                row.try_get::<String, _>("upstream_account_id")?,
                row.try_get::<i64, _>("reset_at")?,
                row.try_get::<String, _>("window_id")?,
            );
            if previous.as_ref() != Some(&key) {
                if let Some(item) = results.last_mut() {
                    item["costs"] = Value::Array(std::mem::take(&mut costs));
                }
                let HistoryEvidence {
                    latest: sample,
                    first_observation,
                } = serde_json::from_str(&row.try_get::<String, _>("observation_json")?)
                    .map_err(|_| AppError::internal("quota_history_evidence"))?;
                // Optional evidence must never invalidate the last usable reading
                // or expose an older writer's full routing snapshot.
                let (window, start, _, _) = cycles(&sample)
                    .find(|(w, _, reset, _)| w.id == key.2 && *reset == key.1)
                    .ok_or_else(|| AppError::internal("quota_history_window"))?;
                let first = serde_json::from_value::<FirstObservation>(first_observation)
                    .ok()
                    .filter(|first| {
                        (start..=sample.observed_at).contains(&first.observed_at)
                            && (0.0..=1.0).contains(&first.remaining_fraction)
                            && first.weekly.iter().all(|w| {
                                (0.0..=1.0).contains(&w.remaining_fraction)
                                    && (1..=604_800_000)
                                        .contains(&w.reset_at.saturating_sub(first.observed_at))
                            })
                    });
                let weekly: Vec<_> = cycles(&sample)
                    .map(|(window, ..)| window)
                    .filter(|w| w.period_seconds == Some(604_800))
                    .collect();
                let discontinuity = match row.try_get::<Option<i64>, _>("neighbor_start")? {
                    Some(start) if start < key.1 => Some("overlap"),
                    Some(start) if start > key.1 => Some("gap"),
                    _ => None,
                };
                results.push(json!({"upstream_account_id":key.0,"window_id":key.2,
                    "period_seconds":window.period_seconds,"reset_at":key.1,
                    "observed_at":sample.observed_at,"remaining_fraction":window.remaining_fraction,
                    "weekly_discontinuity":discontinuity,
                    "first_observation":first,"weekly":weekly}));
                previous = Some(key);
            }
            if let Some(amount) = row.try_get::<Option<i64>, _>("amount")? {
                costs.push(json!({"model":row.try_get::<String,_>("model")?,
                    "requests":row.try_get::<i64,_>("requests")?,
                    "currency":row.try_get::<String,_>("currency")?,"cost_micros":amount}));
            }
        }
        if let Some(item) = results.last_mut() {
            item["costs"] = Value::Array(costs);
        }
        Ok(results)
    }
}
