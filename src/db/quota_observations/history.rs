use super::*;
use serde_json::{Value, json};

// One winning observation per supplier reset, including all simultaneous windows.
// Relative countdowns jitter between samples and cannot identify a cycle.
pub(super) async fn record(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    tenant: Uuid,
    sample: &RoutingQuotaObservation,
) -> Result<(), AppError> {
    let evidence =
        serde_json::to_string(sample).map_err(|_| AppError::internal("quota_history_serialize"))?;
    for window in &sample.windows {
        let (Some(reset), Some(seconds)) = (window.reset_at, window.period_seconds) else {
            continue;
        };
        let Some(start) = seconds
            .checked_mul(1000)
            .and_then(|ms| reset.checked_sub(ms))
        else {
            continue;
        };
        if window.reset_is_estimated || !(start..reset).contains(&sample.observed_at) {
            continue;
        }
        sqlx::query("INSERT INTO codex_quota_history
            (tenant_id,upstream_account_id,reset_at,window_id,window_start,observed_at,observation_json)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT(tenant_id,upstream_account_id,reset_at,window_id) DO UPDATE SET
              window_start=excluded.window_start,observed_at=excluded.observed_at,
              observation_json=excluded.observation_json
            WHERE codex_quota_history.observed_at <= excluded.observed_at")
            .bind(tenant.to_string()).bind(sample.account_id.to_string()).bind(reset)
            .bind(&window.id).bind(start).bind(sample.observed_at).bind(&evidence)
            .execute(&mut **tx).await?;
    }
    Ok(())
}

impl Database {
    pub(crate) async fn quota_history(
        &self,
        tenant: &str,
        accounts: &[Uuid],
        from: i64,
        to: i64,
    ) -> Result<Vec<Value>, AppError> {
        if self
            .schema_track
            .get()
            .is_none_or(|track| track.linear_generation() < 178)
        {
            return Err(AppError::internal("quota_history_migration_required"));
        }
        let ids = match self.backend {
            DatabaseBackend::PostgreSql => "SELECT jsonb_array_elements_text(CAST($1 AS jsonb))",
            DatabaseBackend::Sqlite => "SELECT value FROM json_each($1)",
        };
        // Aggregate before attaching evidence. Different windows may overlap;
        // costs belong to each interval separately, never sum across windows.
        let statement = format!(
            "WITH cycles AS (
            SELECT h.*, (h.window_start+86399999)/86400000 AS first_day,
                   h.reset_at/86400000 AS end_day
            FROM codex_quota_history h JOIN tenants t ON t.id=h.tenant_id
            WHERE h.upstream_account_id IN ({ids}) AND t.external_id=$2
              AND h.reset_at >= $3 AND h.reset_at < $4 AND h.reset_at <= $5
        ), edges AS (
            SELECT tenant_id,upstream_account_id,reset_at,window_id,window_start AS lo,
                   CASE WHEN first_day < end_day THEN first_day*86400000 ELSE reset_at END AS hi
            FROM cycles
            UNION ALL
            SELECT tenant_id,upstream_account_id,reset_at,window_id,end_day*86400000,reset_at
            FROM cycles WHERE first_day < end_day
        ), activity AS (
            SELECT h.upstream_account_id,h.reset_at,h.window_id,a.model,a.currency,a.requests,a.cost_micros
            FROM cycles h JOIN usage_analysis_daily a ON a.tenant_id=h.tenant_id
              AND a.upstream_account_id=h.upstream_account_id AND a.upstream_account_id <> ''
              AND a.day_bucket >= h.first_day AND a.day_bucket < h.end_day
            UNION ALL
            SELECT h.upstream_account_id,h.reset_at,h.window_id,f.model,f.currency,1,f.cost_micros
            FROM edges h JOIN request_stats_facts f ON f.tenant_id=h.tenant_id
              AND f.upstream_account_id=h.upstream_account_id
              AND f.created_at >= h.lo AND f.created_at < h.hi
            UNION ALL
            SELECT h.upstream_account_id,h.reset_at,h.window_id,f.model,f.currency,1,f.cost_micros
            FROM edges h JOIN generation_stats_facts f ON f.tenant_id=h.tenant_id
              AND f.upstream_account_id=h.upstream_account_id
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
                let sample: RoutingQuotaObservation =
                    serde_json::from_str(&row.try_get::<String, _>("observation_json")?)
                        .map_err(|_| AppError::internal("quota_history_evidence"))?;
                let window = sample
                    .windows
                    .iter()
                    .find(|w| w.id == key.2 && w.reset_at == Some(key.1))
                    .ok_or_else(|| AppError::internal("quota_history_window"))?;
                let weekly: Vec<_> = sample
                    .windows
                    .iter()
                    .filter(|w| w.period_seconds == Some(604_800))
                    .collect();
                results.push(json!({"upstream_account_id":key.0,"window_id":key.2,
                    "period_seconds":window.period_seconds,"reset_at":key.1,
                    "observed_at":sample.observed_at,"remaining_fraction":window.remaining_fraction,
                    "weekly":weekly}));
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
