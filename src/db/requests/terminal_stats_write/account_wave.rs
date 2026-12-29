use super::*;
use crate::db::TerminalStatsWriteBatchTimings;
use std::collections::HashSet;

// Check overlap against the entire locked claim, including retries. If even
// one lease is missing, its identity is unknown: use the serial path instead.
// As in apply_terminal_account_receipt, lock credit before the rollup and
// settlement. Missing rollups, contention and mismatches stay on that path.
// Both outboxes have unique reservation_id; ready has unique account_id.
const ACCOUNT_WAVE: &str = "
WITH owned AS MATERIALIZED (
    SELECT request_id, reservation_id, account_id, key_id, cost_micros,
           account_projected_at, statistics_outcome
    FROM terminal_projection_outbox
    WHERE request_id = ANY(ARRAY(SELECT jsonb_array_elements_text($1::jsonb)))
      AND projected_at IS NULL AND lease_owner=$2 AND lease_expires_at>$3
    FOR NO KEY UPDATE SKIP LOCKED
), checked AS (
    SELECT *, count(*) OVER (PARTITION BY account_id) AS accounts,
              count(*) OVER (PARTITION BY key_id) AS keys
    FROM owned
), credit AS MATERIALIZED (
    SELECT t.* FROM checked t JOIN credit_accounts c ON c.id=t.account_id
    WHERE (SELECT count(*) FROM owned)=jsonb_array_length($1::jsonb)
      AND t.accounts=1 AND t.keys=1 AND t.cost_micros>=0
      AND t.account_projected_at IS NULL AND t.statistics_outcome IS NULL
    FOR NO KEY UPDATE OF c SKIP LOCKED
), rollups AS MATERIALIZED (
    SELECT c.* FROM credit c JOIN account_usage_state u ON u.account_id=c.account_id
    WHERE u.settled_lifetime_micros<=9223372036854775807::bigint-c.cost_micros
    FOR NO KEY UPDATE OF u SKIP LOCKED
), ready AS MATERIALIZED (
    SELECT r.* FROM rollups r JOIN metered_usage_projection_outbox m
      ON m.reservation_id=r.reservation_id AND m.account_id=r.account_id
     AND m.key_id=r.key_id AND m.actual_micros=r.cost_micros
    WHERE m.projected_at IS NULL AND m.lease_owner='terminal-v118'
    FOR NO KEY UPDATE OF m SKIP LOCKED
), applied AS (
    UPDATE account_usage_state u
       SET settled_lifetime_micros=u.settled_lifetime_micros+r.cost_micros, updated_at=$3
      FROM ready r WHERE u.account_id=r.account_id
       AND u.settled_lifetime_micros<=9223372036854775807::bigint-r.cost_micros
    RETURNING r.request_id, r.reservation_id, r.account_id, r.key_id, r.cost_micros
), metered AS (
    UPDATE metered_usage_projection_outbox m
       SET projected_at=$3, lease_owner=NULL, lease_expires_at=NULL
      FROM applied a WHERE m.reservation_id=a.reservation_id AND m.account_id=a.account_id
       AND m.key_id=a.key_id AND m.actual_micros=a.cost_micros
       AND m.projected_at IS NULL AND m.lease_owner='terminal-v118'
    RETURNING a.request_id
), receipts AS (
    UPDATE terminal_projection_outbox t SET account_projected_at=$3
      FROM metered m WHERE t.request_id=m.request_id AND t.account_projected_at IS NULL
       AND t.projected_at IS NULL AND t.lease_owner=$2 AND t.lease_expires_at>$3
    RETURNING t.request_id
)
SELECT r.request_id, a.request_id AS acknowledged
FROM ready r LEFT JOIN receipts a USING (request_id)";

impl Database {
    // Only the ordered worker waits for a whole batch of facts and notifications
    // before claiming again. Commit independent account receipts in one turn;
    // never move a second operation on the same account or key ahead of the first.
    pub(crate) async fn prepare_ordered_account_wave(
        &self,
        owner: Uuid,
        claims: &mut [TerminalStatsClaim],
        batch: &mut TerminalStatsWriteBatchTimings,
    ) -> usize {
        if !matches!(self.backend, DatabaseBackend::PostgreSql)
            || claims.iter().any(|c| c.facts_only)
            || claims
                .iter()
                .filter(|c| !c.account_projected)
                .nth(1)
                .is_none()
        {
            return 0;
        }
        let started = std::time::Instant::now();
        let result = self.commit_account_wave(owner, claims).await;
        batch.observe_account_wave(started);
        match result {
            Ok(receipts) => {
                for claim in claims {
                    claim.account_projected |= receipts.contains(&claim.request_id);
                }
                receipts.len()
            }
            Err(error) => {
                // Even after an ambiguous COMMIT, the ordinary transaction
                // locks and reads the durable receipt before applying usage.
                tracing::warn!(
                    error_category = error.diagnostic_category(),
                    "terminal account wave unconfirmed; checking individual receipts"
                );
                0
            }
        }
    }

    async fn commit_account_wave(
        &self,
        owner: Uuid,
        claims: &[TerminalStatsClaim],
    ) -> Result<HashSet<Uuid>, AppError> {
        let ids: Vec<_> = claims.iter().map(|c| c.request_id).collect();
        let ids =
            serde_json::to_string(&ids).map_err(|_| AppError::internal("account_wave_ids"))?;
        let mut tx = self.begin_write_transaction().await?;
        // Bound the whole statement, including history triggers. Never extend
        // an existing shorter timeout or leave a setting on the pooled session.
        sqlx::query("SELECT set_config('statement_timeout', CASE WHEN setting::bigint BETWEEN 1 AND $1::bigint THEN setting ELSE $1::text END, true) FROM pg_settings WHERE name='statement_timeout'")
            .bind(crate::worker::WRITE_INTERVAL.as_millis() as i64)
            .execute(&mut *tx).await?;
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(ACCOUNT_WAVE)
            .bind(ids)
            .bind(owner.to_string())
            .bind(unix_millis())
            .fetch_all(&mut *tx)
            .await?;
        let mut receipts = HashSet::with_capacity(rows.len());
        for (expected, written) in rows {
            if written.as_ref() != Some(&expected) || !receipts.insert(parse_uuid(expected)?) {
                tx.rollback().await?;
                return Err(AppError::Conflict(
                    "incomplete terminal account wave".into(),
                ));
            }
        }
        tx.commit().await?;
        Ok(receipts)
    }
}
