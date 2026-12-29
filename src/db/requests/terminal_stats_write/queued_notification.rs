use super::*;
use crate::db::history_immutable_outbox::PreparedEventCapture;

impl Database {
    /// A try-lock can never get ahead of a continuous queue of live writers.
    /// Join the same queue with no business locks, then recheck the previously
    /// prepared notification without waiting on a writer behind us. One turn
    /// publishes at most one request; a recovery page never owns the cursor.
    pub(super) async fn publish_queued_notification(
        &self,
        owner: &str,
        task: &AnyRow,
        event: PreparedEventCapture,
        exact_events: Option<super::super::TerminalRecoveryIdentity>,
    ) -> Result<bool, AppError> {
        let (draft, captures) = event.publication_inputs();
        let revision: String = task.try_get("receipt_version")?;
        let mut tx = self.begin_write_transaction().await?;
        // Use one worker tick at most. Let PostgreSQL cancel the wait so the
        // connection cannot acquire the cursor later after a client timeout.
        sqlx::query("SELECT set_config('lock_timeout', CASE WHEN setting::bigint BETWEEN 1 AND $1 THEN setting ELSE $1::text END, true) FROM pg_settings WHERE name='lock_timeout'")
            .bind(crate::worker::WRITE_INTERVAL.as_millis() as i64)
            .execute(&mut *tx).await?;
        let mut publication = crate::db::history_immutable_outbox::EventPublication::new(&mut tx);
        match publication.lock().await {
            Ok(()) => {}
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => {
                tx.rollback().await?;
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        }
        if !crate::db::stats_lock::try_lock_request_stats_writer_in_transaction(
            publication.transaction(),
        )
        .await?
        {
            tx.rollback().await?;
            return Ok(false);
        }
        if let Some(identity) = exact_events {
            self.verify_locked_terminal_events(publication.transaction(), identity, Some(owner))
                .await?;
        }
        // The previous ACK rolled back. Only the very same leased outbox
        // tuple and matching success fact can authorize this attempt. Never
        // wait for a source row, reapply a receipt or rebuild history here.
        let pending = pending_locator_event(self.can_drain_archive_events());
        let sql = format!(
            "WITH ready AS (
                SELECT t.request_id FROM terminal_projection_outbox t
                JOIN request_stats_facts f ON {SUCCESS_FACT_MATCH}
                JOIN request_history_state h ON h.id=1 AND (h.mode<>'off')=$5
                WHERE t.request_id=$1 AND t.lease_owner=$2 AND t.lease_expires_at>$3
                  AND t.xmin::text=$4 AND t.projected_at IS NULL
                  AND t.account_projected_at IS NOT NULL AND t.statistics_outcome='applied'
                  AND {NO_UNKNOWN_SETTLEMENT}
                  AND NOT EXISTS (SELECT 1 FROM observability_prune_boundaries b
                                  WHERE b.scope='global' AND b.before_day>t.created_at/86400000)
                  AND NOT EXISTS (SELECT 1 FROM request_started_event_duties WHERE request_id=$1)
                  AND NOT EXISTS (SELECT 1 FROM proxy_operational_terminals
                                  WHERE request_id=$1 AND finished_event_pending=1)
                  AND NOT EXISTS (SELECT 1 FROM request_record_locators WHERE id=$1 AND {pending})
                FOR UPDATE OF t,f SKIP LOCKED FOR SHARE OF h SKIP LOCKED
             )
             UPDATE terminal_projection_outbox SET projected_at=$3,lease_owner=NULL,lease_expires_at=NULL
             FROM ready WHERE terminal_projection_outbox.request_id=ready.request_id"
        );
        let acknowledged = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&draft.request_id)
            .bind(owner)
            .bind(unix_millis())
            .bind(revision)
            .bind(captures)
            .execute(&mut **publication.transaction())
            .await?;
        if acknowledged.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(false);
        }
        let at = draft.event_at;
        publication.publish_pair(None, Some(event), at, at).await?;
        tx.commit().await?;
        Ok(true)
    }
}
