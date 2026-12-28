use super::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

#[cfg(test)]
tokio::task_local! {
    pub(super) static FIRST_BUSY_ROLLBACK: Arc<tokio::sync::Barrier>;
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static COPY_LOCK_RETRY: Arc<tokio::sync::Notify>;
}

// These queues mirror existing PostgreSQL exclusion scopes, not authorization.
// All database checks still run, including for writers in other processes.
#[derive(Default)]
pub(crate) struct ArchiveWriters {
    sessions: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    keys: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    pub(super) rebuild: AsyncMutex<()>,
}

impl ArchiveWriters {
    pub(super) async fn session(&self, key: &str, session: &str) -> OwnedMutexGuard<()> {
        Self::queue(&self.sessions, format!("{key}:{session}")).await
    }

    pub(super) async fn key(&self, key: &str) -> OwnedMutexGuard<()> {
        Self::queue(&self.keys, key.to_owned()).await
    }

    async fn queue(
        queues: &Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
        identity: String,
    ) -> OwnedMutexGuard<()> {
        let queue = {
            let mut queues = queues.lock().unwrap_or_else(|e| e.into_inner());
            // Weak entries keep cancellation cheap and bound the map to the
            // active worker set plus at most the last completed batch.
            queues.retain(|_, queue| queue.strong_count() != 0);
            let slot = queues.entry(identity).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let queue = Arc::new(AsyncMutex::new(()));
                *slot = Arc::downgrade(&queue);
                queue
            })
        };
        queue.lock_owned().await
    }
}

// Bridge brief cross-worker conflicts within one worker tick. Persistent
// contention must yield the worker slot to other durable obligations.
pub(super) fn prepared_retry_delay(request_id: Uuid, retries: u64) -> Option<std::time::Duration> {
    let base = [25, 50, 100].get(usize::try_from(retries).ok()?)?;
    let jitter = (request_id.as_u128() % 25) as u64;
    Some(std::time::Duration::from_millis(base + jitter))
}

#[derive(Debug)]
pub(crate) enum ConversationContentError {
    Application(Box<AppError>),
    Database(sqlx::Error),
    CandidatesChanged,
    WriterBusy(&'static str),
    RequiresRebuild,
}

impl ConversationContentError {
    pub(super) fn retry_after_confirmed_rollback(&self) -> bool {
        matches!(self, Self::CandidatesChanged | Self::WriterBusy(_))
            || self.retryable_sqlstate().is_some()
    }

    pub(super) fn is_stats_writer_busy(&self) -> bool {
        matches!(self, Self::WriterBusy(_))
    }

    pub(super) fn retryable_sqlstate(&self) -> Option<&'static str> {
        let Self::Database(sqlx::Error::Database(error)) = self else {
            return None;
        };
        match error.code().as_deref() {
            Some("55P03") => Some("55P03"),
            Some("57014") => Some("57014"),
            Some("40001") => Some("40001"),
            Some("40P01") => Some("40P01"),
            _ => None,
        }
    }
}

impl From<AppError> for ConversationContentError {
    fn from(error: AppError) -> Self {
        Self::Application(Box::new(error))
    }
}

impl From<sqlx::Error> for ConversationContentError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<ConversationContentError> for AppError {
    fn from(error: ConversationContentError) -> Self {
        match error {
            ConversationContentError::Application(error) => *error,
            ConversationContentError::Database(error) => error.into(),
            ConversationContentError::WriterBusy(_) => {
                AppError::Conflict("conversation archive writer busy".into())
            }
            ConversationContentError::RequiresRebuild => {
                AppError::Conflict("conversation archive requires exclusive rebuild".into())
            }
            ConversationContentError::CandidatesChanged => AppError::Conflict(
                "conversation candidates changed during prefix preparation".into(),
            ),
        }
    }
}

impl Database {
    pub(crate) fn is_transient_archive_failure(&self, error: &AppError) -> bool {
        match error {
            AppError::Capacity {
                code: "database_pool_exhausted",
                facts,
            } => facts.kind == Some("pool_timeout"),
            AppError::Storage {
                code: "object_storage_failed",
                facts,
            } => facts.kind == Some("transport_or_service"),
            AppError::Internal {
                code: "database_operation_failed",
                facts,
            } => {
                matches!(self.backend, DatabaseBackend::Sqlite)
                    && facts.kind == Some("database_busy")
            }
            _ => false,
        }
    }

    // A failed renewal or object read can end a worker before the final
    // archive transaction. Do not leave a stopped worker's five-minute
    // claim in place. The normal deferral CAS excludes completed, already
    // deferred and reassigned rows; never replay a write in this task.
    pub(crate) async fn defer_transient_archive_failure(
        &self,
        foreground: &Database,
        owner: Uuid,
        request: Uuid,
        error: &AppError,
    ) -> Result<(), AppError> {
        if !self.is_transient_archive_failure(error) {
            return Ok(());
        }
        // Never borrow a shared foreground slot. A saturated auxiliary pool
        // leaves the original durable lease to expire, without queueing.
        if Arc::ptr_eq(self.pool.diagnostics(), foreground.pool.diagnostics()) {
            return Err(AppError::storage("archive_retry_pool_shared"));
        }
        let budget = foreground
            .pool
            .options()
            .get_acquire_timeout()
            .max(crate::worker::WRITE_INTERVAL);
        let deadline = tokio::time::Instant::now() + budget;
        let mut connection = match self.pool.try_acquire() {
            Some(connection) => connection,
            // Lazy connection setup and the fenced write share one deadline.
            // A scheduling tick is not a connection establishment timeout.
            None if self.pool.size() < self.pool.options().get_max_connections() => {
                tokio::time::timeout_at(deadline, self.pool.acquire())
                    .await
                    .map_err(|_| AppError::storage("archive_retry_connect_timeout"))??
            }
            None => return Err(AppError::storage("archive_retry_pool_busy")),
        };
        connection.query_phase(false);
        tokio::time::timeout_at(
            deadline,
            Self::defer_session_body_retry(
                &mut *connection,
                owner,
                request,
                Some(Self::busy_retry_ms(request)),
            ),
        )
        .await
        .map_err(|_| AppError::storage("archive_retry_handoff_timeout"))??;
        connection.finish();
        Ok(())
    }

    pub(super) async fn release_conversation_archive_lease(
        &self,
        request_id: Uuid,
        lease_owner: Uuid,
    ) -> Result<(), AppError> {
        // Keep the primary sentinel: older workers must not claim a deferred
        // body through the legacy queue. Only release the current worker's lease.
        sqlx::query(
            "UPDATE conversation_projection_outbox SET lease_owner = CASE WHEN lease_owner = 'terminal-v118' THEN lease_owner ELSE NULL END, lease_expires_at = CASE WHEN lease_owner = 'terminal-v118' THEN lease_expires_at ELSE NULL END, terminal_lease_owner = NULL, terminal_lease_expires_at = NULL WHERE request_id = $1 AND projected_at IS NULL AND COALESCE(terminal_lease_owner, lease_owner) = $2",
        )
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(super) async fn try_schedule_rolled_back_conversation_retry(
        &self,
        request_id: Uuid,
        lease_owner: Uuid,
        cause: &ConversationContentError,
    ) {
        if let Err(error) = self
            .schedule_rolled_back_conversation_retry_for_cause(request_id, lease_owner, Some(cause))
            .await
        {
            tracing::warn!(
                %request_id,
                error_category = error.diagnostic_category(),
                "conversation rollback retry scheduling failed"
            );
        }
    }

    #[cfg(test)]
    pub(crate) async fn schedule_rolled_back_conversation_retry(
        &self,
        request_id: Uuid,
        lease_owner: Uuid,
    ) -> Result<bool, AppError> {
        self.schedule_rolled_back_conversation_retry_for_cause(request_id, lease_owner, None)
            .await
    }

    pub(super) async fn schedule_rolled_back_conversation_retry_for_cause(
        &self,
        request_id: Uuid,
        lease_owner: Uuid,
        cause: Option<&ConversationContentError>,
    ) -> Result<bool, AppError> {
        let now = unix_millis();
        let updated = sqlx::query(
            "UPDATE conversation_projection_outbox SET terminal_lease_expires_at = $1 + CASE CASE WHEN $4 THEN 1 ELSE attempts END WHEN 1 THEN 1000 WHEN 2 THEN 2000 WHEN 3 THEN 4000 WHEN 4 THEN 8000 WHEN 5 THEN 16000 WHEN 6 THEN 32000 ELSE 60000 END WHERE request_id = $2 AND projected_at IS NULL AND terminal_lease_owner = $3 AND terminal_lease_expires_at > $1 AND lease_owner = 'terminal-v118' AND lease_expires_at = 9223372036854775807 AND (semantic_snapshot_json IS NOT NULL OR semantic_payload_snapshot_json IS NOT NULL)",
        )
        .bind(now)
        .bind(request_id.to_string())
        .bind(lease_owner.to_string())
        // Claim attempts include waiting for raw captures. Candidate churn only
        // invalidates the prepared graph, so reuse the existing first retry tier.
        .bind(matches!(cause, Some(ConversationContentError::CandidatesChanged)))
        .execute(&self.pool)
        .await?;
        Ok(updated.rows_affected() == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_siblings_queue_and_cancelled_waiters_release_their_slot() {
        let writers = ArchiveWriters::default();
        let owner = writers.session("key", "session").await;
        let _rebuild = writers.rebuild.lock().await;
        let (_other_session, _other_key) = tokio::select! {
            biased;
            _ = writers.session("key", "session") => panic!("sibling bypassed active owner"),
            guards = async {
                (writers.session("key", "other").await, writers.session("other", "session").await)
            } => guards,
            _ = tokio::time::sleep(crate::worker::WRITE_INTERVAL) => panic!("unrelated writers queued behind sibling"),
        };
        drop(owner);
        let _next = writers.session("key", "session").await;
        assert_eq!(writers.sessions.lock().unwrap().len(), 3);
    }

    #[test]
    fn prepared_retries_yield_within_one_tick() {
        let mut total = std::time::Duration::ZERO;
        for retry in 0..3 {
            total += prepared_retry_delay(Uuid::from_u128(24), retry).unwrap();
        }
        assert!(total < crate::worker::WRITE_INTERVAL);
        assert_eq!(prepared_retry_delay(Uuid::nil(), 3), None);
    }

    #[test]
    fn same_tenant_candidate_churn_is_a_typed_rollback_retry() {
        assert!(ConversationContentError::CandidatesChanged.retry_after_confirmed_rollback());
    }

    #[test]
    fn transport_and_application_errors_do_not_authorize_statement_retry() {
        for error in [
            ConversationContentError::Database(sqlx::Error::Io(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset,
            ))),
            ConversationContentError::Database(sqlx::Error::PoolTimedOut),
            ConversationContentError::from(AppError::internal(
                "archive_retry_transport_and_application_errors_do_not_authori",
            )),
            ConversationContentError::from(AppError::Conflict("invalid snapshot".into())),
        ] {
            assert_eq!(error.retryable_sqlstate(), None);
            assert!(!error.retry_after_confirmed_rollback());
        }
    }
}
