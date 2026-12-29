mod workspace_observation;
use super::*;
use crate::{archive_staging::ArchiveStagingKey, gateway_body::request_spool::source_retry_delay};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
pub(crate) use workspace_observation::{WorkspaceGuard, WorkspaceRole};

// 并发准入不再用个位数常量限制：目标量级是十万到百万并发。
const JOBS: usize = 1024;
const BYTES: usize = 4 * 1024 * 1024 * 1024;

type DeliveryStage = (Uuid, Uuid, Uuid, Uuid, i64);
type PendingStage = (DeliveryStage, tokio::sync::oneshot::Sender<bool>);

#[derive(Default)]
pub(super) struct DeliveryStages {
    pending: std::sync::Mutex<std::collections::VecDeque<PendingStage>>,
    writer: tokio::sync::Mutex<()>,
}

impl DeliveryStages {
    // Each observation keeps its original job/byte permits through completion.
    // Take only already queued work; no timer or independent background worker.
    pub(super) async fn store(&self, db: &crate::db::Database, row: DeliveryStage) -> bool {
        self.flush(row, |rows| async move {
            db.record_delivery_stages(&rows)
                .await
                .inspect_err(|error| {
                    tracing::warn!(
                        count = rows.len(),
                        error_category = error.diagnostic_category(),
                        "delivery stage batch failed; retrying individual observations"
                    );
                })
                .is_ok()
        })
        .await
    }

    async fn flush<F: std::future::Future<Output = bool>>(
        &self,
        row: DeliveryStage,
        write: impl Fn(Vec<DeliveryStage>) -> F,
    ) -> bool {
        let (done, mut result) = tokio::sync::oneshot::channel();
        self.pending.lock().unwrap().push_back((row, done));
        loop {
            let writer = self.writer.lock().await;
            match result.try_recv() {
                Ok(saved) => return saved,
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => return false,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
            }
            let (rows, replies): (Vec<_>, Vec<_>) = {
                let mut pending = self.pending.lock().unwrap();
                let count = pending.len().min(32);
                pending.drain(..count).unzip()
            };
            let saved = write(rows).await;
            for reply in replies {
                let _ = reply.send(saved);
            }
            drop(writer);
        }
    }
}

pub(crate) struct Persistence {
    pub(super) delivery_stages: DeliveryStages,
    pub(crate) stream_memory: crate::gateway_body::memory::ProxyMemoryBudget,
    pub(crate) upload_workspace: crate::gateway_body::memory::ProxyMemoryBudget,
    // Only after both resource queues have handed a permit to a different
    // waiter. Never held by an admitted upload or across storage I/O.
    pub(crate) response_pair_retry: tokio::sync::Mutex<()>,
    workspace_roles: Arc<workspace_observation::WorkspaceRoles>,
    jobs: Arc<tokio::sync::Semaphore>,
    bytes: Arc<tokio::sync::Semaphore>,
    accepted: AtomicU64,
    rejected: AtomicU64,
    failed: AtomicU64,
    archives: AtomicU64,
    archives_idle: tokio::sync::Notify,
    #[cfg(test)]
    buffered_cleanup: BufferedCleanupProbe,
}

#[cfg(test)]
#[derive(Default)]
struct BufferedCleanupProbe {
    fail: std::sync::atomic::AtomicBool,
    attempts: std::sync::Mutex<Vec<ArchiveStagingKey>>,
}

pub(crate) struct ArchiveActivity(Arc<Persistence>);

impl Drop for ArchiveActivity {
    fn drop(&mut self) {
        if self.0.archives.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.archives_idle.notify_waiters();
        }
    }
}

impl Default for Persistence {
    fn default() -> Self {
        Self {
            delivery_stages: DeliveryStages::default(),
            stream_memory: crate::gateway_body::memory::ProxyMemoryBudget::new_archive_source(
                crate::response_archive_spool::RAW_SOURCE_MEMORY_BYTES as u64,
            ),
            upload_workspace: crate::gateway_body::memory::ProxyMemoryBudget::new(
                crate::response_archive_spool::RAW_UPLOAD_WORKSPACE_BYTES as u64,
            ),
            workspace_roles: Arc::default(),
            response_pair_retry: tokio::sync::Mutex::new(()),
            jobs: Arc::new(tokio::sync::Semaphore::new(JOBS)),
            bytes: Arc::new(tokio::sync::Semaphore::new(BYTES)),
            accepted: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            archives: AtomicU64::new(0),
            archives_idle: tokio::sync::Notify::new(),
            #[cfg(test)]
            buffered_cleanup: BufferedCleanupProbe::default(),
        }
    }
}

impl Persistence {
    /// One multipart envelope for every archive writer. Source credit is never
    /// borrowed here; callers retain this owner through finish or abort.
    pub(crate) async fn multipart_workspace(
        &self,
        role: WorkspaceRole,
    ) -> Result<Arc<WorkspaceGuard>, AppError> {
        let waiting = self.workspace_roles.wait(role);
        let reservation = self
            .upload_workspace
            .temporary_wait(
                crate::response_archive_spool::CAPTURE_MEMORY_BYTES,
                crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT,
            )
            .await
            .ok_or_else(|| AppError::internal("archive_workspace_closed"))?;
        Ok(waiting.acquired(reservation))
    }

    pub(crate) fn try_multipart_workspace(
        &self,
        role: WorkspaceRole,
    ) -> Result<Arc<WorkspaceGuard>, AppError> {
        let waiting = self.workspace_roles.wait(role);
        let reservation = self.upload_workspace.temporary(
            crate::response_archive_spool::CAPTURE_MEMORY_BYTES
                * crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT,
        )?;
        Ok(waiting.acquired(reservation))
    }

    pub(crate) fn register_archive(self: &Arc<Self>) -> ArchiveActivity {
        self.archives.fetch_add(1, Ordering::Release);
        ArchiveActivity(self.clone())
    }

    /// Active archive responsibilities, including admission, writer and failure handoff.
    /// Overlapping responsibilities are not distinct requests or upload permits.
    pub(crate) fn archive_activity_count(&self) -> usize {
        usize::try_from(self.archives.load(Ordering::Acquire)).unwrap_or(usize::MAX)
    }

    pub(crate) fn record_capacity_gap(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_failure_gap(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn render_routing(&self) -> String {
        self.render()
            .split("# TYPE memeloop_token_center_deferred_stream_memory_bytes")
            .next()
            .unwrap_or_default()
            .replace("deferred_persistence", "routing_persistence")
    }

    pub(crate) async fn drain(&self) {
        // Capture registers before spawn, including writers still waiting for
        // a job. Taking all job permits alone could overtake those writers.
        loop {
            let idle = self.archives_idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.archives.load(Ordering::Acquire) == 0 {
                break;
            }
            idle.await;
        }
        let _permits = self
            .jobs
            .acquire_many(JOBS as u32)
            .await
            .expect("buffered persistence admission remains open during shutdown");
    }

    #[cfg(test)]
    pub(crate) async fn drain_for_test(&self) {
        // Keep the same semaphore waiter. Allow a SQLite busy wait (10s)
        // plus the original handoff interval, renewed only on real progress.
        let drain = self.drain();
        tokio::pin!(drain);
        let mut remaining = self.pending_archives_for_test();
        while tokio::time::timeout(Duration::from_secs(15), &mut drain)
            .await
            .is_err()
        {
            let pending = self.pending_archives_for_test();
            assert!(
                pending < remaining,
                "archive handoff stalled: previous={remaining}, pending={pending}, available_jobs={}/{JOBS}",
                self.jobs.available_permits(),
            );
            remaining = pending;
        }
    }

    #[cfg(test)]
    pub(crate) fn hold_all_jobs_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.jobs
            .clone()
            .try_acquire_many_owned(JOBS as u32)
            .expect("drained persistence fixture has its full job capacity")
    }

    #[cfg(test)]
    pub(crate) fn pending_archives_for_test(&self) -> u64 {
        self.archives.load(Ordering::Acquire)
    }

    pub(crate) fn submit(
        self: &Arc<Self>,
        bytes: usize,
        operation: impl std::future::Future<Output = Result<(), AppError>> + Send + 'static,
    ) -> bool {
        self.submit_with_headroom(bytes, 0, operation)
    }

    pub(crate) fn submit_observation(
        self: &Arc<Self>,
        bytes: usize,
        operation: impl std::future::Future<Output = Result<(), AppError>> + Send + 'static,
    ) -> bool {
        self.submit_with_headroom(bytes, 1, operation)
    }

    fn submit_with_headroom(
        self: &Arc<Self>,
        bytes: usize,
        headroom: u32,
        operation: impl std::future::Future<Output = Result<(), AppError>> + Send + 'static,
    ) -> bool {
        let permits = (bytes <= BYTES).then_some(bytes).and_then(|bytes| {
            let mut jobs = self
                .jobs
                .clone()
                .try_acquire_many_owned(1 + headroom)
                .ok()?;
            let job = jobs.split(1)?;
            // The exact 4 GiB envelope exceeds one u32 permit request.
            // Both nonblocking acquisitions belong to this job; a failed
            // second acquisition returns the first through RAII.
            let first_bytes = bytes.min(u32::MAX as usize);
            let first = self
                .bytes
                .clone()
                .try_acquire_many_owned(first_bytes as u32)
                .ok()?;
            let remaining = u32::try_from(bytes - first_bytes).ok()?;
            let second = if remaining == 0 {
                None
            } else {
                Some(self.bytes.clone().try_acquire_many_owned(remaining).ok()?)
            };
            Some((job, first, second))
        });
        let Some(permits) = permits else {
            self.rejected.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                stage = "deferred_persistence",
                outcome = "capacity",
                "proxy persistence gap"
            );
            return false;
        };
        self.accepted.fetch_add(1, Ordering::Relaxed);
        let counters = self.clone();
        tokio::spawn(async move {
            let _permits = permits;
            if let Err(error) = operation.await {
                counters.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    stage = "deferred_persistence",
                    outcome = "failed",
                    error_category = error.diagnostic_category(),
                    "proxy persistence gap"
                );
            }
        });
        true
    }

    pub(crate) fn render(&self) -> String {
        let (stream_used, stream_limit, _, _) = self.stream_memory.snapshot();
        let mut output = format!(
            "# TYPE memeloop_token_center_deferred_persistence_jobs gauge\nmemeloop_token_center_deferred_persistence_jobs {}\n# TYPE memeloop_token_center_deferred_persistence_bytes gauge\nmemeloop_token_center_deferred_persistence_bytes {}\n# TYPE memeloop_token_center_deferred_persistence_total counter\nmemeloop_token_center_deferred_persistence_total{{outcome=\"accepted\"}} {}\nmemeloop_token_center_deferred_persistence_total{{outcome=\"capacity\"}} {}\nmemeloop_token_center_deferred_persistence_total{{outcome=\"failed\"}} {}\n",
            JOBS - self.jobs.available_permits(),
            BYTES - self.bytes.available_permits(),
            self.accepted.load(Ordering::Relaxed),
            self.rejected.load(Ordering::Relaxed),
            self.failed.load(Ordering::Relaxed),
        );
        output.push_str(&format!(
            "# TYPE memeloop_token_center_deferred_stream_memory_bytes gauge\nmemeloop_token_center_deferred_stream_memory_bytes {}\n# TYPE memeloop_token_center_deferred_stream_memory_limit_bytes gauge\nmemeloop_token_center_deferred_stream_memory_limit_bytes {}\n",
            stream_used, stream_limit,
        ));
        let (workspace_used, workspace_limit, _, _) = self.upload_workspace.snapshot();
        output.push_str(&format!("# TYPE memeloop_token_center_archive_workspace_memory_bytes gauge\nmemeloop_token_center_archive_workspace_memory_bytes {}\n# TYPE memeloop_token_center_archive_workspace_memory_limit_bytes gauge\nmemeloop_token_center_archive_workspace_memory_limit_bytes {}\n", workspace_used, workspace_limit));
        self.workspace_roles.render(&mut output);
        output
    }
}

pub(crate) fn record_capture_failure(state: &AppState, identity: crate::db::ArchiveSpoolIdentity) {
    record_capture_failure_target(
        state,
        identity,
        crate::response_archive_spool::CaptureTarget::Response,
    );
}

pub(crate) fn record_capture_failure_target(
    state: &AppState,
    identity: crate::db::ArchiveSpoolIdentity,
    target: crate::response_archive_spool::CaptureTarget,
) {
    if !state.body_backup_enabled() {
        return;
    }
    let background = state.clone();
    state.persistence.archives.fetch_add(1, Ordering::Release);
    tokio::spawn(async move {
        let mut attempt = 0_u32;
        loop {
            match target.publish_failure(&background.archive, identity).await {
                Ok(()) => break,
                Err(error) => {
                    tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(),
                        "raw response capture admission failure awaits durable evidence");
                    attempt = attempt.saturating_add(1);
                    let delay = crate::archive_staging::cleanup_backoff_with_jitter(
                        identity.request_id,
                        attempt,
                    )
                    .min(30_000);
                    tokio::time::sleep(Duration::from_millis(delay as u64)).await;
                }
            }
        }
        if background
            .persistence
            .archives
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            background.persistence.archives_idle.notify_waiters();
        }
    });
}

pub(crate) fn capture(
    state: &AppState,
    identity: crate::db::ArchiveSpoolIdentity,
    purpose: crate::response_archive_spool::BufferedArchivePurpose,
    body: Bytes,
    memory: Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
) {
    if !state.body_backup_enabled() {
        return;
    }
    let background = state.clone();
    state.persistence.accepted.fetch_add(1, Ordering::Relaxed);
    let activity = state.persistence.register_archive();
    tokio::spawn(async move {
        use crate::archive_staging::{ArchiveStagingOwner, ArchiveStagingPurpose};
        use crate::response_archive_spool::BufferedArchivePurpose;

        let _activity = activity;
        let mut source = Some((body, memory));
        let job = background
            .persistence
            .jobs
            .clone()
            .acquire_owned()
            .await
            .expect("archive capture semaphore stays open");
        let mut durable = None;
        let mut failures = 0;
        let mut db = background.persistence_db.clone();
        loop {
            db.refresh_closed_persistence_pool();
            let result = async {
                if durable.is_none() {
                    let staging_key =
                        background
                            .archive
                            .select_staging_key(ArchiveStagingKey::new(
                                ArchiveStagingOwner::ProxyRequest(identity.request_id),
                                match purpose {
                                    BufferedArchivePurpose::Request => {
                                        ArchiveStagingPurpose::Request
                                    }
                                    BufferedArchivePurpose::Response => {
                                        ArchiveStagingPurpose::Response
                                    }
                                },
                                Uuid::now_v7(),
                            )?)?;
                    let staging = format!("{}/body", staging_key.canonical_prefix());
                    let mut writer = background.archive.start_writer(&staging).await?;
                    let (body, _) = source.as_ref().expect("undurable capture retains source");
                    for chunk in body.chunks(crate::response_archive_spool::CHUNK_BYTES) {
                        writer.write(Bytes::copy_from_slice(chunk)).await?;
                    }
                    let staged = writer.finish_staged().await?;
                    let reference = background
                        .archive
                        .promote_staged_text_to_cas(identity.tenant_id, &staged)
                        .await?;
                    durable = Some((reference, staging_key));
                }
                let (reference, _) = durable.as_ref().expect("archive CAS was just persisted");
                // Check settlement again on metadata retry to respect retirement.
                let settlement = background
                    .archive
                    .settle_raw_capture(
                        identity.tenant_id,
                        identity.request_id,
                        purpose.as_str(),
                        reference,
                    )
                    .await?;
                // The original bytes and admission credit are no longer needed.
                drop(source.take());
                if matches!(
                    settlement,
                    crate::archive::RawPublicationSettlement::Retired { .. }
                ) {
                    return Ok(None);
                }
                db.try_bind_buffered_raw_capture(
                    identity.tenant_id,
                    identity.request_id,
                    purpose.as_str(),
                    reference,
                )
                .await
                .map(Some)
            }
            .await;
            match result {
                // Retain the durable reference, not a SQL lock or a failure gap.
                Ok(Some(binding)) if binding.busy_locator_match().is_some() => {}
                Ok(_) => break,
                Err(error) => {
                    background.persistence.record_failure_gap();
                    tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(),
                        "buffered archive capture retains source or durable reference for retry");
                }
            }
            tokio::time::sleep(source_retry_delay(identity.request_id, &mut failures)).await;
        }

        // The existing archive activity owns cleanup through shutdown, but
        // cleanup cannot delay metadata binding or hold upload admission.
        drop(job);
        let (_, staging_key) = durable.expect("settled archive has an exact staging key");
        let mut failures = 0;
        while let Err(error) = delete_buffered_staging(&background, staging_key).await {
            tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(),
                "settled buffered archive retains staging cleanup for retry");
            tokio::time::sleep(source_retry_delay(identity.request_id, &mut failures)).await;
        }
    });
}

async fn delete_buffered_staging(state: &AppState, key: ArchiveStagingKey) -> Result<(), AppError> {
    #[cfg(test)]
    {
        let probe = &state.persistence.buffered_cleanup;
        let fail = probe.fail.load(Ordering::Acquire);
        probe.attempts.lock().unwrap().push(key);
        if fail {
            return Err(AppError::storage(
                "injected_buffered_staging_delete_failure",
            ));
        }
    }
    state.archive.delete_archive_staging_segment(key).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queued_delivery_observations_share_one_result_and_can_retry_individually() {
        let stages = DeliveryStages::default();
        let id = Uuid::now_v7();
        let first = (id, id, id, id, 1);
        let second = (Uuid::now_v7(), id, id, id, 2);
        for saved in [false, true] {
            let guard = stages.writer.lock().await;
            let write = |rows: Vec<DeliveryStage>| {
                assert_eq!(rows, [first, second]);
                std::future::ready(saved)
            };
            let (a, b, ()) = tokio::join!(
                biased;
                stages.flush(first, &write),
                stages.flush(second, &write),
                async { drop(guard) },
            );
            assert_eq!((a, b), (saved, saved));
            assert!(stages.pending.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn buffered_archive_waits_off_frontend_and_retries_without_losing_original_bytes() {
        for training in [false, true] {
            buffered_capture_backend_contract(training).await;
        }
    }

    async fn advance_buffered_retry(id: Uuid, failed_attempts: u32) {
        // Keep SQLite operations on real time. Only the already scheduled
        // archive backoff is driven by the test clock.
        let mut previous_failures = failed_attempts.saturating_sub(1);
        tokio::time::pause();
        tokio::time::advance(
            source_retry_delay(id, &mut previous_failures) + Duration::from_millis(1),
        )
        .await;
        tokio::time::resume();
    }

    async fn buffered_capture_backend_contract(training: bool) {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("buffered-recovery.db").display()
        );
        let mut state = AppState::initialize(crate::config::Config::for_test(database_url.clone()))
            .await
            .unwrap();
        if training {
            state.archive = crate::archive::ArchiveStore::bound_staging_memory_for_test();
            state.db = state.db.clone().with_archive(state.archive.clone());
            state.persistence_db = state
                .persistence_db
                .clone()
                .with_archive(state.archive.clone());
        }
        let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
        let identity = crate::db::ArchiveSpoolIdentity {
            request_id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
            reservation_id: Uuid::new_v4(),
        };
        sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id) VALUES ($1, $2, $3, 1, 'openai', 'test', 0, 0, 0, 'inline-json:{}', $4)")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string())
            .bind(Uuid::new_v4().to_string()).bind(identity.reservation_id.to_string())
            .execute(&pool).await.unwrap();
        sqlx::query("UPDATE request_records SET completed_at = 2 WHERE id = $1")
            .bind(identity.request_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TRIGGER pause_buffered_capture BEFORE UPDATE OF response_object ON request_records BEGIN SELECT RAISE(ABORT, 'injected metadata outage'); END")
            .execute(&pool).await.unwrap();
        let jobs = state
            .persistence
            .jobs
            .clone()
            .acquire_many_owned(JOBS as u32)
            .await
            .unwrap();
        let memory = state.proxy_memory_budget.reservation();
        assert!(memory.reserve_buffered_response(64 * 1024, tokio::time::Instant::now()));
        let body = Bytes::from_static(br#"{"choices":[{"message":{"role":"assistant","content":"complete answer","tool_calls":[{"id":"call","type":"function","function":{"name":"search","arguments":"{}"}}]}}],"provider_field":"original"}"#);
        capture(
            &state,
            identity,
            crate::response_archive_spool::BufferedArchivePurpose::Response,
            body.clone(),
            memory,
        );
        assert_eq!(state.persistence.rejected.load(Ordering::Relaxed), 0);
        assert_eq!(state.persistence.archives.load(Ordering::Acquire), 1);
        assert!(state.proxy_memory_budget.snapshot().0 > 0);
        // No await since capture: the writer has not even been polled yet.
        let mut shutdown = Box::pin(state.drain_proxy_tasks());
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        let cleanup = &state.persistence.buffered_cleanup;
        cleanup.fail.store(true, Ordering::Release);
        drop(jobs);
        tokio::time::timeout(Duration::from_secs(5), async {
            while state.persistence.failed.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            state.proxy_memory_budget.snapshot().0,
            0,
            "durable raw capture releases frontend body budget before metadata recovers"
        );
        let durable = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .expect("metadata failure must retain the published raw root");
        assert_eq!(
            durable.blake3_digest,
            blake3::hash(&body).to_hex().to_string()
        );
        assert_eq!(
            state.persistence.archives.load(Ordering::Acquire),
            1,
            "metadata binding remains outstanding after body handoff"
        );
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        sqlx::query("DROP TRIGGER pause_buffered_capture")
            .execute(&pool)
            .await
            .unwrap();
        let binding_failures = state.persistence.failed.load(Ordering::Relaxed) as u32;
        advance_buffered_retry(identity.request_id, binding_failures).await;
        let staging_key = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(key) = cleanup.attempts.lock().unwrap().first().copied() {
                    break key;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let bound: String =
            sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(bound, durable.object_locator);
        assert_eq!(state.persistence.jobs.available_permits(), JOBS);
        assert!(
            !state
                .archive
                .archive_staging_segment_is_empty(staging_key)
                .await
                .unwrap()
        );
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        cleanup.fail.store(false, Ordering::Release);
        let cleanup_failures = cleanup.attempts.lock().unwrap().len() as u32;
        advance_buffered_retry(identity.request_id, cleanup_failures).await;
        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .expect("shutdown waits for the original staging key to be cleaned");
        {
            let attempts = cleanup.attempts.lock().unwrap();
            assert!(attempts.len() >= 2);
            assert!(attempts.iter().all(|key| *key == staging_key));
        }
        let metrics = state.archive.readiness_metrics();
        let mut copies = metrics.lines().filter(|line| {
            line.starts_with("memeloop_token_center_archive_logical_operations_total{")
                && line.contains("operation=\"copy\"")
        });
        assert!(copies.next().is_some_and(|line| line.ends_with("} 1")));
        assert!(
            copies.next().is_none(),
            "cleanup retries never copy the body again"
        );
        assert!(
            state
                .archive
                .archive_staging_segment_is_empty(staging_key)
                .await
                .unwrap()
        );
        state.persistence.drain_for_test().await;
        let reference = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reference.blake3_digest,
            blake3::hash(&body).to_hex().to_string()
        );
        let encrypted_chunks: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spool_chunks")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(encrypted_chunks, 0);
        let locator: String =
            sqlx::query_scalar("SELECT response_object FROM request_records WHERE id = $1")
                .bind(identity.request_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state.archive.get(&locator).await.unwrap(), body);
        assert_eq!(locator.starts_with("stores/training/"), training);
        if training {
            let bare = locator.splitn(4, '/').nth(3).unwrap();
            assert!(
                state.archive.head_size(bare).await.is_err(),
                "training body must not be copied into legacy CAS"
            );
        }

        assert!(!crate::response_archive_spool::process_one_for_test(&state).await);
        let retained: i64 = sqlx::query_scalar(
            "SELECT cipher_bytes FROM response_archive_spool_budget WHERE singleton = 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(retained, 0);
        assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
        pool.close().await;
        state.db.close().await;
    }

    #[tokio::test]
    async fn observations_leave_existing_health_work_a_job_without_waiting() {
        let persistence = Arc::new(Persistence::default());
        let mut releases = Vec::new();
        for _ in 0..JOBS - 1 {
            let (release, wait) = tokio::sync::oneshot::channel::<()>();
            releases.push(release);
            assert!(persistence.submit_observation(1024, async move {
                let _ = wait.await;
                Ok(())
            }));
        }
        assert!(!persistence.submit_observation(1024, async {
            panic!("observation must not consume health headroom")
        }));
        assert_eq!(persistence.jobs.available_permits(), 1);
        let (published, health) = tokio::sync::oneshot::channel();
        assert!(persistence.submit(4096, async move {
            published.send(()).unwrap();
            Ok(())
        }));
        health.await.unwrap();
        drop(releases);
        persistence.drain_for_test().await;
        assert_eq!(persistence.jobs.available_permits(), JOBS);
        assert_eq!(persistence.bytes.available_permits(), BYTES);
    }

    #[tokio::test]
    async fn deferred_persistence_has_no_waiting_jobs_when_saturated() {
        let persistence = Arc::new(Persistence::default());
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        for _ in 0..JOBS {
            let gate = gate.clone();
            assert!(persistence.submit(1024, async move {
                gate.acquire().await.unwrap().forget();
                Ok(())
            }));
        }
        assert!(!persistence.submit(1024, async { panic!("rejected work must never run") }));
        assert_eq!(persistence.jobs.available_permits(), 0);
        assert_eq!(persistence.bytes.available_permits(), BYTES - JOBS * 1024);
        assert!(persistence.render().contains("outcome=\"capacity\"} 1"));
        gate.add_permits(JOBS);
        tokio::time::timeout(Duration::from_secs(1), async {
            while persistence.jobs.available_permits() != JOBS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn deferred_persistence_releases_capacity_after_failure_and_rejects_oversize() {
        let persistence = Arc::new(Persistence::default());
        assert!(!persistence.submit(BYTES + 1, async { Ok(()) }));
        let held = persistence.bytes.clone().try_acquire_owned().unwrap();
        assert!(!persistence.submit(BYTES, async { panic!("partial acquisition rejects work") }));
        assert_eq!(persistence.bytes.available_permits(), BYTES - 1);
        assert_eq!(persistence.jobs.available_permits(), JOBS);
        drop(held);
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        assert!(persistence.submit(BYTES, async move {
            wait.await.unwrap();
            Err(AppError::internal(
                "persistence_deferred_persistence_releases_capacity_after_failure",
            ))
        }));
        assert_eq!(persistence.bytes.available_permits(), 0);
        assert!(!persistence.submit(1, async { panic!("full byte envelope rejects work") }));
        assert_eq!(persistence.jobs.available_permits(), JOBS - 1);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while persistence.jobs.available_permits() != JOBS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(persistence.bytes.available_permits(), BYTES);
        assert!(persistence.render().contains("outcome=\"failed\"} 1"));
    }
}
