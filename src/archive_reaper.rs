//! Independent durable cleanup loop for archive staging attempts.
//!
//! Database claims and reference proofs finish before object-store I/O begins.
//! Every object operation is bounded well inside the cleanup lease, and the
//! database fences the final transition if the lease nevertheless expires.

use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use tokio::sync::watch;

use crate::{
    archive::{ArchiveStagingObjectStore, ArchiveStore},
    archive_staging::{
        ARCHIVE_STAGING_CLEANUP_HEARTBEAT_MILLIS, ARCHIVE_STAGING_CLEANUP_LEASE_MILLIS,
        ArchiveStagingCleanupErrorCode, ArchiveStagingCleanupLease, ArchiveStagingEmptyResult,
        ArchiveStagingLeaseOwner, ArchiveStagingReferenceProof,
    },
    db::Database,
    error::AppError,
    request_history::ClickHouse,
};

pub const ARCHIVE_REAPER_INTERVAL: Duration = Duration::from_secs(10);
pub const ARCHIVE_REAPER_OPERATION_TIMEOUT: Duration = Duration::from_secs(15);
pub const ARCHIVE_REAPER_CLAIM_BATCH: usize = 4;

// Do not use reader_from_env here: the service client intentionally supports
// a shared account and default credentials. Neither is a verification role.
fn request_copy_reader(
    get: impl Fn(&str) -> Option<String>,
) -> Result<impl FnOnce(&Database) -> Result<ClickHouse, AppError>, AppError> {
    let required = |name: &str| {
        get(name)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| AppError::storage("request_copy_reader_unavailable"))
    };
    let endpoint = required("MTC_REQUEST_HISTORY_URL")?;
    let database = required("MTC_REQUEST_HISTORY_DATABASE")?;
    let user = required("MTC_REQUEST_HISTORY_READER_USER")?;
    if user.trim().eq_ignore_ascii_case("default") {
        return Err(AppError::storage("request_copy_reader_unavailable"));
    }
    let password = required("MTC_REQUEST_HISTORY_READER_PASSWORD")?;
    Ok(move |db: &Database| {
        ClickHouse::new(
            db.http_clients
                .handle(crate::http_settings::HttpPurpose::General),
            &endpoint,
            database,
            user,
            password,
        )
        .map_err(AppError::from)
    })
}

/// Inspect one reviewed copy without constructing a reaper or a cleanup owner.
/// This is a readback, not a delivery receipt or authorization to retire.
pub async fn verify_request_copy_read_only(
    config: crate::config::Config,
    exact: &crate::db::ExactRequestArchiveCopy,
    request_id: uuid::Uuid,
    expected_revision: i64,
) -> Result<bool, AppError> {
    let reader = request_copy_reader(|name| std::env::var(name).ok())?;
    verify_request_copy_with_reader(config, exact, request_id, expected_revision, reader).await
}

pub(crate) async fn verify_request_copy_with_reader(
    mut config: crate::config::Config,
    exact: &crate::db::ExactRequestArchiveCopy,
    request_id: uuid::Uuid,
    expected_revision: i64,
    reader: impl FnOnce(&Database) -> Result<ClickHouse, AppError>,
) -> Result<bool, AppError> {
    if exact.request_id != request_id || expected_revision <= 0 {
        return Ok(false);
    }
    // SQLite startup sets WAL and local archive startup may create directories.
    // Apply the PostgreSQL guard at connection startup, including replacement
    // sockets, before the reviewed reader opens any stores.
    let mut url = url::Url::parse(&config.database_url)
        .map_err(|_| AppError::storage("request_copy_read_only_database"))?;
    if !matches!(url.scheme(), "postgres" | "postgresql")
        || !matches!(config.archive_backend, crate::config::ArchiveBackend::S3)
    {
        return Ok(false);
    }
    url.query_pairs_mut()
        .append_pair("options", "-cdefault_transaction_read_only=on");
    config.database_url = url.into();
    // The long-lived worker retries initial pool timeouts indefinitely.
    // A one-shot inspection must return an unverified result instead.
    let (db, _) = tokio::time::timeout(
        ARCHIVE_REAPER_OPERATION_TIMEOUT,
        crate::worker::connect_reviewed_session_archive(&config),
    )
    .await
    .map_err(|_| AppError::storage("request_copy_reader_startup_timeout"))??;
    let reader = reader(&db)?;
    db.verify_request_copy_read_only(exact, &reader, expected_revision)
        .await
}

// Only crash recovery needs prefix discovery. Normal publication and carrier
// release use exact keys; SQL cleanup has its own independent drain loop.
const MAX_DISCOVERY_DELAY: Duration = Duration::from_secs(300);

#[derive(Clone, Copy)]
enum Discovery {
    Source,
    Carrier,
}

fn discovery_delay(previous: Duration, elapsed: Duration, cleared: u64) -> Duration {
    // A costly walk should spend at least four times its duration asleep
    // (up to the discovery cap), even if it found a little work.
    let delay = if cleared == 0 {
        previous.saturating_mul(2)
    } else {
        ARCHIVE_REAPER_INTERVAL
    };
    delay
        .max(elapsed.saturating_mul(4))
        .min(MAX_DISCOVERY_DELAY)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ArchiveReaperPass {
    pub promoted: u64,
    pub claimed: u64,
    pub cleaned: u64,
    pub protected: u64,
    pub observed_empty: u64,
}

impl ArchiveReaperPass {
    fn should_drain(self) -> bool {
        // Both reference backoff and first-empty verification move a row
        // out of the due queue. Do not spin on a batch of actual failures.
        self.claimed == ARCHIVE_REAPER_CLAIM_BATCH as u64
            && self.cleaned + self.protected + self.observed_empty > 0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewedStagingCleanup {
    Protected,
    RetryLater,
    FirstEmpty,
    Cleaned,
}

#[derive(Clone)]
pub struct ArchiveReaper {
    database: Database,
    archive: Arc<dyn ArchiveStagingObjectStore>,
    owner: ArchiveStagingLeaseOwner,
}

impl ArchiveReaper {
    pub fn new(database: Database, archive: ArchiveStore, owner: ArchiveStagingLeaseOwner) -> Self {
        Self::with_store(database, Arc::new(archive), owner)
    }

    /// Allows an object-store adapter to preserve the same typed deletion
    /// boundary. This is also the failure-injection seam for reaper tests.
    pub fn with_store(
        database: Database,
        archive: Arc<dyn ArchiveStagingObjectStore>,
        owner: ArchiveStagingLeaseOwner,
    ) -> Self {
        Self {
            database,
            archive,
            owner,
        }
    }

    /// Commit a verified hold only. The original store's worker performs both
    /// empty observations through the normal exact cleanup lease.
    pub async fn prepare_reviewed_staging(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
        attempt: uuid::Uuid,
        file: &std::path::Path,
    ) -> Result<bool, AppError> {
        Ok(self
            .database
            .prepare_reviewed_staging_cleanup(exact, attempt, Some(file))
            .await?
            .is_some())
    }

    pub async fn reap_reviewed_staging(
        &self,
        exact: &crate::db::ExactSecondaryBodyClaim,
        attempt: uuid::Uuid,
    ) -> Result<ReviewedStagingCleanup, AppError> {
        let Some((key, marker, cleaned)) = self
            .database
            .prepare_reviewed_staging_cleanup(exact, attempt, None)
            .await?
        else {
            return Ok(ReviewedStagingCleanup::Protected);
        };
        if cleaned {
            return Ok(ReviewedStagingCleanup::Cleaned);
        }
        self.cleanup_reviewed(key, &marker).await
    }

    pub async fn reap_reviewed_request_copy(
        &self,
        exact: &crate::db::ExactRequestArchiveCopy,
        attempt: uuid::Uuid,
    ) -> Result<ReviewedStagingCleanup, AppError> {
        if attempt != exact.request_id
            || exact.lease_owner.is_some()
            || !self
                .database
                .exact_request_archive_copy_is_bound(exact)
                .await?
        {
            return Ok(ReviewedStagingCleanup::Protected);
        }
        let reader = crate::request_history::ClickHouse::reader_from_env(
            self.database
                .http_clients
                .handle(crate::http_settings::HttpPurpose::General),
        )?
        .ok_or_else(|| AppError::storage("exact_session_body_history_reader_unavailable"))?;
        let Some(marker) = self
            .database
            .confirm_request_copy_readback(exact, &reader)
            .await?
        else {
            return Ok(ReviewedStagingCleanup::Protected);
        };
        let Some(row) = self.database.archive_staging_attempt(attempt).await? else {
            return Ok(ReviewedStagingCleanup::Protected);
        };
        if row.state == crate::archive_staging::ArchiveStagingState::Cleaned {
            return Ok(ReviewedStagingCleanup::Cleaned);
        }
        self.cleanup_reviewed(row.key, &marker).await
    }

    async fn cleanup_reviewed(
        &self,
        key: crate::archive_staging::ArchiveStagingKey,
        marker: &str,
    ) -> Result<ReviewedStagingCleanup, AppError> {
        if key.backend_identity.is_none() && self.archive.legacy_staging_frozen() {
            return Ok(ReviewedStagingCleanup::Protected);
        }
        let Some(lease) = self
            .database
            .claim_reviewed_staging_cleanup(self.owner.clone(), key, marker)
            .await?
        else {
            return Ok(ReviewedStagingCleanup::RetryLater);
        };
        Ok(match self.cleanup_claim(lease).await {
            CleanupClaimResult::Cleaned => ReviewedStagingCleanup::Cleaned,
            CleanupClaimResult::ObservedEmpty => ReviewedStagingCleanup::FirstEmpty,
            CleanupClaimResult::Protected => ReviewedStagingCleanup::Protected,
            CleanupClaimResult::Failed => ReviewedStagingCleanup::RetryLater,
        })
    }

    async fn retry_carrier_releases(&self) -> u64 {
        self.archive
            .reap_released_carrier_objects(&self.database)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(
                    stage = "carrier_cleanup",
                    error_category = error.diagnostic_category(),
                    "released carrier cleanup deferred"
                );
                0
            })
    }

    pub async fn reap_once(&self) -> Result<ArchiveReaperPass, AppError> {
        let (_, pass) = tokio::join!(self.retry_carrier_releases(), self.promote_and_clean());
        let pass = pass?;
        self.retire_page().await;
        Ok(pass)
    }

    async fn promote_and_clean(&self) -> Result<ArchiveReaperPass, AppError> {
        let promoted = self
            .database
            .promote_stale_archive_staging_attempts()
            .await?;
        let mut pass = self.cleanup_batch().await?;
        pass.promoted = promoted;
        Ok(pass)
    }

    async fn retire_page(&self) -> bool {
        self.database
            .recover_semantic_raw_retirement()
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(
                    error_category = error.diagnostic_category(),
                    "semantic raw retirement remains pending"
                );
                false
            })
    }

    async fn cleanup_batch(&self) -> Result<ArchiveReaperPass, AppError> {
        let mut pass = ArchiveReaperPass::default();
        while (pass.claimed as usize) < ARCHIVE_REAPER_CLAIM_BATCH {
            let leases = self
                .database
                .claim_archive_staging_cleanup_batch(
                    self.owner.clone(),
                    ARCHIVE_REAPER_CLAIM_BATCH - pass.claimed as usize,
                    self.archive.legacy_staging_frozen(),
                )
                .await?;
            if leases.is_empty() {
                break;
            }
            let mut results = futures_util::stream::iter(leases)
                .map(|lease| self.cleanup_claim(lease))
                .buffer_unordered(ARCHIVE_REAPER_CLAIM_BATCH);
            while let Some(result) = results.next().await {
                pass.claimed += 1;
                match result {
                    CleanupClaimResult::Cleaned => pass.cleaned += 1,
                    CleanupClaimResult::Protected => pass.protected += 1,
                    CleanupClaimResult::ObservedEmpty => pass.observed_empty += 1,
                    CleanupClaimResult::Failed => {}
                }
            }
        }
        Ok(pass)
    }

    pub(crate) async fn replay_source_scan(&self) -> Result<u64, AppError> {
        let archive = self.database.body_archive()?;
        let concurrency = self.database.auxiliary_pool_max_connections() as usize;
        let cleared = archive
            .source_recovery_scan()
            .map(|entry| async move {
                let replay = async { self.database.replay_listed_source_receipt(entry?).await };
                match tokio::time::timeout(ARCHIVE_REAPER_OPERATION_TIMEOUT, replay).await {
                    Ok(Ok(cleared)) => return u64::from(cleared),
                    Ok(Err(error)) => tracing::warn!(
                        error_category = error.diagnostic_category(),
                        "request original retained for recovery"
                    ),
                    Err(_) => tracing::warn!(
                        "request original recovery attempt timed out; inbox retained"
                    ),
                }
                0
            })
            .buffer_unordered(concurrency.max(1))
            .fold(0_u64, |total, count| std::future::ready(total + count))
            .await;
        Ok(cleared)
    }

    // Finish the listing before revisiting conflicts. Cleanup leases and the
    // periodic scan delay never sit between two pages of pending receipts.
    async fn run_discovery(&self, kind: Discovery) {
        let mut delay = ARCHIVE_REAPER_INTERVAL;
        let stage = match kind {
            Discovery::Source => "source_recovery",
            Discovery::Carrier => "carrier_cleanup",
        };
        loop {
            let started = tokio::time::Instant::now();
            let cleared = match kind {
                Discovery::Carrier => self.retry_carrier_releases().await,
                Discovery::Source => self.replay_source_scan().await.unwrap_or_else(|error| {
                    tracing::warn!(
                        error_category = error.diagnostic_category(),
                        "request original recovery inbox deferred"
                    );
                    0
                }),
            };
            let elapsed = started.elapsed();
            delay = discovery_delay(delay, elapsed, cleared);
            tracing::debug!(
                stage,
                cleared,
                elapsed_ms = elapsed.as_millis() as u64,
                delay_ms = delay.as_millis() as u64,
                "archive discovery pass complete"
            );
            tokio::time::sleep(delay).await;
        }
    }

    /// Runs independently from generation processing until shutdown is
    /// requested. Shutdown cancels the current pass; a claimed row remains
    /// durably leased for later recovery and cannot be incorrectly finalized.
    /// No in-memory SQL transaction spans the cancellable object-store I/O.
    pub async fn run(&self, shutdown: watch::Receiver<bool>) {
        if *shutdown.borrow() {
            return;
        }
        tokio::select! {
            biased;
            _ = self.run_cleanup(shutdown) => {}
            _ = self.run_discovery(Discovery::Source) => {}
            _ = self.run_discovery(Discovery::Carrier) => {}
        }
    }

    async fn run_cleanup(&self, mut shutdown: watch::Receiver<bool>) {
        let mut interval = tokio::time::interval(ARCHIVE_REAPER_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut drain_cleanup = false;
        let mut drain_retirement = false;
        loop {
            let full_pass = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                    continue;
                }
                _ = interval.tick() => true,
                _ = tokio::task::yield_now(), if drain_cleanup || drain_retirement => false,
            };
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                result = async {
                    // Reuse this serial lane and its existing connection budget.
                    // Only the periodic pass promotes stale work. Each follow-up
                    // reads a fresh page; never reuse a pre-ACK source snapshot.
                    let cleanup = if full_pass {
                        self.promote_and_clean().await
                    } else if drain_cleanup {
                        self.cleanup_batch().await
                    } else {
                        Ok(ArchiveReaperPass::default())
                    };
                    let retirement = (full_pass || drain_retirement) && self.retire_page().await;
                    (cleanup, retirement)
                } => {
                    let (cleanup, retirement) = result;
                    drain_cleanup = matches!(cleanup, Ok(pass) if pass.should_drain());
                    drain_retirement = retirement;
                    if cleanup.is_err() {
                        tracing::error!(error_code = "reaper_pass_failed", "archive staging reaper pass failed");
                    }
                }
            }
        }
    }

    async fn cleanup_claim(&self, lease: ArchiveStagingCleanupLease) -> CleanupClaimResult {
        let failure_lease = lease.clone();
        let proof = match self
            .database
            .prove_archive_staging_unreferenced(lease)
            .await
        {
            Ok(ArchiveStagingReferenceProof::Unreferenced(proof)) => *proof,
            Ok(ArchiveStagingReferenceProof::Protected { .. }) => {
                // The proof method already released the lease and persisted the
                // fixed `reference_present` code plus backoff.
                return CleanupClaimResult::Protected;
            }
            Err(_error) => {
                self.persist_failure(
                    &failure_lease,
                    ArchiveStagingCleanupErrorCode::ReferenceCheckFailed,
                )
                .await;
                return CleanupClaimResult::Failed;
            }
        };

        let key = failure_lease.attempt.key;
        // Historical readback includes ClickHouse, archive reads and a fresh
        // database reference proof. Give deletion its own operation window.
        if proof.historical_locator.is_some() {
            let readback = tokio::time::timeout(
                Duration::from_millis(ARCHIVE_STAGING_CLEANUP_HEARTBEAT_MILLIS as u64),
                self.database.reviewed_staging_root_is_readable(&proof),
            )
            .await;
            if !matches!(readback, Ok(Ok(true))) {
                self.persist_failure(
                    &failure_lease,
                    ArchiveStagingCleanupErrorCode::VerificationFailed,
                )
                .await;
                return CleanupClaimResult::Failed;
            }
        }
        let store_result = tokio::time::timeout(ARCHIVE_REAPER_OPERATION_TIMEOUT, async {
            if let Some(locator) = proof.historical_locator.as_deref() {
                return match self
                    .archive
                    .delete_and_verify_archive_staging_object(key, locator)
                    .await
                {
                    Ok(true) => Ok(()),
                    Ok(false) | Err(_) => Err(ArchiveStagingCleanupErrorCode::VerificationFailed),
                };
            }
            self.archive
                .delete_archive_staging_segment(key)
                .await
                .map_err(|_| ArchiveStagingCleanupErrorCode::DeleteFailed)?;
            match self.archive.archive_staging_segment_is_empty(key).await {
                Ok(true) => Ok(()),
                Ok(false) | Err(_) => Err(ArchiveStagingCleanupErrorCode::VerificationFailed),
            }
        })
        .await;

        match store_result {
            Err(_) => {
                self.persist_failure(
                    &failure_lease,
                    ArchiveStagingCleanupErrorCode::ObjectStoreUnavailable,
                )
                .await;
                CleanupClaimResult::Failed
            }
            Ok(Err(code)) => {
                self.persist_failure(&failure_lease, code).await;
                CleanupClaimResult::Failed
            }
            Ok(Ok(())) => match self.database.record_archive_staging_empty(proof).await {
                Ok(ArchiveStagingEmptyResult::Cleaned) => CleanupClaimResult::Cleaned,
                Ok(ArchiveStagingEmptyResult::FirstObservation { .. }) => {
                    CleanupClaimResult::ObservedEmpty
                }
                Err(_error) => {
                    // The database is the final lease fence. Never compensate a
                    // rejected finalize with an unfenced state transition.
                    tracing::error!(
                        error_code = "cleanup_finalize_fenced",
                        "archive staging cleanup finalize was rejected"
                    );
                    CleanupClaimResult::Failed
                }
            },
        }
    }

    async fn persist_failure(
        &self,
        lease: &ArchiveStagingCleanupLease,
        code: ArchiveStagingCleanupErrorCode,
    ) {
        if self
            .database
            .record_archive_staging_cleanup_failure(lease, code)
            .await
            .is_err()
        {
            tracing::error!(
                error_code = "cleanup_failure_fenced",
                "archive staging cleanup failure could not be persisted"
            );
            return;
        }
        tracing::warn!(
            error_code = code.as_str(),
            "archive staging cleanup will retry"
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CleanupClaimResult {
    Protected,
    ObservedEmpty,
    Cleaned,
    Failed,
}

const _: () = assert!(
    ARCHIVE_REAPER_OPERATION_TIMEOUT.as_millis() < ARCHIVE_STAGING_CLEANUP_HEARTBEAT_MILLIS as u128
        && ARCHIVE_REAPER_OPERATION_TIMEOUT.as_millis()
            + (ARCHIVE_STAGING_CLEANUP_HEARTBEAT_MILLIS as u128)
            < ARCHIVE_STAGING_CLEANUP_LEASE_MILLIS as u128
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_copy_reader_requires_explicit_reader_settings_only() {
        let settings = |user: Option<&str>, password: Option<&str>| {
            request_copy_reader(|name| match name {
                "MTC_REQUEST_HISTORY_URL" => Some("http://localhost".into()),
                "MTC_REQUEST_HISTORY_DATABASE" => Some("history".into()),
                "MTC_REQUEST_HISTORY_READER_USER" => user.map(str::to_owned),
                "MTC_REQUEST_HISTORY_READER_PASSWORD" => password.map(str::to_owned),
                _ => panic!("verification must not consult shared or writer settings"),
            })
            .is_ok()
        };
        assert!(settings(Some("reader"), Some("fixture")));
        for user in [None, Some(" "), Some("default")] {
            assert!(!settings(user, Some("fixture")));
        }
        for password in [None, Some("")] {
            assert!(!settings(Some("reader"), password));
        }
    }

    #[test]
    fn idle_discovery_backs_off_without_disabling_historical_recovery() {
        let mut delay = ARCHIVE_REAPER_INTERVAL;
        for seconds in [20, 40, 80, 160, 300, 300] {
            delay = discovery_delay(delay, Duration::ZERO, 0);
            assert_eq!(delay, Duration::from_secs(seconds));
        }
        assert_eq!(
            discovery_delay(delay, Duration::ZERO, 1),
            ARCHIVE_REAPER_INTERVAL
        );
    }

    #[test]
    fn slow_discovery_rests_even_when_it_cleared_work() {
        let slow = Duration::from_secs(25);
        let delay = discovery_delay(ARCHIVE_REAPER_INTERVAL, slow, 1);
        assert_eq!(delay, Duration::from_secs(100));
        assert_eq!(discovery_delay(delay, slow, 0), Duration::from_secs(200));
        assert_eq!(
            discovery_delay(delay, Duration::MAX, 1),
            MAX_DISCOVERY_DELAY
        );
    }
}
