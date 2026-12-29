use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use super::request_pool::RequestPool as AnyPool;
use crate::gateway_body::request_spool::source_retry_delay;
#[cfg(test)]
use bytes::Bytes;
use sqlx::{Row, any::AnyPoolOptions};
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use super::{
    AppError, ArchiveSpoolIdentity, Database, DatabaseBackend, RequestArchiveAdmission,
    StartProxyRequest, requests::StartedProxyRequest,
};
#[cfg(test)]
use crate::response_archive_spool::{BufferedArchive, BufferedArchivePurpose};

const TASK_LIMIT: usize = 16;
const BYTE_LIMIT: usize = 32 * 1024 * 1024;
// The locked subquery samples the lease clock only after any request writer
// has finished. A key-share lock alone would allow request_object to change.
const PG_SOURCE_OWNER: &str = "
    SELECT owned.*, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) AS now_ms
    FROM (
        SELECT created_at, key_id FROM request_records
        WHERE id = $1 AND tenant_id = $2 AND reservation_id = $3 AND request_object = $4
          AND created_at = $5 AND key_id = $6
        FOR NO KEY UPDATE
    ) owned";

fn source_write_lock(backend: DatabaseBackend) -> &'static str {
    match backend {
        DatabaseBackend::PostgreSql => " FOR NO KEY UPDATE",
        DatabaseBackend::Sqlite => "", // BEGIN IMMEDIATE already serializes writers.
    }
}

#[cfg(test)]
const JOB_TIMEOUT: Duration = Duration::from_secs(2);

tokio::task_local! {
    // Set only by a failed SQLite BEGIN, never by statements or COMMIT.
    static SOURCE_BEGIN_BUSY: Cell<bool>;
    static ARCHIVE_DEADLINE: (Arc<GatewayPersistence>, tokio::time::Instant);
}

#[cfg(test)]
tokio::task_local! {
    static TEST_EXISTING_ROOT_GATE: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

#[cfg(test)]
tokio::task_local! {
    static TEST_CAPTURE_BEFORE_DISPATCH: Arc<GatewayPersistence>;
    static TEST_SOURCE_POOL_TIMEOUT: Duration;
}

pub(super) struct GatewayPersistence {
    pub(super) pool: AnyPool,
    slots: Arc<Semaphore>,
    source_shutdown: tokio::sync::watch::Sender<bool>,
    bytes: Arc<Semaphore>,
    #[cfg(test)]
    writer: Arc<Semaphore>,
    accepted: AtomicU64,
    capacity: AtomicU64,
    failed: AtomicU64,
    retention_limit: AtomicU64,
    source_begin_retries: AtomicU64,
    #[cfg(test)]
    busy_retries: AtomicU64,
    #[cfg(test)]
    source_timeout: Duration,
}

impl GatewayPersistence {
    pub(super) fn new(
        url: &str,
        backend: DatabaseBackend,
        maximum_connections: u32,
    ) -> Result<Self, sqlx::Error> {
        let acquire_timeout = match backend {
            DatabaseBackend::PostgreSql => Duration::from_secs(30),
            DatabaseBackend::Sqlite => Duration::from_millis(250),
        };
        #[cfg(test)]
        let acquire_timeout = TEST_SOURCE_POOL_TIMEOUT
            .try_with(|timeout| *timeout)
            .unwrap_or(acquire_timeout);
        let application_name = super::postgres_application_name("mtc-gateway-archive");
        // Keep archive sessions isolated from foreground connections, within
        // the configured auxiliary connection budget. SQLite has one writer.
        let max_connections = match backend {
            DatabaseBackend::Sqlite => 1,
            DatabaseBackend::PostgreSql => maximum_connections,
        };
        let pool = AnyPoolOptions::new()
            .max_connections(max_connections)
            .test_before_acquire(matches!(backend, DatabaseBackend::Sqlite))
            .min_connections(0)
            .acquire_timeout(acquire_timeout)
            .idle_timeout(Some(Duration::from_secs(60)))
            .after_release(move |connection, _metadata| {
                Box::pin(
                    async move { Ok(super::request_connection::can_reuse(connection, backend)) },
                )
            })
            .after_connect(move |connection, _| {
                let application_name = application_name.clone();
                Box::pin(async move {
                    match backend {
                        DatabaseBackend::Sqlite => {
                            sqlx::query("PRAGMA busy_timeout = 100")
                                .execute(connection)
                                .await?;
                        }
                        DatabaseBackend::PostgreSql => {
                            super::initialize_postgres_connection(
                                connection,
                                &application_name,
                                super::ConnectionProfile::Serve,
                            )
                            .await?;
                        }
                    }
                    Ok(())
                })
            })
            .connect_lazy(url)?
            .into();
        Ok(Self {
            pool,
            slots: Arc::new(Semaphore::new(TASK_LIMIT)),
            source_shutdown: tokio::sync::watch::channel(false).0,
            bytes: Arc::new(Semaphore::new(BYTE_LIMIT)),
            #[cfg(test)]
            writer: Arc::new(Semaphore::new(1)),
            accepted: AtomicU64::new(0),
            capacity: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            retention_limit: AtomicU64::new(0),
            source_begin_retries: AtomicU64::new(0),
            #[cfg(test)]
            busy_retries: AtomicU64::new(0),
            #[cfg(test)]
            source_timeout: TEST_SOURCE_POOL_TIMEOUT
                .try_with(|timeout| *timeout)
                .unwrap_or(acquire_timeout),
        })
    }

    #[cfg(test)]
    fn fitting_byte_charge(bytes: usize) -> Option<u32> {
        if bytes > BYTE_LIMIT {
            return None;
        }
        u32::try_from(bytes).ok()
    }

    #[cfg(test)]
    fn try_admit(&self, bytes: usize) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let charge = Self::fitting_byte_charge(bytes)?;
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        let bytes = self.bytes.clone().try_acquire_many_owned(charge).ok()?;
        Some((slot, bytes))
    }

    /// Waits for a task slot, and for byte permits when the charge fits.
    /// A raw request JSON larger than the byte semaphore is still archived:
    /// those permits are process memory, not object storage, and waiting for
    /// more permits than the semaphore holds would never complete.
    #[cfg(test)]
    async fn acquire_archive_permits(
        &self,
        bytes: usize,
    ) -> (OwnedSemaphorePermit, Option<OwnedSemaphorePermit>) {
        let slot = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("gateway archive slot semaphore stays open");
        let bytes = match Self::fitting_byte_charge(bytes) {
            Some(charge) => Some(
                self.bytes
                    .clone()
                    .acquire_many_owned(charge)
                    .await
                    .expect("gateway archive byte semaphore stays open"),
            ),
            None => None,
        };
        (slot, bytes)
    }
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn with_source_pool_timeout_for_test<F: std::future::Future>(
        timeout: Duration,
        future: F,
    ) -> F::Output {
        TEST_SOURCE_POOL_TIMEOUT.scope(timeout, future).await
    }

    pub(crate) async fn start_proxy_request_with_source(
        &self,
        input: StartProxyRequest<'_>,
        source: &Arc<crate::gateway_body::request_spool::RequestSpool>,
        upstream_model: Option<&str>,
        output_token_limit: Option<i64>,
        owner: super::AdmissionOwner<'_>,
    ) -> Result<StartedProxyRequest, AppError> {
        let request_id = input.request_id;
        let tenant_id = input.key.tenant_id;
        if crate::gateway_body::request_spool::source_request_id(input.request_object)
            != Some(request_id)
            || source.object_locator() != Some(input.request_object)
        {
            return Err(AppError::internal("gateway_request_source_identity"));
        }
        #[cfg(test)]
        let capture_before_dispatch = TEST_CAPTURE_BEFORE_DISPATCH
            .try_with(|persistence| Arc::ptr_eq(persistence, &self.gateway_persistence))
            .unwrap_or(false);
        #[cfg(test)]
        let owner = match owner {
            super::AdmissionOwner::Dispatch(slot) if capture_before_dispatch => {
                super::AdmissionOwner::Initialize(slot.take())
            }
            owner => owner,
        };
        let started = self
            .start_proxy_forwarding_admission(input, upstream_model, output_token_limit, owner)
            .await?;
        self.gateway_persistence
            .accepted
            .fetch_add(1, Ordering::Relaxed);
        let identity = ArchiveSpoolIdentity {
            request_id,
            tenant_id,
            reservation_id: started.reservation.id,
        };
        source.retain_for_archive(self.clone(), identity);
        #[cfg(test)]
        if capture_before_dispatch {
            let success = source.upload_outcome().await;
            self.complete_request_source(
                identity,
                source.object_locator().unwrap(),
                source.len(),
                source.digest(),
                success,
            )
            .await;
        }
        Ok(StartedProxyRequest {
            archive_admission: RequestArchiveAdmission::Queued,
            ..started
        })
    }

    #[cfg(test)]
    pub(crate) async fn complete_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        success: bool,
    ) {
        if success {
            let (_, settlement) = self
                .publish_request_source(identity, locator, length, digest)
                .await;
            let Some(settlement) = settlement else { return };
            self.finish_request_source_metadata(
                identity,
                locator,
                length,
                digest,
                Some(settlement),
                self.request_source_completion().await,
            )
            .await;
            return;
        }
        self.finish_request_source_metadata(
            identity,
            locator,
            length,
            digest,
            None,
            self.request_source_completion().await,
        )
        .await;
    }

    /// A successful object-store Put is independent of the staging write lease.
    /// Recover its metadata without granting a fenced writer a new write lease.
    pub(crate) async fn finish_request_source_metadata(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        settlement: Option<crate::archive::RawPublicationSettlement>,
        permit: OwnedSemaphorePermit,
    ) {
        if matches!(
            settlement,
            Some(crate::archive::RawPublicationSettlement::Retired { .. })
        ) {
            self.complete_retired_request_source(identity, locator, length, digest, permit)
                .await;
        } else {
            self.complete_request_source_state(
                identity,
                locator,
                length,
                digest,
                settlement.is_some(),
                permit,
            )
            .await;
        }
    }

    // Verified retirement completes only this original source's temporary
    // metadata. It is not a new raw-root ACK and never writes bound_locator.
    async fn complete_retired_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        mut permit: OwnedSemaphorePermit,
    ) {
        let mut database = self.clone();
        database.pool = self.gateway_persistence.pool.clone();
        database.pool_role = "gateway_archive";
        let mut failures = 0;
        loop {
            match database
                .retire_request_source_metadata(identity, locator, length, digest)
                .await
            {
                Ok(_) => return,
                Err(error) => {
                    drop(permit);
                    tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(), "retired source metadata retained for retry");
                    tokio::time::sleep(source_retry_delay(identity.request_id, &mut failures))
                        .await;
                    permit = self.request_source_completion().await;
                }
            }
        }
    }

    async fn locked_source_owner(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        identity: ArchiveSpoolIdentity,
        locator: &str,
    ) -> Result<Option<sqlx::any::AnyRow>, sqlx::Error> {
        let request_id = identity.request_id.to_string();
        let tenant_id = identity.tenant_id.to_string();
        let query = match self.backend {
            DatabaseBackend::Sqlite => sqlx::query(
                "SELECT r.created_at, r.key_id, CAST((julianday('now') - 2440587.5) * 86400000 AS BIGINT) AS now_ms
                 FROM request_record_locators l JOIN request_records r
                   ON r.id = l.id AND r.tenant_id = l.tenant_id AND r.created_at = l.created_at AND r.key_id = l.key_id
                 WHERE l.id = $1 AND l.tenant_id = $2 AND r.reservation_id = $3 AND r.request_object = $4",
            )
            .bind(request_id)
            .bind(tenant_id)
            .bind(identity.reservation_id.to_string())
            .bind(locator),
            DatabaseBackend::PostgreSql => {
                // Resolve before planning and avoid a generic plan that locks unrelated partitions.
                let Some(record) = sqlx::query(
                    "SELECT created_at, key_id FROM request_record_locators WHERE id = $1 AND tenant_id = $2",
                )
                .bind(&request_id)
                .bind(&tenant_id)
                .fetch_optional(&mut **tx)
                .await? else {
                    return Ok(None);
                };
                sqlx::query(PG_SOURCE_OWNER)
                    .persistent(false)
                    .bind(request_id)
                    .bind(tenant_id)
                    .bind(identity.reservation_id.to_string())
                    .bind(locator)
                    .bind(record.try_get::<i64, _>("created_at")?)
                    .bind(record.try_get::<String, _>("key_id")?)
            }
        };
        query.fetch_optional(&mut **tx).await
    }

    async fn locked_source_stage(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        identity: ArchiveSpoolIdentity,
    ) -> Result<Option<sqlx::any::AnyRow>, sqlx::Error> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT state, lease_owner, lease_token, lease_expires_at, backend_identity
             FROM archive_staging_attempts WHERE attempt_id = $1 AND owner_kind = 'proxy_request'
               AND owner_id = $1 AND purpose = 'request' AND writer_owner = 'gateway-source'
               AND writer_token = $1{}",
            source_write_lock(self.backend)
        )))
        .bind(identity.request_id.to_string())
        .fetch_optional(&mut **tx)
        .await
    }

    async fn retire_request_source_metadata(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
    ) -> Result<bool, AppError> {
        let key = crate::gateway_body::request_spool::request_body_staging_key(locator)
            .filter(|key| key.owner.id() == identity.request_id)
            .ok_or_else(|| AppError::internal("gateway_request_source_identity"))?;
        let mut tx = self.begin_write_transaction().await?;
        let owned = self.locked_source_owner(&mut tx, identity, locator).await?;
        if owned.is_none() {
            return Ok(false);
        }
        // Match the existing request -> stage -> spool lock order.
        let stage = self.locked_source_stage(&mut tx, identity).await?;
        if let Some(stage) = stage
            && stage.try_get::<Option<String>, _>("backend_identity")?
                != key.backend_identity_text()
        {
            return Ok(false);
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT tenant_id,reservation_id,bound_locator,body_byte_count,body_blake3,cipher_bytes,chunk_count FROM request_archive_spools WHERE request_id=$1{}", source_write_lock(self.backend))))
            .bind(identity.request_id.to_string()).fetch_optional(&mut *tx).await?;
        if let Some(row) = row {
            let expected_digest = blake3::Hash::from_bytes(digest).to_hex().to_string();
            if row.try_get::<String, _>("tenant_id")? != identity.tenant_id.to_string()
                || row.try_get::<String, _>("reservation_id")?
                    != identity.reservation_id.to_string()
                || row
                    .try_get::<Option<String>, _>("bound_locator")?
                    .is_some_and(|value| value != locator)
                || row
                    .try_get::<Option<i64>, _>("body_byte_count")?
                    .is_some_and(|value| value != length as i64)
                || row
                    .try_get::<Option<String>, _>("body_blake3")?
                    .is_some_and(|value| value != expected_digest)
                || row.try_get::<i64, _>("cipher_bytes")? != 0
                || row.try_get::<i64, _>("chunk_count")? != 0
            {
                return Ok(false);
            }
            sqlx::query("DELETE FROM request_archive_spools WHERE request_id=$1 AND tenant_id=$2 AND reservation_id=$3")
                .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.reservation_id.to_string()).execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE archive_staging_attempts SET state='cleanup_pending',lease_owner=NULL,lease_token=NULL,lease_expires_at=NULL,next_cleanup_at=$2,updated_at=$2 WHERE attempt_id=$1 AND owner_kind='proxy_request' AND owner_id=$1 AND purpose='request' AND writer_owner='gateway-source' AND writer_token=$1 AND (backend_identity=$3 OR (backend_identity IS NULL AND $3 IS NULL)) AND state='writing'")
            .bind(identity.request_id.to_string()).bind(super::unix_millis()).bind(key.backend_identity_text()).execute(&mut *tx).await?;
        tx.commit().await?;
        #[cfg(test)]
        Self::semantic_coverage_test_boundary("retired_request_source_committed")?;
        Ok(true)
    }

    async fn complete_request_source_state(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        success: bool,
        mut permit: OwnedSemaphorePermit,
    ) {
        let mut failures = 0;
        loop {
            if self
                .persist_request_source(identity, locator, length, digest, Some(success), success)
                .await
                .is_some()
            {
                return;
            }
            drop(permit);
            tokio::time::sleep(source_retry_delay(identity.request_id, &mut failures)).await;
            permit = self.request_source_completion().await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn with_existing_source_root_gate<T>(
        entered: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        TEST_EXISTING_ROOT_GATE
            .scope((entered, resume), future)
            .await
    }

    /// The immutable root must not depend on optional SQL metadata capacity.
    pub(crate) async fn publish_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
    ) -> (
        crate::archive::CasArchiveObject,
        Option<crate::archive::RawPublicationSettlement>,
    ) {
        let mut failures = 0;
        loop {
            let mut verified = None;
            let persisted: Result<_, AppError> = async {
                let archive = self.body_archive()?;
                let expected_digest = blake3::Hash::from_bytes(digest).to_hex().to_string();
                if let Some(existing) = archive
                    .raw_capture_reference(identity.tenant_id, identity.request_id, "request")
                    .await?
                {
                    if existing.size_bytes != length as u64
                        || existing.blake3_digest != expected_digest
                    {
                        return Err(AppError::storage("request_source_root_conflict"));
                    }
                    #[cfg(test)]
                    if let Ok((entered, resume)) = TEST_EXISTING_ROOT_GATE.try_with(Clone::clone) {
                        entered.notify_one();
                        resume.notified().await;
                    }
                    archive
                        .verify_tenant_content(identity.tenant_id, &existing)
                        .await?;
                    verified = Some(existing.clone());
                    // Verification may race retirement. Resolve the typed
                    // outcome again instead of fabricating a Published ACK.
                    let settlement = archive.settle_raw_capture(identity.tenant_id, identity.request_id, "request", &existing).await?;
                    return Ok((existing, settlement));
                }
                let staged = crate::archive::StagedArchiveObject {
                    object_locator: locator.to_owned(),
                    size_bytes: length as u64,
                    blake3_digest: expected_digest,
                };
                let object = archive
                    .promote_staged_text_to_cas(identity.tenant_id, &staged)
                    .await?;
                verified = Some(object.clone());
                let settlement = archive
                    .settle_raw_capture(
                        identity.tenant_id,
                        identity.request_id,
                        "request",
                        &object,
                    )
                    .await?;
                if let crate::archive::RawPublicationSettlement::Retired { semantic_revision, semantic_leaf } = &settlement {
                    tracing::debug!(request_id = %identity.request_id, semantic_revision, %semantic_leaf, "late raw source settled by semantic retirement");
                }
                Ok((object, settlement))
            }
            .await;
            if let Ok(publication) = persisted {
                return (publication.0, Some(publication.1));
            }
            if let Ok(object) = self
                .try_hand_off_source(identity, locator, length, digest, verified.as_ref())
                .await
            {
                return (object, None);
            }
            let delay = source_retry_delay(identity.request_id, &mut failures);
            tracing::warn!(request_id = %identity.request_id, failures, retry_ms = delay.as_millis() as u64, "request object publication retained for retry");
            tokio::time::sleep(delay).await;
        }
    }

    pub(crate) async fn wait_request_source_upload(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        mut outcome: tokio::sync::watch::Receiver<Option<bool>>,
    ) -> Option<bool> {
        let mut failures = 0;
        loop {
            if let Some(success) = *outcome.borrow_and_update() {
                return Some(success);
            }
            // Upload completion must interrupt a metadata write waiting for the
            // archive pool; otherwise a durable object can retain raw memory
            // behind an unrelated database wait.
            let persisted = tokio::select! {
                biased;
                changed = outcome.changed() => {
                    if changed.is_err() { return None; }
                    if let Some(success) = *outcome.borrow_and_update() { return Some(success); }
                    continue;
                }
                result = self.persist_request_source(identity, locator, length, digest, None, false) => result,
            };
            let delay = match persisted {
                Some(false) => return None,
                Some(true) => {
                    failures = 0;
                    Duration::from_millis(
                        crate::archive_staging::ARCHIVE_STAGING_WRITE_HEARTBEAT_MILLIS as u64,
                    )
                }
                None => source_retry_delay(identity.request_id, &mut failures),
            };
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                changed = outcome.changed() => {
                    if changed.is_err() {
                        return None;
                    }
                    if let Some(success) = *outcome.borrow_and_update() {
                        return Some(success);
                    }
                }
            }
        }
    }

    async fn persist_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        success: Option<bool>,
        recovery: bool,
    ) -> Option<bool> {
        let mut database = self.clone();
        database.pool = self.gateway_persistence.pool.clone();
        database.pool_role = "gateway_archive";
        #[cfg(not(test))]
        let timeout = database.pool.options().get_acquire_timeout();
        #[cfg(test)]
        let timeout = self.gateway_persistence.source_timeout;
        let deadline = tokio::time::Instant::now() + timeout;
        // SQLx acquisition and the session statement/lock timeouts bound DB
        // work. Do not cancel the entire background transaction after two
        // seconds (including time queued for a connection): that
        // discards useful progress and races rollback/COMMIT acknowledgements.
        // The task-local deadline only bounds SQLite's busy-BEGIN retry.
        let (result, begin_busy) = SOURCE_BEGIN_BUSY
            .scope(Cell::new(false), async {
                let result = ARCHIVE_DEADLINE
                    .scope(
                        (self.gateway_persistence.clone(), deadline),
                        database.record_request_source_state(
                            identity, locator, length, digest, success, recovery,
                        ),
                    )
                    .await;
                (result, SOURCE_BEGIN_BUSY.with(Cell::get))
            })
            .await;
        match result {
            Ok(owned) => Some(owned),
            Err(_) if begin_busy => {
                // No transaction was obtained: the existing outer loop owns
                // backoff, with no connection or admission slot held here.
                self.gateway_persistence
                    .source_begin_retries
                    .fetch_add(1, Ordering::Relaxed);
                tracing::debug!(request_id = %identity.request_id, "request source metadata BEGIN busy; retained for retry");
                None
            }
            Err(error) => {
                self.gateway_persistence
                    .failed
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(), "request source metadata retained for retry");
                None
            }
        }
    }

    pub(crate) fn try_request_source_completion(&self) -> Option<OwnedSemaphorePermit> {
        self.gateway_persistence
            .slots
            .clone()
            .try_acquire_owned()
            .ok()
    }

    pub(crate) async fn drain_gateway_persistence(&self) {
        let _accepted = self
            .gateway_persistence
            .slots
            .acquire_many(TASK_LIMIT as u32)
            .await
            .expect("gateway persistence admission remains open during shutdown");
    }

    pub(crate) fn begin_source_shutdown(&self) {
        self.gateway_persistence.source_shutdown.send_replace(true);
    }

    pub(crate) fn is_source_shutdown_requested(&self) -> bool {
        *self.gateway_persistence.source_shutdown.borrow()
    }

    pub(crate) async fn source_shutdown_requested(&self) {
        let mut signal = self.gateway_persistence.source_shutdown.subscribe();
        let _ = signal.wait_for(|stopping| *stopping).await;
    }

    pub(crate) async fn hand_off_source_on_shutdown(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        verified: Option<&crate::archive::CasArchiveObject>,
    ) -> crate::archive::CasArchiveObject {
        let mut failures = 0;
        loop {
            let attempt = self
                .try_hand_off_source(identity, locator, length, digest, verified)
                .await;
            match attempt {
                Ok(object) => return object,
                Err(error) => {
                    tracing::warn!(request_id = %identity.request_id, error_category = error.diagnostic_category(), "shutdown retains request original pending durable recovery ACK")
                }
            }
            tokio::time::sleep(source_retry_delay(identity.request_id, &mut failures)).await;
        }
    }

    async fn try_hand_off_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        verified: Option<&crate::archive::CasArchiveObject>,
    ) -> Result<crate::archive::CasArchiveObject, AppError> {
        let archive = self.body_archive()?;
        let staged = crate::archive::StagedArchiveObject {
            object_locator: locator.to_owned(),
            size_bytes: length as u64,
            blake3_digest: blake3::Hash::from_bytes(digest).to_hex().to_string(),
        };
        let object = match verified {
            Some(object)
                if object.size_bytes == staged.size_bytes
                    && object.blake3_digest == staged.blake3_digest =>
            {
                object.clone()
            }
            _ => {
                archive
                    .promote_staged_text_to_cas(identity.tenant_id, &staged)
                    .await?
            }
        };
        archive
            .acknowledge_source_receipt(&crate::archive::request_source_recovery::SourceReceipt {
                version: 1,
                tenant_id: identity.tenant_id,
                request_id: identity.request_id,
                reservation_id: identity.reservation_id,
                staged_locator: locator.to_owned(),
                object: object.clone(),
                cleanup_attempt: None,
                response: None,
            })
            .await?;
        Ok::<_, AppError>(object)
    }

    pub(crate) async fn request_source_completion(&self) -> OwnedSemaphorePermit {
        self.gateway_persistence
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("gateway source completion semaphore stays open")
    }

    pub(crate) async fn record_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        success: bool,
    ) -> Result<(), AppError> {
        self.record_request_source_state(identity, locator, length, digest, Some(success), true)
            .await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn replay_source_receipt(&self, key: &str) -> Result<bool, AppError> {
        let entry = self.body_archive()?.source_entry(key).await?;
        self.replay_listed_source_receipt(entry).await
    }

    /// One cancellable recovery attempt, never a sleeping retry loop. A
    /// conflicting canonical root leaves both exact originals untouched.
    /// True only after durable retirement of the listed version. A retained receipt is
    /// durable work, not progress that warrants another immediate full LIST.
    pub(crate) async fn replay_listed_source_receipt(
        &self,
        entry: crate::archive::request_source_recovery::InboxEntry,
    ) -> Result<bool, AppError> {
        let archive = self.body_archive()?;
        let receipt = entry.read(archive).await?;
        // Verified immutable bytes let the replay worker retire only its private scratch.
        let mut held_carrier = false;
        if let Some(owner) = receipt.cleanup_owner()? {
            let key = owner.key()?;
            if !entry.carrier_held(archive, key) {
                held_carrier = self.historical_staging_retirement_held(key).await?;
                if !held_carrier {
                    archive.release_carrier_object(&owner).await?;
                }
            }
        }
        if let Some(target) = receipt.response {
            let id = ArchiveSpoolIdentity {
                request_id: receipt.request_id,
                tenant_id: receipt.tenant_id,
                reservation_id: receipt.reservation_id,
            };
            target.publish(archive, id, &receipt.object).await?;
            // The canonical root feeds the existing relational fields;
            // discarded attempts own their exact attempt root and no SQL row.
            return if held_carrier {
                Ok(false)
            } else {
                entry.retire(&receipt).await?;
                Ok(true)
            };
        }
        // Source CAS integrity is already verified. Retire only the private
        // scratch copy, even when canonical settlement below stays in conflict.
        let identity = ArchiveSpoolIdentity {
            request_id: receipt.request_id,
            tenant_id: receipt.tenant_id,
            reservation_id: receipt.reservation_id,
        };
        let length = usize::try_from(receipt.object.size_bytes)
            .map_err(|_| AppError::storage("request_source_recovery_length"))?;
        let digest = *blake3::Hash::from_hex(&receipt.object.blake3_digest)
            .map_err(|_| AppError::storage("request_source_recovery_digest"))?
            .as_bytes();
        let settlement = archive
            .settle_raw_capture(
                identity.tenant_id,
                identity.request_id,
                "request",
                &receipt.object,
            )
            .await?;
        let Some(_permit) = self.try_request_source_completion() else {
            return Ok(false);
        };
        let mut database = self.clone();
        database.pool = self.gateway_persistence.pool.clone();
        database.pool_role = "gateway_archive";
        let completed = match settlement {
            crate::archive::RawPublicationSettlement::Published => {
                database
                    .record_request_source_state(
                        identity,
                        &receipt.staged_locator,
                        length,
                        digest,
                        Some(true),
                        true,
                    )
                    .await?
            }
            crate::archive::RawPublicationSettlement::Retired { .. } => {
                database
                    .retire_request_source_metadata(
                        identity,
                        &receipt.staged_locator,
                        length,
                        digest,
                    )
                    .await?
            }
        };
        if completed && !held_carrier {
            entry.retire(&receipt).await?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) async fn recover_request_source(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
    ) -> Result<bool, AppError> {
        self.record_request_source_state(identity, locator, 0, [0; 32], Some(false), true)
            .await
    }

    pub(super) async fn record_request_source_state(
        &self,
        identity: ArchiveSpoolIdentity,
        locator: &str,
        length: usize,
        digest: [u8; 32],
        success: Option<bool>,
        recovery: bool,
    ) -> Result<bool, AppError> {
        let source_key = crate::gateway_body::request_spool::request_body_staging_key(locator)
            .filter(|key| key.owner.id() == identity.request_id)
            .ok_or_else(|| AppError::internal("gateway_request_source_identity"))?;
        let backend_identity = source_key.backend_identity_text();
        let mut transaction = self.begin_write_transaction().await.inspect_err(|error| {
            if matches!(self.backend, DatabaseBackend::Sqlite)
                && self.pool_role == "gateway_archive"
                && matches!(error, sqlx::Error::Database(error) if error.code().as_deref() == Some("5"))
            {
                let _ = SOURCE_BEGIN_BUSY.try_with(|busy| busy.set(true));
            }
        })?;
        let Some(owned) = self
            .locked_source_owner(&mut transaction, identity, locator)
            .await?
        else {
            return Ok(false);
        };
        let created_at: i64 = owned.try_get("created_at")?;
        let now: i64 = owned.try_get("now_ms")?;
        let expires_at =
            now.saturating_add(crate::archive_staging::ARCHIVE_STAGING_WRITE_LEASE_MILLIS);
        let inserted = sqlx::query("INSERT INTO archive_staging_attempts (attempt_id, owner_kind, owner_id, purpose, intent_digest, state, writer_owner, writer_token, lease_owner, lease_token, lease_expires_at, next_cleanup_at, created_at, updated_at, backend_identity) VALUES ($1, 'proxy_request', $1, 'request', $2, 'writing', 'gateway-source', $1, 'gateway-source', $1, $3, NULL, $4, $4, $5) ON CONFLICT(attempt_id) DO NOTHING RETURNING state, lease_owner, lease_token, lease_expires_at, backend_identity")
            .bind(identity.request_id.to_string()).bind(blake3::Hash::from_bytes(digest).to_hex().to_string())
            .bind(expires_at).bind(now).bind(&backend_identity)
            .fetch_optional(&mut *transaction).await?;
        let fresh = inserted.is_some();
        if recovery && success == Some(false) && fresh {
            transaction.commit().await?;
            return Ok(false);
        }
        let stage = match inserted {
            Some(row) => Some(row),
            None => self.locked_source_stage(&mut transaction, identity).await?,
        };
        let Some(stage) = stage else {
            return Ok(false);
        };
        if stage.try_get::<Option<String>, _>("backend_identity")? != backend_identity {
            return Err(AppError::Conflict(
                "request source staging backend changed".into(),
            ));
        }
        let writing = stage.try_get::<String, _>("state")? == "writing";
        let live = writing
            && stage
                .try_get::<Option<i64>, _>("lease_expires_at")?
                .is_some_and(|expiry| expiry > now);
        let existing: Option<String> = if success.is_some() || recovery {
            sqlx::query_scalar("SELECT state FROM request_archive_spools WHERE request_id = $1 AND tenant_id = $2 AND reservation_id = $3")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.reservation_id.to_string())
            .fetch_optional(&mut *transaction).await?
        } else {
            None
        };
        if recovery {
            if success == Some(false) && (live || existing.as_deref() == Some("bound")) {
                return Ok(false);
            }
            if existing.as_deref() == Some("gap") && success == Some(false) {
                return Ok(true);
            }
        } else {
            if !live
                || stage
                    .try_get::<Option<String>, _>("lease_owner")?
                    .as_deref()
                    != Some("gateway-source")
                || stage
                    .try_get::<Option<String>, _>("lease_token")?
                    .is_none_or(|token| token != identity.request_id.to_string())
            {
                // Stop the expired writer. The upload task retains the body
                // and moves it to an independently owned recovery location.
                return Ok(false);
            }
        }
        if success.is_some() {
            sqlx::query("UPDATE archive_staging_attempts SET state = 'cleanup_pending', lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL, next_cleanup_at = $2, updated_at = $2 WHERE attempt_id = $1")
                .bind(identity.request_id.to_string()).bind(now).execute(&mut *transaction).await?;
        } else if !fresh {
            sqlx::query("UPDATE archive_staging_attempts SET lease_expires_at = $2, updated_at = $3 WHERE attempt_id = $1 AND state = 'writing'")
                .bind(identity.request_id.to_string()).bind(expires_at).bind(now).execute(&mut *transaction).await?;
        }
        let changed = sqlx::query("INSERT INTO request_archive_spools (request_id, tenant_id, reservation_id, state, chunk_count, byte_count, cipher_bytes, attempts, next_attempt_at, created_at, updated_at, expires_at, cleaned_at, last_error_code, bound_locator, body_byte_count, body_blake3) VALUES ($1, $2, $3, $4, 0, 0, 0, 0, $5, $5, $5, $10, $5, $6, $7, $8, $9) ON CONFLICT(request_id) DO UPDATE SET state = excluded.state, bound_locator = excluded.bound_locator, last_error_code = excluded.last_error_code, updated_at = excluded.updated_at, body_byte_count = COALESCE(excluded.body_byte_count, request_archive_spools.body_byte_count), body_blake3 = COALESCE(excluded.body_blake3, request_archive_spools.body_blake3) WHERE request_archive_spools.tenant_id = excluded.tenant_id AND request_archive_spools.reservation_id = excluded.reservation_id AND request_archive_spools.cipher_bytes = 0 AND ((request_archive_spools.state = 'capturing' AND excluded.state IN ('bound', 'gap')) OR (request_archive_spools.state = 'gap' AND excluded.state = 'bound'))")
            .bind(identity.request_id.to_string()).bind(identity.tenant_id.to_string()).bind(identity.reservation_id.to_string())
            .bind(match success { Some(true) => "bound", Some(false) => "gap", None => "capturing" }).bind(now)
            .bind((success == Some(false)).then_some("capture_failed")).bind((success == Some(true)).then_some(locator))
            .bind((!recovery || success != Some(false)).then_some(i64::try_from(length).map_err(|_| AppError::internal("gateway_request_source_length"))?))
            .bind((!recovery || success != Some(false)).then(|| blake3::Hash::from_bytes(digest).to_hex().to_string())).bind(i64::MAX).execute(&mut *transaction).await?;
        if changed.rows_affected() == 1
            && let Some(success) = success
        {
            if success && (recovery || existing.as_deref() == Some("gap")) {
                // Serialize a late receipt with the worker finishing a missing-source
                // skip, including when that worker still holds the body lease.
                if matches!(self.backend, DatabaseBackend::PostgreSql) {
                    sqlx::query("SELECT request_id FROM conversation_projection_outbox WHERE request_id=$1 FOR UPDATE")
                        .bind(identity.request_id.to_string())
                        .fetch_optional(&mut *transaction)
                        .await?;
                }
                super::requests::conversations::reopen_empty_session_body(
                    &mut transaction,
                    identity.request_id,
                )
                .await?;
            }
            super::requests::conversations::wake_session_body_archive_in_transaction(
                &mut transaction,
                identity.request_id,
            )
            .await?;
            let key_id: String = owned.try_get("key_id")?;
            self.publish_request_source_event(
                &mut transaction,
                (identity.tenant_id, &key_id, identity.request_id),
                created_at,
                Some(existing.as_deref().unwrap_or("absent")),
                if success {
                    crate::db::history_immutable_outbox::ArchiveEventTransition::Bound
                } else {
                    crate::db::history_immutable_outbox::ArchiveEventTransition::Gap
                },
                now,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(true)
    }

    pub(super) async fn publish_request_source_event(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        (tenant_id, key_id, request_id): (uuid::Uuid, &str, uuid::Uuid),
        created_at: i64,
        gateway_transition_from: Option<&str>,
        transition: super::history_immutable_outbox::ArchiveEventTransition,
        now: i64,
    ) -> Result<(), AppError> {
        use super::history_immutable_outbox::{ArchiveEventTransition, EventDraft};
        let kind = match transition {
            ArchiveEventTransition::Bound => "archive_bound",
            ArchiveEventTransition::Gap => "archive_gap",
        };
        // The request row is already fenced. Read the receipt after that fence,
        // not from a pre-lock locator snapshot or a possibly retired spool.
        let receipt = if self.supports_request_bound_receipt()
            && matches!(transition, ArchiveEventTransition::Bound)
        {
            ", (SELECT request_bound_receipt FROM request_record_locators WHERE id=$4 AND tenant_id=$5 AND key_id=$6 AND created_at=$7) AS source_receipt"
        } else {
            ""
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(r#"SELECT CAST($1 AS TEXT) AS event_id, CAST(tenant_id AS TEXT) AS tenant_id, CAST(key_id AS TEXT) AS key_id, CAST(id AS TEXT) AS request_id, CAST($2 AS BIGINT) AS event_at, CAST($3 AS TEXT) AS event_kind, CAST(protocol AS TEXT) AS protocol, CAST(model AS TEXT) AS model, CAST(status_code AS BIGINT) AS status_code, CAST(duration_ms AS BIGINT) AS duration_ms, CAST(input_tokens AS BIGINT) AS input_tokens, CAST(output_tokens AS BIGINT) AS output_tokens, CAST(cost_micros AS BIGINT) AS cost_micros, CAST(error_code AS TEXT) AS error_code{receipt} FROM request_records WHERE id = $4 AND tenant_id = $5 AND key_id = $6 AND created_at = $7"#)))
            .bind(uuid::Uuid::nil().to_string()).bind(now).bind(kind)
            .bind(request_id.to_string()).bind(tenant_id.to_string()).bind(key_id).bind(created_at)
            .fetch_one(&mut **tx).await?;
        let state = if receipt.is_empty() {
            None
        } else {
            row.try_get::<Option<String>, _>("source_receipt")?
        };
        let pending_source = match state.as_deref() {
            Some("accepted") => return Ok(()),
            Some("pending") => Some(created_at),
            // A real gateway transition still owns its legacy publication.
            // A worker recovering missing metadata has no such evidence.
            None if gateway_transition_from.is_none() => return Ok(()),
            None => None,
            Some(_) => return Err(AppError::storage("invalid_request_bound_receipt")),
        };
        let prepared = EventDraft::from_row(&row)?.prepare(tx).await?;
        let inserted = self
            .accept_archive_event(
                tx,
                (
                    crate::response_archive_spool::BufferedArchivePurpose::Request,
                    transition,
                ),
                gateway_transition_from.unwrap_or("absent"),
                prepared,
                now,
                pending_source,
            )
            .await?;
        if inserted != 1 {
            return Err(AppError::internal("request_source_event_not_recorded"));
        }
        Ok(())
    }

    pub(super) fn gateway_archive_retry_deadline(&self) -> Option<tokio::time::Instant> {
        if self.pool_role != "gateway_archive" || !matches!(self.backend, DatabaseBackend::Sqlite) {
            return None;
        }
        ARCHIVE_DEADLINE
            .try_with(|(owner, deadline)| {
                Arc::ptr_eq(owner, &self.gateway_persistence).then_some(*deadline)
            })
            .ok()
            .flatten()
    }

    pub(super) async fn begin_gateway_archive_transaction(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<sqlx::Transaction<'static, sqlx::Any>, sqlx::Error> {
        if tokio::time::Instant::now() >= deadline {
            return Err(sqlx::Error::PoolTimedOut);
        }
        loop {
            let error = match self.pool.begin_with("BEGIN IMMEDIATE").await {
                Ok(transaction) => return Ok(transaction),
                Err(error) => error,
            };
            if !matches!(&error, sqlx::Error::Database(error) if error.code().as_deref() == Some("5"))
                || tokio::time::Instant::now() >= deadline
            {
                return Err(error);
            }
            #[cfg(test)]
            self.gateway_persistence
                .busy_retries
                .fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_millis(10)),
            )
            .await;
            if tokio::time::Instant::now() >= deadline {
                return Err(error);
            }
        }
    }

    pub(crate) fn gateway_persistence_metrics(&self) -> String {
        let persistence = &self.gateway_persistence;
        format!(
            "# TYPE memeloop_token_center_request_persistence_jobs gauge\nmemeloop_token_center_request_persistence_jobs {}\n# TYPE memeloop_token_center_request_persistence_bytes gauge\nmemeloop_token_center_request_persistence_bytes {}\n# TYPE memeloop_token_center_request_persistence_total counter\nmemeloop_token_center_request_persistence_total{{outcome=\"accepted\"}} {}\nmemeloop_token_center_request_persistence_total{{outcome=\"capacity\"}} {}\nmemeloop_token_center_request_persistence_total{{outcome=\"failed\"}} {}\nmemeloop_token_center_request_persistence_total{{outcome=\"retention_limit\"}} {}\nmemeloop_token_center_request_persistence_total{{outcome=\"source_begin_retry\"}} {}\n",
            TASK_LIMIT - persistence.slots.available_permits(),
            BYTE_LIMIT - persistence.bytes.available_permits(),
            persistence.accepted.load(Ordering::Relaxed),
            persistence.capacity.load(Ordering::Relaxed),
            persistence.failed.load(Ordering::Relaxed),
            persistence.retention_limit.load(Ordering::Relaxed),
            persistence.source_begin_retries.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) async fn hold_gateway_archive_connection_for_test(
        &self,
    ) -> super::request_connection::RequestConnection {
        self.gateway_persistence.pool.acquire().await.unwrap()
    }

    #[cfg(test)]
    pub(crate) async fn hold_gateway_archive_pool_for_test(
        &self,
    ) -> Vec<super::request_connection::RequestConnection> {
        let pool = &self.gateway_persistence.pool;
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        assert_eq!(pool.size(), pool.options().get_max_connections());
        assert_eq!(pool.num_idle(), 0, "all configured archive slots are held");
        held
    }

    #[cfg(test)]
    pub(crate) fn request_source_write_failures_for_test(&self) -> u64 {
        self.gateway_persistence.failed.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) async fn start_proxy_request_with_deferred_archive(
        &self,
        input: StartProxyRequest<'_>,
        body: &Bytes,
        pepper: &[u8],
        compression_enabled: bool,
        upstream_model: Option<&str>,
        output_token_limit: Option<i64>,
    ) -> Result<StartedProxyRequest, AppError> {
        let request_id = input.request_id;
        let tenant_id = input.key.tenant_id;
        if input.request_object != format!("gap://{request_id}/request") {
            return Err(AppError::internal(
                "gateway_persistence_start_proxy_request_with_deferred_archive_1",
            ));
        }
        let reservation = self
            .start_proxy_forwarding_request_with_output_limit(
                input,
                upstream_model,
                output_token_limit,
            )
            .await
            .map_err(|error| match error {
                error @ AppError::Capacity { .. } => error,
                error @ (AppError::Storage { .. } | AppError::Internal { .. }) => error
                    .retarget_capacity(
                        "request_record_persist_failed",
                        crate::error::ErrorFacts::new().phase("request_admission"),
                    ),
                other => other,
            })?;
        let identity = ArchiveSpoolIdentity {
            request_id,
            tenant_id,
            reservation_id: reservation.id,
        };
        let nodes = crate::gateway_body::memory::JsonMemoryScanner::default().observe(body);
        let charge = body
            .len()
            .saturating_mul(3)
            .saturating_add(nodes.saturating_mul(256))
            .saturating_add(4 * 1024 * 1024);
        // Memory permits bound concurrent archive work. They are not object
        // storage being full, and they never omit the raw request JSON or
        // fail admission because of a hardcoded byte limit.
        let persistence = self.gateway_persistence.clone();
        let immediate = persistence.try_admit(charge);
        persistence.accepted.fetch_add(1, Ordering::Relaxed);
        let body: Bytes = body.clone();
        let pepper = pepper.to_vec();
        let mut database = self.clone();
        database.pool = persistence.pool.clone();
        database.pool_role = "gateway_archive";
        tokio::spawn(async move {
            // A permit wait is backpressure, not a failure: the queued job keeps
            // only a refcount, and dropping the capture here would leave the
            // durable `gap://` locator behind for good.
            let _permits = match immediate {
                Some((slot, bytes)) => (slot, Some(bytes)),
                None => persistence.acquire_archive_permits(charge).await,
            };
            // Permit wait is outside the capture deadline. A full memory
            // semaphore must not expire the job and drop the raw request JSON.
            let deadline = tokio::time::Instant::now() + JOB_TIMEOUT;
            let capture = async {
                let _writer = database
                    .gateway_persistence
                    .writer
                    .acquire()
                    .await
                    .map_err(|_| {
                        AppError::internal(
                            "gateway_persistence_start_proxy_request_with_deferred_archive_1",
                        )
                    })?;
                database
                    .capture_deferred_request_archive(identity, &body, &pepper, compression_enabled)
                    .await
            };
            let result = match database.backend {
                DatabaseBackend::PostgreSql => Ok(capture.await),
                DatabaseBackend::Sqlite => {
                    tokio::time::timeout_at(
                        deadline,
                        ARCHIVE_DEADLINE
                            .scope((database.gateway_persistence.clone(), deadline), capture),
                    )
                    .await
                }
            };
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    database
                        .gateway_persistence
                        .failed
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(%request_id, reason = error.diagnostic_category(), "request archive omitted; durable gap retained")
                }
                Err(_) => {
                    database
                        .gateway_persistence
                        .failed
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(%request_id, reason = "timeout", "request archive deadline; durable gap retained unless capture committed")
                }
            }
        });
        let archive_admission = RequestArchiveAdmission::Queued;
        // Byte-exact archive tests must finish optional request capture before
        // dispatch can race it with settlement on SQLite's single writer.
        // This barrier is opt-in, task-local and tied to this database instance;
        // degradation tests and production keep the asynchronous path.
        #[cfg(test)]
        if TEST_CAPTURE_BEFORE_DISPATCH
            .try_with(|persistence| Arc::ptr_eq(persistence, &self.gateway_persistence))
            .unwrap_or(false)
        {
            self.drain_gateway_persistence_for_test().await;
        }
        Ok(StartedProxyRequest {
            reservation,
            archive_admission,
            initial_owner: None,
        })
    }

    #[cfg(test)]
    async fn capture_deferred_request_archive(
        &self,
        identity: ArchiveSpoolIdentity,
        body: &Bytes,
        pepper: &[u8],
        compression_enabled: bool,
    ) -> Result<(), AppError> {
        let archive = BufferedArchive::new(
            identity,
            BufferedArchivePurpose::Request,
            body,
            pepper,
            compression_enabled,
        )?;
        let prepared = archive.prepare_first_batch().await?;
        let capacity = self.reserve_deferred_archive_capacity(&archive).await?;
        let Some(capacity) = capacity else {
            self.gateway_persistence
                .capacity
                .fetch_add(1, Ordering::Relaxed);
            let mut transaction = self.begin_write_transaction().await?;
            super::archive_spool::insert_request_archive_gap_in_transaction(
                &mut transaction,
                super::unix_millis(),
                identity,
                body,
                "capacity",
            )
            .await?;
            transaction.commit().await?;
            return Ok(());
        };
        let (mut transaction, now, hold) = self
            .reserved_spool_transaction(&capacity, "deferred_request_archive")
            .await?;
        if !self
            .capture_reserved_buffered_archive_body_in_transaction(
                &mut transaction,
                now,
                &archive,
                Some(prepared),
                Some(&capacity),
            )
            .await?
        {
            return Err(AppError::capacity(
                "request_archive_capture_failed",
                crate::error::ErrorFacts::new()
                    .phase("deferred_request_archive")
                    .stage("capacity"),
            ));
        }
        hold.commit(transaction).await?;
        capacity.release().await;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn with_request_archive_capture_for_test<F: std::future::Future>(
        &self,
        future: F,
    ) -> F::Output {
        TEST_CAPTURE_BEFORE_DISPATCH
            .scope(self.gateway_persistence.clone(), future)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn saturate_gateway_persistence_for_test(&self) -> OwnedSemaphorePermit {
        self.gateway_persistence
            .slots
            .clone()
            .acquire_many_owned(TASK_LIMIT as u32)
            .await
            .unwrap()
    }

    #[cfg(test)]
    pub(crate) async fn drain_gateway_persistence_for_test(&self) {
        let _all = tokio::time::timeout(
            Duration::from_secs(5),
            self.gateway_persistence
                .slots
                .acquire_many(TASK_LIMIT as u32),
        )
        .await
        .expect("bounded gateway persistence drain")
        .unwrap();
    }
}

#[cfg(test)]
mod tests;
