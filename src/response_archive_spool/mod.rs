mod cipher;
mod producer;
mod upload;

#[cfg(test)]
pub(crate) mod fence_probe;

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::error::AppError;

pub(crate) use producer::CAPTURE_COALESCE_BYTES;
pub(crate) use producer::CaptureTarget;
pub(crate) use producer::ResponseArchiveProducer;
#[cfg(test)]
pub(crate) use producer::ResponseArchiveSettlement;
#[cfg(test)]
pub(crate) use producer::capture_buffered;
#[cfg(test)]
pub(crate) use producer::encrypt_buffered;
#[cfg(test)]
pub(crate) use producer::fail_next_append_for_test;
#[cfg(test)]
pub(crate) use producer::pause_next_begin_ack_for_test;
#[cfg(test)]
pub(crate) use producer::pause_next_begin_for_test;
#[cfg(test)]
pub(crate) use producer::pause_next_request_preseal_for_test;
#[cfg(test)]
pub(crate) use producer::scoped_request_preseal_pause_for_test;
pub(crate) use producer::{BufferedArchive, PreparedArchiveBatch};
pub(crate) use upload::run;
#[cfg(test)]
pub(crate) use upload::upload_next_for_test;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BufferedArchivePurpose {
    Request,
    Response,
}

impl BufferedArchivePurpose {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
        }
    }

    pub(crate) fn staging(self) -> crate::archive_staging::ArchiveStagingPurpose {
        match self {
            Self::Request => crate::archive_staging::ArchiveStagingPurpose::Request,
            Self::Response => crate::archive_staging::ArchiveStagingPurpose::Response,
        }
    }
}

pub(crate) const CHUNK_BYTES: usize = 64 * 1024;
pub(crate) const CAPTURE_INSERT_BATCH_CHUNKS: usize = 16;
// Keep the existing 320 KiB plaintext envelope and independently reserved
// 5 MiB multipart part. The local carrier uses one 64 KiB producer write and
// one 64 KiB reader chunk; blocking tasks retain both charge and admission.
// The four-chunk constants below also serve the legacy test-only DB writer.
#[cfg(test)]
const CAPTURE_QUEUE_CHUNKS: usize = 3;
#[cfg(test)]
pub(crate) const CAPTURE_DATABASE_BATCH_CHUNKS: usize = CAPTURE_QUEUE_CHUNKS + 1;
pub(crate) const CAPTURE_MEMORY_BYTES: usize =
    CHUNK_BYTES * 5 + crate::archive::ARCHIVE_MULTIPART_PART_BYTES;
pub(crate) const RAW_STREAM_MEMORY_BYTES: usize = CAPTURE_MEMORY_BYTES
    * crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT
    * crate::PROXY_ARCHIVE_STREAM_CONCURRENCY;

pub(crate) const RAW_UPLOAD_WORKSPACE_BYTES: usize = RAW_STREAM_MEMORY_BYTES / 2;
pub(crate) const RAW_SOURCE_MEMORY_BYTES: usize =
    RAW_STREAM_MEMORY_BYTES - RAW_UPLOAD_WORKSPACE_BYTES;

struct OwnedTask<T: Send + 'static> {
    task: Option<tokio::task::JoinHandle<Result<T, AppError>>>,
    stage: &'static str,
    active: Option<Arc<AtomicBool>>,
}

impl<T> OwnedTask<T>
where
    T: Send + 'static,
{
    fn spawn(
        operation: impl Future<Output = Result<T, AppError>> + Send + 'static,
        stage: &'static str,
        active: Option<Arc<AtomicBool>>,
    ) -> Self {
        Self {
            task: Some(tokio::spawn(operation)),
            stage,
            active,
        }
    }

    async fn wait(&mut self) -> Option<Result<T, AppError>> {
        let result = self.task.as_mut()?.await;
        self.task.take();
        match result {
            Ok(result) => Some(result),
            Err(error) => {
                log_task_failure(self.stage, &error, false);
                None
            }
        }
    }

    /// Keep an already accepted operation running if its current observer is
    /// cancelled. Drop still transfers the JoinHandle to the runtime
    /// supervisor, but no longer invalidates the operation's active fence.
    fn continue_on_drop(&mut self) {
        self.active.take();
    }
}

impl<T: Send + 'static> Drop for OwnedTask<T> {
    fn drop(&mut self) {
        if let Some(active) = self.active.take() {
            active.store(false, Ordering::Release);
        }
        let Some(task) = self.task.take() else {
            return;
        };
        let stage = self.stage;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                match task.await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::warn!(
                        stage,
                        error_category = error.diagnostic_category(),
                        "late archive database task failed"
                    ),
                    Err(error) => log_task_failure(stage, &error, true),
                }
            });
        }
    }
}

fn log_task_failure(stage: &'static str, error: &tokio::task::JoinError, late: bool) {
    tracing::error!(
        stage,
        late,
        task_cancelled = error.is_cancelled(),
        task_panicked = error.is_panic(),
        "archive database task failed"
    );
}

/// Observe an owned operation for a bounded amount of time without cancelling
/// it. Database futures may own a transaction whose asynchronous rollback must
/// finish before SQLx can safely return the connection to the pool.
async fn await_owned<T>(
    deadline: std::time::Duration,
    operation: impl Future<Output = Result<T, AppError>> + Send + 'static,
    stage: &'static str,
) -> Option<Result<T, AppError>>
where
    T: Send + 'static,
{
    await_owned_with_active(deadline, operation, stage, None).await
}

async fn await_owned_with_active<T>(
    deadline: std::time::Duration,
    operation: impl Future<Output = Result<T, AppError>> + Send + 'static,
    stage: &'static str,
    active: Option<Arc<AtomicBool>>,
) -> Option<Result<T, AppError>>
where
    T: Send + 'static,
{
    await_owned_until(tokio::time::sleep(deadline), operation, stage, active).await
}

async fn await_owned_until<T>(
    deadline: impl Future<Output = ()>,
    operation: impl Future<Output = Result<T, AppError>> + Send + 'static,
    stage: &'static str,
    active: Option<Arc<AtomicBool>>,
) -> Option<Result<T, AppError>>
where
    T: Send + 'static,
{
    let mut task = OwnedTask::spawn(operation, stage, active);
    tokio::select! {
        result = task.wait() => result,
        () = deadline => None,
    }
}

async fn await_owned_unbounded<T>(
    operation: impl Future<Output = Result<T, AppError>> + Send + 'static,
    stage: &'static str,
) -> Option<Result<T, AppError>>
where
    T: Send + 'static,
{
    let mut task = OwnedTask::spawn(operation, stage, None);
    task.wait().await
}

#[cfg(test)]
pub(crate) async fn process_one_for_test(state: &crate::AppState) -> bool {
    upload::process_one(state, uuid::Uuid::new_v4()).await
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
pub(crate) async fn observed_claim_for_test(
    db: &crate::db::Database,
    owner: uuid::Uuid,
) -> Result<Option<crate::db::ArchiveSpoolTask>, crate::error::AppError> {
    upload::observe_claim(db.claim_response_archive_spool_if(owner, || true)).await
}
