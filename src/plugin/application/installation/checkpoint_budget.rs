//! Checkpoint wall-clock ownership, independent of copy and compilation windows.
use super::diagnostics::{Observation, Phase};
use super::{ADMISSION_WAIT, AppError};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

pub(super) const CHECKPOINT_DEADLINE: Duration = Duration::from_secs(5 * 60);

pub(super) struct ScanControl {
    cancelled: AtomicBool,
    deadline: Instant,
}
impl ScanControl {
    pub(super) fn check(&self) -> Result<(), AppError> {
        if self.cancelled.load(Ordering::Acquire) || Instant::now() >= self.deadline {
            Err(AppError::capacity_error("plugin_installation_capacity"))
        } else {
            Ok(())
        }
    }
}
struct CancelOnDrop(Arc<ScanControl>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Release);
    }
}

pub(super) async fn scan<T: Send + 'static>(
    permits: Arc<tokio::sync::Semaphore>,
    budget: Duration,
    work: impl FnOnce(&ScanControl) -> Result<T, AppError> + Send + 'static,
) -> Result<T, AppError> {
    let deadline = tokio::time::Instant::now() + budget;
    let control = Arc::new(ScanControl {
        cancelled: AtomicBool::new(false),
        deadline: Instant::now() + budget,
    });
    // Dropping the async owner (including lease loss) cancels between filesystem
    // operations. A syscall already in the kernel retains its permit until exit.
    let _cancel = CancelOnDrop(control.clone());
    let mut admission = Observation::start(Phase::CheckpointPermit);
    let permit = tokio::time::timeout_at(
        deadline.min(tokio::time::Instant::now() + ADMISSION_WAIT),
        permits.acquire_owned(),
    )
    .await
    .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))
    .and_then(|result| result.map_err(|_| AppError::internal("installation_package_checkpoint_1")));
    admission.result(&permit);
    let permit = permit?;
    let span = tracing::Span::current();
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _entered = span.enter();
        let mut observation = Observation::start(Phase::CheckpointScan);
        let result = (|| {
            control.check()?;
            let result = work(&control);
            control.check()?;
            result
        })();
        observation.result(&result);
        result
    });
    let result = tokio::time::timeout_at(deadline, task)
        .await
        .map_err(|_| AppError::capacity_error("plugin_installation_capacity"))?
        .map_err(|_| AppError::internal("installation_package_checkpoint_6"))?;
    // An already-ready JoinHandle must not win a late poll past this boundary.
    if tokio::time::Instant::now() >= deadline {
        return Err(AppError::capacity_error("plugin_installation_capacity"));
    }
    result
}
