//! Host-owned component scheduling and diagnostics, not delivery or retry authority.
use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

use tokio::{sync::Semaphore, time::Instant};
use uuid::Uuid;

pub(super) use crate::metrics::plugin_execution::Phase;
use crate::{
    error::AppError,
    metrics::{Metrics, plugin_execution::Outcome},
};

static PERMITS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(1024)));

struct Event {
    invocation_id: Uuid,
    phase: Phase,
    outcome: Outcome,
    elapsed: Duration,
}

struct Observation<O: FnOnce(Event)> {
    invocation_id: Uuid,
    phase: Phase,
    started: Instant,
    outcome: Outcome,
    report: Option<O>,
}

impl<O: FnOnce(Event)> Drop for Observation<O> {
    fn drop(&mut self) {
        if let Some(report) = self.report.take() {
            report(Event {
                invocation_id: self.invocation_id,
                phase: self.phase,
                outcome: self.outcome,
                elapsed: self.started.elapsed(),
            });
        }
    }
}

fn emit_event(event: Event) {
    tracing::info!(
        event = "plugin_execution_observed",
        invocation_id = %event.invocation_id,
        phase = event.phase.as_str(),
        outcome = event.outcome.as_str(),
        elapsed_ms = event.elapsed.as_millis() as u64,
        "host completed waiting for component invocation"
    );
}

pub(super) async fn run<T, F>(metrics: Metrics, phase: Phase, work: F) -> Result<T, AppError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AppError> + Send + 'static,
{
    run_until(metrics, phase, None, work).await
}

/// Queueing and execution consume the same caller-owned scheduling window.
pub(crate) async fn run_until<T, F>(
    metrics: Metrics,
    phase: Phase,
    deadline: Option<Instant>,
    work: F,
) -> Result<T, AppError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AppError> + Send + 'static,
{
    run_with_limits(phase, work, PERMITS.clone(), deadline, move |event| {
        metrics.observe_plugin_execution(event.phase, event.outcome);
        emit_event(event);
    })
    .await
}

async fn run_with_limits<T, F, O>(
    phase: Phase,
    work: F,
    permits: Arc<Semaphore>,
    deadline: Option<Instant>,
    report: O,
) -> Result<T, AppError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AppError> + Send + 'static,
    O: FnOnce(Event),
{
    let mut observation = Observation {
        invocation_id: Uuid::new_v4(),
        phase,
        started: Instant::now(),
        outcome: Outcome::CallerCancelled,
        report: Some(report),
    };
    let permit = match wait_for_optional_deadline(deadline, permits.acquire_owned()).await {
        Ok(Ok(permit)) if deadline.is_none_or(|at| Instant::now() < at) => permit,
        Err(_) | Ok(Ok(_)) => {
            observation.outcome = Outcome::CapacityTimeout;
            return Err(AppError::upstream_with(
                "upstream_unavailable",
                crate::error::ErrorFacts::new().stage("plugin_execution_run_with_limits"),
            ));
        }
        Ok(Err(_)) => {
            observation.outcome = Outcome::CapacityClosed;
            return Err(AppError::internal("plugin_execution_run_with_limits_1"));
        }
    };
    let span = tracing::info_span!("plugin_invocation", invocation_id = %observation.invocation_id, phase = phase.as_str());
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let mut task = tokio::task::spawn_blocking(move || {
        // A timed-out/cancelled caller cannot release capacity still occupied
        // by blocking Wasm. The runtime's own fuel/epoch limits remain in force.
        let _permit = permit;
        // Dropping the caller can detach this task before it leaves the
        // blocking queue. Never start an expired plan, even without abort().
        tracing::dispatcher::with_default(&dispatch, || {
            span.in_scope(|| deadline.is_none_or(|at| Instant::now() < at).then(work))
        })
    });
    match wait_for_optional_deadline(deadline, &mut task).await {
        Err(_) | Ok(Ok(None)) => {
            // Skip work still queued on the blocking pool. Already running
            // components retain their permit until the guest exits.
            task.abort();
            observation.outcome = Outcome::ExecutionTimeout;
            Err(AppError::upstream("plugin_execution_timed_out"))
        }
        Ok(Err(_)) => {
            observation.outcome = Outcome::TaskFailed;
            Err(AppError::upstream("plugin_task_failed"))
        }
        Ok(Ok(Some(Err(error)))) => {
            observation.outcome = Outcome::HookError;
            Err(error)
        }
        Ok(Ok(Some(Ok(value)))) => {
            observation.outcome = Outcome::Returned;
            Ok(value)
        }
    }
}

// Request hooks wait for their actual result or caller cancellation. Scheduling
// hints may still use a deadline because their caller has a built-in fallback.
async fn wait_for_optional_deadline<F: std::future::Future>(
    deadline: Option<Instant>,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future).await,
        None => Ok(future.await),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test(start_paused = true)]
    async fn request_hook_waits_past_old_capacity_and_execution_deadlines() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.clone().acquire_owned().await.unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(run_with_limits(
            Phase::Prepare,
            move || {
                let _ = started_tx.send(());
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("test releases blocked hook");
                Ok(42)
            },
            permits.clone(),
            None,
            |_| {},
        ));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!task.is_finished(), "capacity contention must wait");
        drop(held);
        started_rx.await.unwrap();
        tokio::time::advance(Duration::from_secs(36)).await;
        assert!(
            !task.is_finished(),
            "an executing hook must retain its result"
        );
        assert_eq!(permits.available_permits(), 0);
        release_tx.send(()).unwrap();
        assert_eq!(task.await.unwrap().unwrap(), 42);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn hook_error_keeps_control_flow_but_reports_only_a_closed_outcome() {
        let (send, receive) = oneshot::channel();
        let result = run_with_limits::<(), _, _>(
            Phase::Prepare,
            || Err(AppError::upstream("private_fixture_payload")),
            Arc::new(Semaphore::new(1)),
            None,
            move |event| {
                let _ = send.send(event);
            },
        )
        .await;
        assert!(matches!(result, Err(AppError::Upstream { .. })));
        let event = receive.await.unwrap();
        assert_eq!(event.phase, Phase::Prepare);
        assert_eq!(event.outcome, Outcome::HookError);
        assert!(!event.invocation_id.is_nil());
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_timeout_never_executes_the_hook() {
        let (send, receive) = oneshot::channel();
        let result = run_with_limits(
            Phase::PostAuth,
            || -> Result<(), AppError> { panic!("capacity denied hook must not execute") },
            Arc::new(Semaphore::new(0)),
            Some(Instant::now() + Duration::from_secs(1)),
            move |event| {
                let _ = send.send(event);
            },
        )
        .await;
        assert!(matches!(result, Err(AppError::Upstream { .. })));
        assert_eq!(receive.await.unwrap().outcome, Outcome::CapacityTimeout);
    }

    #[tokio::test]
    async fn expired_plan_cannot_start_even_with_idle_capacity() {
        let permits = Arc::new(Semaphore::new(1));
        let result = run_with_limits(
            Phase::GroupRoutingPlan,
            || -> Result<(), AppError> { panic!("expired plan must not start") },
            permits.clone(),
            Some(Instant::now()),
            |event| assert_eq!(event.outcome, Outcome::CapacityTimeout),
        )
        .await;
        assert!(matches!(result, Err(AppError::Upstream { .. })));
        assert_eq!(permits.available_permits(), 1);
    }

    #[test]
    fn detached_plan_expiring_in_the_blocking_queue_never_starts() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (started_tx, started_rx) = oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            started_rx.await.unwrap();
            let permits = Arc::new(Semaphore::new(1));
            let (executed_tx, executed_rx) = oneshot::channel();
            let mut plan = Box::pin(run_with_limits(
                Phase::GroupRoutingPlan,
                move || {
                    let _ = executed_tx.send(());
                    Ok(())
                },
                permits.clone(),
                Some(Instant::now() + Duration::from_millis(500)),
                |event| assert_eq!(event.outcome, Outcome::CallerCancelled),
            ));
            assert!(futures_util::poll!(&mut plan).is_pending());
            assert_eq!(permits.available_permits(), 0);
            drop(plan);
            tokio::time::advance(Duration::from_millis(501)).await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            assert!(executed_rx.await.is_err(), "expired work ran after detach");
            let permit = permits.acquire().await.unwrap();
            drop(permit);
            assert_eq!(permits.available_permits(), 1);
        });
    }

    #[tokio::test]
    async fn cancelled_caller_retains_capacity_until_blocking_hook_exits() {
        let permits = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (event_tx, event_rx) = oneshot::channel();
        let task = tokio::spawn(run_with_limits(
            Phase::Normalize,
            move || {
                let _ = started_tx.send(());
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("test releases blocked hook");
                Ok(())
            },
            permits.clone(),
            None,
            move |event| {
                let _ = event_tx.send(event);
            },
        ));
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(event_rx.await.unwrap().outcome, Outcome::CallerCancelled);
        assert_eq!(permits.available_permits(), 0);
        release_tx.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(5), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn normal_return_releases_capacity_and_reports_returned_not_delivery_success() {
        let permits = Arc::new(Semaphore::new(1));
        let (send, receive) = oneshot::channel();
        let result = run_with_limits(
            Phase::PostAuth,
            || Ok(false),
            permits.clone(),
            None,
            move |event| {
                let _ = send.send(event);
            },
        )
        .await
        .unwrap();
        assert!(
            !result,
            "a policy denial is still a successfully returned hook result"
        );
        assert_eq!(receive.await.unwrap().outcome, Outcome::Returned);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn execution_timeout_does_not_free_capacity_owned_by_a_blocked_hook() {
        let permits = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (event_tx, event_rx) = oneshot::channel();
        let held = permits.clone().acquire_owned().await.unwrap();
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut task = Box::pin(run_with_limits(
            Phase::GroupRoutingPlan,
            move || {
                let _ = started_tx.send(());
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("test releases blocked hook");
                Ok(())
            },
            permits.clone(),
            Some(deadline),
            move |event| {
                let _ = event_tx.send(event);
            },
        ));
        assert!(futures_util::poll!(&mut task).is_pending());
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(
            futures_util::poll!(&mut task).is_pending(),
            "capacity wait may exceed 25 ms"
        );
        drop(held);
        assert!(futures_util::poll!(&mut task).is_pending());
        started_rx.await.unwrap();
        tokio::time::advance(Duration::from_millis(300)).await;
        assert!(
            futures_util::poll!(&mut task).is_pending(),
            "execution wait may exceed 150 ms"
        );
        tokio::time::advance(Duration::from_millis(101)).await;
        let std::task::Poll::Ready(result) = futures_util::poll!(&mut task) else {
            panic!("queueing cannot renew the deadline");
        };
        assert!(matches!(result, Err(AppError::Upstream { .. })));
        assert_eq!(event_rx.await.unwrap().outcome, Outcome::ExecutionTimeout);
        assert_eq!(permits.available_permits(), 0);
        release_tx.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(5), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn closed_capacity_is_distinct_from_wait_timeout() {
        let permits = Arc::new(Semaphore::new(1));
        permits.close();
        let (send, receive) = oneshot::channel();
        let result = run_with_limits(
            Phase::PostAuth,
            || -> Result<(), AppError> { panic!("closed capacity must not execute") },
            permits,
            None,
            move |event| {
                let _ = send.send(event);
            },
        )
        .await;
        assert!(matches!(result, Err(AppError::Internal { .. })));
        assert_eq!(receive.await.unwrap().outcome, Outcome::CapacityClosed);
    }
}
