//! Revocation is part of the existing allocation semaphore, not a second queue.
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, Weak},
    task::Poll,
};

use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// Only an idle, independently charged snapshot/result may implement this.
/// Implementations take their payload under a short lock and drop it afterwards.
pub(in crate::gateway_body) trait Revocable: Send + Sync {
    fn revoke(&self);
}

#[derive(Default)]
struct State {
    epoch: u64,
    waiters: usize,
    entries: BTreeMap<u64, Weak<dyn Revocable>>,
    next_id: u64,
}

pub(in crate::gateway_body) struct AllocationPool {
    semaphore: Arc<Semaphore>,
    state: Arc<Mutex<State>>,
    pub(super) streaming: std::sync::atomic::AtomicUsize,
    pub(super) source_json_released: tokio::sync::Notify,
    pub(super) source_json_waiters: std::sync::atomic::AtomicUsize,
}

pub(in crate::gateway_body) struct Registration {
    state: Arc<Mutex<State>>,
    id: u64,
    pub(in crate::gateway_body) epoch: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entries
            .remove(&self.id);
    }
}

/// One independently owned idle payload. Taking it for CPU/adoption and
/// revoking it use the same lock; allocation destructors always run outside it.
pub(in crate::gateway_body) struct RevocableSlot<T: Send> {
    payload: Mutex<Option<T>>,
}

impl<T: Send> RevocableSlot<T> {
    pub(in crate::gateway_body) fn new(payload: T) -> Self {
        Self {
            payload: Mutex::new(Some(payload)),
        }
    }

    pub(in crate::gateway_body) fn lock(&self) -> Option<std::sync::MutexGuard<'_, Option<T>>> {
        self.payload.lock().ok()
    }

    pub(in crate::gateway_body) fn take(&self) -> Option<T> {
        self.payload.lock().ok()?.take()
    }
}

impl<T: Send> Revocable for RevocableSlot<T> {
    fn revoke(&self) {
        let payload = self.take();
        drop(payload);
    }
}

pub(in crate::gateway_body) struct Waiter {
    state: Arc<Mutex<State>>,
    pub(super) epoch: u64,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.waiters -= 1;
    }
}

impl AllocationPool {
    pub(in crate::gateway_body) fn new(units: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(units)),
            state: Arc::new(Mutex::new(State::default())),
            streaming: Default::default(),
            source_json_released: tokio::sync::Notify::new(),
            source_json_waiters: Default::default(),
        }
    }

    #[cfg(test)]
    pub(in crate::gateway_body) fn required_waiters_for_test(&self) -> usize {
        self.state.lock().unwrap().waiters
    }

    pub(in crate::gateway_body) fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    pub(in crate::gateway_body) fn register(
        &self,
        entry: &Arc<dyn Revocable>,
    ) -> Option<Registration> {
        self.register_if_epoch(entry, None)
    }

    pub(in crate::gateway_body) fn register_if_epoch(
        &self,
        entry: &Arc<dyn Revocable>,
        expected: Option<u64>,
    ) -> Option<Registration> {
        let mut state = self.state.lock().ok()?;
        if state.waiters != 0 || expected.is_some_and(|epoch| epoch != state.epoch) {
            return None;
        }
        let id = state.next_id;
        state.next_id = id.checked_add(1)?;
        state.entries.insert(id, Arc::downgrade(entry));
        Some(Registration {
            state: self.state.clone(),
            id,
            epoch: state.epoch,
        })
    }

    pub(in crate::gateway_body) fn idle_epoch(&self) -> Option<u64> {
        let state = self.state.lock().ok()?;
        (state.waiters == 0).then_some(state.epoch)
    }

    pub(in crate::gateway_body) fn unpressured(&self, epoch: u64) -> bool {
        self.idle_epoch() == Some(epoch)
    }

    pub(in crate::gateway_body) fn pressure(&self) -> Waiter {
        let (waiter, entries) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.epoch = state.epoch.wrapping_add(1);
            state.waiters += 1;
            let entries = std::mem::take(&mut state.entries);
            let waiter = Waiter {
                state: self.state.clone(),
                epoch: state.epoch,
            };
            (waiter, entries)
        };
        // Never run allocation destructors under the registry lock. A required
        // consumer remains registered throughout revocation and its FIFO wait.
        for entry in entries.into_values() {
            if let Some(entry) = entry.upgrade() {
                entry.revoke();
            }
        }
        waiter
    }

    pub(in crate::gateway_body) fn try_speculative(
        &self,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.semaphore.clone().try_acquire_many_owned(units)
    }

    pub(in crate::gateway_body) fn try_acquire_many_owned(
        self: Arc<Self>,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        match self.try_speculative(units) {
            Err(TryAcquireError::NoPermits) if units > 0 => {
                let _waiter = self.pressure();
                self.try_speculative(units)
            }
            result => result,
        }
    }

    pub(in crate::gateway_body) async fn acquire_many_owned(
        self: Arc<Self>,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, AcquireError> {
        let mut acquire = Box::pin(self.semaphore.clone().acquire_many_owned(units));
        let mut waiter = None;
        // Poll first: Pending means Tokio has actually installed this waiter in
        // its original FIFO. Only then may revocation make permits available.
        let result = std::future::poll_fn(|context| match acquire.as_mut().poll(context) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => {
                if waiter.is_none() {
                    waiter = Some(self.pressure());
                }
                Poll::Pending
            }
        })
        .await;
        drop(waiter);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Poll};

    struct IdleSnapshot(Mutex<Option<OwnedSemaphorePermit>>);

    impl Revocable for IdleSnapshot {
        fn revoke(&self) {
            let payload = self.0.lock().unwrap().take();
            drop(payload);
        }
    }

    struct IdleReservation(Mutex<Option<super::super::ArchiveOutputMemory>>);

    impl Revocable for IdleReservation {
        fn revoke(&self) {
            let payload = self.0.lock().unwrap().take();
            drop(payload);
        }
    }

    struct ReentrantSnapshot {
        payload: Mutex<Option<OwnedSemaphorePermit>>,
        after_release: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl Revocable for ReentrantSnapshot {
        fn revoke(&self) {
            let payload = self.payload.lock().unwrap().take();
            drop(payload);
            let callback = self.after_release.lock().unwrap().take();
            if let Some(callback) = callback {
                callback();
            }
        }
    }

    #[tokio::test]
    async fn fifo_is_installed_before_reentrant_revoke_can_try_or_queue_a_newcomer() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let pool = Arc::new(AllocationPool::new(4));
        let newcomer = Arc::new(Mutex::new(Box::pin(pool.clone().acquire_many_owned(1))));
        let observed = Arc::new(AtomicBool::new(false));
        let snapshot = Arc::new(ReentrantSnapshot {
            payload: Mutex::new(Some(pool.try_speculative(4).unwrap())),
            after_release: Mutex::new(Some(Box::new({
                let pool = pool.clone();
                let newcomer = newcomer.clone();
                let observed = observed.clone();
                move || {
                    // Runs synchronously in the precise release-to-revoke gap.
                    // A must already own its position before either B path.
                    assert!(pool.try_speculative(1).is_err());
                    let waker = futures_util::task::noop_waker();
                    let mut context = Context::from_waker(&waker);
                    assert!(matches!(
                        newcomer.lock().unwrap().as_mut().poll(&mut context),
                        Poll::Pending
                    ));
                    observed.store(true, Ordering::Release);
                }
            }))),
        });
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let _registration = pool.register(&erased).unwrap();
        let first = pool.clone().acquire_many_owned(4).await.unwrap();
        assert!(observed.load(Ordering::Acquire));
        let waker = futures_util::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        assert!(matches!(
            newcomer.lock().unwrap().as_mut().poll(&mut context),
            Poll::Pending
        ));
        // Cancellation removes B's original FIFO future and RAII pressure.
        drop(newcomer);
        drop(first);
        assert_eq!(pool.available_permits(), 4);
        assert_eq!(pool.state.lock().unwrap().waiters, 0);
    }

    #[tokio::test]
    async fn completed_pressure_between_cpu_and_publication_cannot_upgrade_an_old_epoch() {
        let pool = AllocationPool::new(4);
        let idle: Arc<dyn Revocable> = Arc::new(IdleSnapshot(Mutex::new(None)));
        let original = pool.register(&idle).unwrap();
        let epoch = original.epoch;
        drop(pool.pressure());
        assert_eq!(pool.state.lock().unwrap().waiters, 0);
        assert!(pool.register_if_epoch(&idle, Some(epoch)).is_none());
        assert!(
            pool.register(&idle).is_some(),
            "only genuinely new captures may enter the new epoch"
        );
    }

    #[tokio::test]
    async fn registrations_do_not_accumulate_history_or_rescan_an_already_drained_epoch() {
        let pool = Arc::new(AllocationPool::new(4));
        let idle: Arc<dyn Revocable> = Arc::new(IdleSnapshot(Mutex::new(None)));
        for _ in 0..1024 {
            let registration = pool.register(&idle).unwrap();
            drop(registration);
        }
        assert!(pool.state.lock().unwrap().entries.is_empty());
        let _registration = pool.register(&idle).unwrap();
        assert_eq!(pool.state.lock().unwrap().entries.len(), 1);
        drop(pool.pressure());
        assert!(pool.state.lock().unwrap().entries.is_empty());
        drop(pool.pressure());
        assert!(pool.state.lock().unwrap().entries.is_empty());
    }

    #[tokio::test]
    async fn mandatory_response_json_and_ingress_reclaim_idle_snapshot_credit() {
        for kind in ["response", "json", "ingress", "decode_budget"] {
            let budget = super::super::ProxyMemoryBudget::new(8 * 64 * 1024);
            let optional = budget.speculative_reservation();
            let snapshot = Arc::new(IdleReservation(Mutex::new(Some(
                optional.try_reserve_archive_output(7 * 64 * 1024).unwrap(),
            ))));
            let erased: Arc<dyn Revocable> = snapshot.clone();
            let _registration = budget.permits.register(&erased).unwrap();
            let required = budget.reservation();
            match kind {
                "response" => assert!(
                    required.reserve_buffered_response(64 * 1024, tokio::time::Instant::now())
                ),
                "json" => assert!(required.try_reserve_json_shape(64 * 1024, 1)),
                "ingress" => {
                    let permit = required.try_reserve_ingress_bytes(2 * 64 * 1024).unwrap();
                    drop(permit);
                }
                "decode_budget" => {
                    let permit = required
                        .reserve_conversation_decode(2 * 64 * 1024, 1, tokio::time::Instant::now())
                        .unwrap();
                    drop(permit);
                }
                _ => unreachable!(),
            }
            assert!(
                snapshot.0.lock().unwrap().is_none(),
                "{kind} must reclaim before its original fallback"
            );
            drop(required);
            drop(optional);
            assert_eq!(budget.snapshot().0, 0, "{kind} returns every permit");
        }
        let budget = super::super::ProxyMemoryBudget::new(8 * 64 * 1024);
        let optional = budget.speculative_reservation();
        let snapshot = Arc::new(IdleReservation(Mutex::new(Some(
            optional.try_reserve_archive_output(7 * 64 * 1024).unwrap(),
        ))));
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let registration = budget.permits.register(&erased).unwrap();
        let required = budget.reservation();
        drop(required.try_reserve_ingress_bytes(0).unwrap());
        assert!(budget.permits.unpressured(registration.epoch));
        required.release_rejected_request();
        assert!(!required.reserve_buffered_response(64 * 1024, tokio::time::Instant::now()));
        assert!(snapshot.0.lock().unwrap().is_some());
        budget.permits.semaphore.close();
        assert!(required.try_reserve_ingress_bytes(64 * 1024).is_none());
        assert!(budget.permits.unpressured(registration.epoch));
        assert!(snapshot.0.lock().unwrap().is_some());
    }

    #[tokio::test]
    async fn original_noncarrier_wait_reclaims_the_same_budget_without_polling_the_snapshot() {
        let budget = super::super::ProxyMemoryBudget::new(4 * 64 * 1024);
        let reservation = budget.reservation();
        let snapshot = Arc::new(IdleReservation(Mutex::new(Some(
            reservation
                .try_reserve_archive_output(3 * 64 * 1024)
                .unwrap(),
        ))));
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let epoch = budget.permits.register(&erased).unwrap();
        let required = budget.temporary_wait(4 * 64 * 1024, 1).await.unwrap();
        assert!(snapshot.0.lock().unwrap().is_none());
        assert!(!budget.permits.unpressured(epoch.epoch));
        assert_eq!(budget.snapshot().0, 4 * 64 * 1024);
        drop(required);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn a_retained_only_miss_never_revokes_global_snapshot_credit() {
        let budget = super::super::ProxyMemoryBudget::new(8 * 64 * 1024);
        let reservation = budget.reservation();
        let snapshot = Arc::new(IdleReservation(Mutex::new(Some(
            reservation.try_reserve_archive_output(64 * 1024).unwrap(),
        ))));
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let epoch = budget.permits.register(&erased).unwrap();
        let retained = budget.try_reserve_carrier_retained(2 * 64 * 1024).unwrap();
        assert!(budget.try_reserve_carrier_ingress(64 * 1024).is_none());
        assert!(budget.permits.unpressured(epoch.epoch));
        assert!(snapshot.0.lock().unwrap().is_some());
        assert_eq!(budget.snapshot().0, 64 * 1024);
        drop((snapshot, erased, retained));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn global_pressure_reclaims_an_idle_owner_without_polling_it() {
        let pool = Arc::new(AllocationPool::new(4));
        let snapshot = Arc::new(IdleSnapshot(Mutex::new(Some(
            pool.try_speculative(3).unwrap(),
        ))));
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let epoch = pool.register(&erased).unwrap();
        assert!(pool.unpressured(epoch.epoch));
        let required = pool.clone().try_acquire_many_owned(4).unwrap();
        assert!(snapshot.0.lock().unwrap().is_none());
        assert!(
            !pool.unpressured(epoch.epoch),
            "pressure preceding observation persists"
        );
        drop(required);
        assert_eq!(pool.available_permits(), 4);
    }

    #[tokio::test]
    async fn a_queued_required_owner_blocks_new_speculation_and_cancellation_releases_its_level() {
        let pool = Arc::new(AllocationPool::new(4));
        let mut held = pool.try_speculative(4).unwrap();
        let mut first = Box::pin(pool.clone().acquire_many_owned(3));
        let mut second = Box::pin(pool.clone().acquire_many_owned(1));
        let waker = futures_util::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        assert!(matches!(first.as_mut().poll(&mut context), Poll::Pending));
        let idle: Arc<dyn Revocable> = Arc::new(IdleSnapshot(Mutex::new(None)));
        assert!(pool.register(&idle).is_none());
        assert!(matches!(second.as_mut().poll(&mut context), Poll::Pending));
        drop(held.split(3).unwrap());
        assert!(matches!(second.as_mut().poll(&mut context), Poll::Pending));
        let first = first.await.unwrap();
        assert!(matches!(second.as_mut().poll(&mut context), Poll::Pending));
        drop(held);
        let second = second.await.unwrap();
        assert!(pool.register(&idle).is_some());
        drop((first, second));
        let held = pool.try_speculative(4).unwrap();
        let mut cancelled = Box::pin(pool.clone().acquire_many_owned(1));
        assert!(matches!(
            cancelled.as_mut().poll(&mut context),
            Poll::Pending
        ));
        drop(cancelled);
        assert!(pool.register(&idle).is_some());
        drop(held);
        assert_eq!(pool.available_permits(), 4);
    }

    #[tokio::test]
    async fn a_taken_cpu_owner_is_not_refunded_by_a_later_global_miss() {
        let pool = Arc::new(AllocationPool::new(4));
        let snapshot = Arc::new(IdleSnapshot(Mutex::new(Some(
            pool.try_speculative(4).unwrap(),
        ))));
        let erased: Arc<dyn Revocable> = snapshot.clone();
        let _registration = pool.register(&erased).unwrap();
        let cpu_owner = snapshot.0.lock().unwrap().take().unwrap();
        let mut required = Box::pin(pool.clone().acquire_many_owned(4));
        let waker = futures_util::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        assert!(matches!(
            required.as_mut().poll(&mut context),
            Poll::Pending
        ));
        assert_eq!(pool.available_permits(), 0);
        drop(cpu_owner);
        let required = required.await.unwrap();
        drop(required);
        assert_eq!(pool.available_permits(), 4);
    }
}
