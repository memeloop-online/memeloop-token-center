//! Revocation is part of the existing allocation semaphore, not a second queue.
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// Only an idle, independently charged snapshot/result may implement this.
/// Implementations take their payload under a short lock and drop it afterwards.
pub(super) trait Revocable: Send + Sync {
    fn revoke(&self);
}

#[derive(Default)]
struct State {
    epoch: u64,
    waiters: usize,
    entries: Vec<Weak<dyn Revocable>>,
}

pub(super) struct AllocationPool {
    semaphore: Arc<Semaphore>,
    state: Arc<Mutex<State>>,
}

struct Waiter(Arc<Mutex<State>>);

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        state.waiters -= 1;
    }
}

impl AllocationPool {
    pub(super) fn new(units: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(units)),
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    pub(super) fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    #[cfg(test)]
    pub(super) fn register(&self, entry: &Arc<dyn Revocable>) -> Option<u64> {
        let mut state = self.state.lock().ok()?;
        if state.waiters != 0 {
            return None;
        }
        state.entries.retain(|entry| entry.strong_count() != 0);
        state.entries.push(Arc::downgrade(entry));
        Some(state.epoch)
    }

    #[cfg(test)]
    pub(super) fn unpressured(&self, epoch: u64) -> bool {
        self.state
            .lock()
            .is_ok_and(|state| state.waiters == 0 && state.epoch == epoch)
    }

    fn pressure(&self) -> Waiter {
        let (waiter, entries) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.epoch = state.epoch.wrapping_add(1);
            state.waiters += 1;
            let entries: Vec<_> = state.entries.iter().filter_map(Weak::upgrade).collect();
            state.entries.retain(|entry| entry.strong_count() != 0);
            (Waiter(self.state.clone()), entries)
        };
        // Never run allocation destructors under the registry lock. A required
        // consumer remains registered throughout revocation and its FIFO wait.
        for entry in entries {
            entry.revoke();
        }
        waiter
    }

    pub(super) fn try_speculative(
        &self,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.semaphore.clone().try_acquire_many_owned(units)
    }

    #[cfg(test)]
    pub(super) fn try_acquire_many_owned(
        self: Arc<Self>,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        match self.try_speculative(units) {
            Err(TryAcquireError::NoPermits) => {
                let _waiter = self.pressure();
                self.try_speculative(units)
            }
            result => result,
        }
    }

    pub(super) async fn acquire_many_owned(
        self: Arc<Self>,
        units: u32,
    ) -> Result<OwnedSemaphorePermit, AcquireError> {
        if let Ok(permit) = self.try_speculative(units) {
            return Ok(permit);
        }
        let _waiter = self.pressure();
        // One original semaphore future, never recreated on a revocation wake.
        self.semaphore.clone().acquire_many_owned(units).await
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
        assert!(!budget.permits.unpressured(epoch));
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
        assert!(budget.permits.unpressured(epoch));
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
        assert!(pool.unpressured(epoch));
        let required = pool.clone().try_acquire_many_owned(4).unwrap();
        assert!(snapshot.0.lock().unwrap().is_none());
        assert!(
            !pool.unpressured(epoch),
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
        pool.register(&erased).unwrap();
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
