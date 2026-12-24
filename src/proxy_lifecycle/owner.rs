use super::*;
use crate::db::{
    ProxyRequestOwner, REQUEST_OWNER_HEARTBEAT_MILLIS, REQUEST_OWNER_LEASE_MILLIS, RenewalStatus,
};
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::watch;
use tokio::time::Instant;

const INTERVAL: Duration = Duration::from_millis(REQUEST_OWNER_HEARTBEAT_MILLIS as u64);
const LIFETIME: Duration = Duration::from_millis(REQUEST_OWNER_LEASE_MILLIS as u64);

struct Registration {
    identity: ProxyRequestOwner,
    result: watch::Sender<(Instant, RenewalStatus)>,
}

#[derive(Default)]
pub(super) struct OwnerRenewals {
    active: Mutex<HashMap<Uuid, Registration>>,
}

struct Subscription {
    token: Uuid,
    batch: Arc<OwnerRenewals>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.batch.active.lock().unwrap().remove(&self.token);
    }
}

impl OwnerRenewals {
    pub(super) fn start(database: Database) -> Arc<Self> {
        let batch = Arc::new(Self::default());
        let weak = Arc::downgrade(&batch);
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(Instant::now() + INTERVAL, INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                let Some(batch) = weak.upgrade() else { break };
                batch.heartbeat(&database).await;
            }
        });
        batch
    }

    async fn heartbeat(&self, database: &Database) {
        let owners: Vec<_> = self
            .active
            .lock()
            .unwrap()
            .values()
            .map(|entry| entry.identity.clone())
            .collect();
        if owners.is_empty() {
            return;
        }
        let started = Instant::now();
        let Ok(Ok(statuses)) =
            tokio::time::timeout(INTERVAL, database.renew_proxy_owner_batch(&owners)).await
        else {
            tracing::warn!(
                owners = owners.len(),
                "proxy owner heartbeat batch unconfirmed"
            );
            return;
        };
        let active = self.active.lock().unwrap();
        for (token, status) in statuses {
            if let Some(entry) = active.get(&token) {
                entry.result.send_replace((started, status));
            }
        }
    }

    pub(super) fn track(
        self: &Arc<Self>,
        identity: ProxyRequestOwner,
        started: Instant,
        lost: watch::Sender<bool>,
    ) -> RequestOwnerLease {
        let subscription = Subscription {
            token: identity.token,
            batch: self.clone(),
        };
        let (result, mut updates) = watch::channel((started, RenewalStatus::Active));
        self.active
            .lock()
            .unwrap()
            .insert(identity.token, Registration { identity, result });
        // The local expiry remains per request, even if the batch is blocked,
        // fails, or skips a locked row. No unconfirmed attempt buys time.
        let task = tokio::spawn(async move {
            let _subscription = subscription;
            let mut deadline = started + LIFETIME;
            loop {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => break,
                    changed = updates.changed() => {
                        if changed.is_err() { break; }
                        let (confirmed, status) = *updates.borrow_and_update();
                        match status {
                            RenewalStatus::Active => deadline = confirmed + LIFETIME,
                            RenewalStatus::Finished => return,
                            RenewalStatus::Lost => break,
                        }
                    }
                }
            }
            lost.send_replace(true);
        });
        RequestOwnerLease { task }
    }
}

pub(super) struct RequestOwnerLease {
    task: tokio::task::JoinHandle<()>,
}

impl RequestOwnerLease {
    pub(super) fn from_admission(
        database: Database,
        identity: ProxyRequestOwner,
        started: tokio::time::Instant,
        lost: watch::Sender<bool>,
    ) -> Self {
        let task = tokio::spawn(async move {
            renew_owner_until_lost(started, lost, || async {
                if database.renew_proxy_request_owner(&identity).await? {
                    Ok(RenewalStatus::Active)
                } else if database.proxy_request_owner_finished(&identity).await? {
                    Ok(RenewalStatus::Finished)
                } else {
                    Ok(RenewalStatus::Lost)
                }
            })
            .await;
        });
        Self { task }
    }
}

impl Drop for RequestOwnerLease {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// Observe inactivity, not total queue time. A stalled write can still commit:
// abandon only renewal, never cancel or restart its SQL.
pub(crate) async fn watch_disconnect_write<T>(
    write: impl std::future::Future<Output = T>,
    progress: impl Fn() -> Option<u64>,
    on_stall: impl FnOnce(),
) -> T {
    tokio::pin!(write);
    let mut last = progress();
    loop {
        if let Ok(result) = tokio::time::timeout(MAX_PROXY_FINALIZATION_LIFETIME, &mut write).await
        {
            return result;
        }
        let current = progress();
        if current == last {
            on_stall();
            return write.await;
        }
        last = current;
    }
}

async fn renew_owner_until_lost<F, Renewal>(
    started: tokio::time::Instant,
    lost: watch::Sender<bool>,
    mut renew: F,
) where
    F: FnMut() -> Renewal,
    Renewal: std::future::Future<Output = Result<RenewalStatus, AppError>>,
{
    let mut confirmed = started;
    loop {
        let deadline = confirmed + LIFETIME;
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => break,
            _ = tokio::time::sleep(INTERVAL) => {}
        }
        let renewal_started = tokio::time::Instant::now();
        match tokio::time::timeout_at(deadline.min(renewal_started + INTERVAL), renew()).await {
            Ok(Ok(RenewalStatus::Active)) => confirmed = renewal_started,
            Ok(Ok(RenewalStatus::Finished)) => return,
            Ok(Ok(RenewalStatus::Lost)) => break,
            Ok(Err(_)) | Err(_) => {}
        }
    }
    lost.send_replace(true);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(start_paused = true)]
    async fn batch_expiry_is_per_owner_and_skipped_rows_do_not_gain_time() {
        let batch = Arc::new(OwnerRenewals::default());
        let started = Instant::now();
        let mut leases = Vec::new();
        for _ in 0..1024 {
            let identity = ProxyRequestOwner {
                request_id: Uuid::now_v7(),
                tenant_id: Uuid::now_v7(),
                key_id: Uuid::now_v7(),
                reservation_id: Uuid::now_v7(),
                token: Uuid::now_v7(),
            };
            let (lost, receiver) = watch::channel(false);
            leases.push((
                identity.token,
                batch.track(identity, started, lost),
                receiver,
            ));
        }
        tokio::task::yield_now().await;
        tokio::time::advance(INTERVAL).await;
        let skipped = leases[0].0;
        for (&token, entry) in batch.active.lock().unwrap().iter() {
            if token != skipped {
                entry
                    .result
                    .send_replace((Instant::now(), RenewalStatus::Active));
            }
        }
        // A single yield does not guarantee every watchdog was scheduled.
        for _ in &leases {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(LIFETIME - INTERVAL).await;
        leases[0].2.changed().await.unwrap();
        assert!(*leases[0].2.borrow_and_update());
        assert!(leases[1..].iter().all(|(_, _, lost)| !*lost.borrow()));
        for (_, lease, mut lost) in leases {
            drop(lease);
            assert!(lost.changed().await.is_err());
        }
        assert!(batch.active.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn live_owner_renews_beyond_thirty_minutes_without_a_total_deadline() {
        let (lost, receiver) = watch::channel(false);
        let renewals = Arc::new(AtomicUsize::new(0));
        let observed = renewals.clone();
        let task = tokio::spawn(renew_owner_until_lost(
            tokio::time::Instant::now(),
            lost,
            move || {
                observed.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(RenewalStatus::Active))
            },
        ));
        tokio::task::yield_now().await;
        for _ in 0..100 {
            tokio::time::advance(Duration::from_millis(REQUEST_OWNER_HEARTBEAT_MILLIS as u64))
                .await;
            tokio::task::yield_now().await;
            assert!(!*receiver.borrow());
        }
        assert!(renewals.load(Ordering::SeqCst) >= 100);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn disconnect_renews_across_queue_progress_then_releases_without_cancelling_sql() {
        let (lost, mut listener) = watch::channel(false);
        let renewals = Arc::new(AtomicUsize::new(0));
        let observed = renewals.clone();
        let owner = RequestOwnerLease {
            task: tokio::spawn(renew_owner_until_lost(Instant::now(), lost, move || {
                observed.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(RenewalStatus::Active))
            })),
        };
        let progress = std::cell::Cell::new(Some(0));
        let (commit, result) = tokio::sync::oneshot::channel();
        let mut writer = Box::pin(watch_disconnect_write(
            result,
            || progress.get(),
            || drop(owner),
        ));
        assert!(futures_util::poll!(&mut writer).is_pending());
        tokio::task::yield_now().await;
        let started = Instant::now();
        for turn in 1..=10 {
            progress.set(Some(turn));
            tokio::time::advance(INTERVAL).await;
            tokio::task::yield_now().await;
            assert!(futures_util::poll!(&mut writer).is_pending());
        }
        assert!(started.elapsed() > LIFETIME);
        assert!(renewals.load(Ordering::SeqCst) >= 9);
        assert!(listener.has_changed().is_ok());

        // Checkout is progress once. A stuck transaction then loses renewal,
        // while the original writer can still receive the commit result.
        progress.set(None);
        for _ in 0..2 {
            tokio::time::advance(MAX_PROXY_FINALIZATION_LIFETIME).await;
            assert!(futures_util::poll!(&mut writer).is_pending());
        }
        assert!(
            tokio::time::timeout(INTERVAL, listener.changed())
                .await
                .expect("stalled writer retained renewal")
                .is_err()
        );
        commit.send(42).unwrap();
        assert_eq!(writer.await.unwrap(), 42);
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_cleanup_timeout_drops_the_owner_and_stops_renewal() {
        let (lost, _receiver) = watch::channel(false);
        let renewals = Arc::new(AtomicUsize::new(0));
        let observed = renewals.clone();
        let task = tokio::spawn(renew_owner_until_lost(
            tokio::time::Instant::now(),
            lost,
            move || {
                observed.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(RenewalStatus::Active))
            },
        ));
        let counter = Arc::new(ProxyLifecycleCounter::default());
        let mut permit = counter.start();
        permit.owner = Some(RequestOwnerLease { task });
        assert!(
            tokio::time::timeout(MAX_PROXY_FINALIZATION_LIFETIME, async move {
                let _permit = permit;
                std::future::pending::<()>().await;
            })
            .await
            .is_err()
        );
        assert_eq!(counter.active(), 0);
        let stopped = renewals.load(Ordering::SeqCst);
        assert_eq!(stopped, 1);
        tokio::time::advance(Duration::from_secs(1900)).await;
        tokio::task::yield_now().await;
        assert_eq!(renewals.load(Ordering::SeqCst), stopped);
    }

    #[tokio::test(start_paused = true)]
    async fn unrenewable_owner_loses_authority_at_the_last_confirmed_lease() {
        let (lost, mut receiver) = watch::channel(false);
        let started = tokio::time::Instant::now();
        renew_owner_until_lost(started, lost, || {
            std::future::ready(Err(AppError::internal(
                "owner_unrenewable_owner_loses_authority_at_the_last_confirmed_le",
            )))
        })
        .await;
        assert!(*receiver.borrow_and_update());
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(REQUEST_OWNER_LEASE_MILLIS as u64)
        );
    }
}
