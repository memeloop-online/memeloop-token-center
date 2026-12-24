use std::{
    collections::HashMap,
    hash::Hash,
    ops::Deref,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Database, request_connection::RequestConnection};

#[derive(PartialEq)]
enum Phase {
    Acquiring,
    Unclaimed,
    Querying,
}

pub(super) struct ReadSlot<V> {
    // None wakes subscribers to take over checkout; Some is a SQL result,
    // including a missing price (Some(None)).
    sender: watch::Sender<Option<V>>,
    phase: Phase,
    next: Option<watch::Sender<Option<V>>>,
}

#[cfg(test)]
impl<V> ReadSlot<V> {
    pub(super) fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

pub(super) type ReadMap<K, V> = Mutex<HashMap<K, ReadSlot<V>>>;

pub(super) struct Reads<K, V>(Arc<ReadMap<K, V>>);

impl<K, V> Default for Reads<K, V> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(HashMap::new())))
    }
}

impl<K, V> Clone for Reads<K, V> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<K, V> Deref for Reads<K, V> {
    type Target = ReadMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub(super) struct ReadSender<K: Eq + Hash, V> {
    reads: Reads<K, V>,
    key: K,
    sender: watch::Sender<Option<V>>,
}

impl<K: Eq + Hash, V> ReadSender<K, V> {
    pub(super) fn send(&self, value: V) -> Result<(), watch::error::SendError<Option<V>>> {
        self.sender.send(Some(value))
    }

    pub(super) fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl<K: Eq + Hash, V> Drop for ReadSender<K, V> {
    fn drop(&mut self) {
        let mut queue = self.reads.lock().unwrap();
        let slot = queue.get_mut(&self.key).expect("active read");
        if let Some(next) = slot.next.take() {
            slot.sender = next;
            slot.phase = Phase::Acquiring;
        } else {
            queue.remove(&self.key);
        }
    }
}

pub(super) type PriceReads = Reads<(String, String), Option<super::ModelPrice>>;
pub(super) type GrantReads = Reads<(uuid::Uuid, uuid::Uuid, String, String), bool>;
pub(super) type DispatchReads = Reads<(Uuid, i64, i64), Option<Arc<sqlx::any::AnyRow>>>;

type BindingKey = (Uuid, Vec<(Uuid, Uuid, i64)>);
type Binding = (Uuid, Uuid, super::group_routing::CandidateGroupStrategy);
type SignalKey = Vec<(Uuid, i64, String)>;
type QuotaKey = (Uuid, Vec<(Uuid, i64, i64)>);
type CandidateKey = (
    Uuid,
    Uuid,
    String,
    String,
    Option<&'static str>,
    bool,
    Option<String>,
);
type CandidateBatch = (
    Arc<Vec<sqlx::any::AnyRow>>,
    Option<Arc<(String, super::ModelPrice)>>,
);
type DetailKey = (Uuid, Uuid, i64, i64, String);

#[derive(Default)]
pub(super) struct GroupReads {
    pub candidates: Reads<CandidateKey, CandidateBatch>,
    pub details: Reads<DetailKey, Option<Arc<sqlx::any::AnyRow>>>,
    pub bindings: Reads<BindingKey, Vec<Binding>>,
    pub signals: Reads<SignalKey, Vec<super::group_routing::ScopedTransientHealthSignal>>,
    pub quota: Reads<QuotaKey, super::quota_observations::QuotaBatch>,
}

pub(super) enum Read<K: Eq + Hash, V> {
    Query(RequestConnection, ReadSender<K, V>),
    Shared(V),
}

struct Pending<'a, K: Eq + Hash, V> {
    reads: &'a Reads<K, V>,
    key: Option<&'a K>,
    reserve_next: bool,
    follower: Option<watch::Receiver<Option<V>>>,
}

impl<K: Eq + Hash, V> Drop for Pending<'_, K, V> {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        let mut queue = self.reads.lock().unwrap();
        if let Some(receiver) = self.follower.take() {
            drop(receiver);
            // No owner remains to clean up if every subscriber cancels.
            if queue.get(key).is_some_and(|slot| {
                slot.phase == Phase::Unclaimed && slot.sender.receiver_count() == 0
            }) {
                queue.remove(key);
            }
            return;
        }
        let slot = queue.get_mut(key).expect("pending read");
        if slot.phase == Phase::Querying {
            // Cancelled before promotion: leave the running SQL intact.
            slot.next = None;
        } else if self.reserve_next && slot.sender.send(None).is_ok() {
            slot.phase = Phase::Unclaimed;
        } else {
            queue.remove(key);
        }
    }
}

impl Database {
    // Only readers queued before the SQL starts may share its snapshot.
    // Later readers wait for that generation to finish and elect one fresh
    // reader together, avoiding a connection-acquisition stampede per key.
    pub(super) async fn queued_read<K: Eq + Hash + Clone, V: Clone>(
        &self,
        reads: &Reads<K, V>,
        key: K,
    ) -> Result<Read<K, V>, sqlx::Error> {
        self.queue_generation(reads, key, false).await
    }

    pub(super) async fn queue_generation<K: Eq + Hash + Clone, V: Clone>(
        &self,
        reads: &Reads<K, V>,
        key: K,
        reserve_next: bool,
    ) -> Result<Read<K, V>, sqlx::Error> {
        self.queue_generation_with(reads, key, reserve_next, None)
            .await
    }

    pub(super) async fn queue_generation_with<K: Eq + Hash + Clone, V: Clone>(
        &self,
        reads: &Reads<K, V>,
        key: K,
        reserve_next: bool,
        mut checkout: Option<super::AdmissionConnection>,
    ) -> Result<Read<K, V>, sqlx::Error> {
        let (sender, previous) = 'elect: loop {
            let (mut receiver, accepting) = {
                let mut queue = reads.lock().unwrap();
                match queue.get_mut(&key) {
                    // Register late price readers together before waking them.
                    // Otherwise a fast checkout can seal the next generation
                    // before other already-queued readers are polled again.
                    Some(slot) if reserve_next && slot.phase == Phase::Querying => match &slot.next
                    {
                        Some(next) => (next.subscribe(), true),
                        None => {
                            let (sender, _) = watch::channel(None);
                            slot.next = Some(sender.clone());
                            break (sender, Some(slot.sender.subscribe()));
                        }
                    },
                    Some(slot) if slot.phase == Phase::Unclaimed => {
                        slot.phase = Phase::Acquiring;
                        break (slot.sender.clone(), None);
                    }
                    Some(slot) => (slot.sender.subscribe(), slot.phase != Phase::Querying),
                    None => {
                        let (sender, _) = watch::channel(None);
                        queue.insert(
                            key.clone(),
                            ReadSlot {
                                sender: sender.clone(),
                                phase: Phase::Acquiring,
                                next: None,
                            },
                        );
                        break (sender, None);
                    }
                }
            };
            // A follower must never pin a socket while the leader queues.
            drop(checkout.take());
            if accepting {
                let mut waiter = Pending {
                    reads,
                    key: reserve_next.then_some(&key),
                    reserve_next,
                    follower: Some(receiver),
                };
                let receiver = waiter.follower.as_mut().unwrap();
                while receiver.changed().await.is_ok() {
                    if let Some(value) = receiver.borrow_and_update().clone() {
                        waiter.key = None;
                        return Ok(Read::Shared(value));
                    }
                    let mut queue = reads.lock().unwrap();
                    if let Some(slot) = queue.get_mut(&key)
                        && slot.phase == Phase::Unclaimed
                        && receiver.same_channel(&slot.sender.subscribe())
                    {
                        slot.phase = Phase::Acquiring;
                        waiter.key = None;
                        break 'elect (slot.sender.clone(), None);
                    }
                }
            } else {
                // A reader that arrived after SQL started must not consume its
                // snapshot. Wait for that generation to finish, then elect one
                // fresh live reader for this queued generation.
                while receiver.changed().await.is_ok() {}
            }
        };
        let mut owner = Pending {
            reads,
            key: Some(&key),
            reserve_next,
            follower: None,
        };
        if let Some(mut previous) = previous {
            drop(checkout.take());
            while previous.changed().await.is_ok() {}
        }
        let connection = match self.take_admission_connection(checkout) {
            Some(connection) => *connection,
            None => Box::pin(self.acquire_request_connection("executor_acquire")).await?,
        };
        reads
            .lock()
            .unwrap()
            .get_mut(&key)
            .expect("pending read must own its registry entry")
            .phase = Phase::Querying;
        owner.key = None;
        drop(owner);
        let sender = ReadSender {
            reads: reads.clone(),
            key,
            sender,
        };
        Ok(Read::Query(connection, sender))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dispatch_follower_returns_the_only_checkout_before_waiting() {
        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        let checkout = db.completed_read(db.pool.acquire().await.unwrap());
        let reads: Reads<u8, bool> = Reads::default();
        let mut owner = Box::pin(db.queue_generation(&reads, 1, true));
        assert!(futures_util::poll!(&mut owner).is_pending());
        let mut follower = Box::pin(db.queue_generation_with(&reads, 1, true, Some(checkout)));
        assert!(futures_util::poll!(&mut follower).is_pending());
        let Read::Query(connection, sender) =
            tokio::time::timeout(std::time::Duration::from_secs(2), owner)
                .await
                .expect("a follower must not starve the elected reader")
                .unwrap()
        else {
            panic!("first reader lost ownership");
        };
        // The next reader owns a generation but must wait for this sender.
        let checkout = db.completed_read(connection);
        let mut next = Box::pin(db.queue_generation_with(&reads, 1, true, Some(checkout)));
        assert!(futures_util::poll!(&mut next).is_pending());
        let available = tokio::time::timeout(std::time::Duration::from_secs(2), db.pool.acquire())
            .await
            .expect("the next generation held a checkout while waiting")
            .unwrap();
        available.finish();
        drop(next);
        sender.send(true).unwrap();
        drop(sender);
        assert!(matches!(follower.await.unwrap(), Read::Shared(true)));
        assert!(reads.lock().unwrap().is_empty());
        db.close().await;
    }

    #[tokio::test]
    async fn last_cancelled_price_subscriber_cleans_up_unclaimed_checkout() {
        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        let held = db.pool.acquire().await.unwrap();
        let reads: Reads<u8, Option<u8>> = Reads::default();
        let mut owner = Box::pin(db.queue_generation(&reads, 1, true));
        let mut follower = Box::pin(db.queue_generation(&reads, 1, true));
        assert!(futures_util::poll!(&mut owner).is_pending());
        assert!(futures_util::poll!(&mut follower).is_pending());
        drop(owner);
        drop(follower);
        assert!(reads.lock().unwrap().is_empty());
        held.finish();
        db.close().await;
    }

    #[tokio::test]
    async fn promoted_price_owner_cancellation_preserves_unpolled_subscribers() {
        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        let reads: Reads<u8, Option<u8>> = Reads::default();
        let read = || Box::pin(db.queue_generation(&reads, 1, true));
        let Read::Query(held, active) = read().await.unwrap() else {
            panic!("expected initial checkout");
        };
        let mut promoted = read();
        let mut replacement = read();
        let mut delayed = read();
        assert!(futures_util::poll!(&mut promoted).is_pending());
        assert!(futures_util::poll!(&mut replacement).is_pending());
        assert!(futures_util::poll!(&mut delayed).is_pending());
        active.send(Some(1)).unwrap();
        drop(active);
        // The only connection is still held, so promotion cannot reach SQL.
        assert!(futures_util::poll!(&mut promoted).is_pending());
        drop(promoted);
        held.finish();

        let Read::Query(connection, fresh) = replacement.await.unwrap() else {
            panic!("expected exactly one replacement checkout");
        };
        connection.finish();
        fresh.send(Some(2)).unwrap();
        drop(fresh);
        // No poll since registration: this must not initiate another query.
        assert!(matches!(
            futures_util::poll!(&mut delayed),
            std::task::Poll::Ready(Ok(Read::Shared(Some(2))))
        ));
        assert!(reads.lock().unwrap().is_empty());
        db.close().await;
    }

    #[tokio::test]
    async fn late_price_readers_share_one_fresh_checkout_even_when_polled_apart() {
        let db = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        let reads: Reads<u8, Option<u8>> = Reads::default();
        let read = || Box::pin(db.queue_generation(&reads, 1, true));
        let Read::Query(connection, active) = read().await.unwrap() else {
            panic!("expected initial checkout");
        };
        let mut cancelled = read();
        let mut leader = read();
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        assert!(futures_util::poll!(&mut leader).is_pending());
        drop(cancelled);
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut follower = read();
        assert!(futures_util::poll!(&mut follower).is_pending());
        connection.finish();
        active.send(Some(1)).unwrap();
        drop(active);

        let Read::Query(connection, fresh) = leader.await.unwrap() else {
            panic!("expected a fresh checkout");
        };
        connection.finish();
        fresh.send(Some(2)).unwrap();
        drop(fresh);
        assert!(matches!(follower.await.unwrap(), Read::Shared(Some(2))));
        assert!(reads.lock().unwrap().is_empty());
        db.close().await;
    }

    #[tokio::test]
    async fn readers_after_sql_start_receive_a_fresh_generation() {
        let database = Database::connect_with_max("sqlite::memory:", 1)
            .await
            .unwrap();
        let held = database.pool.acquire().await.unwrap();
        let reads: Reads<u8, Option<u8>> = Reads::default();

        let mut leader = Box::pin(database.queued_read(&reads, 1));
        let mut early = Box::pin(database.queued_read(&reads, 1));
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert!(futures_util::poll!(&mut early).is_pending());

        held.finish();
        let (connection, sender) = match leader.await.unwrap() {
            Read::Query(connection, sender) => (connection, sender),
            Read::Shared(_) => panic!("the first reader must own the query"),
        };

        let mut late = Box::pin(database.queued_read(&reads, 1));
        assert!(futures_util::poll!(&mut late).is_pending());
        connection.finish();
        sender.send(Some(1)).unwrap();
        assert!(futures_util::poll!(&mut late).is_pending());
        assert!(matches!(early.await.unwrap(), Read::Shared(Some(1))));

        drop(sender);
        let (connection, fresh) = match late.await.unwrap() {
            Read::Query(connection, sender) => (connection, sender),
            Read::Shared(_) => panic!("a late reader must not consume the prior snapshot"),
        };
        let _ = fresh.send(Some(2));
        connection.finish();
        database.close().await;
    }
}
