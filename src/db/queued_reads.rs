use std::{
    collections::HashMap,
    hash::Hash,
    ops::Deref,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Database, request_connection::RequestConnection};

pub(super) struct ReadSlot<V> {
    sender: watch::Sender<V>,
    accepting: bool,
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
    sender: watch::Sender<V>,
}

impl<K: Eq + Hash, V> ReadSender<K, V> {
    pub(super) fn send(&self, value: V) -> Result<(), watch::error::SendError<V>> {
        self.sender.send(value)
    }

    pub(super) fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl<K: Eq + Hash, V> Drop for ReadSender<K, V> {
    fn drop(&mut self) {
        self.reads.lock().unwrap().remove(&self.key);
    }
}

pub(super) type PriceReads = Reads<(String, String), Option<super::ModelPrice>>;
pub(super) type GrantReads = Reads<(uuid::Uuid, uuid::Uuid, String, String), bool>;
pub(super) type DispatchReads = Reads<(Uuid, i64, i64), Option<Arc<sqlx::any::AnyRow>>>;

type BindingKey = (Uuid, Vec<(Uuid, Uuid, i64)>);
type Binding = (Uuid, Uuid, super::group_routing::CandidateGroupStrategy);
type SignalKey = Vec<(Uuid, i64, String)>;
type QuotaKey = (Uuid, Vec<(Uuid, i64, i64)>);
type CandidateKey = (Uuid, Uuid, String, String, Option<&'static str>, bool);
type DetailKey = (Uuid, Uuid, i64, i64, String);

#[derive(Default)]
pub(super) struct GroupReads {
    pub candidates: Reads<CandidateKey, Arc<Vec<sqlx::any::AnyRow>>>,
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
    key: Option<K>,
}

impl<K: Eq + Hash, V> Drop for Pending<'_, K, V> {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        self.reads.lock().unwrap().remove(&key);
    }
}

impl<'a, K: Eq + Hash, V> Pending<'a, K, V> {
    fn disarm(&mut self) {
        self.key = None;
    }
}

impl Database {
    // Only readers queued before the SQL starts may share its snapshot.
    // Later readers wait for that generation to finish and elect one fresh
    // reader together, avoiding a connection-acquisition stampede per key.
    // Cancellation drops the sender, letting followers elect a new reader.
    pub(super) async fn queued_read<K: Eq + Hash + Clone, V: Clone + Default>(
        &self,
        reads: &Reads<K, V>,
        key: K,
    ) -> Result<Read<K, V>, sqlx::Error> {
        let sender = loop {
            let (mut receiver, accepting) = {
                let mut queue = reads.lock().unwrap();
                match queue.get(&key) {
                    Some(slot) => (slot.sender.subscribe(), slot.accepting),
                    None => {
                        let (sender, _) = watch::channel(V::default());
                        queue.insert(
                            key.clone(),
                            ReadSlot {
                                sender: sender.clone(),
                                accepting: true,
                            },
                        );
                        break sender;
                    }
                }
            };
            if accepting {
                if receiver.changed().await.is_ok() {
                    return Ok(Read::Shared(receiver.borrow().clone()));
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
            key: Some(key.clone()),
        };
        let connection = Box::pin(self.acquire_request_connection("executor_acquire")).await?;
        reads
            .lock()
            .unwrap()
            .get_mut(&key)
            .expect("pending read must own its registry entry")
            .accepting = false;
        let sender = ReadSender {
            reads: reads.clone(),
            key,
            sender,
        };
        owner.disarm();
        Ok(Read::Query(connection, sender))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
