use std::{collections::HashMap, hash::Hash, sync::Mutex};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Database, request_connection::RequestConnection};

pub(super) type Reads<K, V> = Mutex<HashMap<K, watch::Sender<V>>>;
pub(super) type PriceReads = Reads<(String, String), Option<super::ModelPrice>>;
pub(super) type GrantReads = Reads<(uuid::Uuid, uuid::Uuid, String, String), bool>;
pub(super) type DispatchReads = Reads<(Uuid, i64, i64), Option<std::sync::Arc<sqlx::any::AnyRow>>>;

type BindingKey = (Uuid, Vec<(Uuid, Uuid, i64)>);
type Binding = (Uuid, Uuid, super::group_routing::CandidateGroupStrategy);
type SignalKey = Vec<(Uuid, i64, String)>;
type QuotaKey = (Uuid, Vec<(Uuid, i64, i64)>);
type CandidateKey = (Uuid, Uuid, String, String, Option<&'static str>, bool);
type DetailKey = (Uuid, Uuid, i64, i64, String);

#[derive(Default)]
pub(super) struct GroupReads {
    pub candidates: Reads<CandidateKey, std::sync::Arc<Vec<sqlx::any::AnyRow>>>,
    pub details: Reads<DetailKey, Option<std::sync::Arc<sqlx::any::AnyRow>>>,
    pub bindings: Reads<BindingKey, Vec<Binding>>,
    pub signals: Reads<SignalKey, Vec<super::group_routing::ScopedTransientHealthSignal>>,
    pub quota: Reads<QuotaKey, super::quota_observations::QuotaBatch>,
}

pub(super) enum Read<V> {
    Query(RequestConnection, watch::Sender<V>),
    Shared(V),
}

struct Pending<'a, K: Eq + Hash, V>(&'a Reads<K, V>, K);

impl<K: Eq + Hash, V> Drop for Pending<'_, K, V> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

impl Database {
    // Only readers queued before the SQL starts may share its snapshot.
    // Cancellation drops the sender, letting followers elect a new reader.
    pub(super) async fn queued_read<K: Eq + Hash + Clone, V: Clone + Default>(
        &self,
        reads: &Reads<K, V>,
        key: K,
    ) -> Result<Read<V>, sqlx::Error> {
        let sender = loop {
            let mut receiver = {
                let mut queue = reads.lock().unwrap();
                match queue.get(&key) {
                    Some(sender) => sender.subscribe(),
                    None => {
                        let (tx, _) = watch::channel(V::default());
                        queue.insert(key.clone(), tx.clone());
                        break tx;
                    }
                }
            };
            if receiver.changed().await.is_ok() {
                return Ok(Read::Shared(receiver.borrow().clone()));
            }
        };
        let owner = Pending(reads, key);
        let connection = Box::pin(self.acquire_request_connection("executor_acquire")).await?;
        drop(owner);
        Ok(Read::Query(connection, sender))
    }
}
