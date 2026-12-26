use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::Notify;

use crate::{
    db::{Database, EarlyRequestTerminal},
    proxy_lifecycle::{ProxyLifecycleActivity, ProxyLifecycleCounter},
};

const MAX_RECORD_BYTES: u64 = 4096;
const REPLAY_BATCH: usize = 64;
const MAX_PENDING_WRITES: usize = 64;
const WRITE_DEADLINE: Duration = Duration::from_millis(250);

pub(crate) struct Journal {
    directories: Vec<PathBuf>,
    database: Database,
    wake: Arc<Notify>,
    writes: Arc<tokio::sync::Mutex<()>>,
    pending_writes: Arc<tokio::sync::Semaphore>,
    deferred: Arc<Mutex<VecDeque<(EarlyRequestTerminal, ProxyLifecycleActivity)>>>,
    accepted: Arc<ProxyLifecycleCounter>,
    inflight: Arc<AtomicUsize>,
    written: Arc<AtomicU64>,
    replayed: AtomicU64,
    failed: AtomicU64,
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn new(directory: PathBuf, database: Database) -> Arc<Self> {
        Self::with_background(directory, None, database, true)
    }

    pub(crate) fn with_background(
        directory: PathBuf,
        scope: Option<&[String]>,
        database: Database,
        background: bool,
    ) -> Arc<Self> {
        let directories = match scope {
            Some(names) => names
                .iter()
                .map(|name| directory.with_file_name(name))
                .collect(),
            None => vec![directory],
        };
        let journal = Arc::new(Self {
            directories,
            database: database.clone(),
            wake: Arc::new(Notify::new()),
            writes: Arc::new(tokio::sync::Mutex::new(())),
            pending_writes: Arc::new(tokio::sync::Semaphore::new(MAX_PENDING_WRITES)),
            deferred: Arc::new(Mutex::new(VecDeque::new())),
            accepted: Arc::new(ProxyLifecycleCounter::default()),
            inflight: Arc::new(AtomicUsize::new(0)),
            written: Arc::new(AtomicU64::new(0)),
            replayed: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        });
        if !background {
            return journal;
        }
        let owner = Arc::downgrade(&journal);
        let wake = journal.wake.clone();
        tokio::spawn(async move {
            while let Some(journal) = owner.upgrade() {
                journal.replay(&database).await;
                drop(journal);
                tokio::select! {
                    _ = wake.notified() => {},
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                }
            }
        });
        journal
    }

    pub(crate) async fn append(&self, record: EarlyRequestTerminal) -> bool {
        let request_id = record.request_id;
        let Ok(_pending) = self.pending_writes.clone().try_acquire_owned() else {
            return self.unavailable(request_id, "journal_queue_full");
        };
        let writes = self.writes.clone();
        // Waiting for the local writer is a lost terminal: the response must
        // say so. A database that is busy after the writer is acquired is not.
        // That deadline must not cancel the queueing step itself.
        let _writer = match tokio::time::timeout(WRITE_DEADLINE, writes.lock_owned()).await {
            Ok(writer) => writer,
            Err(_) => return self.unavailable(request_id, "journal_write_timeout"),
        };
        let database = self.database.clone();
        let written = self.written.clone();
        let deferred = self.deferred.clone();
        let wake = self.wake.clone();
        let queued = record.clone();
        let write = database.record_early_request_terminal(&record);
        tokio::pin!(write);
        match tokio::time::timeout(WRITE_DEADLINE, &mut write).await {
            Ok(Ok(())) => {
                written.fetch_add(1, Ordering::Relaxed);
                true
            }
            _ => {
                deferred
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push_back((queued, self.accepted.start()));
                wake.notify_one();
                true
            }
        }
    }

    pub(crate) async fn drain(&self) {
        // HTTP has drained: no new append can arrive. Keep ownership across
        // queue -> replay -> retry, until each accepted in-memory row commits.
        self.accepted.wait_for_idle().await;
    }

    fn unavailable(&self, request_id: uuid::Uuid, reason: &'static str) -> bool {
        self.failed.fetch_add(1, Ordering::Relaxed);
        tracing::error!(%request_id, reason, "early request terminal recording failed");
        false
    }

    #[cfg(test)]
    pub(crate) async fn hold_writer_for_test(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.writes.clone().lock_owned().await
    }

    #[cfg(test)]
    pub(crate) fn pending_writes_for_test(&self) -> usize {
        MAX_PENDING_WRITES - self.pending_writes.available_permits()
    }

    async fn replay(&self, database: &Database) {
        let deferred = {
            let mut queued = self
                .deferred
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let count = queued.len().min(REPLAY_BATCH);
            queued.drain(..count).collect::<Vec<_>>()
        };
        if !deferred.is_empty() {
            self.inflight.fetch_add(deferred.len(), Ordering::AcqRel);
        }
        let mut pending = deferred;
        let mut index = 0;
        while index < pending.len() {
            match database
                .record_early_request_terminal(&pending[index].0)
                .await
            {
                Ok(()) => {
                    self.written.fetch_add(1, Ordering::Relaxed);
                    self.inflight.fetch_sub(1, Ordering::AcqRel);
                    index += 1;
                }
                Err(error) => {
                    tracing::warn!(
                        request_id = %pending[index].0.request_id,
                        error_category = error.diagnostic_category(),
                        "early request terminal retained for replay"
                    );
                    let retained = pending.split_off(index);
                    self.inflight.fetch_sub(retained.len(), Ordering::AcqRel);
                    let mut queued = self
                        .deferred
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner());
                    for record in retained.into_iter().rev() {
                        queued.push_front(record);
                    }
                    return;
                }
            }
        }
        drop(pending);
        for directory in &self.directories {
            self.replay_directory(database, directory).await;
        }
    }

    async fn replay_directory(&self, database: &Database, directory: &std::path::Path) {
        let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
            return;
        };
        let mut processed = 0;
        'records: while let Ok(Some(entry)) = entries.next_entry().await {
            if processed >= REPLAY_BATCH {
                break;
            }
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) != Some("json") {
                continue;
            }
            processed += 1;
            if !entry.file_type().await.is_ok_and(|kind| kind.is_file()) {
                continue;
            }
            let Ok(metadata) = entry.metadata().await else {
                continue;
            };
            if !metadata.is_file() || metadata.len() > MAX_RECORD_BYTES {
                self.failed.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let Ok(bytes) = tokio::fs::read(&path).await else {
                continue;
            };
            let Ok(record) = serde_json::from_slice::<EarlyRequestTerminal>(&bytes) else {
                self.failed.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            if path.file_stem().and_then(|value| value.to_str())
                != Some(record.request_id.to_string().as_str())
            {
                self.failed.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            for other in &self.directories {
                if other == directory {
                    continue;
                }
                let peer = other.join(entry.file_name());
                match tokio::fs::symlink_metadata(&peer).await {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Ok(meta) if meta.is_file() && meta.len() <= MAX_RECORD_BYTES => {
                        if tokio::fs::read(peer).await.is_ok_and(|copy| copy == bytes) {
                            continue;
                        }
                    }
                    _ => {}
                }
                self.failed.fetch_add(1, Ordering::Relaxed);
                tracing::error!(request_id = %record.request_id, "conflicting or unreadable early terminal copies retained");
                continue 'records;
            }
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                database.record_early_request_terminal(&record),
            )
            .await;
            match result {
                Ok(Ok(())) => {
                    if tokio::fs::remove_file(&path).await.is_ok() {
                        self.replayed.fetch_add(1, Ordering::Relaxed);
                    }
                }
                _ => {
                    self.failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(request_id = %record.request_id, reason = "database_retry", "early request terminal retained for replay");
                    break;
                }
            }
        }
    }

    pub(crate) fn metrics(&self) -> String {
        format!(
            "# TYPE memeloop_token_center_early_terminal_total counter\nmemeloop_token_center_early_terminal_total{{outcome=\"journaled\"}} {}\nmemeloop_token_center_early_terminal_total{{outcome=\"replayed\"}} {}\nmemeloop_token_center_early_terminal_total{{outcome=\"failed\"}} {}\n",
            self.written.load(Ordering::Relaxed),
            self.replayed.load(Ordering::Relaxed),
            self.failed.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) async fn drain_for_test(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                self.replay(&self.database).await;
                let queued = self
                    .deferred
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .is_empty()
                    && self.inflight.load(Ordering::Acquire) == 0;
                let mut pending = false;
                for directory in &self.directories {
                    let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
                        continue;
                    };
                    while let Ok(Some(entry)) = entries.next_entry().await {
                        pending |= entry.path().extension().and_then(|value| value.to_str())
                            == Some("json");
                    }
                }
                if queued && !pending {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("early terminal journal drained");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn saturated_journal_queue_fails_without_spawning_or_publishing() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("queue.db").display()
        ))
        .await
        .unwrap();
        let path = directory.path().join("journal");
        let journal = Journal::new(path.clone(), database.clone());
        let held = journal
            .pending_writes
            .clone()
            .acquire_many_owned(MAX_PENDING_WRITES as u32)
            .await
            .unwrap();
        let now = crate::db::unix_millis();
        assert!(
            !journal
                .append(EarlyRequestTerminal {
                    request_id: uuid::Uuid::now_v7(),
                    tenant_id: uuid::Uuid::nil(),
                    key_id: uuid::Uuid::nil(),
                    created_at: now,
                    completed_at: now,
                    duration_ms: 0,
                    protocol: "openai".into(),
                    model: "synthetic".into(),
                    status_code: 503,
                    error_code: "no_authorized_upstream_candidate".into(),
                })
                .await
        );
        assert_eq!(journal.written.load(Ordering::Relaxed), 0);
        assert_eq!(journal.failed.load(Ordering::Relaxed), 1);
        assert!(!path.exists());
        drop(held);
        assert_eq!(journal.pending_writes_for_test(), 0);
        database.close().await;
    }
}
