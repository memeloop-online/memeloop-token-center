//! Detached, bounded verification of immutable build representations.
//! Cancelling a response never cancels verification or releases its reservation.
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, Semaphore};
const HTTP_WAIT: Duration = Duration::from_secs(2);
const MAX_KEYS: usize = 64;
const MAX_MEMORY: usize = 32 * 1024 * 1024;
const VERIFY_RESERVATION: usize = 16 * 1024 * 1024;
const MAX_SOURCE: usize = 8 * 1024 * 1024;
const MAX_GZIP: usize = 4 * 1024 * 1024;
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    root: PathBuf,
    path: String,
    generation: String,
}
enum Outcome {
    Pending,
    Ready(Arc<Verified>),
    StableIdentity,
    HardFailure,
    Retry(Instant),
}
struct Slot {
    outcome: Mutex<Outcome>,
    ready: Notify,
}
impl Slot {
    fn pending() -> Arc<Self> {
        Arc::new(Self {
            outcome: Mutex::new(Outcome::Pending),
            ready: Notify::new(),
        })
    }
    fn complete(&self) -> bool {
        !matches!(*self.outcome.lock().unwrap(), Outcome::Pending)
    }
    async fn wait(&self) -> Result<Option<Arc<Verified>>, ()> {
        loop {
            let notified = self.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match &*self.outcome.lock().unwrap() {
                Outcome::Ready(bytes) => return Ok(Some(bytes.clone())),
                Outcome::StableIdentity => return Ok(None),
                Outcome::HardFailure | Outcome::Retry(_) => return Err(()),
                Outcome::Pending => {}
            }
            notified.await;
        }
    }
}
#[cfg(test)]
type TestGate = Arc<(Mutex<bool>, std::sync::Condvar)>;
#[cfg(test)]
fn wait_at_gate(gate: &TestGate) {
    let (lock, wake) = gate.as_ref();
    let mut open = lock.lock().unwrap();
    while !*open {
        open = wake.wait(open).unwrap();
    }
}
struct Queued {
    key: Key,
    deadline: tokio::time::Instant,
}
#[derive(Default)]
struct Directory {
    entries: BTreeMap<Key, Arc<Slot>>,
    pending: VecDeque<Queued>,
    running: usize,
    dispatching: bool,
}
struct Cache {
    directory: Mutex<Directory>,
    changed: Arc<Notify>,
    memory: Arc<AtomicUsize>,
    validations: AtomicUsize,
    validators: Arc<Semaphore>,
    #[cfg(test)]
    gate: Mutex<Option<TestGate>>,
    #[cfg(test)]
    publish_gate: Option<TestGate>,
    #[cfg(test)]
    enqueued: Notify,
    #[cfg(test)]
    started: Mutex<Vec<String>>,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            directory: Mutex::default(),
            changed: Arc::default(),
            memory: Arc::default(),
            validations: AtomicUsize::new(0),
            validators: Arc::new(Semaphore::new(2)),
            #[cfg(test)]
            gate: Mutex::default(),
            #[cfg(test)]
            publish_gate: None,
            #[cfg(test)]
            enqueued: Notify::new(),
            #[cfg(test)]
            started: Mutex::default(),
        }
    }
}
static CACHE: OnceLock<Cache> = OnceLock::new();
pub(super) struct Verified {
    bytes: Box<[u8]>,
    memory: Arc<AtomicUsize>,
    changed: Arc<Notify>,
}
impl AsRef<[u8]> for Verified {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for Verified {
    fn drop(&mut self) {
        self.memory.fetch_sub(self.bytes.len(), Ordering::AcqRel);
        self.changed.notify_one();
    }
}
struct Reservation {
    bytes: usize,
    memory: Arc<AtomicUsize>,
    changed: Arc<Notify>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.fetch_sub(self.bytes, Ordering::AcqRel);
        self.changed.notify_one();
    }
}
async fn stamp(path: &Path) -> Option<String> {
    let metadata = tokio::fs::metadata(path).await.ok()?;
    let modified = metadata
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(format!(
            "{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            modified.as_nanos()
        ))
    }
    #[cfg(not(unix))]
    {
        Some(format!("{}:{}", metadata.len(), modified.as_nanos()))
    }
}
pub(super) async fn get(root: &Path, path: &str) -> Result<Option<Arc<Verified>>, ()> {
    lookup_in(CACHE.get_or_init(Cache::default), root, path).await
}
#[cfg(test)]
async fn get_in(cache: &'static Cache, root: &Path, path: &str) -> Option<Arc<Verified>> {
    lookup_in(cache, root, path).await.ok().flatten()
}
async fn lookup_in(
    cache: &'static Cache,
    root: &Path,
    path: &str,
) -> Result<Option<Arc<Verified>>, ()> {
    // Include metadata lookup and queueing in the HTTP budget. Cancelling this
    // waiter does not cancel an admitted bounded job or release its weights.
    let deadline = tokio::time::Instant::now() + HTTP_WAIT;
    tokio::time::timeout_at(deadline, lookup_until(cache, root, path, deadline))
        .await
        .map_err(|_| ())?
}
async fn lookup_until(
    cache: &'static Cache,
    root: &Path,
    path: &str,
    deadline: tokio::time::Instant,
) -> Result<Option<Arc<Verified>>, ()> {
    if path.len() > 512 || root.as_os_str().len() > 4096 {
        return Err(());
    }
    let generation = format!(
        "{}:{}",
        stamp(&root.join("mtc-internal-encodings/manifest.json"))
            .await
            .ok_or(())?,
        stamp(&root.join(path)).await.ok_or(())?
    );
    let key = Key {
        root: root.to_owned(),
        path: path.to_owned(),
        generation,
    };
    let (slot, start_dispatcher) = {
        let mut directory = cache.directory.lock().unwrap();
        directory.entries.retain(|old, slot| {
            !slot.complete()
                || old.root != key.root
                || old.path != key.path
                || old.generation == key.generation
        });
        if directory.entries.get(&key).is_some_and(|slot| {
            matches!(*slot.outcome.lock().unwrap(), Outcome::Retry(at) if Instant::now() >= at)
        }) {
            directory.entries.remove(&key);
        }
        if let Some(slot) = directory.entries.get(&key) {
            (slot.clone(), false)
        } else {
            while directory.entries.len() >= MAX_KEYS {
                let victim = releasable(&directory, false).ok_or(())?;
                directory.entries.remove(&victim);
            }
            let slot = Slot::pending();
            directory.entries.insert(key.clone(), slot.clone());
            // No source bytes, CPU permit or working-memory reservation while queued.
            directory.pending.push_back(Queued { key, deadline });
            #[cfg(test)]
            cache.enqueued.notify_one();
            let start = !directory.dispatching;
            directory.dispatching = true;
            (slot, start)
        }
    };
    if start_dispatcher {
        tokio::spawn(dispatch(cache));
    }
    cache.changed.notify_one();
    slot.wait().await
}
fn releasable(directory: &Directory, for_memory: bool) -> Option<Key> {
    directory.entries.iter().find_map(|(key, slot)| {
        let free = match &*slot.outcome.lock().unwrap() {
            Outcome::Pending => false,
            Outcome::Ready(bytes) => Arc::strong_count(slot) == 1 && Arc::strong_count(bytes) == 1,
            _ => !for_memory,
        };
        free.then(|| key.clone())
    })
}
fn retry(slot: &Slot) {
    *slot.outcome.lock().unwrap() = Outcome::Retry(Instant::now() + Duration::from_secs(1));
    slot.ready.notify_waiters();
}
async fn dispatch(cache: &'static Cache) {
    loop {
        let notified = cache.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let deadline = {
            let mut directory = cache.directory.lock().unwrap();
            while let Some(queued) = directory.pending.front() {
                if queued.deadline <= tokio::time::Instant::now() {
                    let queued = directory.pending.pop_front().unwrap();
                    retry(&directory.entries[&queued.key]);
                    continue;
                }
                if directory.running == 2 {
                    break;
                }
                // Busy work keeps all of its reservation. Do not evict ready
                // representations just to make two validators run together.
                while cache.memory.load(Ordering::Acquire) + VERIFY_RESERVATION > MAX_MEMORY {
                    if directory.running > 0 {
                        break;
                    }
                    let Some(victim) = releasable(&directory, true) else {
                        break;
                    };
                    directory.entries.remove(&victim);
                }
                if cache.memory.load(Ordering::Acquire) + VERIFY_RESERVATION > MAX_MEMORY {
                    if directory.running > 0 {
                        break;
                    }
                    // Only slow HTTP owners remain: keep charging their bytes,
                    // and fall back rather than overcommit or wait indefinitely.
                    let queued = directory.pending.pop_front().unwrap();
                    retry(&directory.entries[&queued.key]);
                    continue;
                }
                let Ok(permit) = cache.validators.clone().try_acquire_owned() else {
                    break;
                };
                cache.memory.fetch_add(VERIFY_RESERVATION, Ordering::AcqRel);
                let reservation = Reservation {
                    bytes: VERIFY_RESERVATION,
                    memory: cache.memory.clone(),
                    changed: cache.changed.clone(),
                };
                let queued = directory.pending.pop_front().unwrap();
                let slot = directory.entries[&queued.key].clone();
                directory.running += 1;
                #[cfg(test)]
                cache.started.lock().unwrap().push(queued.key.path.clone());
                tokio::task::spawn_blocking(move || {
                    execute(cache, queued.key, slot, permit, reservation);
                });
            }
            if let Some(queued) = directory.pending.front() {
                queued.deadline
            } else {
                directory.dispatching = false;
                return;
            }
        };
        // One dispatcher per nonempty bounded queue. Expired queued work never
        // becomes an unbounded background obligation after its HTTP deadline.
        let _ = tokio::time::timeout_at(deadline, notified).await;
    }
}
fn execute(
    cache: &'static Cache,
    key: Key,
    published: Arc<Slot>,
    permit: tokio::sync::OwnedSemaphorePermit,
    mut reservation: Reservation,
) {
    cache.validations.fetch_add(1, Ordering::Relaxed);
    #[cfg(test)]
    if let Some(gate) = cache.gate.lock().unwrap().clone() {
        wait_at_gate(&gate);
    }
    let outcome = match std::panic::catch_unwind(|| verify(&key.root, &key.path)) {
        Ok(Ok(Some(bytes))) => {
            #[cfg(test)]
            if let Some(gate) = &cache.publish_gate {
                wait_at_gate(gate);
            }
            let bytes = bytes.into_boxed_slice();
            cache
                .memory
                .fetch_sub(reservation.bytes - bytes.len(), Ordering::AcqRel);
            reservation.bytes = 0;
            Outcome::Ready(Arc::new(Verified {
                bytes,
                memory: cache.memory.clone(),
                changed: cache.changed.clone(),
            }))
        }
        Ok(Ok(None)) => Outcome::StableIdentity,
        Ok(Err(Failure::Content)) => Outcome::HardFailure,
        Ok(Err(Failure::Io)) | Err(_) => Outcome::Retry(Instant::now() + Duration::from_secs(1)),
    };
    *published.outcome.lock().unwrap() = outcome;
    drop(reservation);
    drop(permit);
    cache.directory.lock().unwrap().running -= 1;
    published.ready.notify_waiters();
    cache.changed.notify_one();
}
#[derive(serde::Deserialize)]
struct Manifest {
    version: u8,
    entries: BTreeMap<String, Entry>,
}
#[derive(serde::Deserialize)]
struct Entry {
    source_sha256: String,
    source_length: usize,
    gzip_sha256: String,
    gzip_length: usize,
    representation: String,
}
enum Failure {
    Io,
    Content,
}
fn verify(root: &Path, path: &str) -> Result<Option<Vec<u8>>, Failure> {
    let directory = root.join("mtc-internal-encodings");
    let manifest: Manifest =
        serde_json::from_slice(&read_bounded(&directory.join("manifest.json"), 128 * 1024)?)
            .map_err(|_| Failure::Content)?;
    if manifest.version != 1 || manifest.entries.len() > 512 {
        return Err(Failure::Content);
    }
    // Only a valid immutable manifest can establish permanent absence.
    let Some(entry) = manifest.entries.get(path) else {
        return Ok(None);
    };
    if entry.source_length > MAX_SOURCE
        || entry.gzip_length > MAX_GZIP
        || entry.gzip_length >= entry.source_length
    {
        return Err(Failure::Content);
    }
    let original = read_bounded(&root.join(path), entry.source_length)?;
    if original.len() != entry.source_length {
        return Err(Failure::Content);
    }
    let digest = format!("{:x}", Sha256::digest(&original));
    if digest != entry.source_sha256 || entry.representation != format!("{digest}.gz") {
        return Err(Failure::Content);
    }
    let gzip = read_bounded(&directory.join(&entry.representation), entry.gzip_length)?;
    if gzip.len() != entry.gzip_length
        || format!("{:x}", Sha256::digest(&gzip)) != entry.gzip_sha256
    {
        return Err(Failure::Content);
    }
    use std::io::Read;
    let mut decoder = flate2::read::MultiGzDecoder::new(gzip.as_slice());
    let mut hash = Sha256::new();
    let mut length = 0;
    let mut scratch = [0; 64 * 1024];
    loop {
        let read = decoder.read(&mut scratch).map_err(|_| Failure::Content)?;
        if read == 0 {
            break;
        }
        length += read;
        if length > original.len() {
            return Err(Failure::Content);
        }
        hash.update(&scratch[..read]);
    }
    if length != original.len() || format!("{:x}", hash.finalize()) != digest {
        return Err(Failure::Content);
    }
    Ok(Some(gzip))
}
fn read_bounded(path: &Path, maximum: usize) -> Result<Vec<u8>, Failure> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|_| Failure::Io)?;
    let mut bytes = Vec::with_capacity(maximum + 1);
    file.take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Io)?;
    if bytes.len() > maximum {
        return Err(Failure::Content);
    }
    Ok(bytes)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn build(root: &Path, source: &[u8]) {
        use std::io::Write;
        std::fs::create_dir_all(root.join("assets")).unwrap();
        std::fs::create_dir_all(root.join("mtc-internal-encodings")).unwrap();
        let digest = format!("{:x}", Sha256::digest(source));
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
        encoder.write_all(source).unwrap();
        let gzip = encoder.finish().unwrap();
        std::fs::write(root.join("assets/app-1234abcd.js.tmp"), source).unwrap();
        std::fs::rename(
            root.join("assets/app-1234abcd.js.tmp"),
            root.join("assets/app-1234abcd.js"),
        )
        .unwrap();
        std::fs::write(
            root.join(format!("mtc-internal-encodings/{digest}.gz")),
            &gzip,
        )
        .unwrap();
        let manifest = serde_json::json!({"version":1,"entries":{"assets/app-1234abcd.js":{
            "source_sha256":digest,"source_length":source.len(),"gzip_sha256":format!("{:x}",Sha256::digest(&gzip)),
            "gzip_length":gzip.len(),"representation":format!("{digest}.gz")}}});
        std::fs::write(
            root.join("mtc-internal-encodings/new-manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        std::fs::rename(
            root.join("mtc-internal-encodings/new-manifest.json"),
            root.join("mtc-internal-encodings/manifest.json"),
        )
        .unwrap();
    }
    struct ReleaseGate(TestGate);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            let (lock, wake) = &*self.0;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
    }
    fn gate(cache: &Cache) -> ReleaseGate {
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        *cache.gate.lock().unwrap() = Some(gate.clone());
        ReleaseGate(gate)
    }
    async fn wait_for(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    fn build_many(root: &Path, count: usize) {
        build(root, &b"export const queued = true;".repeat(1000));
        let manifest_path = root.join("mtc-internal-encodings/manifest.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let entry = manifest["entries"]["assets/app-1234abcd.js"].clone();
        for index in 0..count {
            let path = format!("assets/queued{index}-1234abcd.js");
            std::fs::copy(root.join("assets/app-1234abcd.js"), root.join(&path)).unwrap();
            manifest["entries"][path] = entry.clone();
        }
        std::fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    }
    #[tokio::test]
    async fn burst_queues_fifo_without_reservations_merges_cancelled_key_and_keeps_ready() {
        let root = tempfile::tempdir().unwrap();
        build_many(root.path(), 6);
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        let release = gate(cache);
        let mut callers = Vec::new();
        for index in 0..6 {
            let owned_root = root.path().to_owned();
            callers.push(tokio::spawn(async move {
                get_in(
                    cache,
                    &owned_root,
                    &format!("assets/queued{index}-1234abcd.js"),
                )
                .await
            }));
            wait_for(|| cache.directory.lock().unwrap().entries.len() == index + 1).await;
            if index < 2 {
                wait_for(|| cache.validations.load(Ordering::Relaxed) == index + 1).await;
            }
        }
        assert_eq!(cache.validations.load(Ordering::Relaxed), 2);
        assert_eq!(cache.validators.available_permits(), 0);
        assert_eq!(cache.memory.load(Ordering::Acquire), 2 * VERIFY_RESERVATION);
        assert_eq!(cache.directory.lock().unwrap().pending.len(), 4);
        callers[2].abort();
        let owned_root = root.path().to_owned();
        let duplicate =
            tokio::spawn(
                async move { get_in(cache, &owned_root, "assets/queued2-1234abcd.js").await },
            );
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(cache.directory.lock().unwrap().pending.len(), 4);
        assert_eq!(cache.memory.load(Ordering::Acquire), MAX_MEMORY);
        drop(release);
        let mut bytes = Vec::new();
        for (index, caller) in callers.into_iter().enumerate() {
            if index == 2 {
                assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
            } else {
                bytes.push(caller.await.unwrap().unwrap());
            }
        }
        bytes.push(duplicate.await.unwrap().unwrap());
        assert_eq!(cache.validations.load(Ordering::Relaxed), 6);
        assert_eq!(cache.validators.available_permits(), 2);
        assert_eq!(
            *cache.started.lock().unwrap(),
            (0..6)
                .map(|index| format!("assets/queued{index}-1234abcd.js"))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            cache.memory.load(Ordering::Acquire),
            bytes.iter().map(|bytes| bytes.bytes.len()).sum::<usize>()
        );
        let first = get_in(cache, root.path(), "assets/queued0-1234abcd.js")
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&bytes[0], &first));
        assert_eq!(cache.validations.load(Ordering::Relaxed), 6);
        wait_for(|| !cache.directory.lock().unwrap().dispatching).await;
        assert!(cache.directory.lock().unwrap().pending.is_empty());
    }
    #[tokio::test]
    async fn http_deadline_expires_queued_work_but_running_weights_survive() {
        let root = tempfile::tempdir().unwrap();
        build_many(root.path(), 3);
        // Do the real disk and gzip work during the HTTP wait. Hold both jobs
        // before publication, while they still own their full reservations.
        let release = ReleaseGate(TestGate::default());
        let cache: &'static Cache = Box::leak(Box::new(Cache {
            publish_gate: Some(release.0.clone()),
            ..Cache::default()
        }));
        let mut callers = Vec::new();
        let mut slots = Vec::new();
        for index in 0..3 {
            let owned_root = root.path().to_owned();
            callers.push(tokio::spawn(async move {
                let started = Instant::now();
                let result = lookup_in(
                    cache,
                    &owned_root,
                    &format!("assets/queued{index}-1234abcd.js"),
                )
                .await;
                let elapsed = started.elapsed();
                assert!(
                    elapsed >= HTTP_WAIT && elapsed < Duration::from_millis(2500),
                    "caller {index} returned after {elapsed:?}"
                );
                assert!(result.is_err(), "caller {index} must expire");
            }));
            tokio::time::timeout(Duration::from_secs(1), cache.enqueued.notified())
                .await
                .expect("HTTP lookup did not enqueue");
            let directory = cache.directory.lock().unwrap();
            assert_eq!(directory.entries.len(), index + 1);
            let (key, slot) = directory.entries.last_key_value().unwrap();
            assert_eq!(key.path, format!("assets/queued{index}-1234abcd.js"));
            slots.push(slot.clone());
        }
        for caller in callers {
            caller.await.unwrap();
        }
        // HTTP timeout and dispatcher expiry can wake in either order.
        let queued = slots.pop().unwrap();
        let expired = tokio::time::timeout(Duration::from_secs(1), queued.wait())
            .await
            .expect("dispatcher did not expire the queued slot");
        assert!(expired.is_err());
        assert!(matches!(*queued.outcome.lock().unwrap(), Outcome::Retry(_)));
        {
            let directory = cache.directory.lock().unwrap();
            assert!(directory.pending.is_empty());
            assert!(!directory.dispatching);
            assert_eq!(directory.running, 2);
        }
        assert_eq!(cache.validations.load(Ordering::Relaxed), 2);
        assert_eq!(cache.memory.load(Ordering::Acquire), MAX_MEMORY);
        assert_eq!(cache.validators.available_permits(), 0);
        // The dispatcher has exited, so only this waiter consumes changed.
        drop(release);
        tokio::time::timeout(Duration::from_secs(1), async {
            while cache.directory.lock().unwrap().running != 0 {
                cache.changed.notified().await;
            }
        })
        .await
        .expect("running jobs did not release their weights after publication");
        for slot in slots {
            assert!(matches!(*slot.outcome.lock().unwrap(), Outcome::Ready(_)));
        }
        assert_eq!(cache.validators.available_permits(), 2);
        assert_eq!(
            cache.validations.load(Ordering::Relaxed),
            2,
            "expired queued job never starts later"
        );
        assert!(cache.memory.load(Ordering::Acquire) < VERIFY_RESERVATION);
    }
    #[tokio::test]
    async fn slow_response_owners_remain_charged_and_only_necessary_ready_bytes_are_evicted() {
        let root = tempfile::tempdir().unwrap();
        build(root.path(), &b"export const pressure = true;".repeat(1000));
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        let mut owners = Vec::new();
        for index in 0..5 {
            let bytes = Arc::new(Verified {
                bytes: vec![0; MAX_GZIP].into_boxed_slice(),
                memory: cache.memory.clone(),
                changed: cache.changed.clone(),
            });
            cache.memory.fetch_add(MAX_GZIP, Ordering::AcqRel);
            let slot = Slot::pending();
            *slot.outcome.lock().unwrap() = Outcome::Ready(bytes.clone());
            cache.directory.lock().unwrap().entries.insert(
                Key {
                    root: root.path().to_owned(),
                    path: format!("held-{index}"),
                    generation: "fixture".into(),
                },
                slot,
            );
            owners.push(bytes);
        }
        let absent = Slot::pending();
        *absent.outcome.lock().unwrap() = Outcome::StableIdentity;
        cache.directory.lock().unwrap().entries.insert(
            Key {
                root: root.path().to_owned(),
                path: "absence".into(),
                generation: "fixture".into(),
            },
            absent,
        );
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_none()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 0);
        assert_eq!(cache.memory.load(Ordering::Acquire), 5 * MAX_GZIP);
        assert_eq!(cache.directory.lock().unwrap().entries.len(), 7);
        drop(owners);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let verified = get_in(cache, root.path(), "assets/app-1234abcd.js")
            .await
            .unwrap();
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        assert_eq!(
            cache.memory.load(Ordering::Acquire),
            4 * MAX_GZIP + verified.bytes.len()
        );
        assert_eq!(cache.directory.lock().unwrap().entries.len(), 6);
        assert!(
            cache
                .directory
                .lock()
                .unwrap()
                .entries
                .keys()
                .any(|key| key.path == "absence"),
            "zero-byte stable absence is not a victim for working-memory pressure"
        );
    }
    #[tokio::test]
    async fn cancelled_waiter_keeps_one_detached_validation_and_all_weights() {
        let root = tempfile::tempdir().unwrap();
        build(
            root.path(),
            &b"export const cancellation = true;".repeat(1000),
        );
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        *cache.gate.lock().unwrap() = Some(gate.clone());
        struct OpenOnDrop(Arc<(Mutex<bool>, std::sync::Condvar)>);
        impl Drop for OpenOnDrop {
            fn drop(&mut self) {
                let (lock, wake) = &*self.0;
                *lock.lock().unwrap() = true;
                wake.notify_all();
            }
        }
        let _release_on_failure = OpenOnDrop(gate.clone());
        let owned_root = root.path().to_owned();
        let first =
            tokio::spawn(async move { get_in(cache, &owned_root, "assets/app-1234abcd.js").await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while cache.validations.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        first.abort();
        let _ = first.await;
        assert_eq!(cache.memory.load(Ordering::Acquire), VERIFY_RESERVATION);
        assert_eq!(cache.validators.available_permits(), 1);
        let owned_root = root.path().to_owned();
        let second =
            tokio::spawn(async move { get_in(cache, &owned_root, "assets/app-1234abcd.js").await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        assert!(!second.is_finished());
        {
            let (lock, wake) = &*gate;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        let bytes = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        assert_eq!(cache.memory.load(Ordering::Acquire), bytes.bytes.len());
        assert_eq!(cache.validators.available_permits(), 2);
    }

    #[tokio::test]
    async fn full_pending_directory_returns_identity_and_evicts_only_completed_slots() {
        let root = tempfile::tempdir().unwrap();
        build(root.path(), &b"export const bounded = true;".repeat(1000));
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        for index in 0..64 {
            cache.directory.lock().unwrap().entries.insert(
                Key {
                    root: root.path().to_owned(),
                    path: format!("pending-{index}"),
                    generation: "fixture".into(),
                },
                Slot::pending(),
            );
        }
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_none()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 0);
        let complete = cache
            .directory
            .lock()
            .unwrap()
            .entries
            .values()
            .next()
            .unwrap()
            .clone();
        *complete.outcome.lock().unwrap() = Outcome::HardFailure;
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_some()
        );
        let directory = cache.directory.lock().unwrap();
        assert_eq!(directory.entries.len(), 64);
        assert_eq!(
            directory
                .entries
                .values()
                .filter(|slot| !slot.complete())
                .count(),
            63
        );
    }

    #[tokio::test]
    async fn temporary_missing_representation_recovers_in_the_same_build_generation() {
        let root = tempfile::tempdir().unwrap();
        build(root.path(), &b"export const recovery = true;".repeat(1000));
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        let manifest: Manifest = serde_json::from_slice(
            &std::fs::read(root.path().join("mtc-internal-encodings/manifest.json")).unwrap(),
        )
        .unwrap();
        let gzip = root
            .path()
            .join("mtc-internal-encodings")
            .join(&manifest.entries["assets/app-1234abcd.js"].representation);
        let original_gzip = std::fs::read(&gzip).unwrap();
        std::fs::remove_file(&gzip).unwrap();
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_none()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        std::fs::write(gzip, original_gzip).unwrap();
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_none()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(
            get_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_some()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn valid_absence_is_cached_but_declared_corruption_is_not_stable_identity() {
        let root = tempfile::tempdir().unwrap();
        build(root.path(), &b"export const validity = true;".repeat(1000));
        std::fs::write(root.path().join("assets/tiny-1234abcd.js"), b"x").unwrap();
        let cache: &'static Cache = Box::leak(Box::new(Cache::default()));
        for _ in 0..2 {
            assert!(matches!(
                lookup_in(cache, root.path(), "assets/tiny-1234abcd.js").await,
                Ok(None)
            ));
        }
        assert_eq!(cache.validations.load(Ordering::Relaxed), 1);
        let manifest: Manifest = serde_json::from_slice(
            &std::fs::read(root.path().join("mtc-internal-encodings/manifest.json")).unwrap(),
        )
        .unwrap();
        let representation = &manifest.entries["assets/app-1234abcd.js"].representation;
        std::fs::write(
            root.path()
                .join("mtc-internal-encodings")
                .join(representation),
            b"corrupt",
        )
        .unwrap();
        assert!(
            lookup_in(cache, root.path(), "assets/app-1234abcd.js")
                .await
                .is_err()
        );
        assert_eq!(cache.validations.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn immutable_generation_verifies_once_and_new_build_invalidates() {
        let root = tempfile::tempdir().unwrap();
        build(root.path(), &b"export const version = 1;".repeat(1000));
        let first = get(root.path(), "assets/app-1234abcd.js")
            .await
            .unwrap()
            .unwrap();
        let count = CACHE.get().unwrap().validations.load(Ordering::Relaxed);
        let second = get(root.path(), "assets/app-1234abcd.js")
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            CACHE.get().unwrap().validations.load(Ordering::Relaxed),
            count
        );
        build(root.path(), &b"export const version = 2;".repeat(1000));
        let changed = get(root.path(), "assets/app-1234abcd.js")
            .await
            .unwrap()
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &changed));
        assert!(
            CACHE.get().unwrap().memory.load(Ordering::Acquire)
                >= first.bytes.len() + changed.bytes.len()
        );
    }
}
