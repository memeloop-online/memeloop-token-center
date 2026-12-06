//! Detached, bounded verification of immutable build representations.
//! Cancelling a response never cancels verification or releases its reservation.
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, Semaphore};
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
struct Cache {
    entries: Mutex<BTreeMap<Key, Arc<Slot>>>,
    memory: Arc<AtomicUsize>,
    validations: AtomicUsize,
    validators: Arc<Semaphore>,
    #[cfg(test)]
    gate: Mutex<Option<TestGate>>,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            memory: Arc::default(),
            validations: AtomicUsize::new(0),
            validators: Arc::new(Semaphore::new(2)),
            #[cfg(test)]
            gate: Mutex::default(),
        }
    }
}
static CACHE: OnceLock<Cache> = OnceLock::new();
pub(super) struct Verified {
    bytes: Box<[u8]>,
    memory: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for Verified {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for Verified {
    fn drop(&mut self) {
        self.memory.fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}
struct Reservation {
    bytes: usize,
    memory: Arc<AtomicUsize>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.fetch_sub(self.bytes, Ordering::AcqRel);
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
    let (slot, admission) = {
        let mut entries = cache.entries.lock().unwrap();
        entries.retain(|old, slot| {
            !slot.complete()
                || old.root != key.root
                || old.path != key.path
                || old.generation == key.generation
        });
        if let Some(slot) = entries.get(&key) {
            let retry =
                matches!(*slot.outcome.lock().unwrap(), Outcome::Retry(at) if Instant::now() >= at);
            if retry {
                entries.remove(&key);
            }
        }
        if let Some(slot) = entries.get(&key) {
            (slot.clone(), None)
        } else {
            while entries.len() >= 64
                || cache.memory.load(Ordering::Acquire) + VERIFY_RESERVATION > MAX_MEMORY
            {
                let victim = entries
                    .iter()
                    .find(|(_, slot)| slot.complete())
                    .map(|(key, _)| key.clone());
                let victim = victim.ok_or(())?;
                entries.remove(&victim);
            }
            let permit = cache
                .validators
                .clone()
                .try_acquire_owned()
                .map_err(|_| ())?;
            cache
                .memory
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    (used + VERIFY_RESERVATION <= MAX_MEMORY).then_some(used + VERIFY_RESERVATION)
                })
                .map_err(|_| ())?;
            let reservation = Reservation {
                bytes: VERIFY_RESERVATION,
                memory: cache.memory.clone(),
            };
            let slot = Slot::pending();
            entries.insert(key.clone(), slot.clone());
            (slot, Some((permit, reservation)))
        }
    };
    if let Some((permit, mut reservation)) = admission {
        let published = slot.clone();
        // The task, not its waiting HTTP future, owns both weights. Dropping
        // this JoinHandle intentionally detaches it; all same-key callers wait
        // on the retained Pending slot, and Pending slots cannot be evicted.
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            cache.validations.fetch_add(1, Ordering::Relaxed);
            #[cfg(test)]
            if let Some(gate) = cache.gate.lock().unwrap().clone() {
                let (lock, wake) = &*gate;
                let mut open = lock.lock().unwrap();
                while !*open {
                    open = wake.wait(open).unwrap();
                }
            }
            let outcome = match std::panic::catch_unwind(|| verify(&key.root, &key.path)) {
                Ok(Ok(Some(bytes))) => {
                    let bytes = bytes.into_boxed_slice();
                    cache
                        .memory
                        .fetch_sub(reservation.bytes - bytes.len(), Ordering::AcqRel);
                    reservation.bytes = 0;
                    Outcome::Ready(Arc::new(Verified {
                        bytes,
                        memory: cache.memory.clone(),
                    }))
                }
                Ok(Ok(None)) => Outcome::StableIdentity,
                Ok(Err(Failure::Content)) => Outcome::HardFailure,
                Ok(Err(Failure::Io)) | Err(_) => {
                    Outcome::Retry(Instant::now() + Duration::from_secs(1))
                }
            };
            *published.outcome.lock().unwrap() = outcome;
            // Publishing is complete before releasing in-flight weights.
            drop(reservation);
            drop(_permit);
            published.ready.notify_waiters();
        });
    }
    slot.wait().await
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
            cache.entries.lock().unwrap().insert(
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
            .entries
            .lock()
            .unwrap()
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
        let entries = cache.entries.lock().unwrap();
        assert_eq!(entries.len(), 64);
        assert_eq!(entries.values().filter(|slot| !slot.complete()).count(), 63);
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
