//! Host-derived representations of bytes obtained after the ordinary runtime pin.
//! This cache grants no access: every lookup follows operator_ui_module again.
use std::{
    collections::{BTreeMap, VecDeque},
    io::Write,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

const MAX_RAW: usize = 2 * 1024 * 1024;
const MAX_GZIP: usize = 1024 * 1024;
const WORKSPACE: usize = 2 * 1024 * 1024;
const MAX_MEMORY: usize = 16 * 1024 * 1024;
const MAX_ENTRIES: usize = 64;
const MAX_QUEUE: usize = 4;
const MAX_RUNNING: usize = 2;
const ATTEMPT_BURST: usize = 8;
const RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(30);

struct Job {
    digest: String,
    raw: Arc<[u8]>,
    reserved: usize,
}
enum Entry {
    Pending,
    StableIdentity,
    Ready(Arc<Encoded>),
    Unavailable(std::time::Instant),
}
#[derive(Default)]
struct State {
    entries: BTreeMap<String, Entry>,
    order: VecDeque<String>,
    queue: VecDeque<Job>,
    running: usize,
    attempts: usize,
    recent_attempts: VecDeque<std::time::Instant>,
}
struct Cache {
    state: Mutex<State>,
    runtime: tokio::runtime::Handle,
    memory: Arc<AtomicUsize>,
}
static CACHE: OnceLock<Arc<Cache>> = OnceLock::new();

pub(super) fn lookup_or_schedule(digest: &str, raw: Arc<[u8]>) -> Option<Arc<Encoded>> {
    lookup_at(digest, raw, std::time::Instant::now())
}
// Called only after the caller has selected and pinned the original module.
pub(super) fn stable_identity(digest: &str, raw_length: usize) -> bool {
    raw_length == 0
        || raw_length > MAX_RAW
        || CACHE.get().is_some_and(|cache| {
            matches!(
                cache.state.lock().unwrap().entries.get(digest),
                Some(Entry::StableIdentity)
            )
        })
}
fn lookup_at(digest: &str, raw: Arc<[u8]>, now: std::time::Instant) -> Option<Arc<Encoded>> {
    if raw.len() > MAX_RAW || raw.is_empty() || digest.len() != 71 || !digest.starts_with("sha256:")
    {
        return None;
    }
    let cache = CACHE
        .get_or_init(|| {
            Arc::new(Cache {
                state: Mutex::default(),
                runtime: tokio::runtime::Handle::current(),
                memory: Arc::new(AtomicUsize::new(0)),
            })
        })
        .clone();
    let mut state = cache.state.lock().unwrap();
    if let Some(entry) = state.entries.get(digest) {
        match entry {
            Entry::Ready(bytes) => return Some(bytes.clone()),
            Entry::Pending | Entry::StableIdentity => return None,
            Entry::Unavailable(retry) if now < *retry => return None,
            Entry::Unavailable(_) => {}
        }
        state.entries.remove(digest);
        state.order.retain(|key| key != digest);
    }
    while state
        .recent_attempts
        .front()
        .is_some_and(|at| now.saturating_duration_since(*at) >= std::time::Duration::from_secs(1))
    {
        state.recent_attempts.pop_front();
    }
    if state.queue.len() == MAX_QUEUE || state.recent_attempts.len() == ATTEMPT_BURST {
        return None;
    }
    let reserved = raw.len() + MAX_GZIP + WORKSPACE;
    while state.entries.len() >= MAX_ENTRIES
        || cache.memory.load(Ordering::Acquire) + reserved > MAX_MEMORY
    {
        let index = state
            .order
            .iter()
            .position(|key| !matches!(state.entries.get(key), Some(Entry::Pending)))?;
        let key = state.order.remove(index).unwrap();
        state.entries.remove(&key);
    }
    state.entries.insert(digest.to_owned(), Entry::Pending);
    state.order.push_back(digest.to_owned());
    cache.memory.fetch_add(reserved, Ordering::AcqRel);
    state.attempts += 1;
    state.recent_attempts.push_back(now);
    state.queue.push_back(Job {
        digest: digest.to_owned(),
        raw,
        reserved,
    });
    drop(state);
    cache.kick();
    None
}

impl Cache {
    fn kick(self: &Arc<Self>) {
        loop {
            let job = {
                let mut state = self.state.lock().unwrap();
                if state.running == MAX_RUNNING {
                    return;
                }
                let Some(job) = state.queue.pop_front() else {
                    return;
                };
                state.running += 1;
                job
            };
            let cache = self.clone();
            self.runtime.spawn_blocking(move || {
                let result = std::panic::catch_unwind(|| compress_result(&job.raw));
                drop(job.raw);
                let mut state = cache.state.lock().unwrap();
                state.running -= 1;
                let entry = match result {
                    Ok(Ok(Some(bytes))) => {
                        let bytes = bytes.into_boxed_slice();
                        let length = bytes.len();
                        cache
                            .memory
                            .fetch_sub(job.reserved - length, Ordering::AcqRel);
                        Entry::Ready(Arc::new(Encoded {
                            bytes,
                            memory: cache.memory.clone(),
                        }))
                    }
                    Ok(Ok(None)) => {
                        cache.memory.fetch_sub(job.reserved, Ordering::AcqRel);
                        Entry::StableIdentity
                    }
                    _ => {
                        cache.memory.fetch_sub(job.reserved, Ordering::AcqRel);
                        Entry::Unavailable(std::time::Instant::now() + RETRY_DELAY)
                    }
                };
                state.entries.insert(job.digest, entry);
                drop(state);
                cache.kick();
            });
        }
    }
}

pub(super) struct Encoded {
    bytes: Box<[u8]>,
    memory: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for Encoded {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for Encoded {
    fn drop(&mut self) {
        self.memory.fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}

struct BoundedOutput(Vec<u8>);
impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_GZIP.saturating_sub(self.0.len()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::FileTooLarge,
                "static gzip budget",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
#[cfg(test)]
fn compress(raw: &[u8]) -> Option<Vec<u8>> {
    compress_result(raw).ok().flatten()
}
fn compress_result(raw: &[u8]) -> std::io::Result<Option<Vec<u8>>> {
    let mut writer = flate2::GzBuilder::new().mtime(0).write(
        BoundedOutput(Vec::with_capacity(MAX_GZIP)),
        flate2::Compression::new(6),
    );
    if let Err(error) = writer.write_all(raw) {
        return if error.kind() == std::io::ErrorKind::FileTooLarge {
            Ok(None)
        } else {
            Err(error)
        };
    }
    let output = match writer.finish() {
        Ok(output) => output.0,
        Err(error) if error.kind() == std::io::ErrorKind::FileTooLarge => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok((output.len() < raw.len()).then_some(output))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn four_modules_queue_without_fixed_order_starvation_and_reuse_bytes() {
        use sha2::{Digest, Sha256};
        let modules: Vec<_> = (0..4)
            .map(|index| {
                let raw: Arc<[u8]> = format!(
                    "// signed module {index}\n{}",
                    "export const moduleValue = true;\n".repeat(24000)
                )
                .into_bytes()
                .into();
                let digest = format!("sha256:{:x}", Sha256::digest(raw.as_ref()));
                (digest, raw)
            })
            .collect();
        for (digest, raw) in &modules {
            lookup_or_schedule(digest, raw.clone());
        }
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if modules
                    .iter()
                    .all(|(digest, raw)| lookup_or_schedule(digest, raw.clone()).is_some())
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for (digest, raw) in &modules {
            let first = lookup_or_schedule(digest, raw.clone()).unwrap();
            let second = lookup_or_schedule(digest, raw.clone()).unwrap();
            assert!(Arc::ptr_eq(&first, &second));
        }
        let cache = CACHE.get().unwrap();
        {
            let state = cache.state.lock().unwrap();
            assert_eq!(state.attempts, 4);
            assert_eq!(state.running, 0);
            assert!(state.queue.is_empty());
            assert!(cache.memory.load(Ordering::Acquire) <= MAX_MEMORY);
        }
        let slow_http_owner = lookup_or_schedule(&modules[0].0, modules[0].1.clone()).unwrap();
        let charged = cache.memory.load(Ordering::Acquire);
        cache.state.lock().unwrap().entries.remove(&modules[0].0);
        assert_eq!(
            cache.memory.load(Ordering::Acquire),
            charged,
            "eviction cannot release a slow response owner's bytes"
        );
        let raw: Arc<[u8]> = b"export const newRevision = true;\n".repeat(24000).into();
        let digest = format!("sha256:{:x}", Sha256::digest(raw.as_ref()));
        lookup_or_schedule(&digest, raw.clone());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while lookup_or_schedule(&digest, raw.clone()).is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(cache.state.lock().unwrap().attempts, 5);
        let with_slow_owner = cache.memory.load(Ordering::Acquire);
        let slow_length = slow_http_owner.bytes.len();
        drop(slow_http_owner);
        assert_eq!(
            cache.memory.load(Ordering::Acquire),
            with_slow_owner - slow_length
        );
        // Unprofitable immutable bytes have a permanent identity representation.
        let tiny: Arc<[u8]> = Arc::from(&b"x"[..]);
        let tiny_digest = format!("sha256:{:x}", Sha256::digest(tiny.as_ref()));
        lookup_or_schedule(&tiny_digest, tiny.clone());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !matches!(
                cache.state.lock().unwrap().entries.get(&tiny_digest),
                Some(Entry::StableIdentity)
            ) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let attempts = cache.state.lock().unwrap().attempts;
        lookup_or_schedule(&tiny_digest, tiny.clone());
        assert_eq!(cache.state.lock().unwrap().attempts, attempts);
        lookup_at(
            &tiny_digest,
            tiny,
            std::time::Instant::now() + RETRY_DELAY + std::time::Duration::from_secs(1),
        );
        assert_eq!(cache.state.lock().unwrap().attempts, attempts);
        assert!(stable_identity(&tiny_digest, 1));
    }

    #[test]
    fn bytes_remain_charged_until_last_http_owner_drops() {
        let memory = Arc::new(AtomicUsize::new(128));
        let cached = Arc::new(Encoded {
            bytes: vec![0; 128].into_boxed_slice(),
            memory: memory.clone(),
        });
        let response_owner = cached.clone();
        drop(cached);
        assert_eq!(memory.load(Ordering::Acquire), 128);
        drop(response_owner);
        assert_eq!(memory.load(Ordering::Acquire), 0);
    }

    #[test]
    fn host_gzip_roundtrips_and_enforces_output_budget() {
        use std::io::Read;
        let raw = b"export const signed = true;\n".repeat(30000);
        let gzip = compress(&raw).unwrap();
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(gzip.as_slice())
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(decoded, raw);
        assert!(
            BoundedOutput(Vec::new())
                .write(&vec![0; MAX_GZIP + 1])
                .is_err()
        );
    }
}
