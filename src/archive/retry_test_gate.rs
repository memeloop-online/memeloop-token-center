//! Fixture-local synchronization after a real failed storage operation.
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::{Notify, watch};

struct Gate {
    entered: [Notify; 2],
    observed: [std::sync::atomic::AtomicBool; 2],
    release: watch::Sender<bool>,
}
static GATES: LazyLock<Mutex<std::collections::HashMap<usize, Arc<Gate>>>> =
    LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));
fn identity(archive: &super::ArchiveStore) -> usize {
    Arc::as_ptr(&archive.readiness) as usize
}
pub(crate) struct RetryGate {
    key: usize,
    gate: Arc<Gate>,
}
impl RetryGate {
    pub(crate) async fn entered(&self, response: bool) {
        let index = usize::from(response);
        loop {
            let notified = self.gate.entered[index].notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.gate.observed[index].load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
    pub(crate) fn release(&self) {
        self.gate.release.send_replace(true);
    }
}
impl Drop for RetryGate {
    fn drop(&mut self) {
        GATES.lock().unwrap().remove(&self.key);
        self.release();
    }
}
pub(crate) fn install(archive: &super::ArchiveStore) -> RetryGate {
    let (release, _) = watch::channel(false);
    let gate = Arc::new(Gate {
        entered: std::array::from_fn(|_| Notify::new()),
        observed: std::array::from_fn(|_| std::sync::atomic::AtomicBool::new(false)),
        release,
    });
    let key = identity(archive);
    assert!(GATES.lock().unwrap().insert(key, gate.clone()).is_none());
    RetryGate { key, gate }
}
/// True means this fixture explicitly released the next real retry.
pub(crate) async fn failed(archive: &super::ArchiveStore, response: bool) -> bool {
    let gate = { GATES.lock().unwrap().get(&identity(archive)).cloned() };
    let Some(gate) = gate else {
        return false;
    };
    let index = usize::from(response);
    let mut release = gate.release.subscribe();
    if gate.observed[index].swap(true, std::sync::atomic::Ordering::AcqRel) {
        return false;
    }
    gate.entered[index].notify_waiters();
    while !*release.borrow_and_update() {
        if release.changed().await.is_err() {
            break;
        }
    }
    true
}
