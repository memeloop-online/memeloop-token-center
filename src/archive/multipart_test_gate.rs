//! Exact-location unit fixture; never compiled into a running service.
use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
};
use tokio::sync::oneshot;
type Gate = (oneshot::Sender<()>, oneshot::Receiver<()>);
static GATES: LazyLock<Mutex<HashMap<String, Gate>>> = LazyLock::new(Default::default);
pub(crate) struct Registration(String);
impl Drop for Registration {
    fn drop(&mut self) {
        GATES.lock().unwrap().remove(&self.0);
    }
}
pub(crate) fn install(
    location: &str,
) -> (oneshot::Receiver<()>, oneshot::Sender<()>, Registration) {
    let (entered, observed) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    assert!(
        GATES
            .lock()
            .unwrap()
            .insert(location.to_owned(), (entered, wait))
            .is_none()
    );
    (observed, release, Registration(location.to_owned()))
}
pub(super) async fn wait(location: &str) {
    let gate = GATES.lock().unwrap().remove(location);
    if let Some((entered, wait)) = gate {
        let _ = entered.send(());
        let _ = wait.await;
    }
}

// Inject an unknown ACK after a real provider CompleteMultipart succeeds.
// Restrict it to an exact archive request and the active typed object.
static LOST_COMPLETES: LazyLock<Mutex<HashMap<String, oneshot::Sender<String>>>> =
    LazyLock::new(Default::default);

pub(super) fn lose_next_archive_complete(request: uuid::Uuid) -> oneshot::Receiver<String> {
    lose_complete(request.to_string())
}

pub(crate) fn lose_next_compressed_cas_complete(locator: &str) -> oneshot::Receiver<String> {
    assert!(super::path::is_any_v1_cas_location(locator));
    assert!(locator.ends_with(super::compressed::SUFFIX));
    lose_complete(locator.to_owned())
}

fn lose_complete(key: String) -> oneshot::Receiver<String> {
    let (send, receive) = oneshot::channel();
    assert!(LOST_COMPLETES.lock().unwrap().insert(key, send).is_none());
    receive
}

pub(super) fn archive_complete_ack_lost(locator: &str) -> bool {
    if super::path::is_any_v1_cas_location(locator) {
        let send = LOST_COMPLETES.lock().unwrap().remove(locator);
        return send.is_some_and(|send| send.send(locator.to_owned()).is_ok());
    }
    let Ok(Some((_, physical))) = super::routing::split_staging(locator) else {
        return false;
    };
    let Some((owner, rest)) = physical
        .strip_prefix("staging/proxy/")
        .and_then(|v| v.split_once('/'))
    else {
        return false;
    };
    if !rest.starts_with("media/") {
        return false;
    }
    let Ok(request) = uuid::Uuid::parse_str(owner) else {
        return false;
    };
    let send = LOST_COMPLETES.lock().unwrap().remove(&request.to_string());
    send.is_some_and(|send| send.send(locator.to_owned()).is_ok())
}
