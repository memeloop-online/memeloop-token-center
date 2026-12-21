//! Only the last delivered adapter turn is reachable. Anonymous files are
//! released with the connection; no disk write is awaited on the delivery path.
use crate::gateway_body::memory::ProxyMemoryReservation;
use axum::body::Bytes;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use serde_json::{Value, value::RawValue};
use std::{
    fs::File,
    io::{self, BufWriter, Read, Seek, Write},
    sync::{Arc, Mutex, Weak},
};

type Part = Shared<BoxFuture<'static, Option<Arc<Mutex<File>>>>>;

// A queued Tokio blocking task may outlive abort(). Keep its payload in the
// future, not in the queue. Running jobs check the same lifetime between I/O.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn blocking<T: Send + 'static, F>(work: F) -> BoxFuture<'static, Option<T>>
where
    F: FnOnce(&dyn Fn() -> bool) -> Option<T> + Send + 'static,
{
    let job = Arc::new(Mutex::new(Some(work)));
    let weak = Arc::downgrade(&job);
    let task = tokio::task::spawn_blocking(move || {
        let work = weak.upgrade()?.lock().ok()?.take()?;
        let live = || Weak::strong_count(&weak) != 0;
        if !live() {
            return None;
        }
        work(&live)
    });
    let abort = AbortOnDrop(task.abort_handle());
    async move {
        let result = task.await.ok().flatten();
        drop((job, abort));
        result
    }
    .boxed()
}

const BLOCK: usize = 64 * 1024;
struct Sink<'a>(&'a mut File, &'a dyn Fn() -> bool);
impl Write for Sink<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !(self.1)() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.0.write(&bytes[..bytes.len().min(BLOCK)])
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[derive(Clone)]
pub(in crate::api) struct Replay {
    pub(in crate::api) model: String,
    input: Part,
    output: Part,
}

#[derive(serde::Deserialize)]
struct Input<'a> {
    #[serde(borrow)]
    input: Option<&'a RawValue>,
}

fn spool(write: impl FnOnce(Sink<'_>) -> Option<()> + Send + 'static) -> Part {
    blocking(move |live| {
        let mut file = tempfile::tempfile().ok()?;
        if !live() {
            return None;
        }
        write(Sink(&mut file, live))?;
        Some(Arc::new(Mutex::new(file)))
    })
    .shared()
}

pub(in crate::api) fn input(body: Bytes, memory: Arc<ProxyMemoryReservation>) -> Part {
    spool(move |mut file| {
        let _memory = memory;
        let parsed: Input<'_> = serde_json::from_slice(&body).ok()?;
        file.write_all(parsed.input.map_or("[]", RawValue::get).as_bytes())
            .ok()
    })
}

fn items(value: Value) -> Option<Vec<Value>> {
    match value {
        Value::Array(items) => Some(items),
        Value::String(text) => Some(vec![serde_json::json!({"role":"user","content":text})]),
        _ => None,
    }
}

#[cfg(test)]
#[test]
fn websocket_replay_drop_releases_queued_payload_and_stops_running_io() {
    use crate::gateway_body::memory::ProxyMemoryBudget;
    use std::time::Duration;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let budget = ProxyMemoryBudget::gateway(8 << 20);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (stopped, result) = tokio::sync::oneshot::channel();
        let running = spool(move |mut file| {
            started.send(()).ok()?;
            wait.recv_timeout(Duration::from_secs(10)).ok()?;
            stopped.send(file.write_all(b"cancelled").is_err()).ok()
        });
        ready.await.unwrap();
        let reservation = budget.reservation();
        assert!(reservation.try_grow(4096, 1));
        let queued = input(Bytes::from_static(b"{}"), reservation);
        let other = queued.clone();
        drop(queued);
        assert_ne!(budget.snapshot().0, 0);
        drop(other);
        assert_eq!(budget.snapshot().0, 0);
        drop(running);
        release.send(()).unwrap();
        assert!(result.await.unwrap());
    });
}

impl Replay {
    pub(in crate::api) fn new(
        model: String,
        input: Part,
        output: Value,
        memory: Arc<ProxyMemoryReservation>,
    ) -> Self {
        let output = spool(move |file| {
            let _memory = memory;
            let mut writer = BufWriter::with_capacity(BLOCK, file);
            serde_json::to_writer(&mut writer, &output).ok()?;
            writer.flush().ok()
        });
        Self {
            model,
            input,
            output,
        }
    }

    pub(in crate::api) async fn merge(
        self,
        request: &mut Value,
        memory: Arc<ProxyMemoryReservation>,
        envelope: Arc<ProxyMemoryReservation>,
        limit: usize,
    ) -> Option<()> {
        let input = self.input.await?;
        let output = self.output.await?;
        let mut history = blocking(move |live| {
            let mut history = Vec::new();
            let mut remaining = limit;
            for part in [input, output] {
                let mut file = part.try_lock().ok()?;
                if !live() {
                    return None;
                }
                let len = usize::try_from(file.metadata().ok()?.len()).ok()?;
                remaining = remaining.checked_sub(len)?;
                if !memory.try_grow(len, 1) || !envelope.try_grow(len, 1) {
                    return None;
                }
                file.rewind().ok()?;
                let mut bytes = vec![0; len];
                for chunk in bytes.chunks_mut(BLOCK) {
                    if !live() {
                        return None;
                    }
                    file.read_exact(chunk).ok()?;
                }
                drop(file);
                if !live() || !envelope.try_reserve_json(&bytes) || !live() {
                    return None;
                }
                history.extend(items(serde_json::from_slice(&bytes).ok()?)?);
            }
            Some(history)
        })
        .await?;
        if let Some(delta) = request.get_mut("input") {
            history.extend(items(delta.take())?);
        }
        request["input"] = Value::Array(history);
        Some(())
    }
}
