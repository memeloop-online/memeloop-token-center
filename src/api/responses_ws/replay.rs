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
    io::{Read, Seek, Write},
    sync::{Arc, Mutex},
};

type Part = Shared<BoxFuture<'static, Option<Arc<Mutex<File>>>>>;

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

fn spool(write: impl FnOnce(&mut File) -> Option<()> + Send + 'static) -> Part {
    tokio::task::spawn_blocking(move || {
        let mut file = tempfile::tempfile().ok()?;
        write(&mut file)?;
        Some(Arc::new(Mutex::new(file)))
    })
    .map(|result| result.ok().flatten())
    .boxed()
    .shared()
}

pub(in crate::api) fn input(body: Bytes, memory: Arc<ProxyMemoryReservation>) -> Part {
    spool(move |file| {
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

impl Replay {
    pub(in crate::api) fn new(
        model: String,
        input: Part,
        output: Value,
        memory: Arc<ProxyMemoryReservation>,
    ) -> Self {
        let output = spool(move |file| {
            let _memory = memory;
            serde_json::to_writer(file, &output).ok()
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
        let mut history = tokio::task::spawn_blocking(move || {
            let mut history = Vec::new();
            let mut remaining = limit;
            for part in [input, output] {
                let mut file = part.lock().ok()?;
                let len = usize::try_from(file.metadata().ok()?.len()).ok()?;
                remaining = remaining.checked_sub(len)?;
                if !memory.try_grow(len, 1) || !envelope.try_grow(len, 1) {
                    return None;
                }
                file.rewind().ok()?;
                let mut bytes = vec![0; len];
                file.read_exact(&mut bytes).ok()?;
                if !envelope.try_reserve_json(&bytes) {
                    return None;
                }
                history.extend(items(serde_json::from_slice(&bytes).ok()?)?);
            }
            Some(history)
        })
        .await
        .ok()??;
        if let Some(delta) = request.get_mut("input") {
            history.extend(items(delta.take())?);
        }
        request["input"] = Value::Array(history);
        Some(())
    }
}
