//! The WebSocket owns no billing identity. Every create re-enters the same
//! authenticated proxy and drains its validated, metered response body.
use super::{
    proxy::{
        self,
        codex_transport::websocket::{Session, Turn},
    },
    proxy_diagnostics,
    sse::{BoundedSseFramer, parse_sse_event, parse_unique_json},
    traffic::Protocol,
};
use crate::{AppState, gateway_body::memory::ProxyMemoryReservation};
use axum::{
    body::Bytes,
    extract::ws::{Message, WebSocket},
    http::HeaderMap,
    response::IntoResponse,
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use serde_json::json;
use std::{collections::VecDeque, sync::Arc};
pub(super) mod upstream;
#[cfg(test)]
#[derive(Clone)]
pub(super) struct TestEndpoint(pub(super) String);

tokio::task_local! {
    static TURN: Turn;
}

pub(super) fn current() -> Option<Turn> {
    TURN.try_with(Clone::clone).ok()
}

type Writer = SplitSink<WebSocket, Message>;

async fn error(writer: &mut Writer, status: u16, code: &str) -> Result<(), ()> {
    tracing::warn!(status, code, "gateway responses websocket error");
    let message = json!({"type":"error","status":status,
        "error":{"type":if status >= 500 {"server_error"} else {"invalid_request_error"},
            "code":code,"message":code}});
    writer
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(|_| ())
}

struct Create {
    request: serde_json::Value,
    memory: Arc<ProxyMemoryReservation>,
    envelope_memory: Arc<ProxyMemoryReservation>,
}

struct Inbox {
    reader: SplitStream<WebSocket>,
    pending: VecDeque<Create>,
    active: Option<Active>,
    completed: Option<String>,
}

struct Active {
    id: String,
    interrupt: tokio::sync::watch::Sender<Option<String>>,
    acknowledged: bool,
}

async fn acknowledge(writer: &mut Writer, id: &str, accepted: bool) -> Result<(), ()> {
    let kind = if accepted {
        "response.interrupt.accepted"
    } else {
        "response.interrupt.failed"
    };
    let event = json!({"type":kind,"response_id":id});
    writer
        .send(Message::Text(event.to_string().into()))
        .await
        .map_err(|_| ())
}

impl Inbox {
    async fn interrupt(&mut self, writer: &mut Writer, id: &str, mode: &str) -> Result<(), ()> {
        let valid = !id.is_empty() && mode == "discard_partial_items";
        if valid && let Some(active) = self.active.as_mut().filter(|current| current.id == id) {
            if active.interrupt.borrow().is_none() {
                active.interrupt.send_replace(Some(id.to_owned()));
            }
            return Ok(());
        }
        acknowledge(writer, id, valid && self.completed.as_deref() == Some(id)).await
    }
}

pub(super) async fn serve(socket: WebSocket, state: AppState, headers: HeaderMap) {
    let (mut writer, reader) = socket.split();
    let mut inbox = Inbox {
        reader,
        pending: VecDeque::new(),
        active: None,
        completed: None,
    };
    let session = Session::default();
    loop {
        let create = loop {
            if let Some(create) = inbox.pending.pop_front() {
                break create;
            }
            let Some(Ok(frame)) = inbox.reader.next().await else {
                return;
            };
            if handle_frame(&state, &mut writer, &mut inbox, frame, false)
                .await
                .is_err()
            {
                return;
            }
        };
        if proxy_diagnostics::CONTEXT
            .scope(
                proxy_diagnostics::Context::new(),
                dispatch(&state, &headers, &session, create, &mut writer, &mut inbox),
            )
            .await
            .is_err()
        {
            return;
        }
        inbox.active = None;
    }
}

// Read one frame at a time, even with a queued create, so cancellation and
// disconnects remain observable. Only dispatch prepares a turn or starts billing.
async fn handle_frame(
    state: &AppState,
    writer: &mut Writer,
    inbox: &mut Inbox,
    frame: Message,
    active: bool,
) -> Result<bool, ()> {
    match frame {
        Message::Ping(_) | Message::Pong(_) => writer.flush().await.map_err(|_| ())?,
        Message::Text(text) => {
            let memory = state.proxy_memory_budget.reservation();
            let envelope_memory = state.proxy_memory_budget.reservation();
            if !memory.try_grow(text.len(), 1) || !envelope_memory.try_reserve_json(text.as_bytes())
            {
                // Borrow control fields without constructing a JSON tree.
                #[derive(serde::Deserialize)]
                struct Control<'a> {
                    #[serde(rename = "type")]
                    kind: &'a str,
                    #[serde(default)]
                    response_id: &'a str,
                    #[serde(default)]
                    mode: &'a str,
                }
                if text.as_str().trim_start().starts_with('{')
                    && let Ok(control) = serde_json::from_slice::<Control<'_>>(text.as_bytes())
                {
                    if active && control.kind == "response.cancel" {
                        error(writer, 409, "response_cancelled").await?;
                        return Ok(true);
                    }
                    if control.kind == "response.interrupt" {
                        inbox
                            .interrupt(writer, control.response_id, control.mode)
                            .await?;
                        return Ok(false);
                    }
                }
                error(writer, 503, "proxy_memory_json").await?;
                return Ok(false);
            }
            match parse_unique_json(text.as_bytes()) {
                Err(_) => error(writer, 400, "invalid_json").await?,
                Ok(request) if active && request["type"] == "response.cancel" => {
                    error(writer, 409, "response_cancelled").await?;
                    return Ok(true);
                }
                Ok(request) if request["type"] == "response.interrupt" => {
                    inbox
                        .interrupt(
                            writer,
                            request["response_id"].as_str().unwrap_or_default(),
                            request["mode"].as_str().unwrap_or_default(),
                        )
                        .await?;
                }
                Ok(request) if request["type"] == "response.create" => {
                    inbox.pending.push_back(Create {
                        request,
                        memory,
                        envelope_memory,
                    });
                }
                _ => error(writer, 400, "invalid_websocket_message").await?,
            }
        }
        Message::Binary(_) => error(writer, 400, "invalid_websocket_message").await?,
        Message::Close(_) => return Err(()),
    }
    Ok(false)
}

async fn with_controls<F: std::future::Future>(
    future: F,
    state: &AppState,
    writer: &mut Writer,
    inbox: &mut Inbox,
) -> Result<Option<F::Output>, ()> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            result = &mut future => return Ok(Some(result)),
            frame = inbox.reader.next() => {
                let Some(Ok(frame)) = frame else {return Err(())};
                if handle_frame(state, writer, inbox, frame, true).await? {return Ok(None);}
            },
        }
    }
}

async fn dispatch(
    state: &AppState,
    headers: &HeaderMap,
    session: &Session,
    create: Create,
    writer: &mut Writer,
    inbox: &mut Inbox,
) -> Result<(), ()> {
    let Create {
        mut request,
        memory,
        envelope_memory,
    } = create;
    let (live, downstream) = tokio::sync::watch::channel(None);
    let turn = match session.prepare(
        &mut request,
        downstream,
        super::request_normalization::is_official_codex_user_agent(headers),
    ) {
        Ok(turn) => turn,
        Err(code) => return error(writer, 400, code).await,
    };
    let body = Bytes::from(serde_json::to_vec(&request).map_err(|_| ())?);
    drop(request);
    drop(envelope_memory);
    let proxy = TURN.scope(
        turn.clone(),
        proxy::proxy(
            state.clone(),
            headers.clone(),
            body,
            Protocol::OpenAiResponses,
            memory,
        ),
    );
    let Some(result) = with_controls(proxy, state, writer, inbox).await? else {
        return Ok(());
    };
    let response = result.unwrap_or_else(IntoResponse::into_response);
    if !response.status().is_success() {
        if let Some((status, code)) = turn.failure() {
            return error(writer, status, code).await;
        }
        let code = response
            .extensions()
            .get::<crate::error::PublicErrorCode>()
            .map_or("responses_request_failed", |code| code.0);
        return error(writer, response.status().as_u16(), code).await;
    }
    let mut stream = response.into_body().into_data_stream();
    let mut framer = BoundedSseFramer::default();
    let mut terminal = false;
    loop {
        // After a delivered terminal the next create belongs to the next
        // turn. Leave it in the socket while the metered body reaches EOF.
        let chunk = if terminal {
            stream.next().await
        } else {
            let Some(chunk) = with_controls(stream.next(), state, writer, inbox).await? else {
                return Ok(());
            };
            chunk
        };
        let Some(chunk) = chunk else { break };
        let batch = framer.push(&chunk.map_err(|_| ())?);
        if batch.rejection.is_some() {
            return Err(());
        }
        for event in batch.events {
            let (_, Some(data)) = parse_sse_event(&event).map_err(|_| ())? else {
                continue;
            };
            if data == b"[DONE]" {
                continue;
            }
            let value = parse_unique_json(&data).map_err(|_| ())?;
            terminal |= turn.observe(&value);
            if terminal && let Some((status, code)) = turn.failure() {
                return error(writer, status, code).await;
            }
            if value["type"] == "response.created"
                && turn.supports_interrupt()
                && let Some(id) = value
                    .pointer("/response/id")
                    .and_then(|v| v.as_str())
                    .filter(|id| !id.is_empty())
            {
                inbox.active = Some(Active {
                    id: id.to_owned(),
                    interrupt: live.clone(),
                    acknowledged: false,
                });
            }
            if matches!(
                value["type"].as_str(),
                Some("response.interrupt.accepted" | "response.interrupt.failed")
            ) {
                let Some(active) = inbox.active.as_mut() else {
                    return Err(());
                };
                if active.acknowledged
                    || value["response_id"] != active.id
                    || active.interrupt.borrow().is_none()
                {
                    return Err(());
                }
                active.acknowledged = true;
            }
            writer
                .send(Message::Text(
                    String::from_utf8(data).map_err(|_| ())?.into(),
                ))
                .await
                .map_err(|_| ())?;
        }
    }
    if !terminal {
        return Err(());
    }
    if let Some(active) = inbox
        .active
        .take()
        .filter(|active| active.interrupt.borrow().is_some() && !active.acknowledged)
    {
        let Some(accepted) =
            with_controls(turn.finish_interrupt(&active.id), state, writer, inbox).await?
        else {
            return Ok(());
        };
        acknowledge(writer, &active.id, accepted).await?;
    }
    // Only a committed continuation may acknowledge a late interrupt.
    inbox.completed = turn.commit();
    Ok(())
}
