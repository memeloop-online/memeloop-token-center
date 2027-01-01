//! The WebSocket owns no billing identity. Every create re-enters the same
//! authenticated proxy and drains its validated, metered response body.
use super::{
    proxy::{
        self,
        codex_transport::websocket::{Binding, Command, DeliveredOutput, Session, Turn},
    },
    proxy_diagnostics,
    sse::{BoundedSseFramer, parse_sse_event, parse_unique_json},
    traffic::Protocol,
};
use crate::{
    AppState, gateway_body::memory::ProxyMemoryReservation,
    plugin::provider_forward::WebSocketControl,
};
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
pub(super) mod replay;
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

struct Writer {
    sink: SplitSink<WebSocket, Message>,
    draining: tokio::sync::watch::Receiver<bool>,
}

impl Writer {
    async fn send(&mut self, message: Message) -> Result<(), ()> {
        Self::write(&mut self.draining, self.sink.send(message)).await
    }

    async fn flush(&mut self) -> Result<(), ()> {
        Self::write(&mut self.draining, self.sink.flush()).await
    }

    async fn write(
        draining: &mut tokio::sync::watch::Receiver<bool>,
        operation: impl Future<Output = Result<(), axum::Error>>,
    ) -> Result<(), ()> {
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => result.map_err(|_| ()),
            _ = async { let _ = draining.wait_for(|v| *v).await; } => {
                // Continue the same write; never replay a partially sent frame.
                tokio::time::timeout(std::time::Duration::from_secs(5), operation)
                    .await.map_err(|_| ())?.map_err(|_| ())
            }
        }
    }
}

pub(super) fn error_event(status: u16, code: &str) -> String {
    json!({"type":"error","status":status,
        "error":{"type":if status >= 500 {"server_error"} else {"invalid_request_error"},
            "code":code,"message":code}})
    .to_string()
}

// A provider's response body and headers are not safe WebSocket diagnostics.
pub(super) fn supplier_event(response: &axum::response::Response) -> Option<String> {
    let &proxy::upstream_error::SupplierRejection(request_id) = response.extensions().get()?;
    let status = response.status().as_u16();
    tracing::warn!(status, %request_id, code = "upstream_http_status", "gateway responses websocket error");
    Some(
        json!({"type":"error","status":status,"request_id":request_id,
        "error":{"type":"upstream_error","code":"upstream_http_status",
            "message":format!("Upstream returned HTTP {status} (MTC request {request_id})")}})
        .to_string(),
    )
}

async fn error(writer: &mut Writer, status: u16, code: &str) -> Result<(), ()> {
    tracing::warn!(status, code, "gateway responses websocket error");
    writer
        .send(Message::Text(error_event(status, code).into()))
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
    completed: Option<(String, Arc<WebSocketControl>, bool)>,
}

struct Active {
    id: String,
    binding: Binding,
    sent: bool,
    acknowledged: bool,
}

async fn acknowledge(
    writer: &mut Writer,
    rule: &WebSocketControl,
    id: &str,
    accepted: bool,
) -> Result<(), ()> {
    let kind = if accepted {
        &rule.accepted
    } else {
        &rule.failed
    };
    let event = json!({"type":kind,"response_id":id});
    writer
        .send(Message::Text(event.to_string().into()))
        .await
        .map_err(|_| ())
}

impl Inbox {
    async fn control(
        &mut self,
        writer: &mut Writer,
        kind: &str,
        id: &str,
        mode: &str,
        raw: Option<(Bytes, Arc<ProxyMemoryReservation>)>,
    ) -> Result<(), ()> {
        if let Some((previous, rule, accepted)) = &self.completed
            && kind == rule.request
            && self
                .active
                .as_ref()
                .is_none_or(|active| id == previous && active.id != id)
        {
            // An older turn may send a delayed control after a newer turn
            // finished. Reject that control without failing the connection.
            let matched = id == previous && *accepted && mode == rule.mode;
            return acknowledge(writer, rule, id, matched).await;
        }
        if let Some(active) = &mut self.active {
            if let Some(rule) = &active.binding.control
                && kind == rule.request
            {
                // A declared request must never bypass acknowledgement tracking
                // via the opaque channel, even if its mode is absent or invalid.
                if id != active.id || mode != rule.mode {
                    return acknowledge(writer, rule, id, false).await;
                }
                if !active.sent {
                    let payload = json!({"type":kind,"response_id":id,"mode":mode})
                        .to_string()
                        .into();
                    // The upstream may already have reached its terminal while
                    // delivery is still draining. Resolve that race at commit.
                    active.sent = true;
                    let _ = active.binding.sender.send(Command {
                        payload,
                        tracked: Some(id.to_owned()),
                        _memory: None,
                    });
                }
                return Ok(());
            }
            if !kind.is_empty() && (id.is_empty() || id == active.id) {
                let Some((payload, memory)) = raw else {
                    return error(writer, 503, "proxy_memory_json").await;
                };
                if active
                    .binding
                    .sender
                    .send(Command {
                        payload,
                        tracked: None,
                        _memory: Some(memory),
                    })
                    .is_ok()
                {
                    return Ok(());
                }
            }
        }
        error(writer, 400, "invalid_websocket_message").await
    }
}

pub(super) async fn serve(socket: WebSocket, state: AppState, headers: HeaderMap) {
    // Upgraded sockets outlive the HTTP accept loop. Keep admitted turns
    // alive until their terminal frames have been delivered.
    let mut draining = state.ws_draining.subscribe();
    let (sink, reader) = socket.split();
    let mut writer = Writer {
        sink,
        draining: draining.clone(),
    };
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
            // Only between turns. Already admitted creates above retain their
            // normal pre-delivery checks, even when the idle peer has gone.
            let frame = tokio::select! {
                biased;
                _ = async { let _ = draining.wait_for(|v| *v).await; } => {
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(2),
                        writer.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                            code: axum::extract::ws::close_code::AWAY,
                            reason: "Gateway restarting; reconnect".into(),
                        })))).await;
                    return;
                }
                _ = session.idle_disconnected() => {
                    let _ = writer.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                        code: axum::extract::ws::close_code::AWAY,
                        reason: "Upstream disconnected; reconnect".into(),
                    }))).await;
                    return;
                }
                frame = inbox.reader.next() => frame,
            };
            let Some(Ok(frame)) = frame else {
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
        // Cancellation and early errors can exit dispatch after response.created.
        // Keep only the failed acknowledgement, never the upstream sender.
        if let Some(active) = inbox.active.take() {
            inbox.completed = active.binding.control.map(|rule| (active.id, rule, false));
        }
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
                    if control.kind != "response.create" {
                        inbox
                            .control(
                                writer,
                                control.kind,
                                control.response_id,
                                control.mode,
                                None,
                            )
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
                Ok(request) if request["type"] == "response.create" => {
                    if *state.ws_draining.borrow() {
                        error(writer, 503, "gateway_restarting").await?;
                        return Ok(false);
                    }
                    inbox.pending.push_back(Create {
                        request,
                        memory,
                        envelope_memory,
                    });
                }
                Ok(request) => {
                    inbox
                        .control(
                            writer,
                            request["type"].as_str().unwrap_or_default(),
                            request["response_id"].as_str().unwrap_or_default(),
                            request["mode"].as_str().unwrap_or_default(),
                            Some((Message::Text(text).into_data(), memory)),
                        )
                        .await?;
                }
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
    let (_live, downstream) = tokio::sync::watch::channel(());
    let (turn, parent) = match session.prepare(
        &mut request,
        downstream,
        super::request_normalization::is_official_codex_user_agent(headers),
    ) {
        Ok(turn) => turn,
        Err(code) => return error(writer, 400, code).await,
    };
    let limit = state.proxy_memory_budget.snapshot().1;
    let replayed = parent.is_some();
    if let Some(parent) = parent {
        let merge = async {
            parent
                .merge(&mut request, memory.clone(), envelope_memory.clone(), limit)
                .await?;
            // with_controls polls work first. Give a cancel/close that arrived
            // with the last disk wakeup a chance before entering the proxy.
            tokio::task::yield_now().await;
            Some(())
        };
        match with_controls(merge, state, writer, inbox).await? {
            None => return Ok(()),
            Some(None) => return error(writer, 400, "previous_response_not_found").await,
            Some(Some(())) => {}
        }
    }
    let body = Bytes::from(serde_json::to_vec(&request).map_err(|_| ())?);
    if replayed && body.len() > limit {
        return error(writer, 400, "previous_response_not_found").await;
    }
    let model = request.get_mut("model").and_then(|m| match m.take() {
        serde_json::Value::String(s) => Some(s),
        _ => None,
    });
    drop(request);
    drop(envelope_memory);
    let candidate = turn.needs_replay().then(|| (body.clone(), memory.clone()));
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
        if let Some(event) = supplier_event(&response) {
            return writer
                .send(Message::Text(event.into()))
                .await
                .map_err(|_| ());
        }
        let code = response
            .extensions()
            .get::<crate::error::PublicErrorCode>()
            .map_or("responses_request_failed", |code| code.0);
        return error(writer, response.status().as_u16(), code).await;
    }
    let mut capture =
        candidate
            .filter(|_| turn.needs_replay())
            .zip(model)
            .map(|((body, memory), model)| {
                (
                    model,
                    replay::input(body, memory),
                    DeliveredOutput::default(),
                    state.proxy_memory_budget.reservation(),
                )
            });
    let mut replay = None;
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
            let mut value = parse_unique_json(&data).map_err(|_| ())?;
            if let Some((_, _, _, memory)) = &capture
                && matches!(
                    value["type"].as_str(),
                    Some("response.completed" | "response.output_item.done")
                )
                && !memory.try_reserve_json(&data)
            {
                capture = None;
            }
            terminal |= turn.observe(&value);
            if terminal && let Some((status, code)) = turn.failure() {
                return error(writer, status, code).await;
            }
            if let Some(active) = &mut inbox.active
                && active.sent
                && active
                    .binding
                    .control
                    .as_ref()
                    .and_then(|rule| rule.acknowledgement(&value))
                    .is_some()
            {
                if active.acknowledged || value["response_id"] != active.id {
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
            // Only a completed WS write counts, not upstream receipt or SSE enqueue.
            turn.downstream_written.get_or_init(|| ());
            if terminal {
                if value["type"] == "response.completed"
                    && let Some((model, input, output, memory)) = capture.take()
                    && let Some(items) = output.finish(&mut value["response"])
                {
                    replay = Some(replay::Replay::new(model, input, items, memory));
                }
            } else if let Some((_, _, output, _)) = &mut capture
                && output.observe(&mut value).is_none()
            {
                capture = None;
            }
            if value["type"] == "response.created"
                && let Some(binding) = turn.binding()
                && let Some(id) = value
                    .pointer("/response/id")
                    .and_then(|v| v.as_str())
                    .filter(|id| !id.is_empty())
                && inbox.active.as_ref().is_none_or(|active| {
                    active.id != id || !active.binding.sender.same_channel(&binding.sender)
                })
            {
                inbox.active = Some(Active {
                    id: id.to_owned(),
                    binding,
                    sent: false,
                    acknowledged: false,
                });
            }
        }
    }
    if !terminal {
        return Err(());
    }
    // Keep the binding visible to the frame handler until the late reply
    // resolves. Repeating this command must not enqueue a second write.
    if let Some(active) = inbox
        .active
        .as_ref()
        .filter(|active| active.sent && !active.acknowledged)
        && let Some(rule) = active.binding.control.clone()
    {
        let id = active.id.clone();
        let Some(accepted) =
            with_controls(turn.finish_control(&id, &rule), state, writer, inbox).await?
        else {
            return Ok(());
        };
        acknowledge(writer, &rule, &id, accepted).await?;
    }
    inbox.completed = turn.commit(replay).map(|(id, rule)| (id, rule, true));
    if inbox.completed.is_some() {
        inbox.active = None;
    }
    Ok(())
}
