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
    tracing::warn!(status, code, "responses websocket error");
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
    deferred: Option<Message>,
}

pub(super) async fn serve(socket: WebSocket, state: AppState, headers: HeaderMap) {
    let (mut writer, reader) = socket.split();
    let mut inbox = Inbox {
        reader,
        pending: VecDeque::new(),
        deferred: None,
    };
    let session = Session::default();
    loop {
        let create = loop {
            if let Some(create) = inbox.pending.pop_front() {
                break create;
            }
            let frame = match inbox.deferred.take() {
                Some(frame) => frame,
                None => {
                    let Some(Ok(frame)) = inbox.reader.next().await else {
                        return;
                    };
                    frame
                }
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
                if active {
                    // Inspect just the discriminator without constructing a JSON tree.
                    #[derive(serde::Deserialize)]
                    struct Control<'a> {
                        #[serde(rename = "type")]
                        kind: &'a str,
                    }
                    if text.as_str().trim_start().starts_with('{')
                        && serde_json::from_slice::<Control<'_>>(text.as_bytes())
                            .is_ok_and(|frame| frame.kind == "response.cancel")
                    {
                        error(writer, 409, "response_cancelled").await?;
                        return Ok(true);
                    }
                    // Keep the already-read, transport-limited frame intact.
                    // Retry admission only after earlier turns release their permits.
                    inbox.deferred = Some(Message::Text(text));
                } else {
                    error(writer, 503, "proxy_memory_json").await?;
                }
                return Ok(false);
            }
            match parse_unique_json(text.as_bytes()) {
                Err(_) => error(writer, 400, "invalid_json").await?,
                Ok(request) if active && request["type"] == "response.cancel" => {
                    error(writer, 409, "response_cancelled").await?;
                    return Ok(true);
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
        // Stop reading ahead under memory pressure. The socket buffers later
        // frames until dispatch drains the queue; no create is retried.
        if inbox.deferred.is_some() {
            return Ok(Some(future.await));
        }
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
    turn.commit();
    Ok(())
}
