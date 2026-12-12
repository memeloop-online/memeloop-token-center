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
use crate::AppState;
use axum::{
    body::Bytes,
    extract::ws::{Message, WebSocket},
    http::HeaderMap,
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use serde_json::json;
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
    let message = json!({"type":"error","status":status,
        "error":{"type":if status >= 500 {"server_error"} else {"invalid_request_error"},
            "code":code,"message":code}});
    writer
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(|_| ())
}

pub(super) async fn serve(socket: WebSocket, state: AppState, headers: HeaderMap) {
    let (mut writer, mut reader) = socket.split();
    let session = Session::default();
    while let Some(Ok(message)) = reader.next().await {
        let Message::Text(text) = message else {
            match message {
                Message::Close(_) => break,
                Message::Ping(_) | Message::Pong(_) => {
                    if writer.flush().await.is_err() {
                        break;
                    }
                    continue;
                }
                _ => {
                    if error(&mut writer, 400, "invalid_websocket_message")
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
            }
        };
        let run = proxy_diagnostics::CONTEXT.scope(
            proxy_diagnostics::Context::new(),
            dispatch(&state, &headers, &session, text.as_bytes(), &mut writer),
        );
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                result = &mut run => {
                    if result.is_err() { return; }
                    break;
                }
                frame = reader.next() => match frame {
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    // Dropping the proxy future/body invokes its cancellation guard.
                    // Never queue another generation behind an active response.
                    _ => return,
                }
            }
        }
    }
}

async fn dispatch(
    state: &AppState,
    headers: &HeaderMap,
    session: &Session,
    text: &[u8],
    writer: &mut Writer,
) -> Result<(), ()> {
    let memory = state.proxy_memory_budget.reservation();
    if !memory.try_grow(text.len(), 1) || !memory.try_reserve_json(text) {
        return error(writer, 503, "proxy_memory_json").await;
    }
    let Ok(mut request) = parse_unique_json(text) else {
        return error(writer, 400, "invalid_json").await;
    };
    let turn = match session.prepare(&mut request) {
        Ok(turn) => turn,
        Err(code) => return error(writer, 400, code).await,
    };
    let body = Bytes::from(serde_json::to_vec(&request).map_err(|_| ())?);
    drop(request);
    let response = TURN
        .scope(
            turn.clone(),
            proxy::proxy(
                state.clone(),
                headers.clone(),
                body,
                Protocol::OpenAiResponses,
                memory,
            ),
        )
        .await
        .unwrap_or_else(IntoResponse::into_response);
    if !response.status().is_success() {
        return error(
            writer,
            response.status().as_u16(),
            "responses_request_failed",
        )
        .await;
    }
    let mut stream = response.into_body().into_data_stream();
    let mut framer = BoundedSseFramer::default();
    let mut terminal = false;
    while let Some(chunk) = stream.next().await {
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
            writer
                .send(Message::Text(
                    String::from_utf8(data).map_err(|_| ())?.into(),
                ))
                .await
                .map_err(|_| ())?;
        }
    }
    terminal.then_some(()).ok_or(())
}
