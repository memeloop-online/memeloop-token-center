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
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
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
        if proxy_diagnostics::CONTEXT
            .scope(
                proxy_diagnostics::Context::new(),
                dispatch(
                    &state,
                    &headers,
                    &session,
                    text.as_bytes(),
                    &mut writer,
                    &mut reader,
                ),
            )
            .await
            .is_err()
        {
            return;
        }
    }
}

async fn with_controls<F: std::future::Future>(
    future: F,
    writer: &mut Writer,
    reader: &mut SplitStream<WebSocket>,
) -> Result<Option<F::Output>, ()> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            result = &mut future => return Ok(Some(result)),
            frame = reader.next() => match frame {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => writer.flush().await.map_err(|_| ())?,
                Some(Ok(Message::Text(text))) => {
                    if parse_unique_json(text.as_bytes()).is_ok_and(|v| v["type"] == "response.cancel") {
                        // Dropping the processing future or body invokes the existing cancellation guard.
                        error(writer, 409, "response_cancelled").await?;
                        return Ok(None);
                    }
                    error(writer, 409, "response_in_progress").await?;
                }
                Some(Ok(Message::Binary(_))) => error(writer, 400, "invalid_websocket_message").await?,
                _ => return Err(()),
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
    reader: &mut SplitStream<WebSocket>,
) -> Result<(), ()> {
    let memory = state.proxy_memory_budget.reservation();
    let envelope_memory = state.proxy_memory_budget.reservation();
    if !memory.try_grow(text.len(), 1) || !envelope_memory.try_reserve_json(text) {
        return error(writer, 503, "proxy_memory_json").await;
    }
    let Ok(mut request) = parse_unique_json(text) else {
        return error(writer, 400, "invalid_json").await;
    };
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
    let Some(result) = with_controls(proxy, writer, reader).await? else {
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
            let Some(chunk) = with_controls(stream.next(), writer, reader).await? else {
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
