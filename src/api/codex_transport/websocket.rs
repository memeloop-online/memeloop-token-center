//! Codex v2 continuation state is per downstream connection. Never retain the
//! conversation here: Codex sends either a full first input or the exact delta.
use crate::{
    api::responses_ws::upstream::{self, Socket},
    plugin::provider_forward::{ForwardRequest, WebSocketPlan},
    provider::ResolvedUpstream,
};
use serde_json::Value;
use std::sync::{Arc, Mutex, OnceLock};
use uuid::Uuid;

#[derive(Clone)]
pub(in crate::api) struct Session {
    key: String,
    idle: Arc<Mutex<Option<Idle>>>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            key: Uuid::now_v7().to_string(),
            idle: Arc::default(),
        }
    }
}

struct Idle {
    socket: Socket,
    identity: Identity,
    response: String,
}

#[derive(PartialEq)]
struct Identity {
    protocol: Option<WebSocketPlan>,
    account: Uuid,
    route: Uuid,
    credential: i64,
    transport: Uuid,
    session: String,
    model: String,
}

#[derive(Clone)]
pub(in crate::api) struct Turn {
    session: Session,
    previous: Option<String>,
    pending: Arc<Mutex<Option<Idle>>>,
    failure: Arc<OnceLock<(u16, &'static str)>>,
    downstream: tokio::sync::watch::Receiver<()>,
    pin: Option<(Uuid, Uuid)>,
}

const MISSING: &str = "previous_response_not_found";

#[derive(Clone, Copy)]
pub(in crate::api) struct WireSession<'a> {
    pub(in crate::api) id: &'a str,
    protocol: Option<&'a WebSocketPlan>,
}

impl<'a> WireSession<'a> {
    pub(in crate::api) fn resolve(
        id: &'a str,
        approved: Option<&ForwardRequest<'a>>,
        websocket: bool,
    ) -> Option<Self> {
        let protocol = match (approved, websocket) {
            (Some(request), true) => Some(request.websocket?),
            _ => None,
        };
        Some(Self { id, protocol })
    }
}

impl Session {
    pub(in crate::api) fn prepare(
        &self,
        request: &mut Value,
        downstream: tokio::sync::watch::Receiver<()>,
    ) -> Result<Turn, &'static str> {
        let object = request.as_object_mut().ok_or("invalid_websocket_message")?;
        if object.remove("type").as_ref().and_then(Value::as_str) != Some("response.create") {
            return Err("invalid_websocket_message");
        }
        let previous = match object.get("previous_response_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
            _ => return Err("invalid_previous_response_id"),
        };
        if object.get("generate").is_some_and(|v| !v.is_boolean()) {
            return Err("invalid_generate");
        }
        let pin = if let Some(id) = &previous {
            let guard = self.idle.lock().map_err(|_| MISSING)?;
            let idle = guard
                .as_ref()
                .filter(|s| s.response == *id)
                .ok_or(MISSING)?;
            Some((idle.identity.account, idle.identity.route))
        } else {
            None
        };
        object.insert("stream".into(), Value::Bool(true));
        if object.get("prompt_cache_key").is_none_or(Value::is_null) {
            object.insert("prompt_cache_key".into(), Value::String(self.key.clone()));
        }
        Ok(Turn {
            session: self.clone(),
            previous,
            pending: Arc::default(),
            failure: Arc::default(),
            downstream,
            pin,
        })
    }
}

impl Turn {
    pub(in crate::api) fn failure(&self) -> Option<(u16, &'static str)> {
        self.failure.get().copied()
    }

    pub(in crate::api) fn send_failure(&self, code: &'static str) -> bool {
        let _ = self
            .failure
            .set((if code == MISSING { 400 } else { 502 }, code));
        code == "websocket_delivery_unknown"
    }
    pub(super) fn apply_wire_fields(
        &self,
        object: &mut serde_json::Map<String, Value>,
    ) -> Result<(), crate::error::AppError> {
        if object.get("previous_response_id").and_then(Value::as_str) != self.previous.as_deref() {
            return Err(crate::error::AppError::BadRequest(
                "WebSocket continuation changed during routing".into(),
            ));
        }
        object.insert("type".into(), "response.create".into());
        Ok(())
    }

    pub(in crate::api) fn commit(&self) {
        if let Ok(mut pending) = self.pending.lock()
            && let Ok(mut idle) = self.session.idle.lock()
        {
            *idle = pending.take();
        }
    }

    pub(in crate::api) fn allows(&self, account: Uuid, route: Uuid) -> bool {
        self.pin.is_none_or(|pin| pin == (account, route))
    }

    pub(in crate::api) fn observe(&self, value: &Value) -> bool {
        matches!(
            value.get("type").and_then(Value::as_str),
            Some(
                "response.completed"
                    | "response.failed"
                    | "response.incomplete"
                    | "error"
                    | "response.error"
            )
        )
    }

    pub(in crate::api) async fn execute(
        &self,
        client: &reqwest::Client,
        mut request: reqwest::Request,
        route: &ResolvedUpstream,
        transport: Uuid,
        session: WireSession<'_>,
        body: &bytes::Bytes,
    ) -> Result<reqwest::Response, &'static str> {
        let identity = Identity {
            account: route.account_id,
            route: route.route_id,
            credential: route.credential_generation,
            transport,
            session: session.id.to_owned(),
            protocol: session.protocol.cloned(),
            model: route.upstream_model.clone(),
        };
        let idle = self.session.idle.lock().map_err(|_| MISSING)?.take();
        let mut socket = match idle {
            Some(idle)
                if idle.identity == identity
                    && self.previous.as_ref().is_none_or(|id| id == &idle.response) =>
            {
                idle.socket
            }
            _ if self.previous.is_some() => return Err(MISSING),
            _ => {
                request.headers_mut().insert(
                    "openai-beta",
                    session.protocol.map_or_else(
                        || http::HeaderValue::from_static("responses_websockets=2026-02-06"),
                        |rule| rule.beta.clone(),
                    ),
                );
                match upstream::connect(client, request).await? {
                    upstream::Handshake::Connected(socket) => *socket,
                    upstream::Handshake::Rejected(response) => return Ok(response),
                }
            }
        };
        upstream::send(&mut socket, body.clone()).await?;
        let turn = self.clone();
        let stream = futures_util::stream::try_unfold(
            Some((socket, identity, turn)),
            |state| async move {
                let Some((mut socket, identity, mut turn)) = state else {
                    return Ok::<_, std::io::Error>(None);
                };
                // The archive owns a separate drain task, so dropping just
                // the delivery body cannot interrupt a silent generation.
                let event = tokio::select! {
                    biased;
                    event = upstream::read(&mut socket) => event?,
                    _ = turn.downstream.changed() => return Err(std::io::Error::other("downstream_disconnected")),
                };
                let missing = identity
                    .protocol
                    .as_ref()
                    .map_or(MISSING, |rule| rule.continuation_missing_code.as_ref());
                if event.pointer("/error/code").and_then(Value::as_str) == Some(missing)
                    || event
                        .pointer("/response/error/code")
                        .and_then(Value::as_str)
                        == Some(missing)
                {
                    let _ = turn.failure.set((400, MISSING));
                }
                let next = if turn.observe(&event) {
                    if event["type"] == "response.completed"
                        && let Some(id) = event
                            .pointer("/response/id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                        && let Ok(mut idle) = turn.pending.lock()
                    {
                        *idle = Some(Idle {
                            socket,
                            identity,
                            response: id.to_owned(),
                        });
                    }
                    None
                } else {
                    Some((socket, identity, turn))
                };
                Ok(Some((
                    bytes::Bytes::from(format!("data: {event}\n\n")),
                    next,
                )))
            },
        );
        Ok(http::Response::builder()
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(reqwest::Body::wrap_stream(stream))
            .map_err(|_| "websocket_stream")?
            .into())
    }
}
