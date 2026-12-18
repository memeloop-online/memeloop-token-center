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

enum Idle {
    Native(Box<Native>),
    EmptyWarmup(String),
}

struct Native {
    socket: Socket,
    identity: Identity,
    response: String,
    awaiting_ack: bool,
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
    downstream: tokio::sync::watch::Receiver<Option<String>>,
    native: Arc<OnceLock<()>>,
    pin: Option<(Uuid, Uuid)>,
    warmup: bool,
    pub(in crate::api) official_codex: bool,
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
        downstream: tokio::sync::watch::Receiver<Option<String>>,
        official_codex: bool,
    ) -> Result<Turn, &'static str> {
        let object = request.as_object_mut().ok_or("invalid_websocket_message")?;
        if object.remove("type").as_ref().and_then(Value::as_str) != Some("response.create") {
            return Err("invalid_websocket_message");
        }
        let mut previous = match object.get("previous_response_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
            _ => return Err("invalid_previous_response_id"),
        };
        if object.get("generate").is_some_and(|v| !v.is_boolean()) {
            return Err("invalid_generate");
        }
        let warmup = object.get("generate") == Some(&Value::Bool(false));
        if !warmup {
            // Generation is the default; HTTP Responses has no such wire field.
            object.remove("generate");
        }
        let pin = if let Some(id) = &previous {
            let guard = self.idle.lock().map_err(|_| MISSING)?;
            match guard.as_ref() {
                Some(Idle::Native(idle)) if idle.response == *id => {
                    Some((idle.identity.account, idle.identity.route))
                }
                Some(Idle::EmptyWarmup(response)) if response == id => {
                    // An empty local prewarm contributed no history to this input.
                    object.remove("previous_response_id");
                    previous = None;
                    None
                }
                _ => return Err(MISSING),
            }
        } else {
            None
        };
        object.insert("stream".into(), Value::Bool(true));
        Ok(Turn {
            session: self.clone(),
            previous,
            pending: Arc::default(),
            failure: Arc::default(),
            downstream,
            native: Arc::default(),
            pin,
            warmup,
            official_codex,
        })
    }
}

impl Turn {
    pub(in crate::api) fn supports_interrupt(&self) -> bool {
        self.native.get().is_some()
    }

    // The completion may win the race with its acknowledgement. Consume the
    // outstanding control reply before reusing this socket for another turn.
    pub(in crate::api) async fn finish_interrupt(&self, id: &str) -> bool {
        let Some(Idle::Native(mut native)) = self.pending.lock().ok().and_then(|mut p| p.take())
        else {
            return false;
        };
        if native.response != id {
            return false;
        }
        if native.awaiting_ack {
            let reply = match tokio::time::timeout(
                crate::proxy_lifecycle::MAX_PROXY_FINALIZATION_LIFETIME,
                upstream::read(&mut native.socket),
            )
            .await
            {
                Ok(Ok(reply)) => reply,
                outcome => {
                    tracing::warn!(
                        timeout = outcome.is_err(),
                        "upstream websocket late interrupt acknowledgement unavailable"
                    );
                    return false;
                }
            };
            if reply["type"] != "response.interrupt.accepted" || reply["response_id"] != id {
                tracing::warn!(
                    rejected = reply["type"] == "response.interrupt.failed",
                    mismatched_id = reply["response_id"] != id,
                    invalid_websocket_message =
                        reply["error"]["code"] == "invalid_websocket_message",
                    "upstream websocket late interrupt acknowledgement rejected"
                );
                return false;
            }
            native.awaiting_ack = false;
        }
        if let Ok(mut pending) = self.pending.lock() {
            *pending = Some(Idle::Native(native));
            return true;
        }
        false
    }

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
        if object.get("prompt_cache_key").is_none_or(Value::is_null) {
            object.insert(
                "prompt_cache_key".into(),
                Value::String(self.session.key.clone()),
            );
        }
        Ok(())
    }

    pub(in crate::api) fn commit(&self) -> Option<String> {
        if let Ok(mut pending) = self.pending.lock()
            && let Ok(mut idle) = self.session.idle.lock()
        {
            *idle = pending.take();
            if let Some(Idle::Native(native)) = idle.as_ref() {
                return Some(native.response.clone());
            }
        }
        None
    }

    pub(in crate::api) fn route(
        &self,
        candidates: &mut Vec<crate::provider::AuthorizedUpstreamCandidate>,
        request: &Value,
    ) -> Result<Option<axum::response::Response>, crate::error::AppError> {
        use axum::response::IntoResponse;
        if self.warmup != (request.get("generate") == Some(&Value::Bool(false)))
            || request.get("previous_response_id").and_then(Value::as_str)
                != self.previous.as_deref()
        {
            return Err(crate::error::AppError::BadRequest(
                "WebSocket turn changed during routing".into(),
            ));
        }
        if let Some(pin) = self.pin {
            candidates.retain(|c| super::is_driver(&c.driver) && pin == (c.account_id, c.route_id));
            if candidates.is_empty() {
                self.send_failure(MISSING);
                return Err(crate::error::AppError::BadRequest(MISSING.into()));
            }
        }
        if !self.warmup || candidates.is_empty() {
            return Ok(None);
        }
        if candidates.iter().any(|c| super::is_driver(&c.driver)) {
            candidates.retain(|c| super::is_driver(&c.driver));
            return Ok(None);
        }
        // HTTP adapters cannot honor generate:false. Acknowledge the authorized
        // prewarm before admission, without dispatching a billable completion.
        let id = format!("resp_{}", Uuid::now_v7().simple());
        if request
            .get("input")
            .is_none_or(|input| input.as_array().is_some_and(Vec::is_empty))
            && let Ok(mut pending) = self.pending.lock()
        {
            *pending = Some(Idle::EmptyWarmup(id.clone()));
        }
        let event = serde_json::json!({"type":"response.completed","response":{
            "id":id,"object":"response","status":"completed","output":[],
            "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}
        }});
        Ok(Some(
            (
                [(http::header::CONTENT_TYPE, "text/event-stream")],
                format!("data: {event}\n\n"),
            )
                .into_response(),
        ))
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
            Some(Idle::Native(idle))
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
        let _ = self.native.set(());
        let turn = self.clone();
        let stream = futures_util::stream::try_unfold(
            Some((socket, identity, turn, None::<String>, false)),
            |state| async move {
                let Some((mut socket, identity, mut turn, mut awaiting, mut rejected)) = state
                else {
                    return Ok::<_, std::io::Error>(None);
                };
                // The archive owns a separate drain task, so dropping just
                // the delivery body cannot interrupt a silent generation.
                let event = loop {
                    tokio::select! {
                        biased;
                        changed = turn.downstream.changed() => {
                            changed.map_err(|_| std::io::Error::other("downstream_disconnected"))?;
                            awaiting = turn.downstream.borrow_and_update().clone();
                            let command = serde_json::json!({"type":"response.interrupt",
                                "response_id":awaiting,"mode":"discard_partial_items"});
                            upstream::send(&mut socket, command.to_string().into()).await.map_err(std::io::Error::other)?;
                        }
                        event = upstream::read(&mut socket) => break event?,
                    }
                };
                if matches!(
                    event["type"].as_str(),
                    Some("error" | "response.error" | "response.failed")
                ) {
                    tracing::warn!(
                        status = event["status"].as_u64(),
                        invalid_websocket_message =
                            event["error"]["code"] == "invalid_websocket_message",
                        interrupt_pending = awaiting.is_some(),
                        "upstream responses websocket error"
                    );
                }
                if matches!(
                    event["type"].as_str(),
                    Some("response.interrupt.accepted" | "response.interrupt.failed")
                ) {
                    if awaiting.is_none() || event["response_id"].as_str() != awaiting.as_deref() {
                        return Err(std::io::Error::other("unexpected_interrupt_ack"));
                    }
                    awaiting = None;
                    rejected = event["type"] == "response.interrupt.failed";
                }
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
                    if !rejected
                        && event["type"] == "response.completed"
                        && let Some(id) = event
                            .pointer("/response/id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                        && let Ok(mut idle) = turn.pending.lock()
                    {
                        *idle = Some(Idle::Native(Box::new(Native {
                            socket,
                            identity,
                            response: id.to_owned(),
                            awaiting_ack: awaiting.is_some(),
                        })));
                    }
                    None
                } else {
                    Some((socket, identity, turn, awaiting, rejected))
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
