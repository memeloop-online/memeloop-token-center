//! Codex v2 continuation state is per downstream connection. Never retain the
//! conversation here: Codex sends either a full first input or the exact delta.
use crate::{
    api::responses_ws::upstream::{self, Socket},
    plugin::provider_forward::{ForwardRequest, WebSocketControl, WebSocketPlan},
    provider::ResolvedUpstream,
};
use futures_util::{StreamExt, future::BoxFuture, stream::SplitSink};
use serde_json::Value;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock},
};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Clone)]
pub(in crate::api) struct Session {
    key: String,
    state: Arc<Mutex<State>>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            key: Uuid::now_v7().to_string(),
            state: Arc::default(),
        }
    }
}

#[derive(Default)]
struct State {
    idle: Option<Box<Native>>,
    empty_warmups: HashSet<String>,
    stateless_responses: HashSet<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MissingSource {
    NoCommittedParent,
    UnknownInSession,
    StatelessAdapter,
    StateUnavailable,
    PinnedRouteUnavailable,
    IdentityChanged,
    IdleSocketUnavailable,
    ConnectionLost,
    UpstreamRejected,
}

impl MissingSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::NoCommittedParent => "no_committed_parent",
            Self::UnknownInSession => "unknown_in_session",
            Self::StatelessAdapter => "stateless_adapter",
            Self::StateUnavailable => "state_unavailable",
            Self::PinnedRouteUnavailable => "pinned_route_unavailable",
            Self::IdentityChanged => "identity_changed",
            Self::IdleSocketUnavailable => "idle_socket_unavailable",
            Self::ConnectionLost => "connection_lost",
            Self::UpstreamRejected => "upstream_rejected",
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum ParentLookup {
    Native(Uuid, Uuid),
    EmptyWarmup,
    Missing(MissingSource),
}

impl State {
    fn resolve_parent(&self, response_id: &str) -> ParentLookup {
        if let Some(native) = &self.idle
            && native.responses.contains(response_id)
        {
            return ParentLookup::Native(native.identity.account, native.identity.route);
        }
        if self.empty_warmups.contains(response_id) {
            return ParentLookup::EmptyWarmup;
        }
        if self.stateless_responses.contains(response_id) {
            return ParentLookup::Missing(MissingSource::StatelessAdapter);
        }
        if self.idle.is_some()
            || !self.empty_warmups.is_empty()
            || !self.stateless_responses.is_empty()
        {
            ParentLookup::Missing(MissingSource::UnknownInSession)
        } else {
            ParentLookup::Missing(MissingSource::NoCommittedParent)
        }
    }
}

enum Pending {
    Native(Box<Native>),
    EmptyWarmup(String),
    Stateless(String),
}

struct Native {
    socket: Socket,
    identity: Identity,
    responses: HashSet<String>,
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
    pending: Arc<Mutex<Option<Pending>>>,
    failure: Arc<OnceLock<(u16, &'static str)>>,
    downstream: tokio::sync::watch::Receiver<()>,
    native: Arc<Mutex<Option<Binding>>>,
    pin: Option<(Uuid, Uuid)>,
    warmup: bool,
    pub(in crate::api) official_codex: bool,
}

#[derive(Clone)]
pub(in crate::api) struct Binding {
    pub(in crate::api) control: Option<Arc<WebSocketControl>>,
    pub(in crate::api) sender: tokio::sync::mpsc::UnboundedSender<Command>,
}

pub(in crate::api) struct Command {
    pub(in crate::api) payload: bytes::Bytes,
    pub(in crate::api) tracked: Option<String>,
    pub(in crate::api) _memory: Option<Arc<crate::gateway_body::memory::ProxyMemoryReservation>>,
}

type Writer = SplitSink<Socket, Message>;

enum ControlWrite {
    Ready(Writer),
    Sending(BoxFuture<'static, std::io::Result<Writer>>),
}

impl ControlWrite {
    fn start(mut writer: Writer, command: Command) -> Self {
        Self::Sending(Box::pin(async move {
            let _permit = command._memory;
            upstream::send(&mut writer, command.payload)
                .await
                .map_err(std::io::Error::other)?;
            Ok(writer)
        }))
    }

    async fn finish(&mut self) -> std::io::Result<Writer> {
        match self {
            Self::Sending(write) => write.await,
            Self::Ready(_) => std::future::pending().await,
        }
    }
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
        official_codex: bool,
    ) -> Result<Turn, &'static str> {
        crate::api::new_api_transport::detach_checkpoint_parent(request);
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
            let state = self.state.lock().map_err(|_| {
                tracing::warn!(
                    request_id = %crate::api::proxy_diagnostics::Context::current().request_id,
                    stage = "websocket_parent_resolution",
                    missing_source = MissingSource::StateUnavailable.as_str(),
                    "WebSocket parent response unavailable"
                );
                MISSING
            })?;
            match state.resolve_parent(id) {
                ParentLookup::Native(account, route) => Some((account, route)),
                ParentLookup::EmptyWarmup => {
                    // An empty local prewarm contributed no history to this input.
                    object.remove("previous_response_id");
                    previous = None;
                    None
                }
                ParentLookup::Missing(source) => {
                    tracing::warn!(
                        request_id = %crate::api::proxy_diagnostics::Context::current().request_id,
                        stage = "websocket_parent_resolution",
                        missing_source = source.as_str(),
                        "WebSocket parent response unavailable"
                    );
                    return Err(MISSING);
                }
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

#[cfg(test)]
#[test]
fn self_contained_checkpoint_replaces_only_its_own_previous_response() {
    let session = Session::default();
    let (_, downstream) = tokio::sync::watch::channel(());
    let checkpoint =
        crate::api::kimi_transport::responses::compaction_item("cmp_resp_test", "earlier history");
    let mut request = serde_json::json!({"type":"response.create","input":[checkpoint],"previous_response_id":"resp_test"});
    let mut unrelated = request.clone();
    unrelated["previous_response_id"] = serde_json::json!("other");
    assert!(
        session
            .prepare(&mut unrelated, downstream.clone(), true)
            .is_err()
    );
    session.prepare(&mut request, downstream, true).unwrap();
    assert!(request.get("previous_response_id").is_none());
}

#[cfg(test)]
#[test]
fn parent_state_keeps_every_empty_warmup_and_classifies_missing_sources() {
    let mut state = State::default();
    assert_eq!(
        state.resolve_parent("resp_missing"),
        ParentLookup::Missing(MissingSource::NoCommittedParent)
    );

    state
        .empty_warmups
        .extend(["resp_warm_a".into(), "resp_warm_b".into()]);
    assert_eq!(
        state.resolve_parent("resp_warm_a"),
        ParentLookup::EmptyWarmup
    );
    assert_eq!(
        state.resolve_parent("resp_warm_b"),
        ParentLookup::EmptyWarmup
    );
    assert_eq!(
        state.resolve_parent("resp_missing"),
        ParentLookup::Missing(MissingSource::UnknownInSession)
    );

    state.stateless_responses.insert("resp_http".into());
    assert_eq!(
        state.resolve_parent("resp_http"),
        ParentLookup::Missing(MissingSource::StatelessAdapter)
    );
    assert_eq!(
        State::default().resolve_parent("resp_warm_a"),
        ParentLookup::Missing(MissingSource::NoCommittedParent)
    );
}

impl Turn {
    pub(in crate::api) fn binding(&self) -> Option<Binding> {
        self.native.lock().ok()?.clone()
    }

    // The completion may win the race with its acknowledgement. Consume the
    // outstanding control reply before reusing this socket for another turn.
    pub(in crate::api) async fn finish_control(&self, id: &str, rule: &WebSocketControl) -> bool {
        let Some(Pending::Native(mut native)) = self.pending.lock().ok().and_then(|mut p| p.take())
        else {
            return false;
        };
        if !native.responses.contains(id) {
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
                        "upstream websocket late control acknowledgement unavailable"
                    );
                    return false;
                }
            };
            if rule.acknowledgement(&reply) != Some(true) || reply["response_id"] != id {
                tracing::warn!(
                    rejected = rule.acknowledgement(&reply) == Some(false),
                    mismatched_id = reply["response_id"] != id,
                    invalid_websocket_message =
                        reply["error"]["code"] == "invalid_websocket_message",
                    "upstream websocket late control acknowledgement rejected"
                );
                return false;
            }
            native.awaiting_ack = false;
        }
        if let Ok(mut pending) = self.pending.lock() {
            *pending = Some(Pending::Native(native));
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

    pub(in crate::api) fn commit(&self) -> Option<(String, Arc<WebSocketControl>)> {
        if let Ok(mut pending) = self.pending.lock()
            && let Ok(mut state) = self.session.state.lock()
        {
            match pending.take() {
                Some(Pending::Native(native)) => {
                    let response = native.response.clone();
                    let rule = native
                        .identity
                        .protocol
                        .as_ref()
                        .and_then(|protocol| protocol.control.clone());
                    state.idle = Some(native);
                    return rule.map(|rule| (response, rule));
                }
                Some(Pending::EmptyWarmup(response)) => {
                    state.empty_warmups.insert(response);
                }
                Some(Pending::Stateless(response)) => {
                    state.stateless_responses.insert(response);
                }
                None => {}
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
                tracing::warn!(
                    request_id = %crate::api::proxy_diagnostics::Context::current().request_id,
                    stage = "websocket_parent_resolution",
                    missing_source = MissingSource::PinnedRouteUnavailable.as_str(),
                    "WebSocket parent response unavailable"
                );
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
            *pending = Some(Pending::EmptyWarmup(id.clone()));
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
        let terminal = matches!(
            value.get("type").and_then(Value::as_str),
            Some(
                "response.completed"
                    | "response.failed"
                    | "response.incomplete"
                    | "error"
                    | "response.error"
            )
        );
        if terminal
            && value["type"] == "response.completed"
            && let Some(id) = value
                .pointer("/response/id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            && self.native.lock().is_ok_and(|native| native.is_none())
            && let Ok(mut pending) = self.pending.lock()
            && pending.is_none()
        {
            *pending = Some(Pending::Stateless(id.to_owned()));
        }
        terminal
    }

    pub(in crate::api) async fn execute(
        &self,
        handshake: upstream::Connect<'_>,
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
        let idle = self
            .session
            .state
            .lock()
            .map_err(|_| {
                tracing::warn!(
                    request_id = %handshake.request_id,
                    stage = "websocket_parent_resolution",
                    missing_source = MissingSource::StateUnavailable.as_str(),
                    "WebSocket parent response unavailable"
                );
                MISSING
            })?
            .idle
            .take();
        let mut downstream = self.downstream.clone();
        let mut response_history = HashSet::new();
        let reusable = match idle {
            Some(mut idle)
                if idle.identity == identity
                    && self
                        .previous
                        .as_ref()
                        .is_none_or(|id| idle.responses.contains(id)) =>
            {
                response_history = idle.responses;
                let ready = tokio::select! {
                    biased;
                    _ = downstream.changed() => return Err("downstream_disconnected"),
                    ready = upstream::reusable(&mut idle.socket) => ready,
                };
                if !ready {
                    tracing::warn!(
                        request_id = %handshake.request_id,
                        continuation = self.previous.is_some(),
                        missing_source = self
                            .previous
                            .is_some()
                            .then_some(MissingSource::IdleSocketUnavailable.as_str()),
                        "discarding unavailable idle websocket before create"
                    );
                    if self.previous.is_some() {
                        let _ = self.failure.set((400, MISSING));
                        return Err(MISSING);
                    }
                    response_history.clear();
                }
                ready.then_some(idle.socket)
            }
            Some(old) if self.previous.is_some() => {
                let old = &old.identity;
                let response_known = self
                    .previous
                    .as_ref()
                    .is_some_and(|id| old.responses.contains(id));
                let source = if old != &identity {
                    MissingSource::IdentityChanged
                } else {
                    MissingSource::UnknownInSession
                };
                tracing::warn!(
                    request_id = %handshake.request_id,
                    stage = "websocket_continuation",
                    missing_source = source.as_str(),
                    socket_present = true,
                    account_changed = old.account != identity.account,
                    route_changed = old.route != identity.route,
                    credential_changed = old.credential != identity.credential,
                    transport_changed = old.transport != identity.transport,
                    session_changed = old.session != identity.session,
                    model_changed = old.model != identity.model,
                    protocol_changed = old.protocol != identity.protocol,
                    response_known,
                    "WebSocket continuation requires a fresh request"
                );
                let _ = self.failure.set((400, MISSING));
                return Err(MISSING);
            }
            _ => None,
        };
        let mut socket = match reusable {
            Some(socket) => socket,
            // A delta cannot reconstruct the state of a lost native session.
            None if self.previous.is_some() => {
                tracing::warn!(
                    request_id = %handshake.request_id,
                    stage = "websocket_continuation",
                    missing_source = MissingSource::ConnectionLost.as_str(),
                    "WebSocket continuation has no reusable native connection"
                );
                let _ = self.failure.set((400, MISSING));
                return Err(MISSING);
            }
            None => {
                request.headers_mut().insert(
                    "openai-beta",
                    session.protocol.map_or_else(
                        || http::HeaderValue::from_static("responses_websockets=2026-02-06"),
                        |rule| rule.beta.clone(),
                    ),
                );
                let result = tokio::select! {
                    biased;
                    _ = downstream.changed() => return Err("downstream_disconnected"),
                    result = upstream::connect(handshake, request) => result?,
                };
                match result {
                    upstream::Handshake::Connected(socket) => *socket,
                    upstream::Handshake::Rejected(response) => return Ok(response),
                }
            }
        };
        upstream::send(&mut socket, body.clone()).await?;
        // Every opaque frame owns its ingress permit. A mapped command without
        // a permit is restricted to one compact command per delivered response.
        let (sender, controls) = tokio::sync::mpsc::unbounded_channel::<Command>();
        *self.native.lock().map_err(|_| MISSING)? = Some(Binding {
            sender,
            control: identity.protocol.as_ref().and_then(|p| p.control.clone()),
        });
        let turn = self.clone();
        let (writer, reader) = socket.split();
        let stream = futures_util::stream::try_unfold(
            Some((
                reader,
                ControlWrite::Ready(writer),
                identity,
                turn,
                controls,
                response_history,
                None::<String>,
                false,
            )),
            |state| async move {
                let Some((
                    mut reader,
                    mut writer,
                    identity,
                    mut turn,
                    mut controls,
                    mut response_history,
                    mut awaiting,
                    mut rejected,
                )) = state
                else {
                    return Ok::<_, std::io::Error>(None);
                };
                // The archive owns a separate drain task, so dropping just
                // the delivery body cannot interrupt a silent generation.
                let event = loop {
                    tokio::select! {
                        biased;
                        _ = turn.downstream.changed() => return Err(std::io::Error::other("downstream_disconnected")),
                        sent = writer.finish() => writer = ControlWrite::Ready(sent?),
                        event = upstream::read(&mut reader) => break event?,
                        Some(mut command) = controls.recv(), if matches!(writer, ControlWrite::Ready(_)) => {
                            let ControlWrite::Ready(sink) = writer else { unreachable!() };
                            if command.tracked.is_some() { awaiting = command.tracked.take(); }
                            writer = ControlWrite::start(sink, command);
                        }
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
                        control_pending = awaiting.is_some(),
                        "upstream responses websocket error"
                    );
                }
                if let Some(accepted) = identity
                    .protocol
                    .as_ref()
                    .and_then(|plan| plan.control.as_ref())
                    .and_then(|rule| rule.acknowledgement(&event))
                {
                    if awaiting.is_none() || event["response_id"].as_str() != awaiting.as_deref() {
                        return Err(std::io::Error::other("unexpected_control_ack"));
                    }
                    awaiting = None;
                    rejected = !accepted;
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
                    tracing::warn!(
                        request_id = %crate::api::proxy_diagnostics::Context::current().request_id,
                        stage = "websocket_continuation",
                        missing_source = MissingSource::UpstreamRejected.as_str(),
                        "upstream rejected WebSocket continuation parent"
                    );
                    let _ = turn.failure.set((400, MISSING));
                }
                let next = if turn.observe(&event) {
                    // Never reuse a connection with a partially flushed frame.
                    // Dropping its pending write cannot delay terminal delivery.
                    if !rejected
                        && event["type"] == "response.completed"
                        && let ControlWrite::Ready(writer) = writer
                        && let Ok(socket) = writer.reunite(reader)
                        && let Some(id) = event
                            .pointer("/response/id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                        && let Ok(mut idle) = turn.pending.lock()
                    {
                        response_history.insert(id.to_owned());
                        *idle = Some(Pending::Native(Box::new(Native {
                            socket,
                            identity,
                            responses: response_history,
                            response: id.to_owned(),
                            awaiting_ack: awaiting.is_some(),
                        })));
                    }
                    None
                } else {
                    Some((
                        reader,
                        writer,
                        identity,
                        turn,
                        controls,
                        response_history,
                        awaiting,
                        rejected,
                    ))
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
