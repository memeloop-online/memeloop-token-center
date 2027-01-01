//! Codex v2 continuation state is per downstream connection.
use crate::api::responses_ws::replay::Replay;
use crate::{
    api::responses_ws::upstream::{self, Socket},
    plugin::provider_forward::{ForwardRequest, WebSocketControl, WebSocketPlan},
    provider::ResolvedUpstream,
};
use futures_util::{StreamExt, future::BoxFuture, stream::SplitSink};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Default)]
pub(in crate::api) struct DeliveredOutput {
    done: std::collections::BTreeMap<usize, Value>,
    required: usize,
}

impl DeliveredOutput {
    // Called only after the corresponding event was sent downstream.
    pub(in crate::api) fn observe(&mut self, event: &mut Value) -> Option<()> {
        let done = event["type"] == "response.output_item.done";
        if done
            || event["type"] == "response.output_item.added"
            || event.get("output_index").is_some()
        {
            let index = usize::try_from(event["output_index"].as_u64()?).ok()?;
            if index >= super::MAX_OUTPUT_ITEMS {
                return None;
            }
            self.required = self.required.max(index + 1);
            if done {
                let item = event.get_mut("item")?.take();
                if !item.is_object() || self.done.insert(index, item).is_some() {
                    return None;
                }
            }
        }
        Some(())
    }

    pub(in crate::api) fn finish(self, response: &mut Value) -> Option<Value> {
        super::restore_completed_output(
            response,
            self.done,
            super::CompletedOutputCoverage::ObservedSubset,
        )
        .ok()?;
        let output = response["output"].as_array()?;
        if output.len() < self.required || output.iter().any(|item| !item.is_object()) {
            return None;
        }
        Some(response["output"].take())
    }
}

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
    idle: Option<Box<Native<upstream::Idle>>>,
    // A stateless commit may preserve an older native socket for branching.
    latest_native: bool,
    empty_warmup: Option<String>,
    stateless: Option<Stateless>,
}

struct Stateless {
    response: String,
    source: MissingSource,
    replay: Option<Replay>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MissingSource {
    NoCommittedParent,
    NativeParentMismatch,
    UnknownInSession,
    StatelessAdapter,
    HistoryWarmup,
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
            Self::NativeParentMismatch => "native_parent_mismatch",
            Self::UnknownInSession => "unknown_in_session",
            Self::StatelessAdapter => "stateless_adapter",
            Self::HistoryWarmup => "history_warmup",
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
            && native.response == response_id
        {
            return ParentLookup::Native(native.identity.account, native.identity.route);
        }
        if self.empty_warmup.as_deref() == Some(response_id) {
            return ParentLookup::EmptyWarmup;
        }
        if let Some(stateless) = &self.stateless
            && stateless.response == response_id
        {
            return ParentLookup::Missing(stateless.source);
        }
        if self.idle.is_some() {
            ParentLookup::Missing(MissingSource::NativeParentMismatch)
        } else if self.empty_warmup.is_some() || self.stateless.is_some() {
            ParentLookup::Missing(MissingSource::UnknownInSession)
        } else {
            ParentLookup::Missing(MissingSource::NoCommittedParent)
        }
    }
}

enum Pending {
    Native(Box<Native>),
    EmptyWarmup(String),
    Stateless {
        response: String,
        source: MissingSource,
    },
}

struct Native<S = Socket> {
    socket: S,
    identity: Identity,
    response: String,
    created_at: Instant,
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
    pub(in crate::api) confirmed_interrupt: Arc<OnceLock<()>>,
    pub(in crate::api) downstream_written: Arc<OnceLock<()>>,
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

fn socket_expired(created_at: Instant, now: Instant, max_age: Option<Duration>) -> bool {
    max_age.is_some_and(|max_age| now.saturating_duration_since(created_at) >= max_age)
}

fn warn_missing_parent(request_id: Uuid, stage: &'static str, source: MissingSource) {
    tracing::warn!(
        %request_id,
        stage,
        missing_source = source.as_str(),
        "WebSocket parent response unavailable"
    );
}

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
    pub(in crate::api) async fn idle_disconnected(&self) {
        let signal = self.state.lock().ok().and_then(|state| {
            state
                .idle
                .as_ref()
                .filter(|_| state.latest_native)
                .map(|idle| idle.socket.disconnected.clone())
        });
        match signal {
            Some(signal) => signal.notified().await,
            None => std::future::pending().await,
        }
    }

    pub(in crate::api) fn prepare(
        &self,
        request: &mut Value,
        downstream: tokio::sync::watch::Receiver<()>,
        official_codex: bool,
    ) -> Result<(Turn, Option<Replay>), &'static str> {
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
        let mut replay = None;
        let pin = if let Some(id) = &previous {
            let state = self.state.lock().map_err(|_| {
                warn_missing_parent(
                    crate::api::proxy_diagnostics::Context::current().request_id,
                    "websocket_parent_resolution",
                    MissingSource::StateUnavailable,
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
                    if let Some(parent) = state
                        .stateless
                        .as_ref()
                        .filter(|s| s.response == *id)
                        .and_then(|s| s.replay.as_ref())
                        && object.get("model").and_then(Value::as_str)
                            == Some(parent.model.as_str())
                    {
                        replay = Some(parent.clone());
                        object.remove("previous_response_id");
                        previous = None;
                        None
                    } else {
                        warn_missing_parent(
                            crate::api::proxy_diagnostics::Context::current().request_id,
                            "websocket_parent_resolution",
                            source,
                        );
                        return Err(MISSING);
                    }
                }
            }
        } else {
            None
        };
        object.insert("stream".into(), Value::Bool(true));
        Ok((
            Turn {
                session: self.clone(),
                previous,
                pending: Arc::default(),
                failure: Arc::default(),
                confirmed_interrupt: Arc::default(),
                downstream_written: Arc::default(),
                downstream,
                native: Arc::default(),
                pin,
                warmup,
                official_codex,
            },
            replay,
        ))
    }
}

#[cfg(test)]
#[test]
fn self_contained_checkpoint_replaces_only_its_own_previous_response() {
    let session = Session::default();
    let (_, downstream) = tokio::sync::watch::channel(());
    let checkpoint = crate::api::responses_via_chat::responses::compaction_item(
        "cmp_resp_test",
        "earlier history",
    );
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
fn websocket_replay_restores_only_complete_delivered_output() {
    use serde_json::json;
    let message = json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]});
    let tool = json!({"type":"function_call","call_id":"c","name":"f","arguments":"{}"});
    let done = |index: usize, item: &Value| json!({"type":"response.output_item.done","output_index":index,"item":item});
    let expected = json!([message, tool]);
    for output in [json!([]), expected.clone()] {
        let mut delivered = DeliveredOutput::default();
        delivered.observe(&mut done(1, &tool)).unwrap();
        delivered.observe(&mut done(0, &message)).unwrap();
        assert_eq!(
            delivered.finish(&mut json!({"output":output})),
            Some(expected.clone())
        );
    }
    let mut gap = DeliveredOutput::default();
    gap.observe(&mut done(1, &tool)).unwrap();
    assert!(gap.finish(&mut json!({"output":[]})).is_none());
    let mut partial = DeliveredOutput::default();
    partial.observe(&mut done(0, &message)).unwrap();
    partial
        .observe(&mut json!({"type":"response.output_item.added","output_index":1}))
        .unwrap();
    assert!(partial.finish(&mut json!({"output":[]})).is_none());
    let mut conflict = DeliveredOutput::default();
    conflict.observe(&mut done(0, &message)).unwrap();
    assert!(conflict.finish(&mut json!({"output":[tool]})).is_none());
    let mut duplicate = DeliveredOutput::default();
    duplicate.observe(&mut done(0, &message)).unwrap();
    assert!(duplicate.observe(&mut done(0, &tool)).is_none());
}

#[cfg(test)]
#[tokio::test]
async fn websocket_stateless_replay_measures_wire_and_rebuilt_bytes() {
    use crate::{api::responses_ws::replay, gateway_body::memory::ProxyMemoryBudget};
    use serde_json::json;
    let budget = Arc::new(ProxyMemoryBudget::gateway(8 << 20));
    let session = Session::default();
    let (_tx, rx) = tokio::sync::watch::channel(());
    let mut first = json!({"type":"response.create","model":"m","input":"x".repeat(65536),"instructions":"old"});
    let (turn, _) = session.prepare(&mut first, rx.clone(), false).unwrap();
    let input = replay::input(
        serde_json::to_vec(&first).unwrap().into(),
        budget.reservation(),
    );
    let output = json!([{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}]);
    assert!(
        turn.observe(&json!({"type":"response.completed","response":{"id":"r","output":output}}))
    );
    let frame = json!({"type":"response.create","model":"m","previous_response_id":"r","instructions":"new",
        "input":[{"type":"function_call_output","call_id":"c","output":"ok"}]}).to_string();
    let mut request: Value = serde_json::from_str(&frame).unwrap();
    assert!(session.prepare(&mut request, rx.clone(), false).is_err());
    turn.commit(Some(Replay::new(
        "m".into(),
        input,
        output.clone(),
        budget.reservation(),
    )));
    let mut wrong: Value = serde_json::from_str(&frame).unwrap();
    wrong["model"] = "other".into();
    assert!(session.prepare(&mut wrong, rx.clone(), false).is_err());
    let mut request: Value = serde_json::from_str(&frame).unwrap();
    let (_, parent) = session.prepare(&mut request, rx, false).unwrap();
    let parent = parent.unwrap();
    assert!(
        parent
            .clone()
            .merge(&mut request, budget.reservation(), budget.reservation(), 32)
            .await
            .is_none()
    );
    parent
        .merge(
            &mut request,
            budget.reservation(),
            budget.reservation(),
            budget.snapshot().1,
        )
        .await
        .unwrap();
    let rebuilt = serde_json::to_vec(&request).unwrap().len();
    eprintln!(
        "ws_frame_bytes={} rebuilt_request_bytes={rebuilt}",
        frame.len()
    );
    assert!(rebuilt > frame.len() + 65536);
    assert_eq!(request["instructions"], "new");
    assert!(request.get("previous_response_id").is_none());
    assert_eq!(request["input"][1], output[0]);
    assert_eq!(request["input"][2]["type"], "function_call_output");
}

#[cfg(test)]
#[test]
fn parent_state_keeps_one_recent_value_per_non_native_source() {
    let mut state = State::default();
    assert_eq!(
        state.resolve_parent("resp_missing"),
        ParentLookup::Missing(MissingSource::NoCommittedParent)
    );

    state.empty_warmup = Some("resp_warm_a".into());
    assert_eq!(
        state.resolve_parent("resp_warm_a"),
        ParentLookup::EmptyWarmup
    );

    state.empty_warmup = Some("resp_warm_b".into());
    assert_eq!(
        state.resolve_parent("resp_warm_b"),
        ParentLookup::EmptyWarmup
    );
    assert_eq!(
        state.resolve_parent("resp_warm_a"),
        ParentLookup::Missing(MissingSource::UnknownInSession)
    );

    state.stateless = Some(Stateless {
        response: "resp_http".into(),
        replay: None,
        source: MissingSource::StatelessAdapter,
    });
    assert_eq!(
        state.resolve_parent("resp_http"),
        ParentLookup::Missing(MissingSource::StatelessAdapter)
    );
    state.stateless = Some(Stateless {
        response: "resp_history_warmup".into(),
        replay: None,
        source: MissingSource::HistoryWarmup,
    });
    assert_eq!(
        state.resolve_parent("resp_http"),
        ParentLookup::Missing(MissingSource::UnknownInSession)
    );
    assert_eq!(
        state.resolve_parent("resp_history_warmup"),
        ParentLookup::Missing(MissingSource::HistoryWarmup)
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

    pub(in crate::api) fn needs_replay(&self) -> bool {
        self.pin.is_none() && self.native.lock().is_ok_and(|n| n.is_none())
    }

    pub(in crate::api) fn commit(
        &self,
        replay: Option<Replay>,
    ) -> Option<(String, Arc<WebSocketControl>)> {
        if let Ok(mut pending) = self.pending.lock()
            && let Ok(mut state) = self.session.state.lock()
        {
            match pending.take() {
                Some(Pending::Native(native)) => {
                    state.latest_native = true;
                    let response = native.response.clone();
                    let rule = native
                        .identity
                        .protocol
                        .as_ref()
                        .and_then(|protocol| protocol.control.clone());
                    state.idle = Some(Box::new(Native {
                        socket: upstream::Idle::start(native.socket),
                        identity: native.identity,
                        response: native.response,
                        created_at: native.created_at,
                        awaiting_ack: native.awaiting_ack,
                    }));
                    return rule.map(|rule| (response, rule));
                }
                Some(Pending::EmptyWarmup(response)) => {
                    state.latest_native = false;
                    state.empty_warmup = Some(response);
                }
                Some(Pending::Stateless { response, source }) => {
                    state.latest_native = false;
                    state.stateless = Some(Stateless {
                        response,
                        source,
                        replay,
                    });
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
                warn_missing_parent(
                    crate::api::proxy_diagnostics::Context::current().request_id,
                    "websocket_parent_resolution",
                    MissingSource::PinnedRouteUnavailable,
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
        if let Ok(mut pending) = self.pending.lock() {
            let empty_prefix = self.previous.is_none()
                && request
                    .get("input")
                    .is_none_or(|input| input.as_array().is_some_and(Vec::is_empty));
            *pending = Some(if empty_prefix {
                Pending::EmptyWarmup(id.clone())
            } else {
                Pending::Stateless {
                    response: id.clone(),
                    source: MissingSource::HistoryWarmup,
                }
            });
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
            *pending = Some(Pending::Stateless {
                response: id.to_owned(),
                source: MissingSource::StatelessAdapter,
            });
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
        let request_id = handshake.request_id;
        let identity = Identity {
            account: route.account_id,
            route: route.route_id,
            credential: route.credential_generation,
            transport,
            session: session.id.to_owned(),
            protocol: session.protocol.cloned(),
            model: route.upstream_model.clone(),
        };
        let max_connection_age = identity
            .protocol
            .as_ref()
            .and_then(|protocol| protocol.max_connection_age);
        let idle = self
            .session
            .state
            .lock()
            .map_err(|_| {
                warn_missing_parent(
                    handshake.request_id,
                    "websocket_parent_resolution",
                    MissingSource::StateUnavailable,
                );
                MISSING
            })?
            .idle
            .take();
        let mut downstream = self.downstream.clone();
        let reusable = match idle {
            Some(idle)
                if idle.identity == identity
                    && self.previous.as_ref().is_none_or(|id| id == &idle.response) =>
            {
                let expired = socket_expired(idle.created_at, Instant::now(), max_connection_age);
                // Check age only before reuse. A live turn keeps the socket it owns.
                let ready = if expired {
                    Err(upstream::IdleFailure::Expired)
                } else {
                    tokio::select! {
                        biased;
                        _ = downstream.changed() => return Err("downstream_disconnected"),
                        ready = idle.socket.resume() => ready,
                    }
                };
                if let Err(reason) = &ready {
                    tracing::warn!(
                        request_id = %handshake.request_id,
                        continuation = self.previous.is_some(),
                        expired,
                        idle_failure = ?reason,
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
                }
                ready.ok().map(|socket| (socket, idle.created_at))
            }
            Some(old) if self.previous.is_some() => {
                let old = &old.identity;
                let source = if old != &identity {
                    MissingSource::IdentityChanged
                } else {
                    MissingSource::NativeParentMismatch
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
                    "WebSocket continuation requires a fresh request"
                );
                let _ = self.failure.set((400, MISSING));
                return Err(MISSING);
            }
            _ => None,
        };
        let (mut socket, created_at) = match reusable {
            Some((socket, created_at)) => (socket, created_at),
            // A delta cannot reconstruct the state of a lost native session.
            None if self.previous.is_some() => {
                warn_missing_parent(
                    handshake.request_id,
                    "websocket_continuation",
                    MissingSource::ConnectionLost,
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
                    upstream::Handshake::Connected(socket) => (*socket, Instant::now()),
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
                created_at,
                None::<String>,
                None::<String>,
                false,
                false,
            )),
            move |state| async move {
                let Some((
                    mut reader,
                    mut writer,
                    identity,
                    mut turn,
                    mut controls,
                    created_at,
                    mut awaiting,
                    mut accepted_interrupt,
                    mut rejected,
                    read_event,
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
                        event = upstream::read(&mut reader) => break event.map_err(|cause| {
                            tracing::warn!(
                                %request_id,
                                cause,
                                stage = if awaiting.is_some() {
                                    "control_pending"
                                } else if read_event {
                                    "subsequent_frame"
                                } else {
                                    "first_frame"
                                },
                                downstream_written = turn.downstream_written.get().is_some(),
                                "upstream websocket frame read failed"
                            );
                            std::io::Error::other("websocket_stream_interrupted")
                        })?,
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
                if let Some((accepted, interrupt)) = identity
                    .protocol
                    .as_ref()
                    .and_then(|plan| plan.control.as_ref())
                    .and_then(|rule| {
                        rule.acknowledgement(&event)
                            .map(|accepted| (accepted, rule.request == "response.interrupt"))
                    })
                {
                    if awaiting.is_none() || event["response_id"].as_str() != awaiting.as_deref() {
                        return Err(std::io::Error::other("unexpected_control_ack"));
                    }
                    let tracked = awaiting.take();
                    if accepted && interrupt {
                        accepted_interrupt = tracked;
                    }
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
                    warn_missing_parent(
                        crate::api::proxy_diagnostics::Context::current().request_id,
                        "websocket_continuation",
                        MissingSource::UpstreamRejected,
                    );
                    let _ = turn.failure.set((400, MISSING));
                }
                let next = if turn.observe(&event) {
                    // An ACK alone can race a normal completion. Only bind
                    // a provider-declared interruption to this exact command.
                    if !rejected
                        && let Some(id) = accepted_interrupt.as_deref()
                        && event["type"] == "response.incomplete"
                        && event.pointer("/response/id").and_then(Value::as_str) == Some(id)
                        && event.pointer("/response/status").and_then(Value::as_str)
                            == Some("incomplete")
                        && event
                            .pointer("/response/incomplete_details/reason")
                            .and_then(Value::as_str)
                            == Some("interrupted")
                    {
                        let _ = turn.confirmed_interrupt.set(());
                    }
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
                        *idle = Some(Pending::Native(Box::new(Native {
                            socket,
                            identity,
                            response: id.to_owned(),
                            created_at,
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
                        created_at,
                        awaiting,
                        accepted_interrupt,
                        rejected,
                        true,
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

#[cfg(test)]
impl Session {
    pub(in crate::api) fn idle_created_at(&self) -> Option<Instant> {
        self.state
            .lock()
            .ok()?
            .idle
            .as_ref()
            .map(|idle| idle.created_at)
    }

    pub(in crate::api) fn rewind_idle_created_at(&self, age: Duration) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        let Some(idle) = state.idle.as_mut() else {
            return false;
        };
        let Some(created_at) = idle.created_at.checked_sub(age) else {
            return false;
        };
        idle.created_at = created_at;
        true
    }
}
