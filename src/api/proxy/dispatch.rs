//! A single HTTP send using the caller's client, method, body and deadlines.
use super::IndependentProbeTarget;
use super::routing::codex::{egress, send_diagnostics::BodyConsumption};
use super::upstream_response::UpstreamResponse;
use crate::{
    AppState,
    api::proxy_diagnostics,
    db::egress::SelectedEgress,
    metrics::ActivityGuard,
    provider::{ResolvedUpstream, UpstreamCredential},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) fn selected_egress(credential: &UpstreamCredential) -> Option<SelectedEgress> {
    let proxy_url = credential.proxy().map(|value| value.0);
    let mut selected = SelectedEgress::capture(proxy_url).ok()?;
    if proxy_url.is_none() {
        selected.kind = "direct".into();
    }
    Some(selected)
}

pub(in crate::api) struct HttpAttempt<'a> {
    state: &'a AppState,
    route: &'a ResolvedUpstream,
    operation: &'static str,
    started: Instant,
    activity: ActivityGuard,
    client: reqwest::Client,
    request: Result<reqwest::Request, reqwest::Error>,
    proxy: Option<ProxyObservation>,
}

struct ProxyObservation {
    request_id: Uuid,
    outbound_attempt: usize,
    selected: Option<SelectedEgress>,
}

pub(in crate::api) struct Outcome {
    pub(in crate::api) activity: ActivityGuard,
    pub(in crate::api) result: Result<HttpResponse, reqwest::Error>,
    pub(super) elapsed: Duration,
    pub(super) dispatched: bool,
}

pub(in crate::api) struct HttpResponse {
    pub(in crate::api) raw: reqwest::Response,
    recorder: Option<egress::AttemptRecorder>,
}

impl HttpResponse {
    // Admission needs the original response URL before the body is wrapped.
    pub(super) fn into_observed(self) -> (UpstreamResponse, Option<egress::FinalSelection>) {
        egress::observe_response(self.raw.into(), self.recorder)
    }
}

impl<'a> HttpAttempt<'a> {
    pub(in crate::api) fn new(
        state: &'a AppState,
        route: &'a ResolvedUpstream,
        operation: &'static str,
        request: reqwest::RequestBuilder,
        started: Option<Instant>,
    ) -> Self {
        let activity = state.metrics.active_upstream(&route.driver, operation);
        let started = started.unwrap_or_else(Instant::now);
        let (client, request) = request.build_split();
        Self {
            state,
            route,
            operation,
            started,
            activity,
            client,
            request,
            proxy: None,
        }
    }

    pub(super) fn track_proxy(
        mut self,
        request_id: Uuid,
        outbound_attempt: usize,
        selected: Option<SelectedEgress>,
    ) -> Self {
        self.proxy = Some(ProxyObservation {
            request_id,
            outbound_attempt,
            selected,
        });
        self
    }

    pub(super) fn headers(&self) -> Option<&http::HeaderMap> {
        self.request.as_ref().ok().map(reqwest::Request::headers)
    }

    pub(in crate::api) async fn execute_once(self) -> Outcome {
        let dispatched = self.request.is_ok();
        let result = match self.request {
            Err(error) => Err(error),
            Ok(mut request) => {
                let mut recorder = None;
                let observation = self.proxy.map(|proxy| {
                    let body = BodyConsumption::default();
                    body.attach(&mut request);
                    recorder = egress::AttemptRecorder::begin_http(
                        self.state,
                        self.route,
                        proxy.request_id,
                        proxy.outbound_attempt,
                        proxy.selected,
                        body,
                    );
                    IndependentProbeTarget::dispatched(self.route);
                    proxy_diagnostics::UpstreamSend::start(
                        proxy_diagnostics::Context::for_request(proxy.request_id),
                        proxy.outbound_attempt,
                        1,
                    )
                });
                self.client.execute(request).await.map(|raw| {
                    if let Some(observation) = observation {
                        observation.headers_available(raw.status().as_u16());
                        IndependentProbeTarget::response(raw.status());
                    }
                    HttpResponse { raw, recorder }
                })
            }
        };
        let elapsed = self.started.elapsed();
        self.state.metrics.observe_upstream(
            &self.route.driver,
            self.operation,
            result.as_ref().ok().map(|response| response.raw.status()),
            elapsed,
        );
        Outcome {
            activity: self.activity,
            result,
            elapsed,
            dispatched,
        }
    }
}
