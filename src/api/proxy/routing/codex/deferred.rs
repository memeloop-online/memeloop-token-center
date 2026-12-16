//! Single-route HTTP streams return their headers before the first body event.
//! Only the live delivery owner may turn that event into another POST.
use super::*;
use futures_util::stream;

#[derive(Default)]
struct FinalUnlessDiscarded(Option<egress::FinalSelection>);

impl Drop for FinalUnlessDiscarded {
    fn drop(&mut self) {
        if let Some(selection) = self.0.take() {
            selection.select();
        }
    }
}

pub(in crate::api::proxy) struct DeferredReplay {
    route: PreparedProxyRoute,
    headers: HeaderMap,
    target_url: String,
    context: CodexAttemptContext,
    identity: crate::db::ArchiveSpoolIdentity,
    first: FinalUnlessDiscarded,
    _memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
}

impl DeferredReplay {
    pub(super) fn new(
        state: &AppState,
        headers: &HeaderMap,
        route: &PreparedProxyRoute,
        target_url: String,
        context: CodexAttemptContext,
    ) -> Option<Box<Self>> {
        // The dispatch workspace is retired at headers. Charge the shared
        // wire bytes until the first event; never retain the ingress tree.
        let memory = state
            .proxy_memory_budget
            .temporary(route.forwarded_body.len())
            .ok()?;
        Some(Box::new(Self {
            route: PreparedProxyRoute {
                request_workspace: None,
                inspect_stream_rejection: false,
                route: route.route.clone(),
                forwarded_body: route.forwarded_body.clone(),
                component_input_bytes: 0,
                upstream_stream: true,
                codex: route.codex.clone(),
                component_request: None,
                responses_chat: None,
                upstream_path: route.upstream_path,
                wait_for_compaction: route.wait_for_compaction,
                compact_v2_bridge: false,
                wrap_compact_as_sse: false,
                responses_anthropic: None,
            },
            headers: codex_transport::replay_headers(headers),
            first: FinalUnlessDiscarded::default(),
            target_url,
            context,
            identity: RESPONSE_ARCHIVE_IDENTITY.try_with(|id| *id).ok()?,
            _memory: memory,
        }))
    }

    pub(in crate::api::proxy) fn hold_selection(
        &mut self,
        selection: Option<egress::FinalSelection>,
    ) {
        self.first.0 = selection;
    }

    pub(in crate::api::proxy) async fn select(
        mut self: Box<Self>,
        response: UpstreamResponse,
        state: &AppState,
        mut recovery: PreExecutionRecovery,
        sender: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
        upstream_attempt: &mut UpstreamAttemptGuard,
    ) -> UpstreamResponse {
        let retry_at = match quota::parse_retry_after(response.headers(), unix_millis()) {
            quota::RetryAfter::Unusable => return response,
            quota::RetryAfter::Valid(at) => Some(at),
            quota::RetryAfter::Missing => None,
        };
        let (response, quota, replay) = quota::inspect_stream(
            response,
            self.context.transport_policy.sse_framing_limits,
            &state.proxy_memory_budget,
            Some(sender),
        )
        .await;
        if !replay || quota.is_some() || sender.is_closed() {
            return response;
        }
        #[cfg(test)]
        super::super::test_preexecution_wait(self.route.route.account_id).notify_one();
        let retry = tokio::select! {
            biased;
            _ = sender.closed() => false,
            retry = recovery.wait_and_claim(true, retry_at) => retry,
        };
        if !retry || sender.is_closed() {
            return response;
        }
        let mut context = self.context;
        let attempt = crate::archive::RawResponseAttempt {
            outbound_attempt: context.outbound_attempt,
            subattempt: 1,
            upstream_account_id: self.route.route.account_id,
            model_route_id: self.route.route.route_id,
            status_code: response.status().as_u16(),
        };
        self.first.0.take();
        let failed = |code: &'static str| UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: ::http::Version::HTTP_11,
            content_length: None,
            stream: Box::pin(stream::iter([Err(code)])),
        };
        drop(response.with_discarded_attempt_capture(state, self.identity, attempt));
        context.outbound_attempt = context.outbound_attempt.saturating_add(1);
        let plan = self.route.codex.as_ref().expect("native Codex route");
        let session =
            codex_transport::websocket::WireSession::resolve(&plan.session_id, None, false)
                .expect("HTTP session");
        let send = send_codex_attempt(
            state,
            &self.headers,
            &self.target_url,
            &self.route,
            session,
            context,
        );
        let result = tokio::select! {
            biased;
            _ = sender.closed() => return failed("downstream_disconnected"),
            result = send => result,
        };
        let Ok((response, _activity, selection)) = result else {
            return failed(upstream_response::UPSTREAM_STREAM_ERROR);
        };
        if let Some(selection) = selection {
            selection.select();
        }
        if !response.status().is_success() {
            let status = response.status();
            let (response, quota) = if matches!(
                status,
                StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
            ) {
                let observed = unix_millis();
                let (response, kind, evidence) = tokio::select! {
                    _ = sender.closed() => return failed("downstream_disconnected"),
                    result = super::super::classify_account_supplier_quota(state, &self.route.route, response) => result,
                };
                if status == StatusCode::TOO_MANY_REQUESTS || evidence.exhausted {
                    publish_supplier_quota(
                        state,
                        &self.route.route,
                        context.request_id,
                        observed,
                        evidence,
                    );
                }
                (response, Some(kind))
            } else {
                (response, None)
            };
            let terminal = super::super::outcome::classify_response_failure(status, quota).map_or(
                UpstreamAttemptTerminal::Inconclusive,
                |(kind, reason)| UpstreamAttemptTerminal::Failed {
                    kind,
                    reason,
                    failure_stage: "upstream_response",
                },
            );
            upstream_attempt.complete(terminal).await;
            return response;
        }
        let admission = codex_transport::admit_event_stream_response(
            response,
            context.transport_policy.sse_framing_limits,
        );
        match tokio::select! {
            _ = sender.closed() => return failed("downstream_disconnected"),
            result = admission => result,
        } {
            Ok(response) => response,
            Err(
                codex_transport::ResponseAdmissionError::Invalid(code)
                | codex_transport::ResponseAdmissionError::Ambiguous(code),
            ) => failed(code),
        }
    }
}
