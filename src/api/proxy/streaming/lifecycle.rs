use super::*;

/// All data needed after downstream delivery has ended. The delivery pump owns
/// the response body, while this typed boundary owns settlement and the two
/// route health guards.
pub(super) struct StreamingFinalizationInput<'a> {
    pub(super) output_timing: super::timing::OutputTiming,
    pub(super) state: &'a AppState,
    pub(super) status_code: i64,
    pub(super) protocol: Protocol,
    pub(super) is_codex_route: bool,
    pub(super) codex_retry: CodexRetryTerminalGuard,
    pub(super) upstream_attempt: UpstreamAttemptGuard,
    pub(super) request_id: Uuid,
    pub(super) reservation: crate::model::UsageReservation,
    pub(super) diagnostic_context: proxy_diagnostics::Context,
    pub(super) input_token_ceiling: i64,
    pub(super) output_token_ceiling: i64,
    pub(super) output_token_limit: Option<i64>,
    pub(super) requested_service_tier: Option<String>,
    pub(super) conversation: Option<ProxyConversation>,
    pub(super) memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    pub(super) lifecycle_deadline: tokio::time::Instant,
    pub(super) tenant_id: Uuid,
    pub(super) transport_error: Option<&'static str>,
    pub(super) delivered_billable: bool,
    pub(super) sse_summary: Option<ResponsesSseSummary>,
    pub(super) validated_compact: Option<crate::api::proxy::routing::ValidatedCompact>,
    pub(super) usage_capture: Vec<u8>,
    pub(super) stored_response: String,
    pub(super) routing_terminal_observed_at: Option<i64>,
    pub(super) routing_terminal_pre_published: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamingUpstreamEvidence {
    Succeeded,
    Inconclusive,
    InvalidResponse,
}

#[derive(Clone, Copy)]
pub(super) struct StreamingTerminalClassification {
    pub(super) status_code: i64,
    pub(super) error_code: Option<&'static str>,
    mapped_chat_incomplete: bool,
}

pub(super) fn classify_streaming_terminal(
    status_code: i64,
    protocol: Protocol,
    is_codex_route: bool,
    transport_error: Option<&'static str>,
    sse_summary: Option<&ResponsesSseSummary>,
) -> StreamingTerminalClassification {
    let mapped_chat_incomplete = is_codex_route
        && matches!(protocol, Protocol::OpenAiChat)
        && matches!(
            sse_summary.map(|summary| &summary.outcome),
            Some(ResponsesSseOutcome::TerminatedIncomplete)
        );
    let protocol_error = match sse_summary.map(|summary| &summary.outcome) {
        Some(ResponsesSseOutcome::Failed)
            if sse_summary.is_some_and(|summary| summary.supplier_rate_limited) =>
        {
            Some(crate::supplier_error::SafeReason::RateLimited.code())
        }
        Some(ResponsesSseOutcome::Failed) => Some(
            sse_summary
                .and_then(|summary| summary.supplier_reason)
                .map_or("upstream_failed_response", |reason| reason.code()),
        ),
        Some(ResponsesSseOutcome::Incomplete) => Some("upstream_incomplete_response"),
        Some(ResponsesSseOutcome::TerminatedIncomplete) if !mapped_chat_incomplete => {
            Some("upstream_incomplete_response")
        }
        Some(ResponsesSseOutcome::TerminatedIncomplete) => None,
        Some(ResponsesSseOutcome::Completed { .. }) | None => None,
    };
    let (status_code, error_code) = match transport_error {
        Some("downstream_disconnected") => (499, Some("client_cancelled")),
        Some("downstream_backpressure") => (504, Some("downstream_backpressure")),
        Some("delivery_state") => (500, Some("delivery_state")),
        Some(error) => (502, Some(error)),
        None => match protocol_error {
            Some(error) => (502, Some(error)),
            None => (status_code, None),
        },
    };
    StreamingTerminalClassification {
        status_code,
        error_code,
        mapped_chat_incomplete,
    }
}

fn streaming_upstream_evidence(
    terminal_result_failed: bool,
    transport_error: Option<&str>,
    sse_summary: Option<&ResponsesSseSummary>,
    error_code: Option<&str>,
) -> StreamingUpstreamEvidence {
    // A local boundary must not erase stronger semantic evidence observed on
    // an earlier event. Event-limit-derived invalidity is tracked separately
    // so the boundary alone remains request-scoped and inconclusive.
    if sse_summary.is_some_and(|summary| summary.independently_observed_protocol_invalid) {
        return StreamingUpstreamEvidence::InvalidResponse;
    }
    if sse_summary.is_some_and(|summary| summary.observed_protocol_invalid) {
        return transport_error.map_or(StreamingUpstreamEvidence::InvalidResponse, |error| {
            match super::super::buffered_upstream::upstream_error_health_terminal(error) {
                UpstreamAttemptTerminal::Inconclusive => StreamingUpstreamEvidence::Inconclusive,
                _ => StreamingUpstreamEvidence::InvalidResponse,
            }
        });
    }
    if transport_error.is_some_and(|error| {
        matches!(
            super::super::buffered_upstream::upstream_error_health_terminal(error),
            UpstreamAttemptTerminal::Inconclusive
        )
    }) {
        return StreamingUpstreamEvidence::Inconclusive;
    }
    if matches!(
        transport_error,
        Some(
            "upstream_stream"
                | "upstream_stream_read_error"
                | "upstream_http2_reset"
                | "upstream_http2_goaway"
                | "upstream_timeout"
                | "upstream_read_timeout"
                | "upstream_request_timeout"
                | "downstream_disconnected"
                | "downstream_backpressure"
                | "delivery_state"
        )
    ) {
        return StreamingUpstreamEvidence::Inconclusive;
    }
    if sse_summary.is_some_and(|summary| summary.protocol_invalid) {
        return StreamingUpstreamEvidence::InvalidResponse;
    }
    if matches!(
        sse_summary.map(|summary| &summary.outcome),
        Some(ResponsesSseOutcome::Failed)
    ) {
        return StreamingUpstreamEvidence::Inconclusive;
    }
    if matches!(
        sse_summary.map(|summary| &summary.outcome),
        Some(ResponsesSseOutcome::TerminatedIncomplete)
    ) && error_code.is_some()
    {
        return StreamingUpstreamEvidence::Inconclusive;
    }
    if error_code.is_some() {
        StreamingUpstreamEvidence::InvalidResponse
    } else if terminal_result_failed {
        StreamingUpstreamEvidence::Inconclusive
    } else {
        StreamingUpstreamEvidence::Succeeded
    }
}

pub(super) fn apply_chat_translation_usage_evidence(
    summary: &mut ResponsesSseSummary,
    translation_error: Option<&str>,
) {
    if matches!(
        translation_error,
        Some(
            "upstream_invalid_response"
                | "upstream_invalid_usage"
                | "upstream_response_terminal_conflict"
        )
    ) {
        summary.usage_invalid = true;
    }
}

fn trusted_streaming_terminal_usage(
    summary: Option<&ResponsesSseSummary>,
    transport_error: Option<&str>,
) -> Option<TokenUsage> {
    summary
        .filter(|summary| {
            matches!(
                summary.outcome,
                ResponsesSseOutcome::Completed { .. } | ResponsesSseOutcome::TerminatedIncomplete
            ) && !summary.usage_invalid
                && !summary.protocol_invalid
                && !summary.observed_protocol_invalid
                && (!matches!(summary.outcome, ResponsesSseOutcome::TerminatedIncomplete)
                    || matches!(
                        transport_error,
                        None | Some("downstream_disconnected" | "downstream_backpressure")
                    ))
        })
        .and_then(|summary| summary.usage.clone())
}

pub(super) async fn finalize_streaming_lifecycle(input: StreamingFinalizationInput<'_>) {
    let StreamingFinalizationInput {
        output_timing,
        state,
        status_code,
        protocol,
        is_codex_route,
        mut codex_retry,
        mut upstream_attempt,
        request_id,
        reservation,
        diagnostic_context,
        input_token_ceiling,
        output_token_ceiling,
        output_token_limit,
        requested_service_tier,
        conversation,
        memory,
        lifecycle_deadline,
        tenant_id,
        transport_error,
        delivered_billable,
        sse_summary,
        validated_compact,
        usage_capture,
        stored_response,
        routing_terminal_observed_at,
        routing_terminal_pre_published,
    } = input;
    let classification = classify_streaming_terminal(
        status_code,
        protocol,
        is_codex_route,
        transport_error,
        sse_summary.as_ref(),
    );
    let mapped_chat_incomplete = classification.mapped_chat_incomplete;
    let mut terminal_status = classification.status_code;
    let mut error_code = classification.error_code;
    let mut usage_basis = crate::model::RequestUsageBasis::NotObserved;
    // A downstream loss after the complete terminal was captured must not
    // erase trustworthy provider usage. A validated provider-declared incomplete
    // terminal also carries final counters; an unknown EOF or error never does.
    // Keep the cancellation status and validate reservation bounds below.
    let terminal_usage = trusted_streaming_terminal_usage(sse_summary.as_ref(), transport_error)
        .or_else(|| {
            // The upstream compact document was completely validated before
            // file delivery began. A subsequent local read or client failure
            // changes delivery status, not the already observed provider cost.
            validated_compact.as_ref().and_then(|evidence| {
                trusted_streaming_terminal_usage(Some(&evidence.summary()), None)
            })
        });
    let mut usage = if error_code.is_some() {
        if let Some(usage) = terminal_usage {
            usage_basis = crate::model::RequestUsageBasis::ProviderReported;
            usage
        } else {
            TokenUsage::default()
        }
    } else {
        let extracted_usage = match sse_summary.as_ref() {
            Some(summary) if summary.usage_invalid => ExtractedUsage::Invalid,
            Some(summary) => summary.usage.clone().map_or_else(
                || {
                    if is_codex_route {
                        ExtractedUsage::Invalid
                    } else {
                        ExtractedUsage::Missing
                    }
                },
                ExtractedUsage::Valid,
            ),
            None => extract_usage_checked(&usage_capture),
        };
        match extracted_usage {
            ExtractedUsage::Valid(usage) => {
                usage_basis = crate::model::RequestUsageBasis::ProviderReported;
                usage
            }
            ExtractedUsage::Missing => TokenUsage::default(),
            ExtractedUsage::Invalid => {
                terminal_status = 502;
                error_code = Some("upstream_invalid_usage");
                TokenUsage::default()
            }
        }
    };
    match crate::db::normalize_proxy_usage_with_output_limit(
        &usage,
        input_token_ceiling,
        output_token_limit,
        requested_service_tier.as_deref(),
    ) {
        Ok(normalized) => usage = normalized,
        Err(AppError::Upstream { .. }) => {
            usage_basis = crate::model::RequestUsageBasis::NotObserved;
            terminal_status = 502;
            error_code = Some("upstream_invalid_usage");
            usage = TokenUsage::default();
        }
        Err(_) => {
            usage_basis = crate::model::RequestUsageBasis::NotObserved;
            terminal_status = 502;
            error_code = Some("upstream_invalid_usage");
            usage = TokenUsage::default();
        }
    }
    let response_id =
        if (200..400).contains(&terminal_status) && matches!(protocol, Protocol::OpenAiResponses) {
            match sse_summary.as_ref().map(|summary| &summary.outcome) {
                Some(ResponsesSseOutcome::Completed { response_id }) => response_id.clone(),
                None => extract_response_id(&usage_capture),
                Some(
                    ResponsesSseOutcome::Failed
                    | ResponsesSseOutcome::Incomplete
                    | ResponsesSseOutcome::TerminatedIncomplete,
                ) => None,
            }
        } else {
            None
        };
    // A retry's success is a protocol-terminal property, not a 2xx header or
    // SSE framing property. Direct Codex streams must have exactly one
    // matching `response.completed` carrying a stable response id; capture
    // marks duplicate/mismatched terminal events incomplete before this point.
    let retry_terminal = if is_codex_route
        && error_code.is_none()
        && (200..400).contains(&terminal_status)
        && (mapped_chat_incomplete
            || matches!(
                sse_summary.as_ref().map(|summary| &summary.outcome),
                Some(ResponsesSseOutcome::Completed {
                    response_id: Some(_)
                })
            )) {
        CodexRetryTerminal::Succeeded
    } else if matches!(
        transport_error,
        Some("downstream_disconnected" | "downstream_backpressure")
    ) {
        CodexRetryTerminal::Cancelled
    } else {
        CodexRetryTerminal::Failed
    };
    if sse_summary
        .as_ref()
        .is_some_and(|summary| summary.supplier_overload_code)
    {
        tracing::warn!(%request_id, stage = "upstream_response_body",
            supplier_reason = "server_is_overloaded", evidence_source = "error.code",
            outer_status = status_code, automatic_replay_authorized = false,
            "supplier declared stream overload; delivery semantics unchanged");
    }
    let routing_session_id = conversation
        .as_ref()
        .and_then(|conversation| conversation.hints.session_id.clone());
    let (duration_ms, first_output_ms, generation_duration_ms) = output_timing
        .finish_with_duration(
            error_code.is_none()
                && sse_summary.as_ref().is_some_and(|summary| {
                    matches!(summary.outcome, ResponsesSseOutcome::Completed { .. })
                        || mapped_chat_incomplete
                }),
            diagnostic_context,
            Instant::now(),
        );
    let snapshot = crate::proxy_lifecycle::pending_terminal::Snapshot::capture(
        FinishProxyRequest {
            terminal_cause: if transport_error == Some("downstream_disconnected") {
                Some(crate::model::RequestTerminalCause::ClientDisconnected)
            } else {
                transport_error.and_then(upstream_response::terminal_cause_from_stream_error)
            },
            usage_basis: Some(usage_basis),
            first_output_ms,
            generation_duration_ms,
            request_id,
            tenant_id,
            reservation: &reservation,
            input_token_ceiling,
            output_token_ceiling,
            requested_service_tier: requested_service_tier.as_deref(),
            status_code: terminal_status,
            duration_ms,
            usage,
            error_code,
            response_object: &stored_response,
            routing_session_id: if routing_terminal_pre_published {
                None
            } else {
                routing_session_id.as_deref()
            },
            routing_terminal_observed_at,
            conversation: None,
        },
        ProxyRequestUpstreamAttribution::KeepSelected,
        response_id.clone(),
        delivered_billable,
        if matches!(
            transport_error,
            Some("downstream_disconnected" | "downstream_backpressure")
        ) {
            "response_delivery"
        } else {
            "upstream_response_body"
        },
    );
    if let Some(conversation) = conversation.as_ref() {
        conversation.release_retained_upload();
    }
    let conversation = conversation.filter(|_| state.body_backup_enabled());
    state.pending_terminals.submit_with_preparation(
        snapshot,
        memory.clone(),
        conversation
            .as_ref()
            .map(|conversation| conversation.terminal_receipt_seed(response_id.as_deref())),
        prepare_terminal_conversation(
            conversation,
            memory,
            response_id,
            request_id,
            lifecycle_deadline,
        ),
    );
    // The response body is already delivered. A contended writer must not keep
    // the proxy lifecycle slot; the same observation continues in the background.
    let observation = state
        .pending_terminals
        .record_operational_observation(&state.db, request_id);
    match tokio::time::timeout(std::time::Duration::from_millis(250), observation).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!(
                %request_id,
                error_category = error.diagnostic_category(),
                "runtime terminal was not durable before the stream handler returned"
            );
        }
        Err(_) => {
            tracing::warn!(
                %request_id,
                "operational observation exceeded the response lifecycle budget"
            );
            let pending = state.pending_terminals.clone();
            let database = state.db.clone();
            tokio::spawn(async move {
                if let Err(error) = pending
                    .record_operational_observation(&database, request_id)
                    .await
                {
                    tracing::error!(
                        %request_id,
                        error_category = error.diagnostic_category(),
                        "background operational observation failed"
                    );
                }
            });
        }
    }
    let attempt_terminal =
        match streaming_upstream_evidence(false, transport_error, sse_summary.as_ref(), error_code)
        {
            StreamingUpstreamEvidence::Succeeded => UpstreamAttemptTerminal::Succeeded,
            StreamingUpstreamEvidence::Inconclusive => UpstreamAttemptTerminal::Inconclusive,
            StreamingUpstreamEvidence::InvalidResponse => {
                UpstreamAttemptTerminal::invalid_response()
            }
        };
    upstream_attempt.complete(attempt_terminal).await;
    codex_retry.complete(retry_terminal);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(
        outcome: ResponsesSseOutcome,
        observed_protocol_invalid: bool,
        protocol_invalid: bool,
    ) -> ResponsesSseSummary {
        ResponsesSseSummary {
            outcome,
            supplier_rate_limited: false,
            supplier_reason: None,
            supplier_overload_code: false,
            usage: None,
            usage_invalid: false,
            observed_protocol_invalid,
            independently_observed_protocol_invalid: observed_protocol_invalid,
            protocol_invalid,
        }
    }

    #[test]
    fn native_chat_terminal_conflict_invalidates_captured_usage() {
        for conflicting in [false, true] {
            let item = serde_json::json!({
                "type": "message", "id": "msg-workbuddy", "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": "OK", "annotations": []}]
            });
            let mut terminal_item = item.clone();
            if conflicting {
                terminal_item["content"][0]["text"] = serde_json::json!("different");
            }
            let mut capture = ResponsesSseCapture::for_codex_responses();
            let mut translator =
                codex_transport::CodexChatStreamTranslator::new(Uuid::nil(), "public".into(), true);
            let mut transport_error = None;
            for event in [
                serde_json::json!({"type": "response.output_item.done", "output_index": 0,
                    "item": item}),
                serde_json::json!({"type": "response.completed", "response": {
                    "id": "resp-workbuddy", "object": "response", "status": "completed",
                    "output": [terminal_item],
                    "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
                }}),
            ] {
                let frame = format!("data: {event}\n\n");
                capture.push(frame.as_bytes());
                if let Err(error) = translator.translate_frame(frame.as_bytes()) {
                    transport_error = Some(error);
                }
            }
            let mut captured = capture.finish_summary();
            assert!(matches!(
                captured.outcome,
                ResponsesSseOutcome::Completed { .. }
            ));
            assert!(captured.usage.is_some());
            assert!(!captured.protocol_invalid);
            apply_chat_translation_usage_evidence(&mut captured, transport_error);
            let trusted = trusted_streaming_terminal_usage(Some(&captured), transport_error);
            let terminal = classify_streaming_terminal(
                200,
                Protocol::OpenAiChat,
                true,
                transport_error,
                Some(&captured),
            );
            if conflicting {
                assert_eq!(transport_error, Some("upstream_invalid_response"));
                assert_eq!(trusted, None);
                assert_eq!(
                    trusted_streaming_terminal_usage(
                        Some(&captured),
                        Some("downstream_disconnected")
                    ),
                    None
                );
                assert_eq!(
                    (terminal.status_code, terminal.error_code),
                    (502, Some("upstream_invalid_response"))
                );
                assert_eq!(
                    streaming_upstream_evidence(
                        false,
                        transport_error,
                        Some(&captured),
                        terminal.error_code
                    ),
                    StreamingUpstreamEvidence::InvalidResponse
                );
            } else {
                assert_eq!(transport_error, None);
                assert_eq!(trusted, captured.usage);
                let usage = trusted.unwrap();
                assert_eq!((usage.input_tokens, usage.output_tokens), (3, 2));
                assert_eq!((terminal.status_code, terminal.error_code), (200, None));
            }
        }
    }

    #[test]
    fn native_chat_delta_and_terminal_output_kinds_must_agree_for_trusted_usage() {
        for refusal_delta in [false, true] {
            for conflicting in [false, true] {
                let mut capture = ResponsesSseCapture::for_codex_responses();
                let mut translator = codex_transport::CodexChatStreamTranslator::new(
                    Uuid::nil(),
                    "public".into(),
                    true,
                );
                let refusal_terminal = refusal_delta != conflicting;
                let content = if refusal_terminal {
                    serde_json::json!({"type": "refusal", "refusal": "no"})
                } else {
                    serde_json::json!({"type": "output_text", "text": "yes", "annotations": []})
                };
                for event in [
                    serde_json::json!({"type": "response.created",
                        "response": {"id": "resp-kind", "status": "in_progress"}}),
                    serde_json::json!({
                        "type": if refusal_delta { "response.refusal.delta" } else { "response.output_text.delta" },
                        "delta": if refusal_delta { "no" } else { "yes" }
                    }),
                ] {
                    let frame = format!("data: {event}\n\n");
                    capture.push(frame.as_bytes());
                    translator.translate_frame(frame.as_bytes()).unwrap();
                }
                let event = serde_json::json!({"type": "response.completed", "response": {
                    "id": "resp-kind", "object": "response", "status": "completed",
                    "output": [{"type": "message", "id": "msg-kind", "role": "assistant",
                        "status": "completed", "content": [content]}],
                    "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
                }});
                let frame = format!("data: {event}\n\n");
                capture.push(frame.as_bytes());
                let translation_error = translator.translate_frame(frame.as_bytes()).err();
                assert_eq!(
                    translation_error,
                    conflicting.then_some("upstream_invalid_response")
                );
                let mut captured = capture.finish_summary();
                assert!(matches!(
                    captured.outcome,
                    ResponsesSseOutcome::Completed { .. }
                ));
                assert!(!captured.usage_invalid);
                let usage = captured.usage.clone().unwrap();
                assert_eq!((usage.input_tokens, usage.output_tokens), (3, 2));
                apply_chat_translation_usage_evidence(&mut captured, translation_error);
                for transport_error in [
                    translation_error,
                    Some("downstream_disconnected"),
                    Some("downstream_backpressure"),
                ] {
                    assert_eq!(
                        trusted_streaming_terminal_usage(Some(&captured), transport_error),
                        if conflicting {
                            None
                        } else {
                            Some(usage.clone())
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn unsupported_native_chat_output_preserves_valid_terminal_usage() {
        let event = serde_json::json!({"type": "response.completed", "response": {
            "id": "resp-search", "object": "response", "status": "completed",
            "output": [{"type": "web_search_call", "id": "search-call", "status": "completed",
                "action": {"type": "search", "query": "synthetic"}}],
            "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
        }});
        let frame = format!("data: {event}\n\n");
        let mut capture = ResponsesSseCapture::for_codex_responses();
        capture.push(frame.as_bytes());
        let mut translator =
            codex_transport::CodexChatStreamTranslator::new(Uuid::nil(), "public".into(), true);
        let translation_error = translator.translate_frame(frame.as_bytes()).err();
        assert_eq!(translation_error, Some("upstream_unsupported_chat_output"));
        let mut captured = capture.finish_summary();
        apply_chat_translation_usage_evidence(&mut captured, translation_error);
        let usage = trusted_streaming_terminal_usage(Some(&captured), translation_error).unwrap();
        assert_eq!((usage.input_tokens, usage.output_tokens), (3, 2));
    }

    #[test]
    fn semantic_terminal_failures_reject_usage_but_delivery_loss_preserves_it() {
        for completed in [false, true] {
            for translation_error in [
                None,
                Some("upstream_invalid_response"),
                Some("upstream_invalid_usage"),
                Some("upstream_response_terminal_conflict"),
            ] {
                let outcome = if completed {
                    ResponsesSseOutcome::Completed {
                        response_id: Some("resp-valid".into()),
                    }
                } else {
                    ResponsesSseOutcome::TerminatedIncomplete
                };
                let mut captured = summary(outcome, false, false);
                captured.usage = Some(TokenUsage {
                    input_tokens: 3,
                    output_tokens: 2,
                    ..TokenUsage::default()
                });
                apply_chat_translation_usage_evidence(&mut captured, translation_error);
                for transport_error in [
                    translation_error,
                    Some("downstream_disconnected"),
                    Some("downstream_backpressure"),
                ] {
                    assert_eq!(
                        trusted_streaming_terminal_usage(Some(&captured), transport_error),
                        if translation_error.is_some() {
                            None
                        } else {
                            captured.usage.clone()
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn valid_failed_response_is_request_scoped_inconclusive_evidence() {
        let failed = summary(ResponsesSseOutcome::Failed, false, false);
        assert_eq!(
            streaming_upstream_evidence(
                false,
                None,
                Some(&failed),
                Some("upstream_failed_response")
            ),
            StreamingUpstreamEvidence::Inconclusive
        );
    }

    #[test]
    fn protocol_invalid_failure_survives_terminal_settlement_failure() {
        let invalid_failed = summary(ResponsesSseOutcome::Failed, true, true);
        assert_eq!(
            streaming_upstream_evidence(
                true,
                None,
                Some(&invalid_failed),
                Some("upstream_failed_response")
            ),
            StreamingUpstreamEvidence::InvalidResponse
        );
    }

    #[test]
    fn local_response_boundaries_are_inconclusive_evidence() {
        let mut boundary_derived = summary(ResponsesSseOutcome::Incomplete, true, true);
        boundary_derived.independently_observed_protocol_invalid = false;
        for error in [
            "upstream_response_event_too_large",
            "upstream_response_event_batch_too_large",
            "upstream_response_terminal_too_large",
            "upstream_response_too_large",
            "upstream_response_memory_capacity",
            "upstream_unsupported_chat_output",
        ] {
            assert_eq!(
                streaming_upstream_evidence(
                    false,
                    Some(error),
                    Some(&boundary_derived),
                    Some(error)
                ),
                StreamingUpstreamEvidence::Inconclusive
            );
        }
    }

    #[test]
    fn local_boundary_preserves_prior_semantic_protocol_failure() {
        let semantic_invalid = summary(ResponsesSseOutcome::Incomplete, true, true);
        for error in [
            "upstream_response_event_batch_too_large",
            "upstream_unsupported_chat_output",
        ] {
            assert_eq!(
                streaming_upstream_evidence(
                    false,
                    Some(error),
                    Some(&semantic_invalid),
                    Some(error)
                ),
                StreamingUpstreamEvidence::InvalidResponse
            );
        }
    }

    #[test]
    fn ambiguous_transport_dominates_its_derived_incomplete_capture_state() {
        let incomplete = summary(ResponsesSseOutcome::Incomplete, false, true);
        for error in [
            "upstream_stream",
            "upstream_stream_read_error",
            "upstream_http2_reset",
            "upstream_http2_goaway",
        ] {
            assert_eq!(
                streaming_upstream_evidence(false, Some(error), Some(&incomplete), Some(error)),
                StreamingUpstreamEvidence::Inconclusive
            );
            let terminal = classify_streaming_terminal(
                200,
                Protocol::OpenAiResponses,
                true,
                Some(error),
                Some(&incomplete),
            );
            assert_eq!(
                (terminal.status_code, terminal.error_code),
                (502, Some(error))
            );
        }
    }

    #[test]
    fn durable_protocol_failure_categories_keep_invalid_response_health_semantics() {
        let incomplete = summary(ResponsesSseOutcome::Incomplete, false, true);
        for error in [
            "upstream_eof_without_terminal",
            "upstream_response_terminal_conflict",
        ] {
            assert_eq!(
                streaming_upstream_evidence(false, Some(error), Some(&incomplete), Some(error)),
                StreamingUpstreamEvidence::InvalidResponse
            );
        }
    }

    #[test]
    fn dynamic_body_timeouts_are_inconclusive_transport_evidence() {
        for timeout in ["upstream_read_timeout", "upstream_request_timeout"] {
            assert_eq!(
                streaming_upstream_evidence(false, Some(timeout), None, Some(timeout)),
                StreamingUpstreamEvidence::Inconclusive
            );
        }
    }

    #[test]
    fn observed_protocol_violation_precedes_a_later_ambiguous_transport_failure() {
        let invalid_failed = summary(ResponsesSseOutcome::Failed, true, true);
        assert_eq!(
            streaming_upstream_evidence(
                false,
                Some("upstream_stream"),
                Some(&invalid_failed),
                Some("upstream_stream")
            ),
            StreamingUpstreamEvidence::InvalidResponse
        );
    }

    #[test]
    fn observed_invalid_usage_precedes_a_later_ambiguous_transport_failure() {
        let mut invalid_usage = summary(ResponsesSseOutcome::Incomplete, true, true);
        invalid_usage.usage_invalid = true;
        assert_eq!(
            streaming_upstream_evidence(
                false,
                Some("upstream_stream"),
                Some(&invalid_usage),
                Some("upstream_stream")
            ),
            StreamingUpstreamEvidence::InvalidResponse
        );
    }

    #[test]
    fn settlement_failure_changes_an_otherwise_valid_success_to_inconclusive() {
        let completed = summary(
            ResponsesSseOutcome::Completed {
                response_id: Some("resp-valid".to_owned()),
            },
            false,
            false,
        );
        assert_eq!(
            streaming_upstream_evidence(true, None, Some(&completed), None),
            StreamingUpstreamEvidence::Inconclusive
        );
    }
}
