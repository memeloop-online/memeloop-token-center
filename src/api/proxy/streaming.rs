use super::*;
use tracing::instrument::WithSubscriber;

mod delivery;
#[cfg(test)]
pub(super) mod finalization_test_gate;
mod lifecycle;
mod terminal_delivery;
#[cfg(test)]
mod tests;
mod timing;
mod wait_diagnostics;

use delivery::{CapturedSseDelivery, capture_sse_delivery, downstream_stream_failure};
use lifecycle::{
    StreamingFinalizationInput, classify_streaming_terminal, finalize_streaming_lifecycle,
};
use terminal_delivery::{ResponsesTerminalDelivery, TerminalEof};

fn live_sse_parser_bytes(
    sanitizer: Option<&crate::api::sse::ResponsesStreamingSanitizer>,
    capture: Option<&ResponsesSseCapture>,
    terminal_frames: &delivery::TerminalFrames,
) -> usize {
    sanitizer.map_or(0, |state| state.retained_capacity())
        + capture.map_or(0, |state| state.retained_framing_capacity())
        + terminal_frames.metadata_capacity()
}

enum DownstreamAwarePoll<T> {
    Upstream { value: T, downstream_closed: bool },
    DownstreamClosed,
}

enum StreamPoll<T> {
    Upstream(DownstreamAwarePoll<T>),
    ProgressHeartbeat,
}

// Codex treats an SSE connection with no Responses protocol event for about
// five minutes as stalled. Keep a generous margin below that client limit
// while avoiding a material per-request event rate.
const CODEX_RESPONSES_PROGRESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

async fn poll_upstream_or_downstream_closed<T>(
    body_sender: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    upstream: impl std::future::Future<Output = T>,
) -> DownstreamAwarePoll<T> {
    tokio::select! {
        // If both sides became ready before this poll, retain the already
        // available upstream item. It may contain authoritative completed
        // usage needed for settlement. The caller observes `is_closed` and
        // only polls again to finish protocol evidence already buffered by the
        // sanitizer; a pending provider read loses immediately to `closed`.
        biased;
        value = upstream => DownstreamAwarePoll::Upstream {
            value,
            downstream_closed: body_sender.is_closed(),
        },
        _ = body_sender.closed() => DownstreamAwarePoll::DownstreamClosed,
    }
}

async fn poll_upstream_downstream_or_progress_heartbeat<T>(
    body_sender: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    upstream: impl std::future::Future<Output = T>,
    progress_heartbeat_deadline: Option<tokio::time::Instant>,
) -> StreamPoll<T> {
    let upstream_poll = poll_upstream_or_downstream_closed(body_sender, upstream);
    tokio::pin!(upstream_poll);
    if let Some(progress_heartbeat_deadline) = progress_heartbeat_deadline {
        tokio::select! {
            biased;
            result = &mut upstream_poll => StreamPoll::Upstream(result),
            _ = tokio::time::sleep_until(progress_heartbeat_deadline) => StreamPoll::ProgressHeartbeat,
        }
    } else {
        StreamPoll::Upstream(upstream_poll.await)
    }
}

fn transport_error_with_downstream_precedence(
    downstream_closed: bool,
    error: &'static str,
) -> &'static str {
    if downstream_closed {
        "downstream_disconnected"
    } else {
        error
    }
}

fn pending_delivery_can_advance(
    sanitizer: Option<&crate::api::sse::ResponsesStreamingSanitizer>,
    raw_chunk_len: usize,
) -> bool {
    raw_chunk_len > 0 && sanitizer.is_some_and(|sanitizer| sanitizer.has_pending_delivery())
}

fn resume_pending_delivery_after_send_disconnect(
    transport_error: &mut Option<&'static str>,
    downstream_closed: &mut bool,
    sanitizer: Option<&crate::api::sse::ResponsesStreamingSanitizer>,
) -> bool {
    if *transport_error != Some("downstream_disconnected")
        || !sanitizer.is_some_and(|sanitizer| sanitizer.has_pending_delivery())
    {
        return false;
    }
    *downstream_closed = true;
    *transport_error = None;
    true
}

pub(super) struct StreamingResponse<'a> {
    pub(super) deferred_replay: Option<(
        Box<routing::codex::DeferredReplay>,
        routing::PreExecutionRecovery,
    )>,
    pub(super) state: &'a AppState,
    pub(super) upstream: UpstreamResponse,
    pub(super) status: StatusCode,
    pub(super) content_type: Option<HeaderValue>,
    pub(super) is_sse: bool,
    pub(super) capture_json_usage: bool,
    pub(super) protocol: Protocol,
    pub(super) is_codex_route: bool,
    pub(super) is_kimi_route: bool,
    pub(super) codex_retry: CodexRetryTerminalGuard,
    pub(super) codex_chat_model: Option<String>,
    pub(super) codex_chat_include_usage: bool,
    pub(super) upstream_attempt: UpstreamAttemptGuard,
    pub(super) strict_openai_chat_usage: bool,
    pub(super) upstream_activity: crate::metrics::ActivityGuard,
    pub(super) request_id: Uuid,
    pub(super) public_model: String,
    pub(super) upstream_model: String,
    /// Stable operator-only correlation metadata. This is intentionally an
    /// account UUID rather than any provider response field so protocol
    /// rejections can be diagnosed without retaining or logging upstream
    /// content.
    pub(super) upstream_account_id: Uuid,
    pub(super) credential_generation: i64,
    pub(super) sse_framing_limits: crate::provider::SseFramingLimits,
    pub(super) response_headers: HeaderMap,
    pub(super) buffered_request: BufferedRequest<'a>,
    pub(super) proxy_lifecycle_permit: crate::proxy_lifecycle::ProxyLifecycleActivity,
    pub(super) dispatch_permit: Option<crate::codex_clients::DispatchPermit>,
}

pub(super) async fn stream_response(input: StreamingResponse<'_>) -> Result<Response, AppError> {
    let diagnostic_context = proxy_diagnostics::Context::for_request(input.request_id);
    let StreamingResponse {
        state,
        upstream,
        deferred_replay,
        status,
        content_type,
        is_sse,
        capture_json_usage,
        protocol,
        is_codex_route,
        is_kimi_route,
        mut codex_retry,
        codex_chat_model,
        codex_chat_include_usage,
        mut upstream_attempt,
        strict_openai_chat_usage,
        upstream_activity,
        request_id,
        public_model,
        upstream_model,
        upstream_account_id,
        credential_generation,
        sse_framing_limits,
        response_headers,
        buffered_request,
        proxy_lifecycle_permit,
        dispatch_permit,
    } = input;
    let stream_activity = state
        .metrics
        .active_stream(crate::metrics::ActiveStreamKind::ProxyResponse);
    let (body_sender, body_receiver) = tokio::sync::mpsc::channel(PROXY_BODY_CHANNEL_CAPACITY);
    note_in_flight_stage(&buffered_request, "response_delivery");
    let background_state = state.clone();
    let pending_terminals = state.pending_terminals.clone();
    let status_code = i64::from(status.as_u16());
    let BufferedRequest {
        archive_write_scope,
        session_preference,
        memory_admission_wait,
        original_response_capture,
        reservation,
        input_token_ceiling,
        output_token_ceiling,
        output_token_limit,
        requested_service_tier,
        conversation,
        tenant_id,
        memory,
        ..
    } = buffered_request;
    tokio::spawn(async move {
        let mut _sse_streaming_memory: Option<
            std::sync::Arc<crate::gateway_body::memory::SseAllocationBudget>,
        > = None;
        let stream_owner = proxy_diagnostics::Phase::account(
            diagnostic_context,
            "stream_owner",
            Some(upstream_account_id),
            Some(credential_generation),
        );
        let _proxy_lifecycle_permit = proxy_lifecycle_permit;
        let _dispatch_permit = dispatch_permit;
        let request_memory = memory;
        let _stream_activity = stream_activity;
        let _upstream_activity = upstream_activity;
        let upstream = match deferred_replay {
            Some((replay, recovery)) => upstream.before_original_capture(|raw| {
                replay.select(raw, &background_state, recovery, &body_sender)
            }).await,
            None => upstream,
        };
        if !upstream.status().is_success() {
            // Headers are already committed, so only a terminal SSE error may
            // reach the client. Keep the real HTTP response as the final raw
            // archive and use the same settlement path as a synchronous retry.
            let status = upstream.status();
            let _ = body_sender.try_send(if matches!(protocol, Protocol::OpenAiChat) {
                downstream_stream_failure(protocol, is_sse, None, "upstream rejected the retry")
            } else {
                Ok(crate::api::sse::safe_failure_event("upstream_rejected", "upstream_http_response"))
            });
            drop(body_sender);
            let terminal = routing::outcome::classify_response_failure(status, None).map_or(
                UpstreamAttemptTerminal::Inconclusive,
                |(kind, reason)| UpstreamAttemptTerminal::Failed {
                    kind, reason, failure_stage: "upstream_response",
                },
            );
            upstream_attempt.complete(terminal).await;
            let request = BufferedRequest {
                archive_write_scope,
                session_preference,
                state: &background_state,
                reservation,
                request_id,
                memory_admission_wait,
                input_token_ceiling,
                output_token_ceiling,
                output_token_limit,
                requested_service_tier,
                conversation,
                protocol,
                tenant_id,
                original_response_capture,
                memory: request_memory,
            };
            if let Err(error) = finish_upstream_http_error(&request, upstream).await {
                tracing::warn!(%request_id, stage = "codex_retry_http_finalization",
                    error_category = error.diagnostic_category(), "Codex retry receipt failed");
            }
            codex_retry.complete(CodexRetryTerminal::Failed);
            stream_owner.finish("http_rejection", Some(status.as_u16()), None);
            return;
        }
        let deadline_database = background_state.db.clone();
        let deadline_metrics = background_state.metrics.clone();
        let deadline_reservation = reservation.clone();
        let deadline_tenant_id = tenant_id;
        let mut wait_diagnostics = wait_diagnostics::WaitDiagnostics::default();
        let waits = &mut wait_diagnostics;
        let lifecycle = Box::pin(async move {
            let stream_phase = proxy_diagnostics::Phase::account(
                diagnostic_context,
                "upstream_stream",
                Some(upstream_account_id),
                Some(credential_generation),
            );
            let mut first_byte = Some(proxy_diagnostics::Phase::account(
                diagnostic_context,
                "stream_first_byte",
                Some(upstream_account_id),
                Some(credential_generation),
            ));
            // Only the host compact codec can construct this evidence. A
            // provider header cannot opt out of ordinary SSE validation.
            let validated_compact = upstream.validated_compact().cloned();
            let mut compact_file_eof = false;
            // The request owner attached the raw capture at response headers,
            // before protocol checks or translation can stop delivery.

            let mut upstream_stream = upstream.bytes_stream();
            let mut usage_capture = Vec::new();
            let mut capture_memory = background_state
                .metrics
                .memory_usage(crate::metrics::MemoryComponent::StreamCapture, 0);
            let mut codex_chat_translator = codex_chat_model.map(|model| {
                codex_transport::CodexChatStreamTranslator::new(
                    request_id,
                    model,
                    codex_chat_include_usage,
                )
            });
            let mut sse_capture = (is_sse && validated_compact.is_none()).then(|| match protocol {
                Protocol::OpenAiChat if is_codex_route => {
                    ResponsesSseCapture::for_codex_responses_with_limits(sse_framing_limits)
                }
                Protocol::OpenAiChat if strict_openai_chat_usage => {
                    chat_usage_capture_with_limits(is_kimi_route, sse_framing_limits)
                }
                Protocol::OpenAiResponses if is_codex_route => {
                    ResponsesSseCapture::for_codex_responses_with_limits(sse_framing_limits)
                }
                Protocol::OpenAiResponses => {
                    ResponsesSseCapture::for_responses_with_limits(sse_framing_limits)
                }
                _ => ResponsesSseCapture::for_delivery_with_limits(sse_framing_limits),
            });
            let mut responses_streaming_sanitizer = (validated_compact.is_none()
                && is_sse
                && (is_codex_route
                    || matches!(
                        protocol,
                        Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact
                    )))
            .then(|| crate::api::sse::ResponsesStreamingSanitizer::with_limits(sse_framing_limits));
            let codex_responses_progress_heartbeat =
                is_sse && is_codex_route && matches!(protocol, Protocol::OpenAiResponses);
            let mut transport_error: Option<&'static str> = None;
            let mut output_capacity_rejection = None;
            let mut codex_chat_translation_error = None;
            let mut response_bytes = 0_usize;
            let mut billable_queued = false;
            let mut delivered_billable = false;
            let mut terminal_delivery = ResponsesTerminalDelivery::default();
            let mut terminal_frames =
                delivery::TerminalFrames::with_limit(sse_framing_limits.terminal_hold_bytes);
            let mut output_timing = timing::OutputTiming::default();
            let mut terminal_memory = background_state
                .metrics
                .memory_usage(crate::metrics::MemoryComponent::StreamCapture, 0);
            let mut downstream_closed_observed = false;
            let mut downstream_ready_bytes = 0_usize;
            // This stays `None` until a validated lifecycle identity is safe
            // to expose downstream. A successful terminal may provide that
            // first identity while it remains privately held for EOF. The
            // synthetic event is downstream-only, so it cannot alter archive
            // contents, usage, settlement, or the delivery transition.
            let mut progress_heartbeat_deadline = None;
            loop {
                if let Some(budget) = _sse_streaming_memory.as_ref() {
                    let retained = live_sse_parser_bytes(
                        responses_streaming_sanitizer.as_ref(),
                        sse_capture.as_ref(),
                        &terminal_frames,
                    );
                    if !budget.reconcile_retained(retained) {
                        output_capacity_rejection = Some("stream_reconcile");
                        transport_error = Some("upstream_response_memory_capacity");
                        break;
                    }
                }
                let mut flushing_terminal = false;
                let next = if let Some(chunk) = terminal_delivery.take_pending() {
                    flushing_terminal = true;
                    Some(Ok(chunk))
                } else if !terminal_delivery.upstream_poll_allowed() {
                    break;
                } else {
                    match poll_upstream_downstream_or_progress_heartbeat(
                        &body_sender,
                        waits.upstream(upstream_stream.next()),
                        progress_heartbeat_deadline,
                    )
                    .await
                    {
                        StreamPoll::Upstream(DownstreamAwarePoll::Upstream {
                            value: next,
                            downstream_closed,
                        }) => {
                            if next.as_ref().is_some_and(|chunk| {
                                chunk.as_ref().is_ok_and(|bytes| !bytes.is_empty())
                            }) {
                                waits.body_chunk();
                            }
                            downstream_closed_observed |= downstream_closed;
                            next
                        }
                        StreamPoll::Upstream(DownstreamAwarePoll::DownstreamClosed) => {
                            transport_error = Some("downstream_disconnected");
                            break;
                        }
                        StreamPoll::ProgressHeartbeat => {
                            let Some(heartbeat) = responses_streaming_sanitizer.as_ref().and_then(
                                crate::api::sse::ResponsesStreamingSanitizer::progress_heartbeat,
                            ) else {
                                progress_heartbeat_deadline = None;
                                continue;
                            };
                            let heartbeat = if let Some(budget) = _sse_streaming_memory.as_ref() {
                                let Some(bytes) = budget.retain_output(heartbeat) else {
                                    output_capacity_rejection = Some("heartbeat_output");
                                    transport_error = Some("upstream_response_memory_capacity");
                                    break;
                                };
                                bytes
                            } else {
                                heartbeat
                            };
                            match waits.downstream(body_sender.send(Ok(heartbeat))).await {
                                Ok(()) => {
                                    waits.heartbeat();
                                    progress_heartbeat_deadline = Some(
                                        tokio::time::Instant::now()
                                            + CODEX_RESPONSES_PROGRESS_HEARTBEAT_INTERVAL,
                                    );
                                    continue;
                                }
                                Err(_) => transport_error = Some("downstream_disconnected"),
                            }
                            break;
                        }
                    }
                };
                let Some(next) = next else {
                    if let Some(evidence) = validated_compact.as_ref() {
                        if response_bytes as u64 != evidence.expected_body_bytes() {
                            transport_error = Some("compact_file_length_mismatch");
                            let _ = body_sender
                                .send(downstream_stream_failure(
                                    protocol,
                                    is_sse,
                                    None,
                                    "validated compact file ended before its complete body",
                                ))
                                .await;
                            break;
                        }
                        compact_file_eof = true;
                    }
                    match terminal_delivery.finish_at_eof(responses_streaming_sanitizer.as_mut()) {
                        TerminalEof::Flush => continue,
                        TerminalEof::Complete => {
                            if downstream_closed_observed {
                                transport_error = Some("downstream_disconnected");
                            }
                            break;
                        }
                        TerminalEof::Error(error_code) => {
                            let protocol_rejection_stage = responses_streaming_sanitizer
                                .as_ref()
                                .map_or("unknown", |sanitizer| sanitizer.last_rejection_stage());
                            tracing::warn!(
                                %request_id,
                                %upstream_account_id,
                                stage = error_code,
                                protocol_rejection_stage,
                                "Responses upstream stream rejected at EOF"
                            );
                            transport_error = Some(transport_error_with_downstream_precedence(
                                downstream_closed_observed || body_sender.is_closed(),
                                error_code,
                            ));
                            let _ = tokio::time::timeout(
                                MAX_DOWNSTREAM_SEND_WAIT,
                                body_sender.send(downstream_stream_failure(
                                    protocol,
                                    is_sse,
                                    responses_streaming_sanitizer.as_ref(),
                                    "upstream Responses stream ended with an incomplete frame",
                                )),
                            )
                            .await;
                        }
                    }
                    break;
                };
                match next {
                    Ok(raw_chunk) => {
                        if is_sse
                            && validated_compact.is_none()
                            && !flushing_terminal
                            && !raw_chunk.is_empty()
                            && _sse_streaming_memory.is_none()
                        {
                            let Some(memory) = request_memory.try_reserve_sse_streaming(0) else {
                                transport_error = Some(transport_error_with_downstream_precedence(
                                    downstream_closed_observed || body_sender.is_closed(),
                                    "upstream_response_memory_capacity",
                                ));
                                let _ = tokio::time::timeout(
                                    MAX_DOWNSTREAM_SEND_WAIT,
                                    body_sender.send(downstream_stream_failure(
                                        protocol,
                                        is_sse,
                                        responses_streaming_sanitizer.as_ref(),
                                        "upstream response exceeded memory capacity",
                                    )),
                                )
                                .await;
                                break;
                            };
                            let budget = std::sync::Arc::new(
                                crate::gateway_body::memory::SseAllocationBudget::new(memory),
                            );
                            if let Some(sanitizer) = responses_streaming_sanitizer.as_mut() {
                                sanitizer.set_allocation_budget(budget.clone());
                            }
                            if let Some(capture) = sse_capture.as_mut() {
                                capture.set_allocation_budget(budget.clone());
                            }
                            terminal_frames.set_allocation_budget(budget.clone());
                            _sse_streaming_memory = Some(budget);
                        }
                        let raw_chunk_len = raw_chunk.len();
                        if downstream_closed_observed && !flushing_terminal {
                            downstream_ready_bytes =
                                downstream_ready_bytes.saturating_add(raw_chunk_len);
                            if downstream_ready_bytes > sse_framing_limits.terminal_hold_bytes {
                                transport_error = Some("downstream_disconnected");
                                break;
                            }
                        }
                        if !raw_chunk.is_empty()
                            && let Some(phase) = first_byte.take()
                        {
                            phase.finish("received", Some(status.as_u16()), Some(raw_chunk.len()));
                        }
                        let chunk = if flushing_terminal {
                            raw_chunk
                        } else {
                            let _response_buffer = background_state.metrics.memory_usage(
                                crate::metrics::MemoryComponent::ResponseBuffer,
                                raw_chunk.len(),
                            );
                            response_bytes = response_bytes.saturating_add(raw_chunk.len());
                            if validated_compact.as_ref().is_some_and(|evidence| {
                                response_bytes as u64 > evidence.expected_body_bytes()
                            }) {
                                transport_error = Some("compact_file_length_mismatch");
                                let _ = body_sender
                                    .send(downstream_stream_failure(
                                        protocol,
                                        is_sse,
                                        None,
                                        "validated compact file exceeded its complete body",
                                    ))
                                    .await;
                                break;
                            }
                            // Cumulative traffic does not occupy cumulative
                            // memory. Frame decoding, terminal retention and
                            // channel backpressure own the live working set.
                            if let Some(sanitizer) = responses_streaming_sanitizer.as_mut() {
                                match sanitizer.push(&raw_chunk) {
                                    Ok(chunk) => {
                                        // The sanitized backing carries its own credit.
                                        // All other first-pass scratch has been dropped. Do not keep that
                                        // parse's scratch charged during the second parse.
                                        if let Some(budget) = _sse_streaming_memory.as_ref()
                                            && !budget.reconcile_retained(
                                                live_sse_parser_bytes(
                                                    Some(&*sanitizer),
                                                    sse_capture.as_ref(),
                                                    &terminal_frames,
                                                ),
                                            )
                                        {
                                            output_capacity_rejection = Some("sanitizer_handoff");
                                            transport_error = Some("upstream_response_memory_capacity");
                                            break;
                                        }
                                        chunk
                                    }
                                    Err(error_code) => {
                                        // `error_code` is a fixed parser
                                        // classification, never an upstream
                                        // string or payload. Keep this at the
                                        // rejection boundary: once the safe
                                        // terminal frame is emitted, archive
                                        // backpressure may legitimately leave
                                        // no raw response to inspect.
                                        tracing::warn!(
                                            %request_id,
                                            %upstream_account_id,
                                            stage = error_code,
                                            protocol_rejection_stage = sanitizer.last_rejection_stage(),
                                            "Responses upstream stream rejected by protocol sanitizer"
                                        );
                                        transport_error =
                                            Some(transport_error_with_downstream_precedence(
                                                downstream_closed_observed
                                                    || body_sender.is_closed(),
                                                error_code,
                                            ));
                                        let _ = tokio::time::timeout(
                                            MAX_DOWNSTREAM_SEND_WAIT,
                                            body_sender.send(downstream_stream_failure(
                                                protocol,
                                                is_sse,
                                                Some(&*sanitizer),
                                                "upstream stream violated the Responses protocol",
                                            )),
                                        )
                                        .await;
                                        break;
                                    }
                                }
                            } else {
                                raw_chunk
                            }
                        };
                        // A Responses sanitizer may need several network
                        // fragments before it can emit one complete, redacted
                        // SSE event. Empty partial output must not occupy the
                        // bounded archive channel or cancel a healthy archive.
                        if chunk.is_empty() {
                            // A valid success terminal is held until EOF and
                            // can therefore be the first event to establish a
                            // real response identity. Arm its downstream-only
                            // heartbeat even though no provider bytes are ready
                            // to deliver yet.
                            if codex_responses_progress_heartbeat
                                && progress_heartbeat_deadline.is_none()
                                && let Some(sanitizer) = responses_streaming_sanitizer.as_ref()
                                && sanitizer.progress_heartbeat().is_some()
                            {
                                progress_heartbeat_deadline = Some(
                                    tokio::time::Instant::now()
                                        + CODEX_RESPONSES_PROGRESS_HEARTBEAT_INTERVAL,
                                );
                            }
                            let terminal_evidence_pending = pending_delivery_can_advance(
                                responses_streaming_sanitizer.as_ref(),
                                raw_chunk_len,
                            );
                            if downstream_closed_observed && !terminal_evidence_pending {
                                transport_error = Some("downstream_disconnected");
                                break;
                            }
                            continue;
                        }
                        if capture_json_usage {
                            append_bounded(&mut usage_capture, &chunk, 2 * 1024 * 1024);
                            capture_memory.set_bytes(usage_capture.capacity());
                        }
                        // The capture is the single, stateful SSE classifier for
                        // Responses and strict Chat. It emits whole events so a
                        // fragmented comment/control frame never confirms
                        // delivery or occupies the archive channel as output.
                        let CapturedSseDelivery {
                            frames: mut delivery_frames,
                            strict_chat_terminal_ready,
                        } = match capture_sse_delivery(
                            sse_capture.as_mut(),
                            chunk,
                            strict_openai_chat_usage,
                        ) {
                            Ok(delivery) => delivery,
                            Err(rejection) => {
                                tracing::warn!(
                                    %request_id,
                                    %upstream_account_id,
                                    stage = rejection.error_code(),
                                    "Responses upstream stream rejected by delivery capture"
                                );
                                transport_error = Some(transport_error_with_downstream_precedence(
                                    downstream_closed_observed || body_sender.is_closed(),
                                    rejection.error_code(),
                                ));
                                let _ = tokio::time::timeout(
                                    MAX_DOWNSTREAM_SEND_WAIT,
                                    body_sender.send(downstream_stream_failure(
                                        protocol,
                                        is_sse,
                                        responses_streaming_sanitizer.as_ref(),
                                        "upstream SSE stream exceeded framing limits",
                                    )),
                                )
                                .await;
                                break;
                            }
                        };
                        if let Some(evidence) = validated_compact.as_ref() {
                            // File fragments are not complete SSE events. The
                            // codec records the first complete output boundary;
                            // a created prefix alone is not delivered output.
                            let complete_output =
                                response_bytes as u64 >= evidence.first_billable_byte_end();
                            for frame in &mut delivery_frames {
                                frame.billable = complete_output;
                            }
                        }
                        if let Some(translator) = codex_chat_translator.as_mut() {
                            let mut translated = Vec::with_capacity(delivery_frames.len());
                            for mut frame in delivery_frames {
                                match translator.translate_frame(&frame.bytes) {
                                    Ok(Some(bytes)) => {
                                        frame.bytes = bytes;
                                        frame.output_charged = false;
                                        translated.push(frame);
                                    }
                                    Ok(None) => {}
                                    Err(error_code) => {
                                        codex_chat_translation_error = Some(error_code);
                                        transport_error =
                                            Some(transport_error_with_downstream_precedence(
                                                downstream_closed_observed
                                                    || body_sender.is_closed(),
                                                error_code,
                                            ));
                                        let _ = tokio::time::timeout(
                                            MAX_DOWNSTREAM_SEND_WAIT,
                                            body_sender.send(downstream_stream_failure(
                                                protocol,
                                                is_sse,
                                                responses_streaming_sanitizer.as_ref(),
                                                "upstream response could not be represented as Chat Completions",
                                            )),
                                        )
                                        .await;
                                        break;
                                    }
                                }
                            }
                            if transport_error.is_some() {
                                break;
                            }
                            delivery_frames = translated;
                        }
                        let observed_ms = diagnostic_context.elapsed_millis_at(Instant::now());
                        for frame in &delivery_frames {
                            output_timing.observe(&frame.bytes, frame.terminal, observed_ms);
                        }

                        // A successful Responses terminal is held privately
                        // until EOF validates its tail. Once the receiver is
                        // gone, do not attempt more downstream sends, but do
                        // allow immediately-ready fragments/EOF to complete
                        // that already-started evidence. The next pending read
                        // is interrupted by `body_sender.closed()` above.
                        if downstream_closed_observed
                            && responses_streaming_sanitizer
                                .as_ref()
                                .is_some_and(|sanitizer| sanitizer.has_pending_delivery())
                        {
                            continue;
                        }
                        for mut frame in delivery_frames {
                            if !frame.output_charged
                                && let Some(budget) = _sse_streaming_memory.as_ref()
                            {
                                let Some(bytes) = budget.retain_output(frame.bytes) else {
                                    output_capacity_rejection = Some("delivery_output");
                                    transport_error = Some("upstream_response_memory_capacity");
                                    break;
                                };
                                frame.bytes = bytes;
                            }

                            let frame = match terminal_frames.hold(frame) {
                                Ok(Some(frame)) => frame,
                                Ok(None) => {
                                    terminal_memory.set_bytes(terminal_frames.bytes());
                                    continue;
                                }
                                Err(()) => {
                                    transport_error =
                                        Some(transport_error_with_downstream_precedence(
                                            downstream_closed_observed || body_sender.is_closed(),
                                            "upstream_response_event_batch_too_large",
                                        ));
                                    break;
                                }
                            };
                            match delivery::send_frame(
                                delivery::FrameDelivery {
                                    waits,
                                    sender: &body_sender,
                                    queued: &mut billable_queued,
                                    probe: ((matches!(protocol, Protocol::OpenAiResponses)
                                        || strict_openai_chat_usage
                                        || is_codex_route)
                                        && sse_capture.as_ref().is_some_and(
                                            ResponsesSseCapture::can_confirm_probe_delivery,
                                        ))
                                    .then_some(&mut upstream_attempt),
                                },
                                frame,
                            )
                            .await
                            {
                                Ok(billable) => delivered_billable |= billable,
                                Err(error) => {
                                    transport_error = Some(error);
                                    break;
                                }
                            }
                        }
                        if transport_error.is_some() {
                            if resume_pending_delivery_after_send_disconnect(
                                &mut transport_error,
                                &mut downstream_closed_observed,
                                responses_streaming_sanitizer.as_ref(),
                            ) {
                                // The receiver can disappear after the poll
                                // snapshot, while an earlier part of this same
                                // raw chunk is being delivered. Preserve a
                                // success terminal already held from the rest
                                // of the chunk under the same immediate-ready
                                // and byte-bounded rule used above.
                                continue;
                            }
                            if transport_error == Some("delivery_state") {
                                let _ = tokio::time::timeout(
                                    MAX_DOWNSTREAM_SEND_WAIT,
                                    body_sender.send(downstream_stream_failure(
                                        protocol,
                                        is_sse,
                                        responses_streaming_sanitizer.as_ref(),
                                        "response delivery could not be recorded",
                                    )),
                                )
                                .await;
                            }
                            break;
                        }
                        if downstream_closed_observed {
                            transport_error = Some("downstream_disconnected");
                            break;
                        }
                        if codex_responses_progress_heartbeat
                            && progress_heartbeat_deadline.is_none()
                            && let Some(sanitizer) = responses_streaming_sanitizer.as_ref()
                            && sanitizer.progress_heartbeat().is_some()
                        {
                            progress_heartbeat_deadline = Some(
                                tokio::time::Instant::now()
                                    + CODEX_RESPONSES_PROGRESS_HEARTBEAT_INTERVAL,
                            );
                        }
                        if strict_chat_terminal_ready {
                            break;
                        }
                    }
                    Err(error_code) => {
                        upstream_stream = Box::pin(futures_util::stream::empty());
                        transport_error = Some(transport_error_with_downstream_precedence(
                            downstream_closed_observed || body_sender.is_closed(),
                            error_code,
                        ));
                        let _ = tokio::time::timeout(
                            MAX_DOWNSTREAM_SEND_WAIT,
                            body_sender.send(downstream_stream_failure(
                                protocol,
                                is_sse,
                                responses_streaming_sanitizer.as_ref(),
                                "upstream stream failed",
                            )),
                        )
                        .await;
                        break;
                    }
                }
            }
            drop(upstream_stream);
            if let Some(stage) = output_capacity_rejection {
                tracing::warn!(
                    %request_id,
                    %upstream_account_id,
                    stage,
                    "upstream response output memory unavailable"
                );
                let closed = downstream_closed_observed || body_sender.is_closed();
                transport_error = Some(transport_error_with_downstream_precedence(
                    closed,
                    "upstream_response_memory_capacity",
                ));
                if !closed
                    && is_sse
                    && matches!(
                        protocol,
                        Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact
                    )
                    && !responses_streaming_sanitizer.as_ref().is_some_and(
                        crate::api::sse::ResponsesStreamingSanitizer::has_failed_terminal,
                    )
                {
                    let _ = tokio::time::timeout(
                        MAX_DOWNSTREAM_SEND_WAIT,
                        body_sender.send(Ok(crate::api::sse::safe_failure_event(
                            "upstream_response_memory_capacity",
                            "upstream_response_memory_capacity",
                        ))),
                    )
                    .await;
                }
            }
            stream_phase.finish(
                transport_error.unwrap_or("completed"),
                Some(status.as_u16()),
                Some(response_bytes),
            );
            if let Some(phase) = first_byte.take() {
                phase.finish("no_bytes", Some(status.as_u16()), Some(0));
            }
            let local_response_boundary =
                transport_error.is_some_and(buffered_upstream::is_local_response_boundary);
            let sse_summary = validated_compact
                .as_ref()
                .map(|evidence| {
                    let mut summary = evidence.summary();
                    if !compact_file_eof || transport_error.is_some() {
                        summary.outcome = ResponsesSseOutcome::Incomplete;
                    }
                    summary
                })
                .or_else(|| {
                    sse_capture.map(|capture| {
                        let mut summary =
                            capture.finish_summary_after_local_boundary(local_response_boundary);
                        lifecycle::apply_chat_translation_usage_evidence(
                            &mut summary,
                            codex_chat_translation_error,
                        );
                        summary
                    })
                });
            let incomplete = matches!(
                sse_summary.as_ref().map(|summary| &summary.outcome),
                Some(ResponsesSseOutcome::Incomplete)
            );
            // The original upstream owner drains and seals independently of
            // delivery sanitization, downstream cancellation and financial ACK.
            let terminal_delivery_phase =
                proxy_diagnostics::Phase::new(diagnostic_context, "terminal_delivery");
            let failed = matches!(
                sse_summary.as_ref().map(|summary| &summary.outcome),
                Some(ResponsesSseOutcome::Failed)
            );
            if transport_error.is_none() && (incomplete || (failed && !terminal_frames.is_empty()))
            {
                // A later malformed tail or failure invalidates a held success.
                // Do not ask the sanitizer whether an error was already emitted:
                // that error may itself be held behind the revoked success.
                let _ = tokio::time::timeout(
                    MAX_DOWNSTREAM_SEND_WAIT,
                    body_sender.send(Ok(delivery::invalid_terminal_failure(protocol))),
                )
                .await;
            } else if transport_error.is_none() {
                for frame in terminal_frames.take() {
                    match delivery::send_frame(
                        delivery::FrameDelivery {
                            waits,
                            sender: &body_sender,
                            queued: &mut billable_queued,
                            probe: ((matches!(protocol, Protocol::OpenAiResponses)
                                || strict_openai_chat_usage
                                || is_codex_route)
                                && sse_summary
                                    .as_ref()
                                    .is_some_and(|summary| !summary.usage_invalid))
                            .then_some(&mut upstream_attempt),
                        },
                        frame,
                    )
                    .await
                    {
                        Ok(billable) => delivered_billable |= billable,
                        Err(error) => {
                            transport_error = Some(error);
                            break;
                        }
                    }
                }
            }
            drop(terminal_frames);
            terminal_memory.set_bytes(0);
            drop(terminal_delivery);
            drop(responses_streaming_sanitizer);
            let classification = classify_streaming_terminal(
                status_code,
                protocol,
                is_codex_route,
                transport_error,
                sse_summary.as_ref(),
            );
            // Framing and terminal-delivery buffers are gone once the stream
            // has a final classification. Return their process-wide envelope
            // before routing publication or request settlement can block on
            // database work.
            drop(_sse_streaming_memory.take());
            // This observation never waits on persistence or replays this stream.
            // A success must belong to this same account and validated terminal;
            // another candidate's success cannot erase its overload observation.
            let key_pair_signal = if classification.status_code == 502
                && classification.error_code == Some("server_is_overloaded")
                && sse_summary.as_ref().is_some_and(|summary| summary.supplier_overload_code)
            {
                Some(crate::db::KeyPairSignal::Overload)
            } else if transport_error.is_none() && classification.error_code.is_none()
                && sse_summary.as_ref().is_some_and(|summary|
                    matches!(summary.outcome, ResponsesSseOutcome::Completed { .. })
                    && !summary.protocol_invalid && !summary.observed_protocol_invalid
                    && !summary.usage_invalid)
            {
                Some(crate::db::KeyPairSignal::Recovered)
            } else { None };
            let observed_at = crate::db::unix_millis();
            let mut routing_terminal_pre_published = false;
            if background_state.db.key_pair_signals_enabled()
                && let Some(signal) = key_pair_signal
                && let Some(conversation) = conversation.as_ref()
            {
                let key = conversation.key.clone();
                let session = conversation.hints.session_id.clone();
                let model = public_model.clone();
                let upstream_model = upstream_model.clone();
                let (route_id, account_id) = upstream_attempt.route_assignment();
                let (account_generation, transport_revision) = upstream_attempt.route_epoch();
                let database = background_state.routing_persistence_db.clone();
                routing_terminal_pre_published = background_state.routing_persistence.submit(8192, async move {
                    database.record_key_pair_terminal(crate::db::KeyPairTerminalInput {
                        key: &key, request_id, explicit_session_id: session.as_deref(),
                        model: &model, protocol: protocol.name(), status_code: classification.status_code,
                        error_code: classification.error_code, route_id, account_id,
                        account_generation, transport_revision, signal, observed_at,
                        upstream_model: &upstream_model,
                        endpoint: protocol.path(),
                    }).await
                });
            }
            let routing_terminal_observed_at = conversation
                .as_ref()
                .and_then(|conversation| conversation.hints.session_id.as_ref())
                .map(|_| observed_at);
            if let Some(observed_at) = routing_terminal_observed_at
                && let Some(conversation) = conversation.as_ref()
                && let Some(session_id) = conversation.hints.session_id.as_deref()
            {
                let (model_route_id, upstream_account_id) = upstream_attempt.route_assignment();
                background_state.session_preferences.observe(
                    &background_state,
                    crate::db::SessionRoutingTerminalInput {
                        key: &conversation.key,
                        request_id,
                        explicit_session_id: session_id,
                        model: &public_model,
                        protocol: protocol.name(),
                        status_code: classification.status_code,
                        error_code: classification.error_code,
                        model_route_id: Some(model_route_id),
                        upstream_account_id: Some(upstream_account_id),
                        observed_at,
                    },
                );
                // A key-pair signal already carries the same session terminal.
                if !routing_terminal_pre_published {
                    let database = background_state.routing_persistence_db.clone();
                    let key = conversation.key.clone();
                    let session_id = session_id.to_owned();
                    let public_model = public_model.clone();
                    routing_terminal_pre_published = background_state
                        .routing_persistence
                        .submit(8192, async move {
                            database.record_session_routing_terminal(
                                crate::db::SessionRoutingTerminalInput {
                                    key: &key,
                                    request_id,
                                    explicit_session_id: &session_id,
                                    model: &public_model,
                                    protocol: protocol.name(),
                                    status_code: classification.status_code,
                                    error_code: classification.error_code,
                                    model_route_id: Some(model_route_id),
                                    upstream_account_id: Some(upstream_account_id),
                                    observed_at,
                                },
                            ).await
                        });
                }
            }
            waits.terminal(transport_error.unwrap_or("completed"));
            drop(body_sender);
            terminal_delivery_phase.finish(
                transport_error.unwrap_or("returned"),
                Some(status.as_u16()),
                None,
            );
            let gap_response = background_state.response_body_locator(request_id);
            let stored_response = gap_response.clone();
            let terminal_phase =
                proxy_diagnostics::Phase::new(diagnostic_context, "stream_terminal_settlement");
            let lifecycle_deadline = tokio::time::Instant::now() + MAX_PROXY_FINALIZATION_LIFETIME;
            let finalization = async move {
                #[cfg(test)]
                finalization_test_gate::wait(request_id).await;
                finalize_streaming_lifecycle(StreamingFinalizationInput {
                    output_timing,
                    state: &background_state,
                    status_code,
                    protocol,
                    is_codex_route,
                    codex_retry,
                    upstream_attempt,
                    request_id,
                    reservation,
                    diagnostic_context,
                    input_token_ceiling,
                    output_token_ceiling,
                    output_token_limit,
                    requested_service_tier,
                    conversation,
                    memory: request_memory,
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
                })
                .await;
                // This function handles its own database failures; returned means
                // it settled its work, not proof that persistence succeeded.
                terminal_phase.finish("returned", None, None);
            };
            run_bounded_proxy_lifecycle(lifecycle_deadline, Box::pin(finalization)).await
        });
        let lifecycle_result = lifecycle.await.map_err(|_| "finalization_deadline");
        wait_diagnostics.emit(
            request_id,
            if lifecycle_result.is_err() {
                "lifecycle_deadline"
            } else {
                "lifecycle_returned"
            },
        );
        if let Err(reason) = lifecycle_result {
            tracing::error!(
                %request_id,
                stage = reason,
                "proxy owner or terminal settlement could not continue"
            );
            if pending_terminals.has_claim(request_id) {
                pending_terminals.submit_unobserved(
                    request_id,
                    &deadline_reservation,
                    diagnostic_context.elapsed_millis_at(Instant::now()),
                    (504, "request_lifecycle_timeout"),
                    None,
                    "response_delivery",
                );
                deadline_metrics.observe_proxy_lifecycle_deadline(
                    crate::metrics::ProxyLifecycleDeadlineOutcome::ReconcileFailed,
                );
                drop(_dispatch_permit);
                stream_owner.finish("returned", Some(status.as_u16()), None);
                return;
            }
            match tokio::time::timeout(
                MAX_PROXY_FINALIZATION_LIFETIME,
                deadline_database.expire_proxy_lifecycle_deadline(
                    request_id,
                    deadline_tenant_id,
                    &deadline_reservation,
                    diagnostic_context.elapsed_millis_at(Instant::now()),
                ),
            )
            .await
            .unwrap_or(Err(AppError::internal("proxy_lifecycle_deadline_expiry_timeout")))
            {
                Ok(FinishProxyRequestResult::Finished { .. }) => {
                    deadline_metrics.observe_proxy_lifecycle_deadline(
                        crate::metrics::ProxyLifecycleDeadlineOutcome::Converged,
                    );
                    tracing::warn!(
                        %request_id,
                        error_code = "request_lifecycle_timeout",
                        "proxy lifecycle deadline converged a pending request"
                    );
                }
                Ok(FinishProxyRequestResult::AlreadyFinished { .. }) => {}
                Err(error) => {
                    deadline_metrics.observe_proxy_lifecycle_deadline(
                        crate::metrics::ProxyLifecycleDeadlineOutcome::ReconcileFailed,
                    );
                    tracing::error!(
                        %request_id,
                        error_code = "request_lifecycle_timeout_reconcile_failed",
                        %error,
                        "proxy lifecycle deadline could not converge a pending request"
                    );
                }
            }
        }
        drop(_dispatch_permit);
        stream_owner.finish("returned", Some(status.as_u16()), None);
    }.with_current_subscriber());
    let mut response = Response::builder()
        .status(status)
        .header(REQUEST_ID_HEADER, request_id.to_string());
    if let Some(content_type) = content_type {
        response = response.header(header::CONTENT_TYPE, content_type);
    }
    let mut response = response
        .body(Body::from_stream(ReceiverStream::new(body_receiver)))
        .map_err(|_| AppError::internal("streaming_site_2"))?;
    if !response_headers.is_empty() {
        crate::api::anthropic::append_response_headers(response.headers_mut(), &response_headers);
    }
    Ok(response)
}

#[cfg(test)]
fn chat_usage_capture(is_kimi_route: bool) -> ResponsesSseCapture {
    chat_usage_capture_with_limits(is_kimi_route, crate::provider::SseFramingLimits::default())
}

fn chat_usage_capture_with_limits(
    is_kimi_route: bool,
    limits: crate::provider::SseFramingLimits,
) -> ResponsesSseCapture {
    if is_kimi_route {
        ResponsesSseCapture::for_kimi_chat_usage_with_limits(limits)
    } else {
        ResponsesSseCapture::for_openai_chat_usage_with_limits(limits)
    }
}
