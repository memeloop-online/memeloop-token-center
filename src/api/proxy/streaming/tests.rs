use super::*;

#[test]
fn native_kimi_chat_capture_preserves_documented_cache_usage_without_relaxing_openai() {
    let wire = include_bytes!("../../kimi_transport/fixtures/documented-chat-stream.sse");
    let mut kimi = chat_usage_capture(true);
    kimi.push(wire);
    let summary = kimi.finish_summary();
    assert!(matches!(
        summary.outcome,
        ResponsesSseOutcome::Completed { .. }
    ));
    assert!(!summary.usage_invalid);
    let usage = summary.usage.unwrap();
    assert_eq!(
        (
            usage.input_tokens,
            usage.cached_input_tokens,
            usage.output_tokens
        ),
        (7, 12, 13)
    );
    let mut strict = chat_usage_capture(false);
    strict.push(wire);
    assert!(strict.finish_summary().usage_invalid);
}

#[tokio::test]
async fn ready_upstream_evidence_wins_when_downstream_is_already_closed() {
    let (body_sender, body_receiver) =
        tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    drop(body_receiver);

    match poll_upstream_or_downstream_closed(&body_sender, std::future::ready("terminal")).await {
        DownstreamAwarePoll::Upstream {
            value,
            downstream_closed,
        } => {
            assert_eq!(value, "terminal");
            assert!(
                downstream_closed,
                "the caller must restrict follow-up polls to pending sanitizer evidence"
            );
        }
        DownstreamAwarePoll::DownstreamClosed => {
            panic!("an already-ready terminal item must win the cancellation race")
        }
    }
}

#[tokio::test]
async fn downstream_close_interrupts_a_pending_upstream_poll() {
    let (body_sender, body_receiver) = tokio::sync::mpsc::channel(1);
    drop(body_receiver);

    let result = tokio::time::timeout(
        Duration::from_millis(100),
        poll_upstream_or_downstream_closed(&body_sender, std::future::pending::<()>()),
    )
    .await
    .expect("receiver closure must wake the blocked poll without a wall-clock wait");
    assert!(matches!(result, DownstreamAwarePoll::DownstreamClosed));
}

#[tokio::test(start_paused = true)]
async fn progress_heartbeat_interrupts_a_quiet_upstream() {
    let (body_sender, _body_receiver) = tokio::sync::mpsc::channel(1);
    let heartbeat_at = tokio::time::Instant::now() + Duration::from_secs(15);
    let poll = poll_upstream_downstream_or_progress_heartbeat(
        &body_sender,
        std::future::pending::<()>(),
        Some(heartbeat_at),
    );
    tokio::pin!(poll);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(15)).await;
    assert!(matches!(poll.await, StreamPoll::ProgressHeartbeat));
}

#[test]
fn observed_downstream_close_keeps_cancellation_attribution() {
    for error in [
        "upstream_stream",
        "upstream_stream_read_error",
        "upstream_http2_reset",
        "upstream_http2_goaway",
        "upstream_timeout",
        "upstream_invalid_response",
        "upstream_incomplete_response",
    ] {
        assert_eq!(
            transport_error_with_downstream_precedence(true, error),
            "downstream_disconnected"
        );
        assert_eq!(
            transport_error_with_downstream_precedence(false, error),
            error
        );
    }
}

#[test]
fn send_disconnect_only_finishes_nonempty_pending_terminal_delivery() {
    let completed = b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-ready\",\"usage\":{\"input_tokens\":3,\"output_tokens\":7}}}\n\n";
    let mut sanitizer = crate::api::sse::ResponsesStreamingSanitizer::default();
    assert!(sanitizer.push(completed).unwrap().is_empty());
    assert!(pending_delivery_can_advance(
        Some(&sanitizer),
        completed.len()
    ));
    let mut transport_error = Some("downstream_disconnected");
    let mut downstream_closed = false;
    assert!(resume_pending_delivery_after_send_disconnect(
        &mut transport_error,
        &mut downstream_closed,
        Some(&sanitizer)
    ));
    assert_eq!(transport_error, None);
    assert!(downstream_closed);
    assert!(
        !pending_delivery_can_advance(Some(&sanitizer), 0),
        "empty ready chunks cannot advance framing and must not starve cancellation"
    );
    transport_error = Some("delivery_state");
    downstream_closed = false;
    assert!(!resume_pending_delivery_after_send_disconnect(
        &mut transport_error,
        &mut downstream_closed,
        Some(&sanitizer)
    ));
    assert_eq!(transport_error, Some("delivery_state"));
    assert!(!downstream_closed);

    assert!(!sanitizer.finish().unwrap().is_empty());
    transport_error = Some("downstream_disconnected");
    assert!(!resume_pending_delivery_after_send_disconnect(
        &mut transport_error,
        &mut downstream_closed,
        Some(&sanitizer)
    ));
}

#[tokio::test]
async fn archive_settlement_does_not_own_downstream_eof() {
    let (body_sender, body_receiver) =
        tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    let (release, released) = tokio::sync::oneshot::channel();
    let settlement =
        crate::response_archive_spool::ResponseArchiveSettlement::pending_for_test(released);
    drop(settlement);
    drop(body_sender);
    tokio::task::yield_now().await;
    assert!(
        body_receiver.is_closed(),
        "pending archive work must not retain HTTP delivery ownership"
    );

    release.send(()).unwrap();
    assert!(body_receiver.is_closed());
}

fn batch_limit_chunk() -> Vec<u8> {
    b"data: {}\n\n".repeat(crate::api::limits::MAX_SSE_FRAMES_PER_NETWORK_CHUNK + 1)
}

#[test]
fn batch_limit_without_prior_invalidity_has_no_observed_protocol_violation() {
    let mut capture = ResponsesSseCapture::for_responses();
    assert!(matches!(
        capture.push_delivery_frames(&batch_limit_chunk()),
        Err(crate::api::sse::SseFramerRejection::BatchLimit)
    ));
    let summary = capture.finish_summary();
    assert!(!summary.observed_protocol_invalid);
    assert!(!summary.independently_observed_protocol_invalid);
    assert!(summary.protocol_invalid);
}

#[test]
fn batch_limit_preserves_a_prior_semantic_protocol_violation() {
    let mut capture = ResponsesSseCapture::for_responses();
    capture.push_delivery_frames(b"data: not-json\n\n").unwrap();
    assert!(matches!(
        capture.push_delivery_frames(&batch_limit_chunk()),
        Err(crate::api::sse::SseFramerRejection::BatchLimit)
    ));
    let summary = capture.finish_summary();
    assert!(summary.observed_protocol_invalid);
    assert!(summary.independently_observed_protocol_invalid);
    assert!(summary.protocol_invalid);
}

#[test]
fn event_limit_is_observed_protocol_invalidity() {
    let mut capture = ResponsesSseCapture::for_responses();
    let oversized = vec![b'x'; crate::api::limits::MAX_RESPONSES_SSE_EVENT_BYTES + 1];
    assert!(matches!(
        capture.push_delivery_frames(&oversized),
        Err(crate::api::sse::SseFramerRejection::EventLimit)
    ));
    let summary = capture.finish_summary();
    assert!(summary.observed_protocol_invalid);
    assert!(!summary.independently_observed_protocol_invalid);
    assert!(summary.protocol_invalid);
}

#[test]
fn strict_chat_event_limit_does_not_turn_missing_terminal_usage_into_semantic_evidence() {
    let mut capture = ResponsesSseCapture::for_openai_chat_usage();
    let oversized = vec![b'x'; crate::api::limits::MAX_RESPONSES_SSE_EVENT_BYTES + 1];
    assert!(matches!(
        capture.push_delivery_frames(&oversized),
        Err(crate::api::sse::SseFramerRejection::EventLimit)
    ));
    let summary = capture.finish_summary();
    assert!(summary.usage_invalid);
    assert!(summary.observed_protocol_invalid);
    assert!(!summary.independently_observed_protocol_invalid);
    assert!(summary.protocol_invalid);
}

#[test]
fn chat_capture_uses_the_request_framing_snapshot() {
    let limits = crate::provider::SseFramingLimits {
        event_bytes: 300 * 1024,
        framed_bytes: 320 * 1024,
        terminal_hold_bytes: 320 * 1024,
    };
    let mut event = b"data: ".to_vec();
    event.extend(vec![b'x'; limits.event_bytes]);
    event.extend_from_slice(b"\n\n");
    let mut capture = ResponsesSseCapture::for_openai_chat_usage_with_limits(limits);
    let split = 257 * 1024;
    assert!(
        capture
            .push_delivery_frames(&event[..split])
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        capture.push_delivery_frames(&event[split..]),
        Err(crate::api::sse::SseFramerRejection::EventLimit)
    ));
    let summary = capture.finish_summary();
    assert!(summary.observed_protocol_invalid);
    assert!(!summary.independently_observed_protocol_invalid);
}

#[test]
fn eof_terminal_hold_preserves_framing_budget_across_completed_and_done_chunks() {
    let limits = crate::provider::SseFramingLimits {
        event_bytes: 300 * 1024,
        framed_bytes: 320 * 1024,
        terminal_hold_bytes: 320 * 1024,
    };
    let prefix = b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-eof-policy\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":9,\"output_tokens\":3,\"total_tokens\":12},\"padding\":\"";
    let suffix = b"\"}}\n\n";
    let mut completed = Vec::with_capacity(limits.event_bytes);
    completed.extend_from_slice(prefix);
    completed.extend(vec![b'x'; limits.event_bytes - prefix.len() - suffix.len()]);
    completed.extend_from_slice(suffix);
    assert_eq!(completed.len(), limits.event_bytes);
    let done = b"data: [DONE]\n\n";

    let mut sanitizer = crate::api::sse::ResponsesStreamingSanitizer::with_limits(limits);
    assert!(sanitizer.push(&completed).unwrap().is_empty());
    assert!(sanitizer.push(done).unwrap().is_empty());
    let released = sanitizer.finish().unwrap();
    assert_eq!(released.as_ref(), [completed.as_slice(), done].concat());
    assert!(released.len() > limits.event_bytes);
    assert!(released.len() <= limits.framed_bytes);

    let mut capture = ResponsesSseCapture::for_codex_responses_with_limits(limits);
    let frames = capture.push_delivery_frames(&released).unwrap();
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame.bytes.as_ref())
            .collect::<Vec<_>>(),
        vec![completed.as_slice(), done.as_slice()]
    );
    let summary = capture.finish_summary();
    assert_eq!(
        summary.outcome,
        ResponsesSseOutcome::Completed {
            response_id: Some("resp-eof-policy".to_owned()),
        }
    );
    assert_eq!(summary.usage.unwrap().total_tokens(), 12);
    assert!(!summary.usage_invalid);
    assert!(!summary.protocol_invalid);
}

#[test]
fn codex_capture_accepts_a_fragmented_large_terminal_without_archive_or_billing_pollution() {
    const OBSERVED_LARGE_EVENT_BYTES: usize = 346_759;
    const FRAGMENT_BYTES: usize = 64 * 1024;

    let created =
        b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-large-capture\"}}\n\n";
    let completed_value = json!({
        "type": "response.completed",
        "response": {
            "id": "resp-large-capture",
            "status": "completed",
            "output": [{"type": "message", "text": "x".repeat(OBSERVED_LARGE_EVENT_BYTES)}],
            "usage": {
                "input_tokens": 9,
                "input_tokens_details": {"cached_tokens": 4},
                "output_tokens": 3,
                "total_tokens": 12,
            },
        },
    });
    let completed = format!("event: response.completed\ndata: {completed_value}\n\n").into_bytes();
    assert!(completed.len() > 256 * 1024);
    assert!(completed.len() < crate::api::limits::MAX_RESPONSES_SSE_EVENT_BYTES);

    let mut capture = ResponsesSseCapture::for_codex_responses();
    let mut archived = Vec::new();
    let mut billable_frames = 0;
    for fragment in created
        .as_slice()
        .chunks(FRAGMENT_BYTES)
        .chain(completed.chunks(FRAGMENT_BYTES))
    {
        for frame in capture.push_delivery_frames(fragment).unwrap() {
            billable_frames += usize::from(frame.billable);
            archived.extend_from_slice(&frame.bytes);
        }
    }
    let summary = capture.finish_summary();
    assert_eq!(
        summary.outcome,
        ResponsesSseOutcome::Completed {
            response_id: Some("resp-large-capture".to_owned()),
        }
    );
    assert_eq!(summary.usage.unwrap().total_tokens(), 12);
    assert!(!summary.usage_invalid);
    assert!(!summary.observed_protocol_invalid);
    assert!(!summary.protocol_invalid);
    assert_eq!(billable_frames, 1);
    assert_eq!(
        archived,
        [created.as_slice(), completed.as_slice()].concat()
    );
}

#[test]
fn strict_chat_total_size_boundary_does_not_turn_missing_terminal_usage_into_semantic_evidence() {
    let mut capture = ResponsesSseCapture::for_openai_chat_usage();
    capture
        .push_delivery_frames(
            b"data: {\"id\":\"chatcmpl-size\",\"object\":\"chat.completion.chunk\",\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"valid output\"},\"finish_reason\":null}]}\n\n",
        )
        .unwrap();
    let summary = capture.finish_summary_after_local_boundary(true);
    assert!(summary.usage_invalid);
    assert!(summary.observed_protocol_invalid);
    assert!(!summary.independently_observed_protocol_invalid);
    assert!(summary.protocol_invalid);
}

#[test]
fn strict_chat_valid_prefix_is_not_confused_with_missing_final_usage() {
    let mut capture = ResponsesSseCapture::for_openai_chat_usage();
    let frames = capture.push_delivery_frames(
        b"data: {\"id\":\"chatcmpl-probe\",\"object\":\"chat.completion.chunk\",\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"valid output\"},\"finish_reason\":null}]}\n\n",
    ).unwrap();
    assert!(frames.iter().any(|frame| frame.billable));
    assert!(capture.can_confirm_probe_delivery());
    let summary = capture.finish_summary();
    assert!(
        summary.usage_invalid,
        "final usage is correctly incomplete until DONE"
    );
    assert!(
        summary.observed_protocol_invalid,
        "usage invalidity discovered during finalization remains independent of EOF truncation"
    );
}

#[test]
fn anthropic_message_stop_is_held_until_archive_barrier() {
    let mut capture = ResponsesSseCapture::for_delivery();
    let mut held = delivery::TerminalFrames::default();
    let delivery = capture_sse_delivery(
        Some(&mut capture),
        Bytes::from_static(
            b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hello\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ),
        false,
    ).unwrap();
    let mut immediate = Vec::new();
    for frame in delivery.frames {
        if let Some(frame) = held.hold(frame).unwrap() {
            immediate.extend_from_slice(&frame.bytes);
        }
    }
    assert!(std::str::from_utf8(&immediate).unwrap().contains("hello"));
    assert!(
        !std::str::from_utf8(&immediate)
            .unwrap()
            .contains("message_stop")
    );
    assert!(!held.is_empty());
    assert!(matches!(
        capture.finish_summary().outcome,
        ResponsesSseOutcome::Completed { .. }
    ));
    assert!(held.take()[0].terminal);
}

#[test]
fn invalid_terminals_use_protocol_specific_fixed_errors_without_success() {
    for protocol in [
        Protocol::OpenAiChat,
        Protocol::OpenAiResponses,
        Protocol::AnthropicMessages,
    ] {
        let bytes = delivery::invalid_terminal_failure(protocol);
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains("error"));
        assert!(!text.contains("[DONE]"));
        assert!(!text.contains("response.completed"));
        assert!(!text.contains("message_stop"));
    }
}

#[test]
fn capture_preserves_crlf_continuation_but_drops_post_terminal_control_for_spool() {
    let mut capture = ResponsesSseCapture::for_delivery();
    let chunks = [
        Bytes::from_static(b"data: [DONE]\r\n\r"),
        Bytes::from_static(b"\n: heartbeat\n\n"),
    ];
    let mut archived = Vec::new();
    for chunk in &chunks {
        let delivery = capture_sse_delivery(Some(&mut capture), chunk.clone(), false).unwrap();
        for frame in delivery.frames {
            archived.extend_from_slice(&frame.bytes);
        }
    }
    assert_eq!(archived, b"data: [DONE]\r\n\r\n");
}

#[test]
fn capture_preserves_bare_cr_and_nine_frame_burst_order_for_spool() {
    let mut capture = ResponsesSseCapture::for_delivery();
    let burst = (0..9)
        .map(|i| format!("data: {{\"delta\":\"{i}\"}}\r\r"))
        .collect::<String>();
    let delivery =
        capture_sse_delivery(Some(&mut capture), Bytes::from(burst.clone()), false).unwrap();
    assert_eq!(delivery.frames.len(), 9);
    let archived: Vec<u8> = delivery
        .frames
        .iter()
        .flat_map(|frame| frame.bytes.iter().copied())
        .collect();
    assert_eq!(archived, burst.as_bytes());
}

#[test]
fn terminal_barrier_holds_done_and_split_crlf_but_not_text() {
    let mut capture = ResponsesSseCapture::for_delivery();
    let mut held = delivery::TerminalFrames::default();
    let mut delivered = Vec::new();
    let mut archive = Vec::new();
    for chunk in [
        Bytes::from_static(b"data: {\"delta\":\"text\"}\n\ndata: [DONE]\r\n\r"),
        Bytes::from_static(b"\n"),
    ] {
        let delivery = capture_sse_delivery(Some(&mut capture), chunk, false).unwrap();
        for frame in delivery.frames {
            archive.extend_from_slice(&frame.bytes);
            if let Some(frame) = held.hold(frame).unwrap() {
                delivered.extend_from_slice(&frame.bytes);
            }
        }
    }
    assert_eq!(delivered, b"data: {\"delta\":\"text\"}\n\n");
    assert!(matches!(
        capture.finish_summary().outcome,
        ResponsesSseOutcome::Completed { .. }
    ));
    // This release is called only after the seal/gap acknowledgement in the
    // production lifecycle; archive captures the exact same CRLF wire bytes.
    for frame in held.take() {
        delivered.extend_from_slice(&frame.bytes);
    }
    assert_eq!(delivered, archive);
    assert!(delivered.ends_with(b"data: [DONE]\r\n\r\n"));
    assert!(held.take().is_empty());
}

#[test]
fn terminal_barrier_bounds_the_tail_and_preserves_terminal_billing_class() {
    let mut held = delivery::TerminalFrames::default();
    assert!(
        held.hold(SseDeliveryFrame {
            bytes: Bytes::from_static(b"terminal-output"),
            output_charged: false,
            billable: true,
            terminal: true,
        })
        .unwrap()
        .is_none()
    );
    let frames = held.take();
    assert!(frames[0].billable);
    assert!(
        held.hold(SseDeliveryFrame {
            bytes: Bytes::from(vec![
                b'x';
                crate::api::limits::MAX_RESPONSES_SSE_TERMINAL_HOLD_BYTES
                    + 1
            ]),
            output_charged: false,
            billable: false,
            terminal: true,
        })
        .is_err()
    );
}

#[tokio::test]
async fn thirty_two_live_streams_deliver_small_fragmented_events_and_cancel_cleanly() {
    let budget = std::sync::Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        4 * 1024 * 1024,
    ));
    let ready = std::sync::Arc::new(tokio::sync::Barrier::new(33));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let budget = budget.clone();
        let ready = ready.clone();
        tasks.push(tokio::spawn(async move {
            let request = budget.reservation();
            let allocation = std::sync::Arc::new(crate::gateway_body::memory::SseAllocationBudget::new(
                request.try_reserve_sse_streaming(0).unwrap(),
            ));
            let mut sanitizer = crate::api::sse::ResponsesStreamingSanitizer::default();
            sanitizer.set_allocation_budget(allocation.clone());
            let mut capture = ResponsesSseCapture::for_delivery_with_limits(crate::provider::SseFramingLimits::default());
            capture.set_allocation_budget(allocation.clone());
            let wire = b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-concurrent\"}}\n\n";
            assert!(sanitizer.push(&wire[..wire.len()-1]).unwrap().is_empty());
            let output = sanitizer.push(&wire[wire.len()-1..]).unwrap();
            let frames = capture.push_delivery_frames(&output).unwrap();
            let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
            for frame in frames {
                assert!(frame.output_charged);
                sender.send(frame.bytes).await.unwrap();
            }
            assert!(allocation.reconcile_retained(sanitizer.retained_capacity() + capture.retained_framing_capacity()));
            ready.wait().await;
            let mut delivered = Vec::new();
            drop(sender);
            while let Some(bytes) = receiver.recv().await { delivered.extend_from_slice(&bytes); }
            assert!(std::str::from_utf8(&delivered).unwrap().contains("resp-concurrent"));
            // Cancellation drops parser/capture state with live protocol identity.
        }));
    }
    ready.wait().await;
    assert!(budget.snapshot().0 < 4 * 1024 * 1024);
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(budget.snapshot().0, 0);
}

#[test]
fn replayable_requests_yield_to_an_admitted_responses_terminal() {
    use crate::gateway_body::memory::{ProxyMemoryBudget, SseAllocationBudget};
    let budget = ProxyMemoryBudget::gateway(256 * 1024 * 1024);
    let ingress = budget
        .try_reserve_carrier_ingress(budget.snapshot().3)
        .unwrap();
    let owners: Vec<_> = (0..4096).map(|_| budget.reservation()).collect();
    let mut admitted = 0;
    for request in &owners {
        let Some(scratch) = request.try_reserve_source_json(16_677, 16) else {
            break;
        };
        drop(scratch);
        admitted += 1;
    }
    assert!((512..4096).contains(&admitted));
    // Dispatch exchanges request trees for live streams. Other replays
    // keep trying to take that credit while the upstream bodies arrive.
    let streams: Vec<_> = owners[..512]
        .iter()
        .map(|request| {
            let memory = request.start_sse_streaming();
            request.release_unretained_json();
            memory
        })
        .collect();
    let mut waiting = None;
    for request in &owners[admitted..] {
        let Some(scratch) = request.try_reserve_source_json(16_677, 16) else {
            waiting = Some(request);
            break;
        };
        drop(scratch);
    }
    let waiting = waiting.unwrap();
    let terminal = format!(
        "data: {}\n\n",
        json!({"type":"response.completed","response":{"id":"resp-pressure","status":"completed",
            "output":[],"metadata":{"text":"x".repeat(4096)},
            "usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}})
    );
    let mut pending = Vec::new();
    for memory in streams {
        let allocation = std::sync::Arc::new(SseAllocationBudget::new(memory));
        let mut sanitizer = crate::api::sse::ResponsesStreamingSanitizer::default();
        sanitizer.set_allocation_budget(allocation.clone());
        assert!(sanitizer.push(terminal.as_bytes()).unwrap().is_empty());
        assert!(allocation.reconcile_retained(sanitizer.retained_capacity()));
        pending.push((sanitizer, allocation));
    }
    assert!(!waiting.try_reserve_resident_json(16_677, 16));
    for (mut sanitizer, allocation) in pending {
        let mut capture = ResponsesSseCapture::for_responses();
        capture.set_allocation_budget(allocation);
        let bytes = sanitizer.finish().unwrap();
        let frames = capture.push_delivery_frames(&bytes).unwrap();
        assert_eq!(frames.len(), 1);
        assert!(frames[0].terminal);
        assert_eq!(capture.finish_summary().usage.unwrap().total_tokens(), 3);
    }
    drop(waiting.try_reserve_source_json(16_677, 16).unwrap());
    drop((owners, ingress));
    assert_eq!(budget.snapshot().0, 0);
}

#[test]
fn large_responses_frame_handoff_reuses_finished_parser_credit() {
    const MIB: usize = 1024 * 1024;
    let large_part = format!(
        "event: response.content_part.done\ndata: {}\n\n",
        json!({
            "type": "response.content_part.done",
            "item_id": "msg-pressure",
            "output_index": 0,
            "content_index": 0,
            "part": {"type": "output_text", "text": "x".repeat(5 * MIB), "annotations": []},
        })
    );
    for release_scratch in [false, true] {
        let budget = crate::gateway_body::memory::ProxyMemoryBudget::new(256 * MIB as u64);
        let request = budget.reservation();
        let allocation =
            std::sync::Arc::new(crate::gateway_body::memory::SseAllocationBudget::new(
                request.try_reserve_sse_streaming(0).unwrap(),
            ));
        let mut sanitizer = crate::api::sse::ResponsesStreamingSanitizer::default();
        sanitizer.set_allocation_budget(allocation.clone());
        let mut capture = ResponsesSseCapture::for_responses();
        capture.set_allocation_budget(allocation.clone());
        let terminal_frames = delivery::TerminalFrames::default();
        let created = sanitizer
            .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-pressure\"}}\n\n")
            .unwrap();
        capture.push_delivery_frames(&created).unwrap();
        drop(created);
        assert!(allocation.reconcile_retained(live_sse_parser_bytes(
            Some(&sanitizer),
            Some(&capture),
            &terminal_frames,
        )));

        let sanitized = sanitizer.push(large_part.as_bytes()).unwrap();
        assert_eq!(sanitized.as_ref(), large_part.as_bytes());
        let blocker = budget.reservation();
        let (used, capacity, _, _) = budget.snapshot();
        assert!(blocker.try_grow(capacity - used - 8 * MIB, 1));
        if release_scratch {
            assert!(allocation.reconcile_retained(live_sse_parser_bytes(
                Some(&sanitizer),
                Some(&capture),
                &terminal_frames,
            )));
        }
        let captured = capture.push_delivery_frames(&sanitized);
        if !release_scratch {
            assert!(matches!(
                captured,
                Err(crate::api::sse::SseFramerRejection::MemoryCapacity)
            ));
            continue;
        }
        let frames = captured.unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].bytes.as_ref(), large_part.as_bytes());
        drop(frames);
        drop(sanitized);
        drop(blocker);
        assert!(allocation.reconcile_retained(live_sse_parser_bytes(
            Some(&sanitizer),
            Some(&capture),
            &terminal_frames,
        )));
        assert!(
            sanitizer
                .push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-pressure\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n")
                .unwrap()
                .is_empty()
        );
        let mut delivery = ResponsesTerminalDelivery::default();
        assert_eq!(
            delivery.finish_at_eof(Some(&mut sanitizer)),
            TerminalEof::Flush
        );
        let terminal = delivery.take_pending().unwrap();
        let frames = capture.push_delivery_frames(&terminal).unwrap();
        assert_eq!(frames.len(), 1);
        assert!(frames[0].terminal);
        let summary = capture.finish_summary();
        assert!(matches!(
            summary.outcome,
            ResponsesSseOutcome::Completed { .. }
        ));
        assert_eq!(summary.usage.unwrap().total_tokens(), 3);
        drop(frames);
        drop(terminal);
        drop(sanitizer);
        drop(allocation);
        assert_eq!(budget.snapshot().0, 0);
    }
}
