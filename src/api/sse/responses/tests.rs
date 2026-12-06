use super::*;

use crate::api::limits::{
    MAX_RESPONSES_SSE_EVENT_BYTES, MAX_RESPONSES_SSE_TERMINAL_HOLD_BYTES, MAX_SSE_FIELDS_PER_EVENT,
    MAX_SSE_FRAMED_BYTES_PER_NETWORK_CHUNK, MAX_SSE_FRAMES_PER_NETWORK_CHUNK,
};

fn event_with_field_count(fields: usize) -> Vec<u8> {
    let mut event = b"x\n".repeat(fields);
    event.push(b'\n');
    event
}

#[test]
fn sanitizer_preserves_failure_explanation_and_rejects_terminal_conflicts() {
    let failed = concat!(
        "event: response.failed\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"provider-secret\",\"token\":\"secret-token\"}}}\n\n",
        ": Authorization: failure-comment-secret\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"post-terminal-secret\"}\n\n",
        "data: [DONE]\n\n"
    );
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    let mut output = Vec::new();
    for byte in failed.as_bytes() {
        output.extend_from_slice(&sanitizer.push(&[*byte]).unwrap());
    }
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("provider-secret"));
    for secret in [
        "secret-token",
        "failure-comment-secret",
        "post-terminal-secret",
    ] {
        assert!(!output.contains(secret));
    }

    let mut conflict = ResponsesStreamingSanitizer::default();
    assert!(conflict
        .push(
            b"event: response.failed\ndata: {\"type\":\"response.completed\",\"response\":{}}\n\n",
        )
        .is_err());
    let mut after_completed = ResponsesStreamingSanitizer::default();
    after_completed
        .push(
            b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-complete\"}}\n\n",
        )
        .unwrap();
    assert!(
        after_completed
            .push(b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"secret\"}\n\n")
            .is_err()
    );

    let mut unknown_field = ResponsesStreamingSanitizer::default();
    let mut output = unknown_field
        .push(
            concat!(
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp\"}}\n\n",
                "<html>post-admission-secret</html>\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp\"}}\n\n"
            )
            .as_bytes(),
        )
        .unwrap()
        .to_vec();
    output.extend_from_slice(&unknown_field.finish().unwrap());
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("response.created"));
    assert!(output.contains("response.completed"));
    assert!(!output.contains("post-admission-secret"));

    let mut duplicate_event = ResponsesStreamingSanitizer::default();
    assert!(
        duplicate_event
            .push(
                concat!(
                    "event: provider-secret\n",
                    "event: response.created\n",
                    "data: {\"type\":\"response.created\",\"response\":{}}\n\n"
                )
                .as_bytes(),
            )
            .is_err()
    );

    let mut done = ResponsesStreamingSanitizer::default();
    done.push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-done\"}}\n\n")
        .unwrap();
    assert!(
        done.push(b"event: provider-secret\ndata: [DONE]\n\n")
            .unwrap()
            .is_empty()
    );
    let output = done.finish().unwrap();
    assert!(output.ends_with(b"data: [DONE]\n\n"));
}

#[test]
fn safe_failure_is_an_explicit_failed_terminal_without_a_fabricated_identity() {
    let mut framer = BoundedSseFramer::default();
    let batch = framer.push(&safe_failure_event("upstream_rejected", "response_failed"));
    assert!(batch.rejection.is_none());
    assert_eq!(batch.events.len(), 1);
    let (event_name, data) = parse_sse_event(&batch.events[0]).unwrap();
    assert_eq!(event_name.as_deref(), Some("response.failed"));
    let payload: Value = serde_json::from_slice(&data.unwrap()).unwrap();
    assert_eq!(payload["type"], "response.failed");
    assert_eq!(payload["response"]["status"], "failed");
    assert_eq!(payload["response"]["error"]["code"], "upstream_rejected");
    assert!(
        payload["response"]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("上游")
    );
    assert!(
        payload["response"]["error"]["message_en"]
            .as_str()
            .unwrap()
            .contains("upstream request failed")
    );
    assert!(
        payload["response"]["error"]["message_en"]
            .as_str()
            .unwrap()
            .contains("response_failed")
    );
    assert!(payload.pointer("/response/id").is_none());
}

#[test]
fn sanitizer_preserves_client_recovery_codes_and_original_provider_details() {
    for code in [
        "context_length_exceeded",
        "insufficient_quota",
        "usage_not_included",
        "invalid_prompt",
        "misalignment_policy_violation",
        "cyber_policy",
        "bio_policy",
        "server_is_overloaded",
        "slow_down",
        "server_overloaded",
        "rate_limit_exceeded",
    ] {
        for event_type in ["response.failed", "response.error", "error"] {
            let error = serde_json::json!({
                "code": code,
                "type": "provider-secret-type",
                "message": "Authorization: Bearer provider-secret",
                "param": "secret-param",
                "token": "secret-token",
            });
            let event = if event_type == "error" {
                serde_json::json!({"type": event_type, "error": error})
            } else {
                serde_json::json!({"type": event_type, "response": {"error": error}})
            };
            let input = format!("event: {event_type}\ndata: {event}\n\n");
            let mut sanitizer = ResponsesStreamingSanitizer::default();
            let mut output = Vec::new();
            for byte in input.bytes() {
                output.extend_from_slice(&sanitizer.push(&[byte]).unwrap());
            }
            output.extend_from_slice(&sanitizer.finish().unwrap());
            let mut framer = BoundedSseFramer::default();
            let batch = framer.push(&output);
            assert!(batch.rejection.is_none());
            assert_eq!(batch.events.len(), 1);
            let (_, data) = parse_sse_event(&batch.events[0]).unwrap();
            let payload: Value = serde_json::from_slice(&data.unwrap()).unwrap();
            assert_eq!(payload["type"], "response.failed");
            assert_eq!(payload["response"]["status"], "failed");
            assert_eq!(
                payload["response"]["error"]["code"],
                crate::supplier_error::SafeReason::from_code(code)
                    .unwrap()
                    .client_code()
            );
            assert!(payload.pointer("/response/id").is_none());
            let text = String::from_utf8(output).unwrap();
            assert!(!text.contains("secret-token"));
            assert!(!text.contains("provider-secret"));
            assert!(text.contains("secret-param"));
            assert_eq!(payload["response"]["error"]["mtc_provider_code"], code);
            let mut expected = event.clone();
            let error = if event_type == "error" {
                &mut expected["error"]
            } else {
                &mut expected["response"]["error"]
            };
            error.as_object_mut().unwrap().remove("token");
            error["message"] = serde_json::json!("Authorization: Bearer [redacted]");
            error["type"] = serde_json::json!("[redacted]-type");
            assert_eq!(
                payload["response"]["error"]["mtc_provider_details"],
                expected
            );
        }
    }
}

#[test]
fn sanitizer_preserves_unknown_codes_but_redacts_credentials_from_details() {
    for code in [
        serde_json::json!("future_provider_code"),
        serde_json::json!("context_length_exceeded_extension"),
        serde_json::json!("CONTEXT_LENGTH_EXCEEDED"),
        serde_json::json!({"future_code": "ordinary extension"}),
        Value::Null,
    ] {
        let event = serde_json::json!({
            "type": "response.failed",
            "response": {"error": {
                "code": code, "message": "ordinary provider explanation synthetic-credential",
                "token": "synthetic-credential", "extension": "echo synthetic-credential"
            }},
        });
        let original = event.clone();
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        let output = sanitizer
            .push(format!("data: {event}\n\n").as_bytes())
            .unwrap();
        let text = String::from_utf8(output.to_vec()).unwrap();
        let data = text
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let projected: Value = serde_json::from_str(data).unwrap();
        let error = &projected["response"]["error"];
        assert_eq!(error["code"], code.as_str().unwrap_or("upstream_rejected"));
        assert_eq!(error["message"], "ordinary provider explanation [redacted]");
        let details = &error["mtc_provider_details"]["response"]["error"];
        assert_eq!(details["code"], code);
        assert_eq!(details["extension"], "echo [redacted]");
        assert!(details.get("token").is_none());
        assert!(!text.contains("synthetic-credential"));
        if code.is_string() {
            assert_eq!(error["mtc_provider_code"], code);
        }
        assert_eq!(event, original);
    }
}

#[test]
fn real_policy_rejection_after_progress_remains_a_terminal_client_policy_error() {
    // Real production replay: created -> in_progress -> metadata -> error.
    // Codex recognizes this exact code as MisalignmentPolicyViolation. A generic
    // upstream_rejected instead becomes a retryable Stream error.
    let input = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-policy\"}}\n\n",
        "data: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp-policy\"}}\n\n",
        "data: {\"type\":\"response.metadata\",\"response_id\":\"resp-policy\"}\n\n",
        "event: error\n",
        "data: {\"type\":\"error\",\"error\":{\"code\":\"misalignment_policy_violation\",",
        "\"type\":\"invalid_request_error\",\"message\":\"This request was blocked by our safety systems. Reason: Potentially unintended activity.\",",
        "\"misalignment\":{\"detail\":\"provider explanation\",\"token\":\"provider-credential-canary\",\"echo\":\"echo provider-credential-canary\"}}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"post-terminal-secret\"}\n\n"
    );
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    let mut output = sanitizer.push(input.as_bytes()).unwrap().to_vec();
    output.extend_from_slice(&sanitizer.finish().unwrap());
    let text = String::from_utf8(output).unwrap();
    let mut failures = text
        .split("\n\n")
        .filter_map(|frame| frame.strip_prefix("event: response.failed\ndata: "));
    let failure: Value = serde_json::from_str(failures.next().expect("failed SSE event")).unwrap();
    assert!(failures.next().is_none());
    assert_eq!(text.matches("event: response.failed").count(), 1);
    assert_eq!(failure["type"], "response.failed");
    assert_eq!(failure["response"]["status"], "failed");
    let error = &failure["response"]["error"];
    assert_eq!(error["code"], "misalignment_policy_violation");
    assert_eq!(
        error["message"],
        "This request was blocked by our safety systems. Reason: Potentially unintended activity."
    );
    let details = &error["mtc_provider_details"]["error"]["misalignment"];
    assert_eq!(details["detail"], "provider explanation");
    assert_eq!(details["echo"], "echo [redacted]");
    assert!(details.get("token").is_none());
    for forbidden in [
        "upstream_rejected",
        "provider-credential-canary",
        "post-terminal-secret",
        "response.completed",
        "[DONE]",
    ] {
        assert!(!text.contains(forbidden));
    }
}

#[test]
fn sanitizer_sends_connection_comments_until_downstream_terminal_release() {
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert!(sanitizer.progress_heartbeat().is_none());

    sanitizer
        .push(
            b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-heartbeat\",\"model\":\"upstream-secret\",\"metadata\":{\"secret\":\"do-not-copy\"}}}\n\n",
        )
        .unwrap();
    let heartbeat = sanitizer.progress_heartbeat().unwrap();
    assert_eq!(heartbeat.as_ref(), b": keep-alive\n\n");
    assert!(!String::from_utf8_lossy(&heartbeat).contains("response.in_progress"));
    assert!(!String::from_utf8_lossy(&heartbeat).contains("resp-heartbeat"));

    sanitizer
        .push(
            b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-heartbeat\"}}\n\n",
        )
        .unwrap();
    assert!(sanitizer.progress_heartbeat().is_some());
    assert!(!sanitizer.finish().unwrap().is_empty());
    assert!(sanitizer.progress_heartbeat().is_none());

    let mut terminal_only = ResponsesStreamingSanitizer::default();
    assert!(
        terminal_only
            .push(
                b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-terminal-only\"}}\n\n",
            )
            .unwrap()
            .is_empty()
    );
    let heartbeat = terminal_only.progress_heartbeat().unwrap();
    assert_eq!(heartbeat.as_ref(), b": keep-alive\n\n");
    assert!(!terminal_only.finish().unwrap().is_empty());
    assert!(terminal_only.progress_heartbeat().is_none());

    let mut failed = ResponsesStreamingSanitizer::default();
    failed
        .push(
            b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-failed-heartbeat\"}}\n\n",
        )
        .unwrap();
    assert!(failed.progress_heartbeat().is_some());
    failed
        .push(
            b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed-heartbeat\",\"error\":{\"message\":\"private\"}}}\n\n",
        )
        .unwrap();
    assert!(failed.progress_heartbeat().is_none());
}

#[test]
fn failed_terminal_drops_a_bare_secret_event_before_done() {
    let stream = concat!(
        "event: response.failed\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed\",\"error\":{\"message\":\"provider-secret\"}}}\n\n",
        "event: Authorization-Bearer-bare-event-secret\n\n",
        "data: [DONE]\n\n"
    );
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    let mut output = Vec::new();
    for chunk in stream.as_bytes().chunks(7) {
        output.extend_from_slice(&sanitizer.push(chunk).unwrap());
    }
    output.extend_from_slice(&sanitizer.finish().unwrap());
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("provider-secret"));
    assert!(output.contains("data: [DONE]"));
    assert!(!output.contains("bare-event-secret"));
}

#[test]
fn sanitizer_preserves_bare_cr_and_cross_chunk_crlf_boundaries() {
    let created =
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-boundary\"}}\r\r";

    let mut bare_cr = ResponsesStreamingSanitizer::default();
    assert_eq!(bare_cr.push(created).unwrap().as_ref(), created);
    assert!(bare_cr.saw_protocol_event());
    assert!(bare_cr.is_complete());

    let mut split_crlf = ResponsesStreamingSanitizer::default();
    let mut output = split_crlf.push(created).unwrap().to_vec();
    assert!(split_crlf.saw_protocol_event());
    output.extend_from_slice(&split_crlf.push(b"\n").unwrap());
    let mut expected = created.to_vec();
    expected.push(b'\n');
    assert_eq!(output, expected);
    assert!(split_crlf.is_complete());
}

#[test]
fn sanitizer_bounds_each_event_not_the_network_chunk() {
    // Keep the complete batch within the independent decoder-product caps.
    // The property under test is that an otherwise bounded network chunk may
    // exceed the per-event cap, not that it may bypass the batch cap.
    let mut event =
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp\"},\"padding\":\""
            .to_vec();
    event.extend_from_slice(&[b'x'; 512]);
    event.extend_from_slice(b"\"}\n\n");
    const LEGACY_EVENT_LIMIT: usize = 256 * 1024;
    let repeats = LEGACY_EVENT_LIMIT / event.len() + 1;
    let network_chunk = event.repeat(repeats);
    assert!(network_chunk.len() > LEGACY_EVENT_LIMIT);
    assert!(network_chunk.len() <= MAX_SSE_FRAMED_BYTES_PER_NETWORK_CHUNK);
    assert!(repeats <= MAX_SSE_FRAMES_PER_NETWORK_CHUNK);
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    let output = sanitizer.push(&network_chunk).unwrap();
    assert_eq!(output.as_ref(), network_chunk);
    assert!(sanitizer.is_complete());

    let mut oversized = ResponsesStreamingSanitizer::default();
    let first = vec![b'x'; MAX_RESPONSES_SSE_EVENT_BYTES / 2];
    let second = vec![b'x'; MAX_RESPONSES_SSE_EVENT_BYTES / 2 + 1];
    assert!(oversized.push(&first).is_ok());
    assert_eq!(
        oversized.push(&second),
        Err("upstream_response_event_too_large")
    );
}

#[test]
fn sanitizer_accepts_a_fragmented_real_responses_terminal_above_the_legacy_limit() {
    const OBSERVED_LARGE_EVENT_BYTES: usize = 346_759;
    const FRAGMENT_BYTES: usize = 64 * 1024;

    let created =
        b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-large\"}}\n\n";
    let completed_value = json!({
        "type": "response.completed",
        "response": {
            "id": "resp-large",
            "status": "completed",
            "output": [{
                "type": "message",
                "role": "assistant",
                "content": [{
                    "type": "output_text",
                    "text": "x".repeat(OBSERVED_LARGE_EVENT_BYTES),
                }],
            }],
            "usage": {
                "input_tokens": 2,
                "output_tokens": 3,
                "total_tokens": 5,
            },
        },
    });
    let completed = format!("event: response.completed\ndata: {completed_value}\n\n").into_bytes();
    assert!(completed.len() > 256 * 1024);
    assert!(completed.len() < MAX_RESPONSES_SSE_EVENT_BYTES);

    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert_eq!(sanitizer.push(created).unwrap().as_ref(), created);
    for fragment in completed.chunks(FRAGMENT_BYTES) {
        assert!(sanitizer.push(fragment).unwrap().is_empty());
    }
    let released = sanitizer.finish().unwrap();
    assert_eq!(released.as_ref(), completed.as_slice());
    assert!(sanitizer.is_complete());
}

#[test]
fn sanitizer_uses_the_request_terminal_hold_snapshot() {
    let limits = crate::provider::SseFramingLimits {
        event_bytes: 300 * 1024,
        framed_bytes: 320 * 1024,
        terminal_hold_bytes: 300 * 1024,
    };
    let completed = format!(
        "data: {}\n\n",
        json!({
            "type": "response.completed",
            "response": {"id": "resp-policy", "padding": "x".repeat(limits.terminal_hold_bytes)},
        })
    );
    let mut sanitizer = ResponsesStreamingSanitizer::with_limits(limits);
    assert_eq!(
        sanitizer.push(completed.as_bytes()),
        Err("upstream_response_event_too_large")
    );

    let mut terminal_limited =
        ResponsesStreamingSanitizer::with_limits(crate::provider::SseFramingLimits {
            event_bytes: 320 * 1024,
            ..limits
        });
    assert_eq!(
        terminal_limited.push(completed.as_bytes()),
        Err("upstream_response_terminal_too_large")
    );
}

#[test]
fn sanitizer_accepts_exact_field_limit_and_rejects_the_next_without_delivery() {
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert!(
        sanitizer
            .push(&event_with_field_count(MAX_SSE_FIELDS_PER_EVENT))
            .is_ok()
    );

    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert_eq!(
        sanitizer.push(&event_with_field_count(MAX_SSE_FIELDS_PER_EVENT + 1)),
        Err("upstream_response_event_too_large")
    );
}

#[test]
fn sanitizer_accepts_only_blank_lines_after_a_framed_terminal_event() {
    for stream in [
        b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-terminal\"}}\n\n\n".as_slice(),
        b"event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-terminal\"}}\r\n\r\n\r\n".as_slice(),
    ] {
        for split in 0..=stream.len() {
            let mut sanitizer = ResponsesStreamingSanitizer::default();
            let mut output = sanitizer.push(&stream[..split]).unwrap().to_vec();
            output.extend_from_slice(&sanitizer.push(&stream[split..]).unwrap());
            output.extend_from_slice(&sanitizer.finish().unwrap());
            assert!(String::from_utf8(output).unwrap().contains("response.completed"));
            assert!(sanitizer.is_complete(), "split at byte {split}");
        }
    }

    let mut partial = ResponsesStreamingSanitizer::default();
    partial
        .push(b"data: {\"type\":\"response.created\"}")
        .unwrap();
    assert!(!partial.is_complete());

    let mut trailing_partial = ResponsesStreamingSanitizer::default();
    trailing_partial
        .push(
            b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-terminal\"}}\n\n\ndata:",
        )
        .unwrap();
    assert!(!trailing_partial.is_complete());
}

#[test]
fn idle_comments_are_redacted_immediately_and_control_tails_keep_terminal_complete() {
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert_eq!(
        sanitizer
            .push(b": Authorization: provider-secret\r\n")
            .unwrap()
            .as_ref(),
        b": heartbeat\r\n"
    );
    assert!(sanitizer.is_complete());

    let completed =
        b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-comment\"}}\n\n";
    assert!(sanitizer.push(completed).unwrap().is_empty());
    assert!(
        sanitizer
            .push(b": provider diagnostic\n")
            .unwrap()
            .is_empty()
    );
    assert!(
        sanitizer
            .push(b"id: ignored\nretry: 1\n")
            .unwrap()
            .is_empty()
    );
    let held = sanitizer.finish().unwrap();
    assert!(String::from_utf8_lossy(&held).contains("response.completed"));
    assert!(!String::from_utf8_lossy(&held).contains("provider diagnostic"));
}

#[test]
fn terminal_hold_releases_only_after_complete_eof_framing_and_is_bounded() {
    let completed = b"event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-hold\"}}\r\n\r\n";
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert!(sanitizer.push(completed).unwrap().is_empty());
    assert!(sanitizer.has_pending_delivery());
    assert!(sanitizer.push(b"data: [DONE]\r\n\r\n").unwrap().is_empty());
    assert!(sanitizer.has_pending_delivery());
    let terminal = sanitizer.finish().unwrap();
    assert!(!sanitizer.has_pending_delivery());
    assert!(String::from_utf8_lossy(&terminal).contains("response.completed"));
    assert!(terminal.ends_with(b"data: [DONE]\r\n\r\n"));

    let mut trailing = ResponsesStreamingSanitizer::default();
    assert!(trailing.push(completed).unwrap().is_empty());
    assert!(trailing.push(b"data: truncated").unwrap().is_empty());
    assert_eq!(trailing.finish(), Err("upstream_incomplete_response"));

    let mut hold = ResponseTerminalHold::default();
    hold.begin();
    assert_eq!(
        hold.append(&vec![b'x'; MAX_RESPONSES_SSE_TERMINAL_HOLD_BYTES + 1]),
        Err("upstream_response_terminal_too_large")
    );
}

#[test]
fn sanitizer_rejects_bad_ids_and_bare_lifecycle_events_before_terminal_delivery() {
    let created = b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-a\"}}\n\n";
    for (terminal, expected) in [
        (
            b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-b\"}}\n\n"
                .as_slice(),
            "upstream_response_terminal_conflict",
        ),
        (
            b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n".as_slice(),
            "upstream_incomplete_response",
        ),
    ] {
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        let prior = sanitizer.push(created).unwrap();
        assert!(
            !String::from_utf8(prior.to_vec())
                .unwrap()
                .contains("response.completed")
        );
        assert_eq!(sanitizer.push(terminal), Err(expected));
    }

    let mut bare = ResponsesStreamingSanitizer::default();
    assert_eq!(
        bare.push(b"event: response.completed\n\n"),
        Err("upstream_invalid_response")
    );

    for lifecycle in [
        "response.queued",
        "response.created",
        "response.in_progress",
    ] {
        let missing_id = format!("data: {{\"type\":\"{lifecycle}\",\"response\":{{}}}}\n\n");
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        assert_eq!(
            sanitizer.push(missing_id.as_bytes()),
            Err("upstream_incomplete_response")
        );

        let non_string_id =
            format!("data: {{\"type\":\"{lifecycle}\",\"response\":{{\"id\":42}}}}\n\n");
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        assert_eq!(
            sanitizer.push(non_string_id.as_bytes()),
            Err("upstream_invalid_response")
        );
    }

    let mut item_before_id = ResponsesStreamingSanitizer::default();
    assert_eq!(
        item_before_id.push(
            b"data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"item-secret\"}}\n\n",
        ),
        Err("upstream_invalid_response")
    );
}

#[test]
fn sanitizer_drops_opaque_metadata_before_response_lifecycle() {
    for metadata_type in [
        "codex.response.metadata",
        "responsesapi.websocket_timing.extra",
        "foreign.provider.metadata",
    ] {
        for include_matching_event_name in [true, false] {
            let mut sanitizer = ResponsesStreamingSanitizer::default();
            let metadata = if include_matching_event_name {
                format!(
                    "event: {metadata_type}\ndata: {{\"type\":\"{metadata_type}\",\"provider_secret\":\"must-not-forward\"}}\n\n"
                )
            } else {
                format!(
                    "data: {{\"type\":\"{metadata_type}\",\"provider_secret\":\"must-not-forward\"}}\n\n"
                )
            };
            assert!(sanitizer.push(metadata.as_bytes()).unwrap().is_empty());
            assert!(!sanitizer.saw_protocol_event());

            let mut output = sanitizer
            .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-metadata\"}}\n\n")
            .unwrap()
            .to_vec();
            assert!(sanitizer.saw_protocol_event());
            assert!(sanitizer
            .push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-metadata\"}}\n\ndata: [DONE]\n\n")
            .unwrap()
            .is_empty());
            output.extend_from_slice(&sanitizer.finish().unwrap());
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains("response.created"));
            assert!(output.contains("response.completed"));
            assert!(output.contains("data: [DONE]"));
            assert!(!output.contains("must-not-forward"));
        }
    }

    let mut mismatched = ResponsesStreamingSanitizer::default();
    assert_eq!(
        mismatched.push(
            b"event: other.provider.metadata\ndata: {\"type\":\"foreign.provider.metadata\",\"provider_secret\":\"must-not-forward\"}\n\n"
        ),
        Err("upstream_invalid_response")
    );
    assert_eq!(mismatched.last_rejection_stage(), "event_type_mismatch");
}

#[test]
fn sanitizer_drops_response_metadata_before_response_identity() {
    let mut sanitizer = ResponsesStreamingSanitizer::default();
    assert!(sanitizer
        .push(
            b"event: response.metadata\ndata: {\"type\":\"response.metadata\",\"response_id\":\"resp-metadata\"}\n\n",
        )
        .unwrap()
        .is_empty());
    assert!(!sanitizer.saw_protocol_event());

    let mut output = sanitizer
        .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-metadata\"}}\n\n")
        .unwrap()
        .to_vec();
    assert!(sanitizer
        .push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-metadata\"}}\n\ndata: [DONE]\n\n")
        .unwrap()
        .is_empty());
    output.extend_from_slice(&sanitizer.finish().unwrap());
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("response.created"));
    assert!(output.contains("response.completed"));
    assert!(output.contains("data: [DONE]"));
    assert!(!output.contains("response.metadata"));

    for metadata in [
        b"data: {\"type\":\"response.metadata.extra\",\"response_id\":\"resp-metadata\"}\n\n"
            .as_slice(),
        b"event: response.created\ndata: {\"type\":\"response.metadata\",\"response_id\":\"resp-metadata\"}\n\n"
            .as_slice(),
    ] {
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        assert_eq!(
            sanitizer.push(metadata),
            Err("upstream_invalid_response"),
        );
    }
}

#[test]
fn sanitizer_rejection_stages_are_static_and_content_free() {
    let cases = [
        (
            b"data: {not-json}\n\n".as_slice(),
            "upstream_invalid_response",
            "json",
        ),
        (
            b"data: []\n\n".as_slice(),
            "upstream_invalid_response",
            "payload_shape",
        ),
        (
            b"data: {}\n\n".as_slice(),
            "upstream_invalid_response",
            "payload_schema",
        ),
        (
            b"data: {\"type\":false}\n\n".as_slice(),
            "upstream_invalid_response",
            "payload_schema",
        ),
        (
            b"event: response.created\ndata: {\"type\":\"response.queued\",\"response\":{\"id\":\"resp-mismatch\"}}\n\n"
                .as_slice(),
            "upstream_invalid_response",
            "event_type_mismatch",
        ),
        (
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"must-not-log\"}\n\n"
                .as_slice(),
            "upstream_invalid_response",
            "response_identity",
        ),
    ];
    for (stream, code, stage) in cases {
        let mut sanitizer = ResponsesStreamingSanitizer::default();
        assert_eq!(sanitizer.push(stream), Err(code));
        assert_eq!(sanitizer.last_rejection_stage(), stage);
        assert!(!sanitizer.last_rejection_stage().contains("must-not-log"));
    }

    let mut eof = ResponsesStreamingSanitizer::default();
    eof.push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-eof\"}}")
        .unwrap();
    assert_eq!(eof.finish(), Err("upstream_incomplete_response"));
    assert_eq!(eof.last_rejection_stage(), "eof_incomplete");

    let mut missing_terminal = ResponsesStreamingSanitizer::default();
    missing_terminal
        .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-clean-eof\"}}\n\n")
        .unwrap();
    assert_eq!(
        missing_terminal.finish(),
        Err("upstream_eof_without_terminal")
    );
    assert_eq!(
        missing_terminal.last_rejection_stage(),
        "eof_without_terminal"
    );
}
