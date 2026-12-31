use std::time::Duration;

use axum::{body::Body, response::Response};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, StatusCode, header};
use serde_json::{Value, json};

use super::upstream_response::UpstreamResponse;
use super::{
    AppError, AppState, BufferedRequest, ProxyRequestUpstreamAttribution, ResolvedUpstream, routing,
};
use crate::model::RequestTerminalCause;

pub(super) const MAX_ERROR_BYTES: usize = 16 * 1024;
pub(super) const MAX_ERROR_WAIT: Duration = Duration::from_secs(5);

pub(in crate::api) struct Rejection {
    pub(in crate::api) body: Bytes,
    pub(super) terminal_cause: Option<RequestTerminalCause>,
    pub(super) model_rejected: bool,
}

pub(super) type PreviewArchive<'a> = Option<(&'a AppState, crate::db::ArchiveSpoolIdentity)>;

pub(super) fn supersede(held: &mut Option<Box<RetainedResponse<'_>>>) {
    if let Some(previous) = held.take() {
        previous.discard();
    }
}

/// Both a retry and a standby keep the real response until another send.
/// Cancellation archives the original; only a new attempt supersedes it.
pub(super) struct RetainedResponse<'a> {
    archive: PreviewArchive<'a>,
    attempt: crate::archive::RawResponseAttempt,
    result: Option<routing::ProxyRouteResponse>,
    diagnostic: Option<Rejection>,
}

impl<'a> RetainedResponse<'a> {
    pub(super) fn hold(
        archive: PreviewArchive<'a>,
        route: &ResolvedUpstream,
        outbound_attempt: usize,
        subattempt: u8,
        result: routing::ProxyRouteResponse,
        diagnostic: Option<Rejection>,
    ) -> Box<Self> {
        Box::new(Self {
            archive,
            attempt: crate::archive::RawResponseAttempt {
                upstream_account_id: route.account_id,
                model_route_id: route.route_id,
                status_code: result.response.status().as_u16(),
                outbound_attempt,
                subattempt,
            },
            result: Some(result),
            diagnostic,
        })
    }

    pub(super) fn take(&mut self) -> routing::ProxyRouteResponse {
        self.result.take().expect("retained response")
    }

    pub(super) fn discard(mut self: Box<Self>) {
        let result = self.take();
        if let Some((state, identity)) = self.archive {
            drop(
                result
                    .response
                    .with_discarded_attempt_capture(state, identity, self.attempt),
            );
        }
    }

    pub(super) async fn prepare_delivery(
        &mut self,
        request: &mut BufferedRequest<'_>,
    ) -> routing::ProxyRouteResponse {
        let mut result = self.take();
        if let Some(selection) = result.egress_selection.take() {
            selection.select();
        }
        result.response = request.capture_original_response(result.response).await;
        result
    }

    pub(super) async fn deliver(
        mut self: Box<Self>,
        request: &mut BufferedRequest<'_>,
        source: Option<(uuid::Uuid, uuid::Uuid, String)>,
    ) -> Result<Response, AppError> {
        let result = self.prepare_delivery(request).await;
        super::finish_http_rejection(
            request,
            result.response,
            self.diagnostic.take(),
            ProxyRequestUpstreamAttribution::LastDispatched(source),
        )
        .await
        .map(|reply| super::super::auth::hold_response_body_permit(reply, result.upstream_activity))
    }
}

impl Drop for RetainedResponse<'_> {
    fn drop(&mut self) {
        if let Some(result) = self.result.take()
            && let Some((state, identity)) = self.archive
        {
            drop(
                result
                    .response
                    .with_original_archive_capture(state, identity),
            );
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::api) struct SupplierRejection(pub(in crate::api) uuid::Uuid);

/// The gateway owns the request identity. The selected supplier owns
/// the HTTP status, representation and, for replayable operations, retry hints.
pub(in crate::api) fn relay_http_error(
    upstream: UpstreamResponse,
    request_id: uuid::Uuid,
    retry: bool,
) -> Response {
    let mut response = Response::builder()
        .status(upstream.status())
        .extension(SupplierRejection(request_id))
        .header(super::REQUEST_ID_HEADER, request_id.to_string());
    for (name, value) in upstream.headers() {
        let name_text = name.as_str();
        let forward = match name_text {
            "content-type" | "content-encoding" | "content-length" | "content-language" => true,
            "retry-after" | "retry-after-ms" | "x-should-retry" => retry,
            _ => name_text.starts_with("anthropic-ratelimit-"),
        };
        if !forward {
            continue;
        }
        let connection_scoped =
            upstream
                .headers()
                .get_all(header::CONNECTION)
                .iter()
                .any(|value| {
                    value.as_bytes().split(|byte| *byte == b',').any(|token| {
                        token
                            .trim_ascii()
                            .eq_ignore_ascii_case(name_text.as_bytes())
                    })
                });
        if !connection_scoped {
            response = response.header(name, value);
        }
    }
    response
        .body(Body::from_stream(upstream.bytes_stream()))
        .expect("request UUID and upstream headers are valid")
}

pub(super) fn rejection_content_class(headers: &HeaderMap) -> &'static str {
    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    let first = content_types.next();
    if content_types.next().is_some() {
        return "ambiguous";
    }
    let Some(first) = first else {
        return "missing";
    };
    let Some(value) = first
        .to_str()
        .ok()
        .and_then(|value| value.split(';').next())
    else {
        return "other";
    };
    let value = value.trim().to_ascii_lowercase();
    if value == "application/json"
        || (value.starts_with("application/") && value.ends_with("+json"))
    {
        "json"
    } else if value == "text/html" {
        "html"
    } else {
        "other"
    }
}

pub(super) fn fallback_body() -> Bytes {
    Bytes::from_static(
        b"{\"error\":{\"message\":\"upstream rejected the request\",\"type\":\"upstream_error\"}}",
    )
}

pub(in crate::api) fn safe_error_body(raw: &[u8]) -> Bytes {
    if raw.is_empty() {
        return fallback_body();
    }
    let value = crate::api::sse::parse_unique_json(raw)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(raw).into_owned()));
    diagnostic_body(&value)
}

fn diagnostic_body(value: &Value) -> Bytes {
    let envelope = json!({"error": crate::supplier_error::upstream_error_value(value)});
    serde_json::to_vec(&envelope)
        .map(Bytes::from)
        .unwrap_or_else(|_| fallback_body())
}

// A model lookup rejection is execution evidence only when its complete,
// unique JSON envelope contains an explicit provider code and no result/usage.
// Human messages and our sanitized display text never authorize replay.
fn model_rejected_before_execution(value: &Value) -> bool {
    let Some(root) = value.as_object() else {
        return false;
    };
    let error = match root.get("error") {
        Some(Value::Object(error)) if root.len() == 1 => error,
        None => root,
        _ => return false,
    };
    if error.keys().any(|key| {
        !matches!(
            key.as_str(),
            "code" | "type" | "message" | "msg" | "param" | "status"
        )
    }) {
        return false;
    }
    if error
        .values()
        .any(|value| value.is_object() || value.is_array())
    {
        return false;
    }
    // A type-only/general message is insufficient: the provider must explicitly
    // reject model resolution, rather than report an interrupted generation.
    let Some(code) = error.get("code").and_then(Value::as_str) else {
        return false;
    };
    matches!(
        code.to_ascii_lowercase().as_str(),
        "model_not_found" | "unsupported_model" | "model_unavailable"
    )
}

/// Inspect using the existing error-reader budget, retaining every consumed
/// chunk for delivery/archive. Over-budget, partial and non-JSON bodies retain
/// their original stream and remain non-replayable.
pub(super) fn model_rejection_candidate(response: &UpstreamResponse) -> bool {
    matches!(
        response.status(),
        StatusCode::BAD_REQUEST
            | StatusCode::NOT_FOUND
            | StatusCode::UNPROCESSABLE_ENTITY
            | StatusCode::SERVICE_UNAVAILABLE
    ) && rejection_content_class(response.headers()) == "json"
        && response
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"))
        && response
            .content_length()
            .is_none_or(|length| (1..=MAX_ERROR_BYTES as u64).contains(&length))
}

/// Return every consumed byte and the unread tail for delivery and archive.
pub(super) async fn read_response_diagnostic_preserving(
    response: UpstreamResponse,
    archive: PreviewArchive<'_>,
) -> (Rejection, UpstreamResponse) {
    read_preview(response, MAX_ERROR_BYTES, 64, archive)
        .await
        .finish()
}

#[derive(Clone, Copy)]
pub(super) enum InspectionEnd {
    Complete,
    Truncated,
    TimedOut,
    StreamError(&'static str),
}

pub(super) struct Preview {
    pub(super) response: UpstreamResponse,
    pub(super) body: Vec<u8>,
    pub(super) value: Option<Value>,
    pub(super) end: InspectionEnd,
    pub(super) chunks: usize,
}

impl Preview {
    pub(super) fn finish(self) -> (Rejection, UpstreamResponse) {
        let diagnostic =
            inspected_rejection(self.body, self.value.as_ref(), self.end, &self.response);
        (diagnostic, self.response)
    }
}

/// The archive owns the prefix and unread tail if the client leaves mid-read.
struct PreviewSource<'a> {
    parts: Option<super::upstream_response::UpstreamResponseParts>,
    prefix: Vec<Result<Bytes, &'static str>>,
    archive: PreviewArchive<'a>,
}

impl PreviewSource<'_> {
    fn take(&mut self) -> UpstreamResponse {
        let parts = self.parts.take().expect("preview owns response");
        let prefix = futures_util::stream::iter(std::mem::take(&mut self.prefix));
        UpstreamResponse::Prefetched {
            status: parts.status,
            headers: parts.headers,
            version: parts.version,
            content_length: parts.content_length,
            stream: Box::pin(prefix.chain(parts.stream)),
        }
    }
}

impl Drop for PreviewSource<'_> {
    fn drop(&mut self) {
        if let Some((state, identity)) = self.archive
            && self.parts.is_some()
        {
            drop(self.take().with_original_archive_capture(state, identity));
        }
    }
}

pub(super) async fn read_preview(
    response: UpstreamResponse,
    max_bytes: usize,
    max_chunks: usize,
    archive: PreviewArchive<'_>,
) -> Preview {
    let mut parts = response.into_parts();
    parts.stream = Box::pin(parts.stream.fuse());
    let mut source = PreviewSource {
        parts: Some(parts),
        prefix: Vec::new(),
        archive,
    };
    let parts = source.parts.as_mut().expect("preview owns response");
    let prefix = &mut source.prefix;
    let mut body = Vec::new();
    let deadline = tokio::time::Instant::now() + MAX_ERROR_WAIT;
    let end = loop {
        if prefix.len() >= max_chunks {
            break InspectionEnd::Truncated;
        }
        if !prefix.is_empty() && prefix.len().is_multiple_of(16) {
            tokio::task::yield_now().await;
        }
        match tokio::time::timeout_at(deadline, parts.stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                let take = chunk.len().min(max_bytes - body.len());
                let fits = take == chunk.len();
                body.extend_from_slice(&chunk[..take]);
                prefix.push(Ok(chunk));
                if !fits {
                    break InspectionEnd::Truncated;
                }
            }
            Ok(Some(Err(error))) => {
                prefix.push(Err(error));
                break InspectionEnd::StreamError(error);
            }
            Ok(None) => break InspectionEnd::Complete,
            Err(_) => break InspectionEnd::TimedOut,
        }
    };
    let value = matches!(end, InspectionEnd::Complete)
        .then(|| crate::api::sse::parse_unique_json(&body).ok())
        .flatten();
    Preview {
        body,
        value,
        end,
        chunks: prefix.len(),
        response: source.take(),
    }
}

fn inspected_rejection(
    mut raw: Vec<u8>,
    parsed: Option<&Value>,
    end: InspectionEnd,
    response: &UpstreamResponse,
) -> Rejection {
    let mut cause = None;
    let too_large = raw.len() > MAX_ERROR_BYTES;
    let model_rejected = matches!(end, InspectionEnd::Complete)
        && !too_large
        && model_rejection_candidate(response)
        && response
            .content_length()
            .is_none_or(|n| n == raw.len() as u64)
        && parsed.is_some_and(model_rejected_before_execution);
    raw.truncate(MAX_ERROR_BYTES);
    let body = match (end, parsed) {
        (InspectionEnd::Complete, Some(value)) if !too_large => diagnostic_body(value),
        _ => {
            match end {
                InspectionEnd::StreamError(error) => {
                    cause = super::upstream_response::terminal_cause_from_stream_error(error);
                }
                InspectionEnd::TimedOut => raw.extend_from_slice(
                    b"\n[MTC: timed out reading upstream error body after 5 seconds]",
                ),
                InspectionEnd::Truncated | InspectionEnd::Complete
                    if too_large || raw.len() == MAX_ERROR_BYTES =>
                {
                    raw.extend_from_slice(b"\n[MTC: upstream error body truncated at 16384 bytes]")
                }
                InspectionEnd::Truncated => {
                    raw.extend_from_slice(b"\n[MTC: upstream error preview truncated]")
                }
                InspectionEnd::Complete => {}
            }
            if raw.is_empty() {
                fallback_body()
            } else {
                diagnostic_body(&Value::String(String::from_utf8_lossy(&raw).into_owned()))
            }
        }
    };
    Rejection {
        body,
        model_rejected,
        terminal_cause: Some(cause.unwrap_or(RequestTerminalCause::UpstreamHttpStatus)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use http::{HeaderMap, HeaderValue, Version};

    async fn read_rejection(response: UpstreamResponse) -> Rejection {
        read_response_diagnostic_preserving(response, None).await.0
    }

    #[tokio::test]
    async fn websocket_rejection_uses_gateway_id_without_consuming_supplier_body() {
        use crate::api::responses_ws::supplier_event;
        let id = uuid::Uuid::now_v7();
        let body = Bytes::from_static(b"private-provider-detail");
        let upstream = response(
            StatusCode::BAD_REQUEST,
            "text/plain",
            None,
            Box::pin(stream::once(async move { Ok(body) })),
        );
        let reply = relay_http_error(upstream, id, true);
        let event = supplier_event(&reply).unwrap();
        assert!(!event.contains("private-provider-detail"));
        let json: serde_json::Value = serde_json::from_str(&event).unwrap();
        assert_eq!(json["status"], 400);
        assert_eq!(json["request_id"], id.to_string());
        assert_eq!(json["error"]["code"], "upstream_http_status");
        assert_eq!(
            axum::body::to_bytes(reply.into_body(), 64).await.unwrap(),
            "private-provider-detail"
        );
        assert!(supplier_event(&Response::default()).is_none());
    }

    #[tokio::test]
    async fn diagnostic_preview_preserves_full_original_chunks_and_repeated_eof() {
        let first = Bytes::from(vec![b'x'; MAX_ERROR_BYTES + 1]);
        let tail = Bytes::from_static(b"complete-provider-tail");
        let (preview, original) = read_response_diagnostic_preserving(
            response(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                None,
                Box::pin(stream::iter([Ok(first.clone()), Ok(tail.clone())])),
            ),
            None,
        )
        .await;
        assert!(String::from_utf8_lossy(&preview.body).contains("truncated"));
        let mut original = original.bytes_stream();
        assert_eq!(original.next().await, Some(Ok(first)));
        assert_eq!(original.next().await, Some(Ok(tail)));
        assert_eq!(original.next().await, None);
        assert_eq!(original.next().await, None);
    }

    #[test]
    fn model_replay_requires_explicit_code_and_no_execution_evidence() {
        for raw in [
            r#"{"error":{"code":"model_not_found","message":"private arbitrary detail"}}"#,
            r#"{"code":"MODEL_NOT_FOUND","message":"arbitrary detail"}"#,
            r#"{"error":{"code":"unsupported_model"}}"#,
            r#"{"error":{"code":"model_unavailable"}}"#,
        ] {
            assert!(
                crate::api::sse::parse_unique_json(raw.as_bytes())
                    .is_ok_and(|value| model_rejected_before_execution(&value)),
                "{raw}"
            );
        }
        for raw in [
            r#"{"error":{"message":"The requested upstream model is unavailable"}}"#,
            r#"{"error":{"code":"service_unavailable"}}"#,
            r#"{"error":{"code":"model_not_found"},"usage":{"total_tokens":0}}"#,
            r#"{"error":{"code":"model_not_found","usage":null}}"#,
            r#"{"error":{"code":"model_not_found"},"output":[]}"#,
            r#"{"error":{"code":"model_not_found"},"choices":[{"text":"already generated"}]}"#,
            r#"{"error":{"code":"model_not_found","param":{"output":"generated"}}}"#,
            r#"{"error":{"code":"model_not_found","code":"service_unavailable"}}"#,
            r#"{"error":{"code":"model_not_found"}"#,
        ] {
            assert!(
                !crate::api::sse::parse_unique_json(raw.as_bytes())
                    .is_ok_and(|value| model_rejected_before_execution(&value)),
                "{raw}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn model_rejection_inspection_preserves_wire_and_does_not_reject_over_budget_bodies() {
        let raw = Bytes::from_static(br#"{"error":{"code":"MODEL_NOT_FOUND"}}"#);
        for (status, content_type, length, chunks, expected) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                Some(raw.len() as u64),
                vec![Ok(raw.clone())],
                true,
            ),
            (
                StatusCode::NOT_FOUND,
                "application/problem+json",
                None,
                vec![Ok(raw.slice(..10)), Ok(raw.slice(10..))],
                true,
            ),
            (
                StatusCode::OK,
                "application/json",
                None,
                vec![Ok(raw.clone())],
                false,
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "text/event-stream",
                None,
                vec![Ok(raw.clone())],
                false,
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                Some(raw.len() as u64 + 1),
                vec![Ok(raw.clone())],
                false,
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                None,
                vec![Ok(raw.clone()), Err("upstream_stream_read_error")],
                false,
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                None,
                vec![
                    Ok(Bytes::from(vec![b'x'; MAX_ERROR_BYTES + 1])),
                    Ok(raw.clone()),
                ],
                false,
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                Some(MAX_ERROR_BYTES as u64 + 1),
                vec![Ok(raw.clone())],
                false,
            ),
        ] {
            let expected_chunks = chunks.clone();
            let (preview, inspected) = read_response_diagnostic_preserving(
                response(status, content_type, length, Box::pin(stream::iter(chunks))),
                None,
            )
            .await;
            assert_eq!(preview.model_rejected, expected);
            assert_eq!(inspected.status(), status);
            assert_eq!(inspected.content_length(), length);
            assert_eq!(
                inspected.bytes_stream().collect::<Vec<_>>().await,
                expected_chunks
            );
        }
    }

    #[tokio::test]
    async fn inspected_non_fused_eof_can_be_delivered_and_archived_again() {
        for (raw, expected_rejection) in [
            (r#"{"error":{"code":"model_not_found"}}"#, true),
            (
                r#"{"error":{"code":"model_not_found"},"usage":{"total_tokens":1}}"#,
                false,
            ),
        ] {
            let body = Bytes::from_static(raw.as_bytes());
            // Unfold panics if polled after its first None, like the timeout
            // wrapper used by real HTTP upstream responses.
            let upstream = stream::unfold(Some(body.clone()), |body| async move {
                body.map(|bytes| (Ok(bytes), None))
            });
            let (preview, inspected) = read_response_diagnostic_preserving(
                response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "application/json",
                    Some(body.len() as u64),
                    Box::pin(upstream),
                ),
                None,
            )
            .await;
            assert_eq!(preview.model_rejected, expected_rejection);
            let mut replay = inspected.into_parts().stream;
            assert_eq!(replay.next().await, Some(Ok(body)));
            assert_eq!(replay.next().await, None);
            assert_eq!(replay.next().await, None);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_model_rejection_times_out_without_losing_consumed_prefix() {
        let prefix = Bytes::from_static(br#"{"error":{"code":"model_not_found"}}"#);
        let upstream = stream::iter([Ok(prefix.clone())]).chain(stream::pending());
        let started = tokio::time::Instant::now();
        let (preview, inspected) = read_response_diagnostic_preserving(
            response(
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                None,
                Box::pin(upstream),
            ),
            None,
        )
        .await;
        assert!(!preview.model_rejected);
        assert!(String::from_utf8_lossy(&preview.body).contains("timed out"));
        assert_eq!(tokio::time::Instant::now() - started, MAX_ERROR_WAIT);
        let mut retained = inspected.bytes_stream();
        assert_eq!(retained.next().await, Some(Ok(prefix)));
        assert!(
            tokio::time::timeout(MAX_ERROR_WAIT, retained.next())
                .await
                .is_err()
        );
    }

    #[test]
    fn rejection_header_classes_are_fixed_and_share_the_reader_eligibility_rule() {
        let mut headers = HeaderMap::new();
        assert_eq!(rejection_content_class(&headers), "missing");
        for (value, expected) in [
            ("application/json; charset=utf-8", "json"),
            ("application/problem+json", "json"),
            ("text/html", "html"),
            ("private-header-canary", "other"),
        ] {
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(value));
            assert_eq!(rejection_content_class(&headers), expected);
        }
        headers.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert_eq!(rejection_content_class(&headers), "ambiguous");
    }

    fn response(
        status: StatusCode,
        content_type: &str,
        content_length: Option<u64>,
        stream: super::super::upstream_response::UpstreamByteStream,
    ) -> UpstreamResponse {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
        UpstreamResponse::Prefetched {
            status,
            headers,
            version: Version::HTTP_11,
            content_length,
            stream,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_known_and_unknown_errors_retain_actual_explanation_even_for_502() {
        for code in ["misalignment_policy_violation", "new_upstream_error"] {
            for status in [StatusCode::BAD_REQUEST, StatusCode::BAD_GATEWAY] {
                let raw = serde_json::to_vec(
                    &json!({"error":{"code":code,"message":"Specific provider explanation"}}),
                )
                .unwrap();
                let rejection = read_rejection(response(
                    status,
                    "application/json",
                    None,
                    Box::pin(stream::once(async move {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        Ok(Bytes::from(raw))
                    })),
                ))
                .await;
                let value: Value = serde_json::from_slice(&rejection.body).unwrap();
                assert_eq!(value["error"]["mtc_provider_code"], code);
                assert_eq!(value["error"]["message"], "Specific provider explanation");
                assert_eq!(
                    rejection.terminal_cause,
                    Some(RequestTerminalCause::UpstreamHttpStatus)
                );
            }
        }
    }

    #[tokio::test]
    async fn plain_text_html_and_malformed_json_remain_visible_as_text() {
        for (content_type, raw) in [
            ("text/plain", "proxy refused connection"),
            ("text/html", "<html>upstream connection failed</html>"),
            ("application/json", "{incomplete json"),
        ] {
            let rejection = read_rejection(response(
                StatusCode::BAD_GATEWAY,
                content_type,
                None,
                Box::pin(stream::iter([Ok(Bytes::from(raw))])),
            ))
            .await;
            let value: Value = serde_json::from_slice(&rejection.body).unwrap();
            assert_eq!(value["error"]["message"], raw);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn transport_deadline_and_partial_evidence_survive() {
        let started = tokio::time::Instant::now();
        let rejection = read_rejection(
            response(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                None,
                Box::pin(stream::pending()),
            )
            .with_body_timeouts(started + Duration::from_millis(20), Duration::from_secs(5)),
        )
        .await;
        assert_eq!(
            rejection.terminal_cause,
            Some(RequestTerminalCause::RequestTimeout)
        );
        assert_eq!(
            tokio::time::Instant::now() - started,
            Duration::from_millis(20)
        );
        let chunks = stream::iter([
            Ok(Bytes::from_static(b"proxy error details")),
            Err(super::super::upstream_response::UPSTREAM_HTTP2_RESET),
        ]);
        let rejection = read_rejection(response(
            StatusCode::BAD_GATEWAY,
            "text/plain",
            None,
            Box::pin(chunks),
        ))
        .await;
        assert_eq!(
            rejection.terminal_cause,
            Some(RequestTerminalCause::Http2Reset)
        );
        let value: Value = serde_json::from_slice(&rejection.body).unwrap();
        assert_eq!(value["error"]["message"], "proxy error details");
    }
}
