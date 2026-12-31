use super::*;

const DIAGNOSTIC_POLL_INTERVAL: Duration = Duration::from_millis(100);

// An operational receipt may precede the independently published diagnostic.
// Observe only this authorized request; absence remains a bounded test failure.
pub(super) async fn wait_for_rejection_summary(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
) -> crate::model::RequestArchiveRefs {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let refs = fixture
                .state
                .db
                .request_archive_refs(fixture.key_id, request_id)
                .await
                .unwrap();
            if refs.view.supplier_error.is_some() {
                return refs;
            }
            tokio::time::sleep(DIAGNOSTIC_POLL_INTERVAL).await;
        }
    })
    .await
    .expect(
        "same-request supplier summary must become visible independently of its terminal receipt",
    )
}

async fn restored_rejection(fixture: &CodexRouteFixture, request_id: Uuid) -> Bytes {
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(reference) = fixture
                .state
                .archive
                .raw_capture_reference(key.tenant_id, request_id, "response")
                .await
                .unwrap()
            {
                return fixture
                    .state
                    .archive
                    .get_tenant_content(key.tenant_id, &reference, MAX_PROXY_RESPONSE_BODY)
                    .await
                    .unwrap();
            }
            tokio::time::sleep(DIAGNOSTIC_POLL_INTERVAL).await;
        }
    })
    .await
    .expect("original rejection capture must finish independently of safe delivery")
}

#[derive(Clone, Default)]
struct SupplierLogCapture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

struct SupplierLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SupplierLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SupplierLogCapture {
    type Writer = SupplierLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        SupplierLogWriter(self.0.clone())
    }
}

#[tokio::test]
async fn supplier_explanation_reaches_client_and_archive_without_logging_request_content() {
    use tracing::instrument::WithSubscriber;

    let capture = SupplierLogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_span_events(
            tracing_subscriber::fmt::format::FmtSpan::NEW
                | tracing_subscriber::fmt::format::FmtSpan::CLOSE,
        )
        .with_writer(capture.clone())
        .finish();
    let dispatch = tracing::Dispatch::new(subscriber);
    async {
        for (label, code) in [("safe-echo", "NoAvailablePlan"), ("unknown-echo", "private-header-fragment")] {
            let upstream = MockServer::start().await;
            let original = json!({
                    "error": {
                        "code": code,
                        "message": "private prompt/full-canary prompt/full private%20prompt%2Ffull-canary pr%69vate+prompt%2ffull-canary private-header/full-canary header/full private-header%2Ffull-canary",
                        "param": "private-header/full-canary"
                    },
                    "debug": "private prompt/full-canary"
                });
            let wire = serde_json::to_vec(&original).unwrap();
            Mock::given(method("POST"))
                .and(path("/v1/chat/completions"))
                .respond_with(ResponseTemplate::new(402).set_body_raw(wire.clone(), "application/json"))
                .expect(1).mount(&upstream).await;
            let fixture = response_usage_fixture_with_uri(label, upstream.uri(), 0).await;
            let request_body = json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "private prompt/full-canary"}],
                "max_tokens": 64, "stream": false
            });
            let response = router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
                .oneshot(Request::post("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
                    .header("x-private-context", "private-header/full-canary")
                    .body(Body::from(serde_json::to_vec(&request_body).unwrap())).unwrap())
                .await.unwrap();
            assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
            let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY).await.unwrap();
            assert_eq!(bytes.as_ref(), wire.as_slice());
            cancellation::assert_unknown_receipt_after_eof(&fixture, 402, "http_402").await;
            let records = fixture.state.db.list_requests(fixture.key_id, 10).await.unwrap();
            let archived = restored_rejection(&fixture, records[0].request_id).await;
            assert_eq!(archived, bytes);
            let refs = fixture.state.db.request_archive_refs(fixture.key_id, records[0].request_id).await.unwrap();
            assert!(!refs.response_object.as_deref().unwrap().starts_with("inline-json:"));
            let detail = crate::api::request_detail::request_detail(&fixture.state, refs).await;
            assert_eq!(detail.response_body, original);
            upstream.verify().await;
        }
    }.with_subscriber(dispatch).await;
    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    for canary in [
        "private prompt/full-canary",
        "prompt/full",
        "private%20prompt%2Ffull-canary",
        "pr%69vate+prompt%2ffull-canary",
        "private-header/full-canary",
        "header/full",
        "private-header%2Ffull-canary",
        "private-header-fragment",
    ] {
        assert!(!logs.contains(canary));
    }
}

#[tokio::test]
async fn compatible_http_errors_classify_safe_reasons_and_preserve_financial_attribution() {
    for (label, status, message, code) in [
        ("plan", 402, "当前账号没有可用套餐", "NoAvailablePlan"),
        (
            "auth",
            401,
            "Invalid credential compatibility-upstream-secret; token=other-canary",
            "invalid_api_key",
        ),
        (
            "quota",
            429,
            "Quota exhausted for this account",
            "insufficient_quota",
        ),
        (
            "user-quota",
            403,
            "用户额度不足, 剩余额度: ＄-0.000160 (request id: quota-fixture)",
            "insufficient_user_quota",
        ),
        (
            "user-quota-safe",
            403,
            "用户额度不足",
            "insufficient_user_quota",
        ),
        (
            "expired",
            401,
            "private credential fragment%2Fcanary",
            "api_key_expired",
        ),
        ("rate", 429, "private header-canary", "rate_limit_exceeded"),
        (
            "tpm",
            429,
            "private header-canary",
            "ModelAccountTpmRateLimitExceeded",
        ),
        ("model", 400, "private model-canary", "unsupported_model"),
        ("model-missing", 400, "Model not found", "model_not_found"),
        (
            "model-unsupported",
            400,
            "Unsupported model",
            "unsupported_model",
        ),
        (
            "unknown",
            500,
            "Supplier encountered an unspecified processing error",
            "processing_error",
        ),
    ] {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({
                "error": { "message": message, "code": code, "api_key": "must-not-retain" },
                "usage": { "prompt_tokens": 500, "completion_tokens": 100 }
            })))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture_with_uri(label, upstream.uri(), 0).await;
        let response = send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{ "role": "user", "content": "submitted-private-canary" }],
                "max_tokens": 64,
                "stream": false
            }),
        )
        .await;
        assert_eq!(response.status().as_u16(), status);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        cancellation::assert_unknown_receipt_after_eof(
            &fixture,
            i64::from(status),
            &format!("http_{status}"),
        )
        .await;
        let records = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.status_code, Some(i64::from(status)));
        assert_eq!(
            record.error_code.as_deref(),
            Some(format!("http_{status}").as_str())
        );
        assert_eq!(
            record.upstream_account_id,
            Some(fixture.upstream_account_id)
        );
        assert_eq!(record.route_id, Some(fixture.route_id));
        assert!(record.usage.tokens.is_none());
        assert_eq!(record.billing.cost, None);
        let stored = restored_rejection(&fixture, record.request_id).await;
        let original = json!({
            "error": { "message": message, "code": code, "api_key": "must-not-retain" },
            "usage": { "prompt_tokens": 500, "completion_tokens": 100 }
        });
        assert_eq!(stored.as_ref(), serde_json::to_vec(&original).unwrap());
        assert_eq!(bytes, stored);
        let expected_reason =
            crate::supplier_error::SafeReason::from_supplier(Some(code), Some(message));
        let refs = if expected_reason.is_some() {
            wait_for_rejection_summary(&fixture, record.request_id).await
        } else {
            fixture
                .state
                .db
                .request_archive_refs(fixture.key_id, record.request_id)
                .await
                .unwrap()
        };
        assert!(
            !refs
                .response_object
                .as_deref()
                .unwrap()
                .starts_with("inline-json:")
        );
        // Raw-object locators are not parsed by overview readers.
        assert!(record.supplier_error.is_none());
        let projected = refs.view.supplier_error.as_ref();
        if let Some(reason) = expected_reason {
            assert_eq!(
                projected.map(|summary| summary.code.as_str()),
                Some(reason.code())
            );
        }
        assert!(
            !serde_json::to_string(&projected)
                .unwrap()
                .contains("must-not-retain")
        );
        let expected_detail_supplier = projected.cloned();
        let download = crate::api::request_detail::request_archive_content_response(
            &fixture.state,
            &http::HeaderMap::new(),
            &refs,
            crate::api::request_detail::RequestArchiveSide::Response,
        )
        .await
        .unwrap();
        assert_eq!(download.status().as_u16(), 200);
        let downloaded = to_bytes(download.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(downloaded, stored);
        let detail = crate::api::request_detail::request_detail(&fixture.state, refs).await;
        assert_eq!(detail.view.supplier_error, expected_detail_supplier);
        assert_eq!(detail.response_body, original);
        assert!(detail.archive.response.complete);
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let spools: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1",
        )
        .bind(record.request_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(spools, 0);
        pool.close().await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn compatible_http_402_preserves_unclassified_details_without_inventing_plan_failure() {
    for (label, content_type, body) in [
        ("empty", "application/json", Vec::new()),
        (
            "unknown-shape",
            "application/json",
            br#"{"unexpected":"private-canary"}"#.to_vec(),
        ),
        (
            "malformed",
            "application/json",
            br#"{"error":{"message":"private-canary"}"#.to_vec(),
        ),
        (
            "duplicate",
            "application/json",
            br#"{"error":{"code":"NoAvailablePlan","code":"private-canary"}}"#.to_vec(),
        ),
        (
            "unknown-code",
            "application/json",
            br#"{"error":{"message":"Unknown account rejection","code":402}}"#.to_vec(),
        ),
        (
            "partial",
            "application/json",
            br#"{"error":{"message":"fallback request private-canary","code":"request-fragment"}}"#
                .to_vec(),
        ),
        (
            "encoded",
            "application/json",
            br#"{"error":{"message":"fallback%20request","code":"private%2Fcanary"}}"#.to_vec(),
        ),
        ("html", "text/html", b"<html>private-canary</html>".to_vec()),
        ("plaintext", "text/plain", b"private-canary".to_vec()),
        (
            "sse",
            "text/event-stream",
            b"data: {\"error\":{\"message\":\"private-canary\"}}\n\n".to_vec(),
        ),
        ("huge", "application/json", vec![b'x'; 128 * 1024]),
    ] {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(402).set_body_raw(body.clone(), content_type))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture_with_uri(label, upstream.uri(), 0).await;
        let response = send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "fallback request"}],
                "max_tokens": 64, "stream": false
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
        assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), body.as_slice(), "{label}");
        cancellation::assert_unknown_receipt_after_eof(&fixture, 402, "http_402").await;
        let records = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(records[0].error_code.as_deref(), Some("http_402"));
        assert_eq!(
            records[0].terminal_cause_code.as_deref(),
            Some("upstream_http_status"),
            "{label}"
        );
        assert_eq!(records[0].billing.cost, None);
        assert!(records[0].usage.tokens.is_none());
        let refs = fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, records[0].request_id)
            .await
            .unwrap();
        assert!(
            refs.view
                .supplier_error
                .as_ref()
                .is_none_or(|summary| summary.category == "upstream"),
            "{label} must not invent a classified failure"
        );
        assert_eq!(
            restored_rejection(&fixture, records[0].request_id)
                .await
                .as_ref(),
            body
        );
        upstream.verify().await;
    }
}

#[tokio::test]
async fn compatible_http_rejection_keeps_status_when_the_supplier_body_is_truncated() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (release, released) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut connection, _) = listener.accept().await.unwrap();
        let mut received = Vec::new();
        let mut buffer = [0; 1024];
        while !received.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let count = connection.read(&mut buffer).await.unwrap();
            assert!(count > 0);
            received.extend_from_slice(&buffer[..count]);
            assert!(received.len() <= 16 * 1024);
        }
        connection.write_all(b"HTTP/1.1 402 Payment Required\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n").await.unwrap();
        released.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
        drop(connection);
    });
    let fixture = response_usage_fixture_with_uri("stalled-error-detail", endpoint, 0).await;
    // Pay only the lazy connection and schema setup before dispatch. Both
    // terminal commits still use the fixture's original durability settings.
    fixture
        .state
        .pending_terminals
        .warm_terminal_connections_for_test()
        .await;
    let response = tokio::time::timeout(
        Duration::from_secs(8),
        send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "stalled body request"}],
                "max_tokens": 64, "stream": false
            }),
        ),
    )
    .await
    .expect("a stalled error body must not wait for the transport timeout or supplier release");
    assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
    let body = response.into_body();
    release.send(()).unwrap();
    server.await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        to_bytes(body, MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("a truncated upstream error body must terminate");
    assert!(
        result.is_err(),
        "a premature EOF must not become a complete response"
    );
    cancellation::assert_single_unknown_receipt(&fixture, 402, Some("http_402")).await;
    let records = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].error_code.as_deref(), Some("http_402"));
    // This peer closes only after the 402 has been relayed, not during inspection.
    assert_eq!(
        records[0].terminal_cause_code.as_deref(),
        Some("upstream_http_status")
    );
    assert!(records[0].usage.tokens.is_none());
    assert_eq!(records[0].billing.cost, None);
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, records[0].request_id)
        .await
        .unwrap();
    assert!(
        refs.view
            .supplier_error
            .as_ref()
            .is_none_or(|summary| summary.category == "upstream")
    );
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fixture
                .state
                .archive
                .raw_capture_failed(key.tenant_id, records[0].request_id, "response")
                .await
                .unwrap()
            {
                break;
            }
            tokio::time::sleep(DIAGNOSTIC_POLL_INTERVAL).await;
        }
    })
    .await
    .expect("incomplete upstream body must leave explicit missing capture evidence");
    assert!(
        fixture
            .state
            .archive
            .raw_capture_reference(key.tenant_id, records[0].request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn supplier_tpm_sse_after_http_200_has_safe_record_and_detail_without_replay_or_success() {
    const CREDENTIAL: &str = "private-token-canary";
    const REQUEST_MARKER: &str = "client-input-only-canary";
    const SUPPLIER_MARKER: &str = "ordinary supplier extension";
    for (label, suffix) in [("tpm-eof", ""), ("tpm-done", "data: [DONE]\n\n")] {
        let upstream = MockServer::start().await;
        let event = json!({"error": {
            "type": "TooManyRequests",
            "code": "ModelAccountTpmRateLimitExceeded",
            "message": format!("TPM limit deepseek-v4-1-flash; Authorization: Bearer {CREDENTIAL}"),
            "debug": SUPPLIER_MARKER,
            "echo": format!("credential echo: {CREDENTIAL}")
        }});
        let sse = format!("data: {event}\n\n{suffix}");
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(sse.clone(), "text/event-stream"))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture_with_uri(label, upstream.uri(), 0).await;
        let response = send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": REQUEST_MARKER}],
                "max_tokens": 64, "stream": true
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::RETRY_AFTER).is_none());
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let delivered = String::from_utf8(body.to_vec()).unwrap();
        let mut data = delivered
            .lines()
            .filter_map(|line| line.strip_prefix("data: "));
        let payload: Value =
            serde_json::from_str(data.next().expect("supplier failure frame")).unwrap();
        assert!(data.next().is_none());
        let error = &payload["error"];
        assert_eq!(error["code"], "rate_limit_exceeded");
        assert_eq!(
            error["mtc_provider_code"],
            "ModelAccountTpmRateLimitExceeded"
        );
        assert_eq!(
            error["message"],
            "TPM limit deepseek-v4-1-flash; Authorization: Bearer [redacted]"
        );
        let provider = &error["mtc_provider_details"]["error"];
        assert_eq!(provider["debug"], SUPPLIER_MARKER);
        assert_eq!(provider["echo"], "credential echo: [redacted]");
        for forbidden in [CREDENTIAL, REQUEST_MARKER, "[DONE]", "response.completed"] {
            assert!(!delivered.contains(forbidden));
        }
        cancellation::assert_unknown_receipt_after_eof(&fixture, 502, "rate_limited").await;
        let records = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.status_code, Some(502));
        assert_eq!(record.error_code.as_deref(), Some("rate_limited"));
        assert!(record.usage.tokens.is_none());
        assert_eq!(record.billing.cost, None);
        let supplier = record
            .supplier_error
            .as_ref()
            .expect("safe supplier explanation");
        assert_eq!(supplier.code, "rate_limited");
        assert_eq!(
            supplier.message,
            crate::supplier_error::SafeReason::RateLimited.message()
        );
        let stored = restored_rejection(&fixture, record.request_id).await;
        assert_eq!(stored.as_ref(), sse.as_bytes());
        let refs = wait_for_rejection_summary(&fixture, record.request_id).await;
        assert_eq!(refs.view.supplier_error, record.supplier_error);
        let detail = crate::api::request_detail::request_detail(&fixture.state, refs).await;
        assert_eq!(detail.view.supplier_error, record.supplier_error);
        assert_eq!(detail.view.completed_at, None);
        upstream.verify().await;
    }
}

#[tokio::test]
async fn supplier_overload_sse_after_http_200_has_safe_record_and_detail_without_replay_or_success()
{
    for (label, code, suffix, output) in [
        ("overload-eof", "server_is_overloaded", "", false),
        (
            "overload-done",
            "server_is_overloaded",
            "data: [DONE]\n\n",
            false,
        ),
        ("overload-observation-alias", "server_overloaded", "", false),
        ("overload-alias-after-output", "server_overloaded", "", true),
    ] {
        let upstream = MockServer::start().await;
        let event = json!({"error": {
            "type": "server_error",
            "code": code,
            "message": "at capacity; Authorization: Bearer private-token-canary; private-body-canary",
            "debug": "private-debug-canary"
        }});
        let prefix = if output {
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial output\"}}]}\n\n"
        } else {
            ""
        };
        let sse = format!("{prefix}data: {event}\n\n{suffix}");
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(sse.clone(), "text/event-stream"))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture_with_uri(label, upstream.uri(), 0).await;
        let response = send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "private-body-canary"}],
                "max_tokens": 64, "stream": true
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::RETRY_AFTER).is_none());
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let delivered = String::from_utf8(body.to_vec()).unwrap();
        assert!(delivered.contains(code));
        assert!(!delivered.contains("private-token-canary"));
        assert!(delivered.contains("private-body-canary"));
        // The shared fields preserves provider details; this diagnostic
        // must not introduce a different client error fields.
        assert!(delivered.contains("private-debug-canary"));
        for forbidden in ["[DONE]", "response.completed"] {
            assert!(!delivered.contains(forbidden), "{forbidden}: {delivered}");
        }
        cancellation::assert_unknown_receipt_after_eof(&fixture, 502, "server_is_overloaded").await;
        let records = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.status_code, Some(502));
        assert_eq!(record.error_code.as_deref(), Some("server_is_overloaded"));
        assert!(record.usage.tokens.is_none());
        assert_eq!(record.billing.cost, None);
        let supplier = record
            .supplier_error
            .as_ref()
            .expect("safe supplier explanation");
        assert_eq!(supplier.code, "server_is_overloaded");
        assert_eq!(
            supplier.message,
            crate::supplier_error::SafeReason::ServerOverloaded.message()
        );
        let stored = restored_rejection(&fixture, record.request_id).await;
        assert_eq!(stored.as_ref(), sse.as_bytes());
        let refs = fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, record.request_id)
            .await
            .unwrap();
        assert_eq!(refs.view.supplier_error, record.supplier_error);
        let detail = crate::api::request_detail::request_detail(&fixture.state, refs).await;
        assert_eq!(detail.view.supplier_error, record.supplier_error);
        assert_eq!(detail.view.completed_at, None);
        upstream.verify().await;
    }
}

#[test]
fn unknown_supplier_code_or_type_alone_does_not_invent_a_stream_rate_limit() {
    for code in [
        "UnknownTpmCode",
        "ModelAccountTpmRateLimitExceeded-private-token",
    ] {
        let mut capture = ResponsesSseCapture::for_delivery();
        capture.push(
            format!(
                "data: {}\n\n",
                json!({"error": {
                    "type": "TooManyRequests", "code": code, "message": "private-token-canary"
                }})
            )
            .as_bytes(),
        );
        let summary = capture.finish_summary();
        assert_eq!(summary.outcome, ResponsesSseOutcome::Failed);
        assert!(!summary.supplier_rate_limited);
        assert!(
            crate::supplier_error::supplier_error_from_record(
                None,
                Some(502),
                Some("upstream_failed_response")
            )
            .is_none()
        );
    }
    assert!(
        crate::supplier_error::supplier_error_from_record(None, Some(429), Some("http_429"))
            .is_none()
    );
}

#[test]
fn supplier_tpm_is_business_failure_on_strict_chat_usage_contract() {
    let mut capture = ResponsesSseCapture::for_openai_chat_usage();
    capture.push(b"data: {\"error\":{\"type\":\"TooManyRequests\",\"code\":\"ModelAccountTpmRateLimitExceeded\",\"message\":\"private-token-canary\"}}\n\ndata: [DONE]\n\n");
    let summary = capture.finish_summary();
    assert_eq!(summary.outcome, ResponsesSseOutcome::Failed);
    assert!(summary.supplier_rate_limited);
    assert!(!summary.protocol_invalid);
    assert!(!summary.observed_protocol_invalid);
    assert!(summary.usage.is_none());
}

#[test]
fn exact_overload_evidence_requires_structured_code_not_message_or_alias() {
    for value in [
        json!({"error":{"message":"server_is_overloaded"}}),
        json!({"error":{"type":"server_is_overloaded"}}),
        json!({"error":{"code":"slow_down"}}),
        json!({"error":{"code":"server_overloaded"}}),
        json!({"error":{"code":"server_is_overloaded_suffix"}}),
        json!({"error":{"code":"server_is_overloaded","message":"Quota exhausted"}}),
    ] {
        assert!(!crate::supplier_error::exact_overload_code(&value));
        let projected =
            json!({"response":{"error":crate::supplier_error::upstream_error_value(&value)}});
        assert!(!crate::supplier_error::exact_overload_code(&projected));
    }
    for value in [
        json!({"error":{"code":"server_is_overloaded","message":"at capacity"}}),
        json!({"response":{"error":{"code":"server_is_overloaded"}}}),
    ] {
        assert!(crate::supplier_error::exact_overload_code(&value));
        let projected =
            json!({"response":{"error":crate::supplier_error::upstream_error_value(&value)}});
        assert!(crate::supplier_error::exact_overload_code(&projected));
    }
}

#[tokio::test]
async fn codex_delayed_replay_http_rejection_is_the_final_receipt_and_raw_response() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for (status, code, chat) in [
        (401, "invalid_api_key", false),
        (429, "rate_limit_exceeded", false),
        (401, "invalid_api_key", true),
    ] {
        let fixture = codex_route_fixture(&format!("overload-then-{status}")).await;
        if chat {
            set_codex_chat_control_policy(&fixture, "provider_default").await;
        }
        let upstream = MockServer::start().await;
        let initial = AtomicBool::new(true);
        let rejection =
            json!({"error":{"code":code,"message":"final-only-private-marker"}}).to_string();
        let expected = rejection.clone();
        Mock::given(method("POST"))
            .and(header_matcher("chatgpt-account-id", "account-123"))
            .respond_with(move |_: &wiremock::Request| {
                if initial.swap(false,Ordering::Relaxed) {
                    ResponseTemplate::new(200).insert_header("retry-after","0")
                        .set_body_raw("data: {\"type\":\"error\",\"error\":{\"code\":\"server_is_overloaded\"}}\n\n","text/event-stream")
                } else {
                    ResponseTemplate::new(status).set_body_raw(rejection.clone(),"application/json")
                }
            }).expect(2).mount(&upstream).await;
        let (path, request) = if chat {
            (
                "/v1/chat/completions",
                json!({"model":fixture.model,"messages":[{"role":"user","content":"retry final rejection"}],"stream":true,"max_completion_tokens":64}),
            )
        } else {
            (
                "/v1/responses",
                json!({"model":fixture.model,"input":"retry final rejection","stream":true}),
            )
        };
        let response = send_codex_route(&fixture, &upstream, path, request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY).await;
        let expected_error = format!("http_{status}");
        let receipt = if chat {
            assert!(body.is_err(), "Chat retains its transport-error contract");
            cancellation::assert_single_unknown_receipt(
                &fixture,
                i64::from(status),
                Some(&expected_error),
            )
            .await
        } else {
            let body = body.unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(text.contains("response.failed"));
            assert!(!text.contains("final-only-private-marker"));
            assert!(!text.contains("server_is_overloaded"));
            cancellation::assert_unknown_receipt_after_eof(
                &fixture,
                i64::from(status),
                &expected_error,
            )
            .await
        };
        assert_eq!(receipt["terminal_cause"], "upstream_http_status");
        let records = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(records[0].status_code, Some(i64::from(status)));
        assert_eq!(records[0].error_code, Some(format!("http_{status}")));
        assert_eq!(
            restored_rejection(&fixture, records[0].request_id)
                .await
                .as_ref(),
            expected.as_bytes()
        );
        upstream.verify().await;
    }
}

#[tokio::test]
async fn codex_retry_http_headers_end_delivery_before_delayed_quota_body() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let fixture = codex_route_fixture("overload-then-gated-429").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (release, wait) = tokio::sync::oneshot::channel();
    let final_body = r#"{"error":{"type":"usage_limit_reached","resets_in_seconds":3600}}"#;
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let mut buf = [0; 4096];
        assert!(first.read(&mut buf).await.unwrap() > 0);
        let event = "data: {\"type\":\"error\",\"error\":{\"code\":\"server_is_overloaded\"}}\n\n";
        first.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nRetry-After: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{event}",event.len()).as_bytes()).await.unwrap();
        first.shutdown().await.unwrap();
        let (mut second, _) = listener.accept().await.unwrap();
        assert!(second.read(&mut buf).await.unwrap() > 0);
        second.write_all(format!("HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",final_body.len()).as_bytes()).await.unwrap();
        wait.await.unwrap();
        second.write_all(final_body.as_bytes()).await.unwrap();
    });
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model":fixture.model,"input":"gated http rejection","stream":true}),
    )
    .await;
    let delivery = tokio::time::timeout(
        Duration::from_secs(3),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("do not wait for the rejected body")
    .unwrap();
    assert!(String::from_utf8_lossy(&delivery).contains("response.failed"));
    release.send(()).unwrap();
    server.await.unwrap();
    let receipt = cancellation::assert_unknown_receipt_after_eof(&fixture, 429, "http_429").await;
    assert_eq!(receipt["terminal_cause"], "upstream_http_status");
    let records = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(records[0].status_code, Some(429));
    assert_eq!(
        restored_rejection(&fixture, records[0].request_id)
            .await
            .as_ref(),
        final_body.as_bytes()
    );
}

#[tokio::test]
async fn responses_overload_retries_once_and_preserves_exact_diagnostic_without_standby() {
    use tracing::instrument::WithSubscriber;
    for (label, code, expected_logs) in [
        ("overload-exact", "server_is_overloaded", 1),
        ("overload-alias", "slow_down", 0),
    ] {
        let capture = SupplierLogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(capture.clone())
            .finish();
        let dispatch = tracing::Dispatch::new(subscriber);
        async {
            let fixture = codex_route_fixture(label).await;
            let upstream = MockServer::start().await;
            let sse = format!(
                "event: response.failed\ndata: {}\n\n",
                json!({
                    "type":"response.failed", "response": {
                        "id":"overload-response", "object":"response", "status":"failed",
                        "error":{"code":code,"message":"at capacity"}
                    }
                })
            );
            Mock::given(method("POST"))
                .and(header_matcher("chatgpt-account-id", "account-123"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(sse.clone(), "text/event-stream"),
                )
                .expect(2)
                .mount(&upstream)
                .await;
            Mock::given(method("POST"))
                .and(header_matcher("chatgpt-account-id", "account-456"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_raw(completed_codex_sse("must not replay"), "text/event-stream"),
                )
                .expect(0)
                .mount(&upstream)
                .await;
            add_codex_standby_route(&fixture, &format!("codex-route-{label}"), "account-456").await;
            let response = send_codex_route(
                &fixture,
                &upstream,
                "/v1/responses",
                json!({"model":fixture.model,"input":"overload diagnostic","stream":true}),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                .await
                .unwrap();
            assert!(String::from_utf8_lossy(&body).contains(code));
            assert!(!String::from_utf8_lossy(&body).contains("must not replay"));
            cancellation::assert_unknown_receipt_after_eof(&fixture, 502, "server_is_overloaded")
                .await;
            assert_eq!(
                restored_rejection(
                    &fixture,
                    fixture
                        .state
                        .db
                        .list_requests(fixture.key_id, 10)
                        .await
                        .unwrap()[0]
                        .request_id
                )
                .await
                .as_ref(),
                sse.as_bytes()
            );
            upstream.verify().await;
        }
        .with_subscriber(dispatch)
        .await;
        let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        let evidence: Vec<_> = logs
            .lines()
            .filter(|line| {
                line.contains("supplier declared stream overload; delivery semantics unchanged")
            })
            .collect();
        assert_eq!(evidence.len(), expected_logs, "{logs}");
        if let Some(line) = evidence.first() {
            assert!(line.contains("error.code"));
            assert!(line.contains("server_is_overloaded"));
            assert!(line.contains("outer_status=200"));
        }
    }
}

async fn send_seeded_overload_responses(fixture: &ResilientRouteFixture, seed: Uuid) -> Response {
    let body = Bytes::from(
        serde_json::to_vec(
            &json!({"model":fixture.model,"input":"overload recovery","stream":true}),
        )
        .unwrap(),
    );
    let memory = fixture.state.proxy_memory_budget.reservation();
    assert!(memory.try_grow(
        body.len(),
        crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT
    ));
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.key).parse().unwrap(),
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    proxy_diagnostics::CONTEXT
        .scope(
            proxy_diagnostics::Context::with_started_for_test(seed, Instant::now()),
            proxy(
                fixture.state.clone(),
                headers,
                body,
                Protocol::OpenAiResponses,
                memory,
            ),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn key_overload_pair_is_scoped_expires_and_recovers_without_changing_authorization() {
    let upstreams = [MockServer::start().await, MockServer::start().await];
    let fixture = resilient_route_fixture(
        "key-overload-pair",
        &[(upstreams[0].uri(), 0), (upstreams[1].uri(), 0)],
    )
    .await;
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let tenant = "resilient-key-overload-pair";
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE model_routes SET enabled=0 WHERE tenant_id=$1")
        .bind(key.tenant_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let (route, _) = fixture
        .state
        .db
        .create_routed_model_route(crate::db::CreateRoutedModelRouteInput {
            context_window: None,
            tenant_external_id: tenant.into(),
            public_model: fixture.model.clone(),
            upstream_model: "upstream-0".into(),
            protocol: "openai".into(),
            priority: 0,
            enabled: true,
            upstream_account_ids: fixture.accounts.clone(),
            upstream_models_by_account: Default::default(),
            custom_model_confirmed_accounts: vec![],
            included_provider_group_ids: vec![],
            excluded_provider_group_ids: vec![],
            route_group_ids: vec![],
            route_group_names: vec![],
            granted_credential_ids: vec![fixture.key_id],
            custom_model_confirmed: true,
        })
        .await
        .unwrap();
    let selection = crate::db::RouteSelectionOptions {
        request_endpoint: Some("/v1/responses"),
        upstream_account_hint: None,
        avoid_route_account: None,
        selection_seed: Uuid::nil(),
    };
    let baseline = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(baseline.len(), 2);
    let affected = &baseline[0];
    let other = &baseline[1];
    let second_key = fixture
        .state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "independent".into(),
                alias: "independent".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec![fixture.model.clone()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::from(100),
                idempotency_key: None,
            },
            &[route.id],
            &[],
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let second_before = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            second_key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    // Freeze a second request id whose ordinary rendezvous order would also
    // choose A. Neither request uses a traffic hint or explicit session.
    let mut next_seed = None;
    for value in 1..100 {
        let seed = Uuid::from_u128(value);
        let rows = fixture
            .state
            .db
            .list_upstream_candidates_for_dispatch(
                key.key_id,
                key.tenant_id,
                &fixture.model,
                "openai",
                crate::db::RouteSelectionOptions {
                    selection_seed: seed,
                    ..selection
                },
                false,
            )
            .await
            .unwrap();
        if rows[0].account_id == affected.account_id {
            next_seed = Some(seed);
            break;
        }
    }
    let next_seed = next_seed.expect("a second ordinary seed chooses affected account");
    let rejected = format!(
        "event: response.failed\ndata: {}\n\n",
        json!({"type":"response.failed","response":{"id":"first-overload","status":"failed","error":{"code":"server_is_overloaded","message":"at capacity"}}})
    );
    for (index, upstream) in upstreams.iter().enumerate() {
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(rejected.clone(), "text/event-stream"),
            )
            .expect(if fixture.accounts[index] == affected.account_id {
                1
            } else {
                0
            })
            .mount(upstream)
            .await;
    }
    // The routing signal must be visible independently of settlement. Keep the
    // latter off SQLite's single writer until this request's signal is visible.
    let finalization = streaming::finalization_test_gate::install(selection.selection_seed);
    let first = send_seeded_overload_responses(&fixture, selection.selection_seed).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first_body = to_bytes(first.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&first_body).contains("server_is_overloaded"));
    for upstream in &upstreams {
        upstream.verify().await;
        upstream.reset().await;
    }
    // Observe the committed row, not a drain of every routing queue permit.
    let published = tokio::time::timeout(Duration::from_secs(5), async {
        finalization.entered.notified().await;
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM session_routing_terminals
                 WHERE request_id=$1 AND key_pair_signal='overload' AND has_explicit_session=0",
            )
            .bind(selection.selection_seed.to_string())
            .fetch_one(&pool)
            .await?;
            if count == 1 {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(DIAGNOSTIC_POLL_INTERVAL).await;
        }
    })
    .await;
    finalization.release.notify_one();
    published
        .unwrap_or_else(|_| {
            panic!(
                "raw exact failure must reach the existing terminal queue: {}",
                fixture.state.routing_persistence.render_routing()
            )
        })
        .unwrap();
    let candidates = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(candidates[0].account_id, other.account_id);
    assert_eq!(candidates[1].account_id, affected.account_id);
    for endpoint in [
        None,
        Some("/v1/chat/completions"),
        Some("/v1/responses/compact"),
    ] {
        let isolated = fixture
            .state
            .db
            .list_upstream_candidates_for_dispatch(
                key.key_id,
                key.tenant_id,
                &fixture.model,
                "openai",
                crate::db::RouteSelectionOptions {
                    request_endpoint: endpoint,
                    ..selection
                },
                false,
            )
            .await
            .unwrap();
        assert_eq!(isolated, baseline);
    }

    assert!(
        candidates
            .iter()
            .all(|candidate| candidate.route_id == route.id)
    );
    let second_after = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            second_key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(second_after, second_before);
    // Exercise the real gateway with both candidates authorized. Only the
    // healthy sibling receives a POST; the failed pair is not retried.
    for (index, upstream) in upstreams.iter().enumerate() {
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                completed_codex_sse("healthy alternate"),
                "text/event-stream",
            ))
            .expect(if fixture.accounts[index] == other.account_id {
                1
            } else {
                0
            })
            .mount(upstream)
            .await;
    }
    let response = send_seeded_overload_responses(&fixture, next_seed).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    for upstream in &upstreams {
        upstream.verify().await;
    }
    fixture.state.routing_persistence.drain_for_test().await;
    sqlx::query("UPDATE upstream_accounts SET status='inactive' WHERE id=$1")
        .bind(other.account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let sole = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(sole.len(), 1);
    assert_eq!(sole[0].account_id, affected.account_id);
    sqlx::query("UPDATE upstream_accounts SET status='active' WHERE id=$1")
        .bind(other.account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let scoped: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM session_routing_terminals WHERE key_id=$1 AND has_explicit_session=0 AND key_pair_signal IS NOT NULL").bind(key.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(scoped, 2);
    // Expiry is read from the same terminal evidence, not a synthetic probe.
    sqlx::query(
        "UPDATE session_routing_terminals SET observed_at=observed_at-21600001 WHERE key_id=$1",
    )
    .bind(key.key_id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let expired = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(expired, baseline);
    // A new same-pair success supersedes the failure, preserving both rows.
    for signal in [
        crate::db::KeyPairSignal::Overload,
        crate::db::KeyPairSignal::Recovered,
    ] {
        fixture
            .state
            .db
            .record_key_pair_terminal(crate::db::KeyPairTerminalInput {
                key: &key,
                request_id: Uuid::now_v7(),
                explicit_session_id: None,
                model: &fixture.model,
                protocol: "openai",
                status_code: if matches!(signal, crate::db::KeyPairSignal::Overload) {
                    502
                } else {
                    200
                },
                error_code: if matches!(signal, crate::db::KeyPairSignal::Overload) {
                    Some("server_is_overloaded")
                } else {
                    None
                },
                route_id: route.id,
                account_id: affected.account_id,
                account_generation: affected.credential_generation,
                transport_revision: affected.transport_revision,
                signal,
                observed_at: crate::db::unix_millis(),
                upstream_model: &affected.upstream_model,
                endpoint: "/v1/responses",
            })
            .await
            .unwrap();
    }
    let recovered = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            selection,
            false,
        )
        .await
        .unwrap();
    assert_eq!(recovered, baseline);
    // An alias follows the same response path but cannot create negative
    // key evidence after the canonical error fields.
    for upstream in &upstreams {
        upstream.reset().await;
    }
    let alias_seed = Uuid::from_u128(1000);
    let ordinary = fixture
        .state
        .db
        .list_upstream_candidates_for_dispatch(
            key.key_id,
            key.tenant_id,
            &fixture.model,
            "openai",
            crate::db::RouteSelectionOptions {
                selection_seed: alias_seed,
                ..selection
            },
            false,
        )
        .await
        .unwrap();
    for (index, upstream) in upstreams.iter().enumerate() {
        Mock::given(method("POST")).and(path("/v1/responses"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"alias-overload\",\"status\":\"failed\",\"error\":{\"code\":\"slow_down\",\"message\":\"at capacity\"}}}\n\n","text/event-stream"))
            .expect(if fixture.accounts[index]==ordinary[0].account_id {1}else{0}).mount(upstream).await;
    }
    let alias = send_seeded_overload_responses(&fixture, alias_seed).await;
    let _ = to_bytes(alias.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    fixture.state.routing_persistence.drain_for_test().await;
    let negative:i64=sqlx::query_scalar("SELECT COUNT(*) FROM session_routing_terminals WHERE request_id=$1 AND key_pair_signal='overload'").bind(alias_seed.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(negative, 0);
    for upstream in &upstreams {
        upstream.verify().await;
    }
    pool.close().await;
}

#[tokio::test]
async fn overload_alias_in_ordinary_delta_does_not_classify_a_supplier_error() {
    let upstream = MockServer::start().await;
    let sse = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"server_overloaded\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture =
        response_usage_fixture_with_uri("ordinary-overload-word", upstream.uri(), 0).await;
    let response = send_chat_usage_request(&fixture, &json!({"model":fixture.model,"messages":[{"role":"user","content":"hello"}],"max_tokens":64,"stream":true})).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("server_overloaded"));
    wait_for_request_settlement(&fixture, 1).await;
    let records = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status_code, Some(200));
    assert!(records[0].supplier_error.is_none());
    assert!(records[0].error_code.is_none());
    upstream.verify().await;
}
