use super::*;

#[tokio::test]
async fn codex_explicit_quota_rejection_fails_over_and_is_observed_without_admission_wait() {
    let fixture = codex_route_fixture("quota-reset-failover").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({
            "error": {"type":"usage_limit_reached", "resets_in_seconds":3600,
                "message":"fixture private exhausted quota"}
        })))
        .expect(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("quota standby fixture").into_bytes(),
            "text/event-stream",
        ))
        .expect(2)
        .mount(&upstream)
        .await;
    let standby =
        add_codex_standby_route(&fixture, "codex-route-quota-reset-failover", "account-456").await;
    for _ in 0..2 {
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model":fixture.model,"input":"fixture","stream":true}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("fixture private exhausted quota"));
        fixture.state.routing_persistence.drain_for_test().await;
    }
    fixture.state.routing_persistence.drain_for_test().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let health_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM upstream_account_health WHERE upstream_account_id = $1 AND consecutive_failures > 0")
        .bind(fixture.upstream_account_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(health_rows, 0);
    let evidence = sqlx::query(
        "SELECT failure_kind, reset_at, reset_source, upstream_model
         FROM upstream_supplier_availability WHERE upstream_account_id = $1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(evidence.get::<String, _>("failure_kind"), "quota_exhausted");
    assert_eq!(evidence.get::<String, _>("reset_source"), "provider_reset");
    assert!(evidence.get::<Option<i64>, _>("reset_at").unwrap() > unix_millis());
    let actual: String = sqlx::query_scalar("SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(actual, standby.to_string());
    pool.close().await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_sse_quota_after_output_keeps_unknown_consumption_without_replay() {
    let fixture = codex_route_fixture("quota-sse-unknown").await;
    codex_output_limits::enable_provider_default_limits(&fixture).await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"quota-unknown\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"already generated\"}\n\n",
                "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"quota-unknown\",\"error\":{\"type\":\"usage_limit_reached\",\"message\":\"fixture private quota\"}}}\n\n"
            ), "text/event-stream"))
        .expect(1).mount(&upstream).await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("must not replay").into_bytes(),
            "text/event-stream",
        ))
        .expect(0)
        .mount(&upstream)
        .await;
    add_codex_standby_route(&fixture, "codex-route-quota-sse-unknown", "account-456").await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model":fixture.model,"input":"fixture","stream":true,
            "max_output_tokens":16}),
    )
    .await;
    if let Ok(body) = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY).await {
        assert!(String::from_utf8_lossy(&body).contains("already generated"));
        assert!(!String::from_utf8_lossy(&body).contains("must not replay"));
    }
    cancellation::assert_single_unknown_receipt(&fixture, 502, Some("upstream_failed_response"))
        .await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_retries_explicit_http_and_inspected_stream_rejections_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (label, status, code) in [
        ("inspected-stream-temporary", 200, "rate_limit_exceeded"),
        ("one-candidate-http-temporary", 429, "rate_limit_exceeded"),
        ("one-candidate-overload", 200, "server_is_overloaded"),
        ("one-candidate-overload-http", 503, "server_overloaded"),
        ("one-candidate-overload-429", 429, "slow_down"),
    ] {
        let fixture = codex_route_fixture(label).await;
        if label == "inspected-stream-temporary" {
            add_codex_standby_route(&fixture, &format!("codex-route-{label}"), "account-456").await;
        }
        let upstream = MockServer::start().await;
        let calls = AtomicUsize::new(0);
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .and(header_matcher("chatgpt-account-id", "account-123"))
            .respond_with(move |_: &wiremock::Request| {
                if calls.fetch_add(1, Ordering::Relaxed).is_multiple_of(2) {
                    let error = if code == "rate_limit_exceeded" {
                        json!({"code":code,"message":"Rate limit exceeded"})
                    } else {
                        json!({"code":code,"type":"server_error","message":"at capacity"})
                    };
                    if status == 200 {
                        ResponseTemplate::new(200)
                            .insert_header("retry-after", "0")
                            .set_body_raw(
                                format!("data: {}\n\n", json!({"type":"error","error":error})),
                                "text/event-stream",
                            )
                    } else {
                        ResponseTemplate::new(status)
                            .insert_header("retry-after", "0")
                            .set_body_json(json!({"error":error}))
                    }
                } else {
                    ResponseTemplate::new(200).set_body_raw(
                        completed_codex_sse("same identity recovered"),
                        "text/event-stream",
                    )
                }
            })
            .expect(4)
            .mount(&upstream)
            .await;

        for input in ["first business request", "new manual request"] {
            let response = send_codex_route(
                &fixture,
                &upstream,
                "/v1/responses",
                json!({"model":fixture.model,"input":input,"stream":true}),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                .await
                .unwrap();
            assert!(String::from_utf8_lossy(&body).contains("same identity recovered"));
        }
        wait_for_request_settlement(&fixture, 2).await;
        let requests = upstream.received_requests().await.unwrap();
        assert_eq!(requests.len(), 4);
        for attempts in requests.chunks_exact(2) {
            assert_eq!(attempts[0].body, attempts[1].body);
            for name in ["chatgpt-account-id", "session-id"] {
                assert!(attempts[0].headers.get(name).is_some(), "missing {name}");
                assert_eq!(attempts[0].headers.get(name), attempts[1].headers.get(name));
            }
        }
        assert_ne!(requests[0].body, requests[2].body);
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let (ledger_debits, distinct_reservations): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COUNT(DISTINCT source) FROM ledger_entries WHERE key_id=$1 AND kind='usage'",
        )
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((ledger_debits, distinct_reservations), (2, 2));
        pool.close().await;
    }
}

#[tokio::test]
async fn codex_single_route_delayed_capacity_respects_live_delivery_owner() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    for cancel in [false, true] {
        let fixture = codex_route_fixture("delayed-capacity").await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (release, mut ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            for index in 0..2 {
                let accepted = tokio::time::timeout(
                    Duration::from_secs(if cancel && index == 1 { 2 } else { 10 }),
                    listener.accept(),
                )
                .await;
                if cancel && index == 1 {
                    assert!(accepted.is_err(), "archive drain must not replay");
                    return;
                }
                let (mut socket, _) = accepted.unwrap().unwrap();
                let mut request = [0_u8; 4096];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                let body = if index == 0 {
                    format!(
                        "event: response.failed\ndata: {}\n\n",
                        json!({"type":"response.failed","response":{"id":"first-overload","status":"failed","error":{"code":"server_is_overloaded","message":"at capacity"}}})
                    )
                } else {
                    completed_codex_sse("recovered after headers")
                };
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(headers.as_bytes()).await.unwrap();
                if index == 0 {
                    (&mut ready).await.unwrap();
                }
                let _ = socket.write_all(body.as_bytes()).await;
            }
        });
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send_codex_route_to_endpoint(
                &fixture,
                endpoint,
                "/v1/responses",
                json!({"model":fixture.model,"input":"fixture","stream":true}),
            ),
        )
        .await
        .expect("headers must not wait for body");
        assert_eq!(response.status(), StatusCode::OK);
        if cancel {
            drop(response);
            release.send(()).unwrap();
        } else {
            tokio::time::sleep(Duration::from_millis(350)).await;
            release.send(()).unwrap();
            let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                .await
                .unwrap();
            assert!(String::from_utf8_lossy(&body).contains("recovered after headers"));
            assert!(!String::from_utf8_lossy(&body).contains("server_is_overloaded"));
        }
        server.await.unwrap();
    }
}
