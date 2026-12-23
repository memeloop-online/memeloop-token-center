use super::*;

async fn install_direct_primary(fixture: &ResilientRouteFixture) -> sqlx::AnyPool {
    install_api_key_primary(fixture, "https://api.deepseek.com").await
}

async fn install_api_key_primary(fixture: &ResilientRouteFixture, base_url: &str) -> sqlx::AnyPool {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let credential = UpstreamCredential::ApiKey {
        value: "fixture-deepseek-key".into(),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
    };
    let sealed =
        crate::provider::seal_credential(&credential, fixture.state.config.key_pepper.as_bytes())
            .unwrap();
    sqlx::query("UPDATE upstream_accounts SET auth_kind='api_key',config_json=json_set(config_json,'$.base_url',$2) WHERE id=$1")
        .bind(fixture.accounts[0].to_string()).bind(base_url).execute(&pool).await.unwrap();
    sqlx::query(
        "UPDATE upstream_credentials SET credential_ciphertext=$1 WHERE upstream_account_id=$2",
    )
    .bind(sealed)
    .bind(fixture.accounts[0].to_string())
    .execute(&pool)
    .await
    .unwrap();
    pool
}

fn refusal() -> Value {
    json!({"error":{"message":"Rate limit exceeded","type":"rate_limit_error","code":null,"param":null}})
}

#[tokio::test]
async fn http_json_queue_execution_evidence_stops_both_replay_paths() {
    for (field, evidence, retry_first) in [
        ("choices", json!([{"message":{"content":"started"}}]), false),
        ("output", json!([{"type":"message"}]), true),
        ("usage", json!({"completion_tokens":1}), false),
    ] {
        let primary = MockServer::start().await;
        let standby = MockServer::start().await;
        let busy = json!({"type":"error","error":{"type":"rate_limit_error","code":"sandmeta_pacing_busy"}});
        let mut started = busy.clone();
        started[field] = evidence;
        let wire = started.clone();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| {
                if retry_first && calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(429)
                        .insert_header("retry-after", "0")
                        .set_body_json(&busy)
                } else {
                    ResponseTemplate::new(429)
                        .insert_header(
                            "retry-after",
                            if field == "usage" { "invalid" } else { "0" },
                        )
                        .set_body_json(&wire)
                }
            })
            .expect(if retry_first { 2 } else { 1 })
            .mount(&primary)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&standby)
            .await;
        let fixture =
            resilient_route_fixture("queue-executed", &[(primary.uri(), 0), (standby.uri(), 10)])
                .await;
        let pool = install_api_key_primary(&fixture, &primary.uri()).await;
        let response = send_resilient_chat(&fixture, None, false).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), started);
        primary.verify().await;
        standby.verify().await;
        pool.close().await;
    }
}

#[tokio::test]
async fn http_json_queue_retries_responses_via_chat_on_same_account() {
    let primary = MockServer::start().await;
    let calls = std::sync::atomic::AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(move |_: &wiremock::Request| {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                ResponseTemplate::new(429).insert_header("retry-after", "0").set_body_json(json!({
                    "type":"error", "request_id":"req-example",
                    "error":{"message":"当前模型请求较多，排队已满或等待超时，请稍后重试。",
                        "type":"rate_limit_error","code":"sandmeta_pacing_busy","request_id":"req-example"}
                }))
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "id":"chatcmpl-test","object":"chat.completion","model":"upstream-0","created":1,
                    "choices":[{"index":0,"message":{"role":"assistant","content":"queue recovered"},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}
                }))
            }
        })
        .expect(2).mount(&primary).await;
    let fixture = resilient_route_fixture("http-json-queue", &[(primary.uri(), 0)]).await;
    let pool = install_api_key_primary(&fixture, &primary.uri()).await;
    sqlx::query("UPDATE upstream_accounts SET config_json=json_set(config_json,'$.responses_transport','chat_completions') WHERE id=$1")
        .bind(fixture.accounts[0].to_string()).execute(&pool).await.unwrap();
    let request = Request::post("/v1/responses")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .body(Body::from(
            json!({"model":fixture.model,"input":"queue","stream":false}).to_string(),
        ))
        .unwrap();
    let response = router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["output"][0]["content"][0]["text"], "queue recovered");
    primary.verify().await;
    pool.close().await;
}

#[tokio::test]
async fn direct_deepseek_concurrency_429_retries_same_once_without_rotating_shared_capacity() {
    for recovers in [true, false] {
        let primary = MockServer::start().await;
        let other_key = MockServer::start().await;
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| {
                let n = observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if recovers && n == 1 {
                    successful_chat_response()
                } else {
                    ResponseTemplate::new(429)
                        .insert_header("retry-after", "0")
                        .set_body_json(refusal())
                }
            })
            .expect(2)
            .mount(&primary)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&other_key)
            .await;
        let fixture = resilient_route_fixture(
            "direct-deepseek",
            &[(primary.uri(), 0), (other_key.uri(), 10)],
        )
        .await;
        let pool = install_direct_primary(&fixture).await;
        let response = routing::with_direct_deepseek_mock_target(
            primary.uri(),
            send_resilient_chat(&fixture, None, false),
        )
        .await;
        assert_eq!(
            response.status(),
            if recovers {
                StatusCode::OK
            } else {
                StatusCode::TOO_MANY_REQUESTS
            }
        );
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        if recovers {
            assert_eq!(parsed["choices"][0]["message"]["content"], "ok");
            tokio::time::timeout(Duration::from_secs(3),async {
                loop {
                    let completed:i64=sqlx::query_scalar("SELECT COUNT(*) FROM request_records WHERE key_id=$1 AND completed_at IS NOT NULL").bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
                    if completed==1 { break; } tokio::task::yield_now().await;
                }
            }).await.unwrap();
        } else {
            assert_eq!(parsed, refusal());
        }
        let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_records WHERE key_id=$1),(SELECT COUNT(*) FROM usage_reservations WHERE key_id=$1),(SELECT COUNT(*) FROM ledger_entries WHERE source IN (SELECT reservation_id FROM request_records WHERE key_id=$1) AND kind='usage')").bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (1, 1, if recovers { 1 } else { 0 }));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        primary.verify().await;
        other_key.verify().await;
        pool.close().await;
    }
}

#[tokio::test]
async fn compatible_relay_does_not_inherit_direct_deepseek_429_recovery() {
    let relay = MockServer::start().await;
    let standby = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).set_body_json(refusal()))
        .expect(1)
        .mount(&relay)
        .await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&standby)
        .await;
    let fixture =
        resilient_route_fixture("deepseek-relay", &[(relay.uri(), 0), (standby.uri(), 10)]).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    relay.verify().await;
    standby.verify().await;
}

#[tokio::test]
async fn direct_deepseek_ambiguous_billing_or_accepted_rejection_never_replays_or_rotates() {
    for error in [
        json!({"type":"ModelAccountTpmRateLimitExceeded"}),
        json!({"type":"rate_limit_error","message":"Insufficient Balance"}),
        json!({"type":"rate_limit_error","message":"request already accepted"}),
    ] {
        let primary = MockServer::start().await;
        let standby = MockServer::start().await;
        let wire = json!({"error":error});
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(429).set_body_json(wire.clone()))
            .expect(1)
            .mount(&primary)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&standby)
            .await;
        let fixture = resilient_route_fixture(
            "deepseek-unknown",
            &[(primary.uri(), 0), (standby.uri(), 10)],
        )
        .await;
        let pool = install_direct_primary(&fixture).await;
        let response = routing::with_direct_deepseek_mock_target(
            primary.uri(),
            send_resilient_chat(&fixture, None, false),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), wire);
        let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_records WHERE key_id=$1),(SELECT COUNT(*) FROM usage_reservations WHERE key_id=$1),(SELECT COUNT(*) FROM ledger_entries WHERE source IN (SELECT reservation_id FROM request_records WHERE key_id=$1) AND kind='usage')").bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (1, 1, 0));
        primary.verify().await;
        standby.verify().await;
        pool.close().await;
    }
}
