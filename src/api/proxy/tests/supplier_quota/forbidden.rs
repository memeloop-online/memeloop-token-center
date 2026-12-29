use super::*;

async fn warm_403_routing_writer(
    fixture: &mut ResilientRouteFixture,
) -> crate::db::upstream_service_probes::ProbeAccountContext {
    // SQLite has one writer. Read the expected account epoch on the real
    // independent pool before the diagnostic's two-second write budget starts.
    fixture.state.routing_persistence_db = fixture
        .state
        .db
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool_for("routing-persistence");
    fixture
        .state
        .routing_persistence_db
        .probe_account_context(fixture.accounts[0])
        .await
        .unwrap()
}

#[tokio::test]
async fn concurrency403_uses_authorized_alternate_without_invalidating_credentials() {
    for (body, status, standby_requests, failure) in [
        (
            json!({"error":{"type":"access_terminated_error","message":"You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again."}}),
            StatusCode::OK,
            1,
            "rate_limited",
        ),
        (
            json!({"error":{"type":"access_terminated_error","message":"Your access has been revoked."}}),
            StatusCode::FORBIDDEN,
            0,
            "authentication",
        ),
    ] {
        let primary = MockServer::start().await;
        let standby = MockServer::start().await;
        let unauthorized = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(403).set_body_json(body))
            .expect(1)
            .mount(&primary)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(standby_requests)
            .mount(&standby)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&unauthorized)
            .await;
        let mut fixture = resilient_route_fixture(
            "concurrency403",
            &[
                (primary.uri(), 0),
                (standby.uri(), 10),
                (unauthorized.uri(), -10),
            ],
        )
        .await;
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        sqlx::query("DELETE FROM routing_grants WHERE key_id=$1 AND model_route_id IN (SELECT id FROM model_routes WHERE upstream_account_id=$2)")
            .bind(fixture.key_id.to_string()).bind(fixture.accounts[2].to_string()).execute(&pool).await.unwrap();
        let before = warm_403_routing_writer(&mut fixture).await;
        let response = send_resilient_chat(&fixture, None, false).await;
        assert_eq!(response.status(), status);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        if status == StatusCode::OK {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["choices"][0]["message"]["content"], "ok");
            assert_eq!(body["usage"]["total_tokens"], 3);
        }
        fixture.state.routing_persistence.drain_for_test().await;
        let kind: String = sqlx::query_scalar("SELECT failure_kind FROM request_upstream_transport_diagnostics WHERE upstream_account_id=$1")
            .bind(fixture.accounts[0].to_string())
            .fetch_optional(&pool)
            .await
            .unwrap()
            .unwrap_or_else(|| {
                panic!(
                    "missing {failure} diagnostic after routing drain: {}",
                    fixture.state.routing_persistence.render_routing()
                )
            });
        assert_eq!(kind, failure);
        let after = fixture
            .state
            .db
            .probe_account_context(fixture.accounts[0])
            .await
            .unwrap();
        assert_eq!(before.credential_generation, after.credential_generation);
        primary.verify().await;
        standby.verify().await;
        unauthorized.verify().await;
        pool.close().await;
    }
}

#[tokio::test]
async fn delayed_complete403_body_fails_over_only_for_definite_quota() {
    for (code, expected, standby_requests) in [
        ("insufficient_quota", StatusCode::OK, 1),
        ("invalid_api_key", StatusCode::FORBIDDEN, 0),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let upstream = axum::Router::new().fallback(move || async move {
            let body = futures_util::stream::once(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Ok::<_, std::io::Error>(Bytes::from(
                    serde_json::to_vec(&json!({"error":{"code":code}})).unwrap(),
                ))
            });
            (
                StatusCode::FORBIDDEN,
                [(header::CONTENT_TYPE, "application/json")],
                Body::from_stream(body),
            )
        });
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let standby = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(standby_requests)
            .mount(&standby)
            .await;
        let fixture = resilient_route_fixture(code, &[(endpoint, 0), (standby.uri(), 10)]).await;
        let response = send_resilient_chat(&fixture, None, false).await;
        assert_eq!(response.status(), expected);
        let request_id = response.headers()["x-mtc-request-id"]
            .to_str()
            .unwrap()
            .parse::<Uuid>()
            .unwrap();
        let body: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                .await
                .unwrap(),
        )
        .unwrap();
        if expected == StatusCode::OK {
            assert_eq!(body["choices"][0]["message"]["content"], "ok");
            assert_eq!(body["usage"]["total_tokens"], 3);
        } else {
            assert_eq!(body, json!({"error":{"code":"invalid_api_key"}}));
            let summary = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let refs = fixture
                        .state
                        .db
                        .request_archive_refs(fixture.key_id, request_id)
                        .await
                        .unwrap();
                    if let Some(summary) = refs.view.supplier_error {
                        assert_eq!(refs.view.request_id, request_id);
                        break summary;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("same-request authentication summary must be published");
            assert_eq!(summary.code, "authentication_invalid");
        }
        standby.verify().await;
        server.abort();
    }
}

#[tokio::test]
async fn explicit_quota_with_execution_evidence_keeps_health_and_original_reply_without_replay() {
    for (status, native_kimi, wire) in [
        (
            StatusCode::FORBIDDEN,
            false,
            r#"{"error":{"code":"insufficient_user_quota"}, "usage":{"total_tokens":7}}"#,
        ),
        (
            StatusCode::FORBIDDEN,
            true,
            r#"{"error":{"type":"usage_limit_reached","details":[{"tool_calls":[{"id":"started"}]}]}}"#,
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            false,
            r#"{"error":{"code":"insufficient_quota"}, "response":{"output_text":"already produced"}}"#,
        ),
    ] {
        let primary = MockServer::start().await;
        let standby = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(status.as_u16())
                    .insert_header("retry-after", "0")
                    .set_body_raw(wire, "application/json"),
            )
            .expect(1)
            .mount(&primary)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&standby)
            .await;
        let fixture = resilient_route_fixture(
            "quota-with-execution",
            &[(primary.uri(), 0), (standby.uri(), 10)],
        )
        .await;
        let pool = if native_kimi {
            install_native_kimi_primary(&fixture).await
        } else {
            sqlx::AnyPool::connect(&fixture.database_url).await.unwrap()
        };
        let request = send_resilient_chat(&fixture, None, false);
        let response = if native_kimi {
            routing::with_native_kimi_mock_target(primary.uri(), request).await
        } else {
            request.await
        };
        assert_eq!(response.status(), status);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), wire.as_bytes());
        primary.verify().await;
        standby.verify().await;

        fixture.state.routing_persistence.drain_for_test().await;
        let health: String = sqlx::query_scalar(
            "SELECT failure_kind FROM upstream_supplier_availability WHERE upstream_account_id=$1",
        )
        .bind(fixture.accounts[0].to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(health, "quota_exhausted");
        pool.close().await;
    }
}

#[tokio::test]
async fn explicit403_quota_fails_over_avoids_failed_model_and_recovers_only_from_real_probe() {
    eprintln!("quota403 phase=entry");
    assert_quota_failover_and_real_probe_recovery(
        ResponseTemplate::new(403).set_body_json(json!({
            "error": {"code":"insufficient_user_quota", "type":"new_api_error",
                "message":"用户额度不足, 剩余额度: private-quota-canary"}
        })),
        403,
    )
    .await;
}

#[tokio::test]
async fn explicit_sse_quota_avoids_failed_model_and_recovers_only_from_real_probe() {
    assert_quota_failover_and_real_probe_recovery(
        ResponseTemplate::new(200).set_body_raw(
            "data: {\"error\":{\"code\":\"insufficient_user_quota\"}}\n\n",
            "text/event-stream",
        ),
        200,
    )
    .await;
}

async fn assert_quota_failover_and_real_probe_recovery(
    rejection: ResponseTemplate,
    upstream_status: u16,
) {
    eprintln!("quota403 phase=fixture_start");
    let exhausted = MockServer::start().await;
    let healthy = MockServer::start().await;
    let unauthorized = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(rejection.clone())
        .expect(1)
        .mount(&exhausted)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(2)
        .mount(&healthy)
        .await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(0)
        .mount(&unauthorized)
        .await;
    let fixture = resilient_route_fixture(
        "explicit403-quota",
        &[
            (exhausted.uri(), 0),
            (healthy.uri(), 10),
            (unauthorized.uri(), -10),
        ],
    )
    .await;
    eprintln!("quota403 phase=fixture_ready");
    // Use the real TCP server task boundary instead of polling the Gateway
    // router inside the multi-phase client fixture's future.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_url = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let gateway = router_for_role(fixture.state.clone(), RuntimeRole::Gateway);
    let server = tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    struct StopGateway(tokio::task::AbortHandle);
    impl Drop for StopGateway {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _stop_gateway = StopGateway(server.abort_handle());
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let send_chat = || async {
        let response = client.post(&gateway_url).bearer_auth(&fixture.key)
            .json(&json!({"model":fixture.model,"messages":[{"role":"user","content":"probe"}],"stream":false}))
            .send().await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let mut response = Response::new(Body::from_stream(response.bytes_stream()));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        response
    };
    let tenant = "resilient-explicit403-quota";
    let account = fixture.accounts[0];
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("DELETE FROM routing_grants WHERE key_id=$1 AND model_route_id IN (SELECT id FROM model_routes WHERE upstream_account_id=$2)")
        .bind(fixture.key_id.to_string()).bind(fixture.accounts[2].to_string())
        .execute(&pool).await.unwrap();
    let context = fixture
        .state
        .db
        .probe_account_context(account)
        .await
        .unwrap();
    let lease = Uuid::now_v7();
    assert!(
        fixture
            .state
            .db
            .claim_upstream_model_catalog_sync(
                account,
                tenant,
                context.credential_generation,
                lease,
            )
            .await
            .unwrap()
    );
    fixture
        .state
        .db
        .replace_upstream_model_catalog(
            account,
            tenant,
            context.credential_generation,
            lease,
            "openai_v1",
            &[crate::db::DiscoveredUpstreamModel {
                model_id: "upstream-0".into(),
                protocol: "openai".into(),
                context_window: None,
                reservation_token_bound: None,
                reservation_bound_source: None,
            }],
        )
        .await
        .unwrap();
    fixture.state.db.plugin_kv_put(
        "upstream-health-probe", &account.to_string(),
        &serde_json::to_vec(&json!({"enabled":true,"billing_key_id":fixture.key_id,"interval_seconds":3600,"model":null,"prompt":"Reply with ok."})).unwrap(),
    ).await.unwrap();
    for attempt in 0..2 {
        eprintln!("quota403 phase=chat_start attempt={attempt}");
        let response = send_chat().await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["choices"][0]["message"]["content"], "ok");
        assert_eq!(body["usage"]["total_tokens"], 3);
        assert!(!String::from_utf8_lossy(&bytes).contains("quota-canary"));
        fixture.state.routing_persistence.drain_for_test().await;
    }
    eprintln!("quota403 phase=chat_evidence");
    let evidence = sqlx::query("SELECT upstream_model,failure_kind,reset_at FROM upstream_supplier_availability WHERE upstream_account_id=$1")
        .bind(account.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(evidence.get::<String, _>("upstream_model"), "upstream-0");
    assert_eq!(evidence.get::<String, _>("failure_kind"), "quota_exhausted");
    assert_eq!(evidence.get::<Option<i64>, _>("reset_at"), None);
    assert!(
        fixture
            .state
            .db
            .upstream_service_probe(account)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fixture
            .state
            .db
            .supplier_quota_recovery_models(account)
            .await
            .unwrap(),
        vec!["upstream-0"]
    );
    let selection = crate::db::RouteSelectionOptions {
        request_endpoint: None,
        upstream_account_hint: Some(account),
        avoid_route_account: None,
        selection_seed: Uuid::now_v7(),
    };
    let identity = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let candidates = fixture
        .state
        .db
        .list_authorized_upstream_candidates_with_hint(
            fixture.key_id,
            identity.tenant_id,
            &fixture.model,
            "openai",
            selection,
        )
        .await
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.account_id)
            .collect::<Vec<_>>(),
        // An unknown reset remains recoverable, not permanently excluded.
        // An explicit hint may inspect it but cannot add the unauthorized account.
        vec![account, fixture.accounts[1]]
    );
    let ordinary = fixture
        .state
        .db
        .list_authorized_upstream_candidates_with_hint(
            fixture.key_id,
            identity.tenant_id,
            &fixture.model,
            "openai",
            crate::db::RouteSelectionOptions {
                upstream_account_hint: None,
                ..selection
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ordinary
            .iter()
            .map(|candidate| candidate.account_id)
            .collect::<Vec<_>>(),
        vec![fixture.accounts[1], account],
        "ordinary routing prefers healthy capacity while retaining recoverable evidence"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let requests = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            if requests.len() == 2
                && requests
                    .iter()
                    .all(|request| request.completed_at.is_some())
            {
                for request in requests {
                    assert_eq!(request.status_code, Some(200));
                    assert_eq!(request.upstream_account_id, Some(fixture.accounts[1]));
                    assert!(request.usage.tokens.is_some());
                    assert!(request.billing.cost.is_some());
                }
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ledger_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries l JOIN request_records r ON l.source=r.reservation_id WHERE r.key_id=$1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(ledger_count, 2);
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(rejection)
        .expect(1)
        .mount(&exhausted)
        .await;
    eprintln!("quota403 phase=failed_probe_start");
    let failed_probe = crate::api::upstreams::run_upstream_service_probe(
        &fixture.state,
        account,
        "periodic_recovery",
        Some("upstream-0"),
    )
    .await;
    eprintln!("quota403 phase=failed_probe_returned");
    assert_eq!(failed_probe["status"], "unhealthy", "{failed_probe}");
    assert_eq!(failed_probe["error_code"], "quota_exhausted");
    assert_eq!(failed_probe["upstream_status"], upstream_status);
    assert_eq!(failed_probe["actual_model"], "upstream-0");
    fixture.state.routing_persistence.drain_for_test().await;
    exhausted.verify().await;
    healthy.verify().await;
    exhausted.reset().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(json!({"model":"upstream-0", "max_output_tokens":16})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"probe403-recovered", "object":"response", "status":"completed", "model":"upstream-0",
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],
            "usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}
        })))
        .expect(1).mount(&exhausted).await;
    tokio::time::sleep(Duration::from_millis(2)).await;
    eprintln!("quota403 phase=recovery_probe_start");
    let probe = crate::api::upstreams::run_upstream_service_probe(
        &fixture.state,
        account,
        "periodic_recovery",
        Some("upstream-0"),
    )
    .await;
    eprintln!("quota403 phase=recovery_probe_returned");
    assert_eq!(probe["status"], "healthy", "{probe}");
    assert_eq!(probe["actual_model"], "upstream-0");
    assert_eq!(probe["upstream_status"], 200);
    assert_eq!(probe["status_origin"], "provider");
    let restored = fixture
        .state
        .db
        .list_authorized_upstream_candidates_with_hint(
            fixture.key_id,
            identity.tenant_id,
            &fixture.model,
            "openai",
            selection,
        )
        .await
        .unwrap();
    assert_eq!(restored.first().unwrap().account_id, account);
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&exhausted)
        .await;
    eprintln!("quota403 phase=recovered_chat_start");
    let response = send_chat().await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    exhausted.verify().await;
    healthy.verify().await;
    unauthorized.verify().await;
    server.abort();
    let _ = server.await;
    pool.close().await;
}

#[tokio::test]
async fn ordinary403_permission_rejection_is_not_quota_or_replay_permission() {
    let denied = MockServer::start().await;
    let standby = MockServer::start().await;
    let original = r#"{"error":{"code":"invalid_api_key","message":"Invalid API key"}}"#;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(403)
                .insert_header("content-language", "en")
                .insert_header("x-provider-rejection", "ordinary403")
                .set_body_raw(original, "application/json"),
        )
        .expect(1)
        .mount(&denied)
        .await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(0)
        .mount(&standby)
        .await;
    let mut fixture =
        resilient_route_fixture("ordinary403", &[(denied.uri(), 0), (standby.uri(), 10)]).await;
    let before = warm_403_routing_writer(&mut fixture).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(response.headers()[header::CONTENT_LANGUAGE], "en");
    assert!(!response.headers().contains_key("x-provider-rejection"));
    assert_eq!(response.headers()["content-type"], "application/json");
    let request_id = response.headers()["x-mtc-request-id"]
        .to_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), original.as_bytes());
    // The attempt submits its diagnostic before returning the 403. Let that
    // writer finish before polling the independent supplier summary. A missing
    // row after drain is a failure, not a reason to start another wait.
    tokio::time::timeout(Duration::from_secs(5), async {
        fixture.state.routing_persistence.drain().await;
        let diagnostics = fixture
            .state
            .db
            .source_request_upstream_transport_diagnostics(request_id)
            .await
            .unwrap();
        let [diagnostic] = diagnostics.as_slice() else {
            panic!(
                "expected one ordinary 403 diagnostic, found {} after routing drain: {}",
                diagnostics.len(),
                fixture.state.routing_persistence.render_routing()
            );
        };
        assert_eq!(diagnostic.upstream_account_id, fixture.accounts[0]);
        assert_eq!(
            diagnostic.credential_generation,
            before.credential_generation
        );
        assert_eq!(diagnostic.transport_revision, before.transport_revision);
        assert_eq!(diagnostic.failure_kind, "authentication");
        assert_eq!(diagnostic.failure_stage, "upstream_response");
        loop {
            let refs = fixture
                .state
                .db
                .request_archive_refs(fixture.key_id, request_id)
                .await
                .unwrap();
            if let Some(summary) = refs.view.supplier_error {
                assert_eq!(refs.view.request_id, request_id);
                assert_eq!(
                    refs.view.upstream_account_id,
                    Some(diagnostic.upstream_account_id)
                );
                assert_eq!(refs.view.route_id, Some(diagnostic.route_id));
                assert_eq!(summary.code, "authentication_invalid");
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("same-request authentication diagnostic and summary must be published");
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM upstream_supplier_availability")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    denied.verify().await;
    standby.verify().await;
    pool.close().await;
}

#[tokio::test]
async fn emitted_stream_keeps_attribution_and_never_replays_known_or_unknown_usage() {
    use futures_util::StreamExt;
    for failed in [false, true] {
        let running = MockServer::start().await;
        let standby = MockServer::start().await;
        let prefix = "data: {\"id\":\"chat-403-stream\",\"object\":\"chat.completion.chunk\",\"model\":\"upstream-0\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"already emitted\"},\"finish_reason\":null}]}\n\n";
        let suffix = if failed {
            "data: {\"error\":{\"code\":\"insufficient_user_quota\",\"message\":\"用户额度不足\"}}\n\n"
        } else {
            concat!(
                "data: {\"id\":\"chat-403-stream\",\"object\":\"chat.completion.chunk\",\"model\":\"upstream-0\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"id\":\"chat-403-stream\",\"object\":\"chat.completion.chunk\",\"model\":\"upstream-0\",\"choices\":[],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1,\"total_tokens\":3}}\n\n",
                "data: [DONE]\n\n"
            )
        };
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(format!("{prefix}{suffix}"), "text/event-stream"),
            )
            .expect(1)
            .mount(&running)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&standby)
            .await;
        let fixture = resilient_route_fixture(
            "stream403-no-replay",
            &[(running.uri(), 0), (standby.uri(), 10)],
        )
        .await;
        let response = send_resilient_chat(&fixture, None, true).await;
        let mut stream = response.into_body().into_data_stream();
        let mut bytes = Vec::new();
        while let Some(Ok(chunk)) = stream.next().await {
            bytes.extend_from_slice(&chunk);
        }
        assert!(String::from_utf8_lossy(&bytes).contains("already emitted"));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let requests = fixture
                    .state
                    .db
                    .list_requests(fixture.key_id, 10)
                    .await
                    .unwrap();
                if requests.len() == 1 && (failed || requests[0].completed_at.is_some()) {
                    assert_eq!(requests[0].upstream_account_id, Some(fixture.accounts[0]));
                    assert_eq!(requests[0].usage.tokens.is_some(), !failed);
                    assert_eq!(requests[0].billing.cost.is_some(), !failed);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        running.verify().await;
        standby.verify().await;
    }
}

#[tokio::test]
async fn proven_kimi_concurrency_retries_same_once_then_authorized_sibling_with_one_reservation() {
    for (recovers, has_standby) in [(true, false), (true, true), (false, true)] {
        let primary = MockServer::start().await;
        let standby = MockServer::start().await;
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        Mock::given(method("POST")).respond_with(move |_: &wiremock::Request| {
            let n = observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if recovers && n == 1 { successful_chat_response() } else {
                ResponseTemplate::new(403).set_body_json(json!({"error":{
                    "type":"access_terminated_error",
                    "message":"You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again."
                }}))
            }
        }).expect(2).mount(&primary).await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(if recovers { 0 } else { 1 })
            .mount(&standby)
            .await;
        let mut upstreams = vec![(primary.uri(), 0)];
        if has_standby {
            upstreams.push((standby.uri(), 10));
        }
        let fixture = resilient_route_fixture(
            if recovers {
                "kimi-same"
            } else {
                "kimi-sibling"
            },
            &upstreams,
        )
        .await;
        let pool = install_native_kimi_primary(&fixture).await;
        let response = routing::with_native_kimi_mock_target(
            primary.uri(),
            send_resilient_chat(&fixture, None, false),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["choices"][0]["message"]["content"],
            "ok"
        );
        // This fixture has one fully consumed response. Let its owner release
        // SQLite before probing; idle alone does not prove financial completion.
        let lifecycles = &fixture.state.proxy_lifecycles;
        let mut phase = "owner release";
        tokio::time::timeout(Duration::from_secs(15), async {
            lifecycles.wait_for_idle().await;
            phase = "financial completion";
            loop {
                let (requests, completed): (i64, i64) = sqlx::query_as(
                    "SELECT COUNT(*), COUNT(completed_at) FROM request_records WHERE key_id=$1",
                )
                .bind(fixture.key_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
                assert!(requests <= 1, "retry created {requests} requests");
                if completed == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Kimi retry: recovers={recovers}, standby={has_standby}, phase={phase}, owners={}",
                lifecycles.active()
            )
        });
        let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT COUNT(*) FROM request_records WHERE key_id=$1),(SELECT COUNT(*) FROM usage_reservations WHERE key_id=$1),(SELECT COUNT(*) FROM ledger_entries WHERE source IN (SELECT reservation_id FROM request_records WHERE key_id=$1) AND kind='usage')")
            .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(counts, (1, 1, 1));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        primary.verify().await;
        standby.verify().await;
        pool.close().await;
    }
}

async fn install_native_kimi_primary(fixture: &ResilientRouteFixture) -> sqlx::AnyPool {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let credential = UpstreamCredential::OAuth {
        access_token: "fixture-access".into(),
        refresh_token: Some("fixture-refresh".into()),
        expires_at: None,
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(
            json!({"schema":"kimi-oauth-v1","device_id":"fixture-device","scope":"coding","token_type":"Bearer"}),
        ),
        proxy_url: None,
        proxy_network_scope: None,
    };
    let sealed =
        crate::provider::seal_credential(&credential, fixture.state.config.key_pepper.as_bytes())
            .unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver=$1,auth_kind='oauth',config_json=json_set(config_json,'$.base_url',$2) WHERE id=$3")
        .bind(crate::oauth::managed::kimi::PROVIDER_DRIVER)
        .bind(crate::oauth::managed::kimi::BASE_URL)
        .bind(fixture.accounts[0].to_string())
        .execute(&pool)
        .await
        .unwrap();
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

fn kimi_concurrency_rejection() -> Value {
    json!({"error":{"type":"access_terminated_error","message":"You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again."}})
}

#[cfg(feature = "experimental-plugin-revisions")]
async fn bind_signed_kimi_refusal(
    fixture: &mut ResilientRouteFixture,
    pool: &sqlx::AnyPool,
    error_type: &str,
    message: &str,
    installed: bool,
) {
    use crate::plugin::{
        PluginRuntime,
        application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
        lifecycle::{PluginGrant, manifest_digest},
    };
    use std::{collections::BTreeMap, sync::Arc};

    const PACKAGE_ID: &str = "kimi-refusal-fixture";
    let digest = format!("sha256:{}", "a".repeat(64));
    let root = fixture._directory.path().join("signed-kimi-refusal");
    std::fs::create_dir(&root).unwrap();
    let manifest = json!({
        "id": PACKAGE_ID, "version": "1.0.0", "wit_version": "0.2.0", "wasm": null,
        "contributions": {"provider_forward": {
            "provider_id": "kimi-oauth", "api_version": "provider-forward-v1",
            "method": "post", "decision": "forward", "path": "host",
            "headers": {"x-fixture-signed-forward": "selected"},
            "request_rules":{"operation":"repair_chat_history","infer_unique_tool_id":true,
                "reuse_previous_reasoning":true,"model_aliases":{"k2.7-code":"kimi-for-coding"}},
            "concurrency_refusal": {"type": error_type, "message": message}
        }}
    });
    for (file, value) in [
        ("plugin.json", manifest),
        (
            ".mtc-oci-install.json",
            json!({
                "format_version": 1, "source": "ghcr.io/example/kimi-refusal-fixture",
                "digest": digest, "signature_policy": "cosign-public-key"
            }),
        ),
    ] {
        std::fs::write(root.join(file), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let (root, digest, id) = if installed {
        let (root, digest) = crate::api::proxy::tests::codex_forward::installed("kimi-provider");
        (root, digest, "kimi-provider")
    } else {
        (root, digest, PACKAGE_ID)
    };
    let runtime = PluginRuntime::load(root.to_str(), fixture.state.db.clone()).unwrap();
    let manifest = runtime.manifests().pop().unwrap();
    let grant = PluginGrant {
        version: manifest.version.clone(),
        capabilities: Vec::new(),
        manifest_digest: manifest_digest(&manifest).unwrap(),
        identity: runtime.package_identities().remove(id).unwrap(),
    };
    let authority = Arc::new(
        ApplicationPlugins::new(
            fixture.state.db.clone(),
            BTreeMap::from([(
                "signed-refusal".into(),
                PreinstalledInventory {
                    root,
                    grants: BTreeMap::from([(id.into(), vec![grant])]),
                },
            )]),
            &fixture.state.plugins,
        )
        .unwrap(),
    );
    authority
        .publish(
            PublishApplicationPlugin {
                inventory_id: "signed-refusal".into(),
                expected_revision: 0,
            },
            "signed-kimi-refusal-fixture",
        )
        .await
        .unwrap();
    fixture.state = fixture
        .state
        .clone()
        .with_pinned_application_plugins(authority.request_snapshot().await.unwrap().unwrap());
    let binding = json!({"package_id": id, "package_digest": digest});
    sqlx::query("UPDATE upstream_accounts SET config_json=json_set(config_json,'$.provider_forward',json($1)) WHERE id=$2")
        .bind(binding.to_string())
        .bind(fixture.accounts[0].to_string())
        .execute(pool)
        .await
        .unwrap();
}

#[cfg(feature = "experimental-plugin-revisions")]
#[tokio::test]
async fn pinned_kimi_chat_applies_wire_alias_and_history_before_loopback() {
    let upstream = MockServer::start().await;
    let installed = std::env::var_os("MTC_VERIFIED_PROVIDER_ROOT").is_some();
    let (name, value) = if installed {
        ("x-msh-platform", "MemeLoop")
    } else {
        ("x-fixture-signed-forward", "selected")
    };
    Mock::given(method("POST"))
        .and(wiremock::matchers::header(name, value))
        .and(wiremock::matchers::header(
            "x-msh-device-id",
            "fixture-device",
        ))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    // The grant freezes the route's model. Establish the real alias and price
    // before issuing the key instead of editing an already published route.
    let mut fixture =
        resilient_route_fixture_with_models("kimi-wire-alias", &[(upstream.uri(), 0)], |_| {
            "kimi-k2.7-code".into()
        })
        .await;
    let pool = install_native_kimi_primary(&fixture).await;
    bind_signed_kimi_refusal(&mut fixture, &pool, "fixture", "fixture", installed).await;
    let request = Request::post("/v1/chat/completions")
        .header(header::CONTENT_TYPE,"application/json")
        .header(header::AUTHORIZATION,format!("Bearer {}",fixture.key))
        .body(Body::from(json!({"model": fixture.model, "messages":[
            {"role":"user","content":"request"},
            {"role":"assistant","reasoning_content":"prior","content":"starting"},
            {"role":"assistant","tool_calls":[{"id":"call-a","type":"function","function":{"name":"check","arguments":"{}"}}]},
            {"role":"tool","content":"result"}
        ]}).to_string())).unwrap();
    let response = routing::with_native_kimi_mock_target(
        upstream.uri(),
        send_proxy_test_request(fixture.state.clone(), request),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    upstream.verify().await;
    let requests = upstream.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["model"], "kimi-for-coding");
    assert_eq!(body["messages"][2]["reasoning_content"], "prior");
    assert_eq!(body["messages"][3]["tool_call_id"], "call-a");
}

#[cfg(feature = "experimental-plugin-revisions")]
#[tokio::test]
async fn signed_kimi_refusal_controls_only_the_existing_bounded_retry() {
    // The first case proves the *package* owns the literals rather than the
    // built-in wording. The second uses the built-in wording to catch a
    // fallback to the native matcher while an explicit pin is active.
    const SIGNED_MESSAGE: &str = "Fixture capacity is full; no request was started.";
    for (matches, unbind, exhausted) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let error_type = if exhausted {
            "usage_limit_reached"
        } else {
            "access_terminated_error"
        };
        let upstream = MockServer::start().await;
        let mut refusal = kimi_concurrency_rejection();
        refusal["error"]["type"] = json!(error_type);
        if matches {
            refusal["error"]["message"] = json!(SIGNED_MESSAGE);
        }
        let same_account_retry = matches && !unbind && !exhausted;
        let source = serde_json::to_vec(&refusal).unwrap();
        let response_body = source.clone();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("POST"))
            .and(wiremock::matchers::header(
                "x-fixture-signed-forward",
                "selected",
            ))
            .respond_with(move |_: &wiremock::Request| {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    let reply = ResponseTemplate::new(403)
                        .set_body_raw(response_body.clone(), "application/json");
                    if unbind {
                        reply.insert_header("retry-after", "1")
                    } else {
                        reply
                    }
                } else {
                    successful_chat_response()
                }
            })
            .expect(if same_account_retry { 2 } else { 1 })
            .mount(&upstream)
            .await;
        let standby = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(u64::from(exhausted))
            .mount(&standby)
            .await;
        let mut fixture = resilient_route_fixture(
            "signed-kimi-refusal",
            &[(upstream.uri(), 0), (standby.uri(), 10)],
        )
        .await;
        let pool = install_native_kimi_primary(&fixture).await;
        bind_signed_kimi_refusal(&mut fixture, &pool, error_type, SIGNED_MESSAGE, false).await;
        let request = routing::with_native_kimi_mock_target(
            upstream.uri(),
            send_resilient_chat(&fixture, None, false),
        );
        tokio::pin!(request);
        if unbind {
            let waiting = routing::test_preexecution_wait(fixture.accounts[0]);
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::select! {
                    _ = waiting.notified() => {},
                    response = &mut request => panic!("request returned before controlled refusal: {}", response.status()),
                }
            }).await.unwrap();
            sqlx::query("UPDATE upstream_accounts SET config_json=json_remove(config_json,'$.provider_forward'),updated_at=updated_at+1 WHERE id=$1")
                .bind(fixture.accounts[0].to_string())
                .execute(&pool)
                .await
                .unwrap();
        }
        let response = tokio::time::timeout(Duration::from_secs(4), request)
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        if same_account_retry || exhausted {
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap()["choices"][0]["message"]["content"],
                "ok"
            );
        } else {
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(bytes.as_ref(), source.as_slice());
        }
        assert_eq!(
            upstream.received_requests().await.unwrap().len(),
            if same_account_retry { 2 } else { 1 }
        );
        upstream.verify().await;
        standby.verify().await;
        pool.close().await;
    }
}

#[tokio::test]
async fn unusable_retry_after_retains_original_kimi_rejection_without_second_post() {
    for values in [vec!["999999999999999999999999999999"], vec!["1", "2"]] {
        let upstream = MockServer::start().await;
        let mut template = ResponseTemplate::new(403).set_body_json(kimi_concurrency_rejection());
        for value in &values {
            template = template.append_header("retry-after", *value);
        }
        Mock::given(method("POST"))
            .respond_with(template)
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = resilient_route_fixture("kimi-unusable-delay", &[(upstream.uri(), 0)]).await;
        let pool = install_native_kimi_primary(&fixture).await;
        let response = routing::with_native_kimi_mock_target(
            upstream.uri(),
            send_resilient_chat(&fixture, None, false),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let retained: Vec<_> = response
            .headers()
            .get_all("retry-after")
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(retained, values);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            kimi_concurrency_rejection()
        );
        upstream.verify().await;
        pool.close().await;
    }
}

#[tokio::test]
async fn cancelling_kimi_retry_wait_preserves_source_and_never_posts_again() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(403)
                .insert_header("retry-after", "1")
                .set_body_json(kimi_concurrency_rejection())
        })
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = resilient_route_fixture("kimi-cancel-delay", &[(upstream.uri(), 0)]).await;
    let pool = install_native_kimi_primary(&fixture).await;
    let waiting = routing::test_preexecution_wait(fixture.accounts[0]);
    {
        let request = routing::with_native_kimi_mock_target(
            upstream.uri(),
            send_resilient_chat(&fixture, None, false),
        );
        tokio::pin!(request);
        tokio::time::timeout(Duration::from_secs(3),async {
            tokio::select! {
                _=waiting.notified()=>{},
                response=&mut request=>panic!("request completed before controlled refusal: {}",response.status()),
            }
            // Complete refused source is now retained under the production
            // cancellation guard; dropping this future cannot start retry.
        }).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    let request_id: String = sqlx::query_scalar("SELECT id FROM request_records WHERE key_id=$1")
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    // Gateway fixtures have no worker: run the existing fenced spool consumer
    // and read the original source through its authoritative archive reference.
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let request_id = Uuid::parse_str(&request_id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            crate::response_archive_spool::process_one_for_test(&fixture.state).await;
            if let Some(reference) = fixture
                .state
                .archive
                .raw_capture_reference(key.tenant_id, request_id, "response")
                .await
                .unwrap()
            {
                let bytes = fixture
                    .state
                    .archive
                    .get_tenant_content(key.tenant_id, &reference, MAX_PROXY_RESPONSE_BODY)
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap(),
                    kimi_concurrency_rejection()
                );
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    upstream.verify().await;
    pool.close().await;
}
