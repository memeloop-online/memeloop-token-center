use super::*;

#[tokio::test]
async fn local_session_versions_fence_refresh_invalidation_and_older_terminals() {
    let fixture = codex_route_fixture("session-version-fence").await;
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    let cache = &fixture.state.session_preferences;
    let lookup = || {
        cache.lookup(
            &fixture.state,
            &key,
            Uuid::new_v4(),
            "session",
            &fixture.model,
            "openai-responses",
        )
    };
    assert_eq!(lookup(), None);
    let input = crate::db::SessionRoutingTerminalInput {
        key: &key,
        request_id: Uuid::new_v4(),
        explicit_session_id: "session",
        model: &fixture.model,
        protocol: "openai-responses",
        status_code: 502,
        error_code: Some("upstream_timeout"),
        model_route_id: Some(fixture.route_id),
        upstream_account_id: Some(fixture.upstream_account_id),
        observed_at: crate::db::unix_millis(),
    };
    cache.observe(&fixture.state, input);
    let route = Some((fixture.route_id, fixture.upstream_account_id));
    assert_eq!(lookup(), route);
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(lookup(), route);
    cache.observe(
        &fixture.state,
        crate::db::SessionRoutingTerminalInput {
            observed_at: input.observed_at + 1,
            status_code: 200,
            error_code: None,
            ..input
        },
    );
    cache.observe(&fixture.state, input);
    assert_eq!(lookup(), None);
    let identity =
        session_preferences::identity(&key, "session", &fixture.model, "openai-responses");
    cache.invalidate(&fixture.state, identity);
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    assert_eq!(lookup(), None);
    cache.invalidate(&fixture.state, identity);
    cache.observe(&fixture.state, input);
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(lookup(), route);
}

#[tokio::test]
async fn customer_429_queues_one_diagnostic_without_waiting_for_sql() {
    let fixture = codex_route_fixture("mandatory-quota-optional-observe").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let revision: i64 = sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id=$1")
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let request_id = Uuid::new_v4();
    let mut guard = UpstreamAttemptGuard::new(
        &fixture.state,
        request_id,
        fixture.route_id,
        fixture.upstream_account_id,
        1,
        revision,
    );
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    guard.complete(UpstreamAttemptTerminal::Failed {
        kind: UpstreamFailureKind::RateLimited,
        reason: UpstreamHealthReason::RateLimited,
        failure_stage: "upstream_status",
    });
    guard.complete(UpstreamAttemptTerminal::invalid_response());
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
    let diagnostics = fixture
        .state
        .db
        .request_upstream_transport_diagnostics(request_id)
        .await
        .unwrap();
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].failure_kind, "rate_limited");
    assert_eq!(diagnostics[0].failure_stage, "upstream_status");
    assert_eq!(diagnostics[0].route_id, fixture.route_id);
    assert_eq!(
        diagnostics[0].upstream_account_id,
        fixture.upstream_account_id
    );
    assert_eq!(diagnostics[0].credential_generation, 1);
    assert_eq!(diagnostics[0].transport_revision, revision);
    let failure: Option<String> = sqlx::query_scalar(
        "SELECT last_failure_kind FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert!(
        failure.is_none(),
        "a customer 429 is not an account health sample"
    );
    pool.close().await;
}

#[tokio::test]
async fn only_failed_attempts_consume_diagnostic_queue_capacity() {
    let fixture = codex_route_fixture("health-publication-ready").await;
    let queue = &fixture.state.routing_persistence;
    queue.drain_for_test().await;
    let _saturation = queue.hold_all_jobs_for_test();
    let attempt = || {
        UpstreamAttemptGuard::new(
            &fixture.state,
            Uuid::new_v4(),
            fixture.route_id,
            fixture.upstream_account_id,
            1,
            0,
        )
    };
    drop(attempt());
    attempt().complete(UpstreamAttemptTerminal::Succeeded);
    attempt().complete(UpstreamAttemptTerminal::Inconclusive);
    assert!(queue.render_routing().contains("outcome=\"capacity\"} 0\n"));
    attempt().complete(UpstreamAttemptTerminal::invalid_response());
    assert!(queue.render_routing().contains("outcome=\"capacity\"} 1\n"));
}

#[tokio::test]
async fn session_preferences_are_scoped_cached_and_explicit_hints_win_without_sql() {
    let fixture = codex_route_fixture("session-preference-cache").await;
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let hints = crate::conversation::ConversationHints {
        session_id: Some("cache-session".into()),
        ..Default::default()
    };
    let request_id = Uuid::new_v4();
    fixture.state.session_preferences.observe(
        &fixture.state,
        crate::db::SessionRoutingTerminalInput {
            key: &key,
            request_id,
            explicit_session_id: "cache-session",
            model: &fixture.model,
            protocol: "openai-responses",
            status_code: 502,
            error_code: Some("upstream_timeout"),
            model_route_id: Some(fixture.route_id),
            upstream_account_id: Some(fixture.upstream_account_id),
            observed_at: crate::db::unix_millis(),
        },
    );
    fixture.state.routing_persistence_db.close().await;
    let lookup = |key: &AuthenticatedKey, model: &str, hint| {
        session_route_account_to_avoid(
            &fixture.state,
            key,
            request_id,
            &hints,
            model,
            "openai-responses",
            hint,
        )
    };
    assert_eq!(
        lookup(&key, &fixture.model, None),
        Some((fixture.route_id, fixture.upstream_account_id))
    );
    assert_eq!(
        lookup(&key, &fixture.model, Some(fixture.upstream_account_id)),
        None
    );
    assert_eq!(lookup(&key, "other-model", None), None);
    for dimension in ["tenant", "principal", "key", "generation"] {
        let mut other = key.clone();
        match dimension {
            "tenant" => other.tenant_id = Uuid::new_v4(),
            "principal" => other.principal_id = Uuid::new_v4(),
            "key" => other.key_id = Uuid::new_v4(),
            _ => other.credential_generation += 1,
        }
        assert_eq!(lookup(&other, &fixture.model, None), None);
    }
    fixture.state.routing_persistence.drain_for_test().await;
}

#[tokio::test]
async fn response_headers_and_eof_do_not_wait_for_operator_stage_observation() {
    let original = json!({
        "id": "stage-observation",
        "object": "chat.completion",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_uri = format!("http://{}", listener.local_addr().unwrap());
    let (release_headers, headers) = tokio::sync::oneshot::channel::<()>();
    let (post_seen, post) = tokio::sync::oneshot::channel::<()>();
    let pending = std::sync::Arc::new(std::sync::Mutex::new(Some((post_seen, headers))));
    let payload = original.clone();
    let upstream = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().route(
                "/v1/chat/completions",
                axum::routing::post(move || {
                    let (post_seen, headers) =
                        pending.lock().unwrap().take().expect("one upstream POST");
                    let payload = payload.clone();
                    async move {
                        post_seen.send(()).unwrap();
                        headers.await.unwrap();
                        axum::Json(payload)
                    }
                }),
            ),
        )
        .await
        .unwrap();
    });
    let fixture =
        response_usage_fixture_with_uri("operator-stage-observation", upstream_uri, 0).await;
    let request = json!({
        "model": fixture.model,
        "messages": [{"role": "user", "content": "stage observation"}],
        "max_tokens": 16,
        "stream": false
    });
    let sending = send_chat_usage_request(&fixture, &request);
    tokio::pin!(sending);
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            _ = post => {},
            _ = &mut sending => panic!("upstream headers are still held"),
        }
    })
    .await
    .expect("the admitted request must reach its single upstream POST");
    let admitted = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(admitted.len(), 1);
    let request_id = admitted[0].request_id;
    let gate = crate::db::Database::gate_in_flight_stage_for_test(request_id);
    release_headers.send(()).unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(2), async {
        let (_, response) = tokio::join!(gate.0.notified(), &mut sending);
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap()
    })
    .await
    .expect("the exact blocked operator UPDATE must not delay headers or EOF");
    assert_eq!(
        serde_json::from_slice::<Value>(&delivered).unwrap(),
        original
    );
    wait_for_request_settlement(&fixture, 1).await;
    let before = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(before[0].request_id, request_id);
    assert_eq!(before[0].status_code, Some(200));
    assert_eq!(
        before[0].in_flight_stage.as_deref(),
        Some("upstream_response_headers")
    );
    // Chat completion ids are not Responses conversation anchors.
    assert_exactly_once_side_effects(&fixture, request_id, None).await;
    gate.1.notify_one();
    fixture.state.routing_persistence.drain_for_test().await;
    let after = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(
        after[0].in_flight_stage, before[0].in_flight_stage,
        "late operator observation must not rewrite a completed request"
    );
    upstream.abort();
    assert!(upstream.await.unwrap_err().is_cancelled());
}
