use super::*;
use futures_util::FutureExt;

async fn probe_guard(fixture: &CodexRouteFixture) -> (UpstreamAttemptGuard, sqlx::AnyPool) {
    fixture
        .state
        .db
        .record_upstream_account_failure(
            fixture.upstream_account_id,
            1,
            UpstreamFailureKind::InvalidResponse,
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_account_health SET cooldown_until=0, probe_lease_until=0 WHERE upstream_account_id=$1")
        .bind(fixture.upstream_account_id.to_string()).execute(&pool).await.unwrap();
    let revision: i64 = sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id=$1")
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let admission = fixture
        .state
        .db
        .claim_upstream_account_attempt_at_revision_with_health_config(
            fixture.upstream_account_id,
            1,
            revision,
            fixture.state.config.upstream_health,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(admission, UpstreamAttemptAdmission::Probe { .. }));
    (
        UpstreamAttemptGuard::new(
            &fixture.state,
            Uuid::new_v4(),
            fixture.route_id,
            fixture.upstream_account_id,
            1,
            revision,
            admission,
            None,
        ),
        pool,
    )
}

#[tokio::test]
async fn queued_delivery_recovery_respects_epoch_generation_revision_and_probe_expiry() {
    for fence in ["epoch", "generation", "revision", "expiry"] {
        let fixture = codex_route_fixture(&format!("queued-fence-{fence}")).await;
        let (mut guard, pool) = probe_guard(&fixture).await;
        let holders = fixture
            .state
            .routing_persistence_db
            .hold_group_snapshot_pool_for_tests()
            .await;
        assert!(guard.delivered_validated_output().now_or_never().is_some());
        let statement = match fence {
            "epoch" => {
                "UPDATE upstream_account_health SET probe_lease_token='newer-epoch' WHERE upstream_account_id=$1"
            }
            "generation" => {
                "UPDATE upstream_accounts SET credential_generation=credential_generation+1 WHERE id=$1"
            }
            "revision" => "UPDATE upstream_accounts SET updated_at=updated_at+1 WHERE id=$1",
            _ => {
                "UPDATE upstream_account_health SET probe_lease_until=0 WHERE upstream_account_id=$1"
            }
        };
        sqlx::query(statement)
            .bind(fixture.upstream_account_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            guard
                .complete(UpstreamAttemptTerminal::Inconclusive)
                .now_or_never()
                .is_some()
        );
        drop(holders);
        fixture.state.routing_persistence.drain_for_test().await;
        let failures: i64 = sqlx::query_scalar(
            "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
        )
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(failures, 1, "stale recovery crossed {fence}");
        assert!(
            !fixture
                .state
                .metrics
                .render(&crate::metrics::RuntimeMetrics::default())
                .contains("event=\"recovered\"")
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn cancelled_lease_abandonment_retains_recovery_order_and_bounded_cleanup() {
    let fixture = codex_route_fixture("cancelled-recovery-ack").await;
    let (mut guard, pool) = probe_guard(&fixture).await;
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    guard.delivered_validated_output().await;
    assert!(guard.abandon_without_observe().now_or_never().is_none());
    drop(guard);
    let lease_until: i64 = sqlx::query_scalar(
        "SELECT probe_lease_until FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(lease_until > crate::db::unix_millis());
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
    let failures: i64 = sqlx::query_scalar(
        "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failures, 0);
    pool.close().await;
}

#[tokio::test]
async fn queued_recovery_cannot_overwrite_acknowledged_authentication_failure() {
    let fixture = codex_route_fixture("acknowledged-authentication-fence").await;
    let (mut guard, pool) = probe_guard(&fixture).await;
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    guard.delivered_validated_output().await;
    let (token, revision): (String, i64) = sqlx::query_as("SELECT probe_lease_token, transport_revision FROM upstream_account_health WHERE upstream_account_id=$1")
        .bind(fixture.upstream_account_id.to_string()).fetch_one(&pool).await.unwrap();
    assert!(
        fixture
            .state
            .db
            .record_upstream_account_probe_failure_at_revision_with_health_config(
                fixture.upstream_account_id,
                1,
                revision,
                Uuid::parse_str(&token).unwrap(),
                UpstreamFailureKind::Authentication,
                fixture.state.config.upstream_health,
            )
            .await
            .unwrap()
    );
    guard.complete(UpstreamAttemptTerminal::Inconclusive).await;
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
    let failure: String = sqlx::query_scalar(
        "SELECT last_failure_kind FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failure, UpstreamFailureKind::Authentication.as_str());
    assert!(
        !fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default())
            .contains("event=\"recovered\"")
    );
    pool.close().await;
}

#[tokio::test]
async fn saturated_terminal_publication_converges_by_fenced_probe_expiry() {
    let fixture = codex_route_fixture("saturated-terminal-expiry").await;
    let (mut guard, pool) = probe_guard(&fixture).await;
    fixture.state.routing_persistence.drain_for_test().await;
    let saturation = fixture.state.routing_persistence.hold_all_jobs_for_test();
    assert!(
        !fixture
            .state
            .routing_persistence
            .submit(1, async { panic!("rejected work ran") })
    );
    guard.delivered_validated_output().await;
    assert!(
        guard
            .complete(UpstreamAttemptTerminal::Succeeded)
            .now_or_never()
            .is_some()
    );
    assert!(
        fixture
            .state
            .routing_persistence
            .render_routing()
            .contains("outcome=\"capacity\"} 3\n")
    );
    let failures: i64 = sqlx::query_scalar(
        "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failures, 1);
    drop(guard);
    drop(saturation);
    fixture.state.routing_persistence.drain_for_test().await;
    sqlx::query(
        "UPDATE upstream_account_health SET probe_lease_until=0 WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let admission = fixture
        .state
        .db
        .claim_upstream_account_attempt_with_health_config(
            fixture.upstream_account_id,
            1,
            fixture.state.config.upstream_health,
        )
        .await
        .unwrap();
    assert!(matches!(admission, UpstreamAttemptAdmission::Probe { .. }));
    let revision: i64 = sqlx::query_scalar("SELECT updated_at FROM upstream_accounts WHERE id=$1")
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut recovery = UpstreamAttemptGuard::new(
        &fixture.state,
        Uuid::new_v4(),
        fixture.route_id,
        fixture.upstream_account_id,
        1,
        revision,
        admission,
        None,
    );
    recovery.complete(UpstreamAttemptTerminal::Succeeded).await;
    fixture.state.routing_persistence.drain_for_test().await;
    let failures: i64 = sqlx::query_scalar(
        "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        failures, 1,
        "customer success is not an account health sample"
    );
    pool.close().await;
}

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
async fn mandatory_quota_fence_does_not_wait_for_optional_observe() {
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
        UpstreamAttemptAdmission::Healthy {
            failure_epoch: Uuid::new_v4(),
        },
        None,
    );
    guard
        .complete(UpstreamAttemptTerminal::Failed {
            kind: UpstreamFailureKind::RateLimited,
            reason: UpstreamHealthReason::RateLimited,
            failure_stage: "upstream_status",
        })
        .now_or_never()
        .expect("quota response must return before diagnostic persistence");
    fixture.state.routing_persistence.drain_for_test().await;
    let diagnostics = fixture
        .state
        .db
        .request_upstream_transport_diagnostics(request_id)
        .await
        .unwrap();
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].failure_kind, "rate_limited");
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
async fn health_publication_returns_ready_without_polling_sql() {
    let fixture = codex_route_fixture("health-publication-ready").await;
    let holders = fixture
        .state
        .routing_persistence_db
        .hold_group_snapshot_pool_for_tests()
        .await;
    let mut guard = UpstreamAttemptGuard::new(
        &fixture.state,
        Uuid::new_v4(),
        fixture.route_id,
        fixture.upstream_account_id,
        1,
        0,
        UpstreamAttemptAdmission::SharedProbe {
            lease_token: Uuid::new_v4(),
        },
        None,
    );
    assert!(guard.delivered_validated_output().now_or_never().is_some());
    assert!(
        guard
            .complete(UpstreamAttemptTerminal::Succeeded)
            .now_or_never()
            .is_some()
    );
    drop(holders);
    fixture.state.routing_persistence.drain_for_test().await;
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
