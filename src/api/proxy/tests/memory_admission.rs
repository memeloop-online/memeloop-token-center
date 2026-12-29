use super::*;

#[test]
fn gateway_entry_reuses_the_identity_frame() {
    fn frame<F: std::future::Future>(_: impl FnOnce(AppState) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    let gateway = frame(|state| {
        let memory = state.proxy_memory_budget.reservation();
        proxy_gateway_request(
            state,
            HeaderMap::new(),
            Bytes::new(),
            memory,
            None,
            Protocol::OpenAiResponses,
        )
    });
    let identity = frame(|state| {
        let memory = state.proxy_memory_budget.reservation();
        proxy_with_identity_and_conversation_spool(
            state,
            HeaderMap::new(),
            Bytes::new(),
            Protocol::OpenAiResponses,
            None,
            None,
            None,
            memory,
            None,
        )
    });
    assert_eq!(gateway, identity);
}

#[tokio::test]
async fn routing_queue_does_not_embed_the_billing_transaction() {
    fn billing_frame<'a, F: std::future::Future>(
        _: impl FnOnce(&'a crate::db::Database, StartProxyRequest<'a>) -> F,
    ) -> usize {
        std::mem::size_of::<F>()
    }
    let billing = billing_frame(|db, input| {
        db.start_proxy_forwarding_admission(
            input,
            None,
            None,
            crate::db::AdmissionOwner::Initialize(None),
        )
    });
    let (mut state, _directory) = crate::api::tests::test_state().await;
    let context = proxy_diagnostics::Context::new();
    let mut cancellation = lifecycle::CancellationGuard::default();
    let memory = state.proxy_memory_budget.reservation();
    let permit = state.proxy_lifecycles.start();
    let routing = route_parsed_request(
        &mut state,
        HeaderMap::new(),
        Bytes::new(),
        Protocol::OpenAiResponses,
        AuthenticatedKey {
            key_id: Uuid::nil(),
            tenant_id: Uuid::nil(),
            principal_id: Uuid::nil(),
            account_id: Uuid::nil(),
            alias: "test".into(),
            currency: "USD".into(),
            credential_generation: 0,
            policy: KeyPolicy::default(),
        },
        None,
        None,
        memory,
        None,
        &mut cancellation,
        permit,
        Value::Null,
        0,
        proxy_diagnostics::Phase::new(context, "route_preparation"),
        context,
        Default::default(),
        "test".into(),
        false,
        RouteSelectionOptions {
            request_endpoint: None,
            upstream_account_hint: None,
            avoid_route_account: None,
            selection_seed: context.request_id,
        },
        Vec::new(),
        None,
    );
    let queued = std::mem::size_of_val(&routing);
    assert!(
        queued < billing,
        "routing: {queued} bytes; billing: {billing}"
    );
}

#[test]
fn large_unpinned_traffic_input_moves_while_pinned_envelopes_stay_independent() {
    let request = json!({"model":"test","input":"x".repeat(8 * 1024 * 1024)});
    let ptr = request["input"].as_str().unwrap().as_ptr();
    let (input, baseline) = traffic_policy_input(request, None);
    assert!(baseline.is_none());
    assert_eq!(input["input"].as_str().unwrap().as_ptr(), ptr);

    let (mut input, baseline) = traffic_policy_input(input, Some(Uuid::now_v7()));
    let baseline = baseline.unwrap();
    assert_ne!(baseline["input"].as_str().unwrap().as_ptr(), ptr);
    input["input"] = json!("rewritten");
    assert_eq!(baseline["input"].as_str().unwrap().len(), 8 * 1024 * 1024);
}

#[tokio::test]
async fn source_backed_conversation_releases_all_raw_request_permits() {
    use axum::body::Body;

    let directory = tempfile::tempdir().unwrap();
    let admission =
        crate::gateway_body::request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let source = Bytes::from_static(br#"{"model":"gpt-5.6-sol","input":"source-backed"}"#);
    let spool = std::sync::Arc::new(
        admission
            .capture(Body::from(source.clone()), source.len(), Some(source.len()))
            .await
            .unwrap(),
    );
    let budget = crate::gateway_body::memory::ProxyMemoryBudget::new(1024 * 1024);
    let conversation = std::sync::Arc::new(ProxyConversation {
        key: crate::model::AuthenticatedKey {
            key_id: Uuid::nil(),
            tenant_id: Uuid::nil(),
            principal_id: Uuid::nil(),
            account_id: Uuid::nil(),
            alias: "test".to_owned(),
            currency: "USD".to_owned(),
            credential_generation: 0,
            policy: KeyPolicy::default(),
        },
        request_body: ConversationBody::Spool(spool),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    });
    let released = budget.reservation();
    assert!(released.try_grow(
        source.len(),
        crate::gateway_body::memory::REQUEST_MEMORY_WEIGHT,
    ));
    conversation.release_working_copies(&released);
    assert_eq!(budget.snapshot().0, 0);
    let blocker = budget.reservation();
    assert!(blocker.try_grow(1024 * 1024, 1));
    let memory = budget.reservation();
    let blocked = conversation
        .project(
            &memory,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await;
    assert!(matches!(
        blocked,
        Err(crate::error::AppError::Capacity {
            code: "proxy_memory_projection",
            ..
        })
    ));
    assert_eq!(admission.read_count_for_test(), 0);
    drop(blocker);
    let recovered = ProxyConversation {
        key: conversation.key.clone(),
        request_body: conversation.request_body.clone(),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    };
    let decode_budget = recovered
        .project(
            &memory,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(decode_budget.request_json["model"], json!("gpt-5.6-sol"));
    assert_eq!(admission.read_count_for_test(), 1);
    drop(decode_budget);
    assert_eq!(budget.snapshot().0, 0);

    // With 64 KiB units, a 64 KiB source plus a 64 KiB response fits exactly
    // at 2x decode budget weight (5 units), but not at source-backed 3x (6).
    let large_source = Bytes::from(vec![b'x'; 64 * 1024]);
    let combined_spool = std::sync::Arc::new(
        admission
            .capture(
                Body::from(large_source.clone()),
                large_source.len(),
                Some(large_source.len()),
            )
            .await
            .unwrap(),
    );
    let combined_conversation = ProxyConversation {
        key: conversation.key.clone(),
        request_body: ConversationBody::Spool(combined_spool),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    };
    let combined_budget = crate::gateway_body::memory::ProxyMemoryBudget::new(320 * 1024);
    let combined_memory = combined_budget.reservation();
    assert!(!combined_conversation.reserve_for_buffered_response(
        &combined_memory,
        64 * 1024,
        tokio::time::Instant::now(),
    ));
    assert_eq!(combined_budget.snapshot().0, 0);

    // Source-backed native streams have released all raw working copies before
    // unexpected buffered response admission. The retained partition is four
    // 64 KiB units: 96 KiB would fit with an incorrect 2x decode budget but not
    // with the real source replay+parse 3x reservation.
    let transition_source = Bytes::from(vec![b'y'; 96 * 1024]);
    let transition_spool = std::sync::Arc::new(
        admission
            .capture(
                Body::from(transition_source.clone()),
                transition_source.len(),
                Some(transition_source.len()),
            )
            .await
            .unwrap(),
    );
    let transition_conversation = ProxyConversation {
        key: conversation.key.clone(),
        request_body: ConversationBody::Spool(transition_spool),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    };
    let transition_budget = crate::gateway_body::memory::ProxyMemoryBudget::new(1024 * 1024);
    assert!(
        !transition_budget
            .reservation()
            .reserve_unexpected_buffered_request(
                transition_conversation.request_body.len(),
                transition_conversation.request_body.decode_weight(),
            )
            .await
    );
    assert_eq!(transition_budget.snapshot().2, 0);

    // Same stream and budget, but with no terminal body projection. Session
    // affinity still uses the hints and the response pays for its own bytes.
    let mut routing = transition_conversation;
    routing.hints.session_id = Some("routing-only".into());
    routing.request_body = ConversationBody::RoutingOnly {
        source_backed: true,
    };
    let routing_memory = transition_budget.reservation();
    assert!(routing_memory.try_reserve_json(br#"{"input":"routing-only"}"#));
    routing.release_working_copies(&routing_memory);
    assert_eq!(transition_budget.snapshot().0, 0);
    assert!(routing.is_source_backed());
    assert_eq!(routing.hints.session_id.as_deref(), Some("routing-only"));
    assert!(routing.projection().is_none());
    assert!(routing_memory.reserve_buffered_response(64 * 1024, tokio::time::Instant::now()));
    assert!(transition_budget.snapshot().0 > 0);
    assert_eq!(transition_budget.snapshot().2, 0);
    drop(routing_memory);
    assert_eq!(transition_budget.snapshot().0, 0);

    let invalid = std::sync::Arc::new(
        admission
            .capture(Body::from(Bytes::from_static(b"{")), 1, Some(1))
            .await
            .unwrap(),
    );
    let invalid_conversation = ProxyConversation {
        key: conversation.key.clone(),
        request_body: ConversationBody::Spool(invalid),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    };
    assert!(
        invalid_conversation
            .project(
                &memory,
                tokio::time::Instant::now() + Duration::from_secs(5)
            )
            .await
            .is_err()
    );
    assert_eq!(admission.read_count_for_test(), 2);
    assert_eq!(budget.snapshot().0, 0);
}

// Let the first upload progress while the second 8 MiB body is encoded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_large_streams_dispatch_while_buffered_partition_is_busy() {
    let fixture = std::sync::Arc::new(codex_route_fixture("large-stream-admission").await);
    // The gateway conservatively reserves input bytes as tokens. Admit both
    // 8 MiB requests through the credential's real TPM and prepaid balance so
    // this test reaches the memory partition behavior it intends to exercise.
    fixture
        .state
        .db
        .update_key_policy(
            fixture.key_id,
            KeyPolicy {
                tokens_per_minute: Some(32 * 1024 * 1024),
                ..KeyPolicy::default()
            },
        )
        .await
        .unwrap();
    fixture
        .state
        .db
        .grant(
            fixture.credit_account_id,
            Decimal::from(32),
            "large stream memory admission fixture",
            "large-stream-memory-admission-balance",
        )
        .await
        .unwrap();
    let held = fixture.state.proxy_memory_budget.reservation();
    let retained_partition = fixture.state.config.proxy_memory_budget_bytes as usize / 4;
    assert!(held.try_grow(retained_partition, 1));
    assert!(held.finalize_request(tokio::time::Instant::now() + Duration::from_secs(1)));
    // Keep both PUTs live, but fence their final SQL handoff from ingress
    // and cancellation writes. One SQLite busy-BEGIN backoff alone consumes
    // the entire drain budget. No database connection is held by these gates.
    let mut handoff = fixture
        .state
        .db
        .saturate_gateway_persistence_for_test()
        .await;
    let journal = &fixture.state.pending_terminals;
    let finance = journal.hold_writer_for_test().await;
    let observation = journal.hold_operational_for_test().await;
    let dispatched = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let signal = dispatched.clone();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(move |_: &wiremock::Request| {
            signal.add_permits(1);
            ResponseTemplate::new(200)
                .set_body_raw(completed_codex_sse("done"), "text/event-stream")
                .set_delay(Duration::from_secs(60))
        })
        .expect(2)
        .mount(&upstream)
        .await;
    let mut requests = Vec::new();
    for _ in 0..2 {
        let fixture = fixture.clone();
        let endpoint = upstream.uri();
        let mut request = tokio::spawn(async move {
            send_codex_route_to_endpoint(
                &fixture,
                endpoint,
                "/v1/responses",
                json!({
                    "model": fixture.model,
                    "input": "x".repeat(8 * 1024 * 1024),
                    "stream": true
                }),
            )
            .await
        });
        // Observe actual dispatch before starting the next ingress. A local
        // admission error is ready first and must fail with its response rather
        // than being misreported as a dispatch timeout. The upstream delays
        // headers, so a dispatched request remains active while the next large
        // stream enters the gateway.
        tokio::select! {
            biased;
            response = &mut request => {
                let response = response.expect("large stream request task");
                let status = response.status();
                let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                    .await
                    .expect("early large stream response body");
                panic!(
                    "large stream returned before upstream dispatch: status={status}, body={}",
                    String::from_utf8_lossy(&body)
                );
            }
            permit = dispatched.acquire() => {
                permit.expect("dispatch semaphore remains open").forget();
            }
            _ = tokio::time::sleep(Duration::from_secs(15)) => {
                panic!("large stream did not reach upstream");
            }
        }
        requests.push(request);
    }
    assert_eq!(
        fixture.state.proxy_memory_budget.snapshot().2,
        retained_partition
    );
    for request in requests {
        assert!(!request.is_finished());
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
    }
    // Aborting the HTTP observer must not cancel a submitted original
    // upload. Its request-spool writer owns the last carrier segment.
    // Queue only the final SQL handoffs before SQLite's single archive
    // connection. A 250 ms pool timeout would cost at least 5 s of backoff.
    drop(handoff.split(1).expect("one archive metadata slot"));
    let drained = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.state.responses_request_spool.drain_uploads(),
    )
    .await;
    drop(handoff);
    drained.unwrap_or_else(|_| {
        panic!(
            "original request writers did not drain: {}",
            fixture.state.db.gateway_persistence_metrics()
        )
    });
    assert_eq!(
        fixture.state.proxy_memory_budget.snapshot().0,
        retained_partition
    );
    drop(held);
    assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, 0);
    drop((finance, observation));
    upstream.verify().await;
}

#[tokio::test]
async fn executed_response_rejects_memory_without_waiting_or_replaying_upstream() {
    let fixture = std::sync::Arc::new(codex_route_fixture("response-memory-reject").await);
    let held = fixture.state.proxy_memory_budget.reservation();
    // Responses ingress is charged for its actual small source, rather than
    // the configured 64 MiB maximum. Leave enough room for that request while
    // keeping a valid upstream body too large for the remaining memory.
    let ingress_allowance = 4 * 1024 * 1024;
    assert!(held.try_grow(
        fixture.state.config.proxy_memory_budget_bytes as usize - ingress_allowance,
        1,
    ));
    // The request releases its ingress charge before response admission. The
    // declared upstream body therefore has to need more than that allowance,
    // or a one-unit reservation would succeed in the freed capacity.
    let output_len = ingress_allowance / 3 / 2 + 64 * 1024;
    let upstream_body = completed_codex_sse(&"x".repeat(output_len));
    assert!(upstream_body.len() < MAX_PROXY_RESPONSE_BODY);
    assert!(
        upstream_body
            .len()
            .saturating_mul(crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT)
            > ingress_allowance,
        "declared response must not fit in the memory left after ingress"
    );
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(upstream_body, "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let endpoint = upstream.uri();
    let owned_fixture = fixture.clone();
    let request = tokio::spawn(async move {
        let payload = serde_json::to_vec(&json!({
            "model": owned_fixture.model,
            "input": "fail without retry",
            "stream": false
        }))
        .unwrap();
        let request = Request::post("/v1/responses")
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", owned_fixture.key),
            )
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, payload.len())
            .body(Body::from(payload))
            .unwrap();
        codex_transport::with_test_endpoint(
            endpoint,
            router_for_role(owned_fixture.state.clone(), RuntimeRole::Gateway).oneshot(request),
        )
        .await
        .unwrap()
    });
    let response = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("executed response memory rejection returns without queueing")
        .expect("request task");
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(body.contains("upstream_response_memory_capacity"), "{body}");
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    let rows = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            if rows.len() == 1 && rows[0].error_code.is_some() {
                break rows;
            }
            tokio::time::sleep(pending_delivery::OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .expect("memory rejection is recorded");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_response_memory_capacity")
    );
    upstream.verify().await;
    drop(held);
}

#[tokio::test]
async fn exhausted_memory_waits_before_upstream_and_recovers_chunked_request() {
    let fixture = codex_route_fixture("memory-admission-capacity").await;
    let held = fixture.state.proxy_memory_budget.reservation();
    assert!(held.try_grow(fixture.state.config.proxy_memory_budget_bytes as usize, 1));
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("capacity recovered"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let payload = serde_json::to_vec(&json!({
        "model": fixture.model,
        "input": "no allocation without admission",
        "stream": false
    }))
    .unwrap();
    let split = payload.len() / 2;
    let chunks = vec![
        Ok::<_, std::convert::Infallible>(Bytes::copy_from_slice(&payload[..split])),
        Ok(Bytes::copy_from_slice(&payload[split..])),
    ];
    let request = Request::post("/v1/responses")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from_stream(futures_util::stream::iter(chunks)))
        .unwrap();
    assert!(!request.headers().contains_key(header::CONTENT_LENGTH));
    let mut waiting = Box::pin(codex_transport::with_test_endpoint(
        upstream.uri(),
        router_for_role(fixture.state.clone(), RuntimeRole::Gateway).oneshot(request),
    ));
    futures_util::future::poll_fn(|context| {
        assert!(std::future::Future::poll(waiting.as_mut(), context).is_pending());
        if fixture
            .state
            .proxy_memory_budget
            .required_waiters_for_test()
            > 0
        {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    assert_eq!(
        fixture.state.proxy_lifecycles.active(),
        0,
        "body admission precedes the handler lifecycle"
    );
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0, "budget wait cannot reserve or dispatch");
    assert_eq!(
        fixture.state.proxy_memory_budget.snapshot().0,
        fixture.state.config.proxy_memory_budget_bytes as usize
    );
    pool.close().await;
    drop(held);
    let response = waiting.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    drain_completed_response_archive(&fixture).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "waiting is not an early request failure");
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        refs.response_archive_state,
        crate::model::RequestArchiveState::Bound
    );
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap(),
        Bytes::from(completed_codex_sse("capacity recovered"))
    );
    let delivered: Value = serde_json::from_slice(&delivered).unwrap();
    assert_eq!(
        delivered["output"][0]["content"][0]["text"],
        "capacity recovered"
    );
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    upstream.verify().await;
}
