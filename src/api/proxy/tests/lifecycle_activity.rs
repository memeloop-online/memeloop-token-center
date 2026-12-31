use super::*;

// Let the original-body writers run alongside the in-process TCP supplier
// and the gateway as the fixture drives all 65 streams on the caller task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sixty_five_small_streams_keep_activity_and_settle_once() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (releases, mut receivers) = tokio::sync::mpsc::channel(65);
    let server = tokio::spawn(async move {
        let mut owners = Vec::new();
        for _ in 0..65 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (release, wait) = tokio::sync::oneshot::channel::<()>();
            releases.send(release).await.unwrap();
            owners.push(tokio::spawn(async move {
                let mut request = [0_u8; 4096];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                let terminal = completed_codex_sse("small stream");
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    terminal.len()
                );
                socket.write_all(headers.as_bytes()).await.unwrap();
                socket.flush().await.unwrap();
                if wait.await.is_ok() {
                    let _ = socket.write_all(terminal.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            }));
        }
        for owner in owners {
            owner.await.unwrap();
        }
    });
    let fixture =
        response_usage_fixture_with_uri_and_contract("sixty-five-lifecycles", endpoint, 0, None)
            .await;
    fixture
        .state
        .db
        .update_key_policy(
            fixture.key_id,
            KeyPolicy {
                max_concurrency: Some(100),
                requests_per_minute: Some(1000),
                tokens_per_minute: Some(10_000_000),
                ..KeyPolicy::default()
            },
        )
        .await
        .unwrap();
    // Set up metrics access before the streams start writing to SQLite.
    let service = fixture
        .state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "lifecycle-metrics".to_owned(),
                scopes: vec!["metrics:read".to_owned()],
                tenant_external_id: None,
            },
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let mut streams = Vec::new();
    for expected in 1..=65 {
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            send_response_usage_request(
                &fixture,
                &json!({"model": fixture.model, "input": "small", "stream": true, "max_output_tokens": 16}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "stream {expected}");
        streams.push((response.into_body(), receivers.recv().await.unwrap()));
        assert_eq!(fixture.state.proxy_lifecycles.active(), expected);
    }
    assert_eq!(
        fixture
            .state
            .proxy_archive_stream_permits
            .available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY,
        "silent response headers must not occupy body writers"
    );
    // The counter also owns transient request-side uploads. Keep all response
    // bodies parked until those finish, without draining the responses.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pending = fixture.state.persistence.archive_activity_count();
            assert!(pending >= streams.len(), "lost a silent response owner");
            if pending == streams.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("additional archive work did not finish while streams were parked");
    let (used, limit, _, _) = fixture.state.proxy_memory_budget.snapshot();
    assert!(used < limit);
    let metrics = router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(
            Request::get("/metrics")
                .header(header::AUTHORIZATION, format!("Bearer {}", service.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let rendered = to_bytes(metrics.into_body(), 1024 * 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&rendered).contains(
        "memeloop_token_center_background_work_items{queue=\"proxy_lifecycles\",state=\"active\"} 65"
    ));
    let (cancelled_body, cancelled_release) = streams.remove(0);
    drop(cancelled_body);
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.state.proxy_lifecycles.active() != 64 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(cancelled_release);
    for (body, release) in streams {
        release.send(()).unwrap();
        let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("response.completed"));
    }
    server.await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.state.proxy_lifecycles.wait_for_idle(),
    )
    .await
    .expect("all 65 stream owners must exit");
    // Writers may enqueue metadata before exiting. Fence them before the gateway drain.
    fixture.state.persistence.drain_for_test().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let terminal_counts = || {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT COUNT(o.completed_at),
                    COUNT(CASE WHEN q.completed_at IS NOT NULL OR
                        (o.completed_at IS NOT NULL AND p.unknown_reason IS NOT NULL) THEN 1 END)
             FROM request_records q
             LEFT JOIN proxy_operational_terminals o ON o.request_id = q.id
             LEFT JOIN pending_proxy_settlements p ON p.request_id = q.id
             WHERE q.key_id = $1",
        )
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
    };
    // Idle stream owners do not imply that the independent SQLite writers
    // have finished. Fence their handoffs before the worker claims its first batch.
    // Keep one drain waiter. Only committed operational or financial progress
    // for these 65 streams can renew its stall deadline, not journal wakeups.
    let stall = Duration::from_secs(5);
    let mut deadline = tokio::time::Instant::now() + stall;
    let mut previous = None;
    let mut drain = std::pin::pin!(fixture.state.pending_terminals.drain());
    loop {
        // A fast drain needs no probe. The same deadline covers the delay,
        // pool checkout and query, with the drain still polled throughout.
        let sample = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => panic!("terminal drain stalled: last={previous:?}"),
            _ = &mut drain => None,
            counts = async {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let at = tokio::time::Instant::now();
                (at, terminal_counts().await.unwrap())
            }, if !matches!(previous, Some((_, (65, 65)))) => Some(counts),
        };
        assert!(
            tokio::time::Instant::now() < deadline,
            "terminal drain stalled: last={previous:?}"
        );
        let Some((at, counts)) = sample else { break };
        if let Some((last_at, (operational, ready))) = previous {
            assert!(
                counts.0 >= operational && counts.1 >= ready,
                "terminal counts regressed: previous=({operational}, {ready}), current={counts:?}"
            );
            if counts != (operational, ready) {
                // The change could have happened just after the previous
                // read. Never credit the time spent discovering it.
                deadline = last_at + stall;
            }
        }
        previous = Some((at, counts));
    }
    tokio::time::timeout(stall, fixture.state.responses_request_spool.drain_uploads())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "request uploads must drain: {}",
                fixture.state.db.gateway_persistence_metrics()
            )
        });
    tokio::time::timeout(stall, fixture.state.routing_persistence.drain())
        .await
        .expect("routing writers must drain");
    tokio::time::timeout(stall, drain_archive_capture(&fixture))
        .await
        .expect("archive writers must drain");
    // Drive the worker's two queues in batches. Bound stalls, not the sum
    // of 65 real SQLite transactions. A deferred write is eligible next pass.
    let db = &fixture.state.db;
    let mut progress = tokio::time::Instant::now();
    let mut previous = (0, 0);
    loop {
        let owner = Uuid::now_v7();
        let mut projected = false;
        for request in db
            .claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap()
        {
            if db
                .write_claimed_terminal_stats_task(owner, request)
                .await
                .unwrap()
            {
                projected = true;
            }
        }
        db.publish_pending_proxy_started_events().await.unwrap();
        if projected {
            progress = tokio::time::Instant::now();
            continue;
        }
        let (_, ready) = terminal_counts().await.unwrap();
        let finished: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_events WHERE key_id = $1 AND event_kind = 'finished'",
        )
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM terminal_projection_outbox WHERE key_id = $1 AND projected_at IS NULL")
            .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
        if ready == 65 && finished == 65 && pending == 0 {
            break;
        }
        if (ready, finished) != previous {
            previous = (ready, finished);
            progress = tokio::time::Instant::now();
            continue;
        }
        assert!(
            progress.elapsed() < stall,
            "terminal worker stalled: ready={ready}, finished={finished}, pending={pending}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let rows = sqlx::query(
        "SELECT COALESCE(q.status_code, o.status_code) AS status_code, q.completed_at, q.status_code AS financial_status, r.status, r.actual_micros, p.state AS pending_state, p.unknown_reason, o.error_code AS operational_error, o.completed_at AS operational_completed, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = q.reservation_id) AS ledger_count, (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.event_kind = 'finished') AS event_count FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id LEFT JOIN pending_proxy_settlements p ON p.request_id = q.id LEFT JOIN proxy_operational_terminals o ON o.request_id = q.id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 65);
    let mut cancelled = 0;
    for row in rows {
        let status = row.get::<i64, _>("status_code");
        assert!(status == 200 || status == 499, "terminal status {status}");
        cancelled += usize::from(status == 499);
        if status == 499 {
            assert_eq!(row.get::<Option<i64>, _>("completed_at"), None);
            assert_eq!(row.get::<Option<i64>, _>("financial_status"), None);
            assert_eq!(row.get::<String, _>("status"), "reserved");
            assert_eq!(row.get::<Option<i64>, _>("actual_micros"), None);
            assert_eq!(row.get::<String, _>("pending_state"), "pending");
            assert_eq!(
                row.get::<String, _>("unknown_reason"),
                "authoritative_usage_unavailable"
            );
            assert_eq!(
                row.get::<String, _>("operational_error"),
                "client_cancelled"
            );
            assert!(row.get::<Option<i64>, _>("operational_completed").is_some());
            assert_eq!(row.get::<i64, _>("ledger_count"), 0);
            assert_eq!(row.get::<i64, _>("event_count"), 1);
        } else {
            assert!(row.get::<Option<i64>, _>("completed_at").is_some());
            assert_eq!(row.get::<String, _>("status"), "settled");
            assert_eq!(row.get::<i64, _>("ledger_count"), 1);
            assert_eq!(row.get::<i64, _>("event_count"), 1);
        }
    }
    assert_eq!(cancelled, 1);
    assert_eq!(fixture.state.proxy_lifecycles.active(), 0);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (used, _, retained, _) = fixture.state.proxy_memory_budget.snapshot();
            if used == 0 && retained == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("live journal must reap durable terminal payloads and release every memory permit");
    assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, 0);
    pool.close().await;
}

#[tokio::test]
async fn lifecycle_count_does_not_bypass_real_byte_admission() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("lifecycle-byte-capacity", &upstream, 0).await;
    let held = fixture.state.proxy_memory_budget.reservation();
    assert!(held.try_grow(fixture.state.config.proxy_memory_budget_bytes as usize, 1));
    let payload = json!({"model": fixture.model, "input": "small", "stream": true});
    let mut waiting = Box::pin(send_response_usage_request(&fixture, &payload));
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
    assert_eq!(
        fixture.state.proxy_memory_budget.snapshot().0,
        fixture.state.config.proxy_memory_budget_bytes as usize
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        reservations, 0,
        "lifecycle activity does not bypass byte credits"
    );
    drop(waiting);
    assert_eq!(
        fixture
            .state
            .proxy_memory_budget
            .required_waiters_for_test(),
        0
    );
    assert_eq!(fixture.state.proxy_lifecycles.active(), 0);
    assert!(
        fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
    pool.close().await;
    drop(held);
    assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, 0);
    upstream.verify().await;
}
