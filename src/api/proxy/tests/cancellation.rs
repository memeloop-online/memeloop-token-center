use super::*;

const OBSERVATION_INTERVAL: Duration = Duration::from_millis(10);
const CANCELLATION_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) async fn assert_original_response(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
    expected: &[u8],
) {
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let object = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(object) = fixture
                .state
                .archive
                .raw_capture_reference(key.tenant_id, request_id, "response")
                .await
                .unwrap()
            {
                break object;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the supplier original must survive downstream cancellation");
    assert_eq!(object.size_bytes, expected.len() as u64);
    assert_eq!(
        object.blake3_digest,
        blake3::hash(expected).to_hex().to_string()
    );
    assert_eq!(
        fixture
            .state
            .archive
            .get_tenant_content(key.tenant_id, &object, expected.len())
            .await
            .unwrap()
            .as_ref(),
        expected
    );
    assert!(
        !fixture
            .state
            .archive
            .raw_capture_failed(key.tenant_id, request_id, "response")
            .await
            .unwrap()
    );
}

pub(super) async fn assert_unknown_request(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
    active_owners: usize,
) {
    assert_unknown_request_state(
        &fixture.state,
        &fixture.database_url,
        fixture.key_id,
        request_id,
        active_owners,
    )
    .await;
}

pub(super) async fn assert_unknown_request_state(
    state: &AppState,
    database_url: &str,
    key_id: Uuid,
    request_id: Uuid,
    active_owners: usize,
) {
    let mut phase = "owner";
    tokio::time::timeout(
        CANCELLATION_TIMEOUT,
        check_unknown_state(
            state,
            database_url,
            key_id,
            Some(request_id),
            active_owners,
            &mut phase,
        ),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "unknown request {request_id}: phase={phase}, owners={}/{}",
            state.proxy_lifecycles.active(),
            active_owners
        )
    });
}

async fn check_unknown_state(
    state: &AppState,
    database_url: &str,
    key_id: Uuid,
    request_id: Option<Uuid>,
    active_owners: usize,
    phase: &mut &'static str,
) -> Uuid {
    // Even the initial list lookup competes with the SQLite terminal
    // writer. For single-request fixtures defer it until owner release.
    if active_owners == 0 {
        state.proxy_lifecycles.wait_for_idle().await;
    }
    let request_id = match request_id {
        Some(id) => id,
        None => {
            *phase = "single request lookup";
            let rows = state.db.list_requests(key_id, 10).await.unwrap();
            assert_eq!(rows.len(), 1);
            rows[0].request_id
        }
    };
    *phase = "connect";
    let pool = sqlx::AnyPool::connect(database_url).await.unwrap();
    *phase = "terminal query";
    loop {
        let row = sqlx::query(
                "SELECT q.completed_at, q.status_code, q.usage_basis, q.terminal_cause_code, \
                 r.status AS reservation_status, r.actual_micros, \
                 p.state, p.unknown_reason, p.receipt_id, p.receipt_digest, p.cost_micros, \
                 o.status_code AS operational_status, o.error_code AS operational_error, \
                 o.completed_at AS operational_completed, o.stage AS operational_stage, \
                 (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = q.reservation_id) AS ledger_count, \
                 (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.event_kind = 'finished') AS event_count, \
                 (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.tenant_id = q.tenant_id AND e.key_id = q.key_id AND e.event_kind = 'finished' AND e.status_code = o.status_code AND e.event_at >= o.completed_at AND e.duration_ms = o.duration_ms AND (e.error_code = o.error_code OR (e.error_code IS NULL AND o.error_code IS NULL))) AS operational_event_count, \
                 (SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id = q.id) AS fact_count, \
                 (SELECT COUNT(*) FROM conversation_observations o WHERE o.request_id = q.id) AS observation_count \
                 FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id \
                 JOIN pending_proxy_settlements p ON p.request_id = q.id \
                 LEFT JOIN proxy_operational_terminals o ON o.request_id = q.id \
                 WHERE q.id = $1 AND q.key_id = $2",
            )
            .bind(request_id.to_string())
            .bind(key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            row.get::<Option<i64>, _>("completed_at"),
            None,
            "unknown request was financially completed: status={:?}, usage_basis={:?}, \
                 cause={:?}, reservation_status={}, actual_micros={:?}, settlement_state={}, \
                 financial_receipt_present={}, ledger_count={}",
            row.get::<Option<i64>, _>("status_code"),
            row.get::<Option<String>, _>("usage_basis"),
            row.get::<Option<String>, _>("terminal_cause_code"),
            row.get::<String, _>("reservation_status"),
            row.get::<Option<i64>, _>("actual_micros"),
            row.get::<String, _>("state"),
            row.get::<Option<String>, _>("receipt_id").is_some(),
            row.get::<i64, _>("ledger_count"),
        );
        let annotated = row.get::<Option<String>, _>("unknown_reason").as_deref()
            == Some("authoritative_usage_unavailable");
        let published = row.get::<Option<i64>, _>("operational_completed").is_some();
        if annotated && published && state.proxy_lifecycles.active() == active_owners {
            assert_eq!(row.get::<Option<i64>, _>("status_code"), None);
            assert_eq!(row.get::<String, _>("reservation_status"), "reserved");
            assert_eq!(row.get::<Option<i64>, _>("actual_micros"), None);
            assert_eq!(row.get::<String, _>("state"), "pending");
            assert_eq!(row.get::<Option<String>, _>("receipt_id"), None);
            assert_eq!(row.get::<Option<String>, _>("receipt_digest"), None);
            assert_eq!(row.get::<Option<i64>, _>("cost_micros"), None);
            for field in ["ledger_count", "fact_count", "observation_count"] {
                assert_eq!(row.get::<i64, _>(field), 0, "{field}");
            }
            // Operational completion is published once even while billing
            // remains unknown; it is not a financial settlement receipt.
            // event_at is the global monotonic cursor, not completed_at.
            assert_eq!(row.get::<i64, _>("event_count"), 1);
            assert_eq!(row.get::<i64, _>("operational_event_count"), 1);
            *phase = "visible request";
            let records = state.db.list_requests(key_id, 10).await.unwrap();
            let record = records
                .iter()
                .find(|record| record.request_id == request_id)
                .unwrap();
            assert_eq!(
                record.status_code,
                row.get::<Option<i64>, _>("operational_status")
            );
            assert_eq!(
                record.error_code,
                row.get::<Option<String>, _>("operational_error")
            );
            assert_eq!(record.completed_at, None);
            assert_eq!(record.billing.cost, None);
            assert!(record.usage.tokens.is_none());
            assert_eq!(
                record.lifecycle_state,
                if record.status_code == Some(499) {
                    crate::model::RequestLifecycleState::Cancelled
                } else if record.status_code.is_some_and(|status| status >= 400)
                    || record.error_code.is_some()
                {
                    crate::model::RequestLifecycleState::Failed
                } else {
                    crate::model::RequestLifecycleState::Succeeded
                }
            );
            let operational = record.operational_terminal.as_ref().unwrap();
            assert_eq!(
                Some(operational.completed_at),
                row.get::<Option<i64>, _>("operational_completed")
            );
            assert_eq!(
                operational.stage,
                row.get::<Option<String>, _>("operational_stage")
            );
            assert_eq!(
                operational.financial_state,
                crate::model::RequestFinancialState::Unknown
            );
            break;
        }
        *phase = if !published {
            "operational terminal"
        } else if !annotated {
            "unknown annotation"
        } else {
            "owner count"
        };
        tokio::time::sleep(OBSERVATION_INTERVAL).await;
        if published && !annotated {
            // The request and key are pinned even when the ID came from a
            // response header. Avoid polling every accounting table while
            // the writer annotates this row; recheck the full snapshot after.
            loop {
                let (completed, reason): (Option<i64>, Option<String>) = sqlx::query_as(
                    "SELECT q.completed_at, p.unknown_reason FROM request_records q \
                     JOIN pending_proxy_settlements p ON p.request_id = q.id \
                     WHERE q.id = $1 AND q.key_id = $2",
                )
                .bind(request_id.to_string())
                .bind(key_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
                if completed.is_some() || reason.is_some() {
                    break;
                }
                tokio::time::sleep(OBSERVATION_INTERVAL).await;
            }
        }
    }
    *phase = "close";
    pool.close().await;
    request_id
}

pub(super) async fn assert_unknown_receipt(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
    status_code: i64,
    error_code: &str,
    active_owners: usize,
) -> Value {
    let receipt = read_unknown_receipt(
        fixture,
        Some(request_id),
        active_owners,
        CANCELLATION_TIMEOUT,
    )
    .await;
    assert_eq!(receipt["status_code"], status_code);
    assert_eq!(receipt["error_code"], error_code);
    receipt
}

pub(super) async fn single_unknown_receipt(fixture: &CodexRouteFixture) -> Value {
    read_unknown_receipt(fixture, None, 0, CANCELLATION_TIMEOUT).await
}

// Opt in only after consuming the entire response. A dropped body can also
// belong to a single-request fixture and must keep the cancellation deadline.
pub(super) async fn unknown_receipt_after_eof(fixture: &CodexRouteFixture) -> Value {
    read_unknown_receipt(fixture, None, 0, TERMINAL_OBSERVATION_TIMEOUT).await
}

pub(super) async fn assert_single_unknown_receipt(
    fixture: &CodexRouteFixture,
    status_code: i64,
    error_code: Option<&str>,
) -> Value {
    assert_receipt_status(
        single_unknown_receipt(fixture).await,
        status_code,
        error_code,
    )
}

pub(super) async fn assert_unknown_receipt_after_eof(
    fixture: &CodexRouteFixture,
    status_code: i64,
    error_code: &str,
) -> Value {
    assert_receipt_status(
        unknown_receipt_after_eof(fixture).await,
        status_code,
        Some(error_code),
    )
}

fn assert_receipt_status(receipt: Value, status_code: i64, error_code: Option<&str>) -> Value {
    assert_eq!(receipt["status_code"], status_code);
    assert_eq!(receipt["error_code"], json!(error_code));
    receipt
}

async fn read_unknown_receipt(
    fixture: &CodexRouteFixture,
    request_id: Option<Uuid>,
    active_owners: usize,
    timeout: Duration,
) -> Value {
    let mut phase = "owner";
    let (receipt, detail) = tokio::time::timeout(timeout, async {
        let request_id = check_unknown_state(
            &fixture.state,
            &fixture.database_url,
            fixture.key_id,
            request_id,
            active_owners,
            &mut phase,
        )
        .await;
        // The probe locks pending entries and scans the journal synchronously.
        phase = "journal receipt";
        let receipt = loop {
            if let Some(receipt) = fixture
                .state
                .pending_terminals
                .receipt_jsons_for_test()
                .into_iter()
                .find(|receipt| receipt["request_id"] == request_id.to_string())
            {
                break receipt;
            }
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        };
        phase = "archive refs";
        let detail = fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, request_id)
            .await
            .unwrap();
        (receipt, detail)
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "unknown terminal: phase={phase}, owners={}/{}",
            fixture.state.proxy_lifecycles.active(),
            active_owners
        )
    });
    assert_eq!(receipt["usage_basis"], "not_observed");
    assert_eq!(receipt["claim"]["request_id"], receipt["request_id"]);
    assert_eq!(receipt["claim"]["tenant_id"], receipt["tenant_id"]);
    assert_eq!(receipt["claim"]["key_id"], fixture.key_id.to_string());
    assert_eq!(
        receipt["claim"]["reservation_id"],
        receipt["reservation"]["id"]
    );
    assert!(receipt["claim"]["fence"].as_str().is_some());
    assert!(
        receipt["claim"]["contract_digest"]
            .as_str()
            .is_some_and(|digest| !digest.is_empty())
    );
    let operational = detail.view.operational_terminal.as_ref().unwrap();
    assert_eq!(
        json!(detail.view.status_code),
        receipt["operational_terminal"]["status_code"]
    );
    assert_eq!(
        json!(detail.view.error_code),
        receipt["operational_terminal"]["error_code"]
    );
    assert_eq!(
        json!(detail.view.terminal_cause_code),
        receipt["operational_terminal"]["terminal_cause"]
    );
    assert_eq!(
        json!(operational.completed_at),
        receipt["operational_terminal"]["completed_at"]
    );
    assert_eq!(
        json!(operational.stage),
        receipt["operational_terminal"]["stage"]
    );
    receipt
}

async fn cancel_before_headers(stream: bool) {
    let fixture = codex_route_fixture("cancel-before-headers").await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
        .expect(1)
        .mount(&upstream)
        .await;
    let available = fixture.state.proxy_lifecycles.active();
    let mut request = Box::pin(send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "synthetic cancellation", "stream": stream}),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                _ = &mut request => panic!("upstream must not return headers before cancellation"),
                _ = tokio::time::sleep(OBSERVATION_INTERVAL) => {
                    if upstream.received_requests().await.unwrap().len() == 1 {
                        break;
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, None);
    let request_id = rows[0].request_id;
    assert_eq!(fixture.state.proxy_lifecycles.active(), available + 1);
    drop(request);
    assert_unknown_request(&fixture, request_id, available).await;
    if let Ok(mut entries) =
        tokio::fs::read_dir(fixture.state.pending_terminals.directory_for_test()).await
    {
        assert!(
            entries.next_entry().await.unwrap().is_none(),
            "runtime ACK must not require journal publication"
        );
    }
    drop(held);
    let receipt =
        assert_unknown_receipt(&fixture, request_id, 499, "client_cancelled", available).await;
    assert_eq!(
        receipt["operational_terminal"]["stage"],
        "upstream_response_headers"
    );
    assert_eq!(receipt["terminal_cause"], "client_disconnected");
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    upstream.verify().await;
}

#[tokio::test]
async fn cancelled_stream_request_preserves_unknown_without_zero_settlement() {
    cancel_before_headers(true).await;
}

#[tokio::test]
async fn cancelled_buffered_request_preserves_unknown_without_zero_settlement() {
    cancel_before_headers(false).await;
}

#[tokio::test]
async fn streaming_handoff_keeps_the_stream_owner_and_successful_settlement() {
    let fixture = codex_route_fixture("cancel-guard-stream-handoff").await;
    let (endpoint, release, server) = gated_completed_sse_upstream_endpoint(
        String::new(),
        completed_codex_sse("synthetic handoff"),
    )
    .await;
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "synthetic handoff", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, None);
    release.send(()).unwrap();
    to_bytes(response.into_body(), usize::MAX).await.unwrap();
    server.await.unwrap();
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(
        rows[0].status_code,
        Some(200),
        "terminal error_code={:?}",
        rows[0].error_code
    );
    assert_eq!(rows[0].error_code, None);
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
}

#[tokio::test]
async fn malformed_handoff_prefix_keeps_the_incomplete_response_cause() {
    let fixture = codex_route_fixture("cancel-guard-malformed-prefix").await;
    let active_owners = fixture.state.proxy_lifecycles.active();
    let upstream = MockServer::start().await;
    let prefix = "event: response.created\ndata: {\"type\":\"response.created\"}\n\n";
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("{prefix}{}", completed_codex_sse("synthetic handoff")),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "synthetic invalid prefix", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let request_id =
        Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
    let delivered = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let delivered = String::from_utf8(delivered.to_vec()).unwrap();
    assert_eq!(delivered.matches("event: response.failed").count(), 1);
    assert!(delivered.contains("upstream request failed"));
    assert!(!delivered.contains("response.completed"));
    assert!(!delivered.contains("synthetic handoff"));
    assert_unknown_receipt(
        &fixture,
        request_id,
        502,
        "upstream_incomplete_response",
        active_owners,
    )
    .await;
    upstream.verify().await;
}

#[tokio::test]
async fn cancellation_reloads_resized_reservation_and_settles_once() {
    let fixture = codex_route_fixture("cancel-resized-reservation").await;
    let database = &fixture.state.db;
    let key = database
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let price = database
        .upsert_model_price(&fixture.model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let reservation = database
        .start_proxy_request(StartProxyRequest {
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 7,
            output_token_ceiling: 11,
            protocol: "openai-responses",
            model: &fixture.model,
            request_object: &format!("gap://{request_id}/request"),
            upstream_account_id: Some(fixture.upstream_account_id),
            model_route_id: Some(fixture.route_id),
        })
        .await
        .unwrap();
    let resized = database
        .switch_pending_proxy_candidate(crate::db::SwitchProxyCandidateInput {
            request_id,
            tenant_id: key.tenant_id,
            key: &key,
            price: &price,
            reservation: &reservation,
            input_token_ceiling: 17,
            output_token_ceiling: 31,
            upstream_model: &fixture.upstream_model,
            output_token_limit: None,
            expected_assignment: (fixture.upstream_account_id, fixture.route_id),
            next_assignment: (fixture.upstream_account_id, fixture.route_id),
        })
        .await
        .unwrap();
    database
        .prepare_proxy_delivery(request_id, key.tenant_id, &resized, 17, 31, None)
        .await
        .unwrap();
    database
        .mark_proxy_delivery_started(request_id, key.tenant_id, &resized)
        .await
        .unwrap();
    let recovery_pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let durable: (i64, i64, String, i64) = sqlx::query_as("SELECT q.input_tokens, q.output_tokens, r.price_snapshot_json, q.created_at FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.id = $1")
        .bind(request_id.to_string()).fetch_one(&recovery_pool).await.unwrap();
    assert_eq!((durable.0, durable.1), (17, 31));
    assert_eq!(
        serde_json::from_str::<Value>(&durable.2)
            .unwrap()
            .get("output_token_limit"),
        Some(&Value::Null)
    );
    recovery_pool.close().await;
    let recovered_database = crate::db::Database::connect(&fixture.database_url)
        .await
        .unwrap();
    let cancel = |duration| {
        recovered_database.finish_unobserved_proxy_request(
            request_id,
            key.tenant_id,
            &reservation,
            duration,
            (499, "request_cancelled"),
            Some(durable.3),
        )
    };
    assert!(matches!(
        cancel(100).await.unwrap(),
        FinishProxyRequestResult::Finished { .. }
    ));
    assert!(matches!(
        cancel(200).await.unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            status_code: 499,
            ..
        }
    ));
    assert!(matches!(
        recovered_database
            .expire_proxy_lifecycle_deadline(request_id, key.tenant_id, &resized, 300,)
            .await
            .unwrap(),
        FinishProxyRequestResult::AlreadyFinished {
            status_code: 499,
            ..
        }
    ));
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let row = sqlx::query(
        "SELECT q.error_code, q.duration_ms, q.cost_micros, r.status, r.actual_micros, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = q.reservation_id) AS ledger_count, (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.event_kind = 'finished') AS event_count FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.id = $1",
    ).bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(row.get::<String, _>("error_code"), "request_cancelled");
    assert_eq!(row.get::<i64, _>("duration_ms"), 100);
    assert_eq!(row.get::<i64, _>("cost_micros"), 0);
    assert_eq!(row.get::<String, _>("status"), "settled");
    assert_eq!(row.get::<i64, _>("actual_micros"), 0);
    assert_eq!(row.get::<i64, _>("ledger_count"), 1);
    assert_eq!(row.get::<i64, _>("event_count"), 1);
    pool.close().await;
}
