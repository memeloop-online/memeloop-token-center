use super::*;
mod receipt_durability;

// Leave the background writer a turn between unsuccessful SQLite observations.
pub(super) const OBSERVATION_INTERVAL: Duration = Duration::from_millis(10);

async fn owned_enqueued_source(
    fixture: &CodexRouteFixture,
    pool: &sqlx::AnyPool,
    request_id: Uuid,
    expected: &Value,
) -> Value {
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let locator: String = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(locator) = sqlx::query_scalar::<_, String>(
                "SELECT r.request_object FROM conversation_projection_outbox o JOIN request_records r ON r.id = o.request_id AND r.tenant_id = o.tenant_id AND r.key_id = o.key_id WHERE o.request_id = $1 AND o.tenant_id = $2 AND o.key_id = $3 AND o.principal_id = $4 AND o.projected_at IS NULL",
            )
            .bind(request_id.to_string())
            .bind(key.tenant_id.to_string())
            .bind(key.key_id.to_string())
            .bind(key.principal_id.to_string())
            .fetch_optional(pool).await.unwrap() {
                break locator;
            }
            // Dropping the SQL fault doesn't reset the live journal's retry
            // clock. Don't continuously query SQLite between writer turns.
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        }
    }).await.expect("original identity must retain an enqueued source object");
    assert_eq!(
        locator,
        crate::gateway_body::request_spool::request_body_object_key(&request_id.to_string())
            .unwrap()
    );
    assert_eq!(
        crate::gateway_body::request_spool::source_request_id(&locator),
        Some(request_id)
    );
    let raw = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(raw) = fixture.state.archive.get(&locator).await {
                break raw;
            }
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .expect("original source bytes must remain readable after enqueue");
    assert_eq!(
        raw.as_ref(),
        serde_json::to_vec(expected).unwrap().as_slice()
    );
    let payloads: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_semantic_payloads WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        payloads, 0,
        "new enqueue must not duplicate raw bytes in the database"
    );
    serde_json::from_slice(&raw).unwrap()
}

pub(super) async fn assert_financial_settled_once(fixture: &CodexRouteFixture, request_id: Uuid) {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let row = sqlx::query(
        "SELECT r.status, (SELECT COUNT(*) FROM usage_reservations x WHERE x.id = q.reservation_id) AS reservations, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = q.reservation_id) AS ledger FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("status"), "settled");
    assert_eq!(row.get::<i64, _>("reservations"), 1);
    assert_eq!(row.get::<i64, _>("ledger"), 1);
    pool.close().await;
}

#[tokio::test]
async fn durable_unknown_receipt_releases_decode_memory_without_discarding_evidence() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{", "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("pending-unknown-memory", &upstream, 256).await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let response = send_response_usage_request(
        &fixture,
        &json!({
            "model": fixture.model, "input": "PRIVATE_OWNED_UNKNOWN_INPUT",
            "stream": false, "max_output_tokens": 16
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&delivered).contains("PRIVATE_OWNED_UNKNOWN_INPUT"));
    drop(delivered);
    assert!(
        fixture.state.proxy_memory_budget.snapshot().0 > 0,
        "unacknowledged journal must retain its accounted payload"
    );
    drop(held);
    let receipt = cancellation::assert_single_unknown_receipt(
        &fixture,
        502,
        Some("upstream_invalid_response"),
    )
    .await;
    let receipt_id = Uuid::parse_str(receipt["receipt_id"].as_str().unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (lifecycle, _, retained, _) = fixture.state.proxy_memory_budget.snapshot();
            if lifecycle == 0 && retained == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("durable unknown must release its raw fields and memory permits");
    let retained_receipt = fixture
        .state
        .pending_terminals
        .receipt_jsons_for_test()
        .into_iter()
        .find(|item| item["receipt_id"] == receipt["receipt_id"])
        .expect("unknown finance keeps the in-memory receipt");
    // Once the outbox retains the source identity the receipt drops the parsed
    // conversation from memory, so only the identity survives in-process.
    assert_eq!(retained_receipt["receipt_id"], receipt["receipt_id"]);
    assert_eq!(retained_receipt["request_id"], receipt["request_id"]);
    assert_eq!(retained_receipt["status_code"], receipt["status_code"]);
    assert_eq!(retained_receipt["error_code"], receipt["error_code"]);
    assert_eq!(retained_receipt["claim"], receipt["claim"]);
    assert_eq!(
        fixture
            .state
            .pending_terminals
            .idle_conversation_retained_for_test(receipt_id)
            .await,
        Some(false),
        "durable enqueue must drop the parsed conversation from memory"
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let retained_body = owned_enqueued_source(
        &fixture,
        &pool,
        Uuid::parse_str(receipt["request_id"].as_str().unwrap()).unwrap(),
        &json!({"model": fixture.model, "input": "PRIVATE_OWNED_UNKNOWN_INPUT",
            "stream": false, "max_output_tokens": 16}),
    )
    .await;
    assert_eq!(retained_body["input"], "PRIVATE_OWNED_UNKNOWN_INPUT");
    pool.close().await;
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
    );
    cancellation::assert_unknown_request(
        &fixture,
        Uuid::parse_str(receipt["request_id"].as_str().unwrap()).unwrap(),
        0,
    )
    .await;
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    upstream.verify().await;
}

#[tokio::test]
async fn upstream_429_preserves_response_bytes_and_releases_lifecycle_without_settlement() {
    let upstream = MockServer::start().await;
    let original = br#"{
        "error": { "message": "Rate limit exceeded. Please retry in 3 seconds." },
        "retry_after_ms":  3000
    }"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(429).set_body_raw(original.as_slice(), "application/json"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = resilient_route_fixture("pending-upstream-429", &[(upstream.uri(), 0)]).await;
    let state = &fixture.state;
    let writer = state.pending_terminals.hold_writer_for_test().await;
    let operational = state.pending_terminals.hold_operational_for_test().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        let response = send_resilient_chat(&fixture, None, false).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), original.as_slice());
    })
    .await
    .expect("the complete upstream rejection must precede both writer ACKs");

    assert_eq!(state.proxy_lifecycles.active(), 1);
    drop(operational);
    tokio::time::timeout(
        Duration::from_secs(3),
        state.proxy_lifecycles.wait_for_idle(),
    )
    .await
    .expect("unknown usage must release the lifecycle while settlement is blocked");
    let requests = state.db.list_requests(fixture.key_id, 10).await.unwrap();
    assert_eq!(requests.len(), 1);
    let record = &requests[0];
    assert_eq!(record.status_code, Some(429));
    assert_eq!(record.error_code.as_deref(), Some("http_429"));
    let terminal = record.operational_terminal.as_ref().unwrap();
    assert_eq!(
        terminal.financial_state,
        crate::model::RequestFinancialState::Unknown
    );
    assert!(record.completed_at.is_none());
    assert!(record.usage.tokens.is_none());
    assert!(record.billing.cost.is_none());
    drop(writer);
    upstream.verify().await;
}

#[tokio::test]
async fn second_candidate_claim_failure_records_original_responsibility_without_waiting_for_ack() {
    let mut fixture = codex_route_fixture("pending-second-candidate-claim-failure").await;
    let standby_model = "gpt-codex-standby";
    let primary_model = std::mem::replace(&mut fixture.upstream_model, standby_model.to_owned());
    let standby = add_codex_standby_route(
        &fixture,
        "codex-route-pending-second-candidate-claim-failure",
        "account-456",
    )
    .await;
    fixture.upstream_model = primary_model;
    fixture
        .state
        .db
        .upsert_model_price(standby_model, "USD", Decimal::from(2), Decimal::from(3))
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "UPDATE upstream_accounts SET config_json=json_set(config_json,'$.reservation_token_bounds',json($1)) WHERE id=$2",
    )
    .bind(json!({(standby_model): 128}).to_string())
    .bind(standby.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let upstream = MockServer::start().await;
    let original = br#"{"error": { "type": "rate_limit_exceeded" }}"#;
    let primary_reply = std::sync::Arc::new(std::sync::OnceLock::new());
    let rejected = primary_reply.clone();
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .and(body_partial_json(json!({"model": fixture.upstream_model})))
        .respond_with(move |_: &wiremock::Request| {
            rejected.set(tokio::time::Instant::now()).unwrap();
            ResponseTemplate::new(429)
                .set_body_raw(original.as_slice(), "application/json")
                .insert_header("retry-after", "37")
        })
        .expect(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("must not dispatch"),
            "text/event-stream",
        ))
        .expect(0)
        .mount(&upstream)
        .await;
    // Only reject a claim that actually repriced and resized the standby.
    sqlx::query(
        "CREATE TRIGGER fail_second_candidate_claim BEFORE UPDATE OF fence ON pending_proxy_settlements \
         WHEN NEW.contract_digest <> OLD.contract_digest \
           AND json_extract(NEW.contract_json, '$.output_ceiling') = 128 \
           AND json_extract(NEW.contract_json, '$.reserved_micros') > json_extract(OLD.contract_json, '$.reserved_micros') \
           AND json_extract(NEW.contract_json, '$.price_snapshot') <> json_extract(OLD.contract_json, '$.price_snapshot') \
         BEGIN SELECT RAISE(ABORT, 'CLAIM_FAILURE_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_claim_failure_operational BEFORE INSERT ON proxy_operational_terminals \
         BEGIN SELECT RAISE(ABORT, 'OPERATIONAL_FAILURE_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    // All phases share the original budget. Only report timings on failure.
    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(2);
    let mut headers = None;
    let result = tokio::time::timeout_at(deadline, async {
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "second candidate claim", "stream": false}),
        )
        .await;
        headers = Some(start.elapsed());
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::RETRY_AFTER], "37");
        let request_id =
            Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        (request_id, delivered)
    })
    .await;
    let (request_id, delivered) = result.unwrap_or_else(|_| {
        let rejected = primary_reply.get().map(|at| at.duration_since(start));
        panic!(
            "primary response must precede journal and operational ACK within 2s; \
             rejected={rejected:?}, headers={headers:?}"
        )
    });
    assert_eq!(delivered.as_ref(), original.as_slice());
    assert!(!String::from_utf8_lossy(&delivered).contains("PRIVATE_CANARY"));
    let authority = sqlx::query(
        "SELECT p.fence, p.contract_digest, p.contract_json, q.upstream_account_id, q.model_route_id, q.upstream_model, q.completed_at,
                r.reserved_tokens, r.reserved_micros, r.price_snapshot_json,
                a.reserved_micros AS account_hold, k.reserved_micros AS key_hold,
                (SELECT COUNT(*) FROM proxy_operational_terminals o WHERE o.request_id = q.id) AS operational_count
         FROM pending_proxy_settlements p JOIN request_records q ON q.id = p.request_id
         JOIN usage_reservations r ON r.id = p.reservation_id AND r.id = q.reservation_id AND r.status = 'reserved'
         JOIN credit_accounts a ON a.id = r.account_id JOIN key_budget_state k ON k.key_id = r.key_id
         WHERE p.request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let contract: Value =
        serde_json::from_str(&authority.get::<String, _>("contract_json")).unwrap();
    assert_eq!(
        contract["upstream_account_id"],
        fixture.upstream_account_id.to_string()
    );
    assert_eq!(contract["model_route_id"], fixture.route_id.to_string());
    assert_eq!(contract["upstream_model"], fixture.upstream_model);
    assert_eq!(
        authority.get::<String, _>("upstream_account_id"),
        fixture.upstream_account_id.to_string()
    );
    assert_eq!(
        authority.get::<String, _>("model_route_id"),
        fixture.route_id.to_string()
    );
    assert_eq!(
        authority.get::<String, _>("upstream_model"),
        fixture.upstream_model
    );
    assert_eq!(contract["output_ceiling"], 64);
    let reserved_tokens = contract["input_ceiling"].as_i64().unwrap() + 64;
    assert_eq!(authority.get::<i64, _>("reserved_tokens"), reserved_tokens);
    // Both primary rates are one micro per token. All three holds must
    // still agree before the operational terminal can touch the request.
    assert_eq!(contract["reserved_micros"], reserved_tokens);
    for field in ["reserved_micros", "account_hold", "key_hold"] {
        assert_eq!(authority.get::<i64, _>(field), reserved_tokens, "{field}");
    }
    let price_snapshot = authority.get::<String, _>("price_snapshot_json");
    assert_eq!(contract["price_snapshot"], price_snapshot);
    let price: Value = serde_json::from_str(&price_snapshot).unwrap();
    assert_eq!(price["input_micros_per_million"], 1_000_000);
    assert_eq!(price["output_micros_per_million"], 1_000_000);
    assert_eq!(authority.get::<Option<i64>, _>("completed_at"), None);
    assert_eq!(authority.get::<i64, _>("operational_count"), 0);
    // Finance stays gated. Fence a failed operational attempt for this request
    // before changing SQLite's schema, then let the journal retry on its own.
    tokio::time::timeout(OPERATIONAL_TIMEOUT, async {
        let _retry = fixture
            .state
            .pending_terminals
            .hold_operational_retry_for_test(request_id)
            .await;
        sqlx::query("DROP TRIGGER fail_claim_failure_operational")
            .execute(&pool)
            .await
            .unwrap();
    })
    .await
    .expect("the failed operational attempt must yield for fault removal");
    cancellation::assert_unknown_request(&fixture, request_id, 0).await;
    let record = wait_for_operational(&fixture).await;
    assert_eq!(record.request_id, request_id);
    assert_eq!(record.status_code, Some(429));
    assert_eq!(record.error_code.as_deref(), Some("http_429"));
    assert_eq!(
        record.terminal_cause_code.as_deref(),
        Some("upstream_http_status")
    );
    assert_eq!(
        record.upstream_account_id,
        Some(fixture.upstream_account_id)
    );
    assert_eq!(record.route_id, Some(fixture.route_id));
    assert_eq!(
        record.upstream_model.as_deref(),
        Some(fixture.upstream_model.as_str())
    );
    assert_eq!(
        record
            .operational_terminal
            .as_ref()
            .unwrap()
            .stage
            .as_deref(),
        Some("buffered_response_ready")
    );
    let operational_receipt: String = sqlx::query_scalar(
        "SELECT receipt_id FROM proxy_operational_terminals WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let operational_receipt_id = Uuid::parse_str(&operational_receipt).unwrap();
    assert!(
        !fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(operational_receipt_id)
    );
    drop(held);
    let receipt =
        cancellation::assert_unknown_receipt(&fixture, request_id, 429, "http_429", 0).await;
    assert_eq!(receipt["receipt_id"], operational_receipt);
    assert_eq!(
        receipt["attribution"],
        json!(ProxyRequestUpstreamAttribution::LastDispatched(Some((
            fixture.upstream_account_id,
            fixture.route_id,
            fixture.upstream_model.clone(),
        ))))
    );
    assert_eq!(
        receipt["claim"]["fence"],
        authority.get::<String, _>("fence")
    );
    assert_eq!(
        receipt["claim"]["contract_digest"],
        authority.get::<String, _>("contract_digest")
    );
    assert_eq!(receipt["input_token_ceiling"], contract["input_ceiling"]);
    assert_eq!(receipt["output_token_ceiling"], contract["output_ceiling"]);
    assert_eq!(
        receipt["claim"]["input_token_ceiling"],
        contract["input_ceiling"]
    );
    assert_eq!(
        receipt["claim"]["output_token_ceiling"],
        contract["output_ceiling"]
    );
    assert_eq!(receipt["reservation"]["reserved_tokens"], reserved_tokens);
    for field in ["input_micros_per_million", "output_micros_per_million"] {
        assert_eq!(receipt["reservation"][field], price[field], "{field}");
    }
    assert_eq!(
        receipt["reservation"]["reserved_micros"],
        contract["reserved_micros"]
    );
    assert_eq!(receipt["terminal_cause"], "upstream_http_status");
    assert_eq!(
        receipt["operational_terminal"]["stage"],
        "buffered_response_ready"
    );
    // The helper above observes the in-memory snapshot, not completion of the
    // journal attempt released by `held`. Close the fixture's terminal work
    // before asserting that runtime ACK preserved the unknown responsibility.
    tokio::time::timeout(
        Duration::from_secs(3),
        fixture.state.pending_terminals.drain(),
    )
    .await
    .expect("unknown terminal shutdown must retain its responsibility");
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(operational_receipt_id),
        "runtime ACK must not retire unknown finance"
    );
    cancellation::assert_unknown_request(&fixture, request_id, 0).await;
    let retained: Value = serde_json::from_slice(
        &tokio::fs::read(
            fixture
                .state
                .pending_terminals
                .directory_for_test()
                .join(format!("{operational_receipt_id}.json")),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(retained["receipt_id"], receipt["receipt_id"]);
    assert_eq!(retained["claim"], receipt["claim"]);
    assert_eq!(retained["reservation"], receipt["reservation"]);
    assert_eq!(retained["input_token_ceiling"], contract["input_ceiling"]);
    assert_eq!(retained["output_token_ceiling"], contract["output_ceiling"]);
    assert_eq!(retained["attribution"], receipt["attribution"]);
    assert_eq!(
        retained["operational_terminal"],
        receipt["operational_terminal"]
    );
    assert_eq!(retained["usage_basis"], "not_observed");
    assert!(retained["financial_ack"].is_null());
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    upstream.verify().await;
    pool.close().await;
}

#[tokio::test]
async fn buffered_http_json_preserves_original_bytes_without_financial_ack() {
    let upstream = MockServer::start().await;
    let original = serde_json::to_vec_pretty(&completed_response_with_usage(3, 2)).unwrap();
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(original.clone(), "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("pending-http-json", &upstream, 256).await;
    install_terminal_fault(&fixture).await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let response = tokio::time::timeout(Duration::from_secs(2), send_response_usage_request(
        &fixture,
        &json!({"model": fixture.model, "input": "buffered", "stream": false, "max_output_tokens": 16}),
    )).await.expect("ordinary buffered JSON must not wait for financial acknowledgement");
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(delivered.as_ref(), original.as_slice());
    let response_memory = format!(
        "memeloop_token_center_component_memory_bytes{{component=\"response_buffer\"}} {}",
        original.len()
    );
    assert!(
        fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default())
            .lines()
            .any(|line| line == response_memory),
        "delivered bytes still own their response diagnostic guard"
    );
    drop(delivered);
    assert!(
        fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default())
            .lines()
            .any(|line| line
                == "memeloop_token_center_component_memory_bytes{component=\"response_buffer\"} 0"),
        "blocked financial writer must not retain delivered HTTP bytes"
    );
    // Parsed fields evidence retains its own accounting until it is durable.
    // The total pool therefore need not be empty when HTTP ownership ends.
    drop(held);
    let (_, receipt) = wait_for_receipt(&fixture).await;
    assert_eq!(receipt["usage"]["input_tokens"], 3);
    assert_eq!(receipt["usage"]["output_tokens"], 2);
    assert_eq!(receipt["claim"]["request_id"], receipt["request_id"]);
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("DROP TRIGGER fail_pending_terminal")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-usage-contract"))
        .await;
    upstream.verify().await;
}

async fn wait_for_receipt(fixture: &CodexRouteFixture) -> (Uuid, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(receipt) = fixture
                .state
                .pending_terminals
                .receipt_jsons_for_test()
                .into_iter()
                .next()
            {
                let receipt_id = Uuid::parse_str(receipt["receipt_id"].as_str().unwrap()).unwrap();
                return (receipt_id, receipt);
            }
            // The probe also scans the on-disk journal on this runtime thread.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pending receipt must become durable")
}

async fn install_terminal_fault(fixture: &CodexRouteFixture) {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_pending_terminal BEFORE UPDATE OF completed_at ON request_records \
         WHEN NEW.completed_at IS NOT NULL \
         BEGIN SELECT RAISE(ABORT, 'TERMINAL_FAULT_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
}

const OPERATIONAL_TIMEOUT: Duration = Duration::from_secs(3);

async fn wait_for_operational(fixture: &CodexRouteFixture) -> crate::model::RequestView {
    let mut reads = 0;
    let mut last = None;
    tokio::time::timeout(OPERATIONAL_TIMEOUT, async {
        loop {
            reads += 1;
            let mut rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            if rows.len() == 1 && rows[0].operational_terminal.is_some() {
                return rows.remove(0);
            }
            // Distinguish a blocked read from an absent row or a missing terminal.
            last = Some((
                reads,
                rows.len(),
                rows.first().is_some_and(|row| row.completed_at.is_some()),
            ));
            // Leave the writer a turn without continuously reloading the full view.
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "runtime completion must be visible independently of financial acknowledgement; \
             started reads={reads}, last (read, rows, completed)={last:?}"
        )
    })
}

async fn assert_pending_usage(
    fixture: &CodexRouteFixture,
    receipt: &Value,
) -> crate::model::RequestOperationalTerminalView {
    assert_eq!(receipt["usage"]["input_tokens"], 3);
    assert_eq!(receipt["usage"]["output_tokens"], 2);
    assert_eq!(receipt["usage_basis"], "provider_reported");
    assert_eq!(receipt["response_id"], "resp-codex");
    assert_eq!(receipt["claim"]["request_id"], receipt["request_id"]);
    assert_eq!(
        receipt["claim"]["reservation_id"],
        receipt["reservation"]["id"]
    );
    let record = wait_for_operational(fixture).await;
    assert_eq!(record.status_code, Some(200));
    assert_eq!(record.completed_at, None);
    assert_eq!(record.billing.cost, None);
    assert!(record.usage.tokens.is_none());
    let operational = record.operational_terminal.unwrap();
    assert_eq!(
        operational.financial_state,
        crate::model::RequestFinancialState::Pending,
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE source = $1")
        .bind(receipt["reservation"]["id"].as_str().unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ledger, 0);
    pool.close().await;
    operational
}

async fn release_fault_and_check_once(fixture: &CodexRouteFixture) {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("DROP TRIGGER fail_pending_terminal")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    wait_for_request_settlement(fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(fixture, rows[0].request_id, Some("resp-codex")).await;
}

#[tokio::test]
async fn buffered_result_does_not_wait_for_journal_ack_or_terminal_sql() {
    let fixture = codex_route_fixture("buffered-pending-delivery").await;
    install_terminal_fault(&fixture).await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("original buffered output"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "buffered", "stream": false}),
        ),
    )
    .await
    .expect("buffered output must not wait for financial acknowledgement");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        body["output"][0]["content"][0]["text"],
        "original buffered output"
    );
    assert_eq!(body["usage"]["input_tokens"], 3);
    assert_eq!(body["usage"]["output_tokens"], 2);
    drop(held);
    let (receipt_id, receipt) = wait_for_receipt(&fixture).await;
    assert_pending_usage(&fixture, &receipt).await;
    release_fault_and_check_once(&fixture).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    upstream.verify().await;
}

#[tokio::test]
async fn buffered_delivery_queues_operational_observation_without_waiting_for_its_writer() {
    assert_operational_observation_is_background("buffered-operational-background", false).await;
}

#[tokio::test]
async fn streaming_delivery_queues_operational_observation_without_waiting_for_its_writer() {
    assert_operational_observation_is_background("streaming-operational-background", true).await;
}

async fn assert_operational_observation_is_background(label: &str, stream: bool) {
    let fixture = codex_route_fixture(label).await;
    let held = fixture
        .state
        .pending_terminals
        .hold_operational_for_test()
        .await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("delivery precedes operational observation"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({
                "model": fixture.model,
                "input": "operational observation stays in the background",
                "stream": stream
            }),
        ),
    )
    .await
    .expect("delivery must not wait for the operational observation writer");
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = tokio::time::timeout(
        Duration::from_secs(2),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("response body must not wait for the operational observation writer")
    .unwrap();
    assert!(
        String::from_utf8_lossy(&delivered).contains("delivery precedes operational observation")
    );
    let records = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0].operational_terminal.is_none(),
        "the response path must not write the operational observation directly"
    );
    drop(held);
    // Let the queued writer finish before polling the full request view.
    // This fence is after both response-path deadlines and the visibility check.
    drop(
        tokio::time::timeout(
            Duration::from_secs(15),
            fixture.state.pending_terminals.hold_operational_for_test(),
        )
        .await
        .expect("released operational writer must finish"),
    );
    let record = wait_for_operational(&fixture).await;
    assert_eq!(record.status_code, Some(200));
    wait_for_request_settlement(&fixture, 1).await;
    assert_financial_settled_once(&fixture, record.request_id).await;
    upstream.verify().await;
}

async fn assert_streaming_faults(terminal_only: bool) {
    let fixture = codex_route_fixture(if terminal_only {
        "pending-terminal-only"
    } else {
        "pending-delta"
    })
    .await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let payload = if terminal_only {
        let response = json!({
            "type": "response.completed",
            "response": {"id": "resp-codex", "object": "response", "status": "completed",
                "output": [{"id": "item-codex", "type": "message", "role": "assistant",
                    "content": [{"type": "output_text", "text": "original terminal output"}]}],
                "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}
        });
        format!("event: response.completed\ndata: {response}\n\ndata: [DONE]\n\n")
    } else {
        streaming_codex_sse("original delta output", "original ", "delta output")
    };
    let (endpoint, release, upstream) =
        sse_delivery::gated_sse_upstream(payload.into_bytes()).await;
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "streaming", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_post_dispatch_prepare BEFORE UPDATE OF error_code ON request_records \
         WHEN NEW.error_code IN ('delivery_prepared', 'delivery_started') \
         BEGIN SELECT RAISE(ABORT, 'DELIVERY_FAULT_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    install_terminal_fault(&fixture).await;
    release.send(()).unwrap();
    let delivered = tokio::time::timeout(
        Duration::from_secs(2),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("ordinary and terminal-only output must not wait for SQL or journal ACK")
    .unwrap();
    let delivered = String::from_utf8(delivered.to_vec()).unwrap();
    assert!(delivered.contains("response.completed"));
    assert!(delivered.contains(if terminal_only {
        "original terminal output"
    } else {
        "original delta output"
    }));
    assert!(!delivered.contains("upstream request failed"));
    drop(held);
    let (_, receipt) = wait_for_receipt(&fixture).await;
    assert_eq!(receipt["queued_billable"], true);
    assert_pending_usage(&fixture, &receipt).await;
    release_fault_and_check_once(&fixture).await;
    upstream.await.unwrap();
}

#[tokio::test]
async fn first_billable_delta_survives_post_dispatch_delivery_and_terminal_sql_faults() {
    assert_streaming_faults(false).await;
}

#[tokio::test]
async fn terminal_only_output_survives_post_dispatch_delivery_and_terminal_sql_faults() {
    assert_streaming_faults(true).await;
}

#[tokio::test]
async fn durable_receipt_recovers_after_worker_replacement_with_original_usage() {
    let fixture = codex_route_fixture("pending-worker-recovery").await;
    install_terminal_fault(&fixture).await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("recover original usage"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "recovery", "stream": false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let (receipt_id, original) = wait_for_receipt(&fixture).await;
    let original_operational = assert_pending_usage(&fixture, &original).await;
    release_fault_and_check_once(&fixture).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let replayed_operational = wait_for_operational(&fixture)
        .await
        .operational_terminal
        .unwrap();
    assert_eq!(
        replayed_operational.completed_at,
        original_operational.completed_at
    );
    assert_eq!(replayed_operational.stage, original_operational.stage);
    assert_eq!(
        replayed_operational.financial_state,
        crate::model::RequestFinancialState::Applied
    );
    upstream.verify().await;
}

#[tokio::test]
async fn cancellation_without_provider_usage_preserves_registered_unknown_hold() {
    let fixture = codex_route_fixture("pending-cancel-unknown").await;
    let (endpoint, release, upstream) = sse_delivery::gated_sse_upstream(
        completed_codex_sse("not observed by gateway").into_bytes(),
    )
    .await;
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "cancel before usage", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
            let row = sqlx::query(
                "SELECT q.completed_at, r.status, p.state, p.unknown_reason, \
                 (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = r.id) AS ledger_count \
                 FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id \
                 JOIN pending_proxy_settlements p ON p.request_id = q.id WHERE q.key_id = $1",
            )
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            pool.close().await;
            if row.get::<Option<String>, _>("unknown_reason").is_some() {
                assert_eq!(row.get::<Option<i64>, _>("completed_at"), None);
                assert_eq!(row.get::<String, _>("status"), "reserved");
                assert_eq!(row.get::<String, _>("state"), "pending");
                assert_eq!(row.get::<i64, _>("ledger_count"), 0);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancellation must remain explicit unknown rather than zero usage");
    let receipt =
        cancellation::assert_single_unknown_receipt(&fixture, 499, Some("client_cancelled")).await;
    assert_eq!(
        receipt["operational_terminal"]["stage"],
        "response_delivery"
    );
    assert_eq!(receipt["terminal_cause"], "client_disconnected");
    drop(release);
    upstream.abort();
    let _ = upstream.await;
}

#[tokio::test]
async fn committed_receipt_replays_after_worker_loss_before_retirement_without_duplicate_charge() {
    assert_committed_receipt_replay_preserves_owned_key(None).await;
}

#[tokio::test]
async fn provider_reported_authority_arbitration_keeps_durable_bytes_and_releases_memory() {
    for already_finished in [false, true] {
        let fixture = codex_route_fixture("pending-authority-memory").await;
        let held = fixture.state.pending_terminals.hold_writer_for_test().await;
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                completed_codex_sse("authority conflict retains original usage"),
                "text/event-stream",
            ))
            .expect(1)
            .mount(&upstream)
            .await;
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "authority conflict", "stream": false}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&delivered)
                .contains("authority conflict retains original usage")
        );
        drop(delivered);
        let record = wait_for_operational(&fixture).await;
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        if already_finished {
            sqlx::query("UPDATE request_records SET completed_at = $1, status_code = 504, error_code = 'request_expired' WHERE id = $2")
                .bind(crate::db::unix_millis()).bind(record.request_id.to_string())
                .execute(&pool).await.unwrap();
        } else {
            sqlx::query("UPDATE pending_proxy_settlements SET fence = $1 WHERE request_id = $2")
                .bind(Uuid::now_v7().to_string())
                .bind(record.request_id.to_string())
                .execute(&pool)
                .await
                .unwrap();
        }
        drain_completed_response_archive(&fixture).await;
        assert!(fixture.state.proxy_memory_budget.snapshot().0 > 0);
        let journal = &fixture.state.pending_terminals;
        let publication = journal.hold_publication_for_test().await;
        // The snapshot identifies the receipt but does not prove durability.
        let (receipt_id, _) = wait_for_receipt(&fixture).await;
        drop(held);
        tokio::time::timeout(Duration::from_secs(3), async {
            while !journal.awaiting_arbitration_publication_for_test(receipt_id) {
                tokio::task::yield_now().await;
            }
            assert!(!journal.contains_receipt_for_test(receipt_id));
            drop(publication);
            loop {
                let (used, _, retained, _) = fixture.state.proxy_memory_budget.snapshot();
                if !journal.resident_for_test(receipt_id) && used == 0 && retained == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "arbitration timeout: already_finished={already_finished}, resident={}, awaiting_publication={}, durable={}, memory={:?}",
                journal.resident_for_test(receipt_id),
                journal.awaiting_arbitration_publication_for_test(receipt_id),
                journal.contains_receipt_for_test(receipt_id),
                fixture.state.proxy_memory_budget.snapshot(),
            )
        });
        let path = journal
            .directory_for_test()
            .join(format!("{receipt_id}.json"));
        let receipt: Value = serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
        assert_eq!(receipt["reconciliation_required"], true);
        assert_eq!(receipt["usage_basis"], "provider_reported");
        assert_eq!(receipt["usage"]["input_tokens"], 3);
        assert_eq!(receipt["usage"]["output_tokens"], 2);
        assert!(receipt["conversation"].is_object());
        let financial: (String, Option<String>, String, Option<i64>, i64) = sqlx::query_as(
            "SELECT p.state, p.receipt_id, r.status, r.actual_micros, \
             (SELECT COUNT(*) FROM ledger_entries WHERE source = r.id) \
             FROM pending_proxy_settlements p JOIN usage_reservations r ON r.id = p.reservation_id WHERE p.request_id = $1",
        ).bind(record.request_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            financial,
            ("pending".to_owned(), None, "reserved".to_owned(), None, 0)
        );
        if !already_finished {
            let enqueued: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1",
            )
            .bind(record.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(enqueued, 0, "the superseded owner must not enqueue");
        }
        // The execution receipt is visible independently of financial arbitration.
        let finished: Vec<(Option<i64>, i64, i64, i64)> = sqlx::query_as(
            "SELECT status_code, input_tokens, output_tokens, cost_micros FROM request_events \
             WHERE request_id = $1 AND event_kind = 'finished'",
        )
        .bind(record.request_id.to_string())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(finished, [(Some(200), 0, 0, 0)]);
        assert_eq!(fixture.state.proxy_lifecycles.active(), 0);
        pool.close().await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn changed_owned_key_receipt_conflicts_and_is_not_retired_after_commit() {
    for field in ["alias", "currency", "credential_generation", "policy"] {
        assert_committed_receipt_replay_preserves_owned_key(Some(field)).await;
    }
}

#[tokio::test]
async fn changed_operational_observation_is_not_retired_by_a_matching_financial_ack() {
    assert_committed_receipt_replay_preserves_owned_key(Some("operational_terminal")).await;
}

async fn assert_committed_receipt_replay_preserves_owned_key(changed_field: Option<&str>) {
    let fixture = codex_route_fixture("pending-ack-recovery").await;
    let held = fixture
        .state
        .pending_terminals
        .hold_retirement_for_test()
        .await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("already financially committed"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "ACK recovery", "stream": false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let (receipt_id, receipt) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(receipt) = fixture
                .state
                .pending_terminals
                .receipt_jsons_for_test()
                .into_iter()
                .next()
                && receipt["conversation"]["key"].is_object()
            {
                let receipt_id = Uuid::parse_str(receipt["receipt_id"].as_str().unwrap()).unwrap();
                return (receipt_id, receipt);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("owned key receipt must include the conversation key");
    wait_for_request_settlement(&fixture, 1).await;
    let operational = wait_for_operational(&fixture)
        .await
        .operational_terminal
        .unwrap();
    assert_eq!(
        json!(operational.completed_at),
        receipt["operational_terminal"]["completed_at"]
    );
    drop(held);
    let _ = changed_field;
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an in-memory receipt retires after financial and runtime acknowledgement");
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(
        rows[0].request_id.to_string(),
        receipt["request_id"].as_str().unwrap()
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    upstream.verify().await;
}

#[tokio::test]
async fn already_finished_without_matching_receipt_ack_keeps_durable_evidence() {
    let fixture = codex_route_fixture("pending-unmatched-terminal").await;
    install_terminal_fault(&fixture).await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("must preserve financial evidence"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    // The journal must not settle in the gap after the fault trigger is gone
    // and before this test records the unmatched terminal.
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "unmatched ACK", "stream": false}),
        ),
    )
    .await
    .expect("delivery must not wait for the held journal");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let (receipt_id, receipt) = wait_for_receipt(&fixture).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("DROP TRIGGER fail_pending_terminal")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE request_records SET completed_at = $1, status_code = 504, error_code = 'request_expired' WHERE id = $2")
        .bind(crate::db::unix_millis()).bind(receipt["request_id"].as_str().unwrap())
        .execute(&pool).await.unwrap();
    pool.close().await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !fixture
            .state
            .pending_terminals
            .requires_arbitration_for_test(receipt_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unmatched existing terminal must require explicit arbitration");
    let retained_receipt = fixture
        .state
        .pending_terminals
        .receipt_jsons_for_test()
        .into_iter()
        .find(|item| item["receipt_id"] == receipt["receipt_id"])
        .unwrap();
    for field in [
        "receipt_id",
        "request_id",
        "claim",
        "usage",
        "usage_basis",
        "status_code",
        "error_code",
        "response_object",
        "conversation",
    ] {
        assert_eq!(retained_receipt[field], receipt[field], "{field}");
    }
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let terminal: (Option<i64>, Option<String>, i64) = sqlx::query_as(
        "SELECT status_code, error_code, cost_micros FROM request_records WHERE id = $1",
    )
    .bind(receipt["request_id"].as_str().unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(terminal, (Some(504), Some("request_expired".into()), 0));
    let authority: (String, Option<String>) = sqlx::query_as(
        "SELECT state, receipt_id FROM pending_proxy_settlements WHERE request_id = $1",
    )
    .bind(receipt["request_id"].as_str().unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(authority, ("pending".into(), None));
    pool.close().await;
    upstream.verify().await;
}

#[tokio::test]
async fn first_billable_delta_arrives_while_upstream_terminal_and_journal_ack_are_held() {
    let fixture = codex_route_fixture("pending-first-delta-before-terminal").await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    install_terminal_fault(&fixture).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_delivery_observation BEFORE UPDATE OF error_code ON request_records \
         WHEN NEW.error_code IN ('delivery_prepared', 'delivery_started') \
         BEGIN SELECT RAISE(ABORT, 'DELIVERY_OBSERVATION_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let payload = streaming_codex_sse("early delta", "early ", "delta");
    let mut events = payload.split_inclusive("\n\n");
    let prefix: String = events.by_ref().take(3).collect();
    let terminal: String = events.collect();
    let (endpoint, release, upstream) =
        gated_completed_sse_upstream_endpoint(prefix, terminal).await;
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "first delta", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut delivered = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !String::from_utf8_lossy(&delivered).contains("early ") {
            delivered.extend_from_slice(&stream.next().await.unwrap().unwrap());
        }
    })
    .await
    .expect("billable delta must precede upstream terminal and financial ACK");
    assert!(!String::from_utf8_lossy(&delivered).contains("response.completed"));
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(chunk) = stream.next().await {
            delivered.extend_from_slice(&chunk.unwrap());
        }
    })
    .await
    .expect("EOF must not wait for journal or settlement");
    assert!(String::from_utf8_lossy(&delivered).contains("response.completed"));
    drop(held);
    let (_, receipt) = wait_for_receipt(&fixture).await;
    assert_pending_usage(&fixture, &receipt).await;
    release_fault_and_check_once(&fixture).await;
    upstream.await.unwrap();
}

#[tokio::test]
async fn unavailable_journal_keeps_output_and_explicit_unacknowledged_financial_responsibility() {
    let fixture = codex_route_fixture("pending-filesystem-fault").await;
    // Block receipt publication without disabling raw body archival or recovery.
    let unavailable = fixture.archive_path.join("terminal-receipts");
    tokio::fs::write(&unavailable, b"not a directory")
        .await
        .unwrap();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("output despite unacknowledged journal"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "filesystem failure", "stream": false}),
        ),
    )
    .await
    .expect("journal failure must not hold generated output");
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&delivered).contains("output despite unacknowledged journal"));
    // Settlement and the failed publication are independent background writes.
    // Require both before removing the fault, within the same observation budget.
    let journal = &fixture.state.pending_terminals;
    wait_for_settled_rows(&fixture, 1, |_| journal.failed_publications_for_test() > 0).await;
    assert!(journal.failed_publications_for_test() > 0);
    let record = wait_for_operational(&fixture).await;
    assert_eq!(record.status_code, Some(200));
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    tokio::fs::remove_file(unavailable).await.unwrap();
    let recovered = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(recovered[0].request_id, record.request_id);
    assert_eq!(
        (recovered[0].input_tokens, recovered[0].output_tokens),
        (3, 2)
    );
    assert_exactly_once_side_effects(&fixture, record.request_id, Some("resp-codex")).await;
    pool.close().await;
    fixture.state.pending_terminals.stop_for_test().await;
    upstream.verify().await;
}

#[tokio::test]
async fn operational_database_failure_does_not_block_finance_and_replays_before_retirement() {
    let mut fixture = codex_route_fixture("pending-operational-recovery").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_operational_terminal BEFORE INSERT ON proxy_operational_terminals \
         BEGIN SELECT RAISE(ABORT, 'OPERATIONAL_FAULT_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("output before operational ACK"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "operational retry", "stream": false}),
        ),
    )
    .await
    .expect("operational SQL must not block output");
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&delivered).contains("output before operational ACK"));
    assert!(!String::from_utf8_lossy(&delivered).contains("OPERATIONAL_FAULT_PRIVATE_CANARY"));
    let (receipt_id, receipt) = wait_for_receipt(&fixture).await;
    wait_for_request_settlement(&fixture, 1).await;
    let request_id = Uuid::parse_str(receipt["request_id"].as_str().unwrap()).unwrap();
    // semantic archive requires the operational acknowledgement that the
    // injected trigger is withholding. Finance must already be complete.
    assert_financial_settled_once(&fixture, request_id).await;
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id),
        "financial ACK must not discard an unprojected runtime receipt"
    );
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM proxy_operational_terminals WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
    let directory = fixture
        .state
        .pending_terminals
        .directory_for_test()
        .to_path_buf();
    let compact: Value = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(bytes) = tokio::fs::read(directory.join(format!("{receipt_id}.json"))).await
                && let Ok(compact) = serde_json::from_slice::<Value>(&bytes)
                && compact["financial_ack"]["receipt_id"] == receipt["receipt_id"]
                && compact["financial_ack"]["request_id"] == receipt["request_id"]
            {
                break compact;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unprojected financial ACK must retain a compact recovery receipt");
    assert_eq!(compact["conversation"]["request_json"], json!({}));
    assert_eq!(compact["usage"], receipt["usage"]);
    assert_eq!(
        compact["financial_ack"]["receipt_id"],
        receipt["receipt_id"]
    );
    assert_eq!(
        compact["financial_ack"]["request_id"],
        receipt["request_id"]
    );
    assert!(
        compact["financial_ack"]["receipt_digest"]
            .as_str()
            .is_some()
    );
    fixture.state.pending_terminals.stop_for_test().await;
    sqlx::query("DROP TRIGGER fail_operational_terminal")
        .execute(&pool)
        .await
        .unwrap();
    fixture.state.pending_terminals =
        crate::proxy_lifecycle::pending_terminal::Journal::replacement_for_test(
            directory.clone(),
            fixture.state.db.independent_persistence_pool(),
            fixture.state.archive.clone(),
        );
    let record = wait_for_operational(&fixture).await;
    let operational = record.operational_terminal.unwrap();
    assert_eq!(
        json!(operational.completed_at),
        receipt["operational_terminal"]["completed_at"]
    );
    assert_eq!(
        json!(operational.stage),
        receipt["operational_terminal"]["stage"]
    );
    assert_eq!(
        operational.financial_state,
        crate::model::RequestFinancialState::Applied
    );
    assert_eq!(record.status_code, Some(200));
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!directory.join(format!("{receipt_id}.json")).exists());
    assert_exactly_once_side_effects(&fixture, request_id, Some("resp-codex")).await;
    pool.close().await;
    upstream.verify().await;
}

#[tokio::test]
async fn unknown_failure_retries_operational_sql_after_financial_arbitration_without_replay() {
    let scenario = Box::pin(unknown_failure_retries_operational_write());
    eprintln!(
        "pending_unknown_operational_retry stage=scenario future_bytes={}",
        std::mem::size_of_val(scenario.as_ref().get_ref())
    );
    scenario.await;
}

async fn unknown_failure_retries_operational_write() {
    eprintln!("pending_unknown_operational_retry stage=fixture");
    let fixture = codex_route_fixture("pending-unknown-operational-retry").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_unknown_operational BEFORE INSERT ON proxy_operational_terminals \
         BEGIN SELECT RAISE(ABORT, 'UNKNOWN_OPERATIONAL_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_unknown_write BEFORE INSERT ON conversation_projection_outbox \
         BEGIN SELECT RAISE(ABORT, 'UNKNOWN_WRITE_PRIVATE_CANARY'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "event: response.failed\n",
                "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed\",\"error\":{\"message\":\"PROVIDER_PRIVATE_CANARY\"}}}\n\n",
                "data: [DONE]\n\n",
            ),
            "text/event-stream",
        ))
        .expect(1).mount(&upstream).await;
    eprintln!("pending_unknown_operational_retry stage=send");
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "operational failure retry", "stream": true}),
        ),
    )
    .await
    .expect("runtime SQL failure must not delay response headers");
    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("runtime SQL failure must not delay delivered failure")
    .unwrap();
    let delivered = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(delivered.matches("event: response.failed").count(), 1);
    assert!(!delivered.contains("response.completed"));
    // The upstream failure is protocol content; only local SQL diagnostics must
    // stay private when operational persistence fails independently of delivery.
    assert!(delivered.contains("PROVIDER_PRIVATE_CANARY"));
    assert!(!delivered.contains("UNKNOWN_OPERATIONAL_PRIVATE_CANARY"));
    assert!(!delivered.contains("UNKNOWN_WRITE_PRIVATE_CANARY"));
    eprintln!("pending_unknown_operational_retry stage=receipt");
    let original = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (_, receipt) = wait_for_receipt(&fixture).await;
            if receipt["conversation"].is_object() {
                break receipt;
            }
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .expect("asynchronous preparation must retain the original conversation");
    let receipt_id = Uuid::parse_str(original["receipt_id"].as_str().unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fixture
            .state
            .pending_terminals
            .requires_arbitration_for_test(receipt_id)
        {
            // Before arbitration this also reads the journal synchronously.
            tokio::time::sleep(OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .expect("unknown finance must retain its durable receipt");
    let request_id = Uuid::parse_str(original["request_id"].as_str().unwrap()).unwrap();
    assert!(original["conversation"].is_object());
    let recovery_directory = tempfile::tempdir().unwrap();
    let recovery = crate::proxy_lifecycle::pending_terminal::Journal::with_archive(
        recovery_directory.path().to_owned(),
        fixture.state.db.clone(),
        fixture.state.archive.clone(),
    );
    recovery.stop_for_test().await;
    let mut replay = original.clone();
    replay["conversation_state"] = json!("Enqueued");
    replay["reconciliation_required"] = json!(true);
    eprintln!("pending_unknown_operational_retry stage=recover_operational_failure");
    Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, replay.clone())).await;
    assert!(
        !recovery.awaiting_evidence_for_test(receipt_id),
        "failed operational ACK must remain retryable"
    );

    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture
            .state
            .pending_terminals
            .idle_conversation_retained_for_test(receipt_id)
            .await
            != Some(true)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unknown awaiting its operational receipt must survive idle reap");
    let financial: (String, String, Option<i64>, i64, i64) = sqlx::query_as(
        "SELECT p.unknown_reason, r.status, r.actual_micros, \
         (SELECT COUNT(*) FROM ledger_entries WHERE source = r.id), \
         (SELECT COUNT(*) FROM request_events WHERE request_id = p.request_id AND event_kind = 'finished') \
         FROM pending_proxy_settlements p JOIN usage_reservations r ON r.id = p.reservation_id WHERE p.request_id = $1",
    ).bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(
        financial,
        (
            "authoritative_usage_unavailable".to_owned(),
            "reserved".to_owned(),
            None,
            0,
            0
        )
    );
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM proxy_operational_terminals WHERE request_id = $1",
    )
    .bind(original["request_id"].as_str().unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
    sqlx::query("DROP TRIGGER fail_unknown_operational")
        .execute(&pool)
        .await
        .unwrap();
    let mut incomplete = replay.clone();
    incomplete["conversation_state"] = json!("Pending");
    eprintln!("pending_unknown_operational_retry stage=recover_pending_conversation");
    Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, incomplete)).await;
    assert!(
        !recovery.awaiting_evidence_for_test(receipt_id),
        "unfinished source/fields work must remain retryable"
    );
    let receipt = cancellation::assert_single_unknown_receipt(
        &fixture,
        502,
        Some("upstream_failed_response"),
    )
    .await;
    // The retried pass may have enqueued the conversation and reaped the
    // parsed copy already; the receipt's identity must be unchanged either
    // way.
    assert_eq!(receipt["receipt_id"], original["receipt_id"]);
    assert_eq!(receipt["request_id"], original["request_id"]);
    assert_eq!(receipt["status_code"], original["status_code"]);
    assert_eq!(receipt["error_code"], original["error_code"]);
    assert_eq!(receipt["claim"], original["claim"]);
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture
            .state
            .pending_terminals
            .idle_conversation_retained_for_test(receipt_id)
            .await
            != Some(true)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("operational unknown acknowledgement must not discard a still-unqueued conversation");
    let enqueued: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversation_projection_outbox WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(enqueued, 0);
    sqlx::query("DROP TRIGGER fail_unknown_write")
        .execute(&pool)
        .await
        .unwrap();
    let payload = owned_enqueued_source(
        &fixture,
        &pool,
        request_id,
        &json!({"model": fixture.model, "input": "operational failure retry", "stream": true}),
    )
    .await;
    // The durable source retains the entire ingress envelope; the receipt
    // deliberately keeps only the conversation fields.
    assert_eq!(payload["input"], "operational failure retry");
    assert_eq!(original["conversation"]["request_json"], json!({}));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if fixture
                .state
                .pending_terminals
                .idle_conversation_retained_for_test(receipt_id)
                .await
                == Some(false)
            {
                let (used, _, retained, _) = fixture.state.proxy_memory_budget.snapshot();
                if used == 0 && retained == 0 {
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(
        "unknown with durable semantic enqueue must release memory and the parsed conversation",
    );
    // This gateway-only fixture must run the raw archive worker before the
    // source-backed conversation can consume its response locator.
    eprintln!("pending_unknown_operational_retry stage=archive");
    drain_completed_response_archive(&fixture).await;
    let terminal_owner = Uuid::now_v7();
    for pending_id in fixture
        .state
        .db
        .claim_terminal_stats_write_tasks(terminal_owner, 32)
        .await
        .unwrap()
    {
        assert!(
            fixture
                .state
                .db
                .write_claimed_terminal_stats_task(terminal_owner, pending_id)
                .await
                .unwrap()
        );
    }
    let owner = Uuid::now_v7();
    let tasks = fixture
        .state
        .db
        .claim_conversation_archive_tasks(owner, 10)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].request_id, request_id);
    assert!(
        crate::worker::archive_session_body(&fixture.state, owner, request_id)
            .await
            .unwrap()
    );
    assert!(
        !fixture
            .state
            .db
            .archive_claimed_conversation_task(owner, request_id)
            .await
            .unwrap()
    );
    let effects: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1), \
         (SELECT COUNT(*) FROM ledger_entries WHERE source = $2), \
         (SELECT COUNT(*) FROM request_events WHERE request_id = $1 AND event_kind = 'finished')",
    )
    .bind(request_id.to_string())
    .bind(original["reservation"]["id"].as_str().unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(effects, (1, 0, 1));
    // An older durable copy can predate the local unknown annotation. Once
    // the operational and unknown writes are acknowledged, its exact digest
    // must not restart reconciliation on each scan.
    let mut before_annotation = replay.clone();
    before_annotation["reconciliation_required"] = json!(false);
    assert!(
        !Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, before_annotation)).await
    );
    assert!(recovery.awaiting_evidence_for_test(receipt_id));
    assert!(!Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, replay.clone())).await);
    assert!(recovery.awaiting_evidence_for_test(receipt_id));
    sqlx::query("CREATE TRIGGER no_unknown_replay BEFORE UPDATE OF unknown_reason ON pending_proxy_settlements WHEN NEW.unknown_reason IS NOT NULL BEGIN SELECT RAISE(ABORT, 'UNCHANGED_EVIDENCE_MUST_NOT_WRITE'); END")
        .execute(&pool).await.unwrap();
    assert!(!Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, replay.clone())).await);
    assert!(recovery.awaiting_evidence_for_test(receipt_id));
    replay["usage_basis"] = json!("provider_reported");
    replay["usage"]["input_tokens"] = json!(3);
    replay["usage"]["output_tokens"] = json!(2);
    let completed_before: Option<i64> =
        sqlx::query_scalar("SELECT completed_at FROM request_records WHERE id=$1")
            .bind(request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    eprintln!("pending_unknown_operational_retry stage=recover_changed_financial_evidence");
    let progressed = Box::pin(recovery.recover_snapshot_for_test(&fixture.state.db, replay)).await;
    assert!(
        !recovery.awaiting_evidence_for_test(receipt_id),
        "changed provider evidence must leave the cache and re-enter the original financial guard"
    );
    let financial: (String, Option<i64>, i64) = sqlx::query_as(
        "SELECT p.state,p.cost_micros,(SELECT COUNT(*) FROM ledger_entries WHERE source=p.reservation_id) FROM pending_proxy_settlements p WHERE p.request_id=$1",
    ).bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
    if completed_before.is_some() {
        // A completed record without a matching receipt remains an authority
        // conflict. Evidence caching must not bypass that financial guard.
        assert!(!progressed);
        assert_eq!(financial, ("pending".to_owned(), None, 0));
    } else {
        // The operational/statistical terminal can exist while finance still
        // owns the pending request. Real evidence then uses the normal finish.
        // Financial commit can precede asynchronous receipt publication and
        // retirement. Recovery reports progress only once both have completed.
        if progressed {
            assert!(!recovery.contains_receipt_for_test(receipt_id));
        }
        assert_eq!(financial.0, "applied");
        assert!(financial.1.unwrap() > 0);
        assert_eq!(financial.2, 1);
    }
    pool.close().await;
    upstream.verify().await;
}

#[tokio::test]
async fn runtime_ack_survives_unknown_annotation_failure_before_journal_publication() {
    let fixture = codex_route_fixture("pending-unknown-annotation-retry").await;
    let held = fixture.state.pending_terminals.hold_writer_for_test().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_unknown_annotation BEFORE UPDATE OF unknown_reason ON pending_proxy_settlements \
         WHEN NEW.unknown_reason IS NOT NULL \
         BEGIN SELECT RAISE(ABORT, 'UNKNOWN_ANNOTATION_PRIVATE_CANARY'); END",
    ).execute(&pool).await.unwrap();
    let (endpoint, release, server) = sse_delivery::gated_sse_upstream(
        completed_codex_sse("provider terminal never observed").into_bytes(),
    )
    .await;
    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "cancel before provider terminal", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    let deadline = tokio::time::Instant::now() + OPERATIONAL_TIMEOUT;
    let record = wait_for_operational(&fixture).await;
    // The operational row and owner release precede mark_unknown. Fence the
    // failed attempt before removing its trigger; keep retries out of the DDL.
    let annotation_gate = tokio::time::timeout_at(
        deadline,
        fixture.state.pending_terminals.hold_operational_for_test(),
    )
    .await
    .expect("the operational writer must finish its failed annotation attempt");
    assert_eq!(record.status_code, Some(499));
    assert_eq!(record.error_code.as_deref(), Some("client_cancelled"));
    assert_eq!(
        record.terminal_cause_code.as_deref(),
        Some("client_disconnected")
    );
    assert!(record.usage.tokens.is_none());
    assert_eq!(record.billing.cost, None);
    let operational = record.operational_terminal.unwrap();
    assert_eq!(
        operational.financial_state,
        crate::model::RequestFinancialState::Pending
    );
    let original: (String, String, i64) = sqlx::query_as(
        "SELECT receipt_id, operational_digest, completed_at FROM proxy_operational_terminals WHERE request_id = $1",
    ).bind(record.request_id.to_string()).fetch_one(&pool).await.unwrap();
    let receipt_id = Uuid::parse_str(&original.0).unwrap();
    assert!(
        !fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id),
        "runtime ACK cannot require journal publication"
    );
    sqlx::query("DROP TRIGGER fail_unknown_annotation")
        .execute(&pool)
        .await
        .unwrap();
    drop(annotation_gate);
    cancellation::assert_unknown_request(&fixture, record.request_id, 0).await;
    let replayed: (String, String, i64) = sqlx::query_as(
        "SELECT receipt_id, operational_digest, completed_at FROM proxy_operational_terminals WHERE request_id = $1",
    ).bind(record.request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(replayed, original);
    assert!(
        !fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
    );
    drop(held);
    let receipt =
        cancellation::assert_single_unknown_receipt(&fixture, 499, Some("client_cancelled")).await;
    assert_eq!(receipt["receipt_id"], original.0);
    assert_eq!(receipt["operational_terminal"]["completed_at"], original.2);
    // The recovered annotation enqueues the conversation as durable
    // evidence; the parsed copy leaves memory once that lands.
    let enqueued = owned_enqueued_source(
        &fixture, &pool, record.request_id,
        &json!({"model": fixture.model, "input": "cancel before provider terminal", "stream": true}),
    ).await;
    assert_eq!(enqueued["input"], "cancel before provider terminal");
    // Enqueue precedes the compact journal write and the receipt attempt's
    // durable flag. Acknowledge that owner, not just the outbox, before
    // checking preservation; the upstream terminal is still withheld.
    fixture.state.pending_terminals.drain().await;
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id),
        "runtime ACK is not a financial receipt ACK"
    );
    let compact: Value = serde_json::from_slice(
        &tokio::fs::read(
            fixture
                .state
                .pending_terminals
                .directory_for_test()
                .join(format!("{receipt_id}.json")),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(compact["receipt_id"], receipt["receipt_id"]);
    assert_eq!(compact["claim"], receipt["claim"]);
    assert!(compact["financial_ack"].is_null());
    release.send(()).unwrap();
    server.await.unwrap();
    drain_archive_capture(&fixture).await;
    let receipt_id = Uuid::parse_str(&original.0).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (used, _, retained, _) = fixture.state.proxy_memory_budget.snapshot();
            if used == 0
                && retained == 0
                && fixture
                    .state
                    .pending_terminals
                    .idle_conversation_retained_for_test(receipt_id)
                    .await
                    == Some(false)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(
        "durable semantic enqueue must release every memory permit and drop the parsed conversation",
    );
    assert!(
        fixture
            .state
            .pending_terminals
            .contains_receipt_for_test(receipt_id)
    );
    pool.close().await;
}
