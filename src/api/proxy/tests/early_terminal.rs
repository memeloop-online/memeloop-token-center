use super::*;

mod journal_isolation;

async fn reject_without_candidates(fixture: &CodexRouteFixture) -> Response {
    router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(
            Request::post("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
                .body(Body::from(
                    json!({"model": fixture.model, "input": "secret-body-canary"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn empty_candidates_have_typed_503_list_stats_and_one_unbilled_terminal() {
    let fixture = codex_route_fixture("early-terminal-empty").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let response = reject_without_candidates(&fixture).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    let request_id =
        Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["error"]["code"], "no_authorized_upstream_candidate");
    fixture.state.early_requests.drain_for_test().await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].request_id, request_id);
    assert_eq!(rows[0].status_code, Some(503));
    assert_eq!(rows[0].model, fixture.model);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("no_authorized_upstream_candidate")
    );
    assert_eq!(
        rows[0].terminal_cause_code.as_deref(),
        Some("gateway_pre_admission")
    );
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::NotObserved)
    );
    assert!(!rows[0].billing.billable);
    assert!(rows[0].upstream_account_id.is_none());
    assert!(rows[0].route_id.is_none());
    let tenant_id: String = sqlx::query_scalar("SELECT tenant_id FROM key_records WHERE id = $1")
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let terminal = crate::db::EarlyRequestTerminal {
        request_id,
        key_id: fixture.key_id,
        tenant_id: Uuid::parse_str(&tenant_id).unwrap(),
        created_at: rows[0].created_at,
        completed_at: rows[0].completed_at.unwrap(),
        duration_ms: rows[0].duration_ms.unwrap(),
        protocol: "openai".into(),
        model: fixture.model.clone(),
        status_code: 503,
        error_code: "no_authorized_upstream_candidate".into(),
    };
    let (first, second) = tokio::join!(
        fixture.state.db.record_early_request_terminal(&terminal),
        fixture.state.db.record_early_request_terminal(&terminal),
    );
    first.unwrap();
    second.unwrap();
    for (statement, expected) in [
        ("SELECT COUNT(*) FROM request_records", 1_i64),
        (
            "SELECT COUNT(*) FROM request_events WHERE event_kind = 'finished'",
            1,
        ),
        (
            "SELECT COUNT(*) FROM request_events WHERE event_kind = 'started'",
            0,
        ),
        (
            "SELECT COUNT(*) FROM request_stats_facts WHERE status_class = 'failure'",
            1,
        ),
        ("SELECT SUM(requests) FROM request_daily_aggregates", 1),
        ("SELECT SUM(requests) FROM usage_daily_aggregates", 1),
        ("SELECT COUNT(*) FROM usage_reservations", 0),
        (
            "SELECT COUNT(*) FROM ledger_entries WHERE kind = 'usage'",
            0,
        ),
        ("SELECT SUM(cost_micros) FROM request_records", 0),
    ] {
        let actual: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(statement.to_owned()))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(actual, expected, "{statement}");
    }
    pool.close().await;
}

#[tokio::test]
async fn timed_supplier_rejection_reports_the_deadline_without_dispatch_or_billing() {
    let fixture = codex_route_fixture("early-terminal-cooldown").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let upstream = MockServer::start().await;
    let deadline = unix_millis() + 600_123;
    for (kind, code) in [
        ("quota_exhausted", "upstream_quota_exhausted"),
        ("rate_limited", "upstream_rate_limited"),
    ] {
        sqlx::query(
            "INSERT INTO upstream_supplier_availability
             (upstream_account_id,upstream_model,credential_generation,transport_revision,
              failure_kind,reset_at,reset_source,observed_at,request_id)
             SELECT id,$1,credential_generation,updated_at,$2,$3,'retry_after',$4,'private-evidence'
             FROM upstream_accounts WHERE id=$5
             ON CONFLICT (upstream_account_id, upstream_model, credential_generation, transport_revision)
             DO UPDATE SET failure_kind=excluded.failure_kind",
        )
        .bind(&fixture.upstream_model)
        .bind(kind)
        .bind(deadline)
        .bind(unix_millis())
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let before = unix_millis();
        let response = codex_transport::with_test_endpoint(
            upstream.uri(),
            reject_without_candidates(&fixture),
        )
        .await;
        let after = unix_millis();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let retry = response.headers()[header::RETRY_AFTER]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(
            (deadline.abs_diff(after).div_ceil(1000)..=deadline.abs_diff(before).div_ceil(1000))
                .contains(&retry)
        );
        let id = Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        let error = &body["error"];
        assert_eq!(error["code"], code);
        assert_eq!(error["retry_at_ms"], deadline);
        let at = crate::db::format_rfc3339_millis(deadline).unwrap();
        for field in ["message", "message_en"] {
            assert!(error[field].as_str().unwrap().contains(&at));
        }
        for private in [
            fixture.upstream_account_id.to_string(),
            fixture.route_id.to_string(),
            fixture.upstream_model.clone(),
            "private-evidence".into(),
            "secret-body-canary".into(),
        ] {
            assert!(!body.to_string().contains(&private));
        }
        fixture.state.early_requests.drain_for_test().await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        let row = rows.iter().find(|row| row.request_id == id).unwrap();
        assert_eq!(row.error_code.as_deref(), Some(code));
        assert_eq!(row.status_code, Some(503));
        assert_eq!(
            row.terminal_cause_code.as_deref(),
            Some("gateway_pre_admission")
        );
        assert!(!row.billing.billable);
        assert!(row.upstream_account_id.is_none() && row.route_id.is_none());
    }
    // Keep the same live restriction, but remove the account's eligibility.
    assert_excluded_cooldown_is_private(&fixture, &pool, &upstream).await;
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let reservations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reservations, 0);
    pool.close().await;
}

async fn assert_excluded_cooldown_is_private(
    fixture: &CodexRouteFixture,
    pool: &sqlx::AnyPool,
    upstream: &MockServer,
) {
    let route = fixture.route_id.to_string();
    let group = Uuid::now_v7().to_string();
    for statement in [
        "INSERT INTO provider_groups (id,tenant_id,name,normalized_name,created_at,updated_at)
         SELECT $1,tenant_id,'excluded','excluded',1,1 FROM model_routes WHERE id=$2",
        "INSERT INTO upstream_account_provider_groups (tenant_id,provider_group_id,upstream_account_id,created_at)
         SELECT tenant_id,$1,upstream_account_id,1 FROM model_routes WHERE id=$2",
        "INSERT INTO model_route_excluded_provider_groups (tenant_id,provider_group_id,model_route_id,created_at)
         SELECT tenant_id,$1,id,1 FROM model_routes WHERE id=$2",
    ] {
        let inserted = sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
            .bind(&group)
            .bind(&route)
            .execute(pool)
            .await
            .unwrap();
        assert_eq!(inserted.rows_affected(), 1);
    }
    let eligible: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM model_route_eligible_upstream_accounts WHERE model_route_id=$1",
    )
    .bind(&route)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(eligible, 0);
    let generic =
        axum::response::IntoResponse::into_response(AppError::NoAuthorizedUpstreamCandidate);
    let expected: Value =
        serde_json::from_slice(&to_bytes(generic.into_body(), 4096).await.unwrap()).unwrap();
    for route_only in [false, true] {
        // First exercise the configured link, then the legacy route account.
        if route_only {
            let deleted =
                sqlx::query("DELETE FROM model_route_upstream_accounts WHERE model_route_id=$1")
                    .bind(&route)
                    .execute(pool)
                    .await
                    .unwrap();
            assert_eq!(deleted.rows_affected(), 1);
        }
        let response =
            codex_transport::with_test_endpoint(upstream.uri(), reject_without_candidates(fixture))
                .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        let id = Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body, expected);
        fixture.state.early_requests.drain_for_test().await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        let row = rows.iter().find(|row| row.request_id == id).unwrap();
        assert_eq!(
            row.error_code.as_deref(),
            Some("no_authorized_upstream_candidate")
        );
        assert!(!row.billing.billable);
        assert!(row.upstream_account_id.is_none() && row.route_id.is_none());
    }
}

#[tokio::test]
async fn early_terminal_database_lock_does_not_hold_failure_response_and_replays() {
    let fixture = codex_route_fixture("early-terminal-lock").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let mut blocker = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let response =
        tokio::time::timeout(Duration::from_secs(2), reject_without_candidates(&fixture))
            .await
            .expect("failure response must not wait for a database writer");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key("x-mtc-request-recording"));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    assert_eq!(count, 0);
    blocker.rollback().await.unwrap();
    fixture.state.early_requests.drain_for_test().await;
    assert_eq!(
        fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    pool.close().await;
}

#[tokio::test]
async fn authenticated_body_admission_failure_has_no_supplier_or_reservation() {
    let fixture = codex_route_fixture("early-terminal-body").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let memory = fixture.state.proxy_memory_budget.reservation();
    assert!(memory.try_grow(fixture.state.config.proxy_memory_budget_bytes as usize, 1));
    // Budget pressure now waits. Poll the real route while the owner holds
    // every credit, then cancel it without releasing that owner's budget.
    let mut cancelled = Box::pin(reject_without_candidates(&fixture));
    futures_util::future::poll_fn(|context| {
        assert!(std::future::Future::poll(cancelled.as_mut(), context).is_pending());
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
    drop(cancelled);
    assert_eq!(
        fixture
            .state
            .proxy_memory_budget
            .required_waiters_for_test(),
        0
    );
    assert_eq!(fixture.state.proxy_lifecycles.active(), 0);
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        reservations, 0,
        "cancelled admission cannot reserve or dispatch"
    );
    assert_eq!(
        fixture.state.proxy_memory_budget.snapshot().0,
        fixture.state.config.proxy_memory_budget_bytes as usize
    );
    let mut waiting = Box::pin(reject_without_candidates(&fixture));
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
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert!(rows.is_empty(), "waiting admission is not a failed request");
    drop(memory);
    let response = waiting.await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    fixture.state.early_requests.drain_for_test().await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].model, fixture.model);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("no_authorized_upstream_candidate")
    );
    assert!(!rows[0].billing.billable);
    assert!(rows[0].upstream_account_id.is_none());
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0);
    assert_eq!(fixture.state.proxy_memory_budget.snapshot().0, 0);
    pool.close().await;
}

#[tokio::test]
async fn admitted_upstream_failure_keeps_its_original_terminal() {
    let fixture = codex_route_fixture("early-terminal-upstream").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(json!({"error":{"message":"invalid input"}})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input":"synthetic"}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
    fixture.state.early_requests.drain_for_test().await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].upstream_account_id,
        Some(fixture.upstream_account_id)
    );
    assert_ne!(
        rows[0].terminal_cause_code.as_deref(),
        Some("gateway_pre_admission")
    );
    upstream.verify().await;
}

#[tokio::test]
async fn journal_recovery_projects_terminal_after_writer_replacement() {
    let fixture = codex_route_fixture("early-terminal-recovery").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let tenant_id: String = sqlx::query_scalar("SELECT tenant_id FROM key_records WHERE id = $1")
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    let now = crate::db::unix_millis();
    let terminal = crate::db::EarlyRequestTerminal {
        request_id: Uuid::now_v7(),
        tenant_id: Uuid::parse_str(&tenant_id).unwrap(),
        key_id: fixture.key_id,
        created_at: now,
        completed_at: now,
        duration_ms: 0,
        model: fixture.model.clone(),
        protocol: "openai".into(),
        status_code: 503,
        error_code: "no_authorized_upstream_candidate".into(),
    };
    let directory = tempfile::tempdir().unwrap();
    let journal = crate::early_request::Journal::new(
        directory.path().to_owned(),
        fixture.state.db.independent_persistence_pool(),
    );
    assert!(journal.append(terminal.clone()).await);
    journal.drain_for_test().await;
    assert!(
        tokio::fs::read_dir(directory.path())
            .await
            .unwrap()
            .next_entry()
            .await
            .unwrap()
            .is_none(),
        "early terminals are recorded in the database, not a local spool"
    );
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].request_id, terminal.request_id);
    assert!(!rows[0].billing.billable);
    fixture
        .state
        .db
        .record_early_request_terminal(&terminal)
        .await
        .unwrap();
    let events: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM request_events WHERE request_id = $1")
            .bind(terminal.request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(events, 1);
    pool.close().await;
}
