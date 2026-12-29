use super::*;
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use tower::ServiceExt;

mod usage_deadline;

async fn credential(
    state: &crate::AppState,
    tenant: &str,
) -> (crate::model::AuthenticatedKey, String) {
    let issued = state
        .db
        .create_key(
            crate::db::CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: Uuid::now_v7().to_string(),
                alias: "session history acceptance".into(),
                currency: "USD".into(),
                policy: crate::model::KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let authenticated = state
        .db
        .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    (authenticated, issued.key)
}

async fn native(
    db: &Database,
    owner: &crate::model::AuthenticatedKey,
    identity: Option<&SessionIdentity>,
    timestamp: i64,
    currency: &str,
) -> Uuid {
    let request_id = Uuid::now_v7();
    let session_id = identity.map(|identity| identity.session_id.to_string());
    sqlx::query("INSERT INTO request_records (id,tenant_id,key_id,created_at,protocol,model,input_tokens,output_tokens,cost_micros,currency,request_object,reservation_id,conversation_cluster_id) VALUES ($1,$2,$3,$4,'openai','session-history',0,0,0,$5,'gap://fixture/request',$6,$7)")
        .bind(request_id.to_string()).bind(owner.tenant_id.to_string()).bind(owner.key_id.to_string())
        .bind(timestamp).bind(currency).bind(Uuid::now_v7().to_string()).bind(&session_id)
        .execute(&db.pool).await.unwrap();
    sqlx::query(
        "INSERT INTO request_record_locators (id,created_at,tenant_id,key_id) VALUES ($1,$2,$3,$4)",
    )
    .bind(request_id.to_string())
    .bind(timestamp)
    .bind(owner.tenant_id.to_string())
    .bind(owner.key_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    db.record_request_finished(crate::db::FinishRequest {
        request_id,
        first_output_ms: None,
        generation_duration_ms: None,
        status_code: 200,
        duration_ms: 17,
        input_tokens: 10,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 20,
        service_tier: None,
        cost_micros: 7,
        error_code: None,
        response_object: "gap://fixture/response".into(),
    })
    .await
    .unwrap();
    request_id
}

async fn post(app: &axum::Router, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
    send(app, path, token, Some(body)).await
}

async fn get(app: &axum::Router, path: &str, token: &str) -> (StatusCode, Value) {
    send(app, path, token, None).await
}

async fn send(
    app: &axum::Router,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(if body.is_some() { "POST" } else { "GET" })
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, value)
}

const SELF_RESOLVE: &str = "/self/v1/sessions/resolve";

#[tokio::test]
async fn self_thread_scope_and_cursor_never_expand_to_a_shared_cluster_or_another_key() {
    let dir = tempfile::tempdir().unwrap();
    let state = crate::AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("threads.db").display()
    )))
    .await
    .unwrap();
    let db = &state.db;
    let (owner, token) = credential(&state, "own").await;
    let (sibling, other_token) = credential(&state, "own").await;
    let (foreign, foreign_token) = credential(&state, "foreign").await;
    let thread = Uuid::now_v7();
    let mixed = session(db, &owner, Uuid::now_v7()).await;
    let pure = session(db, &owner, thread).await;
    let extra = native(db, &owner, Some(&mixed), 10, "USD").await;
    sqlx::query("INSERT INTO conversation_observations
        (id,cluster_id,request_id,key_id,explicit_session_id,atom_hashes_json,created_at,inference_version,metadata_source,labels_json)
        SELECT $1,cluster_id,$1,key_id,$2,atom_hashes_json,10,2,metadata_source,labels_json FROM conversation_observations
        WHERE key_id=$3 AND cluster_id=$4")
        .bind(extra.to_string()).bind(thread.to_string()).bind(owner.key_id.to_string())
        .bind(mixed.session_id.to_string()).execute(&db.pool).await.unwrap();
    sqlx::query(
        "UPDATE conversation_key_clusters SET request_count=2 WHERE key_id=$1 AND cluster_id=$2",
    )
    .bind(owner.key_id.to_string())
    .bind(mixed.session_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    let mut expected = vec![extra];
    for (actor, cluster, at) in [
        (&owner, mixed.clone(), 20),
        (&owner, pure.clone(), 10),
        (&sibling, session(db, &sibling, thread).await, 30),
        (&foreign, session(db, &foreign, thread).await, 40),
    ] {
        let id = native(db, actor, Some(&cluster), at, "USD").await;
        sqlx::query("UPDATE conversation_observations SET request_id=$3 WHERE key_id=$1 AND cluster_id=$2 AND request_id<>$4")
            .bind(actor.key_id.to_string()).bind(cluster.session_id.to_string()).bind(id.to_string()).bind(extra.to_string())
            .execute(&db.pool).await.unwrap();
        if cluster == pure {
            expected.push(id);
        }
    }
    let app = crate::api::router(state.clone());
    let body = json!({"explicit_session_ids":[thread,thread]});
    let (status, result) = post(&app, SELF_RESOLVE, &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["sessions"], json!([]));
    assert_eq!(result["thread_usage"].as_array().unwrap().len(), 1);
    let row = &result["thread_usage"][0];
    assert_eq!(row["key_id"], json!(owner.key_id));
    assert_eq!(row["observed_requests"], 2);
    assert_eq!(row["requests"], 2);
    assert_eq!(row["input_tokens"], 20);

    let history = format!("/self/v1/sessions/history?explicit_session_id={thread}");
    let path = format!("{history}&limit=1");
    let mut page = path.clone();
    expected.sort();
    for id in expected.into_iter().rev() {
        let (status, result) = get(&app, &page, &token).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["requests"].as_array().unwrap().len(), 1);
        let request = &result["requests"][0];
        assert_eq!(request["request_id"], json!(id));
        assert_eq!(
            request["session_context"]["session_id"],
            json!(if id == extra {
                mixed.session_id
            } else {
                pure.session_id
            })
        );
        assert!(request["credential_identity"].is_null());
        assert!(request.get("request_body").is_none());
        if page == path {
            assert_eq!(
                result["next_cursor"],
                json!({"before_created_at":10,"before_id":id})
            );
            page = format!("{path}&before_created_at=10&before_id={id}");
        } else {
            assert!(result["next_cursor"].is_null());
        }
    }
    for other in [&other_token, &foreign_token] {
        let (status, result) = post(&app, SELF_RESOLVE, other, body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["thread_usage"][0]["requests"], 1);
        let content = format!(
            "/self/v1/sessions/{}/requests/{extra}/dialogue",
            mixed.session_id
        );
        assert_eq!(get(&app, &content, other).await.0, StatusCode::NOT_FOUND);
    }
    for name in ["tenant_external_id", "tenant_id", "key_id"] {
        let mut spoofed = body.clone();
        spoofed[name] = json!(sibling.key_id);
        assert!(
            post(&app, SELF_RESOLVE, &token, spoofed)
                .await
                .0
                .is_client_error()
        );
        assert_eq!(
            get(&app, &format!("{path}&{name}={}", sibling.key_id), &token)
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        post(
            &app,
            "/self/v1/sessions/resolve?key_id=x",
            &token,
            body.clone()
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(
            &app,
            SELF_RESOLVE,
            &token,
            json!({"explicit_session_ids":[]})
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    for suffix in [
        "&before_created_at=10",
        &format!("&before_id={extra}"),
        "&limit=0",
        "&limit=101",
    ] {
        assert_eq!(
            get(&app, &format!("{history}{suffix}"), &token).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        get(&app, &path, "invalid").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(&app, SELF_RESOLVE, "invalid", body).await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
#[ignore = "existing CI supplies real PostgreSQL and ClickHouse services"]
async fn session_tasks_history_real_services_acceptance() {
    let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
    let fixture = crate::db::test_support::PostgresTestDatabase::create(&postgres).await;
    let state =
        crate::AppState::initialize(crate::config::Config::for_test(fixture.url().to_owned()))
            .await
            .unwrap();
    let db = &state.db;
    let tenant = format!("session-history-{}", Uuid::now_v7());
    let (owner, token) = credential(&state, &tenant).await;
    let (sibling_owner, _) = credential(&state, &tenant).await;
    let (foreign_owner, _) = credential(&state, &format!("{tenant}-foreign")).await;
    let thread = Uuid::now_v7();
    let child_thread = Uuid::now_v7();
    let root = session(db, &owner, thread).await;
    let child = session(db, &sibling_owner, child_thread).await;
    let unrelated = session(db, &owner, Uuid::now_v7()).await;
    let foreign = session(db, &foreign_owner, Uuid::now_v7()).await;
    db.import_session_parents(
        owner.tenant_id,
        &[ThreadParent {
            child_thread_id: child_thread,
            parent_thread_id: thread,
            evidence: "thread_spawn_edges".into(),
        }],
    )
    .await
    .unwrap();
    let revision = db
        .session_title(owner.tenant_id, owner.key_id, root.session_id)
        .await
        .unwrap()
        .revision;
    db.update_session_name(
        owner.tenant_id,
        &root,
        SessionNameUpdate {
            title: "真实 Codex 任务".into(),
            source: "codex".into(),
            explicit_session_id: Some(thread.to_string()),
            expected_revision: revision,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    db.history_start().await.unwrap();
    let mut root_requests = Vec::new();
    for timestamp in [1_772_944_200_000, 1_772_947_800_000, 1_773_030_600_000] {
        root_requests.push(native(db, &owner, Some(&root), timestamp, "USD").await);
    }
    // Pair the title observation with the first request, then attach only
    // metadata to the others. No request body is needed for settled usage.
    sqlx::query(
        "UPDATE conversation_observations SET request_id=$3 WHERE key_id=$1 AND cluster_id=$2",
    )
    .bind(owner.key_id.to_string())
    .bind(root.session_id.to_string())
    .bind(root_requests[0].to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO conversation_observations
         (id,cluster_id,request_id,key_id,explicit_session_id,atom_hashes_json,created_at,inference_version,metadata_source,labels_json)
         SELECT id,conversation_cluster_id,id,key_id,$3,'{\"context_prefix_v1\":null,\"atom_count\":0}',created_at,2,
                'declared','{\"mtc_session_identity_source\":\"body:client_metadata.thread_id\"}'
         FROM request_records WHERE key_id=$1 AND conversation_cluster_id=$2 AND id<>$4",
    )
    .bind(owner.key_id.to_string()).bind(root.session_id.to_string()).bind(thread.to_string())
    .bind(root_requests[0].to_string())
    .execute(&db.pool).await.unwrap();
    sqlx::query(
        "UPDATE conversation_key_clusters SET request_count=3 WHERE key_id=$1 AND cluster_id=$2",
    )
    .bind(owner.key_id.to_string())
    .bind(root.session_id.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    native(db, &sibling_owner, Some(&child), 1_773_027_000_000, "EUR").await;
    native(db, &owner, Some(&unrelated), 1_773_027_000_000, "USD").await;
    native(db, &owner, None, 1_773_027_000_000, "USD").await;
    native(db, &foreign_owner, Some(&foreign), 1_773_027_000_000, "USD").await;
    let archive_id = Uuid::now_v7();
    sqlx::query("INSERT INTO session_archive_correlations (tenant_id,source,external_request_id,disposition,key_id,principal_id,record_digest,proof_digest,identity_proof_kind,identity_proof_digest,source_model,source_started_at,correlated_at) VALUES ($1,'session-history-fixture',$2,'unlinked',$3,$4,$5,$6,'credential',$7,'session-history',$8,1)")
        .bind(owner.tenant_id.to_string()).bind(archive_id.to_string())
        .bind(sibling_owner.key_id.to_string()).bind(sibling_owner.principal_id.to_string())
        .bind("a".repeat(64)).bind("b".repeat(64)).bind("c".repeat(64))
        .bind(1_773_030_600_000_i64).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO session_archive_unlinked_requests (tenant_id,source,external_request_id,archive_request_id,key_id,principal_id,conversation_cluster_id,source_started_at,protocol,model,input_tokens,output_tokens,imported_at) VALUES ($1,'session-history-fixture',$2,$2,$3,$4,$5,$6,'openai','session-history',3,4,1)")
        .bind(owner.tenant_id.to_string()).bind(archive_id.to_string()).bind(sibling_owner.key_id.to_string())
        .bind(sibling_owner.principal_id.to_string()).bind(child.session_id.to_string())
        .bind(1_773_030_600_000_i64).execute(&db.pool).await.unwrap();
    let app = crate::api::router(state.clone());
    let thread_usage = async || {
        let (status, result) = post(
            &app,
            "/internal/v1/sessions/resolve",
            &state.config.service_token,
            json!({"tenant_external_id":tenant,"explicit_session_ids":[thread],"key_id":owner.key_id,"usage_only":true}),
        ).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        result
    };
    let settled = thread_usage().await;
    assert_eq!(settled["thread_usage"][0]["observed_requests"], 3);
    assert_eq!(
        settled["thread_usage"][0]["last_activity_at"],
        1_773_030_600_000_i64
    );
    assert_eq!(settled["thread_usage"][0]["requests"], 3);
    assert_eq!(settled["thread_usage"][0]["input_tokens"], 30);
    let check_self = async || {
        let (status, result) = post(
            &app,
            SELF_RESOLVE,
            &token,
            json!({"explicit_session_ids":[thread]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result, settled);
        let path = format!("/self/v1/sessions/history?explicit_session_id={thread}&limit=2");
        let (status, page) = get(&app, &path, &token).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(page["requests"][0]["request_id"], json!(root_requests[2]));
        assert!(page["requests"][0]["credential_identity"].is_null());
        assert_eq!(
            page["next_cursor"],
            json!({"before_created_at":1_772_947_800_000_i64,"before_id":root_requests[1]})
        );
        let (status, tail) = get(
            &app,
            &format!(
                "{path}&before_created_at=1772947800000&before_id={}",
                root_requests[1]
            ),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{tail}");
        assert_eq!(tail["requests"].as_array().unwrap().len(), 1);
        assert_eq!(tail["requests"][0]["request_id"], json!(root_requests[0]));
        assert!(tail["next_cursor"].is_null());
    };
    check_self().await;
    let mut cases = Vec::new();
    for (scope, identities, include_subtrees) in [
        ("session", vec![root.clone()], false),
        ("subtree", vec![root.clone()], false),
        (
            "related",
            vec![root.clone(), child.clone(), root.clone()],
            true,
        ),
    ] {
        for (zone, offset) in [("America/New_York", None), ("UTC", Some(-300))] {
            let request = json!({
                "tenant_external_id": tenant, "identities": identities, "scope": scope,
                "include_subtrees": include_subtrees, "timezone": zone,
                "timezone_offset_minutes": offset
            });
            let (status, expected) = post(
                &app,
                "/internal/v1/sessions/analyze",
                &state.config.service_token,
                request.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{expected}");
            assert_eq!(
                expected["totals"]["requests"],
                if scope == "session" { 3 } else { 5 }
            );
            if scope != "session" {
                assert_eq!(expected["totals"]["costs"]["USD"], 21);
                assert_eq!(expected["totals"]["costs"]["EUR"], 7);
                assert_eq!(expected["totals"]["unknown_cost_requests"], 1);
            }
            if zone == "America/New_York" {
                assert_eq!(expected["active_days"], 3);
                assert_eq!(
                    expected["daily"][2]["day_start_at"].as_i64().unwrap()
                        - expected["daily"][1]["day_start_at"].as_i64().unwrap(),
                    23 * 3_600_000
                );
            }
            cases.push((request, expected));
        }
    }
    let client = crate::request_history::ClickHouse::new(
        db.http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        &endpoint,
        std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap(),
        "default".into(),
        String::new(),
    )
    .unwrap();
    client.initialize().await.unwrap();
    db.wait_for_history_capture_horizon().await;
    while !db.history_backfill_done().await.unwrap() {
        db.history_backfill_page(2).await.unwrap();
        crate::request_history::migration::drain(db, &client, 2)
            .await
            .unwrap();
    }
    // A current-state comparison cannot bypass post-activation coverage.
    // Complete the same fresh RR source proof required by the real CLI first.
    let source = db
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool();
    let baseline_owner = Uuid::now_v7();
    let mut baseline = db
        .history_begin_source_snapshot(&source, baseline_owner)
        .await
        .unwrap();
    let epoch = baseline.receipt["epoch"].as_i64().unwrap();
    while baseline
        .verify_next_page(db, &client, &client, 64)
        .await
        .unwrap()
        != 0
    {}
    baseline.verify_surface_parity(db, &client).await.unwrap();
    baseline.finish(db).await.unwrap();
    db.history_resume_delivery(baseline_owner, epoch)
        .await
        .unwrap();
    source.close().await;
    crate::request_history::migration::verify(db, &client)
        .await
        .unwrap();
    db.history_switch_watermark(&client).await.unwrap();
    for (request, expected) in &cases {
        let (status, actual) = post(
            &app,
            "/internal/v1/sessions/analyze",
            &state.config.service_token,
            request.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{actual}");
        assert_eq!(&actual, expected, "{request}");
    }
    let (status, resolved) = post(
        &app,
        "/internal/v1/sessions/resolve",
        &state.config.service_token,
        json!({"tenant_external_id":tenant,"explicit_session_ids":[thread]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resolved}");
    assert_eq!(
        resolved["sessions"][0]["session_id"],
        json!(root.session_id)
    );
    assert_ne!(root.session_id, thread);
    assert_eq!(thread_usage().await, settled);
    check_self().await;
    let mut ids = (0..1999).map(|_| Uuid::now_v7()).collect::<Vec<_>>();
    ids.push(thread);
    let (status, result) = post(
        &app,
        SELF_RESOLVE,
        &token,
        json!({"explicit_session_ids":ids}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, settled);
    let self_request = json!({"identities":[root],"scope":"subtree"});
    let (status, own) = post(&app, "/self/v1/sessions/analyze", &token, self_request).await;
    assert_eq!(status, StatusCode::OK, "{own}");
    assert_eq!(own["totals"]["requests"], 3);
    assert_eq!(own["identities"].as_array().unwrap().len(), 1);
    for identity in [&child, &foreign] {
        let (status, _) = post(
            &app,
            "/self/v1/sessions/analyze",
            &token,
            json!({"identities":[identity],"scope":"session"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    let (status, _) = post(
        &app,
        "/internal/v1/sessions/analyze",
        &state.config.service_token,
        json!({"tenant_external_id":tenant,"identities":[foreign],"scope":"session"}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = post(
        &app,
        "/internal/v1/sessions/analyze",
        &state.config.service_token,
        json!({"tenant_external_id":tenant,"identities":[{"key_id":owner.key_id,"session_id":format!("unlinked:{}",owner.key_id)}],"scope":"session"}),
    )
    .await;
    assert!(status.is_client_error());
    sqlx::query("UPDATE request_stats_facts SET input_tokens=9999 WHERE request_id=$1")
        .bind(root_requests[0].to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let (status, frozen) = post(
        &app,
        "/internal/v1/sessions/analyze",
        &state.config.service_token,
        cases[0].0.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{frozen}");
    assert_eq!(
        frozen, cases[0].1,
        "selected history reader must not fall back to CNPG facts"
    );
    assert_eq!(thread_usage().await, settled);
    crate::request_history::migration::drain(db, &client, 2)
        .await
        .unwrap();
    let (status, corrected) = post(
        &app,
        "/internal/v1/sessions/analyze",
        &state.config.service_token,
        cases[0].0.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{corrected}");
    assert_eq!(corrected["totals"]["input_tokens"], 10019);
    assert_eq!(
        thread_usage().await["thread_usage"][0]["input_tokens"],
        10019
    );
    state.observation_db.close().await;
    db.close().await;
    drop(app);
    fixture.cleanup().await;
}
