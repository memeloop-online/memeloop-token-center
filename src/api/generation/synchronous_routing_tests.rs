use super::tests::post_openai_image_json;
use super::*;
use crate::{
    config::Config,
    db::{
        CreateGroupInput, GroupKind, GroupRoutingStrategy, ReplaceGroupMembersInput,
        UpdateGroupRoutingStrategyInput, UpstreamFailureKind,
    },
    plugin::PluginRuntime,
};
use axum::{
    body::{Body, Bytes, to_bytes},
    http::Request,
};
use sqlx::Row;
use std::fs;
use tower::ServiceExt;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

struct Fixture {
    state: AppState,
    credential: String,
    key_id: Uuid,
    tenant: Uuid,
    account: Uuid,
    database_url: String,
    _directory: tempfile::TempDir,
}

fn request_json() -> Value {
    json!({"model":"image-replay-model","prompt":"draw a fox","n":1,"size":"1024x1024"})
}

#[tokio::test]
async fn native_codex_image_uses_oauth_transport_and_non_streaming_responses_tool() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(crate::api::proxy::codex_transport::RESPONSES_PATH))
        .and(wiremock::matchers::header("accept", "application/json"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer codex-image-access",
        ))
        .and(wiremock::matchers::header(
            "chatgpt-account-id",
            "codex-image-account",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_codex_image",
            "output": [{
                "type": "image_generation_call",
                "id": "ig_codex_image",
                "result": "bW9jay1wbmc="
            }],
            "usage": {"input_tokens": 11, "output_tokens": 17, "total_tokens": 28}
        })))
        .expect(1)
        .mount(&upstream)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("codex-images.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let tenant = "native-codex-image";
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: "native Codex image".into(),
                driver: crate::api::proxy::codex_transport::DRIVER.into(),
                config: json!({
                    "base_url": crate::api::proxy::codex_transport::BASE_URL,
                    "network_scope": "public",
                    "reservation_token_bounds": {"gpt-5.6-sol": 128000},
                    "image_main_model": "gpt-5.6-sol"
                }),
                credential: UpstreamCredential::OAuth {
                    access_token: "codex-image-access".into(),
                    refresh_token: Some("codex-image-refresh".into()),
                    expires_at: Some(unix_millis() + 60_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: Some(json!({
                        "schema": "openai-codex-oauth-v1",
                        "account_id": "codex-image-account"
                    })),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.into(),
            public_model: "codex-image".into(),
            upstream_account_id: account.id,
            upstream_model: "gpt-image-2".into(),
            protocol: "generation".into(),
            priority: 0,
        })
        .await
        .unwrap();
    state
        .db
        .upsert_generation_price("codex-image", "USD", "image", Decimal::new(4, 2))
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "codex-image-user".into(),
                alias: "codex-image-user".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let payload = json!({
        "model": "codex-image",
        "prompt": "draw a fox",
        "n": 1,
        "size": "1024x1024"
    });
    let response = crate::api::proxy::codex_transport::with_test_endpoint(
        upstream.uri(),
        router_for_role(state.clone(), RuntimeRole::Gateway).oneshot(
            Request::post("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
                .header("idempotency-key", "native-codex-image")
                .body(Body::from(serde_json::to_vec(&payload).unwrap()))
                .unwrap(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let request_id = response
        .headers()
        .get("x-mtc-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(Uuid::parse_str(&request_id).is_ok());
    let response = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&response).unwrap()["data"][0]["b64_json"],
        "bW9jay1wbmc="
    );
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        1,
        "the owned worker must retain its test endpoint"
    );
    let forwarded: Value = requests[0].body_json().unwrap();
    assert_eq!(forwarded["model"], "gpt-5.6-sol");
    assert_eq!(forwarded["stream"], false);
    assert_eq!(forwarded["store"], false);
    assert_eq!(forwarded["tools"][0]["type"], "image_generation");
    assert_eq!(forwarded["tools"][0]["model"], "gpt-image-2");
    tokio::time::timeout(Duration::from_secs(5), state.drain_proxy_tasks())
        .await
        .unwrap();
    let records = state.db.list_requests(issued.key_id, 10).await.unwrap();
    assert_eq!(
        records.len(),
        1,
        "one media request must not create an early duplicate"
    );
    assert_eq!(records[0].request_id.to_string(), request_id);
}

#[tokio::test]
async fn synchronous_image_rejects_streaming_before_claim_and_forwards_json_parameters() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "created":1,"data":[{"b64_json":"bW9jay1wbmc="}]
        })))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    let mut payload = request_json();
    let idempotency = "openai-parameter-forwarding";
    payload["stream"] = json!(true);
    let rejected = post_openai_image_json(
        &fixture.state,
        &fixture.credential,
        idempotency,
        payload.clone(),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    let error = to_bytes(rejected.into_body(), 4096).await.unwrap();
    assert!(String::from_utf8_lossy(&error).contains("stream"));
    assert!(upstream.received_requests().await.unwrap().is_empty());
    assert!(
        !fixture
            .state
            .db
            .has_synchronous_image_idempotency(fixture.key_id, idempotency)
            .await
            .unwrap()
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let reservations: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE key_id = $1")
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(reservations, 0);

    payload["stream"] = json!(false);
    payload["quality"] = json!("high");
    payload["background"] = json!("transparent");
    payload["output_format"] = json!("png");
    payload["user"] = json!("fixture-user");
    let response = post_openai_image_json(
        &fixture.state,
        &fixture.credential,
        idempotency,
        payload.clone(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let requests = upstream.received_requests().await.unwrap();
    let forwarded: Value = requests[0].body_json().unwrap();
    for field in ["stream", "quality", "background", "output_format", "user"] {
        assert_eq!(forwarded[field], payload[field]);
    }
}

async fn post(state: AppState, credential: &str, idempotency: &str) -> Response {
    post_openai_image_json(&state, credential, idempotency, request_json()).await
}

fn component(plan: &Value, observation: &Value) -> Vec<u8> {
    let plan = plan.to_string();
    let observation = observation.to_string();
    let escape = |value: &str| {
        value
            .bytes()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let output = |offset, len| {
        format!(
            "i32.const 32 i32.const 0 i32.store i32.const 36 i32.const {offset} i32.store i32.const 40 i32.const {len} i32.store i32.const 32"
        )
    };
    let source = format!(
        r#"(module
      (memory (export "memory") 2)
      (global $heap (mut i32) (i32.const 8192))
      (func (export "cabi_realloc") (param i32 i32 i32 i32) (result i32)
        (local $result i32) global.get $heap local.set $result
        global.get $heap local.get 3 i32.add global.set $heap local.get $result)
      (data (i32.const 1024) "{}") (data (i32.const 4096) "{}")
      (func (export "memeloop:token-center/group-routing-v1@0.2.0#plan") (param i32 i32) (result i32) {})
      (func (export "memeloop:token-center/group-routing-v1@0.2.0#observe") (param i32 i32) (result i32) {})
    )"#,
        escape(&plan),
        escape(&observation),
        output(1024, plan.len()),
        output(4096, observation.len())
    );
    let mut module = wat::parse_str(source).unwrap();
    let mut resolve = Resolve::default();
    let (package, _) = resolve.push_path("wit/token-center.wit").unwrap();
    let world = resolve
        .select_world(&[package], Some("group-routing-plugin"))
        .unwrap();
    embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8).unwrap();
    ComponentEncoder::default()
        .module(&module)
        .unwrap()
        .validate(true)
        .encode()
        .unwrap()
}

async fn fixture(upstream: &MockServer) -> Fixture {
    fixture_with_archive(upstream, crate::config::ArchiveBackend::Memory).await
}

async fn fixture_with_archive(
    upstream: &MockServer,
    archive_backend: crate::config::ArchiveBackend,
) -> Fixture {
    fixture_with_uri(&upstream.uri(), archive_backend).await
}

async fn fixture_with_uri(
    upstream_uri: &str,
    archive_backend: crate::config::ArchiveBackend,
) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("images.db").display()
    );
    let mut config = Config::for_test(database_url.clone());
    config.archive_backend = archive_backend;
    config.archive_path = Some(directory.path().join("archive").display().to_string());
    let mut state = AppState::initialize(config).await.unwrap();
    let tenant_external = "synchronous-strategy";
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant_external.into(),
                name: "image mock".into(),
                driver: "http-json".into(),
                config: json!({"base_url":format!("{upstream_uri}/v1"),"network_scope":"private"}),
                credential: UpstreamCredential::ApiKey {
                    value: "image-fixture-secret".into(),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant_external.into(),
            public_model: "image-replay-model".into(),
            upstream_account_id: account.id,
            upstream_model: "image-mock".into(),
            protocol: "generation".into(),
            priority: 0,
        })
        .await
        .unwrap();
    state
        .db
        .upsert_generation_price("image-replay-model", "USD", "image", Decimal::new(3, 1))
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant_external.into(),
                principal_external_id: "image-user".into(),
                alias: "image-test".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let group = state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external.into(),
                name: "image routing".into(),
            },
        )
        .await
        .unwrap();
    let group = state
        .db
        .replace_group_members(
            GroupKind::Provider,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: tenant_external.into(),
                member_ids: vec![account.id],
                expected_updated_at: group.updated_at,
            },
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
        .bind(group.tenant_id.to_string())
        .bind(route.id.to_string())
        .bind(group.id.to_string())
        .execute(&pool).await.unwrap();
    pool.close().await;
    state
        .db
        .update_group_routing_strategy(
            GroupKind::Provider,
            group.id,
            UpdateGroupRoutingStrategyInput {
                tenant_external_id: tenant_external.into(),
                expected_updated_at: group.updated_at,
                expected_strategy_version: group.strategy_version,
                routing_strategy: Some(GroupRoutingStrategy {
                    plugin_id: "image-routing".into(),
                    config: json!({}),
                }),
                routing_priority: 0,
            },
        )
        .await
        .unwrap();
    let directive = |cooldown| {
        json!({"tenant_id":group.tenant_id.to_string(),"route_id":route.id.to_string(),"account_id":account.id.to_string(),"generation":1,
        "allow_transient_probe":false,"cooldown_ms":cooldown,"recovery_wait_ms":0,"recheck_ms":100,"stickiness":false})
    };
    let root = directory.path().join("plugins");
    let package = root.join("image-routing");
    fs::create_dir_all(&package).unwrap();
    fs::write(package.join("plugin.json"),serde_json::to_vec(&json!({"id":"image-routing","version":"1.0.0","wit_version":"0.2.0","wasm":"plugin.wasm","capabilities":[],
        "contributions":{"group_routing":{"version":"group-routing-v1","schema":{"type":"object","additionalProperties":false,"properties":{"tag":{"type":"string","maxLength":32}}},"default":{}}}})).unwrap()).unwrap();
    fs::write(
        package.join("plugin.wasm"),
        component(&json!({"candidates":[directive(0)]}), &directive(12345)),
    )
    .unwrap();
    state.plugins = PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
    Fixture {
        state,
        credential: issued.key,
        key_id: issued.key_id,
        tenant: group.tenant_id,
        account: account.id,
        database_url,
        _directory: directory,
    }
}

#[tokio::test]
async fn image_group_hard_quota_never_sends() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    fixture
        .state
        .db
        .record_upstream_account_failure(
            fixture.account,
            1,
            UpstreamFailureKind::RateLimitedUntil {
                until: unix_millis() + 60_000,
                exhausted: true,
            },
        )
        .await
        .unwrap();
    let response = post(fixture.state.clone(), &fixture.credential, "hard-image").await;
    let _ = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);
    let health = fixture
        .state
        .db
        .group_routing_health(fixture.tenant, fixture.account, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(health.last_failure_kind, "quota_exhausted");
    assert_eq!(health.probe_lease_until, 0);
}

#[tokio::test]
async fn image_parse_or_settlement_failure_never_resubmits_after_expiry() {
    verify_fenced_submission(
        ResponseTemplate::new(200).set_body_raw("invalid JSON", "application/json"),
        false,
    )
    .await;
    verify_fenced_submission(
        ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"b64_json": "bW9jay1wbmc="}]
        })),
        true,
    )
    .await;
}

async fn verify_fenced_submission(response: ResponseTemplate, fail_settlement: bool) {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(response)
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    if fail_settlement {
        sqlx::query("CREATE TRIGGER reject_image_settlement BEFORE UPDATE OF status ON synchronous_image_idempotency WHEN NEW.status = 'completed' BEGIN SELECT RAISE(FAIL, 'settlement unavailable'); END")
            .execute(&pool).await.unwrap();
    }
    let response = post(fixture.state.clone(), &fixture.credential, "invalid-image").await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "image_submission_uncertain");
    assert_eq!(body["error"]["retryable"], false);
    assert_eq!(body["error"]["reconciliation_available"], true);
    fixture.state.routing_persistence.drain_for_test().await;
    let health = fixture
        .state
        .db
        .group_routing_health(fixture.tenant, fixture.account, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(health.consecutive_failures, 0);
    assert!(health.last_failure_kind.is_empty());
    sqlx::query("UPDATE synchronous_image_idempotency SET lease_expires_at = 0 WHERE key_id = $1")
        .bind(fixture.key_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let reservation=sqlx::query("SELECT r.status, q.submission_started_at, q.routing_snapshot FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.key_id = $1").bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(reservation.get::<String, _>("status"), "reserved");
    assert!(
        reservation
            .get::<Option<i64>, _>("submission_started_at")
            .is_some()
    );
    assert!(
        reservation
            .get::<Option<String>, _>("routing_snapshot")
            .is_some()
    );
    pool.close().await;
    let repeated = post(fixture.state.clone(), &fixture.credential, "invalid-image").await;
    assert_eq!(repeated.status(), StatusCode::CONFLICT);
    let replay: Value =
        serde_json::from_slice(&to_bytes(repeated.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert!(
        replay["error"]["reconciliation_available"].is_null(),
        "read-only replay must not claim publication readiness"
    );
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn image_claim_expired_before_send_can_be_taken_over_once() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"created":1,"data":[{"b64_json":"bW9jay1wbmc="}]})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    let idempotency = GenerationJobIdempotency {
        key: "before-send".into(),
        request_hash: crate::generation::generation_request_hash(
            "image-replay-model",
            &request_json(),
        ),
    };
    assert!(matches!(
        fixture
            .state
            .db
            .claim_synchronous_image_idempotency(fixture.key_id, &idempotency, Uuid::now_v7())
            .await
            .unwrap(),
        SynchronousImageIdempotencyClaim::Claimed
    ));
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE synchronous_image_idempotency SET lease_expires_at = 0 WHERE key_id = $1")
        .bind(fixture.key_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let response = post(fixture.state.clone(), &fixture.credential, "before-send").await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn cancelling_after_image_send_keeps_owner_and_durable_no_replay_fence() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let (received_tx, received_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let upstream = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            let mut chunk = [0; 4096];
            let read = socket.read(&mut chunk).await.unwrap();
            assert!(read > 0);
            request.extend_from_slice(&chunk[..read]);
            if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..end]);
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                if request.len() >= end + 4 + length {
                    break;
                }
            }
        }
        received_tx.send(()).unwrap();
        release_rx.await.unwrap();
        let body = br#"{"created":1,"data":[{"b64_json":"bW9jay1wbmc="}]}"#;
        socket.write_all(format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        ).as_bytes()).await.unwrap();
        socket.write_all(body).await.unwrap();
        socket.shutdown().await.unwrap();
        listener
    });
    let fixture = fixture_with_uri(&uri, crate::config::ArchiveBackend::Memory).await;
    let permits_before = fixture.state.image_response_permits.available_permits();
    let state = fixture.state.clone();
    let credential = fixture.credential.clone();
    let task = tokio::spawn(async move { post(state, &credential, "cancel-after-send").await });
    tokio::time::timeout(Duration::from_secs(10), received_rx)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        fixture.state.image_response_permits.available_permits(),
        permits_before - 1
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE synchronous_image_idempotency SET lease_expires_at = 0 WHERE key_id = $1")
        .bind(fixture.key_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let status: String = sqlx::query_scalar("SELECT r.status FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.key_id = $1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "reserved");
    let repeated = post(
        fixture.state.clone(),
        &fixture.credential,
        "cancel-after-send",
    )
    .await;
    assert_eq!(repeated.status(), StatusCode::CONFLICT);
    drop(repeated);
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status: String = sqlx::query_scalar(
                "SELECT status FROM synchronous_image_idempotency WHERE key_id = $1",
            )
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            if status == "completed"
                && fixture.state.image_response_permits.available_permits() == permits_before
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the original owner settles and releases its resources");
    pool.close().await;
    let replay = post(
        fixture.state.clone(),
        &fixture.credential,
        "cancel-after-send",
    )
    .await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    let body = to_bytes(replay.into_body(), 4096).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "image_result_not_retained");
    let listener = upstream.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "replaying the key must not resubmit the paid operation"
    );
}

#[tokio::test]
async fn durable_media_restore_pins_config_and_code_and_never_refreshes_deadline() {
    use crate::generation::group_routing::{prepare_route, snapshot};
    use crate::group_routing::durable::{deadline, restore_selected};
    use crate::plugin::routing::GroupRoutingOutcome;
    let upstream = MockServer::start().await;
    let mut fixture = fixture(&upstream).await;
    let key = fixture
        .state
        .db
        .authenticate_key(
            &fixture.credential,
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let route = prepare_route(
        &mut fixture.state,
        &key,
        "image-replay-model",
        None,
        request_id,
        request_id,
    )
    .await
    .unwrap();
    let persisted = snapshot(&fixture.state)
        .unwrap()
        .expect("group inclusion must create a durable strategy snapshot");
    assert_eq!(persisted["policies"].as_array().unwrap().len(), 1);
    assert_eq!(persisted["policies"][0]["config"], json!({}));
    let original_directive = persisted["policies"][0]["directive"].clone();

    // A later group update must not retroactively become this job's config.
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE provider_groups SET routing_strategy = $1, strategy_version = strategy_version + 1 WHERE tenant_id = $2")
        .bind(json!({"plugin_id":"image-routing","config":{"tag":"new"}}).to_string())
        .bind(fixture.tenant.to_string()).execute(&pool).await.unwrap();
    pool.close().await;

    // Change the actual component bytes and reload a separate runtime, keeping
    // the original runtime alive like a retained historical application pin.
    let root = fixture._directory.path().join("plugins");
    let mut replacement = original_directive.clone();
    replacement["cooldown_ms"] = json!(24680);
    fs::write(
        root.join("image-routing/plugin.wasm"),
        component(&json!({"candidates":[replacement.clone()]}), &replacement),
    )
    .unwrap();
    let mut current = fixture.state.clone();
    current.plugins = PluginRuntime::load(root.to_str(), current.db.clone()).unwrap();
    prepare_route(
        &mut current,
        &key,
        "image-replay-model",
        None,
        request_id,
        request_id,
    )
    .await
    .unwrap();
    let new_plan = snapshot(&current).unwrap().unwrap();
    assert_eq!(new_plan["policies"][0]["config"], json!({"tag":"new"}));
    assert_eq!(new_plan["policies"][0]["directive"]["cooldown_ms"], 24680);

    let restored = restore_selected(
        &fixture.state,
        Some(&persisted),
        fixture.tenant,
        Some(route.route_id),
        fixture.account,
        request_id,
    )
    .await
    .unwrap();
    let retained = snapshot(&restored).unwrap().unwrap();
    assert_eq!(retained["policies"][0]["config"], json!({}));
    assert_eq!(retained["policies"][0]["directive"], original_directive);
    let observed = crate::group_routing::observe(
        &restored,
        request_id,
        route.route_id,
        fixture.account,
        route.credential_generation,
        GroupRoutingOutcome::TransientFailure,
    )
    .await
    .unwrap();
    assert_eq!(
        observed.cooldown_ms, 12345,
        "real old Wasm observe must remain pinned"
    );

    let fallback = restore_selected(
        &current,
        Some(&persisted),
        fixture.tenant,
        Some(route.route_id),
        fixture.account,
        request_id,
    )
    .await
    .unwrap();
    assert!(
        snapshot(&fallback).unwrap().unwrap()["policies"]
            .as_array()
            .unwrap()
            .is_empty(),
        "different component fingerprint must not substitute replacement code"
    );
    assert!(
        crate::group_routing::observe(
            &fallback,
            request_id,
            route.route_id,
            fixture.account,
            route.credential_generation,
            GroupRoutingOutcome::TransientFailure
        )
        .await
        .is_none()
    );
    assert!(
        restore_selected(
            &fixture.state,
            Some(&persisted),
            Uuid::now_v7(),
            Some(route.route_id),
            fixture.account,
            request_id
        )
        .await
        .is_err()
    );

    // Use a definitely expired persisted wall-clock budget rather than sleeps
    // or a fresh Tokio deadline; every worker restore must keep it expired.
    let mut expired = persisted.clone();
    expired["deadline_at"] = json!(unix_millis() - 100);
    expired["started_at"] = json!(unix_millis() - 1100);
    for _ in 0..2 {
        let restored = restore_selected(
            &fixture.state,
            Some(&expired),
            fixture.tenant,
            Some(route.route_id),
            fixture.account,
            request_id,
        )
        .await
        .unwrap();
        assert!(deadline(&restored).unwrap() <= tokio::time::Instant::now());
    }
    assert!(upstream.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn explicit_image_auth_rejection_settles_zero_and_never_replays() {
    for status in [401, 403] {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/images/generations"))
            // Malformed body does not erase the definite rejection in headers.
            .respond_with(
                ResponseTemplate::new(status).set_body_raw("invalid JSON", "application/json"),
            )
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = fixture(&upstream).await;
        let response = post(
            fixture.state.clone(),
            &fixture.credential,
            "definite-auth-rejection",
        )
        .await;
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(
            to_bytes(response.into_body(), 64 * 1024).await.unwrap(),
            "invalid JSON"
        );
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let row = sqlx::query("SELECT r.status, r.actual_micros, q.cost_micros, q.submission_uncertain_at, i.status AS idempotency_status FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id JOIN synchronous_image_idempotency i ON i.request_id = q.id WHERE q.key_id = $1")
            .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("status"), "settled");
        assert_eq!(row.get::<i64, _>("actual_micros"), 0);
        assert_eq!(row.get::<i64, _>("cost_micros"), 0);
        assert_eq!(row.get::<String, _>("idempotency_status"), "failed");
        assert!(
            row.get::<Option<i64>, _>("submission_uncertain_at")
                .is_none()
        );
        pool.close().await;
        let health = fixture
            .state
            .db
            .group_routing_health(fixture.tenant, fixture.account, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(health.consecutive_failures, 0);
        assert!(health.last_failure_kind.is_empty());
        let replay = post(
            fixture.state.clone(),
            &fixture.credential,
            "definite-auth-rejection",
        )
        .await;
        assert_eq!(replay.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn synchronous_image_rejection_returns_original_response_without_raw_capture() {
    let upstream = MockServer::start().await;
    let raw = br#"{"error":{"authorization":"Bearer fixture-rejection-secret","message":"provider explanation fixture-rejection-secret"}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_raw(raw.as_slice(), "application/json")
                .insert_header("retry-after", "5")
                .insert_header("set-cookie", "supplier_cookie=private")
                .insert_header("www-authenticate", "Bearer realm=supplier")
                .insert_header("connection", "content-language")
                .insert_header("content-language", "en"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture_with_archive(&upstream, crate::config::ArchiveBackend::Filesystem).await;
    let response = post(
        fixture.state.clone(),
        &fixture.credential,
        "private-image-rejection",
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(response.headers()[header::RETRY_AFTER], "5");
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    for name in [
        header::SET_COOKIE,
        header::WWW_AUTHENTICATE,
        header::CONNECTION,
        header::CONTENT_LANGUAGE,
    ] {
        assert!(!response.headers().contains_key(name));
    }
    let request_id =
        Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(body.as_ref(), raw);

    fixture.state.persistence.drain_for_test().await;
    for side in ["request", "response"] {
        assert!(
            fixture
                .state
                .archive
                .raw_capture_reference(fixture.tenant, request_id, side)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !fixture
                .state
                .archive
                .raw_capture_failed(fixture.tenant, request_id, side)
                .await
                .unwrap()
        );
    }
    let digest = blake3::hash(raw).to_hex().to_string();
    let cas_prefix = fixture._directory.path().join("archive").join(format!(
        "tenants/{}/cas/v1/blake3/{}",
        fixture.tenant,
        &digest[..2]
    ));
    match fs::read_dir(cas_prefix) {
        Ok(entries) => assert!(entries.into_iter().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(digest.as_str())
        })),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let tasks: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1)
              + (SELECT COUNT(*) FROM archive_staging_attempts WHERE owner_id = $1)",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(tasks, 0);
    upstream.verify().await;
}

#[tokio::test]
async fn synchronous_image_rejection_keeps_the_winning_failure_and_request_identity() {
    for status in [StatusCode::BAD_REQUEST, StatusCode::SERVICE_UNAVAILABLE] {
        verify_image_rejection_winner(status).await;
    }
}

async fn verify_image_rejection_winner(status: StatusCode) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let (winner_tx, winner_rx) = tokio::sync::oneshot::channel();
    let fixture = fixture_with_uri(&uri, crate::config::ArchiveBackend::Memory).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let key_id = fixture.key_id;
    let winner_id = Uuid::now_v7();
    let upstream = tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/v1/images/generations",
            axum::routing::post(move |_body: Bytes| {
                let pool = pool.clone();
                async move {
                    // Model a different owner publishing a definitive failure
                    // while this attempt's upstream POST is in flight.
                    let rows = sqlx::query(
                        "UPDATE synchronous_image_idempotency
                         SET request_id = $1, status = 'failed', error_code = 'winner_rejected'
                         WHERE key_id = $2 AND idempotency_key = 'concurrent-image-failure'
                           AND status = 'pending'",
                    )
                    .bind(winner_id.to_string())
                    .bind(key_id.to_string())
                    .execute(&pool)
                    .await
                    .unwrap();
                    assert_eq!(rows.rows_affected(), 1);
                    (status, [(header::RETRY_AFTER, "9")], "losing supplier body")
                }
            }),
        );
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = winner_rx.await;
            })
            .await
            .unwrap();
    });
    let response = post(
        fixture.state.clone(),
        &fixture.credential,
        "concurrent-image-failure",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(
        response.headers()[REQUEST_ID_HEADER].to_str().unwrap(),
        winner_id.to_string()
    );
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "winner_rejected");
    assert!(!body.to_string().contains("losing supplier body"));

    let replay = post(
        fixture.state.clone(),
        &fixture.credential,
        "concurrent-image-failure",
    )
    .await;
    assert_eq!(replay.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        replay.headers()[REQUEST_ID_HEADER].to_str().unwrap(),
        winner_id.to_string()
    );
    drop(replay);
    winner_tx.send(()).unwrap();
    upstream.await.unwrap();
}

#[tokio::test]
async fn synchronous_image_uncertain_http_preserves_body_without_retry_permission() {
    for status in [408, 425, 429, 503] {
        verify_uncertain_image_http(status).await;
    }
}

async fn verify_uncertain_image_http(status: u16) {
    let upstream = MockServer::start().await;
    // This valid quota envelope exercises the classifier's consumed prefix.
    let body = br#"{"error":{"type":"usage_limit_reached","message":"original upstream error"}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(
            ResponseTemplate::new(status)
                .set_body_raw(body.as_slice(), "application/json")
                .insert_header("x-should-retry", "true")
                .insert_header("retry-after-ms", "5000")
                .insert_header("retry-after", "5"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    let response = post(fixture.state.clone(), &fixture.credential, "raw-uncertain").await;
    assert_eq!(response.status().as_u16(), status);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let request_id = response.headers()[REQUEST_ID_HEADER].clone();
    for name in ["retry-after", "retry-after-ms", "x-should-retry"] {
        assert!(!response.headers().contains_key(name), "{status}: {name}");
    }
    let response_bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(response_bytes.as_ref(), body);

    let replay = post(fixture.state.clone(), &fixture.credential, "raw-uncertain").await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert_eq!(replay.headers()[REQUEST_ID_HEADER], request_id);
    let replay = to_bytes(replay.into_body(), 64 * 1024).await.unwrap();
    let replay: Value = serde_json::from_slice(&replay).unwrap();
    assert_eq!(replay["error"]["code"], "image_submission_uncertain");
    assert_eq!(replay["error"]["retryable"], false);
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let reservation: String = sqlx::query_scalar(
        "SELECT r.status FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.key_id = $1",
    )
    .bind(fixture.key_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(reservation, "reserved");
    upstream.verify().await;
}

#[tokio::test]
async fn truncated_successful_image_body_keeps_reservation_and_never_replays() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let upstream = MockServer::start().await;
    let fixture = fixture(&upstream).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 8192];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n{").await.unwrap();
        socket.shutdown().await.unwrap();
        listener
    });
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
        .bind(
            json!({"base_url":format!("http://{address}/v1"),"network_scope":"private"})
                .to_string(),
        )
        .bind(fixture.account.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let response = post(
        fixture.state.clone(),
        &fixture.credential,
        "truncated-image",
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let listener = server.await.unwrap();
    let status: String = sqlx::query_scalar("SELECT r.status FROM usage_reservations r JOIN request_records q ON q.reservation_id = r.id WHERE q.key_id = $1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "reserved");
    pool.close().await;
    let replay = post(
        fixture.state.clone(),
        &fixture.credential,
        "truncated-image",
    )
    .await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "same-key replay must not establish another upstream connection"
    );
    let body = to_bytes(replay.into_body(), 64 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "image_submission_uncertain");
}

#[tokio::test]
async fn lost_image_commit_ack_delivers_live_bytes_once_and_keeps_only_metadata() {
    use super::super::synchronous_image::LOSE_IMAGE_COMMIT_ACK;

    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer image-fixture-secret",
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"created":1,"data":[{"b64_json":"bW9jay1wbmc="}]})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = fixture_with_archive(&upstream, crate::config::ArchiveBackend::Filesystem).await;
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.credential).parse().unwrap(),
    );
    headers.insert(
        "idempotency-key",
        HeaderValue::from_static("filesystem-image"),
    );
    // Exercise the live owner in this task so the ACK fault is isolated from
    // other requests. The first transaction really commits before the fault.
    let response = LOSE_IMAGE_COMMIT_ACK
        .scope(std::cell::Cell::new(false), async {
            let response =
                proxy_openai_image_generation(fixture.state.clone(), headers, request_json())
                    .await
                    .unwrap();
            assert!(LOSE_IMAGE_COMMIT_ACK.with(std::cell::Cell::get));
            response
        })
        .await;
    let request_id = response.headers()[REQUEST_ID_HEADER].clone();
    let status = response.status();
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"created":1,"data":[{"b64_json":"bW9jay1wbmc="}]})
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let row = sqlx::query("SELECT q.request_object, q.response_object, q.submission_started_at, r.status, r.actual_micros FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.key_id = $1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    let locator = row.get::<String, _>("request_object");
    assert!(locator.starts_with("metadata-only-json:"));
    assert!(
        row.get::<String, _>("response_object")
            .starts_with("metadata-only-json:")
    );
    assert!(row.get::<Option<i64>, _>("submission_started_at").is_some());
    assert_eq!(row.get::<String, _>("status"), "settled");
    assert_eq!(row.get::<i64, _>("actual_micros"), 300_000);
    let replay = post(
        fixture.state.clone(),
        &fixture.credential,
        "filesystem-image",
    )
    .await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    assert_eq!(replay.headers()[REQUEST_ID_HEADER], request_id);
    let replay_body = to_bytes(replay.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&replay_body).unwrap()["error"]["code"],
        "image_result_not_retained"
    );
    let sent = upstream.received_requests().await.unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0]
            .headers
            .get_all(header::AUTHORIZATION)
            .iter()
            .count(),
        1,
        "credential revalidation must not append a duplicate authorization header"
    );
    pool.close().await;
}

#[tokio::test]
async fn rejected_image_arm_cas_never_sends_and_settles_zero_without_uncertainty() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    let fixture = fixture(&upstream).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("CREATE TRIGGER reject_image_arm BEFORE UPDATE OF submission_started_at ON request_records WHEN NEW.submission_started_at IS NOT NULL BEGIN SELECT RAISE(IGNORE); END")
        .execute(&pool).await.unwrap();
    let response = post(
        fixture.state.clone(),
        &fixture.credential,
        "arm-cas-rejected",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_ne!(body["error"]["code"], "image_submission_uncertain");
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let row = sqlx::query("SELECT r.status, r.actual_micros, q.submission_started_at, q.submission_uncertain_at FROM usage_reservations r JOIN request_records q ON q.reservation_id=r.id WHERE q.key_id=$1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(row.get::<String, _>("status"), "settled");
    assert_eq!(row.get::<i64, _>("actual_micros"), 0);
    assert!(row.get::<Option<i64>, _>("submission_started_at").is_none());
    assert!(
        row.get::<Option<i64>, _>("submission_uncertain_at")
            .is_none()
    );
    pool.close().await;
}

#[tokio::test]
async fn pending_image_arm_uses_durable_truth_and_preserves_unknown_query_failures() {
    use super::super::synchronous_image::recover_image_arm;
    for scenario in [
        "not_started",
        "committed_ack_lost",
        "query_failed",
        "query_failed_after_commit",
    ] {
        let upstream = MockServer::start().await;
        let fixture = fixture(&upstream).await;
        let key = fixture
            .state
            .db
            .authenticate_key(
                &fixture.credential,
                fixture.state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let price = fixture
            .state
            .db
            .generation_price("image-replay-model", &key.currency)
            .await
            .unwrap()
            .reservation_price()
            .unwrap();
        let request_id = Uuid::now_v7();
        let reservation = match fixture
            .state
            .db
            .start_synchronous_image_request(StartSynchronousImageRequest {
                routing_snapshot: None,
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 0,
                output_token_ceiling: 1,
                idempotency: None,
                protocol: "openai-image",
                model: "image-replay-model",
                request_object: "objects/blake3/test-arm-proof",
                upstream_account_id: Some(fixture.account),
                model_route_id: None,
            })
            .await
            .unwrap()
        {
            StartSynchronousImageResult::Started(value) => value,
            _ => panic!("fresh request"),
        };
        if matches!(scenario, "committed_ack_lost" | "query_failed_after_commit") {
            // Leave local state Pending, simulating loss of the successful
            // transaction acknowledgement after the durable marker committed.
            fixture
                .state
                .db
                .arm_synchronous_image_submission(fixture.key_id, None, request_id, reservation.id)
                .await
                .unwrap();
        }
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        if scenario.starts_with("query_failed") {
            sqlx::query("CREATE TRIGGER fail_arm_confirmation BEFORE UPDATE OF completed_at ON request_records BEGIN SELECT RAISE(FAIL, 'confirmation unavailable'); END")
                .execute(&pool).await.unwrap();
        }
        let context = SyncImageRequest {
            state: &fixture.state,
            reservation: &reservation,
            request_id,
            started: Instant::now(),
            billed_units: 1,
            expected_image_count: 1,
            key_id: fixture.key_id,
            idempotency: None,
            tenant_id: fixture.tenant,
        };
        let response = recover_image_arm(&context).await.unwrap();
        assert_eq!(
            response.status(),
            if scenario == "not_started" {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::CONFLICT
            }
        );
        let response: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap())
                .unwrap();
        if scenario.starts_with("query_failed") {
            assert_eq!(
                response["error"]["code"],
                "image_submission_state_unavailable"
            );
            assert_eq!(response["error"]["reconciliation_available"], false);
            assert_eq!(response["error"]["retryable"], false);
            assert!(
                fixture
                    .state
                    .db
                    .list_image_generation_quarantine("synchronous-strategy", 20, None)
                    .await
                    .unwrap()
                    .is_empty()
            );
        } else if scenario == "committed_ack_lost" {
            assert_eq!(response["error"]["code"], "image_submission_uncertain");
            assert_eq!(response["error"]["reconciliation_available"], true);
        }
        let status: String =
            sqlx::query_scalar("SELECT status FROM usage_reservations WHERE id=$1")
                .bind(reservation.id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            status,
            if scenario == "not_started" {
                "settled"
            } else {
                "reserved"
            }
        );
        if scenario.starts_with("query_failed") {
            // Restore storage, then run the real maintenance recovery. No new
            // submission, fake receipt or status-only rewrite is involved.
            sqlx::query("DROP TRIGGER fail_arm_confirmation")
                .execute(&pool)
                .await
                .unwrap();
            let stale = unix_millis() - 31 * 60 * 1000;
            let mut transaction = pool.begin().await.unwrap();
            sqlx::query("UPDATE request_records SET created_at=$1 WHERE id=$2")
                .bind(stale)
                .bind(request_id.to_string())
                .execute(&mut *transaction)
                .await
                .unwrap();
            // The locator's immutable timestamp is part of the settlement CAS.
            // Age both representations together when simulating old requests.
            sqlx::query("UPDATE request_record_locators SET created_at=$1 WHERE id=$2")
                .bind(stale)
                .bind(request_id.to_string())
                .execute(&mut *transaction)
                .await
                .unwrap();
            sqlx::query("UPDATE usage_reservations SET created_at=$1 WHERE id=$2")
                .bind(stale)
                .bind(reservation.id.to_string())
                .execute(&mut *transaction)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            let released = fixture
                .state
                .db
                .release_orphaned_reservations(20)
                .await
                .unwrap();
            assert_eq!(
                released,
                if scenario == "query_failed_after_commit" {
                    0
                } else {
                    1
                }
            );
            let row = sqlx::query("SELECT r.status, r.actual_micros, q.completed_at, q.submission_uncertain_at FROM usage_reservations r JOIN request_records q ON q.reservation_id=r.id WHERE q.id=$1")
                .bind(request_id.to_string()).fetch_one(&pool).await.unwrap();
            let listed = fixture
                .state
                .db
                .list_image_generation_quarantine("synchronous-strategy", 20, None)
                .await
                .unwrap();
            if scenario == "query_failed_after_commit" {
                assert_eq!(row.get::<String, _>("status"), "reserved");
                assert!(row.get::<Option<i64>, _>("completed_at").is_none());
                assert!(
                    row.get::<Option<i64>, _>("submission_uncertain_at")
                        .is_some()
                );
                assert_eq!(
                    listed.len(),
                    1,
                    "committed fence must become actionable after recovery"
                );
            } else {
                assert_eq!(row.get::<String, _>("status"), "settled");
                assert_eq!(row.get::<i64, _>("actual_micros"), 0);
                assert!(row.get::<Option<i64>, _>("completed_at").is_some());
                assert!(
                    row.get::<Option<i64>, _>("submission_uncertain_at")
                        .is_none()
                );
                assert!(
                    listed.is_empty(),
                    "proven unsent request is safely closed, not quarantined"
                );
            }
        }
        assert!(upstream.received_requests().await.unwrap().is_empty());
        pool.close().await;
    }
}

#[tokio::test]
async fn non_connect_image_send_timeout_keeps_health_unchanged_and_reservation_uncertain() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/images/generations"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .expect(1)
        .mount(&upstream)
        .await;
    let mut fixture = fixture(&upstream).await;
    let key = fixture
        .state
        .db
        .authenticate_key(
            &fixture.credential,
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let route = crate::generation::group_routing::prepare_route(
        &mut fixture.state,
        &key,
        "image-replay-model",
        None,
        request_id,
        request_id,
    )
    .await
    .unwrap();
    let snapshot = crate::generation::group_routing::snapshot(&fixture.state).unwrap();
    let price = fixture
        .state
        .db
        .generation_price("image-replay-model", &key.currency)
        .await
        .unwrap()
        .reservation_price()
        .unwrap();
    let placeholder = crate::api::generation::synchronous_image::image_metadata_locator(json!({
        "kind": "synchronous_image",
        "media_archived": false,
        "model": "image-replay-model",
        "expected_image_count": 1
    }))
    .unwrap();
    let reservation = match fixture
        .state
        .db
        .start_synchronous_image_request(StartSynchronousImageRequest {
            routing_snapshot: snapshot.as_ref(),
            request_id,
            key: &key,
            price: &price,
            input_token_ceiling: 0,
            output_token_ceiling: 1,
            idempotency: None,
            protocol: "openai-image",
            model: "image-replay-model",
            request_object: &placeholder,
            upstream_account_id: Some(route.account_id),
            model_route_id: Some(route.route_id),
        })
        .await
        .unwrap()
    {
        StartSynchronousImageResult::Started(value) => value,
        _ => panic!("fresh timeout request"),
    };
    let context = SyncImageRequest {
        state: &fixture.state,
        reservation: &reservation,
        request_id,
        started: Instant::now(),
        billed_units: 1,
        expected_image_count: 1,
        key_id: key.key_id,
        idempotency: None,
        tenant_id: key.tenant_id,
    };
    // Per-request timeout is intentional: network policy may construct a fresh
    // no-retry client, so changing AppState.http does not control its deadline.
    // Keep the durable metadata-only arm, health admission and the single POST.
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let request = route
        .credential
        .apply(
            client
                .post(format!("{}/v1/images/generations", upstream.uri()))
                .json(&request_json())
                .timeout(Duration::from_millis(100)),
            unix_millis(),
        )
        .unwrap();
    let response = execute_synchronous_image_request(
        &context,
        &route,
        SynchronousImageUpstreamRequest::Reqwest(request),
        ImageResponseFormat::OpenAi,
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    let health = fixture
        .state
        .db
        .group_routing_health(fixture.tenant, fixture.account, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(health.consecutive_failures, 0);
    assert!(health.last_failure_kind.is_empty());
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let row=sqlx::query("SELECT r.status, q.submission_started_at, q.submission_uncertain_at, q.completed_at FROM usage_reservations r JOIN request_records q ON q.reservation_id=r.id WHERE q.key_id=$1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(row.get::<String, _>("status"), "reserved");
    assert!(row.get::<Option<i64>, _>("submission_started_at").is_some());
    assert!(
        row.get::<Option<i64>, _>("submission_uncertain_at")
            .is_some()
    );
    assert!(row.get::<Option<i64>, _>("completed_at").is_none());
    pool.close().await;
}
