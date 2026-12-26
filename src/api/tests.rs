use std::{convert::Infallible, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use tower::ServiceExt;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use super::*;
use crate::config::{ArchiveBackend, Config};

mod metered_cursor;
mod optional_limits;
mod request_event_stream;

pub(super) async fn test_state() -> (AppState, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("roles.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    (state, directory)
}

fn json_post(path: &str) -> Request<Body> {
    Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{}"))
        .unwrap()
}

#[tokio::test]
async fn generic_declared_identity_reauthorization_start_preserves_client_and_account() {
    use crate::provider::{
        AuthorizationCodeContribution, OAuthAdapterContribution, OAuthFlowKind,
        OAuthIdentityContribution, OAuthPublicClient,
    };
    let (mut state, _directory) = test_state().await;
    let upstream = MockServer::start().await;
    let public_client = OAuthPublicClient {
        client_id: "fixture-public-client".into(),
        redirect_uri: "https://provider.example/callback".into(),
        scopes: vec!["profile".into()],
    };
    let adapter = OAuthAdapterContribution {
        api_version: "oauth-adapter-v1".into(),
        flow_kind: OAuthFlowKind::AuthorizationCodePkce,
        login_url: "https://provider.example/authorize".into(),
        poll_url: "https://provider.example/token".into(),
        refresh_url: "https://provider.example/token".into(),
        response_mode: None,
        identity: Some(OAuthIdentityContribution {
            url: "https://provider.example/profile".into(),
            id_pointer: "/account/id".into(),
            headers: Default::default(),
        }),
        authorization_code: Some(AuthorizationCodeContribution {
            client_default: Some(public_client),
            ..Default::default()
        }),
    };
    let client =
        crate::oauth::authorization_code::default_client("fixture-generic", &adapter).unwrap();
    let credential = crate::provider::UpstreamCredential::OAuth {
        access_token: "fixture-access".into(),
        refresh_token: Some("fixture-refresh".into()),
        expires_at: Some(crate::db::unix_millis() + 3_600_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        proxy_url: None,
        proxy_network_scope: None,
        adapter_state: Some(json!({"authorization_code":{
            "adapter":adapter,"client_id":client.client_id,"client_secret":null,"refresh_url":adapter.refresh_url,
            "network_scope":"public","login_client":client,"provider_identity":{"url":"https://provider.example/profile","id":"fixture-account"}
        }})),
    };
    let mut provider = state.providers.get("http-json").unwrap().clone();
    provider.id = "fixture-generic".into();
    provider.oauth_adapter = Some(adapter);
    state.providers.extend([provider]).unwrap();
    let config = json!({"base_url":upstream.uri(),"network_scope":"public"});
    let mut account = state
        .db
        .create_upstream_account(
            crate::db::CreateUpstreamAccountInput {
                tenant_external_id: "default".into(),
                name: "fixture-account".into(),
                driver: "fixture-generic".into(),
                config: config.clone(),
                credential: credential.clone(),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some(crate::oauth::authorization_code::FLOW.into()),
                oauth_refresh_url: Some("https://provider.example/token".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    account
        .attach_proxy_metadata(&credential, state.config.key_pepper.as_bytes())
        .unwrap();
    assert!(account.can_reauthorize);
    let application = router_for_role(state.clone(), RuntimeRole::Control);
    let listed = application
        .clone()
        .oneshot(
            Request::get("/internal/v1/upstreams?tenant_external_id=default")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Vec<Value> = serde_json::from_slice(
        &axum::body::to_bytes(listed.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let listed = listed
        .iter()
        .find(|row| row["id"] == json!(account.id))
        .unwrap();
    assert_eq!(listed["can_bind_transport_group"], true);
    let body = json!({"account_name":account.name,"upstream_account_id":account.id,"provider_driver":"fixture-generic","provider_config":config});
    let response = application
        .clone()
        .oneshot(
            Request::post("/internal/v1/oauth/authorization-code/start")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let started: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        started["login_url"]
            .as_str()
            .unwrap()
            .contains("client_id=fixture-public-client")
    );
    let mut invalid = body;
    invalid["client"] = json!({"client_id":"different-client","redirect_uri":"https://provider.example/callback","scopes":["profile"]});
    let response = application
        .oneshot(
            Request::post("/internal/v1/oauth/authorization-code/start")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::from(invalid.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let (preserved, _, _, _) = state
        .db
        .upstream_account_with_current_credential(account.id, state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    assert_eq!(
        preserved.credential_generation,
        account.credential_generation
    );
}

fn file_count(root: &std::path::Path) -> usize {
    std::fs::read_dir(root)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| {
                    if entry.path().is_dir() {
                        file_count(&entry.path())
                    } else {
                        1
                    }
                })
                .sum()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn responses_websocket_probe_authenticates_then_returns_upgrade_required() {
    let (state, _directory) = test_state().await;
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "responses-websocket-negotiation".to_owned(),
                principal_external_id: "codex-client".to_owned(),
                alias: "responses-websocket-negotiation".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let application = router_for_role(state, RuntimeRole::Gateway);
    let websocket_probe = |authorization: Option<&str>| {
        let mut request = Request::get("/v1/responses")
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
        if let Some(authorization) = authorization {
            request = request.header(header::AUTHORIZATION, authorization);
        }
        request.body(Body::empty()).unwrap()
    };

    let unauthenticated = application
        .clone()
        .oneshot(websocket_probe(None))
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

    let authorization = format!("Bearer {}", issued.key);
    let response = application
        .oneshot(websocket_probe(Some(&authorization)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(
        response.headers().get(header::UPGRADE),
        Some(&HeaderValue::from_static("websocket"))
    );
    assert_eq!(
        response.headers().get(header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store"))
    );
    assert_eq!(
        response.headers().get("x-mtc-api-version"),
        Some(&HeaderValue::from_static("v1"))
    );
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["code"], "websocket_upgrade_required");
}

struct GenerationApiFixture {
    state: AppState,
    database_url: String,
    archive_path: std::path::PathBuf,
    key: String,
    key_id: Uuid,
    tenant: String,
    model: String,
    _directory: tempfile::TempDir,
}

async fn generation_api_fixture(
    label: &str,
    driver: &str,
    billing_unit: &str,
    policy: KeyPolicy,
    initial_balance: Decimal,
) -> GenerationApiFixture {
    let directory = tempfile::tempdir().unwrap();
    let archive_path = directory.path().join("archive");
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join(format!("{label}.db")).display()
    );
    let mut config = Config::for_test(database_url.clone());
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(archive_path.display().to_string());
    let state = AppState::initialize(config).await.unwrap();
    let tenant = format!("generation-api-{label}");
    let model = format!("generation-api-model-{label}");
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: format!("{label}-upstream"),
                driver: driver.to_owned(),
                config: json!({
                    "base_url": "http://127.0.0.1:8188",
                    "workflow_id": "workflow-v1",
                    "workflow_template": {"1": {"inputs": {}}}
                }),
                credential: UpstreamCredential::None,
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
            tenant_external_id: tenant.clone(),
            public_model: model.clone(),
            upstream_account_id: upstream.id,
            upstream_model: "workflow-v1".to_owned(),
            protocol: "generation".to_owned(),
            priority: 0,
        })
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.clone(),
                principal_external_id: "member".to_owned(),
                alias: label.to_owned(),
                currency: "USD".to_owned(),
                policy,
                initial_balance,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .upsert_generation_price(&model, "USD", billing_unit, Decimal::new(25, 2))
        .await
        .unwrap();
    GenerationApiFixture {
        state,
        database_url,
        archive_path,
        key: issued.key,
        key_id: issued.key_id,
        tenant,
        model,
        _directory: directory,
    }
}

async fn post_generation(
    fixture: &GenerationApiFixture,
    idempotency_key: Option<&str>,
    input: Value,
) -> Response {
    post_generation_path(fixture, "/v1/generations", idempotency_key, input).await
}

async fn post_generation_path(
    fixture: &GenerationApiFixture,
    path: &str,
    idempotency_key: Option<&str>,
    input: Value,
) -> Response {
    let mut request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key));
    if let Some(idempotency_key) = idempotency_key {
        request = request.header("idempotency-key", idempotency_key);
    }
    router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(
            request
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "model": fixture.model,
                        "input": input
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn generation_endpoints_enforce_route_modality_and_operator_cancel_scope() {
    let fixture = generation_api_fixture(
        "operator-scope",
        "volcengine-seedance",
        "second",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-operator-scope".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let wrong_modality = post_generation_path(
        &fixture,
        "/v1/images/generations",
        Some("wrong-modality"),
        json!({"duration": 5, "content": [{"type": "text", "text": "cat"}]}),
    )
    .await;
    assert_eq!(wrong_modality.status(), StatusCode::BAD_GATEWAY);
    assert!(
        fixture
            .state
            .db
            .list_generation_jobs(fixture.key_id, 10)
            .await
            .unwrap()
            .is_empty()
    );

    let created = post_generation(
        &fixture,
        Some("operator-cancel"),
        json!({"duration": 5, "content": [{"type": "text", "text": "cat"}]}),
    )
    .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let created: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let job_id = created["job_id"].as_str().unwrap();
    let control = router_for_role(fixture.state.clone(), RuntimeRole::Control);
    let read_only = fixture
        .state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "generation-read-only".to_owned(),
                scopes: vec!["requests:read".to_owned()],
                tenant_external_id: Some(fixture.tenant.clone()),
            },
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let list = control
        .clone()
        .oneshot(
            Request::get(format!(
                "/internal/v1/generations?tenant_external_id={}",
                fixture.tenant
            ))
            .header(header::AUTHORIZATION, format!("Bearer {}", read_only.token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list.status(), StatusCode::OK);
    let listed: Value = serde_json::from_slice(
        &axum::body::to_bytes(list.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(listed[0]["job_id"], job_id);
    assert_eq!(listed[0]["tenant_external_id"], fixture.tenant);
    assert_eq!(listed[0]["key_id"], fixture.key_id.to_string());
    assert_eq!(created["can_cancel"], true);
    assert_eq!(listed[0]["can_cancel"], true);

    let forbidden = control
        .clone()
        .oneshot(
            Request::delete(format!(
                "/internal/v1/generations/{job_id}?tenant_external_id={}",
                fixture.tenant
            ))
            .header(header::AUTHORIZATION, format!("Bearer {}", read_only.token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let unscoped = control
        .clone()
        .oneshot(
            Request::delete(format!("/internal/v1/generations/{job_id}"))
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unscoped.status(), StatusCode::BAD_REQUEST);

    let cancelled = control
        .oneshot(
            Request::delete(format!(
                "/internal/v1/generations/{job_id}?tenant_external_id={}",
                fixture.tenant
            ))
            .header(header::AUTHORIZATION, "Bearer test-service-token")
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancelled.status(), StatusCode::OK);
    let cancelled: Value = serde_json::from_slice(
        &axum::body::to_bytes(cancelled.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled["can_cancel"], false);
}

#[tokio::test]
async fn generation_cancel_endpoints_leave_submitted_video_pollable() {
    let fixture = generation_api_fixture(
        "poll-only",
        "http-json",
        "job",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-poll-only".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let server = MockServer::start().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE driver = 'http-json'")
        .bind(json!({"base_url":server.uri(),"video_api":"siliconflow-v1","video_models":["workflow-v1"]}).to_string())
        .execute(&pool).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/video/submit"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"requestId":"video-job"})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/video/status"))
        .and(wiremock::matchers::body_json(
            json!({"requestId":"video-job"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"InProgress"})))
        .expect(1)
        .mount(&server)
        .await;
    let created = post_generation(
        &fixture,
        None,
        json!({"parameters":{"prompt":"cat","image_size":"960x960"}}),
    )
    .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let state = &fixture.state;
    assert!(
        crate::generation::process_one(state, "submit")
            .await
            .unwrap()
    );
    let job = state
        .db
        .list_generation_jobs(fixture.key_id, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(job.status, "running");
    assert!(!job.can_cancel);
    let id = job.job_id;
    let balance = generation_fixture_balance(&fixture).await;
    for (role, uri, token) in [
        (
            RuntimeRole::Gateway,
            format!("/self/v1/generations/{id}"),
            fixture.key.as_str(),
        ),
        (
            RuntimeRole::Control,
            format!(
                "/internal/v1/generations/{id}?tenant_external_id={}",
                fixture.tenant
            ),
            "test-service-token",
        ),
    ] {
        let response = router_for_role(state.clone(), role)
            .oneshot(
                Request::delete(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            state
                .db
                .generation_job(fixture.key_id, id)
                .await
                .unwrap()
                .status,
            "running"
        );
    }
    // A previously requested cancellation must also recover without another POST to submit.
    sqlx::query(
        "UPDATE generation_jobs SET status = 'cancelling', next_attempt_at = 0 WHERE id = $1",
    )
    .bind(id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    assert!(crate::generation::process_one(state, "poll").await.unwrap());
    let current = state.db.generation_job(fixture.key_id, id).await.unwrap();
    assert_eq!(current.status, "running");
    assert_eq!(current.upstream_job_id.as_deref(), Some("video-job"));
    assert_eq!(generation_fixture_balance(&fixture).await, balance);
    server.verify().await;
}

async fn pending_seedance_cancel(
    server: &MockServer,
) -> (GenerationApiFixture, Uuid, sqlx::AnyPool) {
    let fixture = generation_api_fixture(
        "cancel-race",
        "volcengine-seedance",
        "second",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-cancel-race".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "UPDATE upstream_accounts SET config_json = $1 WHERE driver = 'volcengine-seedance'",
    )
    .bind(json!({"base_url":server.uri()}).to_string())
    .execute(&pool)
    .await
    .unwrap();
    let created = post_generation(&fixture, None, json!({"duration": 5})).await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let db = &fixture.state.db;
    let id = db
        .claim_generation_job("submit")
        .await
        .unwrap()
        .unwrap()
        .job_id;
    let nonce = Uuid::now_v7();
    db.mark_generation_submitting(id, "submit", nonce)
        .await
        .unwrap();
    db.mark_generation_submitted(id, "submit", nonce, "finished")
        .await
        .unwrap();
    db.cancel_generation_job(fixture.key_id, id).await.unwrap();
    (fixture, id, pool)
}

#[tokio::test]
async fn generation_cancel_is_dispatched_once_across_pending_polls_and_worker_loss() {
    for (interrupted, expired) in [(false, false), (true, false), (false, true)] {
        let server = MockServer::start().await;
        let (fixture, id, pool) = pending_seedance_cancel(&server).await;
        let state = &fixture.state;
        let task = "/api/v3/contents/generations/tasks/finished";
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        Mock::given(method("DELETE"))
            .and(path(task))
            .respond_with(move |_: &wiremock::Request| {
                if interrupted {
                    // The provider has observed the DELETE, but the worker
                    // disappears before it can record a response.
                    stop.send_replace(true);
                    return ResponseTemplate::new(202).set_delay(Duration::from_secs(5));
                }
                ResponseTemplate::new(if expired { 503 } else { 202 })
            })
            .expect(1)
            .mount(&server)
            .await;
        let pending = std::sync::atomic::AtomicBool::new(!interrupted);
        Mock::given(method("GET"))
            .and(path(task))
            .respond_with(move |_: &wiremock::Request| {
                let status = if pending.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    "running"
                } else {
                    "cancelled"
                };
                ResponseTemplate::new(200).set_body_json(json!({"status": status}))
            })
            .expect(if interrupted || expired { 1 } else { 2 })
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let completed = crate::generation::process_one_until_shutdown(state, "first", shutdown)
            .await
            .unwrap();
        assert_eq!(completed, !interrupted);
        let current = state.db.generation_job(fixture.key_id, id).await.unwrap();
        assert_eq!(current.status, "cancelling");
        assert_eq!(current.upstream_job_id.as_deref(), Some("finished"));
        let pending = state
            .db
            .cancel_generation_job(fixture.key_id, id)
            .await
            .unwrap();
        assert_eq!(pending.status, "cancelling");
        assert_eq!(generation_fixture_balance(&fixture).await, "8.75");
        let ready = sqlx::query("UPDATE generation_jobs SET lease_expires_at = 0, next_attempt_at = 0, created_at = $2 WHERE id = $1 AND submission_nonce IS NOT NULL")
            .bind(id.to_string())
            .bind(if expired { 0 } else { current.created_at })
            .execute(&pool).await.unwrap();
        assert_eq!(ready.rows_affected(), 1);
        assert!(
            crate::generation::process_one(state, "takeover")
                .await
                .unwrap()
        );
        let result = state.db.generation_job(fixture.key_id, id).await.unwrap();
        if expired {
            assert_eq!(result.status, "failed");
            assert_eq!(result.error_code.as_deref(), Some("generation_timeout"));
        } else {
            assert_eq!(result.status, "cancelled");
            assert_eq!(result.error_code.as_deref(), Some("cancelled_by_user"));
        }
        assert_eq!(generation_fixture_balance(&fixture).await, "10");
        server.verify().await;
    }
}

#[tokio::test]
async fn generation_unconfirmed_cancel_settles_the_actual_provider_result() {
    let server = MockServer::start().await;
    let (fixture, id, _pool) = pending_seedance_cancel(&server).await;
    let task = "/api/v3/contents/generations/tasks/finished";
    Mock::given(method("DELETE"))
        .and(path(task))
        .respond_with(ResponseTemplate::new(409))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(task))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status":"succeeded","duration":3,
            "content":{"video_url":format!("{}/result.mp4",server.uri())}
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/result.mp4"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("content-range", "bytes 0-0/8")
                .set_body_bytes(b"v"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let state = &fixture.state;
    assert!(
        crate::generation::process_one(state, "cancel")
            .await
            .unwrap()
    );
    let result = state.db.generation_job(fixture.key_id, id).await.unwrap();
    assert_eq!(result.status, "succeeded");
    assert_eq!(result.billed_units, Some(3));
    assert_eq!(generation_fixture_balance(&fixture).await, "9.25");
    server.verify().await;
}

async fn generation_fixture_balance(fixture: &GenerationApiFixture) -> String {
    let authenticated = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    fixture
        .state
        .db
        .key_view(&authenticated)
        .await
        .unwrap()
        .available_balance
}

#[tokio::test]
async fn rejected_proxy_admission_does_not_write_the_archive() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    let directory = tempfile::tempdir().unwrap();
    let archive_path = directory.path().join("archive");
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("archive-admission.db").display()
    );
    let mut config = Config::for_test(database_url);
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(archive_path.display().to_string());
    let state = AppState::initialize(config).await.unwrap();
    state
        .db
        .upsert_model_price("archive-admission-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let upstream_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "archive-admission".to_owned(),
                name: "archive-admission".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({
                    "base_url": upstream.uri(),
                    "network_scope": "public"
                }),
                credential: UpstreamCredential::ApiKey {
                    value: "unused-upstream-key".to_owned(),
                    header: "authorization".to_owned(),
                    prefix: "Bearer ".to_owned(),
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
            tenant_external_id: "archive-admission".to_owned(),
            public_model: "archive-admission-model".to_owned(),
            upstream_account_id: upstream_account.id,
            upstream_model: "archive-admission-model".to_owned(),
            protocol: "openai".to_owned(),
            priority: 0,
        })
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: "archive-admission".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "archive-admission".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec!["archive-admission-model".to_owned()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let response = router(state)
        .oneshot(
            Request::post("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "model": "archive-admission-model",
                        "input": "unique rejected body"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let response_body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        String::from_utf8_lossy(&response_body)
    );
    assert_eq!(file_count(&archive_path), 0);
}

#[tokio::test]
async fn upstream_rate_limit_status_is_preserved_but_its_body_is_sanitized() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({
            "error": {"message": "provider secret: must-not-reach-client"},
            "debug_token": "provider-sensitive-token"
        })))
        .expect(1)
        .mount(&upstream)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("upstream-429.db").display()
    );
    let config = Config::for_test(database_url);
    let state = AppState::initialize(config).await.unwrap();
    state
        .db
        .upsert_model_price("upstream-429-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let upstream_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "upstream-429".to_owned(),
                name: "upstream-429".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({
                    "base_url": upstream.uri(),
                    "network_scope": "public"
                }),
                credential: UpstreamCredential::ApiKey {
                    value: "test-upstream-key".to_owned(),
                    header: "authorization".to_owned(),
                    prefix: "Bearer ".to_owned(),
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
            tenant_external_id: "upstream-429".to_owned(),
            public_model: "upstream-429-model".to_owned(),
            upstream_account_id: upstream_account.id,
            upstream_model: "upstream-429-model".to_owned(),
            protocol: "openai".to_owned(),
            priority: 0,
        })
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: "upstream-429".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "upstream-429".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec!["upstream-429-model".to_owned()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    // Keep both lanes behind the response handoff so the lifecycle permit
    // attaches before either writer can acknowledge the receipt.
    let writer = state.pending_terminals.hold_writer_for_test().await;
    let operational = state.pending_terminals.hold_operational_for_test().await;
    let response = router_for_role(state.clone(), RuntimeRole::Gateway)
        .oneshot(
            Request::post("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "model": "upstream-429-model",
                        "messages": [{"role": "user", "content": "hello"}]
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("must-not-reach-client"));
    assert!(body.contains("provider-sensitive-token"));

    // With settlement blocked, only the operational write followed by the
    // unknown annotation can release this request's lifecycle permit.
    assert_eq!(state.proxy_lifecycles.active(), 1);
    drop(operational);
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        state.proxy_lifecycles.wait_for_idle(),
    )
    .await
    .expect("upstream rejection must become operationally terminal without settling unknown usage");
    let requests = state.db.list_requests(issued.key_id, 10).await.unwrap();
    drop(writer);
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]
            .operational_terminal
            .as_ref()
            .unwrap()
            .financial_state,
        crate::model::RequestFinancialState::Unknown
    );
    assert_eq!(requests[0].status_code, Some(429));
    assert_eq!(requests[0].error_code.as_deref(), Some("http_429"));
    assert!(requests[0].completed_at.is_none());
    assert!(requests[0].usage.tokens.is_none());
    assert!(requests[0].billing.cost.is_none());
    upstream.verify().await;
}

#[tokio::test]
async fn generation_archive_is_written_only_by_the_admitted_idempotency_owner() {
    let fixture = generation_api_fixture(
        "archive-owner",
        "volcengine-seedance",
        "second",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-archive-owner".to_owned()],
            max_concurrency: Some(1),
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let first = post_generation(
        &fixture,
        Some("archive-owner-key"),
        json!({"content": [{"type": "text", "text": "cat --dur 7"}]}),
    )
    .await;
    assert_eq!(first.status(), StatusCode::ACCEPTED);
    let first = axum::body::to_bytes(first.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(file_count(&fixture.archive_path), 1);
    let balance = generation_fixture_balance(&fixture).await;
    let input = json!({"duration": 7, "content": [{"type": "text", "text": "cat"}]});
    let concurrency_rejected =
        post_generation(&fixture, Some("archive-concurrency-key"), input.clone()).await;
    assert_eq!(concurrency_rejected.status(), StatusCode::TOO_MANY_REQUESTS);

    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE model_routes SET enabled = 0, archived_at = 1 WHERE public_model = $1")
        .bind(&fixture.model)
        .execute(&pool)
        .await
        .unwrap();
    let new_request = post_generation(&fixture, Some("new-key"), input.clone()).await;
    assert_eq!(new_request.status(), StatusCode::FORBIDDEN);
    let replay = post_generation_path(
        &fixture,
        "/v1/videos/generations",
        Some("archive-owner-key"),
        input,
    )
    .await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(
        axum::body::to_bytes(replay.into_body(), 64 * 1024)
            .await
            .unwrap(),
        first
    );

    let mismatch = post_generation(
        &fixture,
        Some("archive-owner-key"),
        json!({"duration": 7, "content": [{"type": "text", "text": "dog"}]}),
    )
    .await;
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    assert_eq!(generation_fixture_balance(&fixture).await, balance);
    assert_eq!(file_count(&fixture.archive_path), 1);
    assert_eq!(
        fixture
            .state
            .db
            .list_generation_jobs(fixture.key_id, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn generation_quota_and_rpm_rejections_do_not_write_the_archive() {
    let no_balance = generation_api_fixture(
        "no-balance",
        "comfyui",
        "job",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-no-balance".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::ZERO,
    )
    .await;
    let rejected = post_generation(
        &no_balance,
        Some("no-balance-key"),
        json!({"parameters": {"prompt": "cat"}}),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(file_count(&no_balance.archive_path), 0);

    let rpm = generation_api_fixture(
        "rpm",
        "comfyui",
        "job",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-rpm".to_owned()],
            requests_per_minute: Some(1),
            max_concurrency: Some(8),
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let admitted = post_generation(
        &rpm,
        Some("rpm-first"),
        json!({"parameters": {"prompt": "cat"}}),
    )
    .await;
    assert_eq!(admitted.status(), StatusCode::ACCEPTED);
    assert_eq!(file_count(&rpm.archive_path), 1);
    let rejected = post_generation(
        &rpm,
        Some("rpm-second"),
        json!({"parameters": {"prompt": "dog"}}),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(file_count(&rpm.archive_path), 1);
}

#[tokio::test]
async fn generation_archive_and_attach_failures_refund_and_never_become_worker_visible() {
    let archive_failure = generation_api_fixture(
        "archive-failure",
        "comfyui",
        "job",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-archive-failure".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    std::fs::remove_dir(&archive_failure.archive_path).unwrap();
    std::fs::write(&archive_failure.archive_path, b"not a directory").unwrap();
    let failed = post_generation(
        &archive_failure,
        Some("archive-failure-key"),
        json!({"parameters": {"prompt": "cat"}}),
    )
    .await;
    assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let jobs = archive_failure
        .state
        .db
        .list_generation_jobs(archive_failure.key_id, 10)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, "failed");
    assert_eq!(
        jobs[0].error_code.as_deref(),
        Some("generation_archive_failed")
    );
    assert_eq!(generation_fixture_balance(&archive_failure).await, "10");
    assert!(
        archive_failure
            .state
            .db
            .claim_generation_job("archive-failure-worker")
            .await
            .unwrap()
            .is_none()
    );

    let attach_failure = generation_api_fixture(
        "attach-failure",
        "comfyui",
        "job",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-attach-failure".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    let pool = sqlx::AnyPool::connect(&attach_failure.database_url)
        .await
        .unwrap();
    sqlx::query(
            "CREATE TRIGGER fail_generation_archive_attach BEFORE UPDATE OF status ON generation_jobs WHEN OLD.status = 'preparing' AND NEW.status = 'queued' BEGIN SELECT RAISE(FAIL, 'forced archive attach failure'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
    let failed = post_generation(
        &attach_failure,
        Some("attach-failure-key"),
        json!({"parameters": {"prompt": "cat"}}),
    )
    .await;
    assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(file_count(&attach_failure.archive_path), 1);
    let jobs = attach_failure
        .state
        .db
        .list_generation_jobs(attach_failure.key_id, 10)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, "failed");
    assert_eq!(
        jobs[0].error_code.as_deref(),
        Some("generation_archive_attach_failed")
    );
    assert_eq!(generation_fixture_balance(&attach_failure).await, "10");
    assert!(
        attach_failure
            .state
            .db
            .claim_generation_job("attach-failure-worker")
            .await
            .unwrap()
            .is_none()
    );
    pool.close().await;
}

#[tokio::test]
async fn invalid_seedance_duration_is_rejected_before_admission_or_archive() {
    let fixture = generation_api_fixture(
        "seedance-duration",
        "volcengine-seedance",
        "second",
        KeyPolicy {
            allowed_models: vec!["generation-api-model-seedance-duration".to_owned()],
            ..KeyPolicy::default()
        },
        Decimal::TEN,
    )
    .await;
    for (index, input) in [
        json!({"duration": 5.0, "content": [{"type": "text", "text": "cat"}]}),
        json!({"duration": "5", "content": [{"type": "text", "text": "cat"}]}),
        json!({"duration": true, "content": [{"type": "text", "text": "cat"}]}),
        json!({"content": [{"type": "text", "text": "cat --dur 1 --dur 60"}]}),
        json!({"duration": 5, "content": [{"type": "text", "text": "cat --dur 60"}]}),
        json!({"content": [{"type": "text", "text": "cat --dur nope"}]}),
    ]
    .into_iter()
    .enumerate()
    {
        let rejected =
            post_generation(&fixture, Some(&format!("invalid-duration-{index}")), input).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(file_count(&fixture.archive_path), 0);
    assert!(
        fixture
            .state
            .db
            .list_generation_jobs(fixture.key_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fixture
            .state
            .db
            .claim_generation_job("invalid-duration-worker")
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn generation_asset_ranges_are_single_bounded_and_rfc_compatible() {
    assert_eq!(parse_byte_range(None, 10), Ok(None));
    assert_eq!(parse_byte_range(Some("bytes=2-6"), 10), Ok(Some(2..7)));
    assert_eq!(parse_byte_range(Some("bytes=7-"), 10), Ok(Some(7..10)));
    assert_eq!(parse_byte_range(Some("bytes=-3"), 10), Ok(Some(7..10)));
    assert_eq!(parse_byte_range(Some("bytes=-99"), 10), Ok(Some(0..10)));
    for invalid in [
        "items=0-1",
        "bytes=",
        "bytes=0-1,3-4",
        "bytes=10-11",
        "bytes=6-2",
        "bytes=-0",
    ] {
        assert_eq!(parse_byte_range(Some(invalid), 10), Err(()), "{invalid}");
    }
    assert_eq!(parse_byte_range(Some("bytes=0-0"), 0), Err(()));
}

#[test]
fn upstream_image_idempotency_is_secret_and_scoped_to_stable_identity() {
    let tenant = Uuid::from_u128(1);
    let route = Uuid::from_u128(2);
    let first = scoped_upstream_image_idempotency(
        b"test-pepper",
        tenant,
        Uuid::from_u128(3),
        route,
        "/v1/images/generations",
        "shared-low-entropy-key",
    );
    let replay = scoped_upstream_image_idempotency(
        b"test-pepper",
        tenant,
        Uuid::from_u128(3),
        route,
        "/v1/images/generations",
        "shared-low-entropy-key",
    );
    let other_identity = scoped_upstream_image_idempotency(
        b"test-pepper",
        tenant,
        Uuid::from_u128(4),
        route,
        "/v1/images/generations",
        "shared-low-entropy-key",
    );
    assert_eq!(first, replay);
    assert_ne!(first, other_identity);
    assert!(first.starts_with("mtc-img-"));
    assert!(!first.contains("shared-low-entropy-key"));
}

#[tokio::test]
async fn image_response_limit_accepts_exactly_16_mib_and_rejects_one_more_byte() {
    let server = MockServer::start().await;
    Mock::given(path("/exact"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; MAX_IMAGE_RESPONSE]))
        .mount(&server)
        .await;
    Mock::given(path("/over"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; MAX_IMAGE_RESPONSE + 1]))
        .mount(&server)
        .await;
    let client = reqwest::Client::new();
    let exact = read_synchronous_image_response_bounded(
        client
            .get(format!("{}/exact", server.uri()))
            .send()
            .await
            .expect("exact response"),
    )
    .await
    .expect("exact boundary accepted");
    assert_eq!(exact.len(), MAX_IMAGE_RESPONSE);
    let over = read_synchronous_image_response_bounded(
        client
            .get(format!("{}/over", server.uri()))
            .send()
            .await
            .expect("oversized response"),
    )
    .await;
    assert_eq!(over, Err(ImageResponseReadError::TooLarge));
}

#[test]
fn standard_base64_validation_rejects_invalid_padding_and_decoded_bounds() {
    assert!(is_valid_bounded_base64("YWJj", 3));
    assert!(!is_valid_bounded_base64("YWJj", 2));
    assert!(is_valid_bounded_base64("YQ==", 1));
    assert!(!is_valid_bounded_base64("YQ==", 0));
    assert!(!is_valid_bounded_base64("Y=Jj", 3));
    assert!(!is_valid_bounded_base64("YW=J", 3));
    assert!(!is_valid_bounded_base64("YQ=A", 3));
    assert!(!is_valid_bounded_base64("YWJj====", 6));
}

#[tokio::test]
async fn gateway_and_control_have_disjoint_route_surfaces() {
    let (state, _directory) = test_state().await;
    let gateway = router_for_role(state.clone(), RuntimeRole::Gateway);
    let control = router_for_role(state, RuntimeRole::Control);

    let gateway_internal = gateway
        .clone()
        .oneshot(json_post("/internal/v1/keys"))
        .await
        .unwrap();
    assert_eq!(gateway_internal.status(), StatusCode::NOT_FOUND);
    let control_internal = control
        .clone()
        .oneshot(
            Request::post("/internal/v1/keys")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"principal_external_id":"probe","alias":"probe"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(control_internal.status(), StatusCode::UNAUTHORIZED);

    let control_model = control
        .oneshot(json_post("/v1/chat/completions"))
        .await
        .unwrap();
    assert_eq!(control_model.status(), StatusCode::NOT_FOUND);
    let gateway_model = gateway
        .oneshot(json_post("/v1/chat/completions"))
        .await
        .unwrap();
    assert_eq!(gateway_model.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn operator_can_explicitly_set_and_read_metered_unlimited_enforcement() {
    let (state, _directory) = test_state().await;
    let service_token = state.config.service_token.clone();
    let control = router_for_role(state, RuntimeRole::Control);
    let created = control
        .clone()
        .oneshot(
            Request::post("/internal/v1/keys")
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "tenant_external_id": "metered-policy-api",
                        "principal_external_id": "member",
                        "alias": "metered-policy-api"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let key_id = created["key_id"].as_str().unwrap();

    let updated = control
        .clone()
        .oneshot(
            Request::put(format!("/internal/v1/keys/{key_id}/policy"))
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"enforcement_mode": "metered_unlimited"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(updated.status(), StatusCode::OK);
    let updated: Value = serde_json::from_slice(
        &axum::body::to_bytes(updated.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(updated["enforcement_mode"], "metered_unlimited");

    let listed = control
        .clone()
        .oneshot(
            Request::get("/internal/v1/keys?tenant_external_id=metered-policy-api")
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = serde_json::from_slice(
        &axum::body::to_bytes(listed.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(listed[0]["policy"]["enforcement_mode"], "metered_unlimited");

    let exact = control
        .oneshot(
            Request::get(format!(
                "/internal/v1/keys?tenant_external_id=metered-policy-api&key_id={key_id}&limit=1"
            ))
            .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(exact.status(), StatusCode::OK);
    let exact: Value = serde_json::from_slice(
        &axum::body::to_bytes(exact.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(exact.as_array().unwrap().len(), 1);
    assert_eq!(exact[0]["key_id"], key_id);
}

#[tokio::test]
async fn credential_copy_is_explicit_authorized_and_never_part_of_the_key_list() {
    let (state, _directory) = test_state().await;
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "credential-copy-api".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "recoverable".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let read_only = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "credential-copy-read-only".to_owned(),
                scopes: vec!["keys:read".to_owned()],
                tenant_external_id: Some("credential-copy-api".to_owned()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let service_token = state.config.service_token.clone();
    let control = router_for_role(state, RuntimeRole::Control);
    let copy_path = format!("/internal/v1/keys/{}/copy", issued.key_id);

    let forbidden = control
        .clone()
        .oneshot(
            Request::post(&copy_path)
                .header(header::AUTHORIZATION, format!("Bearer {}", read_only.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let listed = control
        .clone()
        .oneshot(
            Request::get("/internal/v1/keys?tenant_external_id=credential-copy-api")
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed = axum::body::to_bytes(listed.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&listed).contains(&issued.key));
    let listed: Value = serde_json::from_slice(&listed).unwrap();
    assert_eq!(listed[0]["credential_copy_available"], true);

    let copied = control
        .clone()
        .oneshot(
            Request::post(&copy_path)
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(copied.status(), StatusCode::OK);
    assert_eq!(
        copied.headers().get(header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store"))
    );
    let copied: Value = serde_json::from_slice(
        &axum::body::to_bytes(copied.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(copied["key"], issued.key);
    assert_eq!(copied["credential_generation"], 1);

    for _ in 0..2 {
        let repeated = control
            .clone()
            .oneshot(
                Request::post(&copy_path)
                    .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(repeated.status(), StatusCode::OK);
    }
    let repeated = control
        .oneshot(
            Request::post(copy_path)
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(repeated.status(), StatusCode::OK);
    assert_eq!(
        repeated.headers().get(header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store"))
    );
}

#[tokio::test]
async fn credential_copy_hides_foreign_key_existence_and_allows_concurrent_replay() {
    let (state, _directory) = test_state().await;
    let target = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "credential-copy-target".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "target".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "credential-copy-foreign".to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "foreign-tenant-seed".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let foreign_actor = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "credential-copy-foreign-actor".to_owned(),
                scopes: vec!["keys:write".to_owned()],
                tenant_external_id: Some("credential-copy-foreign".to_owned()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let target_actor = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "credential-copy-target-actor".to_owned(),
                scopes: vec!["keys:write".to_owned()],
                tenant_external_id: Some("credential-copy-target".to_owned()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let control = router_for_role(state, RuntimeRole::Control);
    let copy_path = format!("/internal/v1/keys/{}/copy", target.key_id);
    let foreign = control
        .clone()
        .oneshot(
            Request::post(&copy_path)
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", foreign_actor.token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let unknown = control
        .clone()
        .oneshot(
            Request::post(format!("/internal/v1/keys/{}/copy", Uuid::now_v7()))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", foreign_actor.token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(foreign.status(), StatusCode::FORBIDDEN);
    assert_eq!(unknown.status(), foreign.status());
    assert_eq!(
        axum::body::to_bytes(unknown.into_body(), 4096)
            .await
            .unwrap(),
        axum::body::to_bytes(foreign.into_body(), 4096)
            .await
            .unwrap()
    );
    // Repeated foreign probes remain indistinguishable from an unknown UUID
    // and do not consume a credential-copy cooldown.
    for _ in 0..3 {
        let repeated_foreign = control
            .clone()
            .oneshot(
                Request::post(&copy_path)
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", foreign_actor.token),
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(repeated_foreign.status(), StatusCode::FORBIDDEN);
    }

    let authorization = format!("Bearer {}", target_actor.token);
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(8));
    let attempts = (0..8).map(|_| {
        let control = control.clone();
        let copy_path = copy_path.clone();
        let authorization = authorization.clone();
        let start = start.clone();
        async move {
            start.wait().await;
            control
                .oneshot(
                    Request::post(copy_path)
                        .header(header::AUTHORIZATION, authorization)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        }
    });
    let statuses = futures_util::future::join_all(attempts).await;
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == StatusCode::OK)
            .count(),
        8
    );
}

#[tokio::test]
async fn service_token_copy_is_global_no_store_and_never_listed() {
    let (state, _directory) = test_state().await;
    let issued = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "copyable-service-token".to_owned(),
                scopes: vec!["keys:read".to_owned()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .create_tenant("service-copy-tenant", None)
        .await
        .unwrap();
    let tenant_scoped = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "tenant-service-token-copy-denied".to_owned(),
                scopes: vec!["service_tokens:write".to_owned()],
                tenant_external_id: Some("service-copy-tenant".to_owned()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let bootstrap = state.config.service_token.clone();
    let control = router_for_role(state, RuntimeRole::Control);

    let listed = control
        .clone()
        .oneshot(
            Request::get("/internal/v1/service-tokens")
                .header(header::AUTHORIZATION, format!("Bearer {bootstrap}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = serde_json::from_slice(
        &axum::body::to_bytes(listed.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let listed_token = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|value| value["service_id"] == issued.service_id.to_string())
        .unwrap();
    assert_eq!(listed_token["credential_copy_available"], true);
    assert!(!listed.to_string().contains(&issued.token));

    let copied = control
        .clone()
        .oneshot(
            Request::post(format!(
                "/internal/v1/service-tokens/{}/copy",
                issued.service_id
            ))
            .header(header::AUTHORIZATION, format!("Bearer {bootstrap}"))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(copied.status(), StatusCode::OK);
    assert_eq!(
        copied.headers().get(header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store"))
    );
    let copied: Value = serde_json::from_slice(
        &axum::body::to_bytes(copied.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(copied["token"], issued.token);
    assert_eq!(copied["credential_generation"], 1);

    let forbidden = control
        .oneshot(
            Request::post(format!(
                "/internal/v1/service-tokens/{}/copy",
                issued.service_id
            ))
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", tenant_scoped.token),
            )
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn retired_bridge_is_absent_and_native_codex_rejects_raw_credentials() {
    let (state, _directory) = test_state().await;
    let control = router_for_role(state, RuntimeRole::Control);
    let providers = control
        .clone()
        .oneshot(
            Request::get("/internal/v1/provider-types")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(providers.status(), StatusCode::OK);
    let providers: Value = serde_json::from_slice(
        &axum::body::to_bytes(providers.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let ids = providers
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|provider| provider.get("id").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert!(ids.contains(&"openai-codex"));

    let direct = control
        .clone()
        .oneshot(
            Request::post("/internal/v1/upstreams")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{
                        "name":"raw-codex",
                        "driver":"openai-codex",
                        "config":{
                            "base_url":"https://chatgpt.com/backend-api/codex",
                            "network_scope":"public",
                            "reservation_token_bounds":{}
                        },
                        "credential":{
                            "type":"oauth",
                            "access_token":"must-not-install",
                            "refresh_token":"must-not-install",
                            "expires_at":4102444800000,
                            "adapter_state":{"schema":"openai-codex-oauth-v1","account_id":"account-test"}
                        }
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(direct.status(), StatusCode::BAD_REQUEST);

    let retired_oauth = control
        .clone()
        .oneshot(
            Request::post("/internal/v1/oauth/cursor/start")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{
                        "account_name":"retired-provider",
                        "provider_driver":"retired-historical",
                        "provider_config":{"base_url":"https://provider.example.test"}
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retired_oauth.status(), StatusCode::BAD_REQUEST);

    for retired_path in [
        "/internal/v1/oauth/subscription-bridge/start",
        "/internal/v1/oauth/subscription-bridge/poll",
        concat!("/internal/v1/migrations/", "openai-codex/prepare"),
        concat!("/internal/v1/migrations/", "openai-codex/apply"),
        concat!("/internal/v1/imports/", "session-archive/quarantine"),
    ] {
        let response = control
            .clone()
            .oneshot(
                Request::post(retired_path)
                    .header(header::AUTHORIZATION, "Bearer test-service-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn authentication_rejects_requests_before_json_body_parsing() {
    let (state, _directory) = test_state().await;
    let control = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(
            Request::post("/internal/v1/keys")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("not-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(control.status(), StatusCode::UNAUTHORIZED);

    let gateway = router_for_role(state, RuntimeRole::Gateway)
        .oneshot(
            Request::post("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("not-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gateway.status(), StatusCode::UNAUTHORIZED);

    let (state, _directory) = test_state().await;
    let pending_body =
        Body::from_stream(futures_util::stream::pending::<Result<Bytes, Infallible>>());
    let unauthenticated = tokio::time::timeout(
        Duration::from_millis(100),
        router_for_role(state, RuntimeRole::Gateway).oneshot(
            Request::post("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(pending_body)
                .unwrap(),
        ),
    )
    .await
    .expect("unauthenticated request must not read a pending body")
    .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn authenticated_control_rejects_declared_oversized_body_before_reading_it() {
    let (state, _directory) = test_state().await;
    let service_token = state.config.service_token.clone();
    let response = tokio::time::timeout(
        Duration::from_millis(100),
        router_for_role(state, RuntimeRole::Control).oneshot(
            Request::post("/internal/v1/keys")
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, MAX_DEFAULT_REQUEST_BODY + 1)
                .body(Body::from_stream(futures_util::stream::pending::<
                    Result<Bytes, Infallible>,
                >()))
                .unwrap(),
        ),
    )
    .await
    .expect("declared oversized control request is rejected before reading")
    .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn cloud_webhook_rejects_declared_oversized_body_before_reading_it() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("cloud-body-admission.db").display()
    );
    let mut config = Config::for_test(database_url);
    config.memeloop_cloud_webhook_secret = Some("cloud-body-admission-secret".to_owned());
    let state = AppState::initialize(config).await.unwrap();
    let timestamp = (crate::db::unix_millis() / 1_000).to_string();
    let signature = format!("v1={}", "A".repeat(43));
    let response = tokio::time::timeout(
        Duration::from_millis(100),
        router_for_role(state.clone(), RuntimeRole::Control).oneshot(
            Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, MAX_CLOUD_WEBHOOK_BODY + 1)
                .header("idempotency-key", "oversized-cloud-body")
                .header("x-mtc-webhook-timestamp", &timestamp)
                .header("x-mtc-webhook-signature", &signature)
                .body(Body::from_stream(futures_util::stream::pending::<
                    Result<Bytes, Infallible>,
                >()))
                .unwrap(),
        ),
    )
    .await
    .expect("declared oversized webhook must reject without reading the body")
    .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let all = CLOUD_WEBHOOK_BODY_PERMITS
        .acquire_many(4)
        .await
        .expect("acquire all webhook body permits");
    let saturated = tokio::time::timeout(
        Duration::from_millis(100),
        router_for_role(state, RuntimeRole::Control).oneshot(
            Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
                .header(header::CONTENT_TYPE, "application/json")
                .header("idempotency-key", "saturated-cloud-body")
                .header("x-mtc-webhook-timestamp", timestamp)
                .header("x-mtc-webhook-signature", signature)
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("an exhausted webhook budget must fail fast")
    .unwrap();
    assert_eq!(saturated.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(all);
}

#[tokio::test]
async fn cloud_webhook_preflight_rejects_bad_headers_without_reading_the_body() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("cloud-header-preflight.db").display()
    );
    let mut config = Config::for_test(database_url);
    config.memeloop_cloud_webhook_secret = Some("cloud-header-preflight-secret".to_owned());
    let state = AppState::initialize(config).await.unwrap();
    let application = router_for_role(state, RuntimeRole::Control);
    let current = (crate::db::unix_millis() / 1_000).to_string();
    let valid_shape = format!("v1={}", "A".repeat(43));

    let mut requests = vec![
        Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
            .header("idempotency-key", "missing-signature")
            .header("x-mtc-webhook-timestamp", &current)
            .body(Body::from_stream(futures_util::stream::pending::<
                Result<Bytes, Infallible>,
            >()))
            .unwrap(),
        Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
            .header("idempotency-key", "stale-timestamp")
            .header(
                "x-mtc-webhook-timestamp",
                (crate::db::unix_millis() / 1_000 - 301).to_string(),
            )
            .header("x-mtc-webhook-signature", &valid_shape)
            .body(Body::from_stream(futures_util::stream::pending::<
                Result<Bytes, Infallible>,
            >()))
            .unwrap(),
        Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
            .header("idempotency-key", "malformed-signature")
            .header("x-mtc-webhook-timestamp", &current)
            .header("x-mtc-webhook-signature", "v1=short")
            .body(Body::from_stream(futures_util::stream::pending::<
                Result<Bytes, Infallible>,
            >()))
            .unwrap(),
    ];
    let mut duplicated = Request::put("/internal/v1/integrations/memeloop-cloud/subscription")
        .header("idempotency-key", "duplicate-timestamp")
        .header("x-mtc-webhook-timestamp", &current)
        .header("x-mtc-webhook-signature", &valid_shape)
        .body(Body::from_stream(futures_util::stream::pending::<
            Result<Bytes, Infallible>,
        >()))
        .unwrap();
    duplicated
        .headers_mut()
        .append("x-mtc-webhook-timestamp", current.parse().unwrap());
    requests.push(duplicated);

    for request in requests {
        let response = tokio::time::timeout(
            Duration::from_millis(100),
            application.clone().oneshot(request),
        )
        .await
        .expect("invalid webhook headers must reject before reading a pending body")
        .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn public_responses_include_browser_security_headers() {
    let (state, _directory) = test_state().await;
    let response = router_for_role(state, RuntimeRole::Gateway)
        .oneshot(
            Request::get("/healthz")
                .body(Body::empty())
                .expect("health request"),
        )
        .await
        .expect("health response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::X_CONTENT_TYPE_OPTIONS),
        Some(&HeaderValue::from_static("nosniff"))
    );
    assert_eq!(
        response.headers().get(header::X_FRAME_OPTIONS),
        Some(&HeaderValue::from_static("DENY"))
    );
    assert_eq!(
        response.headers().get(header::REFERRER_POLICY),
        Some(&HeaderValue::from_static("no-referrer"))
    );
}

#[tokio::test]
async fn quiet_request_event_streams_support_multiple_tabs_and_disconnect_promptly() {
    let (state, _directory) = test_state().await;
    let service_token = state.config.service_token.clone();
    let application = router_for_role(state.clone(), RuntimeRole::Control);
    let open_stream = || {
        application.clone().oneshot(
            Request::get("/internal/v1/request-events")
                .header(header::AUTHORIZATION, format!("Bearer {service_token}"))
                .body(Body::empty())
                .expect("request event stream"),
        )
    };

    let mut streams = Vec::new();
    for _ in 0..8 {
        let response = open_stream().await.expect("open request event stream");
        assert_eq!(response.status(), StatusCode::OK);
        streams.push(response);
    }
    assert_eq!(state.request_event_streams.active_count(), 8);
    drop(streams);

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if state.request_event_streams.active_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dropped quiet streams stop their poll tasks");

    for _ in 0..4 {
        let mut dropped_batch = Vec::new();
        for _ in 0..8 {
            let response = open_stream().await.expect("reopened request event stream");
            assert_eq!(response.status(), StatusCode::OK);
            dropped_batch.push(response);
        }
        drop(dropped_batch);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state.request_event_streams.active_count() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("immediately dropped stream bodies release every producer");
    }
}

#[tokio::test]
async fn plugin_provider_can_contribute_an_oauth_adapter_route() {
    let (mut state, _directory) = test_state().await;
    state
        .providers
        .extend([crate::provider::ProviderType {
            id: "plugin-provider".to_owned(),
            display_name: "Plugin provider".to_owned(),
            protocols: vec!["openai".to_owned()],
            modalities: vec!["text".to_owned()],
            config_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["base_url", "network_scope", "region", "workspace"],
                "properties": {
                    "base_url": {"type": "string", "format": "uri"},
                    "network_scope": {"const": "private"},
                    "region": {"type": "string", "enum": ["east", "west"]},
                    "workspace": {"type": "string", "minLength": 1}
                }
            }),
            credential_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "access_token", "refresh_token", "expires_at"],
                "properties": {
                    "type": {"const": "oauth"},
                    "access_token": {"type": "string", "minLength": 1, "writeOnly": true},
                    "refresh_token": {"type": "string", "minLength": 1, "writeOnly": true},
                    "expires_at": {"type": "integer"},
                    "adapter_state": {"type": ["object", "null"], "writeOnly": true}
                }
            }),
            oauth_adapter: Some(crate::provider::OAuthAdapterContribution {
                api_version: "oauth-adapter-v1".to_owned(),
                flow_kind: crate::provider::OAuthFlowKind::CursorPkce,
                login_url: "http://oauth-adapter.default.svc/login".to_owned(),
                poll_url: "http://oauth-adapter.default.svc/poll".to_owned(),
                refresh_url: "http://oauth-adapter.default.svc/refresh".to_owned(),
                response_mode: None,
                identity: None,
                authorization_code: None,
            }),
            component_adapter: None,
            generation_adapter: None,
            request_compatibility: Default::default(),
            codex_model_capabilities: None,
            source: "plugin:test@1.0.0".to_owned(),
        }])
        .unwrap();
    let application = router_for_role(state, RuntimeRole::Control);
    let response = application
        .clone()
        .oneshot(
            Request::post("/internal/v1/oauth/provider-adapter/start")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::from(
                    serde_json::json!({
                        "account_name": "plugin-primary",
                        "provider_driver": "plugin-provider",
                        "provider_config": {
                            "base_url": "http://127.0.0.1:8188",
                            "network_scope": "private",
                            "region": "east",
                            "workspace": "team-a"
                        },
                        "proxy_url": "socks5h://127.0.0.1:1080"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert!(
        !body
            .windows("127.0.0.1:1080".len())
            .any(|window| window == b"127.0.0.1:1080")
    );
    let direct = application
        .clone()
        .oneshot(
            Request::post("/internal/v1/oauth/provider-adapter/start")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::from(
                    serde_json::json!({
                        "account_name": "plugin-direct",
                        "provider_driver": "plugin-provider",
                        "provider_config": {
                            "base_url": "http://127.0.0.1:8188",
                            "network_scope": "private",
                            "region": "west",
                            "workspace": "team-b"
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(direct.status(), StatusCode::OK);

    let undeclared = application
        .oneshot(
            Request::post("/internal/v1/oauth/provider-adapter/start")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer test-service-token")
                .body(Body::from(
                    serde_json::json!({
                        "account_name": "plugin-invalid",
                        "provider_driver": "plugin-provider",
                        "provider_config": {
                            "base_url": "http://127.0.0.1:8188",
                            "network_scope": "private",
                            "region": "east",
                            "workspace": "team-c",
                            "login_context": {"parallel": true}
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(undeclared.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn seedance_duration_is_strict_and_canonical_before_admission() {
    let mut missing = json!({"content": [{"type": "text", "text": "a fox"}]});
    assert_eq!(normalize_seedance_duration(&mut missing).unwrap(), 5);
    assert_eq!(missing["duration"], json!(5));

    let mut content_only =
        json!({"content": [{"type": "text", "text": "a fox --dur 7 in the wind"}]});
    assert_eq!(normalize_seedance_duration(&mut content_only).unwrap(), 7);
    assert_eq!(content_only["duration"], json!(7));
    assert_eq!(content_only["content"][0]["text"], "a fox in the wind");
    assert!(!content_only.to_string().contains("--dur"));

    let mut matching = json!({
        "duration": 9,
        "content": [{"type": "text", "text": "a fox --dur 9"}]
    });
    assert_eq!(normalize_seedance_duration(&mut matching).unwrap(), 9);
    assert_eq!(matching["duration"], json!(9));
    assert_eq!(matching["content"][0]["text"], "a fox");

    for invalid in [json!(5.0), json!("5"), json!(true), Value::Null] {
        let mut input = json!({"duration": invalid});
        assert!(matches!(
            normalize_seedance_duration(&mut input),
            Err(AppError::BadRequest(_))
        ));
    }
    for invalid in [0, 61] {
        let mut input = json!({"duration": invalid});
        assert!(matches!(
            normalize_seedance_duration(&mut input),
            Err(AppError::BadRequest(_))
        ));
    }
}

#[test]
fn seedance_content_duration_rejects_ambiguity_and_malformed_options() {
    for text in [
        "fox --dur 1 --dur 60",
        "fox --dur",
        "fox --dur five",
        "fox --dur 5.0",
        "fox --dur -1",
        "fox --dur=5",
    ] {
        let mut input = json!({"content": [{"type": "text", "text": text}]});
        assert!(
            matches!(
                normalize_seedance_duration(&mut input),
                Err(AppError::BadRequest(_))
            ),
            "content option should be rejected: {text}"
        );
    }

    let mut repeated_across_items = json!({"content": [
        {"type": "text", "text": "fox --dur 1"},
        {"type": "text", "text": "wind --dur 60"}
    ]});
    assert!(matches!(
        normalize_seedance_duration(&mut repeated_across_items),
        Err(AppError::BadRequest(_))
    ));

    let mut conflicting = json!({
        "duration": 5,
        "content": [{"type": "text", "text": "fox --dur 60"}]
    });
    assert!(matches!(
        normalize_seedance_duration(&mut conflicting),
        Err(AppError::BadRequest(_))
    ));
}
