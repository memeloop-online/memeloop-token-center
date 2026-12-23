use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{
        CreateModelRouteInput, CreateServiceTokenInput, CreateUpstreamAccountInput,
        DiscoveredUpstreamModel,
    },
    error::AppError,
    provider::UpstreamCredential,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::Connection;
use tower::ServiceExt;
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

async fn state() -> (AppState, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("managed.db").display()
    );
    (
        AppState::initialize(Config::for_test(url)).await.unwrap(),
        directory,
    )
}

async fn state_with_price_sources(server: &MockServer) -> (AppState, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("managed-pricing.db").display()
    );
    let mut config = Config::for_test(url);
    config.pricing_models_dev_url = format!("{}/models-dev", server.uri());
    config.pricing_litellm_url = format!("{}/litellm", server.uri());
    config.pricing_openrouter_url = format!("{}/openrouter", server.uri());
    (AppState::initialize(config).await.unwrap(), directory)
}

async fn account(state: &AppState, tenant: &str, base_url: &str) -> Uuid {
    state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: "managed-sync".into(),
                driver: "http-json".into(),
                config: json!({"base_url": base_url, "network_scope": "private"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap()
        .id
}

async fn request(
    state: &AppState,
    account: Uuid,
    token: &str,
    suffix: &str,
) -> (StatusCode, Value) {
    let response = api::router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/internal/v1/upstreams/{account}/models/{suffix}"))
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn serve(server: &MockServer, body: Value) {
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

fn models(names: &[&str]) -> Vec<DiscoveredUpstreamModel> {
    names
        .iter()
        .map(|name| DiscoveredUpstreamModel {
            model_id: (*name).into(),
            protocol: "any".into(),
            context_window: None,
            reservation_token_bound: None,
            reservation_bound_source: None,
        })
        .collect()
}

async fn publish(
    state: &AppState,
    account: Uuid,
    tenant: &str,
    names: &[&str],
) -> Vec<DiscoveredUpstreamModel> {
    let lease = Uuid::now_v7();
    assert!(
        state
            .db
            .claim_upstream_model_catalog_sync(account, tenant, 1, lease)
            .await
            .unwrap()
    );
    let models = models(names);
    state
        .db
        .replace_upstream_model_catalog(account, tenant, 1, lease, "openai_v1", &models)
        .await
        .unwrap();
    models
}

#[tokio::test]
async fn explicit_endpoint_creates_owned_candidates_idempotently_without_adopting_manual_routes() {
    let (state, _directory) = state().await;
    let server = MockServer::start().await;
    let tenant = "managed-endpoint";
    let account = account(&state, tenant, &server.uri()).await;
    let manual = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.into(),
            public_model: "model-a".into(),
            upstream_account_id: account,
            upstream_model: "model-a".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    serve(
        &server,
        json!({"data": [{"id": "model-a"}, {"id": "model-b"}]}),
    )
    .await;
    let (status, first) =
        request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["routes"]["added"], 2);
    assert_eq!(first["price_sync"]["status"], "error");
    assert_eq!(first["price_sync"]["error_code"], "price_sync_failed");
    assert_eq!(first["price_sync"]["imported"], 0);
    let (_, second) = request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(second["routes"]["added"], 0);
    assert_eq!(second["routes"]["unchanged"], 2);
    let routes = state.db.list_model_routes(Some(tenant)).await.unwrap();
    assert_eq!(
        routes.len(),
        3,
        "same public model may have multiple candidates"
    );
    assert_eq!(
        routes
            .iter()
            .find(|route| route.id == manual.id)
            .unwrap()
            .updated_at,
        manual.updated_at
    );
    for route in routes.iter().filter(|route| route.id != manual.id) {
        let routing = state.db.route_routing(route.id, tenant).await.unwrap();
        assert_eq!(routing.upstream_account_ids, vec![account]);
        assert!(
            routing.granted_credential_ids.is_empty(),
            "sync never grants credentials"
        );
    }
}

#[tokio::test]
async fn managed_sync_prices_the_complete_catalog_without_delegating_global_price_edits() {
    let pricing = MockServer::start().await;
    let upstream = MockServer::start().await;
    let (state, _directory) = state_with_price_sources(&pricing).await;
    let tenant = "managed-pricing";
    let account = account(&state, tenant, &upstream.uri()).await;
    let token = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "tenant-managed-pricing".into(),
                scopes: vec!["providers:write".into(), "routes:write".into()],
                tenant_external_id: Some(tenant.into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .upsert_model_price("manual", "USD", Decimal::ONE, Decimal::TWO)
        .await
        .unwrap();
    serve(
        &upstream,
        json!({"data": [
            {"id": "manual"},
            {"id": "priced-without-request-history"},
            {"id": "ambiguous"},
            {"id": "unmatched"}
        ]}),
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/models-dev"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider-a": {"models": {
                "manual": {"cost": {"input": 9, "output": 9}},
                "priced-without-request-history": {"cost": {"input": 2, "output": 4}},
                "ambiguous": {"cost": {"input": 3, "output": 6}}
            }},
            "provider-b": {"models": {
                "ambiguous": {"cost": {"input": 5, "output": 10}}
            }}
        })))
        .expect(1)
        .mount(&pricing)
        .await;
    for source_path in ["/litellm", "/openrouter"] {
        Mock::given(method("GET"))
            .and(path(source_path))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&pricing)
            .await;
    }

    let (status, first) = request(&state, account, &token.token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["routes"]["added"], 4);
    assert_eq!(first["price_sync"]["status"], "partial");
    assert_eq!(first["price_sync"]["currency"], "USD");
    assert_eq!(first["price_sync"]["imported"], 1);
    assert_eq!(first["price_sync"]["preserved"], 1);
    assert_eq!(first["price_sync"]["ambiguous"], 1);
    assert_eq!(first["price_sync"]["unmatched"], 1);
    assert_eq!(
        first["price_sync"]["failed_sources"],
        json!(["litellm", "openrouter"])
    );
    assert_eq!(
        state
            .db
            .model_price_view("manual", "USD")
            .await
            .unwrap()
            .input_per_million,
        "1"
    );
    assert_eq!(
        state
            .db
            .model_price_view("priced-without-request-history", "USD")
            .await
            .unwrap()
            .input_per_million,
        "2"
    );
    pricing.verify().await;
    pricing.reset().await;

    Mock::given(method("GET"))
        .and(path("/models-dev"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&pricing)
        .await;
    Mock::given(method("GET"))
        .and(path("/litellm"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "manual": {
                "input_cost_per_token": "0.000008",
                "output_cost_per_token": "0.000016"
            },
            "priced-without-request-history": {
                "input_cost_per_token": "0.000009",
                "output_cost_per_token": "0.000018"
            }
        })))
        .expect(1)
        .mount(&pricing)
        .await;
    Mock::given(method("GET"))
        .and(path("/openrouter"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&pricing)
        .await;

    let (status, second) = request(&state, account, &token.token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["routes"]["unchanged"], 4);
    assert_eq!(second["price_sync"]["status"], "partial");
    assert_eq!(second["price_sync"]["imported"], 0);
    assert_eq!(second["price_sync"]["preserved"], 2);
    assert_eq!(
        state
            .db
            .model_price_view("priced-without-request-history", "USD")
            .await
            .unwrap()
            .input_per_million,
        "2",
        "a failed preferred source must retain its last-known price"
    );
    assert_eq!(
        state
            .db
            .model_price_view("manual", "USD")
            .await
            .unwrap()
            .input_per_million,
        "1",
        "managed synchronization must never overwrite a manual price"
    );
    pricing.verify().await;
    pricing.reset().await;

    for source_path in ["/models-dev", "/litellm", "/openrouter"] {
        Mock::given(method("GET"))
            .and(path(source_path))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&pricing)
            .await;
    }
    let (status, unavailable) = request(&state, account, &token.token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK, "{unavailable}");
    assert_eq!(unavailable["routes"]["unchanged"], 4);
    assert_eq!(unavailable["price_sync"]["status"], "error");
    assert_eq!(unavailable["price_sync"]["error_code"], "price_sync_failed");
    assert_eq!(
        state
            .db
            .model_price_view("priced-without-request-history", "USD")
            .await
            .unwrap()
            .input_per_million,
        "2",
        "complete source outage must leave the last-known price untouched"
    );
    pricing.verify().await;
}

#[tokio::test]
async fn failed_partial_and_empty_discovery_never_change_owned_routes_or_catalog_snapshot() {
    let (state, _directory) = state().await;
    let server = MockServer::start().await;
    let tenant = "managed-incomplete";
    let account = account(&state, tenant, &server.uri()).await;
    serve(&server, json!({"data": [{"id": "keep"}]})).await;
    let (status, _) = request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK);
    for (body, code) in [
        (
            json!({"data": [{"id": "new"}], "has_more": true}),
            "partial_catalog",
        ),
        (
            json!({"data": [{"id": "new"}], "next_page_token": "page-2"}),
            "partial_catalog",
        ),
        (
            json!({"data": [{"id": "new"}], "total": 2}),
            "partial_catalog",
        ),
        (
            json!({"data": [{"id": "new"}], "meta": {"total": 2}}),
            "partial_catalog",
        ),
        (
            json!({"data": [{"id": "new"}], "error": {"code": "partial_failure"}}),
            "partial_catalog",
        ),
        (json!({"data": [{"id": "new"}, {}]}), "invalid_response"),
        (json!({"data": []}), "empty_catalog_protected"),
    ] {
        serve(&server, body).await;
        let (status, result) =
            request(&state, account, &state.config.service_token, "sync-routes").await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["routes"]["added"], 0);
        assert_eq!(result["routes"]["disabled"], 0);
        assert_eq!(result["routes"]["warnings"][0], code);
        assert_eq!(result["price_sync"]["status"], "skipped");
        assert_eq!(result["catalog"]["models"][0]["id"], "keep");
    }
    for response in [
        ResponseTemplate::new(206).set_body_json(json!({"data": [{"id": "new"}]})),
        ResponseTemplate::new(200)
            .insert_header("Link", "</v1/models?page=2>; rel=\"next\"")
            .set_body_json(json!({"data": [{"id": "new"}]})),
    ] {
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(response)
            .mount(&server)
            .await;
        let (_, result) =
            request(&state, account, &state.config.service_token, "sync-routes").await;
        assert_eq!(result["routes"]["warnings"][0], "partial_catalog");
        assert_eq!(result["routes"]["added"], 0);
        assert_eq!(result["routes"]["disabled"], 0);
        assert_eq!(result["price_sync"]["status"], "skipped");
    }
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let (_, result) = request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(result["routes"]["warnings"][0], "upstream_unavailable");
    assert_eq!(result["price_sync"]["status"], "skipped");
    let routes = state.db.list_model_routes(Some(tenant)).await.unwrap();
    assert_eq!(routes.len(), 1);
    assert!(routes[0].enabled);
}

#[tokio::test]
async fn timeout_preserves_routes_and_releases_the_directory_lease_for_retry() {
    let (state, _directory) = state().await;
    let server = MockServer::start().await;
    let tenant = "managed-timeout";
    let account = account(&state, tenant, &server.uri()).await;
    let models = publish(&state, account, tenant, &["keep"]).await;
    state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &models)
        .await
        .unwrap();
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [{"id": "new"}]}))
                .set_delay(std::time::Duration::from_secs(9)),
        )
        .mount(&server)
        .await;
    let (status, result) =
        request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["routes"]["warnings"][0], "connection_failed");
    assert_eq!(result["routes"]["disabled"], 0);
    assert!(state.db.list_model_routes(Some(tenant)).await.unwrap()[0].enabled);
    serve(&server, json!({"data": [{"id": "keep"}]})).await;
    let (_, result) = request(&state, account, &state.config.service_token, "sync-routes").await;
    assert_eq!(result["routes"]["unchanged"], 1);
}

#[tokio::test]
async fn creating_missing_models_preserves_existing_operator_choices() {
    let (state, _directory) = state().await;
    let tenant = "managed-manual";
    let account = account(&state, tenant, "http://127.0.0.1:18081").await;
    let first = publish(&state, account, tenant, &["restore", "manual", "deleted"]).await;
    state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &first)
        .await
        .unwrap();
    let missing = publish(&state, account, tenant, &["other"]).await;
    let result = state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &missing)
        .await
        .unwrap();
    assert_eq!(result.disabled, 0);
    assert_eq!(result.added, 1);
    let routes = state.db.list_model_routes(Some(tenant)).await.unwrap();
    let manual = routes
        .iter()
        .find(|route| route.public_model == "manual")
        .unwrap();
    assert!(routes.iter().all(|route| route.enabled));
    state
        .db
        .set_model_route_enabled(manual.id, tenant, false, manual.updated_at)
        .await
        .unwrap();
    let deleted = routes
        .iter()
        .find(|route| route.public_model == "deleted")
        .unwrap();
    let deleted = state
        .db
        .set_model_route_enabled(deleted.id, tenant, false, deleted.updated_at)
        .await
        .unwrap();
    state
        .db
        .delete_model_route(deleted.id, tenant, deleted.updated_at)
        .await
        .unwrap();
    let returned = publish(
        &state,
        account,
        tenant,
        &["restore", "manual", "deleted", "other"],
    )
    .await;
    let result = state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &returned)
        .await
        .unwrap();
    assert_eq!(result.restored, 0);
    assert_eq!(result.added, 0);
    assert_eq!(result.skipped, 2);
    let routes = state.db.list_model_routes(Some(tenant)).await.unwrap();
    assert!(
        routes
            .iter()
            .find(|route| route.public_model == "restore")
            .unwrap()
            .enabled
    );
    assert!(
        !routes
            .iter()
            .find(|route| route.id == manual.id)
            .unwrap()
            .enabled
    );
    assert!(routes.iter().all(|route| route.id != deleted.id));
}

async fn exercise_concurrency(state: &AppState, tenant: &str) {
    let account = account(state, tenant, "http://127.0.0.1:18081").await;
    let models = publish(state, account, tenant, &["one", "two"]).await;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let db = state.db.clone();
        let tenant = tenant.to_owned();
        let models = models.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            db.reconcile_managed_model_routes(account, &tenant, 1, &models)
                .await
                .unwrap()
        }));
    }
    let mut added = 0;
    for task in tasks {
        added += task.await.unwrap().added;
    }
    assert_eq!(added, 2);
    assert_eq!(
        state
            .db
            .list_model_routes(Some(tenant))
            .await
            .unwrap()
            .len(),
        2
    );
    let stale = models.clone();
    publish(state, account, tenant, &["different"]).await;
    let result = state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &stale)
        .await
        .unwrap();
    assert_eq!(result.disabled, 0);
    assert_eq!(result.warnings, vec!["catalog_changed"]);
    assert_ownership_tenant_boundary(state, account).await;
}

async fn assert_ownership_tenant_boundary(state: &AppState, owner_id: Uuid) {
    let other_tenant = format!("managed-foreign-{}", Uuid::now_v7());
    let other_account = account(state, &other_tenant, "http://127.0.0.1:18081").await;
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: other_tenant,
            public_model: "foreign".into(),
            upstream_account_id: other_account,
            upstream_model: "foreign".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let mut observer = sqlx::AnyConnection::connect(&state.config.database_url)
        .await
        .unwrap();
    // A cross-tenant ownership edge is rejected by the schema itself, not only
    // by HTTP authorization or by the reconciliation service's predicates.
    let attempted = sqlx::query("INSERT INTO managed_model_routes (tenant_id, upstream_account_id, upstream_model, protocol, model_route_id, managed_updated_at) SELECT tenant_id, id, 'foreign', 'openai', $1, 1 FROM upstream_accounts WHERE id = $2")
        .bind(route.id.to_string()).bind(owner_id.to_string()).execute(&mut observer).await;
    assert!(
        attempted.is_err(),
        "managed ownership must enforce its composite tenant FK"
    );
}

#[tokio::test]
async fn sqlite_concurrent_reconciliation_has_one_owned_route_per_stable_key() {
    let (state, _directory) = state().await;
    exercise_concurrency(&state, "managed-concurrent").await;
}

#[tokio::test]
async fn postgres_concurrent_reconciliation_has_one_owned_route_per_stable_key() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let state = AppState::initialize(Config::for_test(url)).await.unwrap();
    exercise_concurrency(&state, &format!("managed-concurrent-{}", Uuid::now_v7())).await;
}

#[tokio::test]
async fn endpoint_requires_both_scopes_and_enforces_tenant_boundaries() {
    let (state, _directory) = state().await;
    let account_a = account(&state, "tenant-a", "http://127.0.0.1:18081").await;
    let account_b = account(&state, "tenant-b", "http://127.0.0.1:18081").await;
    for (name, scopes) in [
        ("single-scope-providers", vec!["providers:write"]),
        ("single-scope-routes", vec!["routes:write"]),
    ] {
        let token = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: name.into(),
                    scopes: scopes.into_iter().map(str::to_owned).collect(),
                    tenant_external_id: Some("tenant-a".into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            request(&state, account_a, &token.token, "sync-routes")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    let token = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "tenant-a-sync".into(),
                scopes: vec!["providers:write".into(), "routes:write".into()],
                tenant_external_id: Some("tenant-a".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(
        request(&state, account_b, &token.token, "sync-routes")
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let models = publish(&state, account_b, "tenant-b", &["private"]).await;
    assert!(matches!(
        state
            .db
            .reconcile_managed_model_routes(account_b, "tenant-a", 1, &models)
            .await,
        Err(AppError::NotFound)
    ));
    assert!(
        state
            .db
            .list_model_routes(Some("tenant-a"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn refresh_only_endpoint_keeps_its_existing_route_lifecycle_contract() {
    let (state, _directory) = state().await;
    let server = MockServer::start().await;
    let tenant = "managed-refresh-only";
    let account = account(&state, tenant, &server.uri()).await;
    let models = publish(&state, account, tenant, &["old"]).await;
    state
        .db
        .reconcile_managed_model_routes(account, tenant, 1, &models)
        .await
        .unwrap();
    serve(&server, json!({"data": []})).await;
    let (status, result) = request(&state, account, &state.config.service_token, "sync").await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert!(result.get("routes").is_none());
    assert_eq!(result["status"], "ready");
    assert!(state.db.list_model_routes(Some(tenant)).await.unwrap()[0].enabled);
}
