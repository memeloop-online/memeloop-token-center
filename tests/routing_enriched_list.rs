use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{CreateKeyInput, CreateServiceTokenInput, CreateUpstreamAccountInput},
    model::KeyPolicy,
    provider::UpstreamCredential,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn request_json(
    state: &AppState,
    method: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let body = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(serde_json::to_vec(&body).expect("serialize request body"))
        }
        None => Body::empty(),
    };
    let response = api::router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(request.body(body).expect("build request"))
        .await
        .expect("control response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("bounded response body");
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("JSON response body")
    };
    (status, body)
}

fn strings(value: &Value, field: &str) -> Vec<String> {
    value[field]
        .as_array()
        .unwrap_or_else(|| panic!("{field} must be an array"))
        .iter()
        .map(|item| {
            item.as_str()
                .unwrap_or_else(|| panic!("{field} item must be a string"))
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn model_route_list_batches_enrichment_and_keeps_tenants_isolated() {
    let directory = tempfile::tempdir().expect("routing list directory");
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("routing-list.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .expect("routing list state");
    let pepper = state.config.key_pepper.as_bytes();

    let account_a = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "list-tenant-a".to_owned(),
                name: "account-a".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({
                    "base_url": "http://127.0.0.1:18101",
                    "network_scope": "private"
                }),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .expect("tenant A account");
    let account_b = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "list-tenant-b".to_owned(),
                name: "account-b".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({
                    "base_url": "http://127.0.0.1:18102",
                    "network_scope": "private"
                }),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .expect("tenant B account");
    let key_a = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "list-tenant-a".to_owned(),
                principal_external_id: "member-a".to_owned(),
                alias: "member-a".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .expect("tenant A credential");
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "routing-list-manager".to_owned(),
                scopes: vec!["routes:read".to_owned(), "routes:write".to_owned()],
                tenant_external_id: None,
            },
            pepper,
        )
        .await
        .expect("global service credential");

    let (status, included_group) = request_json(
        &state,
        "POST",
        "/internal/v1/provider-groups",
        &service.token,
        Some(json!({"tenant_external_id": "list-tenant-a", "name": "included"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{included_group}");
    let included_group_id = included_group["id"].as_str().expect("included group id");
    let (status, body) = request_json(
        &state,
        "PUT",
        &format!("/internal/v1/provider-groups/{included_group_id}/members"),
        &service.token,
        Some(json!({
            "tenant_external_id": "list-tenant-a",
            "member_ids": [account_a.id],
            "expected_updated_at": included_group["updated_at"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, excluded_group) = request_json(
        &state,
        "POST",
        "/internal/v1/provider-groups",
        &service.token,
        Some(json!({"tenant_external_id": "list-tenant-a", "name": "excluded"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{excluded_group}");
    let excluded_group_id = excluded_group["id"].as_str().expect("excluded group id");

    let (status, route_a) = request_json(
        &state,
        "POST",
        "/internal/v1/model-routes",
        &service.token,
        Some(json!({
            "tenant_external_id": "list-tenant-a",
            "public_model": "public-a",
            "upstream_account_ids": [account_a.id],
            "included_provider_group_ids": [included_group_id],
            "excluded_provider_group_ids": [excluded_group_id],
            "route_group_names": ["route-group-a"],
            "granted_credential_ids": [key_a.key_id],
            "upstream_model": "custom-a",
            "upstream_models_by_account": {(account_a.id.to_string()): "account-a-only"},
            "custom_model_confirmed_accounts": [account_a.id],
            "protocol": "generation",
            "priority": 0,
            "custom_model_confirmed": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{route_a}");

    let (status, route_b) = request_json(
        &state,
        "POST",
        "/internal/v1/model-routes",
        &service.token,
        Some(json!({
            "tenant_external_id": "list-tenant-b",
            "public_model": "public-b",
            "upstream_account_ids": [account_b.id],
            "upstream_model": "custom-b",
            "protocol": "openai",
            "priority": 0,
            "custom_model_confirmed": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{route_b}");

    let (status, listed) = request_json(
        &state,
        "GET",
        "/internal/v1/model-routes?tenant_external_id=list-tenant-a&limit=100",
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let listed = listed.as_array().expect("route list");
    assert_eq!(listed.len(), 1, "tenant filter must scope the base page");
    let listed = &listed[0];
    assert_eq!(listed["id"], route_a["id"]);
    assert_eq!(listed["upstream_model"], "custom-a");
    assert_eq!(
        listed["upstream_models_by_account"],
        json!({(account_a.id.to_string()): "account-a-only"})
    );
    assert_ne!(listed["id"], route_b["id"]);
    assert_eq!(
        strings(listed, "upstream_account_ids"),
        [account_a.id.to_string()]
    );
    assert_eq!(
        strings(listed, "included_provider_group_ids"),
        [included_group_id]
    );
    assert_eq!(
        strings(listed, "excluded_provider_group_ids"),
        [excluded_group_id]
    );
    assert_eq!(
        strings(listed, "granted_credential_ids"),
        [key_a.key_id.to_string()]
    );
    assert_eq!(
        strings(listed, "candidate_upstream_account_ids"),
        [account_a.id.to_string()]
    );
    assert_eq!(listed["custom_model_confirmed"], true);
    assert_eq!(
        listed["custom_model_confirmed_accounts"],
        json!([account_a.id])
    );
    assert!(listed["grant_revision"].is_i64());
    assert_eq!(strings(listed, "route_group_ids").len(), 1);
    assert!(listed.get("credential_group_ids").is_none());
    assert!(!listed.to_string().contains(&account_b.id.to_string()));

    let route_id = listed["id"].as_str().unwrap();
    let path = format!("/internal/v1/model-routes/{route_id}/routing");
    // Lose eligibility for B while group model A is still explicitly confirmed.
    let tenant_id = serde_json::from_value(listed["tenant_id"].clone()).unwrap();
    let reload = || {
        state
            .db
            .reload_persisted_generation_upstream(tenant_id, "public-a", account_a.id, pepper)
    };
    assert_eq!(
        reload().await.unwrap().unwrap().upstream_model,
        "account-a-only"
    );
    assert_eq!(
        state
            .db
            .configured_upstream_model_ids(account_a.id)
            .await
            .unwrap(),
        vec!["account-a-only"]
    );
    let inspection = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query("UPDATE model_route_upstream_accounts SET catalog_policy = 'required' WHERE model_route_id = $1")
        .bind(route_id)
        .execute(&inspection)
        .await
        .unwrap();
    inspection.close().await;
    assert!(reload().await.unwrap().is_none());
    let routing = state
        .db
        .route_routing(route_id.parse().unwrap(), "list-tenant-a")
        .await
        .unwrap();
    assert!(routing.candidate_upstream_account_ids.is_empty());
    assert!(routing.custom_model_confirmed);
    assert!(routing.custom_model_confirmed_accounts.is_empty());
    let candidates = state
        .db
        .list_authorized_upstream_candidates_with_hint(
            key_a.key_id,
            tenant_id,
            "public-a",
            "generation",
            memeloop_token_center::db::RouteSelectionOptions {
                request_endpoint: None,
                upstream_account_hint: Some(account_a.id),
                avoid_route_account: None,
                selection_seed: uuid::Uuid::now_v7(),
            },
        )
        .await
        .unwrap();
    assert!(
        candidates.is_empty(),
        "fallback must not revive group model A"
    );
    let mut edit = json!({
        "tenant_external_id": "list-tenant-a",
        "upstream_account_ids": listed["upstream_account_ids"],
        "included_provider_group_ids": listed["included_provider_group_ids"],
        "excluded_provider_group_ids": listed["excluded_provider_group_ids"],
        "route_group_ids": listed["route_group_ids"],
        "granted_credential_ids": listed["granted_credential_ids"],
        "expected_updated_at": listed["updated_at"],
        "expected_grant_revision": listed["grant_revision"],
        "custom_model_confirmed": true,
        "upstream_models_by_account": {(account_b.id.to_string()): "unselected"}
    });
    let (status, _) = request_json(&state, "PUT", &path, &service.token, Some(edit.clone())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    edit["upstream_models_by_account"] = listed["upstream_models_by_account"].clone();
    // Default confirmation alone cannot authorize the missing override.
    let (status, _) = request_json(&state, "PUT", &path, &service.token, Some(edit.clone())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    edit["custom_model_confirmed_accounts"] = json!([account_a.id]);
    edit["upstream_models_by_account"] = json!({});
    let (status, _) = request_json(&state, "PUT", &path, &service.token, Some(edit.clone())).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "default is not an override"
    );
    edit["upstream_models_by_account"] = listed["upstream_models_by_account"].clone();
    edit["custom_model_confirmed"] = json!(false);
    let (status, scoped) =
        request_json(&state, "PUT", &path, &service.token, Some(edit.clone())).await;
    assert_eq!(status, StatusCode::OK, "{scoped}");
    assert_eq!(scoped["custom_model_confirmed"], false);
    assert_eq!(
        scoped["custom_model_confirmed_accounts"],
        json!([account_a.id])
    );
    edit["expected_updated_at"] = scoped["updated_at"].clone();
    edit["expected_grant_revision"] = scoped["grant_revision"].clone();
    edit["custom_model_confirmed"] = json!(true);
    edit["upstream_models_by_account"] = json!({});
    edit["custom_model_confirmed_accounts"] = json!([]);
    let (status, saved) = request_json(&state, "PUT", &path, &service.token, Some(edit)).await;
    assert_eq!(status, StatusCode::OK, "{saved}");
    assert_eq!(saved["upstream_models_by_account"], json!({}));
    assert_eq!(
        saved["granted_credential_ids"],
        listed["granted_credential_ids"]
    );
}

#[tokio::test]
async fn filter_model_names_are_distinct_bounded_literal_and_tenant_scoped() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("filter-names.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let mut accounts = Vec::new();
    for (tenant, name) in [
        ("names-a", "first"),
        ("names-a", "second"),
        ("names-b", "foreign"),
    ] {
        accounts.push(state.db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id: tenant.into(), name: name.into(), driver: "http-json".into(),
            config: json!({"base_url":"http://127.0.0.1:18101", "network_scope":"private"}),
            credential: UpstreamCredential::None, oauth_session_id: None,
            oauth_driver: None, oauth_refresh_url: None,
        }, pepper).await.unwrap());
    }
    for (account, name) in [
        (&accounts[0], "gpt-6-astra"),
        (&accounts[1], "gpt-6-astra"),
        (&accounts[0], "gpt-6-astra_100%"),
        (&accounts[0], "gpt-6-astraX100Z"),
        (&accounts[2], "foreign-only"),
    ] {
        state
            .db
            .create_model_route(memeloop_token_center::db::CreateModelRouteInput {
                tenant_external_id: if account.id == accounts[2].id {
                    "names-b"
                } else {
                    "names-a"
                }
                .into(),
                public_model: name.into(),
                upstream_account_id: account.id,
                upstream_model: "native".into(),
                protocol: "openai".into(),
                priority: 0,
            })
            .await
            .unwrap();
    }
    // Suggestions remain usable when accounts/routes cannot serve new traffic.
    let inspection = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query(
        "UPDATE model_routes SET enabled = 0, archived_at = 1 WHERE public_model = 'gpt-6-astra'",
    )
    .execute(&inspection)
    .await
    .unwrap();
    sqlx::query("UPDATE upstream_accounts SET status = 'disabled'")
        .execute(&inspection)
        .await
        .unwrap();
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "names-reader".into(),
                scopes: vec!["routes:read".into()],
                tenant_external_id: Some("names-a".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let (status, names) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names?search=ASTRA&limit=100",
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{names}");
    assert_eq!(
        names,
        json!(["gpt-6-astra", "gpt-6-astraX100Z", "gpt-6-astra_100%"])
    );
    let (status, names) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names?search=_100%25",
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{names}");
    assert_eq!(names, json!(["gpt-6-astra_100%"]));
    let (_, names) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names?limit=1",
        &service.token,
        None,
    )
    .await;
    assert_eq!(names.as_array().unwrap().len(), 1);
    let (status, _) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names?tenant_external_id=names-b",
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names?search=%0A",
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let path = format!("/internal/v1/filter-model-names?search={}", "a".repeat(201));
    let (status, _) = request_json(&state, "GET", &path, &service.token, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = request_json(
        &state,
        "GET",
        "/internal/v1/filter-model-names",
        "invalid-token",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
