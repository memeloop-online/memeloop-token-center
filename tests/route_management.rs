use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{
        CreateGroupInput, CreateKeyInput, CreateModelRouteInput, CreateServiceTokenInput,
        CreateUpstreamAccountInput, FinishRequest, GroupKind, NewRequest,
        ReplaceCredentialRoutingInput, ReplaceGroupMembersInput,
    },
    model::KeyPolicy,
    provider::{ModelRouteView, UpstreamCredential},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

async fn json_request(
    state: &AppState,
    method: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let body = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(serde_json::to_vec(&body).unwrap())
    } else {
        Body::empty()
    };
    let response = api::router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let is_json = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/json"));
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else if is_json {
        serde_json::from_slice(&bytes).unwrap()
    } else {
        Value::String(String::from_utf8_lossy(&bytes).into_owned())
    };
    (status, value)
}

fn route_from(value: Value) -> ModelRouteView {
    serde_json::from_value(value).unwrap()
}

async fn exercise_archived_route_delete_preserving_history(state: &AppState, tenant: &str) {
    let pepper = state.config.key_pepper.as_bytes();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: "archived-delete-history".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://upstream.example.test"}),
                credential: UpstreamCredential::ApiKey {
                    value: "not-a-real-secret".into(),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let key = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "archived-delete-member".into(),
                alias: "archived-delete-history".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let authenticated_key = state.db.authenticate_key(&key.key, pepper).await.unwrap();
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "archived-delete-manager".into(),
                scopes: vec!["routes:read".into(), "routes:write".into()],
                tenant_external_id: Some(tenant.into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.into(),
            public_model: "archived-delete-public".into(),
            upstream_account_id: upstream.id,
            upstream_model: "archived-delete-upstream".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let price = state
        .db
        .upsert_model_price("archived-delete-public", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let reservation = state
        .db
        .reserve_usage(&authenticated_key, &price, 11, 7)
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    state
        .db
        .record_request_started(NewRequest {
            request_id,
            key_id: authenticated_key.key_id,
            tenant_id: authenticated_key.tenant_id,
            protocol: "openai-chat".into(),
            model: "archived-delete-public".into(),
            request_object: "inline-json:{}".into(),
            reservation_id: reservation.id,
            upstream_account_id: Some(upstream.id),
            model_route_id: Some(route.id),
        })
        .await
        .unwrap();
    let cost = state.db.settle_usage(&reservation, 11, 7).await.unwrap();
    state
        .db
        .record_request_finished(FinishRequest {
            first_output_ms: None,
            generation_duration_ms: None,
            request_id,
            status_code: 200,
            duration_ms: 42,
            input_tokens: 11,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 7,
            service_tier: None,
            cost_micros: cost,
            error_code: None,
            response_object: "inline-json:{}".into(),
        })
        .await
        .unwrap();
    let route = state
        .db
        .set_model_route_enabled(route.id, tenant, false, route.updated_at)
        .await
        .unwrap();
    let (status, _) = json_request(
        state,
        "POST",
        &format!("/internal/v1/model-routes/{}/archive", route.id),
        &service.token,
        Some(json!({
            "tenant_external_id": tenant,
            "expected_updated_at": route.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let archived_path = format!(
        "/internal/v1/archived-model-routes/{}?tenant_external_id={tenant}",
        route.id
    );
    let (status, audit) = json_request(state, "GET", &archived_path, &service.token, None).await;
    assert_eq!(status, StatusCode::OK);
    let archived_version = audit["archived_at"].as_i64().unwrap();
    let delete_path = format!(
        "/internal/v1/model-routes/{}?tenant_external_id={tenant}&expected_updated_at=",
        route.id
    );
    let (status, _) = json_request(
        state,
        "DELETE",
        &format!("{delete_path}{}", archived_version - 1),
        &service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    for _ in 0..2 {
        let (status, _) = json_request(
            state,
            "DELETE",
            &format!("{delete_path}{archived_version}"),
            &service.token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let observer = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    let remaining_route: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM model_routes WHERE id = $1")
            .bind(route.id.to_string())
            .fetch_one(&observer)
            .await
            .unwrap();
    assert_eq!(remaining_route, 0);
    let history = state
        .db
        .list_requests(authenticated_key.key_id, 20)
        .await
        .unwrap();
    let historical = history
        .iter()
        .find(|request| request.request_id == request_id)
        .unwrap();
    assert_eq!(historical.route_id, Some(route.id));
    assert_eq!(historical.input_tokens, 11);
    assert_eq!(historical.output_tokens, 7);
    assert!(!historical.cost.is_empty());
    let stored_history: (String, i64, i64) = sqlx::query_as(
        "SELECT model_route_id, input_tokens + output_tokens, cost_micros FROM request_records WHERE id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&observer)
    .await
    .unwrap();
    assert_eq!(stored_history, (route.id.to_string(), 18, cost));
    let stored_settlement: (String, i64) =
        sqlx::query_as("SELECT status, actual_micros FROM usage_reservations WHERE id = $1")
            .bind(reservation.id.to_string())
            .fetch_one(&observer)
            .await
            .unwrap();
    assert_eq!(stored_settlement, ("settled".into(), cost));
    let (status, _) = json_request(state, "GET", &archived_path, &service.token, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn sqlite_archived_route_delete_preserves_history() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("archived-route-delete.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    exercise_archived_route_delete_preserving_history(&state, "archived-delete-sqlite").await;
}

#[tokio::test]
async fn postgres_archived_route_delete_preserves_history() {
    let Ok(database_url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        eprintln!("skipping PostgreSQL archived route deletion: MTC_TEST_POSTGRES_URL is unset");
        return;
    };
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let tenant = format!("archived-delete-postgres-{}", Uuid::now_v7());
    exercise_archived_route_delete_preserving_history(&state, &tenant).await;
}

#[tokio::test]
async fn route_mutations_are_scoped_optimistic_idempotent_and_history_safe() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("route-management.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let key = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "route-tenant-a".into(),
                principal_external_id: "member-a".into(),
                alias: "route-history".into(),
                currency: "USD".into(),
                policy: KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "route-tenant-b".into(),
                principal_external_id: "member-b".into(),
                alias: "tenant-anchor".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "route-tenant-a".into(),
                name: "unified-api-or-oauth-upstream".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://upstream.example.test"}),
                credential: UpstreamCredential::ApiKey {
                    value: "not-a-real-secret".into(),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: "route-tenant-a".into(),
            public_model: "public-a".into(),
            upstream_account_id: upstream.id,
            upstream_model: "upstream-a".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let tenant_service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "route-manager-a".into(),
                scopes: vec!["routes:read".into(), "routes:write".into()],
                tenant_external_id: Some("route-tenant-a".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let read_only_service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "route-reader-a".into(),
                scopes: vec!["routes:read".into()],
                tenant_external_id: Some("route-tenant-a".into()),
            },
            pepper,
        )
        .await
        .unwrap();

    let (status, routing) = json_request(
        &state,
        "GET",
        &format!(
            "/internal/v1/model-routes/{}/routing?tenant_external_id=route-tenant-a",
            route.id
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let grant_revision = routing["grant_revision"].as_i64().unwrap();

    let (status, _) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", route.id),
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-b",
            "enabled": false,
            "expected_updated_at": route.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", route.id),
        &read_only_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "enabled": false,
            "expected_updated_at": route.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let update = json!({
        "tenant_external_id": "route-tenant-a",
        "public_model": "public-a-v2",
        "upstream_account_ids": [upstream.id],
        "upstream_model": "upstream-a-v2",
        "protocol": "openai",
        "priority": 10,
        "context_window": 98304,
        "custom_model_confirmed": true,
        "expected_updated_at": route.updated_at,
        "expected_grant_revision": grant_revision
    });
    let (status, value) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/model-routes/{}", route.id),
        &tenant_service.token,
        Some(update.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let updated = route_from(value);
    assert_eq!(updated.context_window, Some(98_304));
    assert!(updated.updated_at > route.updated_at);

    let (status, replay) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/model-routes/{}", route.id),
        &tenant_service.token,
        Some(update),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(route_from(replay).updated_at, updated.updated_at);

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/model-routes/{}", route.id),
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "public_model": "stale-change",
            "upstream_account_ids": [upstream.id],
            "upstream_model": "upstream-a-v3",
            "protocol": "openai",
            "priority": 11,
            "custom_model_confirmed": true,
            "expected_updated_at": route.updated_at,
            "expected_grant_revision": grant_revision
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, value) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", route.id),
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "enabled": false,
            "expected_updated_at": updated.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let disabled = route_from(value);
    assert_eq!(disabled.context_window, Some(98_304));

    let (status, _) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/model-routes/{}?tenant_external_id=route-tenant-a&expected_updated_at={}",
            route.id, disabled.updated_at
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/model-routes/{}?tenant_external_id=route-tenant-a&expected_updated_at={}",
            route.id, disabled.updated_at
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let global_create = json!({
        "tenant_external_id": "route-tenant-a",
        "public_model": "global-managed-public",
        "upstream_account_ids": [upstream.id],
        "upstream_model": "global-managed-upstream",
        "protocol": "openai",
        "priority": 12,
        "context_window": 65536,
        "custom_model_confirmed": true
    });
    let mut invalid = global_create.clone();
    invalid["context_window"] = json!(0);
    let (status, _) = json_request(
        &state,
        "POST",
        "/internal/v1/model-routes",
        &state.config.service_token,
        Some(invalid),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, value) = json_request(
        &state,
        "POST",
        "/internal/v1/model-routes",
        &state.config.service_token,
        Some(global_create.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let global_route = route_from(value);
    assert_eq!(global_route.context_window, Some(65_536));
    let (status, replay) = json_request(
        &state,
        "POST",
        "/internal/v1/model-routes",
        &state.config.service_token,
        Some(global_create),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let replay = route_from(replay);
    assert_eq!(replay.id, global_route.id);
    assert_eq!(replay.context_window, global_route.context_window);
    let (status, value) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", global_route.id),
        &state.config.service_token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "enabled": false,
            "expected_updated_at": global_route.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let global_route = route_from(value);
    let (status, _) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/model-routes/{}?tenant_external_id=route-tenant-a&expected_updated_at={}",
            global_route.id, global_route.updated_at
        ),
        &state.config.service_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let historical_route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: "route-tenant-a".into(),
            public_model: "historical-public".into(),
            upstream_account_id: upstream.id,
            upstream_model: "historical-upstream".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let authenticated_key = state.db.authenticate_key(&key.key, pepper).await.unwrap();
    let group = state
        .db
        .create_group(
            GroupKind::Route,
            CreateGroupInput {
                tenant_external_id: "route-tenant-a".into(),
                name: "Retired routes".into(),
            },
        )
        .await
        .unwrap();
    let group = state
        .db
        .replace_group_members(
            GroupKind::Route,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: "route-tenant-a".into(),
                member_ids: vec![historical_route.id],
                expected_updated_at: group.updated_at,
            },
        )
        .await
        .unwrap();
    let initial_routing = state
        .db
        .credential_routing(authenticated_key.key_id, "route-tenant-a")
        .await
        .unwrap();
    let granted_routing = state
        .db
        .replace_credential_routing(
            authenticated_key.key_id,
            ReplaceCredentialRoutingInput {
                tenant_external_id: "route-tenant-a".into(),
                route_ids: vec![historical_route.id],
                route_group_ids: vec![group.id],
                expected_grant_revision: initial_routing.grant_revision,
            },
        )
        .await
        .unwrap();
    assert_eq!(granted_routing.route_ids, [historical_route.id]);
    assert_eq!(granted_routing.route_group_ids, [group.id]);
    assert_eq!(granted_routing.effective_route_ids, [historical_route.id]);
    let historical_route = state
        .db
        .list_model_routes(Some("route-tenant-a"))
        .await
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.id == historical_route.id)
        .unwrap();
    let price = state
        .db
        .upsert_model_price("historical-public", "USD", Decimal::ZERO, Decimal::ZERO)
        .await
        .unwrap();
    let reservation = state
        .db
        .reserve_usage(&authenticated_key, &price, 0, 0)
        .await
        .unwrap();
    state
        .db
        .record_request_started(NewRequest {
            request_id: Uuid::now_v7(),
            key_id: authenticated_key.key_id,
            tenant_id: authenticated_key.tenant_id,
            protocol: "openai-chat".into(),
            model: "historical-public".into(),
            request_object: "inline-json:{}".into(),
            reservation_id: reservation.id,
            upstream_account_id: Some(upstream.id),
            model_route_id: Some(historical_route.id),
        })
        .await
        .unwrap();
    let (status, value) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", historical_route.id),
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "enabled": false,
            "expected_updated_at": historical_route.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let historical_route = route_from(value);
    let archive_path = format!("/internal/v1/model-routes/{}/archive", historical_route.id);
    let archive_body = json!({
        "tenant_external_id": "route-tenant-a",
        "expected_updated_at": historical_route.updated_at
    });
    let (status, _) = json_request(
        &state,
        "POST",
        &archive_path,
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a",
            "expected_updated_at": historical_route.updated_at - 1
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    for _ in 0..2 {
        let (status, _) = json_request(
            &state,
            "POST",
            &archive_path,
            &tenant_service.token,
            Some(archive_body.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let (status, routes) = json_request(
        &state,
        "GET",
        "/internal/v1/model-routes?tenant_external_id=route-tenant-a",
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !routes
            .as_array()
            .unwrap()
            .iter()
            .any(|route| route["id"] == historical_route.id.to_string())
    );
    let (status, audit) = json_request(
        &state,
        "GET",
        &format!(
            "/internal/v1/archived-model-routes/{}?tenant_external_id=route-tenant-a",
            historical_route.id
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(audit["public_model"], historical_route.public_model);
    assert!(audit["archived_at"].as_i64().is_some());
    let history = state
        .db
        .list_requests(authenticated_key.key_id, 10)
        .await
        .unwrap();
    assert!(
        history
            .iter()
            .any(|request| request.route_id == Some(historical_route.id))
    );
    let archived_routing = state
        .db
        .credential_routing(authenticated_key.key_id, "route-tenant-a")
        .await
        .unwrap();
    assert!(archived_routing.route_ids.is_empty());
    assert_eq!(archived_routing.route_group_ids, [group.id]);
    assert!(archived_routing.effective_route_ids.is_empty());
    assert!(archived_routing.grant_revision > granted_routing.grant_revision);
    let archived_group = state
        .db
        .list_groups(GroupKind::Route, "route-tenant-a")
        .await
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.id == group.id)
        .unwrap();
    assert!(archived_group.member_ids.is_empty());
    assert!(archived_group.updated_at > group.updated_at);
    let (status, _) = json_request(
        &state,
        "GET",
        &format!(
            "/internal/v1/archived-model-routes/{}?tenant_external_id=route-tenant-b",
            historical_route.id
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/model-routes/{}", historical_route.id),
        &tenant_service.token,
        Some(json!({
            "tenant_external_id": "route-tenant-a", "enabled": true,
            "expected_updated_at": audit["archived_at"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let regrant = state
        .db
        .replace_credential_routing(
            authenticated_key.key_id,
            ReplaceCredentialRoutingInput {
                tenant_external_id: "route-tenant-a".into(),
                route_ids: vec![historical_route.id],
                route_group_ids: vec![],
                expected_grant_revision: archived_routing.grant_revision,
            },
        )
        .await;
    assert!(matches!(
        regrant,
        Err(memeloop_token_center::error::AppError::NotFound)
    ));
    let reassociation = state
        .db
        .replace_group_members(
            GroupKind::Route,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: "route-tenant-a".into(),
                member_ids: vec![historical_route.id],
                expected_updated_at: archived_group.updated_at,
            },
        )
        .await;
    assert!(matches!(
        reassociation,
        Err(memeloop_token_center::error::AppError::NotFound)
    ));
    state
        .db
        .replace_credential_routing(
            authenticated_key.key_id,
            ReplaceCredentialRoutingInput {
                tenant_external_id: "route-tenant-a".into(),
                route_ids: vec![],
                route_group_ids: vec![],
                expected_grant_revision: archived_routing.grant_revision,
            },
        )
        .await
        .unwrap();
    state
        .db
        .delete_group(
            GroupKind::Route,
            group.id,
            "route-tenant-a",
            archived_group.updated_at,
        )
        .await
        .unwrap();

    let deleted_route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: "route-tenant-a".into(),
            public_model: "deleted-historical-public".into(),
            upstream_account_id: upstream.id,
            upstream_model: "deleted-historical-upstream".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let deleted_price = state
        .db
        .upsert_model_price(
            "deleted-historical-public",
            "USD",
            Decimal::ONE,
            Decimal::ONE,
        )
        .await
        .unwrap();
    let deleted_reservation = state
        .db
        .reserve_usage(&authenticated_key, &deleted_price, 11, 7)
        .await
        .unwrap();
    let deleted_request_id = Uuid::now_v7();
    state
        .db
        .record_request_started(NewRequest {
            request_id: deleted_request_id,
            key_id: authenticated_key.key_id,
            tenant_id: authenticated_key.tenant_id,
            protocol: "openai-chat".into(),
            model: "deleted-historical-public".into(),
            request_object: "inline-json:{}".into(),
            reservation_id: deleted_reservation.id,
            upstream_account_id: Some(upstream.id),
            model_route_id: Some(deleted_route.id),
        })
        .await
        .unwrap();
    let deleted_cost = state
        .db
        .settle_usage(&deleted_reservation, 11, 7)
        .await
        .unwrap();
    state
        .db
        .record_request_finished(FinishRequest {
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: deleted_request_id,
            status_code: 200,
            duration_ms: 42,
            input_tokens: 11,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 7,
            service_tier: None,
            cost_micros: deleted_cost,
            error_code: None,
            response_object: "inline-json:{}".into(),
        })
        .await
        .unwrap();
    let deleted_route = state
        .db
        .set_model_route_enabled(
            deleted_route.id,
            "route-tenant-a",
            false,
            deleted_route.updated_at,
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let (status, _) = json_request(
            &state,
            "DELETE",
            &format!(
                "/internal/v1/model-routes/{}?tenant_external_id=route-tenant-a&expected_updated_at={}",
                deleted_route.id, deleted_route.updated_at
            ),
            &tenant_service.token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let observer = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    let remaining_route: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM model_routes WHERE id = $1")
            .bind(deleted_route.id.to_string())
            .fetch_one(&observer)
            .await
            .unwrap();
    assert_eq!(remaining_route, 0);
    let history = state
        .db
        .list_requests(authenticated_key.key_id, 20)
        .await
        .unwrap();
    let historical = history
        .iter()
        .find(|request| request.request_id == deleted_request_id)
        .unwrap();
    assert_eq!(historical.route_id, Some(deleted_route.id));
    assert_eq!(historical.input_tokens, 11);
    assert_eq!(historical.output_tokens, 7);
    assert!(!historical.cost.is_empty());
    let stored_history: (String, i64, i64) = sqlx::query_as(
        "SELECT model_route_id, input_tokens + output_tokens, cost_micros FROM request_records WHERE id = $1",
    )
    .bind(deleted_request_id.to_string())
    .fetch_one(&observer)
    .await
    .unwrap();
    assert_eq!(
        stored_history,
        (deleted_route.id.to_string(), 18, deleted_cost)
    );
    let stored_settlement: (String, i64) =
        sqlx::query_as("SELECT status, actual_micros FROM usage_reservations WHERE id = $1")
            .bind(deleted_reservation.id.to_string())
            .fetch_one(&observer)
            .await
            .unwrap();
    assert_eq!(stored_settlement, ("settled".into(), deleted_cost));
    let (status, _) = json_request(
        &state,
        "GET",
        &format!(
            "/internal/v1/archived-model-routes/{}?tenant_external_id=route-tenant-a",
            deleted_route.id
        ),
        &tenant_service.token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
