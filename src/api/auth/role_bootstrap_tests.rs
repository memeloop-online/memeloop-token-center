use super::*;
use crate::{
    api::{router_for_role, tests::test_state},
    config::RuntimeRole,
    db::{CreateKeyInput, CreateServiceTokenInput},
    model::KeyPolicy,
};
use rust_decimal::Decimal;
use std::sync::Arc;
use tower::ServiceExt;

fn authenticated_get(path: &str, token: &str) -> Request {
    Request::get(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn bootstrap_requires_an_explicit_control_serving_role() {
    let (mut state, _directory) = test_state().await;
    for configured in [
        "isolated-custom-bootstrap-token-at-least-32-bytes",
        DISABLED_BOOTSTRAP_SERVICE_TOKENS[0],
        DISABLED_BOOTSTRAP_SERVICE_TOKENS[1],
    ] {
        Arc::make_mut(&mut state.config).service_token = configured.to_owned();
        for role in [None, Some(RuntimeRole::Gateway), Some(RuntimeRole::Worker)] {
            state.service_auth_role = role;
            let request = authenticated_get("/metrics", configured);
            assert!(matches!(
                authenticated_service(request.headers(), &state).await,
                Err(AppError::Unauthorized)
            ));
        }
    }
}

#[tokio::test]
async fn disabled_literals_cannot_bootstrap_even_on_control_or_all() {
    let (mut state, _directory) = test_state().await;
    for disabled in DISABLED_BOOTSTRAP_SERVICE_TOKENS {
        Arc::make_mut(&mut state.config).service_token = disabled.to_owned();
        for role in [RuntimeRole::Gateway, RuntimeRole::Control, RuntimeRole::All] {
            let application = router_for_role(state.clone(), role);
            let response = application
                .clone()
                .oneshot(authenticated_get("/metrics", disabled))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            let response = application
                .oneshot(authenticated_get("/internal/v1/keys", disabled))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if role.serves_control() {
                    StatusCode::UNAUTHORIZED
                } else {
                    StatusCode::NOT_FOUND
                }
            );
        }
    }
}

#[tokio::test]
async fn disabled_literal_matching_does_not_reject_similar_control_tokens() {
    let (mut state, _directory) = test_state().await;
    for disabled in DISABLED_BOOTSTRAP_SERVICE_TOKENS {
        for configured in [format!("{disabled}-custom"), format!("custom-{disabled}")] {
            Arc::make_mut(&mut state.config).service_token = configured.clone();
            for role in [RuntimeRole::Control, RuntimeRole::All] {
                let application = router_for_role(state.clone(), role);
                for path in ["/metrics", "/internal/v1/keys"] {
                    let response = application
                        .clone()
                        .oneshot(authenticated_get(path, &configured))
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::OK);
                }
            }
        }
    }
}

#[tokio::test]
async fn router_role_is_local_and_control_bootstrap_remains_valid() {
    let (state, _directory) = test_state().await;
    let token = state.config.service_token.clone();
    let gateway = router_for_role(state.clone(), RuntimeRole::Gateway);
    for role in [RuntimeRole::Control, RuntimeRole::All] {
        let application = router_for_role(state.clone(), role);
        for path in ["/metrics", "/internal/v1/keys"] {
            let response = application
                .clone()
                .oneshot(authenticated_get(path, &token))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let response = gateway
            .clone()
            .oneshot(authenticated_get("/metrics", &token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let worker = router_for_role(state.clone(), RuntimeRole::Worker);
    let response = worker
        .oneshot(authenticated_get("/metrics", &token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(state.service_auth_role, None);
}

#[tokio::test]
async fn gateway_scoped_metrics_identity_is_not_promoted_to_bootstrap() {
    let (mut state, _directory) = test_state().await;
    let issued = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "isolated-gateway-metrics".to_owned(),
                scopes: vec!["metrics:read".to_owned()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    Arc::make_mut(&mut state.config).service_token = issued.token.clone();
    state.service_auth_role = Some(RuntimeRole::Gateway);
    let request = authenticated_get("/metrics", &issued.token);
    let identity = authenticated_service(request.headers(), &state)
        .await
        .unwrap();
    assert_eq!(identity.service_id, Some(issued.service_id));
    assert!(identity.allows("metrics:read"));
    assert!(!identity.allows("keys:write"));
    for configured in [
        issued.token.as_str(),
        DISABLED_BOOTSTRAP_SERVICE_TOKENS[0],
        DISABLED_BOOTSTRAP_SERVICE_TOKENS[1],
    ] {
        Arc::make_mut(&mut state.config).service_token = configured.to_owned();
        let response = router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(authenticated_get("/metrics", &issued.token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    state
        .db
        .set_service_token_status(issued.service_id, "revoked")
        .await
        .unwrap();
    let response = router_for_role(state, RuntimeRole::Gateway)
        .oneshot(authenticated_get("/metrics", &issued.token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn disabled_bootstrap_configuration_preserves_scoped_control_identity() {
    let (mut state, _directory) = test_state().await;
    let issued = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "isolated-control-metrics".to_owned(),
                scopes: vec!["metrics:read".to_owned()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    for disabled in DISABLED_BOOTSTRAP_SERVICE_TOKENS {
        Arc::make_mut(&mut state.config).service_token = disabled.to_owned();
        for role in [RuntimeRole::Control, RuntimeRole::All] {
            let application = router_for_role(state.clone(), role);
            let response = application
                .clone()
                .oneshot(authenticated_get("/metrics", &issued.token))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let response = application
                .oneshot(authenticated_get("/internal/v1/keys", &issued.token))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }
}

#[tokio::test]
async fn gateway_metrics_still_requires_active_metrics_scope() {
    let (state, _directory) = test_state().await;
    let issued = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "isolated-non-metrics-service".to_owned(),
                scopes: vec!["keys:read".to_owned()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let application = router_for_role(state.clone(), RuntimeRole::Gateway);
    let response = application
        .clone()
        .oneshot(authenticated_get("/metrics", &issued.token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = application
        .oneshot(authenticated_get("/metrics", "invalid-service-credential"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn gateway_client_key_authentication_does_not_use_bootstrap() {
    let (mut state, _directory) = test_state().await;
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "isolated-role-client".to_owned(),
                principal_external_id: "isolated-role-client".to_owned(),
                alias: "isolated-role-client".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    for disabled in DISABLED_BOOTSTRAP_SERVICE_TOKENS {
        Arc::make_mut(&mut state.config).service_token = disabled.to_owned();
        let application = router_for_role(state.clone(), RuntimeRole::Gateway);
        let response = application
            .clone()
            .oneshot(authenticated_get("/v1/models", &issued.key))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = application
            .oneshot(authenticated_get("/v1/models", disabled))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}

#[test]
fn chart_disabled_tokens_are_the_reserved_non_authenticating_values() {
    let templates = [
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/charts/memeloop-token-center/templates/deployment.yaml"
        )),
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/charts/memeloop-token-center/templates/migration-job.yaml"
        )),
    ];
    for (template, disabled) in templates.into_iter().zip(DISABLED_BOOTSTRAP_SERVICE_TOKENS) {
        assert!(template.contains(&format!("value: \"{disabled}\"")));
    }
}

#[tokio::test]
async fn client_keys_cannot_authenticate_operator_data() {
    let (state, _directory) = test_state().await;
    let issued = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "operator-boundary-client".to_owned(),
                principal_external_id: "operator-boundary-client".to_owned(),
                alias: "operator-boundary-client".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let application = router_for_role(state, RuntimeRole::All);
    let response = application
        .clone()
        .oneshot(authenticated_get("/self/v1/key", &issued.key))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    for path in [
        "/internal/v1/tenants",
        "/internal/v1/requests",
        "/internal/v1/stats",
        "/internal/v1/keys",
    ] {
        let response = application
            .clone()
            .oneshot(authenticated_get(path, &issued.key))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
        let response = application
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
    }
}

#[tokio::test]
async fn operator_service_credentials_keep_scope_and_tenant_boundaries() {
    let (state, _directory) = test_state().await;
    state
        .db
        .create_tenant("operator-boundary-tenant", None)
        .await
        .unwrap();
    state
        .db
        .create_tenant("another-tenant", None)
        .await
        .unwrap();
    let issued = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "operator-boundary-reader".to_owned(),
                scopes: vec!["requests:read".to_owned(), "tenants:read".to_owned()],
                tenant_external_id: Some("operator-boundary-tenant".to_owned()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let application = router_for_role(state, RuntimeRole::Control);
    for path in [
        "/internal/v1/tenants",
        "/internal/v1/requests?tenant_external_id=operator-boundary-tenant",
    ] {
        let response = application
            .clone()
            .oneshot(authenticated_get(path, &issued.token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
    }
    for path in [
        "/internal/v1/requests?tenant_external_id=another-tenant",
        "/internal/v1/tenant-management?external_id=operator-boundary-tenant",
        "/internal/v1/keys",
    ] {
        let response = application
            .clone()
            .oneshot(authenticated_get(path, &issued.token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
    }
    for (id, count) in [("operator-boundary-tenant", 1), ("another-tenant", 0)] {
        let uri = format!("/internal/v1/tenants?external_id={id}&active_only=false");
        let response = application
            .clone()
            .oneshot(authenticated_get(&uri, &issued.token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(rows.len(), count);
        assert!(rows.iter().all(|row| row["external_id"] == id));
    }
    for invalid in [
        "other&after_external_id=a",
        "",
        "%20",
        "a%00b",
        &"a".repeat(201),
    ] {
        let uri = format!("/internal/v1/tenants?external_id={invalid}");
        let response = application
            .clone()
            .oneshot(authenticated_get(&uri, &issued.token))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
    }
}

#[tokio::test]
async fn operator_bootstrap_is_not_rejected_by_client_credential_shape() {
    let (mut state, _directory) = test_state().await;
    let token = "mtc_0123456789abcdef0123456789abcdef_synthetic-bootstrap-material-at-least-32";
    Arc::make_mut(&mut state.config).service_token = token.to_owned();
    let response = router_for_role(state, RuntimeRole::Control)
        .oneshot(authenticated_get("/internal/v1/tenants", token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}
