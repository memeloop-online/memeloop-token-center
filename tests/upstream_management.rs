use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{
        ClaimUpstreamOAuthRefreshResult, CreateModelRouteInput, CreateRoutedModelRouteInput,
        CreateServiceTokenInput, CreateUpstreamAccountInput, Database,
        ReauthorizeUpstreamAccountInput,
    },
    provider::{UpstreamAccountView, UpstreamCredential},
};
use serde_json::{Value, json};
use sqlx::Row;
use tower::ServiceExt;
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header as matches_header, method, path},
};

async fn json_request(
    state: &AppState,
    method_name: &str,
    path: &str,
    token: &str,
    idempotency_key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method_name)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    if let Some(idempotency_key) = idempotency_key {
        builder = builder.header("idempotency-key", idempotency_key);
    }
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
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

fn contains_proxy_port(value: &Value, proxy_port: u16) -> bool {
    let port = proxy_port.to_string();
    match value {
        Value::Object(fields) => fields.iter().any(|(name, value)| {
            let port_field = name == "port" || name.ends_with("_port") || name.ends_with("Port");
            (port_field
                && (value.as_u64() == Some(u64::from(proxy_port))
                    || value.as_str() == Some(port.as_str())))
                || contains_proxy_port(value, proxy_port)
        }),
        Value::Array(values) => values
            .iter()
            .any(|value| contains_proxy_port(value, proxy_port)),
        Value::String(text) => {
            let address_port = format!(":{port}");
            text.match_indices(&address_port).any(|(offset, matched)| {
                text[offset + matched.len()..]
                    .chars()
                    .next()
                    .is_none_or(|character| {
                        !character.is_ascii_alphanumeric() && !matches!(character, '_' | '-')
                    })
            })
        }
        _ => false,
    }
}

#[tokio::test]
async fn providers_read_refresh_metadata_is_scoped_optional_and_non_blocking() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("refresh-read-write.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let mut selected = None;
    for tenant in ["refresh-visible", "refresh-hidden"] {
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: format!("Account {tenant}"),
                    driver: "http-json".into(),
                    config: json!({"base_url":"https://example.test"}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "read-write-fixture-access".into(),
                        refresh_token: Some("read-write-fixture-refresh".into()),
                        expires_at: Some(10),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some("https://example.test/refresh".into()),
                },
                pepper,
            )
            .await
            .unwrap();
        if tenant == "refresh-visible" {
            selected = Some(account);
        }
    }
    let selected = selected.unwrap();
    state
        .db
        .claim_upstream_oauth_refresh(selected.id, "write-claim", pepper)
        .await
        .unwrap();
    state
        .db
        .mark_upstream_oauth_refresh_request_started(selected.id, "write-claim")
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query(
        "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
    )
    .bind(selected.id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "Read diagnostics only".into(),
                scopes: vec!["providers:read".into()],
                tenant_external_id: Some("refresh-visible".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let (status, listed) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?limit=1",
        &service.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = listed.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], selected.id.to_string());
    assert_eq!(rows[0]["status"], "active");
    assert_eq!(rows[0]["can_refresh"], true);
    assert_eq!(rows[0]["oauth_refresh"]["access_state"], "expired");
    assert_eq!(rows[0]["oauth_refresh"]["refresh_state"], "outcome_unknown");
    assert_eq!(rows[0]["oauth_refresh"]["reauthorization_required"], false);
    assert_eq!(rows[0]["oauth_refresh"]["automatic_refresh_paused"], true);
    for forbidden in [
        "read-write-fixture-access",
        "read-write-fixture-refresh",
        "write-claim",
        "credential_ciphertext",
        "pending_credential_ciphertext",
    ] {
        assert!(!listed.to_string().contains(forbidden));
    }
    let (status, _) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?tenant_external_id=refresh-hidden",
        &service.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    sqlx::query("ALTER TABLE upstream_credentials DROP COLUMN oauth_refresh_diagnostic_json")
        .execute(&pool)
        .await
        .unwrap();
    let (status, listed) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?limit=1",
        &service.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(listed[0].get("oauth_refresh").is_none());
    assert_eq!(listed[0]["can_refresh"], true);
}

#[test]
fn proxy_port_redaction_allows_unrelated_timestamp_uuid_and_fingerprint_digits() {
    let sanitized = json!({
        "created_at": 1791080562194_i64,
        "updated_at": 1791080562276_i64,
        "id": "01a104b8-1080-7860-8cd7-ff659d6feaf1",
        "proxy_fingerprint": "proxy_1080e2c118864822",
        "proxy_scheme": "socks5h",
        "proxy_label": "SOCKS5H private proxy",
        "config": {"base_url": "https://example.test:10800/1080"}
    });
    assert!(sanitized.to_string().contains("1080"));
    assert!(!contains_proxy_port(&sanitized, 1080));
}

#[test]
fn proxy_port_redaction_rejects_address_and_structured_port_leaks() {
    for leaked in [
        json!({"proxy_url": "socks5h://proxy-user:proxy-secret@100.64.0.16:1080"}),
        json!({"address": "redacted.example:1080"}),
        json!({"message": "proxy https://redacted.example:1080/ failed"}),
        json!({"url": "https://redacted.example:1080?query=value"}),
        json!({"url": "https://redacted.example:1080#fragment"}),
        json!({"proxy_port": 1080}),
        json!({"proxy_port": "1080"}),
        json!({"proxyPort": 1080}),
        json!({"proxy": {"port": 1080}}),
        json!({"diagnostics": [{"port": "1080"}]}),
        json!({"diagnostics": ["[::1]:1080"]}),
    ] {
        assert!(contains_proxy_port(&leaked, 1080), "{leaked}");
    }
}

#[tokio::test]
async fn codex_transport_proxy_rotation_is_sanitized_fenced_and_audited() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("codex-transport-proxy.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-tenant".into(),
                name: "Codex fixed upstream".into(),
                driver: "openai-codex".into(),
                config: json!({
                    "base_url": "https://chatgpt.com/backend-api/codex",
                    "network_scope": "public",
                    "reservation_token_bounds": {}
                }),
                credential: UpstreamCredential::OAuth {
                    access_token: "codex-access-secret".into(),
                    refresh_token: Some("codex-refresh-secret".into()),
                    expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: Some(json!({
                        "schema": "openai-codex-oauth-v1",
                        "account_id": "codex-account"
                    })),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let upstream = state
        .db
        .set_upstream_account_status(
            upstream.id,
            "codex-proxy-tenant",
            "disabled",
            upstream.updated_at,
        )
        .await
        .unwrap();
    assert_eq!(upstream.status, "disabled");
    assert!(!upstream.has_proxy);
    assert!(upstream.can_update_transport_proxy);

    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "codex-proxy-manager".into(),
                scopes: vec!["providers:read".into(), "providers:write".into()],
                tenant_external_id: Some("codex-proxy-tenant".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let operator = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "codex-proxy-global-operator".into(),
                scopes: vec!["providers:read".into(), "providers:write".into()],
                tenant_external_id: None,
            },
            pepper,
        )
        .await
        .unwrap();

    let (status, activated) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service.token,
        None,
        Some(json!({
            "tenant_external_id": "codex-proxy-tenant",
            "status": "active",
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(activated["status"], "active");
    assert!(!activated.to_string().contains("codex-access-secret"));

    let proxy_url = "socks5h://proxy-user:proxy-secret@100.64.0.16:1080";
    let rotation = json!({
        "tenant_external_id": "codex-proxy-tenant",
        "proxy_url": proxy_url,
        "expected_updated_at": activated["updated_at"],
        "expected_credential_generation": upstream.credential_generation
    });
    let path = format!("/internal/v1/upstreams/{}/transport-proxy", upstream.id);
    let (status, scoped_rejection) = json_request(
        &state,
        "PUT",
        &path,
        &service.token,
        Some("codex-proxy-scoped-service"),
        Some(rotation.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(!scoped_rejection.to_string().contains("proxy-secret"));

    let (status, rotated_json) = json_request(
        &state,
        "PUT",
        &path,
        &operator.token,
        Some("codex-proxy-rotation-1"),
        Some(rotation.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated_json}");
    let rendered = rotated_json.to_string();
    for secret in [proxy_url, "proxy-user", "proxy-secret", "100.64.0.16"] {
        assert!(!rendered.contains(secret), "{rendered}");
    }
    assert!(!contains_proxy_port(&rotated_json, 1080), "{rendered}");
    let rotated = account(rotated_json);
    assert!(rotated.has_proxy);
    assert!(rotated.can_update_transport_proxy);
    assert_eq!(rotated.proxy_scheme.as_deref(), Some("socks5h"));
    assert!(rotated.proxy_remote_dns);
    assert_eq!(
        rotated.proxy_label.as_deref(),
        Some("SOCKS5H private proxy")
    );
    assert!(
        rotated
            .proxy_fingerprint
            .as_deref()
            .unwrap()
            .starts_with("proxy_")
    );
    assert_eq!(
        rotated.credential_generation,
        upstream.credential_generation + 1
    );
    assert!(rotated.updated_at > upstream.updated_at);

    let bypass_proxy = "socks5h://other-user:other-secret@100.64.0.17:1080";
    let (status, bypass_rejection) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &operator.token,
        Some("codex-proxy-generic-credential-bypass"),
        Some(json!({
            "credential": {
                "type": "oauth",
                "access_token": "replacement-access-secret",
                "refresh_token": "replacement-refresh-secret",
                "expires_at": memeloop_token_center::db::unix_millis() + 3_600_000,
                "adapter_state": {
                    "schema": "openai-codex-oauth-v1",
                    "account_id": "codex-account"
                },
                "proxy_url": bypass_proxy,
                "proxy_network_scope": "private"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bypass_rejection}");
    assert!(!bypass_rejection.to_string().contains("other-secret"));

    let (status, token_rotated_json) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &operator.token,
        Some("codex-token-rotation-without-proxy"),
        Some(json!({
            "credential": {
                "type": "oauth",
                "access_token": "rotated-access-secret",
                "refresh_token": "rotated-refresh-secret",
                "expires_at": memeloop_token_center::db::unix_millis() + 3_600_000,
                "adapter_state": {
                    "schema": "openai-codex-oauth-v1",
                    "account_id": "codex-account"
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{token_rotated_json}");
    let token_rotated = account(token_rotated_json);
    assert_eq!(token_rotated.proxy_fingerprint, rotated.proxy_fingerprint);

    let (status, replay_json) = json_request(
        &state,
        "PUT",
        &path,
        &operator.token,
        Some("codex-proxy-rotation-1"),
        Some(rotation),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        account(replay_json).credential_generation,
        rotated.credential_generation
    );

    let (status, listed) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?tenant_external_id=codex-proxy-tenant",
        &service.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed_rendered = listed.to_string();
    assert!(!listed_rendered.contains("proxy-secret"));
    assert!(!listed_rendered.contains("100.64.0.16"));
    let listed = account(listed.as_array().unwrap()[0].clone());
    assert_eq!(listed.proxy_fingerprint, rotated.proxy_fingerprint);
    assert!(!listed.can_update_transport_proxy);

    let (status, _) = json_request(
        &state,
        "PUT",
        &path,
        &operator.token,
        Some("codex-proxy-stale"),
        Some(json!({
            "tenant_external_id": "codex-proxy-tenant",
            "proxy_url": "socks5h://100.64.0.17:1080",
            "expected_updated_at": upstream.updated_at,
            "expected_credential_generation": upstream.credential_generation
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, _) = json_request(
        &state,
        "PUT",
        &path,
        &operator.token,
        Some("codex-proxy-local-dns"),
        Some(json!({
            "tenant_external_id": "codex-proxy-tenant",
            "proxy_url": "socks5://100.64.0.17:1080",
            "expected_updated_at": rotated.updated_at,
            "expected_credential_generation": rotated.credential_generation
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let audit_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    let audit = sqlx::query(
        "SELECT previous_fingerprint, previous_scheme, new_fingerprint, new_scheme, CAST(remote_dns AS BIGINT) AS remote_dns, actor_service_id FROM upstream_transport_proxy_audit WHERE upstream_account_id = $1",
    )
    .bind(upstream.id.to_string())
    .fetch_all(&audit_pool)
    .await
    .unwrap();
    assert_eq!(audit.len(), 1);
    assert!(
        audit[0]
            .try_get::<Option<String>, _>("previous_fingerprint")
            .unwrap()
            .is_none()
    );
    assert!(
        audit[0]
            .try_get::<Option<String>, _>("previous_scheme")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        audit[0].try_get::<String, _>("new_scheme").unwrap(),
        "socks5h"
    );
    assert_eq!(audit[0].try_get::<i64, _>("remote_dns").unwrap(), 1);
    assert_eq!(
        audit[0]
            .try_get::<Option<String>, _>("actor_service_id")
            .unwrap(),
        Some(operator.service_id.to_string())
    );
    for column in ["new_fingerprint", "new_scheme"] {
        let value: String = audit[0].try_get(column).unwrap();
        assert!(!value.contains("proxy-secret"));
        assert!(!value.contains("100.64.0.16"));
    }

    let credential_ciphertext: String = sqlx::query_scalar(
        "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = $1 AND generation = $2",
    )
    .bind(upstream.id.to_string())
    .bind(rotated.credential_generation)
    .fetch_one(&audit_pool)
    .await
    .unwrap();
    assert!(!credential_ciphertext.contains("proxy-secret"));
    assert!(!credential_ciphertext.contains("100.64.0.16"));
}

#[tokio::test]
async fn legacy_invalid_codex_proxy_remains_listable_and_can_be_repaired() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("codex-proxy-repair.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let credential = |proxy_url: &str, proxy_scope| UpstreamCredential::OAuth {
        access_token: "repair-access-secret".into(),
        refresh_token: Some("repair-refresh-secret".into()),
        expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(json!({
            "schema": "openai-codex-oauth-v1",
            "account_id": "repair-account"
        })),
        proxy_url: Some(proxy_url.into()),
        proxy_network_scope: Some(proxy_scope),
    };
    let legacy_proxy = "socks5h://legacy-user:legacy-secret@proxy.example.test:1080";
    let legacy = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-repair-tenant".into(),
                name: "Legacy proxy".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: credential(
                    legacy_proxy,
                    memeloop_token_center::network::OutboundScope::Private,
                ),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let invalid_scope_proxy = "socks5h://100.64.0.22:1080";
    let invalid_scope = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-repair-tenant".into(),
                name: "Invalid proxy scope".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: credential(
                    invalid_scope_proxy,
                    memeloop_token_center::network::OutboundScope::Public,
                ),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let valid = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-repair-tenant".into(),
                name: "Valid proxy".into(),
                driver: "openai-codex".into(),
                config: json!({
                    "base_url": "https://chatgpt.com/backend-api/codex",
                    "network_scope": "public",
                    "reservation_token_bounds": {}
                }),
                credential: credential(
                    "socks5h://100.64.0.20:1080",
                    memeloop_token_center::network::OutboundScope::Private,
                ),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let audit_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query(
        "UPDATE upstream_accounts SET driver = 'openai-codex', config_json = $1 WHERE id = $2",
    )
    .bind(
        json!({
            "base_url": "https://chatgpt.com/backend-api/codex",
            "network_scope": "public",
            "reservation_token_bounds": {}
        })
        .to_string(),
    )
    .bind(legacy.id.to_string())
    .execute(&audit_pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE upstream_accounts SET driver = 'openai-codex', config_json = $1 WHERE id = $2",
    )
    .bind(
        json!({
            "base_url": "https://chatgpt.com/backend-api/codex",
            "network_scope": "public",
            "reservation_token_bounds": {}
        })
        .to_string(),
    )
    .bind(invalid_scope.id.to_string())
    .execute(&audit_pool)
    .await
    .unwrap();

    let listed = state
        .db
        .list_upstream_accounts_page_with_transport(
            Some("codex-proxy-repair-tenant"),
            None,
            None,
            100,
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(listed.len(), 3);
    let legacy_view = listed.iter().find(|view| view.id == legacy.id).unwrap();
    assert!(legacy_view.has_proxy);
    assert_eq!(legacy_view.proxy_scheme, None);
    assert!(!legacy_view.proxy_remote_dns);
    assert_eq!(
        legacy_view.proxy_label.as_deref(),
        Some("Configured proxy requires update")
    );
    assert!(legacy_view.proxy_fingerprint.is_some());
    assert!(legacy_view.can_update_transport_proxy);
    let invalid_scope_view = listed
        .iter()
        .find(|view| view.id == invalid_scope.id)
        .unwrap();
    assert!(invalid_scope_view.has_proxy);
    assert_eq!(invalid_scope_view.proxy_scheme, None);
    assert!(!invalid_scope_view.proxy_remote_dns);
    assert_eq!(
        invalid_scope_view.proxy_label.as_deref(),
        Some("Configured proxy requires update")
    );
    let valid_view = listed.iter().find(|view| view.id == valid.id).unwrap();
    assert_eq!(valid_view.proxy_scheme.as_deref(), Some("socks5h"));
    assert!(valid_view.proxy_remote_dns);

    let (repaired, changed) = state
        .db
        .rotate_codex_transport_proxy(
            legacy.id,
            "codex-proxy-repair-tenant",
            "socks5h://100.64.0.21:1080".into(),
            legacy.updated_at,
            legacy.credential_generation,
            "repair-legacy-proxy",
            None,
            pepper,
        )
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(repaired.proxy_scheme.as_deref(), Some("socks5h"));
    assert!(repaired.proxy_remote_dns);
    assert!(
        !serde_json::to_string(&repaired)
            .unwrap()
            .contains(legacy_proxy)
    );
    let audit = sqlx::query(
        "SELECT previous_fingerprint, previous_scheme, new_fingerprint, new_scheme FROM upstream_transport_proxy_audit WHERE upstream_account_id = $1",
    )
    .bind(legacy.id.to_string())
    .fetch_one(&audit_pool)
    .await
    .unwrap();
    assert!(
        audit
            .try_get::<Option<String>, _>("previous_fingerprint")
            .unwrap()
            .is_some()
    );
    assert!(
        audit
            .try_get::<Option<String>, _>("previous_scheme")
            .unwrap()
            .is_none()
    );
    for column in ["new_fingerprint", "new_scheme"] {
        let value: String = audit.try_get(column).unwrap();
        assert!(!value.contains("legacy-secret"));
        assert!(!value.contains("proxy.example.test"));
    }

    let (scope_repaired, changed) = state
        .db
        .rotate_codex_transport_proxy(
            invalid_scope.id,
            "codex-proxy-repair-tenant",
            invalid_scope_proxy.into(),
            invalid_scope.updated_at,
            invalid_scope.credential_generation,
            "repair-legacy-proxy-scope",
            None,
            pepper,
        )
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(
        scope_repaired.credential_generation,
        invalid_scope.credential_generation + 1
    );
    let (persisted, persisted_credential, _, _) = state
        .db
        .upstream_account_with_current_credential(invalid_scope.id, pepper)
        .await
        .unwrap();
    assert_eq!(
        persisted.credential_generation,
        scope_repaired.credential_generation
    );
    assert_eq!(
        persisted_credential.proxy(),
        Some((
            invalid_scope_proxy,
            memeloop_token_center::network::OutboundScope::Private
        ))
    );
    let scope_audit_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_transport_proxy_audit WHERE upstream_account_id = $1",
    )
    .bind(invalid_scope.id.to_string())
    .fetch_one(&audit_pool)
    .await
    .unwrap();
    assert_eq!(scope_audit_count, 1);
}

#[tokio::test]
async fn codex_proxy_rotation_fences_stale_reauthorization_and_token_rotation() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("codex-proxy-fences.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let credential = |access_token: &str, proxy_url: Option<&str>| UpstreamCredential::OAuth {
        access_token: access_token.into(),
        refresh_token: Some("fenced-refresh-secret".into()),
        expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(json!({
            "schema": "openai-codex-oauth-v1",
            "account_id": "fenced-account"
        })),
        proxy_url: proxy_url.map(str::to_owned),
        proxy_network_scope: proxy_url
            .map(|_| memeloop_token_center::network::OutboundScope::Private),
    };
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-fence-tenant".into(),
                name: "Fenced Codex".into(),
                driver: "openai-codex".into(),
                config: json!({
                    "base_url": "https://chatgpt.com/backend-api/codex",
                    "network_scope": "public",
                    "reservation_token_bounds": {}
                }),
                credential: credential("access-v1", Some("socks5h://100.64.0.30:1080")),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let (reauth_snapshot, _, _, oauth_driver) = state
        .db
        .upstream_account_with_current_credential(account.id, pepper)
        .await
        .unwrap();
    assert_eq!(oauth_driver.as_deref(), Some("openai_codex_device"));

    let start_rotation = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let rotation_finished = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let rotation = {
        let database = state.db.clone();
        let key_material = pepper.to_vec();
        let start_rotation = start_rotation.clone();
        let rotation_finished = rotation_finished.clone();
        tokio::spawn(async move {
            start_rotation.wait().await;
            let result = database
                .rotate_codex_transport_proxy(
                    account.id,
                    "codex-proxy-fence-tenant",
                    "socks5h://100.64.0.31:1080".into(),
                    reauth_snapshot.updated_at,
                    reauth_snapshot.credential_generation,
                    "reauth-interleaved-proxy-rotation",
                    None,
                    &key_material,
                )
                .await;
            rotation_finished.wait().await;
            result
        })
    };
    start_rotation.wait().await;
    rotation_finished.wait().await;
    let (rotated, changed) = rotation.await.unwrap().unwrap();
    assert!(changed);
    let stale_reauthorization = state
        .db
        .reauthorize_upstream_account(
            account.id,
            ReauthorizeUpstreamAccountInput {
                tenant_external_id: "codex-proxy-fence-tenant".into(),
                expected_updated_at: reauth_snapshot.updated_at,
                expected_credential_generation: reauth_snapshot.credential_generation,
                driver: "openai-codex".into(),
                oauth_session_id: Uuid::now_v7(),
                oauth_driver: "openai_codex_device".into(),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
                provider_config: None,
                credential: credential("reauthorized-access", None),
            },
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale_reauthorization,
        memeloop_token_center::error::AppError::Conflict(_)
    ));

    let (token_snapshot, current_credential, _, _) = state
        .db
        .upstream_account_with_current_credential(account.id, pepper)
        .await
        .unwrap();
    let stale_token_rotation =
        credential("token-v2", None).preserve_proxy_from(&current_credential);
    let start_rotation = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let rotation_finished = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let rotation = {
        let database = state.db.clone();
        let key_material = pepper.to_vec();
        let start_rotation = start_rotation.clone();
        let rotation_finished = rotation_finished.clone();
        tokio::spawn(async move {
            start_rotation.wait().await;
            let result = database
                .rotate_codex_transport_proxy(
                    account.id,
                    "codex-proxy-fence-tenant",
                    "socks5h://100.64.0.32:1080".into(),
                    token_snapshot.updated_at,
                    token_snapshot.credential_generation,
                    "token-interleaved-proxy-rotation",
                    None,
                    &key_material,
                )
                .await;
            rotation_finished.wait().await;
            result
        })
    };
    start_rotation.wait().await;
    rotation_finished.wait().await;
    let (latest_proxy, changed) = rotation.await.unwrap().unwrap();
    assert!(changed);
    let stale_rotation = state
        .db
        .rotate_upstream_credential_with_outcome(
            account.id,
            stale_token_rotation,
            "stale-token-rotation",
            Some(token_snapshot.credential_generation),
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale_rotation,
        memeloop_token_center::error::AppError::Conflict(_)
    ));
    let (latest_account, latest_credential, _, _) = state
        .db
        .upstream_account_with_current_credential(account.id, pepper)
        .await
        .unwrap();
    assert_eq!(
        latest_account.credential_generation,
        latest_proxy.credential_generation
    );
    assert_eq!(
        latest_credential.proxy(),
        Some((
            "socks5h://100.64.0.32:1080",
            memeloop_token_center::network::OutboundScope::Private
        ))
    );
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_transport_proxy_audit WHERE upstream_account_id = $1",
    )
    .bind(account.id.to_string())
    .fetch_one(&sqlx::AnyPool::connect(&database_url).await.unwrap())
    .await
    .unwrap();
    assert_eq!(audit_count, 2);
    assert_eq!(rotated.proxy_scheme.as_deref(), Some("socks5h"));
}

#[tokio::test]
async fn codex_proxy_rotation_cannot_clone_a_dispatched_refresh_token() {
    check_codex_proxy_refresh_fence(false).await;
}

#[tokio::test]
async fn codex_proxy_recovery_preserves_an_expired_unknown_refresh_fence() {
    check_codex_proxy_refresh_fence(true).await;
}

async fn check_codex_proxy_refresh_fence(expire_refresh: bool) {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("codex-proxy-refresh-fence.db")
            .display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let original_proxy = "socks5h://100.64.0.40:1080";
    let replacement_proxy = "socks5h://100.64.0.41:1080";
    let refresh_url = "https://auth.openai.com/oauth/token";
    let credential =
        |access_token: &str, refresh_token: &str, proxy_url: &str| UpstreamCredential::OAuth {
            access_token: access_token.into(),
            refresh_token: Some(refresh_token.into()),
            expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({
                "schema": "openai-codex-oauth-v1",
                "account_id": "refresh-fenced-account"
            })),
            proxy_url: Some(proxy_url.into()),
            proxy_network_scope: Some(memeloop_token_center::network::OutboundScope::Private),
        };
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-proxy-refresh-fence".into(),
                name: "Refresh fenced Codex".into(),
                driver: "openai-codex".into(),
                config: json!({
                    "base_url": "https://chatgpt.com/backend-api/codex",
                    "network_scope": "public",
                    "reservation_token_bounds": {}
                }),
                credential: credential("access-v1", "refresh-v1", original_proxy),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some(refresh_url.into()),
            },
            pepper,
        )
        .await
        .unwrap();
    // Import the initial credential URL through the canonical manual policy
    // before dispatch; same-policy replay must not create a new generation.
    let (account, imported) = state
        .db
        .rotate_codex_transport_proxy(
            account.id,
            "codex-proxy-refresh-fence",
            original_proxy.into(),
            account.updated_at,
            account.credential_generation,
            "import-initial-manual-policy",
            None,
            pepper,
        )
        .await
        .unwrap();
    assert!(imported);
    let refresh_key = "codex-proxy-refresh-fence";
    let claim = state
        .db
        .claim_upstream_oauth_refresh(account.id, refresh_key, pepper)
        .await
        .unwrap();
    let ClaimUpstreamOAuthRefreshResult::Claimed(claim) = claim else {
        panic!("first refresh must claim the current generation");
    };
    assert_eq!(claim.credential_generation, account.credential_generation);
    assert_eq!(claim.driver, "openai_codex_device");
    assert_eq!(claim.refresh_url, refresh_url);
    state
        .db
        .mark_upstream_oauth_refresh_request_started(account.id, refresh_key)
        .await
        .unwrap();

    let blocked = state
        .db
        .rotate_codex_transport_proxy(
            account.id,
            "codex-proxy-refresh-fence",
            replacement_proxy.into(),
            account.updated_at,
            account.credential_generation,
            "proxy-after-refresh-dispatch",
            None,
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        &blocked,
        memeloop_token_center::error::AppError::ProxyGroupConflict("proxy_group_binding_conflict")
    ));

    let (unchanged, changed) = state
        .db
        .rotate_codex_transport_proxy(
            account.id,
            "codex-proxy-refresh-fence",
            original_proxy.into(),
            account.updated_at,
            account.credential_generation,
            "same-proxy-during-refresh",
            None,
            pepper,
        )
        .await
        .unwrap();
    assert!(!changed);
    assert_eq!(
        unchanged.credential_generation,
        account.credential_generation
    );

    if expire_refresh {
        let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0, pending_credential_ciphertext = 'pending-result' WHERE account_id = $1",
        )
        .bind(account.id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let blocked = state
            .db
            .rotate_codex_transport_proxy(
                account.id,
                "codex-proxy-refresh-fence",
                replacement_proxy.into(),
                account.updated_at,
                account.credential_generation,
                "proxy-with-pending-refresh-result",
                None,
                pepper,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            blocked,
            memeloop_token_center::error::AppError::ProxyGroupConflict(
                "proxy_group_binding_conflict"
            )
        ));
        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext = NULL WHERE account_id = $1",
        )
        .bind(account.id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let (recovered, changed) = state
            .db
            .rotate_codex_transport_proxy(
                account.id,
                "codex-proxy-refresh-fence",
                replacement_proxy.into(),
                account.updated_at,
                account.credential_generation,
                "proxy-after-refresh-timeout",
                None,
                pepper,
            )
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(
            recovered.credential_generation,
            account.credential_generation + 1
        );
        assert!(
            state
                .db
                .claim_upstream_oauth_refresh(account.id, "refresh-after-proxy-recovery", pepper)
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("outcome is unknown")
        );
        assert!(
            state
                .db
                .finish_upstream_oauth_refresh(
                    account.id,
                    credential("late-access", "late-refresh", original_proxy),
                    refresh_key,
                    pepper,
                )
                .await
                .is_err()
        );
        let (_, installed, _, _) = state
            .db
            .upstream_account_with_current_credential(account.id, pepper)
            .await
            .unwrap();
        let UpstreamCredential::OAuth {
            access_token,
            refresh_token,
            proxy_url,
            ..
        } = installed
        else {
            panic!("Codex credential must stay OAuth");
        };
        assert_eq!(access_token, "access-v1");
        assert_eq!(refresh_token.as_deref(), Some("refresh-v1"));
        assert_eq!(proxy_url.as_deref(), Some(replacement_proxy));
        let (replayed, changed) = state
            .db
            .rotate_codex_transport_proxy(
                account.id,
                "codex-proxy-refresh-fence",
                replacement_proxy.into(),
                account.updated_at,
                account.credential_generation,
                "proxy-after-refresh-timeout",
                None,
                pepper,
            )
            .await
            .unwrap();
        assert!(!changed);
        assert_eq!(
            replayed.credential_generation,
            recovered.credential_generation
        );
        return;
    }

    let refreshed = state
        .db
        .finish_upstream_oauth_refresh(
            account.id,
            credential("access-v2", "refresh-v2", original_proxy),
            refresh_key,
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(
        refreshed.credential_generation,
        account.credential_generation + 1
    );
    let (rotated, changed) = state
        .db
        .rotate_codex_transport_proxy(
            account.id,
            "codex-proxy-refresh-fence",
            replacement_proxy.into(),
            refreshed.updated_at,
            refreshed.credential_generation,
            "proxy-after-refresh-finalize",
            None,
            pepper,
        )
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(
        rotated.credential_generation,
        refreshed.credential_generation + 1
    );
    let (_, installed, _, _) = state
        .db
        .upstream_account_with_current_credential(account.id, pepper)
        .await
        .unwrap();
    let UpstreamCredential::OAuth {
        refresh_token,
        proxy_url,
        ..
    } = installed
    else {
        panic!("Codex credential must stay OAuth");
    };
    assert_eq!(refresh_token.as_deref(), Some("refresh-v2"));
    assert_eq!(proxy_url.as_deref(), Some(replacement_proxy));
}

#[tokio::test]
async fn codex_reauthorization_replaces_dispatched_refresh_generation_and_proxy() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("codex-reauth-proxy.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let old_proxy = "socks5h://100.64.0.5:1080";
    let new_proxy = "socks5h://100.64.0.16:1080";
    let credential = |token: &str, proxy: &str| UpstreamCredential::OAuth {
        access_token: token.into(),
        refresh_token: Some(format!("refresh-{token}")),
        expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(json!({
            "schema": "openai-codex-oauth-v1",
            "account_id": "same-codex-account"
        })),
        proxy_url: Some(proxy.into()),
        proxy_network_scope: Some(memeloop_token_center::network::OutboundScope::Private),
    };
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "codex-reauth-proxy".into(),
                name: "Codex reauthorization".into(),
                driver: "openai-codex".into(),
                config: json!({
                    "base_url": "https://chatgpt.com/backend-api/codex",
                    "network_scope": "public",
                    "reservation_token_bounds": {}
                }),
                credential: credential("old", old_proxy),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("openai_codex_device".into()),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let refresh_key = "dispatched-before-device-login";
    assert!(matches!(
        state
            .db
            .claim_upstream_oauth_refresh(account.id, refresh_key, pepper)
            .await
            .unwrap(),
        ClaimUpstreamOAuthRefreshResult::Claimed(_)
    ));
    state
        .db
        .mark_upstream_oauth_refresh_request_started(account.id, refresh_key)
        .await
        .unwrap();
    let session = Uuid::now_v7();
    let reauthorized = state
        .db
        .reauthorize_upstream_account(
            account.id,
            ReauthorizeUpstreamAccountInput {
                tenant_external_id: "codex-reauth-proxy".into(),
                expected_updated_at: account.updated_at,
                expected_credential_generation: account.credential_generation,
                driver: "openai-codex".into(),
                oauth_session_id: session,
                oauth_driver: "openai_codex_device".into(),
                oauth_refresh_url: Some("https://auth.openai.com/oauth/token".into()),
                provider_config: None,
                credential: credential("new", new_proxy),
            },
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(
        reauthorized.credential_generation,
        account.credential_generation + 1
    );
    let (_, installed, _, _) = state
        .db
        .upstream_account_with_current_credential(account.id, pepper)
        .await
        .unwrap();
    assert_eq!(
        installed.proxy(),
        Some((
            new_proxy,
            memeloop_token_center::network::OutboundScope::Private
        ))
    );
    let UpstreamCredential::OAuth { refresh_token, .. } = installed else {
        panic!("reauthorization must install OAuth credentials");
    };
    assert_eq!(refresh_token.as_deref(), Some("refresh-new"));
    assert!(
        state
            .db
            .finish_upstream_oauth_refresh(
                account.id,
                credential("stale", old_proxy),
                refresh_key,
                pepper
            )
            .await
            .is_err()
    );
}

fn account(value: Value) -> UpstreamAccountView {
    serde_json::from_value(value).unwrap()
}

async fn wait_for_authorized_requests(mock: &MockServer, authorization: &str, expected: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let requests = mock.received_requests().await.unwrap();
            let count = requests
                .iter()
                .filter(|request| {
                    request
                        .headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        == Some(authorization)
                })
                .count();
            if count >= expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {expected} requests using {authorization}"));
}

#[tokio::test]
async fn interactive_reauthorization_preserves_stable_identity_routes_and_replays_once() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("oauth-reauthorize.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let original_session = Uuid::now_v7();
    let original = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "reauthorize-tenant".into(),
                name: "stable-oauth".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "old-access-secret".into(),
                    refresh_token: Some("old-refresh-secret".into()),
                    expires_at: Some(memeloop_token_center::db::unix_millis() + 60_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: None,
                    proxy_url: Some("socks5://proxy-user:proxy-secret@100.64.0.16:1080".into()),
                    proxy_network_scope: Some(
                        memeloop_token_center::network::OutboundScope::Private,
                    ),
                },
                oauth_session_id: Some(original_session),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    assert!(original.can_reauthorize);
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: "reauthorize-tenant".into(),
            public_model: "stable-public".into(),
            upstream_account_id: original.id,
            upstream_model: "stable-upstream".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let completed_session = Uuid::now_v7();
    let new_credential = || UpstreamCredential::OAuth {
        access_token: "new-access-secret".into(),
        refresh_token: Some("new-refresh-secret".into()),
        expires_at: Some(memeloop_token_center::db::unix_millis() + 120_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: None,
        proxy_url: None,
        proxy_network_scope: None,
    };
    let competing = Database::connect(&database_url).await.unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let first_barrier = std::sync::Arc::clone(&barrier);
    let second_barrier = std::sync::Arc::clone(&barrier);
    let first = state.db.clone();
    let (reauthorized, replayed) = tokio::join!(
        async {
            first_barrier.wait().await;
            first
                .reauthorize_upstream_account(
                    original.id,
                    ReauthorizeUpstreamAccountInput {
                        tenant_external_id: "reauthorize-tenant".into(),
                        expected_updated_at: original.updated_at,
                        expected_credential_generation: original.credential_generation,
                        driver: "http-json".into(),
                        oauth_session_id: completed_session,
                        oauth_driver: "cursor".into(),
                        oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                        provider_config: None,
                        credential: new_credential(),
                    },
                    pepper,
                )
                .await
        },
        async {
            second_barrier.wait().await;
            competing
                .reauthorize_upstream_account(
                    original.id,
                    ReauthorizeUpstreamAccountInput {
                        tenant_external_id: "reauthorize-tenant".into(),
                        expected_updated_at: original.updated_at,
                        expected_credential_generation: original.credential_generation,
                        driver: "http-json".into(),
                        oauth_session_id: completed_session,
                        oauth_driver: "cursor".into(),
                        oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                        provider_config: None,
                        credential: new_credential(),
                    },
                    pepper,
                )
                .await
        }
    );
    let reauthorized = reauthorized.unwrap();
    let replayed = replayed.unwrap();
    assert_eq!(
        replayed.credential_generation, 2,
        "concurrent SQLite reauthorization must replay, not return busy"
    );
    assert_eq!(reauthorized.id, original.id);
    assert_eq!(reauthorized.created_at, original.created_at);
    assert_eq!(reauthorized.credential_generation, 2);
    assert_eq!(reauthorized.route_count, 1);
    assert!(reauthorized.can_refresh);
    assert!(reauthorized.can_reauthorize);
    let (_, installed) = state
        .db
        .upstream_account_with_credential(original.id, pepper)
        .await
        .unwrap();
    assert_eq!(
        installed.proxy(),
        Some((
            "socks5://proxy-user:proxy-secret@100.64.0.16:1080",
            memeloop_token_center::network::OutboundScope::Private,
        ))
    );

    let replay = state
        .db
        .reauthorize_upstream_account(
            original.id,
            ReauthorizeUpstreamAccountInput {
                tenant_external_id: "reauthorize-tenant".into(),
                expected_updated_at: original.updated_at,
                expected_credential_generation: original.credential_generation,
                driver: "http-json".into(),
                oauth_session_id: completed_session,
                oauth_driver: "cursor".into(),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                provider_config: None,
                credential: new_credential(),
            },
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(replay.id, original.id);
    assert_eq!(replay.credential_generation, 2);
    assert_eq!(replay.route_count, 1);
    let routes = state
        .db
        .list_model_routes(Some("reauthorize-tenant"))
        .await
        .unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].id, route.id);
    assert_eq!(routes[0].upstream_account_id, original.id);

    let audit_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    let ciphertext: String = sqlx::query_scalar(
        "SELECT credential_ciphertext FROM upstream_credentials WHERE upstream_account_id = ?1 AND generation = 2",
    )
    .bind(original.id.to_string())
    .fetch_one(&audit_pool)
    .await
    .unwrap();
    assert!(!ciphertext.contains("new-access-secret"));
    assert!(!ciphertext.contains("new-refresh-secret"));
    assert!(!ciphertext.contains("proxy-secret"));
    assert!(!ciphertext.contains("100.64.0.16"));

    let stale = state
        .db
        .reauthorize_upstream_account(
            original.id,
            ReauthorizeUpstreamAccountInput {
                tenant_external_id: "reauthorize-tenant".into(),
                expected_updated_at: original.updated_at,
                expected_credential_generation: original.credential_generation,
                driver: "http-json".into(),
                oauth_session_id: Uuid::now_v7(),
                oauth_driver: "cursor".into(),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                provider_config: None,
                credential: new_credential(),
            },
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale,
        memeloop_token_center::error::AppError::Conflict(_)
    ));

    let cross_tenant = state
        .db
        .reauthorize_upstream_account(
            original.id,
            ReauthorizeUpstreamAccountInput {
                tenant_external_id: "other-tenant".into(),
                expected_updated_at: reauthorized.updated_at,
                expected_credential_generation: reauthorized.credential_generation,
                driver: "http-json".into(),
                oauth_session_id: Uuid::now_v7(),
                oauth_driver: "cursor".into(),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
                provider_config: None,
                credential: new_credential(),
            },
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        cross_tenant,
        memeloop_token_center::error::AppError::Forbidden
    ));
}

#[tokio::test]
async fn oauth_disconnect_revokes_inference_secret_but_preserves_reauthorization_identity() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("oauth-disconnect.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let original = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "disconnect-tenant".into(),
                name: "disconnect-oauth".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "disconnect-access-secret".into(),
                    refresh_token: Some("disconnect-refresh-secret".into()),
                    expires_at: Some(memeloop_token_center::db::unix_millis() + 60_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: Some(
                        json!({"schema": "test-identity-v1", "account_id": "stable"}),
                    ),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
            },
            pepper,
        )
        .await
        .unwrap();

    let (disconnected, oauth_driver, credential) = state
        .db
        .disconnect_upstream_oauth(
            original.id,
            "disconnect-tenant",
            original.updated_at,
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(oauth_driver, "cursor");
    assert_eq!(disconnected.id, original.id);
    assert_eq!(disconnected.status, "disabled");
    assert!(disconnected.can_reauthorize);
    assert!(
        state
            .db
            .upstream_account_with_credential(original.id, pepper)
            .await
            .is_err()
    );
    let retained = state
        .db
        .upstream_oauth_identity_credential(original.id, pepper)
        .await
        .unwrap();
    match (retained, credential) {
        (
            UpstreamCredential::OAuth {
                adapter_state: retained,
                ..
            },
            UpstreamCredential::OAuth {
                adapter_state: disconnected,
                ..
            },
        ) => assert_eq!(retained, disconnected),
        _ => panic!("disconnect must retain the encrypted OAuth identity credential"),
    }
}

#[tokio::test]
async fn retired_provider_rows_cannot_be_reactivated_through_the_api() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("subscription-reauthorize.db")
            .display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "subscription-tenant".into(),
                name: "historical-primary".into(),
                driver: "retired-historical".into(),
                config: json!({
                    "base_url": "http://historical.default.svc",
                    "network_scope": "private"
                }),
                credential: UpstreamCredential::None,
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    assert!(!account.can_reauthorize);
    assert!(!account.can_rotate);
    assert!(matches!(
        state
            .db
            .reauthorize_upstream_account(
                account.id,
                ReauthorizeUpstreamAccountInput {
                    tenant_external_id: "subscription-tenant".into(),
                    expected_updated_at: account.updated_at,
                    expected_credential_generation: account.credential_generation,
                    driver: "retired-historical".into(),
                    oauth_session_id: Uuid::now_v7(),
                    oauth_driver: "provider_adapter".into(),
                    oauth_refresh_url: Some("https://historical.invalid/refresh".into()),
                    provider_config: None,
                    credential: UpstreamCredential::OAuth {
                        access_token: "replacement".into(),
                        refresh_token: Some("refresh".into()),
                        expires_at: None,
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                },
                pepper,
            )
            .await,
        Err(memeloop_token_center::error::AppError::BadRequest(_))
    ));
    let (_, credential) = state
        .db
        .upstream_account_with_credential(account.id, pepper)
        .await
        .unwrap();
    assert!(matches!(credential, UpstreamCredential::None));
    let disabled = state
        .db
        .set_upstream_account_status(
            account.id,
            "subscription-tenant",
            "disabled",
            account.updated_at,
        )
        .await
        .unwrap();
    let (status, _) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/upstreams/{}", account.id),
        &state.config.service_token,
        None,
        Some(json!({
            "tenant_external_id": "subscription-tenant",
            "status": "active",
            "expected_updated_at": disabled.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(state.db.upstream_oauth_lifecycle(account.id).await.is_err());
    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", account.id),
        &state.config.service_token,
        Some("retired-account-api-rotation"),
        Some(json!({
            "credential": {
                "type": "api_key",
                "value": "must-not-install"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn oauth_refresh_lease_is_account_generation_scoped_and_stale_safe() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("oauth-refresh-lease.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "oauth-lease-tenant".into(),
                name: "managed-oauth".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "access-v1".into(),
                    refresh_token: Some("refresh-v1".into()),
                    expires_at: Some(memeloop_token_center::db::unix_millis() + 60_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: None,
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    assert!(account.can_refresh);
    assert!(account.config.get("oauth").is_none());

    assert!(matches!(
        state
            .db
            .claim_upstream_oauth_refresh(account.id, "refresh-lease-a", pepper)
            .await
            .unwrap(),
        ClaimUpstreamOAuthRefreshResult::Claimed(_)
    ));
    let concurrent = state
        .db
        .claim_upstream_oauth_refresh(account.id, "refresh-lease-b", pepper)
        .await
        .unwrap_err();
    assert!(matches!(
        concurrent,
        memeloop_token_center::error::AppError::Conflict(_)
    ));

    let manually_rotated = state
        .db
        .rotate_upstream_credential(
            account.id,
            UpstreamCredential::OAuth {
                access_token: "access-manual".into(),
                refresh_token: Some("refresh-manual".into()),
                expires_at: Some(memeloop_token_center::db::unix_millis() + 120_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            },
            "manual-during-refresh",
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(manually_rotated.credential_generation, 2);
    let stale = state
        .db
        .finish_upstream_oauth_refresh(
            account.id,
            UpstreamCredential::OAuth {
                access_token: "stale-access".into(),
                refresh_token: Some("stale-refresh".into()),
                expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            },
            "refresh-lease-a",
            pepper,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale,
        memeloop_token_center::error::AppError::Conflict(_)
    ));
    state
        .db
        .abort_upstream_oauth_refresh(account.id, "refresh-lease-a")
        .await
        .unwrap();

    assert!(matches!(
        state
            .db
            .claim_upstream_oauth_refresh(account.id, "refresh-lease-b", pepper)
            .await
            .unwrap(),
        ClaimUpstreamOAuthRefreshResult::Claimed(_)
    ));
    let refreshed = state
        .db
        .finish_upstream_oauth_refresh(
            account.id,
            UpstreamCredential::OAuth {
                access_token: "access-v3".into(),
                refresh_token: Some("refresh-v3".into()),
                expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            },
            "refresh-lease-b",
            pepper,
        )
        .await
        .unwrap();
    assert_eq!(refreshed.credential_generation, 3);
    assert_eq!(refreshed.id, account.id);
}

#[tokio::test]
async fn oauth_refresh_finalize_failure_recovers_pending_ciphertext_without_remote_replay() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("oauth-finalize-fault.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "oauth-fault-tenant".into(),
                name: "managed-oauth-fault".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::OAuth {
                    access_token: "access-before-fault".into(),
                    refresh_token: Some("refresh-before-fault".into()),
                    expires_at: Some(memeloop_token_center::db::unix_millis() + 60_000),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: None,
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some("https://oauth.example.test/refresh".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let idempotency_key = format!("oauth-worker-{}-generation-1", account.id);
    assert!(matches!(
        state
            .db
            .claim_upstream_oauth_refresh(account.id, &idempotency_key, pepper)
            .await
            .unwrap(),
        ClaimUpstreamOAuthRefreshResult::Claimed(_)
    ));
    state
        .db
        .mark_upstream_oauth_refresh_request_started(account.id, &idempotency_key)
        .await
        .unwrap();

    sqlx::any::install_default_drivers();
    let fault_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    // Test-only SQL safety boundary: `account.id` is a typed UUID generated by the service and
    // SQLite trigger definitions cannot use bind parameters.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER inject_oauth_finalize_failure BEFORE UPDATE OF credential_generation ON upstream_accounts WHEN NEW.id = '{}' BEGIN SELECT RAISE(ABORT, 'injected OAuth finalize failure'); END",
        account.id
    )))
    .execute(&fault_pool)
    .await
    .unwrap();
    let refreshed_credential = UpstreamCredential::OAuth {
        access_token: "access-after-remote-success".into(),
        refresh_token: Some("refresh-after-remote-success".into()),
        expires_at: Some(memeloop_token_center::db::unix_millis() + 3_600_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: None,
        proxy_url: None,
        proxy_network_scope: None,
    };
    let failed = state
        .db
        .finish_upstream_oauth_refresh(account.id, refreshed_credential, &idempotency_key, pepper)
        .await
        .unwrap_err();
    assert!(matches!(
        failed,
        memeloop_token_center::error::AppError::Internal { .. }
    ));
    let staged: (i64, i64) = sqlx::query_as(
        "SELECT CASE WHEN request_started_at IS NOT NULL THEN 1 ELSE 0 END, CASE WHEN pending_credential_ciphertext IS NOT NULL THEN 1 ELSE 0 END FROM upstream_oauth_refresh_leases WHERE account_id = $1 AND idempotency_key = $2",
    )
    .bind(account.id.to_string())
    .bind(&idempotency_key)
    .fetch_one(&fault_pool)
    .await
    .unwrap();
    assert_eq!(staged, (1, 1));
    let candidates = state
        .db
        .list_managed_oauth_refresh_candidates(i64::MAX, 20)
        .await
        .unwrap();
    assert!(candidates.contains(&(account.id, 1)));
    sqlx::query("DROP TRIGGER inject_oauth_finalize_failure")
        .execute(&fault_pool)
        .await
        .unwrap();

    // Retrying the same key finalizes the durable encrypted pending result.
    // No authorization-server call or plaintext token is needed here.
    let recovered = state
        .db
        .claim_upstream_oauth_refresh(account.id, &idempotency_key, pepper)
        .await
        .unwrap();
    let ClaimUpstreamOAuthRefreshResult::Replay(recovered) = recovered else {
        panic!("pending OAuth result must be finalized");
    };
    assert_eq!(recovered.id, account.id);
    assert_eq!(recovered.credential_generation, 2);
    let replay = state
        .db
        .claim_upstream_oauth_refresh(account.id, &idempotency_key, pepper)
        .await
        .unwrap();
    let ClaimUpstreamOAuthRefreshResult::Replay(replay) = replay else {
        panic!("committed result must replay exactly");
    };
    assert_eq!(replay.id, recovered.id);
    assert_eq!(
        replay.credential_generation,
        recovered.credential_generation
    );
}

#[tokio::test]
async fn unified_upstream_management_is_scoped_optimistic_and_history_safe() {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(matches_header("authorization", "Bearer original-secret"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [], "never_return": "original-secret"})),
        )
        // Manual health is a billed model probe and does not call /v1/models.
        // The remaining request is the catalog refresh after a config update.
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(matches_header("authorization", "Bearer rotated-secret"))
        .respond_with(ResponseTemplate::new(404))
        // An exact Idempotency-Key replay must not trigger another sync.
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(matches_header(
            "authorization",
            "Bearer oauth-access-secret",
        ))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(matches_header("authorization", "Bearer final-api-secret"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("upstream-management.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "tenant-upstream-a".into(),
                name: "primary-openai".into(),
                driver: "http-json".into(),
                config: json!({"base_url": mock.uri()}),
                credential: UpstreamCredential::ApiKey {
                    value: "original-secret".into(),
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
    // Anchor a second tenant so a tenant-scoped operator cannot smuggle a
    // different tenant ID into a path-addressed mutation.
    state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "tenant-upstream-b".into(),
                name: "tenant-b-anchor".into(),
                driver: "http-json".into(),
                config: json!({"base_url": mock.uri()}),
                credential: UpstreamCredential::None,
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
            tenant_external_id: "tenant-upstream-a".into(),
            public_model: "public-model".into(),
            upstream_account_id: upstream.id,
            upstream_model: "provider-model".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let service_a = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "provider-manager-a".into(),
                scopes: vec!["providers:read".into(), "providers:write".into()],
                tenant_external_id: Some("tenant-upstream-a".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let service_b = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "provider-manager-b".into(),
                scopes: vec!["providers:write".into()],
                tenant_external_id: Some("tenant-upstream-b".into()),
            },
            pepper,
        )
        .await
        .unwrap();

    let (status, listed) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?tenant_external_id=tenant-upstream-a",
        &service_a.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed = account(listed.as_array().unwrap()[0].clone());
    assert_eq!(listed.connection_method, "api_key");
    assert_eq!(listed.route_count, 1);

    let (status, health) = json_request(
        &state,
        "POST",
        &format!(
            "/internal/v1/upstreams/{}/health?tenant_external_id=tenant-upstream-a",
            upstream.id
        ),
        &service_a.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["status"], "skipped");
    assert_eq!(health["error_code"], "probe_model_unavailable");
    assert!(health.get("upstream_status").is_none());
    assert!(!health.to_string().contains("original-secret"));
    assert!(!health.to_string().contains("never_return"));

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service_b.token,
        None,
        Some(json!({
            "tenant_external_id": "tenant-upstream-b",
            "name": "cross-tenant-change",
            "config": {"base_url": mock.uri()},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service_a.token,
        None,
        Some(json!({
            "tenant_external_id": "tenant-upstream-a",
            "name": "blocked-private-target",
            "config": {"base_url": "http://10.0.0.1:8080"},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, updated) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service_a.token,
        None,
        Some(json!({
            "tenant_external_id": "tenant-upstream-a",
            "name": "primary-openai-renamed",
            "config": {"base_url": mock.uri(), "timeout_seconds": 900},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let updated = account(updated);
    assert_eq!(updated.config["timeout_seconds"], 900);
    assert!(updated.updated_at > upstream.updated_at);
    wait_for_authorized_requests(&mock, "Bearer original-secret", 1).await;

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service_a.token,
        None,
        Some(json!({
            "tenant_external_id": "tenant-upstream-a",
            "name": "stale-name",
            "config": {"base_url": mock.uri()},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let rotation = json!({"credential": {
        "type": "api_key", "value": "rotated-secret",
        "header": "authorization", "prefix": "Bearer "
    }});
    let (status, rotated) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("upstream-rotation-1"),
        Some(rotation.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rotated = account(rotated);
    assert_eq!(rotated.id, upstream.id);
    assert_eq!(rotated.credential_generation, 2);
    wait_for_authorized_requests(&mock, "Bearer rotated-secret", 1).await;
    let (status, replayed) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("upstream-rotation-1"),
        Some(rotation),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(account(replayed).credential_generation, 2);
    // Give a mistakenly spawned replay sync enough time to reach the local
    // mock before the next credential generation replaces this secret.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(
        mock.received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|request| {
                request
                    .headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    == Some("Bearer rotated-secret")
            })
            .count(),
        1,
        "an exact rotation replay must not trigger model synchronization"
    );
    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("upstream-rotation-1"),
        Some(json!({"credential": {
            "type": "api_key", "value": "different-secret"
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("invalid-api-to-oauth"),
        Some(json!({"credential": {
            "type": "oauth", "access_token": ""
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let unchanged = state
        .db
        .list_upstream_accounts("tenant-upstream-a")
        .await
        .unwrap()
        .into_iter()
        .find(|account| account.id == upstream.id)
        .unwrap();
    assert_eq!(unchanged.auth_kind, "api_key");
    assert_eq!(unchanged.credential_generation, 2);
    assert_eq!(unchanged.route_count, 1);

    let (status, oauth) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("upstream-api-to-oauth"),
        Some(json!({"credential": {
            "type": "oauth",
            "access_token": "oauth-access-secret",
            "refresh_token": "oauth-refresh-secret",
            "expires_at": memeloop_token_center::db::unix_millis() + 3_600_000
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let oauth = account(oauth);
    assert_eq!(oauth.id, upstream.id);
    assert_eq!(oauth.auth_kind, "oauth");
    assert_eq!(oauth.connection_method, "oauth");
    assert_eq!(oauth.credential_generation, 3);
    assert_eq!(oauth.route_count, 1);
    assert!(oauth.can_rotate);
    assert!(
        !oauth.can_refresh,
        "manual OAuth has no managed refresh lifecycle"
    );
    wait_for_authorized_requests(&mock, "Bearer oauth-access-secret", 1).await;

    let (status, rotated) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}/credential", upstream.id),
        &service_a.token,
        Some("upstream-oauth-to-api"),
        Some(json!({"credential": {
            "type": "api_key", "value": "final-api-secret"
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rotated = account(rotated);
    assert_eq!(rotated.id, upstream.id);
    assert_eq!(rotated.auth_kind, "api_key");
    assert_eq!(rotated.credential_generation, 4);
    assert_eq!(rotated.route_count, 1);
    assert!(rotated.can_rotate);
    assert!(!rotated.can_refresh);
    wait_for_authorized_requests(&mock, "Bearer final-api-secret", 1).await;

    let (status, disabled) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &service_a.token,
        None,
        Some(json!({
            "tenant_external_id": "tenant-upstream-a",
            "status": "disabled",
            "expected_updated_at": rotated.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let disabled = account(disabled);
    let tenant_id = disabled.tenant_id;
    assert!(
        state
            .db
            .resolve_upstream(
                tenant_id,
                "public-model",
                "openai",
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap()
            .is_none()
    );
    let (status, _) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/upstreams/{}?tenant_external_id=tenant-upstream-a&expected_updated_at={}",
            upstream.id, disabled.updated_at
        ),
        &service_a.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let disabled_route = state
        .db
        .set_model_route_enabled(route.id, "tenant-upstream-a", false, route.updated_at)
        .await
        .unwrap();
    state
        .db
        .delete_model_route(route.id, "tenant-upstream-a", disabled_route.updated_at)
        .await
        .unwrap();
    let (status, body) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/upstreams/{}?tenant_external_id=tenant-upstream-a&expected_updated_at={}",
            upstream.id, disabled.updated_at
        ),
        &service_a.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(body, Value::Null);
}

#[tokio::test]
async fn upstream_deletion_readiness_keeps_multi_candidate_routes_and_history_visible() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("upstream-deletion-readiness.db")
            .display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let primary = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "deletion-readiness".into(),
                name: "current-upstream".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    // This persists a historical account directly; it does not recreate a
    // legacy driver in the public provider catalog or routing runtime.
    let retired = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "deletion-readiness".into(),
                name: "retired-upstream".into(),
                driver: "retired-historical".into(),
                config: json!({"base_url": "https://cloudcode-pa.googleapis.com"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    let (route, _) = state
        .db
        .create_routed_model_route(CreateRoutedModelRouteInput {
            context_window: None,
            tenant_external_id: "deletion-readiness".into(),
            public_model: "deletion-ready-model".into(),
            upstream_model: "provider-model".into(),
            protocol: "openai".into(),
            priority: 0,
            enabled: true,
            upstream_account_ids: vec![primary.id, retired.id],
            upstream_models_by_account: Default::default(),
            custom_model_confirmed_accounts: vec![],
            included_provider_group_ids: Vec::new(),
            excluded_provider_group_ids: Vec::new(),
            route_group_ids: Vec::new(),
            route_group_names: Vec::new(),
            granted_credential_ids: Vec::new(),
            custom_model_confirmed: true,
        })
        .await
        .unwrap();
    assert_eq!(route.upstream_account_id, primary.id);
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "deletion-readiness-manager".into(),
                scopes: vec!["providers:read".into(), "providers:write".into()],
                tenant_external_id: Some("deletion-readiness".into()),
            },
            pepper,
        )
        .await
        .unwrap();
    let readiness_path = format!(
        "/internal/v1/upstreams/{}/deletion-readiness?tenant_external_id=deletion-readiness",
        retired.id
    );
    let (status, readiness) =
        json_request(&state, "GET", &readiness_path, &service.token, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(readiness["requires_disabled"], true);
    assert_eq!(readiness["model_route_count"], 1);
    assert_eq!(readiness["request_history_count"], 0);
    assert_eq!(readiness["generation_history_count"], 0);
    assert_eq!(readiness["imported_for_audit"], false);
    assert_eq!(readiness["can_delete"], false);

    let (status, disabled) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/upstreams/{}", retired.id),
        &service.token,
        None,
        Some(json!({
            "tenant_external_id": "deletion-readiness",
            "status": "disabled",
            "expected_updated_at": retired.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let disabled = account(disabled);
    let (status, _) = json_request(
        &state,
        "PATCH",
        &format!("/internal/v1/upstreams/{}", retired.id),
        &service.token,
        None,
        Some(json!({
            "tenant_external_id": "deletion-readiness",
            "status": "active",
            "expected_updated_at": disabled.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = json_request(
        &state,
        "DELETE",
        &format!(
            "/internal/v1/upstreams/{}?tenant_external_id=deletion-readiness&expected_updated_at={}",
            retired.id, disabled.updated_at
        ),
        &service.token,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query(
        "INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id, upstream_account_id, model_route_id) VALUES ($1, $2, $3, 1, 'openai', 'deletion-ready-model', 0, 0, 0, '{}', $4, $5, $6)",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(retired.tenant_id.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(retired.id.to_string())
    .bind(route.id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO generation_jobs (id, tenant_id, key_id, upstream_account_id, reservation_id, public_model, upstream_model, driver, status, request_object, estimated_units, next_attempt_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 'deletion-ready-model', 'provider-model', 'retired-historical', 'failed', '{}', 1, 1, 1, 1)",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(retired.tenant_id.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(retired.id.to_string())
    .bind(Uuid::now_v7().to_string())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO upstream_account_imports (tenant_id, import_kind, source_key, contract_version, payload_digest, upstream_account_id, created_at) VALUES ($1, 'cpa_managed_oauth', $2, 1, $3, $4, 1)",
    )
    .bind(retired.tenant_id.to_string())
    .bind("a".repeat(64))
    .bind("b".repeat(64))
    .bind(retired.id.to_string())
    .execute(&pool)
    .await
    .unwrap();

    let (status, readiness) =
        json_request(&state, "GET", &readiness_path, &service.token, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(readiness["requires_disabled"], false);
    assert_eq!(readiness["model_route_count"], 1);
    assert_eq!(readiness["request_history_count"], 1);
    assert_eq!(readiness["generation_history_count"], 1);
    assert_eq!(readiness["imported_for_audit"], true);
    assert_eq!(readiness["can_delete"], false);
}

#[tokio::test]
async fn deleting_a_disabled_unreferenced_upstream_keeps_history_and_a_sanitized_identity_snapshot()
{
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("upstream-history-delete.db")
            .display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "history-delete".into(),
                name: "deleted-history-provider".into(),
                driver: "http-json".into(),
                config: json!({"base_url": "https://api.example.test"}),
                credential: UpstreamCredential::ApiKey {
                    value: "history-delete-secret".into(),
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
    let disabled = state
        .db
        .set_upstream_account_status(
            upstream.id,
            "history-delete",
            "disabled",
            upstream.updated_at,
        )
        .await
        .unwrap();

    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    let request_id = Uuid::now_v7();
    let generation_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id, upstream_account_id) VALUES ($1, $2, $3, 1, 'openai', 'history-delete-model', 0, 0, 0, '{}', $4, $5)",
    )
    .bind(request_id.to_string())
    .bind(upstream.tenant_id.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(upstream.id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO generation_jobs (id, tenant_id, key_id, upstream_account_id, reservation_id, public_model, upstream_model, driver, status, request_object, estimated_units, next_attempt_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 'history-delete-model', 'history-delete-model', 'http-json', 'failed', '{}', 1, 1, 1, 1)",
    )
    .bind(generation_id.to_string())
    .bind(upstream.tenant_id.to_string())
    .bind(Uuid::now_v7().to_string())
    .bind(upstream.id.to_string())
    .bind(Uuid::now_v7().to_string())
    .execute(&pool)
    .await
    .unwrap();

    let readiness = state
        .db
        .upstream_deletion_readiness(upstream.id, "history-delete")
        .await
        .unwrap();
    assert!(!readiness.requires_disabled);
    assert_eq!(readiness.model_route_count, 0);
    assert_eq!(readiness.request_history_count, 1);
    assert_eq!(readiness.generation_history_count, 1);
    assert!(readiness.can_delete);

    state
        .db
        .delete_upstream_account(upstream.id, "history-delete", disabled.updated_at)
        .await
        .unwrap();

    assert!(
        state
            .db
            .list_upstream_accounts("history-delete")
            .await
            .unwrap()
            .into_iter()
            .all(|value| value.id != upstream.id)
    );
    let retained_request: String =
        sqlx::query_scalar("SELECT upstream_account_id FROM request_records WHERE id = $1")
            .bind(request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained_request, upstream.id.to_string());
    let retained_generation: String =
        sqlx::query_scalar("SELECT upstream_account_id FROM generation_jobs WHERE id = $1")
            .bind(generation_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained_generation, upstream.id.to_string());
    let snapshot = sqlx::query(
        "SELECT tenant_id, name, driver, auth_kind, credential_generation, created_at, deleted_at FROM deleted_upstream_account_snapshots WHERE upstream_account_id = $1",
    )
    .bind(upstream.id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        snapshot.try_get::<String, _>("tenant_id").unwrap(),
        upstream.tenant_id.to_string()
    );
    assert_eq!(
        snapshot.try_get::<String, _>("name").unwrap(),
        upstream.name
    );
    assert_eq!(
        snapshot.try_get::<String, _>("driver").unwrap(),
        upstream.driver
    );
    assert_eq!(
        snapshot.try_get::<String, _>("auth_kind").unwrap(),
        upstream.auth_kind
    );
    assert_eq!(
        snapshot.try_get::<i64, _>("credential_generation").unwrap(),
        upstream.credential_generation
    );
    assert_eq!(
        snapshot.try_get::<i64, _>("created_at").unwrap(),
        upstream.created_at
    );
    assert!(snapshot.try_get::<i64, _>("deleted_at").unwrap() >= disabled.updated_at);
    let credentials: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_credentials WHERE upstream_account_id = $1",
    )
    .bind(upstream.id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(credentials, 0);
}

#[tokio::test]
async fn private_proxy_requires_global_operator_and_never_appears_in_account_view() {
    let mock = MockServer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("upstream-private-proxy.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    state
        .db
        .create_tenant("proxied-tenant", None)
        .await
        .expect("create active tenant before issuing scoped service credential");
    let tenant_service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "tenant-proxy-manager".into(),
                scopes: vec!["providers:write".into()],
                tenant_external_id: Some("proxied-tenant".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let body = json!({
        "tenant_external_id": "proxied-tenant",
        "name": "private-proxied-account",
        "driver": "http-json",
        "config": {"base_url": mock.uri(), "network_scope": "public"},
        "credential": {
            "type": "api_key_proxy",
            "value": "never-return-api-secret",
            "header": "authorization",
            "prefix": "Bearer ",
            "proxy_url": "socks5://proxy-user:never-return-proxy-secret@10.20.30.40:1080",
            "proxy_network_scope": "private"
        }
    });

    let (status, denied) = json_request(
        &state,
        "POST",
        "/internal/v1/upstreams",
        &tenant_service.token,
        None,
        Some(body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(!denied.to_string().contains("never-return"));

    let (status, created) = json_request(
        &state,
        "POST",
        "/internal/v1/upstreams",
        &state.config.service_token,
        None,
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let serialized = created.to_string();
    assert!(!serialized.contains("never-return"));
    assert!(!serialized.contains("10.20.30.40"));
    assert_eq!(created["auth_kind"], "api_key");

    let account_id = created["id"].as_str().unwrap();
    let (status, rotated) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{account_id}/credential"),
        &tenant_service.token,
        Some("tenant-key-only-rotation"),
        Some(json!({"credential": {
            "type": "api_key", "value": "replacement-secret"
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rotated["credential_generation"], 2);
    assert!(!rotated.to_string().contains("replacement-secret"));

    let (status, denied_change) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{account_id}/credential"),
        &tenant_service.token,
        Some("tenant-proxy-change"),
        Some(json!({"credential": {
            "type": "api_key_proxy",
            "value": "another-secret",
            "proxy_url": "socks5://10.20.30.41:1080",
            "proxy_network_scope": "private"
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(!denied_change.to_string().contains("10.20.30.41"));

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{account_id}/credential"),
        &state.config.service_token,
        Some("proxied-account-oauth-bypass"),
        Some(json!({"credential": {
            "type": "oauth", "access_token": "must-not-remove-proxy"
        }})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn global_operator_update_still_requires_the_resource_tenant_and_supported_schema() {
    let mock = MockServer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("upstream-global.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url))
        .await
        .unwrap();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "global-managed-tenant".into(),
                name: "global-managed".into(),
                driver: "http-json".into(),
                config: json!({"base_url": mock.uri()}),
                credential: UpstreamCredential::None,
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some("https://api2.cursor.sh/auth/exchange_user_api_key".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &state.config.service_token,
        None,
        Some(json!({
            "tenant_external_id": "wrong-tenant",
            "name": "not-written",
            "config": {"base_url": mock.uri()},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", upstream.id),
        &state.config.service_token,
        None,
        Some(json!({
            "tenant_external_id": "global-managed-tenant",
            "name": "not-written",
            "config": {"base_url": mock.uri(), "credential": "must-not-live-in-config"},
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn upstream_name_only_edit_requires_write_scope_tenant_and_current_revision() {
    let mock = MockServer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("upstream-rename-authorization.db")
            .display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let mut accounts = Vec::new();
    for (tenant, name) in [
        ("rename-a", "original"),
        ("rename-a", "taken"),
        ("rename-b", "hidden"),
    ] {
        accounts.push(
            state
                .db
                .create_upstream_account(
                    CreateUpstreamAccountInput {
                        tenant_external_id: tenant.into(),
                        name: name.into(),
                        driver: "http-json".into(),
                        config: json!({"base_url": mock.uri()}),
                        credential: UpstreamCredential::ApiKey {
                            value: "rename-fixture-secret".into(),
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
                .unwrap(),
        );
    }
    let original = &accounts[0];
    let mut tokens = Vec::new();
    for (name, tenant, scopes) in [
        ("rename-writer", "rename-a", vec!["providers:write".into()]),
        ("rename-reader", "rename-a", vec!["providers:read".into()]),
        ("hidden-writer", "rename-b", vec!["providers:write".into()]),
    ] {
        tokens.push(
            state
                .db
                .create_service_token(
                    CreateServiceTokenInput {
                        name: name.into(),
                        scopes,
                        tenant_external_id: Some(tenant.into()),
                    },
                    pepper,
                )
                .await
                .unwrap()
                .token,
        );
    }
    let edit = |tenant: &str, name: &str, revision: i64| {
        json!({
            "tenant_external_id": tenant, "name": name, "expected_updated_at": revision
        })
    };
    for (token, id, tenant) in [
        (&tokens[1], original.id, "rename-a"),
        (&tokens[2], original.id, "rename-a"),
        (&tokens[2], original.id, "rename-b"),
        (&tokens[0], accounts[2].id, "rename-a"),
        (&state.config.service_token, original.id, "rename-b"),
        (&tokens[0], Uuid::now_v7(), "rename-a"),
    ] {
        let (status, _) = json_request(
            &state,
            "PUT",
            &format!("/internal/v1/upstreams/{id}"),
            token,
            None,
            Some(edit(tenant, "not-written", original.updated_at)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    for name in ["", "   ", "control\nname", &"x".repeat(201)] {
        let (status, _) = json_request(
            &state,
            "PUT",
            &format!("/internal/v1/upstreams/{}", original.id),
            &tokens[0],
            None,
            Some(edit("rename-a", name, original.updated_at)),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", original.id),
        &tokens[0],
        None,
        Some(edit("rename-a", " taken ", original.updated_at)),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", original.id),
        &tokens[0],
        None,
        Some(edit("rename-a", "original", original.updated_at - 1)),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    for config in [Value::Null, json!({}), json!([])] {
        let mut body = edit("rename-a", "not-written", original.updated_at);
        body["config"] = config;
        let (status, _) = json_request(
            &state,
            "PUT",
            &format!("/internal/v1/upstreams/{}", original.id),
            &tokens[0],
            None,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    for field in ["credential", "status", "driver", "proxy_url", "unknown"] {
        let mut body = edit("rename-a", "not-written", original.updated_at);
        body[field] = Value::Null;
        let response = api::router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/internal/v1/upstreams/{}", original.id))
                    .header(header::AUTHORIZATION, format!("Bearer {}", tokens[0]))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let unchanged = state
        .db
        .upstream_account_for_reauthorization(original.id, "rename-a")
        .await
        .unwrap();
    assert_eq!(unchanged.name, original.name);
    assert_eq!(unchanged.updated_at, original.updated_at);

    let (status, renamed) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", original.id),
        &tokens[0],
        None,
        Some(edit("rename-a", " hidden ", original.updated_at)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        renamed,
        json!({
            "id": original.id,
            "tenant_id": original.tenant_id,
            "tenant_external_id": "rename-a",
            "name": "hidden",
            "updated_at": renamed["updated_at"],
        })
    );
    let after = state
        .db
        .upstream_account_for_reauthorization(original.id, "rename-a")
        .await
        .unwrap();
    let mut expected = original.clone();
    expected.name = "hidden".into();
    expected.updated_at = renamed["updated_at"].as_i64().unwrap();
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    assert!(renamed["updated_at"].as_i64().unwrap() > original.updated_at);
    for name in ["stale-name", "hidden"] {
        let (status, _) = json_request(
            &state,
            "PUT",
            &format!("/internal/v1/upstreams/{}", original.id),
            &tokens[0],
            None,
            Some(edit("rename-a", name, original.updated_at)),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
    }
    let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver = 'unavailable-provider' WHERE id = $1")
        .bind(original.id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let (status, receipt) = json_request(
        &state,
        "PUT",
        &format!("/internal/v1/upstreams/{}", original.id),
        &tokens[0],
        None,
        Some(edit(
            "rename-a",
            "not-written",
            renamed["updated_at"].as_i64().unwrap(),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        receipt,
        json!({
            "id": original.id,
            "tenant_id": original.tenant_id,
            "tenant_external_id": "rename-a",
            "name": "not-written",
            "updated_at": receipt["updated_at"],
        })
    );
    assert!(receipt["updated_at"].as_i64().unwrap() > renamed["updated_at"].as_i64().unwrap());
    let retained_driver: String =
        sqlx::query_scalar("SELECT driver FROM upstream_accounts WHERE id = $1")
            .bind(original.id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained_driver, "unavailable-provider");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn kimi_name_only_edit_preserves_expired_and_disconnected_account_state_without_decryption() {
    for disconnected in [false, true] {
        let mock = MockServer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("kimi-rename.db").display()
        );
        let state = AppState::initialize(Config::for_test(database_url.clone()))
            .await
            .unwrap();
        let pepper = state.config.key_pepper.as_bytes();
        let original = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "kimi-rename".into(),
                    name: "Kimi".into(),
                    driver: "kimi-oauth".into(),
                    config: json!({"base_url": mock.uri(), "network_scope": "private"}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "rename-kimi-access".into(),
                        refresh_token: Some("rename-kimi-refresh".into()),
                        expires_at: None,
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: Some(json!({"account_id": "identity-0142"})),
                        proxy_url: Some("socks5h://fixture:proxy-secret@127.0.0.1:9".into()),
                        proxy_network_scope: Some(
                            memeloop_token_center::network::OutboundScope::Private,
                        ),
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("kimi-oauth".into()),
                    oauth_refresh_url: Some(format!("{}/oauth/token", mock.uri())),
                },
                pepper,
            )
            .await
            .unwrap();
        let (route, _) = state
            .db
            .create_routed_model_route(CreateRoutedModelRouteInput {
                context_window: None,
                tenant_external_id: "kimi-rename".into(),
                public_model: "rename-public".into(),
                upstream_model: "rename-upstream".into(),
                protocol: "openai".into(),
                priority: 0,
                enabled: true,
                upstream_account_ids: vec![original.id],
                upstream_models_by_account: Default::default(),
                custom_model_confirmed_accounts: vec![],
                included_provider_group_ids: Vec::new(),
                excluded_provider_group_ids: Vec::new(),
                route_group_ids: Vec::new(),
                route_group_names: Vec::new(),
                granted_credential_ids: Vec::new(),
                custom_model_confirmed: true,
            })
            .await
            .unwrap();
        let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
        sqlx::query(
            "UPDATE upstream_credentials SET expires_at = 10 WHERE upstream_account_id = $1",
        )
        .bind(original.id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        if disconnected {
            state
                .db
                .disconnect_upstream_oauth(original.id, "kimi-rename", original.updated_at, pepper)
                .await
                .unwrap();
        }
        let stored_config = json!({
            "base_url": mock.uri(), "network_scope": "private",
            "__mtc_transport_proxy_binding": {"binding_version": 7}
        })
        .to_string();
        sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
            .bind(&stored_config)
            .bind(original.id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE upstream_credentials SET credential_ciphertext = 'unreadable-fixture-ciphertext' WHERE upstream_account_id = $1")
            .bind(original.id.to_string()).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transport_proxy_bindings (account_id, version, updated_at) VALUES ($1, 7, 42)")
            .bind(original.id.to_string()).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO upstream_model_catalog_state (upstream_account_id, tenant_id, credential_generation, status, last_attempt_at, last_error_code) VALUES ($1, $2, 1, 'failed', 42, 'fixture-preserved')")
            .bind(original.id.to_string()).bind(original.tenant_id.to_string()).execute(&pool).await.unwrap();

        sqlx::query("CREATE TRIGGER rename_account_write_guard BEFORE UPDATE OF tenant_id, driver, auth_kind, config_json, status, credential_generation, oauth_session_id, oauth_driver, oauth_refresh_url, created_at ON upstream_accounts BEGIN SELECT RAISE(ABORT, 'rename touched protected account state'); END")
            .execute(&pool).await.unwrap();
        for table in [
            "upstream_credentials",
            "upstream_oauth_refresh_leases",
            "model_routes",
            "model_route_upstream_accounts",
            "upstream_models",
            "upstream_model_catalog_snapshots",
            "upstream_model_catalog_state",
            "transport_proxy_bindings",
            "transport_proxy_groups",
            "transport_proxy_management_audit",
        ] {
            for operation in ["INSERT", "UPDATE", "DELETE"] {
                sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TRIGGER rename_guard_{table}_{operation} BEFORE {operation} ON {table} BEGIN SELECT RAISE(ABORT, 'rename touched unrelated state'); END")))
                    .execute(&pool).await.unwrap();
            }
        }
        let service = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: "Kimi rename operator".into(),
                    scopes: vec!["providers:write".into()],
                    tenant_external_id: Some("kimi-rename".into()),
                },
                pepper,
            )
            .await
            .unwrap();
        let before = state
            .db
            .upstream_account_for_reauthorization(original.id, "kimi-rename")
            .await
            .unwrap();
        let (status, renamed) = json_request(
            &state,
            "PUT",
            &format!("/internal/v1/upstreams/{}", original.id),
            &service.token,
            None,
            Some(json!({
                "tenant_external_id": "kimi-rename", "name": " Kimi OAuth 0142 ",
                "expected_updated_at": before.updated_at
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let mut expected = before.clone();
        expected.name = "Kimi OAuth 0142".into();
        expected.updated_at = renamed["updated_at"].as_i64().unwrap();
        assert_eq!(
            renamed,
            json!({
                "id": before.id,
                "tenant_id": before.tenant_id,
                "tenant_external_id": "kimi-rename",
                "name": "Kimi OAuth 0142",
                "updated_at": expected.updated_at,
            })
        );
        let after = state
            .db
            .upstream_account_for_reauthorization(original.id, "kimi-rename")
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(after).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert!(renamed["updated_at"].as_i64().unwrap() > before.updated_at);
        for secret in [
            "rename-kimi-access",
            "rename-kimi-refresh",
            "proxy-secret",
            "identity-0142",
            "unreadable-fixture-ciphertext",
            "__mtc_transport_proxy_binding",
        ] {
            assert!(!renamed.to_string().contains(secret));
        }
        let stored: String =
            sqlx::query_scalar("SELECT config_json FROM upstream_accounts WHERE id = $1")
                .bind(original.id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, stored_config);
        let credential = sqlx::query("SELECT credential_ciphertext, generation, expires_at, revoked_at FROM upstream_credentials WHERE upstream_account_id = $1")
            .bind(original.id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            credential
                .try_get::<String, _>("credential_ciphertext")
                .unwrap(),
            "unreadable-fixture-ciphertext"
        );
        assert_eq!(credential.try_get::<i64, _>("generation").unwrap(), 1);
        assert_eq!(credential.try_get::<i64, _>("expires_at").unwrap(), 10);
        assert_eq!(
            credential
                .try_get::<Option<i64>, _>("revoked_at")
                .unwrap()
                .is_some(),
            disconnected
        );
        let route_account: String =
            sqlx::query_scalar("SELECT upstream_account_id FROM model_routes WHERE id = $1")
                .bind(route.id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(route_account, original.id.to_string());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(mock.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn upstream_notes_are_tenant_scoped_markdown_and_do_not_touch_transport() {
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("upstream-notes.db").display()
    );
    let state = AppState::initialize(Config::for_test(database_url.clone()))
        .await
        .unwrap();
    let pepper = state.config.key_pepper.as_bytes();
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "notes-tenant".into(),
                name: "noted upstream".into(),
                driver: "http-json".into(),
                config: json!({"base_url":"https://api.example.test"}),
                credential: UpstreamCredential::ApiKey {
                    value: "notes-fixture-secret".into(),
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
    let expected_config = upstream.config.clone();
    let expected_generation = upstream.credential_generation;
    let mut reader = None;
    let mut writer = None;
    for (name, scopes) in [
        ("notes-reader", vec!["providers:read".into()]),
        ("notes-writer", vec!["providers:write".into()]),
    ] {
        let token = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: name.into(),
                    scopes,
                    tenant_external_id: Some("notes-tenant".into()),
                },
                pepper,
            )
            .await
            .unwrap()
            .token;
        if name == "notes-reader" {
            reader = Some(token);
        } else {
            writer = Some(token);
        }
    }
    let reader = reader.unwrap();
    let writer = writer.unwrap();
    let notes_path = format!(
        "/internal/v1/upstreams/{}/notes?tenant_external_id=notes-tenant",
        upstream.id
    );
    let (status, initial) = json_request(&state, "GET", &notes_path, &reader, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(initial["notes"], Value::Null);
    assert_eq!(initial["notes_format"], "markdown");
    assert_eq!(initial["updated_at"], upstream.updated_at);

    let write_path = format!("/internal/v1/upstreams/{}/notes", upstream.id);
    let markdown =
        "官网: [Memeloop](https://www.example.test)\n\n文档: https://docs.example.test/setup";
    let (status, _) = json_request(
        &state,
        "PATCH",
        &write_path,
        &reader,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "notes": markdown,
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    let (status, saved) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "notes": markdown,
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(saved["notes"], markdown);
    assert_eq!(saved["notes_format"], "markdown");
    let saved_revision = saved["updated_at"].as_i64().unwrap();
    assert!(saved_revision > upstream.updated_at);

    let (status, listed) = json_request(
        &state,
        "GET",
        "/internal/v1/upstreams?tenant_external_id=notes-tenant",
        &reader,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed[0]["notes"], markdown);

    let (status, _) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "wrong-tenant",
            "notes": "must not cross tenants",
            "expected_updated_at": saved_revision
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "notes": "stale",
            "expected_updated_at": upstream.updated_at
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let oversized = "x".repeat(16_385);
    for invalid in ["contains\u{0007}control", oversized.as_str()] {
        let (status, _) = json_request(
            &state,
            "PATCH",
            &write_path,
            &writer,
            None,
            Some(json!({
                "tenant_external_id": "notes-tenant",
                "notes": invalid,
                "expected_updated_at": saved_revision
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let (status, _) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "notes": 5,
            "expected_updated_at": saved_revision
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, cleared) = json_request(
        &state,
        "PATCH",
        &write_path,
        &writer,
        None,
        Some(json!({
            "tenant_external_id": "notes-tenant",
            "notes": null,
            "expected_updated_at": saved_revision
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["notes"], Value::Null);

    let (persisted, credential) = state
        .db
        .upstream_account_with_credential(upstream.id, pepper)
        .await
        .unwrap();
    assert_eq!(persisted.notes, None);
    assert_eq!(persisted.config, expected_config);
    assert_eq!(persisted.credential_generation, expected_generation);
    assert!(matches!(credential, UpstreamCredential::ApiKey { .. }));
}

#[tokio::test]
async fn postgres_upstream_notes_cas_fence_when_configured() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let state = AppState::initialize(Config::for_test(url)).await.unwrap();
    let tenant = format!("notes-pg-{}", Uuid::now_v7());
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: "postgres noted upstream".into(),
                driver: "http-json".into(),
                config: json!({"base_url":"http://127.0.0.1:1"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(account.notes, None);

    let saved = state
        .db
        .update_upstream_account_notes(
            account.id,
            &tenant,
            Some("**markdown**".into()),
            account.updated_at,
        )
        .await
        .unwrap();
    assert_eq!(saved.notes.as_deref(), Some("**markdown**"));
    assert!(saved.updated_at > account.updated_at);

    let stale = state
        .db
        .update_upstream_account_notes(
            account.id,
            &tenant,
            Some("stale".into()),
            account.updated_at,
        )
        .await;
    assert!(matches!(
        stale,
        Err(memeloop_token_center::error::AppError::Conflict(_))
    ));

    let cleared = state
        .db
        .update_upstream_account_notes(account.id, &tenant, None, saved.updated_at)
        .await
        .unwrap();
    assert_eq!(cleared.notes, None);
    let reloaded = state
        .db
        .get_upstream_account_notes(account.id, &tenant)
        .await
        .unwrap();
    assert_eq!(reloaded.notes, None);
    assert_eq!(reloaded.updated_at, cleared.updated_at);
}
