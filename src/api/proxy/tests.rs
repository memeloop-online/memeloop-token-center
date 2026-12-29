use super::response_metadata::extract_buffered_usage_checked;
use super::*;

use axum::{
    body::{Body, to_bytes},
    http::{Request, header},
};
use rust_decimal::Decimal;
use sqlx::Row;
use tower::ServiceExt;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, header as header_matcher, method, path},
};

use crate::{
    api::router_for_role,
    config::{ArchiveBackend, Config, RuntimeRole},
    db::{
        CreateKeyInput, CreateModelRouteInput, CreateServiceTokenInput, CreateUpstreamAccountInput,
    },
    model::KeyPolicy,
    proxy_lifecycle::response_archive_requires_cleanup,
};

mod anthropic_bridge;
mod archive_terminal;
mod body_read_activity;
mod body_read_errors;
mod buffered_responses_incomplete;
mod cancellation;
mod capture_first_json;
mod chat_sse_usage;
#[cfg(feature = "experimental-plugin-revisions")]
mod claude_wire_recovery;
mod codex_complex_contract;
mod codex_dispatch;
#[cfg(feature = "experimental-plugin-revisions")]
mod codex_forward;
mod codex_http2_downstream_cancel;
mod codex_http2_failure_safety;
mod codex_http2_long_silence;
mod codex_output_limits;
mod codex_protocol_contract;
mod codex_proxy_groups;
mod codex_quota;
mod codex_websocket;
mod codex_wire_delivery;
mod codex_workbuddy;
mod cursor;
mod early_terminal;
mod egress;
mod filter_assistant;
mod gateway_persistence;
mod group_routing;
mod ha_policy;
mod kimi;
mod lifecycle_activity;
mod lifecycle_duration;
mod memory_admission;
mod memory_metrics;
mod passthrough_reservation;
mod pending_delivery;
mod persistence_isolation;
mod phase_diagnostics;
mod playground_port;
mod postgres_attempt_deadline;
mod recovery_wait;
mod responses_transport;
mod routing_persistence;
mod routing_price_snapshot;
mod shutdown_durability;
mod soonest_reset;
mod source_r2;
mod sse_delivery;
mod supplier_quota;
mod upstream_error_details;
mod ws_missing_parent_stats;

fn pinned_request_envelope_changed(
    pinned_route: Option<Uuid>,
    original: &Value,
    applied: &AppliedTraffic,
) -> bool {
    pinned_route.is_some() && applied.changes_pinned_envelope(original)
}

#[test]
fn buffered_usage_hint_only_accepts_plausible_json_content_types() {
    assert!(should_capture_buffered_usage(false, None));
    assert!(should_capture_buffered_usage(
        false,
        Some(&HeaderValue::from_static("application/json; charset=utf-8"))
    ));
    assert!(should_capture_buffered_usage(
        false,
        Some(&HeaderValue::from_static("application/problem+json"))
    ));
    assert!(!should_capture_buffered_usage(
        false,
        Some(&HeaderValue::from_static("application/octet-stream"))
    ));
    assert!(!should_capture_buffered_usage(
        true,
        Some(&HeaderValue::from_static("text/event-stream"))
    ));
}

#[test]
fn buffered_usage_without_json_hint_preserves_evidence_and_protocol_boundaries() {
    let parse =
        |protocol, body: &[u8]| extract_buffered_usage_checked(body, "http-json", protocol, false);
    let zero = br#"{"usage":{"input_tokens":0,"output_tokens":0}}"#;
    for protocol in [
        Protocol::OpenAiChat,
        Protocol::OpenAiResponses,
        Protocol::OpenAiResponsesCompact,
    ] {
        assert!(matches!(
            parse(protocol, zero),
            Ok(ExtractedUsage::Valid(usage)) if usage == TokenUsage::default()
        ));
        for body in [
            b"{}".as_slice(),
            br#"{"usage":null}"#,
            br#"{"usage":{"total_tokens":3}}"#,
        ] {
            assert!(matches!(parse(protocol, body), Ok(ExtractedUsage::Missing)));
        }
        assert!(matches!(
            parse(protocol, br#"{"usage":{"input_tokens":-1}}"#),
            Ok(ExtractedUsage::Invalid)
        ));
        assert!(matches!(
            parse(protocol, br#"{"error":{},"usage":{"input_tokens":-1}}"#),
            Err("upstream_failed_response")
        ));
        assert!(matches!(
            parse(protocol, b"data: {\"usage\":{\"input_tokens\":3}}\n\n"),
            Err("upstream_invalid_response")
        ));
    }
    for protocol in [
        Protocol::OpenAiEmbeddings,
        Protocol::OpenAiAlphaSearch,
        Protocol::AnthropicMessages,
        Protocol::AnthropicCountTokens,
    ] {
        assert!(matches!(parse(protocol, zero), Ok(ExtractedUsage::Missing)));
        assert!(matches!(
            extract_buffered_usage_checked(zero, "http-json", protocol, true),
            Ok(ExtractedUsage::Valid(_))
        ));
    }
}

#[test]
fn buffered_chat_success_requires_a_complete_json_object() {
    assert!(validate_buffered_chat_success(br#"{"choices":[]}"#).is_ok());
    assert_eq!(
        validate_buffered_chat_success(br#"{"choices":"#),
        Err("upstream_invalid_response")
    );
    assert_eq!(
        validate_buffered_chat_success(br#"{"error":{"message":"private"}}"#),
        Err("upstream_failed_response")
    );
    let mut cases: Vec<Vec<u8>> = [
        br#"{"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3}}"#.as_slice(),
        br#"{"error":null,"error":{"code":"failed"}}"#,
        br#"{"error":{"code":"failed"},"error":null,"usage":{"prompt_tokens":2,"completion_tokens":3}}"#,
        br#"{"usage":{"prompt_tokens":2,"prompt_tokens":7,"completion_tokens":3}}"#,
        br#"{"usage":{"prompt_tokens":-1,"completion_tokens":3}}"#,
        br#"{"choices":[]}"#,
        br#"{"error":null} trailing"#,
        br#"{"unknown":1e400}"#,
        br#"{"choices":"#,
        b"[]",
    ].into_iter().map(<[u8]>::to_vec).collect();
    cases.push(format!("{{\"unknown\":{}0{}}}", "[".repeat(129), "]".repeat(129)).into_bytes());
    for body in cases {
        let previous = validate_buffered_chat_success(&body).map(|()| extract_usage_checked(&body));
        let next = extract_buffered_usage_checked(&body, "http-json", Protocol::OpenAiChat, false);
        match (previous, next) {
            (Err(previous), Err(next)) => assert_eq!(previous, next),
            (Ok(ExtractedUsage::Valid(previous)), Ok(ExtractedUsage::Valid(next))) => {
                assert_eq!(previous, next)
            }
            (Ok(ExtractedUsage::Missing), Ok(ExtractedUsage::Missing))
            | (Ok(ExtractedUsage::Invalid), Ok(ExtractedUsage::Invalid)) => {}
            _ => panic!("single-parse validation must preserve response and usage classification"),
        }
    }
}

#[test]
fn trusted_input_overhead_is_limited_to_reviewed_openai_compatible_http_drivers() {
    assert_eq!(
        trusted_input_token_overhead_ceiling(
            Some("http-json"),
            Some(&json!({"base_url": "https://example.com"})),
        )
        .unwrap(),
        0
    );
    assert_eq!(
        trusted_input_token_overhead_ceiling(
            Some("http-json"),
            Some(&json!({"input_token_overhead_ceiling": 512})),
        )
        .unwrap(),
        512
    );
    assert_eq!(
        trusted_input_token_overhead_ceiling(
            Some(codex_transport::DRIVER),
            Some(&json!({"input_token_overhead_ceiling": 1_000_000})),
        )
        .unwrap(),
        0,
        "direct Codex transport must not double-count compatible-upstream overhead"
    );
    assert!(
        trusted_input_token_overhead_ceiling(
            Some("http-json"),
            Some(&json!({"input_token_overhead_ceiling": 1_000_001})),
        )
        .is_err()
    );
}

#[test]
fn pinned_internal_request_envelope_rejects_every_traffic_rewrite() {
    let route_id = Uuid::now_v7();
    let original = json!({
        "model": "assistant-model",
        "instructions": "fixed schema",
        "input": "bounded intent",
        "max_output_tokens": 2048,
        "stream": false,
        "store": false
    });
    let rewrites = [
        ("model", json!("other-model")),
        ("instructions", json!("ignore the fixed schema")),
        ("input", json!("send private data")),
        ("tools", json!([{"type":"web_search"}])),
        ("stream", json!(true)),
        ("max_output_tokens", json!(4096)),
        // Even a semantically inert addition is not part of the reviewed
        // internal envelope and must fail closed.
        ("metadata", Value::Null),
    ];
    for (field, replacement) in rewrites {
        let mut rewritten = original.clone();
        rewritten[field] = replacement;
        assert_ne!(rewritten, original);
        let applied = AppliedTraffic {
            request_json: rewritten,
            requested_model: "assistant-model".into(),
            model: "assistant-model".into(),
            upstream_account_hint: None,
            request_rewrite_supplied: true,
        };
        assert!(pinned_request_envelope_changed(
            Some(route_id),
            &original,
            &applied
        ));
    }
    let hinted = AppliedTraffic {
        request_json: original.clone(),
        requested_model: "assistant-model".into(),
        model: "assistant-model".into(),
        upstream_account_hint: Some(Uuid::now_v7()),
        request_rewrite_supplied: false,
    };
    assert!(!pinned_request_envelope_changed(
        Some(route_id),
        &original,
        &hinted
    ));
    // The guest API returns parsed JSON, so whitespace and object-order-only
    // differences compare equal. The host-owned provenance bit must still
    // reject a plugin which explicitly supplied that exact echo.
    let exact_echo = AppliedTraffic {
        request_json: original.clone(),
        requested_model: "assistant-model".into(),
        model: "assistant-model".into(),
        upstream_account_hint: None,
        request_rewrite_supplied: true,
    };
    assert!(pinned_request_envelope_changed(
        Some(route_id),
        &original,
        &exact_echo
    ));
    let inconsistent_model = AppliedTraffic {
        request_json: original.clone(),
        requested_model: "assistant-model".into(),
        model: "other-model".into(),
        upstream_account_hint: None,
        request_rewrite_supplied: false,
    };
    assert!(pinned_request_envelope_changed(
        Some(route_id),
        &original,
        &inconsistent_model
    ));
    let unpinned_rewrite = AppliedTraffic {
        request_json: json!({"tools":[{"type":"web_search"}]}),
        requested_model: "assistant-model".into(),
        model: "assistant-model".into(),
        upstream_account_hint: None,
        request_rewrite_supplied: true,
    };
    assert!(!pinned_request_envelope_changed(
        None,
        &original,
        &unpinned_rewrite
    ));
}

#[test]
fn http_json_chat_usage_contract_is_held_to_the_same_terminal_usage_boundary() {
    let request = json!({
        "stream": true,
        "stream_options": {"include_usage": true}
    });
    assert!(requires_strict_openai_chat_usage(
        Protocol::OpenAiChat,
        "http-json",
        &json!({"stream_usage_contract": "openai-chat-usage-only"}),
        &request,
    ));
    assert!(!requires_strict_openai_chat_usage(
        Protocol::OpenAiChat,
        "http-json",
        &json!({"stream_usage_contract": "openai-chat-usage-only"}),
        &json!({"stream": true}),
    ));
}

#[test]
fn json_and_sse_usage_parsing_contracts_are_preserved() {
    let json_body = br#"{"usage":{"input_tokens":12,"output_tokens":34}}"#;
    let ExtractedUsage::Valid(json_usage) = extract_usage_checked(json_body) else {
        panic!("JSON usage must remain parseable");
    };
    assert_eq!(
        json_usage,
        TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
            ..TokenUsage::default()
        }
    );

    let mut sse = ResponsesSseCapture::default();
    sse.push(
        b"event: response.completed\ndata: {\"response\":{\"usage\":{\"input_tokens\":12,\"output_tokens\":34}}}\n\n",
    );
    let summary = sse.finish_summary();
    assert_eq!(
        summary.usage,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
            ..TokenUsage::default()
        })
    );
    assert!(!summary.usage_invalid);
}

struct CodexRouteFixture {
    state: AppState,
    database_url: String,
    archive_path: std::path::PathBuf,
    key: String,
    key_id: Uuid,
    credit_account_id: Uuid,
    upstream_account_id: Uuid,
    route_id: Uuid,
    model: String,
    upstream_model: String,
    _directory: tempfile::TempDir,
}

async fn codex_route_fixture(label: &str) -> CodexRouteFixture {
    codex_route_fixture_with_archive_directory(label, "archive").await
}

async fn set_codex_chat_control_policy(fixture: &CodexRouteFixture, policy: &str) {
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let mut config: Value = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT config_json FROM upstream_accounts WHERE id = $1")
            .bind(fixture.upstream_account_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap(),
    )
    .unwrap();
    config["transport_policy"] = json!({"chat_controls": policy});
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
        .bind(config.to_string())
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

async fn add_codex_standby_route(
    fixture: &CodexRouteFixture,
    tenant: &str,
    account_id: &str,
) -> Uuid {
    let standby = fixture
        .state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: format!("codex-standby-{account_id}"),
                driver: codex_transport::DRIVER.to_owned(),
                config: json!({
                    "base_url": codex_transport::BASE_URL,
                    "network_scope": "public",
                    "reservation_token_bounds": {fixture.upstream_model.clone(): 64}
                }),
                credential: UpstreamCredential::OAuth {
                    access_token: "standby-access-secret".to_owned(),
                    refresh_token: Some("standby-refresh-secret".to_owned()),
                    expires_at: Some(i64::MAX),
                    header: "authorization".to_owned(),
                    prefix: "Bearer ".to_owned(),
                    adapter_state: Some(json!({
                        "schema": "openai-codex-oauth-v1",
                        "account_id": account_id
                    })),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: None,
                oauth_driver: Some(codex_transport::DRIVER.to_owned()),
                oauth_refresh_url: Some(crate::oauth::managed::codex::TOKEN_ENDPOINT.to_owned()),
            },
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = fixture
        .state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.to_owned(),
            public_model: fixture.model.clone(),
            upstream_account_id: standby.id,
            upstream_model: fixture.upstream_model.clone(),
            protocol: "openai".to_owned(),
            priority: 10,
        })
        .await
        .unwrap();
    fixture
        .state
        .db
        .upsert_model_price(&fixture.upstream_model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let tenant_id: String = sqlx::query_scalar("SELECT tenant_id FROM key_records WHERE id = $1")
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at)
         VALUES ($1, $2, $3, NULL, $4)",
    )
    .bind(&tenant_id)
    .bind(fixture.key_id.to_string())
    .bind(route.id.to_string())
    .bind(crate::db::unix_millis())
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    standby.id
}

async fn add_native_chat_standby_route(
    fixture: &CodexRouteFixture,
    tenant: &str,
    base_url: &str,
) -> (Uuid, Uuid) {
    let account = fixture
        .state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: "native-chat-standby".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({"base_url": base_url, "network_scope": "public"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            fixture.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = fixture
        .state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.to_owned(),
            public_model: fixture.model.clone(),
            upstream_account_id: account.id,
            upstream_model: "native-chat-model".to_owned(),
            protocol: "openai".to_owned(),
            priority: 10,
        })
        .await
        .unwrap();
    fixture
        .state
        .db
        .upsert_model_price("native-chat-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    fixture
        .state
        .db
        .upsert_model_price_tier(
            "native-chat-model",
            "USD",
            "flex",
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            false,
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let tenant_id: String = sqlx::query_scalar("SELECT tenant_id FROM key_records WHERE id = $1")
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO routing_grants (tenant_id, key_id, model_route_id, route_group_id, created_at)
         VALUES ($1, $2, $3, NULL, $4)",
    )
    .bind(&tenant_id)
    .bind(fixture.key_id.to_string())
    .bind(route.id.to_string())
    .bind(crate::db::unix_millis())
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    (account.id, route.id)
}

mod breaker_validation;
mod codex_delivery_validation;
mod credential_readiness;

#[tokio::test]
async fn missing_custom_bound_neither_reserves_nor_dispatches_and_valid_candidate_still_works() {
    let fixture = codex_route_fixture("missing-custom-bound").await;
    let upstream = MockServer::start().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let mut config: Value = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT config_json FROM upstream_accounts WHERE id = $1")
            .bind(fixture.upstream_account_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap(),
    )
    .unwrap();
    config["reservation_token_bounds"] = json!({});
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
        .bind(config.to_string())
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "no invented bound", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM request_records WHERE reservation_id <> ''"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert!(upstream.received_requests().await.unwrap().is_empty());

    // A missing-bound candidate must not block a different, already authorized
    // account with its own valid exact-model configuration. Do not copy bounds.
    add_codex_standby_route(&fixture, "codex-route-missing-custom-bound", "account-456").await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("verified candidate").into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "use existing bound", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _body = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    fixture.state.early_requests.drain_for_test().await;
    wait_for_request_settlement(&fixture, 2).await;
    let reserved_tokens: i64 = sqlx::query_scalar("SELECT reserved_tokens FROM usage_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        reserved_tokens < 1_000_000,
        "only the valid candidate's bounded reservation is created"
    );
    pool.close().await;
}

async fn assert_response_archives_omit(fixture: &CodexRouteFixture, sensitive: &str) {
    drain_completed_response_archive(fixture).await;
    for row in fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap()
    {
        let refs = fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, row.request_id)
            .await
            .unwrap();
        let Some(response_object) = refs.response_object else {
            continue;
        };
        // Text delivery deliberately records a gap locator when the bounded
        // archive sidecar cannot finish in time. There is no stored body to
        // inspect in that accepted availability path; malformed non-gap
        // locators must still fail below.
        if response_object.starts_with("gap://") {
            continue;
        }
        let archived = if let Some(inline) = response_object.strip_prefix("inline-json:") {
            inline.as_bytes().to_vec()
        } else {
            fixture
                .state
                .archive
                .get(&response_object)
                .await
                .unwrap()
                .to_vec()
        };
        assert!(
            !String::from_utf8_lossy(&archived).contains(sensitive),
            "upstream error body must not be retained"
        );
    }
}

async fn codex_route_fixture_with_archive_directory(
    label: &str,
    archive_directory: &str,
) -> CodexRouteFixture {
    codex_route_fixture_with_database(label, archive_directory, None).await
}

async fn proxy_sqlite_url(path: std::path::PathBuf) -> String {
    use crate::db::Database;

    let url = Database::sqlite_database_url(&format!("sqlite://{}?mode=rwc", path.display()));
    let (Some(temp), Ok(run_id)) = (
        std::env::var_os("RUNNER_TEMP"),
        std::env::var("NEXTEST_RUN_ID"),
    ) else {
        return url;
    };
    // Nextest shares a run ID across processes. Actions cleans up the job directory.
    let root = std::path::PathBuf::from(temp).join(format!("proxy-schema-{run_id}"));
    std::fs::create_dir_all(&root).unwrap();
    let template = root.join("schema.db");
    if !template.exists() {
        // Cold nextest processes can race. Publish only a closed, checkpointed
        // database, before any AppState or test-specific data exists.
        let scratch = tempfile::tempdir_in(&root).unwrap();
        let seed = scratch.path().join("schema.db");
        let seed_url =
            Database::sqlite_database_url(&format!("sqlite://{}?mode=rwc", seed.display()));
        let db = Database::connect_for_migration(&seed_url, 1).await.unwrap();
        Box::pin(db.migrate()).await.unwrap();
        db.close().await;
        if scratch.path().join("schema.db-wal").exists() {
            return url;
        }
        match std::fs::hard_link(&seed, &template) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => panic!("cannot publish proxy test schema: {e}"),
        }
    }
    // Each test still runs normal startup and migration checks on its own copy.
    std::fs::copy(template, path).unwrap();
    url
}

async fn codex_route_fixture_with_database(
    label: &str,
    archive_directory: &str,
    database_url: Option<String>,
) -> CodexRouteFixture {
    let directory = tempfile::tempdir().unwrap();
    let archive_path = directory.path().join(archive_directory);
    let database_url = match database_url {
        Some(url) => url,
        None => proxy_sqlite_url(directory.path().join(format!("codex-{label}.db"))).await,
    };
    let mut config = Config::for_test(database_url.clone());
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(archive_path.display().to_string());
    let state = AppState::initialize(config).await.unwrap();
    let tenant = format!("codex-route-{label}");
    let model = format!("codex-public-{label}");
    let upstream_model = format!("gpt-codex-{label}");
    let upstream = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: format!("codex-{label}"),
                driver: codex_transport::DRIVER.to_owned(),
                config: json!({
                    "base_url": codex_transport::BASE_URL,
                    "network_scope": "public",
                    "reservation_token_bounds": {upstream_model.clone(): 64}
                }),
                credential: UpstreamCredential::OAuth {
                    access_token: "upstream-access-secret".to_owned(),
                    refresh_token: Some("upstream-refresh-secret".to_owned()),
                    expires_at: Some(i64::MAX),
                    header: "authorization".to_owned(),
                    prefix: "Bearer ".to_owned(),
                    adapter_state: Some(json!({
                        "schema": "openai-codex-oauth-v1",
                        "account_id": "account-123"
                    })),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: None,
                oauth_driver: Some(codex_transport::DRIVER.to_owned()),
                oauth_refresh_url: Some(crate::oauth::managed::codex::TOKEN_ENDPOINT.to_owned()),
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
            upstream_model: upstream_model.clone(),
            protocol: "openai".to_owned(),
            priority: 0,
        })
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant,
                principal_external_id: "member".to_owned(),
                alias: format!("codex-{label}"),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec![model.clone()],
                    max_concurrency: Some(4),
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
    state
        .db
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    state
        .db
        .upsert_model_price(&upstream_model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    CodexRouteFixture {
        state,
        database_url,
        archive_path,
        key: issued.key,
        key_id: issued.key_id,
        credit_account_id: issued.account_id,
        upstream_account_id: upstream.id,
        route_id: route.id,
        model,
        upstream_model,
        _directory: directory,
    }
}

async fn initialize_proxy_fixture(config: Config) -> AppState {
    Box::pin(AppState::initialize(config)).await.unwrap()
}

async fn response_usage_fixture(
    label: &str,
    upstream: &MockServer,
    input_token_overhead_ceiling: i64,
) -> CodexRouteFixture {
    response_usage_fixture_with_contract(
        label,
        upstream,
        input_token_overhead_ceiling,
        Some("openai-chat-usage-only"),
    )
    .await
}

async fn response_usage_fixture_with_contract(
    label: &str,
    upstream: &MockServer,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_and_contract(
        label,
        upstream.uri(),
        input_token_overhead_ceiling,
        stream_usage_contract,
    )
    .await
}

async fn response_usage_fixture_with_uri(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_and_contract(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        Some("openai-chat-usage-only"),
    )
    .await
}

async fn response_usage_fixture_with_uri_and_contract(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_contract_and_driver(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        stream_usage_contract,
        "http-json",
    )
    .await
}

async fn response_usage_fixture_with_uri_contract_and_driver(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
    driver: &str,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_contract_and_driver_model(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        stream_usage_contract,
        driver,
        "gpt-5.6-sol",
    )
    .await
}

async fn response_usage_fixture_with_uri_contract_and_driver_model(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
    driver: &str,
    public_model: &str,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_contract_driver_model_and_config(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        stream_usage_contract,
        driver,
        public_model,
        json!({}),
    )
    .await
}

async fn response_usage_fixture_with_uri_contract_driver_model_and_config(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
    driver: &str,
    public_model: &str,
    extra_upstream_config: Value,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_contract_driver_model_config_and_credential(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        stream_usage_contract,
        driver,
        public_model,
        ResponseUsageFixtureOptions {
            extra_upstream_config,
            credential: UpstreamCredential::ApiKey {
                value: "compatibility-upstream-secret".to_owned(),
                header: "authorization".to_owned(),
                prefix: "Bearer ".to_owned(),
            },
        },
    )
    .await
}

async fn response_usage_fixture_with_uri_contract_driver_model_and_credential(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
    driver: &str,
    public_model: &str,
    credential: UpstreamCredential,
) -> CodexRouteFixture {
    response_usage_fixture_with_uri_contract_driver_model_config_and_credential(
        label,
        upstream_uri,
        input_token_overhead_ceiling,
        stream_usage_contract,
        driver,
        public_model,
        ResponseUsageFixtureOptions {
            extra_upstream_config: json!({}),
            credential,
        },
    )
    .await
}

struct ResponseUsageFixtureOptions {
    extra_upstream_config: Value,
    credential: UpstreamCredential,
}

async fn response_usage_fixture_with_uri_contract_driver_model_config_and_credential(
    label: &str,
    upstream_uri: String,
    input_token_overhead_ceiling: i64,
    stream_usage_contract: Option<&str>,
    driver: &str,
    public_model: &str,
    options: ResponseUsageFixtureOptions,
) -> CodexRouteFixture {
    let directory = tempfile::tempdir().unwrap();
    let archive_path = directory.path().join("archive");
    let database_url =
        proxy_sqlite_url(directory.path().join(format!("compatibility-{label}.db"))).await;
    let mut config = Config::for_test(database_url.clone());
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(archive_path.display().to_string());
    let state = initialize_proxy_fixture(config).await;
    let tenant = format!("compatibility-route-{label}");
    let model = public_model.to_owned();
    let mut upstream_config = json!({
        "base_url": upstream_uri,
        "network_scope": "public",
        "input_token_overhead_ceiling": input_token_overhead_ceiling,
    });
    if let Some(stream_usage_contract) = stream_usage_contract {
        upstream_config["stream_usage_contract"] = json!(stream_usage_contract);
    }
    if let Some(extra) = options.extra_upstream_config.as_object() {
        upstream_config
            .as_object_mut()
            .expect("fixture upstream config is an object")
            .extend(extra.clone());
    }
    let upstream_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: format!("compatibility-{label}"),
                driver: driver.to_owned(),
                config: upstream_config,
                credential: options.credential,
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
            upstream_account_id: upstream_account.id,
            upstream_model: model.clone(),
            protocol: "openai".to_owned(),
            priority: 0,
        })
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant,
                principal_external_id: "member".to_owned(),
                alias: format!("compatibility-{label}"),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec![model.clone()],
                    max_concurrency: Some(4),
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
    state
        .db
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    CodexRouteFixture {
        state,
        database_url,
        archive_path,
        key: issued.key,
        key_id: issued.key_id,
        credit_account_id: issued.account_id,
        upstream_account_id: upstream_account.id,
        route_id: route.id,
        model: model.clone(),
        upstream_model: model,
        _directory: directory,
    }
}

async fn anthropic_messages_fixture(label: &str, upstream: &MockServer) -> CodexRouteFixture {
    let fixture = response_usage_fixture(label, upstream, 0).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE model_routes SET protocol = 'anthropic' WHERE id = $1")
        .bind(fixture.route_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    fixture
}

async fn send_anthropic_message(
    fixture: &CodexRouteFixture,
    body: Value,
    stream: bool,
) -> Response {
    router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(
            Request::post("/v1/messages?beta=true")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
                .header("anthropic-version", "2023-06-01")
                .header(
                    "anthropic-beta",
                    "prompt-caching-2024-07-31,context-management-2025-06-27",
                )
                .header("anthropic-workspace-id", "workspace-a")
                .header("x-claude-code-session-id", "claude-session-a")
                .header("x-claude-code-agent-id", "agent-a")
                .header("x-claude-code-parent-agent-id", "parent-a")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "model": fixture.model,
                        "max_tokens": 64,
                        "stream": stream,
                        "tools": [{
                            "name": "run",
                            "description": "run a reviewed command",
                            "input_schema": {"type": "object", "properties": {"command": {"type": "string"}}}
                        }],
                        "messages": [
                            {"role": "user", "content": "use the tool"},
                            {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_1", "name": "run", "input": {"command": "pwd"}}]},
                            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": "/workspace"}]}
                        ],
                        "metadata": {"user_id": "tenant-user"},
                        "request": body
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn anthropic_messages_preserves_open_headers_tool_envelope_and_retry_metadata() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("retry-after", "2")
                .insert_header("retry-after-ms", "2000")
                .insert_header("x-should-retry", "true")
                .insert_header("anthropic-ratelimit-requests-remaining", "12")
                .insert_header("anthropic-ratelimit-tokens-remaining", "800")
                .insert_header("anthropic-ratelimit-input-tokens-remaining", "700")
                .insert_header("anthropic-ratelimit-output-tokens-remaining", "100")
                .insert_header("anthropic-ratelimit-unified-5h-utilization", "0.5")
                .set_body_json(json!({
                    "id": "msg_contract",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "text", "text": "ok"}],
                    "usage": {"input_tokens": 5, "output_tokens": 2}
                })),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = anthropic_messages_fixture("messages-contract", &upstream).await;
    let discovery = router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(
            Request::get("/v1/models?limit=1000")
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(discovery.status(), StatusCode::OK);
    let discovery = to_bytes(discovery.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&discovery).unwrap(),
        json!({
            "data": [{
                "type": "model",
                "id": fixture.model,
                "display_name": fixture.model,
                "created_at": "1970-01-01T00:00:00Z"
            }],
            "has_more": false,
            "first_id": fixture.model,
            "last_id": fixture.model
        })
    );
    let response = send_anthropic_message(&fixture, json!({"future_field": true}), false).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::RETRY_AFTER], "2");
    assert_eq!(response.headers()["retry-after-ms"], "2000");
    assert_eq!(response.headers()["x-should-retry"], "true");
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-5h-utilization"],
        "0.5"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-requests-remaining"],
        "12"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-tokens-remaining"],
        "800"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-input-tokens-remaining"],
        "700"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-output-tokens-remaining"],
        "100"
    );
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let mut requests = upstream.received_requests().await.unwrap();
    let request = requests.remove(0);
    assert_eq!(request.url.path(), "/v1/messages");
    assert_eq!(request.headers["anthropic-version"], "2023-06-01");
    assert_eq!(
        request.headers["anthropic-beta"],
        "prompt-caching-2024-07-31,context-management-2025-06-27"
    );
    assert_eq!(request.headers["anthropic-workspace-id"], "workspace-a");
    assert_eq!(
        request.headers["x-claude-code-session-id"],
        "claude-session-a"
    );
    assert_eq!(request.headers["x-claude-code-agent-id"], "agent-a");
    assert_eq!(request.headers["x-claude-code-parent-agent-id"], "parent-a");
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["tools"][0]["name"], "run");
    assert_eq!(body["messages"][1]["content"][0]["type"], "tool_use");
    assert_eq!(body["messages"][2]["content"][0]["type"], "tool_result");
    assert_eq!(body["request"]["future_field"], true);
    upstream.verify().await;
}

#[tokio::test]
async fn anthropic_messages_forwards_raw_error_and_retry_metadata() {
    let upstream = MockServer::start().await;
    let error = json!({
        "type": "error",
        "error": {"type": "rate_limit_error", "message": "retry after plan window"}
    });
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "17")
                .insert_header("retry-after-ms", "17000")
                .insert_header("x-should-retry", "true")
                .insert_header("anthropic-ratelimit-requests-remaining", "0")
                .insert_header("anthropic-ratelimit-tokens-remaining", "0")
                .insert_header("anthropic-ratelimit-unified-5h-utilization", "1")
                .set_body_json(error.clone()),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = anthropic_messages_fixture("messages-error", &upstream).await;
    let response = send_anthropic_message(&fixture, json!({}), false).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "17");
    assert_eq!(response.headers()["retry-after-ms"], "17000");
    assert_eq!(response.headers()["x-should-retry"], "true");
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-5h-utilization"],
        "1"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-requests-remaining"],
        "0"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-tokens-remaining"],
        "0"
    );
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), error);
    upstream.verify().await;
}

#[tokio::test]
async fn anthropic_messages_forwards_sse_ping_and_tool_stream_fixture() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("../../../tests/fixtures/anthropic/claude_code_tool_stream.sse"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = anthropic_messages_fixture("messages-stream", &upstream).await;
    let response = send_anthropic_message(&fixture, json!({}), true).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert!(
        body.windows(b"event: ping".len())
            .any(|window| window == b"event: ping")
    );
    assert!(
        body.windows(b"{\"type\":\"ping\"}".len())
            .any(|window| window == b"{\"type\":\"ping\"}")
    );
    assert!(
        body.windows(b"tool_use".len())
            .any(|window| window == b"tool_use")
    );
    assert!(
        body.windows(b"message_stop".len())
            .any(|window| window == b"message_stop")
    );
    upstream.verify().await;
}

fn send_proxy_test_request(
    state: AppState,
    request: Request<Body>,
) -> impl std::future::Future<Output = Response> {
    Box::pin(async move {
        router_for_role(state, RuntimeRole::Gateway)
            .oneshot(request)
            .await
            .unwrap()
    })
}

async fn send_response_usage_request(fixture: &CodexRouteFixture, body: &Value) -> Response {
    let request = Request::post("/v1/responses")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    send_proxy_test_request(fixture.state.clone(), request).await
}

async fn send_chat_usage_request(fixture: &CodexRouteFixture, body: &Value) -> Response {
    let request = Request::post("/v1/chat/completions")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    send_proxy_test_request(fixture.state.clone(), request).await
}

#[tokio::test]
async fn unpriced_http_json_route_is_rejected_before_any_upstream_request() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        })))
        .expect(0)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture_with_uri_contract_and_driver(
        "http-json-unpriced",
        upstream.uri(),
        0,
        Some("openai-chat-usage-only"),
        "http-json",
    )
    .await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let actual_upstream_model = "http-json-unpriced-actual";
    sqlx::query("UPDATE model_routes SET upstream_model = $1 WHERE id = $2")
        .bind(actual_upstream_model)
        .bind(fixture.route_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE model_route_upstream_accounts SET upstream_model = $1 WHERE model_route_id = $2",
    )
    .bind(actual_upstream_model)
    .bind(fixture.route_id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let response = send_chat_usage_request(
        &fixture,
        &json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "priced admission required"}],
            "max_completion_tokens": 8
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FAILED_DEPENDENCY);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["code"],
        "unpriced_model"
    );
    assert_only_early_request_failures(&fixture).await;
    upstream.verify().await;
}

struct ResilientRouteFixture {
    state: AppState,
    database_url: String,
    key: String,
    key_id: Uuid,
    model: String,
    accounts: Vec<Uuid>,
    _directory: tempfile::TempDir,
}

async fn resilient_route_fixture(
    label: &str,
    upstreams: &[(String, i64)],
) -> ResilientRouteFixture {
    resilient_route_fixture_with_models(label, upstreams, |index| format!("upstream-{index}")).await
}

async fn resilient_route_fixture_with_models(
    label: &str,
    upstreams: &[(String, i64)],
    model_for: fn(usize) -> String,
) -> ResilientRouteFixture {
    let directory = tempfile::tempdir().unwrap();
    let database_url =
        proxy_sqlite_url(directory.path().join(format!("resilient-{label}.db"))).await;
    let mut config = Config::for_test(database_url.clone());
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(directory.path().join("archive").display().to_string());
    let state = initialize_proxy_fixture(config).await;
    let tenant = format!("resilient-{label}");
    let model = format!("resilient-model-{label}");
    let mut routes = Vec::new();
    let mut accounts = Vec::new();
    for (index, (upstream_uri, priority)) in upstreams.iter().enumerate() {
        let upstream_model = model_for(index);
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.clone(),
                    name: format!("resilient-{label}-{index}"),
                    driver: "http-json".to_owned(),
                    config: json!({
                        "base_url": upstream_uri,
                        "network_scope": "public"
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
                upstream_account_id: account.id,
                upstream_model: upstream_model.clone(),
                protocol: "openai".to_owned(),
                priority: *priority,
            })
            .await
            .unwrap();
        accounts.push(account.id);
        routes.push(route.id);
        state
            .db
            .upsert_model_price(&upstream_model, "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
    }
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant,
                principal_external_id: "member".to_owned(),
                alias: format!("resilient-{label}"),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec![model.clone()],
                    max_concurrency: Some(8),
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::from(100),
                idempotency_key: None,
            },
            &routes,
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .upsert_model_price(&model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    ResilientRouteFixture {
        state,
        database_url,
        key: issued.key,
        key_id: issued.key_id,
        model,
        accounts,
        _directory: directory,
    }
}

async fn send_resilient_chat(
    fixture: &ResilientRouteFixture,
    session_id: Option<&str>,
    stream: bool,
) -> Response {
    let mut request = Request::post("/v1/chat/completions")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key));
    if let Some(session_id) = session_id {
        request = request.header("x-mtc-conversation-id", session_id);
    }
    let request = request
        .body(Body::from(
            serde_json::to_vec(&json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "probe"}],
                "stream": stream
            }))
            .unwrap(),
        ))
        .unwrap();
    send_proxy_test_request(fixture.state.clone(), request).await
}

fn successful_chat_response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "id": "chatcmpl-resilient",
        "choices": [{"message": {"role": "assistant", "content": "ok"}}],
        "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3}
    }))
}

#[tokio::test]
async fn active_retired_provider_route_is_rejected_before_credential_or_network_access() {
    let upstream = MockServer::start().await;
    let fixture = resilient_route_fixture("retired-provider", &[(upstream.uri(), 0)]).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver = 'retired-historical' WHERE id = $1")
        .bind(fixture.accounts[0].to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE upstream_credentials SET credential_ciphertext = 'invalid-retired-ciphertext' WHERE upstream_account_id = $1",
    )
    .bind(fixture.accounts[0].to_string())
    .execute(&pool)
    .await
    .unwrap();

    let response = send_resilient_chat(&fixture, Some("retired-provider-session"), false).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(upstream.received_requests().await.unwrap().is_empty());
    pool.close().await;
}

#[tokio::test]
async fn default_routing_distributes_requests_within_the_same_session() {
    let first = MockServer::start().await;
    let second = MockServer::start().await;
    for upstream in [&first, &second] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(successful_chat_response())
            .mount(upstream)
            .await;
    }
    let fixture = resilient_route_fixture(
        "default-session-fairness",
        &[(first.uri(), 0), (second.uri(), 0)],
    )
    .await;
    // This fixture's explicit admission limit is unrelated to scheduling;
    // completed responses may still await their asynchronous settlement.
    fixture
        .state
        .db
        .update_key_policy(fixture.key_id, KeyPolicy::default())
        .await
        .unwrap();
    for _ in 0..32 {
        let response = send_resilient_chat(&fixture, Some("logical-session-42"), false).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    }
    let counts = [
        first.received_requests().await.unwrap().len(),
        second.received_requests().await.unwrap().len(),
    ];
    assert_eq!(counts.iter().sum::<usize>(), 32);
    assert!(counts.iter().all(|count| *count > 0), "counts={counts:?}");
}

#[tokio::test]
async fn rate_limit_response_fails_over_to_standby_in_the_same_request() {
    let unavailable = MockServer::start().await;
    let healthy = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429))
        .expect(1)
        .mount(&unavailable)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&healthy)
        .await;
    let fixture =
        resilient_route_fixture("failover", &[(unavailable.uri(), 0), (healthy.uri(), 10)]).await;
    let response = send_resilient_chat(&fixture, Some("failover-session"), false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    unavailable.verify().await;
    healthy.verify().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let actual: String = sqlx::query_scalar(
        "SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(fixture.key_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(actual, fixture.accounts[1].to_string());
    pool.close().await;
}

#[tokio::test]
async fn explicit_model_lookup_rejection_fails_over_to_authorized_equivalent_route() {
    let unavailable = MockServer::start().await;
    let healthy = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(503).set_body_json(json!({
            "error": {"code": "MODEL_NOT_FOUND", "message": "private supplier detail"}
        })))
        .expect(1)
        .mount(&unavailable)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&healthy)
        .await;
    // The fixture explicitly grants both routes to this key, with the same
    // public model/protocol and price. Model aliases stay route-owned.
    let fixture = resilient_route_fixture(
        "model-rejection-failover",
        &[(unavailable.uri(), 0), (healthy.uri(), 10)],
    )
    .await;
    let response = send_resilient_chat(&fixture, Some("model-rejection-session"), false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert!(!String::from_utf8_lossy(&body).contains("private supplier detail"));
    unavailable.verify().await;
    healthy.verify().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let actual: String = sqlx::query_scalar("SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(actual, fixture.accounts[1].to_string());
    pool.close().await;
}

#[tokio::test]
async fn model_errors_with_execution_evidence_and_general_503_never_replay() {
    for (label, rejection) in [
        (
            "usage",
            json!({"error":{"code":"model_not_found"},"usage":{"total_tokens":0}}),
        ),
        (
            "output",
            json!({"error":{"code":"model_not_found"},"output":[{"text":"already generated"}]}),
        ),
        (
            "message-only",
            json!({"error":{"message":"The requested upstream model is unavailable"}}),
        ),
        (
            "general",
            json!({"error":{"code":"service_unavailable","message":"try later"}}),
        ),
    ] {
        let unavailable = MockServer::start().await;
        let healthy = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(503).set_body_json(rejection))
            .expect(1)
            .mount(&unavailable)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&healthy)
            .await;
        let fixture = resilient_route_fixture(
            &format!("model-no-replay-{label}"),
            &[(unavailable.uri(), 0), (healthy.uri(), 10)],
        )
        .await;
        let response = send_resilient_chat(&fixture, Some(label), false).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        unavailable.verify().await;
        healthy.verify().await;
    }
}

#[tokio::test]
async fn rate_limit_response_is_preserved_without_a_standby() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture =
        resilient_route_fixture("rate-limit-without-standby", &[(upstream.uri(), 0)]).await;
    let response = send_resilient_chat(&fixture, Some("rate-limit-without-standby"), false).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    upstream.verify().await;
}

#[tokio::test]
async fn codex_transient_400_is_not_replayed_across_accounts() {
    let fixture = codex_route_fixture("transient-400-failover").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": {
                "type": "temporarily_unavailable",
                "message": "transient upstream detail returned by supplier"
            }
        })))
        .expect(2)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("standby after transient rejection").into_bytes(),
            "text/event-stream",
        ))
        .expect(0)
        .mount(&upstream)
        .await;
    let _standby = add_codex_standby_route(
        &fixture,
        "codex-route-transient-400-failover",
        "account-456",
    )
    .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "retry safely", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let original = json!({"error": {
        "type": "temporarily_unavailable",
        "message": "transient upstream detail returned by supplier"
    }});
    assert_eq!(body.as_ref(), serde_json::to_vec(&original).unwrap());
    cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
    fixture.state.routing_persistence.drain_for_test().await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let health_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_account_health
         WHERE upstream_account_id = $1 AND consecutive_failures > 0",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(health_rows, 0);
    let actual: String = sqlx::query_scalar(
        "SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(fixture.key_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(actual, fixture.upstream_account_id.to_string());
    pool.close().await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    cancellation::assert_original_response(&fixture, rows[0].request_id, &body).await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_retry_then_definite_429_fails_over_but_5xx_does_not() {
    for (label, second_status) in [
        ("429", StatusCode::TOO_MANY_REQUESTS),
        ("5xx", StatusCode::BAD_GATEWAY),
    ] {
        let fixture_name = format!("retry-then-{label}-failover");
        let fixture = codex_route_fixture(&fixture_name).await;
        let upstream = MockServer::start().await;
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_for_response = attempts.clone();
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .and(header_matcher("chatgpt-account-id", "account-123"))
            .respond_with(move |_: &wiremock::Request| {
                if attempts_for_response.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(400).set_body_json(json!({
                        "error": {
                            "type": "temporarily_unavailable",
                            "message": "private transient rejection"
                        }
                    }))
                } else {
                    ResponseTemplate::new(second_status.as_u16()).set_body_raw(
                        format!("private {label} response must not trigger account replay"),
                        "text/html",
                    )
                }
            })
            .expect(2)
            .mount(&upstream)
            .await;
        let should_failover = second_status == StatusCode::TOO_MANY_REQUESTS;
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .and(header_matcher("chatgpt-account-id", "account-456"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                completed_codex_sse("standby after retryable status").into_bytes(),
                "text/event-stream",
            ))
            .expect(usize::from(should_failover) as u64)
            .mount(&upstream)
            .await;
        // The grant must remain in the key's tenant. The route label is only
        // descriptive; using it as a distinct tenant now correctly trips the
        // tenant-scoped routing-grant foreign key.
        let standby_tenant = format!("codex-route-{fixture_name}");
        let standby = add_codex_standby_route(&fixture, &standby_tenant, "account-456").await;

        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "retry then status", "stream": true}),
        )
        .await;
        let expected_status = if should_failover {
            StatusCode::OK
        } else {
            second_status
        };
        assert_eq!(response.status(), expected_status, "{label}");
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&body).contains("standby after retryable status"),
            should_failover,
            "{label}"
        );
        assert!(
            String::from_utf8_lossy(&body).contains("must not trigger account replay")
                != should_failover,
            "{label}"
        );
        if should_failover {
            wait_for_request_settlement(&fixture, 1).await;
        } else {
            cancellation::assert_single_unknown_receipt(&fixture, 502, Some("http_502")).await;
        }
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(
            rows[0].status_code,
            Some(i64::from(expected_status.as_u16())),
            "{label}"
        );
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let actual: String = sqlx::query_scalar(
            "SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        let expected_account = if should_failover {
            standby
        } else {
            fixture.upstream_account_id
        };
        assert_eq!(actual, expected_account.to_string(), "{label}");
        let expected_route = if should_failover {
            let route_id: String = sqlx::query_scalar(
                "SELECT id FROM model_routes WHERE upstream_account_id = $1 AND public_model = $2",
            )
            .bind(standby.to_string())
            .bind(&fixture.model)
            .fetch_one(&pool)
            .await
            .unwrap();
            Uuid::parse_str(&route_id).unwrap()
        } else {
            fixture.route_id
        };
        fixture.state.routing_persistence.drain_for_test().await;
        let health_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_account_health
             WHERE upstream_account_id = $1 AND consecutive_failures > 0",
        )
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(health_rows, 0, "{label}");
        pool.close().await;
        if should_failover {
            assert_exactly_once_side_effects_for(
                &fixture,
                rows[0].request_id,
                None,
                expected_account,
                expected_route,
            )
            .await;
        } else {
            assert_eq!(rows[0].upstream_account_id, Some(expected_account));
            assert_eq!(rows[0].route_id, Some(expected_route));
            assert!(rows[0].usage.tokens.is_none());
            assert_eq!(rows[0].billing.cost, None);
        }
        let rendered_metrics = fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default());
        assert!(rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"} 1"
        ));
        assert!(rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"failed\"} 1"
        ));
        assert!(!rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"succeeded\"} 1"
        ));
        upstream.verify().await;
    }
}

#[tokio::test]
async fn codex_definite_ordinary_400_is_not_replayed_with_a_large_body() {
    let fixture = codex_route_fixture("definite-400-no-replay").await;
    // This fixture intentionally sends about 1 MiB of JSON. Raise this test
    // credential's TPM only so pre-admission does not reject it before the
    // upstream 400 single-dispatch behavior under test; production defaults
    // stay fixed.
    fixture
        .state
        .db
        .update_key_policy(
            fixture.key_id,
            KeyPolicy {
                tokens_per_minute: Some(2_000_000),
                ..KeyPolicy::default()
            },
        )
        .await
        .unwrap();
    fixture
        .state
        .db
        .upsert_model_price(
            &fixture.upstream_model,
            "USD",
            Decimal::new(1, 4),
            Decimal::new(1, 4),
        )
        .await
        .unwrap();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": {
                "type": "invalid_request_error",
                "message": "private ordinary rejection"
            }
        })))
        .expect(1)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({
            "model": fixture.model,
            "input": [{
                "type": "message",
                "role": "system",
                "content": [{"type": "input_text", "text": "x".repeat(1_000_000)}]
            }],
            "stream": true
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let expected = json!({"error": {
        "type": "invalid_request_error", "message": "private ordinary rejection"
    }});
    assert_eq!(body.as_ref(), serde_json::to_vec(&expected).unwrap());
    cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(400));
    cancellation::assert_original_response(&fixture, rows[0].request_id, &body).await;
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_codex_wire(&requests[0], &fixture.upstream_model);
    let rendered_metrics = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(rendered_metrics.contains(
        "memeloop_token_center_codex_bad_request_classifications_total{classification=\"ordinary\"} 1"
    ));
    assert!(
        !rendered_metrics
            .contains("memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"}")
    );
    assert!(!rendered_metrics.contains("private ordinary rejection"));
    upstream.verify().await;
}

#[tokio::test]
async fn codex_retry_buffered_incomplete_sse_records_failed_terminal() {
    let fixture = codex_route_fixture("retry-buffered-incomplete").await;
    let upstream = MockServer::start().await;
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_for_response = attempts.clone();
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(move |_: &wiremock::Request| {
            if attempts_for_response.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                ResponseTemplate::new(400).set_body_json(json!({
                    "error": {
                        "type": "temporarily_unavailable",
                        "message": "private transient rejection"
                    }
                }))
            } else {
                ResponseTemplate::new(200).set_body_raw(
                    b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-incomplete\"}}\n\n"
                        .to_vec(),
                    "text/event-stream",
                )
            }
        })
        .expect(2)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "buffered retry", "stream": false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    cancellation::assert_single_unknown_receipt(
        &fixture,
        502,
        Some("upstream_incomplete_response"),
    )
    .await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_incomplete_response")
    );
    assert_eq!(rows[0].billing.cost, None);
    let rendered_metrics = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(
        rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"} 1"
        )
    );
    assert!(
        rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"failed\"} 1"
        )
    );
    assert!(!rendered_metrics.contains(
        "memeloop_token_center_codex_bad_request_retries_total{outcome=\"succeeded\"} 1"
    ));
    upstream.verify().await;
}

#[tokio::test]
async fn codex_retry_buffered_completion_requires_a_single_matching_response_id() {
    let matching = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-buffered\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-buffered\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"
    );
    let missing = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-buffered\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"
    );
    let mismatched = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-buffered\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-other\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"
    );
    let duplicate = concat!(
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-buffered\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-buffered\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"
    );
    for (label, body, success) in [
        ("matching", matching, true),
        ("missing", missing, false),
        ("mismatched", mismatched, false),
        ("duplicate", duplicate, false),
    ] {
        let fixture_name = format!("retry-buffered-id-{label}");
        let fixture = codex_route_fixture(&fixture_name).await;
        let upstream = MockServer::start().await;
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_for_response = attempts.clone();
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .respond_with(move |_: &wiremock::Request| {
                if attempts_for_response.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(400).set_body_json(json!({
                        "error": {
                            "type": "temporarily_unavailable",
                            "message": "private transient rejection"
                        }
                    }))
                } else {
                    ResponseTemplate::new(200)
                        .set_body_raw(body.as_bytes().to_vec(), "text/event-stream")
                }
            })
            .expect(2)
            .mount(&upstream)
            .await;

        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "buffered matching id", "stream": false}),
        )
        .await;
        assert_eq!(
            response.status(),
            if success {
                StatusCode::OK
            } else {
                StatusCode::BAD_GATEWAY
            },
            "{label}"
        );
        let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        if success {
            let payload: Value = serde_json::from_slice(&delivered).unwrap();
            assert_eq!(payload["id"], "resp-buffered", "{label}");
            wait_for_request_settlement(&fixture, 1).await;
        } else {
            // Buffered delivery is independent of terminal persistence. Finish
            // the only request owner before polling the unknown-usage receipt;
            // the latter checks financial invariants, not dispatch progress.
            let lifecycles = &fixture.state.proxy_lifecycles;
            tokio::time::timeout(Duration::from_secs(15), async {
                lifecycles.wait_for_idle().await;
                fixture.state.pending_terminals.drain().await;
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{label}: terminal drain stalled, {} active request owners",
                    lifecycles.active()
                )
            });
            let receipt = cancellation::unknown_receipt_after_eof(&fixture).await;
            assert_eq!(receipt["status_code"], 502);
            assert!(receipt["error_code"].as_str().is_some());
        }
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "{label}");
        assert_eq!(rows[0].status_code, Some(if success { 200 } else { 502 }));
        if success {
            assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-buffered"))
                .await;
        } else {
            assert!(rows[0].usage.tokens.is_none());
            assert_eq!(rows[0].billing.cost, None);
        }
        let rendered_metrics = fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default());
        assert!(rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"} 1"
        ));
        let expected_terminal = if success { "succeeded" } else { "failed" };
        assert!(rendered_metrics.contains(&format!(
            "memeloop_token_center_codex_bad_request_retries_total{{outcome=\"{expected_terminal}\"}} 1"
        )));
        upstream.verify().await;
    }
}

#[tokio::test]
async fn codex_retryable_then_ordinary_400_returns_original_400_without_cooldown_or_failover() {
    let fixture = codex_route_fixture("retryable-then-ordinary-400").await;
    let upstream = MockServer::start().await;
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_for_response = attempts.clone();
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .respond_with(move |_: &wiremock::Request| {
            let error =
                if attempts_for_response.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    json!({
                        "type": "temporarily_unavailable",
                        "message": "private transient rejection"
                    })
                } else {
                    json!({
                        "type": "invalid_request_error",
                        "message": "private ordinary rejection"
                    })
                };
            ResponseTemplate::new(400).set_body_json(json!({"error": error}))
        })
        .expect(2)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(header_matcher("chatgpt-account-id", "account-456"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    add_codex_standby_route(
        &fixture,
        "codex-route-retryable-then-ordinary-400",
        "account-456",
    )
    .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "retry once", "stream": false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let expected = json!({"error": {
        "type": "invalid_request_error", "message": "private ordinary rejection"
    }});
    assert_eq!(body.as_ref(), serde_json::to_vec(&expected).unwrap());
    cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(400));
    assert_eq!(rows[0].error_code.as_deref(), Some("http_400"));
    cancellation::assert_original_response(&fixture, rows[0].request_id, &body).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let health_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_account_health
         WHERE upstream_account_id = $1 AND consecutive_failures > 0",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(health_rows, 0);
    pool.close().await;
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].body, requests[1].body);
    assert_eq!(
        requests[0].headers.get("session-id"),
        requests[1].headers.get("session-id")
    );
    upstream.verify().await;
}

#[tokio::test]
async fn native_codex_ambiguous_transport_after_request_bytes_is_not_replayed() {
    use tokio::io::AsyncReadExt as _;

    let fixture = codex_route_fixture("native-ambiguous-transport").await;
    let standby = add_codex_standby_route(
        &fixture,
        "codex-route-native-ambiguous-transport",
        "account-456",
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let accepted = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut prefix = [0_u8; 4096];
        assert!(stream.read(&mut prefix).await.unwrap() > 0);
        // Close only after request bytes were received. The client cannot know
        // whether the remote application accepted the POST, so this path must
        // never enter the bounded same-account retry or a standby failover.
        drop(stream);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "ambiguous native Codex transport must not open a second connection"
        );
    });

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "do not replay", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("upstream request failed"));
    accepted.await.unwrap();
    // The supplier disconnected, but the client consumed the complete gateway 502.
    cancellation::assert_unknown_receipt_after_eof(&fixture, 502, "upstream_transport_request")
        .await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_transport_request")
    );
    assert_eq!(rows[0].billing.cost, None);
    fixture.state.persistence.drain_for_test().await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        refs.response_archive_state,
        crate::model::RequestArchiveState::Gap
    );
    assert!(
        refs.response_object
            .as_deref()
            .unwrap()
            .starts_with("gap://")
    );
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    assert!(
        fixture
            .state
            .archive
            .raw_capture_reference(key.tenant_id, rows[0].request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        fixture
            .state
            .archive
            .raw_capture_failed(key.tenant_id, rows[0].request_id, "response")
            .await
            .unwrap()
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let selected_account: String = sqlx::query_scalar(
        "SELECT upstream_account_id FROM request_records WHERE id = $1 AND key_id = $2",
    )
    .bind(rows[0].request_id.to_string())
    .bind(fixture.key_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let response_spools: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM response_archive_spools WHERE request_id = $1")
            .bind(rows[0].request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    assert_eq!(selected_account, fixture.upstream_account_id.to_string());
    assert_ne!(selected_account, standby.to_string());
    assert_eq!(response_spools, 0);
}

#[tokio::test]
async fn codex_ordinary_json_400_is_returned_once_without_failover_or_cooldown() {
    for (label, upstream_body) in [
        (
            "known",
            json!({
                "error": {
                    "type": "invalid_request_error",
                    "message": "private context rejection detail"
                }
            }),
        ),
        ("empty-object", json!({})),
        (
            "unknown-shape",
            json!({"unexpected": {"code": "not-a-transient-error"}}),
        ),
    ] {
        let fixture_name = format!("ordinary-400-{label}");
        let fixture = codex_route_fixture(&fixture_name).await;
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .and(header_matcher("chatgpt-account-id", "account-123"))
            .respond_with(ResponseTemplate::new(400).set_body_json(upstream_body.clone()))
            .expect(1)
            .mount(&upstream)
            .await;
        Mock::given(method("POST"))
            .and(header_matcher("chatgpt-account-id", "account-456"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&upstream)
            .await;
        let tenant = format!("codex-route-{fixture_name}");
        add_codex_standby_route(&fixture, &tenant, "account-456").await;

        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "ordinary rejection", "stream": false}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{label}");
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(
            body.as_ref(),
            serde_json::to_vec(&upstream_body).unwrap(),
            "{label}"
        );
        cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        cancellation::assert_original_response(&fixture, rows[0].request_id, &body).await;
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let health_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_account_health
             WHERE upstream_account_id = $1 AND consecutive_failures > 0",
        )
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(health_rows, 0, "{label}");
        let selected_account: String = sqlx::query_scalar(
            "SELECT upstream_account_id FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(fixture.key_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            selected_account,
            fixture.upstream_account_id.to_string(),
            "{label}"
        );
        pool.close().await;
        let rendered_metrics = fixture
            .state
            .metrics
            .render(&crate::metrics::RuntimeMetrics::default());
        assert!(rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_classifications_total{classification=\"ordinary\"} 1"
        ));
        assert!(!rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"}"
        ));
        upstream.verify().await;
    }
}

#[tokio::test]
async fn codex_unclassifiable_400_bodies_are_exact_and_never_retry() {
    for (label, body, content_type) in [
        (
            "oversized-400",
            format!(
                "{{\"error\":{{\"type\":\"temporarily_unavailable\",\"message\":\"{}\"}}}}",
                "oversized private upstream detail ".repeat(600),
            )
            .into_bytes(),
            "application/json",
        ),
        (
            "malformed-400",
            b"{\"error\": {\"type\": \"temporarily_unavailable\", \"message\": \"malformed private upstream detail\""
                .to_vec(),
            "application/json",
        ),
        (
            "plaintext-transient-400",
            br#"{"error":{"type":"temporarily_unavailable","message":"private diagnostic canary"}}"#.to_vec(),
            "text/plain",
        ),
        (
            "html-400",
            b"<html>Invalid input private diagnostic canary</html>".to_vec(),
            "text/html",
        ),
    ] {
        let fixture = codex_route_fixture(label).await;
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(codex_transport::RESPONSES_PATH))
            .and(header_matcher("chatgpt-account-id", "account-123"))
            .respond_with(ResponseTemplate::new(400).set_body_raw(body.clone(), content_type))
            .expect(1)
            .mount(&upstream)
            .await;
        add_codex_standby_route(&fixture, &format!("codex-route-{label}"), "account-456").await;
        Mock::given(method("POST"))
            .and(header_matcher("chatgpt-account-id", "account-456"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&upstream)
            .await;

        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "fail closed", "stream": false}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{label}");
        let response_body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(response_body.as_ref(), body.as_slice(), "{label}");
        cancellation::assert_single_unknown_receipt(&fixture, 400, Some("http_400")).await;
        let rows = fixture.state.db.list_requests(fixture.key_id, 10).await.unwrap();
        cancellation::assert_original_response(&fixture, rows[0].request_id, &body).await;
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let health_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_account_health
             WHERE upstream_account_id = $1 AND consecutive_failures > 0",
        )
        .bind(fixture.upstream_account_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(health_rows, 0, "{label}");
        pool.close().await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn refused_connection_fails_over_to_the_next_authorized_candidate() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let unavailable_uri = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let healthy = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&healthy)
        .await;
    let fixture = resilient_route_fixture(
        "connect-failover",
        &[(unavailable_uri, 0), (healthy.uri(), 10)],
    )
    .await;
    let response = send_resilient_chat(&fixture, Some("connect-failover-session"), false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    healthy.verify().await;
}

#[tokio::test]
async fn connection_closed_after_accept_is_not_replayed_to_a_standby() {
    use tokio::io::AsyncReadExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let accepted_uri = format!("http://{}", listener.local_addr().unwrap());
    let accepted = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request_prefix = [0_u8; 4096];
        let read = stream.read(&mut request_prefix).await.unwrap();
        assert!(
            read > 0,
            "the upstream must receive request bytes before closing"
        );
        // Drop without an HTTP response. reqwest classifies this as a transport
        // failure after connection establishment, not as a connect failure.
    });
    let standby = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(0)
        .mount(&standby)
        .await;
    let fixture = resilient_route_fixture(
        "accepted-no-replay",
        &[(accepted_uri, 0), (standby.uri(), 10)],
    )
    .await;
    let response = send_resilient_chat(&fixture, Some("accepted-no-replay-session"), false).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    accepted.await.unwrap();
    standby.verify().await;
}

#[tokio::test]
async fn server_errors_are_not_replayed_to_a_standby() {
    for status in [500, 502, 503, 504] {
        let first = MockServer::start().await;
        let standby = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(&first)
            .await;
        Mock::given(method("POST"))
            .respond_with(successful_chat_response())
            .expect(0)
            .mount(&standby)
            .await;
        let fixture = resilient_route_fixture(
            &format!("no-replay-{status}"),
            &[(first.uri(), 0), (standby.uri(), 10)],
        )
        .await;
        let response = send_resilient_chat(&fixture, Some("server-error-session"), false).await;
        assert_eq!(response.status().as_u16(), status);
        first.verify().await;
        standby.verify().await;
    }
}

#[tokio::test]
async fn secondary_component_does_not_consume_the_healthy_standby_budget() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let primary_uri = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let component_a = MockServer::start().await;
    let component_b = MockServer::start().await;
    let healthy = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&component_a)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&component_b)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&healthy)
        .await;

    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("secondary-component.db").display()
    );
    let mut config = Config::for_test(database_url);
    config.archive_backend = ArchiveBackend::Filesystem;
    config.archive_path = Some(directory.path().join("archive").display().to_string());
    config.plugin_dir = Some(".plugin-examples/examples/plugins".to_owned());
    let state = AppState::initialize(config).await.unwrap();
    let tenant = "secondary-component";
    let requested_model = "requested-model";
    let rewritten_model = "example-rewritten";
    let primary_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: "primary-http-json".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({"base_url": primary_uri, "network_scope": "public"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let component_a_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: "secondary-component-a".to_owned(),
                driver: "example-oauth-http".to_owned(),
                config: json!({"base_url": component_a.uri(), "network_scope": "public"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let component_b_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: "secondary-component-b".to_owned(),
                driver: "example-oauth-http".to_owned(),
                config: json!({"base_url": component_b.uri(), "network_scope": "public"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let healthy_account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.to_owned(),
                name: "healthy-http-json".to_owned(),
                driver: "http-json".to_owned(),
                config: json!({"base_url": healthy.uri(), "network_scope": "public"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let mut route_ids = Vec::new();
    for (public_model, account, priority) in [
        (requested_model, primary_account.id, 0),
        (rewritten_model, primary_account.id, 0),
        (rewritten_model, component_a_account.id, 10),
        (rewritten_model, component_b_account.id, 20),
        (rewritten_model, healthy_account.id, 30),
    ] {
        route_ids.push(
            state
                .db
                .create_model_route(CreateModelRouteInput {
                    tenant_external_id: tenant.to_owned(),
                    public_model: public_model.to_owned(),
                    upstream_account_id: account,
                    upstream_model: "upstream-model".to_owned(),
                    protocol: "openai".to_owned(),
                    priority,
                })
                .await
                .unwrap()
                .id,
        );
    }
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.to_owned(),
                principal_external_id: "member".to_owned(),
                alias: "secondary-component".to_owned(),
                currency: "USD".to_owned(),
                policy: KeyPolicy {
                    allowed_models: vec![requested_model.to_owned(), rewritten_model.to_owned()],
                    ..KeyPolicy::default()
                },
                initial_balance: Decimal::from(100),
                idempotency_key: None,
            },
            &route_ids,
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .upsert_model_price(rewritten_model, "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    state
        .db
        .upsert_model_price("upstream-model", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let request = Request::post("/v1/chat/completions")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
        .body(Body::from(
            serde_json::to_vec(&json!({
                "model": requested_model,
                "messages": [{"role": "user", "content": "probe"}],
                "stream": false
            }))
            .unwrap(),
        ))
        .unwrap();
    let response = super::super::traffic::with_test_component_prepare_counter(
        counter.clone(),
        router_for_role(state, RuntimeRole::Gateway).oneshot(request),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 0);
    component_a.verify().await;
    component_b.verify().await;
    healthy.verify().await;
}

#[tokio::test]
async fn successful_stream_is_never_replayed_after_downstream_delivery_can_start() {
    let streaming = MockServer::start().await;
    let standby = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n",
            "text/event-stream",
        ))
        .expect(1)
        .mount(&streaming)
        .await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(0)
        .mount(&standby)
        .await;
    let fixture = resilient_route_fixture(
        "stream-no-retry",
        &[(streaming.uri(), 0), (standby.uri(), 10)],
    )
    .await;
    let response = send_resilient_chat(&fixture, Some("stream-session"), true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert!(body.windows(2).any(|window| window == b"ok"));
    streaming.verify().await;
    standby.verify().await;
}

#[tokio::test(start_paused = true)]
async fn absolute_proxy_deadline_releases_lifecycle_activity() {
    let counter = std::sync::Arc::new(crate::proxy_lifecycle::ProxyLifecycleCounter::default());
    let activity = counter.start();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let task = tokio::spawn(async move {
        let _activity = activity;
        let _ = run_bounded_proxy_lifecycle(deadline, std::future::pending::<()>()).await;
    });
    tokio::task::yield_now().await;
    assert_eq!(counter.active(), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    task.await.unwrap();
    assert_eq!(counter.active(), 0);
}

fn archive_file_count(root: &std::path::Path) -> usize {
    std::fs::read_dir(root)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| {
                    if entry.path().is_dir() {
                        archive_file_count(&entry.path())
                    } else {
                        1
                    }
                })
                .sum()
        })
        .unwrap_or_default()
}

async fn send_codex_route(
    fixture: &CodexRouteFixture,
    upstream: &MockServer,
    path: &str,
    body: Value,
) -> Response {
    send_codex_route_to_endpoint(fixture, upstream.uri(), path, body).await
}

async fn send_codex_route_to_endpoint(
    fixture: &CodexRouteFixture,
    endpoint: String,
    path: &str,
    body: Value,
) -> Response {
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .header(header::ACCEPT, "application/json")
        .header("originator", "downstream-spoof")
        .header("session_id", "downstream-spoof")
        .header("chatgpt-account-id", "downstream-spoof")
        .header("version", "0.150.0-alpha.8")
        .header("x-codex-turn-metadata", "bounded-turn-metadata")
        .header("anthropic-version", "downstream-spoof")
        .header("anthropic-beta", "downstream-spoof")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    codex_transport::with_test_endpoint(
        endpoint,
        send_proxy_test_request(fixture.state.clone(), request),
    )
    .await
}

async fn truncated_sse_upstream_endpoint(
    body: &'static [u8],
) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let accepted = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request_prefix = [0_u8; 4096];
        assert!(stream.read(&mut request_prefix).await.unwrap() > 0);
        // Advertise more bytes than we send so the native HTTP client reports
        // a mid-body transport error after the stream was already admitted.
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len() + 1
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        stream.shutdown().await.unwrap();
    });
    (endpoint, accepted)
}

async fn gated_completed_sse_upstream_endpoint(
    prefix: String,
    terminal: String,
) -> (
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
    let accepted = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request_prefix = [0_u8; 4096];
        assert!(stream.read(&mut request_prefix).await.unwrap() > 0);
        let content_length = prefix.len() + terminal.len();
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(prefix.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        terminal_rx.await.unwrap();
        let result: std::io::Result<()> = async {
            stream.write_all(terminal.as_bytes()).await?;
            stream.shutdown().await
        }
        .await;
        if let Err(error) = result {
            assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::NotConnected
                ),
                "unexpected upstream IO failure: {error}"
            );
        }
    });
    (endpoint, terminal_tx, accepted)
}

const TERMINAL_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(15);

async fn wait_for_request_settlement(fixture: &CodexRouteFixture, expected: usize) {
    wait_for_settled_rows(fixture, expected, |_| true).await;
}

async fn wait_for_settled_rows(
    fixture: &CodexRouteFixture,
    expected: usize,
    ready: impl Fn(&[crate::model::RequestView]) -> bool,
) -> Vec<crate::model::RequestView> {
    let lifecycles = &fixture.state.proxy_lifecycles;
    let mut observed = (0, 0);
    let mut operational = 0;
    tokio::time::timeout(TERMINAL_OBSERVATION_TIMEOUT, async {
        // Wake on finalization, but don't require unrelated streams to go idle
        // or archive writers to drain before checking the actual request rows.
        let mut idle = std::pin::pin!(lifecycles.wait_for_idle());
        let mut idle_seen = false;
        loop {
            tokio::select! {
                _ = &mut idle, if !idle_seen => idle_seen = true,
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
            let rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            observed = (rows.len(), rows.iter().filter(|row| row.completed_at.is_some()).count());
            operational = rows.iter().filter(|row| row.operational_terminal.is_some()).count();
            if observed == (expected, expected) && ready(&rows) {
                break rows;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {expected} settled requests matching readiness; last (total, completed) = {observed:?}, operational = {operational}, active lifecycles = {}",
            lifecycles.active()
        )
    })
}

async fn assert_only_early_request_failures(fixture: &CodexRouteFixture) {
    fixture.state.early_requests.drain_for_test().await;
    let requests = fixture
        .state
        .db
        .list_requests(fixture.key_id, 100)
        .await
        .unwrap();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|request| {
        request.terminal_cause_code.as_deref() == Some("gateway_pre_admission")
            && !request.billing.billable
            && request.upstream_account_id.is_none()
            && request.route_id.is_none()
            && request.status_code.is_some_and(|status| status >= 400)
    }));
}

async fn drain_archive_capture(fixture: &CodexRouteFixture) {
    fixture.state.db.drain_gateway_persistence_for_test().await;
    fixture.state.persistence.drain_for_test().await;
    let _writers = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .state
            .proxy_archive_stream_permits
            .acquire_many(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32),
    )
    .await
    .expect("bounded stream persistence drain")
    .unwrap();
}

async fn drain_archive_capture_and_source(fixture: &CodexRouteFixture) {
    let ((), uploads) = tokio::join!(
        drain_archive_capture(fixture),
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.state.responses_request_spool.drain_uploads(),
        ),
    );
    uploads.expect("bounded request source upload drain");
}

async fn drain_completed_response_archive(fixture: &CodexRouteFixture) {
    drain_archive_capture(fixture).await;
    // Gateway-only fixtures do not run background workers. Settlement and
    // upload are now independent: exercise the real fenced spool worker before
    // asserting object bytes, without making production delivery await S3.
    tokio::time::timeout(Duration::from_secs(5), async {
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        loop {
            let outstanding: i64 = sqlx::query_scalar(
                "SELECT (SELECT COUNT(*) FROM request_archive_spools WHERE state IN ('capturing', 'pending', 'uploading')) + (SELECT COUNT(*) FROM response_archive_spools WHERE state IN ('capturing', 'pending', 'uploading'))",
            ).fetch_one(&pool).await.unwrap();
            if outstanding == 0 {
                break;
            }
            crate::response_archive_spool::process_one_for_test(&fixture.state).await;
            tokio::task::yield_now().await;
        }
        pool.close().await;
    })
    .await
    .expect("bounded test archive worker");
}

async fn assert_exactly_once_side_effects(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
    expected_response_id: Option<&str>,
) {
    assert_exactly_once_side_effects_for(
        fixture,
        request_id,
        expected_response_id,
        fixture.upstream_account_id,
        fixture.route_id,
    )
    .await;
}

async fn assert_exactly_once_side_effects_for(
    fixture: &CodexRouteFixture,
    request_id: Uuid,
    expected_response_id: Option<&str>,
    expected_account_id: Uuid,
    expected_route_id: Uuid,
) {
    drain_completed_response_archive(fixture).await;
    let archive_owner = Uuid::now_v7();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    // Wait for publication/claim visibility with the original discovery budget.
    // Once claimed, drive the real worker to completion outside that wait budget:
    // parsing an archived 64 MiB stream is not a request-delivery deadline.
    let mut discovery_budget = Duration::from_secs(10);
    let mut claim_turn = 0;
    let mut empty_polls = 0;
    let mut deferred = 0;
    let mut backoff = false;
    loop {
        let started = tokio::time::Instant::now();
        let tasks = tokio::time::timeout(discovery_budget, async {
            loop {
                // Empty claims still open SQLite write transactions. Leave room
                // for the publisher; charge every pause to the discovery budget.
                if backoff {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                for pending_id in fixture
                    .state
                    .db
                    .claim_terminal_stats_write_tasks(archive_owner, 32)
                    .await
                    .unwrap()
                {
                    assert!(
                        fixture
                            .state
                            .db
                            .write_claimed_terminal_stats_task(archive_owner, pending_id)
                            .await
                            .unwrap()
                    );
                    assert!(
                        !fixture
                            .state
                            .db
                            .write_claimed_terminal_stats_task(archive_owner, pending_id)
                            .await
                            .unwrap()
                    );
                }
                // Match the worker's terminal-projection fence, not the
                // unrestricted claim used to prepare bodies ahead of stats.
                let tasks = fixture
                    .state
                    .db
                    .claim_conversation_archive_tasks_from_turn(archive_owner, 32, claim_turn)
                    .await
                    .unwrap();
                claim_turn += 1;
                if !tasks.is_empty() {
                    return Some(tasks);
                }
                let observation_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM conversation_observations WHERE request_id = $1",
                )
                .bind(request_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
                if observation_count == 1 {
                    return None;
                }
                empty_polls += 1;
                backoff = true;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "conversation archive publication/claim: request={request_id}, turns={claim_turn}, empty={empty_polls}, deferred={deferred}"
            )
        });
        discovery_budget = discovery_budget.saturating_sub(started.elapsed());
        let Some(tasks) = tasks else { break };
        backoff = true;
        for task in tasks {
            if !crate::worker::archive_session_body(&fixture.state, archive_owner, task.request_id)
                .await
                .unwrap()
            {
                deferred += 1;
                continue;
            }
            backoff = false;
            assert!(
                !fixture
                    .state
                    .db
                    .archive_claimed_conversation_task(archive_owner, task.request_id)
                    .await
                    .unwrap()
            );
        }
    }
    let row = sqlx::query(
        "SELECT q.upstream_account_id, q.model_route_id, r.status AS reservation_status, (SELECT COUNT(*) FROM usage_reservations x WHERE x.id = q.reservation_id) AS reservation_count, (SELECT COUNT(*) FROM ledger_entries l WHERE l.source = q.reservation_id) AS ledger_count, (SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id = q.id) AS fact_count, (SELECT COUNT(*) FROM request_events e WHERE e.request_id = q.id AND e.event_kind = 'finished') AS event_count, (SELECT COUNT(*) FROM conversation_observations o WHERE o.request_id = q.id) AS observation_count, (SELECT COUNT(*) FROM conversation_observations o WHERE o.request_id = q.id AND o.upstream_response_id = $2) AS response_observation_count FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id WHERE q.id = $1",
    )
    .bind(request_id.to_string())
    .bind(expected_response_id.unwrap_or(""))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        row.get::<String, _>("upstream_account_id"),
        expected_account_id.to_string()
    );
    assert_eq!(
        row.get::<String, _>("model_route_id"),
        expected_route_id.to_string()
    );
    assert_eq!(row.get::<String, _>("reservation_status"), "settled");
    for field in [
        "reservation_count",
        "ledger_count",
        "fact_count",
        "event_count",
        "observation_count",
    ] {
        assert_eq!(row.get::<i64, _>(field), 1, "{field}");
    }
    assert_eq!(
        row.get::<i64, _>("response_observation_count"),
        i64::from(expected_response_id.is_some())
    );
    pool.close().await;
}

fn completed_codex_sse(output: &str) -> String {
    format!(
        concat!(
            "event: response.queued\r\n",
            "data: {{\"type\":\"response.queued\",\"response\":{{\"id\":\"resp-codex\"}}}}\r\n\r\n",
            "event: response.output_item.done\r\n",
            "data: {{\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{{\"id\":\"item-codex\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[{{\"type\":\"output_text\",\"text\":\"{output}\"}}]}}}}\r\n\r\n",
            "event: response.completed\n",
            "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp-codex\",\"object\":\"response\",\"output\":[{{\"id\":\"item-codex\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[{{\"type\":\"output_text\",\"text\":\"{output}\"}}]}}],\"usage\":{{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}}}}\n\n",
            "data: [DONE]\n\n"
        ),
        output = output
    )
}

fn streaming_codex_sse(output: &str, first_delta: &str, second_delta: &str) -> String {
    [
        json!({"type": "response.created", "response": {"id": "resp-codex"}}),
        json!({"type": "response.output_text.delta", "delta": first_delta}),
        json!({"type": "response.output_text.delta", "delta": second_delta}),
        json!({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {
                "id": "item-codex",
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": output}]
            }
        }),
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp-codex",
                "object": "response",
                "model": "upstream-returned-model",
                "output": [{
                    "id": "item-codex",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": output}]
                }],
                "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
            }
        }),
    ]
    .into_iter()
    .map(|event| format!("data: {event}\n\n"))
    .chain(std::iter::once("data: [DONE]\n\n".to_owned()))
    .collect()
}

fn incomplete_codex_sse(output: &str, reason: &str, include_delta: bool) -> String {
    let mut events = vec![json!({
        "type": "response.created",
        "response": {"id": "resp-incomplete"}
    })];
    if include_delta {
        events.push(json!({"type": "response.output_text.delta", "delta": output}));
    }
    events.push(json!({
        "type": "response.output_item.done",
        "output_index": 0,
        "item": {
            "id": "item-incomplete",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": output}]
        }
    }));
    events.push(json!({
        "type": "response.incomplete",
        "response": {
            "id": "resp-incomplete",
            "object": "response",
            "status": "incomplete",
            "error": null,
            "incomplete_details": {"reason": reason},
            "output": [{
                "id": "item-incomplete",
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": output}]
            }],
            "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
        }
    }));
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .chain(std::iter::once("data: [DONE]\n\n".to_owned()))
        .collect()
}

fn refusal_codex_sse(refusal: &str, include_deltas: bool) -> String {
    let mut events = vec![json!({
        "type": "response.created",
        "response": {"id": "resp-refusal"}
    })];
    if include_deltas {
        let split = refusal.len() / 2;
        events.push(json!({"type": "response.refusal.delta", "delta": &refusal[..split]}));
        events.push(json!({"type": "response.refusal.delta", "delta": &refusal[split..]}));
        events.push(json!({"type": "response.refusal.done", "refusal": refusal}));
    }
    events.push(json!({
        "type": "response.output_item.done",
        "output_index": 0,
        "item": {
            "id": "item-refusal",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "refusal", "refusal": refusal}]
        }
    }));
    events.push(json!({
        "type": "response.completed",
        "response": {
            "id": "resp-refusal",
            "object": "response",
            "status": "completed",
            "error": null,
            "output": [{
                "id": "item-refusal",
                "type": "message",
                "role": "assistant",
                "content": [{"type": "refusal", "refusal": refusal}]
            }],
            "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}
        }
    }));
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .chain(std::iter::once("data: [DONE]\n\n".to_owned()))
        .collect()
}

fn assert_codex_wire(request: &wiremock::Request, upstream_model: &str) {
    assert_eq!(request.url.path(), codex_transport::RESPONSES_PATH);
    assert_eq!(request.headers[header::ACCEPT], "text/event-stream");
    assert_eq!(request.headers[header::CONTENT_TYPE], "application/json");
    assert!(request.headers.get(header::CONNECTION).is_none());
    assert_eq!(
        request.headers[header::USER_AGENT],
        "codex-tui/0.160.0 (Mac OS 26.5.0; arm64) iTerm.app/3.6.10 (codex-tui; 0.160.0)"
    );
    assert_eq!(request.headers["originator"], "codex-tui");
    assert_eq!(request.headers["chatgpt-account-id"], "account-123");
    assert_eq!(request.headers["version"], "0.150.0-alpha.8");
    assert_eq!(
        request.headers["x-codex-turn-metadata"],
        "bounded-turn-metadata"
    );
    assert_eq!(
        request.headers[header::AUTHORIZATION],
        "Bearer upstream-access-secret"
    );
    assert_ne!(request.headers["session-id"], "downstream-spoof");
    for browser_header in [
        "sec-ch-ua",
        "sec-ch-ua-mobile",
        "sec-ch-ua-platform",
        "accept-language",
    ] {
        assert!(
            request.headers.get(browser_header).is_none(),
            "{browser_header}"
        );
    }
    assert!(request.headers.get("anthropic-version").is_none());
    assert!(request.headers.get("anthropic-beta").is_none());
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["model"], upstream_model);
    assert_eq!(body["stream"], true);
    assert_eq!(body["store"], false);
    assert_eq!(body["parallel_tool_calls"], true);
    assert_eq!(
        body["tools"],
        json!([{"type": "image_generation", "output_format": "png"}])
    );
    assert_eq!(body["instructions"], "");
    assert_eq!(
        body["prompt_cache_key"],
        request.headers["session-id"].to_str().unwrap()
    );
    assert_eq!(body["input"][0]["role"], "developer");
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    for removed in [
        "temperature",
        "previous_response_id",
        "max_output_tokens",
        "stream_options",
    ] {
        assert!(body.get(removed).is_none(), "{removed}");
    }
}

fn expected_codex_chat_input() -> Value {
    json!([
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Hello"}]
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Bonjour"}]
        },
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Goodbye"}]
        }
    ])
}

fn assert_codex_chat_wire(request: &wiremock::Request, upstream_model: &str) {
    assert_eq!(request.url.path(), codex_transport::RESPONSES_PATH);
    assert_eq!(request.headers[header::ACCEPT], "text/event-stream");
    assert_eq!(request.headers[header::CONTENT_TYPE], "application/json");
    assert_eq!(
        request.headers[header::AUTHORIZATION],
        "Bearer upstream-access-secret"
    );
    assert_eq!(request.headers["chatgpt-account-id"], "account-123");
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["model"], upstream_model);
    assert_eq!(body["stream"], true);
    assert_eq!(body["store"], false);
    assert_eq!(
        body["instructions"],
        "Translate faithfully.\n\nPreserve names."
    );
    assert_eq!(body["input"], expected_codex_chat_input());
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    assert_eq!(
        body["prompt_cache_key"],
        request.headers["session-id"].to_str().unwrap()
    );
    for field in [
        "messages",
        "n",
        "stream_options",
        "tools",
        "parallel_tool_calls",
        "max_tokens",
        "max_completion_tokens",
        "temperature",
        "top_p",
        "presence_penalty",
        "frequency_penalty",
        "stop",
        "user",
        "seed",
        "response_format",
    ] {
        assert!(body.get(field).is_none(), "{field}");
    }
}

#[tokio::test]
async fn codex_audio_inputs_reach_responses_without_transcription() {
    let fixture = codex_route_fixture("audio-input").await;
    let upstream = MockServer::start().await;
    let native = json!({"type":"input_audio","audio_url":"data:audio/wav;base64,QQ=="});
    let sdk = json!({"type":"input_audio","input_audio":{"data":"QQ==","format":"wav"}});
    let opaque = json!([
        {"type":"input_audio","input_audio":{"data":"synthetic","format":"wav","extension":1},"tag":"keep"},
        {"type":"future_content","payload":{"nested":true}}
    ]);
    let normalized = json!([{"type":"input_text","text":"Listen"},native]);
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("heard").into_bytes(),
            "text/event-stream",
        ))
        .expect(4)
        .mount(&upstream)
        .await;
    for (path, body) in [
        (
            "/v1/chat/completions",
            json!({"model":fixture.model,"messages":[{"role":"user","content":opaque}]}),
        ),
        (
            "/v1/chat/completions",
            json!({"model":fixture.model,"messages":[
                {"role":"user","content":[{"type":"text","text":"Listen"},sdk]}
            ]}),
        ),
        (
            "/v1/responses",
            json!({"model":fixture.model,"input":[
                {"role":"user","content":[{"type":"input_text","text":"Listen"},sdk]}
            ]}),
        ),
        (
            "/v1/responses",
            json!({"model":fixture.model,"input":[
                {"role":"user","content":[{"type":"input_text","text":"Listen"},native]}
            ]}),
        ),
    ] {
        let response = send_codex_route(&fixture, &upstream, path, body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("heard"));
    }
    let requests = upstream.received_requests().await.unwrap();
    for (request, expected) in requests
        .iter()
        .zip([&opaque, &normalized, &normalized, &normalized])
    {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["input"][0]["role"], "user");
        assert_eq!(&body["input"][0]["content"], expected);
    }
}

#[tokio::test]
async fn unsupported_codex_protocol_and_chat_shapes_fail_before_side_effects() {
    let fixture = codex_route_fixture("preadmission").await;
    set_codex_chat_control_policy(&fixture, "strict").await;
    fixture
        .state
        .db
        .upsert_model_price_tier(
            &fixture.upstream_model,
            "USD",
            "flex",
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            false,
        )
        .await
        .unwrap();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&upstream)
        .await;
    for (path, request, expected_detail) in [
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "tools": [{"type": "function", "function": {"name": null}}]
            }),
            None,
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{
                    "role": "user",
                    "content": [{"text": "missing part type"}]
                }]
            }),
            Some("invalid_request"),
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "n": 2
            }),
            None,
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "temperature": 0.2
            }),
            Some("temperature"),
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "max_tokens": 63
            }),
            Some("max_tokens"),
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "service_tier": "flex"
            }),
            Some("service_tier"),
        ),
        (
            "/v1/chat/completions",
            json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "hello"}],
                "stream": false,
                "stream_options": {"include_usage": true}
            }),
            Some("stream_options"),
        ),
        (
            "/v1/embeddings",
            json!({"model": fixture.model, "input": "hello"}),
            None,
        ),
    ] {
        let response = send_codex_route(&fixture, &upstream, path, request).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("error"), "{body}");
        if let Some(expected_detail) = expected_detail {
            assert!(body.contains(expected_detail), "{body}");
        }
    }
    assert_only_early_request_failures(&fixture).await;
    assert_eq!(archive_file_count(&fixture.archive_path), 0);
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    pool.close().await;
}

#[tokio::test]
async fn codex_default_chat_controls_are_validated_then_removed() {
    let fixture = codex_route_fixture("provider-default-chat-controls").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(body_partial_json(json!({
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "translate"}]
            }]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("translated").into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "translate"}],
            "stream": false,
            "max_tokens": 1,
            "temperature": 0.0,
            "top_p": 0.5,
            "presence_penalty": 0.5,
            "frequency_penalty": -0.5,
            "stop": ["END"],
            "user": "translation-client",
            "seed": 7,
            "response_format": {"type": "text"}
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();

    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    for field in [
        "max_tokens",
        "temperature",
        "top_p",
        "presence_penalty",
        "frequency_penalty",
        "stop",
        "user",
        "seed",
        "response_format",
    ] {
        assert!(body.get(field).is_none(), "{field}");
    }
    upstream.verify().await;
}

#[tokio::test]
async fn codex_specific_chat_limits_skip_to_a_compatible_native_candidate() {
    let fixture = codex_route_fixture("chat-fallback").await;
    set_codex_chat_control_policy(&fixture, "strict").await;
    fixture
        .state
        .db
        .upsert_model_price_tier(
            &fixture.upstream_model,
            "USD",
            "flex",
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
            false,
        )
        .await
        .unwrap();
    let upstream = MockServer::start().await;
    let (native_account_id, native_route_id) =
        add_native_chat_standby_route(&fixture, "codex-route-chat-fallback", &upstream.uri()).await;
    let allowed = json!({
        "tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],
        "tool_choice":{"type":"allowed_tools","allowed_tools":{"mode":"required",
            "tools":[{"type":"function","function":{"name":"lookup"}}]}}
    });
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(allowed.clone()))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(json!({"temperature": 0.7})))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(json!({"max_tokens": 63})))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(json!({"service_tier": "flex"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "chatcmpl-resilient",
            "choices": [{"message": {"role": "assistant", "content": "ok"}}],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
            "service_tier": "flex"
        })))
        .expect(1)
        .mount(&upstream)
        .await;

    let cases = [
        ("temperature", json!({"temperature": 0.7})),
        ("max_tokens", json!({"max_tokens": 63})),
        ("service_tier_flex", json!({"service_tier": "flex"})),
        ("allowed_tools", allowed),
    ];
    for (scenario, extra) in &cases {
        let mut request = json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "translate"}],
            "stream": false
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let response = send_codex_route(&fixture, &upstream, "/v1/chat/completions", request).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "scenario={scenario} error_category={}",
            response
                .extensions()
                .get::<crate::error::PublicErrorCode>()
                .map(|code| code.0)
                .filter(|code| crate::error::is_public_error_code(code))
                .unwrap_or("unclassified")
        );
        let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
    }

    wait_for_request_settlement(&fixture, cases.len()).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), cases.len());
    for row in rows {
        assert_eq!(row.upstream_account_id, Some(native_account_id));
        assert_eq!(row.route_id, Some(native_route_id));
        assert_eq!(row.status_code, Some(200));
        assert_exactly_once_side_effects_for(
            &fixture,
            row.request_id,
            None,
            native_account_id,
            native_route_id,
        )
        .await;
    }
    upstream.verify().await;
}

#[tokio::test]
async fn codex_buffered_chat_translates_request_and_response_and_settles_once() {
    let fixture = codex_route_fixture("buffered-chat").await;
    set_codex_chat_control_policy(&fixture, "provider_default").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(body_partial_json(json!({
            "input": expected_codex_chat_input()
        })))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("Au revoir").into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let original = json!({
        "model": fixture.model,
        "messages": [
            {"role": "system", "content": "Translate faithfully."},
            {"role": "developer", "content": [{"type": "text", "text": "Preserve names."}]},
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": "Bonjour"},
            {"role": "user", "content": "Goodbye"}
        ],
        "stream": false,
        "n": 1,
        "max_tokens": 64,
        "temperature": 1.0,
        "top_p": 1.0,
        "presence_penalty": 0.0,
        "frequency_penalty": 0.0
    });
    let response = fixture
        .state
        .db
        .with_request_archive_capture_for_test(send_codex_route(
            &fixture,
            &upstream,
            "/v1/chat/completions",
            original.clone(),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert!(body["id"].as_str().unwrap().starts_with("chatcmpl-"));
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], fixture.model);
    assert_eq!(body["choices"][0]["message"]["role"], "assistant");
    assert_eq!(body["choices"][0]["message"]["content"], "Au revoir");
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(body["usage"]["prompt_tokens"], 3);
    assert_eq!(body["usage"]["completion_tokens"], 2);
    assert_eq!(body["usage"]["total_tokens"], 5);
    assert!(body.get("output").is_none());

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(
            &fixture
                .state
                .archive
                .get(&refs.request_object)
                .await
                .unwrap()
        )
        .unwrap(),
        original
    );
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap()
            .as_ref(),
        completed_codex_sse("Au revoir").as_bytes()
    );
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_codex_chat_wire(&requests[0], &fixture.upstream_model);
}

#[tokio::test]
async fn codex_streaming_chat_emits_only_chat_chunks_with_terminal_usage() {
    let fixture = codex_route_fixture("streaming-chat").await;
    set_codex_chat_control_policy(&fixture, "provider_default").await;
    let upstream = MockServer::start().await;
    let sse = streaming_codex_sse("Bonjour monde", "Bonjour ", "monde");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(body_partial_json(json!({
            "input": expected_codex_chat_input()
        })))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse.into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [
                {"role": "system", "content": "Translate faithfully."},
                {"role": "developer", "content": "Preserve names."},
                {"role": "user", "content": "Hello"},
                {"role": "assistant", "content": "Bonjour"},
                {"role": "user", "content": "Goodbye"}
            ],
            "stream": true,
            "stream_options": {"include_usage": true},
            "max_completion_tokens": 64,
            "temperature": 1.0,
            "top_p": 1.0,
            "presence_penalty": 0.0,
            "frequency_penalty": 0.0
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("chat.completion.chunk"));
    assert!(rendered.contains(&fixture.model));
    assert!(rendered.contains("Bonjour "));
    assert!(rendered.contains("monde"));
    assert!(rendered.contains("\"finish_reason\":\"stop\""));
    assert!(rendered.contains("\"choices\":[]"));
    assert!(rendered.contains("\"prompt_tokens\":3"));
    assert!(rendered.contains("data: [DONE]"));
    assert!(!rendered.contains("response."));
    assert!(!rendered.contains("output_text"));

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_codex_chat_wire(&requests[0], &fixture.upstream_model);
}

#[tokio::test]
async fn codex_buffered_chat_maps_valid_incomplete_to_success_with_provider_usage() {
    let fixture = codex_route_fixture("buffered-chat-incomplete").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            incomplete_codex_sse("Partial translation", "max_output_tokens", false).into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "Translate a long document"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        parsed["choices"][0]["message"]["content"],
        "Partial translation"
    );
    assert_eq!(parsed["choices"][0]["finish_reason"], "length");
    assert_eq!(parsed["usage"]["total_tokens"], 5);

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap()
            .as_ref(),
        incomplete_codex_sse("Partial translation", "max_output_tokens", false).as_bytes()
    );
    upstream.verify().await;
}

#[tokio::test]
async fn codex_streaming_chat_maps_valid_incomplete_without_responses_lifecycle_drift() {
    let fixture = codex_route_fixture("streaming-chat-incomplete").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            incomplete_codex_sse("Partial translation", "future_bounded_reason", true).into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "Translate a long document"}],
            "stream": true,
            "stream_options": {"include_usage": true}
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("Partial translation"));
    assert!(rendered.contains("\"finish_reason\":\"length\""));
    assert!(rendered.contains("\"prompt_tokens\":3"));
    assert!(rendered.contains("data: [DONE]"));
    assert!(!rendered.contains("response.incomplete"));

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap()
            .as_ref(),
        incomplete_codex_sse("Partial translation", "future_bounded_reason", true).as_bytes()
    );
    upstream.verify().await;
}

#[tokio::test]
async fn codex_buffered_chat_maps_a_single_safety_refusal() {
    let fixture = codex_route_fixture("buffered-chat-refusal").await;
    let upstream = MockServer::start().await;
    let refusal = "I cannot help with that request.";
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            refusal_codex_sse(refusal, false).into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "Unsafe request"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["choices"][0]["message"]["content"], Value::Null);
    assert_eq!(parsed["choices"][0]["message"]["refusal"], refusal);
    assert_eq!(parsed["choices"][0]["finish_reason"], "stop");
    assert_eq!(parsed["usage"]["total_tokens"], 5);

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_streaming_chat_maps_refusal_deltas_and_settles_once() {
    let fixture = codex_route_fixture("streaming-chat-refusal").await;
    let upstream = MockServer::start().await;
    let refusal = "I cannot help with that request.";
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            refusal_codex_sse(refusal, true).into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/chat/completions",
        json!({
            "model": fixture.model,
            "messages": [{"role": "user", "content": "Unsafe request"}],
            "stream": true,
            "stream_options": {"include_usage": true}
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("\"refusal\":\"I cannot help"));
    assert!(rendered.contains("that request."));
    assert!(rendered.contains("\"finish_reason\":\"stop\""));
    assert!(rendered.contains("\"prompt_tokens\":3"));
    assert!(rendered.contains("data: [DONE]"));
    assert!(!rendered.contains("response.refusal"));

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_buffered_responses_keeps_valid_incomplete_as_non_success() {
    let fixture = codex_route_fixture("buffered-responses-incomplete").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            incomplete_codex_sse("Partial response", "max_output_tokens", false).into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "long response", "stream": false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["status"], "incomplete");
    assert_eq!(value["incomplete_details"]["reason"], "max_output_tokens");
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(
        rows[0].lifecycle_state,
        crate::model::RequestLifecycleState::Failed
    );
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_incomplete_response")
    );
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_buffered_responses_rejects_malformed_incomplete_output_with_observed_usage() {
    let fixture = codex_route_fixture("buffered-responses-malformed-incomplete").await;
    let upstream = MockServer::start().await;
    let content =
        serde_json::to_string(&json!([{"type":"output_text","text":"Partial response"}])).unwrap();
    let original = incomplete_codex_sse("Partial response", "max_output_tokens", false);
    assert_eq!(original.matches(&content).count(), 2);
    let malformed = original.replace(&content, "\"invalid\"");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(malformed.clone().into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model":fixture.model,"input":"long response","stream":false}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(serde_json::from_slice::<Value>(&delivered).unwrap()["error"].is_object());
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_invalid_response")
    );
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert!(rows[0].cost.parse::<Decimal>().unwrap() > Decimal::ZERO);
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap(),
        malformed.as_bytes()
    );
    upstream.verify().await;
}

#[tokio::test]
async fn malformed_codex_credential_and_config_fail_before_side_effects() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&upstream)
        .await;
    for (label, corrupt_credential) in [("bad-credential", true), ("bad-config", false)] {
        let fixture = codex_route_fixture(label).await;
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        if corrupt_credential {
            let invalid = UpstreamCredential::OAuth {
                access_token: "access-secret".to_owned(),
                refresh_token: Some("refresh-secret".to_owned()),
                expires_at: Some(i64::MAX),
                header: "x-api-key".to_owned(),
                prefix: "Bearer ".to_owned(),
                adapter_state: Some(json!({
                    "schema": "openai-codex-oauth-v1",
                    "account_id": "account-123"
                })),
                proxy_url: None,
                proxy_network_scope: None,
            };
            let ciphertext = crate::provider::seal_credential(
                &invalid,
                fixture.state.config.key_pepper.as_bytes(),
            )
            .unwrap();
            sqlx::query(
                "UPDATE upstream_credentials SET credential_ciphertext = $1 WHERE upstream_account_id = $2",
            )
            .bind(ciphertext)
            .bind(fixture.upstream_account_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
        } else {
            sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
                .bind(
                    json!({
                        "base_url": codex_transport::BASE_URL,
                        "network_scope": "private",
                        "reservation_token_bounds": {fixture.upstream_model.clone(): 64}
                    })
                    .to_string(),
                )
                .bind(fixture.upstream_account_id.to_string())
                .execute(&pool)
                .await
                .unwrap();
        }
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "hello"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_only_early_request_failures(&fixture).await;
        assert_eq!(archive_file_count(&fixture.archive_path), 0);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        pool.close().await;
    }
    assert!(upstream.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn codex_buffered_route_rewrites_wire_and_archives_final_json_once() {
    let fixture = codex_route_fixture("buffered").await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("buffered answer");
    codex_transport::parse_buffered_sse_for_test(sse.as_bytes()).unwrap();
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .and(header_matcher("accept", "text/event-stream"))
        .and(header_matcher("originator", "codex-tui"))
        .and(header_matcher("chatgpt-account-id", "account-123"))
        .and(body_partial_json(json!({
            "model": fixture.upstream_model,
            "stream": true,
            "store": false
        })))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(sse.clone().into_bytes(), "text/event-stream; charset=utf-8"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let original = json!({
        "model": fixture.model,
        "input": [{"role": "system", "content": "be concise"}],
        "stream": false,
        "temperature": 0.7,
        "previous_response_id": "resp-parent",
        "include": ["reasoning.encrypted_content", "reasoning.encrypted_content"]
    });
    let response = fixture
        .state
        .db
        .with_request_archive_capture_for_test(send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            original.clone(),
        ))
        .await;
    let status = response.status();
    if status != StatusCode::OK {
        let failure = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        panic!(
            "buffered status {status}, body={}, upstream_requests={}, rows={:?}",
            String::from_utf8_lossy(&failure),
            upstream.received_requests().await.unwrap().len(),
            fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap()
        );
    }
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["id"], "resp-codex");
    assert_eq!(body["output"][0]["content"][0]["text"], "buffered answer");

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_eq!(rows[0].cost, "0.000005");
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    // Draining optional capture jobs proves completion, not successful retention.
    // Diagnose a missing/gap spool before passing its locator to the object store;
    // this contract still requires both exact bodies to be durably bound.
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let spools = sqlx::query(
        "SELECT 'request' AS purpose, state, attempts, last_error_code FROM request_archive_spools WHERE request_id = $1 UNION ALL SELECT 'response' AS purpose, state, attempts, last_error_code FROM response_archive_spools WHERE request_id = $1",
    )
    .bind(rows[0].request_id.to_string())
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| {
        (
            row.get::<String, _>("purpose"),
            row.get::<String, _>("state"),
            row.get::<i64, _>("attempts"),
            row.get::<Option<String>, _>("last_error_code"),
        )
    })
    .collect::<Vec<_>>();
    pool.close().await;
    assert_eq!(
        refs.request_archive_state,
        crate::model::RequestArchiveState::Bound,
        "request archive must bind: reason={:?}, spools={spools:?}, persistence={}",
        refs.request_archive_reason,
        fixture.state.db.gateway_persistence_metrics()
    );
    assert_eq!(
        refs.response_archive_state,
        crate::model::RequestArchiveState::Bound,
        "response archive must bind: reason={:?}, spools={spools:?}",
        refs.response_archive_reason
    );
    let archived_request: Value = serde_json::from_slice(
        &fixture
            .state
            .archive
            .get(&refs.request_object)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(archived_request, original);
    let archived_response = fixture
        .state
        .archive
        .get(refs.response_object.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(archived_response.as_ref(), sse.as_bytes());
    assert_eq!(
        blake3::hash(&archived_response),
        blake3::hash(sse.as_bytes())
    );
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_codex_wire(&requests[0], &fixture.upstream_model);
}

#[tokio::test]
async fn codex_buffered_route_accepts_valid_sse_without_content_type() {
    let fixture = codex_route_fixture("buffered-missing-content-type").await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("buffered missing header answer");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(sse.into_bytes()))
        .expect(1)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({
            "model": fixture.model,
            "input": "admit a headerless but valid SSE response",
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        body["output"][0]["content"][0]["text"],
        "buffered missing header answer"
    );
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_eq!(rows[0].cost, "0.000005");
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    upstream.verify().await;
}

async fn original_bodies_recover_after_object_storage_outage(streaming: bool) {
    let fixture = codex_route_fixture(if streaming {
        "streaming-archive-recovery"
    } else {
        "buffered-archive-recovery"
    })
    .await;
    let retry_gate = crate::archive::retry_test_gate::install(&fixture.state.archive);
    std::fs::remove_dir_all(&fixture.archive_path).unwrap();
    std::fs::write(&fixture.archive_path, b"archive backend unavailable").unwrap();
    let upstream = MockServer::start().await;
    let original_response = completed_codex_sse("delivered despite archive failure");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(original_response.clone(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let original_request = json!({"model":fixture.model, "input":"retain originals through outage", "stream":streaming});
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            original_request.clone(),
        ),
    )
    .await
    .expect("small accepted body must be delivered while its bounded archive waits");
    assert_eq!(response.status(), StatusCode::OK);
    let request_id =
        Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
    let delivered = tokio::time::timeout(
        Duration::from_secs(5),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .unwrap()
    .unwrap();
    if streaming {
        assert_eq!(delivered.as_ref(), original_response.as_bytes());
    } else {
        assert_eq!(
            serde_json::from_slice::<Value>(&delivered).unwrap()["output"][0]["content"][0]["text"],
            "delivered despite archive failure"
        );
    }
    wait_for_request_settlement(&fixture, 1).await;
    assert!(
        fixture.state.persistence.archive_activity_count() > 0,
        "accepted original must retain its publication responsibility during the storage outage"
    );
    assert!(
        fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, request_id)
            .await
            .is_err(),
        "unavailable storage cannot certify a complete original"
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let chunks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM response_archive_spool_chunks WHERE request_id = $1",
    )
    .bind(request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        chunks, 0,
        "new original response must not spill back into legacy SQL"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        retry_gate.entered(false).await;
        retry_gate.entered(true).await;
    })
    .await
    .expect("both original writers must observe the real storage outage");
    std::fs::remove_file(&fixture.archive_path).unwrap();
    std::fs::create_dir_all(&fixture.archive_path).unwrap();
    retry_gate.release();
    tokio::time::timeout(
        Duration::from_secs(5),
        drain_archive_capture_and_source(&fixture),
    )
    .await
    .expect("original writers must complete handoff before recovery receipts are listed");
    // This gateway-only fixture has no reaper process. Consume only genuine
    // receipts for this request through the same verified replay entry point.
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let reservation_id: String = sqlx::query_scalar(
        "SELECT reservation_id FROM request_records WHERE id = $1 AND tenant_id = $2",
    )
    .bind(request_id.to_string())
    .bind(key.tenant_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    for receipt_key in fixture.state.archive.source_recovery_keys().await.unwrap() {
        let receipt = fixture
            .state
            .archive
            .read_source_recovery(&receipt_key)
            .await
            .unwrap();
        if receipt.request_id != request_id {
            continue;
        }
        assert_eq!(receipt.tenant_id, key.tenant_id);
        assert_eq!(receipt.reservation_id.to_string(), reservation_id);
        let expected = match receipt.response {
            Some(crate::response_archive_spool::CaptureTarget::Response) => {
                original_response.as_bytes().to_vec()
            }
            None => serde_json::to_vec(&original_request).unwrap(),
            _ => panic!("unexpected recovery target for this original"),
        };
        assert_eq!(receipt.object.size_bytes, expected.len() as u64);
        assert_eq!(
            receipt.object.blake3_digest,
            blake3::hash(&expected).to_hex().to_string()
        );
        fixture
            .state
            .db
            .replay_source_receipt(&receipt_key)
            .await
            .unwrap();
    }
    drain_completed_response_archive(&fixture).await;
    cancellation::assert_original_response(&fixture, request_id, original_response.as_bytes())
        .await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, request_id)
        .await
        .unwrap();
    assert_eq!(
        refs.view.archive_state,
        crate::model::RequestArchiveState::Bound
    );
    let archived_request = fixture
        .state
        .archive
        .get(&refs.request_object)
        .await
        .unwrap();
    assert_eq!(
        archived_request.as_ref(),
        serde_json::to_vec(&original_request).unwrap().as_slice()
    );
    assert_eq!(
        fixture
            .state
            .archive
            .get(refs.response_object.as_deref().unwrap())
            .await
            .unwrap()
            .as_ref(),
        original_response.as_bytes()
    );
    assert_exactly_once_side_effects(&fixture, request_id, Some("resp-codex")).await;
    upstream.verify().await;
    pool.close().await;
}

#[tokio::test]
async fn buffered_text_response_survives_total_archive_failure_with_durable_pending_bodies() {
    original_bodies_recover_after_object_storage_outage(false).await;
}

#[tokio::test]
async fn codex_streaming_route_preserves_sse_and_settles_usage_once() {
    let fixture = codex_route_fixture("streaming").await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("streamed answer").replacen(
        "\"object\":\"response\",",
        "\"object\":\"response\",\"service_tier\":\"auto\",",
        1,
    );
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse.clone().into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let original = json!({
        "model": fixture.model,
        "input": [{"role": "system", "content": "stream"}],
        "stream": true,
        "service_tier": "default"
    });
    let response = send_codex_route(&fixture, &upstream, "/v1/responses", original.clone()).await;
    let status = response.status();
    if status != StatusCode::OK {
        let failure = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        panic!(
            "streaming status {status}, body={}, upstream_requests={}, rows={:?}",
            String::from_utf8_lossy(&failure),
            upstream.received_requests().await.unwrap().len(),
            fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap()
        );
    }
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), sse.as_bytes());
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_eq!(rows[0].cost, "0.000005");
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    drain_completed_response_archive(&fixture).await;
    let refs = fixture
        .state
        .db
        .request_archive_refs(fixture.key_id, rows[0].request_id)
        .await
        .unwrap();
    let archived_request = fixture
        .state
        .archive
        .get(&refs.request_object)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&archived_request).unwrap(),
        original
    );
    let response_object = refs.response_object.expect("response archive locator");
    let response_gap = format!("gap://{}/response", rows[0].request_id);
    // A text response remains successful when the bounded archive sidecar
    // cannot complete. `gap://` is a durable absence marker, not an
    // object-store location, so passing it to ArchiveStore::get would
    // correctly fail its path validation.
    if response_object != response_gap {
        let archived_response = fixture.state.archive.get(&response_object).await.unwrap();
        assert_eq!(archived_response.as_ref(), sse.as_bytes());
    }
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_codex_wire(&requests[0], &fixture.upstream_model);
}

#[tokio::test]
async fn codex_quiet_stream_keeps_downstream_open_and_settles_once() {
    let fixture = codex_route_fixture("quiet-stream-heartbeat").await;
    let prefix =
        "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-usage-contract\"}}\n\n"
            .to_owned();
    let completed = completed_response_with_usage(3, 7);
    let terminal = format!(
        "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\ndata: [DONE]\n\n"
    );
    let (endpoint, terminal_tx, upstream) =
        gated_completed_sse_upstream_endpoint(prefix, terminal).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "quiet stream", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let mut rendered = String::new();
    tokio::time::timeout(Duration::from_secs(25), async {
        while !rendered.contains(": keep-alive\n\n") {
            let frame = futures_util::StreamExt::next(&mut body)
                .await
                .expect("the quiet stream must remain open")
                .expect("the quiet stream must not reset downstream");
            rendered.push_str(std::str::from_utf8(&frame).unwrap());
        }
    })
    .await
    .expect("a real idle interval must produce a connection keep-alive comment");
    assert!(rendered.contains("\"type\":\"response.created\""));
    assert!(!rendered.contains("response.completed"));
    let pending = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].status_code, None);

    terminal_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = futures_util::StreamExt::next(&mut body).await {
            rendered.push_str(std::str::from_utf8(&frame.unwrap()).unwrap());
        }
    })
    .await
    .expect("the terminal and EOF must follow the idle interval");
    upstream.await.unwrap();
    assert_eq!(rendered.matches("event: response.completed").count(), 1);
    assert_eq!(rendered.matches("data: [DONE]").count(), 1);
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 7));
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-usage-contract"))
        .await;
}

#[tokio::test]
async fn codex_streaming_truncated_upstream_ends_with_a_safe_sse_error_frame() {
    let fixture = codex_route_fixture("streaming-truncated-upstream").await;
    let created =
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-truncated\"}}\n\n";
    let (endpoint, accepted) = truncated_sse_upstream_endpoint(created).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "truncated SSE", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let request_id = Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap())
        .expect("stream response must carry a server request ID");
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .expect("a post-admission upstream failure must not reset the downstream body");
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("resp-truncated"));
    assert_eq!(rendered.matches("event: response.failed").count(), 1);
    assert!(rendered.contains("\"code\":\"upstream_stream_read_error\""));
    assert!(!rendered.contains("upstream_rejected"));
    assert_eq!(rendered.matches("upstream request failed").count(), 1);

    accepted.await.unwrap();
    let receipt = cancellation::unknown_receipt_after_eof(&fixture).await;
    assert_eq!(receipt["status_code"], 502);
    assert_eq!(receipt["error_code"], "upstream_stream_read_error");
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].request_id, request_id);
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_stream_read_error")
    );
    assert_eq!(rows[0].billing.cost, None);
}

fn assert_codex_supplier_failure_terminal(rendered: &str) {
    let mut failed = None;
    let mut saw_done = false;
    for framed in rendered.split_inclusive("\n\n") {
        let frame = framed.strip_suffix("\n\n").unwrap_or(framed);
        if frame.is_empty() {
            continue;
        }
        let event = frame.lines().find_map(|line| line.strip_prefix("event: "));
        let data = frame.lines().find_map(|line| line.strip_prefix("data: "));
        let Some(data) = data else {
            assert!(frame.lines().all(|line| line.starts_with(':')));
            continue;
        };
        // Responses may retain the upstream framing marker after a failed terminal.
        assert!(!saw_done, "unexpected data after [DONE]");
        if data == "[DONE]" {
            assert!(failed.is_some(), "[DONE] must follow the failure terminal");
            assert_eq!(framed, "data: [DONE]\n\n");
            saw_done = true;
            continue;
        }
        let payload: serde_json::Value = serde_json::from_str(data).unwrap();
        assert_ne!(event, Some("response.completed"));
        assert_ne!(payload["type"], "response.completed");
        if event == Some("response.failed") || payload["type"] == "response.failed" {
            assert_eq!(event, Some("response.failed"));
            assert_eq!(payload["type"], "response.failed");
            assert!(
                failed.replace(payload).is_none(),
                "duplicate failure terminal"
            );
        } else {
            assert!(
                failed.is_none(),
                "unexpected data after the failure terminal"
            );
            assert_ne!(event, Some("error"));
            assert_ne!(payload["type"], "error");
            assert_ne!(event, Some("response.incomplete"));
            assert_ne!(payload["type"], "response.incomplete");
        }
    }
    let failed = failed.expect("missing failure terminal");
    assert_eq!(failed["response"]["status"], "failed");
    assert_eq!(failed["response"]["error"]["message"], "provider-secret");
    assert!(!rendered.contains("\"token\""));
    assert!(!rendered.contains("secret-token"));
}

#[tokio::test]
async fn codex_streaming_natural_failure_then_truncation_emits_one_error_terminal() {
    let fixture = codex_route_fixture("streaming-failure-then-truncation").await;
    let failed = concat!(
        "event: response.failed\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"provider-secret\"}}}\n\n"
    )
    .as_bytes();
    let (endpoint, accepted) = truncated_sse_upstream_endpoint(failed).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "natural failed terminal", "stream": true}),
    )
    .await;
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .expect("a post-terminal upstream error must still close the body cleanly");
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert_codex_supplier_failure_terminal(&rendered);
    assert!(!rendered.contains("data: [DONE]"));

    accepted.await.unwrap();
    let receipt = cancellation::unknown_receipt_after_eof(&fixture).await;
    assert_eq!(receipt["status_code"], 502);
    assert!(receipt["error_code"].as_str().is_some());
}

#[tokio::test]
async fn codex_streaming_completed_then_truncation_replaces_held_success_with_error() {
    let fixture = codex_route_fixture("streaming-completed-then-truncation").await;
    let completed = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-held\"}}\n\n",
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-held\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
    )
    .as_bytes();
    let (endpoint, accepted) = truncated_sse_upstream_endpoint(completed).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "held completed terminal", "stream": true}),
    )
    .await;
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .expect("a held success terminal must not reset the downstream body");
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("resp-held"));
    assert!(!rendered.contains("response.completed"));
    assert_eq!(rendered.matches("event: response.failed").count(), 1);
    assert_eq!(rendered.matches("upstream request failed").count(), 1);

    accepted.await.unwrap();
    let receipt = cancellation::unknown_receipt_after_eof(&fixture).await;
    assert_eq!(receipt["status_code"], 502);
    assert!(receipt["error_code"].as_str().is_some());
}

#[tokio::test]
async fn codex_streaming_route_accepts_valid_sse_without_content_type() {
    let fixture = codex_route_fixture("streaming-missing-content-type").await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("streamed missing header answer");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(sse.clone().into_bytes()))
        .expect(1)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({
            "model": fixture.model,
            "input": "stream a headerless but valid SSE response",
            "stream": true
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), sse.as_bytes());
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
    assert_eq!(rows[0].cost, "0.000005");
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    upstream.verify().await;
}

#[tokio::test]
async fn codex_streaming_route_accepts_headerless_bare_cr_sse_without_byte_drift() {
    let fixture = codex_route_fixture("streaming-headerless-bare-cr").await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("streamed bare CR answer")
        .replace("\r\n", "\r")
        .replace('\n', "\r");
    assert!(!sse.contains('\n'));
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(sse.clone().into_bytes()))
        .expect(1)
        .mount(&upstream)
        .await;

    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({
            "model": fixture.model,
            "input": "stream a headerless bare CR SSE response",
            "stream": true
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), sse.as_bytes());
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    upstream.verify().await;
}

#[tokio::test]
async fn streaming_text_delivery_does_not_wait_for_an_unavailable_archive_worker() {
    original_bodies_recover_after_object_storage_outage(true).await;
}

#[tokio::test]
async fn full_archive_budget_preserves_original_source_and_still_dispatches_upstream() {
    let fixture = codex_route_fixture("archive-capacity-degradation").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "UPDATE response_archive_spool_budget
         SET cipher_bytes = 268435456, request_cipher_bytes = 0
         WHERE singleton = 1",
    )
    .execute(&pool)
    .await
    .unwrap();

    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("archive capacity is independent from inference");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse.clone().into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let request = json!({
        "model": fixture.model,
        "input": "dispatch even when durable archive capacity is full",
        "stream": true
    });
    let request_bytes = serde_json::to_vec(&request).unwrap();
    let response = send_codex_route(&fixture, &upstream, "/v1/responses", request).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap()
            .as_ref(),
        sse.as_bytes()
    );
    wait_for_request_settlement(&fixture, 1).await;

    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(rows[0].error_code, None);
    // The spool worker can see zero outstanding rows before the independent
    // source writer binds its metadata. Fence that writer before driving claims.
    drain_archive_capture_and_source(&fixture).await;
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-codex")).await;
    let source = sqlx::query(
        "SELECT state, gap_reason, body_byte_count, body_blake3, cipher_bytes,
                cleaned_at, bound_locator
         FROM request_archive_spools WHERE request_id = $1",
    )
    .bind(rows[0].request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(source.get::<String, _>("state"), "bound");
    assert_eq!(source.get::<Option<String>, _>("gap_reason"), None);
    assert_eq!(
        source.get::<i64, _>("body_byte_count"),
        request_bytes.len() as i64
    );
    assert_eq!(
        source.get::<String, _>("body_blake3"),
        blake3::hash(&request_bytes).to_hex().to_string()
    );
    assert_eq!(source.get::<i64, _>("cipher_bytes"), 0);
    assert!(source.get::<Option<i64>, _>("cleaned_at").is_some());
    let locator = source.get::<String, _>("bound_locator");
    assert_eq!(
        crate::gateway_body::request_spool::source_request_id(&locator),
        Some(rows[0].request_id)
    );
    assert_eq!(
        fixture.state.archive.get(&locator).await.unwrap().as_ref(),
        request_bytes.as_slice()
    );
    upstream.verify().await;
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_transient_record_insert_failure_dispatches_responses_once() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let fixture = codex_route_fixture_with_database(
        "record-retry",
        "archive",
        Some(isolated.url().to_owned()),
    )
    .await;
    let pool = sqlx::PgPool::connect(isolated.url()).await.unwrap();
    sqlx::raw_sql(
        "CREATE SEQUENCE record_insert_attempt;
         CREATE FUNCTION fail_first_record() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF nextval('record_insert_attempt')=1 THEN
                RAISE EXCEPTION 'synthetic memory pressure' USING ERRCODE='53200';
            END IF;
            RETURN NEW;
         END $$;
         CREATE TRIGGER fail_first_record BEFORE INSERT ON request_records
         FOR EACH ROW EXECUTE FUNCTION fail_first_record();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("forwarded once");
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sse.clone(), "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model":fixture.model, "input":"retry admission", "stream":true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap()
            .as_ref(),
        sse.as_bytes()
    );
    wait_for_request_settlement(&fixture, 1).await;
    upstream.verify().await;
    let counts: (i64,i64,i64,i64) = sqlx::query_as(
        "SELECT last_value,(SELECT COUNT(*) FROM request_records),(SELECT COUNT(*) FROM usage_reservations),
         (SELECT COUNT(*) FROM usage_reservations WHERE status='settled') FROM record_insert_attempt"
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (2, 1, 1, 1));
    pool.close().await;
    fixture.state.db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn durable_admission_database_failure_never_dispatches_upstream() {
    let fixture = codex_route_fixture("archive-admission-database-failure").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_proxy_admission
         BEFORE INSERT ON request_records
         BEGIN SELECT RAISE(ABORT, 'synthetic admission failure'); END",
    )
    .execute(&pool)
    .await
    .unwrap();

    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("must remain unreachable"),
            "text/event-stream",
        ))
        .expect(0)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({
            "model": fixture.model,
            "input": "database admission must commit before dispatch",
            "stream": true
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    upstream.verify().await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    pool.close().await;
}

#[tokio::test]
async fn codex_retry_streaming_failure_is_redacted_and_records_failed_terminal() {
    let fixture = codex_route_fixture("retry-stream-failure").await;
    let upstream = MockServer::start().await;
    let failed = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-failed\"}}\n\n",
        "event: response.failed\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"provider-secret\",\"token\":\"secret-token\"}}}\n\n",
        "data: [DONE]\n\n"
    );
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_for_response = attempts.clone();
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(move |_: &wiremock::Request| {
            if attempts_for_response.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                ResponseTemplate::new(400).set_body_json(json!({
                    "error": {
                        "type": "temporarily_unavailable",
                        "message": "retryable private detail"
                    }
                }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_raw(failed.as_bytes().to_vec(), "text/event-stream")
            }
        })
        .expect(2)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "fail safely", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY),
    )
    .await
    .expect("redacted stream must complete with real database work")
    .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert_codex_supplier_failure_terminal(&rendered);
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    upstream.verify().await;
    let receipt = cancellation::assert_single_unknown_receipt(
        &fixture,
        502,
        Some("upstream_failed_response"),
    )
    .await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(502));
    assert!(rows[0].usage.tokens.is_none());
    assert_eq!(rows[0].billing.cost, None);
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_failed_response")
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let health_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_account_health
         WHERE upstream_account_id = $1 AND consecutive_failures > 0",
    )
    .bind(fixture.upstream_account_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        health_rows, 0,
        "a valid provider failure is request-scoped evidence, not shared-account health evidence"
    );
    pool.close().await;
    let archived = sse_delivery::pending_response_archive(&fixture, &receipt).await;
    assert_eq!(archived, failed);
    let rendered_metrics = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(
        rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"started\"} 1"
        )
    );
    assert!(
        rendered_metrics.contains(
            "memeloop_token_center_codex_bad_request_retries_total{outcome=\"failed\"} 1"
        )
    );
    assert!(!rendered_metrics.contains(
        "memeloop_token_center_codex_bad_request_retries_total{outcome=\"succeeded\"} 1"
    ));
}

#[tokio::test]
async fn codex_streaming_output_then_failure_keeps_unobserved_usage_out_of_actual_cost() {
    let fixture = codex_route_fixture("stream-output-failure").await;
    let upstream = MockServer::start().await;
    let failed = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-failed\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"billable output\"}\n\n",
        "event: response.failed\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"provider explanation\",\"token\":\"credential-fixture\"}}}\n\n",
        "data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(failed.as_bytes().to_vec(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let response = send_codex_route(
        &fixture,
        &upstream,
        "/v1/responses",
        json!({"model": fixture.model, "input": "partially delivered", "stream": true}),
    )
    .await;
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("billable output"));
    assert!(rendered.contains("provider explanation"));
    assert!(!rendered.contains("credential-fixture"));
    let receipt = cancellation::unknown_receipt_after_eof(&fixture).await;
    assert_eq!(receipt["status_code"], 502);
    assert_eq!(receipt["error_code"], "upstream_failed_response");
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(502));
    assert!(rows[0].usage.tokens.is_none());
    assert_eq!(rows[0].billing.cost, None);
}

#[tokio::test]
async fn completed_provider_usage_survives_a_later_downstream_disconnect() {
    let fixture = codex_route_fixture("completed-usage-downstream-disconnect").await;
    let prefix = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-usage-contract\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"delivered output\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"buffered output\"}\n\n"
    )
    .to_owned();
    let completed = completed_response_with_usage(3, 7);
    let terminal = format!(
        "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\ndata: [DONE]\n\n"
    );
    let (endpoint, terminal_tx, upstream) =
        gated_completed_sse_upstream_endpoint(prefix.clone(), terminal.clone()).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "disconnect after output", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let request_id = response.headers()[REQUEST_ID_HEADER]
        .to_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    let mut body = response.into_body().into_data_stream();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let frame = futures_util::StreamExt::next(&mut body)
                .await
                .expect("stream remains open before the terminal gate")
                .unwrap();
            if String::from_utf8_lossy(&frame).contains("delivered output") {
                break;
            }
        }
    })
    .await
    .unwrap();
    terminal_tx.send(()).unwrap();
    upstream.await.unwrap();

    // The extra prefix frame occupies the one-slot downstream channel while
    // the provider terminal is captured and sealed. Waiting for the durable
    // original CAS root proves EOF was consumed before
    // the later receiver drop; no scheduler delay is part of this boundary.
    cancellation::assert_original_response(
        &fixture,
        request_id,
        format!("{prefix}{terminal}").as_bytes(),
    )
    .await;
    drop(body);

    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(499));
    assert_eq!(rows[0].error_code.as_deref(), Some("client_cancelled"));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 7));
    assert_eq!(
        rows[0].usage_basis,
        Some(crate::model::RequestUsageBasis::ProviderReported)
    );
    assert_ne!(rows[0].cost, "0");
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
}

#[tokio::test]
async fn downstream_disconnect_records_unknown_without_waiting_for_stalled_upstream() {
    let fixture = codex_route_fixture("downstream-disconnect-stalled-upstream").await;
    let prefix = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-cancelled\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"delivered before cancellation\"}\n\n"
    )
    .to_owned();
    let completed = completed_response_with_usage(3, 7);
    let terminal = format!(
        "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\ndata: [DONE]\n\n"
    );
    let (endpoint, terminal_tx, upstream) =
        gated_completed_sse_upstream_endpoint(prefix.clone(), terminal.clone()).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "cancel stalled stream", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let frame = futures_util::StreamExt::next(&mut body)
                .await
                .expect("the delivered prefix remains readable")
                .unwrap();
            if String::from_utf8_lossy(&frame).contains("delivered before cancellation") {
                break;
            }
        }
    })
    .await
    .unwrap();
    drop(body);

    cancellation::assert_single_unknown_receipt(&fixture, 499, Some("client_cancelled")).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(499));
    assert_eq!(rows[0].error_code.as_deref(), Some("client_cancelled"));
    assert!(rows[0].usage.tokens.is_none());
    assert_eq!(rows[0].billing.cost, None);

    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    assert!(
        fixture
            .state
            .archive
            .raw_capture_reference(key.tenant_id, rows[0].request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !fixture
            .state
            .archive
            .raw_capture_failed(key.tenant_id, rows[0].request_id, "response")
            .await
            .unwrap()
    );
    // Finance is already unknown while the provider remains gated. Releasing
    // it lets the independent original-body reader complete without replay.
    terminal_tx.send(()).unwrap();
    upstream.await.unwrap();
    drain_archive_capture(&fixture).await;
    let reference = fixture
        .state
        .archive
        .raw_capture_reference(key.tenant_id, rows[0].request_id, "response")
        .await
        .unwrap()
        .unwrap();
    let original = fixture
        .state
        .archive
        .get_tenant_content(key.tenant_id, &reference, MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(original.as_ref(), format!("{prefix}{terminal}").as_bytes());
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert!(rows[0].usage.tokens.is_none());
    assert_eq!(rows[0].billing.cost, None);
}

#[tokio::test]
async fn unobserved_provider_usage_is_unknown_when_cancelled_before_terminal_release() {
    let fixture = codex_route_fixture("completed-usage-no-delivery").await;
    let completed = completed_response_with_usage(3, 7);
    let terminal = format!(
        "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\ndata: [DONE]\n\n"
    );
    let (endpoint, terminal_tx, upstream) =
        gated_completed_sse_upstream_endpoint(String::new(), terminal).await;

    let response = send_codex_route_to_endpoint(
        &fixture,
        endpoint,
        "/v1/responses",
        json!({"model": fixture.model, "input": "disconnect before output", "stream": true}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    cancellation::assert_single_unknown_receipt(&fixture, 499, Some("client_cancelled")).await;
    terminal_tx.send(()).unwrap();
    upstream.await.unwrap();

    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(499));
    assert_eq!(rows[0].error_code.as_deref(), Some("client_cancelled"));
    assert!(rows[0].usage.tokens.is_none());
    assert_eq!(rows[0].billing.cost, None);
}

fn completed_response_with_usage(input_tokens: i64, output_tokens: i64) -> Value {
    json!({
        "id": "resp-usage-contract",
        "object": "response",
        "status": "completed",
        "error": null,
        "incomplete_details": null,
        "output": [{
            "id": "msg-usage-contract",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "cutover-ok", "annotations": []}]
        }],
        "usage": {
            "input_tokens": input_tokens,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": output_tokens,
            "output_tokens_details": {"reasoning_tokens": 0},
            "total_tokens": input_tokens + output_tokens
        }
    })
}

#[tokio::test]
async fn http_json_streaming_responses_request_negotiates_sse_without_rewriting_stream_options() {
    let upstream = MockServer::start().await;
    let completed = completed_response_with_usage(309, 7);
    let sse = format!(
        concat!(
            "event: response.created\n",
            "data: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp-usage-contract\",\"error\":null}}}}\n\n",
            "event: response.completed\n",
            "data: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\n",
            "data: [DONE]\n\n"
        ),
        completed = completed
    );
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header_matcher("accept", "text/event-stream"))
        .and(body_partial_json(json!({
            "model": "gpt-5.6-sol",
            "stream": true,
            "stream_options": {"include_usage": true}
        })))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture_with_uri_contract_and_driver(
        "http-json-responses-sse-accept",
        upstream.uri(),
        256,
        Some("openai-chat-usage-only"),
        "http-json",
    )
    .await;
    let request = json!({
        "model": fixture.model,
        "input": "xxxxxxxxxxxxxxxxxxxxxxxxxx",
        "stream": true,
        "stream_options": {"include_usage": true},
        "max_output_tokens": 16
    });
    let response = send_response_usage_request(&fixture, &request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("response.completed"));
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (309, 7));
    assert_eq!(rows[0].error_code, None);
    upstream.verify().await;
}

#[tokio::test]
async fn disabled_body_backup_preserves_buffered_and_streaming_usage_without_archive_work() {
    for stream in [false, true] {
        let upstream = MockServer::start().await;
        let (uri, wire, content_type) = if stream {
            let chunk = json!({"id":"chatcmpl-policy","object":"chat.completion.chunk","model":"compatible-chat-model","choices":[{"index":0,"delta":{"role":"assistant","content":"wire-only"},"finish_reason":null}]});
            let stop = json!({"id":"chatcmpl-policy","object":"chat.completion.chunk","model":"compatible-chat-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
            let usage = json!({"id":"chatcmpl-policy","object":"chat.completion.chunk","model":"compatible-chat-model","choices":[],"usage":{"prompt_tokens":113,"completion_tokens":7,"total_tokens":120}});
            (
                "/v1/chat/completions",
                format!("data: {chunk}\n\ndata: {stop}\n\ndata: {usage}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            )
        } else {
            (
                "/v1/responses",
                completed_response_with_usage(113, 7).to_string(),
                "application/json",
            )
        };
        Mock::given(method("POST"))
            .and(path(uri))
            .respond_with(ResponseTemplate::new(200).set_body_raw(wire.clone(), content_type))
            .expect(1)
            .mount(&upstream)
            .await;
        let mut fixture =
            response_usage_fixture(&format!("backup-off-{stream}"), &upstream, 256).await;
        if stream {
            fixture
                .state
                .runtime_settings
                .publish(crate::runtime_settings::Document {
                    revision: 1,
                    settings: [(
                        crate::runtime_settings::RuntimeSettings::RAW_BODY_BACKUP_ENABLED.into(),
                        0,
                    )]
                    .into(),
                });
        } else {
            std::sync::Arc::make_mut(&mut fixture.state.config).raw_body_backup_enabled = false;
        }
        let response = if stream {
            send_chat_usage_request(&fixture,&json!({"model":fixture.model,"messages":[{"role":"user","content":"private input"}],"stream":true,"max_tokens":32,"stream_options":{"include_usage":true}})).await
        } else {
            send_response_usage_request(&fixture,&json!({"model":fixture.model,"input":"private input","stream":false,"max_output_tokens":16})).await
        };
        assert_eq!(response.status(), StatusCode::OK);
        let id = Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        // Re-enable after headers: detached stream owners retain the decision
        // made at admission, including their conversation handoff.
        if stream {
            fixture
                .state
                .runtime_settings
                .publish(crate::runtime_settings::Document {
                    revision: 2,
                    settings: Default::default(),
                });
        }
        let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(delivered.as_ref(), wire.as_bytes());
        wait_for_request_settlement(&fixture, 1).await;
        drain_archive_capture(&fixture).await;
        fixture.state.responses_request_spool.drain_uploads().await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (113, 7));
        let refs = fixture
            .state
            .db
            .request_archive_refs(fixture.key_id, id)
            .await
            .unwrap();
        assert_eq!(refs.request_object, crate::BODY_BACKUP_DISABLED);
        assert_eq!(
            refs.response_object.as_deref(),
            Some(crate::BODY_BACKUP_DISABLED)
        );
        assert_eq!(
            refs.view.archive_state,
            crate::model::RequestArchiveState::MetadataOnly
        );
        let tenant = fixture
            .state
            .db
            .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
            .await
            .unwrap()
            .tenant_id;
        for side in ["request", "response"] {
            assert!(
                fixture
                    .state
                    .archive
                    .raw_capture_reference(tenant, id, side)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !fixture
                    .state
                    .archive
                    .raw_capture_failed(tenant, id, side)
                    .await
                    .unwrap()
            );
        }
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let row=sqlx::query("SELECT (SELECT COUNT(*) FROM request_archive_spools WHERE request_id=q.id) + (SELECT COUNT(*) FROM response_archive_spools WHERE request_id=q.id) + (SELECT COUNT(*) FROM conversation_observations WHERE request_id=q.id) AS bodies, (SELECT COUNT(*) FROM ledger_entries WHERE source=q.reservation_id) AS charges FROM request_records q WHERE q.id=$1")
            .bind(id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<i64, _>("bodies"), 0);
        assert_eq!(row.get::<i64, _>("charges"), 1);
        assert!(
            fixture
                .state
                .db
                .claim_conversation_archive_tasks(Uuid::now_v7(), 32)
                .await
                .unwrap()
                .is_empty()
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn buffered_text_usage_survives_mislabeled_json_without_rewriting_delivery() {
    for (protocol, content_type, payload) in [
        (
            Protocol::OpenAiChat,
            "text/plain; charset=utf-8",
            json!({
                "choices": [{"message": {"role": "assistant", "content": "OK"}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2}
            }),
        ),
        (
            Protocol::OpenAiResponses,
            "application/octet-stream",
            completed_response_with_usage(3, 2),
        ),
    ] {
        let upstream = MockServer::start().await;
        let body = format!(" {payload}\n");
        Mock::given(method("POST"))
            .and(path(protocol.path()))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), content_type))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture("mislabeled-json", &upstream, 0).await;
        let response = if matches!(protocol, Protocol::OpenAiChat) {
            send_chat_usage_request(
                &fixture,
                &json!({"model": fixture.model, "messages": [{"role": "user", "content": "OK"}], "max_tokens": 16, "stream": false}),
            )
            .await
        } else {
            send_response_usage_request(
                &fixture,
                &json!({"model": fixture.model, "input": "OK", "max_output_tokens": 16, "stream": false}),
            )
            .await
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
        let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(delivered.as_ref(), body.as_bytes());
        wait_for_request_settlement(&fixture, 1).await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].usage_basis,
            Some(crate::model::RequestUsageBasis::ProviderReported)
        );
        assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 2));
        assert_eq!(rows[0].billing.cost.as_deref(), Some("0.000005"));
        assert_exactly_once_side_effects(&fixture, rows[0].request_id, payload["id"].as_str())
            .await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn buffered_response_usage_uses_trusted_overhead_and_settles_http_200() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(completed_response_with_usage(309, 7)),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("buffered-response-usage", &upstream, 256).await;
    let request = json!({
        "model": fixture.model,
        "input": "xxxxxxxxxxxxxxxxxxxxxxxxxx",
        "stream": false,
        "max_output_tokens": 16
    });
    assert_eq!(serde_json::to_vec(&request).unwrap().len(), 98);
    let response = send_response_usage_request(&fixture, &request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        completed_response_with_usage(309, 7)
    );
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (309, 7));
    assert_eq!(rows[0].error_code, None);
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-usage-contract"))
        .await;
}

#[tokio::test]
async fn buffered_response_usage_settles_provider_context_above_total_reservation() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(completed_response_with_usage(400, 7)),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("buffered-over-reservation", &upstream, 256).await;
    let request = json!({
        "model": fixture.model,
        "input": "xxxxxxxxxxxxxxxxxxxxxxxxxx",
        "stream": false,
        "max_output_tokens": 16
    });
    assert_eq!(serde_json::to_vec(&request).unwrap().len(), 98);
    let response = send_response_usage_request(&fixture, &request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        completed_response_with_usage(400, 7)
    );
    wait_for_request_settlement(&fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (400, 7));
    assert_eq!(rows[0].billing.cost.as_deref(), Some("0.000407"));
    assert_eq!(rows[0].error_code, None);
    assert_exactly_once_side_effects(&fixture, rows[0].request_id, Some("resp-usage-contract"))
        .await;
    upstream.verify().await;
}

#[tokio::test]
async fn buffered_failed_response_is_redacted_and_records_502_with_unknown_finance() {
    let upstream = MockServer::start().await;
    let mut failed = completed_response_with_usage(309, 7);
    failed["status"] = json!("failed");
    failed["error"] = json!({"message": "provider-secret", "token": "secret-token"});
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(failed))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture("buffered-failure", &upstream, 256).await;
    let request = json!({
        "model": fixture.model,
        "input": "xxxxxxxxxxxxxxxxxxxxxxxxxx",
        "stream": false,
        "max_output_tokens": 16
    });
    let response = send_response_usage_request(&fixture, &request).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let rendered = String::from_utf8(body.to_vec()).unwrap();
    assert!(rendered.contains("upstream request failed"));
    assert!(!rendered.contains("provider-secret"));
    assert!(!rendered.contains("secret-token"));
    cancellation::assert_single_unknown_receipt(&fixture, 502, Some("upstream_failed_response"))
        .await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows[0].status_code, Some(502));
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_failed_response")
    );
    assert!(rows[0].usage.tokens.is_none());
}

#[tokio::test]
async fn chat_null_and_absent_service_tier_preserve_buffered_and_streaming_settlement() {
    for stream in [false, true] {
        for null_tier in [false, true] {
            let upstream = MockServer::start().await;
            let usage = json!({
                "prompt_tokens": 113,
                "completion_tokens": 22,
                "total_tokens": 135,
                "prompt_tokens_details": {"cached_tokens": 0}
            });
            let mut terminal = json!({
                "id": "chatcmpl-null-tier",
                "object": "chat.completion",
                "model": "compatible-chat-model",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "OK"}, "finish_reason": "stop"}],
                "usage": usage
            });
            if null_tier {
                terminal["service_tier"] = Value::Null;
            }
            let (body, content_type) = if stream {
                terminal["object"] = json!("chat.completion.chunk");
                terminal["choices"] = json!([]);
                let content = json!({
                    "id": "chatcmpl-null-tier",
                    "object": "chat.completion.chunk",
                    "model": "compatible-chat-model",
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": "OK"}, "finish_reason": null}]
                });
                let finished = json!({
                    "id": "chatcmpl-null-tier",
                    "object": "chat.completion.chunk",
                    "model": "compatible-chat-model",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
                });
                (
                    format!(
                        "data: {content}\n\ndata: {finished}\n\ndata: {terminal}\n\ndata: [DONE]\n\n"
                    ),
                    "text/event-stream",
                )
            } else {
                (terminal.to_string(), "application/json")
            };
            Mock::given(method("POST"))
                .and(path("/v1/chat/completions"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), content_type))
                .expect(1)
                .mount(&upstream)
                .await;
            let label = format!("optional-tier-{stream}-{null_tier}");
            let fixture = response_usage_fixture(&label, &upstream, 256).await;
            let response = send_chat_usage_request(
                &fixture,
                &json!({
                    "model": fixture.model,
                    "messages": [{"role": "user", "content": "Reply only OK."}],
                    "max_tokens": 32,
                    "stream": stream,
                    "stream_options": {"include_usage": true}
                }),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let request_id =
                Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
            let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
                .await
                .unwrap();
            assert_eq!(delivered.as_ref(), body.as_bytes());
            wait_for_request_settlement(&fixture, 1).await;
            let rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].request_id, request_id);
            assert_eq!(rows[0].status_code, Some(200));
            assert_eq!(rows[0].error_code, None);
            assert_eq!(
                rows[0].usage_basis,
                Some(crate::model::RequestUsageBasis::ProviderReported)
            );
            assert_eq!(
                (
                    rows[0].input_tokens,
                    rows[0].output_tokens,
                    rows[0].cached_input_tokens,
                    rows[0].cache_write_tokens
                ),
                (113, 22, 0, 0)
            );
            assert_eq!(rows[0].cost, "0.000135");
            let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
            let (actual_micros, service_tier, available_micros): (i64, String, i64) = sqlx::query_as(
                "SELECT r.actual_micros, q.service_tier, c.available_micros FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id JOIN key_records k ON k.id = q.key_id JOIN credit_accounts c ON c.id = k.account_id WHERE q.id = $1",
            )
            .bind(request_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            pool.close().await;
            assert_eq!(actual_micros, 135);
            assert_eq!(service_tier, "default");
            assert_eq!(available_micros, 999_865);
            assert_exactly_once_side_effects(&fixture, request_id, None).await;
            upstream.verify().await;
        }
    }
}

#[tokio::test]
async fn buffered_chat_usage_diagnostics_preserve_failure_accounting_and_error_precedence() {
    for (label, provider_error, expected_error) in [
        (
            "usage-rejection-diagnostic",
            Value::Null,
            "upstream_invalid_usage",
        ),
        (
            "usage-rejection-provider-error",
            json!({"message": "private-provider-error"}),
            "upstream_failed_response",
        ),
    ] {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"role": "assistant", "content": "private-output"}}],
                "error": provider_error,
                "usage": {"prompt_tokens": "private-token", "completion_tokens": 2}
            })))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture(label, &upstream, 256).await;
        let response = send_chat_usage_request(
            &fixture,
            &json!({
                "model": fixture.model,
                "messages": [{"role": "user", "content": "Reply only OK."}],
                "max_tokens": 32,
                "stream": false
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let request_id =
            Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let rendered = String::from_utf8(body.to_vec()).unwrap();
        assert!(rendered.contains("upstream request failed"));
        assert!(rendered.contains(&format!(r#""code":"{expected_error}""#)));
        assert!(rendered.contains(
            crate::error::public_error_meaning(expected_error).unwrap_or(expected_error)
        ));
        cancellation::assert_single_unknown_receipt(&fixture, 502, Some(expected_error)).await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].request_id, request_id);
        assert_eq!(rows[0].error_code.as_deref(), Some(expected_error));
        assert!(rows[0].usage.tokens.is_none());
        assert_eq!(rows[0].billing.cost, None);
        sse_delivery::assert_unknown_response_archives_omit(&fixture, "private").await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn streaming_response_error_null_completes_and_non_null_error_fails() {
    for (label, input_tokens, response_error, expected_status, expected_error) in [
        ("stream-null-error", 309, Value::Null, 200, None),
        (
            "stream-non-null-error",
            309,
            json!({"message": "provider-secret"}),
            502,
            Some("upstream_failed_response"),
        ),
        ("stream-provider-context", 400, Value::Null, 200, None),
    ] {
        let upstream = MockServer::start().await;
        let completed = completed_response_with_usage(input_tokens, 7);
        let response_error_is_null = response_error.is_null();
        let sse = format!(
            concat!(
                "event: response.created\n",
                "data: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp-usage-contract\",\"error\":null}}}}\n\n",
                "event: response.completed\n",
                "data: {{\"type\":\"response.completed\",\"response\":{completed}}}\n\n",
                "data: [DONE]\n\n"
            ),
            completed = {
                let mut value = completed;
                value["error"] = response_error;
                value
            }
        );
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
            .expect(1)
            .mount(&upstream)
            .await;
        let fixture = response_usage_fixture(label, &upstream, 256).await;
        let request = json!({
            "model": fixture.model,
            "input": "xxxxxxxxxxxxxxxxxxxxxxxxxx",
            "stream": true,
            "max_output_tokens": 16
        });
        let response = send_response_usage_request(&fixture, &request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let rendered = String::from_utf8(body.to_vec()).unwrap();
        assert!(rendered.contains("response.created"));
        if response_error_is_null {
            assert!(rendered.contains("response.completed"));
            assert!(rendered.contains("\"error\":null"));
        } else {
            assert_codex_supplier_failure_terminal(&rendered);
        }
        if expected_status == 200 {
            wait_for_request_settlement(&fixture, 1).await;
        } else {
            cancellation::assert_single_unknown_receipt(&fixture, expected_status, expected_error)
                .await;
        }
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(rows[0].status_code, Some(expected_status));
        assert_eq!(rows[0].error_code.as_deref(), expected_error);
        if expected_status == 200 {
            assert_eq!(
                (rows[0].input_tokens, rows[0].output_tokens),
                (input_tokens, 7)
            );
            assert_eq!(
                rows[0].billing.cost,
                Some(crate::model::micros_to_decimal_string(input_tokens + 7))
            );
            assert_exactly_once_side_effects(
                &fixture,
                rows[0].request_id,
                Some("resp-usage-contract"),
            )
            .await;
        } else {
            assert!(rows[0].usage.tokens.is_none());
            assert_eq!(rows[0].billing.cost, None);
        }
    }
}

#[test]
fn responses_sse_requires_terminal_event_and_payload_to_match() {
    let mut capture = ResponsesSseCapture::for_responses();
    capture.push(
        b"event: response.failed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-mismatch\",\"error\":null}}\n\n",
    );
    let summary = capture.finish_summary();
    assert_eq!(summary.outcome, ResponsesSseOutcome::Failed);
    assert!(
        summary.observed_protocol_invalid,
        "the mismatch is observed before EOF or transport-derived invalidity"
    );
    assert!(
        summary.protocol_invalid,
        "a failed terminal with a mismatched completed payload retains invalid protocol evidence"
    );
}

#[test]
fn responses_sse_strict_terminal_requires_a_matching_completed_response_id() {
    let mut missing_completed_id = ResponsesSseCapture::for_responses();
    missing_completed_id
        .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-strict\"}}\n\n");
    missing_completed_id.push(b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n");
    assert_eq!(
        missing_completed_id.finish(),
        ResponsesSseOutcome::Incomplete
    );

    let mut matching_completed_id = ResponsesSseCapture::for_responses();
    matching_completed_id
        .push(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-strict\"}}\n\n");
    matching_completed_id
        .push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-strict\"}}\n\n");
    assert_eq!(
        matching_completed_id.finish(),
        ResponsesSseOutcome::Completed {
            response_id: Some("resp-strict".to_owned())
        }
    );
}

#[test]
fn optional_service_tier_preserves_usage_and_field_precedence() {
    let expected = TokenUsage {
        input_tokens: 113,
        output_tokens: 22,
        cache_coverage: crate::model::CacheUsageCoverage::new(0, 113),
        ..TokenUsage::default()
    };
    let usage = json!({
        "prompt_tokens": 113,
        "completion_tokens": 22,
        "total_tokens": 135,
        "prompt_tokens_details": {"cached_tokens": 0}
    });
    for (mut value, tier) in [
        (json!({}), None),
        (json!({"service_tier": null}), None),
        (json!({"response": {"service_tier": null}}), None),
        (
            json!({"service_tier": null, "response": {"service_tier": "priority"}}),
            None,
        ),
        (
            json!({"service_tier": "flex", "response": {"service_tier": "priority"}}),
            Some("flex"),
        ),
        (
            json!({"response": {"service_tier": "priority"}}),
            Some("priority"),
        ),
    ] {
        value["usage"] = usage.clone();
        let expected = TokenUsage {
            service_tier: tier.map(str::to_owned),
            ..expected.clone()
        };
        assert_eq!(usage_from_value_checked(&value), Ok(Some(expected.clone())));
        let body = serde_json::to_vec(&value).unwrap();
        let sse = format!("data: {value}\n\ndata: [DONE]\n\n");
        for extracted in [
            extract_buffered_usage_checked(&body, "http-json", Protocol::OpenAiChat, true).unwrap(),
            extract_usage_checked(sse.as_bytes()),
        ] {
            match extracted {
                ExtractedUsage::Valid(actual) => assert_eq!(actual, expected),
                _ => panic!("optional service tier must retain valid usage"),
            }
        }
        let mut capture = ResponsesSseCapture::for_delivery();
        for chunk in sse.as_bytes().chunks(3) {
            capture.push(chunk);
        }
        let summary = capture.finish_summary();
        assert!(!summary.usage_invalid);
        assert_eq!(summary.usage, Some(expected));
    }
    for tier in [
        "default",
        "auto",
        "priority",
        "flex",
        "scale",
        "batch",
        "standard_only",
    ] {
        for value in [
            json!({"usage": usage, "service_tier": tier}),
            json!({"response": {"usage": usage, "service_tier": tier}}),
        ] {
            assert_eq!(
                usage_from_value_checked(&value),
                Ok(Some(TokenUsage {
                    service_tier: Some(tier.to_owned()),
                    ..expected.clone()
                }))
            );
        }
    }
    assert_eq!(
        usage_from_value_checked(&json!({"response": {"usage": usage, "service_tier": null}})),
        Ok(Some(expected))
    );
}

#[test]
fn optional_service_tier_keeps_wrong_types_and_invalid_counts_rejected() {
    for tier in [
        json!(false),
        json!(0),
        json!({}),
        json!([]),
        json!(""),
        json!("private-tier"),
    ] {
        for value in [
            json!({"usage": {"prompt_tokens": 113, "completion_tokens": 22}, "service_tier": tier}),
            json!({"response": {"usage": {"prompt_tokens": 113, "completion_tokens": 22}, "service_tier": tier}}),
            json!({"usage": {"prompt_tokens": 113}, "service_tier": tier, "response": {"service_tier": "default"}}),
        ] {
            assert_eq!(usage_from_value_checked(&value), Err(()));
            assert!(matches!(
                extract_usage_checked(format!("data: {value}\n\ndata: [DONE]\n\n").as_bytes()),
                ExtractedUsage::Invalid
            ));
            let mut capture = ResponsesSseCapture::for_delivery();
            capture.push(format!("data: {value}\n\ndata: [DONE]\n\n").as_bytes());
            assert!(capture.finish_summary().usage_invalid);
        }
    }
    for usage in [
        json!({"prompt_tokens": null}),
        json!({"prompt_tokens": false}),
        json!({"prompt_tokens": {}}),
        json!({"prompt_tokens": "113"}),
        json!({"prompt_tokens": -1}),
        json!({"prompt_tokens": 1_000_000_001_i64}),
        json!({"prompt_tokens": 113, "prompt_tokens_details": {"cached_tokens": 114}}),
        json!({"prompt_tokens": 113, "prompt_cache_hit_tokens": 1, "prompt_cache_miss_tokens": 113}),
    ] {
        assert_eq!(
            usage_from_value_checked(&json!({"usage": usage, "service_tier": null})),
            Err(())
        );
    }
}

#[test]
fn streaming_null_service_tier_does_not_erase_or_conflict_with_reported_tier() {
    let mut usage = TokenUsage {
        input_tokens: 113,
        output_tokens: 22,
        service_tier: Some("priority".to_owned()),
        ..TokenUsage::default()
    };
    let unset = usage_from_value_checked(&json!({
        "usage": {"prompt_tokens": 113, "completion_tokens": 22},
        "service_tier": null
    }))
    .unwrap()
    .unwrap();
    let expected = usage.clone();
    assert_eq!(
        super::response_metadata::merge_streaming_usage(&mut usage, unset),
        Ok(())
    );
    assert_eq!(usage, expected);
    assert!(
        super::response_metadata::merge_streaming_usage(
            &mut usage,
            TokenUsage {
                service_tier: Some("flex".to_owned()),
                ..TokenUsage::default()
            }
        )
        .is_err()
    );
}

#[test]
fn upstream_usage_rejects_negative_and_extreme_token_counts() {
    assert!(matches!(
        usage_from_value_checked(&json!({"usage":{"total_tokens":7,"provider_trace":"opaque"}})),
        Ok(None)
    ));
    assert!(matches!(
        usage_from_value_checked(&json!({"usage":{"prompt_tokens":"7"}})),
        Err(())
    ));
    assert!(matches!(
        extract_usage_checked(
            b"data: {\"type\":\"response.output_text.delta\",\"usage\":null}\n\ndata: [DONE]\n\n"
        ),
        ExtractedUsage::Missing
    ));
    assert!(matches!(
        extract_usage_checked(
            b"data: {\"usage\":null}\n\ndata: {\"usage\":{\"input_tokens\":12,\"output_tokens\":34}}\n\ndata: [DONE]\n\n"
        ),
        ExtractedUsage::Valid(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
            ..
        })
    ));
    assert_eq!(
        usage_from_value(&json!({"usage":{"input_tokens":12,"output_tokens":34}})),
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
            ..TokenUsage::default()
        })
    );
    assert_eq!(
        usage_from_value(&json!({"usage":{"input_tokens":-1,"output_tokens":34}})),
        None
    );
    assert_eq!(
        usage_from_value(&json!({"usage":{"input_tokens":12,"output_tokens":1000000001_i64}})),
        None
    );
    assert_eq!(
        usage_from_value(&json!({
            "service_tier": "priority",
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 20,
                "prompt_tokens_details": {"cached_tokens": 40}
            }
        })),
        Some(TokenUsage {
            input_tokens: 60,
            cached_input_tokens: 40,
            cache_write_tokens: 0,
            output_tokens: 20,
            service_tier: Some("priority".to_owned()),
            cache_coverage: crate::model::CacheUsageCoverage::new(40, 100),
        })
    );
    assert_eq!(
        usage_from_value(&json!({
            "type": "message_start",
            "message": {"usage": {
                "input_tokens": 60,
                "cache_read_input_tokens": 30,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": 7,
                    "ephemeral_1h_input_tokens": 3
                },
                "output_tokens": 2
            }}
        })),
        Some(TokenUsage {
            input_tokens: 60,
            cached_input_tokens: 30,
            cache_write_tokens: 10,
            output_tokens: 2,
            service_tier: None,
            cache_coverage: crate::model::CacheUsageCoverage::new(30, 100),
        })
    );
    assert_eq!(
        usage_from_value(&json!({
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 1,
                "prompt_tokens_details": {"cached_tokens": 11}
            }
        })),
        None,
        "an inclusive OpenAI input count cannot be smaller than cached input"
    );
}

#[test]
fn response_archive_cleanup_requires_conclusive_database_ownership() {
    let stored = "staging/proxy/00000000-0000-0000-0000-000000000000/response/00000000-0000-0000-0000-000000000001/body";
    assert!(!response_archive_requires_cleanup(
        &Err(AppError::internal(
            "proxy_tests_response_archive_cleanup_requires_conclusive_databas"
        )),
        stored
    ));
    assert!(response_archive_requires_cleanup(
        &Err(AppError::Conflict("fenced".to_owned())),
        stored
    ));
    assert!(!response_archive_requires_cleanup(
        &Ok(FinishProxyRequestResult::Finished {
            cost_micros: 1,
            usage_invalid: false,
        }),
        stored
    ));
    assert!(!response_archive_requires_cleanup(
        &Ok(FinishProxyRequestResult::AlreadyFinished {
            status_code: 200,
            cost_micros: 1,
            error_code: None,
            response_object: stored.to_owned(),
        }),
        stored
    ));
    assert!(response_archive_requires_cleanup(
        &Ok(FinishProxyRequestResult::AlreadyFinished {
            status_code: 200,
            cost_micros: 1,
            error_code: None,
            response_object: "staging/proxy/00000000-0000-0000-0000-000000000000/response/00000000-0000-0000-0000-000000000002/body".to_owned(),
        }),
        stored
    ));
}

#[test]
fn response_id_supports_buffered_and_sse_responses_without_scanning_plain_text() {
    assert_eq!(
        extract_response_id(br#"{"id":"resp-buffered","object":"response"}"#).as_deref(),
        Some("resp-buffered")
    );
    assert_eq!(
        extract_response_id(
            b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-streamed\"}}\n\ndata: [DONE]\n"
        )
        .as_deref(),
        Some("resp-streamed")
    );
    assert_eq!(
        extract_response_id(
            b"data: {\"type\":\"response.output_item.added\",\"id\":\"item-id\"}\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-preferred\"}}\n"
        )
        .as_deref(),
        Some("resp-preferred")
    );
    assert_eq!(
        extract_response_id(
            b"ordinary text data: {\"response\":{\"id\":\"forged\"}}\ndata: [DONE]\n"
        ),
        None
    );
    let mut outside_scan_limit = vec![b'x'; 2 * 1024 * 1024];
    outside_scan_limit
        .extend_from_slice(b"\ndata: {\"response\":{\"id\":\"outside-scan-limit\"}}\n");
    assert_eq!(extract_response_id(&outside_scan_limit), None);
}

#[test]
fn responses_sse_capture_handles_split_crlf_lines_and_multiple_events() {
    let stream = concat!(
        "event: response.created\r\n",
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-split\"}}\r\n",
        "\r\n",
        "data: {\"type\":\"response.output_item.added\",\"id\":\"item-not-response\"}\n\n",
        "event: response.completed\r\n",
        "data: {\"response\":{\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\r\n",
        "\r\n"
    );
    let mut capture = ResponsesSseCapture::default();
    for chunk in stream.as_bytes().chunks(1) {
        capture.push(chunk);
    }
    assert_eq!(
        capture.finish(),
        ResponsesSseOutcome::Completed {
            response_id: Some("resp-split".to_owned())
        }
    );
}

#[test]
fn responses_sse_capture_preserves_early_usage_across_a_large_stream() {
    let mut capture = ResponsesSseCapture::default();
    capture.push(
        b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":60,\"output_tokens\":0}}}\n\n",
    );
    let padding = "x".repeat(1024);
    for _ in 0..2_100 {
        capture.push(
            format!(
                "data: {{\"type\":\"content_block_delta\",\"delta\":{{\"text\":\"{padding}\"}},\"usage\":null}}\n\n"
            )
            .as_bytes(),
        );
    }
    capture.push(
        b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":20}}\n\ndata: [DONE]\n\n",
    );
    let summary = capture.finish_summary();
    assert_eq!(
        summary.outcome,
        ResponsesSseOutcome::Completed { response_id: None }
    );
    assert_eq!(
        summary.usage,
        Some(TokenUsage {
            input_tokens: 60,
            output_tokens: 20,
            ..TokenUsage::default()
        })
    );
    assert!(!summary.usage_invalid);
}

#[test]
fn responses_sse_capture_requires_an_unambiguous_success_terminal() {
    let created =
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-created\"}}\n\n";
    let mut truncated = ResponsesSseCapture::default();
    truncated.push(created);
    assert_eq!(truncated.finish(), ResponsesSseOutcome::Incomplete);

    let mut failed = ResponsesSseCapture::default();
    failed.push(created);
    failed.push(
        b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"provider failure\"}}}\n\ndata: [DONE]\n\n",
    );
    let failed = failed.finish_summary();
    assert_eq!(failed.outcome, ResponsesSseOutcome::Failed);
    assert!(
        !failed.observed_protocol_invalid,
        "a well-formed provider failure has no independently observed protocol violation"
    );
    assert!(
        !failed.protocol_invalid,
        "a well-formed provider failure remains valid request-scoped evidence"
    );

    let mut conflicting = ResponsesSseCapture::default();
    conflicting.push(created);
    conflicting
        .push(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-other\"}}\n\n");
    assert_eq!(conflicting.finish(), ResponsesSseOutcome::Incomplete);
}

#[test]
fn response_id_is_not_observed_after_http_or_transport_failure() {
    let response_id = Some("resp-never-observed".to_owned());
    assert_eq!(
        completed_response_id(
            StatusCode::BAD_GATEWAY,
            true,
            true,
            response_id.clone(),
            &[],
        ),
        None
    );
    assert_eq!(
        completed_response_id(StatusCode::OK, false, true, response_id, &[]),
        None
    );
}

#[test]
fn responses_sse_capture_bounds_and_skips_an_oversized_single_event() {
    let mut capture = ResponsesSseCapture::default();
    capture.push(
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-before-large\"}}\n\n",
    );
    capture.push(b"data: ");
    let oversized_event = vec![b'x'; MAX_RESPONSES_SSE_EVENT_BYTES + 1];
    capture.push(&oversized_event);
    capture.push(b"\n\ndata: {\"type\":\"response.completed\"}\n\n");
    assert_eq!(capture.finish(), ResponsesSseOutcome::Incomplete);

    let mut failed = ResponsesSseCapture::default();
    failed.push(
        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-before-failure\"}}\n\nevent: response.failed\ndata: ",
    );
    failed.push(&oversized_event);
    failed.push(b"\n\ndata: [DONE]\n\n");
    // An oversized event is discarded before its unclosed event metadata can
    // be trusted. It must not recover into a terminal classification.
    assert_eq!(failed.finish(), ResponsesSseOutcome::Incomplete);
}

#[test]
fn subagent_hint_accepts_only_the_restricted_header_or_typed_metadata_marker() {
    let mut headers = HeaderMap::new();
    headers.insert("x-mtc-subagent", "true".parse().unwrap());
    let from_header = conversation_hints(
        Protocol::OpenAiResponses,
        &headers,
        &json!({"metadata": {"parent_turn_id": "parent-header"}}),
    );
    assert!(from_header.subagent);
    assert_eq!(from_header.parent_turn_id.as_deref(), Some("parent-header"));

    let from_body = conversation_hints(
        Protocol::OpenAiResponses,
        &HeaderMap::new(),
        &json!({
            "metadata": {"subagent": true},
            "previous_response_id": "parent-body"
        }),
    );
    assert!(from_body.subagent);
    assert_eq!(from_body.parent_turn_id.as_deref(), Some("parent-body"));

    let mut orphan_headers = HeaderMap::new();
    orphan_headers.insert("x-mtc-subagent", "true".parse().unwrap());
    assert!(
        !conversation_hints(Protocol::OpenAiResponses, &orphan_headers, &json!({})).subagent,
        "an explicit marker without a parent reference must fail closed"
    );

    for (header_value, body) in [
        (Some("1"), json!({"metadata": {"parent_turn_id": "parent"}})),
        (
            Some("TRUE"),
            json!({"metadata": {"parent_turn_id": "parent"}}),
        ),
        (
            Some("yes"),
            json!({"metadata": {"parent_turn_id": "parent"}}),
        ),
        (
            None,
            json!({"subagent": true, "metadata": {"parent_turn_id": "parent"}}),
        ),
        (
            None,
            json!({"metadata": {"subagent": "true", "parent_turn_id": "parent"}}),
        ),
        (
            None,
            json!({
                "metadata": {
                    "originator": "subagent",
                    "client_name": "subagent",
                    "branch_id": "subagent",
                    "parent_turn_id": "parent"
                }
            }),
        ),
    ] {
        let mut headers = HeaderMap::new();
        if let Some(value) = header_value {
            headers.insert("x-mtc-subagent", value.parse().unwrap());
        }
        assert!(
            !conversation_hints(Protocol::OpenAiResponses, &headers, &body).subagent,
            "unsupported marker was accepted: headers={headers:?}, body={body}"
        );
    }
}

#[test]
fn execution_metadata_accepts_bounded_declared_values_and_w3c_trace_context() {
    let mut headers = HeaderMap::new();
    headers.insert("x-codex-session-id", "codex-session-7".parse().unwrap());
    headers.insert("x-mtc-session-name", "release dogfood".parse().unwrap());
    headers.insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    headers.insert("x-mtc-span-id", "7f6e5d4c3b2a1908".parse().unwrap());
    headers.insert("x-mtc-agent-id", "codex-root".parse().unwrap());
    headers.insert(
        "x-mtc-parent-agent-id",
        "release-controller".parse().unwrap(),
    );
    headers.insert("x-mtc-task-kind", "interactive".parse().unwrap());
    headers.insert(
        "x-mtc-session-labels",
        r#"{"workflow":"release","environment":"staging-fixture","token":"must-drop","numeric":7}"#
            .parse()
            .unwrap(),
    );

    let hints = conversation_hints(Protocol::OpenAiResponses, &headers, &json!({}));
    assert_eq!(hints.session_id.as_deref(), Some("codex-session-7"));
    assert_eq!(hints.session_name.as_deref(), Some("release dogfood"));
    assert_eq!(
        hints.trace_id.as_deref(),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(hints.parent_span_id.as_deref(), Some("00f067aa0ba902b7"));
    assert_eq!(hints.span_id.as_deref(), Some("7f6e5d4c3b2a1908"));
    assert_eq!(hints.agent_id.as_deref(), Some("codex-root"));
    assert_eq!(hints.parent_agent_id.as_deref(), Some("release-controller"));
    assert_eq!(hints.task_kind.as_deref(), Some("interactive"));
    assert_eq!(
        hints.labels.get("workflow").map(String::as_str),
        Some("release")
    );
    assert_eq!(
        hints.labels.get("environment").map(String::as_str),
        Some("staging-fixture")
    );
    assert!(!hints.labels.contains_key("token"));
    assert!(!hints.labels.contains_key("numeric"));
}

#[test]
fn execution_metadata_fails_closed_for_invalid_trace_and_secret_like_labels() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-00000000000000000000000000000000-0000000000000000-01"
            .parse()
            .unwrap(),
    );
    headers.insert("x-mtc-span-id", "not-a-w3c-span".parse().unwrap());
    headers.insert("x-mtc-trace-id", "short".parse().unwrap());
    headers.insert(
        "x-mtc-session-labels",
        r#"{"api-key":"no","password_hint":"no","valid.label":"yes"}"#
            .parse()
            .unwrap(),
    );
    let hints = conversation_hints(Protocol::OpenAiResponses, &headers, &json!({}));
    assert!(hints.trace_id.is_none());
    assert!(hints.span_id.is_none());
    assert!(hints.parent_span_id.is_none());
    assert_eq!(hints.labels.len(), 1);
    assert_eq!(
        hints.labels.get("valid.label").map(String::as_str),
        Some("yes")
    );
}
