//! Real router requests through a credential-free Wasm group strategy and the
//! shared health database. All upstream traffic stays on wiremock loopback.
use super::*;
use crate::{
    db::{
        CreateGroupInput, GroupKind, GroupRoutingStrategy, ReplaceGroupMembersInput,
        UpdateGroupRoutingStrategyInput,
    },
    group_routing::tests::routing_component,
    plugin::PluginRuntime,
};
use std::fs;

async fn install_strategy(fixture: &mut ResilientRouteFixture, label: &str) -> (Uuid, i64) {
    let tenant_external_id = format!("resilient-{label}");
    let group = fixture
        .state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external_id.clone(),
                name: "Wasm recovery".into(),
            },
        )
        .await
        .unwrap();
    let group = fixture
        .state
        .db
        .replace_group_members(
            GroupKind::Provider,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: tenant_external_id.clone(),
                member_ids: vec![fixture.accounts[0]],
                expected_updated_at: group.updated_at,
            },
        )
        .await
        .unwrap();
    fixture
        .state
        .db
        .update_group_routing_strategy(
            GroupKind::Provider,
            group.id,
            UpdateGroupRoutingStrategyInput {
                tenant_external_id,
                expected_updated_at: group.updated_at,
                expected_strategy_version: group.strategy_version,
                routing_strategy: Some(GroupRoutingStrategy {
                    plugin_id: "recovery".into(),
                    config: json!({}),
                }),
                routing_priority: 0,
            },
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let row = sqlx::query("SELECT route.id AS route_id, account.credential_generation FROM model_routes route JOIN upstream_accounts account ON account.id = route.upstream_account_id WHERE account.id = $1")
        .bind(fixture.accounts[0].to_string()).fetch_one(&pool).await.unwrap();
    let route_id: String = row.get("route_id");
    let generation: i64 = row.get("credential_generation");
    sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
        .bind(group.tenant_id.to_string()).bind(&route_id).bind(group.id.to_string()).execute(&pool).await.unwrap();
    pool.close().await;
    let directive = json!({
        "tenant_id":group.tenant_id.to_string(), "route_id":route_id,
        "account_id":fixture.accounts[0].to_string(), "generation":generation,
        "allow_transient_probe":true, "cooldown_ms":0,
        "recovery_wait_ms":0, "recheck_ms":100, "stickiness":false
    });
    let root = fixture._directory.path().join("group-plugins");
    let package = root.join("recovery");
    fs::create_dir_all(&package).unwrap();
    fs::write(package.join("plugin.json"), serde_json::to_vec(&json!({
        "id":"recovery", "version":"1.0.0", "wit_version":"0.2.0", "wasm":"plugin.wasm",
        "capabilities":[], "contributions":{"group_routing":{
            "version":"group-routing-v1", "schema":{"type":"object","additionalProperties":false}, "default":{}
        }}
    })).unwrap()).unwrap();
    // The same plan tries an immediate transient probe in all tests. Hard
    // quota must reject this output and preserve native closed admission.
    fs::write(package.join("plugin.wasm"), routing_component(&directive)).unwrap();
    fixture.state.plugins = PluginRuntime::load(root.to_str(), fixture.state.db.clone()).unwrap();
    (group.tenant_id, generation)
}

#[tokio::test]
async fn installed_hook_without_group_configuration_retains_native_candidates() {
    let upstream = MockServer::start().await;
    let label = "group-native-fast-path";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    assert!(fixture.state.plugins.has_group_routing_hooks());
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE provider_groups SET routing_strategy = NULL WHERE tenant_id = $1")
        .bind(tenant.to_string())
        .execute(&pool)
        .await
        .unwrap();
    // Use a real authorized candidate: the single batch must return no policy
    // for its native group, without invoking the installed hook.
    let route_id: String = sqlx::query_scalar(
        "SELECT id FROM model_routes WHERE tenant_id = $1 AND upstream_account_id = $2",
    )
    .bind(tenant.to_string())
    .bind(fixture.accounts[0].to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut candidates = vec![crate::provider::AuthorizedUpstreamCandidate {
        route_id: Uuid::parse_str(&route_id).unwrap(),
        account_id: fixture.accounts[0],
        driver: "openai".into(),
        upstream_model: "fixture-model".into(),
        transport_revision: 1,
        credential_generation: generation,
    }];
    let before = candidates.clone();
    crate::group_routing::prepare(
        &mut fixture.state,
        tenant,
        Uuid::nil(),
        Uuid::now_v7(),
        tokio::time::Instant::now() + Duration::from_secs(1),
        &mut candidates,
        None,
    )
    .await
    .unwrap();
    assert_eq!(before, candidates);
    assert!(fixture.state.group_routing.is_none());
    let metrics = fixture.state.metrics.render(&Default::default());
    assert!(metrics.contains("phase=\"group_routing_plan\",outcome=\"returned\"} 0"));
    pool.close().await;
}

#[derive(Debug, Default, PartialEq, Eq)]
struct HealthSnapshot {
    consecutive_failures: i64,
    cooldown_until: i64,
    probe_lease_until: i64,
    last_failure_kind: String,
    updated_at: i64,
}

#[tokio::test]
async fn broken_group_configuration_continues_to_the_upstream() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    let label = "group-broken-config-pass-through";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE provider_groups SET routing_strategy = $1 WHERE tenant_id = $2")
        .bind("{\"plugin_id\":42,\"config\":{}}")
        .bind(tenant.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let route_id: String = sqlx::query_scalar(
        "SELECT id FROM model_routes WHERE tenant_id = $1 AND upstream_account_id = $2",
    )
    .bind(tenant.to_string())
    .bind(fixture.accounts[0].to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut candidates = vec![crate::provider::AuthorizedUpstreamCandidate {
        route_id: Uuid::parse_str(&route_id).unwrap(),
        account_id: fixture.accounts[0],
        driver: "openai".into(),
        upstream_model: "fixture-model".into(),
        transport_revision: 1,
        credential_generation: generation,
    }];
    let before = candidates.clone();
    crate::group_routing::prepare(
        &mut fixture.state,
        tenant,
        Uuid::nil(),
        Uuid::now_v7(),
        tokio::time::Instant::now() + Duration::from_secs(1),
        &mut candidates,
        None,
    )
    .await
    .unwrap();
    assert_eq!(candidates, before);
    assert!(fixture.state.group_routing.is_none());
    let response = send_resilient_chat(&fixture, None, false).await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    pool.close().await;
}

pub(super) async fn assert_order_only_snapshot(
    state: &AppState,
    tenant_id: Uuid,
    selected: &crate::provider::AuthorizedUpstreamCandidate,
) {
    use crate::group_routing::durable::{capture, restore_selected};

    let durable = capture(state).unwrap().unwrap();
    assert_eq!(durable["policies"], json!([]));
    let restored = restore_selected(
        state,
        Some(&durable),
        tenant_id,
        Some(selected.route_id),
        selected.account_id,
        Uuid::now_v7(),
    )
    .await
    .unwrap();
    assert_eq!(capture(&restored).unwrap().unwrap()["policies"], json!([]));
}

#[tokio::test]
#[ignore = "requires MTC_PREFERRED_ACCOUNT_PACKAGE supplied to CI"]
async fn preferred_account_real_gateway_uses_order_without_overriding_native_health() {
    let native = MockServer::start().await;
    let preferred = MockServer::start().await;
    for upstream in [&native, &preferred] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(successful_chat_response())
            .expect(1)
            .mount(upstream)
            .await;
    }
    let label = "preferred-account-native-health";
    let mut fixture =
        resilient_route_fixture(label, &[(native.uri(), 100), (preferred.uri(), 0)]).await;
    let tenant_external_id = format!("resilient-{label}");
    let group = fixture
        .state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external_id.clone(),
                name: "Preferred account".into(),
            },
        )
        .await
        .unwrap();
    let group = fixture
        .state
        .db
        .replace_group_members(
            GroupKind::Provider,
            group.id,
            ReplaceGroupMembersInput {
                tenant_external_id: tenant_external_id.clone(),
                member_ids: fixture.accounts.clone(),
                expected_updated_at: group.updated_at,
            },
        )
        .await
        .unwrap();
    fixture
        .state
        .db
        .update_group_routing_strategy(
            GroupKind::Provider,
            group.id,
            UpdateGroupRoutingStrategyInput {
                tenant_external_id,
                expected_updated_at: group.updated_at,
                expected_strategy_version: group.strategy_version,
                routing_strategy: Some(GroupRoutingStrategy {
                    plugin_id: "mtc-preferred-account".into(),
                    config: json!({"preferred_account_ids":[fixture.accounts[1].to_string()]}),
                }),
                routing_priority: 0,
            },
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let rows = sqlx::query("SELECT route.id, route.upstream_account_id, account.credential_generation FROM model_routes route JOIN upstream_accounts account ON account.id = route.upstream_account_id WHERE route.tenant_id = $1 ORDER BY route.id")
        .bind(group.tenant_id.to_string()).fetch_all(&pool).await.unwrap();
    let mut candidates = Vec::new();
    let mut preferred_generation = 0;
    for row in rows {
        let route: String = row.get("id");
        let account: String = row.get("upstream_account_id");
        let generation: i64 = row.get("credential_generation");
        sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
            .bind(group.tenant_id.to_string()).bind(&route).bind(group.id.to_string()).execute(&pool).await.unwrap();
        let account_id = Uuid::parse_str(&account).unwrap();
        if account_id == fixture.accounts[1] {
            preferred_generation = generation;
        }
        candidates.push(crate::provider::AuthorizedUpstreamCandidate {
            route_id: Uuid::parse_str(&route).unwrap(),
            account_id,
            driver: "openai".into(),
            upstream_model: "fixture-model".into(),
            transport_revision: 1,
            credential_generation: generation,
        });
    }
    pool.close().await;
    let source = std::path::PathBuf::from(
        std::env::var("MTC_PREFERRED_ACCOUNT_PACKAGE").expect("real guest package required"),
    );
    let root = fixture._directory.path().join("preferred-plugins");
    let package = root.join("mtc-preferred-account");
    fs::create_dir_all(&package).unwrap();
    for name in ["plugin.json", "plugin.wasm"] {
        fs::copy(source.join(name), package.join(name)).unwrap();
    }
    fixture.state.plugins = PluginRuntime::load(root.to_str(), fixture.state.db.clone()).unwrap();
    crate::group_routing::prepare(
        &mut fixture.state,
        group.tenant_id,
        Uuid::from_u128(7),
        Uuid::now_v7(),
        tokio::time::Instant::now() + Duration::from_secs(5),
        &mut candidates,
        None,
    )
    .await
    .unwrap();
    assert_eq!(candidates[0].account_id, fixture.accounts[1]);
    assert_order_only_snapshot(&fixture.state, group.tenant_id, &candidates[0]).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        preferred.received_requests().await.unwrap().len(),
        1,
        "native weighted/rendezvous selection must not overwrite the guest order"
    );
    assert!(native.received_requests().await.unwrap().is_empty());
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[1],
            preferred_generation,
            UpstreamFailureKind::RateLimitedUntil {
                until: unix_millis() + 60_000,
                exhausted: true,
            },
        )
        .await
        .unwrap();
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        preferred.received_requests().await.unwrap().len(),
        1,
        "known exhausted preferred account must not be contacted"
    );
    assert_eq!(native.received_requests().await.unwrap().len(), 1);
}

async fn health(fixture: &ResilientRouteFixture, tenant: Uuid, generation: i64) -> HealthSnapshot {
    use sqlx::Row;

    let Some(row) = fixture
        .state
        .db
        .account_health_row_for_test(fixture.accounts[0])
        .await
    else {
        return HealthSnapshot::default();
    };
    assert_eq!(row.get::<String, _>("tenant_id"), tenant.to_string());
    assert_eq!(row.get::<i64, _>("credential_generation"), generation);
    HealthSnapshot {
        consecutive_failures: row.get("consecutive_failures"),
        cooldown_until: row.get("cooldown_until"),
        probe_lease_until: row.get("probe_lease_until"),
        last_failure_kind: row.get("last_failure_kind"),
        updated_at: row.get("updated_at"),
    }
}

#[tokio::test]
async fn gateway_wasm_plan_and_customer_success_preserve_account_health() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(successful_chat_response())
        .expect(1)
        .mount(&upstream)
        .await;
    let label = "group-transient-recovery";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::Unavailable,
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    assert!(before.cooldown_until > unix_millis());
    assert_eq!(before.last_failure_kind, "unavailable");
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    responses_transport::wait_for_key_settlement(&fixture.state, fixture.key_id).await;
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(health(&fixture, tenant, generation).await, before);
    let metrics = fixture.state.metrics.render(&Default::default());
    assert!(metrics.contains("phase=\"group_routing_plan\",outcome=\"returned\"} 1"));
    assert!(metrics.contains("phase=\"group_routing_observe\",outcome=\"returned\"} 0"));
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let status: i64 = sqlx::query_scalar("SELECT status_code FROM request_records WHERE key_id = $1 ORDER BY created_at DESC LIMIT 1")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(status, 200);
    pool.close().await;
}

#[tokio::test]
async fn gateway_same_wasm_probe_cannot_resurrect_hard_quota() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(successful_chat_response())
        .expect(0)
        .mount(&upstream)
        .await;
    let label = "group-hard-quota";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    let until = unix_millis() + 60_000;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::RateLimitedUntil {
                until,
                exhausted: true,
            },
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);
    assert_eq!(before.last_failure_kind, "quota_exhausted");
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

#[tokio::test]
async fn gateway_wasm_preserves_account_health_without_replaying_503() {
    let upstream = MockServer::start().await;
    let standby = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(503)
                .set_body_json(json!({"error":{"message":"mock unavailable"}})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let label = "group-observe-failure";
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices":[{"message":{"role":"assistant","content":"must not replay"}}],
            "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}
        })))
        .expect(0)
        .mount(&standby)
        .await;
    let mut fixture =
        resilient_route_fixture(label, &[(upstream.uri(), 100), (standby.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::Unavailable,
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert!(!response.status().is_success());
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        upstream.received_requests().await.unwrap().len(),
        1,
        "503 must never replay"
    );
    assert!(
        standby.received_requests().await.unwrap().is_empty(),
        "a confirmed POST response must not replay on the remaining authorized candidate"
    );
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

async fn install_component_provider(fixture: &mut ResilientRouteFixture) {
    install_component_provider_with_limit(fixture, None).await;
}

async fn install_component_provider_with_limit(
    fixture: &mut ResilientRouteFixture,
    maximum: Option<usize>,
) {
    // Reuse the audited real buffered provider component, disabling only its
    // unrelated traffic rewrite and allowing this credential-free mock account.
    let root = fixture._directory.path().join("group-plugins");
    let package = root.join("example-provider");
    fs::create_dir_all(&package).unwrap();
    let mut manifest: Value = serde_json::from_str(include_str!(
        "../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.json"
    ))
    .unwrap();
    manifest["contributions"]["traffic_policy"] = json!(false);
    manifest["contributions"]["request_rewrite"] = json!(false);
    if let Some(maximum) = maximum {
        manifest["contributions"]["providers"][0]["component_adapter"]["max_response_bytes"] =
            json!(maximum);
    }
    manifest["contributions"]["providers"][0]["credential_schema"] = json!({
        "type":"object", "additionalProperties":false,
        "required":["type"], "properties":{"type":{"const":"none"}}
    });
    manifest["contributions"]["providers"][0]
        .as_object_mut()
        .unwrap()
        .remove("oauth_adapter");
    fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    fs::write(
        package.join("plugin.wasm"),
        include_bytes!("../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.wasm"),
    )
    .unwrap();
    fixture.state.plugins = PluginRuntime::load(root.to_str(), fixture.state.db.clone()).unwrap();
    fixture
        .state
        .providers
        .extend(fixture.state.plugins.provider_types())
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver = 'example-oauth-http' WHERE id = $1")
        .bind(fixture.accounts[0].to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
async fn gateway_component_unfunded_first_resize_releases_the_original_hold_without_dispatch() {
    let upstream = MockServer::start().await;
    let mut fixture = resilient_route_fixture("hold", &[(upstream.uri(), 0)]).await;
    install_component_provider(&mut fixture).await;

    // The fixture charges one micro per token. Its upstream model is shorter
    // than the public name, so only the component's prepared body needs more.
    let max_tokens = 1_i64;
    let body =
        serde_json::to_vec(&json!({"model": fixture.model, "max_tokens": max_tokens})).unwrap();
    let prepared_len = crate::gateway_body::memory::json_encoded_length(
        &json!({"prompt":"from-component","model":"vendor-model"}),
    )
    .unwrap();
    assert!(body.len() < prepared_len);
    let balance = body.len() as i64 + max_tokens;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query(
        "UPDATE credit_accounts SET available_micros = $1
         WHERE id = (SELECT account_id FROM key_records WHERE id = $2)",
    )
    .bind(balance)
    .bind(fixture.key_id.to_string())
    .execute(&pool)
    .await
    .unwrap();

    let request = Request::post("/v1/chat/completions")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .body(Body::from(body))
        .unwrap();
    let prepares = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let response = crate::api::traffic::with_test_component_prepare_counter(
        prepares.clone(),
        send_proxy_test_request(fixture.state.clone(), request),
    )
    .await;
    assert_eq!(prepares.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let request_id = response.headers()[REQUEST_ID_HEADER]
        .to_str()
        .unwrap()
        .to_owned();
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "insufficient_quota");
    assert_eq!(body["error"]["reason"], "balance_exhausted");
    assert_eq!(body["error"]["retryable"], false);

    responses_transport::wait_for_key_settlement(&fixture.state, fixture.key_id).await;
    assert!(upstream.received_requests().await.unwrap().is_empty());
    let row = sqlx::query(
        "SELECT q.status_code, q.error_code, q.usage_basis, r.status, r.reserved_micros, r.actual_micros,
                a.available_micros, a.reserved_micros AS account_hold, k.reserved_micros AS key_hold,
                (SELECT COUNT(*) FROM pending_proxy_settlements WHERE request_id = q.id) AS claims,
                (SELECT COUNT(*) FROM ledger_entries WHERE source = r.id) AS ledgers
         FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id
         JOIN credit_accounts a ON a.id = r.account_id JOIN key_budget_state k ON k.key_id = r.key_id
         WHERE q.id = $1 AND q.completed_at IS NOT NULL",
    )
    .bind(request_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<i64, _>("status_code"), 429);
    assert_eq!(row.get::<String, _>("error_code"), "insufficient_quota");
    assert_eq!(row.get::<String, _>("usage_basis"), "not_observed");
    assert_eq!(row.get::<String, _>("status"), "settled");
    assert_eq!(row.get::<i64, _>("reserved_micros"), balance);
    assert_eq!(row.get::<i64, _>("available_micros"), balance);
    assert_eq!(row.get::<i64, _>("ledgers"), 1);
    for field in ["claims", "actual_micros", "account_hold", "key_hold"] {
        assert_eq!(row.get::<i64, _>(field), 0, "{field}");
    }
    pool.close().await;
}

#[tokio::test]
async fn gateway_component_small_normalized_response_fits_without_route_maximum_prepaid() {
    for occupied_mib in [128, 240] {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/vendor/infer"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"vendor_answer":"small"})),
            )
            .expect(1)
            .mount(&upstream)
            .await;
        let mut fixture =
            resilient_route_fixture("component-actual-memory", &[(upstream.uri(), 0)]).await;
        assert_eq!(
            fixture.state.config.proxy_memory_budget_bytes,
            256 * 1024 * 1024
        );
        install_component_provider_with_limit(
            &mut fixture,
            Some(crate::plugin::MAX_COMPONENT_PROVIDER_BODY),
        )
        .await;
        assert_eq!(
            fixture
                .state
                .providers
                .get("example-oauth-http")
                .unwrap()
                .component_adapter
                .as_ref()
                .unwrap()
                .max_response_bytes,
            4 * 1024 * 1024
        );
        let occupied = fixture.state.proxy_memory_budget.reservation();
        assert!(occupied.try_grow(occupied_mib * 1024 * 1024, 1));
        let response = send_resilient_chat(&fixture, None, false).await;
        let status = response.status();
        let delivered = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "occupied_mib={occupied_mib}, response={}",
            String::from_utf8_lossy(&delivered)
        );
        let body: Value = serde_json::from_slice(&delivered).unwrap();
        assert_eq!(
            body["choices"][0]["message"]["content"],
            "normalized by component"
        );
        assert_eq!(body["usage"]["prompt_tokens"], 7);
        assert_eq!(body["usage"]["completion_tokens"], 3);
        assert!(fixture.state.proxy_memory_budget.snapshot().0 < (occupied_mib + 2) * 1024 * 1024);
        upstream.verify().await;
    }
}

#[tokio::test]
async fn gateway_group_component_invalid_wire_response_preserves_health_without_replay() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/vendor/infer"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-encoding", "unsupported-test-encoding")
                .set_body_json(json!({"vendor_answer":"not-decodable"})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let label = "group-component-invalid-wire";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    install_component_provider(&mut fixture).await;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::Unavailable,
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

#[tokio::test]
async fn gateway_component_hard_quota_survives_invalid_strategy_native_fallback() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"vendor_answer":"must-not-send"})),
        )
        .expect(0)
        .mount(&upstream)
        .await;
    let label = "group-component-hard-fallback";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    install_component_provider(&mut fixture).await;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::RateLimitedUntil {
                until: unix_millis() + 60_000,
                exhausted: true,
            },
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    // The candidate snapshot excludes hard quota before a strategy or
    // component hook can authorize an outbound request.
    let response = send_resilient_chat(&fixture, None, false).await;
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);
    assert_eq!(before.last_failure_kind, "quota_exhausted");
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

#[tokio::test]
async fn gateway_component_without_configured_strategy_dispatches_healthy_account() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/vendor/infer"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"vendor_answer":"legacy-result"})),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let label = "component-no-strategy-legacy";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    install_component_provider(&mut fixture).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE provider_groups SET routing_strategy = NULL WHERE tenant_id = $1")
        .bind(tenant.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let before = health(&fixture, tenant, generation).await;
    // An installed plugin alone is not an opted-in group strategy. The native
    // core health gate admits a healthy component without scheduling hooks.
    let response = send_resilient_chat(&fixture, None, false).await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "normalized by component"
    );
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    fixture.state.routing_persistence.drain_for_test().await;
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

#[tokio::test]
async fn gateway_component_without_configured_strategy_still_blocks_hard_quota() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"vendor_answer":"must-not-send"})),
        )
        .expect(0)
        .mount(&upstream)
        .await;
    let label = "component-no-strategy-hard-quota";
    let mut fixture = resilient_route_fixture(label, &[(upstream.uri(), 0)]).await;
    let (tenant, generation) = install_strategy(&mut fixture, label).await;
    install_component_provider(&mut fixture).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE provider_groups SET routing_strategy = NULL WHERE tenant_id = $1")
        .bind(tenant.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    fixture
        .state
        .db
        .seed_upstream_account_health(
            fixture.accounts[0],
            generation,
            UpstreamFailureKind::RateLimitedUntil {
                until: unix_millis() + 60_000,
                exhausted: true,
            },
        )
        .await
        .unwrap();
    let before = health(&fixture, tenant, generation).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);
    assert_eq!(before.last_failure_kind, "quota_exhausted");
    assert_eq!(health(&fixture, tenant, generation).await, before);
}

#[tokio::test]
async fn stale_refresh_enters_group_policy_with_current_snapshot_and_one_budget() {
    let upstream = MockServer::start().await;
    let label = "group-stale-refresh";
    let mut fixture =
        resilient_route_fixture(label, &[(upstream.uri(), 0), (upstream.uri(), 10)]).await;
    let (tenant, _) = install_strategy(&mut fixture, label).await;
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let request_id = Uuid::now_v7();
    let selection = RouteSelectionOptions {
        request_endpoint: None,
        upstream_account_hint: None,
        avoid_route_account: None,
        selection_seed: request_id,
    };
    let candidates = fixture
        .state
        .db
        .list_authorized_upstream_candidates_with_hint(
            key.key_id,
            tenant,
            &fixture.model,
            Protocol::OpenAiChat.name(),
            selection,
        )
        .await
        .unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(
        crate::group_routing::candidate_snapshot_if_enabled(&fixture.state, &candidates).is_some()
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET updated_at = updated_at + 1 WHERE id = $1")
        .bind(fixture.accounts[0].to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE upstream_accounts SET status = 'disabled' WHERE id = $1")
        .bind(fixture.accounts[1].to_string())
        .execute(&pool)
        .await
        .unwrap();
    let request = std::sync::Arc::new(
        json!({"model": fixture.model, "messages":[{"role":"user","content":"group snapshot contract"}], "stream":false}),
    );
    let mut used = false;
    let mut plan = prepare_authorized_proxy_routes(AuthorizedProxyRoutesInput {
        request: ProxyRequestContext {
            state: &fixture.state,
            key: &key,
            model: &fixture.model,
            protocol: Protocol::OpenAiChat,
            request_id,
            request_json: &request,
            request_memory: None,
            codex_multi_agent_v2_request: false,
        },
        original_body_length: 100,
        candidates,
        selection,
        snapshot_refresh_used: &mut used,
    })
    .await
    .unwrap();
    assert!(used);
    let mut current = plan.refreshed_candidates.take().unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].account_id, fixture.accounts[0]);
    drop(plan);
    crate::group_routing::prepare(
        &mut fixture.state,
        tenant,
        request_id,
        request_id,
        tokio::time::Instant::now() + Duration::from_secs(2),
        &mut current,
        None,
    )
    .await
    .unwrap();
    assert!(
        fixture.state.group_routing.is_some(),
        "real installed group hook must execute"
    );
    let group_plan = prepare_authorized_proxy_routes(AuthorizedProxyRoutesInput {
        request: ProxyRequestContext {
            state: &fixture.state,
            key: &key,
            model: &fixture.model,
            protocol: Protocol::OpenAiChat,
            request_id,
            request_json: &request,
            request_memory: None,
            codex_multi_agent_v2_request: false,
        },
        original_body_length: 100,
        candidates: current.clone(),
        selection,
        snapshot_refresh_used: &mut used,
    })
    .await
    .unwrap();
    assert_eq!(group_plan.primary.route.account_id, fixture.accounts[0]);
    sqlx::query("UPDATE upstream_accounts SET updated_at = updated_at + 1 WHERE id = $1")
        .bind(fixture.accounts[0].to_string())
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        prepare_authorized_proxy_routes(AuthorizedProxyRoutesInput {
            request: ProxyRequestContext {
                state: &fixture.state,
                key: &key,
                model: &fixture.model,
                protocol: Protocol::OpenAiChat,
                request_id,
                request_json: &request,
                request_memory: None,
                codex_multi_agent_v2_request: false
            },
            original_body_length: 100,
            candidates: current,
            selection,
            snapshot_refresh_used: &mut used,
        })
        .await
        .is_err()
    );
    assert!(upstream.received_requests().await.unwrap().is_empty());
    pool.close().await;
}
