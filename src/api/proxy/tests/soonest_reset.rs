//! Real prebuilt guest, persisted read-only quota evidence and mock-only upstreams.
use super::*;
use crate::{
    db::{
        CreateGroupInput, GroupKind, GroupRoutingStrategy, ReplaceGroupMembersInput,
        UpdateGroupRoutingStrategyInput, allocation::AllocationOutcome,
    },
    plugin::PluginRuntime,
};
use std::fs;

#[tokio::test]
async fn native_routes_defer_only_current_account_wide_exhaustion() {
    let fixture = resilient_route_fixture(
        "account-total",
        &[
            ("http://127.0.0.1:18080".into(), 0),
            ("http://127.0.0.1:18081".into(), 10),
        ],
    )
    .await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let account = fixture.accounts[0];
    let row = sqlx::query("SELECT tenant_id,credential_generation,updated_at,driver FROM upstream_accounts WHERE id=$1")
        .bind(account.to_string()).fetch_one(&pool).await.unwrap();
    let tenant = Uuid::parse_str(&row.get::<String, _>("tenant_id")).unwrap();
    let revision = row.get::<i64, _>("updated_at");
    let generation = row.get::<i64, _>("credential_generation");
    let now = unix_millis();
    for (id, delta, reset_at, expected) in [
        ("total:account:summary", 0, now + 60_000, 1),
        ("calendar_month:account:limit-0", 0, now + 60_000, 1),
        ("total:limit-0", 0, now + 60_000, 0),
        ("total:account:summary", 1, now + 60_000, 0),
        ("total:account:summary", 0, now, 0),
    ] {
        let observation = json!({
            "account_id":account, "generation":generation + delta, "config_revision":revision,
            "provider":row.get::<String,_>("driver"), "observed_at":now, "valid_until":now+60_000,
            "windows":[{"id":id,"period_seconds":null,"reset_at":reset_at,
                "reset_is_estimated":false,"remaining_fraction":null,"exhausted":true}]
        });
        sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,observation_json,valid_until,observed_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(upstream_account_id) DO UPDATE SET observation_json=excluded.observation_json")
            .bind(account.to_string()).bind(tenant.to_string()).bind(generation).bind(revision)
            .bind(observation.to_string()).bind(now+60_000).bind(now).execute(&pool).await.unwrap();
        let candidates = fixture
            .state
            .db
            .list_authorized_upstream_candidates_with_hint(
                fixture.key_id,
                tenant,
                &fixture.model,
                "openai",
                crate::db::RouteSelectionOptions {
                    request_endpoint: None,
                    upstream_account_hint: Some(account),
                    avoid_route_account: None,
                    selection_seed: Uuid::nil(),
                },
            )
            .await
            .unwrap();
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].account_id, fixture.accounts[expected], "{id}");
    }
    pool.close().await;
}

fn quota_plugin(fixture: &ResilientRouteFixture) -> PluginRuntime {
    let source = std::path::PathBuf::from(
        std::env::var("MTC_SOONEST_RESET_PACKAGE").expect("real guest package required"),
    );
    let root = fixture._directory.path().join("preferred-plugins");
    let package = root.join("mtc-soonest-reset");
    fs::create_dir_all(&package).unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(source.join("plugin.json")).unwrap()).unwrap();
    let mut files = vec!["plugin.json", "plugin.wasm"];
    for ui in manifest["contributions"]["operator_ui"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if let Some(entry) = ui["module_entry"].as_str() {
            files.push(entry);
        }
    }
    for name in files {
        fs::create_dir_all(package.join(name).parent().unwrap()).unwrap();
        fs::copy(source.join(name), package.join(name)).unwrap();
    }
    PluginRuntime::load(root.to_str(), fixture.state.db.clone()).unwrap()
}

#[tokio::test]
#[ignore = "requires MTC_SOONEST_RESET_PACKAGE supplied to CI"]
async fn soonest_reset_real_gateway_uses_shared_evidence_and_preserves_native_health() {
    let native = MockServer::start().await;
    let preferred = MockServer::start().await;
    for upstream in [&native, &preferred] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(successful_chat_response())
            .expect(2)
            .mount(upstream)
            .await;
    }
    let label = "soonest-reset-native-health";
    // Native route priority is ascending: the plugin must override this
    // deliberate baseline only while complete fresh evidence is available.
    let mut fixture =
        resilient_route_fixture(label, &[(native.uri(), 0), (preferred.uri(), 100)]).await;
    let tenant_external_id = format!("resilient-{label}");
    let group = fixture
        .state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external_id.clone(),
                name: "Soonest reset".into(),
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
                    plugin_id: "mtc-soonest-reset".into(),
                    config: json!({"target_provider":"http-json","target_window_id":"summary"}),
                }),
                routing_priority: 0,
            },
        )
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let rows = sqlx::query("SELECT route.id, route.upstream_account_id, account.credential_generation, account.updated_at, account.driver FROM model_routes route JOIN upstream_accounts account ON account.id = route.upstream_account_id WHERE route.tenant_id = $1 ORDER BY route.id")
        .bind(group.tenant_id.to_string()).fetch_all(&pool).await.unwrap();
    let mut preferred_generation = 0;
    for row in rows {
        let route: String = row.get("id");
        let account: String = row.get("upstream_account_id");
        let generation: i64 = row.get("credential_generation");
        let revision: i64 = row.get("updated_at");
        let driver: String = row.get("driver");
        sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
            .bind(group.tenant_id.to_string()).bind(&route).bind(group.id.to_string()).execute(&pool).await.unwrap();
        let account_id = Uuid::parse_str(&account).unwrap();
        if account_id == fixture.accounts[1] {
            preferred_generation = generation;
        }
        // Fixture-only persisted observation: no supplier calls or producer tricks.
        let now = unix_millis();
        let observation = json!({
            "account_id": account_id, "generation": generation, "config_revision": revision,
            "provider": driver, "observed_at": now, "valid_until": now + 300_000,
            "windows": [{"id":"summary","period_seconds":604800,
                "reset_at":now + if account_id == fixture.accounts[1] {600_000} else {1_200_000},
                "reset_is_estimated":false,"remaining_fraction":0.5,"exhausted":false}]
        });
        sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,observation_json,valid_until) VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(&account).bind(group.tenant_id.to_string()).bind(generation).bind(revision)
            .bind(observation.to_string()).bind(now + 300_000).execute(&pool).await.unwrap();
    }
    pool.close().await;
    let mut candidates = fixture
        .state
        .db
        .list_authorized_upstream_candidates_with_hint(
            fixture.key_id,
            group.tenant_id,
            &fixture.model,
            "openai",
            crate::db::RouteSelectionOptions {
                request_endpoint: None,
                upstream_account_hint: None,
                avoid_route_account: None,
                selection_seed: Uuid::from_u128(7),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        candidates[0].account_id, fixture.accounts[0],
        "the real native resolver must prefer the lower-priority-number route before quota ordering"
    );
    fixture.state.plugins = quota_plugin(&fixture);
    // The first real guest invocation builds the snapshot for the durable
    // round trip. Give only this cold setup the full request budget; the
    // deadline matrix and real ingress below still use the original config.
    let mut setup = fixture.state.clone();
    std::sync::Arc::make_mut(&mut setup.config).group_routing_preparation_timeout_millis = 5000;
    let started = tokio::time::Instant::now();
    crate::group_routing::prepare(
        &mut setup,
        group.tenant_id,
        Uuid::from_u128(7),
        Uuid::now_v7(),
        started + Duration::from_secs(5),
        &mut candidates,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        candidates[0].account_id,
        fixture.accounts[1],
        "cold guest setup elapsed={:?}, snapshot={}",
        started.elapsed(),
        setup.group_routing.is_some()
    );
    fixture.state.group_routing = setup.group_routing;
    let snapshot = fixture.state.group_routing.as_ref().unwrap();
    for candidate in &candidates {
        assert!(
            snapshot
                .policy(
                    candidate.route_id,
                    candidate.account_id,
                    candidate.credential_generation
                )
                .is_none(),
            "order-only must never install recovery overrides"
        );
    }
    let durable = crate::group_routing::durable::capture(&fixture.state)
        .unwrap()
        .unwrap();
    assert!(durable["policies"].as_array().unwrap().is_empty());
    let restored = crate::group_routing::durable::restore_selected(
        &fixture.state,
        Some(&durable),
        group.tenant_id,
        Some(candidates[0].route_id),
        candidates[0].account_id,
        Uuid::now_v7(),
    )
    .await
    .unwrap();
    assert!(
        restored
            .group_routing
            .as_ref()
            .unwrap()
            .policy(
                candidates[0].route_id,
                candidates[0].account_id,
                preferred_generation
            )
            .is_none()
    );
    // Exercise the real shared quota read and guest order after a controlled wait.
    // The established healthy account must survive past the former 25ms cut,
    // while a wait exceeding the single request budget retains native order.
    let saved_snapshot = fixture.state.group_routing.clone();
    let session = Uuid::now_v7();
    assert_eq!(
        fixture
            .state
            .db
            .allocation_reserve(
                group.tenant_id,
                None,
                Uuid::now_v7(),
                Some(session),
                (
                    &fixture.accounts[1].to_string(),
                    preferred_generation as u64
                ),
                unix_millis(),
            )
            .await
            .unwrap(),
        AllocationOutcome::Committed
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let financial_before = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries) AS ledgers,(SELECT COUNT(*) FROM usage_reservations) AS reservations")
        .fetch_one(&pool).await.unwrap();
    let ledgers_before: i64 = financial_before.get("ledgers");
    let reservations_before: i64 = financial_before.get("reservations");
    let default_timeout = fixture
        .state
        .config
        .group_routing_preparation_timeout_millis;
    assert_eq!(default_timeout, 250);
    for (timeout_ms, request_ms, delay_ms, completes) in [
        (default_timeout, 5000_u64, 50, true),
        (default_timeout, 5000, 1000, false),
        (1500, 5000, 350, true),
        (75, 5000, 1000, false),
        (1500, 100, 1000, false),
        (0, 5000, 1000, false),
    ] {
        let mut state = fixture.state.clone();
        std::sync::Arc::make_mut(&mut state.config).group_routing_preparation_timeout_millis =
            timeout_ms;
        if timeout_ms == 1500 || timeout_ms == 0 {
            std::sync::Arc::make_mut(&mut state.config).group_routing_preparation_timeout_millis =
                default_timeout;
            state.runtime_settings =
                std::sync::Arc::new(crate::runtime_settings::RuntimeSettings::default());
            state
                .runtime_settings
                .publish(crate::runtime_settings::Document {
                    revision: 1,
                    settings: [(
                        "group_routing_preparation_timeout_millis".into(),
                        u64::from(timeout_ms),
                    )]
                    .into(),
                });
        }
        let delay = Duration::from_millis(delay_ms);
        let budget = Duration::from_millis(request_ms.min(u64::from(timeout_ms)));
        let request = Uuid::now_v7();
        let mut current = candidates.clone();
        current.sort_by_key(|candidate| candidate.account_id != fixture.accounts[0]);
        let native_order = current.clone();
        let started = tokio::time::Instant::now();
        // All three independent reads must start before any can finish.
        // Serializing one would hit the deadline and leave native order.
        crate::group_routing::SNAPSHOT_READ_BARRIER
            .scope(
                std::sync::Arc::new(tokio::sync::Barrier::new(3)),
                crate::group_routing::QUOTA_SNAPSHOT_READ_WAIT_FOR_TEST.scope(
                    delay,
                    crate::group_routing::prepare(
                        &mut state,
                        group.tenant_id,
                        session,
                        request,
                        started + Duration::from_millis(request_ms),
                        &mut current,
                        None,
                    ),
                ),
            )
            .await
            .unwrap();
        let elapsed = started.elapsed();
        if completes {
            assert!(
                elapsed >= delay,
                "the known quota snapshot wait must actually elapse"
            );
            assert_eq!(current[0].account_id, fixture.accounts[1]);
        } else {
            assert!(elapsed >= budget);
            assert!(elapsed < delay, "preparation must respect both deadlines");
            assert_eq!(current, native_order);
        }
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM group_allocation_reservations WHERE tenant_id=$1 AND request_id=$2")
            .bind(group.tenant_id.to_string()).bind(request.to_string()).fetch_one(&pool).await.unwrap();
        if completes {
            assert!(
                count <= 1,
                "best-effort session counting must not duplicate"
            );
        } else {
            assert_eq!(count, 0, "expired allocation work must not reserve");
        }
        let charges: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records WHERE id=$1")
            .bind(request.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            charges, 0,
            "preparation must not dispatch a business request"
        );
    }
    // A request without a session needs no new binding. Hold the writer
    // through preparation so a blocking reservation would lose the guest order.
    let writer = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let request = Uuid::now_v7();
    let mut current = candidates.clone();
    current.sort_by_key(|candidate| candidate.account_id != fixture.accounts[0]);
    crate::group_routing::prepare(
        &mut fixture.state,
        group.tenant_id,
        request,
        request,
        tokio::time::Instant::now() + Duration::from_secs(5),
        &mut current,
        None,
    )
    .await
    .unwrap();
    writer.rollback().await.unwrap();
    assert_eq!(current[0].account_id, fixture.accounts[1]);
    let reserved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM group_allocation_reservations WHERE tenant_id=$1 AND request_id=$2",
    )
    .bind(group.tenant_id.to_string())
    .bind(request.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(reserved, 0);
    let financial_after = sqlx::query("SELECT (SELECT COUNT(*) FROM ledger_entries) AS ledgers,(SELECT COUNT(*) FROM usage_reservations) AS reservations")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(financial_after.get::<i64, _>("ledgers"), ledgers_before);
    assert_eq!(
        financial_after.get::<i64, _>("reservations"),
        reservations_before
    );
    assert!(native.received_requests().await.unwrap().is_empty());
    assert!(preferred.received_requests().await.unwrap().is_empty());
    pool.close().await;
    fixture.state.group_routing = saved_snapshot;
    let effective_requests = || async {
        let (_, usage) = fixture
            .state
            .db
            .allocation_revision_and_usage(
                group.tenant_id,
                &[fixture.accounts[1].to_string()],
                unix_millis(),
            )
            .await
            .unwrap();
        usage.iter().map(|row| row.requests).sum::<u64>()
    };
    let baseline = effective_requests().await;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::{Layer, layer::SubscriberExt};

    // Capture only the first real ingress request. Do not give it a session
    // binding or a different deadline; both would change what this tests.
    #[derive(Clone, Default)]
    struct RoutingEvidence(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for RoutingEvidence {
        fn write(&mut self, input: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(input);
            Ok(input.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let evidence = RoutingEvidence::default();
    let sink = evidence.clone();
    let subscriber = tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer()
            .json()
            .with_ansi(false)
            .without_time()
            .with_current_span(false)
            .with_span_list(false)
            .with_writer(move || sink.clone())
            .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                metadata.target().ends_with("::group_routing")
                    || metadata.target().ends_with("::plugin_execution")
            })),
    );
    let (request_id, status, body_complete) = async {
        let response = send_resilient_chat(&fixture, None, false).await;
        let id = response
            .headers()
            .get("x-mtc-request-id")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok());
        let status = response.status();
        let body_complete = to_bytes(response.into_body(), 1024 * 1024).await.is_ok();
        (id, status, body_complete)
    }
    .with_subscriber(subscriber)
    .await;
    let rid = request_id.map(|id| id.to_string());
    let preferred_count = preferred.received_requests().await.unwrap().len();
    let native_count = native.received_requests().await.unwrap().len();
    let mut phases = Vec::new();
    for line in evidence.0.lock().unwrap().split(|byte| *byte == b'\n') {
        let Ok(row) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let fields = &row["fields"];
        let stage = fields["stage"].as_str();
        // The guest event has no RID of its own; the scoped future is the
        // correlation boundary, and unrelated plugin event types are excluded.
        let guest = fields["event"] == "plugin_execution_observed"
            && fields["phase"] == "group_routing_plan";
        if guest
            || (fields["request_id"].as_str() == rid.as_deref()
                && rid.is_some()
                && matches!(
                    stage,
                    Some(
                        "group_routing_candidate_snapshot"
                            | "group_routing_transient_snapshot"
                            | "group_routing_quota_snapshot"
                            | "group_allocation_preference"
                            | "group_allocation_read"
                            | "group_allocation_commit"
                            | "group_routing_plan"
                            | "group_routing_quota_fallback"
                            | "group_routing_native_fallback"
                    )
                ))
        {
            phases.push(json!({
                "stage": stage.or_else(|| guest.then_some("guest_plan")),
                "outcome": fields["outcome"], "reason": fields["reason"],
                "error_category": fields["error_category"],
                "ms": fields.get("duration_ms").or_else(|| fields.get("elapsed_ms")),
            }));
        }
    }
    let first_http = json!({
        "request_id": rid, "status":status.as_u16(), "body_complete":body_complete,
        "preferred_calls":preferred_count, "native_calls":native_count, "phases":phases,
    });
    assert_eq!(status, StatusCode::OK, "{first_http}");
    assert!(body_complete, "{first_http}");
    assert_eq!(
        preferred_count, 1,
        "native weighted/rendezvous selection must not overwrite the guest order; {first_http}"
    );
    assert_eq!(native_count, 0, "{first_http}");
    assert!(
        phases
            .iter()
            .any(|phase| phase["stage"] == "group_routing_plan")
            && phases
                .iter()
                .any(|phase| { phase["stage"] == "guest_plan" && phase["outcome"] == "returned" }),
        "the selected route must have same-request plan and guest return evidence; {first_http}"
    );
    // A busy writer may have deferred the first request too. Make the
    // reconciliation fixture deterministic: one pending, one missing.
    assert!(matches!(
        fixture
            .state
            .db
            .allocation_reserve(
                group.tenant_id,
                None,
                request_id.unwrap(),
                None,
                (
                    &fixture.accounts[1].to_string(),
                    preferred_generation as u64
                ),
                unix_millis(),
            )
            .await
            .unwrap(),
        AllocationOutcome::Committed | AllocationOutcome::Conflict
    ));
    assert_eq!(effective_requests().await, baseline + 1);
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("CREATE TRIGGER fail_count BEFORE INSERT ON group_allocation_reservations BEGIN SELECT RAISE(ABORT,'fail_count'); END").execute(&pool).await.unwrap();
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(preferred.received_requests().await.unwrap().len(), 2);
    sqlx::query("DROP TRIGGER fail_count")
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        responses_transport::wait_for_financial_events(&fixture.state, fixture.key_id, 2),
    )
    .await
    .unwrap();
    assert_eq!(effective_requests().await, baseline + 1);
    fixture
        .state
        .db
        .refresh_allocation_usage(group.tenant_id, fixture.accounts[1], unix_millis())
        .await
        .unwrap();
    assert_eq!(
        effective_requests().await,
        baseline + 2,
        "usage plus pending counts each actual dispatch once"
    );
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM group_allocation_reservations a JOIN request_records r ON r.id=a.request_id WHERE a.tenant_id=$1",
    )
    .bind(group.tenant_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        pending, 0,
        "no completed dispatch remains counted as pending"
    );
    // Expired evidence must not keep a previous preference alive or trigger
    // on-request quota refresh: the otherwise healthy native-priority route wins.
    sqlx::query(
        "UPDATE upstream_quota_observations SET valid_until=0 WHERE upstream_account_id=$1",
    )
    .bind(fixture.accounts[1].to_string())
    .execute(&pool)
    .await
    .unwrap();
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(native.received_requests().await.unwrap().len(), 1);
    assert_eq!(preferred.received_requests().await.unwrap().len(), 2);
    sqlx::query(
        "UPDATE upstream_quota_observations SET valid_until=$2 WHERE upstream_account_id=$1",
    )
    .bind(fixture.accounts[1].to_string())
    .bind(unix_millis() + 300_000)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    fixture
        .state
        .db
        .record_upstream_account_failure(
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
        2,
        "known exhausted preferred account must not be contacted"
    );
    assert_eq!(native.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
#[ignore = "requires MTC_SOONEST_RESET_PACKAGE with remaining_balance supplied to CI"]
async fn remaining_quota_real_gateway_keeps_one_session_on_one_account() {
    remaining_quota_contract(false).await;
}

#[tokio::test]
#[ignore = "requires MTC_SOONEST_RESET_PACKAGE with remaining_balance supplied to CI"]
async fn remaining_quota_release_gateway_over_http() {
    remaining_quota_contract(true).await;
}

async fn remaining_quota_contract(release_http: bool) {
    let high = MockServer::start().await;
    let low = MockServer::start().await;
    for (name, upstream) in [("high", &high), ("low", &low)] {
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":name,"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})))
            .mount(upstream)
            .await;
    }
    let label = "remaining-quota-same-session";
    let mut fixture = resilient_route_fixture(label, &[(high.uri(), 0), (low.uri(), 0)]).await;
    let tenant_external_id = format!("resilient-{label}");
    let group = fixture
        .state
        .db
        .create_group(
            GroupKind::Provider,
            CreateGroupInput {
                tenant_external_id: tenant_external_id.clone(),
                name: "Quota allocation".into(),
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
    fixture.state.db.update_group_routing_strategy(GroupKind::Provider, group.id, UpdateGroupRoutingStrategyInput {
        tenant_external_id, expected_updated_at: group.updated_at, expected_strategy_version: group.strategy_version,
        routing_strategy: Some(GroupRoutingStrategy { plugin_id: "mtc-soonest-reset".into(), config: json!({"target_provider":"http-json","target_window_id":"summary","mode":"remaining_balance"}) }), routing_priority: 0,
    }).await.unwrap();
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let rows = sqlx::query("SELECT route.id, route.upstream_account_id, account.credential_generation, account.updated_at FROM model_routes route JOIN upstream_accounts account ON account.id=route.upstream_account_id WHERE route.tenant_id=$1")
        .bind(group.tenant_id.to_string()).fetch_all(&pool).await.unwrap();
    for row in rows {
        let route: String = row.get("id");
        let account: String = row.get("upstream_account_id");
        let generation: i64 = row.get("credential_generation");
        let revision: i64 = row.get("updated_at");
        sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
            .bind(group.tenant_id.to_string()).bind(route).bind(group.id.to_string()).execute(&pool).await.unwrap();
        let now = unix_millis();
        let remaining = if account == fixture.accounts[0].to_string() {
            0.8
        } else {
            0.4
        };
        let observation = json!({"account_id":account,"generation":generation,"config_revision":revision,"provider":"http-json","observed_at":now,"valid_until":now+300_000,
            "windows":[{"id":"summary","period_seconds":604800,"reset_at":null,"reset_is_estimated":false,"remaining_fraction":remaining,"exhausted":false}]});
        sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,observation_json,valid_until) VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(account).bind(group.tenant_id.to_string()).bind(generation).bind(revision).bind(observation.to_string()).bind(now+300_000).execute(&pool).await.unwrap();
    }
    if !release_http {
        fixture.state.plugins = quota_plugin(&fixture);
    }
    // Gateway roles intentionally reject bootstrap credentials. Use a normal
    // persisted identity with only the existing metrics:read scope for probes.
    let metrics_token = if release_http {
        Some(
            fixture
                .state
                .db
                .create_service_token(
                    crate::db::CreateServiceTokenInput {
                        name: "release-http-overlap-probe".into(),
                        scopes: vec!["metrics:read".into()],
                        tenant_external_id: None,
                    },
                    fixture.state.config.key_pepper.as_bytes(),
                )
                .await
                .unwrap()
                .token,
        )
    } else {
        None
    };
    let mut release = if release_http {
        Some({
            let temporary_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = temporary_listener.local_addr().unwrap();
            drop(temporary_listener);
            let plugin_path =
                std::path::PathBuf::from(std::env::var_os("MTC_SOONEST_RESET_PACKAGE").unwrap());
            let catalog = MockServer::start().await;
            let upstream_catalog = format!("{}/catalog", catalog.uri());
            let mut gateway = tokio::process::Command::new(
                std::env::var_os("MTC_RELEASE_GATEWAY_BINARY").unwrap(),
            )
            .args(["serve", "--role", "gateway"])
            .env("MTC_LISTEN", address.to_string())
            .env("MTC_DATABASE_URL", &fixture.database_url)
            .env("MTC_DATABASE_MAX_CONNECTIONS", "8")
            .env("MTC_KEY_PEPPER", &fixture.state.config.key_pepper)
            .env(
                "MTC_SERVICE_TOKEN",
                "diagnostic-synthetic-service-token-not-a-credential",
            )
            .env("MTC_ARCHIVE_BACKEND", "filesystem")
            .env(
                "MTC_ARCHIVE_PATH",
                fixture._directory.path().join("archive"),
            )
            .env(
                "MTC_RESPONSES_REQUEST_SPOOL_PATH",
                fixture._directory.path().join("request-spool"),
            )
            .env("MTC_PLUGIN_DIR", plugin_path.parent().unwrap())
            .env("MTC_ALLOW_OAUTH_LOOPBACK", "true")
            .env("MTC_PRICING_MODELS_DEV_URL", &upstream_catalog)
            .env("MTC_PRICING_LITELLM_URL", &upstream_catalog)
            .env("MTC_PRICING_OPENROUTER_URL", &upstream_catalog)
            .kill_on_drop(true)
            .spawn()
            .expect("start optimized gateway");
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap();
            let startup = format!("http://{address}/startupz");
            let chat = format!("http://{address}/v1/chat/completions");
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    assert!(
                        gateway.try_wait().unwrap().is_none(),
                        "gateway exited at startup"
                    );
                    if client
                        .get(&startup)
                        .send()
                        .await
                        .is_ok_and(|reply| reply.status().is_success())
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("optimized gateway did not start");
            (gateway, client, chat)
        })
    } else {
        None
    };
    let request_ids = std::sync::Mutex::new(Vec::<String>::new());
    let send = |session: &'static str| {
        let (release, fixture, request_ids) = (&release, &fixture, &request_ids);
        async move {
            let response = if let Some((_, client, chat)) = release {
                let response = client.post(chat.as_str()).bearer_auth(&fixture.key)
                .header("x-mtc-conversation-id", session)
                .json(&json!({"model":fixture.model,"messages":[{"role":"user","content":"probe"}],"stream":false}))
                .send().await.expect("release gateway loopback HTTP response");
                let status = response.status();
                let headers = response.headers().clone();
                let bytes = response.bytes().await.unwrap();
                let mut response = axum::response::Response::builder()
                    .status(status)
                    .body(Body::from(bytes))
                    .unwrap();
                *response.headers_mut() = headers;
                response
            } else {
                send_resilient_chat(fixture, Some(session), false).await
            };
            let status = response.status();
            let id = response
                .headers()
                .get(REQUEST_ID_HEADER)
                .expect("server request identity")
                .to_str()
                .unwrap()
                .to_owned();
            Uuid::parse_str(&id).unwrap();
            request_ids.lock().unwrap().push(id);
            let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            axum::response::Response::builder()
                .status(status)
                .body(Body::from(body))
                .unwrap()
        }
    };
    for _ in 0..4 {
        let response = send("one-shared-session").await;
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["id"],
            "high"
        );
        let reserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM group_allocation_reservations WHERE tenant_id=$1",
        )
        .bind(group.tenant_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            reserved, 1,
            "only the first request in an explicit session needs a provisional count"
        );
        eprintln!(
            "allocation diagnostic reserved={reserved}, high={}, low={}",
            high.received_requests().await.unwrap().len(),
            low.received_requests().await.unwrap().len()
        );
    }
    let high_count = high.received_requests().await.unwrap().len();
    let low_count = low.received_requests().await.unwrap().len();
    assert_eq!(high_count + low_count, 4);
    assert!(
        high_count == 4 || low_count == 4,
        "high={high_count}, low={low_count}"
    );
    assert_eq!(
        high_count, 4,
        "the initially larger remaining quota receives the first session"
    );
    eprintln!("release-http stage=initial-affinity high={high_count} low={low_count}");
    let hour = unix_millis() / 3_600_000;
    for (account, requests) in [(fixture.accounts[0], 90_i64), (fixture.accounts[1], 10_i64)] {
        sqlx::query("INSERT INTO group_allocation_usage(tenant_id,account_id,hour_bucket,requests,tokens) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,account_id,hour_bucket) DO UPDATE SET requests=excluded.requests,tokens=excluded.tokens")
            .bind(group.tenant_id.to_string()).bind(account.to_string()).bind(hour).bind(requests).bind(requests*1000).execute(&pool).await.unwrap();
    }
    // New sessions correct historical load while the established conversation keeps its account.
    for (session, expected) in [
        ("new-session-after-long-conversation", "low"),
        ("one-shared-session", "high"),
    ] {
        let response = send(session).await;
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["id"],
            expected
        );
    }
    assert_eq!(high.received_requests().await.unwrap().len(), 5);
    assert_eq!(
        low.received_requests().await.unwrap().len(),
        1,
        "new session follows the underallocated account"
    );
    let bindings: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM group_allocation_sessions WHERE tenant_id=$1")
            .bind(group.tenant_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        bindings, 2,
        "both choices committed through the allocation path"
    );
    eprintln!("release-http stage=historical-correction high=5 low=1 bindings={bindings}");
    // The latest successful terminal must sustain affinity independently of
    // both the original binding and fresh quota evidence.
    tokio::time::timeout(
        Duration::from_secs(5),
        responses_transport::wait_for_financial_events(&fixture.state, fixture.key_id, 6),
    )
    .await
    .unwrap();
    let initial_request = request_ids.lock().unwrap()[0].clone();
    let expired = sqlx::query(
        "UPDATE group_allocation_sessions SET expires_at=0 WHERE tenant_id=$1 AND request_id=$2",
    )
    .bind(group.tenant_id.to_string())
    .bind(initial_request)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        expired.rows_affected(),
        1,
        "reuse must not rewrite the binding"
    );
    sqlx::query("UPDATE upstream_quota_observations SET valid_until=0")
        .execute(&pool)
        .await
        .unwrap();
    let response = send("one-shared-session").await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["id"],
        "high",
        "fresh session affinity survives quota observation expiry"
    );
    assert_eq!(
        high.received_requests().await.unwrap().len()
            + low.received_requests().await.unwrap().len(),
        7
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        responses_transport::wait_for_financial_events(&fixture.state, fixture.key_id, 7),
    )
    .await
    .unwrap();
    let active_before = if let Some((_, client, chat)) = &release {
        Some(release_active_requests(client, chat, metrics_token.as_deref().unwrap()).await)
    } else {
        None
    };
    let dispatch_before = high.received_requests().await.unwrap().len()
        + low.received_requests().await.unwrap().len();
    let writer = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let (response, ()) = tokio::join!(send("one-shared-session"), async {
        if let Some((_, client, chat)) = &release {
            let overlap = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let active = release_active_requests(client, chat, metrics_token.as_deref().unwrap()).await;
                    let dispatch = high.received_requests().await.unwrap().len()
                        + low.received_requests().await.unwrap().len();
                    if active > active_before.unwrap() || dispatch == dispatch_before + 1 {
                        eprintln!("release-http stage=sqlite-overlap writer=held server_active={active} baseline={} dispatch={dispatch} previous_dispatch={dispatch_before}", active_before.unwrap());
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await;
            // Release before asserting timeout so a failed observation cannot
            // strand the SQLite writer or turn a lock probe into a deadlock.
            writer.rollback().await.unwrap();
            overlap.expect(
                "server handler or exact eighth dispatch must overlap the held SQLite writer",
            );
        } else {
            tokio::time::sleep(Duration::from_millis(75)).await;
            writer.rollback().await.unwrap();
        }
    });
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["id"],
        "high",
        "a held SQLite writer preserves the established session's first outbound account"
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        responses_transport::wait_for_financial_events(&fixture.state, fixture.key_id, 8),
    )
    .await
    .unwrap();
    sqlx::query("CREATE TRIGGER allocation_count_failure BEFORE INSERT ON group_allocation_reservations BEGIN SELECT RAISE(ABORT,'allocation_count_failure'); END").execute(&pool).await.unwrap();
    let (existing, new_session) = tokio::join!(
        send("one-shared-session"),
        send("new-session-during-counter-failure"),
    );
    assert_eq!(existing.status(), StatusCode::OK);
    assert_eq!(new_session.status(), StatusCode::OK);
    let existing = to_bytes(existing.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&existing).unwrap()["id"],
        "high",
        "optional counting failure keeps the first outbound on the established account"
    );
    let _ = to_bytes(new_session.into_body(), 1024 * 1024)
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER allocation_count_failure")
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        responses_transport::wait_for_financial_events(&fixture.state, fixture.key_id, 10),
    )
    .await
    .unwrap();
    fixture
        .state
        .db
        .refresh_allocation_usage(group.tenant_id, fixture.accounts[0], unix_millis())
        .await
        .unwrap();
    let pending: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM group_allocation_reservations WHERE tenant_id=$1")
            .bind(group.tenant_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pending, 0,
        "completed buckets replace their exact reservations"
    );
    let requests: i64 = sqlx::query_scalar(
        "SELECT CAST(SUM(requests) AS BIGINT) FROM group_allocation_usage WHERE tenant_id=$1",
    )
    .bind(group.tenant_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        requests, 10,
        "completed history counts each request once after reconciliation"
    );
    eprintln!(
        "release-http stage=counter-failure-reconciled pending={pending} requests={requests}"
    );
    sqlx::query("DROP TABLE group_allocation_sessions")
        .execute(&pool)
        .await
        .unwrap();
    let response = send("one-shared-session").await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        high.received_requests().await.unwrap().len()
            + low.received_requests().await.unwrap().len(),
        11,
        "allocation storage failure preserves normal routing"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let completed: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM request_records WHERE key_id=$1 AND completed_at IS NOT NULL",
            )
            .bind(fixture.key_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            if completed == 11 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let owner = Uuid::now_v7();
        for request in fixture
            .state
            .db
            .claim_terminal_stats_write_tasks(owner, 32)
            .await
            .unwrap()
        {
            fixture
                .state
                .db
                .write_claimed_terminal_stats_task(owner, request)
                .await
                .unwrap();
        }
    })
    .await
    .unwrap();
    let financial=sqlx::query("SELECT q.id,q.status_code,(SELECT COUNT(*) FROM ledger_entries l WHERE l.source=q.reservation_id) AS ledgers,(SELECT COUNT(*) FROM request_stats_facts f WHERE f.request_id=q.id) AS facts,(SELECT COUNT(*) FROM session_routing_terminals s WHERE s.request_id=q.id) AS terminals FROM request_records q WHERE key_id=$1")
        .bind(fixture.key_id.to_string()).fetch_all(&pool).await.unwrap();
    let ids = request_ids.into_inner().unwrap();
    assert_eq!(ids.len(), 11);
    let expected_ids: std::collections::BTreeSet<_> = ids.into_iter().collect();
    assert_eq!(expected_ids.len(), 11);
    let actual_ids: std::collections::BTreeSet<String> =
        financial.iter().map(|row| row.get("id")).collect();
    assert_eq!(
        actual_ids, expected_ids,
        "every terminal belongs to this HTTP run"
    );
    assert_eq!(financial.len(), 11);
    for row in financial {
        assert_eq!(row.get::<i64, _>("status_code"), 200);
        assert_eq!(row.get::<i64, _>("ledgers"), 1);
        assert_eq!(row.get::<i64, _>("facts"), 1);
        assert_eq!(row.get::<i64, _>("terminals"), 1);
    }
    eprintln!(
        "release-http evidence: request_ids={expected_ids:?}; dispatch=11; unique_ledger=11; unique_stats=11; unique_routing_terminal=11"
    );
    if let Some((gateway, _, _)) = release.as_mut() {
        assert!(gateway.try_wait().unwrap().is_none());
        gateway.kill().await.unwrap();
    }
    pool.close().await;
}

async fn release_active_requests(client: &reqwest::Client, chat: &str, token: &str) -> i64 {
    let url = chat.replace("/v1/chat/completions", "/metrics");
    let response = client.get(url).bearer_auth(token).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let metrics = response.text().await.unwrap();
    metrics
        .lines()
        .find_map(|line| line.strip_prefix("memeloop_token_center_http_active_requests "))
        .expect("server active handler gauge")
        .parse()
        .unwrap()
}
