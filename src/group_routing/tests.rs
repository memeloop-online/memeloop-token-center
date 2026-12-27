use super::*;
use tracing::instrument::WithSubscriber;

/// The v1 component ABI requires both exports. Request tests exercise only the plan.
pub(crate) fn routing_component(directive: &serde_json::Value) -> Vec<u8> {
    use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
    use wit_parser::Resolve;

    let plan = serde_json::json!({"candidates":[directive]}).to_string();
    let observe = directive.to_string();
    let escape = |text: &str| {
        text.bytes()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let body = |offset, length| {
        format!(
            "i32.const 32 i32.const 0 i32.store i32.const 36 i32.const {offset} i32.store i32.const 40 i32.const {length} i32.store i32.const 32"
        )
    };
    let source = format!(
        r#"(module
      (memory (export "memory") 2)
      (global $heap (mut i32) (i32.const 8192))
      (func (export "cabi_realloc") (param i32 i32 i32 i32) (result i32)
        (local $result i32) global.get $heap local.set $result
        global.get $heap local.get 3 i32.add global.set $heap local.get $result)
      (data (i32.const 1024) "{}")
      (data (i32.const 4096) "{}")
      (func (export "memeloop:token-center/group-routing-v1@0.2.0#plan")
        (param i32 i32) (result i32) {})
      (func (export "memeloop:token-center/group-routing-v1@0.2.0#observe")
        (param i32 i32) (result i32) {})
    )"#,
        escape(&plan),
        escape(&observe),
        body(1024, plan.len()),
        body(4096, observe.len())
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

#[derive(Clone, Default)]
struct SnapshotLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SnapshotLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SnapshotLogWriter {
    fn events(&self) -> Vec<serde_json::Value> {
        let bytes = self.0.lock().unwrap();
        std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

#[tokio::test]
async fn empty_and_oversized_snapshots_do_not_wait_for_database_preflight() {
    let directory = tempfile::tempdir().unwrap();
    let mut state = AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("group-input-bounds.db").display()
    )))
    .await
    .unwrap();
    let held = state.db.hold_group_snapshot_pool_for_tests().await;
    tokio::time::pause();
    for count in [0, 1025] {
        let mut candidates = vec![
            AuthorizedUpstreamCandidate {
                route_id: Uuid::from_u128(1),
                account_id: Uuid::from_u128(2),
                driver: "http-json".into(),
                upstream_model: "fixture-model".into(),
                transport_revision: 1,
                credential_generation: 1,
            };
            count
        ];
        let before = candidates.clone();
        let started = tokio::time::Instant::now();
        prepare(
            &mut state,
            Uuid::now_v7(),
            Uuid::nil(),
            Uuid::now_v7(),
            started + Duration::from_secs(1),
            &mut candidates,
            None,
        )
        .await
        .unwrap();
        assert_eq!(tokio::time::Instant::now(), started);
        assert_eq!(candidates, before);
        assert!(state.group_routing.is_none());
    }
    drop(held);
}

#[test]
fn snapshot_phases_correlate_duration_without_policy_or_error_data() {
    let writer = SnapshotLogWriter::default();
    let sink = writer.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || sink.clone())
        .finish();
    let request_id = Uuid::now_v7();
    tracing::subscriber::with_default(subscriber, || {
        let mut phase = SnapshotPhase::new(request_id, "group_routing_candidate_snapshot");
        phase.started = std::time::Instant::now() - Duration::from_secs(2);
        phase.finish("returned");
        SnapshotPhase::new(request_id, "group_routing_transient_snapshot").finish("error");
        drop(SnapshotPhase::new(
            request_id,
            "group_routing_quota_snapshot",
        ));
    });
    let events = writer.events();
    assert_eq!(events.len(), 6);
    for event in &events {
        assert_eq!(
            event["level"],
            if event["fields"]["outcome"] == "not_completed" {
                "INFO"
            } else {
                "DEBUG"
            }
        );
        let fields = event["fields"].as_object().unwrap();
        assert_eq!(fields.len(), 4);
        assert_eq!(fields["request_id"], request_id.to_string());
        assert!(fields["duration_ms"].is_u64());
        for field in fields.keys() {
            assert!(["request_id", "stage", "duration_ms", "outcome"].contains(&field.as_str()));
        }
    }
    assert_eq!(events[0]["fields"]["outcome"], "started");
    assert!(events[1]["fields"]["duration_ms"].as_u64().unwrap() >= 2000);
    assert_eq!(events[1]["fields"]["outcome"], "returned");
    assert_eq!(events[3]["fields"]["outcome"], "error");
    assert_eq!(events[5]["fields"]["outcome"], "not_completed");
}

#[tokio::test]
async fn blocked_snapshot_with_maximum_candidates_cannot_extend_frozen_deadline() {
    let directory = tempfile::tempdir().unwrap();
    let mut state = AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("blocked-groups.db").display()
    )))
    .await
    .unwrap();
    let held = state.db.hold_group_snapshot_pool_for_tests().await;
    let tenant = Uuid::now_v7();
    let mut candidates = (1..=1024)
        .map(|id| AuthorizedUpstreamCandidate {
            route_id: Uuid::from_u128(id),
            account_id: Uuid::from_u128(id + 2048),
            driver: "http-json".into(),
            upstream_model: "fixture-model".into(),
            transport_revision: 1,
            credential_generation: 1,
        })
        .collect::<Vec<_>>();
    let before = candidates.clone();
    let writer = SnapshotLogWriter::default();
    let sink = writer.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || sink.clone())
        .finish();
    let request_id = Uuid::now_v7();
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(25);
    // The real proxy entrance with no installed hooks must not query this
    // exhausted pool or clone candidates before freezing its core budget.
    assert!(candidate_snapshot_if_enabled(&state, &candidates).is_none());
    assert_eq!(tokio::time::Instant::now(), started);
    prepare(
        &mut state,
        tenant,
        Uuid::nil(),
        request_id,
        deadline,
        &mut candidates,
        None,
    )
    .with_subscriber(subscriber)
    .await
    .unwrap();
    // Tokio's timer wheel rounds a deadline up to the next millisecond tick,
    // even with paused time; this is not additional policy/DB wait budget.
    let completed = tokio::time::Instant::now();
    assert!(completed >= deadline);
    assert!(completed <= deadline + Duration::from_millis(1));
    assert_eq!(candidates, before);
    assert!(state.group_routing.is_none());
    let events: Vec<_> = writer
        .events()
        .into_iter()
        .filter(|event| event["fields"]["stage"] == "group_routing_candidate_snapshot")
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["fields"]["outcome"], "started");
    assert_eq!(events[1]["fields"]["request_id"], request_id.to_string());
    assert_eq!(events[1]["fields"]["outcome"], "not_completed");
    drop(held);
}

#[test]
fn reversed_plan_retains_exact_generation_and_health_snapshot() {
    let tenant = Uuid::from_u128(1);
    let route = Uuid::from_u128(2);
    let account = Uuid::from_u128(3);
    let first = policy(tenant, route, account);
    let mut second = first.clone();
    second.candidate.generation = 4;
    second.candidate.health = GroupRoutingHealth::Authentication;
    second.directive.generation = 4;
    second.directive.allow_transient_probe = false;
    let input = GroupRoutingInput {
        tenant_id: tenant.to_string(),
        seed: 1,
        remaining_deadline_ms: 1000,
        config: serde_json::json!({}),
        candidates: vec![first.candidate.clone(), second.candidate.clone()],
        quota_context: None,
        allocation_context: None,
    };
    assert_eq!(
        planned_candidate(&input, &second.directive),
        Some(&second.candidate)
    );
    assert_eq!(
        planned_candidate(&input, &first.directive),
        Some(&first.candidate)
    );
}

#[test]
fn failed_high_priority_bucket_keeps_slots_before_success_and_native_tail() {
    let member = |id| {
        (
            0,
            AuthorizedUpstreamCandidate {
                route_id: Uuid::from_u128(id),
                account_id: Uuid::from_u128(id + 100),
                driver: "http-json".into(),
                upstream_model: "fixture-model".into(),
                transport_revision: 1,
                credential_generation: 1,
            },
            crate::db::GroupRoutingStrategy {
                plugin_id: "test".into(),
                config: serde_json::json!({}),
            },
            1,
        )
    };
    let high = vec![member(2), member(1)];
    let low = vec![member(3)];
    let mut ranks = BTreeMap::new();
    let mut next = 0;
    assert_eq!(reserve_native_bucket_ranks(&high, &mut ranks, &mut next), 0);
    // No valid plan for high: its native member order must stay reserved.
    assert_eq!(reserve_native_bucket_ranks(&low, &mut ranks, &mut next), 2);
    let mut candidates = [member(99).1, member(3).1, member(1).1, member(2).1];
    candidates.sort_by_key(|candidate| {
        ranks
            .get(&(
                candidate.route_id,
                candidate.account_id,
                candidate.credential_generation,
            ))
            .copied()
            .unwrap_or(usize::MAX)
    });
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.route_id.as_u128())
            .collect::<Vec<_>>(),
        vec![2, 1, 3, 99]
    );
}

#[test]
fn equal_priority_buckets_order_by_uuid_before_kind() {
    let low_route = format!("{}:route", Uuid::from_u128(1));
    let high_provider = format!("{}:provider", Uuid::from_u128(100));
    let mut buckets = StrategyBuckets::new();
    buckets.insert((std::cmp::Reverse(5), high_provider), Vec::new());
    buckets.insert((std::cmp::Reverse(5), low_route.clone()), Vec::new());
    assert_eq!(buckets.first_key_value().unwrap().0.1, low_route);
}

#[test]
fn seeded_sticky_order_is_repeatable_and_nonsticky_order_is_preserved() {
    let tenant = Uuid::from_u128(1);
    let mut directives: Vec<_> = (2..18)
        .map(|id| {
            let mut directive =
                policy(tenant, Uuid::from_u128(id), Uuid::from_u128(id + 100)).directive;
            directive.stickiness = id % 2 == 0;
            crate::plugin::routing::GroupRoutingExecutionDirective {
                directive,
                transient_policy: None,
            }
        })
        .collect();
    let native_tail: Vec<_> = directives
        .iter()
        .filter(|d| !d.directive.stickiness)
        .cloned()
        .collect();
    let seed = Uuid::from_u128(123);
    let mut repeat = directives.clone();
    sort_execution_candidates(seed, &mut directives);
    sort_execution_candidates(seed, &mut repeat);
    assert_eq!(directives, repeat);
    assert!(directives[..8].iter().all(|d| d.directive.stickiness));
    assert_eq!(directives[8..], native_tail);
    // Sticky ordering depends on identity + request seed, not guest ordering.
    repeat[..8].reverse();
    sort_execution_candidates(seed, &mut repeat);
    assert_eq!(directives, repeat);
    assert!((124..140).all(|seed| {
        let mut other = directives.clone();
        sort_execution_candidates(Uuid::from_u128(seed), &mut other);
        other[8..] == native_tail
    }));
    assert!(
        (124..140).any(|seed| {
            let mut other = directives.clone();
            sort_execution_candidates(Uuid::from_u128(seed), &mut other);
            other[..8] != directives[..8]
        }),
        "different session seeds must not all select one fixed sticky ranking"
    );
}

fn policy(tenant: Uuid, route: Uuid, account: Uuid) -> CandidatePolicy {
    CandidatePolicy {
        group_id: "test-group".into(),
        strategy_version: 1,
        plugin_id: "test-policy".into(),
        config: serde_json::json!({}),
        candidate: GroupRoutingCandidate {
            tenant_id: tenant.to_string(),
            route_id: route.to_string(),
            account_id: account.to_string(),
            generation: 3,
            health: GroupRoutingHealth::Transient,
        },
        directive: GroupRoutingDirective {
            tenant_id: tenant.to_string(),
            route_id: route.to_string(),
            account_id: account.to_string(),
            generation: 3,
            allow_transient_probe: false,
            cooldown_ms: 42,
            recovery_wait_ms: 500,
            recheck_ms: 100,
            stickiness: false,
        },
    }
}

#[test]
fn v2_health_scope_is_stable_and_isolates_route_group_plugin_revision_and_config() {
    let tenant = Uuid::from_u128(1);
    let route = Uuid::from_u128(2);
    let config = serde_json::json!({
        "transient_health_mode": "active",
        "transient_health_window_ms": 60_000,
    });
    let scope = transient_health_scope(
        tenant,
        route,
        "group:route",
        "plugin",
        "revision-a",
        7,
        &config,
    )
    .unwrap();
    assert_eq!(
        scope,
        transient_health_scope(
            tenant,
            route,
            "group:route",
            "plugin",
            "revision-a",
            7,
            &config,
        )
        .unwrap()
    );
    for changed in [
        transient_health_scope(
            tenant,
            Uuid::from_u128(3),
            "group:route",
            "plugin",
            "revision-a",
            7,
            &config,
        )
        .unwrap(),
        transient_health_scope(
            tenant,
            route,
            "other:route",
            "plugin",
            "revision-a",
            7,
            &config,
        )
        .unwrap(),
        transient_health_scope(
            tenant,
            route,
            "group:route",
            "other-plugin",
            "revision-a",
            7,
            &config,
        )
        .unwrap(),
        transient_health_scope(
            tenant,
            route,
            "group:route",
            "plugin",
            "revision-b",
            7,
            &config,
        )
        .unwrap(),
        transient_health_scope(
            tenant,
            route,
            "group:route",
            "plugin",
            "revision-a",
            8,
            &config,
        )
        .unwrap(),
        transient_health_scope(
            tenant,
            route,
            "group:route",
            "plugin",
            "revision-a",
            7,
            &serde_json::json!({"transient_health_window_ms": 1_000}),
        )
        .unwrap(),
    ] {
        assert_ne!(scope.id, changed.id);
    }
}
