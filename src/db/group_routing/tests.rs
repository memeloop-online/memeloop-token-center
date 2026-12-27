use super::*;
use crate::db::{CreateKeyInput, CreateUpstreamAccountInput};
use crate::{AppState, config::Config, model::KeyPolicy, provider::UpstreamCredential};
use rust_decimal::Decimal;
use serde_json::json;

#[tokio::test]
async fn overlapping_strategies_are_deterministic_scoped_and_do_not_grant_routes() {
    let directory = tempfile::tempdir().unwrap();
    verify_group_selection(Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("group-selection.db").display()
    )))
    .await;
}

#[tokio::test]
async fn postgres_group_bindings_are_one_consistent_scoped_batch() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    verify_group_selection(Config::for_test(url)).await;
}

async fn verify_group_selection(config: Config) {
    let state = AppState::initialize(config).await.unwrap();
    let db = &state.db;
    let pepper = state.config.key_pepper.as_bytes();
    let mut candidates = Vec::new();
    for tenant in ["strategy-selection-a", "strategy-selection-b"] {
        let key = db
            .create_key(
                CreateKeyInput {
                    tenant_external_id: tenant.into(),
                    principal_external_id: "principal".into(),
                    alias: "key".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::TEN,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let authenticated = db.authenticate_key(&key.key, pepper).await.unwrap();
        let account = db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "account".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url":"http://127.0.0.1:18081","network_scope":"private"}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let route = Uuid::now_v7();
        sqlx::query("INSERT INTO model_routes (id,tenant_id,public_model,upstream_account_id,upstream_model,protocol,priority,enabled,created_at,updated_at) VALUES ($1,$2,'model',$3,'model','openai',0,1,1,1)")
            .bind(route.to_string()).bind(authenticated.tenant_id.to_string()).bind(account.id.to_string())
            .execute(&db.pool).await.unwrap();
        candidates.push((
            authenticated.tenant_id,
            route,
            account.id,
            authenticated.key_id,
        ));
    }
    let (tenant, route, account, key) = candidates[0];
    assert!(
        db.candidate_group_strategy(tenant, route, account)
            .await
            .unwrap()
            .is_none()
    );
    // Insert in descending UUID order to prove selection is not insertion order.
    for (id, kind, priority, included) in [
        (40, "provider", 999, false),
        (30, "provider", 10, true),
        (20, "route", 10, true),
        (10, "provider", 5, true),
    ] {
        let id = Uuid::from_u128(id).to_string();
        let table = if kind == "provider" {
            "provider_groups"
        } else {
            "route_groups"
        };
        let sql = format!(
            "INSERT INTO {table} (id,tenant_id,name,normalized_name,created_at,updated_at,routing_strategy,routing_priority,strategy_version) VALUES ($1,$2,$1,$1,1,1,$3,$4,7)"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&id)
            .bind(tenant.to_string())
            .bind(json!({"plugin_id":"fixture","config":{}}).to_string())
            .bind(priority)
            .execute(&db.pool)
            .await
            .unwrap();
        if kind == "provider" {
            sqlx::query("INSERT INTO upstream_account_provider_groups (tenant_id,provider_group_id,upstream_account_id,created_at) VALUES ($1,$2,$3,1)")
                .bind(tenant.to_string()).bind(&id).bind(account.to_string()).execute(&db.pool).await.unwrap();
            if included {
                sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
                    .bind(tenant.to_string()).bind(route.to_string()).bind(&id).execute(&db.pool).await.unwrap();
            }
        } else {
            sqlx::query("INSERT INTO model_route_group_memberships (tenant_id,route_group_id,model_route_id,created_at) VALUES ($1,$2,$3,1)")
                .bind(tenant.to_string()).bind(&id).bind(route.to_string()).execute(&db.pool).await.unwrap();
        }
    }
    let selected = db
        .candidate_group_strategy(tenant, route, account)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(selected.id, format!("{}:route", Uuid::from_u128(20)));
    assert_eq!((selected.priority, selected.version), (10, 7));
    assert_eq!(selected.strategy.plugin_id, "fixture");
    let signal_scope = "a".repeat(64);
    let window = crate::plugin::routing::DEFAULT_TRANSIENT_HEALTH_WINDOW_MS;
    let start = window as i64;
    sqlx::query(
        "INSERT INTO group_routing_v2_transient_health_signals (
             upstream_account_id, credential_generation, policy_scope, transient_window_ms,
             window_started_at, sample_count, ewma_micros, last_observed_at, revision
         ) VALUES ($1, 1, $2, $3, $3, 1, 1000000, $3, 1)",
    )
    .bind(account.to_string())
    .bind(&signal_scope)
    .bind(start)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE provider_groups SET routing_priority = 11 WHERE id = $1")
        .bind(Uuid::from_u128(30).to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let selected = db
        .candidate_group_strategy(tenant, route, account)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(selected.id, format!("{}:provider", Uuid::from_u128(30)));
    assert_eq!(selected.priority, 11);
    let scoped = db
        .group_routing_v2_transient_signals(&[
            (account, 1, signal_scope.clone()),
            (account, 2, signal_scope),
            (account, 1, "b".repeat(64)),
        ])
        .await
        .unwrap();
    assert_eq!(scoped.len(), 1);
    let signal = scoped[0].signal;
    let current = signal.for_group_routing_window(start, window);
    assert_eq!(current.sample_count, 1);
    assert_eq!(current.ewma_micros, 1_000_000);
    assert_eq!(
        signal.for_group_routing_window(2 * start, window),
        Default::default()
    );
    // The host consumes one statement for the full candidate set, not one
    // lookup per candidate that could mix configuration/priority revisions.
    let second_route = Uuid::now_v7();
    sqlx::query("INSERT INTO model_routes (id,tenant_id,public_model,upstream_account_id,upstream_model,protocol,priority,enabled,created_at,updated_at) VALUES ($1,$2,'model-second',$3,'model','openai',0,1,1,1)")
        .bind(second_route.to_string()).bind(tenant.to_string()).bind(account.to_string()).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO model_route_included_provider_groups (tenant_id,model_route_id,provider_group_id,created_at) VALUES ($1,$2,$3,1)")
        .bind(tenant.to_string()).bind(second_route.to_string()).bind(Uuid::from_u128(30).to_string()).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO model_route_group_memberships (tenant_id,route_group_id,model_route_id,created_at) VALUES ($1,$2,$3,1)")
        .bind(tenant.to_string()).bind(Uuid::from_u128(20).to_string()).bind(second_route.to_string()).execute(&db.pool).await.unwrap();
    let tuples = [(route, account, 1), (second_route, account, 1)];
    let batch = db
        .candidate_group_strategies(tenant, &tuples)
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch.iter().all(|(_, _, binding)| binding.id
        == format!("{}:provider", Uuid::from_u128(30))
        && binding.version == 7));
    // Freeze checkout, not SQL execution: only callers already queued may
    // observe the same snapshot. Exercise both orderings and cancellation.
    let held = db.hold_group_snapshot_pool_for_tests().await;
    let reversed = [tuples[1], tuples[0]];
    let mut readers: Vec<_> = (0..512)
        .map(|index| {
            let input = if index % 2 == 0 { &tuples } else { &reversed };
            Box::pin(db.candidate_group_strategies(tenant, input))
        })
        .collect();
    for reader in &mut readers {
        assert!(futures_util::poll!(reader).is_pending());
    }
    let queues = &db.pool.group_reads.bindings;
    {
        let pending = queues.lock().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending.values().next().unwrap().receiver_count(), 511);
    }
    let other_generation = [(route, account, 2), tuples[1]];
    let mut changed = Box::pin(db.candidate_group_strategies(tenant, &other_generation));
    let mut other = Box::pin(db.candidate_group_strategies(candidates[1].0, &tuples));
    assert!(futures_util::poll!(&mut changed).is_pending());
    assert!(futures_util::poll!(&mut other).is_pending());
    assert_eq!(queues.lock().unwrap().len(), 3);
    drop(readers.remove(0));
    for reader in &mut readers {
        assert!(futures_util::poll!(reader).is_pending());
    }
    assert_eq!(queues.lock().unwrap().len(), 3);
    for connection in held {
        connection.finish();
    }
    let (bindings, changed, other) =
        tokio::join!(futures_util::future::join_all(readers), changed, other);
    assert!(other.unwrap().is_empty());
    assert!(
        changed
            .unwrap()
            .iter()
            .any(|(_, _, row)| row.generation == 2 && row.health == "authentication")
    );
    for result in bindings {
        let rows = result.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .all(|(_, _, row)| row.version == 7 && row.generation == 1)
        );
    }
    assert!(queues.lock().unwrap().is_empty());
    // A committed priority change affects both members, as do clear/install.
    for (priority, config, expected_kind, expected_id, version) in [
        (
            9,
            Some(json!({"plugin_id":"fixture","config":{}}).to_string()),
            "route",
            20,
            8,
        ),
        (11, None, "route", 20, 9),
        (
            11,
            Some(json!({"plugin_id":"fixture","config":{}}).to_string()),
            "provider",
            30,
            10,
        ),
    ] {
        sqlx::query("UPDATE provider_groups SET routing_priority=$1,routing_strategy=$2,strategy_version=$3 WHERE id=$4")
            .bind(priority).bind(config).bind(version as i64).bind(Uuid::from_u128(30).to_string()).execute(&db.pool).await.unwrap();
        let batch = db
            .candidate_group_strategies(tenant, &tuples)
            .await
            .unwrap();
        assert_eq!(batch.len(), 2);
        assert!(batch.iter().all(|(_, _, binding)| binding.id
            == format!("{}:{expected_kind}", Uuid::from_u128(expected_id))));
        assert_eq!(batch[0].2.version, batch[1].2.version);
    }
    // Neither route membership nor its strategy adds a credential grant.
    let grants = db
        .credential_routing(key, "strategy-selection-a")
        .await
        .unwrap();
    assert!(grants.effective_route_ids.is_empty());
    assert!(grants.route_group_ids.is_empty());
    let (foreign_tenant, foreign_route, foreign_account, _) = candidates[1];
    for (t, r, a) in [
        (foreign_tenant, route, account),
        (tenant, foreign_route, account),
        (tenant, route, foreign_account),
        (foreign_tenant, foreign_route, foreign_account),
    ] {
        assert!(
            db.candidate_group_strategy(t, r, a)
                .await
                .unwrap()
                .is_none()
        );
    }
    // Clearing both kinds of strategy is represented by an empty candidate
    // batch; no tenant-wide preflight is needed to discover native policy.
    for statement in [
        "UPDATE provider_groups SET routing_strategy = NULL WHERE tenant_id = $1",
        "UPDATE route_groups SET routing_strategy = NULL WHERE tenant_id = $1",
    ] {
        sqlx::query(statement)
            .bind(tenant.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
    }
    assert!(
        db.candidate_group_strategies(tenant, &tuples)
            .await
            .unwrap()
            .is_empty()
    );
}
