use super::*;
use crate::{
    AppState, config::Config, db::UpstreamFailureKind, provider::UpstreamCredential,
    upstream_quota::observations::RoutingQuotaWindow,
};
use serde_json::json;

#[tokio::test]
async fn sqlite_quota_observations_include_fenced_codex_recovery_and_opt_in_groups() {
    let directory = tempfile::tempdir().unwrap();
    verify(Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("quota.db").display()
    )))
    .await;
}

#[tokio::test]
async fn postgres_quota_observations_include_fenced_codex_recovery_and_opt_in_groups() {
    if let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") {
        verify(Config::for_test(url)).await;
    } else {
        assert!(std::env::var_os("CI").is_none(), "PostgreSQL required");
    }
}

async fn verify(config: Config) {
    let state = AppState::initialize(config).await.unwrap();
    let db = &state.db;
    let tenant = format!("quota-test-{}", Uuid::now_v7());
    let key = db
        .create_key(
            CreateKeyInput {
                tenant_external_id: tenant.clone(),
                principal_external_id: "principal".into(),
                alias: "key".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let auth = db
        .authenticate_key(&key.key, state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let account = db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: "account".into(),
                driver: "http-json".into(),
                config: json!({"base_url":"http://127.0.0.1:18081","network_scope":"private"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.clone(),
            public_model: "quota-model".into(),
            upstream_account_id: account.id,
            upstream_model: "quota-model".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();

    let recovering = db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.clone(),
                name: "recovering-codex".into(),
                driver: "http-json".into(),
                config: json!({"base_url":"http://127.0.0.1:18082","network_scope":"private"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver='openai-codex' WHERE id=$1")
        .bind(recovering.id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    db.seed_upstream_account_health(
        recovering.id,
        recovering.credential_generation,
        UpstreamFailureKind::RateLimitedUntil {
            until: 10_000,
            exhausted: true,
        },
    )
    .await
    .unwrap();
    let recovery_targets = db
        .quota_observation_targets(&[], &[], &[], 100, 4)
        .await
        .unwrap();
    assert_eq!(recovery_targets.len(), 1);
    assert_eq!(recovery_targets[0].account_id, recovering.id);
    assert!(recovery_targets[0].recovering_quota);
    let health_updated_at: i64 = sqlx::query_scalar(
        "SELECT updated_at FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(recovering.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let prior_attempt = health_updated_at + 1;
    sqlx::query("INSERT INTO upstream_quota_observations (upstream_account_id,tenant_id,credential_generation,config_revision,last_attempt_at,next_refresh_at) VALUES ($1,$2,$3,$4,$5,$6)")
        .bind(recovering.id.to_string()).bind(recovering.tenant_id.to_string())
        .bind(recovering.credential_generation).bind(recovering.updated_at)
        .bind(prior_attempt).bind(prior_attempt + 300_000)
        .execute(&db.pool).await.unwrap();
    assert!(
        db.quota_observation_targets(&[], &[], &[], prior_attempt + 1, 4)
            .await
            .unwrap()
            .is_empty(),
        "an existing recovery episode respects its persisted retry backoff"
    );
    sqlx::query("UPDATE upstream_account_health SET updated_at=$1 WHERE upstream_account_id=$2")
        .bind(prior_attempt + 2)
        .bind(recovering.id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    let renewed_recovery = db
        .quota_observation_targets(&[], &[], &[], prior_attempt + 3, 4)
        .await
        .unwrap();
    assert_eq!(renewed_recovery.len(), 1);
    assert_eq!(renewed_recovery[0].account_id, recovering.id);
    assert_eq!(renewed_recovery[0].recovery_mark, prior_attempt + 2);

    // Fixture only: no credential is used and no supplier request is made.
    sqlx::query("UPDATE upstream_accounts SET driver='kimi-oauth', config_json=$2 WHERE id=$1")
        .bind(account.id.to_string())
        .bind(
            json!({"base_url":"http://127.0.0.1:18081","network_scope":"private",
            "provider_forward":{"package_id":"test-provider","package_digest":"test-digest"}})
            .to_string(),
        )
        .execute(&db.pool)
        .await
        .unwrap();
    for (enabled, digest, expected) in [
        (0_i64, "test-digest", false),
        (1, "test-digest", true),
        (1, "other-digest", false),
    ] {
        sqlx::query("UPDATE model_routes SET enabled=$1 WHERE id=$2")
            .bind(enabled)
            .bind(route.id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        let bindings = [("kimi-oauth".into(), "test-provider".into(), digest.into())];
        let targets = db
            .quota_observation_targets(&[], &[], &bindings, 100, 4)
            .await
            .unwrap();
        assert_eq!(
            targets
                .iter()
                .filter(|target| target.account_id == account.id)
                .count(),
            usize::from(expected)
        );
        assert!(
            targets
                .iter()
                .any(|target| target.account_id == recovering.id && target.recovering_quota)
        );
    }
    let group = Uuid::now_v7();
    let plugin_id = format!("quota-fixture-{group}");
    sqlx::query("INSERT INTO route_groups (id,tenant_id,name,normalized_name,created_at,updated_at,routing_strategy,routing_priority,strategy_version) VALUES ($1,$2,'quota','quota',1,1,$3,0,1)")
        .bind(group.to_string()).bind(auth.tenant_id.to_string()).bind(json!({"plugin_id":plugin_id,"config":{}}).to_string()).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO model_route_group_memberships (tenant_id,route_group_id,model_route_id,created_at) VALUES ($1,$2,$3,1)")
        .bind(auth.tenant_id.to_string()).bind(group.to_string()).bind(route.id.to_string()).execute(&db.pool).await.unwrap();
    let non_opted_in = db
        .quota_observation_targets(&["not-enabled".into()], &[], &[], 100, 4)
        .await
        .unwrap();
    assert_eq!(non_opted_in.len(), 1);
    assert_eq!(non_opted_in[0].account_id, recovering.id);
    assert!(non_opted_in[0].recovering_quota);
    let recovery_lease = Uuid::now_v7();
    assert!(
        db.claim_quota_observation(
            &renewed_recovery[0],
            recovery_lease,
            prior_attempt + 1,
            prior_attempt + 33,
        )
        .await
        .unwrap(),
        "a new hard-quota episode bypasses the prior observation backoff exactly once"
    );
    db.finish_quota_observation(
        &renewed_recovery[0],
        recovery_lease,
        None,
        prior_attempt + 100,
    )
    .await
    .unwrap();
    assert!(
        !db.claim_quota_observation(
            &renewed_recovery[0],
            Uuid::now_v7(),
            prior_attempt + 3,
            prior_attempt + 34,
        )
        .await
        .unwrap(),
        "the persisted episode mark prevents a faster gateway clock from bypassing twice"
    );
    sqlx::query("DELETE FROM upstream_account_health WHERE upstream_account_id=$1")
        .bind(recovering.id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !db.claim_quota_observation(
            &renewed_recovery[0],
            Uuid::now_v7(),
            prior_attempt + 101,
            prior_attempt + 131,
        )
        .await
        .unwrap(),
        "a stale recovery target cannot probe after the matching health episode is gone"
    );
    let opted_in = db
        .quota_observation_targets(
            std::slice::from_ref(&plugin_id),
            std::slice::from_ref(&plugin_id),
            &[],
            100,
            4,
        )
        .await
        .unwrap();
    assert!(
        opted_in
            .iter()
            .find(|target| target.account_id == account.id)
            .unwrap()
            .allocation_history
    );
    let target = db
        .quota_observation_targets(&[plugin_id], &[], &[], 100, 4)
        .await
        .unwrap()
        .into_iter()
        .find(|target| target.account_id == account.id)
        .unwrap();
    assert!(!target.recovering_quota);
    assert!(!target.allocation_history);
    let lease = Uuid::now_v7();
    assert!(
        db.claim_quota_observation(&target, lease, 100, 130)
            .await
            .unwrap()
    );
    assert!(
        !db.claim_quota_observation(&target, Uuid::now_v7(), 101, 131)
            .await
            .unwrap()
    );
    let reset_at = unix_millis() + 60_000;
    let value = RoutingQuotaObservation {
        account_id: account.id,
        generation: target.generation,
        config_revision: target.config_revision,
        provider: "kimi-oauth".into(),
        ordinary_code_allowance: None,
        started_at: 90,
        observed_at: 100,
        valid_until: reset_at + 10,
        windows: vec![RoutingQuotaWindow {
            id: "summary".into(),
            period_seconds: Some(604800),
            reset_at: Some(reset_at),
            reset_is_estimated: false,
            remaining_fraction: Some(0.5),
            exhausted: Some(false),
        }],
    };
    db.finish_quota_observation(&target, Uuid::now_v7(), Some(&value), 110)
        .await
        .unwrap();
    let candidate = AuthorizedUpstreamCandidate {
        route_id: route.id,
        account_id: account.id,
        driver: "kimi-oauth".into(),
        upstream_model: "fixture-model".into(),
        transport_revision: target.config_revision,
        credential_generation: target.generation,
    };
    let candidates = [candidate];
    assert!(
        db.routing_quota_observations(auth.tenant_id, &candidates, 105)
            .await
            .unwrap()
            .is_empty()
    );
    db.finish_quota_observation(&target, lease, Some(&value), 110)
        .await
        .unwrap();
    let held = db.hold_group_snapshot_pool_for_tests().await;
    let mut wrong_provider = candidates.clone();
    wrong_provider[0].driver = "other".into();
    let mut valid = Box::pin(db.routing_quota_observations(auth.tenant_id, &candidates, 105));
    let mut reset = Box::pin(db.routing_quota_observations(auth.tenant_id, &candidates, reset_at));
    let mut mismatch =
        Box::pin(db.routing_quota_observations(auth.tenant_id, &wrong_provider, 105));
    assert!(futures_util::poll!(&mut valid).is_pending());
    assert!(futures_util::poll!(&mut reset).is_pending());
    assert!(futures_util::poll!(&mut mismatch).is_pending());
    assert_eq!(db.pool.group_reads.quota.lock().unwrap().len(), 1);
    for connection in held {
        connection.finish();
    }
    let (valid, reset, mismatch) = tokio::join!(valid, reset, mismatch);
    assert_eq!(valid.unwrap().len(), 1);
    assert!(reset.unwrap().is_empty());
    assert!(mismatch.unwrap().is_empty());
    assert_eq!(
        db.routing_quota_observations(auth.tenant_id, &candidates, 105)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        db.routing_quota_observations(Uuid::now_v7(), &candidates, 105)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.routing_quota_observations(auth.tenant_id, &candidates, reset_at)
            .await
            .unwrap()
            .is_empty()
    );
    let metadata = db
        .quota_window_metadata(&[account.id], &tenant)
        .await
        .unwrap();
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].provider, "kimi-oauth");
    assert_eq!(metadata[0].windows[0].id, "summary");
    assert_eq!(metadata[0].windows[0].period_seconds, Some(604800));
    assert!(
        db.quota_window_metadata(&[account.id], "other-tenant")
            .await
            .unwrap()
            .is_empty()
    );
    let failure_lease = Uuid::now_v7();
    assert!(
        db.claim_quota_observation(&target, failure_lease, 111, 141)
            .await
            .unwrap()
    );
    db.finish_quota_observation(&target, failure_lease, None, 150)
        .await
        .unwrap();
    assert_eq!(
        db.routing_quota_observations(auth.tenant_id, &candidates, 112)
            .await
            .unwrap()
            .len(),
        1,
        "a failed background attempt cannot erase an accepted success"
    );
    assert!(
        db.routing_quota_observations(auth.tenant_id, &candidates, value.valid_until)
            .await
            .unwrap()
            .is_empty(),
        "failure does not extend the accepted observation validity"
    );
    let retained_valid_until: i64 = sqlx::query_scalar(
        "SELECT valid_until FROM upstream_quota_observations WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(retained_valid_until, value.valid_until);
    let stale_lease = Uuid::now_v7();
    assert!(
        db.claim_quota_observation(&target, stale_lease, 151, 181)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE upstream_accounts SET updated_at=updated_at+1,credential_generation=credential_generation+1 WHERE id=$1").bind(account.id.to_string()).execute(&db.pool).await.unwrap();
    db.finish_quota_observation(&target, stale_lease, Some(&value), 160)
        .await
        .unwrap();
    assert!(
        db.routing_quota_observations(auth.tenant_id, &candidates, 155)
            .await
            .unwrap()
            .is_empty()
    );
    let metadata = db
        .quota_window_metadata(&[account.id], &tenant)
        .await
        .unwrap();
    assert!(metadata[0].windows.is_empty());
    assert!(db.supports_quota_history());
    verify_scoped_supplier_usage_recovery(db, &tenant, state.config.key_pepper.as_bytes()).await;
}

const WEEK_MS: i64 = 604_800_000;

// Live publication rejects expired resets. Use the history writer for closed
// weeks and the real worker lease for the still-open week.
async fn record_closed_week(
    db: &Database,
    tenant: Uuid,
    current: &RoutingQuotaObservation,
    reset: i64,
    opening: f64,
    closing: f64,
) {
    let mut first = current.clone();
    first.ordinary_code_allowance = None;
    first.started_at = reset - WEEK_MS;
    first.observed_at = first.started_at;
    first.valid_until = reset;
    first.windows[0].reset_at = Some(reset);
    first.windows[0].remaining_fraction = Some(opening);
    let mut last = first.clone();
    last.started_at = reset - 2;
    last.observed_at = reset - 1;
    last.windows[0].remaining_fraction = Some(closing);
    let mut tx = db.begin_write_transaction().await.unwrap();
    for sample in [&first, &last, &last, &first] {
        history::record(&mut tx, tenant, sample).await.unwrap();
    }
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        // The primary key alone cannot detect redundant rewrites on replay.
        let writes: (i64, i64) = sqlx::query_as(
            "SELECT n_tup_ins,n_tup_upd FROM pg_stat_xact_user_tables
             WHERE relid='upstream_quota_history'::regclass",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(writes, (1, 1));
    }
    tx.commit().await.unwrap();
}

pub(in crate::db) async fn verify_scoped_supplier_usage_recovery(
    db: &Database,
    tenant: &str,
    pepper: &[u8],
) {
    use crate::upstream_quota::observations::OrdinaryCodeAllowance;
    let account = db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: "supplier-only-recovery".into(),
                driver: "http-json".into(),
                config: json!({"base_url":"http://127.0.0.1:18083","network_scope":"private"}),
                credential: UpstreamCredential::None,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            pepper,
        )
        .await
        .unwrap();
    sqlx::query("UPDATE upstream_accounts SET driver='openai-codex' WHERE id=$1")
        .bind(account.id.to_string())
        .execute(&db.pool)
        .await
        .unwrap();
    // Leave a distinct timestamp for the late worker even in the same clock tick.
    let now = unix_millis() - 1;
    let started_at = now - 100;
    for (model, scope, generation, revision, failed_at) in [
        (
            "covered",
            "ordinary_code",
            account.credential_generation,
            account.updated_at,
            started_at - 1,
        ),
        (
            "during-read",
            "ordinary_code",
            account.credential_generation,
            account.updated_at,
            started_at + 1,
        ),
        (
            "review",
            "code_review",
            account.credential_generation,
            account.updated_at,
            started_at - 1,
        ),
        (
            "specific",
            "model_specific",
            account.credential_generation,
            account.updated_at,
            started_at - 1,
        ),
        (
            "old-generation",
            "ordinary_code",
            account.credential_generation - 1,
            account.updated_at,
            started_at - 1,
        ),
        (
            "old-revision",
            "ordinary_code",
            account.credential_generation,
            account.updated_at - 1,
            started_at - 1,
        ),
    ] {
        sqlx::query("INSERT INTO upstream_supplier_availability (upstream_account_id,upstream_model,credential_generation,transport_revision,failure_kind,reset_at,reset_source,observed_at,request_id,capacity_scope,hard_observed_at,reset_observed_at) VALUES ($1,$2,$3,$4,'quota_exhausted',$5,'provider_reset',$6,'fixture',$7,$6,$6)")
            .bind(account.id.to_string()).bind(model).bind(generation).bind(revision)
            .bind(now + 86_400_000).bind(failed_at).bind(scope).execute(&db.pool).await.unwrap();
    }
    // Old writers/migrated rows have no proved capacity scope; the default must
    // remain unknown rather than becoming account-wide evidence.
    sqlx::query("INSERT INTO upstream_supplier_availability (upstream_account_id,upstream_model,credential_generation,transport_revision,failure_kind,reset_at,reset_source,observed_at,request_id) VALUES ($1,'unknown',$2,$3,'quota_exhausted',$4,'provider_reset',$5,'legacy-fixture')")
        .bind(account.id.to_string()).bind(account.credential_generation).bind(account.updated_at)
        .bind(now + 86_400_000).bind(started_at - 1).execute(&db.pool).await.unwrap();
    let target = db
        .quota_observation_targets(&[], &[], &[], now, 100)
        .await
        .unwrap()
        .into_iter()
        .find(|target| target.account_id == account.id)
        .unwrap();
    assert!(
        target.recovering_quota,
        "scoped-only failures need independent quota recovery"
    );
    let lease = Uuid::now_v7();
    assert!(
        db.claim_quota_observation(&target, lease, now, now + 30_000)
            .await
            .unwrap()
    );
    sqlx::query("INSERT INTO upstream_account_health (upstream_account_id,credential_generation,transport_revision,consecutive_failures,cooldown_until,probe_lease_until,last_failure_kind,updated_at) VALUES ($1,$2,$3,1,$4,0,'quota_exhausted',$5)")
        .bind(account.id.to_string()).bind(account.credential_generation).bind(account.updated_at)
        .bind(now+86_400_000).bind(started_at-1).execute(&db.pool).await.unwrap();
    let route = db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.into(),
            public_model: "quota-recovery-contract".into(),
            upstream_account_id: account.id,
            upstream_model: "covered".into(),
            protocol: "openai".into(),
            priority: 0,
        })
        .await
        .unwrap();
    let key = db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "recovery-contract".into(),
                alias: "recovery-contract".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            pepper,
        )
        .await
        .unwrap();
    let tenant_id = db
        .authenticate_key(&key.key, pepper)
        .await
        .unwrap()
        .tenant_id;
    let selection = RouteSelectionOptions {
        request_endpoint: None,
        upstream_account_hint: None,
        avoid_route_account: None,
        selection_seed: Uuid::now_v7(),
    };
    assert!(
        db.list_authorized_upstream_candidates_with_hint(
            key.key_id,
            tenant_id,
            "quota-recovery-contract",
            "openai",
            selection,
        )
        .await
        .unwrap()
        .is_empty(),
        "same-source legacy and scoped exhaustion blocks actual dispatch"
    );
    let fence = db
        .upstream_quota_recovery_fence(
            account.id,
            account.credential_generation,
            account.updated_at,
        )
        .await
        .unwrap()
        .expect("current exhausted quota has a recovery fence");
    assert_eq!(fence.consecutive_failures, 1);
    assert_eq!(fence.updated_at, started_at - 1);
    for (generation, revision) in [
        (account.credential_generation + 1, account.updated_at),
        (account.credential_generation, account.updated_at + 1),
    ] {
        assert!(
            db.upstream_quota_recovery_fence(account.id, generation, revision)
                .await
                .unwrap()
                .is_none()
        );
    }
    let value = RoutingQuotaObservation {
        account_id: account.id,
        generation: account.credential_generation,
        config_revision: account.updated_at,
        provider: "openai-codex".into(),
        started_at,
        observed_at: now - 10,
        valid_until: now + 30_000,
        windows: vec![RoutingQuotaWindow {
            id: "code:primary_window".into(),
            period_seconds: Some(604800),
            reset_at: Some(now + 86_400_000),
            reset_is_estimated: false,
            remaining_fraction: Some(0.98),
            exhausted: Some(false),
        }],
        ordinary_code_allowance: Some(OrdinaryCodeAllowance {
            started_at,
            window_ids: vec!["code:primary_window".into()],
            legacy_fence: Some((fence.consecutive_failures, fence.updated_at)),
        }),
    };
    // A concurrent rejection in the same millisecond or a new probe lease
    // invalidates the observation's permission to clear the legacy row.
    for (failures, lease_until) in [(2_i64, 0_i64), (1, i64::MAX)] {
        let mut raced = db.begin_write_transaction().await.unwrap();
        sqlx::query(
            "UPDATE upstream_account_health SET consecutive_failures=$2, probe_lease_until=$3
             WHERE upstream_account_id=$1",
        )
        .bind(account.id.to_string())
        .bind(failures)
        .bind(lease_until)
        .execute(&mut *raced)
        .await
        .unwrap();
        db.publish_accepted_quota_observation(&mut raced, &value)
            .await
            .unwrap();
        let retained: i64 = sqlx::query_scalar(
            "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
        )
        .bind(account.id.to_string())
        .fetch_one(&mut *raced)
        .await
        .unwrap();
        assert_eq!(retained, failures);
        raced.rollback().await.unwrap();
    }
    if db.original_worker_schema() {
        assert!(!db.supports_quota_history());
        db.finish_quota_observation(&target, lease, Some(&value), now + 10_000)
            .await
            .unwrap();
        let stored: String = sqlx::query_scalar(
            "SELECT observation_json FROM upstream_quota_observations
             WHERE upstream_account_id=$1 AND tenant_id=$2 AND lease_id IS NULL",
        )
        .bind(account.id.to_string())
        .bind(tenant_id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(stored, serde_json::to_string(&value).unwrap());
        let cleared: Vec<String> = sqlx::query_scalar(
            "SELECT upstream_model FROM upstream_supplier_availability
             WHERE upstream_account_id=$1 AND failure_kind='available'",
        )
        .bind(account.id.to_string())
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(cleared, ["covered"]);
        assert_eq!(
            db.list_authorized_upstream_candidates_with_hint(
                key.key_id,
                tenant_id,
                "quota-recovery-contract",
                "openai",
                selection,
            )
            .await
            .unwrap()
            .len(),
            1
        );
        return;
    }
    // Publication and both recovery fields share the caller transaction.
    // Aborting after every mutation must retain the original lease and blockers.
    let mut aborted = db.begin_write_transaction().await.unwrap();
    db.publish_accepted_quota_observation(&mut aborted, &value)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM upstream_quota_history WHERE upstream_account_id=$1",
        )
        .bind(account.id.to_string())
        .fetch_one(&mut *aborted)
        .await
        .unwrap(),
        1
    );
    aborted.rollback().await.unwrap();
    let unpublished: Option<String> = sqlx::query_scalar(
        "SELECT observation_json FROM upstream_quota_observations WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        unpublished.is_none(),
        "aborted publication cannot leak a routing observation"
    );
    assert!(
        db.list_authorized_upstream_candidates_with_hint(
            key.key_id,
            tenant_id,
            "quota-recovery-contract",
            "openai",
            selection,
        )
        .await
        .unwrap()
        .is_empty(),
        "aborted recovery retains the dispatch blockers"
    );
    let live_start = value.windows[0].reset_at.unwrap() - WEEK_MS;
    let previous_reset = live_start - WEEK_MS;
    record_closed_week(db, tenant_id, &value, previous_reset, 0.41, 0.07).await;
    record_closed_week(db, tenant_id, &value, live_start, 0.96, 0.14).await;
    db.finish_quota_observation(&target, lease, Some(&value), now + 10_000)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_quota_history WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(count, 3, "one row per week for the same account and window");
    if matches!(db.backend, DatabaseBackend::PostgreSql) {
        let current: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_quota_history h
             JOIN upstream_quota_observations o USING (tenant_id,upstream_account_id)
             WHERE h.upstream_account_id=$1 AND h.window_start=$2 AND h.window_id=$3
               AND h.xmin=o.xmin AND h.observed_at=o.observed_at AND o.lease_id IS NULL
               AND (h.observation_json::jsonb - 'first_observation')=o.observation_json::jsonb",
        )
        .bind(account.id.to_string())
        .bind(live_start)
        .bind(&value.windows[0].id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            current, 1,
            "worker must commit routing and history together"
        );
    }
    // Yesterday at 12:30 UTC: two partial hours surround complete hours.
    // Each fact also contributes to both rollups, so double counts are visible.
    let reset = now / 86_400_000 * 86_400_000 - 41_400_000;
    let mut past = value.clone();
    past.started_at = reset - 500;
    past.observed_at = reset - 100;
    past.valid_until = reset;
    past.windows.push(RoutingQuotaWindow {
        id: "code:secondary_window".into(),
        period_seconds: Some(18_000),
        reset_at: Some(reset),
        reset_is_estimated: false,
        remaining_fraction: Some(0.32),
        exhausted: None,
    });
    past.windows.push(RoutingQuotaWindow {
        id: "two-day".into(),
        period_seconds: Some(172_800),
        ..past.windows[1].clone()
    });
    // A valid short window does not validate its sibling weekly readings.
    for (id, at, estimated, remaining) in [
        ("estimated", Some(reset), true, Some(0.5)),
        ("unknown-reset", None, false, Some(0.5)),
        ("next-week", Some(reset + 604_800_000), false, Some(0.5)),
        ("unknown-balance", Some(reset), false, None),
    ] {
        past.windows.push(RoutingQuotaWindow {
            id: id.into(),
            reset_at: at,
            reset_is_estimated: estimated,
            remaining_fraction: remaining,
            ..past.windows[0].clone()
        });
    }
    let mut tx = db.begin_write_transaction().await.unwrap();
    let mut opening = past.clone();
    opening.observed_at -= 86_400_000;
    opening.started_at -= 86_400_000;
    opening.windows[2].remaining_fraction = Some(0.91);
    history::record(&mut tx, tenant_id, &opening).await.unwrap();
    history::record(&mut tx, tenant_id, &past).await.unwrap();
    past.observed_at += 50;
    past.windows[1].remaining_fraction = None;
    past.windows[0].remaining_fraction = Some(0.77);
    history::record(&mut tx, tenant_id, &past).await.unwrap();
    past.observed_at -= 150;
    past.windows[1].remaining_fraction = Some(0.12);
    history::record(&mut tx, tenant_id, &past).await.unwrap();
    let boundary = previous_reset - reset;
    // Flat, undiscounted rate in each currency: 1 micro per input token,
    // 2 per output token. Feed the settlement price and the same usage to facts.
    let price = UsageReservation {
        id: Uuid::now_v7(),
        account_id: key.account_id,
        key_id: key.key_id,
        enforcement_mode: EnforcementMode::Prepaid,
        reserved_micros: 256,
        input_micros_per_million: 1_000_000,
        output_micros_per_million: 2_000_000,
        price_tiers: vec![],
        rate_window_start: 0,
        reserved_tokens: 128,
    };
    for (offset, currency, input_tokens, output_tokens) in [
        (boundary - WEEK_MS - 1, "USD", 31, 35),
        (boundary - WEEK_MS, "USD", 7, 5),
        (boundary - 86_400_000, "EUR", 9, 7),
        (boundary - 1, "USD", 3, 8),
        (boundary, "USD", 17, 43),
        (-172_800_000, "USD", 5, 3),
        (-86_400_000, "USD", 7, 3),
        (-18_000_000, "USD", 1, 1),
        (-16_200_000, "USD", 3, 2), // 08:00: first complete hour
        (-1_800_000, "USD", 5, 2),  // 12:00: start of the final partial hour
        (-1, "USD", 2, 1),
        (-2, "EUR", 3, 1),
        (0, "USD", 4, 2),
    ] {
        let usage = TokenUsage {
            input_tokens,
            output_tokens,
            ..Default::default()
        };
        let amount = crate::db::requests::price_token_usage(&price, &usage).unwrap();
        if offset == boundary {
            assert_eq!(amount, 103, "reset instant: 17 × 1 + 43 × 2 micro-USD");
        }
        let request_id = Uuid::now_v7().to_string();
        sqlx::query("INSERT INTO request_stats_facts
            (request_id,tenant_id,key_id,created_at,model,protocol,status_class,error_code,
             upstream_account_id,model_route_id,duration_ms,input_tokens,output_tokens,currency,cost_micros)
            VALUES ($1,$2,$3,$4,'example','openai','success','',$5,$6,1,$7,$8,$9,$10)")
            .bind(&request_id).bind(tenant_id.to_string()).bind(key.key_id.to_string())
            .bind(reset+offset).bind(account.id.to_string()).bind(route.id.to_string())
            .bind(input_tokens).bind(output_tokens)
            .bind(currency).bind(amount).execute(&mut *tx).await.unwrap();
        crate::db::requests::project_request_usage_fixture(&mut tx, &request_id)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let rows = db
        .quota_history(tenant, &[account.id], reset, now + 86_400_001)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row["weekly"].as_array().unwrap().len(), 1);
    }
    assert_eq!(rows[1]["window_id"], "two-day");
    assert_eq!(rows[1]["observed_at"], reset - 50);
    assert_eq!(
        rows[1]["first_observation"],
        json!({
            "observed_at": opening.observed_at, "remaining_fraction": 0.91,
            "weekly": [{"id":"code:primary_window", "reset_at":now + 86_400_000,
                        "remaining_fraction":0.98}]
        })
    );
    assert_eq!(rows[1]["weekly"][0]["remaining_fraction"], 0.77);
    assert_eq!(
        rows[1]["costs"],
        json!([
            {"model":"example","currency":"EUR","requests":1,"cost_micros":5},
            {"model":"example","currency":"USD","requests":6,"cost_micros":47}
        ])
    );
    assert_eq!(rows[0]["remaining_fraction"], 0.32);
    assert_eq!(rows[0]["first_observation"]["observed_at"], reset - 100);
    assert_eq!(rows[0]["first_observation"]["remaining_fraction"], 0.32);
    assert_eq!(rows[0]["weekly"][0]["remaining_fraction"], 0.98);
    assert_eq!(
        rows[0]["costs"],
        json!([
            {"model":"example","currency":"EUR","requests":1,"cost_micros":5},
            {"model":"example","currency":"USD","requests":4,"cost_micros":23}
        ])
    );
    assert!(
        db.quota_history("other", &[account.id], reset, now)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.quota_history(tenant, &[account.id], reset - 1, reset)
            .await
            .unwrap()
            .is_empty()
    );
    // A pre-upgrade row has latest evidence only. Refresh cannot infer its first.
    let mut tx = db.begin_write_transaction().await.unwrap();
    // An incompatible optional field cannot hide the usable latest sample.
    let mut incompatible = serde_json::to_value(&past).unwrap();
    incompatible["first_observation"] = json!({"windows":[]});
    for (id, at, evidence) in [
        (
            "two-day",
            opening.observed_at,
            serde_json::to_value(&opening).unwrap(),
        ),
        ("code:secondary_window", past.observed_at, incompatible),
    ] {
        sqlx::query(
            "UPDATE upstream_quota_history SET observation_json=$1, observed_at=$2
             WHERE tenant_id=$3 AND upstream_account_id=$4 AND reset_at=$5 AND window_id=$6",
        )
        .bind(evidence.to_string())
        .bind(at)
        .bind(tenant_id.to_string())
        .bind(account.id.to_string())
        .bind(reset)
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    history::record(&mut tx, tenant_id, &past).await.unwrap();
    tx.commit().await.unwrap();
    let refreshed = db
        .quota_history(tenant, &[account.id], reset, reset + 1)
        .await
        .unwrap();
    assert_eq!(refreshed.len(), 2);
    assert_eq!(refreshed[0]["remaining_fraction"], 0.12);
    for row in refreshed {
        assert_eq!(row["observed_at"], past.observed_at);
        assert_eq!(row.get("first_observation"), Some(&serde_json::Value::Null));
    }
    let legacy: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        legacy, 0,
        "same accepted proof clears the fenced legacy blocker atomically"
    );
    let dispatched = db
        .list_authorized_upstream_candidates_with_hint(
            key.key_id,
            tenant_id,
            "quota-recovery-contract",
            "openai",
            selection,
        )
        .await
        .unwrap();
    assert_eq!(
        dispatched.len(),
        1,
        "accepted proof restores actual dispatch"
    );
    assert_eq!(dispatched[0].account_id, account.id);
    let mut newer = value.clone();
    newer.started_at = started_at + 10;
    newer.observed_at = now;
    newer.valid_until = now + 40_000;
    newer.windows[0].remaining_fraction = Some(0.88);
    let old_background_lease = Uuid::now_v7();
    let live_reset = value.windows[0].reset_at.unwrap();
    sqlx::query("UPDATE upstream_quota_observations SET lease_id=$2,lease_until=$3 WHERE upstream_account_id=$1")
        .bind(account.id.to_string()).bind(old_background_lease.to_string()).bind(live_reset).execute(&db.pool).await.unwrap();
    db.publish_manual_quota_observation(&newer).await.unwrap();
    let evidence: String = sqlx::query_scalar(
        "SELECT observation_json FROM upstream_quota_history WHERE upstream_account_id=$1 AND reset_at=$2",
    )
    .bind(account.id.to_string())
    .bind(now + 86_400_000)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let saved: RoutingQuotaObservation = serde_json::from_str(&evidence).unwrap();
    assert_eq!(saved.observed_at, now);
    assert_eq!(saved.windows[0].remaining_fraction, Some(0.88));
    let history: serde_json::Value = serde_json::from_str(&evidence).unwrap();
    assert_eq!(
        history["first_observation"]["observed_at"],
        value.observed_at
    );
    assert_eq!(history["first_observation"]["remaining_fraction"], 0.98);
    let mut rejected = newer.clone();
    rejected.started_at += 1;
    rejected.observed_at = now;
    rejected.valid_until = now;
    db.publish_manual_quota_observation(&rejected)
        .await
        .unwrap();
    rejected.valid_until = newer.valid_until;
    rejected.provider = "kimi-oauth".into();
    db.publish_manual_quota_observation(&rejected)
        .await
        .unwrap();
    let retained_lease: Option<String> = sqlx::query_scalar(
        "SELECT lease_id FROM upstream_quota_observations WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        retained_lease,
        Some(old_background_lease.to_string()),
        "manual publication never steals a background lease"
    );
    let mut late_old = value.clone();
    late_old.observed_at = unix_millis();
    late_old.valid_until = live_reset;
    late_old.windows[0].remaining_fraction = Some(0.01);
    assert!(late_old.started_at < newer.started_at && late_old.observed_at > newer.observed_at);
    db.finish_quota_observation(&target, old_background_lease, Some(&late_old), now + 10_000)
        .await
        .unwrap();
    let finished_at = unix_millis();
    assert!(late_old.valid_until > finished_at && valid_windows(&late_old, finished_at));
    let (accepted, retained_history): (i64, String) = sqlx::query_as(
        "SELECT o.observed_at,h.observation_json FROM upstream_quota_observations o
         JOIN upstream_quota_history h USING (tenant_id,upstream_account_id)
         WHERE o.upstream_account_id=$1 AND h.reset_at=$2 AND h.window_id=$3
           AND o.lease_id IS NULL AND o.lease_until=0",
    )
    .bind(account.id.to_string())
    .bind(live_reset)
    .bind(&value.windows[0].id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        retained_history, evidence,
        "late worker changed live history"
    );
    assert_eq!(
        accepted, now,
        "older publication cannot replace newer authority"
    );
    let accepted_json: String = sqlx::query_scalar(
        "SELECT observation_json FROM upstream_quota_observations WHERE upstream_account_id=$1",
    )
    .bind(account.id.to_string())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let accepted_value: RoutingQuotaObservation = serde_json::from_str(&accepted_json).unwrap();
    assert_eq!(accepted_value.started_at, newer.started_at);
    assert_eq!(
        accepted_value.windows[0].remaining_fraction,
        Some(0.88),
        "late older supplier read cannot overwrite newer manual windows"
    );
    // Both closed weeks survive the live refresh and late worker. The reset
    // instant belongs to the second week only (history is newest first).
    let closed = db
        .quota_history(tenant, &[account.id], previous_reset, live_start + 1)
        .await
        .unwrap();
    assert_eq!(closed.len(), 2);
    for (week, end, opening, closing) in [
        (&closed[0], live_start, 0.96, 0.14),
        (&closed[1], previous_reset, 0.41, 0.07),
    ] {
        assert_eq!(week["window_id"], "code:primary_window");
        assert_eq!(week["period_seconds"], 604_800);
        assert_eq!(week["reset_at"], end);
        assert_eq!(
            week["first_observation"],
            json!({
                "observed_at": end - WEEK_MS, "remaining_fraction": opening,
                "weekly": [{"id":"code:primary_window", "reset_at":end,
                            "remaining_fraction":opening}]
            })
        );
        assert_eq!(week["observed_at"], end - 1);
        assert_eq!(week["remaining_fraction"], closing);
        assert_eq!(week["weekly"].as_array().unwrap().len(), 1);
        assert_eq!(week["weekly"][0]["reset_at"], end);
        assert_eq!(week["weekly"][0]["remaining_fraction"], closing);
    }
    assert_eq!(
        closed[0]["costs"],
        json!([{"model":"example","currency":"USD","requests":1,"cost_micros":103}])
    );
    assert_eq!(
        closed[1]["costs"],
        json!([
            {"model":"example","currency":"EUR","requests":1,"cost_micros":23},
            {"model":"example","currency":"USD","requests":2,"cost_micros":36}
        ])
    );
    let rows = sqlx::query("SELECT upstream_model,failure_kind,capacity_scope,request_id FROM upstream_supplier_availability WHERE upstream_account_id=$1")
        .bind(account.id.to_string()).fetch_all(&db.pool).await.unwrap();
    assert_eq!(rows.len(), 7);
    for row in rows {
        let model: String = row.get("upstream_model");
        assert_eq!(
            row.get::<String, _>("failure_kind"),
            if model == "covered" {
                "available"
            } else {
                "quota_exhausted"
            },
            "scope/time fence for {model}"
        );
        assert_eq!(
            row.get::<String, _>("request_id"),
            if model == "unknown" {
                "legacy-fixture"
            } else {
                "fixture"
            }
        );
        if model == "unknown" {
            assert_eq!(row.get::<String, _>("capacity_scope"), "unknown");
        }
    }
    let decisions = db
        .supplier_availability_decisions(account.id)
        .await
        .unwrap();
    assert_eq!(
        decisions.len(),
        5,
        "presentation excludes other generation/revision facts"
    );
    for decision in decisions {
        assert_eq!(
            decision.dispatch_eligible,
            decision.upstream_model == "covered",
            "shared scheduling decision for {}",
            decision.upstream_model
        );
    }
    db.migrate().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM upstream_supplier_availability WHERE upstream_account_id=$1"
        )
        .bind(account.id.to_string())
        .fetch_one(&db.pool)
        .await
        .unwrap(),
        7,
        "migration replay retains all facts"
    );
    verify_reported_weeks(db, tenant, tenant_id, accepted_value, reset).await;
}

async fn verify_reported_weeks(
    db: &Database,
    tenant: &str,
    tenant_id: Uuid,
    mut sample: RoutingQuotaObservation,
    billed_end: i64,
) {
    let end = unix_millis() - 3_600_000;
    let previous_end = billed_end - 86_400_000;
    let mut tx = db.begin_write_transaction().await.unwrap();
    // A new reset appears before the old one is due. The open neighbors
    // are outside the requested reset range.
    for (id, reset, seen, left) in [
        ("changed", end, end - 120_000, 0.42),
        ("changed", end, end - 60_000, 0.28),
        ("changed", end + 86_400_000, end - 30_000, 0.78),
        ("adjacent", end, end - 1, 0.37),
        ("adjacent", end + 604_800_000, end, 0.81),
        ("missing", end, end - 1, 0.59),
        ("gap", end, end - 1, 0.25),
        ("gap", end + 604_801_000, end + 1_000, 0.63),
        // The previous week overlaps; the next starts exactly at the billed boundary.
        ("billed", previous_end, previous_end - 1, 0.31),
        ("billed", billed_end, billed_end - 1, 0.24),
        ("billed", billed_end + 604_800_000, billed_end, 0.93),
    ] {
        sample.started_at = seen - 1;
        sample.observed_at = seen;
        sample.valid_until = reset;
        sample.windows = vec![RoutingQuotaWindow {
            id: id.into(),
            period_seconds: Some(604_800),
            reset_at: Some(reset),
            reset_is_estimated: false,
            remaining_fraction: Some(left),
            exhausted: None,
        }];
        history::record(&mut tx, tenant_id, &sample).await.unwrap();
    }
    tx.commit().await.unwrap();
    let rows = db
        .quota_history(tenant, &[sample.account_id], end, end + 1)
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    let row = |id: &str| rows.iter().find(|r| r["window_id"] == id).unwrap();
    let changed = row("changed");
    assert_eq!(changed["weekly_discontinuity"], "overlap");
    assert_eq!(changed["reset_at"], end);
    assert_eq!(changed["observed_at"], end - 60_000);
    assert_eq!(changed["remaining_fraction"], 0.28);
    assert_eq!(changed["first_observation"]["remaining_fraction"], 0.42);
    assert_eq!(changed["weekly"][0]["remaining_fraction"], 0.28);
    assert_eq!(row("gap")["weekly_discontinuity"], "gap");
    for id in ["adjacent", "missing"] {
        assert_eq!(row(id).get("weekly_discontinuity"), Some(&json!(null)));
    }
    let billed = db
        .quota_history(tenant, &[sample.account_id], billed_end, billed_end + 1)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r["window_id"] == "billed")
        .unwrap();
    assert_eq!(billed["weekly_discontinuity"], "overlap");
    // Keep the overlapping usage, but exclude the 8 micro-USD at the boundary.
    assert_eq!(
        billed["costs"],
        json!([
            {"model":"example","currency":"EUR","requests":1,"cost_micros":5},
            {"model":"example","currency":"USD","requests":6,"cost_micros":47}
        ])
    );
}
