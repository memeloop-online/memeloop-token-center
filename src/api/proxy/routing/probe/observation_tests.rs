use super::*;

#[tokio::test]
async fn customer_success_preserves_health_and_independent_probe_history() {
    let (state, _directory) = crate::api::tests::test_state().await;
    let pool = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    let tenant = Uuid::now_v7();
    let account = Uuid::now_v7();
    sqlx::query("INSERT INTO tenants (id,external_id,created_at) VALUES ($1,$1,0)")
        .bind(tenant.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO upstream_accounts (id,tenant_id,name,driver,auth_kind,config_json,status,credential_generation,created_at,updated_at) VALUES ($1,$2,'observe fixture','http-json','none','{}','active',1,0,0)")
        .bind(account.to_string()).bind(tenant.to_string()).execute(&pool).await.unwrap();
    state
        .db
        .seed_upstream_account_health(account, 1, UpstreamFailureKind::Connection)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO upstream_service_probes (upstream_account_id, status, error_code, latency_ms, checked_at)
         VALUES ($1, 'unhealthy', 'upstream_unavailable', 1, 1)",
    )
    .bind(account.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let request_id = Uuid::now_v7();
    let mut guard = UpstreamAttemptGuard::new(&state, request_id, Uuid::now_v7(), account, 1, 0);
    guard.complete(UpstreamAttemptTerminal::Succeeded);
    state.routing_persistence.drain_for_test().await;
    let failures: i64 = sqlx::query_scalar(
        "SELECT consecutive_failures FROM upstream_account_health WHERE upstream_account_id=$1",
    )
    .bind(account.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failures, 1);
    let status: String = sqlx::query_scalar(
        "SELECT status FROM upstream_service_probes WHERE upstream_account_id = $1",
    )
    .bind(account.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "unhealthy");
    let probe = state
        .db
        .upstream_service_probe(account)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(probe["checked_at"], 1);
    assert_eq!(probe["status"], "unknown");
    assert_eq!(probe["source"], "legacy_unverified");
    assert_eq!(
        probe["historical_result"]["error_code"],
        "upstream_unavailable"
    );
    assert_eq!(probe["historical_result"]["latency_ms"], 1);
    assert!(
        state
            .db
            .upstream_service_probes_due(0, 1, 32)
            .await
            .unwrap()
            .contains(&account)
    );
    pool.close().await;
}
