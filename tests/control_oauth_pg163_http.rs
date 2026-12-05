//! Existing isolated PG163 fixture only: no provisioning and no migrations.
//! Cursor's configurable loopback endpoint tests the real HTTP/CAS contract.
//! Native Kimi fixed-endpoint dispatch certainty is covered by its existing lib tests.
use futures_util::FutureExt;
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{CreateServiceTokenInput, CreateUpstreamAccountInput},
    provider::{UpstreamAccountView, UpstreamCredential, seal_credential},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use std::{panic::AssertUnwindSafe, time::Duration};
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const SNAPSHOT_QUERIES: &[&str] = &[
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM schema_migrations t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM tenants t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM upstream_accounts t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM upstream_credentials t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM upstream_oauth_refresh_leases t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM credential_rotation_replays t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM service_principals t) records",
    "SELECT COALESCE(jsonb_agg(v ORDER BY v::text), '[]'::jsonb)::text FROM (SELECT to_jsonb(t) AS v FROM service_credentials t) records",
];

async fn snapshot(pool: &PgPool) -> Vec<String> {
    let mut result = Vec::new();
    for &query in SNAPSHOT_QUERIES {
        // Compare complete fixed-table snapshots privately without printing credentials.
        result.push(sqlx::query_scalar(query).fetch_one(pool).await.unwrap());
    }
    result
}

async fn assert_163(pool: &PgPool) {
    let receipt: (i64, i64) = sqlx::query_as(
        "SELECT MAX(version), COUNT(*) FILTER (WHERE version = 163) FROM schema_migrations",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        receipt,
        (163, 1),
        "requires the existing isolated PG163 fixture"
    );
}

fn credential(version: u8) -> UpstreamCredential {
    UpstreamCredential::OAuth {
        access_token: format!("synthetic-cursor-access-{version}"),
        refresh_token: Some("synthetic-cursor-refresh".into()),
        expires_at: Some(4_102_444_800_000),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: None,
        proxy_url: None,
        proxy_network_scope: None,
    }
}

async fn account(state: &AppState, tenant: &str, name: &str, mock: &str) -> UpstreamAccountView {
    state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: name.into(),
                driver: "http-json".into(),
                config: json!({"base_url": mock}),
                credential: credential(1),
                oauth_session_id: Some(Uuid::now_v7()),
                oauth_driver: Some("cursor".into()),
                oauth_refresh_url: Some(format!("{mock}/refresh")),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap()
}

async fn claim_pending(state: &AppState, pool: &PgPool, account: Uuid, key: &str) {
    state
        .db
        .claim_upstream_oauth_refresh(account, key, state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    state
        .db
        .mark_upstream_oauth_refresh_request_started(account, key)
        .await
        .unwrap();
    let encrypted = seal_credential(&credential(2), state.config.key_pepper.as_bytes()).unwrap();
    let changed = sqlx::query("UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext=$1, pending_expires_at=$2 WHERE account_id=$3 AND idempotency_key=$4")
        .bind(encrypted).bind(4_102_444_800_000_i64).bind(account.to_string()).bind(key)
        .execute(pool).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
}

async fn refresh(
    client: &reqwest::Client,
    origin: &str,
    token: &str,
    account: Uuid,
    key: &str,
    expected: i64,
) -> (u16, Value) {
    let response = client.post(format!("{origin}/internal/v1/upstreams/{account}/oauth/refresh?expected_credential_generation={expected}"))
        .bearer_auth(token).header("Idempotency-Key", key).send().await.unwrap();
    let status = response.status().as_u16();
    let value = response.json().await.unwrap();
    (status, value)
}

#[tokio::test]
#[ignore = "requires the existing isolated PG163 fixture via MTC_TEST_POSTGRES_URL"]
async fn control_http_pg163_refresh_cas_and_local_recovery() {
    let url =
        std::env::var("MTC_TEST_POSTGRES_URL").expect("existing isolated PG163 fixture required");
    assert!(url.starts_with("postgres"));
    let pool = PgPool::connect(&url).await.unwrap();
    assert_163(&pool).await;
    let before = snapshot(&pool).await;
    let directory = tempfile::tempdir().unwrap();
    let tenant = format!("control-http-{}", Uuid::now_v7());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"accessToken":"synthetic-cursor-access-2"})),
        )
        .mount(&server)
        .await;
    let mut config = Config::for_test(url);
    config.run_migrations_on_start = false;
    config.allow_oauth_loopback = true;
    config.archive_path = Some(directory.path().join("archive").to_string_lossy().into());
    config.responses_request_spool_path = directory.path().join("spool").to_string_lossy().into();
    let state = AppState::initialize_for_maintenance(config).await.unwrap();
    assert!(!state.config.run_migrations_on_start);
    assert_163(&pool).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let router = api::router_for_role(state.clone(), RuntimeRole::Control);
    let control = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap();
    let result = AssertUnwindSafe(async {
    state.db.create_tenant(&tenant, None).await.unwrap();
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: tenant.clone(),
                tenant_external_id: Some(tenant.clone()),
                scopes: vec!["oauth:write".into(), "providers:read".into()],
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
        let fresh = account(&state, &tenant, "fresh", &server.uri()).await;
        let key = format!("{tenant}-fresh");
        for _ in 0..2 {
            let (status, value) = refresh(&client, &origin, &service.token, fresh.id, &key, 1).await;
            assert_eq!(status, 200);
            assert_eq!(value["id"], fresh.id.to_string());
            assert_eq!(value["credential_generation"], 2);
        }
        assert_eq!(server.received_requests().await.unwrap().iter().filter(|request| request.method.as_str() == "POST" && request.url.path() == "/refresh").count(), 1, "same key must replay locally");
        assert_eq!(refresh(&client, &origin, &service.token, fresh.id, &format!("{tenant}-stale"), 1).await.0, 409);
        // Read the real receipt, then disable with its current optimistic version.
        let (current, _) = state.db.upstream_account_with_credential(fresh.id, state.config.key_pepper.as_bytes()).await.unwrap();
        state.db.set_upstream_account_status(fresh.id, &tenant, "disabled", current.updated_at).await.unwrap();
        assert_eq!(refresh(&client, &origin, &service.token, fresh.id, &key, 1).await.0, 409, "disabled replay must be fenced");
        assert_eq!(refresh(&client, &origin, &service.token, fresh.id, &format!("{tenant}-disabled"), 2).await.0, 409);

        let unknown = account(&state, &tenant, "unknown", &server.uri()).await;
        let unknown_key = format!("{tenant}-unknown");
        state.db.claim_upstream_oauth_refresh(unknown.id, &unknown_key, state.config.key_pepper.as_bytes()).await.unwrap();
        state.db.mark_upstream_oauth_refresh_request_started(unknown.id, &unknown_key).await.unwrap();
        sqlx::query("UPDATE upstream_oauth_refresh_leases SET lease_expires_at=0 WHERE account_id=$1")
            .bind(unknown.id.to_string()).execute(&pool).await.unwrap();
        for key in [&unknown_key, &format!("{tenant}-unknown-new")] {
            assert_eq!(refresh(&client, &origin, &service.token, unknown.id, key, 1).await.0, 409);
        }

        let pending = account(&state, &tenant, "pending", &server.uri()).await;
        let pending_key = format!("{tenant}-pending");
        claim_pending(&state, &pool, pending.id, &pending_key).await;
        let (status, value) = refresh(&client, &origin, &service.token, pending.id, &pending_key, 1).await;
        assert_eq!(status, 200);
        assert_eq!(value["credential_generation"], 2, "pending installs locally");
        let blocked = account(&state, &tenant, "disabled-pending", &server.uri()).await;
        let blocked_key = format!("{tenant}-disabled-pending");
        claim_pending(&state, &pool, blocked.id, &blocked_key).await;
        state.db.set_upstream_account_status(blocked.id, &tenant, "disabled", blocked.updated_at).await.unwrap();
        assert_eq!(refresh(&client, &origin, &service.token, blocked.id, &blocked_key, 1).await.0, 409);
        let preserved: (i64, bool) = sqlx::query_as("SELECT credential_generation, pending_credential_ciphertext IS NOT NULL FROM upstream_oauth_refresh_leases WHERE account_id=$1")
            .bind(blocked.id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(preserved, (1, true), "disabled CAS cannot consume pending obligation");
        assert_eq!(server.received_requests().await.unwrap().iter().filter(|request| request.method.as_str() == "POST" && request.url.path() == "/refresh").count(), 1, "stale/disabled/unknown/pending send zero further exchanges");
        assert_163(&pool).await;
    }).catch_unwind().await;
    control.abort();
    let _ = control.await;
    // Delete only this test's UUID tenant and identities, including sealed obligations.
    // No pre-existing fixture account, credential, lease or replay is touched.
    let mut tx = pool.begin().await.unwrap();
    for query in [
        "DELETE FROM credential_rotation_replays WHERE resource_id IN (SELECT a.id FROM upstream_accounts a JOIN tenants t ON a.tenant_id=t.id WHERE t.external_id=$1)",
        "DELETE FROM upstream_credentials WHERE upstream_account_id IN (SELECT a.id FROM upstream_accounts a JOIN tenants t ON a.tenant_id=t.id WHERE t.external_id=$1)",
        "DELETE FROM upstream_accounts WHERE tenant_id IN (SELECT id FROM tenants WHERE external_id=$1)",
        "DELETE FROM service_credentials WHERE service_principal_id IN (SELECT id FROM service_principals WHERE name=$1)",
        "DELETE FROM service_principals WHERE name=$1",
        "DELETE FROM tenants WHERE external_id=$1",
    ] {
        sqlx::query(query)
            .bind(&tenant)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    assert_163(&pool).await;
    let after = snapshot(&pool).await;
    assert!(
        before == after,
        "original PG163 fixture state must be restored"
    );
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    eprintln!(
        "PG163 Control HTTP: Cursor exchanges=1; CAS replay=g+1; stale/disabled/unknown=0; pending=local; fixture restored"
    );
}
