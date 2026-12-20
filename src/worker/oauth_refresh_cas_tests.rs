use super::*;
use crate::{config::Config, db::CreateUpstreamAccountInput, provider::UpstreamCredential};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

struct Fixture {
    state: AppState,
    server: MockServer,
    account: Uuid,
    pool: sqlx::AnyPool,
    _directory: tempfile::TempDir,
}
impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        let mut config = Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("cas.db").display()
        ));
        config.pricing_models_dev_url = format!("{}/prices", server.uri());
        config.pricing_litellm_url = config.pricing_models_dev_url.clone();
        config.pricing_openrouter_url = config.pricing_models_dev_url.clone();
        let database_url = config.database_url.clone();
        let state = Box::pin(AppState::initialize(config)).await.unwrap();
        let pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
        let account = Self::create_account(&state, &server, "synthetic-cursor".into()).await;
        Self {
            state,
            server,
            account,
            pool,
            _directory: directory,
        }
    }
    async fn create_account(state: &AppState, server: &MockServer, name: String) -> Uuid {
        state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "cas-contract".into(),
                    name,
                    driver: "http-json".into(),
                    config: json!({"base_url":"https://api.example.test"}),
                    credential: Self::credential(),
                    oauth_session_id: Some(Uuid::new_v4()),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(format!("{}/refresh", server.uri())),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap()
            .id
    }
    fn credential() -> UpstreamCredential {
        UpstreamCredential::OAuth {
            access_token: "synthetic-access".into(),
            refresh_token: Some("synthetic-refresh".into()),
            expires_at: Some(4_102_444_800_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: None,
            proxy_network_scope: None,
        }
    }
    async fn post(&self, key: &str, query: &str, authorized: bool) -> (StatusCode, Value) {
        self.post_token(
            key,
            query,
            if authorized {
                "test-service-token"
            } else {
                "invalid"
            },
        )
        .await
    }
    async fn post_token(&self, key: &str, query: &str, token: &str) -> (StatusCode, Value) {
        let request = Request::post(format!(
            "/internal/v1/upstreams/{}/oauth/refresh{}",
            self.account, query
        ))
        .header("authorization", format!("Bearer {token}"))
        .header("idempotency-key", key)
        .body(Body::empty())
        .unwrap();
        let response =
            api::router_for_role(self.state.clone(), crate::config::RuntimeRole::Control)
                .oneshot(request)
                .await
                .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }
    async fn exchanges(&self) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|request| request.url.path() == "/refresh")
            .count()
    }
    async fn lifetime(&self, created_at: i64, expires_at: Option<i64>) {
        sqlx::query("UPDATE upstream_credentials SET created_at=$1, expires_at=$2 WHERE upstream_account_id=$3 AND generation=1")
            .bind(created_at)
            .bind(expires_at)
            .bind(self.account.to_string())
            .execute(&self.pool)
            .await
            .unwrap();
    }
    async fn supplier(&self) {
        Mock::given(method("POST"))
            .and(path("/refresh"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"accessToken":"synthetic-next"})),
            )
            .mount(&self.server)
            .await;
    }
}

#[tokio::test]
async fn oauth_proactive_refresh_respects_generation_lifetime_and_rejection() {
    let f = Box::pin(Fixture::new()).await;
    let now = crate::db::unix_millis();
    let hour = 3_600_000;
    for (lifetime, elapsed, percent, due) in [
        (24 * hour, 12 * hour - 1, 50, false),
        (24 * hour, 12 * hour, 50, true),
        (24 * hour, 23 * hour, 50, true),
        (1_001, 500, 50, false),
        (1_001, 501, 50, true),
        (1_000, 9, 1, false),
        (1_000, 10, 1, true),
        (hour, hour - 1, 100, false),
        (hour, hour, 100, true),
        (hour, hour + 1, 100, true),
        (i64::MAX - now, 0, 50, false),
    ] {
        let created = now - elapsed;
        f.lifetime(created, Some(created + lifetime)).await;
        let candidates = f
            .state
            .db
            .oauth_refresh_candidates_for_catalog(
                now,
                percent,
                &mut Default::default(),
                1,
                &f.state.providers,
            )
            .await
            .unwrap();
        assert_eq!(
            !candidates.is_empty(),
            due,
            "{elapsed}/{lifetime} at {percent}%"
        );
    }
    f.lifetime(now, None).await;
    assert!(
        f.state
            .db
            .oauth_refresh_candidates_for_catalog(
                now,
                50,
                &mut Default::default(),
                1,
                &f.state.providers
            )
            .await
            .unwrap()
            .is_empty()
    );
    f.state
        .db
        .observe_rejected_oauth_generation(f.account, 1)
        .await
        .unwrap();
    assert_eq!(
        f.state
            .db
            .oauth_refresh_candidates_for_catalog(
                now,
                100,
                &mut Default::default(),
                1,
                &f.state.providers
            )
            .await
            .unwrap(),
        vec![(f.account, 1)]
    );
}

#[tokio::test]
async fn oauth_worker_applies_live_override_and_restores_inherited_percent() {
    for helm in [None, Some(75)] {
        let mut f = Box::pin(Fixture::new()).await;
        f.supplier().await;
        if let Some(percent) = helm {
            Arc::make_mut(&mut f.state.config).oauth_refresh_at_percent = percent;
        }
        let now = crate::db::unix_millis();
        // 60% elapsed, four hours left: the exchange must not wait for expiry.
        let hour = 3_600_000;
        f.lifetime(now - 6 * hour, Some(now + 4 * hour)).await;
        let publish = |revision, percent: Option<u64>| {
            f.state
                .runtime_settings
                .publish(crate::runtime_settings::Document {
                    revision,
                    settings: percent
                        .into_iter()
                        .map(|n| ("oauth_refresh_at_percent".into(), n))
                        .collect(),
                });
        };
        publish(1, Some(100));
        Box::pin(run_oauth_batch_for_test(&f.state)).await;
        assert_eq!(f.exchanges().await, 0);
        publish(2, None);
        if helm.is_some() {
            Box::pin(run_oauth_batch_for_test(&f.state)).await;
            assert_eq!(f.exchanges().await, 0);
            publish(3, Some(55));
            Box::pin(run_oauth_batch_for_test(&f.state)).await;
        } else {
            let refresh_at_percent = f.state.runtime_settings.resolve(
                crate::runtime_settings::RuntimeSettings::OAUTH_REFRESH_AT_PERCENT,
                f.state.config.oauth_refresh_at_percent.into(),
            ) as i64;
            let scan = || {
                let state = &f.state;
                async move {
                    let mut cursor = crate::db::OAuthScanCursor::default();
                    state
                        .db
                        .oauth_refresh_candidates_for_catalog(
                            crate::db::unix_millis(),
                            refresh_at_percent,
                            &mut cursor,
                            20,
                            &state.providers,
                        )
                        .await
                        .unwrap()
                }
            };
            let first_candidates = scan().await;
            let second_candidates = scan().await;
            assert_eq!(first_candidates, vec![(f.account, 1)]);
            assert_eq!(second_candidates, first_candidates);

            let (account_id, generation) = first_candidates[0];
            let first_blocking = BlockingTasks::new();
            let second_blocking = BlockingTasks::new();
            let (first_result, second_result) = tokio::join!(
                refresh_expiring_oauth(&f.state, account_id, generation, &first_blocking),
                refresh_expiring_oauth(&f.state, account_id, generation, &second_blocking),
            );
            assert!(
                first_result.is_ok() || second_result.is_ok(),
                "one concurrent Worker must complete the refresh: {first_result:?}, {second_result:?}"
            );
            for result in [&first_result, &second_result] {
                if let Err(error) = result {
                    assert!(
                        matches!(
                            error,
                            crate::error::AppError::Conflict(message)
                                if message == "OAuth refresh is already in progress for this credential generation"
                                    || message == "OAuth credential changed after automatic refresh was scheduled"
                                    || message == "The authorization refresh outcome is unknown. You can authorize this account again to restore access."
                        ),
                        "unexpected concurrent refresh error: {error}"
                    );
                }
            }
        }
        assert_eq!(f.exchanges().await, 1);
        let generation: i64 =
            sqlx::query_scalar("SELECT credential_generation FROM upstream_accounts WHERE id=$1")
                .bind(f.account.to_string())
                .fetch_one(&f.pool)
                .await
                .unwrap();
        assert_eq!(generation, 2);
    }
}

#[tokio::test]
async fn oauth_saved_result_survives_threshold_change_without_another_exchange() {
    let f = Box::pin(Fixture::new()).await;
    let now = crate::db::unix_millis();
    f.lifetime(now - 3_600_000, Some(now + 3_600_000)).await;
    let db = &f.state.db;
    let pepper = f.state.config.key_pepper.as_bytes();
    let key = "halfway-interrupted";
    let mut cursor = crate::db::OAuthScanCursor::default();
    assert_eq!(
        db.oauth_refresh_candidates_for_catalog(now, 50, &mut cursor, 20, &f.state.providers)
            .await
            .unwrap(),
        vec![(f.account, 1)]
    );
    db.claim_upstream_oauth_refresh(f.account, key, pepper)
        .await
        .unwrap();
    db.mark_upstream_oauth_refresh_request_started(f.account, key)
        .await
        .unwrap();
    assert!(
        db.oauth_refresh_candidates_for_catalog(now, 50, &mut cursor, 20, &f.state.providers)
            .await
            .unwrap()
            .is_empty()
    );
    let mut saved = Fixture::credential();
    if let UpstreamCredential::OAuth { access_token, .. } = &mut saved {
        *access_token = "persisted-result".into();
    }
    let ciphertext = crate::provider::seal_credential(&saved, pepper).unwrap();
    sqlx::query("UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext=$1, pending_expires_at=$2 WHERE account_id=$3")
        .bind(ciphertext).bind(saved.expires_at()).bind(f.account.to_string())
        .execute(&f.pool).await.unwrap();
    f.state
        .runtime_settings
        .publish(crate::runtime_settings::Document {
            revision: 1,
            settings: [("oauth_refresh_at_percent".into(), 100)].into(),
        });
    Box::pin(run_oauth_batch_for_test(&f.state)).await;
    let (installed, credential) = db
        .upstream_account_with_credential(f.account, pepper)
        .await
        .unwrap();
    assert_eq!(installed.credential_generation, 2);
    assert!(
        matches!(credential, UpstreamCredential::OAuth { access_token, .. } if access_token == "persisted-result")
    );
    assert_eq!(f.exchanges().await, 0);
}

#[tokio::test]
async fn oauth_scan_rotates_past_a_full_page_of_persistent_rejections() {
    let f = Box::pin(Fixture::new()).await;
    let now = crate::db::unix_millis();
    f.lifetime(now - 3_600_000, Some(now + 3_600_000)).await;
    let db = &f.state.db;
    for index in 0..20 {
        let id = Fixture::create_account(&f.state, &f.server, format!("rejected-{index}")).await;
        db.observe_rejected_oauth_generation(id, 1).await.unwrap();
    }
    let mut cursor = crate::db::OAuthScanCursor::default();
    // No lease or diagnostic is written if a failure occurs before claim.
    for first in [true, false] {
        let page = db
            .oauth_refresh_candidates_for_catalog(now, 50, &mut cursor, 20, &f.state.providers)
            .await
            .unwrap();
        assert_eq!(page.len(), 20);
        assert_eq!(page.contains(&(f.account, 1)), !first);
    }
}

#[tokio::test]
async fn oauth_scan_completes_the_ring_before_retrying_failed_pending_installs() {
    let f = Box::pin(Fixture::new()).await;
    let now = crate::db::unix_millis();
    // This account is the 21st expiry, just beyond the second full page.
    f.lifetime(now - 3_600_000, Some(now)).await;
    let mut pending = std::collections::HashSet::new();
    for index in 0..20 {
        let id = Fixture::create_account(&f.state, &f.server, format!("pending-{index}")).await;
        pending.insert(id);
        sqlx::query("INSERT INTO upstream_oauth_refresh_leases (account_id, credential_generation, idempotency_key, pending_credential_ciphertext, lease_expires_at, created_at, request_started_at) VALUES ($1, 1, $2, 'unreadable', $3, $3, $3)")
            .bind(id.to_string())
            .bind(format!("failed-install-{index}"))
            .bind(now)
            .execute(&f.pool).await.unwrap();
        let expired =
            Fixture::create_account(&f.state, &f.server, format!("expired-{index}")).await;
        sqlx::query("UPDATE upstream_credentials SET expires_at=$1 WHERE upstream_account_id=$2")
            .bind(now - 1)
            .bind(expired.to_string())
            .execute(&f.pool)
            .await
            .unwrap();
    }
    let mut cursor = crate::db::OAuthScanCursor::default();
    let mut seen = std::collections::HashSet::new();
    // Keep all rows eligible, as if every attempt failed without changing state.
    for round in 0..3 {
        let page = f
            .state
            .db
            .oauth_refresh_candidates_for_catalog(now, 100, &mut cursor, 20, &f.state.providers)
            .await
            .unwrap();
        assert_eq!(page.len(), 20);
        if round == 0 {
            assert!(page.iter().all(|(id, _)| pending.contains(id)));
        }
        if round == 2 {
            assert_eq!(page[0], (f.account, 1));
        }
        seen.extend(page);
    }
    assert_eq!(seen.len(), 41);
}

#[tokio::test]
async fn oauth_control_cas_rejects_invalid_stale_and_unauthorized_without_exchange() {
    let f = Box::pin(Fixture::new()).await;
    for query in [
        "?expected_credential_generation=0",
        "?expected_credential_generation=-1",
        "?expected_credential_generation=9223372036854775808",
        "?expected_credential_generation=1&expected_credential_generation=1",
    ] {
        assert_eq!(
            f.post("invalid", query, true).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        f.post("stale", "?expected_credential_generation=2", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        f.post("unauthorized", "?expected_credential_generation=1", false)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let limited = f
        .state
        .db
        .create_service_token(
            crate::db::CreateServiceTokenInput {
                name: "synthetic-read-only".into(),
                scopes: vec!["providers:read".into()],
                tenant_external_id: None,
            },
            f.state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(
        f.post_token(
            "forbidden",
            "?expected_credential_generation=1",
            &limited.token
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.exchanges().await, 0);
}

#[tokio::test]
async fn oauth_control_cas_preserves_legacy_history_and_disabled_fence() {
    let f = Box::pin(Fixture::new()).await;
    f.supplier().await;
    // Legacy manual request and worker-style receipt retain the original hash.
    assert_eq!(
        f.post("legacy", "", true).await.1["credential_generation"],
        2
    );
    let blocking = BlockingTasks::new();
    let result = api::refresh_managed_upstream_oauth_for_worker(
        &f.state,
        f.account,
        "worker-generation-2",
        2,
        &blocking,
    )
    .await
    .unwrap();
    assert_eq!(result.credential_generation, 3);
    let old = f
        .post("legacy", "?expected_credential_generation=1", true)
        .await;
    assert_eq!(old.0, StatusCode::OK);
    assert_eq!(old.1["credential_generation"], 2);
    assert_eq!(
        f.post("legacy", "?expected_credential_generation=2", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        f.post(
            "worker-generation-2",
            "?expected_credential_generation=2",
            true
        )
        .await
        .1["credential_generation"],
        3
    );
    sqlx::query("UPDATE upstream_accounts SET status='disabled' WHERE id=$1")
        .bind(f.account.to_string())
        .execute(&f.pool)
        .await
        .unwrap();
    assert_eq!(
        f.post("legacy", "?expected_credential_generation=1", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        f.post("disabled-new", "?expected_credential_generation=3", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.exchanges().await, 2);
}

#[tokio::test]
async fn oauth_control_cas_pending_is_local_and_started_unknown_is_not_replayed() {
    let f = Box::pin(Fixture::new()).await;
    f.state
        .db
        .claim_upstream_oauth_refresh(f.account, "pending", f.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    f.state
        .db
        .mark_upstream_oauth_refresh_request_started(f.account, "pending")
        .await
        .unwrap();
    assert_eq!(
        f.post("pending", "?expected_credential_generation=2", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        f.post("pending", "?expected_credential_generation=1", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        f.post("another-key", "?expected_credential_generation=1", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    let saved = Fixture::credential();
    let sealed =
        crate::provider::seal_credential(&saved, f.state.config.key_pepper.as_bytes()).unwrap();
    sqlx::query("UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext=$1, pending_expires_at=$2 WHERE account_id=$3").bind(sealed).bind(saved.expires_at()).bind(f.account.to_string()).execute(&f.pool).await.unwrap();
    assert_eq!(
        f.post("pending", "?expected_credential_generation=2", true)
            .await
            .0,
        StatusCode::CONFLICT
    );
    let recovered = f
        .post("pending", "?expected_credential_generation=1", true)
        .await;
    assert_eq!(recovered.0, StatusCode::OK);
    assert_eq!(recovered.1["credential_generation"], 2);
    assert_eq!(f.exchanges().await, 0);
}

#[tokio::test]
async fn oauth_control_cas_and_worker_share_one_generation_claim() {
    let f = Box::pin(Fixture::new()).await;
    f.supplier().await;
    let blocking = BlockingTasks::new();
    let (control, worker) = tokio::join!(
        f.post(
            "control-concurrent",
            "?expected_credential_generation=1",
            true
        ),
        api::refresh_managed_upstream_oauth_for_worker(
            &f.state,
            f.account,
            "worker-concurrent",
            1,
            &blocking
        )
    );
    assert!(control.0 == StatusCode::OK || worker.is_ok());
    assert!(matches!(control.0, StatusCode::OK | StatusCode::CONFLICT));
    if let Err(error) = worker {
        assert!(
            matches!(error, crate::error::AppError::Conflict(_)),
            "{error}"
        );
    }
    assert_eq!(f.exchanges().await, 1);
    let generation: i64 =
        sqlx::query_scalar("SELECT credential_generation FROM upstream_accounts WHERE id=$1")
            .bind(f.account.to_string())
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(generation, 2);
}
