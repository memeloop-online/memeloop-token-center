use super::*;
use crate::{
    config::Config,
    db::{CreateUpstreamAccountInput, test_support::PostgresTestDatabase},
    provider::UpstreamCredential,
};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

#[tokio::test]
#[ignore = "requires a dedicated CI PostgreSQL service and 32 primary pool connections"]
async fn postgres_oauth_auto_recovery_uses_existing_pool_while_primary_is_exhausted() {
    let url =
        std::env::var("MTC_TEST_POSTGRES_URL").expect("real PostgreSQL contract requires URL");
    let isolated = PostgresTestDatabase::create(&url).await;
    let server = MockServer::start().await;
    let mut config = Config::for_test(isolated.url().into());
    config.database_max_connections = 32;
    config.database_aux_pool_max_connections = 2;
    config.pricing_models_dev_url = format!("{}/prices", server.uri());
    config.pricing_litellm_url = format!("{}/prices", server.uri());
    config.pricing_openrouter_url = format!("{}/prices", server.uri());
    // Use the real worker batch entry below, without unrelated scheduled work.
    let state = AppState::initialize_for_maintenance(config).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(2))
                .set_body_json(json!({"accessToken":"fresh-access"})),
        )
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1internal:retrieveUserQuotaSummary"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    let mut ids = Vec::new();
    for (name, driver, expires_at) in [
        ("natural-expiry", "http-json", 1),
        (
            "rejected-generation",
            crate::provider::antigravity::DRIVER,
            crate::db::unix_millis() + 86_400_000,
        ),
    ] {
        let account = state.db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id:"oauth-pool-contract".into(), name:name.into(), driver:driver.into(),
            config:json!({"base_url":server.uri(),"control_url":server.uri(),"project_id":"fixture"}),
            credential:UpstreamCredential::OAuth {
                access_token:"old-access".into(), refresh_token:Some("fixture-refresh".into()),
                expires_at:Some(expires_at), header:"authorization".into(), prefix:"Bearer ".into(),
                adapter_state:None, proxy_url:None, proxy_network_scope:None,
            }, oauth_session_id:Some(Uuid::now_v7()), oauth_driver:Some("cursor".into()),
            oauth_refresh_url:Some(format!("{}/refresh",server.uri())),
        }, state.config.key_pepper.as_bytes()).await.unwrap();
        ids.push(account.id);
    }
    let primary_holders = state.db.hold_group_snapshot_pool_for_tests().await;
    assert_eq!(
        primary_holders.len(),
        32,
        "all configured primary slots held"
    );
    // Establish that the test actually blocks primary acquisition, not merely a different pool.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
        )
        .await
        .is_err()
    );
    state.upstream_quota.oauth_rejections.submit(ids[1], 1);
    tokio::time::timeout(
        Duration::from_secs(5),
        state.upstream_quota.oauth_rejections.flush(&state),
    )
    .await
    .expect("evidence delivery must progress independently");
    assert!(
        state
            .routing_persistence_db
            .has_rejected_oauth_generation(ids[1], 1)
            .await
            .unwrap()
    );
    let (_stop, shutdown) = watch::channel(false);
    let worker_state = state.clone();
    let worker_shutdown = shutdown.clone();
    let batch = tokio::spawn(async move {
        refresh_oauth_batch(
            &worker_state,
            &worker_shutdown,
            &BlockingTasks::new(),
            &Mutex::default(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|r| r.url.path() == "/refresh")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("automatic due scan and claim must reach the mock with primary still full");
    // The remote response is deliberately pending. No DB connection or transaction
    // may be held across the exchange; both existing auxiliary slots remain acquirable.
    let auxiliary_holders = tokio::time::timeout(
        Duration::from_millis(750),
        state
            .routing_persistence_db
            .hold_group_snapshot_pool_for_tests(),
    )
    .await
    .expect("OAuth external I/O must not retain a database transaction");
    assert_eq!(auxiliary_holders.len(), 2);
    drop(auxiliary_holders);
    tokio::time::timeout(Duration::from_secs(20), batch)
        .await
        .expect("renewal must finish without releasing the primary holders")
        .unwrap()
        .unwrap();
    for id in &ids {
        let (account, credential) = state
            .routing_persistence_db
            .upstream_account_with_credential(*id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(account.credential_generation, 2);
        assert!(
            matches!(credential, UpstreamCredential::OAuth { access_token, .. } if access_token=="fresh-access")
        );
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        crate::upstream_quota::oauth_recovery::verify_batch(&state),
    )
    .await
    .expect("post-renewal read and receipt must use the independent handle")
    .unwrap();
    state.upstream_quota.oauth_rejections.flush(&state).await;
    assert!(
        state
            .routing_persistence_db
            .list_rejected_oauth_verifications(crate::db::unix_millis(), 20)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !state
            .routing_persistence_db
            .has_rejected_oauth_generation(ids[1], 2)
            .await
            .unwrap(),
        "the post-renewal 401 must not enqueue a second exchange"
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        refresh_oauth_batch(&state, &shutdown, &BlockingTasks::new(), &Mutex::default()),
    )
    .await
    .unwrap()
    .unwrap();
    server.verify().await;
    drop(primary_holders);
    // Shared control state was never rebound: its original pool becomes usable again.
    assert_eq!(
        state
            .db
            .upstream_account_with_credential(ids[0], state.config.key_pepper.as_bytes())
            .await
            .unwrap()
            .0
            .credential_generation,
        2
    );
    state.db.close().await;
    state.routing_persistence_db.close().await;
    isolated.cleanup().await;
}

#[tokio::test]
async fn postgres_oauth_batch_slow_exchange_does_not_block_next_account() {
    for budget in [2, 3] {
        assert_oauth_batch_uses_auxiliary_budget(budget).await;
    }
}

async fn assert_oauth_batch_uses_auxiliary_budget(budget: u32) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
    let isolated = PostgresTestDatabase::create(&url).await;
    let server = MockServer::start().await;
    let mut config = Config::for_test(isolated.url().into());
    config.database_aux_pool_max_connections = budget;
    config.pricing_models_dev_url = format!("{}/prices", server.uri());
    config.pricing_litellm_url = config.pricing_models_dev_url.clone();
    config.pricing_openrouter_url = config.pricing_models_dev_url.clone();
    let state = Box::pin(AppState::initialize_for_maintenance(config))
        .await
        .unwrap();
    use std::sync::atomic::{AtomicUsize, Ordering};
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    struct AbortOnDrop(Vec<tokio::task::AbortHandle>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            for handle in &self.0 {
                handle.abort();
            }
        }
    }
    let mut tasks = AbortOnDrop(Vec::new());
    let mut gates = Vec::new();
    let mut endpoints = Vec::new();
    let mut exchanges = Vec::new();
    for _ in 0..budget {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        endpoints.push(format!("http://{}/refresh", listener.local_addr().unwrap()));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let active = active.clone();
        let peak = peak.clone();
        let exchange = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut chunk).await.unwrap();
                assert_ne!(n, 0);
                request.extend_from_slice(&chunk[..n]);
                assert!(request.len() < 16384);
            }
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            entered_tx.send(()).unwrap();
            release_rx.await.unwrap();
            let body = r#"{"accessToken":"synthetic-fresh"}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            active.fetch_sub(1, Ordering::SeqCst);
            socket.shutdown().await.unwrap();
        });
        tasks.0.push(exchange.abort_handle());
        gates.push((entered_rx, release_tx));
        exchanges.push(exchange);
    }
    let counted_active = active.clone();
    let counted_peak = peak.clone();
    Mock::given(method("POST"))
        .and(path("/fast"))
        .respond_with(move |_: &wiremock::Request| {
            let now = counted_active.fetch_add(1, Ordering::SeqCst) + 1;
            counted_peak.fetch_max(now, Ordering::SeqCst);
            counted_active.fetch_sub(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(json!({"accessToken":"fast-fresh"}))
        })
        .expect(1)
        .mount(&server)
        .await;
    let mut ids = Vec::new();
    endpoints.push(format!("{}/fast", server.uri()));
    for (index, endpoint) in endpoints.into_iter().enumerate() {
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "oauth-fairness".into(),
                    name: format!("budget-{budget}-account-{index}"),
                    driver: "http-json".into(),
                    config: json!({"base_url":server.uri()}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "synthetic-old".into(),
                        refresh_token: Some("synthetic-refresh".into()),
                        expires_at: Some(index as i64 + 1),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(endpoint),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        ids.push(account.id);
    }
    let worker = state.clone();
    let batch = tokio::spawn(Box::pin(async move {
        let (_stop, shutdown) = watch::channel(false);
        refresh_oauth_batch(&worker, &shutdown, &BlockingTasks::new(), &Mutex::default()).await
    }));
    tasks.0.push(batch.abort_handle());
    let mut releases = Vec::new();
    for (entered, release) in gates {
        tokio::time::timeout(Duration::from_secs(10), entered)
            .await
            .expect("every configured slot must reach the supplier")
            .unwrap();
        releases.push(release);
    }
    // All slots wait on real supplier responses, after their claim transactions
    // committed. The same auxiliary pool must remain available to other work.
    let (held_account, _) = tokio::time::timeout(
        Duration::from_secs(2),
        state
            .routing_persistence_db
            .upstream_account_with_credential(ids[0], state.config.key_pepper.as_bytes()),
    )
    .await
    .expect("supplier waits must not hold auxiliary pool connections")
    .unwrap();
    assert_eq!(held_account.credential_generation, 1);
    // The next account cannot start until one of the occupied slots is released.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|r| r.url.path() == "/fast")
    );
    assert_eq!(active.load(Ordering::SeqCst), budget as usize);
    assert_eq!(peak.load(Ordering::SeqCst), budget as usize);
    releases.pop().unwrap().send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let account = state
                .routing_persistence_db
                .upstream_account_with_credential(
                    ids[budget as usize],
                    state.config.key_pepper.as_bytes(),
                )
                .await
                .unwrap()
                .0;
            if account.credential_generation == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("later account must finish while first supplier response remains blocked");
    let slow_generation = state
        .routing_persistence_db
        .upstream_account_with_credential(ids[0], state.config.key_pepper.as_bytes())
        .await
        .unwrap()
        .0
        .credential_generation;
    assert_eq!(slow_generation, 1);
    for release in releases {
        release.send(()).unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), batch)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    for exchange in exchanges {
        exchange.await.unwrap();
    }
    assert_eq!(peak.load(Ordering::SeqCst), budget as usize);
    for id in &ids {
        assert_eq!(
            state
                .routing_persistence_db
                .upstream_account_with_credential(*id, state.config.key_pepper.as_bytes())
                .await
                .unwrap()
                .0
                .credential_generation,
            2
        );
    }
    // The original worker keys replay their committed result locally, without
    // creating another claim or advancing a credential generation.
    for id in &ids {
        let replay = state
            .routing_persistence_db
            .claim_upstream_oauth_refresh(
                *id,
                &format!("oauth-worker-{id}-generation-1"),
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let crate::db::ClaimUpstreamOAuthRefreshResult::Replay(replay) = replay else {
            panic!("completed worker key must replay without another claim");
        };
        assert_eq!(replay.credential_generation, 2);
    }
    server.verify().await;
    drop(tasks);
    drop(state);
    isolated.cleanup().await;
}

#[tokio::test]
async fn codex_and_kimi_share_due_generation_and_unknown_claim_fences() {
    let directory = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let mut config = Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("driver-claims.db").display()
    ));
    config.pricing_models_dev_url = format!("{}/prices", server.uri());
    config.pricing_litellm_url = config.pricing_models_dev_url.clone();
    config.pricing_openrouter_url = config.pricing_models_dev_url.clone();
    let state = Box::pin(AppState::initialize_for_maintenance(config))
        .await
        .unwrap();
    for (driver, endpoint) in [
        (
            crate::oauth::codex_device::OAUTH_DRIVER,
            crate::oauth::codex_device::TOKEN_ENDPOINT,
        ),
        (
            crate::oauth::managed::kimi::PROVIDER_DRIVER,
            crate::oauth::managed::kimi::TOKEN_ENDPOINT,
        ),
    ] {
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "driver-claims".into(),
                    name: driver.into(),
                    driver: "http-json".into(),
                    config: json!({"base_url":server.uri()}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "synthetic-old".into(),
                        refresh_token: Some("synthetic-refresh".into()),
                        expires_at: Some(1),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(driver.into()),
                    oauth_refresh_url: Some(endpoint.into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap()
                .contains(&(account.id, 1))
        );
        let key = format!("oauth-worker-{}-generation-1", account.id);
        assert!(matches!(
            state
                .db
                .claim_upstream_oauth_refresh_for_generation(
                    account.id,
                    &format!("fresh-stale-{driver}"),
                    Some(2),
                    state.config.key_pepper.as_bytes()
                )
                .await,
            Err(AppError::Conflict(_))
        ));
        assert!(
            state
                .db
                .upstream_oauth_refresh_recovery_key(account.id, 1)
                .await
                .unwrap()
                .is_none()
        );
        let claim = state
            .db
            .claim_upstream_oauth_refresh_for_generation(
                account.id,
                &key,
                Some(1),
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert!(matches!(
            claim,
            crate::db::ClaimUpstreamOAuthRefreshResult::Claimed(_)
        ));
        assert!(matches!(
            state
                .db
                .claim_upstream_oauth_refresh_for_generation(
                    account.id,
                    &key,
                    Some(2),
                    state.config.key_pepper.as_bytes()
                )
                .await,
            Err(AppError::Conflict(_))
        ));
        state
            .db
            .mark_upstream_oauth_refresh_request_started(account.id, &key)
            .await
            .unwrap();
        // We mark dispatch solely to test the durable unknown fence; no supplier
        // is contacted and neither official endpoint is passed to an HTTP client.
        assert!(
            !state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap()
                .contains(&(account.id, 1))
        );
        assert!(
            matches!(state.db.claim_upstream_oauth_refresh_for_generation(account.id,&key,Some(1),state.config.key_pepper.as_bytes()).await,Err(AppError::Conflict(message)) if message.contains("outcome is unknown"))
        );
    }
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() == "/prices")
    );
}
