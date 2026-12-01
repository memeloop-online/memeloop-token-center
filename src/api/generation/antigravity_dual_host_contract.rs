// Two independent candidate hosts share PostgreSQL and one declared package.
// Test startup loading only: no production inventory activation or mixed-binary claim.
use super::*;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and pinned external package; run scoped GHA workflow"]
async fn antigravity_two_hosts_share_one_paid_submission() {
    let database_url = std::env::var("MTC_DUAL_HOST_DATABASE_URL").expect("isolated CI PostgreSQL");
    let package = std::env::var("MTC_IMAGE_WIRE_PACKAGE").unwrap();
    let dispatches = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route("/v1internal:generateContent", axum::routing::post({
        let entered = entered.clone(); let release = release.clone(); let dispatches = dispatches.clone();
        move || { let entered = entered.clone(); let release = release.clone(); let dispatches = dispatches.clone(); async move {
            dispatches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            entered.notify_one(); release.notified().await;
            axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"bW9jay1wbmc="}}]}}]}}))
        }}
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let driver = "google-antigravity";
    let upstream_model = "fixture-google-image";
    let tenant = "dual-host-fixture";
    let mut config = Config::for_test(database_url.clone());
    config.plugin_dir = Some(package);
    let state = AppState::initialize(config.clone()).await.unwrap();
    let second = AppState::initialize(config).await.unwrap();
    let upstream_account = state.db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id: tenant.into(), name: "fixture images".into(), driver: driver.into(),
            config: json!({"base_url": uri, "network_scope": "public", "project_id": "fixture-project", "request_headers": {"x-custom-client": "fixture-client"}}),
            credential: UpstreamCredential::OAuth { access_token: "fixture-access".into(), refresh_token: None, expires_at: None, header: "authorization".into(), prefix: "Bearer ".into(), adapter_state: None, proxy_url: None, proxy_network_scope: None },
            oauth_session_id: None, oauth_driver: None, oauth_refresh_url: None,
        }, state.config.key_pepper.as_bytes()).await.unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: tenant.into(),
            public_model: "image-replay-model".into(),
            upstream_account_id: upstream_account.id,
            upstream_model: upstream_model.into(),
            protocol: "generation".into(),
            priority: 0,
        })
        .await
        .unwrap();
    state
        .db
        .upsert_generation_price("image-replay-model", "USD", "image", Decimal::new(3, 1))
        .await
        .unwrap();
    let granted = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: tenant.into(),
                principal_external_id: "native-fixture".into(),
                alias: "native-fixture".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();

    let pool = sqlx::PgPool::connect(&database_url).await.unwrap();
    let balance_before: i64 =
        sqlx::query_scalar("SELECT SUM(available_micros)::BIGINT FROM credit_accounts")
            .fetch_one(&pool)
            .await
            .unwrap();
    let a = state.clone();
    let key = granted.key.clone();
    let request =
        tokio::spawn(
            async move { post_openai_image(&a, &key, "dual-host-key", "draw a fox").await },
        );
    tokio::time::timeout(std::time::Duration::from_secs(30), entered.notified())
        .await
        .unwrap();
    let overlapping = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        post_openai_image(&second, &granted.key, "dual-host-key", "draw a fox"),
    )
    .await;
    // Always release and drain A before asserting B. A duplicate upstream call
    // receives its own permit so a regression fails promptly with its count.
    release.notify_one();
    release.notify_one();
    let response = tokio::time::timeout(std::time::Duration::from_secs(20), request)
        .await
        .expect("host A did not drain after upstream release")
        .unwrap();
    let overlapping = overlapping.unwrap_or_else(|_| {
        panic!(
            "host B timed out while A was in flight; upstream dispatches={}",
            dispatches.load(std::sync::atomic::Ordering::SeqCst)
        )
    });
    assert_eq!(overlapping.status(), StatusCode::CONFLICT);
    let body = axum::body::to_bytes(overlapping.into_body(), 65536)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("still in progress"));
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["data"][0]["b64_json"],
        "bW9jay1wbmc="
    );
    let replay = post_openai_image(&second, &granted.key, "dual-host-key", "draw a fox").await;
    assert_eq!(replay.status(), StatusCode::CONFLICT);
    let body = axum::body::to_bytes(replay.into_body(), 65536)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["code"],
        "image_result_not_retained"
    );
    let mismatch = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        post_openai_image(
            &second,
            &granted.key,
            "dual-host-key",
            "draw a different fox",
        ),
    )
    .await
    .expect("different-body replay timed out");
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    // Counts and balance below include both replay attempts.
    let paid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_records WHERE submission_started_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(paid, 1);
    let reservations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reservations, 1);
    let settled: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations WHERE settled_at IS NOT NULL AND actual_micros = 300000").fetch_one(&pool).await.unwrap();
    assert_eq!(settled, 1);
    let balance_after: i64 =
        sqlx::query_scalar("SELECT SUM(available_micros)::BIGINT FROM credit_accounts")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(balance_before - balance_after, 300000);
    assert_eq!(dispatches.load(std::sync::atomic::Ordering::SeqCst), 1);
    server.abort();
}
