// CI-only adapter copied into each fixed host checkout. No runtime changes.
use super::*;
#[tokio::test]
#[ignore = "requires mixed-host runner and isolated PostgreSQL"]
async fn antigravity_mixed_process_adapter() {
    let phase = std::env::var("MTC_MIXED_ROLE").unwrap();
    let control = std::env::var("MTC_MIXED_CONTROL").unwrap();
    let root = std::path::PathBuf::from(std::env::var("MTC_MIXED_STATE").unwrap());
    let database_url = std::env::var("MTC_DUAL_HOST_DATABASE_URL").unwrap();
    let mut config = Config::for_test(database_url.clone());
    config.plugin_dir = Some(std::env::var("MTC_IMAGE_WIRE_PACKAGE").unwrap());
    let state = AppState::initialize(config).await.unwrap();
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(120))
        .build()
        .unwrap();
    let key = if phase == "submitter" {
        let uri = control.clone();
        let driver = "google-antigravity";
        let upstream_model = "fixture-google-image";
        let tenant = "mixed-process-fixture";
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

        std::fs::write(root.join("key"), &granted.key).unwrap();
        client
            .get(format!("{control}/bootstrap"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        granted.key
    } else {
        client
            .get(format!("{control}/wait-upstream"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        std::fs::read_to_string(root.join("key")).unwrap()
    };
    if phase == "submitter" {
        let response = post_openai_image(&state, &key, "mixed-process-key", "draw a fox").await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["data"][0]["b64_json"],
            "bW9jay1wbmc="
        );
        client
            .get(format!("{control}/submitter-done"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    } else {
        let overlap = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            post_openai_image(&state, &key, "mixed-process-key", "draw a fox"),
        )
        .await;
        client
            .get(format!("{control}/release"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let overlap = overlap.expect("candidate overlap timed out");
        assert_eq!(overlap.status(), StatusCode::CONFLICT);
        let bytes = axum::body::to_bytes(overlap.into_body(), 65536)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("still in progress"));
        client
            .get(format!("{control}/wait-submitter-done"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let replay = post_openai_image(&state, &key, "mixed-process-key", "draw a fox").await;
        assert_eq!(replay.status(), StatusCode::CONFLICT);
        let bytes = axum::body::to_bytes(replay.into_body(), 65536)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["code"],
            "image_result_not_retained"
        );
        let pool = sqlx::PgPool::connect(&database_url).await.unwrap();
        for query in [
            "SELECT COUNT(*) FROM request_records WHERE submission_started_at IS NOT NULL",
            "SELECT COUNT(*) FROM usage_reservations",
            "SELECT COUNT(*) FROM usage_reservations WHERE settled_at IS NOT NULL AND actual_micros=300000",
        ] {
            let count: i64 = sqlx::query_scalar(query).fetch_one(&pool).await.unwrap();
            assert_eq!(count, 1);
        }
        let balance: i64 =
            sqlx::query_scalar("SELECT SUM(available_micros)::BIGINT FROM credit_accounts")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(balance, 700000);
    }
}
