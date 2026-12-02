use super::*;
use crate::db::{CreateKeyInput, CreateModelRouteInput, CreateUpstreamAccountInput};
use crate::model::KeyPolicy;
use crate::provider::UpstreamCredential;
use rust_decimal::Decimal;

#[tokio::test]
#[ignore = "requires MTC_TEST_POSTGRES_URL"]
async fn postgres_audio_delivers_before_observation_cursor_unlock() {
    Box::pin(delivers_before_observation_cursor_unlock(false)).await;
}

#[tokio::test]
#[ignore = "requires MTC_TEST_POSTGRES_URL"]
async fn postgres_image_delivers_and_replays_before_observation_cursor_unlock() {
    Box::pin(delivers_before_observation_cursor_unlock(true)).await;
}

async fn delivers_before_observation_cursor_unlock(image: bool) {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("MTC_TEST_POSTGRES_URL");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let mut config = Config::for_test(isolated.url().to_owned());
    config.terminal_projection_enabled = true;
    config.archive_backend = ArchiveBackend::Memory;
    let state = Box::pin(AppState::initialize(config)).await.unwrap();
    let upstream = MockServer::start().await;
    let (endpoint, model, protocol, unit, answer) = if image {
        (
            "/v1/images/generations",
            "cursor-image",
            "generation",
            "image",
            json!({"created":1,"data":[{"b64_json":"bW9jay1wbmc="}]}),
        )
    } else {
        (
            "/v1/audio/transcriptions",
            "cursor-audio",
            "openai-audio",
            "second",
            json!({"text":"complete synthetic transcription"}),
        )
    };
    Mock::given(method("POST"))
        .and(path(endpoint))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer.clone()))
        .expect(1)
        .mount(&upstream)
        .await;
    let account = state.db.create_upstream_account(CreateUpstreamAccountInput {
        tenant_external_id: model.into(), name: "cursor synthetic".into(), driver: "http-json".into(),
        config: json!({"base_url":if image { format!("{}/v1", upstream.uri()) } else { upstream.uri() },"network_scope":"private"}),
        credential: UpstreamCredential::None, oauth_session_id: None, oauth_driver: None, oauth_refresh_url: None,
    }, state.config.key_pepper.as_bytes()).await.unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: model.into(),
            public_model: model.into(),
            upstream_account_id: account.id,
            upstream_model: model.into(),
            protocol: protocol.into(),
            priority: 0,
        })
        .await
        .unwrap();
    state
        .db
        .upsert_generation_price(model, "USD", unit, Decimal::new(1, 1))
        .await
        .unwrap();
    let issued = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: model.into(),
                principal_external_id: "synthetic".into(),
                alias: "synthetic".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::TEN,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let key = state
        .db
        .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(isolated.url()).await.unwrap();
    let mut gate = state.db.begin_write_transaction().await.unwrap();
    crate::db::lock_request_stats_projection_rebuild_in_transaction(&mut gate)
        .await
        .unwrap();
    crate::db::requests::allocate_request_event_cursor(
        &mut gate,
        crate::db::unix_millis(),
        &key.tenant_id.to_string(),
        &key.key_id.to_string(),
        &Uuid::now_v7().to_string(),
    )
    .await
    .unwrap();
    let (content_type, payload) = if image {
        ("application/json".to_owned(), serde_json::to_vec(&json!({"model":model,"prompt":"synthetic fox","n":1,"size":"1024x1024","response_format":"b64_json"})).unwrap())
    } else {
        let mut wav = Vec::new();
        for bytes in [
            b"RIFF".as_slice(),
            &32036_u32.to_le_bytes(),
            b"WAVEfmt ",
            &16_u32.to_le_bytes(),
            &1_u16.to_le_bytes(),
            &1_u16.to_le_bytes(),
            &16000_u32.to_le_bytes(),
            &32000_u32.to_le_bytes(),
            &2_u16.to_le_bytes(),
            &16_u16.to_le_bytes(),
            b"data",
            &32000_u32.to_le_bytes(),
        ] {
            wav.extend_from_slice(bytes);
        }
        wav.resize(32044, 0);
        let boundary = "cursor-synthetic-boundary";
        let mut bytes = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{model}\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"synthetic.wav\"\r\nContent-Type: audio/wav\r\n\r\n").into_bytes();
        bytes.extend(wav);
        bytes.extend(format!("\r\n--{boundary}--\r\n").bytes());
        (format!("multipart/form-data; boundary={boundary}"), bytes)
    };
    let send = || {
        let mut request = Request::post(endpoint)
            .header(header::AUTHORIZATION, format!("Bearer {}", issued.key))
            .header(header::CONTENT_TYPE, &content_type);
        if image {
            request = request.header("idempotency-key", "cursor-image-once");
        }
        router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(request.body(Body::from(payload.clone())).unwrap())
    };
    let response = tokio::time::timeout(Duration::from_secs(10), Box::pin(send()))
        .await
        .expect("HTTP must complete while observation gates are held")
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let request_id = response
        .headers()
        .get("x-mtc-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        axum::body::to_bytes(response.into_body(), 1024 * 1024),
    )
    .await
    .unwrap()
    .unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    if image {
        assert_eq!(value["data"][0]["b64_json"], answer["data"][0]["b64_json"]);
    } else {
        assert_eq!(value, answer);
    }
    if image {
        let replay = tokio::time::timeout(Duration::from_secs(5), Box::pin(send()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let replay_body = axum::body::to_bytes(replay.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(replay_body, body);
    }
    let ledger:i64=sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE source=(SELECT reservation_id FROM request_records WHERE id=$1)").bind(&request_id).fetch_one(&pool).await.unwrap();
    assert_eq!(ledger, 1);
    let pending: i64 =
        sqlx::query_scalar("SELECT started_event_pending FROM request_records WHERE id=$1")
            .bind(&request_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 1);
    let assets: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM generation_assets WHERE request_id=$1")
            .bind(&request_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(assets, if image { 1 } else { 0 });
    gate.rollback().await.unwrap();
    state
        .db
        .publish_pending_proxy_started_events()
        .await
        .unwrap();
    for _ in 0..2 {
        let owner = Uuid::now_v7();
        for id in state
            .db
            .claim_terminal_projection_tasks(owner, 32)
            .await
            .unwrap()
        {
            state
                .db
                .project_claimed_terminal_projection_task(owner, id)
                .await
                .unwrap();
        }
        state
            .db
            .publish_pending_proxy_started_events()
            .await
            .unwrap();
    }
    let kinds: Vec<String> = sqlx::query_scalar(
        "SELECT event_kind FROM request_events WHERE request_id=$1 ORDER BY event_at,event_id",
    )
    .bind(&request_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    // The existing deferred worker publishes the terminal event as projected.
    assert_eq!(kinds, vec!["started", "projected"]);
    let ledger_after:i64=sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE source=(SELECT reservation_id FROM request_records WHERE id=$1)").bind(&request_id).fetch_one(&pool).await.unwrap();
    assert_eq!(ledger_after, 1);
    let assets_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM generation_assets WHERE request_id=$1")
            .bind(&request_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(assets_after, assets);
    upstream.verify().await;
    state.persistence.drain_for_test().await;
    pool.close().await;
    state.db.close().await;
    isolated.cleanup().await;
}
