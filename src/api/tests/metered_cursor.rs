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
    // Historical retained results remain replayable. Seed through the original
    // archive and start/finish APIs before holding the observation gates.
    let historical = if image {
        let request_id = Uuid::now_v7();
        let payload = json!({"model":model,"prompt":"historical synthetic fox","n":1,"size":"1024x1024","response_format":"b64_json"});
        let idempotency = crate::db::GenerationJobIdempotency {
            key: "cursor-historical-image".into(),
            request_hash: crate::generation::generation_request_hash(model, &payload),
        };
        let price = state
            .db
            .generation_price(model, &key.currency)
            .await
            .unwrap()
            .reservation_price()
            .unwrap();
        let reservation = match state
            .db
            .start_synchronous_image_request(crate::db::StartSynchronousImageRequest {
                routing_snapshot: None,
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 0,
                output_token_ceiling: 1,
                idempotency: Some(&idempotency),
                protocol: "openai-image",
                model,
                request_object: "metadata-only-json:{}",
                upstream_account_id: Some(account.id),
                model_route_id: Some(route.id),
            })
            .await
            .unwrap()
        {
            crate::db::StartSynchronousImageResult::Started(reservation) => reservation,
            _ => panic!("fresh historical fixture owner"),
        };
        let bytes = axum::body::Bytes::from(serde_json::to_vec(&answer).unwrap());
        let locator = state.archive.put_content(bytes.clone()).await.unwrap();
        let asset_bytes = axum::body::Bytes::from_static(b"mock-png");
        let asset = crate::model::ArchivedGenerationAsset {
            asset_id: Uuid::now_v7(),
            index: 0,
            object_locator: state.archive.put_content(asset_bytes).await.unwrap(),
            mime_type: "image/png".into(),
            size_bytes: 8,
            filename: "synthetic.png".into(),
        };
        state
            .db
            .finish_synchronous_image_request(crate::db::FinishSynchronousImageRequest {
                key_id: key.key_id,
                idempotency_key: Some(&idempotency.key),
                request_id,
                reservation: &reservation,
                status_code: 200,
                duration_ms: 1,
                input_tokens: 0,
                output_tokens: 1,
                error_code: None,
                response_object: &locator,
                assets: &[asset],
            })
            .await
            .unwrap();
        Some((request_id, payload, bytes))
    } else {
        None
    };
    let mut gate = state.db.begin_write_transaction().await.unwrap();
    crate::db::lock_request_stats_projection_rebuild_in_transaction(&mut gate)
        .await
        .unwrap();
    crate::db::allocate_request_event_cursor(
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router_for_role(state.clone(), RuntimeRole::Gateway);
    let server = tokio::spawn(async move {
        crate::server::serve(listener, app, std::future::pending())
            .await
            .unwrap();
    });
    let client = reqwest::Client::new();
    let send = || async {
        let mut request = client
            .post(format!("http://{address}{endpoint}"))
            .bearer_auth(&issued.key)
            .header("content-type", &content_type)
            .body(payload.clone());
        if image {
            request = request.header("idempotency-key", "cursor-image-once");
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let id = response
            .headers()
            .get("x-mtc-request-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let bytes = response.bytes().await.unwrap();
        (status, id, bytes)
    };
    let (status, request_id, body) =
        tokio::time::timeout(Duration::from_secs(10), Box::pin(send()))
            .await
            .expect("client must receive HTTP EOF while observation gates are held");
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&body).unwrap();
    if image {
        assert_eq!(value["data"][0]["b64_json"], answer["data"][0]["b64_json"]);
    } else {
        assert_eq!(value, answer);
    }
    if image {
        let (status, replay_id, replay_body) =
            tokio::time::timeout(Duration::from_secs(5), Box::pin(send()))
                .await
                .expect("idempotent client replay must reach EOF while gates are held");
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(replay_id, request_id);
        assert_eq!(
            serde_json::from_slice::<Value>(&replay_body).unwrap()["error"]["code"],
            "image_result_not_retained"
        );
        let (historical_id, historical_payload, historical_bytes) = historical.as_ref().unwrap();
        let replay = tokio::time::timeout(Duration::from_secs(10), async {
            let response = client
                .post(format!("http://{address}{endpoint}"))
                .bearer_auth(&issued.key)
                .header("idempotency-key", "cursor-historical-image")
                .json(historical_payload)
                .send()
                .await
                .unwrap();
            let status = response.status();
            let id = response.headers()["x-mtc-request-id"]
                .to_str()
                .unwrap()
                .to_owned();
            (status, id, response.bytes().await.unwrap())
        })
        .await
        .expect("historical retained replay must reach HTTP EOF while gates are held");
        assert_eq!(replay.0, StatusCode::OK);
        assert_eq!(replay.1, historical_id.to_string());
        assert_eq!(&replay.2, historical_bytes);
        let historical_ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE source=(SELECT reservation_id FROM request_records WHERE id=$1)")
            .bind(historical_id.to_string()).fetch_one(&pool).await.unwrap();
        let historical_assets: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM generation_assets WHERE request_id=$1")
                .bind(historical_id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((historical_ledger, historical_assets), (1, 1));
        assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    }
    let terminal: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records r JOIN terminal_projection_outbox t ON t.request_id = r.id WHERE r.id = $1 AND r.status_code = 200 AND r.completed_at IS NOT NULL AND t.projected_at IS NULL")
        .bind(&request_id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        terminal, 1,
        "financial terminal and pending projection commit before delivery"
    );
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
    assert_eq!(
        assets, 0,
        "new metadata-only image responses do not retain assets"
    );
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
    if let Some((historical_id, _, _)) = historical {
        let retained_counts: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM ledger_entries WHERE source=(SELECT reservation_id FROM request_records WHERE id=$1)), (SELECT COUNT(*) FROM generation_assets WHERE request_id=$1)")
            .bind(historical_id.to_string()).fetch_one(&pool).await.unwrap();
        assert_eq!(retained_counts, (1, 1));
    }
    upstream.verify().await;
    state.persistence.drain_for_test().await;
    server.abort();
    let _ = server.await;
    pool.close().await;
    state.db.close().await;
    isolated.cleanup().await;
}
