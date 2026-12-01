use super::*;
use futures_util::StreamExt;

#[tokio::test]
async fn discarded_response_does_not_advance_stage_while_standby_headers_are_pending() {
    let primary = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429))
        .expect(1)
        .mount(&primary)
        .await;
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let standby = axum::Router::new().route("/v1/chat/completions",axum::routing::post({
        let entered = entered.clone();
        let release = release.clone();
        move || async move {
            entered.notify_one();
            release.notified().await;
            axum::Json(json!({"id":"standby","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, standby).await.unwrap() });
    let fixture = resilient_route_fixture("stage-failover", &[(primary.uri(), 0), (uri, 10)]).await;
    let (response, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            send_resilient_chat(&fixture, Some("stage-failover"), false),
            async {
                entered.notified().await;
                fixture.state.routing_persistence.drain_for_test().await;
                let rows = fixture
                    .state
                    .db
                    .list_requests(fixture.key_id, 10)
                    .await
                    .unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0].in_flight_stage.as_deref(),
                    Some("upstream_response_headers")
                );
                assert!(rows[0].completed_at.is_none());
                release.notify_one();
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    primary.verify().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn blocked_stage_write_does_not_delay_headers_first_chunk_or_eof() {
    let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("PostgreSQL required");
    let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
    let upstream = MockServer::start().await;
    let sse = completed_codex_sse("stage observation is independent");
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse.as_bytes().to_vec(), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = response_usage_fixture_on_database(
        "blocked-stage",
        upstream.uri(),
        256,
        Some("openai-chat-usage-only"),
        "http-json",
        "gpt-5.6-sol",
        ResponseUsageFixtureOptions {
            extra_upstream_config: json!({}),
            credential: UpstreamCredential::ApiKey {
                value: "synthetic".into(),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
            },
        },
        Some(isolated.url().to_owned()),
    )
    .await;
    let pool = sqlx::AnyPool::connect(isolated.url()).await.unwrap();
    // Stop only the stage UPDATE, before it locks any request row. Holding the row itself
    // would also halt the legitimate settlement and would not isolate this dependency.
    sqlx::raw_sql("CREATE FUNCTION stage_contract_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(813213,1); RETURN NULL; END $$;
        CREATE TRIGGER stage_contract_gate BEFORE UPDATE OF in_flight_stage ON request_records FOR EACH STATEMENT EXECUTE FUNCTION stage_contract_wait();")
        .execute(&pool).await.unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(813213,1)")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let request =
        json!({"model":fixture.model,"input":"stage test","stream":true,"max_output_tokens":16});
    tokio::time::timeout(Duration::from_secs(15), async {
        let (response, ()) = tokio::join!(send_response_usage_request(&fixture, &request), async {
            loop {
                let waiting: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE l.locktype='advisory' AND l.classid=813213 AND l.objid=1 AND NOT l.granted AND a.datname=current_database() AND a.application_name LIKE 'mtc-routing-persistence/%')")
                    .fetch_one(&pool).await.unwrap();
                if waiting {break;}
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let mut bytes = stream.next().await.unwrap().unwrap().to_vec();
        assert!(!bytes.is_empty());
        while let Some(chunk) = stream.next().await {bytes.extend_from_slice(&chunk.unwrap());}
        assert_eq!(bytes, sse.as_bytes());
        wait_for_request_settlement(&fixture, 1).await;
    }).await.expect("client delivery and settlement must finish with stage writes still blocked");
    blocker.rollback().await.unwrap();
    fixture.state.routing_persistence.drain_for_test().await;
    let row = sqlx::query("SELECT r.status_code,r.in_flight_stage,(SELECT COUNT(*) FROM ledger_entries l WHERE l.source=r.reservation_id) AS charges FROM request_records r WHERE r.key_id=$1 AND r.completed_at IS NOT NULL")
        .bind(fixture.key_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(row.try_get::<i64, _>("status_code").unwrap(), 200);
    assert_eq!(
        row.try_get::<Option<String>, _>("in_flight_stage").unwrap(),
        None
    );
    assert_eq!(row.try_get::<i64, _>("charges").unwrap(), 1);
    upstream.verify().await;
    pool.close().await;
    drop(fixture);
    isolated.cleanup().await;
}
