use super::*;

#[tokio::test]
async fn codex_forwards_while_database_health_remains_in_cooldown() {
    let fixture = codex_route_fixture("no-recovery-wait").await;
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(completed_codex_sse("direct"), "text/event-stream"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    fixture
        .state
        .db
        .record_upstream_account_failure(
            fixture.upstream_account_id,
            1,
            UpstreamFailureKind::Unavailable,
        )
        .await
        .unwrap();
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model": fixture.model, "input": "direct", "stream": false}),
        ),
    )
    .await
    .expect("Codex must dispatch without waiting for health recovery");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("direct"));
    fixture.state.routing_persistence.drain_for_test().await;
    upstream.verify().await;
}
