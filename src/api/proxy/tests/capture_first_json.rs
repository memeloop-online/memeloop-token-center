use super::*;

#[tokio::test]
async fn capture_json_preserves_authenticated_delivery_single_dispatch_and_financial_receipt() {
    let upstream = MockServer::start().await;
    let reply = completed_response_with_usage(10, 2);
    let delivered_wire = serde_json::to_vec(&reply).unwrap();
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(body_partial_json(
            json!({"input":"完整合成正文", "stream":false}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(reply))
        .expect(1)
        .mount(&upstream)
        .await;
    eprintln!("capture_first_json phase=fixture_begin");
    let fixture = Box::pin(response_usage_fixture(
        "capture-first-json-single-dispatch",
        &upstream,
        256,
    ))
    .await;
    eprintln!("capture_first_json phase=fixture_ready");
    let request = json!({"model":fixture.model, "input":"完整合成正文", "stream":false, "max_output_tokens":16});
    let response = Box::pin(send_response_usage_request(&fixture, &request)).await;
    eprintln!("capture_first_json phase=response_received");
    assert_eq!(response.status(), StatusCode::OK);
    let delivered = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert_eq!(delivered.as_ref(), delivered_wire);
    assert_eq!(blake3::hash(&delivered), blake3::hash(&delivered_wire));
    wait_for_request_settlement(&fixture, 1).await;
    let requests = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].status_code, Some(200));
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let ledger_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ledger_entries l JOIN request_records q ON q.reservation_id = l.source WHERE q.id = $1",
    ).bind(requests[0].request_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(ledger_count, 1);
    for broken in [
        br#"{"model":"test","model":"other"}"#.as_slice(),
        br#"{"model":"test"}{}"#,
        b"{",
    ] {
        let response = Box::pin(
            router_for_role(fixture.state.clone(), RuntimeRole::Gateway).oneshot(
                Request::post("/v1/responses")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
                    .body(Body::from(Bytes::copy_from_slice(broken)))
                    .unwrap(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let _ = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
    }
    let sent = upstream.received_requests().await.unwrap();
    assert_eq!(
        sent.len(),
        1,
        "invalid JSON never dispatches or replays the valid request"
    );
    let original: Value = serde_json::from_slice(&sent[0].body).unwrap();
    assert_eq!(original["input"], request["input"]);
    upstream.verify().await;
    pool.close().await;
}
