use super::*;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

async fn gateway_client(
    fixture: &CodexRouteFixture,
    upstream: &TcpListener,
) -> (
    WebSocketStream<MaybeTlsStream<TcpStream>>,
    tokio::task::JoinHandle<()>,
) {
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let app = router_for_role(fixture.state.clone(), RuntimeRole::Gateway).layer(axum::Extension(
        crate::api::responses_ws::TestEndpoint(endpoint),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/responses", listener.local_addr().unwrap());
    let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut handshake = url.into_client_request().unwrap();
    handshake.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.key).parse().unwrap(),
    );
    let (client, _) = connect_async(handshake).await.unwrap();
    (client, gateway)
}

#[tokio::test]
async fn websocket_read_error_before_first_frame_keeps_execution_unknown_without_replay() {
    assert_read_error_without_replay(false).await;
}

#[tokio::test]
async fn websocket_read_error_after_created_preserves_delivery_without_replay() {
    assert_read_error_without_replay(true).await;
}

async fn assert_read_error_without_replay(send_created: bool) {
    let fixture = codex_route_fixture("websocket-no-first-frame").await;
    let (fixture, preparations) = super::super::codex_forward::bind(fixture).await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut client, gateway) = gateway_client(&fixture, &upstream).await;
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let create = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&create).unwrap()["type"],
            "response.create"
        );
        if send_created {
            let created = json!({"type":"response.created","response":{"id":"resp-partial"}});
            socket
                .send(Message::Text(created.to_string().into()))
                .await
                .unwrap();
        }
        socket.close(None).await.unwrap();
        upstream
    });
    let create = json!({"type":"response.create","model":fixture.model,
        "input":[{"role":"user","content":"first"}]});
    client
        .send(Message::Text(create.to_string().into()))
        .await
        .unwrap();
    if send_created {
        let frame = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let created: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(created["type"], "response.created");
        assert_eq!(created["response"]["id"], "resp-partial");
    }
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.failed");
    assert_eq!(
        event["response"]["error"]["code"],
        "upstream_stream_read_error"
    );
    assert!(event["response"].get("id").is_none());
    let upstream = peer.await.unwrap();
    super::super::cancellation::assert_single_unknown_receipt(
        &fixture,
        502,
        Some("upstream_stream_read_error"),
    )
    .await;
    assert_eq!(preparations.load(Ordering::Relaxed), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), upstream.accept())
            .await
            .is_err()
    );
    gateway.abort();
}

#[tokio::test]
async fn websocket_interrupt_requires_matching_ack_and_terminal_and_never_commits_a_parent() {
    for (ack, reason, status, code) in [
        (
            "response.interrupt.accepted",
            "interrupted",
            499,
            "client_cancelled",
        ),
        (
            "response.interrupt.failed",
            "interrupted",
            502,
            "upstream_incomplete_response",
        ),
        (
            "response.interrupt.accepted",
            "max_output_tokens",
            502,
            "upstream_incomplete_response",
        ),
    ] {
        let fixture = codex_route_fixture("websocket-interrupted-usage").await;
        let (fixture, preparations) = super::super::codex_forward::bind(fixture).await;
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut client, gateway) = gateway_client(&fixture, &upstream).await;
        let id = "resp-interrupt-test";
        let peer = tokio::spawn(async move {
            let (stream, _) = upstream.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let create = socket.next().await.unwrap().unwrap().into_text().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&create).unwrap()["type"],
                "response.create"
            );
            let mut response = completed_response_with_usage(3, 1);
            response["id"] = json!(id);
            response["status"] = json!("incomplete");
            response["output"] = json!([]);
            response["metadata"] = json!({"padding":"x".repeat(124000)});
            response["incomplete_details"] = json!({"reason":reason});
            // Eight messages, including two opaque envelopes between the
            // acknowledgement and the large provider terminal.
            for event in [
                json!({"type":"response.created","response":{"id":id}}),
                json!({"type":"response.in_progress","response":{"id":id}}),
                json!({"type":"response.metadata","response_id":id}),
                json!({"type":"responsesapi.websocket_timing"}),
                json!({"type":ack,"response_id":id}),
                json!({"type":"response.metadata","response_id":id}),
                json!({"type":"responsesapi.websocket_timing"}),
                json!({"type":"response.incomplete","response":response}),
            ] {
                if event["type"] == ack {
                    let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
                    assert_eq!(
                        serde_json::from_str::<Value>(&text).unwrap(),
                        json!({"type":"response.interrupt","response_id":id,"mode":"discard_partial_items"})
                    );
                }
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
            assert_socket_closes_without_business_frame(&mut socket).await;
        });
        tokio::time::timeout(Duration::from_secs(15), async {
            let mut create = json!({"type":"response.create","model":fixture.model,
                "input":[{"role":"user","content":"first"}]});
            client
                .send(Message::Text(create.to_string().into()))
                .await
                .unwrap();
            let created = client.next().await.unwrap().unwrap().into_text().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&created).unwrap()["response"]["id"],
                id
            );
            client
                .send(Message::Text(
                    json!({"type":"response.interrupt","response_id":id,
                "mode":"discard_partial_items"})
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            for kind in ["response.in_progress", ack, "response.incomplete"] {
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let event: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(event["type"], kind);
                if kind == "response.incomplete" {
                    assert_eq!(event["response"]["incomplete_details"]["reason"], reason);
                    assert_eq!(event["response"]["usage"]["output_tokens"], 1);
                    assert_eq!(
                        event["response"]["metadata"]["padding"]
                            .as_str()
                            .unwrap()
                            .len(),
                        124000
                    );
                }
            }
            create["previous_response_id"] = json!(id);
            client
                .send(Message::Text(create.to_string().into()))
                .await
                .unwrap();
            assert_eq!(
                next_terminal(&mut client).await["error"]["code"],
                "previous_response_not_found"
            );
            peer.await.unwrap();
        })
        .await
        .unwrap();
        // This fixture owns one request. The operational ACK can precede
        // finance; join the producer before the journal, then read the view
        // once instead of competing with the SQLite writer on every poll.
        let mut phase = "stream owner";
        let rows = tokio::time::timeout(TERMINAL_OBSERVATION_TIMEOUT, async {
            fixture.state.proxy_lifecycles.wait_for_idle().await;
            phase = "terminal journal";
            fixture.state.pending_terminals.drain().await;
            phase = "settlement readback";
            fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap()
        })
        .await
        .unwrap_or_else(|_| panic!("{ack}/{reason}: stalled at {phase}"));
        assert_eq!(rows.len(), 1, "{ack}/{reason}");
        assert!(
            rows[0].completed_at.is_some(),
            "{ack}/{reason}: drained without settlement, usage_basis={:?}",
            rows[0].usage_basis
        );
        assert_eq!(rows[0].status_code, Some(status));
        assert_eq!(rows[0].error_code.as_deref(), Some(code));
        assert_eq!(
            rows[0].usage_basis,
            Some(crate::model::RequestUsageBasis::ProviderReported)
        );
        assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 1));
        assert_ne!(rows[0].cost, "0");
        assert_eq!(preparations.load(Ordering::Relaxed), 1);
        assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
        // Reject a persisted parent as well as an in-memory continuation.
        let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
        let parent: Option<String> = sqlx::query_scalar(
            "SELECT upstream_response_id FROM conversation_observations WHERE request_id = $1",
        )
        .bind(rows[0].request_id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            parent.is_none(),
            "{ack}/{reason}: committed an incomplete parent"
        );
        pool.close().await;
        gateway.abort();
    }
}
