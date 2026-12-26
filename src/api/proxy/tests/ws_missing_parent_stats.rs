use super::*;
use futures_util::{SinkExt, StreamExt};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::{
    accept_async, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[tokio::test]
async fn unavailable_idle_websocket_records_local_missing_parent() {
    let fixture = codex_route_fixture("ws-missing-parent-stats").await;

    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_peer = accepted.clone();
    let idle_closed = Arc::new(Notify::new());
    let idle_closed_peer = idle_closed.clone();
    let peer = tokio::spawn(async move {
        loop {
            let (stream, _) = upstream.accept().await.unwrap();
            if accepted_peer.fetch_add(1, Ordering::SeqCst) != 0 {
                drop(stream);
                continue;
            }

            let mut socket = accept_async(stream).await.unwrap();
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["type"], "response.create");

            let mut response = completed_response_with_usage(3, 7);
            response["id"] = "resp-missing-parent".into();
            for event in [
                json!({"type":"response.created","response":{"id":response["id"]}}),
                json!({"type":"response.completed","response":response}),
            ] {
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
            socket.close(None).await.unwrap();
            idle_closed_peer.notify_one();
        }
    });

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
    let (mut client, _) = connect_async(handshake).await.unwrap();

    let mut request = json!({
        "type":"response.create",
        "model":fixture.model,
        "input":[{"role":"user","content":"first"}]
    });
    client
        .send(Message::Text(request.to_string().into()))
        .await
        .unwrap();
    let response_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let message = client.next().await.unwrap().unwrap().into_text().unwrap();
            let event: Value = serde_json::from_str(&message).unwrap();
            if event["type"] == "response.completed" {
                break event["response"]["id"].as_str().unwrap().to_owned();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(response_id, "resp-missing-parent");

    // The completed turn will commit this socket before dispatching another
    // create. Wait until its close frame has been flushed so that continuation
    // deterministically exercises the unavailable-idle-socket path.
    tokio::time::timeout(Duration::from_secs(10), idle_closed.notified())
        .await
        .unwrap();
    request["previous_response_id"] = response_id.into();
    request["input"][0]["content"] = "next".into();
    client
        .send(Message::Text(request.to_string().into()))
        .await
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(10), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["status"], 400, "{reply}");
    assert_eq!(reply["error"]["type"], "invalid_request_error");
    assert_eq!(reply["error"]["code"], "previous_response_not_found");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);

    // Accounting can commit before the independent operational receipt.
    // The successful first turn's receipt cannot satisfy the local error check.
    let rows = wait_for_settled_rows(&fixture, 2, |rows| {
        rows.iter().any(|row| {
            row.error_code.as_deref() == Some("previous_response_not_found")
                && row.operational_terminal.is_some()
        })
    })
    .await;
    assert_eq!(rows.len(), 2);
    let missing = rows
        .iter()
        .find(|row| row.error_code.as_deref() == Some("previous_response_not_found"))
        .expect("missing-parent request statistics");
    assert_eq!(missing.status_code, Some(400));
    assert!(missing.completed_at.is_some());
    assert!(missing.operational_terminal.is_some());
    let key = fixture
        .state
        .db
        .authenticate_key(&fixture.key, fixture.state.config.key_pepper.as_bytes())
        .await
        .unwrap();
    assert!(
        fixture
            .state
            .archive
            .supplier_summary(key.tenant_id, missing.request_id)
            .await
            .unwrap()
            .is_none()
    );

    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let settled_zero_cost: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM request_records request \
         JOIN usage_reservations reservation ON reservation.id = request.reservation_id \
         WHERE request.id = $1 AND reservation.status = 'settled' AND reservation.actual_micros = 0",
    )
    .bind(missing.request_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(settled_zero_cost, 1);
    pool.close().await;

    client.close(None).await.unwrap();
    gateway.abort();
    peer.abort();
}
