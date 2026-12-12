use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_async, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[tokio::test]
async fn websocket_reuses_one_upstream_for_only_new_input_and_settles_each_turn() {
    let fixture = codex_route_fixture("websocket").await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let upstream_model = fixture.upstream_model.clone();
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for index in 0..2 {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["model"], upstream_model);
            assert_eq!(request["type"], "response.create");
            if index == 0 {
                assert!(request.get("previous_response_id").is_none());
                assert_eq!(request["input"][0]["content"], "first");
            } else {
                assert_eq!(request["previous_response_id"], "resp-0");
                assert_eq!(request["input"], json!([{"role":"user","content":"next"}]));
            }
            let mut response = completed_response_with_usage(3, 7);
            response["id"] = format!("resp-{index}").into();
            for event in [
                json!({"type":"response.created","response":{"id":response["id"]}}),
                json!({"type":"response.completed","response":response}),
            ] {
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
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
    let (mut client, response) = connect_async(handshake.clone()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut frame = json!({"type":"response.create","model":fixture.model,
        "input":[{"role":"user","content":"first"}]});
    for index in 0..2 {
        client
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        for event in ["response.created", "response.completed"] {
            let message = tokio::time::timeout(Duration::from_secs(10), client.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let value: Value = serde_json::from_str(&message).unwrap();
            assert_eq!(value["type"], event, "{value}");
            assert_eq!(value["response"]["id"], format!("resp-{index}"));
        }
        frame["previous_response_id"] = format!("resp-{index}").into();
        frame["input"][0]["content"] = "next".into();
    }
    peer.await.unwrap();
    client.close(None).await.unwrap();
    let (mut reconnect, _) = connect_async(handshake).await.unwrap();
    reconnect
        .send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
    let message = reconnect
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let value: Value = serde_json::from_str(&message).unwrap();
    assert_eq!(value["error"]["code"], "previous_response_not_found");
    wait_for_request_settlement(&fixture, 2).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.status_code, Some(200));
        assert_eq!((row.input_tokens, row.output_tokens), (3, 7));
    }
    gateway.abort();
}
