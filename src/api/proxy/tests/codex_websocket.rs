use super::*;
use codex_transport::websocket::{Session, WireSession};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_async, connect_async,
    tungstenite::{Message, client::IntoClientRequest, handshake::server},
};

struct CheckAccount(Vec<String>);

async fn websocket_session_turn(
    session: &Session,
    route: &ResolvedUpstream,
    client: &reqwest::Client,
    plan: &crate::plugin::provider_forward::WebSocketPlan,
    transport: Uuid,
    mut request: Value,
) -> Result<Value, (&'static str, Option<(u16, &'static str)>)> {
    let headers = reqwest::header::HeaderMap::new();
    let approved = crate::plugin::provider_forward::ForwardRequest {
        websocket: Some(plan),
        path: "/responses",
        headers: &headers,
    };
    let wire = WireSession::resolve("websocket-age-session", Some(&approved), true).unwrap();
    let (_downstream_sender, downstream) = tokio::sync::watch::channel(());
    let (turn, replay) = session
        .prepare(&mut request, downstream, true)
        .map_err(|code| (code, None))?;
    request["type"] = json!("response.create");
    request["model"] = json!(route.upstream_model.clone());
    let body = bytes::Bytes::from(serde_json::to_vec(&request).unwrap());
    let request = client
        .post(format!("{}/responses", route.base_url))
        .build()
        .unwrap();
    let response = turn
        .execute(
            crate::api::responses_ws::upstream::Connect {
                client,
                request_id: Uuid::now_v7(),
                attempts: 1,
                delay: Duration::ZERO,
            },
            request,
            route,
            transport,
            wire,
            &body,
        )
        .await
        .map_err(|code| (code, turn.failure()))?;
    let payload = response.text().await.unwrap();
    let mut terminal = None;
    for line in payload.lines() {
        let Some(data) = line.strip_prefix("data: ") else {
            continue;
        };
        let event: Value = serde_json::from_str(data).unwrap();
        if turn.observe(&event) {
            terminal = Some(event);
        }
    }
    assert!(turn.commit(replay).is_none());
    Ok(terminal.expect("completed WebSocket response"))
}

async fn assert_socket_closes_without_business_frame(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match socket.next().await {
                None | Some(Ok(Message::Close(_))) | Some(Err(_)) => break,
                Some(Ok(Message::Text(_) | Message::Binary(_))) => {
                    panic!("expired incremental request reached upstream")
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                frame => panic!("unexpected upstream frame before close: {frame:?}"),
            }
        }
    })
    .await
    .expect("expired idle socket did not close");
}

#[tokio::test]
async fn websocket_native_http_responses_preserves_tool_history_and_model_alias() {
    let upstream = MockServer::start().await;
    let fixture = response_usage_fixture_with_uri_contract_driver_model_and_config(
        "websocket-http-responses",
        upstream.uri(),
        0,
        None,
        "http-json",
        "deepseek-v4.1-flash",
        json!({}),
    )
    .await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    for update in [
        "UPDATE model_routes SET upstream_model = $1 WHERE id = $2",
        "UPDATE model_route_upstream_accounts SET upstream_model = $1 WHERE model_route_id = $2",
    ] {
        sqlx::query(update)
            .bind("deepseek-flash")
            .bind(fixture.route_id.to_string())
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
    fixture
        .state
        .db
        .upsert_model_price("deepseek-flash", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    for index in 0..2 {
        let mut response = completed_response_with_usage(5, 3);
        response["id"] = format!("resp-http-{index}").into();
        if index == 0 {
            response["output"] = json!([{"type":"function_call","id":"fc-shell",
                "call_id":"call-shell","name":"shell","arguments":"{}","status":"completed"}]);
        } else {
            response["output"][0]["content"][0]["text"] = "hello".into();
        }
        let wire = format!(
            "event: response.completed\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"type":"response.completed","response":response})
        );
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .and(header_matcher("accept", "text/event-stream"))
            .and(body_partial_json(
                json!({"model":"deepseek-flash","stream":true}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&upstream)
            .await;
    }
    websocket_tool_roundtrip(&fixture, &upstream).await;
    let received = upstream.received_requests().await.unwrap();
    let retry: Value = received[1].body_json().unwrap();
    assert_eq!(retry["input"][0]["content"], "next");
    assert_eq!(retry["input"][1]["call_id"], "call-shell");
    assert_eq!(retry["input"][2]["call_id"], "call-shell");
    assert_eq!(retry["input"][2]["output"], "hello");
    assert_eq!(retry["reasoning"]["effort"], "high");
    assert_eq!(retry["text"]["verbosity"], "low");
    assert_eq!(retry["prompt_cache_key"], "thread-test");
    assert_eq!(retry["client_metadata"]["thread_id"], "thread-test");
    assert!(retry.get("messages").is_none());
}

#[tokio::test]
async fn websocket_http_bridge_prewarms_locally_and_rebuilds_tool_history() {
    let upstream = MockServer::start().await;
    let fixture = response_usage_fixture_with_uri_contract_driver_model_and_config(
        "websocket-chat-bridge",
        upstream.uri(),
        0,
        Some("openai-chat-usage-only"),
        "http-json",
        "deepseek-compatible-model",
        json!({"responses_transport":"chat_completions"}),
    )
    .await;
    for (index, delta, finish) in [
        (
            0,
            json!({"tool_calls":[{"index":0,"id":"call-shell","type":"function",
            "function":{"name":"shell","arguments":"{}"}}]}),
            "tool_calls",
        ),
        (1, json!({"content":"hello"}), "stop"),
    ] {
        let mut wire = [
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]}),
        json!({"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}),
    ]
    .into_iter()
    .map(|mut chunk| {
        chunk["id"] = format!("chat-bridge-{index}").into();
        chunk["model"] = fixture.upstream_model.clone().into();
        chunk["object"] = "chat.completion.chunk".into();
        format!("data: {chunk}\n\n")
    })
    .collect::<String>();
        wire.push_str("data: [DONE]\n\n");
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(body_partial_json(
                json!({"stream":true,"model":fixture.upstream_model}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&upstream)
            .await;
    }
    websocket_tool_roundtrip(&fixture, &upstream).await;
    let received = upstream.received_requests().await.unwrap();
    let forwarded: Value = received[0].body_json().unwrap();
    assert!(forwarded.get("prompt_cache_key").is_none());
    assert!(forwarded.get("client_metadata").is_none());
    assert_eq!(forwarded["reasoning_effort"], "high");
    assert_eq!(forwarded["verbosity"], "low");
    assert_eq!(forwarded["messages"][0]["role"], "user");
    let retry: Value = received[1].body_json().unwrap();
    assert_eq!(retry["messages"][1]["tool_calls"][0]["id"], "call-shell");
    assert_eq!(retry["messages"][2]["tool_call_id"], "call-shell");
    assert_eq!(retry["messages"][2]["content"], "hello");
}

async fn websocket_tool_roundtrip(fixture: &CodexRouteFixture, upstream: &MockServer) {
    let app = router_for_role(fixture.state.clone(), RuntimeRole::Gateway);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/responses", listener.local_addr().unwrap());
    let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut handshake = url.into_client_request().unwrap();
    handshake.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.key).parse().unwrap(),
    );
    handshake
        .headers_mut()
        .insert(header::USER_AGENT, "codex_exec/0.154.0".parse().unwrap());
    let (mut client, _) = connect_async(handshake).await.unwrap();
    let mut frame = json!({"type":"response.create","model":fixture.model,"generate":false,"input":[],
        "tools":[{"type":"function","name":"shell","parameters":{"type":"object","properties":{}}}],
        "client_metadata":{"thread_id":"thread-test"},"prompt_cache_key":"thread-test",
        "reasoning":{"effort":"high"},"text":{"verbosity":"low"}});
    let user = json!({"role":"user","content":"next"});
    let output = json!({"type":"function_call_output","call_id":"call-shell","output":"hello"});
    for index in 0..3 {
        client
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        let terminal = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let message = client.next().await.unwrap().unwrap().into_text().unwrap();
                let event: Value = serde_json::from_str(&message).unwrap();
                if matches!(
                    event["type"].as_str(),
                    Some("response.completed" | "error" | "response.failed")
                ) {
                    break event;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(terminal["type"], "response.completed", "{terminal}");
        let response = &terminal["response"];
        if index == 0 {
            assert_eq!(response["usage"]["total_tokens"], 0);
            assert!(upstream.received_requests().await.unwrap().is_empty());
            frame.as_object_mut().unwrap().remove("generate");
            frame["input"] = json!([user]);
        } else if index == 1 {
            let call = &response["output"][0];
            assert_eq!(call["type"], "function_call");
            assert_eq!(call["name"], "shell");
            assert_eq!(call["call_id"], "call-shell");
            frame["input"] = json!([output]);
        } else {
            assert_eq!(response["output"][0]["content"][0]["text"], "hello");
        }
        frame["previous_response_id"] = response["id"].clone();
    }
    upstream.verify().await;
    let received = upstream.received_requests().await.unwrap();
    for request in received {
        let forwarded: Value = request.body_json().unwrap();
        assert!(forwarded.get("previous_response_id").is_none());
        assert!(forwarded.get("generate").is_none());
        assert!(forwarded.get("type").is_none());
    }
    wait_for_request_settlement(fixture, 2).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!((row.input_tokens, row.output_tokens), (5, 3));
    }
    gateway.abort();
}

impl server::Callback for CheckAccount {
    fn on_request(
        self,
        request: &server::Request,
        response: server::Response,
    ) -> Result<server::Response, server::ErrorResponse> {
        assert!(
            !self
                .0
                .iter()
                .any(|key| request.headers()[header::SEC_WEBSOCKET_KEY] == key.as_str())
        );
        assert_eq!(request.headers()["chatgpt-account-id"], "account-123");
        assert_eq!(
            request.headers()["openai-beta"],
            if cfg!(feature = "experimental-plugin-revisions")
                && std::env::var_os("MTC_VERIFIED_PROVIDER_ROOT").is_none()
            {
                "responses_websockets=2026-02-07"
            } else {
                "responses_websockets=2026-02-06"
            }
        );
        assert_eq!(
            request.headers()[header::AUTHORIZATION],
            "Bearer upstream-access-secret"
        );
        Ok(response)
    }
}

#[test]
fn signed_post_alone_does_not_authorize_a_websocket() {
    use crate::plugin::provider_forward::ForwardRequest;
    let approved = ForwardRequest {
        path: "/responses",
        headers: &reqwest::header::HeaderMap::new(),
        websocket: None,
    };
    assert!(WireSession::resolve("id", Some(&approved), true).is_none());
    assert!(WireSession::resolve("id", Some(&approved), false).is_some());
    assert!(WireSession::resolve("id", None, true).is_some());
}

#[tokio::test]
async fn websocket_reuses_one_upstream_for_only_new_input_and_settles_each_turn() {
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let queued = release.clone();
    let fixture = codex_route_fixture("websocket").await;
    super::codex_proxy_groups::set_transport_policy(
        &fixture,
        json!({"connect_attempts": 3, "connect_retry_delay_millis": 0}),
    )
    .await;
    #[cfg(feature = "experimental-plugin-revisions")]
    let (fixture, preparations) = super::codex_forward::bind(fixture).await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let upstream_model = fixture.upstream_model.clone();
    let peer = tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        // Drop two complete upgrade GETs before any response. Only the third
        // socket can receive create, and it must serve both turns.
        let mut keys = Vec::new();
        for _ in 0..2 {
            let (stream, _) = upstream.accept().await.unwrap();
            let mut lines = BufReader::new(stream).lines();
            assert!(
                lines
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap()
                    .starts_with("GET ")
            );
            let mut nonce = None;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    assert_eq!(value.trim(), "0");
                }
                if name.eq_ignore_ascii_case("sec-websocket-key") {
                    nonce = Some(value.trim().to_owned());
                }
            }
            let nonce = nonce.unwrap();
            assert!(!keys.contains(&nonce));
            keys.push(nonce);
        }
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_hdr_async(stream, CheckAccount(keys))
            .await
            .unwrap();
        let mut sent = Vec::new();
        for index in 0..2 {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            sent.push(frame.len() as i64);
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["model"], upstream_model);
            assert_eq!(request["type"], "response.create");
            assert_eq!(request["parallel_tool_calls"], false);
            assert_eq!(request["context_management"][0]["type"], "compaction");
            assert!(request.get("tools").is_none());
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
                if index == 0 && event["type"] == "response.completed" {
                    queued.notified().await;
                }
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
        }
        sent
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
        "parallel_tool_calls":false,"context_management":[{"type":"compaction","compact_threshold":10000}],
        "input":[{"role":"user","content":"first"}]});
    client
        .send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
    for index in 0..2 {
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
            if index == 0 && event == "response.created" {
                frame["previous_response_id"] = "resp-0".into();
                frame["input"][0]["content"] = "next".into();
                client
                    .send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
                client
                    .send(Message::Ping(Default::default()))
                    .await
                    .unwrap();
                assert!(matches!(
                    tokio::time::timeout(Duration::from_secs(10), client.next())
                        .await
                        .unwrap(),
                    Some(Ok(Message::Pong(_)))
                ));
                release.notify_one();
            }
        }
        frame["previous_response_id"] = format!("resp-{index}").into();
    }
    let mut sent = peer.await.unwrap();
    #[cfg(feature = "experimental-plugin-revisions")]
    assert_eq!(preparations.load(std::sync::atomic::Ordering::Relaxed), 2);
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
    fixture.state.routing_persistence.drain_for_test().await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let mut recorded = Vec::new();
    for row in rows {
        assert_eq!(row.status_code, Some(200));
        assert_eq!((row.input_tokens, row.output_tokens), (3, 7));
        let attempts = fixture
            .state
            .db
            .request_egress_attempts(row.request_id)
            .await
            .unwrap();
        assert_eq!(attempts.len(), 1);
        recorded.push(attempts[0].request_payload_bytes.unwrap());
    }
    recorded.sort_unstable();
    sent.sort_unstable();
    assert_eq!(recorded, sent);
    gateway.abort();
}

#[tokio::test]
async fn websocket_connection_age_is_preserved_across_reuse_and_retired_before_next_turn() {
    const MAX_AGE_SECONDS: u64 = 60;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let route = ResolvedUpstream {
        route_id: Uuid::from_u128(1),
        account_id: Uuid::from_u128(2),
        transport_revision: 0,
        credential_generation: 1,
        driver: codex_transport::DRIVER.to_owned(),
        base_url: endpoint,
        config: json!({}),
        upstream_model: "gpt-codex-websocket-age".to_owned(),
        credential: UpstreamCredential::None,
    };
    let upstream_model = route.upstream_model.clone();
    let peer = tokio::spawn(async move {
        let groups: [&[(&str, &str)]; 2] = [
            &[("first", "resp-first"), ("reused", "resp-reused")],
            &[("expired-independent", "resp-after-expiry")],
        ];
        let group_count = groups.len();
        let mut upstream = Some(upstream);
        let mut sockets = Vec::new();
        for (group_index, cases) in groups.into_iter().enumerate() {
            let stream = {
                let listener = upstream.as_ref().unwrap();
                tokio::time::timeout(Duration::from_secs(10), listener.accept())
                    .await
                    .unwrap()
                    .unwrap()
                    .0
            };
            if group_index + 1 == group_count {
                upstream = None;
            }
            let mut socket = accept_async(stream).await.unwrap();
            for (input, response_id) in cases {
                let frame = tokio::time::timeout(Duration::from_secs(10), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap();
                let request: Value = serde_json::from_str(&frame).unwrap();
                assert_eq!(request["model"], upstream_model);
                assert_eq!(request["type"], "response.create");
                assert!(request.get("previous_response_id").is_none());
                assert_eq!(request["input"][0]["content"], *input);
                let mut response = completed_response_with_usage(3, 7);
                response["id"] = (*response_id).into();
                for event in [
                    json!({"type":"response.created","response":{"id":response_id}}),
                    json!({"type":"response.completed","response":response}),
                ] {
                    socket
                        .send(Message::Text(event.to_string().into()))
                        .await
                        .unwrap();
                }
            }
            if group_index + 1 == group_count {
                assert_socket_closes_without_business_frame(&mut socket).await;
            }
            sockets.push(socket);
        }
        drop(sockets);
    });

    let plan = crate::plugin::provider_forward::WebSocketPlan {
        beta: "responses_websockets=2026-02-06".parse().unwrap(),
        continuation_missing_code: std::sync::Arc::from("previous_response_not_found"),
        max_connection_age: Some(Duration::from_secs(MAX_AGE_SECONDS)),
        control: None,
    };
    let session = Session::default();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let transport = Uuid::from_u128(3);

    let first = websocket_session_turn(
        &session,
        &route,
        &client,
        &plan,
        transport,
        json!({"type":"response.create","input":[{"role":"user","content":"first"}]}),
    )
    .await
    .unwrap();
    assert_eq!(first["response"]["id"], "resp-first");
    assert!(session.rewind_idle_created_at(Duration::from_secs(50)));
    let original_age = session.idle_created_at().unwrap();

    let reused = websocket_session_turn(
        &session,
        &route,
        &client,
        &plan,
        transport,
        json!({"type":"response.create","input":[{"role":"user","content":"reused"}]}),
    )
    .await
    .unwrap();
    assert_eq!(reused["response"]["id"], "resp-reused");
    assert_eq!(session.idle_created_at(), Some(original_age));
    assert!(session.rewind_idle_created_at(Duration::from_secs(10)));

    let fresh = websocket_session_turn(
        &session,
        &route,
        &client,
        &plan,
        transport,
        json!({"type":"response.create","input":[{"role":"user","content":"expired-independent"}]}),
    )
    .await
    .unwrap();
    assert_eq!(fresh["response"]["id"], "resp-after-expiry");
    assert!(session.rewind_idle_created_at(Duration::from_secs(MAX_AGE_SECONDS)));

    let error = websocket_session_turn(
        &session,
        &route,
        &client,
        &plan,
        transport,
        json!({
            "type":"response.create",
            "previous_response_id":"resp-after-expiry",
            "input":[{"role":"user","content":"must-not-reach-upstream"}]
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error,
        (
            "previous_response_not_found",
            Some((400, "previous_response_not_found"))
        )
    );
    peer.await.unwrap();
}

#[tokio::test]
async fn websocket_queued_old_native_parent_requires_full_replay() {
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let queued = release.clone();
    let fixture = codex_route_fixture("websocket-old-native-parent").await;
    #[cfg(feature = "experimental-plugin-revisions")]
    let (fixture, _) = super::codex_forward::bind(fixture).await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let upstream_model = fixture.upstream_model.clone();
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for index in 0..3 {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["model"], upstream_model);
            let id = format!("resp-{index}");
            match index {
                0 => {
                    assert!(request.get("previous_response_id").is_none());
                    assert_eq!(request["input"][0]["content"], "first");
                }
                1 => {
                    assert_eq!(request["previous_response_id"], "resp-0");
                    assert_eq!(request["input"][0]["content"], "branch-1");
                }
                _ => {
                    assert!(request.get("previous_response_id").is_none());
                    assert_eq!(request["input"][0]["content"], "first");
                    assert_eq!(request["input"][1]["content"], "branch-2");
                }
            }
            socket
                .send(Message::Text(
                    json!({"type":"response.created","response":{"id":id}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            if index == 0 {
                queued.notified().await;
            }
            let mut response = completed_response_with_usage(3, 7);
            response["id"] = id.into();
            response["output"] = json!([]);
            socket
                .send(Message::Text(
                    json!({"type":"response.completed","response":response})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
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
    tokio::time::timeout(Duration::from_secs(10), async {
        let first = json!({"type":"response.create","model":fixture.model,
            "input":[{"role":"user","content":"first"}]});
        client
            .send(Message::Text(first.to_string().into()))
            .await
            .unwrap();
        let created = client.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&created).unwrap()["response"]["id"],
            "resp-0"
        );

        let branch = json!({"type":"response.create","model":fixture.model,
            "previous_response_id":"resp-0",
            "input":[{"role":"user","content":"branch-2"}]});
        for content in ["branch-1", "branch-2"] {
            let mut frame = branch.clone();
            frame["input"][0]["content"] = content.into();
            client
                .send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        client
            .send(Message::Ping(Default::default()))
            .await
            .unwrap();
        assert!(matches!(client.next().await.unwrap(), Ok(Message::Pong(_))));
        release.notify_one();

        let completed = client.next().await.unwrap().unwrap().into_text().unwrap();
        let completed: Value = serde_json::from_str(&completed).unwrap();
        assert_eq!(completed["type"], "response.completed");
        assert_eq!(completed["response"]["id"], "resp-0");

        for expected in ["response.created", "response.completed"] {
            let message = client.next().await.unwrap().unwrap().into_text().unwrap();
            let event: Value = serde_json::from_str(&message).unwrap();
            assert_eq!(event["type"], expected, "{event}");
            assert_eq!(event["response"]["id"], "resp-1");
        }

        let message = client.next().await.unwrap().unwrap().into_text().unwrap();
        let event: Value = serde_json::from_str(&message).unwrap();
        assert_eq!(event["error"]["code"], "previous_response_not_found");

        let replay = json!({"type":"response.create","model":fixture.model,
            "input":[{"role":"user","content":"first"},{"role":"user","content":"branch-2"}]});
        client
            .send(Message::Text(replay.to_string().into()))
            .await
            .unwrap();
        for expected in ["response.created", "response.completed"] {
            let message = client.next().await.unwrap().unwrap().into_text().unwrap();
            let event: Value = serde_json::from_str(&message).unwrap();
            assert_eq!(event["type"], expected, "{event}");
            assert_eq!(event["response"]["id"], "resp-2");
        }
        fixture.state.drain_proxy_tasks().await;
        assert!(matches!(
            client.next().await,
            Some(Ok(Message::Close(Some(_))))
        ));
    })
    .await
    .unwrap();
    peer.await.unwrap();
    wait_for_request_settlement(&fixture, 3).await;
    gateway.abort();
}

fn non_native_chat_wire(upstream_model: &str) -> String {
    [
        json!({"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}),
        json!({"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}),
    ]
    .into_iter()
    .map(|mut chunk| {
        chunk["id"] = "chat-warmup".into();
        chunk["model"] = upstream_model.into();
        chunk["object"] = "chat.completion.chunk".into();
        format!("data: {chunk}\n\n")
    })
    .collect::<String>()
        + "data: [DONE]\n\n"
}

async fn next_terminal<S>(client: &mut S) -> Value
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let message = client.next().await.unwrap().unwrap().into_text().unwrap();
            let event: Value = serde_json::from_str(&message).unwrap();
            if matches!(
                event["type"].as_str(),
                Some("response.completed" | "response.incomplete" | "response.failed" | "error")
            ) {
                return event;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn websocket_non_native_empty_prewarm_is_bounded_and_session_local() {
    let upstream = MockServer::start().await;
    let fixture = response_usage_fixture_with_uri_contract_driver_model_and_config(
        "websocket-empty-prewarm",
        upstream.uri(),
        0,
        Some("openai-chat-usage-only"),
        "http-json",
        "deepseek-compatible-model",
        json!({"responses_transport":"chat_completions"}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(
            json!({"stream":true,"model":fixture.upstream_model}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            non_native_chat_wire(&fixture.upstream_model),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = router_for_role(fixture.state.clone(), RuntimeRole::Gateway);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/responses", listener.local_addr().unwrap());
    let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut handshake = url.into_client_request().unwrap();
    handshake.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.key).parse().unwrap(),
    );
    handshake
        .headers_mut()
        .insert(header::USER_AGENT, "codex_exec/0.154.0".parse().unwrap());
    let (mut client, _) = connect_async(handshake.clone()).await.unwrap();

    let mut warmups = Vec::new();
    for _ in 0..2 {
        let frame = json!({"type":"response.create","model":fixture.model,
            "generate":false,"input":[]});
        client
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        let event = next_terminal(&mut client).await;
        assert_eq!(event["type"], "response.completed", "{event}");
        warmups.push(event["response"]["id"].as_str().unwrap().to_owned());
    }
    assert!(upstream.received_requests().await.unwrap().is_empty());

    let superseded = json!({"type":"response.create","model":fixture.model,
        "previous_response_id":warmups[0],"input":[{"role":"user","content":"old"}]});
    client
        .send(Message::Text(superseded.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["error"]["code"], "previous_response_not_found");

    let continuation = json!({"type":"response.create","model":fixture.model,
        "previous_response_id":warmups[1],"input":[{"role":"user","content":"next"}]});
    client
        .send(Message::Text(continuation.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");

    let (mut other, _) = connect_async(handshake).await.unwrap();
    other
        .send(Message::Text(continuation.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut other).await;
    assert_eq!(event["error"]["code"], "previous_response_not_found");

    upstream.verify().await;
    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let forwarded: Value = received[0].body_json().unwrap();
    assert!(forwarded.get("previous_response_id").is_none());
    assert!(forwarded.get("generate").is_none());
    assert_eq!(forwarded["messages"][0]["role"], "user");
    wait_for_request_settlement(&fixture, 1).await;
    gateway.abort();
}

#[tokio::test]
async fn websocket_non_native_commits_preserve_the_recent_native_idle() {
    let fixture = codex_route_fixture("websocket-native-idle").await;
    let standby = MockServer::start().await;
    let tenant = "codex-route-websocket-native-idle";
    let (standby_account_id, standby_route_id) =
        add_native_chat_standby_route(&fixture, tenant, &standby.uri()).await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
        .bind(
            json!({
                "base_url": standby.uri(),
                "network_scope": "public",
                "responses_transport": "chat_completions"
            })
            .to_string(),
        )
        .bind(standby_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM routing_grants WHERE key_id = $1 AND model_route_id = $2")
        .bind(fixture.key_id.to_string())
        .bind(standby_route_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let switch_route = |from: Uuid, to: Uuid| {
        let pool = &pool;
        let key = fixture.key_id;
        async move {
            let result = sqlx::query(
                "UPDATE routing_grants SET model_route_id = $1 WHERE key_id = $2 AND model_route_id = $3",
            )
            .bind(to.to_string())
            .bind(key.to_string())
            .bind(from.to_string())
            .execute(pool)
            .await
            .unwrap();
            assert_eq!(result.rows_affected(), 1);
        }
    };

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(
            json!({"stream":true,"model":"native-chat-model"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            non_native_chat_wire("native-chat-model"),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&standby)
        .await;

    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let upstream_model = fixture.upstream_model.clone();
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for (previous, input, id) in [
            (None, "native-first", "resp-native-0"),
            (Some("resp-native-0"), "native-next", "resp-native-1"),
        ] {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["model"], upstream_model);
            assert_eq!(request["input"][0]["content"], input);
            if let Some(previous) = previous {
                assert_eq!(request["previous_response_id"], previous);
            } else {
                assert!(request.get("previous_response_id").is_none());
            }
            let mut response = completed_response_with_usage(3, 7);
            response["id"] = id.into();
            response["output"] = json!([]);
            for event in [
                json!({"type":"response.created","response":{"id":id}}),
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
    let (mut client, _) = connect_async(handshake).await.unwrap();

    client
        .send(Message::Text(
            json!({"type":"response.create","model":fixture.model,
                "input":[{"role":"user","content":"native-first"}]})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");
    assert_eq!(event["response"]["id"], "resp-native-0");

    // A completed frame precedes the asynchronous settlement. Don't race
    // that writer with the fixture's out-of-band grant change.
    wait_for_request_settlement(&fixture, 1).await;
    switch_route(fixture.route_id, standby_route_id).await;

    client
        .send(Message::Text(
            json!({"type":"response.create","model":fixture.model,
                "generate":false,"input":[]})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");
    assert!(
        standby.received_requests().await.unwrap().is_empty(),
        "an empty non-native prewarm must stay local"
    );

    client
        .send(Message::Text(
            json!({"type":"response.create","model":fixture.model,
                "input":[{"role":"user","content":"stateless"}]})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");

    wait_for_request_settlement(&fixture, 2).await;
    switch_route(standby_route_id, fixture.route_id).await;
    pool.close().await;

    client
        .send(Message::Text(
            json!({"type":"response.create","model":fixture.model,
                "previous_response_id":"resp-native-0",
                "input":[{"role":"user","content":"native-next"}]})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");
    assert_eq!(event["response"]["id"], "resp-native-1");

    wait_for_request_settlement(&fixture, 3).await;
    peer.await.unwrap();
    standby.verify().await;
    gateway.abort();
}

#[test]
fn websocket_replay_slow_disk_cancel_and_close_never_dispatch() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(slow_replay_controls());
}

async fn slow_replay_controls() {
    let upstream = MockServer::start().await;
    let fixture = response_usage_fixture_with_uri_contract_driver_model_and_config(
        "websocket-slow-replay",
        upstream.uri(),
        0,
        Some("openai-chat-usage-only"),
        "http-json",
        "deepseek-compatible-model",
        json!({"responses_transport":"chat_completions"}),
    )
    .await;
    let state = fixture.state.clone();
    let (closed, mut exits) = tokio::sync::mpsc::unbounded_channel();
    let handler = move |upgrade: axum::extract::WebSocketUpgrade,
                        headers: axum::http::HeaderMap| async move {
        upgrade.on_upgrade(move |socket| async move {
            crate::api::responses_ws::serve(socket, state, headers).await;
            closed.send(()).unwrap();
        })
    };
    let app = axum::Router::new().route("/", axum::routing::get(handler));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for cancel in [true, false] {
        let mut handshake = url.clone().into_client_request().unwrap();
        handshake
            .headers_mut()
            .insert(header::USER_AGENT, "codex_exec/0.154.0".parse().unwrap());
        handshake.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {}", fixture.key).parse().unwrap(),
        );
        let (mut client, _) = connect_async(handshake).await.unwrap();
        let warmup = json!({"type":"response.create","model":fixture.model,"generate":false,
            "input":[{"role":"user","content":"history"}]});
        client
            .send(Message::Text(warmup.to_string().into()))
            .await
            .unwrap();
        let event = next_terminal(&mut client).await;
        let id = event["response"]["id"].as_str().unwrap();
        // Hold the sole blocking worker until the connection has exited.
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(15)).unwrap();
        });
        ready.await.unwrap();
        let delta = json!({"type":"response.create","model":fixture.model,"previous_response_id":id,"input":"next"});
        client
            .send(Message::Text(delta.to_string().into()))
            .await
            .unwrap();
        if cancel {
            client
                .send(Message::Text(
                    json!({"type":"response.cancel"}).to_string().into(),
                ))
                .await
                .unwrap();
            assert_eq!(
                next_terminal(&mut client).await["error"]["code"],
                "response_cancelled"
            );
        }
        client.close(None).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), exits.recv())
                .await
                .unwrap(),
            Some(())
        );
        release.send(()).unwrap();
        busy.await.unwrap();
    }
    assert!(upstream.received_requests().await.unwrap().is_empty());
    assert!(
        fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
    gateway.abort();
}

#[tokio::test]
async fn websocket_non_native_history_prewarm_and_output_replay() {
    let upstream = MockServer::start().await;
    let fixture = response_usage_fixture_with_uri_contract_driver_model_and_config(
        "websocket-history-prewarm",
        upstream.uri(),
        0,
        Some("openai-chat-usage-only"),
        "http-json",
        "deepseek-compatible-model",
        json!({"responses_transport":"chat_completions"}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(
            json!({"stream":true,"model":fixture.upstream_model}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            non_native_chat_wire(&fixture.upstream_model),
            "text/event-stream",
        ))
        .expect(2)
        .mount(&upstream)
        .await;
    let app = router_for_role(fixture.state.clone(), RuntimeRole::Gateway);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/responses", listener.local_addr().unwrap());
    let gateway = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut handshake = url.into_client_request().unwrap();
    handshake.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {}", fixture.key).parse().unwrap(),
    );
    handshake
        .headers_mut()
        .insert(header::USER_AGENT, "codex_exec/0.154.0".parse().unwrap());
    let (mut client, _) = connect_async(handshake).await.unwrap();

    let warmup = json!({"type":"response.create","model":fixture.model,
        "generate":false,"input":[{"role":"user","content":"history"}]});
    client
        .send(Message::Text(warmup.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");
    let warmup_id = event["response"]["id"].as_str().unwrap().to_owned();
    assert!(upstream.received_requests().await.unwrap().is_empty());

    let continuation = json!({"type":"response.create","model":fixture.model,
        "previous_response_id":warmup_id,"input":[{"role":"user","content":"next"}]});
    client
        .send(Message::Text(continuation.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    let replay = json!({"type":"response.create","model":fixture.model,
        "previous_response_id":event["response"]["id"].as_str().unwrap(),
        "input":[{"role":"user","content":"last"}]});
    client
        .send(Message::Text(replay.to_string().into()))
        .await
        .unwrap();
    let event = next_terminal(&mut client).await;
    assert_eq!(event["type"], "response.completed", "{event}");

    upstream.verify().await;
    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 2);
    let second: Value = received[1].body_json().unwrap();
    assert!(second.get("previous_response_id").is_none());
    let messages = second["messages"].to_string();
    let positions = ["history", "next", "hello", "last"].map(|text| messages.find(text).unwrap());
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
    let forwarded: Value = received[0].body_json().unwrap();
    assert!(forwarded.get("previous_response_id").is_none());
    assert!(forwarded.get("generate").is_none());
    let messages = forwarded["messages"].to_string();
    assert!(messages.contains("history"), "{forwarded}");
    assert!(messages.contains("next"), "{forwarded}");
    wait_for_request_settlement(&fixture, 2).await;
    gateway.abort();
}

#[cfg(feature = "experimental-plugin-revisions")]
mod terminal;

#[cfg(feature = "experimental-plugin-revisions")]
#[tokio::test]
async fn websocket_interrupt_is_scoped_to_the_created_response_and_drains_late_ack() {
    let resume = std::sync::Arc::new(tokio::sync::Notify::new());
    let memory_released = resume.clone();
    let fixture = codex_route_fixture("websocket-interrupt").await;
    let (fixture, preparations) = super::codex_forward::bind(fixture).await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for index in 0..4 {
            if index == 3 {
                let (stream, _) = upstream.accept().await.unwrap();
                socket = accept_async(stream).await.unwrap();
            }
            let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let create: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(create["type"], "response.create");
            assert_eq!(
                create["input"],
                json!([{"role":"user","content":format!("turn-{index}")}])
            );
            if index == 1 || index == 2 {
                assert_eq!(
                    create["previous_response_id"],
                    format!("resp-{}", index - 1)
                );
            }
            let id = format!("resp-{index}");
            let created = json!({"type":"response.created","response":{"id":id}});
            socket
                .send(Message::Text(created.to_string().into()))
                .await
                .unwrap();
            let mut response = completed_response_with_usage(3, 7);
            response["id"] = id.clone().into();
            response["output"] = json!([]);
            let completed = json!({"type":"response.completed","response":response});
            let mut events = vec![completed];
            {
                let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
                let interrupt: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(
                    interrupt,
                    json!({"type":"response.interrupt","response_id":id,"mode":"discard_partial_items"})
                );
                if index == 0 {
                    memory_released.notified().await;
                }
                if index < 3 {
                    let kind = if index == 2 {
                        "response.interrupt.failed"
                    } else {
                        "response.interrupt.accepted"
                    };
                    events.insert(index % 2, json!({"type":kind,"response_id":id}));
                }
            }
            for event in events {
                if index == 1 && event["type"] == "response.interrupt.accepted" {
                    memory_released.notified().await;
                }
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
            }
        }
        assert!(!matches!(socket.next().await, Some(Ok(Message::Text(_)))));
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
    let interrupt = |id: &str| {
        Message::Text(
            json!({"type":"response.interrupt","response_id":id,"mode":"discard_partial_items"})
                .to_string()
                .into(),
        )
    };
    tokio::time::timeout(Duration::from_secs(90), async {
        for index in 0..4 {
            let id = format!("resp-{index}");
            let mut create = json!({"type":"response.create","model":fixture.model,"input":[{"role":"user","content":format!("turn-{index}")}]});
            if index == 1 || index == 2 {
                create["previous_response_id"] = format!("resp-{}", index-1).into();
            }
            client.send(Message::Text(create.to_string().into())).await.unwrap();
            let text = client.next().await.unwrap().unwrap().into_text().unwrap();
            let created: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(created["type"], "response.created", "{created}");
            assert_eq!(created["response"]["id"], id);
            if index < 2 {
                // The peer expects only the subsequent valid command. An opaque
                // fallback here would terminate the stream before completion.
                for invalid in [
                    json!({"type":"response.interrupt","response_id":id}),
                    json!({"type":"response.interrupt","response_id":id,"mode":"other"}),
                ] {
                    client.send(Message::Text(invalid.to_string().into())).await.unwrap();
                    let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                    let reply: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(reply, json!({"type":"response.interrupt.failed","response_id":id}));
                }
                for (target, expected) in [("unknown", "response.interrupt.failed"), ("resp-0", "response.interrupt.accepted")] {
                    if target == id {continue;}
                    client.send(interrupt(target)).await.unwrap();
                    let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                    let reply: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(reply["type"], expected, "{reply}");
                    assert_eq!(reply["response_id"], target);
                }
            }
            if index == 0 {
                let pressure = fixture.state.proxy_memory_budget.reservation();
                let (used, limit, _, _) = fixture.state.proxy_memory_budget.snapshot();
                assert!(pressure.try_grow(limit - used, 1));
                client.send(interrupt(&id)).await.unwrap();
                client.send(Message::Ping(Default::default())).await.unwrap();
                assert!(matches!(client.next().await, Some(Ok(Message::Pong(_)))));
                drop(pressure);
                resume.notify_one();
            } else {
                client.send(interrupt(&id)).await.unwrap();
            }
            let mut expected = vec!["response.completed"];
            if index < 2 {
                expected.insert(index, "response.interrupt.accepted");
            } else if index == 2 {
                expected.insert(0, "response.interrupt.failed");
            }
            for kind in expected {
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let event: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(event["type"], kind, "{event}");
                assert_eq!(event.pointer("/response/id").unwrap_or(&event["response_id"]), &id);
                if index == 1 && kind == "response.completed" {
                    client.send(interrupt(&id)).await.unwrap();
                    client.send(Message::Ping(Default::default())).await.unwrap();
                    assert!(matches!(client.next().await, Some(Ok(Message::Pong(_)))));
                    resume.notify_one();
                }
            }
            if index == 1 {
                client.send(interrupt("resp-0")).await.unwrap();
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let reply: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(reply, json!({"type":"response.interrupt.failed","response_id":"resp-0"}));
            }
            if index == 3 {
                // The upstream leaves its socket open but never acknowledges.
                client.send(Message::Ping(Default::default())).await.unwrap();
                assert!(matches!(client.next().await, Some(Ok(Message::Pong(_)))));
                tokio::time::pause();
                tokio::time::advance(crate::proxy_lifecycle::MAX_PROXY_FINALIZATION_LIFETIME + Duration::from_secs(1)).await;
                tokio::time::resume();
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let reply: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(reply, json!({"type":"response.interrupt.failed","response_id":id}));
            }
            if index >= 2 {
                client.send(interrupt(&id)).await.unwrap();
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let reply: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(reply, json!({"type":"response.interrupt.failed","response_id":id}));
                create["previous_response_id"] = id.into();
                client.send(Message::Text(create.to_string().into())).await.unwrap();
                let text = client.next().await.unwrap().unwrap().into_text().unwrap();
                let reply: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(reply["error"]["code"], "previous_response_not_found");
            }
        }
        peer.await.unwrap();
    }).await.unwrap();
    wait_for_request_settlement(&fixture, 4).await;
    assert_eq!(preparations.load(std::sync::atomic::Ordering::Relaxed), 4);
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    for row in rows {
        assert_eq!(row.status_code, Some(200));
        assert_eq!((row.input_tokens, row.output_tokens), (3, 7));
    }
    gateway.abort();
}

#[tokio::test]
async fn websocket_warmup_transparent_control_and_cancel_do_not_replay() {
    let fixture = codex_route_fixture("websocket-controls").await;
    #[cfg(feature = "experimental-plugin-revisions")]
    let (fixture, _) = super::codex_forward::bind(fixture).await;
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", upstream.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let request: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(request["generate"], false);
        assert_eq!(request["input"], json!([]));
        let mut response = completed_response_with_usage(0, 0);
        response["output"] = json!([]);
        socket
            .send(Message::Text(
                json!({"type":"response.completed","response":response})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let request: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(request["previous_response_id"], "resp-usage-contract");
        socket
            .send(Message::Text(
                json!({"type":"response.created","response":{"id":"resp-cancel"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let control = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let event: Value = serde_json::from_str(&control).unwrap();
        assert_eq!(
            event,
            json!({"type":"custom.control","response_id":"resp-cancel","extra":42})
        );
        socket
            .send(Message::Text(
                json!({"type":"response.custom.receipt","response_id":"resp-cancel"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert!(!matches!(socket.next().await, Some(Ok(Message::Text(_)))));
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
    let create = json!({"type":"response.create","model":fixture.model,
        "previous_response_id":"resp-usage-contract","input":[{"role":"user","content":"new"}]});
    for (request, expected) in [
        (
            json!({"type":"response.create","model":fixture.model,"input":[],"generate":false}),
            "response.completed",
        ),
        (create, "response.created"),
        (
            json!({"type":"custom.control","response_id":"other"}),
            "invalid_websocket_message",
        ),
        (
            json!({"type":"custom.control","response_id":"resp-cancel","extra":42}),
            "response.custom.receipt",
        ),
    ] {
        client
            .send(Message::Text(request.to_string().into()))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let event: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(
            event.pointer("/error/code").unwrap_or(&event["type"]),
            expected,
            "{event}"
        );
    }
    // Both continuations depend on the cancelled turn. Neither may be
    // dispatched upstream, and cancellation must still reach the active turn.
    for _ in 0..2 {
        let continuation = json!({"type":"response.create","model":fixture.model,
            "previous_response_id":"resp-cancel","input":[{"role":"user","content":"next"}]});
        client
            .send(Message::Text(continuation.to_string().into()))
            .await
            .unwrap();
    }
    client
        .send(Message::Ping(Default::default()))
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .unwrap(),
        Some(Ok(Message::Pong(_)))
    ));
    let pressure = fixture.state.proxy_memory_budget.reservation();
    let (used, limit, _, _) = fixture.state.proxy_memory_budget.snapshot();
    assert!(pressure.try_grow(limit - used, 1));
    // A rejected create must not block the following cancellation or become
    // a new active turn after the current one is cancelled.
    client
        .send(Message::Text(
            json!({"type":"response.create","model":fixture.model,"input":"over budget"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    client
        .send(Message::Text(
            json!({"type":"response.cancel"}).to_string().into(),
        ))
        .await
        .unwrap();
    for code in [
        "proxy_memory_json",
        "response_cancelled",
        "previous_response_not_found",
        "previous_response_not_found",
    ] {
        let frame = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let event: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(event["error"]["code"], code, "{event}");
    }
    drop(pressure);
    #[cfg(feature = "experimental-plugin-revisions")]
    for id in ["resp-cancel", "resp-usage-contract"] {
        let interrupt =
            json!({"type":"response.interrupt","response_id":id,"mode":"discard_partial_items"});
        client
            .send(Message::Text(interrupt.to_string().into()))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            json!({"type":"response.interrupt.failed","response_id":id})
        );
    }
    tokio::time::timeout(Duration::from_secs(10), peer)
        .await
        .unwrap()
        .unwrap();
    gateway.abort();
}

#[tokio::test]
async fn websocket_handshake_keeps_account_rejections_for_normal_classification() {
    use crate::api::responses_ws::upstream::{Connect, Handshake, connect};
    let server = MockServer::start().await;
    for status in [200, 401, 403, 429, 503] {
        let endpoint = format!("/{status}");
        Mock::given(method("GET"))
            .and(path(endpoint.clone()))
            .respond_with(ResponseTemplate::new(status).insert_header("retry-after", "42"))
            .expect(1)
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        let request = client
            .post(format!("{}{endpoint}", server.uri()))
            .build()
            .unwrap();
        let plan = Connect {
            client: &client,
            request_id: Uuid::now_v7(),
            attempts: 3,
            delay: Duration::ZERO,
        };
        let result = connect(plan, request).await;
        if status == 200 {
            assert!(matches!(result, Err("websocket_upgrade_failed")));
            continue;
        }
        let Handshake::Rejected(response) = result.unwrap() else {
            panic!("unexpected upgrade")
        };
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(response.headers()["retry-after"], "42");
    }
}
