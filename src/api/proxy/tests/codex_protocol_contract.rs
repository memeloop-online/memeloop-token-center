use super::*;
use futures_util::StreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

mod peer;
use peer::{Peer, Post};

const CREATED: &str =
    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-usage-contract\"}}\n\n";
const TOOL: &str = "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"fc-contract\",\"type\":\"function_call\",\"call_id\":\"call-contract\",\"name\":\"lookup\",\"arguments\":\"\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc-contract\",\"output_index\":0,\"delta\":\"{}\"}\n\n";

async fn emit(post: &Post, text: &str) {
    post.output
        .send(Ok(bytes::Bytes::copy_from_slice(text.as_bytes())))
        .await
        .unwrap();
}

fn completed_tail() -> String {
    format!(
        "data: {{\"type\":\"response.completed\",\"response\":{}}}\n\ndata: [DONE]\n\n",
        completed_response_with_usage(3, 7)
    )
}

async fn complete(post: Post) {
    emit(&post, &completed_tail()).await;
    drop(post);
}

async fn settled(fixture: &CodexRouteFixture, status: i64) {
    if status != 200 {
        let receipt = cancellation::single_unknown_receipt(fixture).await;
        assert_eq!(receipt["status_code"], status);
        return;
    }
    wait_for_request_settlement(fixture, 1).await;
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(status));
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 7));
    assert_eq!(rows[0].cost, "0.00001");
    assert_exactly_once_side_effects(
        fixture,
        rows[0].request_id,
        (status == 200).then_some("resp-usage-contract"),
    )
    .await;
}

async fn streaming(version: http::Version, cancel: bool, silence: bool) {
    protocol_stage(version, "stream_fixture");
    let fixture = codex_route_fixture("protocol-stream").await;
    super::ha_policy::set_policy(
        &fixture,
        json!({"http_protocol": account_protocol(version)}),
    )
    .await;
    protocol_stage(version, "stream_peer_setup");
    let mut peer = Peer::for_account(&fixture, version).await;
    fixture
        .state
        .codex_clients
        .install_test_client(peer.client.clone());
    let mut send = Box::pin(send_codex_route_to_endpoint(
        &fixture,
        peer.endpoint(),
        "/v1/responses",
        json!({"model":fixture.model,"input":"protocol contract","stream":true,
            "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}),
    ));
    protocol_stage(version, "stream_await_post");
    let (post, early_response) = tokio::select! {
        post = peer.post() => (post, None),
        response = &mut send => {
            assert_eq!(response.status(), StatusCode::OK);
            (peer.post().await, Some(response))
        },
    };
    assert_eq!(post.body["model"], fixture.upstream_model);
    assert_eq!(post.body["tools"][0]["name"], "lookup");
    emit(&post, CREATED).await;
    emit(&post, TOOL).await;
    let response = match early_response {
        Some(response) => response,
        None => send.await,
    };
    assert_eq!(response.status(), StatusCode::OK);
    let request_id = response.headers()[REQUEST_ID_HEADER]
        .to_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    let mut body = response.into_body().into_data_stream();
    let mut rendered = String::new();
    while !rendered.contains("response.function_call_arguments.delta") {
        let chunk = tokio::time::timeout(Duration::from_secs(3), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        rendered.push_str(std::str::from_utf8(&chunk).unwrap());
    }
    assert!(rendered.contains("call-contract"));
    assert!(!rendered.contains("response.completed"));
    assert_eq!(fixture.state.proxy_lifecycles.active(), 1);
    if silence {
        let started = std::time::Instant::now();
        let until = tokio::time::sleep(Duration::from_secs(310));
        tokio::pin!(until);
        let mut progress_count = rendered.matches(": keep-alive\n\n").count();
        let initial_progress = progress_count;
        let mut last_progress = std::time::Instant::now();
        loop {
            let next_progress = async {
                loop {
                    let chunk = body
                        .next()
                        .await
                        .expect("stream must remain open during silence")
                        .unwrap();
                    rendered.push_str(std::str::from_utf8(&chunk).unwrap());
                    let count = rendered.matches(": keep-alive\n\n").count();
                    if count > progress_count {
                        return count;
                    }
                }
            };
            tokio::select! {
                _ = &mut until => break,
                count = tokio::time::timeout(Duration::from_secs(25), next_progress) => {
                    progress_count = count.expect("continuous progress during real upstream silence");
                    assert!(last_progress.elapsed() <= Duration::from_secs(25));
                    last_progress = std::time::Instant::now();
                    let rows = fixture.state.db.list_requests(fixture.key_id, 10).await.unwrap();
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].status_code, None, "must not settle during silence");
                }
            }
        }
        assert!(started.elapsed() >= Duration::from_secs(310));
        assert!(last_progress.elapsed() <= Duration::from_secs(25));
        assert!(progress_count - initial_progress >= 18);
    }
    protocol_stage(version, "stream_await_settlement");
    if cancel {
        drop(body);
        settled(&fixture, 499).await;
        assert_eq!(fixture.state.proxy_lifecycles.active(), 0);
        assert!(!post.output.is_closed());
        assert!(peer.cancelled.try_recv().is_err());
        let original = format!("{CREATED}{TOOL}{}", completed_tail());
        complete(post).await;
        cancellation::assert_original_response(&fixture, request_id, original.as_bytes()).await;
        settled(&fixture, 499).await;
    } else {
        complete(post).await;
        while let Some(chunk) = body.next().await {
            rendered.push_str(std::str::from_utf8(&chunk.unwrap()).unwrap());
        }
        assert!(rendered.contains("response.completed"));
        assert!(rendered.contains("[DONE]"));
        settled(&fixture, 200).await;
    }
    assert_eq!(
        peer.posts.load(Ordering::SeqCst),
        1,
        "tool output must never replay"
    );
    tokio::time::timeout(
        Duration::from_secs(3),
        fixture.state.proxy_lifecycles.wait_for_idle(),
    )
    .await
    .expect("lifecycle permit must be released");
}

async fn compact(version: http::Version) {
    protocol_stage(version, "fixture");
    let fixture = codex_route_fixture("protocol-compact").await;
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    let mut config: Value = serde_json::from_str(
        &sqlx::query_scalar::<_, String>("SELECT config_json FROM upstream_accounts WHERE id = $1")
            .bind(fixture.upstream_account_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap(),
    )
    .unwrap();
    config["transport_policy"] = json!({"http_protocol":account_protocol(version),"connect_timeout_millis":1000,
        "request_timeout_millis":2000});
    sqlx::query("UPDATE upstream_accounts SET config_json = $1 WHERE id = $2")
        .bind(config.to_string())
        .bind(fixture.upstream_account_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    protocol_stage(version, "peer_setup");
    let mut peer = Peer::for_account(&fixture, version).await;
    fixture
        .state
        .codex_clients
        .install_test_client(peer.client.clone());
    let send = send_codex_route_to_endpoint(
        &fixture,
        peer.endpoint(),
        "/v1/responses",
        json!({"model":fixture.model,"input":[{"role":"user","content":"summarize"},{"type":"compaction_trigger"}],"stream":false}),
    );
    tokio::pin!(send);
    protocol_stage(version, "await_post");
    let post = tokio::select! {
        post = peer.post() => post,
        _ = &mut send => panic!("must reach peer before response"),
    };
    protocol_stage(version, "deadline_window");
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(3)) => {},
        _ = &mut send => panic!("compact must outlive failover and transport deadlines"),
    }
    protocol_stage(version, "emit_created");
    emit(&post, CREATED).await;
    protocol_stage(version, "emit_complete");
    complete(post).await;
    protocol_stage(version, "await_response");
    let response = send.await;
    assert_eq!(response.status(), StatusCode::OK);
    protocol_stage(version, "read_body");
    let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
        .await
        .unwrap();
    assert!(std::str::from_utf8(&body).unwrap().contains("cutover-ok"));
    protocol_stage(version, "await_settlement");
    settled(&fixture, 200).await;
    assert_eq!(peer.posts.load(Ordering::SeqCst), 1);
    protocol_stage(version, "contract_complete");
}

fn protocol_stage(version: http::Version, phase: &'static str) {
    eprintln!("native_tls_socks_contract version={version:?} phase={phase}");
}

#[tokio::test]
async fn native_tls_socks_h1_h2_stream_tool_cancel_and_compact_contract() {
    for version in [http::Version::HTTP_11, http::Version::HTTP_2] {
        tokio::time::timeout(Duration::from_secs(60), async {
            protocol_stage(version, "stream_complete_begin");
            Box::pin(streaming(version, false, false)).await;
            protocol_stage(version, "stream_cancel_begin");
            Box::pin(streaming(version, true, false)).await;
            protocol_stage(version, "compact_begin");
            Box::pin(compact(version)).await;
        })
        .await
        .expect("bounded native protocol contract");
    }
}

fn account_protocol(version: http::Version) -> &'static str {
    match version {
        http::Version::HTTP_11 => "http1_only",
        http::Version::HTTP_2 => "provider_default",
        _ => panic!("unsupported account protocol arm"),
    }
}

#[tokio::test]
async fn account_protocol_api_roundtrip_and_rollback_change_real_tls_version() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let fixture = codex_route_fixture("account-protocol-rollback").await;
        for (config, version) in [
            (json!({}), http::Version::HTTP_2),
            (
                json!({"http_protocol":"http1_only"}),
                http::Version::HTTP_11,
            ),
            (
                json!({"http_protocol":"provider_default"}),
                http::Version::HTTP_2,
            ),
            (json!({}), http::Version::HTTP_2),
        ] {
            super::ha_policy::set_policy(&fixture, config).await;
            let mut peer = Peer::for_account(&fixture, version).await;
            let request = peer
                .client
                .post(format!(
                    "{}{}",
                    peer.endpoint(),
                    codex_transport::RESPONSES_PATH
                ))
                .header(header::AUTHORIZATION, "Bearer upstream-access-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body("{\"input\":\"account-protocol\"}")
                .build()
                .unwrap();
            let send = peer.client.execute(request);
            tokio::pin!(send);
            let (post, early_response) = tokio::select! {
                post = peer.post() => (post, None),
                response = &mut send => (peer.post().await, Some(response.unwrap())),
            };
            assert_eq!(post.body["input"], "account-protocol");
            emit(&post, CREATED).await;
            complete(post).await;
            let response = match early_response {
                Some(response) => response,
                None => send.await.unwrap(),
            };
            assert_eq!(response.version(), version);
            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("response.completed")
            );
            assert_eq!(peer.posts.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .expect("bounded account protocol rollback contract");
}

#[tokio::test]
async fn native_tls_socks_h1_h2_310_seconds_silence_keeps_progress_and_settles_once() {
    let arm = |version| async move {
        tokio::time::timeout(
            Duration::from_secs(360),
            Box::pin(streaming(version, false, true)),
        )
        .await
        .expect("real silence contract must finish within 360 seconds");
    };
    tokio::join!(arm(http::Version::HTTP_11), arm(http::Version::HTTP_2));
}

#[tokio::test]
async fn native_builder_tls_socks_negotiates_real_response_version() {
    for version in [http::Version::HTTP_11, http::Version::HTTP_2] {
        tokio::time::timeout(Duration::from_secs(20), async {
            let mut peer =
                Peer::start(version, crate::provider::CodexTransportPolicy::default()).await;
            let request = peer
                .client
                .post(format!(
                    "{}{}",
                    peer.endpoint(),
                    codex_transport::RESPONSES_PATH
                ))
                .header(header::AUTHORIZATION, "Bearer upstream-access-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body("{\"input\":\"capability\"}")
                .build()
                .unwrap();
            let send = peer.client.execute(request);
            tokio::pin!(send);
            let (post, early_response) = tokio::select! {
                post = peer.post() => (post, None),
                response = &mut send => (peer.post().await, Some(response.unwrap())),
            };
            assert_eq!(post.body["input"], "capability");
            emit(&post, CREATED).await;
            complete(post).await;
            let response = match early_response {
                Some(response) => response,
                None => send.await.unwrap(),
            };
            assert_eq!(response.version(), version);
            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("response.completed")
            );
            assert_eq!(peer.posts.load(Ordering::SeqCst), 1);
        })
        .await
        .expect("bounded real response version contract");
    }
}
