use super::*;
use crate::{
    config::RuntimeRole,
    db::{CreateKeyInput, CreateServiceTokenInput},
    model::KeyPolicy,
};
use tower::ServiceExt;

// A complete 1 × 1 transparent RGBA PNG, including its zlib payload and CRCs.
const IMAGE_FIXTURE_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAAC0lEQVR4nGNgAAIAAAUAAXpeqz8AAAAASUVORK5CYII=";

fn inference(token: &str, key_id: Uuid) -> Request {
    Request::post("/internal/v1/inference/chat/completions")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"key_id":key_id,"request":{"model":"fixture","messages":[{"role":"user","content":"hello"}],"stream":false}}).to_string()))
        .unwrap()
}

#[tokio::test]
async fn inference_requires_explicit_key_copy_permission_and_tenant() {
    for path in [
        "/internal/v1/inference/chat/completions",
        "/internal/v1/inference/messages",
        "/internal/v1/inference/responses",
    ] {
        assert_inference_permissions(path, false).await;
        if path.ends_with("/responses") {
            assert_inference_permissions(path, true).await;
        }
    }
}

async fn assert_inference_permissions(path: &str, stream: bool) {
    let inference = |token: &str, key_id: Uuid| {
        let mut request = inference(token, key_id);
        *request.uri_mut() = path.parse().unwrap();
        if stream {
            *request.body_mut() = Body::from(
                json!({"key_id":key_id,"request":{"model":"fixture","input":"hello","stream":true}})
                    .to_string(),
            );
        }
        request
    };
    let (state, _directory) = crate::api::tests::test_state().await;
    for role in [RuntimeRole::Gateway, RuntimeRole::Worker] {
        let response = router_for_role(state.clone(), role)
            .oneshot(inference(&state.config.service_token, Uuid::now_v7()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    let key = state
        .db
        .create_key(
            CreateKeyInput {
                tenant_external_id: "inference-owner".into(),
                principal_external_id: "owner".into(),
                alias: "billing".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ZERO,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .create_tenant("inference-other", None)
        .await
        .unwrap();
    for (name, scopes, tenant) in [
        ("reader", vec!["keys:read".to_owned()], "inference-owner"),
        (
            "other-writer",
            vec!["keys:write".to_owned()],
            "inference-other",
        ),
    ] {
        let service = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: name.into(),
                    scopes,
                    tenant_external_id: Some(tenant.into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let response = router_for_role(state.clone(), RuntimeRole::Control)
            .oneshot(inference(&service.token, key.key_id))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{name}");
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains(&key.key));
    }
    let writer = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "owner-writer".into(),
                scopes: vec!["keys:write".into()],
                tenant_external_id: Some("inference-owner".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    // Copy authority does not add any downstream model grants.
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(inference(&writer.token, key.key_id))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // An active tenant query cannot override a scoped service identity.
    let mut request = inference(&writer.token, key.key_id);
    *request.uri_mut() = format!("{path}?tenant_external_id=inference-other")
        .parse()
        .unwrap();
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // Global authority is narrowed by the UI's explicit active tenant too.
    let mut request = inference(&state.config.service_token, key.key_id);
    *request.uri_mut() = format!("{path}?tenant_external_id=inference-other")
        .parse()
        .unwrap();
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // Invalid requests are rejected before a nonexistent key is copied.
    let mut request = inference(&writer.token, Uuid::now_v7());
    *request.body_mut() =
        Body::from(json!({"key_id":Uuid::now_v7(),"request":{"stream":"true"}}).to_string());
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let mut request = inference(&writer.token, Uuid::now_v7());
    *request.body_mut() = Body::from(
        json!({"key_id":Uuid::now_v7(),"request":{"stream":false},"conversation":{"id":"invalid session"}})
            .to_string(),
    );
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    state
        .db
        .set_key_status(key.key_id, "suspended")
        .await
        .unwrap();
    let response = router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(inference(&writer.token, key.key_id))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // A downstream key is never accepted as operator authorization.
    let response = router_for_role(state, RuntimeRole::Control)
        .oneshot(inference(&key.key, key.key_id))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[test]
fn operator_bridge_accepts_streaming_only_for_responses() {
    for protocol in [
        Protocol::OpenAiChat,
        Protocol::AnthropicMessages,
        Protocol::OpenAiResponses,
    ] {
        assert_eq!(
            validate_request(&json!({"stream":true}), protocol).is_ok(),
            matches!(protocol, Protocol::OpenAiResponses)
        );
        assert!(validate_request(&json!({"stream":"false"}), protocol).is_err());
        assert!(validate_request(&json!([]), protocol).is_err());
        assert!(validate_request(&json!({"stream":false}), protocol).is_ok());
        assert!(validate_request(&json!({}), protocol).is_ok());
    }
}

#[test]
fn conversation_wrapper_accepts_only_bounded_identifiers_and_known_fields() {
    let key_id = Uuid::now_v7();
    for value in [
        "",
        "has space",
        "line\nbreak",
        "unicode-会话",
        "slash/id",
        &"a".repeat(129),
    ] {
        for field in ["id", "turn_id", "parent_turn_id"] {
            let mut conversation = json!({"id":"session-1"});
            conversation[field] = json!(value);
            let body: InferenceRequest = serde_json::from_value(json!({
                "key_id":key_id,"request":{},"conversation":conversation
            }))
            .unwrap();
            assert!(
                inference_headers(body.conversation.as_ref()).is_err(),
                "{field}"
            );
        }
    }
    let body: InferenceRequest = serde_json::from_value(json!({
        "key_id":key_id,"request":{},
        "conversation":{"id":"session.uuid_1:branch-2","turn_id":"turn-1","parent_turn_id":"turn-0"}
    }))
    .unwrap();
    let headers = inference_headers(body.conversation.as_ref()).unwrap();
    assert_eq!(headers["x-mtc-conversation-id"], "session.uuid_1:branch-2");
    assert_eq!(headers["x-mtc-turn-id"], "turn-1");
    assert_eq!(headers["x-mtc-parent-turn-id"], "turn-0");
    let body: InferenceRequest = serde_json::from_value(json!({
        "key_id":key_id,"request":{},"conversation":{"id":"a".repeat(128)}
    }))
    .unwrap();
    assert!(inference_headers(body.conversation.as_ref()).is_ok());
    for extra in [
        json!({"conversation":{"turn_id":"missing-session"}}),
        json!({"conversation":{"id":"session-1","headers":{"authorization":"Bearer spoofed"}}}),
        json!({"headers":{"x-mtc-conversation-id":"spoofed"}}),
        json!({"tenant_external_id":"other"}),
    ] {
        let mut body = json!({"key_id":key_id,"request":{}});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(serde_json::from_value::<InferenceRequest>(body).is_err());
    }
}

#[tokio::test]
async fn control_inference_returns_tool_calls_and_settles_selected_billing_key() {
    successful_inference(Protocol::OpenAiChat, false, false, false).await;
}

#[tokio::test]
async fn control_messages_returns_tool_use_and_settles_selected_billing_key() {
    successful_inference(Protocol::AnthropicMessages, false, false, false).await;
}

#[tokio::test]
async fn control_responses_preserves_image_generation_and_archives_the_conversation() {
    successful_inference(Protocol::OpenAiResponses, false, false, false).await;
}

#[tokio::test]
async fn control_responses_streams_image_events_and_archives_usage_and_conversation() {
    successful_inference(Protocol::OpenAiResponses, true, false, false).await;
}

#[tokio::test]
async fn dropping_operator_responses_body_uses_normal_cancelled_lifecycle() {
    successful_inference(Protocol::OpenAiResponses, true, true, false).await;
}

#[tokio::test]
async fn inference_scope_executes_without_stored_plaintext() {
    successful_inference(Protocol::OpenAiChat, false, false, true).await;
}

async fn successful_inference(protocol: Protocol, stream: bool, cancel: bool, scoped: bool) {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header as header_matcher, method, path},
    };
    let upstream = MockServer::start().await;
    // A real stalled HTTP body makes downstream cancellation observable before
    // any terminal usage is reported; a buffered mock could finish before drop.
    let mut stalled_task = None;
    let upstream_uri = if cancel {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        stalled_task = Some(tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut chunk = [0; 1024];
                let count = socket.read(&mut chunk).await.unwrap();
                assert!(
                    count > 0,
                    "operator request must arrive before the SSE response"
                );
                request.extend_from_slice(&chunk[..count]);
                assert!(request.len() <= 8192, "bounded test fixture request");
                if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&request[..end]).unwrap();
                    let length: usize = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().unwrap())
                        })
                        .expect("the JSON request carries Content-Length");
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            let prefix = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-cancelled\"}}\n\n";
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n", prefix.len(), prefix).as_bytes()).await.unwrap();
            std::future::pending::<()>().await;
        }));
        endpoint
    } else {
        upstream.uri()
    };
    let anthropic = matches!(protocol, Protocol::AnthropicMessages);
    let responses = matches!(protocol, Protocol::OpenAiResponses);
    let reported_input = if responses { 2048 } else { 3 };
    let completion = if anthropic {
        json!({
            "id":"msg_operator_fixture","type":"message","role":"assistant","model":"fixture",
            "content":[{"type":"tool_use","id":"toolu_fixture","name":"inspect","input":{}}],
            "stop_reason":"tool_use","stop_sequence":null,"usage":{"input_tokens":3,"output_tokens":2}
        })
    } else if responses {
        json!({
            "id":"resp_operator_fixture", "object":"response", "status":"completed", "model":"fixture",
            "output":[{"type":"image_generation_call","id":"ig_fixture","status":"completed","result":IMAGE_FIXTURE_PNG}],
            "usage":{"input_tokens":reported_input,"output_tokens":2,"total_tokens":reported_input + 2}
        })
    } else {
        json!({
            "id":"chatcmpl-operator-fixture", "object":"chat.completion", "created":1, "model":"fixture",
            "choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{
                "id":"call-fixture", "type":"function", "function":{"name":"inspect","arguments":"{}"}
            }]},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
        })
    };
    let fixture_sse = format!(
        "event: response.created\ndata: {}\n\nevent: response.output_item.done\ndata: {}\n\nevent: response.completed\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"type":"response.created","response":{"id":"resp_operator_fixture","object":"response","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":completion["output"][0]}),
        json!({"type":"response.completed","response":completion})
    );
    let response_template = if stream {
        ResponseTemplate::new(200).set_body_raw(fixture_sse.clone(), "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(&completion)
    };
    Mock::given(method("POST"))
        .and(path(protocol.path()))
        .and(header_matcher("authorization", "Bearer provider-fixture"))
        .respond_with(response_template)
        .expect(if cancel { 0 } else { 1 })
        .mount(&upstream)
        .await;
    let (state, _directory, key) =
        Box::pin(inference_billing_fixture(upstream_uri, protocol)).await;
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "inference-writer".into(),
                scopes: vec![
                    if scoped {
                        "inference:execute"
                    } else {
                        "keys:write"
                    }
                    .into(),
                ],
                tenant_external_id: Some("inference-success".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    if scoped {
        Box::pin(remove_copyable_plaintext(
            &state.config.database_url,
            key.key_id,
        ))
        .await;
    }
    let mut request = inference(&service.token, key.key_id);
    *request.uri_mut() = format!(
        "/internal/v1/inference{}",
        protocol.path().strip_prefix("/v1").unwrap()
    )
    .parse()
    .unwrap();
    let provider_request = if anthropic {
        json!({
            "model":"fixture","messages":[{"role":"user","content":"hello"}],"max_tokens":64,
            "tools":[{"name":"inspect","description":"Inspect fixture","input_schema":{"type":"object"}}],"stream":false
        })
    } else if responses {
        json!({
            "model":"fixture","input":"Draw a tiny fixture",
            "tools":[{"type":"image_generation","model":"gpt-image-2"}],
            "tool_choice":{"type":"image_generation"},"store":false,"stream":stream
        })
    } else {
        json!({"model":"fixture","messages":[{"role":"user","content":"hello"}],"stream":false})
    };
    if responses {
        assert!(serde_json::to_vec(&provider_request).unwrap().len() < reported_input as usize);
    }
    *request.body_mut() = Body::from(
        json!({
            "key_id":key.key_id,"request":provider_request,
            "conversation":{"id":"playground-fixture","turn_id":"turn-1","parent_turn_id":"turn-0"}
        })
        .to_string(),
    );
    // Incoming operator headers cannot override the bounded wrapper or enter a
    // provider request. The gateway derives the conversation from fixed headers.
    request.headers_mut().insert(
        "x-mtc-conversation-id",
        HeaderValue::from_static("spoofed-session"),
    );
    request
        .headers_mut()
        .insert("x-mtc-subagent", HeaderValue::from_static("true"));
    request.headers_mut().insert(
        "x-operator-secret",
        HeaderValue::from_static("operator-header-fixture"),
    );
    let response = state
        .db
        .with_request_archive_capture_for_test(
            router_for_role(state.clone(), RuntimeRole::Control).oneshot(request),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let core_request_id =
        Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
    if cancel {
        drop(response);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let rows = state.db.list_requests(key.key_id, 10).await.unwrap();
                if rows.len() == 1 && rows[0].operational_terminal.is_some() {
                    assert_eq!(rows[0].request_id, core_request_id);
                    assert_eq!(rows[0].status_code, Some(499));
                    assert_eq!(rows[0].error_code.as_deref(), Some("client_cancelled"));
                    assert_eq!(rows[0].completed_at, None);
                    assert!(rows[0].usage.tokens.is_none());
                    assert_eq!(rows[0].billing.cost, None);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("operator body drop settles through the gateway lifecycle");
        let task = stalled_task.take().unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        return;
    }
    let bytes = axum::body::to_bytes(response.into_body(), 65_536)
        .await
        .unwrap();
    let actual: Value = if stream {
        assert_eq!(
            bytes.as_ref(),
            fixture_sse.as_bytes(),
            "the operator preserves every fixture SSE frame"
        );
        assert!(String::from_utf8_lossy(&bytes).contains("response.output_item.done"));
        String::from_utf8_lossy(&bytes)
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            .find(|event| event["type"] == "response.completed")
            .expect("the stream includes its completed response")["response"]
            .clone()
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    if anthropic {
        assert_eq!(actual["content"], completion["content"]);
        assert_eq!(actual["stop_reason"], "tool_use");
    } else if responses {
        assert_eq!(
            actual, completion,
            "the caller receives the complete original image result"
        );
    } else {
        assert_eq!(actual["choices"], completion["choices"]);
    }
    assert_eq!(actual["usage"], completion["usage"]);
    let output = String::from_utf8_lossy(&bytes);
    for secret in [&key.key, &service.token] {
        assert!(!output.contains(secret));
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let rows = state.db.list_requests(key.key_id, 10).await.unwrap();
            if rows.len() == 1 && rows[0].completed_at.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let rows = state.db.list_requests(key.key_id, 10).await.unwrap();
    assert_eq!(rows[0].request_id, core_request_id);
    assert_eq!(rows[0].status_code, Some(200));
    assert_eq!(
        (rows[0].input_tokens, rows[0].output_tokens),
        (reported_input, 2)
    );
    let settlements = state
        .db
        .list_account_settlements(key.account_id, 10, None, None)
        .await
        .unwrap();
    assert_eq!(settlements.items.len(), 1);
    assert_eq!(settlements.items[0].key_id, key.key_id);
    assert_eq!(
        Decimal::from_str(&settlements.items[0].cost).unwrap(),
        Decimal::new(reported_input + 2, 6)
    );
    let forwarded = upstream.received_requests().await.unwrap();
    assert_eq!(forwarded.len(), 1);
    for value in forwarded[0].headers.values() {
        assert!(!value.to_str().unwrap_or_default().contains(&key.key));
        assert!(!value.to_str().unwrap_or_default().contains(&service.token));
    }
    assert!(!String::from_utf8_lossy(&forwarded[0].body).contains(&key.key));
    assert!(!String::from_utf8_lossy(&forwarded[0].body).contains(&service.token));
    let forwarded_body: Value = serde_json::from_slice(&forwarded[0].body).unwrap();
    assert_eq!(forwarded_body, provider_request);
    for name in [
        "x-mtc-conversation-id",
        "x-mtc-turn-id",
        "x-mtc-parent-turn-id",
        "x-mtc-subagent",
        "x-operator-secret",
    ] {
        assert!(!forwarded[0].headers.contains_key(name), "forwarded {name}");
    }
    assert_inference_archive(
        &state,
        key.key_id,
        rows[0].request_id,
        &provider_request,
        &completion,
        stream.then_some(bytes.as_ref()),
    )
    .await;
}

async fn assert_inference_archive(
    state: &AppState,
    key_id: Uuid,
    request_id: Uuid,
    request: &Value,
    response: &Value,
    expected_sse: Option<&[u8]>,
) {
    state.db.drain_gateway_persistence_for_test().await;
    state.persistence.drain_for_test().await;
    let writers = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        state
            .proxy_archive_stream_permits
            .acquire_many(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32),
    )
    .await
    .unwrap()
    .unwrap();
    drop(writers);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let refs = state
                .db
                .request_archive_refs(key_id, request_id)
                .await
                .unwrap();
            let detail = crate::api::request_detail::request_detail(state, refs.clone()).await;
            if detail.archive_complete {
                if let Some(expected) = expected_sse {
                    let canonical_response =
                        crate::api::request_detail::request_archive_content_response(
                            state,
                            &axum::http::HeaderMap::new(),
                            &refs,
                            crate::api::request_detail::RequestArchiveSide::Response,
                        )
                        .await
                        .unwrap();
                    assert_eq!(canonical_response.status(), StatusCode::OK);
                    let archived = axum::body::to_bytes(canonical_response.into_body(), 65_536)
                        .await
                        .unwrap();
                    assert_eq!(
                        archived.as_ref(),
                        expected,
                        "archive retains every delivered SSE frame, not only the completed JSON"
                    );
                }
                assert_eq!(&detail.request_body, request);
                let archived_response = if let Some(sse) = detail.response_body.as_str() {
                    sse.lines()
                        .filter_map(|line| line.strip_prefix("data: "))
                        .filter_map(|data| serde_json::from_str::<Value>(data).ok())
                        .find(|event| event["type"] == "response.completed")
                        .expect("archived SSE retains the terminal response")["response"]
                        .clone()
                } else {
                    detail.response_body
                };
                assert_eq!(&archived_response, response);
                break;
            }
            crate::response_archive_spool::process_one_for_test(state).await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("operator inference request and response archives");

    let owner = Uuid::now_v7();
    let pool = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            for pending_id in state.db.claim_terminal_projection_tasks(owner, 32).await.unwrap() {
                state.db.project_claimed_terminal_projection_task(owner, pending_id).await.unwrap();
            }
            for task in state.db.claim_conversation_projection_tasks(owner, 32).await.unwrap() {
                // Match the production worker: durable terminal receipts carry
                // metadata seeds, so materialize their original source first.
                crate::worker::archive_session_body(state, owner, task.request_id).await.unwrap();
            }
            use sqlx::Row;
            let observation = sqlx::query("SELECT explicit_session_id, turn_id, parent_turn_id, leaf_node_hash FROM conversation_observations WHERE request_id = $1")
                .bind(request_id.to_string()).fetch_optional(&pool).await.unwrap();
            if let Some(row) = observation {
                assert_eq!(row.get::<String, _>("explicit_session_id"), "playground-fixture");
                assert_eq!(row.get::<String, _>("turn_id"), "turn-1");
                assert_eq!(row.get::<String, _>("parent_turn_id"), "turn-0");
                let mut expected_body =
                    crate::conversation::session_body_from_documents(request, response);
                for (turn, part, bytes) in expected_body.take_media_bytes() {
                    let digest = blake3::hash(&bytes).to_hex().to_string();
                    let locator: String = sqlx::query_scalar(
                        "SELECT object_locator FROM conversation_media_parts \
                         WHERE tenant_id = (SELECT tenant_id FROM request_records WHERE id = $1) \
                         AND content_blake3 = $2 AND byte_length = $3",
                    )
                    .bind(request_id.to_string())
                    .bind(digest)
                    .bind(bytes.len() as i64)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    assert_eq!(
                        state.archive.get(&locator).await.unwrap().as_ref(),
                        bytes.as_slice(),
                        "the projected media locator retains the original bytes"
                    );
                    expected_body.set_media_locator(turn, part, locator);
                }
                let (_, expected_prefix) = expected_body.into_prefix();
                assert_eq!(row.get::<Option<String>, _>("leaf_node_hash").as_deref(), expected_prefix.last().map(|node| node.node_hash.as_str()));
                break;
            }
            tokio::task::yield_now().await;
        }
    }).await.expect("operator inference conversation projection");
    pool.close().await;
}

async fn inference_billing_fixture(
    upstream_uri: String,
    protocol: Protocol,
) -> (AppState, tempfile::TempDir, crate::model::IssuedKey) {
    use crate::{
        db::{CreateModelRouteInput, CreateUpstreamAccountInput},
        provider::UpstreamCredential,
    };
    let (state, directory) = crate::api::tests::test_state().await;
    let account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: "inference-success".into(),
                name: "inference-upstream".into(),
                driver: "http-json".into(),
                config: json!({"base_url":upstream_uri,"network_scope":"public"}),
                credential: UpstreamCredential::ApiKey {
                    value: "provider-fixture".into(),
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                },
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let route = state
        .db
        .create_model_route(CreateModelRouteInput {
            tenant_external_id: "inference-success".into(),
            public_model: "fixture".into(),
            upstream_account_id: account.id,
            upstream_model: "fixture".into(),
            protocol: protocol.name().into(),
            priority: 0,
        })
        .await
        .unwrap();
    let key = state
        .db
        .create_key_with_routing(
            CreateKeyInput {
                tenant_external_id: "inference-success".into(),
                principal_external_id: "billing-owner".into(),
                alias: "selected-billing-key".into(),
                currency: "USD".into(),
                policy: KeyPolicy::default(),
                initial_balance: Decimal::ONE,
                idempotency_key: None,
            },
            &[route.id],
            &[],
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    state
        .db
        .upsert_model_price("fixture", "USD", Decimal::ONE, Decimal::ONE)
        .await
        .unwrap();
    (state, directory, key)
}

async fn remove_copyable_plaintext(database_url: &str, key_id: Uuid) {
    let pool = sqlx::AnyPool::connect(database_url).await.unwrap();
    sqlx::query("UPDATE key_credentials SET secret_plaintext = NULL WHERE key_id = $1")
        .bind(key_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
async fn inference_scope_denies_unentitled_requests_without_upstream_or_billing() {
    let upstream = wiremock::MockServer::start().await;
    let (state, _directory, key) = Box::pin(inference_billing_fixture(
        upstream.uri(),
        Protocol::OpenAiChat,
    ))
    .await;
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "inference-writer".into(),
                scopes: vec!["inference:execute".into()],
                tenant_external_id: Some("inference-success".into()),
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let app = router_for_role(state.clone(), RuntimeRole::Control);
    let copy_request = |token: &str| {
        Request::post(format!("/internal/v1/keys/{}/copy", key.key_id))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(copy_request(&service.token))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let copied = app
        .clone()
        .oneshot(copy_request(&state.config.service_token))
        .await
        .unwrap();
    assert_eq!(copied.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(copied.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["key"],
        key.key
    );

    state
        .db
        .create_tenant("other-inference-tenant", None)
        .await
        .unwrap();
    for (name, scope, tenant, status) in [
        (
            "reader",
            "keys:read",
            Some("inference-success"),
            StatusCode::FORBIDDEN,
        ),
        (
            "other",
            "inference:execute",
            Some("other-inference-tenant"),
            StatusCode::FORBIDDEN,
        ),
        ("unbound", "inference:execute", None, StatusCode::FORBIDDEN),
        (
            "suspended",
            "inference:execute",
            Some("inference-success"),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "revoked",
            "inference:execute",
            Some("inference-success"),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let denied = state
            .db
            .create_service_token(
                CreateServiceTokenInput {
                    name: name.into(),
                    scopes: vec![scope.into()],
                    tenant_external_id: tenant.map(str::to_owned),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        if matches!(name, "suspended" | "revoked") {
            state
                .db
                .set_service_token_status(denied.service_id, name)
                .await
                .unwrap();
        }
        let mut request = inference(&denied.token, key.key_id);
        *request.uri_mut() =
            "/internal/v1/inference/chat/completions?tenant_external_id=inference-success"
                .parse()
                .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            status,
            "{name}"
        );
    }
    let mut mismatch = inference(&service.token, key.key_id);
    *mismatch.uri_mut() =
        "/internal/v1/inference/chat/completions?tenant_external_id=other-inference-tenant"
            .parse()
            .unwrap();
    assert_eq!(
        app.clone().oneshot(mismatch).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    state
        .db
        .set_key_status(key.key_id, "suspended")
        .await
        .unwrap();
    assert_eq!(
        app.oneshot(inference(&service.token, key.key_id))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    state.db.set_key_status(key.key_id, "active").await.unwrap();
    assert!(upstream.received_requests().await.unwrap().is_empty());
    assert!(
        state
            .db
            .list_requests(key.key_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        state
            .db
            .list_account_settlements(key.account_id, 10, None, None)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

#[tokio::test]
async fn messages_requires_the_same_key_write_permission() {
    let (state, _directory) = crate::api::tests::test_state().await;
    let service = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "messages-readonly".into(),
                scopes: vec!["keys:read".into()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let mut request = inference(&service.token, Uuid::now_v7());
    *request.uri_mut() = "/internal/v1/inference/messages".parse().unwrap();
    let response = router_for_role(state, RuntimeRole::Control)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}
