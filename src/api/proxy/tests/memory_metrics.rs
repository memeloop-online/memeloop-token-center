use super::*;

#[tokio::test]
async fn response_memory_rejection_is_counted_without_retry_or_status_change() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [], "dense": vec![0; 1_100_000]
        })))
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = resilient_route_fixture("response-memory-metrics", &[(upstream.uri(), 0)]).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let _ = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            if rows.len() == 1
                && rows[0]
                    .operational_terminal
                    .as_ref()
                    .is_some_and(|terminal| {
                        terminal.financial_state == crate::model::RequestFinancialState::Unknown
                    })
            {
                break rows;
            }
            tokio::time::sleep(pending_delivery::OBSERVATION_INTERVAL).await;
        }
    })
    .await
    .expect("memory rejection must become operationally terminal within the original budget");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status_code, Some(502));
    assert!(rows[0].completed_at.is_none());
    assert!(rows[0].usage.tokens.is_none());
    assert!(rows[0].billing.cost.is_none());
    assert_eq!(
        rows[0].error_code.as_deref(),
        Some("upstream_response_memory_capacity")
    );
    let rendered = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(
        rendered.lines().any(|line| line
            == "memeloop_token_center_proxy_memory_rejections_total{stage=\"response\"} 1")
    );
    for stage in ["ingress", "json", "retained", "route", "plugin"] {
        assert!(rendered.lines().any(|line| line
            == format!(
                "memeloop_token_center_proxy_memory_rejections_total{{stage=\"{stage}\"}} 0"
            )));
    }
    upstream.verify().await;
}

#[tokio::test]
async fn dense_small_response_is_delivered_once_and_client_body_retains_its_lease() {
    let upstream = MockServer::start().await;
    let original = serde_json::to_vec(&json!({
        "id":"dense-small", "object":"chat.completion",
        "choices":[{"index":0,"message":{"role":"assistant","content":"complete"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2},
        "dense":vec![0;300]
    })).unwrap();
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(original.clone())
                .insert_header("content-type", "application/json"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let fixture = resilient_route_fixture("dense-response-lease", &[(upstream.uri(), 0)]).await;
    let response = send_resilient_chat(&fixture, None, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    fixture.state.persistence.drain_for_test().await;
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.state.pending_terminals.drain(),
    )
    .await
    .unwrap();
    let rows = fixture
        .state
        .db
        .list_requests(fixture.key_id, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        fixture.state.proxy_memory_budget.snapshot().0
            >= original.len() * crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT
    );
    let delivered = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(delivered.as_ref(), original);
    let rendered = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(
        rendered.lines().any(|line| line
            == "memeloop_token_center_proxy_memory_rejections_total{stage=\"response\"} 0")
    );
    let pool = sqlx::AnyPool::connect(&fixture.database_url).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row: Option<(String, String)> =
                sqlx::query_as("SELECT tenant_id, id FROM request_records LIMIT 1")
                    .fetch_optional(&pool)
                    .await
                    .unwrap();
            if let Some((tenant, request)) = row {
                let tenant = Uuid::parse_str(&tenant).unwrap();
                let request = Uuid::parse_str(&request).unwrap();
                if let Some(reference) = fixture
                    .state
                    .archive
                    .raw_capture_reference(tenant, request, "response")
                    .await
                    .unwrap()
                {
                    let restored = fixture
                        .state
                        .archive
                        .get_tenant_content(tenant, &reference, 1024 * 1024)
                        .await
                        .unwrap();
                    assert_eq!(restored.as_ref(), original.as_slice());
                    assert_eq!(
                        reference.blake3_digest,
                        blake3::hash(&original).to_hex().to_string()
                    );
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("successful delivery and exact durable original are separate assertions");
    pool.close().await;
    upstream.verify().await;
}

#[tokio::test]
async fn source_json_memory_counter_has_no_fabricated_ingress_or_route_label() {
    let mut fixture = codex_route_fixture("ingress-memory-metrics").await;
    // Give ingress a real RAM carrier and a healthy object backend. Dense JSON
    // nodes, rather than an impossible zero-capacity capture, make only the IR
    // workspace unrepresentable in this deliberately small test budget.
    let capacity = 192 * 1024;
    let body = format!(r#"{{"model":"test","input":[{}0]}}"#, "0,".repeat(1023));
    let nodes = crate::gateway_body::memory::JsonMemoryScanner::default().observe(body.as_bytes());
    assert!(body.len() < capacity);
    assert!(body.len() * 3 + nodes * 256 + 64 * 1024 > capacity);
    fixture.state.proxy_memory_budget = std::sync::Arc::new(
        crate::gateway_body::memory::ProxyMemoryBudget::new(capacity as u64),
    );
    let request = Request::post("/v1/responses")
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.key))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap();
    let response = router_for_role(fixture.state.clone(), RuntimeRole::Gateway)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.headers().contains_key(header::RETRY_AFTER));
    let rendered = fixture
        .state
        .metrics
        .render(&crate::metrics::RuntimeMetrics::default());
    assert!(rendered.lines().any(
        |line| line == "memeloop_token_center_proxy_memory_rejections_total{stage=\"json\"} 1"
    ));
    assert!(
        rendered.lines().any(|line| line
            == "memeloop_token_center_proxy_memory_rejections_total{stage=\"ingress\"} 0")
    );
    assert!(!rendered.lines().any(|line| {
        line.starts_with("memeloop_token_center_gateway_body_rejections_total{")
            && line.contains("capacity_exhausted")
            && !line.ends_with(" 0")
    }));
}
