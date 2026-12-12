use super::*;

#[tokio::test]
async fn provider_incomplete_settles_reported_usage_through_the_codex_pipeline() {
    for reason in [
        "max_output_tokens",
        "content_filter",
        "future_provider_reason",
    ] {
        let fixture = codex_route_fixture(&format!("incomplete-usage-{reason}")).await;
        let upstream = MockServer::start().await;
        let mut terminal = completed_response_with_usage(3, 7);
        terminal["status"] = json!("incomplete");
        terminal["incomplete_details"] = json!({"reason":reason});
        let sse = format!(
            "event: response.incomplete\ndata: {{\"type\":\"response.incomplete\",\"response\":{terminal}}}\n\ndata: [DONE]\n\n"
        );
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
            .expect(1)
            .mount(&upstream)
            .await;
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model":fixture.model,"input":"test","stream":true}),
        )
        .await;
        let status = response.status();
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(text.matches("event: response.incomplete").count(), 1);
        assert!(!text.contains("event: response.failed"));
        assert!(text.contains(reason));
        wait_for_request_settlement(&fixture, 1).await;
        let rows = fixture
            .state
            .db
            .list_requests(fixture.key_id, 10)
            .await
            .unwrap();
        assert_eq!(
            rows[0].error_code.as_deref(),
            Some("upstream_incomplete_response")
        );
        assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 7));
        assert_eq!(
            rows[0].usage_basis,
            Some(crate::model::RequestUsageBasis::ProviderReported)
        );
        assert_ne!(rows[0].cost, "0");
        assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
        upstream.verify().await;
    }
}

#[tokio::test]
async fn incomplete_invalid_usage_stays_unknown_and_valid_excess_is_settled() {
    const EXPLANATION: &str = "The provider could not finish this response";
    const CREDENTIAL: &str = "fixture-incomplete-credential";
    for defect in ["error", "inconsistent", "over_budget"] {
        let fixture = codex_route_fixture(&format!("incomplete-untrusted-{defect}")).await;
        let upstream = MockServer::start().await;
        let mut terminal = completed_response_with_usage(3, 7);
        terminal["status"] = json!("incomplete");
        terminal["incomplete_details"] = json!({"reason":"max_output_tokens"});
        match defect {
            "error" => {
                terminal["error"] = json!({
                    "message": EXPLANATION,
                    "token": CREDENTIAL,
                    "debug": format!("credential echo: {CREDENTIAL}"),
                });
            }
            "inconsistent" => terminal["usage"]["total_tokens"] = json!(999),
            _ => {
                // Reported usage above the reservation estimate is still real
                // provider cost; the reservation is not a validity limit.
                terminal["usage"]["output_tokens"] = json!(65);
                terminal["usage"]["total_tokens"] = json!(68);
            }
        }
        let sse = format!(
            concat!(
                "data: {{\"type\":\"response.created\",\"response\":{{\"id\":\"resp-usage-contract\"}}}}\n\n",
                "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}}\n\n",
                "event: response.incomplete\ndata: {{\"type\":\"response.incomplete\",\"response\":{terminal}}}\n\n"
            ),
            terminal = terminal
        );
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
            .expect(1)
            .mount(&upstream)
            .await;
        let response = send_codex_route(
            &fixture,
            &upstream,
            "/v1/responses",
            json!({"model":fixture.model,"input":"test","stream":true}),
        )
        .await;
        let status = response.status();
        let body = to_bytes(response.into_body(), MAX_PROXY_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        if defect == "error" {
            let rendered = std::str::from_utf8(&body).unwrap();
            let mut failures = rendered
                .split("\n\n")
                .filter_map(|frame| frame.strip_prefix("event: response.failed\ndata: "));
            let failure: Value =
                serde_json::from_str(failures.next().expect("failed SSE event")).unwrap();
            assert!(failures.next().is_none());
            assert_eq!(rendered.matches("event: response.failed").count(), 1);
            assert_eq!(failure["type"], "response.failed");
            assert_eq!(failure["response"]["status"], "failed");
            let error = &failure["response"]["error"];
            assert_eq!(error["message"], EXPLANATION);
            let details = &error["mtc_provider_details"]["response"]["error"];
            assert_eq!(details["debug"], "credential echo: [redacted]");
            assert!(!rendered.contains("\"token\""));
            assert!(!rendered.contains(CREDENTIAL));
            assert!(!rendered.contains("event: response.completed"));
            assert!(!rendered.contains("event: response.incomplete"));
            assert!(!rendered.contains("[DONE]"));
        }
        if defect == "over_budget" {
            wait_for_request_settlement(&fixture, 1).await;
            let rows = fixture
                .state
                .db
                .list_requests(fixture.key_id, 10)
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].status_code, Some(502));
            assert_eq!(
                rows[0].error_code.as_deref(),
                Some("upstream_incomplete_response")
            );
            assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (3, 65));
            assert_eq!(
                rows[0].usage_basis,
                Some(crate::model::RequestUsageBasis::ProviderReported)
            );
            assert_eq!(
                rows[0].cost.parse::<Decimal>().unwrap(),
                Decimal::new(68, 6)
            );
            assert_exactly_once_side_effects(&fixture, rows[0].request_id, None).await;
        } else {
            let receipt = cancellation::single_unknown_receipt(&fixture).await;
            assert_eq!(receipt["status_code"], 502, "{defect}");
            assert!(
                receipt["error_code"]
                    .as_str()
                    .is_some_and(|code| !code.is_empty()),
                "{defect}"
            );
        }
        upstream.verify().await;
    }
}
