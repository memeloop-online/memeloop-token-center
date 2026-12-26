use super::*;
use crate::gateway_body::memory::ProxyMemoryBudget;

#[tokio::test]
async fn component_body_preparation_retains_only_the_dispatched_prepared_body() {
    let (mut state, directory) = crate::api::tests::test_state().await;
    let root = directory.path().join("component-plugins");
    let package = root.join("example-provider");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("plugin.json"),
        include_bytes!("../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.json"),
    )
    .unwrap();
    std::fs::write(
        package.join("plugin.wasm"),
        include_bytes!("../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.wasm"),
    )
    .unwrap();
    state.plugins = crate::plugin::PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
    state.proxy_memory_budget = std::sync::Arc::new(ProxyMemoryBudget::new(256 * 1024));
    let blocker = state.proxy_memory_budget.reservation();
    assert!(blocker.try_grow(192 * 1024, 1));
    let request =
        json!({"model":"public-model","messages":[{"role":"user","content":"x".repeat(8192)}]});
    let source_length = crate::gateway_body::memory::json_encoded_length(&request).unwrap();
    let context = RequestContext {
        tenant_id: Uuid::now_v7().to_string(),
        principal_id: Uuid::now_v7().to_string(),
        key_id: Uuid::now_v7().to_string(),
        protocol: "openai".into(),
        model: "public-model".into(),
        config_json: "{}".into(),
    };
    let planned = PlannedProxyRoute {
        forwarded_length: source_length,
        request_workspace: None,
        route: ResolvedUpstream {
            route_id: Uuid::now_v7(),
            account_id: Uuid::now_v7(),
            transport_revision: 1,
            credential_generation: 1,
            driver: "example-oauth-http".into(),
            base_url: "https://upstream.invalid".into(),
            config: json!({}),
            upstream_model: "vendor-model".into(),
            credential: crate::provider::UpstreamCredential::None,
        },
        forwarded_json: request.into(),
        output_token_ceiling: 1,
        output_token_limit: Some(1),
        upstream_stream: false,
        codex: None,
        component_context: Some(context),
        responses_chat: None,
        upstream_path: "/v1/chat/completions",
        compact_v2_bridge: false,
        wrap_compact_as_sse: false,
        responses_anthropic: None,
        wire_shim_context: None,
    };
    // Planning can expand an original request before the component produces
    // its much smaller wire body. Preserve that already-reserved input bound.
    let original_body_length = 16;
    assert!(source_length > original_body_length);
    let (planned_input_bound, _, _) =
        candidate_reservation_bounds(&planned, original_body_length, 1).unwrap();
    let prepared = load_proxy_route(&state, planned).await.unwrap();
    assert!(
        prepared.forwarded_body.is_empty(),
        "component dispatch must not retain a second, unused serialization of its input"
    );
    let (component, returned_context) = prepared.component_request.as_ref().unwrap();
    assert_eq!(component.method, reqwest::Method::POST);
    assert_eq!(component.path, "/vendor/infer");
    assert_eq!(component.headers["x-plugin-shape"], "buffered-v1");
    assert_eq!(
        serde_json::from_slice::<Value>(&component.body).unwrap(),
        json!({"prompt":"from-component","model":"vendor-model"})
    );
    assert_eq!(returned_context.model, "public-model");
    assert!(component.body.len() < source_length);
    assert_eq!(prepared.component_input_bytes, source_length);
    assert_eq!(
        prepared_input_reservation_bound(&prepared, original_body_length).unwrap(),
        planned_input_bound
    );
    drop(prepared);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 192 * 1024);
    drop(blocker);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
}

fn shim_body(
    planned: &Value,
    returned: &str,
    budget: &ProxyMemoryBudget,
) -> Result<Vec<u8>, AppError> {
    let original = serde_json::to_string(planned).unwrap();
    let memory = budget.temporary(original.len() * 2)?;
    let spool = crate::gateway_body::request_spool::RequestSpoolAdmission::new(Default::default());
    wire_shim_body(planned, original, returned, &memory, &spool)
}

#[test]
fn wire_shim_preserves_semantics_and_bounds_the_dispatched_bytes() {
    let budget = ProxyMemoryBudget::new(64 * 1024);
    let planned = json!({
        "max_tokens": 42, "model": "m", "stream": true,
        "metadata": {"user_id": "private", "other": "保留"},
        "messages": [{"input": {"user_id": "tool"}}]
    });
    let original = serde_json::to_vec(&planned).unwrap();
    let equivalent = serde_json::to_string_pretty(&planned).unwrap();
    assert_eq!(shim_body(&planned, &equivalent, &budget).unwrap(), original);
    let redacted = r#"{
        "stream": true, "model": "\u006d", "max_tokens": 42,
        "metadata": {"other": "\u4fdd\u7559"},
        "messages": [{"input": {"user_id": "tool"}}]
    }"#;
    assert!(redacted.len() > original.len());
    let wire = shim_body(&planned, redacted, &budget).unwrap();
    assert!(wire.len() < original.len());
    let mut expected = planned;
    expected["metadata"] = json!({"other": "保留"});
    assert_eq!(serde_json::from_slice::<Value>(&wire).unwrap(), expected);
    let only_id = json!({"metadata": {"user_id": "p"}});
    let empty = r#"{"metadata":{}}"#;
    assert_eq!(
        shim_body(&only_id, empty, &budget).unwrap(),
        empty.as_bytes()
    );
    assert_eq!(budget.snapshot().0, 0);
}

#[test]
fn wire_shim_rejects_unplanned_changes_and_ambiguous_json() {
    let budget = ProxyMemoryBudget::new(64 * 1024);
    let planned = json!({
        "model": "m", "max_tokens": 42, "stream": true,
        "messages": [{"metadata": {"user_id": "tool"}}],
        "metadata": {"user_id": "private", "other": null}
    });
    let mut redacted = planned.clone();
    redacted["metadata"] = json!({"other": null});
    for (path, value) in [
        ("/model", json!("x")),
        ("/max_tokens", json!(99)),
        ("/stream", json!(false)),
        ("/messages/0/metadata", json!({})),
        ("/metadata", json!({"other": null, "user_id": "changed"})),
        ("/metadata", json!({})),
        ("/metadata/other", json!("added")),
    ] {
        let mut changed = redacted.clone();
        *changed.pointer_mut(path).unwrap() = value;
        let result = shim_body(&planned, &changed.to_string(), &budget);
        assert!(matches!(result, Err(AppError::Upstream { .. })), "{path}");
    }
    let minimal = json!({"metadata":{"user_id":"p","other":null},"stream":true});
    for returned in [
        r#"{"metadata":{"other":null},"stream":false,"\u0073tream":true}"#,
        r#"{"metadata":{"other":1,"\u006fther":null},"stream":true}"#,
        r#"{"metadata":{"other":null},"stream":true} {}"#,
        r#"{"metadata":{"other":null},"stream":true,"extra":1}"#,
        r#"{"metadata":{"other":null}}"#,
        r#"{"stream":true}"#,
        "null",
        "{",
    ] {
        assert!(
            shim_body(&minimal, returned, &budget).is_err(),
            "{returned}"
        );
    }
    let added = r#"{"metadata":{"user_id":"new"}}"#;
    assert!(shim_body(&json!({"metadata": {}}), added, &budget).is_err());
    assert_eq!(budget.snapshot().0, 0);
}

#[test]
fn wire_shim_unchanged_bytes_need_no_tree_and_changed_bytes_require_node_credit() {
    let budget = ProxyMemoryBudget::new(64 * 1024);
    let planned = json!({"messages": vec![0; 512]});
    let original = planned.to_string();
    let wire = shim_body(&planned, &original, &budget).unwrap();
    assert_eq!(wire, original.as_bytes());
    assert!(matches!(
        shim_body(&planned, &format!(" {original}"), &budget),
        Err(AppError::Capacity {
            code: "proxy_memory_json",
            ..
        })
    ));
    assert_eq!(budget.snapshot().0, 0);
}
