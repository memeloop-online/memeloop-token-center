use super::*;
use crate::plugin::{
    PluginRuntime,
    application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
    lifecycle::{PluginGrant, manifest_digest},
};
use std::collections::BTreeMap;

#[tokio::test]
async fn missing_forward_snapshot_does_not_send_or_fall_back_to_native() {
    let fixture = codex_route_fixture("forward-snapshot").await;
    let original = fixture.state.clone();
    let (mut fixture, preparations) = bind(fixture).await;
    let verified = std::mem::replace(&mut fixture.state, original);
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(codex_transport::RESPONSES_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            completed_codex_sse("bound").into_bytes(),
            "text/event-stream",
        ))
        .expect(1)
        .mount(&upstream)
        .await;
    let body = json!({"model":fixture.model,"temperature":0.5,"top_p":1,"metadata":{"probe":true},"input":[{"role":"user","content":"hello"}]});
    let denied = send_codex_route(&fixture, &upstream, "/v1/responses", body.clone()).await;
    assert!(denied.status().is_server_error());
    drop(denied);
    assert!(upstream.received_requests().await.unwrap().is_empty());
    fixture.state = verified;
    let accepted = send_codex_route(&fixture, &upstream, "/v1/responses", body).await;
    assert_eq!(accepted.status(), StatusCode::OK);
    let bytes = to_bytes(accepted.into_body(), 64 * 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&bytes).contains("bound"));
    assert_eq!(preparations.load(std::sync::atomic::Ordering::Relaxed), 1);
    let requests = upstream.received_requests().await.unwrap();
    let wire: Value = serde_json::from_slice(&requests[0].body).unwrap();
    for field in ["temperature", "top_p", "metadata"] {
        assert!(wire.get(field).is_none());
    }
    assert_eq!(wire["input"][0]["content"], "hello");
    upstream.verify().await;
}

/// The read-only publication job supplies the installer's untouched directory
/// after Cosign verification. Never synthesize a receipt for that job.
pub(super) fn installed(id: &str) -> (std::path::PathBuf, String) {
    let root =
        std::path::PathBuf::from(std::env::var_os("MTC_VERIFIED_PROVIDER_ROOT").unwrap()).join(id);
    let read = |name: &str| {
        serde_json::from_slice::<Value>(&std::fs::read(root.join(name)).unwrap()).unwrap()
    };
    let receipt = read(".mtc-oci-install.json");
    let manifest = read("plugin.json");
    assert_eq!(manifest["id"], id);
    // Publication compares the installed manifest byte-for-byte with its source.
    // Exercise that exact package without pinning a second release version here.
    assert_eq!(receipt["signature_policy"], "cosign-keyless");
    assert_eq!(
        receipt["source"],
        format!("ghcr.io/memeloop-online/mtc-{id}")
    );
    let digest = receipt["digest"].as_str().unwrap().to_owned();
    (root, digest)
}

pub(super) async fn bind(
    mut fixture: CodexRouteFixture,
) -> (
    CodexRouteFixture,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let id = "codex-provider";
    let digest = format!("sha256:{}", "a".repeat(64));
    let root = fixture._directory.path().join(id);
    std::fs::create_dir(&root).unwrap();
    let mut manifest = json!({
        "id":id,"version":"1.4.0","wit_version":"0.2.0","wasm":null,
        "contributions":{"provider_forward":{
            "provider_id":"openai-codex","api_version":"provider-forward-v1",
            "method":"post","decision":"forward","path":"host","headers":{},
            "request_rules":{"operation":"omit_response_options","fields":["temperature","top_p"]},
            "websocket":{"protocol":"responses-v2","beta":"responses_websockets=2026-02-07",
                "continuation_missing_code":"previous_response_not_found",
                "control":{"request":"response.interrupt","mode":"discard_partial_items",
                    "accepted":"response.interrupt.accepted","failed":"response.interrupt.failed"}}
        }}
    });
    let path = root.join("plugin.json");
    let headers = &mut manifest["contributions"]["provider_forward"]["headers"];
    *headers = json!({"chatgpt-account-id":"wrong-account"});
    std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(crate::plugin::validate_plugin_package(&root).is_err());
    manifest["contributions"]["provider_forward"]["headers"] = json!({});
    std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    std::fs::write(
        root.join(".mtc-oci-install.json"),
        serde_json::to_vec(&json!({
            "format_version":1, "source":"ghcr.io/example/codex-provider",
            "digest":digest, "signature_policy":"cosign-public-key"
        }))
        .unwrap(),
    )
    .unwrap();
    let (root, digest) = if std::env::var_os("MTC_VERIFIED_PROVIDER_ROOT").is_some() {
        installed(id)
    } else {
        (root, digest)
    };
    let state = &fixture.state;
    let runtime = PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
    let manifest = runtime.manifests().pop().unwrap();
    let grant = PluginGrant {
        version: manifest.version.clone(),
        capabilities: Vec::new(),
        manifest_digest: manifest_digest(&manifest).unwrap(),
        identity: runtime.package_identities().remove(id).unwrap(),
    };
    let authority = std::sync::Arc::new(
        ApplicationPlugins::new(
            state.db.clone(),
            BTreeMap::from([(
                "signed".into(),
                PreinstalledInventory {
                    root,
                    grants: BTreeMap::from([(id.into(), vec![grant])]),
                },
            )]),
            &state.plugins,
        )
        .unwrap(),
    );
    authority
        .publish(
            PublishApplicationPlugin {
                inventory_id: "signed".into(),
                expected_revision: 0,
            },
            "codex-forward-fixture",
        )
        .await
        .unwrap();
    let state = state
        .clone()
        .with_pinned_application_plugins(authority.request_snapshot().await.unwrap().unwrap());
    let key = state.config.key_pepper.as_bytes();
    let (account, _) = state
        .db
        .upstream_account_with_credential(fixture.upstream_account_id, key)
        .await
        .unwrap();
    let tenant = account.tenant_external_id.clone().unwrap();
    let scoped = state
        .db
        .create_service_token(
            CreateServiceTokenInput {
                name: "forward-scoped".into(),
                scopes: vec!["providers:write".into()],
                tenant_external_id: Some(tenant.clone()),
            },
            key,
        )
        .await
        .unwrap()
        .token;
    let mut config = account.config.clone();
    let control = router_for_role(state.clone(), RuntimeRole::Control);
    for (token, pin, status) in [
        (&scoped, digest.clone(), StatusCode::FORBIDDEN),
        (
            &state.config.service_token,
            format!("sha256:{}", "b".repeat(64)),
            StatusCode::CONFLICT,
        ),
        (&state.config.service_token, digest, StatusCode::OK),
    ] {
        config["provider_forward"] = json!({"package_id":id,"package_digest":pin});
        let request = Request::put(format!("/internal/v1/upstreams/{}", account.id))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "name":account.name,"expected_updated_at":account.updated_at,
                    "tenant_external_id":tenant,"config":config
                })
                .to_string(),
            ))
            .unwrap();
        assert_eq!(
            control.clone().oneshot(request).await.unwrap().status(),
            status
        );
    }
    let (bound, _) = state
        .db
        .upstream_account_with_credential(account.id, key)
        .await
        .unwrap();
    assert_eq!(bound.credential_generation, account.credential_generation);
    assert_eq!(bound.config, config);
    let preparations = state
        .providers
        .bound_forward_plan(&bound.driver, &bound.config)
        .unwrap()
        .unwrap()
        .preparations
        .clone();
    assert_eq!(preparations.load(std::sync::atomic::Ordering::Relaxed), 0);
    fixture.state = state;
    (fixture, preparations)
}
