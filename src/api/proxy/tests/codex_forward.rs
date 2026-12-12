use super::*;
use crate::plugin::{
    PluginRuntime,
    application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
    lifecycle::{PluginGrant, manifest_digest},
};
use std::collections::BTreeMap;

pub(super) async fn bind(mut fixture: CodexRouteFixture) -> CodexRouteFixture {
    let id = "codex-provider";
    let digest = format!("sha256:{}", "a".repeat(64));
    let root = fixture._directory.path().join(id);
    std::fs::create_dir(&root).unwrap();
    let mut manifest = json!({
        "id":id,"version":"1.1.0","wit_version":"0.2.0","wasm":null,
        "contributions":{"provider_forward":{
            "provider_id":"openai-codex","api_version":"provider-forward-v1",
            "method":"post","decision":"forward","path":"host","headers":{}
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
    fixture.state = state;
    fixture
}
