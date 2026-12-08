use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    time::{Duration, Instant},
};

use memeloop_token_center::{
    db::Database,
    error::AppError,
    plugin::{PluginRuntime, memeloop::token_center::types::RequestContext},
    provider::ProviderCatalog,
};
use serde_json::json;
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

async fn database(directory: &Path) -> Database {
    Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.join("plugin.db").display()
    ))
    .await
    .expect("connect SQLite")
}

#[tokio::test]
async fn plugin_load_errors_do_not_disclose_paths_or_untrusted_manifest_text() {
    let directory = tempfile::tempdir().unwrap();
    let marker = "must-not-leak-plugin-path-or-content";
    let root = directory.path().join(marker);
    let package = root.join("invalid-plugin");
    fs::create_dir_all(&package).unwrap();
    fs::write(package.join("plugin.json"), format!("{{invalid-{marker}")).unwrap();

    let error = match PluginRuntime::load(
        Some(root.to_str().expect("temporary path is UTF-8")),
        database(directory.path()).await,
    ) {
        Ok(_) => panic!("invalid manifest must fail closed"),
        Err(error) => error.to_string(),
    };
    assert!(!error.contains(marker), "untrusted data leaked: {error}");
    assert!(!error.contains(&root.to_string_lossy().to_string()));
}

fn context() -> RequestContext {
    RequestContext {
        tenant_id: "tenant-1".to_owned(),
        principal_id: "principal-1".to_owned(),
        key_id: "key-1".to_owned(),
        protocol: "openai".to_owned(),
        model: "requested-model".to_owned(),
        config_json: "{}".to_owned(),
    }
}

fn component_from_core_wat(source: &str) -> Vec<u8> {
    let mut module = wat::parse_str(source).expect("parse test core Wasm");
    let mut resolve = Resolve::default();
    let (package, _) = resolve
        .push_path("wit/token-center.wit")
        .expect("parse plugin WIT");
    let world = resolve
        .select_world(&[package], Some("plugin"))
        .expect("select plugin world");
    embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8)
        .expect("embed plugin metadata");
    ComponentEncoder::default()
        .module(&module)
        .expect("read test core module")
        .validate(true)
        .encode()
        .expect("encode test component")
}

fn core_wat_with_post_auth(body: &str) -> String {
    let source = include_str!("fixtures/host-policy-abi.wat");
    let (_, after_start) = source
        .split_once(";; BEGIN POST-AUTH BODY")
        .expect("example start marker");
    let (_, suffix) = after_start
        .split_once(";; END POST-AUTH BODY")
        .expect("example end marker");
    format!(
        "{};; BEGIN POST-AUTH BODY\n{body}\n;; END POST-AUTH BODY{}",
        source.split_once(";; BEGIN POST-AUTH BODY").unwrap().0,
        suffix
    )
}

fn core_wat_with_body(marker: &str, body: &str) -> String {
    let source = include_str!("fixtures/host-policy-abi.wat");
    let start = format!(";; BEGIN {marker} BODY");
    let end = format!(";; END {marker} BODY");
    let (prefix, after_start) = source.split_once(&start).expect("function start marker");
    let (_, suffix) = after_start.split_once(&end).expect("function end marker");
    format!("{prefix}{start}\n{body}\n{end}{suffix}")
}

fn write_policy_package(root: &Path, id: &str, body: &str) {
    let package = root.join(id);
    fs::create_dir(&package).expect("create plugin package");
    fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&json!({
            "id": id,
            "version": "1.0.0",
            "wit_version": "0.2.0",
            "wasm": "plugin.wasm",
            "capabilities": [],
            "contributions": {"traffic_policy": true, "providers": []}
        }))
        .unwrap(),
    )
    .expect("write plugin manifest");
    fs::write(
        package.join("plugin.wasm"),
        component_from_core_wat(&core_wat_with_post_auth(body)),
    )
    .expect("write plugin component");
}

fn write_rewrite_package(root: &Path, id: &str) {
    let package = root.join(id);
    fs::create_dir(&package).expect("create rewrite plugin package");
    fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&json!({
            "id": id,
            "version": "1.0.0",
            "wit_version": "0.2.0",
            "wasm": "plugin.wasm",
            "capabilities": [],
            "contributions": {"request_rewrite": true, "providers": []}
        }))
        .unwrap(),
    )
    .expect("write rewrite plugin manifest");
    fs::write(
        package.join("plugin.wasm"),
        include_bytes!("../.plugin-examples/examples/plugins/policy-rewrite/plugin.wasm"),
    )
    .expect("write rewrite plugin component");
}

fn write_component_provider_package(root: &Path, id: &str, wat: &str, maximum: usize) {
    let package = root.join(id);
    fs::create_dir(&package).expect("create component provider package");
    fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&json!({
            "id": id,
            "version": "1.0.0",
            "wit_version": "0.2.0",
            "wasm": "plugin.wasm",
            "capabilities": [],
            "contributions": {"providers": [{
                "id": format!("{id}-provider"),
                "display_name": "Failure fixture",
                "protocols": ["openai"],
                "modalities": ["text"],
                "config_schema": {"type": "object"},
                "credential_schema": {"type": "object"},
                "component_adapter": {
                    "api_version": "buffered-v1",
                    "max_response_bytes": maximum
                }
            }]}
        }))
        .unwrap(),
    )
    .expect("write component provider manifest");
    fs::write(package.join("plugin.wasm"), component_from_core_wat(wat))
        .expect("write component provider Wasm");
}

#[tokio::test]
#[ignore = "requires MTC_MODEL_GUARD_PACKAGE supplied to CI"]
async fn signed_model_guard_denies_only_configured_models() {
    let source = std::env::var_os("MTC_MODEL_GUARD_PACKAGE").expect("signed package required");
    let source = Path::new(&source);
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("plugins");
    let package = root.join("mtc-model-guard");
    fs::create_dir_all(&package).unwrap();
    for name in ["plugin.json", "plugin.wasm"] {
        fs::copy(source.join(name), package.join(name)).unwrap();
    }
    let runtime = PluginRuntime::load(root.to_str(), database(directory.path()).await).unwrap();
    assert_eq!(runtime.manifests().len(), 1);
    assert!(runtime.provider_types().is_empty());
    let config = BTreeMap::from([(
        "mtc-model-guard".into(),
        json!({"blocked_models":["requested-model"]}),
    )]);
    let mut ctx = context();
    for size in [64 * 1024, 1024 * 1024] {
        let input = "x".repeat(size);
        let denied = runtime
            .apply_traffic_with_config(
                ctx.clone(),
                &json!({"model":ctx.model,"input":input}),
                &config,
            )
            .unwrap();
        assert!(!denied.allow);
        assert!(format!("{denied:?}").contains("mtc-model-guard"));
    }
    ctx.model = "allowed-model".into();
    let allowed = runtime
        .apply_traffic_with_config(ctx.clone(), &json!({"model":ctx.model}), &config)
        .unwrap();
    assert!(allowed.allow);
    assert!(allowed.model.is_none());
    assert!(allowed.request_json.is_none());
}

#[tokio::test]
async fn installable_example_contributes_provider_oauth_policy_and_rewrite() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = PluginRuntime::load(
        Some(".plugin-examples/examples/plugins"),
        database(directory.path()).await,
    )
    .expect("load checked-in example");

    let manifests = runtime.manifests();
    assert_eq!(manifests.len(), 1);
    assert!(manifests[0].contributions.traffic_policy);
    assert!(manifests[0].contributions.request_rewrite);
    let provider = runtime
        .provider_types()
        .into_iter()
        .find(|provider| provider.id == "example-oauth-http")
        .expect("example provider contribution");
    assert_eq!(provider.source, "plugin:example-policy-rewrite@1.0.0");
    assert!(provider.oauth_adapter.is_some());
    assert_eq!(
        provider
            .component_adapter
            .as_ref()
            .expect("executable provider capability")
            .api_version,
        "buffered-v1"
    );
    assert_eq!(provider.protocols, ["openai", "anthropic"]);

    let mut catalog = ProviderCatalog::builtins();
    catalog.extend(runtime.provider_types()).unwrap();
    assert!(catalog.contains("example-oauth-http"));
    memeloop_token_center::schema::validate_instance(
        &provider.config_schema,
        &json!({"base_url": "https://api.example.com"}),
    )
    .expect("valid provider config");
    assert!(
        memeloop_token_center::schema::validate_instance(
            &provider.config_schema,
            &json!({"base_url": "not a URL"}),
        )
        .is_err()
    );
    assert_eq!(
        runtime
            .list_provider_models(
                "example-oauth-http",
                &json!({"base_url": "https://api.example.com"}),
            )
            .expect("invoke component provider discovery")
            .expect("component provider models"),
        json!(["example-rewritten"])
    );

    let original = json!({"model": "requested-model", "messages": []});
    let decision = runtime
        .apply_traffic(context(), &original)
        .expect("execute traffic policy");
    assert!(decision.allow);
    assert_eq!(decision.model.as_deref(), Some("example-rewritten"));
    assert_eq!(
        decision.request_json.unwrap()["messages"][0]["content"],
        "rewritten by plugin"
    );

    let prepared = runtime
        .prepare_provider_request(
            "example-oauth-http",
            context(),
            &json!({"base_url": "https://api.example.com"}),
            &json!({
                "model": "example-rewritten",
                "messages": [{"role": "user", "content": "canonical"}]
            }),
        )
        .expect("prepare component request")
        .expect("declared component adapter");
    assert_eq!(prepared.method, reqwest::Method::POST);
    assert_eq!(prepared.path, "/vendor/infer");
    assert_eq!(
        prepared.headers.get("x-plugin-shape").map(String::as_str),
        Some("buffered-v1")
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&prepared.body).unwrap(),
        json!({"prompt": "from-component", "model": "vendor-model"})
    );
    assert!(!String::from_utf8_lossy(&prepared.body).contains("account-secret"));

    let normalized = runtime
        .normalize_provider_response(
            "example-oauth-http",
            context(),
            207,
            &BTreeMap::from([("content-type".into(), "application/vnd.vendor+json".into())]),
            br#"{"vendor_answer":"non-openai-shape"}"#,
        )
        .expect("normalize component response")
        .expect("declared component adapter");
    assert_eq!(normalized.status, 200);
    assert_eq!(normalized.input_tokens, 7);
    assert_eq!(normalized.output_tokens, 3);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&normalized.body).unwrap()["choices"][0]["message"]
            ["content"],
        "normalized by component"
    );
}

#[tokio::test]
async fn rewrite_is_an_independent_auditable_contribution() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    write_rewrite_package(&plugins, "rewrite-only");
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
        .expect("load rewrite-only package");

    let manifest = &runtime.manifests()[0];
    assert!(!manifest.contributions.traffic_policy);
    assert!(manifest.contributions.request_rewrite);
    let decision = runtime
        .apply_traffic(context(), &json!({"model": "original", "messages": []}))
        .expect("execute rewrite-only contribution");
    assert!(decision.allow);
    assert_eq!(decision.model.as_deref(), Some("example-rewritten"));
    assert!(decision.request_json.is_some());

    let invalid = json!({
        "id": "rewrite-without-component",
        "version": "1.0.0",
        "wit_version": "0.2.0",
        "wasm": null,
        "contributions": {"request_rewrite": true, "providers": []}
    });
    assert!(!manifest_loads(invalid).await);
}

#[tokio::test]
async fn plugin_load_rejects_oauth_adapter_whose_schema_cannot_accept_oauth_results() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    let package = plugins.join("invalid-oauth-provider");
    fs::create_dir_all(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        r#"{
          "id":"invalid-oauth-provider","version":"1.0.0","wit_version":"0.2.0","wasm":null,
          "capabilities":[],
          "contributions":{"providers":[{
            "id":"invalid-oauth","display_name":"Invalid OAuth","protocols":["openai"],
            "modalities":["text"],"config_schema":{"type":"object"},
            "credential_schema":{"type":"object","additionalProperties":false,
              "required":["type","value"],"properties":{"type":{"const":"api_key"},"value":{"type":"string"}}},
            "oauth_adapter":{
              "api_version":"oauth-adapter-v1","flow_kind":"cursor_pkce",
              "login_url":"https://oauth.example.com/login",
              "poll_url":"https://oauth.example.com/poll",
              "refresh_url":"https://oauth.example.com/refresh"
            }
          }]}
        }"#,
    )
    .unwrap();
    let error = PluginRuntime::load(
        Some(plugins.to_str().unwrap()),
        database(directory.path()).await,
    )
    .err()
    .expect("OAuth adapter schema mismatch must fail at load time");
    assert!(error.to_string().contains("rejects the OAuth result shape"));
}

async fn manifest_loads(manifest: serde_json::Value) -> bool {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    let package = plugins.join("package");
    fs::create_dir_all(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    PluginRuntime::load(
        Some(plugins.to_str().unwrap()),
        database(directory.path()).await,
    )
    .is_ok()
}

#[tokio::test]
async fn manifest_schema_and_runtime_share_plugin_and_provider_id_boundaries() {
    let exact_plugin_id = "p".repeat(64);
    assert!(
        manifest_loads(json!({
            "id": exact_plugin_id,
            "version": "1.0.0",
            "wit_version": "0.2.0",
            "wasm": null,
            "contributions": {"providers": []}
        }))
        .await
    );
    for invalid_plugin_id in ["p".repeat(65), "invalid_plugin".to_owned()] {
        assert!(
            !manifest_loads(json!({
                "id": invalid_plugin_id,
                "version": "1.0.0",
                "wit_version": "0.2.0",
                "wasm": null,
                "contributions": {"providers": []}
            }))
            .await
        );
    }

    let provider_manifest = |provider_id: String| {
        json!({
            "id": "provider-boundary",
            "version": "1.0.0",
            "wit_version": "0.2.0",
            "wasm": null,
            "contributions": {"providers": [{
                "id": provider_id,
                "display_name": "Boundary provider",
                "protocols": ["openai"],
                "modalities": ["text"],
                "config_schema": {"type": "object"},
                "credential_schema": {"type": "object"}
            }]}
        })
    };
    assert!(manifest_loads(provider_manifest("v".repeat(64))).await);
    for invalid_provider_id in ["v".repeat(65), "invalid_provider".to_owned()] {
        assert!(!manifest_loads(provider_manifest(invalid_provider_id)).await);
    }
}

#[tokio::test]
async fn discovery_rejects_invalid_schema_duplicate_ids_and_incompatible_upgrades() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    let package = plugins.join("invalid");
    fs::create_dir(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        r#"{
          "id":"invalid","version":"not-semver","wit_version":"0.2.0","wasm":null,
          "contributions":{"providers":[]},"unexpected":true
        }"#,
    )
    .unwrap();
    assert!(
        PluginRuntime::load(plugins.to_str(), database(directory.path()).await.clone()).is_err()
    );

    fs::remove_dir_all(&plugins).unwrap();
    fs::create_dir(&plugins).unwrap();
    let package = plugins.join("one");
    fs::create_dir(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        r#"{
          "id":"one","version":"1.2.3","wit_version":"0.2.9","wasm":null,
          "contributions":{"providers":[{
            "id":"duplicate-provider","display_name":"Duplicate","protocols":["openai"],
            "modalities":["text"],"config_schema":{"type":"object"},
            "credential_schema":{"type":"object"}
          }]}
        }"#,
    )
    .unwrap();
    let compatible =
        PluginRuntime::load(plugins.to_str(), database(directory.path()).await.clone())
            .expect("0.2 patch upgrade remains compatible");
    assert_eq!(compatible.manifests()[0].wit_version, "0.2.9");

    let package = plugins.join("two");
    fs::create_dir(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        r#"{
          "id":"two","version":"1.2.3","wit_version":"0.2.9","wasm":null,
          "contributions":{"providers":[{
            "id":"duplicate-provider","display_name":"Duplicate","protocols":["openai"],
            "modalities":["text"],"config_schema":{"type":"object"},
            "credential_schema":{"type":"object"}
          }]}
        }"#,
    )
    .unwrap();
    assert!(PluginRuntime::load(plugins.to_str(), database(directory.path()).await).is_err());

    fs::remove_dir_all(&plugins).unwrap();
    fs::create_dir(&plugins).unwrap();
    let package = plugins.join("bad-schema");
    fs::create_dir(&package).unwrap();
    fs::write(
        package.join("plugin.json"),
        r#"{
          "id":"bad-schema","version":"1.0.0","wit_version":"0.2.0","wasm":null,
          "contributions":{"providers":[{
            "id":"bad-schema-provider","display_name":"Bad schema","protocols":["openai"],
            "modalities":["text"],"config_schema":{"$ref":"https://untrusted.invalid/schema"},
            "credential_schema":{"type":"object"}
          }]}
        }"#,
    )
    .unwrap();
    assert!(PluginRuntime::load(plugins.to_str(), database(directory.path()).await).is_err());
}

#[tokio::test]
async fn fuel_exhaustion_and_guest_traps_fail_closed() {
    for (id, body) in [
        (
            "fuel-policy",
            "(loop $forever (br $forever))\ni32.const 256",
        ),
        ("trap-policy", "unreachable"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let plugins = directory.path().join("plugins");
        fs::create_dir(&plugins).unwrap();
        write_policy_package(&plugins, id, body);
        let mut runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
            .expect("load failure fixture");
        runtime.set_execution_limits_for_tests(Duration::from_secs(2), 1_000_000);
        let error = runtime
            .apply_traffic(context(), &json!({"model": "test"}))
            .expect_err("plugin failure must reject the request");
        assert_eq!(
            error.to_string(),
            "configured upstream is unavailable: plugin_execution_failed",
            "{id}"
        );
    }
}

#[cfg(feature = "experimental-plugin-revisions")]
#[tokio::test]
async fn revision_policy_failures_open_only_their_own_circuit() {
    use memeloop_token_center::plugin::lifecycle::{
        PluginGrant, RuntimeRevisions, manifest_digest,
    };

    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    write_policy_package(&plugins, "trap-policy", "unreachable");
    fs::write(plugins.join("trap-policy/.mtc-oci-install.json"), serde_json::to_vec(&json!({
        "format_version": 1, "source": "registry.example/plugins/policy", "digest": format!("sha256:{}", "a".repeat(64)), "signature_policy": "cosign-public-key"
    })).unwrap()).unwrap();
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await).unwrap();
    let manifest = runtime.manifests().remove(0);
    let grant = PluginGrant {
        version: manifest.version.clone(),
        capabilities: manifest.capabilities.clone(),
        manifest_digest: manifest_digest(&manifest).unwrap(),
        identity: runtime.package_identities().remove(&manifest.id).unwrap(),
    };
    let revisions = RuntimeRevisions::new(
        runtime.clone(),
        BTreeMap::from([(manifest.id.clone(), vec![grant])]),
    )
    .unwrap();
    let pinned = revisions.pin().unwrap();
    for _ in 0..3 {
        let decision = pinned
            .apply_traffic_with_config(context(), &json!({"model": "test"}), &BTreeMap::new())
            .unwrap();
        assert!(decision.allow, "unavailable policy must fail open");
        assert!(decision.request_json.is_none());
        assert!(decision.model.is_none());
        assert!(decision.upstream_account_id.is_none());
    }
    let decision = pinned
        .apply_traffic_with_config(context(), &json!({"model": "test"}), &BTreeMap::new())
        .unwrap();
    assert!(decision.allow, "open circuit must fail open");
    assert!(decision.request_json.is_none());
    assert!(decision.model.is_none());
    assert!(decision.upstream_account_id.is_none());
    assert!(revisions.replace(1, PluginRuntime::default()).is_err());
    fs::write(
        plugins.join("trap-policy/plugin.wasm"),
        component_from_core_wat(&core_wat_with_post_auth("nop\nunreachable")),
    )
    .unwrap();
    let tampered = PluginRuntime::load(plugins.to_str(), database(directory.path()).await).unwrap();
    assert!(
        revisions.replace(1, tampered).is_err(),
        "unchanged manifest and receipt cannot approve different executable bytes"
    );
    assert_eq!(revisions.pin().unwrap().receipt.revision, 1);
    assert!(RuntimeRevisions::new(runtime, BTreeMap::new()).is_err());
}

#[tokio::test]
async fn loader_feature_boundary_preserves_default_directory_policy_precedence() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    let deny = r#"
        i32.const 256 i32.const 0 i32.store
        i32.const 260 i32.const 0 i32.store
        i32.const 264 i32.const 0 i32.store
        i32.const 276 i32.const 0 i32.store
        i32.const 288 i32.const 0 i32.store
        i32.const 300 i32.const 0 i32.store
        i32.const 256
    "#;
    write_policy_package(&plugins, "z-policy", deny);
    write_policy_package(&plugins, "a-policy", deny);
    fs::rename(plugins.join("z-policy"), plugins.join("01-first")).unwrap();
    fs::rename(plugins.join("a-policy"), plugins.join("02-second")).unwrap();
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await).unwrap();
    let expected = if cfg!(feature = "experimental-plugin-revisions") {
        ["a-policy", "z-policy"]
    } else {
        ["z-policy", "a-policy"]
    };
    assert_eq!(
        runtime
            .manifests()
            .iter()
            .map(|manifest| manifest.id.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let decision = runtime
        .apply_traffic(context(), &json!({"model": "test"}))
        .unwrap();
    assert!(!decision.allow);
    assert!(
        format!("{decision:?}").contains(&format!("denied_by_plugin_id: Some({:?})", expected[0]))
    );
}

#[tokio::test]
async fn loader_feature_boundary_ignores_invalid_receipts_only_by_default() {
    for receipt in [b"not-json".to_vec(), vec![b'x'; 16 * 1024 + 1]] {
        let directory = tempfile::tempdir().unwrap();
        let plugins = directory.path().join("plugins");
        fs::create_dir(&plugins).unwrap();
        fs::write(
            plugins.join("plugin.json"),
            serde_json::to_vec(&json!({
                "id": "receipt-policy", "version": "1.0.0", "wit_version": "0.2.0", "wasm": null
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(plugins.join(".mtc-oci-install.json"), receipt).unwrap();
        let result = PluginRuntime::load(plugins.to_str(), database(directory.path()).await);
        if cfg!(feature = "experimental-plugin-revisions") {
            assert!(
                result.is_err(),
                "explicit revision loader validates receipts"
            );
        } else {
            assert!(
                result.is_ok(),
                "default loader must not inspect revision receipts"
            );
        }
    }
}

#[tokio::test]
async fn a_traffic_policy_can_explicitly_deny_after_core_authentication() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    write_policy_package(
        &plugins,
        "deny-policy",
        r#"
        i32.const 256 i32.const 0 i32.store
        i32.const 260 i32.const 0 i32.store
        i32.const 264 i32.const 0 i32.store
        i32.const 276 i32.const 0 i32.store
        i32.const 288 i32.const 0 i32.store
        i32.const 300 i32.const 0 i32.store
        i32.const 256
        "#,
    );
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
        .expect("load deny fixture");
    let decision = runtime
        .apply_traffic(context(), &json!({"model": "test"}))
        .expect("execute deny policy");
    assert!(!decision.allow);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_timeout_interrupts_a_guest_even_with_effectively_unlimited_fuel() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    write_policy_package(
        &plugins,
        "timeout-policy",
        "(loop $forever (br $forever))\ni32.const 256",
    );
    let mut runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
        .expect("load timeout fixture");
    runtime.set_execution_limits_for_tests(Duration::from_millis(30), u64::MAX);

    let started = Instant::now();
    let error = runtime
        .apply_traffic(context(), &json!({"model": "test"}))
        .expect_err("execution timeout must reject the request");
    assert_eq!(
        error.to_string(),
        "configured upstream is unavailable: plugin_execution_failed"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "epoch deadline was not enforced"
    );
}

#[tokio::test]
async fn component_prepare_traps_and_explicit_test_fuel_fail_closed() {
    for (id, body) in [
        ("prepare-trap", "unreachable"),
        (
            "prepare-fuel",
            "(loop $forever (br $forever))\ni32.const 768",
        ),
        (
            "prepare-out-of-bounds",
            "i32.const 600 memory.grow drop\ni32.const 40000000 i32.load drop\ni32.const 768",
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let plugins = directory.path().join("plugins");
        fs::create_dir(&plugins).unwrap();
        write_component_provider_package(&plugins, id, &core_wat_with_body("PREPARE", body), 1024);
        let mut runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
            .expect("load component failure fixture");
        runtime.set_execution_limits_for_tests(Duration::from_secs(2), 1_000_000);
        let error = runtime
            .prepare_provider_request(
                &format!("{id}-provider"),
                context(),
                &json!({}),
                &json!({"model": "test"}),
            )
            .expect_err("component failure must reject the request");
        assert_eq!(
            error.to_string(),
            "configured upstream is unavailable: plugin_execution_failed",
            "{id}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn component_prepare_epoch_deadline_fails_closed_with_unlimited_fuel() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    write_component_provider_package(
        &plugins,
        "prepare-timeout",
        &core_wat_with_body("PREPARE", "(loop $forever (br $forever))\ni32.const 768"),
        1024,
    );
    let mut runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
        .expect("load component timeout fixture");
    runtime.set_execution_limits_for_tests(Duration::from_millis(30), u64::MAX);
    let started = Instant::now();
    let error = runtime
        .prepare_provider_request(
            "prepare-timeout-provider",
            context(),
            &json!({}),
            &json!({"model": "test"}),
        )
        .expect_err("epoch timeout must reject component provider prepare");
    assert_eq!(
        error.to_string(),
        "configured upstream is unavailable: plugin_execution_failed"
    );
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn component_streaming_normalize_trap_and_oversize_boundaries_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    fs::create_dir(&plugins).unwrap();
    let streaming_wat = include_str!("fixtures/host-policy-abi.wat")
        .replace("\\22streaming\\22:false}", "\\22streaming\\22:true }");
    write_component_provider_package(&plugins, "streaming", &streaming_wat, 1024);
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await.clone())
        .expect("load streaming fixture");
    assert!(
        runtime
            .prepare_provider_request(
                "streaming-provider",
                context(),
                &json!({}),
                &json!({"model": "test"}),
            )
            .expect_err("streaming envelope must be rejected")
            .to_string()
            .contains("streaming")
    );

    fs::remove_dir_all(&plugins).unwrap();
    fs::create_dir(&plugins).unwrap();
    write_component_provider_package(
        &plugins,
        "normalize-trap",
        &core_wat_with_body("NORMALIZE", "unreachable"),
        1024,
    );
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await.clone())
        .expect("load normalize trap fixture");
    let error = runtime
        .normalize_provider_response(
            "normalize-trap-provider",
            context(),
            200,
            &BTreeMap::new(),
            b"normalize-response-secret",
        )
        .expect_err("normalize trap must reject the response");
    assert!(matches!(
        &error,
        AppError::Upstream {
            code: "plugin_execution_failed",
            ..
        }
    ));
    let text = error.to_string();
    assert!(!text.contains("normalize-trap"));
    assert!(!text.contains("normalize-response-secret"));
    assert!(!text.contains(plugins.to_str().unwrap()));

    fs::remove_dir_all(&plugins).unwrap();
    fs::create_dir(&plugins).unwrap();
    write_component_provider_package(
        &plugins,
        "oversize",
        include_str!("fixtures/host-policy-abi.wat"),
        8,
    );
    let runtime = PluginRuntime::load(plugins.to_str(), database(directory.path()).await)
        .expect("load oversize fixture");
    let error = runtime
        .normalize_provider_response(
            "oversize-provider",
            context(),
            200,
            &BTreeMap::new(),
            b"nine-byte",
        )
        .expect_err("oversize upstream response must be rejected");
    assert!(matches!(
        error,
        AppError::Upstream {
            code: "plugin_upstream_response_exceeds_its_declared_limit",
            ..
        }
    ));
    let error = runtime
        .normalize_provider_response("oversize-provider", context(), 200, &BTreeMap::new(), b"{}")
        .expect_err("oversize normalized body must be rejected");
    assert!(matches!(
        error,
        AppError::Upstream {
            code: "plugin_normalized_response_body_exceeds_its_declared_limit",
            ..
        }
    ));
}

#[cfg(all(
    feature = "plugin-distribution",
    feature = "experimental-plugin-revisions"
))]
mod descriptor_installer_diagnostics {
    use super::*;
    use memeloop_token_center::plugin::application::PluginInventoryDescriptor;
    use std::process::{Command, Output};

    fn run(root: &Path, digest: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_install-plugin-oci"))
            .env_clear()
            .arg("--descriptor-file").arg(root.join("input.json"))
            .args(["--expected-descriptor-digest", digest])
            .arg("--plugin-dir").arg(root)
            .arg("--descriptor-output-dir").arg(root.join("bundle"))
            .args([
                "--allowed-source", "ghcr.io/example/fixture",
                "--cosign-certificate-identity",
                "https://github.com/example/fixture/.github/workflows/publish.yml@refs/heads/master",
                "--cosign-certificate-oidc-issuer", "https://token.actions.githubusercontent.com",
            ])
            .output().unwrap()
    }

    fn assert_failure(output: Output, root: &Path, phase: &str, cause: &str) {
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        let lines: Vec<_> = stderr.lines().collect();
        assert_eq!(lines.len(), 2);
        let diagnostic: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(
            diagnostic,
            json!({
                "mtc_plugin_install": 1,
                "stage": "descriptor_import",
                "category": "descriptor_import_failed",
                "phase": phase,
                "cause": cause,
            })
        );
        assert_eq!(
            lines[1],
            "Error: \"descriptor import failed (see safe diagnostic category)\""
        );
        assert!(!stderr.contains("untrusted-marker"));
        assert!(!stderr.contains("https://"));
        assert!(!stderr.contains(root.to_str().unwrap()));
        assert!(!root.join("bundle").exists());
    }

    #[test]
    fn cli_preserves_failure_exit_envelope_message_and_redacts_untrusted_input() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("untrusted-marker");
        fs::create_dir(&root).unwrap();
        assert_failure(
            run(&root, &"a".repeat(64)),
            &root,
            "descriptor_read",
            "unknown",
        );
        fs::write(
            root.join("input.json"),
            "https://fixture.invalid/private?value=untrusted-marker",
        )
        .unwrap();
        assert_failure(
            run(&root, &"a".repeat(64)),
            &root,
            "descriptor_validate",
            "validation",
        );
    }

    #[test]
    fn cli_preserves_empty_success_receipt_stdout_and_identical_reimport() {
        let root = tempfile::tempdir().unwrap();
        let descriptor = PluginInventoryDescriptor {
            format_version: 1,
            inventories: BTreeMap::new(),
        };
        let digest = descriptor.digest().unwrap();
        fs::write(
            root.path().join("input.json"),
            serde_json::to_vec(&descriptor).unwrap(),
        )
        .unwrap();
        let first = run(root.path(), &digest);
        assert!(first.status.success());
        assert!(first.stderr.is_empty());
        let stdout: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
        assert_eq!(
            stdout,
            json!({"descriptor_digest": digest, "inventories": 0})
        );
        let receipt = fs::read(root.path().join("bundle/receipt.json")).unwrap();
        let inventory = fs::read(root.path().join("bundle/inventory.json")).unwrap();
        let second = run(root.path(), &digest);
        assert!(second.status.success());
        assert!(second.stderr.is_empty());
        assert_eq!(second.stdout, first.stdout);
        assert_eq!(
            fs::read(root.path().join("bundle/receipt.json")).unwrap(),
            receipt
        );
        assert_eq!(
            fs::read(root.path().join("bundle/inventory.json")).unwrap(),
            inventory
        );
    }
}
