use super::*;
use std::{path::PathBuf, sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

use crate::plugin::application::{PublishApplicationPlugin, RegisterEmptyInventory, installation};
use crate::{
    AppState,
    config::{Config, RuntimeRole},
};

async fn fixture() -> (tempfile::TempDir, AppState) {
    let directory = tempfile::tempdir().unwrap();
    let inventory = directory.path().join("inventory.json");
    std::fs::write(&inventory, b"{}").unwrap();
    let mut config = Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("export.db").display()
    ));
    config.plugin_inventory_file = Some(inventory.to_str().unwrap().into());
    let state = AppState::initialize(config).await.unwrap();
    (directory, state)
}

async fn call(state: &AppState, token: &str, body: Value) -> (StatusCode, Value) {
    let response = crate::api::router_for_role(state.clone(), RuntimeRole::Control)
        .oneshot(
            Request::post("/internal/v1/plugin-runtime/descriptor")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    if status.is_success() {
        assert_eq!(response.headers()["cache-control"], "private, no-store");
    }
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn export(state: &AppState, inventory_id: Option<&str>, expected_revision: i64) -> Value {
    let (status, value) = call(
        state,
        &state.config.service_token,
        json!({
            "inventory_id": inventory_id, "expected_revision": expected_revision
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let bytes = serde_json::to_vec(&value["descriptor"]).unwrap();
    PluginInventoryDescriptor::parse_expected(&bytes, value["descriptor_digest"].as_str().unwrap())
        .unwrap();
    value
}

async fn register_empty(state: &AppState, inventory_id: &str) {
    state
        .application_plugins
        .as_ref()
        .unwrap()
        .register_empty(
            RegisterEmptyInventory {
                inventory_id: inventory_id.into(),
            },
            &format!("register-{inventory_id}"),
            "bootstrap",
        )
        .await
        .unwrap();
}

async fn publish(state: &AppState, inventory_id: &str, expected_revision: i64) {
    state
        .application_plugins
        .as_ref()
        .unwrap()
        .publish(
            PublishApplicationPlugin {
                inventory_id: inventory_id.into(),
                expected_revision,
            },
            &format!("publish-{expected_revision}"),
        )
        .await
        .unwrap();
}

async fn register_nonempty(state: &AppState, directory: &Path) -> PathBuf {
    let root = directory.join("source-release");
    let package = root.join("export-fixture");
    std::fs::create_dir_all(&package).unwrap();
    let mut manifest: Value = serde_json::from_str(include_str!(
        "../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.json"
    ))
    .unwrap();
    manifest["id"] = json!("export-fixture");
    std::fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let mut module = wat::parse_str(include_str!(
        "../../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.wat"
    ))
    .unwrap();
    let mut resolve = Resolve::default();
    let (package_id, _) = resolve.push_path("wit/token-center.wit").unwrap();
    let world = resolve.select_world(&[package_id], Some("plugin")).unwrap();
    embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8).unwrap();
    let component = ComponentEncoder::default()
        .module(&module)
        .unwrap()
        .validate(true)
        .encode()
        .unwrap();
    std::fs::write(package.join("plugin.wasm"), component).unwrap();
    std::fs::write(
        package.join(".mtc-oci-install.json"),
        serde_json::to_vec(&json!({
            "format_version":1, "source":"ghcr.io/example/export-fixture",
            "digest":format!("sha256:{}", "a".repeat(64)), "signature_policy":"cosign-public-key"
        }))
        .unwrap(),
    )
    .unwrap();
    let runtime = PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
    let manifest = runtime.manifests().into_iter().next().unwrap();
    let identity = runtime.package_identities()["export-fixture"].clone();
    let entry = PreinstalledInventory {
        root,
        grants: BTreeMap::from([(
            "export-fixture".into(),
            vec![lifecycle::PluginGrant {
                version: manifest.version.clone(),
                capabilities: manifest.capabilities.clone(),
                manifest_digest: lifecycle::manifest_digest(&manifest).unwrap(),
                identity,
            }],
        )]),
    };
    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "release",
        &entry,
    )
    .await
    .unwrap();
    state
        .application_plugins
        .as_ref()
        .unwrap()
        .stage("release")
        .await
        .unwrap();
    package
}

async fn register_single_package(state: &AppState, directory: &Path) -> PreinstalledInventory {
    let package = register_nonempty(state, directory).await;
    let authority = state.application_plugins.as_ref().unwrap();
    let mut entry = authority.inventory.read().await["release"].clone();
    entry.root = package;
    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "single",
        &entry,
    )
    .await
    .unwrap();
    authority.stage("single").await.unwrap();
    entry
}

fn compilation_stats(
    compilation: &Option<ExportCompilation>,
) -> crate::plugin::DescriptorCompilationStats {
    compilation
        .as_ref()
        .unwrap()
        .compiler
        .as_ref()
        .unwrap()
        .stats
}

#[tokio::test]
async fn descriptor_export_missing_slot_or_budget_preserves_verified_output() {
    let (directory, state) = fixture().await;
    let source = register_single_package(&state, directory.path()).await;
    let authority = state.application_plugins.as_ref().unwrap();
    let slots = Arc::new(Semaphore::new(1));
    let budget = Arc::new(Semaphore::new(0));
    let reserved = ExportCompilation::try_reserve(&slots, &budget).unwrap();

    let fallback = ExportCompilation::try_reserve(&slots, &budget);
    assert!(fallback.is_none());
    let (standalone, fallback) = authority
        .load_export_inventory(&source, fallback)
        .await
        .unwrap();
    assert!(fallback.is_none());
    let expected = (
        standalone.package_identities(),
        contract_digest(&standalone).unwrap(),
    );
    drop(standalone);

    let mut context = Some(reserved);
    for compiled in 1..=2 {
        let (runtime, next) = authority
            .load_export_inventory(&source, context)
            .await
            .unwrap();
        assert_eq!(
            (
                runtime.package_identities(),
                contract_digest(&runtime).unwrap()
            ),
            expected
        );
        assert_eq!(compilation_stats(&next).compiled, compiled);
        assert_eq!(compilation_stats(&next).reused, 0);
        context = next;
    }
    drop(context);
    assert!(ExportCompilation::try_reserve(&slots, &budget).is_some());
}

#[tokio::test]
async fn cancelled_descriptor_export_holds_reuse_slot_until_blocking_load_exits() {
    let (_directory, state) = fixture().await;
    register_empty(&state, "empty").await;
    let authority = state.application_plugins.as_ref().unwrap().clone();
    let source = authority.read_export_inventory().await.unwrap()["empty"].clone();
    let slots = Arc::new(Semaphore::new(1));
    let budget = Arc::new(Semaphore::new(0));
    let context = ExportCompilation::try_reserve(&slots, &budget);
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    *authority.compile_gate.lock().unwrap() = Some((entered, released));
    let exporting =
        tokio::spawn(async move { authority.load_export_inventory(&source, context).await });
    tokio::time::timeout(Duration::from_secs(10), entering)
        .await
        .unwrap()
        .unwrap();
    exporting.abort();
    assert!(exporting.await.err().unwrap().is_cancelled());
    assert!(ExportCompilation::try_reserve(&slots, &budget).is_none());

    release.send(()).unwrap();
    let _recovered = tokio::time::timeout(Duration::from_secs(10), slots.acquire())
        .await
        .expect("the detached worker must release its context when it finishes")
        .unwrap();
}

#[cfg(target_os = "linux")]
fn install_directory_swap(trigger: &Path, victim: &Path, replacement: &Path) {
    let trigger = std::fs::canonicalize(trigger).unwrap();
    let victim = victim.to_owned();
    let replacement = replacement.to_owned();
    crate::plugin::descriptor_assets::test_hooks::on_path_checkpoint(trigger, move || {
        std::fs::rename(&victim, replacement.with_extension("prior")).unwrap();
        std::fs::rename(&replacement, &victim).unwrap();
    });
}

#[cfg(target_os = "linux")]
fn copy_export_package(source: &Path, destination: &Path) {
    std::fs::create_dir(destination).unwrap();
    for name in ["plugin.json", "plugin.wasm", ".mtc-oci-install.json"] {
        std::fs::copy(source.join(name), destination.join(name)).unwrap();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn descriptor_export_rejects_directory_replaced_after_pinning() {
    let (directory, state) = fixture().await;
    let package = register_nonempty(&state, directory.path()).await;
    let replacement = directory.path().join("replacement");
    copy_export_package(&package, &replacement);
    install_directory_swap(&package, &package, &replacement);
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // The replacement contains identical bytes and passes when observed as a fresh generation.
    export(&state, Some("release"), 0).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn descriptor_export_rechecks_earlier_directory_after_loading_later_inventory() {
    let (directory, state) = fixture().await;
    let package = register_nonempty(&state, directory.path()).await;
    let authority = state.application_plugins.as_ref().unwrap();
    let later = directory.path().join("later");
    let replacement = directory.path().join("replacement");
    copy_export_package(&package, &later);
    copy_export_package(&package, &replacement);
    let mut entry = authority.read_export_inventory().await.unwrap()["release"].clone();
    entry.root = later.clone();
    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "zz-later",
        &entry,
    )
    .await
    .unwrap();
    // Replace the earlier inventory root without changing its registered path or bytes.
    let root = package.parent().unwrap();
    let replacement_root = directory.path().join("replacement-root");
    std::fs::create_dir(&replacement_root).unwrap();
    std::fs::rename(
        replacement,
        replacement_root.join(package.file_name().unwrap()),
    )
    .unwrap();
    install_directory_swap(&later, root, &replacement_root);
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    export(&state, Some("release"), 0).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn descriptor_export_enosys_preserves_legacy_validation_and_output() {
    use crate::plugin::descriptor_assets::test_hooks::unsupported_probe;
    use std::os::unix::fs::symlink;

    let (directory, state) = fixture().await;
    let package = register_nonempty(&state, directory.path()).await;
    let authority = state.application_plugins.as_ref().unwrap();
    let source = authority.read_export_inventory().await.unwrap()["release"].clone();
    let secured = export(&state, Some("release"), 0).await;
    unsupported_probe(source.root.clone());
    let legacy = export(&state, Some("release"), 0).await;
    assert_eq!(secured, legacy);

    let wasm = package.join("plugin.wasm");
    let outside = directory.path().join("outside.wasm");
    std::fs::rename(&wasm, &outside).unwrap();
    symlink(&outside, &wasm).unwrap();
    unsupported_probe(source.root.clone());
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn descriptor_export_reuses_only_equal_bytes_and_revalidates_every_grant() {
    let (directory, state) = fixture().await;
    let source = register_single_package(&state, directory.path()).await;
    let authority = state.application_plugins.as_ref().unwrap();

    let duplicate_root = directory.path().join("equal-bytes");
    std::fs::create_dir(&duplicate_root).unwrap();
    for filename in ["plugin.json", "plugin.wasm", ".mtc-oci-install.json"] {
        std::fs::copy(source.root.join(filename), duplicate_root.join(filename)).unwrap();
    }
    let mut duplicate = source.clone();
    duplicate.root = duplicate_root;
    let slots = Arc::new(Semaphore::new(1));
    let budget = Arc::new(Semaphore::new(16 * 1024 * 1024));
    let compilation = ExportCompilation::try_reserve(&slots, &budget);
    let (first, compilation) = authority
        .load_export_inventory(&source, compilation)
        .await
        .unwrap();
    assert_eq!(compilation_stats(&compilation).compiled, 1);
    let first_identities = first.package_identities();
    drop(first);
    let (second, compilation) = authority
        .load_export_inventory(&duplicate, compilation)
        .await
        .unwrap();
    assert_eq!(compilation_stats(&compilation).compiled, 1);
    assert_eq!(compilation_stats(&compilation).reused, 1);
    assert_eq!(first_identities, second.package_identities());
    drop(second);

    // A valid custom section changes the package identity without changing its ABI.
    let wasm = duplicate.root.join("plugin.wasm");
    let mut bytes = std::fs::read(&wasm).unwrap();
    bytes.extend_from_slice(&[0, 2, 1, b'x']);
    std::fs::write(&wasm, bytes).unwrap();
    let updated = PluginRuntime::load(duplicate.root.to_str(), state.db.clone()).unwrap();
    let new_identity = updated
        .package_identities()
        .remove("export-fixture")
        .unwrap();
    let previous_grants = duplicate.grants.clone();
    duplicate.grants.get_mut("export-fixture").unwrap()[0].identity = new_identity.clone();
    let (third, compilation) = authority
        .load_export_inventory(&duplicate, compilation)
        .await
        .unwrap();
    assert_eq!(compilation_stats(&compilation).compiled, 2);
    assert_eq!(compilation_stats(&compilation).reused, 1);
    assert_eq!(third.package_identities()["export-fixture"], new_identity);
    drop((third, updated));

    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "equal-bytes",
        &duplicate,
    )
    .await
    .unwrap();
    let response = export(&state, Some("single"), 0).await;
    assert_eq!(
        response["descriptor"]["inventories"]["equal-bytes"]["packages"]["export-fixture"],
        serde_json::to_value(new_identity).unwrap()
    );

    // These exact bytes are already cached, but the old grant must still fail.
    duplicate.grants = previous_grants;
    assert!(matches!(
        authority
            .load_export_inventory(&duplicate, compilation)
            .await,
        Err(AppError::Forbidden)
    ));
}

#[cfg(feature = "plugin-distribution")]
#[tokio::test]
async fn descriptor_export_single_package_source_matches_strict_container_target() {
    let (directory, state) = fixture().await;
    let source = register_single_package(&state, directory.path()).await;
    assert!(PluginRuntime::load_for_inventory(source.root.to_str().unwrap()).is_err());
    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "unstaged",
        &source,
    )
    .await
    .unwrap();
    let before = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    let response = export(&state, Some("single"), 0).await;
    let descriptor =
        PluginInventoryDescriptor::parse(&serde_json::to_vec(&response["descriptor"]).unwrap())
            .unwrap();
    assert_eq!(
        descriptor
            .inventories
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["release", "single", "unstaged"],
    );
    assert!(!before.candidates.contains_key("unstaged"));
    assert_eq!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap(),
        before
    );
    let entry = &descriptor.inventories["single"];
    assert_eq!(entry.packages.len(), 1);
    assert!(entry.packages.contains_key("export-fixture"));
    assert!(entry.packages["export-fixture"].component_sha256.is_some());
    let package = entry.inventory.root.join("export-fixture");
    std::fs::create_dir_all(&package).unwrap();
    for filename in ["plugin.json", "plugin.wasm", ".mtc-oci-install.json"] {
        std::fs::copy(source.root.join(filename), package.join(filename)).unwrap();
    }
    assert!(!entry.inventory.root.join("plugin.json").exists());
    let target = PluginRuntime::load_for_inventory(entry.inventory.root.to_str().unwrap()).unwrap();
    lifecycle::validate_grants(&target, &entry.inventory.grants).unwrap();
    assert_eq!(target.package_identities(), entry.packages);
    let mut providers = ProviderCatalog::builtins();
    providers.extend(target.provider_types()).unwrap();
    assert_eq!(
        plugin_configuration_schema_digest(&json!({
            "manifests": target.manifests(), "identities": target.package_identities()
        }))
        .unwrap(),
        entry.identity_digest,
    );
    assert_eq!(contract_digest(&target).unwrap(), entry.contract_digest);
    let authority = state.application_plugins.as_ref().unwrap();
    let current = authority.load("single", 1, "initial").await.unwrap();
    assert_eq!(current.receipt.identity_digest, entry.identity_digest);
    assert_eq!(current.receipt.contract_digest, entry.contract_digest);
}

#[tokio::test]
async fn descriptor_export_mixed_source_preserves_authority_and_rejects_authorized_omissions() {
    let (directory, state) = fixture().await;
    let source = register_single_package(&state, directory.path()).await;
    let child = source.root.join("shadow-child");
    std::fs::create_dir(&child).unwrap();
    std::fs::write(
        child.join("plugin.json"),
        serde_json::to_vec(&json!({
            "id":"shadow-child", "version":"1.0.0", "wit_version":"0.2.0",
            "wasm":null, "capabilities":[], "contributions":{}
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        child.join(".mtc-oci-install.json"),
        serde_json::to_vec(&json!({
            "format_version":1, "source":"ghcr.io/example/shadow-child",
            "digest":format!("sha256:{}", "b".repeat(64)), "signature_policy":"cosign-public-key"
        }))
        .unwrap(),
    )
    .unwrap();
    let root_runtime = PluginRuntime::load(source.root.to_str(), state.db.clone()).unwrap();
    let child_runtime = PluginRuntime::load(child.to_str(), state.db.clone()).unwrap();
    assert_eq!(root_runtime.manifests().len(), 1);
    assert_eq!(root_runtime.manifests()[0].id, "export-fixture");
    assert_eq!(child_runtime.manifests()[0].id, "shadow-child");
    lifecycle::validate_grants(&root_runtime, &source.grants).unwrap();
    let response = export(&state, Some("single"), 0).await;
    let descriptor =
        PluginInventoryDescriptor::parse(&serde_json::to_vec(&response["descriptor"]).unwrap())
            .unwrap();
    let entry = &descriptor.inventories["single"];
    assert_eq!(entry.packages, root_runtime.package_identities());
    assert!(!entry.packages.contains_key("shadow-child"));
    let authority = state.application_plugins.as_ref().unwrap();
    let current = authority.load("single", 1, "initial").await.unwrap();
    assert_eq!(current.receipt.identity_digest, entry.identity_digest);
    assert_eq!(current.receipt.contract_digest, entry.contract_digest);
    let before = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    let mut complete_grants = source;
    let manifest = child_runtime.manifests().into_iter().next().unwrap();
    complete_grants.grants.insert(
        "shadow-child".into(),
        vec![lifecycle::PluginGrant {
            version: manifest.version.clone(),
            capabilities: manifest.capabilities.clone(),
            manifest_digest: lifecycle::manifest_digest(&manifest).unwrap(),
            identity: child_runtime.package_identities()["shadow-child"].clone(),
        }],
    );
    installation::append_inventory_file(
        Path::new(state.config.plugin_inventory_file.as_ref().unwrap()),
        "mixed",
        &complete_grants,
    )
    .await
    .unwrap();
    assert!(matches!(
        authority.stage("mixed").await,
        Err(AppError::Forbidden)
    ));
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"inventory_id":"single","expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn descriptor_export_handles_no_head_empty_head_and_zero_installations() {
    let (directory, state) = fixture().await;
    let before = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    let absent = export(&state, None, 0).await;
    assert!(absent["observed_head"].is_null());
    assert_eq!(absent["descriptor"]["inventories"], json!({}));
    assert_eq!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap(),
        before
    );
    register_empty(&state, "empty").await;
    let candidate = export(&state, Some("empty"), 0).await;
    assert!(candidate["observed_head"].is_null());
    let entry = &candidate["descriptor"]["inventories"]["empty"];
    assert_eq!(entry["inventory"]["grants"], json!({}));
    assert_eq!(entry["packages"], json!({}));
    assert_eq!(
        entry["inventory"]["root"],
        json!(directory.path().join("inventory-empty"))
    );
    assert!(!directory.path().join("inventory-empty").exists());
    assert!(state.db.plugin_installations().await.unwrap().is_empty());
    publish(&state, "empty", 0).await;
    let published = export(&state, Some("empty"), 1).await;
    assert_eq!(published["observed_head"]["revision"], 1);
    assert_eq!(
        published["descriptor_digest"],
        candidate["descriptor_digest"]
    );
    assert!(state.db.plugin_installations().await.unwrap().is_empty());
    assert_eq!(state.db.plugin_audit(None).await.unwrap().len(), 2);
}

#[tokio::test]
async fn descriptor_export_nonempty_history_is_stable_and_preserves_host_grants() {
    let (directory, mut state) = fixture().await;
    register_nonempty(&state, directory.path()).await;
    let destination = directory.path().join("trusted-destination");
    let mut config = (*state.config).clone();
    config.plugin_dir = Some(destination.to_str().unwrap().into());
    state.config = Arc::new(config);
    let first = export(&state, Some("release"), 0).await;
    let descriptor =
        PluginInventoryDescriptor::parse(&serde_json::to_vec(&first["descriptor"]).unwrap())
            .unwrap();
    let entry = &descriptor.inventories["release"];
    assert!(entry.packages["export-fixture"].component_sha256.is_some());
    assert_eq!(entry.inventory.root, destination.join("inventory-release"));
    assert_eq!(
        entry.package_references().unwrap()["export-fixture"],
        format!("ghcr.io/example/export-fixture@sha256:{}", "a".repeat(64))
    );
    let authority = state.application_plugins.as_ref().unwrap();
    let host_grants = authority.inventory.read().await["release"].grants.clone();
    assert_eq!(
        serde_json::to_value(&entry.inventory.grants).unwrap(),
        serde_json::to_value(host_grants).unwrap()
    );
    register_empty(&state, "later").await;
    let second = export(&state, Some("later"), 0).await;
    let extended =
        PluginInventoryDescriptor::parse(&serde_json::to_vec(&second["descriptor"]).unwrap())
            .unwrap();
    extended.validate_extension_of(&descriptor).unwrap();
    assert_ne!(first["descriptor_digest"], second["descriptor_digest"]);
    assert!(!destination.exists());
}

#[tokio::test]
async fn descriptor_export_rejects_tampered_provenance_without_changing_warm_forwarding() {
    let (directory, state) = fixture().await;
    let package = register_nonempty(&state, directory.path()).await;
    publish(&state, "release", 0).await;
    export(&state, Some("release"), 1).await;
    let authority = state.application_plugins.as_ref().unwrap();
    let warm = authority.pin().await.unwrap();
    state.refresh_application_plugins().await.unwrap();
    let before = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    let receipt = package.join(".mtc-oci-install.json");
    let original = std::fs::read(&receipt).unwrap();
    std::fs::remove_file(&receipt).unwrap();
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"inventory_id":"release","expected_revision":1}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let mut corrupted: Value = serde_json::from_slice(&original).unwrap();
    corrupted["digest"] = json!(format!("sha256:{}", "b".repeat(64)));
    std::fs::write(&receipt, serde_json::to_vec(&corrupted).unwrap()).unwrap();
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"inventory_id":"release","expected_revision":1}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap(),
        before
    );
    let forwarded = state.clone().pin_application_plugins().await.unwrap();
    assert!(Arc::ptr_eq(
        &warm,
        forwarded.pinned_application_plugins.as_ref().unwrap()
    ));
    std::fs::write(&receipt, original).unwrap();
    let pool = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE application_plugin_candidates SET contract_digest=$1 WHERE inventory_id='release'",
    )
    .bind("f".repeat(64))
    .execute(&pool)
    .await
    .unwrap();
    let (status, _) = call(
        &state,
        &state.config.service_token,
        json!({"inventory_id":"release","expected_revision":1}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    pool.close().await;
}

#[tokio::test]
async fn descriptor_export_reads_all_history_beyond_one_hundred() {
    let (_directory, state) = fixture().await;
    register_empty(&state, "oldest").await;
    register_empty(&state, "newest").await;
    for expected in 0..105 {
        state
            .db
            .publish_application_plugin(
                if expected == 0 { "oldest" } else { "newest" },
                expected,
                if expected == 0 { "initial" } else { "reload" },
                &format!("history-{expected}"),
                &plugin_configuration_schema_digest(&json!(expected)).unwrap(),
                "bootstrap",
            )
            .await
            .unwrap();
    }
    assert_eq!(
        state
            .db
            .application_plugin_history(None)
            .await
            .unwrap()
            .len(),
        100
    );
    let snapshot = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    assert_eq!(snapshot.revisions.len(), 105);
    assert_eq!(snapshot.revisions[0].inventory_id, "oldest");
    assert_eq!(snapshot.head.as_ref().unwrap().revision, 105);
    let response = export(&state, Some("newest"), 105).await;
    assert_eq!(
        response["descriptor"]["inventories"]
            .as_object()
            .unwrap()
            .len(),
        2
    );
    assert!(
        response["descriptor"]["inventories"]
            .get("oldest")
            .is_some()
    );
    assert_eq!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap(),
        snapshot
    );
    let inventory_path = Path::new(state.config.plugin_inventory_file.as_ref().unwrap());
    let mut inventory: BTreeMap<String, PreinstalledInventory> =
        serde_json::from_slice(&std::fs::read(inventory_path).unwrap()).unwrap();
    inventory.remove("oldest");
    std::fs::write(inventory_path, serde_json::to_vec(&inventory).unwrap()).unwrap();
    let restarted = ApplicationPlugins::from_inventory_file(
        state.db.clone(),
        inventory_path.to_owned(),
        &PluginRuntime::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        restarted
            .export_descriptor(
                ExportPluginDescriptor {
                    inventory_id: Some("newest".into()),
                    expected_revision: 105
                },
                inventory_path.parent().unwrap(),
            )
            .await,
        Err(AppError::Forbidden)
    ));
}

#[tokio::test]
async fn descriptor_export_checks_global_write_authority_and_rejects_caller_roots() {
    let (_directory, state) = fixture().await;
    let input = json!({"expected_revision":0});
    assert_eq!(
        call(&state, "invalid", input.clone()).await.0,
        StatusCode::UNAUTHORIZED
    );
    state.db.create_tenant("export-tenant", None).await.unwrap();
    for tenant in [None, Some("export-tenant".to_owned())] {
        let token = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: format!("export-{}", tenant.as_deref().unwrap_or("global")),
                    scopes: if tenant.is_some() {
                        vec!["plugins:write".into()]
                    } else {
                        vec!["plugins:read".into()]
                    },
                    tenant_external_id: tenant,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            call(&state, &token.token, input.clone()).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let token = state
        .db
        .create_service_token(
            crate::db::CreateServiceTokenInput {
                name: "export-authorized".into(),
                scopes: vec!["plugins:write".into()],
                tenant_external_id: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(
        call(&state, &token.token, input.clone()).await.0,
        StatusCode::OK
    );
    for field in [
        "root",
        "destination_root",
        "grants",
        "descriptor",
        "approved",
        "readiness",
    ] {
        let mut input = input.clone();
        input[field] = json!("caller-supplied");
        assert!(
            call(&state, &state.config.service_token, input)
                .await
                .0
                .is_client_error()
        );
    }
    assert_eq!(
        call(
            &state,
            &state.config.service_token,
            json!({"inventory_id":"missing","expected_revision":0})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let (_directory, mut disabled) = fixture().await;
    disabled.application_plugins = None;
    assert_eq!(
        call(
            &disabled,
            &disabled.config.service_token,
            json!({"expected_revision":0})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert!(disabled.pin_application_plugins().await.is_ok());
    assert!(
        state
            .db
            .plugin_descriptor_authority_snapshot()
            .await
            .unwrap()
            .head
            .is_none()
    );
}

async fn head_changes_during_export(state: &AppState, destination: &Path) {
    register_empty(state, "empty").await;
    let authority = state.application_plugins.as_ref().unwrap().clone();
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    *authority.compile_gate.lock().unwrap() = Some((entered, released));
    let destination = destination.to_owned();
    let exporting = tokio::spawn(async move {
        authority
            .export_descriptor(
                ExportPluginDescriptor {
                    inventory_id: Some("empty".into()),
                    expected_revision: 0,
                },
                &destination,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), entering)
        .await
        .unwrap()
        .unwrap();
    let publication = tokio::time::timeout(
        Duration::from_secs(2),
        state.db.publish_application_plugin(
            "empty",
            0,
            "initial",
            "during-export",
            "during-export",
            "bootstrap",
        ),
    )
    .await;
    release.send(()).unwrap();
    publication
        .expect("asset validation must not retain a DB transaction")
        .unwrap();
    assert!(matches!(
        exporting.await.unwrap(),
        Err(AppError::Conflict(_))
    ));
    let (status, _) = call(
        state,
        &state.config.service_token,
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    export(state, Some("empty"), 1).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn descriptor_export_conflicts_when_db_head_changes_during_final_directory_verification() {
    let (directory, state) = fixture().await;
    register_empty(&state, "empty").await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    crate::plugin::descriptor_assets::test_hooks::on_path_checkpoint(
        directory.path().to_owned(),
        move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(10)).unwrap();
        },
    );
    let caller = state.clone();
    let exporting = tokio::spawn(async move {
        call(
            &caller,
            &caller.config.service_token,
            json!({"inventory_id":"empty", "expected_revision":0}),
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(10), entering)
        .await
        .unwrap()
        .unwrap();
    let publication = tokio::time::timeout(
        Duration::from_secs(2),
        state.db.publish_application_plugin(
            "empty",
            0,
            "initial",
            "during-final-directory-check",
            "during-final-directory-check",
            "bootstrap",
        ),
    )
    .await;
    release.send(()).unwrap();
    publication
        .expect("directory verification must not hold the DB writer")
        .unwrap();
    let (status, _) = exporting.await.unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    export(&state, Some("empty"), 1).await;
}

#[tokio::test]
async fn descriptor_export_rechecks_expected_head_without_holding_a_write_lock() {
    let (directory, state) = fixture().await;
    head_changes_during_export(&state, directory.path()).await;
}

#[tokio::test]
async fn descriptor_export_postgres_snapshot_and_concurrent_head_change() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    let schema = format!("descriptor_export_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .unwrap();
    let mut isolated = url::Url::parse(&url).unwrap();
    isolated
        .query_pairs_mut()
        .append_pair("options", &format!("-c search_path={schema}"));
    let directory = tempfile::tempdir().unwrap();
    let inventory = directory.path().join("inventory.json");
    std::fs::write(&inventory, b"{}").unwrap();
    let mut config = Config::for_test(isolated.to_string());
    config.plugin_inventory_file = Some(inventory.to_str().unwrap().into());
    let state = AppState::initialize(config).await.unwrap();
    let absent = state
        .db
        .plugin_descriptor_authority_snapshot()
        .await
        .unwrap();
    assert!(absent.head.is_none() && absent.revisions.is_empty() && absent.candidates.is_empty());
    head_changes_during_export(&state, directory.path()).await;
    state.db.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}
