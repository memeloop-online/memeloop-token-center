use super::*;
use crate::{AppState, config::Config};
use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use tower::ServiceExt;
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

const PROVIDER: &str = "example-oauth-http";

#[test]
fn published_snapshot_does_not_embed_the_revision_loader() {
    fn frame<'a, F: std::future::Future>(
        _: impl FnOnce(&'a Arc<ApplicationPlugins>) -> F,
    ) -> usize {
        std::mem::size_of::<F>()
    }
    let warm = frame(ApplicationPlugins::request_snapshot);
    let cold = frame(ApplicationPlugins::cold_request_snapshot);
    assert!(warm < cold, "snapshot: {warm} bytes; loader: {cold}");
}

pub(super) fn write_inventory(root: &std::path::Path, second: bool) {
    let package = root.join("example-policy-rewrite");
    std::fs::create_dir_all(&package).unwrap();
    let mut manifest: serde_json::Value = serde_json::from_str(include_str!(
        "../../../.plugin-examples/examples/plugins/policy-rewrite/plugin.json"
    ))
    .unwrap();
    if second {
        manifest["version"] = json!("1.0.1");
    }
    std::fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let mut source = include_str!("../../../tests/fixtures/host-policy-abi.wat").to_owned();
    if second {
        // Equal-length replacements preserve the fixture's canonical ABI offsets.
        source = source
            .replace("example-rewritten", "example-revisionb")
            .replace("buffered-v1", "buffered-v2")
            .replace("input_tokens\\22:7", "input_tokens\\22:8");
    }
    let mut module = wat::parse_str(source).unwrap();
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
    // Test-only host-approved provenance. No production signature verifier is
    // bypassed: the runtime compares this fixture to independent test grants.
    std::fs::write(
        package.join(".mtc-oci-install.json"),
        serde_json::to_vec(&json!({
            "format_version": 1, "source": "ghcr.io/example/test-inventory",
            "digest": format!("sha256:{}", if second { "b" } else { "a" }.repeat(64)),
            "signature_policy": "cosign-public-key"
        }))
        .unwrap(),
    )
    .unwrap();
}

pub(super) fn inventory(
    db: &Database,
    roots: &[(&str, PathBuf)],
) -> BTreeMap<String, PreinstalledInventory> {
    roots
        .iter()
        .map(|(id, root)| {
            let runtime = PluginRuntime::load(root.to_str(), db.clone()).unwrap();
            let identities = runtime.package_identities();
            let grants = runtime
                .manifests()
                .into_iter()
                .map(|manifest| {
                    let grant = PluginGrant {
                        version: manifest.version.clone(),
                        capabilities: manifest.capabilities.clone(),
                        manifest_digest: lifecycle::manifest_digest(&manifest).unwrap(),
                        identity: identities[&manifest.id].clone(),
                    };
                    (manifest.id, vec![grant])
                })
                .collect();
            (
                (*id).to_owned(),
                PreinstalledInventory {
                    root: root.clone(),
                    grants,
                },
            )
        })
        .collect()
}

fn context() -> super::super::types::RequestContext {
    super::super::types::RequestContext {
        tenant_id: "tenant".into(),
        principal_id: "principal".into(),
        key_id: "key".into(),
        protocol: "openai".into(),
        model: "model".into(),
        config_json: "{}".into(),
    }
}

async fn assert_policy(state: &AppState, second: bool) {
    let snapshot = state.pinned_application_plugins.clone();
    let baseline = state.plugins.clone();
    let expected = if second {
        "example-revisionb"
    } else {
        "example-rewritten"
    };
    let decision = tokio::task::spawn_blocking(move || match snapshot {
        Some(snapshot) => snapshot.runtime.apply_traffic_with_config(
            context(),
            &json!({"model":"model"}),
            &BTreeMap::new(),
        ),
        None => baseline.apply_traffic_with_config(
            context(),
            &json!({"model":"model"}),
            &BTreeMap::new(),
        ),
    })
    .await
    .unwrap()
    .unwrap();
    assert!(decision.allow);
    assert_eq!(decision.model.as_deref(), Some(expected));
}

async fn assert_provider_phases(state: &AppState, second: bool) {
    let plugins = state.plugins.clone();
    let (prepared, normalized) = tokio::task::spawn_blocking(move || {
        let prepared = plugins
            .prepare_provider_request(PROVIDER, context(), &json!({}), &json!({"model":"model"}))
            .unwrap()
            .unwrap();
        let normalized = plugins
            .normalize_provider_response(PROVIDER, context(), 200, &BTreeMap::new(), b"{}")
            .unwrap()
            .unwrap();
        (prepared, normalized)
    })
    .await
    .unwrap();
    assert_eq!(
        prepared.headers["x-plugin-shape"],
        if second { "buffered-v2" } else { "buffered-v1" }
    );
    assert_eq!(normalized.input_tokens, if second { 8 } else { 7 });
    assert_eq!(
        state.providers.get(PROVIDER).unwrap().source,
        format!(
            "plugin:example-policy-rewrite@{}",
            if second { "1.0.1" } else { "1.0.0" }
        )
    );
}

fn publish(id: &str, expected: i64) -> PublishApplicationPlugin {
    PublishApplicationPlugin {
        inventory_id: id.into(),
        expected_revision: expected,
    }
}

fn pin_work_counts(authority: &ApplicationPlugins) -> [usize; 3] {
    [
        authority
            .inventory_refreshes
            .load(std::sync::atomic::Ordering::Relaxed),
        authority
            .pin_root_inspections
            .load(std::sync::atomic::Ordering::Relaxed),
        authority
            .compilations
            .load(std::sync::atomic::Ordering::Relaxed),
    ]
}

async fn exercise_authority(database_url: String, directory: &std::path::Path, concurrent: bool) {
    let a_root = directory.join("inventory-a");
    let b_root = directory.join("inventory-b");
    write_inventory(&a_root, false);
    write_inventory(&b_root, true);
    let mut config = Config::for_test(database_url.clone());
    config.plugin_dir = a_root.to_str().map(str::to_owned);
    let first = AppState::initialize(config.clone()).await.unwrap();
    let trusted = inventory(&first.db, &[("a", a_root.clone()), ("b", b_root.clone())]);
    let inventory_path = directory.join("host-inventory.json");
    std::fs::write(&inventory_path, serde_json::to_vec(&trusted).unwrap()).unwrap();
    config.plugin_inventory_file = Some(inventory_path.to_str().unwrap().to_owned());
    let first = AppState::initialize(config.clone()).await.unwrap();
    let second = AppState::initialize(config.clone()).await.unwrap();
    first.refresh_application_plugins().await.unwrap();
    let authority_a = first.application_plugins.clone().unwrap();
    let authority_b = second.application_plugins.clone().unwrap();
    let baseline = first.clone().pin_application_plugins().await.unwrap();
    assert_policy(&baseline, false).await;
    let status = control_get(&first, "/internal/v1/plugin-runtime").await;
    assert!(status["current"].is_null());
    assert_eq!(status["candidates"].as_array().unwrap().len(), 2);
    assert!(!status.to_string().contains(directory.to_str().unwrap()));
    assert_eq!(
        management_call(
            &first,
            &first.config.service_token,
            json!({"inventory_id":"a", "expected_revision":0})
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        control_get(&second, "/internal/v1/plugin-runtime").await["current"]["revision"],
        1
    );
    first.db.migrate().await.unwrap();
    first.db.migrate().await.unwrap();

    // Cold concurrent pins must converge to the same runtime/catalog/circuit
    // object, not merely equivalent freshly compiled executables.
    let before = authority_a
        .compilations
        .load(std::sync::atomic::Ordering::Relaxed);
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    *authority_a.compile_gate.lock().unwrap() = Some((entered, released));
    let leader_authority = authority_a.clone();
    let leader = tokio::spawn(async move { leader_authority.pin().await });
    entering.await.unwrap();
    leader.abort();
    assert!(matches!(leader.await, Err(error) if error.is_cancelled()));
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut pins = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let authority = authority_a.clone();
        let barrier = barrier.clone();
        pins.spawn(async move {
            barrier.wait().await;
            authority.pin().await.unwrap()
        });
    }
    release.send(()).unwrap();
    let initial = pins.join_next().await.unwrap().unwrap();
    while let Some(pin) = pins.join_next().await {
        assert!(Arc::ptr_eq(&initial, &pin.unwrap()));
    }
    assert_eq!(
        authority_a
            .compilations
            .load(std::sync::atomic::Ordering::Relaxed),
        before + 1
    );

    // A matching revision number is not sufficient authority for a warm hit.
    // Simulate a corrupt/mismatched primary receipt without touching the package.
    let inspection_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query("UPDATE application_plugin_candidates SET identity_digest = 'mismatched' WHERE inventory_id = 'a'")
        .execute(&inspection_pool).await.unwrap();
    assert!(authority_a.pin().await.is_err());
    sqlx::query(
        "UPDATE application_plugin_candidates SET identity_digest = $1 WHERE inventory_id = 'a'",
    )
    .bind(&initial.receipt.identity_digest)
    .execute(&inspection_pool)
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&initial, &authority_a.pin().await.unwrap()));
    inspection_pool.close().await;

    first.refresh_application_plugins().await.unwrap();
    // A request is blocked after policy; B publishes while it is parked. No
    // sleeps, time thresholds, or notification delivery are involved.
    let (policy_done, wait_policy) = tokio::sync::oneshot::channel();
    let (resume, wait_resume) = tokio::sync::oneshot::channel();
    let request_state = first.clone();
    let request = tokio::spawn(async move {
        let pinned = request_state.pin_application_plugins().await.unwrap();
        assert_policy(&pinned, false).await;
        policy_done.send(()).unwrap();
        wait_resume.await.unwrap();
        let pinned = pinned.pin_application_plugins().await.unwrap();
        assert_eq!(
            pinned
                .pinned_application_plugins
                .as_ref()
                .unwrap()
                .receipt
                .revision,
            1
        );
        assert_provider_phases(&pinned, false).await;
    });
    wait_policy.await.unwrap();
    assert_eq!(
        authority_b
            .publish(publish("b", 1), "switch-b")
            .await
            .unwrap()
            .revision,
        2
    );
    first.refresh_application_plugins().await.unwrap();
    second.refresh_application_plugins().await.unwrap();
    let fresh = first.clone().pin_application_plugins().await.unwrap();
    assert_policy(&fresh, true).await;
    assert_provider_phases(&fresh, true).await;
    assert_control_revision(&second, "1.0.1", 2).await;
    // Even a request begun before first publication is an immutable baseline pin.
    assert_policy(&baseline.pin_application_plugins().await.unwrap(), false).await;
    resume.send(()).unwrap();
    request.await.unwrap();

    // Exact replay returns its original receipt, even after another head won.
    assert_eq!(
        authority_a
            .publish(publish("a", 0), "management-test")
            .await
            .unwrap()
            .revision,
        1
    );
    assert!(matches!(
        authority_a
            .publish(publish("b", 1), "management-test")
            .await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        authority_a.publish(publish("a", 1), "stale").await,
        Err(AppError::Conflict(_))
    ));

    let restarted = AppState::initialize(config).await.unwrap();
    restarted.refresh_application_plugins().await.unwrap();
    assert_provider_phases(
        &restarted.clone().pin_application_plugins().await.unwrap(),
        true,
    )
    .await;
    let rolled = authority_a
        .rollback(
            RollbackApplicationPlugin {
                target_revision: 1,
                expected_revision: 2,
            },
            "rollback",
        )
        .await
        .unwrap();
    assert_eq!(rolled.revision, 3);
    assert_eq!(rolled.inventory_id, "a");
    second.refresh_application_plugins().await.unwrap();
    assert_control_revision(&second, "1.0.0", 3).await;
    assert_provider_phases(
        &second.clone().pin_application_plugins().await.unwrap(),
        false,
    )
    .await;
    assert_eq!(
        authority_b
            .rollback(
                RollbackApplicationPlugin {
                    target_revision: 1,
                    expected_revision: 2
                },
                "rollback"
            )
            .await
            .unwrap()
            .revision,
        3
    );

    if concurrent {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let left = authority_a.clone();
        let gate = barrier.clone();
        let one = tokio::spawn(async move {
            gate.wait().await;
            left.publish(publish("a", 3), "cas-a").await
        });
        let right = authority_b.clone();
        let two = tokio::spawn(async move {
            barrier.wait().await;
            right.publish(publish("b", 3), "cas-b").await
        });
        let results = [one.await.unwrap(), two.await.unwrap()];
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(AppError::Conflict(_))))
                .count(),
            1
        );
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let left = authority_a.clone();
        let gate = barrier.clone();
        let one = tokio::spawn(async move {
            gate.wait().await;
            left.publish(publish("a", 4), "concurrent-replay").await
        });
        let right = authority_b.clone();
        let two = tokio::spawn(async move {
            barrier.wait().await;
            right.publish(publish("a", 4), "concurrent-replay").await
        });
        assert_eq!(one.await.unwrap().unwrap().revision, 5);
        assert_eq!(two.await.unwrap().unwrap().revision, 5);
    }

    // Bound manager-owned history while an old request remains independently
    // pinned. Each new revision still follows the current database authority.
    for index in 0..4 {
        let current = first.db.application_plugin_head().await.unwrap();
        authority_a
            .publish(
                publish("a", current.revision),
                &format!("cache-bound-{index}"),
            )
            .await
            .unwrap();
        let newest = authority_a.pin().await.unwrap();
        assert_eq!(newest.receipt.revision, current.revision + 1);
        assert!(authority_a.snapshots.lock().await.snapshots.len() <= CACHED_REVISIONS);
    }
    assert_eq!(initial.receipt.revision, 1);
    assert_eq!(
        authority_a.snapshots.lock().await.snapshots.len(),
        CACHED_REVISIONS
    );

    // Check tampering against the same grant and persisted candidate without
    // changing the live inventory that the two AppStates can load.
    let mut scratch_entry = trusted["a"].clone();
    scratch_entry.root = directory.join("inventory-a-tamper");
    let live_package = a_root.join("example-policy-rewrite");
    let scratch_package = scratch_entry.root.join("example-policy-rewrite");
    std::fs::create_dir_all(&scratch_package).unwrap();
    for filename in ["plugin.json", "plugin.wasm", ".mtc-oci-install.json"] {
        std::fs::copy(live_package.join(filename), scratch_package.join(filename)).unwrap();
    }
    let scratch = ApplicationPlugins::new(
        first.db.clone(),
        BTreeMap::from([("a".into(), scratch_entry)]),
        &first.plugins,
    )
    .unwrap();
    scratch.stage("a").await.unwrap();
    let manifest = scratch_package.join("plugin.json");
    let original = std::fs::read(&manifest).unwrap();
    let mut changed: serde_json::Value = serde_json::from_slice(&original).unwrap();
    changed["contributions"]["providers"][0]["display_name"] = json!("forged contract");
    std::fs::write(&manifest, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(matches!(scratch.stage("a").await, Err(AppError::Forbidden)));
    std::fs::write(&manifest, original).unwrap();
    scratch.stage("a").await.unwrap();

    // An absent local package cannot fall back to the old AppState startup runtime.
    let warm_current = authority_a.pin().await.unwrap();
    let cold_authority = Arc::new(
        ApplicationPlugins::new(first.db.clone(), trusted.clone(), &first.plugins).unwrap(),
    );
    first.refresh_application_plugins().await.unwrap();
    let warm_counts = pin_work_counts(&authority_a);
    let warm_other = authority_b.pin().await.unwrap();
    let other_counts = pin_work_counts(&authority_b);
    std::fs::rename(&a_root, directory.join("removed-inventory-a")).unwrap();
    let offline_inventory = directory.join("offline-inventory.json");
    std::fs::rename(&inventory_path, &offline_inventory).unwrap();
    let warm_state = first.clone().pin_application_plugins().await.unwrap();
    assert!(Arc::ptr_eq(
        &warm_current,
        warm_state.pinned_application_plugins.as_ref().unwrap(),
    ));
    assert!(Arc::ptr_eq(
        &warm_current,
        &authority_a.pin_if_published().await.unwrap().unwrap(),
    ));
    assert!(Arc::ptr_eq(
        &warm_current,
        &authority_a
            .pin_historical(warm_current.receipt.revision)
            .await
            .unwrap(),
    ));
    assert_eq!(pin_work_counts(&authority_a), warm_counts);
    assert_policy(&warm_state, false).await;
    assert_provider_phases(&warm_state, false).await;

    let inspection_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    for (query, original) in [
        (
            "UPDATE application_plugin_candidates SET identity_digest = $1 WHERE inventory_id = $2",
            &warm_current.receipt.identity_digest,
        ),
        (
            "UPDATE application_plugin_candidates SET contract_digest = $1 WHERE inventory_id = $2",
            &warm_current.receipt.contract_digest,
        ),
    ] {
        sqlx::query(query)
            .bind("mismatched")
            .bind(&warm_current.receipt.inventory_id)
            .execute(&inspection_pool)
            .await
            .unwrap();
        assert!(matches!(authority_a.pin().await, Err(AppError::Forbidden)));
        assert!(matches!(
            authority_a.refresh_current().await,
            Err(AppError::Forbidden)
        ));
        assert!(Arc::ptr_eq(
            &warm_current,
            &authority_a.current_snapshot().unwrap().unwrap()
        ));
        assert!(matches!(
            authority_a
                .pin_historical(warm_current.receipt.revision)
                .await,
            Err(AppError::Forbidden)
        ));
        sqlx::query(query)
            .bind(original)
            .bind(&warm_current.receipt.inventory_id)
            .execute(&inspection_pool)
            .await
            .unwrap();
    }
    for (query, changed, original) in [
        (
            "UPDATE application_plugin_revisions SET reason = $1 WHERE revision = $2",
            "rollback",
            &warm_current.receipt.reason,
        ),
        (
            "UPDATE application_plugin_revisions SET inventory_id = $1 WHERE revision = $2",
            "b",
            &warm_current.receipt.inventory_id,
        ),
    ] {
        sqlx::query(query)
            .bind(changed)
            .bind(warm_current.receipt.revision)
            .execute(&inspection_pool)
            .await
            .unwrap();
        assert!(matches!(authority_a.pin().await, Err(AppError::Forbidden)));
        assert!(matches!(
            authority_a.refresh_current().await,
            Err(AppError::Forbidden)
        ));
        assert!(Arc::ptr_eq(
            &warm_current,
            &authority_a.current_snapshot().unwrap().unwrap()
        ));
        assert!(matches!(
            authority_a
                .pin_historical(warm_current.receipt.revision)
                .await,
            Err(AppError::Forbidden)
        ));
        sqlx::query(query)
            .bind(original)
            .bind(warm_current.receipt.revision)
            .execute(&inspection_pool)
            .await
            .unwrap();
    }
    assert!(Arc::ptr_eq(
        &warm_current,
        &authority_a.pin().await.unwrap()
    ));
    assert!(authority_a.pin_historical(i64::MAX).await.is_err());
    assert_eq!(pin_work_counts(&authority_a), warm_counts);
    assert!(authority_a.status().await.unwrap().runtime["error"].is_string());
    assert!(authority_a.stage("a").await.is_err());
    assert!(Arc::ptr_eq(&warm_other, &authority_b.pin().await.unwrap()));
    assert_eq!(pin_work_counts(&authority_b), other_counts);
    std::fs::rename(&offline_inventory, &inventory_path).unwrap();
    assert!(cold_authority.pin().await.is_err());
    assert!(
        cold_authority
            .pin_historical(warm_current.receipt.revision)
            .await
            .is_err()
    );
    assert!(authority_a.pin_historical(1).await.is_err());
    assert!(authority_a.stage("a").await.is_err());
    second.refresh_application_plugins().await.unwrap();
    assert!(Arc::ptr_eq(
        &warm_other,
        &authority_b.current_snapshot().unwrap().unwrap()
    ));
    let retained = second.clone().pin_application_plugins().await.unwrap();
    assert_policy(&retained, false).await;
    assert_provider_phases(&retained, false).await;
    let mut cold_state = second.clone();
    cold_state.application_plugins = Some(cold_authority.clone());
    assert!(cold_state.refresh_application_plugins().await.is_err());
    for path in [
        "/internal/v1/plugins",
        "/internal/v1/provider-types",
        "/internal/v1/plugins/example-policy-rewrite/configuration",
        "/internal/v1/plugins/example-policy-rewrite/data/feed",
    ] {
        let response =
            crate::api::router_for_role(cold_state.clone(), crate::config::RuntimeRole::Control)
                .oneshot(
                    Request::get(path)
                        .header(
                            header::AUTHORIZATION,
                            format!("Bearer {}", second.config.service_token),
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "{path} must not use baseline"
        );
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        // A cold pin now resolves the actual published dependency. Its missing
        // directory is the failure, not the former generic readiness 503.
        assert_eq!(body["error"]["code"], "application_pin_revision_1");
    }
    std::fs::rename(&b_root, directory.join("removed-inventory-b")).unwrap();
    sqlx::query("UPDATE application_plugin_head SET revision = 2 WHERE scope = 'global'")
        .execute(&inspection_pool)
        .await
        .unwrap();
    assert!(authority_a.pin().await.is_err());
    assert!(authority_a.pin_if_published().await.is_err());
    assert!(authority_a.pin_historical(2).await.is_err());
    assert_eq!(warm_current.receipt.inventory_id, "a");
    sqlx::query("DELETE FROM application_plugin_head WHERE scope = 'global'")
        .execute(&inspection_pool)
        .await
        .unwrap();
    assert!(authority_a.pin_if_published().await.unwrap().is_none());
    assert!(authority_a.pin().await.is_err());
    sqlx::query("INSERT INTO application_plugin_head (scope, revision) VALUES ('global', $1)")
        .bind(warm_current.receipt.revision)
        .execute(&inspection_pool)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(
        &warm_current,
        &authority_a.pin().await.unwrap()
    ));
    inspection_pool.close().await;
    std::fs::rename(directory.join("removed-inventory-b"), &b_root).unwrap();
    std::fs::rename(directory.join("removed-inventory-a"), &a_root).unwrap();
    first.refresh_application_plugins().await.unwrap();
    let pinned = first.clone().pin_application_plugins().await.unwrap();
    first.db.close().await;
    assert!(first.refresh_application_plugins().await.is_err());
    let refresh_status = authority_a.refresh_status();
    assert_eq!(refresh_status["ready"], true);
    assert_eq!(refresh_status["error"], "snapshot_refresh_failed");
    let available = first.clone().pin_application_plugins().await.unwrap();
    assert!(Arc::ptr_eq(
        pinned.pinned_application_plugins.as_ref().unwrap(),
        available.pinned_application_plugins.as_ref().unwrap(),
    ));
    assert_provider_phases(&available, false).await;
    assert_eq!(authority_a.refresh_status()["ready"], true);
    assert!(first.pin_application_plugins().await.is_ok());
    assert_provider_phases(&pinned, false).await;
}

#[tokio::test]
async fn sqlite_application_snapshot_restart_rollback_and_migration_replay() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("authority.db").display()
    );
    exercise_authority(url, directory.path(), false).await;
}

#[tokio::test]
async fn postgres_two_appstates_cas_idempotency_missed_notifications_and_replay() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    // UUID is namespace isolation only, never a concurrency scheduling input.
    let schema = format!("plugin_revision_test_{}", uuid::Uuid::now_v7().simple());
    // SQL identifier consists solely of the fixed prefix and UUID hex digits.
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .unwrap();
    let mut isolated = url::Url::parse(&url).unwrap();
    isolated
        .query_pairs_mut()
        .append_pair("options", &format!("-c search_path={schema}"));
    let directory = tempfile::tempdir().unwrap();
    exercise_authority(isolated.to_string(), directory.path(), true).await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

async fn management_call(state: &AppState, token: &str, body: serde_json::Value) -> StatusCode {
    crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control)
        .oneshot(
            Request::post("/internal/v1/plugin-runtime/publish")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("idempotency-key", "management-test")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

async fn control_get(state: &AppState, path: &str) -> serde_json::Value {
    let response = crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control)
        .oneshot(
            Request::get(path)
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", state.config.service_token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn application_json(
    state: &AppState,
    role: crate::config::RuntimeRole,
    method: &str,
    path: &str,
    token: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = crate::api::router_for_role(state.clone(), role)
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(if method == "GET" {
                    Body::empty()
                } else {
                    Body::from(serde_json::to_vec(&body).unwrap())
                })
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn assert_control_revision(state: &AppState, version: &str, revision: i64) {
    let manifests = control_get(state, "/internal/v1/plugins").await;
    assert_eq!(manifests[0]["version"], version);
    let providers = control_get(state, "/internal/v1/provider-types").await;
    let pinned = state.clone().pin_application_plugins().await.unwrap();
    let mut expected = serde_json::to_value(pinned.providers.list()).unwrap();
    for provider in expected.as_array_mut().unwrap() {
        let capabilities = crate::upstream_quota::QuotaCapabilities::for_provider(
            provider["id"].as_str().unwrap(),
        );
        provider["quota_capabilities"] = serde_json::to_value(capabilities).unwrap();
    }
    assert_eq!(providers, expected);
    let status = control_get(state, "/internal/v1/plugin-runtime/candidates").await;
    assert_eq!(status["current"]["revision"], revision);
    assert!(
        status["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|candidate| candidate["staged"] == true)
    );
}

#[tokio::test]
async fn running_authority_admits_new_contract_and_pins_history_without_restart() {
    let directory = tempfile::tempdir().unwrap();
    let empty_root = directory.path().join("empty-root");
    std::fs::create_dir(&empty_root).unwrap();
    let inventory_path = directory.path().join("inventory.json");
    let mut trusted = BTreeMap::from([(
        "empty".into(),
        PreinstalledInventory {
            root: empty_root,
            grants: BTreeMap::new(),
        },
    )]);
    std::fs::write(&inventory_path, serde_json::to_vec(&trusted).unwrap()).unwrap();
    let mut config = Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("dynamic.db").display()
    ));
    config.plugin_inventory_file = Some(inventory_path.to_str().unwrap().into());
    let state = AppState::initialize(config.clone()).await.unwrap();
    let authority = state.application_plugins.clone().unwrap();
    authority
        .publish(publish("empty", 0), "empty-initial")
        .await
        .unwrap();
    state.refresh_application_plugins().await.unwrap();
    let previous = state.clone().pin_application_plugins().await.unwrap();
    assert!(previous.providers.get(PROVIDER).is_none());
    authority.status().await.unwrap();
    authority.status().await.unwrap();
    assert_eq!(
        authority
            .inventory_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    // The new signed package, provider/OAuth contract and host grant did not
    // exist when either AppState or the authority was created.
    let new_root = directory.path().join("new-root");
    write_inventory(&new_root, false);
    let mock = wiremock::MockServer::start().await;
    let manifest_path = new_root.join("example-policy-rewrite/plugin.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["contributions"]["providers"][0]["credential_schema"] = json!({"type":"object"});
    manifest["contributions"]["providers"][0]["oauth_adapter"] = json!({
        "api_version":"oauth-adapter-v1","flow_kind":"polling_pkce",
        "login_url":format!("{}/login",mock.uri()),"poll_url":format!("{}/poll",mock.uri()),
        "refresh_url":format!("{}/refresh",mock.uri()),
        "polling":serde_json::from_str::<serde_json::Value>(include_str!("../../../tests/fixtures/polling-wire.json")).unwrap()
    });
    std::fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    trusted.extend(inventory(&state.db, &[("new", new_root)]));
    std::fs::write(&inventory_path, serde_json::to_vec(&trusted).unwrap()).unwrap();
    assert_eq!(authority.status().await.unwrap().candidates.len(), 2);
    assert_eq!(
        authority
            .inventory_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
    authority
        .publish(publish("new", 1), "new-contract")
        .await
        .unwrap();
    state.refresh_application_plugins().await.unwrap();
    let current = state.clone().pin_application_plugins().await.unwrap();
    assert!(
        current
            .providers
            .get(PROVIDER)
            .unwrap()
            .oauth_adapter
            .is_some()
    );
    assert_provider_phases(&current, false).await;
    use crate::config::RuntimeRole;
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path},
    };
    Mock::given(method("GET")).and(path("/poll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "accessToken":"test-access", "refreshToken":"test-refresh", "accountId":"stable-cursor-id"
        }))).expect(1).mount(&mock).await;
    let issued = state
        .db
        .create_key(
            crate::db::CreateKeyInput {
                tenant_external_id: "dynamic-tenant".into(),
                principal_external_id: "dynamic-user".into(),
                alias: "dynamic-key".into(),
                currency: "USD".into(),
                policy: crate::model::KeyPolicy {
                    allowed_models: vec!["*".into()],
                    ..Default::default()
                },
                initial_balance: rust_decimal::Decimal::ONE,
                idempotency_key: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap();
    let token = &state.config.service_token;
    let (status, account) = application_json(&state, RuntimeRole::Control, "POST", "/internal/v1/upstreams", token,
        json!({"tenant_external_id":"dynamic-tenant","name":"new-provider-account","driver":PROVIDER,
            "config":{"base_url":mock.uri(),"network_scope":"private"},"credential":{"type":"api_key","value":"test-key"}})).await;
    assert_eq!(status, StatusCode::CREATED, "{account}");
    let route_body = json!({"tenant_external_id":"dynamic-tenant","public_model":"dynamic-model",
        "upstream_account_ids":[account["id"]],"upstream_model":"dynamic-upstream","protocol":"openai",
        "custom_model_confirmed":true,"granted_credential_ids":[issued.key_id]});
    let (status, route) = application_json(
        &state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/model-routes",
        token,
        route_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{route}");
    let mut update = route_body;
    update["priority"] = json!(1);
    update["expected_updated_at"] = route["updated_at"].clone();
    update["expected_grant_revision"] = route["grant_revision"].clone();
    let (status, updated) = application_json(
        &state,
        RuntimeRole::Control,
        "PUT",
        &format!(
            "/internal/v1/model-routes/{}",
            route["id"].as_str().unwrap()
        ),
        token,
        update,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    let picker = control_get(
        &state,
        "/internal/v1/model-picker-options?tenant_external_id=dynamic-tenant&selection_kind=route",
    )
    .await;
    assert!(picker.to_string().contains("dynamic-model"), "{picker}");
    let (status, models) = application_json(
        &state,
        RuntimeRole::Gateway,
        "GET",
        "/v1/models",
        &issued.key,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{models}");
    assert!(
        models["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "dynamic-model")
    );
    let (status, login) = application_json(&state, RuntimeRole::Control, "POST", "/internal/v1/oauth/provider-adapter/start", token,
        json!({"tenant_external_id":"dynamic-tenant","account_name":"historical-oauth","provider_driver":PROVIDER,
            "provider_config":{"base_url":mock.uri(),"network_scope":"private"}})).await;
    assert_eq!(status, StatusCode::OK, "{login}");
    assert!(previous.providers.get(PROVIDER).is_none());
    let resumed = state
        .clone()
        .with_pinned_application_plugins(authority.pin_historical(1).await.unwrap());
    let nested = resumed.pin_application_plugins().await.unwrap();
    assert!(Arc::ptr_eq(
        &state.image_response_permits,
        &nested.image_response_permits,
    ));
    let image_budget = state.image_response_permits.acquire_many(2).await.unwrap();
    assert!(nested.image_response_permits.try_acquire().is_err());
    drop(image_budget);
    assert_eq!(
        nested
            .pinned_application_plugins
            .as_ref()
            .unwrap()
            .receipt
            .revision,
        1
    );
    assert!(nested.providers.get(PROVIDER).is_none());
    assert!(nested.plugins.manifests().is_empty());
    let startup_session = state
        .clone()
        .pin_oauth_application_revision(None)
        .await
        .unwrap()
        .pin_application_plugins()
        .await
        .unwrap();
    assert!(startup_session.providers.get(PROVIDER).is_none());
    assert!(
        authority
            .pin_historical(1)
            .await
            .unwrap()
            .providers
            .get(PROVIDER)
            .is_none()
    );
    let listed = control_get(&state, "/internal/v1/provider-types").await;
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .any(|provider| provider["id"] == PROVIDER)
    );
    authority
        .rollback(
            RollbackApplicationPlugin {
                target_revision: 1,
                expected_revision: 2,
            },
            "rollback-contract",
        )
        .await
        .unwrap();
    state.refresh_application_plugins().await.unwrap();
    assert!(
        state
            .clone()
            .pin_application_plugins()
            .await
            .unwrap()
            .providers
            .get(PROVIDER)
            .is_none()
    );
    // Session started with revision 2, but current revision 3 removed its
    // provider. Poll and consumed replay must use the authenticated old pin.
    let poll_body = json!({"session_token":login["session_token"]});
    let (status, connected) = application_json(
        &state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/oauth/provider-adapter/poll",
        token,
        poll_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{connected}");
    let (status, replay) = application_json(
        &state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/oauth/provider-adapter/poll",
        token,
        poll_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(connected["id"], replay["id"]);
    let warm_historical = authority.pin_historical(2).await.unwrap();
    assert!(warm_historical.providers.get(PROVIDER).is_some());
    let restarted = AppState::initialize(config).await.unwrap();
    assert!(
        restarted
            .application_plugins
            .unwrap()
            .pin_historical(2)
            .await
            .unwrap()
            .providers
            .get(PROVIDER)
            .is_some()
    );

    // Committed operation replay needs no local package access or compilation.
    std::fs::rename(
        directory.path().join("new-root"),
        directory.path().join("offline-root"),
    )
    .unwrap();
    let count = authority
        .compilations
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        authority
            .publish(publish("new", 1), "new-contract")
            .await
            .unwrap()
            .revision,
        2
    );
    assert!(
        authority
            .publish(publish("empty", 1), "new-contract")
            .await
            .is_err()
    );
    assert_eq!(
        authority
            .compilations
            .load(std::sync::atomic::Ordering::Relaxed),
        count
    );
    let offline_inventory = directory.path().join("offline-inventory.json");
    std::fs::rename(&inventory_path, &offline_inventory).unwrap();
    let warm_counts = pin_work_counts(&authority);
    assert!(Arc::ptr_eq(
        &warm_historical,
        &authority.pin_historical(2).await.unwrap(),
    ));
    let (status, warm_replay) = application_json(
        &state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/oauth/provider-adapter/poll",
        token,
        json!({"session_token":login["session_token"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{warm_replay}");
    assert_eq!(connected["id"], warm_replay["id"]);
    assert_eq!(pin_work_counts(&authority), warm_counts);
    let inspection_pool = sqlx::AnyPool::connect(&state.config.database_url)
        .await
        .unwrap();
    sqlx::query("UPDATE application_plugin_candidates SET contract_digest = 'mismatched' WHERE inventory_id = 'new'")
        .execute(&inspection_pool).await.unwrap();
    let (status, _) = application_json(
        &state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/oauth/provider-adapter/poll",
        token,
        json!({"session_token":login["session_token"]}),
    )
    .await;
    assert!(!status.is_success());
    assert_eq!(pin_work_counts(&authority), warm_counts);
    sqlx::query(
        "UPDATE application_plugin_candidates SET contract_digest = $1 WHERE inventory_id = 'new'",
    )
    .bind(&warm_historical.receipt.contract_digest)
    .execute(&inspection_pool)
    .await
    .unwrap();
    inspection_pool.close().await;
    assert!(Arc::ptr_eq(
        &warm_historical,
        &authority.pin_historical(2).await.unwrap(),
    ));
    assert!(authority.status().await.unwrap().runtime["error"].is_string());
    std::fs::rename(&offline_inventory, &inventory_path).unwrap();
    let cold_authority = Arc::new(
        ApplicationPlugins::new(state.db.clone(), trusted.clone(), &state.plugins).unwrap(),
    );
    assert!(cold_authority.pin_historical(2).await.is_err());
    let mut cold_state = state.clone();
    cold_state.application_plugins = Some(cold_authority);
    cold_state.refresh_application_plugins().await.unwrap();
    let (status, _) = application_json(
        &cold_state,
        RuntimeRole::Control,
        "POST",
        "/internal/v1/oauth/provider-adapter/poll",
        token,
        json!({"session_token":login["session_token"]}),
    )
    .await;
    assert!(!status.is_success());

    // A host publication cannot silently mutate or remove an observed ID.
    trusted.remove("empty");
    std::fs::write(&inventory_path, serde_json::to_vec(&trusted).unwrap()).unwrap();
    assert!(authority.status().await.unwrap().runtime["error"].is_string());
    assert!(authority.refresh_inventory().await.is_err());
    let warm_counts = pin_work_counts(&authority);
    assert!(Arc::ptr_eq(
        &warm_historical,
        &authority.pin_historical(2).await.unwrap(),
    ));
    assert_eq!(pin_work_counts(&authority), warm_counts);
}

#[tokio::test]
async fn configured_empty_inventory_preserves_baseline_and_reports_no_revision() {
    let directory = tempfile::tempdir().unwrap();
    let inventory_path = directory.path().join("empty.json");
    std::fs::write(&inventory_path, b"{}").unwrap();
    let mut config = Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("empty.db").display()
    ));
    config.plugin_inventory_file = Some(inventory_path.to_str().unwrap().to_owned());
    let state = AppState::initialize(config.clone()).await.unwrap();
    state.refresh_application_plugins().await.unwrap();
    assert!(
        state
            .clone()
            .pin_application_plugins()
            .await
            .unwrap()
            .plugins
            .manifests()
            .is_empty()
    );
    assert_eq!(
        control_get(&state, "/internal/v1/plugin-runtime").await,
        json!({"current":null,"candidates":[],"runtime":{"ready":true,"revision":null,"error":null}})
    );
    let authority = state.application_plugins.as_ref().unwrap();
    assert_eq!(
        authority
            .inventory_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    // An atomic same-length replacement must invalidate the metadata cache.
    let replacement = directory.path().join("replacement.json");
    std::fs::write(&replacement, b"{}").unwrap();
    std::fs::rename(replacement, &inventory_path).unwrap();
    authority.status().await.unwrap();
    assert_eq!(
        authority
            .inventory_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
    std::fs::write(&inventory_path, b"{invalid").unwrap();
    let recovering = AppState::initialize(config).await.unwrap();
    let authority = recovering.application_plugins.as_ref().unwrap();
    assert_eq!(
        authority.status().await.unwrap().runtime["error"],
        "inventory_unavailable"
    );
    assert!(recovering.clone().pin_application_plugins().await.is_ok());
    assert!(authority.stage("missing").await.is_err());
    std::fs::write(&inventory_path, b"{}").unwrap();
    assert_eq!(
        authority.status().await.unwrap().runtime["error"],
        serde_json::Value::Null
    );
}

#[tokio::test]
async fn runtime_management_rejects_scoped_credentials_and_forged_candidate_fields() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("management.db").display()
    );
    let state = AppState::initialize(Config::for_test(url))
        .await
        .unwrap()
        .with_application_plugin_inventory(BTreeMap::new())
        .unwrap();
    state.refresh_application_plugins().await.unwrap();
    let body = json!({"inventory_id":"a", "expected_revision":0});
    state.db.create_tenant("tenant", None).await.unwrap();
    for tenant in [None, Some("tenant".to_owned())] {
        let tenant_scoped = tenant.is_some();
        let scoped = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: format!(
                        "runtime-management-{}",
                        tenant.as_deref().unwrap_or("global")
                    ),
                    scopes: if tenant.is_some() {
                        vec!["plugins:write".into(), "plugins:read".into()]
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
            management_call(&state, &scoped.token, body.clone()).await,
            StatusCode::FORBIDDEN
        );
        let response =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control)
                .oneshot(
                    Request::get("/internal/v1/plugin-runtime")
                        .header(header::AUTHORIZATION, format!("Bearer {}", scoped.token))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
        assert_eq!(
            response.status(),
            if tenant_scoped {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::OK
            }
        );
    }
    for field in ["url", "path", "wasm", "grant", "tenant_external_id"] {
        let mut forged = body.clone();
        forged[field] = json!("forged");
        assert_eq!(
            management_call(&state, &state.config.service_token, forged).await,
            StatusCode::BAD_REQUEST
        );
    }
    for id in ["../a", "https://example.com/a", "/tmp/a", "a.wasm"] {
        assert_eq!(
            management_call(
                &state,
                &state.config.service_token,
                json!({"inventory_id":id,"expected_revision":0})
            )
            .await,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        management_call(&state, &state.config.service_token, body).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn client_summary_adaptations_follow_active_models_without_account_binding() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("inventory");
    let package = root.join("client-fixture");
    std::fs::create_dir_all(&package).unwrap();
    let manifest = json!({
        "id":"client-fixture","version":"1.0.0","wit_version":"0.2.0","wasm":null,
        "contributions":{"client_compaction":{
            "protocol":"responses_v2","summary_instruction":"Summarize the conversation.",
            "developer_as_system_models":["compat","both"],
            "omit_unreferenced_tool_search_models":["search-only","both"]
        }}
    });
    std::fs::write(package.join("plugin.json"), manifest.to_string()).unwrap();
    std::fs::write(
        package.join(".mtc-oci-install.json"),
        json!({
            "format_version":1,"source":"ghcr.io/example/client-fixture",
            "digest":format!("sha256:{}", "b".repeat(64)),"signature_policy":"cosign-public-key"
        })
        .to_string(),
    )
    .unwrap();
    let db = Database::connect(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("client.db").display()
    ))
    .await
    .unwrap();
    db.migrate().await.unwrap();
    let runtime = PluginRuntime::load(root.to_str(), db.clone()).unwrap();
    let empty = directory.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    let trusted = inventory(&db, &[("signed", root), ("empty", empty)]);
    let authority = Arc::new(ApplicationPlugins::new(db, trusted, &runtime).unwrap());
    authority
        .publish(publish("signed", 0), "client-fixture-publish")
        .await
        .unwrap();
    let snapshot = authority.request_snapshot().await.unwrap().unwrap();
    assert_eq!(
        ProviderCatalog::builtins().client_summary_instruction(),
        None
    );
    assert_eq!(
        snapshot.providers.client_summary_instruction(),
        Some("Summarize the conversation.")
    );
    for (model, roles, search) in [
        ("compat", true, false),
        ("both", true, true),
        ("search-only", false, true),
        ("search-only-extra", false, false),
        ("Compat", false, false),
    ] {
        let policy = snapshot.providers.responses_adaptations(model);
        assert_eq!(policy.developer_as_system, roles);
        assert_eq!(policy.omit_unreferenced_tool_search, search);
    }
    authority
        .publish(publish("empty", 1), "client-fixture-disable")
        .await
        .unwrap();
    authority.refresh_current().await.unwrap();
    let disabled = authority.request_snapshot().await.unwrap().unwrap();
    assert_eq!(disabled.providers.client_summary_instruction(), None);
    for model in ["compat", "search-only", "both"] {
        let policy = disabled.providers.responses_adaptations(model);
        assert!(!policy.developer_as_system);
        assert!(!policy.omit_unreferenced_tool_search);
    }
}

#[tokio::test]
async fn signed_refresh_recipe_is_loaded_only_after_grants_and_pinned_to_package_and_account() {
    use crate::oauth::{
        codex_device::{OAUTH_DRIVER, PROVIDER_DRIVER},
        refresh_recipe::{ManagedOAuthRefreshRecipe, RefreshRecipeBinding},
    };

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("inventory");
    let package = root.join("codex-refresh-fixture");
    std::fs::create_dir_all(&package).unwrap();
    let path = package.join("plugin.json");
    let manifest = json!({
        "id": "codex-refresh-fixture", "version": "1.0.0", "wit_version": "0.2.0",
        "wasm": null,
        "contributions": {
            "managed_oauth_refresh": [ManagedOAuthRefreshRecipe::codex_fixture()],
            "provider_forward": {
                "provider_id": PROVIDER_DRIVER, "api_version": "provider-forward-v1",
                "method": "post", "decision": "forward", "path": "host", "headers": {}
            },
            "model_catalog_refresh": {
                "provider_id": PROVIDER_DRIVER, "api_version": "model-catalog-refresh-v1"
            }
        }
    });
    let mut invalid = manifest.clone();
    invalid["contributions"]["model_catalog_refresh"]["provider_id"] = json!("other-driver");
    assert!(crate::plugin::parse_plugin_manifest(&serde_json::to_vec(&invalid).unwrap()).is_err());
    std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let provenance_path = package.join(".mtc-oci-install.json");
    let package_digest = format!("sha256:{}", "a".repeat(64));
    let mut provenance = json!({
        "format_version": 1, "source": "ghcr.io/example/codex-refresh-fixture",
        "digest": package_digest, "signature_policy": "cosign-public-key"
    });
    std::fs::write(&provenance_path, serde_json::to_vec(&provenance).unwrap()).unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("signed-refresh-recipe.db").display()
    );
    let db = Database::connect(&database_url).await.unwrap();
    db.migrate().await.unwrap();
    let runtime = PluginRuntime::load(root.to_str(), db.clone()).unwrap();
    assert!(runtime.provider_types().is_empty());
    let trusted = inventory(&db, &[("signed", root.clone())]);
    let authority =
        Arc::new(ApplicationPlugins::new(db.clone(), trusted.clone(), &runtime).unwrap());
    authority
        .publish(
            PublishApplicationPlugin {
                inventory_id: "signed".into(),
                expected_revision: 0,
            },
            "refresh-recipe-fixture-publish",
        )
        .await
        .unwrap();
    let snapshot = authority
        .request_snapshot()
        .await
        .unwrap()
        .expect("cold pin must load a published provider package");
    let native_catalog = ProviderCatalog::builtins();
    assert!(native_catalog.catalog_refresh_drivers().is_empty());
    assert_eq!(
        snapshot.providers.catalog_refresh_drivers(),
        &[PROVIDER_DRIVER.to_owned()].into()
    );
    assert_eq!(
        snapshot.providers.get(PROVIDER_DRIVER).unwrap().source,
        "builtin"
    );

    let account_id = uuid::Uuid::new_v4();
    let binding = RefreshRecipeBinding {
        package_id: "codex-refresh-fixture".into(),
        package_digest,
        recipe_id: "codex-refresh-v1".into(),
        account_id,
    };
    let mut credential = crate::provider::UpstreamCredential::OAuth {
        access_token: "synthetic-access".into(),
        refresh_token: Some("synthetic-refresh".into()),
        expires_at: Some(1),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(json!({
            "schema": "openai-codex-oauth-v1", "account_id": "synthetic-provider-account",
            "refresh_binding": binding,
        })),
        proxy_url: None,
        proxy_network_scope: None,
    };
    let endpoint = crate::oauth::managed::codex::TOKEN_ENDPOINT;
    let resolve = crate::oauth::resolve_bound_refresh_for_credential;
    let adapter = resolve(
        &snapshot.providers,
        OAUTH_DRIVER,
        endpoint,
        &credential,
        account_id,
        PROVIDER_DRIVER,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        adapter.backend(),
        crate::provider::ManagedOAuthAdapterBackend::SignedForm(_)
    ));
    for (catalog, driver, url, id, provider) in [
        (
            &native_catalog,
            OAUTH_DRIVER,
            endpoint,
            account_id,
            PROVIDER_DRIVER,
        ),
        (
            &snapshot.providers,
            OAUTH_DRIVER,
            endpoint,
            uuid::Uuid::new_v4(),
            PROVIDER_DRIVER,
        ),
        (
            &snapshot.providers,
            OAUTH_DRIVER,
            "https://other.invalid/oauth/token",
            account_id,
            PROVIDER_DRIVER,
        ),
        (
            &snapshot.providers,
            "cursor",
            endpoint,
            account_id,
            PROVIDER_DRIVER,
        ),
        (
            &snapshot.providers,
            OAUTH_DRIVER,
            endpoint,
            account_id,
            "kimi-oauth",
        ),
    ] {
        assert!(resolve(catalog, driver, url, &credential, id, provider).is_err());
    }
    if let crate::provider::UpstreamCredential::OAuth {
        adapter_state: Some(state),
        ..
    } = &mut credential
    {
        state["refresh_binding"]["package_digest"] = json!(format!("sha256:{}", "b".repeat(64)));
    }
    assert!(
        resolve(
            &snapshot.providers,
            OAUTH_DRIVER,
            endpoint,
            &credential,
            account_id,
            PROVIDER_DRIVER
        )
        .is_err()
    );
    if let crate::provider::UpstreamCredential::OAuth {
        adapter_state: Some(state),
        ..
    } = &mut credential
    {
        state.as_object_mut().unwrap().remove("refresh_binding");
    }
    assert!(
        resolve(
            &snapshot.providers,
            OAUTH_DRIVER,
            endpoint,
            &credential,
            account_id,
            PROVIDER_DRIVER
        )
        .unwrap()
        .is_none()
    );
    assert!(
        crate::oauth::resolve_managed_oauth_refresh_adapter(
            &snapshot.providers,
            OAUTH_DRIVER,
            endpoint
        )
        .is_err()
    );

    provenance["source"] = json!("ghcr.io/example/unapproved-substitute");
    std::fs::write(&provenance_path, serde_json::to_vec(&provenance).unwrap()).unwrap();
    let unchanged_approval = ApplicationPlugins::new(db.clone(), trusted, &runtime).unwrap();
    assert!(matches!(
        unchanged_approval.load("signed", 2, "reload").await,
        Err(AppError::Forbidden)
    ));
    provenance["source"] = json!("ghcr.io/example/codex-refresh-fixture");
    std::fs::write(&provenance_path, serde_json::to_vec(&provenance).unwrap()).unwrap();
    let mut changed = manifest;
    changed["contributions"]["managed_oauth_refresh"][0]["client_id"] = json!("changed-client");
    std::fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(matches!(
        unchanged_approval.load("signed", 2, "reload").await,
        Err(AppError::Forbidden)
    ));

    let mut duplicate = native_catalog;
    assert!(
        duplicate
            .extend([duplicate.get(PROVIDER_DRIVER).unwrap().clone()])
            .is_err()
    );
    db.close().await;
}
