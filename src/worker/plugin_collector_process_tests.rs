//! Isolated process contract for the generic collector; all inputs are synthetic.
use super::*;
use crate::{
    config::{Config, RuntimeRole},
    plugin::{
        PluginRuntime,
        application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
        lifecycle::{PluginGrant, manifest_digest},
    },
};
use std::{collections::BTreeMap, path::Path};

#[tokio::test]
async fn collector_process_child() {
    let Ok(root) = std::env::var("MTC_COLLECTOR_FIXTURE_ROOT") else {
        return;
    };
    let root = Path::new(&root);
    let mut config = Config::for_test(std::env::var("MTC_COLLECTOR_FIXTURE_DATABASE").unwrap());
    config.run_migrations_on_start = false;
    config.plugin_inventory_file = Some(root.join("inventory.json").display().to_string());
    let state = Box::pin(AppState::initialize_for_role(
        config,
        RuntimeRole::PluginCollector,
    ))
    .await
    .unwrap();
    assert!(!state.pending_terminals.background_started_for_test());
    state.refresh_application_plugins().await.unwrap();
    assert_eq!(
        state
            .clone()
            .pin_application_plugins()
            .await
            .unwrap()
            .application_plugin_revision(),
        Some(1)
    );
    let (stop, shutdown) = watch::channel(false);
    let (_oauth_stop, oauth_shutdown) = watch::channel(false);
    let task = tokio::spawn(Box::pin(run_for_role_until_shutdown(
        state,
        RuntimeRole::PluginCollector,
        shutdown,
        oauth_shutdown,
    )));
    std::fs::write(root.join("ready"), b"ready").unwrap();
    tokio::time::timeout(Duration::from_secs(90), async {
        while !root.join("stop").exists() {
            assert!(!task.is_finished());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    tokio::time::timeout(SHUTDOWN_GRACE + Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
#[ignore = "dedicated GHA process contract with disposable PostgreSQL"]
async fn collector_process_persists_active_revision_and_restarts_without_reclaim() {
    use crate::plugin::service_data::tests::{service_data_component, service_data_manifest};
    let database_url = std::env::var("MTC_TEST_POSTGRES_URL").expect("PG fixture required");
    let admin = sqlx::PgPool::connect(&database_url).await.unwrap();
    let id = Uuid::now_v7().simple().to_string();
    // SQL identifiers contain only this fixed prefix and UUID hex; grants use
    // binary-owned capability constants. No external strings enter fixture DDL.
    let name = format!("collector_{id}");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    let mut url = url::Url::parse(&database_url).unwrap();
    url.set_path(&format!("/{name}"));
    let db = crate::db::Database::connect(url.as_str()).await.unwrap();
    db.migrate().await.unwrap();
    let sql = sqlx::PgPool::connect(url.as_str()).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let plugins = root.join("plugins");
    let package = plugins.join("service-data-fixture");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(package.join("collector.wasm"), service_data_component(0, 0)).unwrap();
    let mut manifest = service_data_manifest();
    manifest["contributions"]["service_data"][0]["cache_ttl_seconds"] = serde_json::json!(3600);
    std::fs::write(
        package.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    std::fs::write(package.join(".mtc-oci-install.json"), serde_json::to_vec(&serde_json::json!({"format_version":1,"source":"ghcr.io/example/synthetic-collector","digest":format!("sha256:{}", "a".repeat(64)),"signature_policy":"cosign-public-key"})).unwrap()).unwrap();
    let runtime = PluginRuntime::load(plugins.to_str(), db.clone()).unwrap();
    let identities = runtime.package_identities();
    let grants = runtime
        .manifests()
        .into_iter()
        .map(|manifest| {
            let grant = PluginGrant {
                version: manifest.version.clone(),
                capabilities: manifest.capabilities.clone(),
                manifest_digest: manifest_digest(&manifest).unwrap(),
                identity: identities[&manifest.id].clone(),
            };
            (manifest.id, vec![grant])
        })
        .collect();
    let inventory = BTreeMap::from([(
        "fixture".to_owned(),
        PreinstalledInventory {
            root: plugins,
            grants,
        },
    )]);
    std::fs::write(
        root.join("inventory.json"),
        serde_json::to_vec(&inventory).unwrap(),
    )
    .unwrap();
    let authority = ApplicationPlugins::new(
        db.clone(),
        inventory,
        &PluginRuntime::load(None, db.clone()).unwrap(),
    )
    .unwrap();
    let revision = authority
        .publish(
            PublishApplicationPlugin {
                inventory_id: "fixture".into(),
                expected_revision: 0,
            },
            "fixture-publish",
        )
        .await
        .unwrap();
    assert_eq!(revision.revision, 1);
    sqlx::query("CREATE TABLE collector_sentinel (value bigint NOT NULL)")
        .execute(&sql)
        .await
        .unwrap();
    sqlx::query("INSERT INTO collector_sentinel VALUES (73)")
        .execute(&sql)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {name} LOGIN PASSWORD 'synthetic-only'"
    )))
    .execute(&admin)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA public TO {name}"
    )))
    .execute(&sql)
    .await
    .unwrap();
    for requirement in crate::db::capability::permissions::requirements(
        crate::db::capability::CapabilityRole::PluginCollector,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT {} ON {} TO {name}",
            requirement.operations.join(","),
            requirement.table
        )))
        .execute(&sql)
        .await
        .unwrap();
    }
    url.set_username(&name).unwrap();
    url.set_password(Some("synthetic-only")).unwrap();
    let restricted = sqlx::PgPool::connect(url.as_str()).await.unwrap();
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT has_table_privilege('request_records','UPDATE')")
            .fetch_one(&restricted)
            .await
            .unwrap()
    );
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT has_table_privilege('collector_sentinel','UPDATE')")
            .fetch_one(&restricted)
            .await
            .unwrap()
    );
    let mut previous = None;
    for restart in 0..2 {
        let _ = std::fs::remove_file(root.join("stop"));
        let _ = std::fs::remove_file(root.join("ready"));
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "worker::plugin_collector_process_tests::collector_process_child",
                "--nocapture",
            ])
            .env("MTC_COLLECTOR_FIXTURE_ROOT", root)
            .env("MTC_COLLECTOR_FIXTURE_DATABASE", url.as_str())
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                assert!(child.try_wait().unwrap().is_none(),"collector child exited before ready");
                let snapshot:Option<(i64,String,i64,i64,String)> = sqlx::query_as("SELECT runtime_revision,data_json,last_attempt_at,fetched_at,endpoint_revision FROM plugin_service_data_snapshots WHERE plugin_id='service-data-fixture' AND endpoint_id='health' AND data_json IS NOT NULL").fetch_optional(&sql).await.unwrap();
                if root.join("ready").exists() && let Some(snapshot) = snapshot {
                    assert_eq!(snapshot.0,1);
                    assert_eq!(serde_json::from_str::<serde_json::Value>(&snapshot.1).unwrap()["status"],"healthy");
                    if restart == 1 {
                        tokio::time::sleep(PLUGIN_SERVICE_DATA_INTERVAL + Duration::from_millis(250)).await;
                        let current:(i64,String,i64,i64,String) = sqlx::query_as("SELECT runtime_revision,data_json,last_attempt_at,fetched_at,endpoint_revision FROM plugin_service_data_snapshots WHERE plugin_id='service-data-fixture' AND endpoint_id='health'").fetch_one(&sql).await.unwrap();
                        assert_eq!(Some(&current),previous.as_ref(),"restart reclaimed a fresh snapshot");
                    }
                    previous=Some(snapshot);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await.unwrap();
        assert!(child.try_wait().unwrap().is_none());
        std::fs::write(root.join("stop"), b"stop").unwrap();
        tokio::time::timeout(SHUTDOWN_GRACE + Duration::from_secs(5), async {
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT value FROM collector_sentinel")
                .fetch_one(&sql)
                .await
                .unwrap(),
            73
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM plugin_service_data_snapshots")
                .fetch_one(&sql)
                .await
                .unwrap(),
            1
        );
    }
    restricted.close().await;
    drop(authority);
    drop(runtime);
    db.close().await;
    sql.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    eprintln!(
        "collector process evidence: active revision=1; restricted role; durable snapshot; two foreground processes; unchanged claim timestamps; sentinel=73"
    );
}
