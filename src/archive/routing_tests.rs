use super::{routing::BoundObjectBackend, tests::memory_store};
use bytes::Bytes;
use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};
use std::sync::Arc;
use uuid::Uuid;

impl super::ArchiveStore {
    pub(crate) fn cutover_for_test(&self) -> Self {
        super::cutover::split_memory(self)
    }

    pub(crate) fn writer_memory_for_test() -> Self {
        let mut store = Self::bound_object_memory_for_test();
        let cache = BoundObjectBackend {
            store: Arc::new(InMemory::new()),
            identity: "c".repeat(64),
        };
        let durable = &store.bound_objects.as_ref().unwrap().identity;
        let rules = serde_json::json!({
            "version":1, "rules":[], "staging_rollout":"writer",
            "defaults":{"cas_backend_identity":durable, "staging_backend_identity":cache.identity}
        });
        store.write_rules = Arc::new(
            super::routing::ArchiveWriteRules::parse_backends(
                Some(&rules.to_string()),
                Some(durable),
                Some(&cache.identity),
            )
            .unwrap(),
        );
        store.staging_objects = Some(cache);
        store
    }
}

fn reader_and_legacy_bridge()
-> Result<(super::ArchiveStore, super::ArchiveStore), crate::error::AppError> {
    let mut current = super::ArchiveStore::writer_memory_for_test();
    let durable = current.bound_objects.as_ref().unwrap().identity.as_str();
    let cache = &current.staging_objects.as_ref().unwrap().identity;
    let mut rules = serde_json::json!({
        "version":1, "rules":[], "staging_rollout":"reader",
        "defaults":{"cas_backend_identity":durable, "staging_backend_identity":durable}
    });
    let parse = |rules: &serde_json::Value| {
        super::routing::ArchiveWriteRules::parse_backends(
            Some(&rules.to_string()),
            Some(durable),
            Some(cache),
        )
    };
    current.write_rules = Arc::new(parse(&rules)?);
    assert_eq!(current.root_backend_identity()?, Some(durable));
    let mut bridge = current.clone();
    rules["defaults"]["legacy_root_writes"] = true.into();
    bridge.write_rules = Arc::new(parse(&rules)?);
    Ok((current, bridge))
}

#[tokio::test]
async fn legacy_root_bridge_keeps_qualified_bodies_and_reads_both_root_generations()
-> Result<(), crate::error::AppError> {
    let (current, bridge) = reader_and_legacy_bridge()?;
    let durable = current.bound_objects.as_ref().unwrap().identity.as_str();
    assert!(bridge.staging_writer().is_none());
    let mut writers = bridge.root_sources().filter(|source| source.writer);
    assert!(Arc::ptr_eq(&writers.next().unwrap().store, &bridge.inner));
    assert!(writers.next().is_none());

    let tenant = Uuid::now_v7();
    let id = Uuid::now_v7();
    let bytes = Bytes::from_static(b"content");
    let body = bridge.put_tenant_content(tenant, bytes.clone()).await?;
    let (identity, key) = super::routing::split(&body.object_locator)?.unwrap();
    assert_eq!(identity, durable);
    assert!(matches!(
        bridge.inner.head(&Path::from(key)).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let attempt = bridge.new_response_staging_key(id, None)?;
    assert_eq!(attempt.backend_identity_text().as_deref(), Some(durable));
    let mut upload = bridge
        .start_writer(&format!("{}/body", attempt.canonical_prefix()))
        .await?;
    upload.write(bytes.clone()).await?;
    let staged = upload.finish_staged().await?;
    assert_eq!(
        bridge.promote_staged_text_to_cas(tenant, &staged).await?,
        body
    );

    let path = Path::from(format!("tenants/{tenant}/raw/v1/{id}/request.json"));
    bridge
        .publish_raw_capture(tenant, id, "request", &body)
        .await?;
    bridge.inner.head(&path).await?;
    assert!(matches!(
        current.root_writer()?.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    current
        .publish_raw_capture(tenant, id, "response", &body)
        .await?;
    current
        .root_writer()?
        .head(&Path::from(format!(
            "tenants/{tenant}/raw/v1/{id}/response.json"
        )))
        .await?;
    for (reader, side) in [(&current, "request"), (&bridge, "response")] {
        assert_eq!(
            reader.raw_capture_reference(tenant, id, side).await?,
            Some(body.clone())
        );
    }
    let label = bridge
        .put_terminal_receipt("old", id, bytes.clone())
        .await?;
    assert_eq!(label, format!("terminal-receipts/v1/old/{id}.json"));
    assert_eq!(
        current.terminal_receipt_at("old", id).await?,
        Some((label, bytes))
    );
    Ok(())
}

#[tokio::test]
async fn original_worker_pins_only_roots_and_keeps_bare_staging_recoverable()
-> Result<(), crate::error::AppError> {
    let current = super::ArchiveStore::bound_object_memory_for_test();
    let mut worker = current.clone();
    let tenant = Uuid::now_v7();
    let id = Uuid::now_v7();
    let bytes = Bytes::from_static(b"content");
    let attempt = current.new_response_staging_key(id, None)?;
    assert!(attempt.backend_identity_text().is_none());
    let mut upload = current
        .start_writer(&format!("{}/body", attempt.canonical_prefix()))
        .await?;
    upload.write(bytes.clone()).await?;
    let staged = upload.finish_staged().await?;

    worker.pin_original_worker_roots()?;
    assert!(worker.original_worker_roots());
    assert!(!worker.legacy_root_bridge());
    assert!(Arc::ptr_eq(&worker.root_writer()?, &worker.inner));
    assert!(current.root_backend_identity()?.is_some());
    assert!(
        worker
            .new_response_staging_key(id, None)?
            .backend_identity_text()
            .is_none()
    );
    let promoted = worker.promote_staged_text_to_cas(tenant, &staged).await?;
    assert!(super::routing::split(&promoted.object_locator)?.is_none());
    let body = worker.put_tenant_content(tenant, bytes.clone()).await?;
    let (identity, _) = super::routing::split(&body.object_locator)?.unwrap();
    assert_eq!(Some(identity), current.cas_backend_identity()?);

    worker
        .publish_raw_capture(tenant, id, "request", &body)
        .await?;
    let root = format!("tenants/{tenant}/raw/v1/{id}/request.json");
    let label = worker
        .put_terminal_receipt("old", id, bytes.clone())
        .await?;
    assert_eq!(label, format!("terminal-receipts/v1/old/{id}.json"));
    for key in [&root, &label] {
        let path = Path::from(key.as_str());
        worker.inner.head(&path).await?;
        assert!(matches!(
            current.root_writer()?.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    let mut control = current;
    control.write_rules = Arc::default();
    assert_eq!(
        control.terminal_receipt_at("old", id).await?,
        Some((label, bytes))
    );
    assert_eq!(
        control.raw_capture_reference(tenant, id, "request").await?,
        Some(body)
    );
    assert!(control.pin_original_worker_roots().is_err());
    assert!(
        super::ArchiveStore::writer_memory_for_test()
            .pin_original_worker_roots()
            .is_err()
    );
    worker.set_write_defaults_for_test(None, Some(true));
    assert!(worker.pin_original_worker_roots().is_err());
    Ok(())
}

#[tokio::test]
async fn bridge_control_health_cannot_satisfy_a_writer_probe() {
    use crate::config::{Config, RuntimeRole};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let (_, bridge) = reader_and_legacy_bridge().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("readiness.db").display()
    );
    let mut state = crate::AppState::initialize_for_maintenance(Config::for_test(url))
        .await
        .unwrap();
    state.archive = bridge.clone();
    let control = crate::api::router_for_role(state.clone(), RuntimeRole::Control);
    for path in ["/ui-assets/service-status", "/readyz"] {
        let response = control
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert!(response.status().is_success());
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["status"],
            "ready"
        );
    }
    let before = bridge.readiness_metrics();
    for operation in ["head", "list"] {
        assert!(before.contains(&format!(
            "operation=\"{operation}\",outcome=\"success\"}} 1"
        )));
    }
    for operation in ["multipart_start", "put", "delete"] {
        assert!(before.contains(&format!(
            "operation=\"{operation}\",outcome=\"success\"}} 0"
        )));
    }
    // Clones share both cache layers, but a reader's success is not a write proof.
    let writer = crate::api::router_for_role(state, RuntimeRole::Gateway);
    let response = writer
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert!(response.status().is_success());
    let after = bridge.readiness_metrics();
    for operation in [
        "multipart_start",
        "multipart_part",
        "multipart_complete",
        "get",
        "read",
        "content",
        "delete",
    ] {
        assert!(after.contains(&format!(
            "operation=\"{operation}\",outcome=\"success\"}} 1"
        )));
    }
}

#[test]
fn legacy_root_bridge_rejects_frozen_or_unqualified_placement() {
    let durable = "a".repeat(64);
    let cache = "c".repeat(64);
    let parse = |rules: &serde_json::Value| {
        super::routing::ArchiveWriteRules::parse_backends(
            Some(&rules.to_string()),
            Some(&durable),
            Some(&cache),
        )
    };
    let mut rules = serde_json::json!({
        "version":1, "rules":[],
        "defaults":{"cas_backend_identity":durable, "staging_backend_identity":cache}
    });
    assert!(parse(&rules).is_ok());
    rules["defaults"]["legacy_root_writes"] = true.into();
    assert!(parse(&rules).is_err());
    rules["staging_rollout"] = "writer".into();
    assert!(parse(&rules).is_err());
    rules["staging_rollout"] = "reader".into();
    rules["defaults"]["staging_backend_identity"] = serde_json::Value::Null;
    assert!(parse(&rules).is_err());
    rules["defaults"]["cas_backend_identity"] = serde_json::Value::Null;
    assert!(parse(&rules).is_err());
}

#[tokio::test]
async fn staging_rollout_requires_explicit_mode_and_keeps_legacy_root() {
    use crate::config::{ArchiveBackend, ArchiveObjectS3Config, Config};
    let mut config = Config::for_test("sqlite::memory:".to_owned());
    config.archive_backend = ArchiveBackend::S3;
    config.s3_endpoint = Some("https://legacy.invalid".into());
    config.s3_bucket = Some("legacy".into());
    config.archive_staging_s3 = Some(ArchiveObjectS3Config {
        endpoint: "https://cache.invalid".into(),
        bucket: "temporary".into(),
        region: "us-east-1".into(),
        access_key: "fixture".into(),
        secret_key: "fixture".into(),
        allow_http: false,
    });
    assert!(super::ArchiveStore::from_config(&config).await.is_err());
    config.archive_response_write_rules =
        Some(r#"{"version":1,"rules":[],"staging_rollout":"reader"}"#.into());
    let reader = super::ArchiveStore::from_config(&config).await.unwrap();
    assert!(reader.legacy_staging.is_none());
    assert!(reader.staging_writer().is_none());
    let id = &reader.staging_objects.as_ref().unwrap().identity;
    config.archive_response_write_rules = Some(
        serde_json::json!({
            "version":1, "rules":[], "staging_rollout":"writer",
            "defaults":{"staging_backend_identity":id}
        })
        .to_string(),
    );
    let writer = super::ArchiveStore::from_config(&config).await.unwrap();
    assert!(writer.legacy_staging.is_none());
    assert_eq!(&writer.staging_writer().unwrap().identity, id);
    assert!(writer.cas_backend_identity().unwrap().is_none());

    let mut active = config.archive_staging_s3.clone().unwrap();
    active.bucket = "durable".into();
    active.endpoint = "https://durable.invalid".into();
    let mut historical = active.clone();
    historical.bucket = "historical".into();
    config.archive_historical_object_s3 = Some(historical);
    config.archive_object_s3 = Some(active);
    super::backend::set_backend_defaults_for_test(&mut config, true, true);
    let mut rules: serde_json::Value =
        serde_json::from_str(config.archive_response_write_rules.as_ref().unwrap()).unwrap();
    let mut bridge = config.clone();
    let mut bridge_rules = rules.clone();
    bridge_rules["staging_rollout"] = "reader".into();
    bridge_rules["defaults"]["legacy_root_writes"] = true.into();
    bridge.archive_response_write_rules = Some(bridge_rules.to_string());
    bridge.run_migrations_on_start = true;
    bridge.database_url = "invalid://must-not-open".into();
    assert!(matches!(
        crate::AppState::initialize_for_role(bridge, crate::config::RuntimeRole::Control).await,
        Err(crate::InitializationError::ReaderMigration)
    ));
    rules["staging_rollout"] = "frozen_reader".into();
    config.archive_response_write_rules = Some(rules.to_string());
    let frozen = super::ArchiveStore::from_config(&config).await.unwrap();
    assert!(frozen.legacy_staging_frozen());
    assert!(frozen.staging_writer().is_none());
    let key = frozen
        .new_response_staging_key(Uuid::now_v7(), None)
        .unwrap();
    let durable = frozen.bound_objects.as_ref().unwrap().identity.as_str();
    assert_eq!(key.backend_identity_text().as_deref(), Some(durable));
    assert_eq!(frozen.root_backend_identity().unwrap(), Some(durable));
    assert_eq!(frozen.cas_backend_identity().unwrap(), Some(durable));
    let fresh = format!("{}/body", key.canonical_prefix());
    assert!(Arc::ptr_eq(
        frozen.resolve(&fresh).unwrap().0,
        &frozen.bound_objects.as_ref().unwrap().store
    ));
    for (previous, expected) in [
        (&reader, frozen.legacy_staging.as_ref().unwrap()),
        (&writer, &frozen.staging_objects.as_ref().unwrap().store),
    ] {
        let prior = previous
            .new_response_staging_key(Uuid::now_v7(), None)
            .unwrap();
        let path = format!("{}/body", prior.canonical_prefix());
        assert!(Arc::ptr_eq(frozen.resolve_read(&path).unwrap().0, expected));
        assert!(frozen.resolve(&path).is_err());
        assert!(frozen.resolve_staging_cleanup(&path).is_err());
    }
    for (name, value) in [
        ("legacy_root_writes", true.into()),
        ("staging_backend_identity", serde_json::Value::Null),
        ("staging_backend_identity", serde_json::json!(id)),
        ("cas_backend_identity", serde_json::Value::Null),
    ] {
        let mut invalid = rules.clone();
        invalid["defaults"][name] = value;
        config.archive_response_write_rules = Some(invalid.to_string());
        assert!(super::ArchiveStore::from_config(&config).await.is_err());
    }
    let mut cleanup = rules.clone();
    cleanup["historical_staging_cleanup_identity"] =
        serde_json::json!(frozen.historical_objects.as_ref().unwrap().identity);
    config.archive_response_write_rules = Some(cleanup.to_string());
    assert!(super::ArchiveStore::from_config(&config).await.is_err());
    config.archive_staging_s3 = None;
    config.archive_response_write_rules = Some(rules.to_string());
    assert!(super::ArchiveStore::from_config(&config).await.is_err());
}

#[tokio::test]
async fn staging_rollout_reads_both_generations_without_moving_the_root() {
    use super::routing::ArchiveWriteRules;
    let old = memory_store();
    let mut reader = old.clone();
    let id = "c".repeat(64);
    reader.staging_objects = Some(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: id.clone(),
    });
    let read = r#"{"version":1,"rules":[],"staging_rollout":"reader"}"#;
    let write = serde_json::json!({
        "version":1, "rules":[], "staging_rollout":"writer",
        "defaults":{"staging_backend_identity":id}
    })
    .to_string();
    let parse = |input: &str| ArchiveWriteRules::parse_backends(Some(input), None, Some(&id));
    assert!(ArchiveWriteRules::parse(Some(read), None).is_err());
    assert!(parse(&write.replace("writer", "reader")).is_err());
    assert!(parse(&read.replace("reader", "writer")).is_err());
    reader.write_rules = Arc::new(parse(read).unwrap());
    let mut writer = reader.clone();
    writer.write_rules = Arc::new(parse(&write).unwrap());
    let owner = Uuid::now_v7();
    let bare = reader.new_response_staging_key(owner, None).unwrap();
    let fresh = writer.new_response_staging_key(owner, None).unwrap();
    assert!(bare.backend_identity_text().is_none());
    assert_eq!(fresh.backend_identity_text().as_deref(), Some(id.as_str()));
    assert!(reader.validate_staging_key(fresh).is_ok());
    assert!(reader.select_staging_key(fresh).is_err());
    let old_path = format!("{}/body", bare.canonical_prefix());
    let new_path = format!("{}/body", fresh.canonical_prefix());
    let (store, path) = reader.resolve(&old_path).unwrap();
    assert!(Arc::ptr_eq(store, &old.inner));
    store
        .put(&path, Bytes::from_static(b"old").into())
        .await
        .unwrap();
    let (store, path) = writer.resolve(&new_path).unwrap();
    store
        .put(&path, Bytes::from_static(b"new").into())
        .await
        .unwrap();
    assert_eq!(writer.get(&old_path).await.unwrap(), "old");
    assert_eq!(reader.get(&new_path).await.unwrap(), "new");
    assert!(reader.resolve(&new_path).is_err());
    assert!(reader.resolve_staging_cleanup(&new_path).is_err());
    let tenant = Uuid::now_v7();
    let staged = super::StagedArchiveObject {
        object_locator: new_path,
        blake3_digest: blake3::hash(b"new").to_hex().to_string(),
        size_bytes: 3,
    };
    let cas = reader
        .promote_staged_text_to_cas(tenant, &staged)
        .await
        .unwrap();
    assert_eq!(old.get(&cas.object_locator).await.unwrap(), "new");
}

#[tokio::test]
async fn cutover_rejects_same_bucket_even_with_different_signing_regions() {
    use crate::config::{ArchiveBackend, ArchiveObjectS3Config, Config};
    let mut config = Config::for_test("sqlite::memory:".to_owned());
    config.archive_backend = ArchiveBackend::S3;
    config.s3_endpoint = Some("https://legacy.invalid".into());
    config.s3_bucket = Some("legacy".into());
    let mut settings = ArchiveObjectS3Config {
        endpoint: "https://archive.invalid".into(),
        bucket: "shared".into(),
        region: "us-east-1".into(),
        access_key: "fixture".into(),
        secret_key: "fixture".into(),
        allow_http: false,
    };
    config.archive_object_s3 = Some(settings.clone());
    settings.region = "us-west-2".into();
    config.archive_staging_s3 = Some(settings.clone());
    assert!(matches!(
        super::ArchiveStore::from_config(&config).await,
        Err(crate::error::AppError::Storage {
            code: "archive_split_backend_invalid",
            ..
        })
    ));
    config.archive_staging_s3 = None;
    config.archive_historical_object_s3 = Some(settings);
    assert!(matches!(
        super::ArchiveStore::from_config(&config).await,
        Err(crate::error::AppError::Storage {
            code: "archive_historical_backend_identity_duplicate",
            ..
        })
    ));
}

#[tokio::test]
async fn cutover_keeps_bare_staging_readable_but_never_retires_it() {
    use super::staging::ArchiveStagingObjectStore;
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    let old = memory_store();
    let archive = super::cutover::split_memory(&old);
    let key = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(Uuid::now_v7()),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    let locator = format!("{}/body", key.canonical_prefix());
    let path = Path::from(locator.as_str());
    let cache = &archive.staging_objects.as_ref().unwrap().store;
    old.inner
        .put(&path, Bytes::from_static(b"old").into())
        .await
        .unwrap();
    archive
        .inner
        .put(&path, Bytes::from_static(b"new").into())
        .await
        .unwrap();
    cache
        .put(&path, Bytes::from_static(b"cache").into())
        .await
        .unwrap();
    assert_eq!(archive.get(&locator).await.unwrap(), "old");
    assert!(archive.delete(&locator).await.is_err());
    for prefix in [
        locator.as_str(),
        &key.canonical_prefix(),
        "staging/proxy",
        "staging",
        "stores/staging",
        "stores",
    ] {
        assert!(archive.delete_prefix(prefix).await.is_err(), "{prefix}");
    }
    assert_eq!(archive.get(&locator).await.unwrap(), "old");
    assert_eq!(
        archive
            .inner
            .get(&path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        "new"
    );
    // Both exact and whole-attempt retries must stop before the physical
    // delete, even with a writable backend and a valid cleanup key.
    assert!(
        archive
            .delete_and_verify_archive_staging_object(key, &locator)
            .await
            .is_err()
    );
    assert!(archive.delete_archive_staging_segment(key).await.is_err());
    assert!(!archive.archive_staging_segment_is_empty(key).await.unwrap());
    assert_eq!(archive.get(&locator).await.unwrap(), "old");

    // The original, unsplit store still owns its physical segment only.
    assert!(
        old.delete_and_verify_archive_staging_object(key, &locator)
            .await
            .unwrap()
    );
    assert!(archive.get(&locator).await.is_err());
    old.inner
        .put(&path, Bytes::from_static(b"old").into())
        .await
        .unwrap();
    assert!(!archive.archive_staging_segment_is_empty(key).await.unwrap());
    old.delete_archive_staging_segment(key).await.unwrap();
    assert!(archive.archive_staging_segment_is_empty(key).await.unwrap());
    assert!(matches!(
        old.inner.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(
        archive
            .inner
            .get(&path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        "new"
    );
    assert_eq!(
        cache.get(&path).await.unwrap().bytes().await.unwrap(),
        "cache"
    );
}

#[tokio::test]
async fn existing_raw_capture_can_replay_after_qualified_backend_rotation() {
    let mut archive = super::ArchiveStore::bound_object_memory_for_test();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let body = Bytes::from_static(b"captured request");
    let original = archive
        .put_tenant_content(tenant, body.clone())
        .await
        .unwrap();
    archive
        .publish_raw_capture(tenant, request, "request", &original)
        .await
        .unwrap();

    archive.historical_objects = archive.bound_objects.replace(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: "b".repeat(64),
    });
    archive.set_write_defaults_for_test(Some(true), None);
    // The same bytes are also present in the active store after rotation.
    archive.put_tenant_content(tenant, body).await.unwrap();
    assert_eq!(
        archive
            .verified_published_raw_capture(tenant, request, "request", &original)
            .await
            .unwrap(),
        Some(original.clone())
    );
    archive
        .publish_raw_capture(tenant, request, "request", &original)
        .await
        .unwrap();
    let new_request = Uuid::now_v7();
    assert!(
        archive
            .publish_raw_capture(tenant, new_request, "request", &original)
            .await
            .is_err()
    );
    assert!(
        archive
            .raw_capture_reference(tenant, new_request, "request")
            .await
            .unwrap()
            .is_none()
    );

    let (_, key) = super::routing::split(&original.object_locator)
        .unwrap()
        .unwrap();
    archive
        .historical_objects
        .as_ref()
        .unwrap()
        .store
        .delete(&Path::from(key))
        .await
        .unwrap();
    assert!(
        archive
            .verified_published_raw_capture(tenant, request, "request", &original)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn historical_qualified_cas_is_exact_and_read_only() {
    use futures_util::TryStreamExt;

    let mut archive = super::ArchiveStore::bound_object_memory_for_test();
    let historical = Arc::new(InMemory::new());
    let historical_identity = "b".repeat(64);
    archive.historical_objects = Some(BoundObjectBackend {
        store: historical.clone(),
        identity: historical_identity.clone(),
    });
    let body = Bytes::from_static(b"canonical");
    let canonical = archive
        .put_tenant_content(Uuid::now_v7(), body.clone())
        .await
        .unwrap();
    let locator = canonical.object_locator.as_str();
    let (active_identity, key) = super::routing::split(locator).unwrap().unwrap();
    assert_eq!(active_identity, "a".repeat(64));
    let historical_locator = format!("stores/training/{historical_identity}/{key}");
    let path = Path::from(key);
    archive
        .inner
        .put(&path, Bytes::from_static(b"primary").into())
        .await
        .unwrap();
    historical
        .put(&path, Bytes::from_static(b"historical").into())
        .await
        .unwrap();
    for (location, expected) in [
        (key, &b"primary"[..]),
        (&historical_locator, &b"historical"[..]),
        (locator, body.as_ref()),
    ] {
        assert_eq!(
            archive.head_size(location).await.unwrap(),
            expected.len() as u64
        );
        let download = archive.open_stream(location, None).await.unwrap();
        let bytes: Vec<Bytes> = download.stream.try_collect().await.unwrap();
        assert_eq!(bytes.concat(), expected);
        assert_eq!(archive.get(location).await.unwrap().as_ref(), expected);
    }
    let wrong = format!("stores/training/{}/{key}", "c".repeat(64));
    assert!(archive.open_stream(&wrong, None).await.is_err());
    assert!(archive.resolve(&historical_locator).is_err());
    let historical_default = serde_json::json!({
        "version": 1, "rules": [], "defaults": {"cas_backend_identity": historical_identity}
    });
    assert!(
        archive
            .set_response_write_rules_for_test(Some(&historical_default.to_string()))
            .is_err()
    );

    let configured = archive.historical_objects.take();
    assert!(
        archive
            .open_stream(&historical_locator, None)
            .await
            .is_err()
    );
    archive.historical_objects = configured;
    historical.delete(&path).await.unwrap();
    assert!(
        !archive
            .source_object_exists(&historical_locator)
            .await
            .unwrap()
    );
    assert!(
        archive
            .open_stream(&historical_locator, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn qualified_cas_reads_preserve_backend_tenant_and_stream_integrity() {
    let mut archive = memory_store();
    let tenant = Uuid::now_v7();
    let legacy = archive
        .put_tenant_content(tenant, Bytes::from_static(b"legacy"))
        .await
        .unwrap();
    let training = Arc::new(InMemory::new());
    archive.bound_objects = Some(BoundObjectBackend {
        store: training.clone(),
        identity: "a".repeat(64),
    });
    archive.set_write_defaults_for_test(Some(true), None);
    let object = archive
        .put_tenant_content(tenant, Bytes::from_static(b"training body"))
        .await
        .unwrap();
    assert!(object.object_locator.starts_with("stores/training/"));
    assert_eq!(
        archive
            .get_tenant_content(tenant, &legacy, 100)
            .await
            .unwrap(),
        "legacy"
    );
    assert_eq!(
        archive
            .get_tenant_content(tenant, &object, 100)
            .await
            .unwrap(),
        "training body"
    );
    assert!(
        archive
            .get_tenant_content(Uuid::now_v7(), &object, 100)
            .await
            .is_err()
    );
    assert_eq!(archive.head_size(&object.object_locator).await.unwrap(), 13);
    assert!(archive.delete(&object.object_locator).await.is_err());
    assert!(archive.delete_prefix(&object.object_locator).await.is_err());
    assert!(archive.start_writer(&object.object_locator).await.is_err());
    let (_, key) = super::routing::split(&object.object_locator)
        .unwrap()
        .unwrap();
    assert!(
        archive
            .source_object_exists(&legacy.object_locator)
            .await
            .unwrap()
    );
    assert!(
        archive
            .source_object_exists(&object.object_locator)
            .await
            .unwrap()
    );
    // Bare keys retain legacy meaning even when that key exists in training.
    assert!(!archive.source_object_exists(key).await.unwrap());
    let wrong_identity = object
        .object_locator
        .replacen(&"a".repeat(64), &"b".repeat(64), 1);
    assert!(archive.source_object_exists(&wrong_identity).await.is_err());
    assert!(
        archive
            .source_object_exists("stores/training/")
            .await
            .is_err()
    );
    // A same-key legacy object never substitutes for a missing training object.
    archive
        .inner
        .put(
            &Path::from(key),
            PutPayload::from_bytes(Bytes::from_static(b"training body")),
        )
        .await
        .unwrap();
    training.delete(&Path::from(key)).await.unwrap();
    assert!(
        !archive
            .source_object_exists(&object.object_locator)
            .await
            .unwrap()
    );
    assert!(archive.source_object_exists(key).await.unwrap());
    assert!(
        archive
            .get_tenant_content(tenant, &object, 100)
            .await
            .is_err()
    );
    archive.bound_objects = None;
    assert!(
        archive
            .source_object_exists(&object.object_locator)
            .await
            .is_err()
    );
    assert!(archive.source_object_exists(key).await.unwrap());
    assert!(archive.head_size(&object.object_locator).await.is_err());
    assert_eq!(
        archive
            .get_tenant_content(tenant, &legacy, 100)
            .await
            .unwrap(),
        "legacy"
    );
}

#[tokio::test]
async fn staging_remains_legacy_after_direct_cas_write_switch() {
    let mut archive = memory_store();
    archive.bound_objects = Some(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: "a".repeat(64),
    });
    archive.set_write_defaults_for_test(Some(true), None);
    let mut writer = archive.start_writer("staging/legacy-body").await.unwrap();
    writer.write(Bytes::from_static(b"staged")).await.unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let cas = archive
        .promote_staged_text_to_cas(Uuid::now_v7(), &staged)
        .await
        .unwrap();
    assert!(!cas.object_locator.starts_with("stores/"));
    assert_eq!(archive.get(&staged.object_locator).await.unwrap(), "staged");
}

#[test]
fn malformed_qualified_locations_are_rejected() {
    for key in [
        "stores/training/",
        "stores/training/no-hash/tenants/x",
        "stores/training/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/",
        "stores/training/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/stores/training/x",
    ] {
        assert!(super::routing::split(key).is_err(), "{key}");
    }
}

#[tokio::test]
async fn qualified_compressed_reads_and_cache_keys_keep_training_identity() {
    use futures_util::TryStreamExt;
    let mut archive = memory_store();
    let training = Arc::new(InMemory::new());
    let identity = "a".repeat(64);
    archive.bound_objects = Some(BoundObjectBackend {
        store: training.clone(),
        identity: identity.clone(),
    });
    let tenant = Uuid::now_v7();
    let mut writer = archive
        .start_compressed_writer("staging/compressed-old")
        .await
        .unwrap();
    writer
        .write(Bytes::from_static(b"compressed training content"))
        .await
        .unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let key = super::path::tenant_cas_location(tenant, &staged.blake3_digest, true).unwrap();
    let wire = archive
        .inner
        .get(&Path::from(staged.object_locator.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    training
        .put(&Path::from(key.as_str()), PutPayload::from_bytes(wire))
        .await
        .unwrap();
    let object = super::CasArchiveObject {
        object_locator: format!("stores/training/{identity}/{key}"),
        blake3_digest: staged.blake3_digest,
        size_bytes: staged.size_bytes,
    };
    assert_eq!(
        archive
            .get_tenant_content(tenant, &object, 100)
            .await
            .unwrap(),
        "compressed training content"
    );
    let range = archive
        .open_stream(&object.object_locator, Some(0..10))
        .await
        .unwrap();
    let chunks: Vec<Bytes> = range.stream.try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"compressed");
    let cache = memory_store();
    let key = cache
        .cache_original(&archive, tenant, &object)
        .await
        .unwrap();
    assert!(key.ends_with(&format!("/training-{identity}")));
    archive.bound_objects.as_mut().unwrap().identity = "b".repeat(64);
    assert!(archive.head_size(&object.object_locator).await.is_err());
}

#[tokio::test]
async fn cutover_retires_frozen_roots_without_rewriting_the_originals() {
    super::raw_capture::retirement_contracts::retire_complete_sources_contract(
        memory_store(),
        true,
    )
    .await;
}

#[tokio::test]
async fn cutover_keeps_old_roots_and_promotes_only_to_durable_cas() {
    super::cutover::exercise_split_promotion(
        super::ArchiveStore::bound_object_memory_for_test(),
        false,
    )
    .await;
}

#[tokio::test]
async fn frozen_reader_promotes_on_durable_storage_without_legacy_mutations() {
    super::cutover::exercise_split_promotion(
        super::ArchiveStore::bound_object_memory_for_test(),
        true,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn training_cas_real_s3_configuration_and_reader() {
    let mut config = crate::config::Config::for_test("sqlite::memory:".to_owned());
    // This real-store contract checks multipart, readback and delete together.
    // The readiness tests cover the shorter production probe deadline separately.
    config.s3_timeouts.readiness_millis = config.s3_timeouts.request_millis;
    let required = |name| std::env::var(name).expect("RustFS fixture configuration");
    config.archive_object_s3 = Some(crate::config::ArchiveObjectS3Config {
        endpoint: required("MTC_RUSTFS_TEST_ENDPOINT"),
        bucket: required("MTC_RUSTFS_TEST_BUCKET"),
        region: "us-east-1".to_owned(),
        access_key: required("MTC_RUSTFS_TEST_ACCESS_KEY"),
        secret_key: required("MTC_RUSTFS_TEST_SECRET_KEY"),
        allow_http: true,
    });
    crate::archive::set_backend_defaults_for_test(&mut config, true, false);
    let archive = super::ArchiveStore::from_config(&config).await.unwrap();
    let tenant = Uuid::now_v7();
    let bytes = Bytes::from_static(b"training fixture plaintext");
    let reference = archive
        .put_tenant_content(tenant, bytes.clone())
        .await
        .unwrap();
    assert!(reference.object_locator.starts_with("stores/training/"));
    let reader = super::ArchiveStore::from_config(&config).await.unwrap();
    assert_eq!(
        reader
            .get_tenant_content(tenant, &reference, 100)
            .await
            .unwrap(),
        bytes
    );
    // Exercise actual S3 multipart and copy-if-not-exists on the configured
    // training backend; staged ownership remains fixed if defaults change.
    let mut staged_config = config.clone();
    crate::archive::set_backend_defaults_for_test(&mut staged_config, true, true);
    let staged_archive = super::ArchiveStore::from_config(&staged_config)
        .await
        .unwrap();
    let key = crate::archive_staging::ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    let key = staged_archive.select_staging_key(key).unwrap();
    let mut writer = staged_archive
        .start_compressed_writer(&format!("{}/body", key.canonical_prefix()))
        .await
        .unwrap();
    writer.write(bytes.clone()).await.unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let cas = reader
        .promote_staged_text_to_cas(tenant, &staged)
        .await
        .unwrap();
    assert_eq!(
        reader.get_tenant_content(tenant, &cas, 100).await.unwrap(),
        bytes
    );
    reader.delete_archive_staging_segment(key).await.unwrap();
    assert!(reader.archive_staging_segment_is_empty(key).await.unwrap());
    assert_eq!(
        reader.get_tenant_content(tenant, &cas, 100).await.unwrap(),
        bytes
    );
    let mut changed = config.clone();
    changed
        .archive_object_s3
        .as_mut()
        .unwrap()
        .bucket
        .push_str("-changed");
    assert!(super::ArchiveStore::from_config(&changed).await.is_err());
    changed.archive_response_write_rules = None;
    let wrong = super::ArchiveStore::from_config(&changed).await.unwrap();
    assert!(wrong.head_size(&reference.object_locator).await.is_err());
    super::cutover::exercise_split_promotion(archive, false).await;
}

#[tokio::test]
async fn typed_staging_keeps_durable_backend_through_writer_promotion_and_cleanup() {
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    let mut archive = super::ArchiveStore::bound_staging_memory_for_test();
    let bare = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(Uuid::now_v7()),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    // A persisted NULL identity remains primary even when fresh writes are bound.
    let historical = archive.validate_staging_key(bare).unwrap();
    assert!(historical.backend_identity.is_none());
    let (backend, _) = archive.resolve(&historical.canonical_prefix()).unwrap();
    assert!(std::sync::Arc::ptr_eq(backend, &archive.inner));
    let key = archive.select_staging_key(bare).unwrap();
    assert!(key.backend_identity.is_some());
    let location = format!("{}/body", key.canonical_prefix());
    let legacy = format!("{}/body", bare.canonical_prefix());
    archive
        .put(&legacy, Bytes::from_static(b"legacy twin"))
        .await
        .unwrap();
    let mut writer = archive.start_compressed_writer(&location).await.unwrap();
    // Switching defaults after multipart creation cannot move its object.
    archive.set_write_defaults_for_test(None, Some(false));
    archive.set_write_defaults_for_test(Some(false), None);
    writer
        .write(Bytes::from_static(b"training staged plaintext"))
        .await
        .unwrap();
    let staged = writer.finish_staged().await.unwrap();
    assert_eq!(staged.object_locator, format!("{location}.mtcz1"));
    assert_eq!(
        archive.get(&staged.object_locator).await.unwrap(),
        "training staged plaintext"
    );
    let cas = archive
        .promote_staged_text_to_cas(Uuid::now_v7(), &staged)
        .await
        .unwrap();
    assert!(cas.object_locator.starts_with("stores/training/"));
    assert!(
        archive
            .delete_prefix(&key.canonical_prefix())
            .await
            .is_err()
    );
    assert!(archive.delete(&staged.object_locator).await.is_err());
    archive.delete_archive_staging_segment(key).await.unwrap();
    assert!(archive.archive_staging_segment_is_empty(key).await.unwrap());
    assert_eq!(archive.get(&legacy).await.unwrap(), "legacy twin");
    assert_eq!(
        archive.get(&cas.object_locator).await.unwrap(),
        "training staged plaintext"
    );

    // The inverse cleanup must not delete a training twin either.
    archive
        .put(&location, Bytes::from_static(b"training twin"))
        .await
        .unwrap();
    archive.delete_archive_staging_segment(bare).await.unwrap();
    assert_eq!(archive.get(&location).await.unwrap(), "training twin");
    archive.bound_objects = None;
    assert!(archive.get(&location).await.is_err());
    assert!(archive.delete_archive_staging_segment(key).await.is_err());
}

#[tokio::test]
async fn rotated_staging_cleanup_requires_exact_opt_in_and_keeps_active_twins() {
    use super::ArchiveStagingObjectStore;
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    let mut archive = super::ArchiveStore::bound_staging_memory_for_test();
    let bare = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(Uuid::now_v7()),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    let key = archive.select_staging_key(bare).unwrap();
    let old = format!("{}/body", key.canonical_prefix());
    let sibling = format!("{}/other", key.canonical_prefix());
    archive
        .put(&old, Bytes::from_static(b"former"))
        .await
        .unwrap();
    archive
        .put(&sibling, Bytes::from_static(b"sibling"))
        .await
        .unwrap();
    archive.historical_objects = archive.bound_objects.replace(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: "b".repeat(64),
    });
    let active = bare.with_backend_identity(Some(&"b".repeat(64))).unwrap();
    let current = format!("{}/body", active.canonical_prefix());
    archive
        .put(&current, Bytes::from_static(b"current"))
        .await
        .unwrap();
    assert!(archive.delete_archive_staging_segment(key).await.is_err());
    assert_eq!(archive.get(&old).await.unwrap(), "former");
    assert!(
        archive
            .put(&old, Bytes::from_static(b"overwrite"))
            .await
            .is_err()
    );
    let rules = |id: &str| {
        serde_json::json!({
            "version":1,"rules":[],"historical_staging_cleanup_identity":id.repeat(64)
        })
        .to_string()
    };
    assert!(
        archive
            .set_response_write_rules_for_test(Some(&rules("b")))
            .is_err()
    );
    archive
        .set_response_write_rules_for_test(Some(&rules("a")))
        .unwrap();
    assert!(archive.resolve(&old).is_err());
    assert!(archive.validate_staging_key(key).is_err());
    assert!(
        archive
            .delete_and_verify_archive_staging_object(active, &old)
            .await
            .is_err()
    );
    assert!(
        archive
            .delete_and_verify_archive_staging_object(key, &old)
            .await
            .unwrap()
    );
    assert!(!archive.archive_staging_segment_is_empty(key).await.unwrap());
    archive.delete_archive_staging_segment(key).await.unwrap();
    assert!(archive.archive_staging_segment_is_empty(key).await.unwrap());
    assert_eq!(archive.get(&current).await.unwrap(), "current");
    archive.historical_objects = None;
    assert!(archive.archive_staging_segment_is_empty(key).await.is_err());
}

#[tokio::test]
async fn reaper_keeps_rotated_staging_while_request_points_to_it() {
    use crate::archive_staging::{
        ArchiveStagingIntentDigest, ArchiveStagingKey, ArchiveStagingLeaseOwner,
        ArchiveStagingOwner, ArchiveStagingPurpose, BeginArchiveStagingInput,
        BeginArchiveStagingResult,
    };
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("rotation.db").display()
    );
    let db = crate::db::Database::connect_with_max(&url, 4)
        .await
        .unwrap();
    db.migrate().await.unwrap();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    let mut archive = super::ArchiveStore::bound_staging_memory_for_test();
    let db = db.with_archive(archive.clone());
    let id = Uuid::now_v7();
    let key = archive
        .select_staging_key(
            ArchiveStagingKey::new(
                ArchiveStagingOwner::ProxyRequest(id),
                ArchiveStagingPurpose::Request,
                Uuid::now_v7(),
            )
            .unwrap(),
        )
        .unwrap();
    let locator = format!("{}/body", key.canonical_prefix());
    let BeginArchiveStagingResult::Created(lease) = db
        .begin_archive_staging_attempt(BeginArchiveStagingInput {
            key,
            intent_digest: ArchiveStagingIntentDigest::new("a".repeat(64)).unwrap(),
            lease_token: Uuid::now_v7(),
            lease_owner: ArchiveStagingLeaseOwner::new("writer").unwrap(),
        })
        .await
        .unwrap()
    else {
        panic!("fresh attempt expected")
    };
    archive
        .put(&locator, Bytes::from_static(b"referenced"))
        .await
        .unwrap();
    db.abandon_archive_staging_attempt(&lease).await.unwrap();
    sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, reservation_id) VALUES ($1,$2,$3,1,'openai','test',0,0,0,$4,$5)")
        .bind(id.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).bind(&locator).bind(Uuid::now_v7().to_string()).execute(&pool).await.unwrap();
    archive.historical_objects = archive.bound_objects.replace(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: "b".repeat(64),
    });
    let rules = serde_json::json!({"version":1,"rules":[],"historical_staging_cleanup_identity":"a".repeat(64)});
    archive
        .set_response_write_rules_for_test(Some(&rules.to_string()))
        .unwrap();
    let pass = crate::archive_reaper::ArchiveReaper::new(
        db.with_archive(archive.clone()),
        archive.clone(),
        ArchiveStagingLeaseOwner::new("reaper").unwrap(),
    )
    .reap_once()
    .await
    .unwrap();
    assert_eq!((pass.claimed, pass.cleaned), (1, 0));
    let reason:String=sqlx::query_scalar("SELECT last_error_code FROM archive_staging_attempts WHERE attempt_id=$1 AND state='cleanup_pending'").bind(key.attempt_id.to_string()).fetch_one(&pool).await.unwrap();
    assert_eq!(reason, "reference_present");
    assert_eq!(archive.get(&locator).await.unwrap(), "referenced");
}

#[tokio::test]
async fn staging_identity_and_typed_segments_are_fail_closed() {
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    let archive = super::ArchiveStore::bound_staging_memory_for_test();
    let key = ArchiveStagingKey::new(
        ArchiveStagingOwner::GenerationJob(Uuid::now_v7()),
        ArchiveStagingPurpose::Assets,
        Uuid::now_v7(),
    )
    .unwrap();
    let training_key = archive.select_staging_key(key).unwrap();
    let locator = format!("{}/asset", training_key.canonical_prefix());
    let wrong = locator.replacen(&"a".repeat(64), &"b".repeat(64), 1);
    assert!(archive.start_writer(&wrong).await.is_err());
    assert!(archive.put(&wrong, Bytes::new()).await.is_err());
    for malformed in [
        "stores/staging/",
        "stores/staging/no-hash/staging/proxy/x/request/y",
        "stores/staging/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/tenants/x",
    ] {
        assert!(archive.start_writer(malformed).await.is_err());
    }
    let mut writer = archive.start_writer(&locator).await.unwrap();
    writer
        .write(Bytes::from_static(b"must keep qualified locator"))
        .await
        .unwrap();
    // Generic finish would publish a bare location on the wrong backend.
    assert!(writer.finish().await.is_err());
}

#[tokio::test]
async fn streamed_legacy_body_uses_current_metadata_backend_and_survives_switchback() {
    let mut archive = memory_store();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let request_bytes = Bytes::from_static(br#"{"input":"legacy question"}"#);
    let response_bytes = Bytes::from_static(br#"{"object":"response","status":"incomplete","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial legacy answer"}]}]}"#);
    archive
        .put("legacy/request.json", request_bytes.clone())
        .await
        .unwrap();
    archive
        .put("legacy/response.json", response_bytes.clone())
        .await
        .unwrap();
    archive.bound_objects = Some(BoundObjectBackend {
        store: Arc::new(InMemory::new()),
        identity: "c".repeat(64),
    });
    archive.set_write_defaults_for_test(Some(true), None);
    let prepared = archive
        .prepare_session_body_streamed(
            tenant,
            request,
            crate::conversation::ConversationHints::default(),
            "legacy/request.json".into(),
            Some("legacy/response.json".into()),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!prepared.coverage_complete);
    let manifest = archive
        .get_semantic_manifest_streamed(tenant, &prepared.publication.manifest)
        .await
        .unwrap();
    assert_eq!(
        manifest.backend_identity.as_deref(),
        Some("c".repeat(64).as_str())
    );
    assert!(
        prepared
            .publication
            .manifest
            .object_locator
            .starts_with("stores/training/")
    );
    assert!(!manifest.coverage.observed_terminal);
    let mut documents = Vec::new();
    for atom in &prepared.atoms {
        let reference: super::ConversationBodyReference =
            serde_json::from_value(atom.content.clone()).unwrap();
        // Newly projected semantic bodies use the canonical CAS backend.
        assert!(
            reference
                .conversation_body_v1
                .object_locator
                .starts_with("stores/training/")
        );
        let bytes = archive
            .get_tenant_content(tenant, &reference.conversation_body_v1, 4096)
            .await
            .unwrap();
        documents.push(String::from_utf8(bytes.to_vec()).unwrap());
    }
    assert!(documents.iter().any(|d| d.contains("legacy question")));
    assert!(
        documents
            .iter()
            .any(|d| d.contains("partial legacy answer"))
    );
    archive.set_write_defaults_for_test(Some(false), None);
    let existing = archive
        .get_semantic_manifest_streamed(tenant, &prepared.publication.manifest)
        .await
        .unwrap();
    assert_eq!(existing.backend_identity, manifest.backend_identity);
    let legacy = archive
        .prepare_session_body_streamed(
            tenant,
            Uuid::now_v7(),
            crate::conversation::ConversationHints::default(),
            "legacy/request.json".into(),
            Some("legacy/response.json".into()),
            true,
        )
        .await
        .unwrap()
        .unwrap();
    let legacy_manifest = archive
        .get_semantic_manifest_streamed(tenant, &legacy.publication.manifest)
        .await
        .unwrap();
    assert_eq!(legacy_manifest.backend_identity, None);
    assert_eq!(
        archive.get("legacy/request.json").await.unwrap(),
        request_bytes
    );
    assert_eq!(
        archive.get("legacy/response.json").await.unwrap(),
        response_bytes
    );
}
