use bytes::Bytes;
use uuid::Uuid;

use super::tests::memory_store;

#[tokio::test]
async fn raw_roots_attempts_and_failures_follow_durable_not_staging() {
    use futures_util::TryStreamExt;
    use object_store::{ObjectStoreExt, path::Path};

    let old = memory_store();
    let archive = super::cutover::split_memory(&old);
    let durable = &archive.bound_objects.as_ref().unwrap().store;
    let cache = &archive.staging_objects.as_ref().unwrap().store;
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let body = archive
        .put_tenant_content(tenant, Bytes::from_static(b"capture"))
        .await
        .unwrap();
    let prefix = format!("tenants/{tenant}/raw/v1/{request}");
    let attempt = super::RawResponseAttempt {
        outbound_attempt: 2,
        subattempt: 1,
        upstream_account_id: Uuid::now_v7(),
        model_route_id: Uuid::now_v7(),
        status_code: 502,
    };
    for _ in 0..2 {
        for side in ["request", "response"] {
            archive
                .publish_raw_capture_failure(tenant, request, side)
                .await
                .unwrap();
            archive
                .publish_raw_capture(tenant, request, side, &body)
                .await
                .unwrap();
            assert!(
                archive
                    .raw_capture_failed(tenant, request, side)
                    .await
                    .unwrap()
            );
            assert_eq!(
                archive
                    .raw_capture_reference(tenant, request, side)
                    .await
                    .unwrap(),
                Some(body.clone())
            );
        }
        archive
            .publish_response_attempt_failure(tenant, request, attempt)
            .await
            .unwrap();
        archive
            .publish_response_attempt(tenant, request, attempt, &body)
            .await
            .unwrap();
    }
    let capture = archive
        .response_subattempt(tenant, request, 2, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capture.attempt, attempt);
    assert!(
        archive
            .response_attempt(tenant, request, 2)
            .await
            .unwrap()
            .is_none()
    );
    let changed = super::RawResponseAttempt {
        status_code: 503,
        ..attempt
    };
    assert!(
        archive
            .publish_response_attempt(tenant, request, changed, &body)
            .await
            .is_err()
    );
    let roots = archive
        .durable_roots()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(roots.len(), 6);
    let restored = super::ArchiveStore::bound_object_memory_for_test();
    let mut reader = restored.clone();
    reader.set_write_defaults_for_test(Some(false), None);
    for suffix in [
        "request.json",
        "response.json",
        "attempts/2/subattempts/1/response.json",
    ] {
        for tail in ["", ".failed"] {
            let key = format!("{prefix}/{suffix}{tail}");
            let path = Path::from(key.as_str());
            assert!(roots.contains(&key));
            let physical = Path::from(format!("archive-primary/v1/{key}"));
            let bytes = durable.get(&physical).await.unwrap().bytes().await.unwrap();
            for other in [&old.inner, cache, durable] {
                assert!(matches!(
                    other.head(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ));
            }
            assert_eq!(archive.get(&key).await.unwrap(), bytes);
            assert_eq!(archive.head_size(&key).await.unwrap(), bytes.len() as u64);
            assert!(archive.get_bounded(&key, bytes.len() - 1).await.is_err());
            restored
                .restore_durable_root(&key, bytes.clone())
                .await
                .unwrap();
            restored
                .restore_durable_root(&key, bytes.clone())
                .await
                .unwrap();
            assert_eq!(restored.get(&key).await.unwrap(), bytes);
            assert_eq!(reader.get(&key).await.unwrap(), bytes);
            assert!(restored.inner.head(&path).await.is_err());
        }
    }
    let mut listed = reader
        .durable_roots()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut expected = roots;
    listed.sort();
    expected.sort();
    assert_eq!(listed, expected);
}

#[tokio::test]
async fn pre_cutover_raw_replay_keeps_legacy_ownership_and_corruption_is_not_a_miss() {
    use object_store::{ObjectStoreExt, path::Path};
    let mut archive = super::ArchiveStore::bound_object_memory_for_test();
    archive.set_write_defaults_for_test(Some(false), None);
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let key = Path::from(format!("tenants/{tenant}/raw/v1/{request}/request.json"));
    let body = archive
        .put_tenant_content(tenant, Bytes::from_static(b"before"))
        .await
        .unwrap();
    let attempt = super::RawResponseAttempt {
        outbound_attempt: 1,
        subattempt: 0,
        upstream_account_id: Uuid::now_v7(),
        model_route_id: Uuid::now_v7(),
        status_code: 200,
    };
    archive
        .publish_raw_capture(tenant, request, "request", &body)
        .await
        .unwrap();
    archive
        .publish_response_attempt(tenant, request, attempt, &body)
        .await
        .unwrap();
    archive
        .publish_raw_capture_failure(tenant, request, "response")
        .await
        .unwrap();
    archive.set_write_defaults_for_test(Some(true), None);
    let durable = archive.root_writer().unwrap();
    let moved = archive
        .put_tenant_content(tenant, Bytes::from_static(b"before"))
        .await
        .unwrap();
    archive
        .publish_raw_capture(tenant, request, "request", &moved)
        .await
        .unwrap();
    assert_eq!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap(),
        Some(body.clone())
    );
    archive
        .publish_response_attempt(tenant, request, attempt, &body)
        .await
        .unwrap();
    assert_eq!(
        archive
            .response_attempt(tenant, request, 1)
            .await
            .unwrap()
            .unwrap()
            .response,
        body
    );
    assert!(
        archive
            .raw_capture_failed(tenant, request, "response")
            .await
            .unwrap()
    );
    let other = archive
        .put_tenant_content(tenant, Bytes::from_static(b"after"))
        .await
        .unwrap();
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &other)
            .await
            .is_err()
    );
    assert!(
        archive
            .publish_response_attempt(tenant, request, attempt, &other)
            .await
            .is_err()
    );
    assert!(durable.head(&key).await.is_err());
    assert!(
        durable
            .head(&Path::from(format!(
                "tenants/{tenant}/raw/v1/{request}/attempts/1/response.json"
            )))
            .await
            .is_err()
    );
    durable
        .put(&key, Bytes::from_static(b"broken").into())
        .await
        .unwrap();
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &moved)
            .await
            .is_err()
    );
    assert!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn durable_raw_roots_are_idempotent_and_reject_changed_bytes() {
    let store = memory_store();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let original = store
        .put_tenant_content(tenant, Bytes::from_static(b"data: complete\n\n"))
        .await
        .unwrap();
    assert!(
        store
            .raw_capture_reference(tenant, request, "response")
            .await
            .unwrap()
            .is_none()
    );
    store
        .publish_raw_capture_failure(tenant, request, "response")
        .await
        .unwrap();
    assert!(
        store
            .raw_capture_failed(tenant, request, "response")
            .await
            .unwrap()
    );
    assert!(
        !store
            .raw_capture_failed(Uuid::now_v7(), request, "response")
            .await
            .unwrap()
    );
    store
        .publish_raw_capture(tenant, request, "response", &original)
        .await
        .unwrap();
    store
        .publish_raw_capture(tenant, request, "response", &original)
        .await
        .unwrap();
    let changed = store
        .put_tenant_content(tenant, Bytes::from_static(b"data: changed\n\n"))
        .await
        .unwrap();
    assert!(
        store
            .publish_raw_capture(tenant, request, "response", &changed)
            .await
            .is_err()
    );
    assert!(
        store
            .publish_raw_capture(Uuid::now_v7(), request, "response", &original)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .raw_capture_reference(tenant, request, "response")
            .await
            .unwrap(),
        Some(original)
    );
    let root = format!("tenants/{tenant}/raw/v1/{request}/response.json");
    assert!(store.delete(&root).await.is_err());
    assert!(store.put(&root, Bytes::from_static(b"{}")).await.is_err());
    assert!(store.start_writer(&root).await.is_err());
    assert!(store.delete_prefix("tenants").await.is_err());
    assert!(
        store
            .delete_prefix(&format!("tenants/{tenant}/raw"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn relocated_raw_root_replays_and_binds_published_body_without_retired_copy() {
    use super::routing::BoundObjectBackend;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use std::sync::Arc;

    let mut archive = memory_store();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let body = Bytes::from_static(br#"{"original":"complete raw body"}"#);
    let legacy = archive
        .put_tenant_content(tenant, body.clone())
        .await
        .unwrap();
    let training = Arc::new(InMemory::new());
    archive.bound_objects = Some(BoundObjectBackend {
        store: training.clone(),
        identity: "a".repeat(64),
    });
    archive.set_write_defaults_for_test(Some(true), None);
    let published = archive.put_tenant_content(tenant, body).await.unwrap();
    archive
        .publish_raw_capture(tenant, request, "request", &published)
        .await
        .unwrap();
    archive
        .inner
        .delete(&Path::from(legacy.object_locator.as_str()))
        .await
        .unwrap();
    assert!(archive.open_tenant_content(tenant, &legacy).await.is_err());
    archive
        .publish_raw_capture(tenant, request, "request", &legacy)
        .await
        .unwrap();
    assert_eq!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap(),
        Some(published.clone())
    );

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("raw-relocation.db").display()
    );
    let state = crate::AppState::initialize(crate::config::Config::for_test(url.clone()))
        .await
        .unwrap();
    let pool = sqlx::AnyPool::connect(&url).await.unwrap();
    sqlx::query("INSERT INTO request_records (id, tenant_id, key_id, created_at, protocol, model, input_tokens, output_tokens, cost_micros, request_object, response_object, reservation_id) VALUES ($1, $2, $3, 1, 'openai', 'test', 0, 0, 0, 'gap://' || $1 || '/request', 'gap://' || $1 || '/response', $4)")
        .bind(request.to_string()).bind(tenant.to_string()).bind(Uuid::now_v7().to_string()).bind(Uuid::now_v7().to_string()).execute(&pool).await.unwrap();
    let db = state.db.clone().with_archive(archive.clone());
    db.history_start().await.unwrap();
    assert!(
        db.bind_raw_capture(tenant, request, "request", &legacy)
            .await
            .unwrap()
    );
    let actual: String =
        sqlx::query_scalar("SELECT request_object FROM request_records WHERE id=$1")
            .bind(request.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(actual, published.object_locator);
    let revision = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM request_history_export WHERE source='native' AND request_id=$1",
        )
        .bind(request.to_string())
        .fetch_one(&pool)
    };
    let bound = revision().await.unwrap();
    for _ in 0..3 {
        assert!(
            db.bind_raw_capture(tenant, request, "request", &legacy)
                .await
                .unwrap()
        );
        assert_eq!(revision().await.unwrap(), bound);
    }
    assert!(
        db.bind_raw_capture(tenant, request, "response", &published)
            .await
            .unwrap()
    );
    let both = revision().await.unwrap();
    assert!(both > bound);
    assert!(
        db.bind_raw_capture(tenant, request, "response", &published)
            .await
            .unwrap()
    );
    assert_eq!(revision().await.unwrap(), both);

    let mut changed = legacy.clone();
    changed.size_bytes += 1;
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &changed)
            .await
            .is_err()
    );
    assert!(
        db.bind_raw_capture(tenant, request, "request", &changed)
            .await
            .is_err()
    );
    assert!(
        archive
            .publish_raw_capture(Uuid::now_v7(), request, "request", &legacy)
            .await
            .is_err()
    );
    let mut wrong_backend = published.clone();
    wrong_backend.object_locator =
        wrong_backend
            .object_locator
            .replacen(&"a".repeat(64), &"b".repeat(64), 1);
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &wrong_backend)
            .await
            .is_err()
    );
    let (_, key) = super::routing::split(&published.object_locator)
        .unwrap()
        .unwrap();
    training.delete(&Path::from(key)).await.unwrap();
    assert!(
        archive
            .publish_raw_capture(tenant, request, "request", &legacy)
            .await
            .is_err()
    );
    assert!(
        db.bind_raw_capture(tenant, request, "request", &legacy)
            .await
            .is_err()
    );
    assert_eq!(
        archive
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap(),
        Some(published)
    );
}
