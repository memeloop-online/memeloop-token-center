use bytes::Bytes;
use futures_util::StreamExt;
use uuid::Uuid;

use super::{ArchiveStore, CasArchiveObject};
use crate::config::{ArchiveBackend, Config};

#[tokio::test]
#[ignore = "requires an isolated RustFS TEST bucket; run only in the dedicated GHA fixture"]
async fn rustfs_multipart_cas_promotion_and_restart_reconstruction() {
    let mut config = Config::for_test("sqlite::memory:".into());
    config.archive_backend = ArchiveBackend::S3;
    config.s3_endpoint = Some(std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap());
    config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
    config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
    config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
    config.s3_region = "us-east-1".into();
    config.s3_allow_http = true;
    let store = ArchiveStore::from_config(&config).await.unwrap();
    let tenant = Uuid::parse_str("00000000-0000-4000-8000-000000000707").unwrap();
    let request = Uuid::parse_str("00000000-0000-4000-8000-000000000708").unwrap();
    let chunk = Bytes::from(vec![b'x'; 64 * 1024]);
    let chunk_count = 1280;
    let mut digest = blake3::Hasher::new();
    for _ in 0..chunk_count {
        digest.update(&chunk);
    }
    let digest = digest.finalize().to_hex().to_string();
    let expected = CasArchiveObject {
        object_locator: format!("tenants/{tenant}/cas/v1/blake3/{}/{digest}", &digest[..2]),
        blake3_digest: digest,
        size_bytes: chunk.len() as u64 * chunk_count,
    };
    let restore = std::env::var("MTC_RUSTFS_RESTORE_ONLY").as_deref() == Ok("1");
    if !restore {
        let staging = format!("migration-staging/rustfs-contract/{}", Uuid::now_v7());
        let mut writer = store.start_writer(&staging).await.unwrap();
        for _ in 0..chunk_count {
            writer.write(chunk.clone()).await.unwrap();
        }
        let staged = writer.finish_staged().await.unwrap();
        let object = store
            .promote_staged_text_to_cas(tenant, &staged)
            .await
            .unwrap();
        assert_eq!(object, expected);
        assert_eq!(
            store
                .promote_staged_text_to_cas(tenant, &staged)
                .await
                .unwrap(),
            expected
        );
        store
            .publish_raw_capture(tenant, request, "response", &object)
            .await
            .unwrap();
        store
            .publish_raw_capture(tenant, request, "response", &object)
            .await
            .unwrap();
        store.delete(&staged.object_locator).await.unwrap();
    }
    assert_eq!(
        store
            .raw_capture_reference(tenant, request, "response")
            .await
            .unwrap(),
        Some(expected.clone())
    );
    store
        .verify_tenant_content(tenant, &expected)
        .await
        .unwrap();
    let mut restored = store
        .open_tenant_content(tenant, &expected)
        .await
        .unwrap()
        .stream;
    let mut bytes = 0_u64;
    while let Some(chunk) = restored.next().await {
        bytes += chunk.unwrap().len() as u64;
    }
    assert_eq!(bytes, expected.size_bytes);
    let mut range = store
        .open_stream(&expected.object_locator, Some(65530..65550))
        .await
        .unwrap()
        .stream;
    let mut ranged_bytes = Vec::new();
    while let Some(chunk) = range.next().await {
        ranged_bytes.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(ranged_bytes, vec![b'x'; 20]);
    assert!(store.delete(&expected.object_locator).await.is_err());

    // Reuse the same two GHA invocations and real RustFS restart.
    Box::pin(compressed_responses(store, tenant, restore)).await;
}

async fn compressed_responses(mut store: ArchiveStore, tenant: Uuid, restore: bool) {
    let body = Bytes::from(b"data: {\"delta\":\"same\"}\r\n\r\n".repeat(13_000));
    let object = |bytes: &[u8]| {
        let digest = blake3::hash(bytes).to_hex().to_string();
        CasArchiveObject {
            object_locator: super::path::tenant_cas_location(tenant, &digest, true).unwrap(),
            blake3_digest: digest,
            size_bytes: bytes.len() as u64,
        }
    };
    let winner = object(&body);
    if !restore {
        store.write_observations = Default::default();
        let mut sources = Vec::new();
        for _ in 0..2 {
            let key = store
                .new_response_staging_key(Uuid::now_v7(), None)
                .unwrap();
            let path = format!("{}/carrier-{}", key.canonical_prefix(), key.attempt_id);
            let mut writer = store.start_writer(&path).await.unwrap();
            writer.write(body.clone()).await.unwrap();
            sources.push(writer.finish_staged().await.unwrap());
        }
        // Both readers have opened distinct sources before either conditional
        // upload starts. No sleeps or assumption about which side will win.
        let gate = || super::multipart_test_gate::install(&winner.object_locator);
        let (first, go_first, _guard) = gate();
        let publish = |i: usize| {
            store.promote_compressed_response(tenant, &sources[i], std::sync::Arc::new(()))
        };
        let other = async {
            first.await.unwrap();
            let (second, go_second, _guard) = gate();
            let release = async {
                second.await.unwrap();
                go_first.send(()).unwrap();
                go_second.send(()).unwrap();
            };
            tokio::join!(publish(1), release).0
        };
        let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(publish(0), other)
        })
        .await
        .unwrap();
        assert_eq!(a.unwrap(), winner);
        assert_eq!(b.unwrap(), winner);
        assert_cas_writes(
            &store,
            &[
                ("multipart_begin", "success", 2),
                ("multipart_complete", "success", 1),
                ("multipart_complete", "already_exists", 1),
            ],
        );
    }
    assert_compressed_only(&store, tenant, &winner, &body).await;

    store.write_observations = Default::default();
    let identity = crate::db::ArchiveSpoolIdentity {
        tenant_id: tenant,
        request_id: Uuid::parse_str("00000000-0000-4000-8000-000000000709").unwrap(),
        reservation_id: Uuid::parse_str("00000000-0000-4000-8000-000000000710").unwrap(),
    };
    let wire = Bytes::from(b"data: {\"delta\":\"lost\"}\r\n\r\n".repeat(13_000));
    let expected = object(&wire);
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Box::pin(
            crate::response_archive_spool::tests::rustfs_response_ack_contract(
                &store,
                identity,
                wire.clone(),
                &expected,
                restore,
            ),
        ),
    )
    .await
    .unwrap();
    assert_compressed_only(&store, tenant, &expected, &wire).await;
    if restore {
        assert_cas_writes(&store, &[]);
    } else {
        assert_cas_writes(
            &store,
            &[
                ("multipart_begin", "success", 1),
                ("multipart_complete", "success", 1),
            ],
        );
    }
}

async fn assert_compressed_only(
    store: &ArchiveStore,
    tenant: Uuid,
    object: &CasArchiveObject,
    wire: &Bytes,
) {
    use object_store::ObjectStoreExt;

    let decoded = store
        .get_tenant_content(tenant, object, wire.len())
        .await
        .unwrap();
    assert!(&decoded == wire, "decoded CAS bytes differ from the wire");
    let plain = super::path::tenant_cas_location(tenant, &object.blake3_digest, false).unwrap();
    let (backend, path) = store.resolve_read(&plain).unwrap();
    assert!(matches!(
        backend.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

fn assert_cas_writes(store: &ArchiveStore, expected: &[(&str, &str, u64)]) {
    let metrics = store.write_observations.render();
    let calls: Vec<_> = metrics
        .lines()
        .filter(|line| {
            line.starts_with("memeloop_token_center_archive_logical_operations_total{")
                && line.contains("purpose=\"cas\"")
        })
        .collect();
    assert_eq!(calls.len(), expected.len(), "{calls:?}");
    for (operation, outcome, count) in expected {
        let suffix = format!("operation=\"{operation}\",outcome=\"{outcome}\"}} {count}");
        assert!(
            calls.iter().any(|line| line.ends_with(&suffix)),
            "{calls:?}"
        );
    }
}

#[tokio::test]
#[ignore = "requires two isolated RustFS TEST buckets"]
async fn rustfs_archive_writes_canonical_cas_and_preserves_old_sources() {
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};

    let required = |name| std::env::var(name).unwrap();
    let mut config = Config::for_test("sqlite::memory:".into());
    config.archive_backend = ArchiveBackend::S3;
    config.s3_endpoint = Some(required("MTC_RUSTFS_TEST_ENDPOINT"));
    config.s3_bucket = Some(required("MTC_RUSTFS_TEST_BUCKET"));
    config.s3_access_key = Some(required("MTC_RUSTFS_TEST_ACCESS_KEY"));
    config.s3_secret_key = Some(required("MTC_RUSTFS_TEST_SECRET_KEY"));
    config.s3_region = "us-east-1".into();
    config.s3_allow_http = true;
    let old = ArchiveStore::from_config(&config).await.unwrap();
    config.archive_object_s3 = Some(crate::config::ArchiveObjectS3Config {
        endpoint: required("MTC_RUSTFS_TEST_ENDPOINT"),
        bucket: required("MTC_RUSTFS_TEST_CANONICAL_BUCKET"),
        region: "us-east-1".into(),
        access_key: required("MTC_RUSTFS_TEST_ACCESS_KEY"),
        secret_key: required("MTC_RUSTFS_TEST_SECRET_KEY"),
        allow_http: true,
    });
    assert_ne!(
        config.s3_bucket.as_ref().unwrap(),
        &config.archive_object_s3.as_ref().unwrap().bucket
    );
    super::set_backend_defaults_for_test(&mut config, true, false);
    let store = ArchiveStore::from_config(&config).await.unwrap();
    let tenant = Uuid::now_v7();
    let request = Uuid::now_v7();
    let old_key = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(request),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap();
    let mut writer = old
        .start_writer(&format!("{}/body", old_key.canonical_prefix()))
        .await
        .unwrap();
    writer
        .write(Bytes::from_static(br#"{"input":""#))
        .await
        .unwrap();
    let chunk = Bytes::from(vec![b'x'; 64 * 1024]);
    for _ in 0..96 {
        writer.write(chunk.clone()).await.unwrap();
    }
    writer.write(Bytes::from_static(br#""}"#)).await.unwrap();
    let source = writer.finish_staged().await.unwrap();
    assert!(source.size_bytes > 5 * 1024 * 1024);

    let target_key = ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(request),
        ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .unwrap()
    .with_backend_identity(store.cas_backend_identity().unwrap())
    .unwrap();
    let invalid = super::StagedArchiveObject {
        blake3_digest: "0".repeat(64),
        ..source.clone()
    };
    let invalid_target = format!("{}/body", target_key.canonical_prefix());
    assert!(
        store
            .restage_archive_source(&invalid, &invalid_target)
            .await
            .is_err()
    );
    assert!(!store.source_object_exists(&invalid_target).await.unwrap());
    assert!(
        old.source_object_exists(&source.object_locator)
            .await
            .unwrap()
    );

    for _ in 0..2 {
        let projected = store
            .prepare_session_body_streamed(
                tenant,
                request,
                crate::conversation::ConversationHints::default(),
                source.object_locator.clone(),
                None,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        let raw = store
            .raw_capture_reference(tenant, request, "request")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.size_bytes, source.size_bytes);
        assert_eq!(raw.blake3_digest, source.blake3_digest);
        let (_, physical) = super::routing::split(&raw.object_locator).unwrap().unwrap();
        assert!(!old.source_object_exists(physical).await.unwrap());
        store.verify_tenant_content(tenant, &raw).await.unwrap();
        assert!(!projected.atoms.is_empty());
        for atom in projected.atoms {
            let reference: super::ConversationBodyReference =
                serde_json::from_value(atom.content).unwrap();
            let object = reference.conversation_body_v1;
            assert!(object.object_locator.starts_with("stores/training/"));
            assert!(object.object_locator.ends_with(super::compressed::SUFFIX));
            store.verify_tenant_content(tenant, &object).await.unwrap();
        }
    }

    // The COPY precondition preserves an existing key even if its bytes
    // are corrupt, and target verification prevents publishing a raw root.
    let corrupt_tenant = Uuid::now_v7();
    let corrupt_request = Uuid::now_v7();
    let corrupt_key =
        super::path::tenant_cas_location(corrupt_tenant, &source.blake3_digest, false).unwrap();
    let corrupt_locator = store.new_cas_locator(corrupt_key).unwrap();
    let (backend, physical) = store.resolve(&corrupt_locator).unwrap();
    {
        use object_store::ObjectStoreExt;
        backend
            .put(&physical, Bytes::from_static(b"corrupt target").into())
            .await
            .unwrap();
    }
    assert!(
        store
            .prepare_session_body_streamed(
                corrupt_tenant,
                corrupt_request,
                crate::conversation::ConversationHints::default(),
                source.object_locator.clone(),
                None,
                false,
            )
            .await
            .is_err()
    );
    assert!(
        store
            .raw_capture_reference(corrupt_tenant, corrupt_request, "request")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.get_bounded(&corrupt_locator, 64).await.unwrap(),
        "corrupt target"
    );
    assert!(
        old.source_object_exists(&source.object_locator)
            .await
            .unwrap()
    );

    // Lose the ACK only after RustFS has persisted the target stage. The
    // relational scratch attempt exists before PUT and survives reopening.
    let directory = tempfile::tempdir().unwrap();
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("scratch.db").display()
    );
    let database = crate::db::Database::connect(&database_url).await.unwrap();
    database.migrate().await.unwrap();
    let database = database.with_archive(store.clone());
    let lost_request = Uuid::now_v7();
    let committed = super::multipart_test_gate::lose_next_archive_complete(lost_request);
    let lost = store
        .prepare_session_body_streamed_with_database(
            Some(database.clone()),
            tenant,
            lost_request,
            crate::conversation::ConversationHints::default(),
            source.object_locator.clone(),
            None,
            false,
        )
        .await;
    let lost = lost
        .err()
        .expect("archive must report the unknown CompleteMultipart ACK");
    assert!(
        matches!(
            &lost,
            crate::error::AppError::Storage {
                code: "fixture_multipart_complete_ack_lost",
                ..
            }
        ),
        "unexpected archive error in isolated fixture: {lost:?}"
    );
    let committed = committed.await.unwrap();
    assert!(store.source_object_exists(&committed).await.unwrap());
    assert!(
        store
            .raw_capture_reference(tenant, lost_request, "request")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        old.source_object_exists(&source.object_locator)
            .await
            .unwrap()
    );
    let (_, physical) = super::routing::split_staging(&committed).unwrap().unwrap();
    let attempt = Uuid::parse_str(physical.split('/').nth(4).unwrap()).unwrap();
    drop(database);
    let restarted = ArchiveStore::from_config(&config).await.unwrap();
    let database = crate::db::Database::connect(&database_url)
        .await
        .unwrap()
        .with_archive(restarted.clone());
    let persisted = database
        .archive_staging_attempt(attempt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        persisted.state,
        crate::archive_staging::ArchiveStagingState::Writing
    );
    assert!(crate::archive_staging::locator_matches_prefix(
        &committed,
        &persisted.key.canonical_prefix()
    ));
    let fixture_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
    sqlx::query("UPDATE archive_staging_attempts SET lease_expires_at = 0 WHERE attempt_id = $1")
        .bind(attempt.to_string())
        .execute(&fixture_pool)
        .await
        .unwrap();
    assert_eq!(
        database
            .promote_stale_archive_staging_attempts()
            .await
            .unwrap(),
        1
    );
    // The real grace period protects an unknown in-flight PUT. Fast-forward
    // only the fixture's cleanup timestamp after verifying the stale transition.
    sqlx::query(
        "UPDATE archive_staging_attempts SET next_cleanup_at = created_at WHERE attempt_id = $1",
    )
    .bind(attempt.to_string())
    .execute(&fixture_pool)
    .await
    .unwrap();
    let reaper = crate::archive_reaper::ArchiveReaper::new(
        database,
        restarted,
        crate::archive_staging::ArchiveStagingLeaseOwner::new("rustfs-test").unwrap(),
    );
    assert_eq!(reaper.reap_once().await.unwrap().claimed, 1);
    assert!(
        store
            .archive_staging_segment_is_empty(persisted.key)
            .await
            .unwrap()
    );
    assert!(
        old.source_object_exists(&source.object_locator)
            .await
            .unwrap()
    );

    let previous_request = Uuid::now_v7();
    let previous = old
        .promote_staged_text_to_cas(tenant, &source)
        .await
        .unwrap();
    old.publish_raw_capture(tenant, previous_request, "request", &previous)
        .await
        .unwrap();
    store
        .prepare_session_body_streamed(
            tenant,
            previous_request,
            crate::conversation::ConversationHints::default(),
            source.object_locator.clone(),
            None,
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .raw_capture_reference(tenant, previous_request, "request")
            .await
            .unwrap(),
        Some(previous.clone())
    );
    old.verify_tenant_content(tenant, &previous).await.unwrap();
    assert!(
        old.source_object_exists(&source.object_locator)
            .await
            .unwrap()
    );
}
