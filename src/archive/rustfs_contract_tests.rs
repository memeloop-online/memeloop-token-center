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
    if std::env::var("MTC_RUSTFS_RESTORE_ONLY").as_deref() != Ok("1") {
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
}

#[tokio::test]
#[ignore = "requires two isolated RustFS TEST buckets"]
async fn rustfs_projection_writes_canonical_cas_and_preserves_old_sources() {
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
            .restage_projection_source(&invalid, &invalid_target)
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
