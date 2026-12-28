use std::{env, time::Duration};

use axum::{body::to_bytes, response::IntoResponse};
use bytes::Bytes;
use memeloop_token_center::{
    archive::ArchiveStore,
    config::{ArchiveBackend, Config},
    error::AppError,
};
use serde_json::Value;
use tokio_stream::StreamExt;
use uuid::Uuid;

fn s3_config() -> Option<Config> {
    let endpoint = match env::var("MTC_TEST_S3_ENDPOINT") {
        Ok(endpoint) => endpoint,
        Err(_) => {
            eprintln!("MTC_TEST_S3_ENDPOINT is unset; skipping MinIO integration assertion");
            return None;
        }
    };

    let mut config = Config::for_test("sqlite::memory:".to_owned());
    config.archive_backend = ArchiveBackend::S3;
    config.s3_bucket = Some(
        env::var("MTC_TEST_S3_BUCKET").unwrap_or_else(|_| "memeloop-token-center-test".to_owned()),
    );
    config.s3_endpoint = Some(endpoint);
    config.s3_region = "us-east-1".to_owned();
    config.s3_access_key =
        Some(env::var("MTC_TEST_S3_ACCESS_KEY").unwrap_or_else(|_| "token-center-test".to_owned()));
    config.s3_secret_key = Some(
        env::var("MTC_TEST_S3_SECRET_KEY")
            .unwrap_or_else(|_| "token-center-test-secret".to_owned()),
    );
    config.s3_allow_http = true;
    Some(config)
}

#[tokio::test]
async fn minio_put_get_list_missing_and_read_limit() {
    let Some(config) = s3_config() else {
        return;
    };
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct MinIO archive store");

    store.readiness_check().await.unwrap_or_else(|error| {
        let metrics = store.readiness_metrics();
        let outcome = metrics
            .lines()
            .find(|line| {
                line.starts_with("memeloop_token_center_archive_canary_total{")
                    && !line.ends_with(" 0")
            })
            .unwrap_or("no canary outcome");
        panic!("verify MinIO object I/O: {error}; {outcome}");
    });
    store
        .delete_prefix("tenants/test-tenant/objects")
        .await
        .expect("remove fixtures left by an interrupted earlier test");

    let unique = Uuid::now_v7();
    let location = format!("tenants/test-tenant/objects/{unique}.bin");
    let body = Bytes::from(format!("archive integration payload {unique}"));
    store
        .put(&location, body.clone())
        .await
        .expect("put tenant object");
    assert_eq!(store.get(&location).await.expect("get tenant object"), body);
    let ranged = store
        .open_stream(&location, Some(8..19))
        .await
        .expect("open ranged MinIO object");
    assert_eq!(ranged.object_size, body.len() as u64);
    assert_eq!(ranged.range, 8..19);
    let mut stream = ranged.stream;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.expect("read ranged MinIO chunk"));
    }
    assert_eq!(bytes, b"integration");

    let missing = format!("tenants/test-tenant/objects/missing-{unique}.bin");
    assert!(
        store.get(&missing).await.is_err(),
        "missing object must fail"
    );

    let oversized = Bytes::from(vec![0x5a; 32 * 1024]);
    let oversized_location = format!("tenants/test-tenant/objects/oversized-{unique}.bin");
    store
        .put(&oversized_location, oversized)
        .await
        .expect("put oversized fixture");
    let error = store
        .get_bounded(&oversized_location, 1024)
        .await
        .expect_err("bounded read must reject an oversized object");
    assert!(matches!(
        error,
        AppError::Storage {
            code: "archive_object_exceeds_byte_read_limit",
            ..
        }
    ));

    // Unsafe tenant/object input must be rejected locally, before it can become an S3 key.
    let unsafe_location = format!("tenants/{unique}/../another-tenant/object.bin");
    let error = store
        .put(&unsafe_location, Bytes::from_static(b"unsafe"))
        .await
        .expect_err("traversal-like object location must be rejected");
    assert!(!error.to_string().contains(&unsafe_location));

    store
        .delete_prefix("tenants/test-tenant/objects")
        .await
        .expect("remove tenant integration fixtures");
}

#[tokio::test]
async fn minio_list_only_credentials_fail_the_read_write_readiness_canary() {
    let Some(mut config) = s3_config() else {
        return;
    };
    let (Ok(access_key), Ok(secret_key)) = (
        env::var("MTC_TEST_S3_LIST_ONLY_ACCESS_KEY"),
        env::var("MTC_TEST_S3_LIST_ONLY_SECRET_KEY"),
    ) else {
        eprintln!("list-only MinIO credentials are unset; skipping IAM readiness assertion");
        return;
    };
    config.s3_access_key = Some(access_key);
    config.s3_secret_key = Some(secret_key);
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct list-only MinIO archive store");

    let error = store
        .readiness_check()
        .await
        .expect_err("ListBucket without PutObject/GetObject/DeleteObject must not be ready");
    assert_eq!(
        error.to_string(),
        "storage error: archive_readiness_canary_failed"
    );
    let cached = store
        .readiness_check()
        .await
        .expect_err("a failed canary remains not-ready during its short retry TTL");
    assert_eq!(cached.to_string(), error.to_string());
}

#[tokio::test]
async fn minio_multipart_writer_publishes_only_the_content_address() {
    let Some(config) = s3_config() else {
        return;
    };
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct MinIO archive store");
    let staging = format!("staging/{}/response.bin", Uuid::now_v7());
    let mut writer = store.start_writer(&staging).await.expect("start multipart");
    writer
        .write(Bytes::from_static(b"multipart "))
        .await
        .expect("write first part");
    writer
        .write(Bytes::from_static(b"archive"))
        .await
        .expect("write second part");

    let location = writer.finish().await.expect("publish content address");
    assert!(location.starts_with("objects/blake3/"));
    assert_eq!(
        store.get(&location).await.expect("read published object"),
        Bytes::from_static(b"multipart archive")
    );
    assert!(store.get(&staging).await.is_err(), "staging object removed");
    store
        .delete(&location)
        .await
        .expect("remove multipart test object");
}

#[tokio::test]
async fn minio_tenant_cas_create_if_absent_is_atomic_and_replayable() {
    let Some(config) = s3_config() else {
        return;
    };
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct MinIO archive store");
    let tenant_id = Uuid::from_u128(0x8c93_e9e1_f936_4c84_a7d6_84ab_8f38_97ad);
    let body = Bytes::from("minio exact CAS body ".repeat(5_000));
    let first_staging = format!("staging/s3-cas/{}/first", Uuid::now_v7());
    let mut first = store
        .start_compressed_writer(&first_staging)
        .await
        .expect("start first compressed staging object");
    first.write(body.clone()).await.expect("write first body");
    let first = first.finish_staged().await.expect("finish first staging");
    let second_staging = format!("staging/s3-cas/{}/second", Uuid::now_v7());
    let mut second = store
        .start_compressed_writer(&second_staging)
        .await
        .expect("start second compressed staging object");
    second.write(body.clone()).await.expect("write second body");
    let second = second.finish_staged().await.expect("finish second staging");

    let (left, right) = tokio::join!(
        store.promote_staged_text_to_cas(tenant_id, &first),
        store.promote_staged_text_to_cas(tenant_id, &second),
    );
    let left = left.expect("first conditional CAS publish");
    let right = right.expect("concurrent CAS replay");
    assert_eq!(left, right);
    assert_eq!(
        store
            .promote_staged_text_to_cas(tenant_id, &first)
            .await
            .unwrap(),
        left
    );
    let other = store
        .promote_staged_text_to_cas(Uuid::now_v7(), &first)
        .await
        .unwrap();
    assert_ne!(left.object_locator, other.object_locator);
    assert_eq!(store.get(&left.object_locator).await.unwrap(), body);
    let mut ranged = store
        .open_stream(&left.object_locator, Some(65_530..65_550))
        .await
        .unwrap()
        .stream;
    let mut selected = Vec::new();
    while let Some(chunk) = ranged.next().await {
        selected.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(selected, body[65_530..65_550]);
    let mut wrong_length = first.clone();
    wrong_length.size_bytes += 1;
    assert!(
        store
            .promote_staged_text_to_cas(tenant_id, &wrong_length)
            .await
            .is_err()
    );
    let mut wrong_digest = first.clone();
    wrong_digest.blake3_digest = blake3::hash(b"wrong source").to_hex().to_string();
    assert!(
        store
            .promote_staged_text_to_cas(tenant_id, &wrong_digest)
            .await
            .is_err()
    );
    assert!(store.get(&first.object_locator).await.is_ok());
    assert!(store.get(&second.object_locator).await.is_ok());

    store
        .delete_prefix(&first.object_locator)
        .await
        .expect("remove first staging fixture");
    store
        .delete_prefix(&second.object_locator)
        .await
        .expect("remove second staging fixture");
}

#[tokio::test]
async fn minio_delete_prefix_is_segment_exact_and_rejects_unsafe_input() {
    let Some(config) = s3_config() else {
        return;
    };
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct MinIO archive store");
    let base = format!("staging/archive-delete-prefix/{}", Uuid::now_v7());
    let exact = format!("{base}/exact-object");
    let target = format!("{base}/x/object");
    let lexical_neighbour = format!("{base}/x2/object");
    store
        .put(&exact, Bytes::from_static(b"exact"))
        .await
        .expect("put exact-prefix object");
    store
        .put(&target, Bytes::from_static(b"x"))
        .await
        .expect("put target descendant");
    store
        .put(&lexical_neighbour, Bytes::from_static(b"x2"))
        .await
        .expect("put lexical neighbour");

    store
        .delete_prefix(&exact)
        .await
        .expect("delete exact-prefix object");
    assert!(store.get(&exact).await.is_err());
    store
        .delete_prefix(&format!("{base}/x"))
        .await
        .expect("delete exact segment prefix");
    assert!(store.get(&target).await.is_err());
    assert_eq!(
        store
            .get(&lexical_neighbour)
            .await
            .expect("x2 must survive deleting x"),
        Bytes::from_static(b"x2")
    );

    for unsafe_prefix in [
        "",
        "/",
        ".",
        "..",
        "staging/./x",
        "staging/../x",
        "staging//x",
        "staging/x/",
        "staging\\x",
    ] {
        assert!(matches!(
            store.delete_prefix(unsafe_prefix).await,
            Err(AppError::BadRequest(_))
        ));
    }
    store
        .delete_prefix(&base)
        .await
        .expect("clean MinIO prefix fixtures");
}

#[tokio::test]
async fn minio_explicit_multipart_abort_never_publishes_the_object() {
    let Some(config) = s3_config() else {
        return;
    };
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct MinIO archive store");
    let staging = format!("staging/archive-abort/{}/response.bin", Uuid::now_v7());
    let mut writer = store.start_writer(&staging).await.expect("start multipart");
    writer
        .write(Bytes::from(vec![0x5a; 6 * 1024 * 1024]))
        .await
        .expect("write enough bytes to start a multipart part");
    writer.abort().await.expect("abort multipart");
    assert!(
        store.get(&staging).await.is_err(),
        "aborted multipart must not publish an object"
    );
}

#[tokio::test]
async fn minio_outage_is_bounded_and_http_error_does_not_leak_storage_details() {
    if env::var("MTC_TEST_S3_ENDPOINT").is_err() {
        eprintln!("MTC_TEST_S3_ENDPOINT is unset; skipping MinIO outage assertion");
        return;
    }

    let mut config = s3_config().expect("S3 test config");
    config.s3_endpoint = Some(
        env::var("MTC_TEST_S3_OUTAGE_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:1".to_owned()),
    );
    config.s3_access_key = Some("must-not-leak-access-key".to_owned());
    config.s3_secret_key = Some("must-not-leak-secret-key".to_owned());
    let store = ArchiveStore::from_config(&config)
        .await
        .expect("construct unavailable archive store");

    let started = tokio::time::Instant::now();
    let error = tokio::time::timeout(Duration::from_secs(6), store.readiness_check())
        .await
        .expect("S3 outage must be reported within the readiness deadline")
        .expect_err("unavailable S3 endpoint must fail");
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "S3 outage must fail before the outer dependency deadline"
    );
    let response = error.into_response();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    let body = to_bytes(response.into_body(), 16 * 1024)
        .await
        .expect("read sanitized error body");
    let payload: Value = serde_json::from_slice(&body).expect("JSON error response");
    assert_eq!(payload["error"]["code"], "archive_readiness_canary_failed");
    assert!(
        payload["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("失败"))
            || payload["error"]["message_en"]
                .as_str()
                .is_some_and(|message| message.contains("failed")),
        "{payload}"
    );
    let body = String::from_utf8_lossy(&body);
    assert!(!body.contains("127.0.0.1"));
    assert!(!body.contains("must-not-leak"));
}
