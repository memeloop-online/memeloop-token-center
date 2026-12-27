use super::*;
use crate::{
    config::{ArchiveBackend, ArchiveObjectS3Config},
    gateway_body::memory::ProxyMemoryBudget,
};
use axum::response::IntoResponse;
use std::{sync::Arc, time::Duration};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

// Both configured S3 endpoints are real HTTP mocks, never a memory store.
// A failed capture is distinct from delivery: no raw root may be published.
#[tokio::test]
async fn slow_or_failed_dual_object_stores_do_not_own_customer_eof() {
    for slow_primary in [true, false] {
        for training in [false, true] {
            for sse in [false, true] {
                let (_dir, mut state, _pool, identity) =
                    crate::response_archive_spool::tests::fixture().await;
                let failure_key = format!(
                    "tenants/{}/raw/v1/{}/response.json.failed",
                    identity.tenant_id, identity.request_id
                );
                let failure_acked = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let secondary = Arc::new(MockServer::start().await);
                let primary_requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
                let (release_http, http_released) = tokio::sync::watch::channel(!slow_primary);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let primary_uri = format!("http://{}", listener.local_addr().unwrap());
                let primary_app = axum::Router::new().fallback({
                    let requests = primary_requests.clone();
                    let failure_path = format!("/tap-contract/{failure_key}");
                    let failure_acked = failure_acked.clone();
                    move |request: axum::extract::Request| {
                        let requests = requests.clone();
                        let mut released = http_released.clone();
                        let failure_path = failure_path.clone();
                        let failure_acked = failure_acked.clone();
                        async move {
                            requests.lock().unwrap().push(format!(
                                "{} {}",
                                request.method(),
                                request.uri().path()
                            ));
                            if !*released.borrow_and_update() {
                                let _ = released.changed().await;
                            }
                            if request.uri().path() == failure_path {
                                if training {
                                    assert_ne!(request.method(), axum::http::Method::PUT);
                                    return axum::http::StatusCode::NOT_FOUND.into_response();
                                }
                                if request.method() == axum::http::Method::PUT {
                                    assert_eq!(request.headers().get(axum::http::header::IF_NONE_MATCH).unwrap(), "*");
                                    let bytes = axum::body::to_bytes(request.into_body(), 4096)
                                        .await
                                        .unwrap();
                                    assert_eq!(
                                        bytes.as_ref(),
                                        br#"{"format_version":1,"reason":"capture_failed"}"#
                                    );
                                    failure_acked.store(true, std::sync::atomic::Ordering::SeqCst);
                                    return axum::http::Response::builder()
                                        .status(200)
                                        .header(axum::http::header::ETAG, "\"fixture-capture-failure\"")
                                        .body(axum::body::Body::empty()).unwrap();
                                }
                                if request.method() == axum::http::Method::HEAD {
                                    return if failure_acked
                                        .load(std::sync::atomic::Ordering::SeqCst)
                                    {
                                        axum::http::Response::builder().status(200)
                                            .header(axum::http::header::ETAG, "\"fixture-capture-failure\"")
                                            .header(axum::http::header::LAST_MODIFIED, "Wed, 21 Oct 2015 07:28:00 GMT")
                                            .header(axum::http::header::CONTENT_LENGTH, br#"{"format_version":1,"reason":"capture_failed"}"#.len())
                                            .body(axum::body::Body::empty()).unwrap()
                                    } else {
                                        axum::http::StatusCode::NOT_FOUND.into_response()
                                    };
                                }
                            }
                            axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response()
                        }
                    }
                });
                let primary_server = tokio::spawn(async move {
                    axum::serve(listener, primary_app).await.unwrap();
                });
                let marker_ack = failure_acked.clone();
                // The bound store uses the durable primary namespace even when
                // it is only checked for an existing marker before a legacy PUT.
                let failure_path = format!("/tap-contract/archive-primary/v1/{failure_key}");
                Mock::given(any())
                    .respond_with(move |r: &wiremock::Request| {
                        if r.url.path() != failure_path {
                            return ResponseTemplate::new(503);
                        }
                        if !training {
                            assert_ne!(r.method.as_str(), "PUT");
                            return ResponseTemplate::new(404);
                        }
                        let marker = br#"{"format_version":1,"reason":"capture_failed"}"#;
                        if r.method.as_str() == "PUT" {
                            assert_eq!(r.headers.get("if-none-match").unwrap(), "*");
                            assert_eq!(r.body.as_slice(), marker);
                            marker_ack.store(true, std::sync::atomic::Ordering::SeqCst);
                        } else if !marker_ack.load(std::sync::atomic::Ordering::SeqCst) {
                            return ResponseTemplate::new(404);
                        }
                        ResponseTemplate::new(200)
                            .insert_header("etag", "\"fixture-capture-failure\"")
                            .insert_header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                            .set_body_bytes(marker.to_vec())
                    })
                    .mount(&secondary)
                    .await;
                let mut config = (*state.config).clone();
                config.archive_backend = ArchiveBackend::S3;
                config.s3_endpoint = Some(primary_uri);
                config.s3_bucket = Some("tap-contract".into());
                config.s3_access_key = Some("synthetic".into());
                config.s3_secret_key = Some("synthetic".into());
                config.s3_allow_http = true;
                config.archive_object_s3 = Some(ArchiveObjectS3Config {
                    endpoint: secondary.uri(),
                    bucket: "tap-contract".into(),
                    region: "us-east-1".into(),
                    access_key: "synthetic".into(),
                    secret_key: "synthetic".into(),
                    allow_http: true,
                });
                crate::archive::set_backend_defaults_for_test(&mut config, training, training);
                state.archive = crate::archive::ArchiveStore::from_config(&config)
                    .await
                    .unwrap();
                state.db = state.db.clone().with_archive(state.archive.clone());
                state.persistence_db = state
                    .persistence_db
                    .clone()
                    .with_archive(state.archive.clone());
                // Deliberately small byte budgets exercise spill and truthful overflow.
                // Queue and carrier transfer the same archival credit; delivery is separate.
                state.proxy_memory_budget = Arc::new(ProxyMemoryBudget::new(64 * 1024));
                let mut persistence = crate::api::proxy::persistence::Persistence::default();
                persistence.stream_memory = ProxyMemoryBudget::new(256 * 1024);
                state.persistence = Arc::new(persistence);
                let (probe, fenced, release_fence) =
                    crate::response_archive_spool::fence_probe::install(&state);
                let producer =
                    crate::response_archive_spool::ResponseArchiveProducer::begin_original(
                        &state, identity,
                    )
                    .await
                    .unwrap();
                let source = producer.local_source_owner_for_test();
                let first = Bytes::from(vec![b'x'; 128 * 1024]);
                let rest = if sse {
                    Bytes::from(format!(
                        "data: {}\n\ndata: [DONE]\n\n",
                        "y".repeat(512 * 1024)
                    ))
                } else {
                    Bytes::from(vec![b'y'; 512 * 1024])
                };
                let expected = [first.clone(), rest.clone()].concat();
                let input = stream::iter(vec![
                    Ok(first.slice(..64 * 1024)),
                    Ok(first.slice(64 * 1024..)),
                    // The supplier must not wait for the archive to issue HTTP.
                    Ok(rest),
                ]);
                let mut customer = CapturedUpstream {
                    upstream: Some(Box::pin(input)),
                    capture: Some(producer),
                    admission: None,
                    pending: None,
                };
                let actual = tokio::time::timeout(Duration::from_secs(2), async {
                    let mut bytes = Vec::new();
                    while let Some(chunk) = customer.next().await {
                        bytes.extend_from_slice(&chunk.unwrap());
                    }
                    bytes
                })
                .await
                .expect("archival HTTP must not delay customer EOF");
                assert_eq!(actual, expected);
                tokio::time::timeout(Duration::from_secs(5), fenced)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    probe.calls(),
                    1,
                    "overflow must invoke the real failure fence"
                );
                let root_suffix = format!("/raw/v1/{}/response.json", identity.request_id);
                let no_root = |requests: &[String]| {
                    !requests.iter().any(|request| {
                        request.starts_with("PUT ") && request.ends_with(&root_suffix)
                    })
                };
                assert!(
                    no_root(&primary_requests.lock().unwrap()),
                    "an incomplete prefix cannot publish a raw root"
                );
                assert!(!secondary.received_requests().await.unwrap().iter().any(|r| r.method.as_str() == "PUT" && r.url.path().ends_with(&root_suffix)), "an incomplete prefix cannot publish a raw root");
                assert_eq!(
                    state.proxy_memory_budget.snapshot().0,
                    0,
                    "archive tap must not charge delivery"
                );
                // EOF and fence entry do not imply the independent capture and
                // owned PUT have exited. Release real HTTP, then observe both.
                release_http.send(true).unwrap();
                release_fence.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(5), async {
                    while source.upgrade().is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("abandoned source owner must exit after fence release");
                state.persistence.drain_for_test().await;
                assert_eq!(probe.calls(), 1, "teardown must not create a second fence");
                assert!(
                    failure_acked.load(std::sync::atomic::Ordering::SeqCst),
                    "drain must follow the real failure-marker ACK"
                );
                assert!(
                    state
                        .archive
                        .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
                        .await
                        .unwrap()
                );
                assert!(no_root(&primary_requests.lock().unwrap()));
                assert!(!secondary.received_requests().await.unwrap().iter().any(|r| r.method.as_str() == "PUT" && r.url.path().ends_with(&root_suffix)));
                assert_eq!(
                    state.persistence.stream_memory.snapshot().0,
                    0,
                    "abandoned input/current receipt must return all archival credit"
                );
                assert_eq!(
                    state.proxy_memory_budget.snapshot().0,
                    0,
                    "archive tap must not charge delivery"
                );
                primary_server.abort();
                let _ = primary_server.await;
            }
        }
    }
}

#[tokio::test]
async fn exhausted_upload_workspace_and_failed_s3_do_not_block_small_original_eof() {
    let primary = MockServer::start().await;
    let secondary = MockServer::start().await;
    for server in [&primary, &secondary] {
        Mock::given(any())
            .respond_with(ResponseTemplate::new(503))
            .mount(server)
            .await;
    }
    let (_dir, mut state, _pool, identity) = crate::response_archive_spool::tests::fixture().await;
    let mut config = (*state.config).clone();
    config.archive_backend = ArchiveBackend::S3;
    config.s3_endpoint = Some(primary.uri());
    config.s3_bucket = Some("workspace-contract".into());
    config.s3_access_key = Some("synthetic".into());
    config.s3_secret_key = Some("synthetic".into());
    config.s3_allow_http = true;
    config.archive_object_s3 = Some(ArchiveObjectS3Config {
        endpoint: secondary.uri(),
        bucket: "workspace-contract".into(),
        region: "us-east-1".into(),
        access_key: "synthetic".into(),
        secret_key: "synthetic".into(),
        allow_http: true,
    });
    crate::archive::set_backend_defaults_for_test(&mut config, true, true);
    state.archive = crate::archive::ArchiveStore::from_config(&config)
        .await
        .unwrap();
    let occupied = state
        .persistence
        .upload_workspace
        .temporary(state.persistence.upload_workspace.snapshot().1)
        .unwrap();
    let producer =
        crate::response_archive_spool::ResponseArchiveProducer::begin_original(&state, identity)
            .await
            .unwrap();
    let chunks = vec![
        Bytes::from_static(b"data: first\n\n"),
        Bytes::from(vec![b'x'; 128 * 1024]),
        Bytes::from_static(b"\n\ndata: [DONE]\n\n"),
    ];
    let expected = chunks.concat();
    let mut customer = CapturedUpstream {
        upstream: Some(Box::pin(stream::iter(chunks.into_iter().map(Ok)))),
        capture: Some(producer),
        admission: None,
        pending: None,
    };
    let actual = tokio::time::timeout(Duration::from_secs(1), async {
        let mut out = Vec::new();
        while let Some(chunk) = customer.next().await {
            out.extend_from_slice(&chunk.unwrap());
        }
        out
    })
    .await
    .expect("workspace exhaustion cannot own customer EOF");
    assert_eq!(actual, expected);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
    assert!(state.persistence.stream_memory.snapshot().0 > 0);
    assert_eq!(
        state.persistence.upload_workspace.snapshot().0,
        crate::response_archive_spool::RAW_UPLOAD_WORKSPACE_BYTES
    );
    // Keep source ownership explicit while the original background path retries.
    drop(occupied);
}
