use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn response(body: Bytes, polls: Arc<AtomicUsize>) -> UpstreamResponse {
    UpstreamResponse::Prefetched {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        version: http::Version::HTTP_11,
        content_length: None,
        stream: Box::pin(
            futures_util::stream::iter(
                body.chunks(16 * 1024)
                    .map(Bytes::copy_from_slice)
                    .collect::<Vec<_>>(),
            )
            .map(move |chunk| {
                polls.fetch_add(1, Ordering::SeqCst);
                Ok(chunk)
            }),
        ),
    }
}

#[tokio::test]
async fn unknown_length_small_responses_share_actual_budget_and_preserve_bytes() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        4 * 1024 * 1024,
    ));
    let archive = crate::archive::ArchiveStore::memory_for_test();
    let ready = Arc::new(tokio::sync::Barrier::new(33));
    let release = Arc::new(tokio::sync::Barrier::new(33));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let budget = budget.clone();
        let archive = archive.clone();
        let ready = ready.clone();
        let release = release.clone();
        tasks.push(tokio::spawn(async move {
            let memory = budget.reservation();
            let polls = Arc::new(AtomicUsize::new(0));
            let expected = Bytes::from_static(b"{\"result\":\"complete\"}");
            let actual = read_captured(
                response(expected.clone(), polls.clone()),
                64 * 1024 * 1024,
                ResponseCaptureContext {
                    memory: &memory,
                    budget,
                    archive,
                    request_id: Uuid::now_v7(),
                    conversation: None,
                    wait: Duration::from_secs(10),
                    conversion_ready: None,
                    adapter_envelope: 0,
                },
            )
            .await
            .unwrap();
            assert_eq!(actual.as_slice(), expected.as_ref());
            assert_eq!(polls.load(Ordering::SeqCst), 1);
            ready.wait().await;
            release.wait().await;
            drop(actual);
        }));
    }
    ready.wait().await;
    assert!(budget.snapshot().0 > 0);
    release.wait().await;
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn object_capture_replays_large_body_under_pressure_with_one_upstream_pass() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
    let memory = budget.reservation();
    let expected = Bytes::from(format!("{{\"output\":\"{}\"}}", "x".repeat(256 * 1024)));
    let polls = Arc::new(AtomicUsize::new(0));
    let actual = read_captured(
        response(expected.clone(), polls.clone()),
        64 * 1024 * 1024,
        ResponseCaptureContext {
            memory: &memory,
            budget: budget.clone(),
            archive,
            request_id: Uuid::now_v7(),
            conversation: None,
            wait: Duration::from_secs(10),
            conversion_ready: None,
            adapter_envelope: 0,
        },
    )
    .await
    .unwrap();
    assert_eq!(actual.as_slice(), expected.as_ref());
    assert_eq!(
        polls.load(Ordering::SeqCst),
        expected.len().div_ceil(16 * 1024)
    );
    drop(actual);
    drop(memory);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn cancelled_conversion_wait_releases_capture_without_repolling_upstream() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let blocker = budget.reservation();
    assert!(blocker.try_grow(1536 * 1024, 1));
    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    let task_budget = budget.clone();
    let conversion_ready = Arc::new(tokio::sync::Notify::new());
    let observed_ready = conversion_ready.clone();
    let task = tokio::spawn(async move {
        let memory = task_budget.reservation();
        read_captured(
            response(
                Bytes::from(format!("{{\"output\":\"{}\"}}", "x".repeat(256 * 1024))),
                observed,
            ),
            64 * 1024 * 1024,
            ResponseCaptureContext {
                memory: &memory,
                budget: task_budget,
                archive: crate::archive::ArchiveStore::single_put_memory_transport_for_test(),
                request_id: Uuid::now_v7(),
                conversation: None,
                wait: Duration::from_secs(60),
                conversion_ready: Some(observed_ready),
                adapter_envelope: 0,
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), conversion_ready.notified())
        .await
        .unwrap();
    assert!(!task.is_finished());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(polls.load(Ordering::SeqCst), 17);
    assert_eq!(budget.snapshot().0, 1536 * 1024);
    drop(blocker);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn conversion_decode_and_component_envelope_outlive_request_owner() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        4 * 1024 * 1024,
    ));
    let memory = budget.reservation();
    let decode_budget = memory
        .reserve_buffered_shape_with_decode_budget(
            128 * 1024,
            10,
            0,
            64 * 1024,
            2,
            tokio::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap();
    let charged = budget.snapshot().0;
    assert!(charged >= 512 * 1024);
    let input_memory = memory.take_response_envelope().unwrap();
    let (release, wait) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let task = tokio::task::spawn_blocking(move || {
        started.send(()).unwrap();
        wait.recv().unwrap();
        drop(input_memory);
    });
    ready.await.unwrap();
    drop(memory);
    assert_eq!(budget.snapshot().0, charged);
    drop(decode_budget);
    assert!(budget.snapshot().0 > 0);
    release.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn response_and_conversation_archive_share_one_conversion_acquisition() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let memory = budget.reservation();
    let conversation = ProxyConversation {
        key: crate::model::AuthenticatedKey {
            key_id: Uuid::nil(),
            tenant_id: Uuid::nil(),
            principal_id: Uuid::nil(),
            account_id: Uuid::nil(),
            alias: "test".to_owned(),
            currency: "USD".to_owned(),
            credential_generation: 0,
            policy: KeyPolicy::default(),
        },
        request_body: ConversationBody::InMemory(Bytes::from_static(
            b"{\"model\":\"test\",\"input\":\"hello\"}",
        )),
        hints: crate::conversation::ConversationHints::default(),
        client_name: None,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    };
    let expected = Bytes::from_static(b"{\"output\":\"complete\"}");
    let actual = read_captured(
        response(expected.clone(), Arc::new(AtomicUsize::new(0))),
        64 * 1024 * 1024,
        ResponseCaptureContext {
            memory: &memory,
            budget: budget.clone(),
            archive: crate::archive::ArchiveStore::memory_for_test(),
            request_id: Uuid::now_v7(),
            conversation: Some(&conversation),
            wait: Duration::from_secs(10),
            conversion_ready: None,
            adapter_envelope: 0,
        },
    )
    .await
    .unwrap();
    assert_eq!(actual.as_slice(), expected.as_ref());
    assert!(matches!(
        &*conversation.decode_admission.lock().unwrap(),
        ConversationDecodeAdmission::Reserved(_)
    ));
    drop(actual);
    drop(memory);
    assert!(budget.snapshot().0 > 0);
    drop(conversation);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "dedicated GHA RustFS fixture"]
async fn rustfs_buffered_response_preserves_complete_original_and_releases_ram() {
    let mut config = crate::config::Config::for_test("sqlite::memory:".into());
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.s3_endpoint = Some(std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap());
    config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
    config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
    config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
    config.s3_region = "us-east-1".into();
    config.s3_allow_http = true;
    let archive = crate::archive::ArchiveStore::from_config(&config)
        .await
        .unwrap();
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let blocker = budget.reservation();
    assert!(blocker.try_grow(1536 * 1024, 1));
    let converted = Arc::new(tokio::sync::Notify::new());
    let release_ready = converted.clone();
    let release = tokio::spawn(async move {
        release_ready.notified().await;
        drop(blocker);
    });
    let memory = budget.reservation();
    let expected = Bytes::from(format!(
        "{{\"output\":\"{}\"}}",
        "real-object".repeat(20_000)
    ));
    let polls = Arc::new(AtomicUsize::new(0));
    let actual = read_captured(
        response(expected.clone(), polls.clone()),
        64 * 1024 * 1024,
        ResponseCaptureContext {
            memory: &memory,
            budget: budget.clone(),
            archive,
            request_id: Uuid::now_v7(),
            conversation: None,
            wait: Duration::from_secs(30),
            conversion_ready: Some(converted),
            adapter_envelope: 0,
        },
    )
    .await
    .unwrap();
    release.await.unwrap();
    assert_eq!(actual.as_slice(), expected.as_ref());
    assert_eq!(
        polls.load(Ordering::SeqCst),
        expected.len().div_ceil(16 * 1024)
    );
    drop(actual);
    drop(memory);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn small_component_input_retains_declared_output_envelope() {
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let memory = budget.reservation();
    let body = read_captured(
        response(Bytes::from_static(b"{}"), Arc::new(AtomicUsize::new(0))),
        256 * 1024,
        ResponseCaptureContext {
            memory: &memory,
            budget: budget.clone(),
            archive: crate::archive::ArchiveStore::memory_for_test(),
            request_id: Uuid::now_v7(),
            conversation: None,
            wait: Duration::from_secs(10),
            conversion_ready: None,
            adapter_envelope: 256 * 1024,
        },
    )
    .await
    .unwrap();
    assert!(memory.buffered_response_reserved_bytes() >= 3 * 256 * 1024);
    let envelope = memory.take_response_envelope().unwrap();
    let (release, wait) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let guest = tokio::task::spawn_blocking(move || {
        let output = vec![b'x'; 256 * 1024];
        assert_eq!(body, b"{}");
        started.send(()).unwrap();
        wait.recv().unwrap();
        (output, envelope)
    });
    ready.await.unwrap();
    drop(memory);
    assert!(budget.snapshot().0 >= 3 * 256 * 1024);
    release.send(()).unwrap();
    let (output, envelope) = guest.await.unwrap();
    assert_eq!(output.len(), 256 * 1024);
    drop(output);
    drop(envelope);
    assert_eq!(budget.snapshot().0, 0);
}

#[test]
fn object_store_failure_is_local_health_evidence_with_distinct_code() {
    let code = BoundedUpstreamError::ObjectStore.code();
    assert_eq!(code, "upstream_response_object_store");
    assert!(super::super::buffered_upstream::is_local_response_boundary(
        code
    ));
    assert!(matches!(
        upstream_error_health_terminal(code),
        UpstreamAttemptTerminal::Inconclusive
    ));
    assert_eq!(
        BoundedUpstreamError::from_stream_error("upstream_read_timeout").code(),
        "upstream_read_timeout"
    );
}

async fn s3_archive(endpoint: String) -> crate::archive::ArchiveStore {
    let mut config = crate::config::Config::for_test("sqlite::memory:".into());
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.s3_endpoint = Some(endpoint);
    config.s3_bucket = Some("unavailable-fixture".into());
    config.s3_access_key = Some("synthetic-fixture".into());
    config.s3_secret_key = Some("synthetic-fixture".into());
    config.s3_region = "us-east-1".into();
    config.s3_allow_http = true;
    crate::archive::ArchiveStore::from_config(&config)
        .await
        .unwrap()
}

#[tokio::test]
async fn failed_or_stalled_spill_returns_once_and_releases_capture_credit() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        256 * 1024,
    ));
    // Leave one page for capture, but none for conversion alongside it.
    let blocker = budget.temporary(192 * 1024).unwrap();
    let baseline = budget.snapshot();
    let memory = budget.reservation();
    for (delay, wait) in [
        (Duration::ZERO, Duration::from_secs(10)),
        (Duration::from_secs(10), Duration::from_millis(500)),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(403).set_delay(delay))
            .expect(1)
            .mount(&server)
            .await;
        let polls = Arc::new(AtomicUsize::new(0));
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            read_captured(
                response(Bytes::from_static(b"{}"), polls.clone()),
                1024,
                ResponseCaptureContext {
                    memory: &memory,
                    budget: budget.clone(),
                    archive: s3_archive(server.uri()).await,
                    request_id: Uuid::now_v7(),
                    conversation: None,
                    wait,
                    conversion_ready: None,
                    adapter_envelope: 0,
                },
            ),
        )
        .await
        .expect("neither failed nor pending PUTs may strand conversion");
        assert!(matches!(result, Err(BoundedUpstreamError::ObjectStore)));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert_eq!(budget.snapshot(), baseline);
    }
    drop(blocker);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn ram_credit_delivers_small_response_with_unreachable_object_backend() {
    let archive = s3_archive("http://127.0.0.1:9".into()).await;
    let budget = Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
        2 * 1024 * 1024,
    ));
    let memory = budget.reservation();
    let expected = Bytes::from_static(b"{\"output\":\"ram-fast-path\"}");
    let polls = Arc::new(AtomicUsize::new(0));
    let actual = tokio::time::timeout(
        Duration::from_secs(2),
        read_captured(
            response(expected.clone(), polls.clone()),
            64 * 1024 * 1024,
            ResponseCaptureContext {
                memory: &memory,
                budget: budget.clone(),
                archive,
                request_id: Uuid::now_v7(),
                conversation: None,
                wait: Duration::from_secs(10),
                conversion_ready: None,
                adapter_envelope: 0,
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(actual.as_slice(), expected.as_ref());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    drop(actual);
    drop(memory);
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn buffered_original_shares_raw_carrier_without_waiting_for_publication() {
    let directory = tempfile::tempdir().unwrap();
    let mut state = AppState::initialize(crate::config::Config::for_test(format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("shared-original.db").display()
    )))
    .await
    .unwrap();
    state.archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
    state.db = state.db.clone().with_archive(state.archive.clone());
    state.persistence_db = state
        .persistence_db
        .clone()
        .with_archive(state.archive.clone());
    let identity = crate::db::ArchiveSpoolIdentity {
        tenant_id: Uuid::now_v7(),
        request_id: Uuid::now_v7(),
        reservation_id: Uuid::now_v7(),
    };
    let expected = Bytes::from(format!("{{\"raw\":\"{}\"}}", "x".repeat(256 * 1024)));
    let polls = Arc::new(AtomicUsize::new(0));
    let (entered, release) = crate::response_archive_spool::pause_next_begin_ack_for_test(&state);
    let memory = state.proxy_memory_budget.reservation();
    let actual = tokio::time::timeout(
        Duration::from_secs(2),
        read_captured(
            response(expected.clone(), polls.clone())
                .with_scoped_original_archive_capture(&state, identity, None),
            64 * 1024 * 1024,
            ResponseCaptureContext {
                memory: &memory,
                budget: state.proxy_memory_budget.clone(),
                archive: state.archive.clone(),
                request_id: identity.request_id,
                conversation: None,
                wait: Duration::from_secs(10),
                adapter_envelope: 0,
                conversion_ready: None,
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    entered.await.unwrap();
    assert_eq!(actual.as_slice(), expected.as_ref());
    assert_eq!(
        polls.load(Ordering::SeqCst),
        expected.len().div_ceil(16 * 1024)
    );
    assert_eq!(
        state.persistence.stream_memory.snapshot().0,
        0,
        "the raw carrier must not be offered to a second ingress queue"
    );
    assert!(
        state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !state
            .archive
            .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap()
    );
    release.send(()).unwrap();
    state.persistence.drain_for_test().await;
    let object = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(object.size_bytes, expected.len() as u64);
    assert_eq!(
        object.blake3_digest,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &object, expected.len())
            .await
            .unwrap(),
        expected
    );
    drop(actual);
    drop(memory);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
}

#[tokio::test]
async fn postgres_deferred_original_keeps_its_turn_when_submission_precedes_consumption() {
    use crate::db::{ArchiveSpoolIdentity, Database, test_support::PostgresTestDatabase};

    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = PostgresTestDatabase::create(&url).await;
    let state = AppState::initialize(crate::config::Config::for_test(database.url().to_owned()))
        .await
        .unwrap();
    let journal = &state.pending_terminals;
    let budget = Duration::from_secs(5);
    for mode in ["buffered", "stream", "drop_before_selection"] {
        let id = ArchiveSpoolIdentity {
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            reservation_id: Uuid::now_v7(),
        };
        let turn = journal.register_response_turn_for_test(id, Uuid::now_v7(), Uuid::now_v7());
        let expected = Bytes::from_static(br#"{"raw":"before-selection"}"#);
        let mut original = response(expected.clone(), Arc::default())
            .with_scoped_original_archive_capture(&state, id, None);
        journal.take_claim(id.request_id).unwrap();
        assert!(journal.response_write_turn(id).is_none());
        let terminal = turn.lock().await;
        let gate = Database::gate_coverage_read_for_test(id.request_id);
        tokio::time::timeout(budget, async {
            match mode {
                "buffered" => {
                    let captured = original
                        .start_buffered_original(1024)
                        .unwrap()
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(captured.length, expected.len());
                }
                "stream" => {
                    let mut stream = original.bytes_stream();
                    assert_eq!(stream.next().await.unwrap().unwrap(), expected);
                    assert!(stream.next().await.is_none());
                }
                _ => drop(original),
            }
            gate.0.notified().await;
        })
        .await
        .unwrap_or_else(|_| panic!("{mode} publisher lost its original terminal turn"));
        let root = state
            .archive
            .raw_capture_reference(id.tenant_id, id.request_id, "response")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            root.blake3_digest,
            blake3::hash(&expected).to_hex().to_string()
        );
        drop(terminal);
        gate.1.notify_one();
        tokio::time::timeout(budget, state.persistence.drain())
            .await
            .unwrap();
    }
    drop(state);
    database.cleanup().await;
}

#[tokio::test]
async fn buffered_original_owner_drains_cancelled_and_oversized_clients_but_never_seals_read_errors()
 {
    for mode in ["cancel", "oversize", "read_error", "before_selection"] {
        let directory = tempfile::tempdir().unwrap();
        let mut state = AppState::initialize(crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("owned-original.db").display()
        )))
        .await
        .unwrap();
        state.archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
        state.db = state.db.clone().with_archive(state.archive.clone());
        state.persistence_db = state
            .persistence_db
            .clone()
            .with_archive(state.archive.clone());
        let identity = crate::db::ArchiveSpoolIdentity {
            tenant_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            reservation_id: Uuid::now_v7(),
        };
        let expected = Bytes::from_static(b"{\"raw\":\"original-before-any-conversion\"}");
        let observed = Arc::new(tokio::sync::Notify::new());
        let polls = Arc::new(AtomicUsize::new(0));
        let (send, receive) = tokio::sync::mpsc::channel(1);
        let mut response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: http::Version::HTTP_11,
            content_length: None,
            stream: Box::pin(futures_util::stream::unfold(
                (receive, observed.clone(), polls.clone()),
                |(mut receive, observed, polls)| async move {
                    receive.recv().await.map(|chunk| {
                        polls.fetch_add(1, Ordering::SeqCst);
                        observed.notify_one();
                        (chunk, (receive, observed, polls))
                    })
                },
            )),
        }
        .with_scoped_original_archive_capture(&state, identity, None);
        let receive = if mode == "before_selection" {
            None
        } else {
            Some(
                response
                    .start_buffered_original(if mode == "oversize" { 4 } else { 1024 })
                    .unwrap(),
            )
        };
        drop(response);
        send.send(Ok(expected.slice(..8))).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), observed.notified())
            .await
            .unwrap();
        if mode == "oversize" {
            assert!(matches!(
                receive.unwrap().await.unwrap(),
                Err(BoundedUpstreamError::ResponseTooLarge)
            ));
        } else {
            drop(receive);
        }
        send.send(if mode == "read_error" {
            Err(super::super::upstream_response::UPSTREAM_STREAM_ERROR)
        } else {
            Ok(expected.slice(8..))
        })
        .await
        .unwrap();
        drop(send);
        state.persistence.drain_for_test().await;
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        let object = state
            .archive
            .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
            .await
            .unwrap();
        if mode == "read_error" {
            assert!(object.is_none(), "a prefix is not a complete original");
            assert!(
                state
                    .archive
                    .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
                    .await
                    .unwrap()
            );
        } else {
            let object = object.unwrap();
            assert_eq!(object.size_bytes, expected.len() as u64);
            assert_eq!(
                object.blake3_digest,
                blake3::hash(&expected).to_hex().to_string()
            );
            assert_eq!(
                state
                    .archive
                    .get_tenant_content(identity.tenant_id, &object, expected.len())
                    .await
                    .unwrap(),
                expected
            );
            assert!(
                !state
                    .archive
                    .raw_capture_failed(identity.tenant_id, identity.request_id, "response")
                    .await
                    .unwrap()
            );
        }
        assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
        assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
    }
}
