use super::*;
use std::convert::Infallible;

const TEXT_ROUTES: [&str; 5] = [
    "/v1/chat/completions",
    "/v1/alpha/search",
    "/v1/embeddings",
    "/v1/messages",
    "/v1/messages/count_tokens",
];

#[tokio::test]
async fn responses_empty_uploads_account_before_first_chunk_and_cancel() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = Arc::new(memory::ProxyMemoryBudget::new(64 * 1024 * 1024));
    let mut tasks = Vec::new();
    for index in 0..65 {
        let (started, polled) = tokio::sync::oneshot::channel();
        let body = Body::from_stream(futures_util::stream::once(async move {
            let _ = started.send(());
            std::future::pending::<Result<bytes::Bytes, Infallible>>().await
        }));
        let path = if index % 2 == 0 {
            "/v1/responses"
        } else {
            "/v1/responses/compact"
        };
        let request = Request::post(path).body(body).unwrap();
        let active_budget = budget.clone();
        let active_spool = spool.clone();
        tasks.push(tokio::spawn(async move {
            admit(request, Some(&active_budget), &active_spool).await
        }));
        polled.await.unwrap();
        assert_eq!(spool.snapshot().active_files, index + 1);
        assert!(budget.snapshot().0 >= (index + 1) * 64 * 1024);
        assert_eq!(spool.snapshot().used_bytes, 0);
    }
    for task in tasks {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    assert_eq!(budget.snapshot().0, 0);
    assert_eq!(spool.snapshot().active_files, 0);
}

#[tokio::test]
async fn responses_full_memory_spills_and_preserves_the_complete_body() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = memory::ProxyMemoryBudget::new(1024 * 1024);
    for path in ["/v1/responses", "/v1/responses/compact"] {
        let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = polled.clone();
        let body = Body::from_stream(futures_util::stream::once(async move {
            observed.store(true, Ordering::Release);
            Ok::<_, Infallible>(bytes::Bytes::from_static(b"{}"))
        }));
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let mut waiting = Box::pin(admit(
            Request::post(path).body(body).unwrap(),
            Some(&budget),
            &spool,
        ));
        futures_util::future::poll_fn(|context| {
            assert!(std::future::Future::poll(waiting.as_mut(), context).is_pending());
            if budget.required_waiters_for_test() > 0 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        drop(held);
        let admitted = waiting.await.unwrap();
        assert!(polled.load(Ordering::Acquire));
        let owner = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap();
        assert_eq!(owner.read_all().await.unwrap(), "{}");
        assert!(!owner.upload_outcome().await);
        assert!(budget.snapshot().0 > 0);
        assert_eq!(spool.snapshot().active_files, 1);
        drop(admitted);
        assert_eq!(spool.snapshot().active_files, 0);
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn responses_frame_budget_and_spool_owner_release_independently() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    for path in ["/v1/responses", "/v1/responses/compact"] {
        let budget = memory::ProxyMemoryBudget::new(128 * 1024);
        let archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
        let durable_spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned())
            .with_archive(archive.clone());
        let large = vec![b'x'; 256 * 1024];
        assert!(large.len() > budget.snapshot().1);
        let spilled = admit(
            Request::post(path).body(Body::from(large.clone())).unwrap(),
            Some(&budget),
            &durable_spool,
        )
        .await
        .unwrap();
        let owner = spilled
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap();
        assert!(owner.upload_outcome().await);
        let staging =
            request_spool::request_body_staging_key(owner.object_locator().unwrap()).unwrap();
        let segment_prefix = format!("{}/carrier-", staging.canonical_prefix());
        let segments = owner.carrier().unwrap().object_segments_for_test();
        assert!(
            !segments.is_empty(),
            "the pressure source must contain actual spilled segments"
        );
        for segment in segments {
            let suffix = segment
                .object_locator
                .strip_prefix(&segment_prefix)
                .unwrap();
            assert!(uuid::Uuid::parse_str(suffix).is_ok());
            assert!(segment.size_bytes > 0 && segment.size_bytes <= 64 * 1024);
            let bytes = archive.get(&segment.object_locator).await.unwrap();
            assert_eq!(bytes.len() as u64, segment.size_bytes);
            assert_eq!(
                blake3::hash(&bytes).to_hex().as_str(),
                segment.blake3_digest
            );
            assert!(bytes.iter().all(|byte| *byte == b'x'));
        }
        assert_eq!(owner.read_all().await.unwrap().as_ref(), large.as_slice());
        assert!(
            budget.snapshot().0 > 0,
            "the live source still owns its metadata credit"
        );
        assert_eq!(durable_spool.snapshot().active_files, 1);
        drop(spilled);
        durable_spool.drain_uploads().await;
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(durable_spool.snapshot().used_bytes, 0);
        assert_eq!(durable_spool.snapshot().active_files, 0);
        let small = admit(
            Request::post(path).body(Body::from("{}")).unwrap(),
            Some(&budget),
            &durable_spool,
        )
        .await
        .unwrap();
        let small_owner = small
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap();
        assert!(small_owner.upload_outcome().await);
        assert_eq!(small_owner.read_all().await.unwrap(), "{}");
        drop(small);
        durable_spool.drain_uploads().await;
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(durable_spool.snapshot().active_files, 0);
        let budget = memory::ProxyMemoryBudget::new(1024 * 1024);
        let admitted = admit(
            Request::post(path).body(Body::from("{}")).unwrap(),
            Some(&budget),
            &spool,
        )
        .await
        .unwrap();
        let owner = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap()
            .clone();
        let reservation = admitted
            .extensions()
            .get::<Arc<memory::ProxyMemoryReservation>>()
            .unwrap()
            .clone();
        let metadata_bytes = budget.snapshot().0;
        drop(admitted);
        reservation.release_rejected_request();
        assert_eq!(budget.snapshot().0, metadata_bytes);
        assert_eq!(owner.read_all().await.unwrap(), "{}");
        assert!(!owner.upload_outcome().await);
        drop(owner);
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(spool.snapshot().active_files, 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

async fn admit(
    request: Request,
    budget: Option<&memory::ProxyMemoryBudget>,
    spool: &request_spool::RequestSpoolAdmission,
) -> Result<Request, GatewayBodyAdmissionError> {
    admit_gateway_request_body_with_memory(
        request,
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(0)),
        16 * 1024 * 1024,
        crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
        budget,
        spool,
    )
    .await
}

#[tokio::test]
async fn metered_text_reads_bypass_count_and_refund_unused_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = memory::ProxyMemoryBudget::new(16 * 1024 * 1024);
    for path in TEXT_ROUTES {
        let request = Request::post(path)
            .header(header::CONTENT_LENGTH, "2")
            .body(Body::from("{}"))
            .unwrap();
        let admitted = admit(request, Some(&budget), &spool).await.unwrap();
        assert!(
            admitted
                .extensions()
                .get::<Arc<memory::ProxyMemoryReservation>>()
                .is_some()
        );
        let used = budget.snapshot().0;
        assert!(used >= 2 * memory::REQUEST_MEMORY_WEIGHT);
        assert!(used < MAX_DEFAULT_BODY * memory::REQUEST_MEMORY_WEIGHT);
        let source = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .cloned();
        assert!(source.is_some());
        match source {
            Some(source) => {
                assert_eq!(source.read_all().await.unwrap(), "{}");
                drop(source);
                drop(admitted);
            }
            None => assert_eq!(
                to_bytes(admitted.into_body(), MAX_DEFAULT_BODY)
                    .await
                    .unwrap(),
                "{}"
            ),
        }
        assert_eq!(budget.snapshot().0, 0);
    }
    assert_eq!(spool.snapshot().active_files, 0);
}

#[tokio::test]
async fn metered_text_full_byte_budget_distinguishes_capture_and_materialization() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = memory::ProxyMemoryBudget::new(16 * 1024 * 1024);
    for path in TEXT_ROUTES {
        let held = budget.reservation();
        assert!(held.try_grow(16 * 1024 * 1024, 1));
        let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = polled.clone();
        let body = Body::from_stream(futures_util::stream::once(async move {
            observed.store(true, Ordering::Release);
            Ok::<_, Infallible>(bytes::Bytes::from_static(b"{}"))
        }));
        let request = Request::post(path).body(body).unwrap();
        let mut waiting = Box::pin(admit(request, Some(&budget), &spool));
        futures_util::future::poll_fn(|context| {
            assert!(std::future::Future::poll(waiting.as_mut(), context).is_pending());
            if budget.required_waiters_for_test() > 0 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        assert_eq!(budget.snapshot().0, 16 * 1024 * 1024);
        drop(held);
        let admitted = waiting.await.unwrap();
        assert_eq!(budget.required_waiters_for_test(), 0);
        assert!(polled.load(Ordering::Acquire));
        let source = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap()
            .clone();
        assert_eq!(source.read_all().await.unwrap(), "{}");
        assert_eq!(spool.snapshot().active_files, 1);
        assert!(
            budget.snapshot().0 > 0,
            "the admitted source retains real byte credit"
        );
        drop(source);
        drop(admitted);
        assert_eq!(spool.snapshot().active_files, 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        assert_eq!(budget.snapshot().0, 0);
    }
    assert_eq!(budget.snapshot().0, 0);
}

#[tokio::test]
async fn readers_without_complete_byte_admission_keep_the_count_gate() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = memory::ProxyMemoryBudget::new(128 * 1024 * 1024);
    for path in [
        "/v1/images/generations",
        "/v1/audio/transcriptions",
        "/v1/generations",
        "/v1/videos/generations",
        "/self/unclassified",
    ] {
        assert!(matches!(
            admit(
                Request::post(path).body(Body::empty()).unwrap(),
                Some(&budget),
                &spool
            )
            .await,
            Err(GatewayBodyAdmissionError::CapacityExhausted)
        ));
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(spool.snapshot().active_files, 0);
    }
    for path in TEXT_ROUTES {
        assert!(matches!(
            admit(
                Request::post(path).body(Body::empty()).unwrap(),
                None,
                &spool
            )
            .await,
            Err(GatewayBodyAdmissionError::CapacityExhausted)
        ));
    }
}

#[tokio::test]
async fn metered_text_inference_crosses_old_limit_and_releases_owners() {
    let directory = tempfile::tempdir().unwrap();
    let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
    let budget = memory::ProxyMemoryBudget::new(64 * 1024 * 1024);
    let payload = bytes::Bytes::from(vec![b'x'; MAX_DEFAULT_BODY + 1]);
    for path in TEXT_ROUTES {
        for declared in [false, true] {
            let mut request = Request::post(path);
            if declared {
                request = request.header(header::CONTENT_LENGTH, payload.len());
            }
            let result = admit(
                request.body(Body::from(payload.clone())).unwrap(),
                Some(&budget),
                &spool,
            )
            .await;
            let admitted = result.unwrap();
            let source = admitted
                .extensions()
                .get::<Arc<request_spool::RequestSpool>>()
                .unwrap()
                .clone();
            assert_eq!(source.read_all().await.unwrap(), payload);
            drop(source);
            drop(admitted);
            assert_eq!(budget.snapshot().0, 0);
            assert_eq!(spool.snapshot().active_files, 0);
        }
        let false_length = Request::post(path)
            .header(header::CONTENT_LENGTH, "1")
            .body(Body::from("{}"))
            .unwrap();
        assert!(matches!(admit(false_length, Some(&budget), &spool).await,
            Err(GatewayBodyAdmissionError::Rejected(rejection))
                if rejection.reason == GatewayBodyRejectionReason::BodyLimitExceeded));
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(spool.snapshot().active_files, 0);
    }
}
