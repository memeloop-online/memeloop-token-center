//! Deterministic queue contracts: gates are semaphore ownership, never sleeps.
use super::*;
use crate::api::proxy::persistence::{Persistence, WorkspaceRole};

#[tokio::test]
async fn sealed_response_reuses_its_object_while_all_upload_resources_are_busy() {
    use crate::gateway_body::carrier::{BodyCarrier, CarrierCapture};

    let (_directory, state, _pool, identity) =
        crate::response_archive_spool::tests::fixture().await;
    let staging = state
        .archive
        .new_response_staging_key(identity.request_id, None)
        .unwrap();
    let locator = format!("{}/body.json", staging.canonical_prefix());
    let mut writer = state.archive.start_writer(&locator).await.unwrap();
    writer.write(Bytes::from_static(b"sealed")).await.unwrap();
    let staged = writer.finish_staged().await.unwrap();
    let source = BodyCarrier::from_owned_staged(
        staged.clone(),
        staging,
        CarrierCapture::new(
            state.proxy_memory_budget.clone(),
            Some(state.archive.clone()),
            staging,
        ),
        Arc::new(()),
    )
    .unwrap();
    let _slots = state
        .proxy_archive_stream_permits
        .clone()
        .acquire_many_owned(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32)
        .await
        .unwrap();
    let _first = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let _second = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let memory = Arc::new(CaptureQueueMemory {
        _local_metrics: None,
        _archive_permit: None,
        reservation: None,
        _workspace: None,
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        publish_captured_response(
            state.clone(),
            identity,
            CapturedResponse {
                source,
                staging,
                write_turn: None,
            },
            memory,
            CaptureTarget::Response,
        ),
    )
    .await
    .expect("a sealed source must not join the multipart upload queue")
    .unwrap();
    let published = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.size_bytes, staged.size_bytes);
    assert_eq!(published.blake3_digest, staged.blake3_digest);
}

#[tokio::test]
async fn legacy_try_workspace_retries_stay_behind_existing_raw_waiters() {
    let persistence = Persistence::default();
    let held = persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let held_other = persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut front = Box::pin(persistence.multipart_workspace(WorkspaceRole::RequestRaw));
    assert!(futures_util::poll!(&mut front).is_pending());
    // This is the old response-stage/offload attempt: it never joins FIFO.
    assert!(
        persistence
            .try_multipart_workspace(WorkspaceRole::ResponseStage)
            .is_err()
    );
    drop(held);
    let mut current = front.await.unwrap();
    for _ in 0..3 {
        let mut next_raw = Box::pin(persistence.multipart_workspace(WorkspaceRole::RequestRaw));
        assert!(futures_util::poll!(&mut next_raw).is_pending());
        assert!(
            persistence
                .try_multipart_workspace(WorkspaceRole::ResponseStage)
                .is_err()
        );
        drop(current);
        current = next_raw.await.unwrap();
        assert!(
            persistence
                .try_multipart_workspace(WorkspaceRole::ResponseStage)
                .is_err()
        );
    }
    assert!(
        persistence
            .render()
            .contains("archive_workspace_waiting{operation=\"response_stage\"} 0")
    );
    drop(current);
    drop(held_other);
    assert_eq!(persistence.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
async fn response_upload_joins_fifo_between_raw_writers_and_releases_cancelled_waits() {
    let (_directory, state, _pool, _) = crate::response_archive_spool::tests::fixture().await;
    let held = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let other = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut front = Box::pin(
        state
            .persistence
            .multipart_workspace(WorkspaceRole::RequestRaw),
    );
    assert!(futures_util::poll!(&mut front).is_pending());
    let mut response = Box::pin(response_upload_workspace(&state, None));
    assert!(futures_util::poll!(&mut response).is_pending());
    let mut after = Box::pin(
        state
            .persistence
            .multipart_workspace(WorkspaceRole::RequestRaw),
    );
    assert!(futures_util::poll!(&mut after).is_pending());
    assert_eq!(
        state.proxy_archive_stream_permits.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
    drop(held);
    let front = front.await.unwrap();
    assert!(futures_util::poll!(&mut response).is_pending());
    drop(front);
    let response = response.await.unwrap();
    assert!(futures_util::poll!(&mut after).is_pending());
    drop(response);
    drop(after.await.unwrap());
    drop(other);
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
    let upload_slots = state
        .proxy_archive_stream_permits
        .clone()
        .acquire_many_owned(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32)
        .await
        .unwrap();
    let mut unavailable_upload = Box::pin(response_upload_workspace(&state, None));
    assert!(futures_util::poll!(&mut unavailable_upload).is_pending());
    assert_eq!(
        state.persistence.upload_workspace.snapshot().0,
        0,
        "no workspace held while waiting for upload"
    );
    let raw = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    drop(raw);
    drop(unavailable_upload);
    drop(upload_slots);
    assert_eq!(
        state.proxy_archive_stream_permits.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
async fn one_upload_slot_serves_two_waiters_in_order_and_recovers_a_cancelled_grant() {
    let (_directory, state, _pool, _) = crate::response_archive_spool::tests::fixture().await;
    let slots = &state.proxy_archive_stream_permits;
    let held = slots
        .clone()
        .acquire_many_owned(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32 - 1)
        .await
        .unwrap();
    for cancel_first in [false, true] {
        let last = slots.clone().acquire_owned().await.unwrap();
        let mut first = Box::pin(response_upload_workspace(&state, None));
        let mut second = Box::pin(response_upload_workspace(&state, None));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
        drop(last);
        if cancel_first {
            drop(first);
        } else {
            let std::task::Poll::Ready(Ok(admitted)) = futures_util::poll!(&mut first) else {
                panic!("the first waiter passed its only usable grant to the second");
            };
            assert!(futures_util::poll!(&mut second).is_pending());
            drop(admitted);
        }
        let std::task::Poll::Ready(Ok(admitted)) = futures_util::poll!(&mut second) else {
            panic!("the second waiter must make progress after release or cancellation");
        };
        assert_eq!(slots.available_permits(), 0);
        drop(admitted);
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
    }
    drop(held);
    assert_eq!(
        slots.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
}

#[tokio::test]
async fn acknowledged_owner_returns_upload_slot_before_joining_workspace_fifo() {
    let (_directory, state, _pool, _) = crate::response_archive_spool::tests::fixture().await;
    let slots = &state.proxy_archive_stream_permits;
    let receipt_slot = slots.clone().acquire_owned().await.unwrap();
    let held = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let other = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut earlier = Box::pin(
        state
            .persistence
            .multipart_workspace(WorkspaceRole::RequestRaw),
    );
    assert!(futures_util::poll!(&mut earlier).is_pending());
    let mut response = Box::pin(response_upload_workspace(&state, Some(receipt_slot)));
    assert!(futures_util::poll!(&mut response).is_pending());
    assert_eq!(
        slots.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
    drop(held);
    let earlier = earlier.await.unwrap();
    assert!(futures_util::poll!(&mut response).is_pending());
    drop(response);
    drop(earlier);
    drop(other);
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
    assert_eq!(
        slots.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
}

#[tokio::test]
async fn complete_response_waits_in_fifo_then_publishes_exact_original_without_client_budget() {
    let (_directory, state, _pool, identity) =
        crate::response_archive_spool::tests::fixture().await;
    let held = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let other = state
        .persistence
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut front = Box::pin(
        state
            .persistence
            .multipart_workspace(WorkspaceRole::RequestRaw),
    );
    assert!(futures_util::poll!(&mut front).is_pending());
    let mut producer = ResponseArchiveProducer::begin_original(&state, identity)
        .await
        .unwrap();
    let expected = Bytes::from(vec![b'p'; 512 * 1024]);
    for chunk in expected.chunks(4096) {
        assert!(producer.try_offer(Bytes::copy_from_slice(chunk)));
    }
    let settlement = producer.seal().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !state
            .persistence
            .render()
            .contains("archive_workspace_waiting{operation=\"response_stage\"} 1")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("complete response must enter FIFO rather than a silent try/spill loop");
    assert!(state.persistence.stream_memory.snapshot().0 > 0);
    assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
    let mut after = Box::pin(
        state
            .persistence
            .multipart_workspace(WorkspaceRole::RequestRaw),
    );
    assert!(futures_util::poll!(&mut after).is_pending());
    drop(held);
    drop(front.await.unwrap());
    // The remaining occupied envelope stays held: only the single released
    // envelope can service response and the later raw writer in FIFO order.
    let after = tokio::time::timeout(std::time::Duration::from_secs(5), after)
        .await
        .unwrap()
        .unwrap();
    drop(after);
    drop(other);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        settlement.wait_result_for_test(),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let reference = state
        .archive
        .raw_capture_reference(identity.tenant_id, identity.request_id, "response")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reference.size_bytes, expected.len() as u64);
    assert_eq!(
        reference.blake3_digest,
        blake3::hash(&expected).to_hex().to_string()
    );
    assert_eq!(
        state
            .archive
            .get_tenant_content(identity.tenant_id, &reference, expected.len())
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
    assert_eq!(state.persistence.stream_memory.snapshot().0, 0);
    assert_eq!(state.persistence.upload_workspace.snapshot().0, 0);
    assert_eq!(
        state.proxy_archive_stream_permits.available_permits(),
        crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
    );
}
