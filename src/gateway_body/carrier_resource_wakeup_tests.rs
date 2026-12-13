use super::*;
use crate::api::proxy::persistence::{Persistence, WorkspaceRole};

async fn fixture() -> (Arc<BodyCarrier>, Arc<ProxyMemoryBudget>, Arc<Persistence>) {
    fixture_sized(128 * 1024).await
}

const MULTIPART_FIXTURE_BYTES: usize = crate::archive::ARCHIVE_MULTIPART_PART_BYTES + 1;

async fn fixture_sized(
    size: usize,
) -> (Arc<BodyCarrier>, Arc<ProxyMemoryBudget>, Arc<Persistence>) {
    let memory = Arc::new(ProxyMemoryBudget::new(
        (size.next_multiple_of(64 * 1024) * 2) as u64,
    ));
    let workspace = Arc::new(Persistence::default());
    let key = ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        uuid::Uuid::now_v7(),
    )
    .unwrap();
    let credit = memory.try_reserve_ingress_bytes(size).unwrap();
    let mut source = BodyCarrier::capture_owned(
        stream::iter([Ok::<_, std::io::Error>((
            Bytes::from(vec![b'x'; size]),
            Some(credit),
        ))]),
        CarrierCapture::new(memory.clone(), None, key),
    )
    .await
    .unwrap();
    let inner = Arc::get_mut(&mut source).unwrap();
    inner.archive = Some(ArchiveStore::memory_for_test());
    inner.workspace = Some(workspace.clone());
    (source, memory, workspace)
}

async fn real_archive_at(endpoint: &str) -> ArchiveStore {
    let mut config = crate::config::Config::for_test("sqlite::memory:".into());
    config.archive_backend = crate::config::ArchiveBackend::S3;
    config.s3_endpoint = Some(endpoint.to_owned());
    config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
    config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
    config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
    config.s3_allow_http = true;
    ArchiveStore::from_config(&config).await.unwrap()
}

async fn real_fixture() -> (Arc<BodyCarrier>, Arc<ProxyMemoryBudget>, Arc<Persistence>) {
    real_fixture_sized(128 * 1024).await
}

async fn real_fixture_sized(
    size: usize,
) -> (Arc<BodyCarrier>, Arc<ProxyMemoryBudget>, Arc<Persistence>) {
    let (mut source, memory, workspace) = fixture_sized(size).await;
    Arc::get_mut(&mut source).unwrap().archive =
        Some(real_archive_at(&std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap()).await);
    (source, memory, workspace)
}

#[tokio::test(start_paused = true)]
async fn resource_wait_wakes_immediately_after_source_ram_is_released() {
    let (source, memory, workspace) = fixture_sized(MULTIPART_FIXTURE_BYTES).await;
    let outside = memory
        .try_reserve_ingress_bytes(MULTIPART_FIXTURE_BYTES)
        .unwrap();
    let a = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let b = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut waiting = Box::pin(source.reserve_workspace(64 * 1024));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(outside);
    let acquired = match futures_util::poll!(&mut waiting) {
        std::task::Poll::Ready(Ok(lease)) => lease,
        _ => panic!("available source credit must wake without advancing retry time"),
    };
    drop(waiting);
    drop(acquired);
    drop(a);
    drop(b);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn workspace_release_offloads_self_owned_source_without_waiting_for_its_own_ram() {
    let (source, memory, workspace) = real_fixture_sized(MULTIPART_FIXTURE_BYTES).await;
    let outside = memory
        .try_reserve_ingress_bytes(MULTIPART_FIXTURE_BYTES)
        .unwrap();
    let a = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let b = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut waiting = Box::pin(source.reserve_workspace(64 * 1024));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(a);
    let lease = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &*source.segments[0].lock().unwrap(),
        Segment::Object(_)
    ));
    assert_eq!(source.len(), MULTIPART_FIXTURE_BYTES as u64);
    drop(lease);
    drop(outside);
    drop(b);
    let mut stream = source.open_stream();
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        bytes += chunk.len();
        hash.update(&chunk);
    }
    assert_eq!(bytes, source.len() as usize);
    assert_eq!(hash.finalize().to_hex().as_str(), source.digest());
    drop(stream);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test(start_paused = true)]
async fn cancelled_resource_race_drops_both_fifo_waiters_and_keeps_original() {
    let (source, memory, workspace) = fixture_sized(MULTIPART_FIXTURE_BYTES).await;
    let outside = memory
        .try_reserve_ingress_bytes(MULTIPART_FIXTURE_BYTES)
        .unwrap();
    let a = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let b = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut waiting = Box::pin(source.reserve_workspace(64 * 1024));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(
        workspace
            .render()
            .contains("archive_workspace_waiting{operation=\"carrier_spill\"} 1")
    );
    drop(waiting);
    assert!(
        workspace
            .render()
            .contains("archive_workspace_waiting{operation=\"carrier_spill\"} 0")
    );
    assert!(matches!(
        &*source.segments[0].lock().unwrap(),
        Segment::Ram(_)
    ));
    drop(outside);
    let free = memory
        .try_reserve_ingress_bytes(MULTIPART_FIXTURE_BYTES)
        .expect("cancelled acquisition cannot retain free credit");
    drop(free);
    drop(a);
    drop(b);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn derived_source_can_spill_its_parent_after_workspace_wakes() {
    let (source, memory, workspace) = real_fixture_sized(MULTIPART_FIXTURE_BYTES).await;
    let child = BodyCarrier::capture_owned(
        stream::empty::<Result<(Bytes, Option<OwnedSemaphorePermit>), std::io::Error>>(),
        CarrierCapture::derived_from(&source, source.staging),
    )
    .await
    .unwrap();
    let outside = memory
        .try_reserve_ingress_bytes(MULTIPART_FIXTURE_BYTES)
        .unwrap();
    let a = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let b = workspace
        .multipart_workspace(WorkspaceRole::RequestRaw)
        .await
        .unwrap();
    let mut waiting = Box::pin(child.reserve_workspace(64 * 1024));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(a);
    let lease = waiting.await.unwrap();
    assert!(matches!(
        &*source.segments[0].lock().unwrap(),
        Segment::Object(_)
    ));
    drop(lease);
    drop(outside);
    drop(b);
    drop(child);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn actual_put_is_not_cancelled_when_ram_wakes_and_lost_ack_keeps_source() {
    use crate::recovery_object_proxy::RecoveryObjectProxy;
    for lose_ack in [false, true] {
        let proxy =
            RecoveryObjectProxy::start(&std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap()).await;
        let mut config = crate::config::Config::for_test("sqlite::memory:".into());
        config.archive_backend = crate::config::ArchiveBackend::S3;
        config.s3_endpoint = Some(proxy.endpoint().into());
        config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
        config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
        config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
        config.s3_allow_http = true;
        let (mut source, memory, workspace) = fixture().await;
        Arc::get_mut(&mut source).unwrap().archive =
            Some(ArchiveStore::from_config(&config).await.unwrap());
        let outside = memory.try_reserve_ingress_bytes(128 * 1024).unwrap();
        let a = workspace
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let b = workspace
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let put = proxy.gate_body_put();
        proxy.lose_body_put_ack(lose_ack);
        let waiter = tokio::spawn({
            let source = source.clone();
            async move { source.reserve_workspace(64 * 1024).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), put.entered())
            .await
            .expect("paid PUT must start while both multipart workspaces are occupied");
        assert_eq!(
            workspace.upload_workspace.snapshot().0,
            workspace.upload_workspace.snapshot().1
        );
        drop(outside);
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "RAM availability cannot cancel a started PUT"
        );
        assert_eq!(proxy.counts().get("body_put"), Some(&1));
        put.release();
        let lease = tokio::time::timeout(std::time::Duration::from_secs(30), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if lose_ack {
            assert!(matches!(
                &*source.segments[0].lock().unwrap(),
                Segment::Ram(_)
            ));
            assert!(
                source
                    .owned_objects
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, settled)| !settled)
            );
        } else {
            assert!(matches!(
                &*source.segments[0].lock().unwrap(),
                Segment::Object(_)
            ));
            assert_eq!(proxy.counts().get("body_put"), Some(&1));
        }
        drop(lease);
        drop(a);
        drop(b);
        proxy.lose_body_put_ack(false);
        let mut replay = source.open_stream();
        let mut hash = blake3::Hasher::new();
        let mut count = 0;
        while let Some(chunk) = replay.next().await {
            let chunk = chunk.unwrap();
            count += chunk.len();
            hash.update(&chunk);
        }
        assert_eq!(count, source.len() as usize);
        assert_eq!(hash.finalize().to_hex().as_str(), source.digest());
        drop(replay);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(workspace.upload_workspace.snapshot().0, 0);
    }
    paid_capture_group_uses_one_owner_and_keeps_all_frames_on_unknown_ack().await;
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn credited_long_response_preserves_opportunistic_spill_above_source_capacity() {
    let (template, _, workspace) = real_fixture().await;
    let archive = template.archive.clone().unwrap();
    let staging = template.staging;
    drop(template);
    let memory = Arc::new(ProxyMemoryBudget::new_archive_source(4 * 1024 * 1024));
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let input = stream::iter(0..80).map({
        let memory = memory.clone();
        let peak = peak.clone();
        move |index| {
            let credit = memory
                .try_reserve_ingress_bytes(64 * 1024)
                .expect("paced credited stream must reclaim prior source allocations");
            peak.fetch_max(memory.snapshot().0, std::sync::atomic::Ordering::Relaxed);
            Ok::<_, std::io::Error>((Bytes::from(vec![index as u8; 64 * 1024]), Some(credit)))
        }
    });
    let source = BodyCarrier::capture_owned(
        input,
        CarrierCapture::new(memory.clone(), Some(archive), staging)
            .with_upload_workspace(workspace.clone()),
    )
    .await
    .unwrap();
    assert_eq!(source.len(), 5 * 1024 * 1024);
    // Healthy equal-sized ACKs must reclaim the prior allocation rather
    // than alternate retained and unretained RAM segments.
    let retained_limit = memory.snapshot().3;
    assert!(peak.load(std::sync::atomic::Ordering::Relaxed) <= retained_limit + 64 * 1024);
    let ram_bytes: usize = source
        .segments
        .iter()
        .map(|segment| match &*segment.lock().unwrap() {
            Segment::Ram(bytes) => bytes.len(),
            Segment::Packed(frame) => frame.bytes.len(),
            Segment::Object(_) => 0,
        })
        .sum();
    assert!(ram_bytes <= retained_limit);
    assert!(
        source
            .segments
            .iter()
            .any(|s| matches!(&*s.lock().unwrap(), Segment::Object(_)))
    );
    let mut replay = source.open_stream();
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0;
    while let Some(chunk) = replay.next().await {
        let chunk = chunk.unwrap();
        bytes += chunk.len();
        hash.update(&chunk);
    }
    assert_eq!(bytes, 5 * 1024 * 1024);
    assert_eq!(hash.finalize().to_hex().as_str(), source.digest());
    drop(replay);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn credited_spill_observation_distinguishes_workspace_pressure_from_put_ack() {
    for lose_ack in [false, true] {
        let proxy = crate::recovery_object_proxy::RecoveryObjectProxy::start(
            &std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap(),
        )
        .await;
        let (mut source, memory, workspace) = fixture().await;
        Arc::get_mut(&mut source).unwrap().archive = Some(real_archive_at(proxy.endpoint()).await);
        let a = workspace
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let b = workspace
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let (multipart, _, _) = fixture_sized(MULTIPART_FIXTURE_BYTES).await;
        let mut multipart = multipart;
        Arc::get_mut(&mut multipart).unwrap().workspace = Some(workspace.clone());
        let mut pressure = SpillObservation::new(
            multipart.memory.clone(),
            Some(workspace.clone()),
            multipart.staging,
        );
        pressure.accepted(MULTIPART_FIXTURE_BYTES);
        pressure.begin(64 * 1024);
        let rejected = multipart.offload_one_bytes(None).await;
        assert!(matches!(
            &rejected,
            Err(AppError::Storage {
                code: "carrier_workspace_unavailable",
                ..
            })
        ));
        pressure.finish(&rejected);
        assert_eq!(pressure.workspace_rejections, 1);
        assert_eq!(pressure.offloaded_bytes, 0);
        assert_eq!(pressure.ram_bytes, Some(MULTIPART_FIXTURE_BYTES as u64));
        assert!(matches!(
            &*multipart.segments[0].lock().unwrap(),
            Segment::Ram(_)
        ));
        let mut observation =
            SpillObservation::new(memory.clone(), Some(workspace.clone()), source.staging);
        observation.accepted(128 * 1024);
        let gate = proxy.gate_body_put();
        proxy.lose_body_put_ack(lose_ack);
        observation.begin(64 * 1024);
        let write = tokio::spawn({
            let source = source.clone();
            async move { source.offload_one_bytes(None).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered())
            .await
            .unwrap();
        assert!(!write.is_finished());
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.ram_bytes, Some(128 * 1024));
        assert_eq!(
            workspace.upload_workspace.snapshot().0,
            workspace.upload_workspace.snapshot().1
        );
        gate.release();
        let result = tokio::time::timeout(std::time::Duration::from_secs(20), write)
            .await
            .unwrap()
            .unwrap();
        observation.finish(&result);
        assert_eq!(observation.workspace_rejections, 0);
        if lose_ack {
            assert!(result.is_err());
            assert_eq!(observation.other_errors, 1);
            assert_eq!(observation.offloaded_bytes, 0);
            assert_eq!(observation.ram_bytes, Some(128 * 1024));
        } else {
            assert_eq!(result.unwrap(), Some(128 * 1024));
            assert_eq!(observation.successes, 1);
            assert_eq!(observation.offloaded_bytes, 128 * 1024);
            assert_eq!(observation.ram_bytes, Some(0));
            observation.begin(64 * 1024);
            let result = source.offload_one_bytes(None).await;
            observation.finish(&result);
            assert_eq!(result.unwrap(), None);
            assert_eq!(observation.no_ram, 1);
        }
        proxy.lose_body_put_ack(false);
        drop(a);
        drop(b);
        let mut replay = source.open_stream();
        let mut restored = Vec::new();
        while let Some(chunk) = replay.next().await {
            restored.extend_from_slice(&chunk.unwrap());
        }
        drop(replay);
        assert_eq!(restored, vec![b'x'; 128 * 1024]);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(workspace.upload_workspace.snapshot().0, 0);
    }
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn credited_mixed_grains_replace_bytes_without_releasing_external_clones() {
    for sizes in [[65_536usize, 417_792], [417_792, 65_536]] {
        let (template, _, workspace) = real_fixture().await;
        let archive = template.archive.clone().unwrap();
        let staging = template.staging;
        drop(template);
        let memory = Arc::new(ProxyMemoryBudget::new_archive_source(4 * 1024 * 1024));
        let mut expected = blake3::Hasher::new();
        let mut length = 0usize;
        // Fill retained with equal old segments before changing grain.
        let schedule: Vec<usize> = (0..96)
            .map(|index| {
                if index < 16 {
                    sizes[0]
                } else {
                    sizes[(index / 16) % 2]
                }
            })
            .collect();
        for (index, size) in schedule.iter().copied().enumerate() {
            expected.update(&vec![index as u8; size]);
            length += size;
        }
        let input = stream::iter(schedule.into_iter().enumerate()).map({
            let memory = memory.clone();
            move |(index, size)| {
                let bytes = Bytes::from(vec![index as u8; size]);
                let credit = memory
                    .try_reserve_ingress_bytes(size)
                    .expect("healthy mixed-grain ACKs reclaim source credit");
                Ok::<_, std::io::Error>((bytes, Some(credit)))
            }
        });
        let source = BodyCarrier::capture_owned(
            input,
            CarrierCapture::new(memory.clone(), Some(archive), staging)
                .with_upload_workspace(workspace.clone()),
        )
        .await
        .unwrap();
        assert_eq!(source.len(), length as u64);
        assert_eq!(source.digest(), expected.finalize().to_hex().as_str());
        let ram: usize = source
            .segments
            .iter()
            .map(|segment| match &*segment.lock().unwrap() {
                Segment::Ram(bytes) => bytes.len(),
                Segment::Packed(frame) => frame.bytes.len(),
                Segment::Object(_) => 0,
            })
            .sum();
        assert!(ram <= memory.snapshot().3 + 417_792, "RAM={ram}");
        let mut replay = source.open_stream();
        let mut actual = blake3::Hasher::new();
        while let Some(bytes) = replay.next().await {
            actual.update(&bytes.unwrap());
        }
        assert_eq!(actual.finalize().to_hex().as_str(), source.digest());
        drop(replay);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(workspace.upload_workspace.snapshot().0, 0);
    }

    let (mut source, memory, workspace) = fixture().await;
    Arc::get_mut(&mut source).unwrap().archive =
        Some(real_archive_at(&std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap()).await);
    let external = match &*source.segments[0].lock().unwrap() {
        Segment::Ram(bytes) => bytes.clone(),
        _ => unreachable!(),
    };
    let before = memory.snapshot().0;
    assert_eq!(
        source.offload_one_bytes(None).await.unwrap(),
        Some(128 * 1024)
    );
    assert_eq!(
        memory.snapshot().0,
        before,
        "ACK does not revoke external ownership"
    );
    drop(external);
    assert_eq!(memory.snapshot().0, 0);
    drop(source);
    assert_eq!(workspace.upload_workspace.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn request_capture_eof_does_not_join_owned_put_when_retained_credit_wakes() {
    use crate::recovery_object_proxy::RecoveryObjectProxy;
    for (lose_ack, cancel_capture, prepaid) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
        (true, false, true),
    ] {
        let proxy =
            RecoveryObjectProxy::start(&std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap()).await;
        let mut config = crate::config::Config::for_test("sqlite::memory:".into());
        config.archive_backend = crate::config::ArchiveBackend::S3;
        config.s3_endpoint = Some(proxy.endpoint().into());
        config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
        config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
        config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
        config.s3_allow_http = true;
        let archive = ArchiveStore::from_config(&config).await.unwrap();
        let archive_probe = archive.clone();
        let memory = Arc::new(ProxyMemoryBudget::new(512 * 1024));
        let persistence = Arc::new(Persistence::default());
        let outside = memory.try_reserve_carrier_ingress(64 * 1024).unwrap();
        let staging = ArchiveStagingKey::new(
            crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
            if prepaid {
                crate::archive_staging::ArchiveStagingPurpose::Response
            } else {
                crate::archive_staging::ArchiveStagingPurpose::Request
            },
            uuid::Uuid::now_v7(),
        )
        .unwrap();
        let expected = [vec![b'a'; 64 * 1024], vec![b'b'; 64 * 1024]].concat();
        let put = proxy.gate_body_put();
        proxy.lose_body_put_ack(lose_ack);
        let capture = tokio::spawn({
            let memory = memory.clone();
            let persistence = persistence.clone();
            async move {
                let input = stream::iter([b'a', b'b']).map({
                    let memory = memory.clone();
                    move |byte| {
                        let credit =
                            prepaid.then(|| memory.try_reserve_ingress_bytes(64 * 1024).unwrap());
                        Ok::<_, std::io::Error>((Bytes::from(vec![byte; 64 * 1024]), credit))
                    }
                });
                BodyCarrier::capture_owned(
                    input,
                    CarrierCapture::new(memory, Some(archive), staging)
                        .with_background_spill(persistence),
                )
                .await
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), put.entered())
            .await
            .unwrap();
        if !prepaid {
            assert!(!capture.is_finished());
        }
        assert_eq!(persistence.pending_archives_for_test(), 1);
        if cancel_capture {
            capture.abort();
            assert!(matches!(capture.await, Err(error) if error.is_cancelled()));
            assert_eq!(persistence.pending_archives_for_test(), 1);
            assert_eq!(proxy.counts().get("body_put"), Some(&1));
            drop(outside);
            put.release();
            persistence.drain_for_test().await;
            assert_eq!(memory.snapshot().0, 0);
            assert_eq!(persistence.pending_archives_for_test(), 0);
            assert_eq!(proxy.counts().get("body_put"), Some(&1));
            assert!(
                archive_probe
                    .archive_staging_segment_is_empty(staging)
                    .await
                    .unwrap()
            );
            continue;
        }
        drop(outside);
        let source = tokio::time::timeout(std::time::Duration::from_secs(5), capture)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(proxy.counts().get("body_put"), Some(&1));
        assert_eq!(persistence.pending_archives_for_test(), 1);
        assert!(matches!(
            &*source.segments[0].lock().unwrap(),
            Segment::Ram(_)
        ));
        let mut replay = source.open_stream();
        let mut actual = Vec::new();
        while let Some(chunk) = replay.next().await {
            actual.extend_from_slice(&chunk.unwrap());
        }
        drop(replay);
        assert_eq!(
            actual, expected,
            "forwardable original must precede PUT ACK"
        );
        assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
        assert!(memory.snapshot().0 <= 512 * 1024);
        // This production cross-segment reader needs its own accounted output.
        // While the same PUT owns offload, newly freed RAM must still wake it.
        let occupied = memory.try_reserve_ingress_bytes(384 * 1024).unwrap();
        let mut cross_segment = Box::pin(source.read_leased_chunk(64 * 1024 - 16, 32));
        assert!(futures_util::poll!(&mut cross_segment).is_pending());
        drop(occupied);
        let cross_segment = tokio::time::timeout(std::time::Duration::from_secs(5), cross_segment)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            cross_segment.as_ref(),
            &expected[64 * 1024 - 16..64 * 1024 + 16]
        );
        drop(cross_segment);
        assert_eq!(proxy.counts().get("body_put"), Some(&1));
        assert_eq!(persistence.pending_archives_for_test(), 1);
        put.release();
        persistence.drain_for_test().await;
        assert_eq!(persistence.pending_archives_for_test(), 0);
        let spilled_index = usize::from(prepaid);
        if lose_ack {
            assert!(matches!(
                &*source.segments[spilled_index].lock().unwrap(),
                Segment::Ram(_)
            ));
            assert!(
                source
                    .owned_objects
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, settled)| !settled)
            );
            let owner = source.owned_objects.lock().unwrap()[0].0.clone();
            let encoded = serde_json::to_vec(&owner).unwrap();
            let receipt_id = blake3::hash(&encoded).to_hex();
            assert_eq!(
                archive_probe
                    .get(&format!("carrier-owners/v1/{receipt_id}.json"))
                    .await
                    .unwrap()
                    .as_ref(),
                encoded.as_slice()
            );
            assert!(
                archive_probe
                    .get(&format!("carrier-releases/v1/{receipt_id}.json"))
                    .await
                    .is_err()
            );
        } else {
            assert!(matches!(
                &*source.segments[spilled_index].lock().unwrap(),
                Segment::Object(_)
            ));
        }
        proxy.lose_body_put_ack(false);
        let mut replay = source.open_stream();
        let mut restored = Vec::new();
        while let Some(chunk) = replay.next().await {
            restored.extend_from_slice(&chunk.unwrap());
        }
        drop(replay);
        assert_eq!(restored, expected);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(persistence.upload_workspace.snapshot().0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn request_spills_and_replays_while_all_retained_credit_is_held() {
    let memory = Arc::new(ProxyMemoryBudget::new(512 * 1024));
    let persistence = Arc::new(Persistence::default());
    let outside = memory.try_reserve_carrier_ingress(128 * 1024).unwrap();
    let staging = ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        uuid::Uuid::now_v7(),
    )
    .unwrap();
    let expected = vec![b's'; 192 * 1024];
    let capture = BodyCarrier::capture_owned(
        stream::iter([Ok::<_, std::io::Error>((
            Bytes::from(expected.clone()),
            None,
        ))]),
        CarrierCapture::new(
            memory.clone(),
            Some(ArchiveStore::single_put_memory_transport_for_test()),
            staging,
        )
        .with_background_spill(persistence.clone()),
    );
    let source = tokio::time::timeout(std::time::Duration::from_secs(5), capture)
        .await
        .expect("full retained pool cannot block paid spill")
        .unwrap();
    assert_eq!(memory.snapshot().2, 128 * 1024);
    assert_eq!(memory.snapshot().0, 192 * 1024);
    assert_eq!(
        source
            .segments
            .iter()
            .filter(|segment| { matches!(&*segment.lock().unwrap(), Segment::Object(_)) })
            .count(),
        2
    );
    assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
    let mut replay = source.open_stream();
    let mut actual = Vec::new();
    while let Some(chunk) = replay.next().await {
        actual.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(actual, expected);
    drop(replay);
    drop(source);
    assert_eq!(memory.snapshot().0, 128 * 1024);
    assert_eq!(persistence.pending_archives_for_test(), 0);
    drop(outside);
    assert_eq!(memory.snapshot().0, 0);
}

#[tokio::test(start_paused = true)]
async fn request_without_archive_preserves_capture_above_retained_window() {
    let memory = Arc::new(ProxyMemoryBudget::new(512 * 1024));
    let persistence = Arc::new(Persistence::default());
    let staging = ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        uuid::Uuid::now_v7(),
    )
    .unwrap();
    let expected = vec![b'n'; 192 * 1024];
    let source = BodyCarrier::capture_owned(
        stream::iter([Ok::<_, std::io::Error>((
            Bytes::from(expected.clone()),
            None,
        ))]),
        CarrierCapture::new(memory.clone(), None, staging)
            .with_background_spill(persistence.clone()),
    )
    .await
    .unwrap();
    assert_eq!(source.len(), expected.len() as u64);
    let mut input = source.open_stream();
    let mut actual = Vec::new();
    while let Some(chunk) = input.next().await {
        actual.extend_from_slice(&chunk.unwrap());
    }
    drop(input);
    assert_eq!(actual, expected);
    assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
    assert_eq!(persistence.pending_archives_for_test(), 0);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
}

#[tokio::test]
async fn sub_quantum_retained_window_preserves_existing_archive_spill() {
    let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
    assert_eq!(memory.snapshot().3, 0);
    let persistence = Arc::new(Persistence::default());
    let staging = ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        uuid::Uuid::now_v7(),
    )
    .unwrap();
    let expected = vec![b's'; 192 * 1024];
    let source = BodyCarrier::capture_owned(
        stream::iter([Ok::<_, std::io::Error>((
            Bytes::from(expected.clone()),
            None,
        ))]),
        CarrierCapture::new(
            memory.clone(),
            Some(ArchiveStore::single_put_memory_transport_for_test()),
            staging,
        )
        .with_background_spill(persistence.clone()),
    )
    .await
    .unwrap();
    let mut input = source.open_stream();
    let mut actual = Vec::new();
    while let Some(chunk) = input.next().await {
        actual.extend_from_slice(&chunk.unwrap());
    }
    drop(input);
    assert_eq!(actual, expected);
    assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
    assert_eq!(persistence.pending_archives_for_test(), 0);
    drop(source);
    assert_eq!(memory.snapshot().0, 0);
}

#[tokio::test]
#[ignore = "requires isolated RustFS fixture"]
async fn prepaid_response_spill_failure_does_not_retry_on_later_ingress() {
    let proxy = crate::recovery_object_proxy::RecoveryObjectProxy::start(
        &std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap(),
    )
    .await;
    let archive = real_archive_at(proxy.endpoint()).await;
    let memory = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
    let persistence = Arc::new(Persistence::default());
    let outside = memory.try_reserve_carrier_ingress(256 * 1024).unwrap();
    let staging = ArchiveStagingKey::new(
        crate::archive_staging::ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
        crate::archive_staging::ArchiveStagingPurpose::Response,
        uuid::Uuid::now_v7(),
    )
    .unwrap();
    let put = proxy.gate_body_put();
    proxy.lose_body_put_ack(true);
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let capture = tokio::spawn({
        let memory = memory.clone();
        let persistence = persistence.clone();
        async move {
            BodyCarrier::capture_owned(
                stream::unfold(receiver, |mut receiver| async move {
                    receiver.recv().await.map(|chunk| (chunk, receiver))
                }),
                CarrierCapture::new(memory, Some(archive), staging)
                    .with_background_spill(persistence),
            )
            .await
        }
    });
    let chunk = |byte| {
        Ok::<_, std::io::Error>((
            Bytes::from(vec![byte; 64 * 1024]),
            Some(memory.try_reserve_ingress_bytes(64 * 1024 + 256).unwrap()),
        ))
    };
    sender.send(chunk(b'a')).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), put.entered())
        .await
        .unwrap();
    sender.send(chunk(b'b')).await.unwrap();
    put.release();
    // The capture is still receiving. A settled failed spill must not turn
    // subsequent fragments into new PUT attempts or discard the paid source.
    persistence.drain_for_test().await;
    assert!(!capture.is_finished());
    let failed_attempts = proxy.counts()["body_put"];
    assert!(failed_attempts > 0);
    sender.send(chunk(b'c')).await.unwrap();
    sender.send(chunk(b'd')).await.unwrap();
    drop(sender);
    let source = tokio::time::timeout(std::time::Duration::from_secs(5), capture)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    persistence.drain_for_test().await;
    assert_eq!(proxy.counts()["body_put"], failed_attempts);
    assert!(
        source
            .segments
            .iter()
            .all(|segment| matches!(&*segment.lock().unwrap(), Segment::Ram(_)))
    );
    assert!(
        source
            .owned_objects
            .lock()
            .unwrap()
            .iter()
            .any(|(_, settled)| !settled)
    );
    let expected = [b'a', b'b', b'c', b'd']
        .into_iter()
        .flat_map(|byte| std::iter::repeat_n(byte, 64 * 1024))
        .collect::<Vec<_>>();
    let mut input = source.open_stream();
    let mut actual = Vec::new();
    while let Some(chunk) = input.next().await {
        actual.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(actual, expected);
    assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
    drop(input);
    drop(source);
    drop(outside);
    assert_eq!(memory.snapshot().0, 0);
    assert_eq!(persistence.pending_archives_for_test(), 0);
    assert_eq!(persistence.upload_workspace.snapshot().0, 0);
}

// Reuse the existing paid-carrier RustFS entry so its successful result also
// proves all three grouped ACK/EOF arms completed, without a second dispatch.
async fn paid_capture_group_uses_one_owner_and_keeps_all_frames_on_unknown_ack() {
    for (lose_ack, expose_before_ack) in [(false, false), (true, false), (false, true)] {
        let proxy = crate::recovery_object_proxy::RecoveryObjectProxy::start(
            &std::env::var("MTC_RUSTFS_TEST_ENDPOINT").unwrap(),
        )
        .await;
        let archive = real_archive_at(proxy.endpoint()).await;
        let memory = Arc::new(ProxyMemoryBudget::new(8 * 1024 * 1024));
        let persistence = Arc::new(Persistence::default());
        let expected = (0..256 * 1024).map(|n| (n % 251) as u8).collect::<Vec<_>>();
        let staging = archive
            .new_response_staging_key(uuid::Uuid::now_v7(), None)
            .unwrap();
        let chunks = expected
            .chunks(16 * 1024)
            .map(|part| {
                Ok::<_, std::io::Error>((
                    Bytes::copy_from_slice(part),
                    Some(memory.try_reserve_ingress_bytes(part.len() + 256).unwrap()),
                ))
            })
            .collect::<Vec<_>>();
        let source = BodyCarrier::capture_owned(
            stream::iter(chunks),
            CarrierCapture::new(memory.clone(), Some(archive), staging),
        )
        .await
        .unwrap();
        // Exercise the capture-only grouped representation before creating a
        // reader. No aggregate body allocation or synthetic object identity.
        let attempt = source.prepare_spill(None, true, true).unwrap().unwrap();
        assert_eq!(attempt.following.len(), 15);
        let put = proxy.gate_body_put();
        proxy.lose_body_put_ack(lose_ack);
        let mut spill = CaptureSpill::start(attempt, &persistence);
        tokio::time::timeout(std::time::Duration::from_secs(10), put.entered())
            .await
            .unwrap();
        assert!(
            source
                .segments
                .iter()
                .all(|slot| matches!(&*slot.lock().unwrap(), Segment::Ram(_)))
        );
        if expose_before_ack {
            {
                let _ledger = source.owned_objects.lock().unwrap();
                spill.preserve_group_layout();
            }
            // The original ordered RAM is readable while PUT is still gated.
            let mut replay = source.open_stream();
            let mut before_ack = Vec::new();
            while let Some(chunk) = replay.next().await {
                before_ack.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(before_ack, expected);
            drop(replay);
            spill.handoff(source.clone());
            put.release();
            persistence.drain_for_test().await;
            assert_eq!(memory.snapshot().0, 0);
            assert_eq!(source.object_segments_for_test().len(), 1);
        } else {
            put.release();
            let result = spill.completed().await;
            if lose_ack {
                assert!(result.is_err());
                assert!(
                    source
                        .segments
                        .iter()
                        .all(|slot| matches!(&*slot.lock().unwrap(), Segment::Ram(_)))
                );
            } else {
                assert_eq!(result.unwrap().bytes, expected.len());
                assert_eq!(proxy.counts()["body_put"], 1);
                assert_eq!(source.object_segments_for_test().len(), 1);
            }
            drop(spill);
        }
        {
            let ledger = source.owned_objects.lock().unwrap();
            assert_eq!(
                ledger.len(),
                1,
                "one typed owner covers the complete ordered group"
            );
            assert_eq!(ledger[0].1, !lose_ack);
        }
        let mut replay = source.open_stream();
        let mut actual = Vec::new();
        while let Some(chunk) = replay.next().await {
            actual.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(actual, expected);
        assert_eq!(source.digest(), blake3::hash(&expected).to_hex().as_str());
        drop(replay);
        drop(source);
        persistence.drain_for_test().await;
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(persistence.upload_workspace.snapshot().0, 0);
    }
}
