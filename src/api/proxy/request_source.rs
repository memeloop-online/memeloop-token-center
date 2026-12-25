use std::{io, pin::Pin, sync::Arc};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde_json::Value;

use crate::{
    error::AppError,
    gateway_body::{
        capture_json::CapturedJson, memory::ProxyMemoryReservation, request_spool::RequestSpool,
    },
};

pub(super) enum QueuedJson {
    Required(Value),
    Replayable(Arc<RequestSpool>, Option<CapturedJson>),
}

impl QueuedJson {
    pub(super) fn park(
        value: Value,
        parser: Option<(&Arc<RequestSpool>, Arc<ProxyMemoryReservation>)>,
        rewritten: bool,
        memory: &ProxyMemoryReservation,
    ) -> Result<Self, AppError> {
        let Some((source, credit)) = parser else {
            return Ok(Self::Required(value));
        };
        if rewritten {
            // Never replay a policy output from its pre-policy source.
            if !memory.adopt_capture_json(&credit) {
                return Err(AppError::capacity_error("proxy_memory_json"));
            }
            return Ok(Self::Required(value));
        }
        Ok(Self::Replayable(
            source.clone(),
            CapturedJson::park(value, credit, source),
        ))
    }

    pub(super) async fn resume(
        self,
        memory: Arc<ProxyMemoryReservation>,
    ) -> Result<Value, AppError> {
        match self {
            Self::Required(value) => Ok(value),
            Self::Replayable(source, parked) => {
                if let Some(parsed) = parked.and_then(|snapshot| {
                    snapshot.into_value(&memory, source.len(), source.digest(), 0, 0)
                }) {
                    return parsed.map_err(|_| AppError::internal("parked_json_invalid"));
                }
                // No database checkout or tree credit is held during replay.
                use crate::api::proxy_diagnostics::{Context, Phase};
                let replay = Phase::new(Context::current(), "request_json_replay");
                let length = source.len();
                // The first parse already consumed the one-shot capture.
                let result = parse_replay_with_shape(source, memory, 0, 0).await;
                replay.finish(
                    result
                        .as_ref()
                        .err()
                        .map_or("completed", AppError::diagnostic_category),
                    None,
                    Some(length),
                );
                result
            }
        }
    }
}

struct SourceReader {
    runtime: tokio::runtime::Handle,
    stream: Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>>,
    pending: Bytes,
    cancelled: tokio::sync::oneshot::Receiver<()>,
}

impl io::Read for SourceReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.cancelled.try_recv() != Err(tokio::sync::oneshot::error::TryRecvError::Empty) {
            return Err(io::Error::other("request source cancelled"));
        }
        while self.pending.is_empty() {
            let next = self.runtime.block_on(async {
                tokio::select! {
                    _ = &mut self.cancelled => Err(io::Error::other("request source cancelled")),
                    next = self.stream.next() => Ok(next),
                }
            })?;
            match next {
                Some(bytes) => self.pending = bytes?,
                None => return Ok(0),
            }
        }
        let count = output.len().min(self.pending.len());
        output[..count].copy_from_slice(&self.pending[..count]);
        self.pending = self.pending.slice(count..);
        Ok(count)
    }
}

pub(super) async fn parse(
    source: Arc<RequestSpool>,
    memory: Arc<ProxyMemoryReservation>,
) -> Result<Value, AppError> {
    parse_with_shape(source, memory, 0, 0).await
}

pub(super) async fn parse_with_shape(
    source: Arc<RequestSpool>,
    memory: Arc<ProxyMemoryReservation>,
    required_bytes: usize,
    required_nodes: usize,
) -> Result<Value, AppError> {
    if let Some(parsed) = source.take_captured_json(&memory, required_bytes, required_nodes) {
        return parsed.map_err(|_| AppError::BadRequest("request body must be valid JSON".into()));
    }
    parse_replay_with_shape(source, memory, required_bytes, required_nodes).await
}

async fn parse_replay_with_shape(
    source: Arc<RequestSpool>,
    memory: Arc<ProxyMemoryReservation>,
    required_bytes: usize,
    required_nodes: usize,
) -> Result<Value, AppError> {
    // The carrier keeps the complete source. Reclaim the legacy resident cache;
    // only offload the carrier if the JSON workspace cannot fit alongside it.
    source.release_local_retained();
    let bytes = source.len().max(required_bytes);
    let nodes = source.json_nodes().max(required_nodes);
    // When pressure revoked the speculative parse, a single paid RAM page
    // can still be parsed directly. Drop it before any spill or credit wait.
    if let Some(page) = source.carrier().and_then(|carrier| carrier.resident_page())
        && memory.try_reserve_resident_json(bytes, nodes)
    {
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::BadRequest("request body must be valid JSON".into()));
    }
    let working = match memory.try_reserve_source_json(bytes, nodes) {
        Some(permit) => permit,
        None => {
            if let Some(carrier) = source.carrier() {
                Box::pin(carrier.seal_to_objects()).await?;
            }
            memory
                .reserve_source_json(bytes, nodes)
                .await
                .ok_or_else(|| AppError::capacity_error("proxy_memory_json"))?
        }
    };
    if let Some(page) = source.carrier().and_then(|carrier| carrier.resident_page()) {
        // The page is already resident and verified by the carrier. Releasing
        // the unused scratch reservation avoids copying and hashing it again.
        drop(working);
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::BadRequest("request body must be valid JSON".into()));
    }
    if source.carrier().is_some() && source.len() <= working.capacity() {
        // A bounded replay needs neither a second carrier lease nor a blocking
        // thread waiting for object storage. Keep the scratch charge until the
        // verified slice has been parsed and released.
        let mut page = vec![0; source.len()];
        Box::pin(source.read_verified_page(&mut page))
            .await
            .map_err(|_| AppError::capacity_error("request_spool_read_failed"))?;
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::BadRequest("request body must be valid JSON".into()));
    }
    let download = Box::pin(source.open_stream())
        .await
        .map_err(|_| AppError::capacity_error("request_spool_read_failed"))?;
    let (cancel_on_drop, cancelled) = tokio::sync::oneshot::channel();
    let reader = SourceReader {
        runtime: tokio::runtime::Handle::current(),
        stream: download.stream,
        pending: Bytes::new(),
        cancelled,
    };
    let parsed = tokio::task::spawn_blocking(move || {
        let _source = source;
        let _memory = memory;
        let reader = io::BufReader::with_capacity(working.capacity(), reader);
        let _working = working;
        super::super::sse::parse_unique_json_reader(reader)
    })
    .await
    .map_err(|_| AppError::internal("request_source_parser_join"))?;
    drop(cancel_on_drop);
    parsed.map_err(|error| {
        if error.is_io() {
            AppError::capacity_error("request_spool_read_failed")
        } else {
            AppError::BadRequest("request body must be valid JSON".into())
        }
    })
}

/// The normalized replay shares the carrier's RAM/object ownership. Moving the
/// tree here lets encoding transfer its prepaid JSON credit before reparsing.
pub(super) async fn parse_normalized(
    value: Value,
    state: &crate::AppState,
    request_id: uuid::Uuid,
    memory: Arc<ProxyMemoryReservation>,
    bytes: usize,
    nodes: usize,
) -> Result<Value, AppError> {
    use crate::archive_staging::{ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose};
    let source = crate::gateway_body::normalized_encoding::encode(
        value,
        memory.clone(),
        state.proxy_memory_budget.clone(),
        state.archive.clone(),
        state.db.clone(),
        ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(request_id),
            ArchiveStagingPurpose::Request,
            uuid::Uuid::new_v4(),
        )?,
        state.persistence.clone(),
    )
    .await?;
    let length =
        usize::try_from(source.len()).map_err(|_| AppError::capacity_error("proxy_memory_json"))?;
    let bytes = bytes.max(length);
    if let Some(page) = source.resident_page()
        && memory.try_reserve_resident_json(bytes, nodes)
    {
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::internal("normalized_parser_invalid"));
    }
    let working = match memory.try_reserve_source_json(bytes, nodes) {
        Some(permit) => permit,
        None => {
            source.seal_to_objects().await?;
            memory
                .reserve_source_json(bytes, nodes)
                .await
                .ok_or_else(|| AppError::capacity_error("proxy_memory_json"))?
        }
    };
    parse_normalized_replay(source, memory, working).await
}

async fn parse_normalized_replay(
    source: Arc<crate::gateway_body::carrier::BodyCarrier>,
    memory: Arc<ProxyMemoryReservation>,
    working: crate::gateway_body::memory::ArchiveOutputMemory,
) -> Result<Value, AppError> {
    if let Some(page) = source.resident_page() {
        // Normalized requests normally still fit in one paid resident page.
        // Parse that page directly instead of copying and hashing it again.
        drop(working);
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::internal("normalized_parser_invalid"));
    }
    if source.len() <= working.capacity() as u64 {
        let digest = blake3::Hash::from_hex(source.digest())
            .map_err(|_| AppError::internal("normalized_parser_invalid"))?;
        let mut page = vec![0; source.len() as usize];
        Box::pin(source.read_verified_page(&mut page, digest.as_bytes()))
            .await
            .map_err(|_| AppError::internal("normalized_parser_invalid"))?;
        return super::super::sse::parse_unique_json(&page)
            .map_err(|_| AppError::internal("normalized_parser_invalid"));
    }
    let stream = source
        .open_stream()
        .map(|chunk| chunk.map_err(|error| io::Error::other(error.to_string())));
    let (cancel_on_drop, cancelled) = tokio::sync::oneshot::channel();
    let reader = SourceReader {
        runtime: tokio::runtime::Handle::current(),
        stream: Box::pin(stream),
        pending: Bytes::new(),
        cancelled,
    };
    let result = tokio::task::spawn_blocking(move || {
        let reader = io::BufReader::with_capacity(working.capacity(), reader);
        let (_source, _memory, _working) = (source, memory, working);
        super::super::sse::parse_unique_json_reader(reader)
    })
    .await
    .map_err(|_| AppError::internal("normalized_parser_join"))?;
    drop(cancel_on_drop);
    result.map_err(|_| AppError::internal("normalized_parser_invalid"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway_body::{memory::ProxyMemoryBudget, request_spool::RequestSpoolAdmission};

    #[tokio::test]
    async fn candidate_wait_revokes_only_originals_and_never_replays_rewrites() {
        let budget = ProxyMemoryBudget::gateway(1024 * 1024);
        let admission = RequestSpoolAdmission::new(std::env::temp_dir());
        let original = serde_json::json!({"model":"original", "input":"x".repeat(70 * 1024)});
        let wire = Bytes::from(serde_json::to_vec(&original).unwrap());
        let ingress = budget.reservation();
        let source = Arc::new(
            admission
                .capture_with_memory(
                    axum::body::Body::from(wire.clone()),
                    wire.len(),
                    None,
                    Some(&ingress),
                    0,
                    None,
                )
                .await
                .unwrap(),
        );
        for (pressure, rewritten) in [(false, false), (true, false), (true, true)] {
            let target = budget.reservation();
            let credit = budget.reservation();
            let mut value = parse(source.clone(), credit.clone()).await.unwrap();
            let charge = credit.request_json_reserved_bytes();
            if rewritten {
                value["model"] = Value::String("changed".into());
            }
            let (used, capacity, _, _) = budget.snapshot();
            let queued =
                QueuedJson::park(value, Some((&source, credit)), rewritten, &target).unwrap();
            assert_eq!(budget.snapshot().0, used);
            if pressure {
                let competing = budget.try_reserve_ingress_bytes(capacity - used + 1);
                assert_eq!(competing.is_some(), !rewritten);
                drop(competing);
                assert_eq!(
                    budget.snapshot().0,
                    if rewritten {
                        used
                    } else {
                        used - charge.next_multiple_of(256)
                    }
                );
            }
            let restored = queued.resume(target.clone()).await.unwrap();
            assert_eq!(target.request_json_reserved_bytes(), charge);
            assert_eq!(restored["input"], original["input"]);
            assert_eq!(
                restored["model"],
                if rewritten { "changed" } else { "original" }
            );
        }
        let credit = budget.reservation();
        let value = parse(source.clone(), credit.clone()).await.unwrap();
        let queued = QueuedJson::park(value, Some((&source, credit)), false, &ingress).unwrap();
        drop((queued, source, ingress));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn notified_peer_can_start_without_discarding_the_parked_tree() {
        let budget = ProxyMemoryBudget::gateway(256 * 1024);
        let admission = RequestSpoolAdmission::new(std::env::temp_dir());
        let wire = Bytes::from_static(br#"{"model":"original","input":"hello"}"#);
        let source = Arc::new(
            admission
                .capture(axum::body::Body::from(wire.clone()), wire.len(), None)
                .await
                .unwrap(),
        );
        let credit = budget.reservation();
        let value = parse(source.clone(), credit.clone()).await.unwrap();
        let target = budget.reservation();
        let peer = budget.reservation();
        let (used, capacity, _, _) = budget.snapshot();
        let held = budget.try_reserve_ingress_bytes(capacity - used).unwrap();
        let mut waiting = Box::pin(peer.reserve_source_json(source.len(), source.json_nodes()));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(held);
        let queued = QueuedJson::park(value, Some((&source, credit)), false, &target).unwrap();
        assert!(matches!(&queued, QueuedJson::Replayable(_, Some(_))));
        assert!(matches!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Ready(Some(_))
        ));
        let restored = queued.resume(target.clone()).await.unwrap();
        assert_eq!(restored["model"], "original");
        drop(waiting);
        drop((restored, peer, target, source));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn small_candidate_wait_reuses_the_charged_parse_under_full_budget() {
        for (rewritten, contention) in [(false, false), (true, true), (false, true)] {
            let budget = ProxyMemoryBudget::gateway(256 * 1024);
            let admission = RequestSpoolAdmission::new(std::env::temp_dir());
            let original = serde_json::json!({"model":"original", "input":"x".repeat(4096)});
            let wire = Bytes::from(serde_json::to_vec(&original).unwrap());
            let ingress = budget.reservation();
            let source = Arc::new(
                admission
                    .capture_with_memory(
                        axum::body::Body::from(wire.clone()),
                        wire.len(),
                        None,
                        Some(&ingress),
                        0,
                        None,
                    )
                    .await
                    .unwrap(),
            );
            let credit = budget.reservation();
            let mut value = parse(source.clone(), credit.clone()).await.unwrap();
            let charge = credit.request_json_reserved_bytes();
            if rewritten {
                value["model"] = Value::String("changed".into());
            }
            let target = budget.reservation();
            let (used, capacity, _, _) = budget.snapshot();
            let held = budget.try_reserve_ingress_bytes(capacity - used).unwrap();
            assert_eq!(budget.snapshot().0, capacity);

            let peer = budget.reservation();
            let mut waiting = Box::pin(peer.reserve_source_json(1024, 4));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            let mut waiting = contention.then_some(waiting);
            let queued =
                QueuedJson::park(value, Some((&source, credit)), rewritten, &target).unwrap();
            if contention && !rewritten {
                assert!(matches!(&queued, QueuedJson::Replayable(_, None)));
                assert!(matches!(
                    futures_util::poll!(waiting.as_mut().unwrap()),
                    std::task::Poll::Ready(Some(_))
                ));
                drop(waiting);
                drop((peer, held));
                assert_eq!(queued.resume(target.clone()).await.unwrap(), original);
                drop((target, source, ingress));
                assert_eq!(budget.snapshot().0, 0);
                continue;
            }
            drop(waiting);
            drop(peer);
            assert!(
                budget.try_reserve_ingress_bytes(1).is_none(),
                "pressure must not revoke a charged single-page result"
            );
            assert_eq!(budget.snapshot().0, capacity);
            let restored = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                queued.resume(target.clone()),
            )
            .await
            .expect("a charged single-page result resumes without waiting for another permit")
            .unwrap();
            assert_eq!(budget.snapshot().0, capacity);
            assert_eq!(target.request_json_reserved_bytes(), charge);
            assert_eq!(restored["input"], original["input"]);
            assert_eq!(
                restored["model"],
                if rewritten { "changed" } else { "original" }
            );
            assert_eq!(
                admission.read_count_for_test(),
                0,
                "neither unchanged parking nor policy rewriting rereads the source"
            );
            drop((restored, target, held, source, ingress));
            assert_eq!(budget.snapshot().0, 0);
        }
    }

    #[tokio::test]
    async fn two_normalized_objects_finish_with_only_their_paid_trees_and_scratch() {
        use crate::archive_staging::{
            ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose,
        };
        use crate::gateway_body::carrier::{BodyCarrier, CarrierCapture};
        let budget = Arc::new(ProxyMemoryBudget::gateway(1024 * 1024));
        let archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
        let value = serde_json::json!({"input": "z".repeat(16664)});
        let wire = serde_json::to_vec(&value).unwrap();
        let nodes = crate::gateway_body::memory::JsonMemoryScanner::default().observe(&wire);
        let make_source = || async {
            let previous = budget.reservation();
            assert!(previous.try_reserve_json(&wire));
            let key = ArchiveStagingKey::new(
                ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
                ArchiveStagingPurpose::Request,
                uuid::Uuid::now_v7(),
            )
            .unwrap();
            let Ok(source) = BodyCarrier::encode_normalized_prepaid(
                value.clone(),
                &previous,
                CarrierCapture::new(budget.clone(), Some(archive.clone()), key),
            )
            .unwrap() else {
                panic!("normalized encoding should fit")
            };
            previous.release_unretained_json();
            source.seal_to_objects().await.unwrap();
            assert_eq!(source.object_segments_for_test().len(), 1);
            source
        };
        let first = make_source().await;
        let second = make_source().await;
        let a = budget.reservation();
        let b = budget.reservation();
        let scratch_a = a.try_reserve_source_json(wire.len(), nodes).unwrap();
        let scratch_b = b.try_reserve_source_json(wire.len(), nodes).unwrap();
        // Neither reader can make progress by acquiring another range lease.
        let (used, capacity, _, _) = budget.snapshot();
        let held = budget.try_reserve_ingress_bytes(capacity - used).unwrap();
        assert_eq!(budget.snapshot().0, capacity);
        let (left, right) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                parse_normalized_replay(first, a.clone(), scratch_a),
                parse_normalized_replay(second, b.clone(), scratch_b),
            )
        })
        .await
        .expect("both prepaid object reads complete without waiting for another lease");
        let results = (left.unwrap(), right.unwrap());
        assert_eq!(results.0, value);
        assert_eq!(results.1, value);
        drop((results, a, b, held));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn resident_normalized_page_is_parsed_without_a_second_read_or_copy() {
        use crate::archive_staging::{
            ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose,
        };
        use crate::gateway_body::carrier::{BodyCarrier, CarrierCapture};
        let budget = Arc::new(ProxyMemoryBudget::gateway(1024 * 1024));
        let archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
        let value = serde_json::json!({"input": "z".repeat(4096)});
        let wire = serde_json::to_vec(&value).unwrap();
        let nodes = crate::gateway_body::memory::JsonMemoryScanner::default().observe(&wire);
        let previous = budget.reservation();
        assert!(previous.try_reserve_json(&wire));
        let key = ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
            ArchiveStagingPurpose::Request,
            uuid::Uuid::now_v7(),
        )
        .unwrap();
        let Ok(source) = BodyCarrier::encode_normalized_prepaid(
            value.clone(),
            &previous,
            CarrierCapture::new(budget.clone(), Some(archive), key),
        )
        .unwrap() else {
            panic!("normalized encoding should fit");
        };
        previous.release_unretained_json();
        assert!(source.resident_page().is_some());

        let memory = budget.reservation();
        let working = memory.try_reserve_source_json(wire.len(), nodes).unwrap();
        let retained = source.clone();
        let parsed = parse_normalized_replay(source, memory.clone(), working)
            .await
            .unwrap();
        assert_eq!(parsed, value);
        assert!(retained.resident_page().is_some());
        assert!(memory.request_json_reserved_bytes() > 0);
        drop((parsed, memory, retained, previous));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn spilled_page_parses_with_only_one_exact_scratch_and_verifies_digest() {
        let archive = crate::archive::ArchiveStore::single_put_memory_transport_for_test();
        let admission =
            RequestSpoolAdmission::new(std::env::temp_dir()).with_archive(archive.clone());
        let budget = ProxyMemoryBudget::gateway(1024 * 1024);
        let capture = budget.reservation();
        let value = serde_json::json!({"input": "x".repeat(16664)});
        let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
        let source = Arc::new(
            crate::REQUEST_BODY_BACKUP
                .scope(
                    false,
                    admission.capture_with_memory(
                        axum::body::Body::from(wire.clone()),
                        usize::MAX,
                        None,
                        Some(&capture),
                        0,
                        None,
                    ),
                )
                .await
                .unwrap(),
        );
        let carrier = source.carrier().unwrap();
        carrier.seal_to_objects().await.unwrap();
        let object = carrier.object_segments_for_test().pop().unwrap();
        drop(source.take_captured_json(&capture, 0, 0));
        drop(capture);
        source.release_local_retained();
        let (used, capacity, _, _) = budget.snapshot();
        let tree = wire.len() * 3 + source.json_nodes() * 256;
        let room = (tree + wire.len()).next_multiple_of(256);
        let held = budget
            .try_reserve_ingress_bytes(capacity - used - room)
            .unwrap();
        let memory = budget.reservation();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            parse(source.clone(), memory.clone()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, value);
        assert_eq!(memory.request_json_reserved_bytes(), tree);
        assert_eq!(
            budget.snapshot().0,
            capacity - room + tree.next_multiple_of(256)
        );
        drop((result, memory, held));
        let mut corrupt = wire.to_vec();
        corrupt[0] = b'!';
        archive
            .put(&object.object_locator, Bytes::from(corrupt))
            .await
            .unwrap();
        assert!(matches!(
            parse(source, budget.reservation()).await,
            Err(AppError::Capacity {
                code: "request_spool_read_failed",
                ..
            })
        ));
    }

    #[tokio::test]
    async fn resident_replay_parses_in_place_and_rejects_duplicate_keys() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let admission = RequestSpoolAdmission::new(std::env::temp_dir());
        for (wire, valid) in [(r#"{"n":1}"#, true), (r#"{"n":1,"n":2}"#, false)] {
            let memory = budget.reservation();
            let source = admission
                .capture_with_memory(
                    axum::body::Body::from(wire),
                    wire.len(),
                    None,
                    Some(&memory),
                    0,
                    None,
                )
                .await
                .unwrap();
            let result = parse_replay_with_shape(Arc::new(source), memory, 0, 0).await;
            if valid {
                assert_eq!(result.unwrap(), serde_json::json!({"n":1}));
            } else {
                assert!(matches!(result, Err(AppError::BadRequest(_))));
            }
            assert_eq!(admission.read_count_for_test(), 0);
            assert_eq!(budget.snapshot().0, 0);
        }
    }

    async fn rustfs_archive() -> (
        crate::recovery_object_proxy::RecoveryObjectProxy,
        crate::config::Config,
        crate::archive::ArchiveStore,
    ) {
        use crate::recovery_object_proxy::RecoveryObjectProxy;
        let proxy = RecoveryObjectProxy::start(
            &std::env::var("MTC_RUSTFS_TEST_ENDPOINT").expect("isolated RustFS endpoint"),
        )
        .await;
        let mut config = crate::config::Config::for_test("sqlite::memory:".into());
        config.archive_backend = crate::config::ArchiveBackend::S3;
        config.s3_endpoint = Some(proxy.endpoint().into());
        config.s3_bucket = Some(std::env::var("MTC_RUSTFS_TEST_BUCKET").unwrap());
        config.s3_access_key = Some(std::env::var("MTC_RUSTFS_TEST_ACCESS_KEY").unwrap());
        config.s3_secret_key = Some(std::env::var("MTC_RUSTFS_TEST_SECRET_KEY").unwrap());
        config.s3_allow_http = true;
        let archive = crate::archive::ArchiveStore::from_config(&config)
            .await
            .unwrap();
        (proxy, config, archive)
    }

    #[test]
    fn slow_capture_does_not_occupy_the_single_public_blocking_thread() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let budget = Arc::new(ProxyMemoryBudget::new(4 * 1024 * 1024));
            let admission = RequestSpoolAdmission::new(std::env::temp_dir());
            let memory_a = budget.reservation();
            let (polled, next_polled) = tokio::sync::oneshot::channel();
            let (tail, pending_tail) = tokio::sync::oneshot::channel::<Bytes>();
            let input = futures_util::stream::iter([Ok::<_, io::Error>(Bytes::from_static(
                br#"{"model":"test","input":"first"#,
            ))])
            .chain(futures_util::stream::once(async move {
                let _ = polled.send(());
                Ok::<_, io::Error>(pending_tail.await.unwrap())
            }));
            let slow = tokio::spawn({
                let admission = admission.clone();
                let memory = memory_a.clone();
                async move {
                    admission
                        .capture_with_memory(
                            axum::body::Body::from_stream(input),
                            usize::MAX,
                            None,
                            Some(&memory),
                            0,
                            None,
                        )
                        .await
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), next_polled)
                .await
                .unwrap()
                .unwrap();
            assert!(!slow.is_finished(), "A remains paused on external input");
            let memory_b = budget.reservation();
            let value = serde_json::json!({"model":"test", "input":"B is complete"});
            let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
            let normal = async {
                let source = Arc::new(
                    admission
                        .capture_with_memory(
                            axum::body::Body::from(wire.clone()),
                            wire.len(),
                            None,
                            Some(&memory_b),
                            0,
                            None,
                        )
                        .await
                        .unwrap(),
                );
                let parsed = parse(source.clone(), memory_b.clone()).await.unwrap();
                assert_eq!(parsed, value);
                source
            };
            let unrelated = tokio::task::spawn_blocking(|| 42);
            let source_b = tokio::time::timeout(std::time::Duration::from_secs(5), normal)
                .await
                .expect("B completes while A has not resumed");
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(5), unrelated)
                    .await
                    .expect("unrelated public blocking work completes")
                    .unwrap(),
                42
            );
            assert!(!slow.is_finished());
            slow.abort();
            assert!(matches!(slow.await, Err(error) if error.is_cancelled()));
            drop(tail);
            drop(source_b);
            drop(memory_b);
            drop(memory_a);
            assert_eq!(budget.snapshot().0, 0);
        });
    }

    #[tokio::test]
    #[ignore = "requires isolated RustFS fixture"]
    async fn first_parse_object_range_wait_and_short_source_fail_before_dispatch() {
        let (proxy, config, archive) = rustfs_archive().await;
        let budget = ProxyMemoryBudget::new(4 * 1024 * 1024);
        let memory = budget.reservation();
        let value = serde_json::json!({"model":"test", "input":"x".repeat(96 * 1024)});
        let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
        let admission =
            RequestSpoolAdmission::new(std::env::temp_dir()).with_archive(archive.clone());
        let source = Arc::new(
            admission
                .capture_with_memory(
                    axum::body::Body::from(wire.clone()),
                    wire.len(),
                    Some(wire.len()),
                    Some(&memory),
                    0,
                    None,
                )
                .await
                .unwrap(),
        );
        assert!(
            source.upload_outcome().await,
            "finish the original publisher before injecting a reader fault"
        );
        source.carrier().unwrap().seal_to_objects().await.unwrap();
        let objects = source.carrier().unwrap().object_segments_for_test();
        assert!(
            !objects.is_empty(),
            "the baseline must replay real Object segments"
        );
        let target = &objects[0];
        let path = format!(
            "/{}/{}",
            config.s3_bucket.as_ref().unwrap(),
            target.object_locator
        );
        let gate = proxy.gate_get(&path);
        let parsing = tokio::spawn(parse_replay_with_shape(
            source.clone(),
            memory.clone(),
            0,
            0,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered())
            .await
            .unwrap();
        assert!(
            !parsing.is_finished(),
            "first parse waits on the exact object read"
        );
        // Only the isolated fixture's exact typed object is shortened. The
        // production parser must preserve this as an IO failure, not dispatch.
        archive
            .put(&target.object_locator, Bytes::from_static(b"{"))
            .await
            .unwrap();
        gate.release();
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), parsing)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            AppError::Capacity {
                code: "request_spool_read_failed",
                ..
            }
        ));
        assert!(proxy.counts().get("range_get").copied().unwrap_or(0) > 0);
        // This is a parser-boundary reproduction, not an HTTP/ledger proof.
        // Restore the independently known original segment before releasing
        // its original owner; no cleanup or receipt is fabricated.
        archive
            .put(
                &target.object_locator,
                wire.slice(..target.size_bytes as usize),
            )
            .await
            .unwrap();
        let mut replay = source.open_stream().await.unwrap().stream;
        let mut restored = Vec::new();
        while let Some(chunk) = replay.next().await {
            restored.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(restored, wire);
        assert_eq!(blake3::hash(&restored), blake3::hash(&wire));
    }

    #[tokio::test]
    #[ignore = "requires isolated RustFS fixture"]
    async fn captured_json_first_parse_uses_no_range_get_after_real_object_spill() {
        let (proxy, config, archive) = rustfs_archive().await;
        let budget = ProxyMemoryBudget::new(4 * 1024 * 1024);
        let memory = budget.reservation();
        // Another legitimate request owns retained credit, while global credit
        // remains available. The target must spill before its input reaches EOF.
        let neighbour = budget.try_reserve_carrier_ingress(896 * 1024).unwrap();
        let value = serde_json::json!({"model":"test", "input":"多字节".repeat(16 * 1024)});
        let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
        let admission = RequestSpoolAdmission::new(std::env::temp_dir()).with_archive(archive);
        let source = Arc::new(
            admission
                .capture_with_memory(
                    axum::body::Body::from(wire.clone()),
                    wire.len(),
                    None,
                    Some(&memory),
                    0,
                    None,
                )
                .await
                .unwrap(),
        );
        assert!(source.upload_outcome().await);
        // No explicit seal_to_objects: these Object segments must be produced
        // by normal capture's retained-window competition.
        drop(neighbour);
        let objects = source.carrier().unwrap().object_segments_for_test();
        assert!(!objects.is_empty());
        let gate = proxy.gate_get(&format!(
            "/{}/{}",
            config.s3_bucket.unwrap(),
            objects[0].object_locator
        ));
        let before = proxy.counts().get("range_get").copied().unwrap_or(0);
        let parsed = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            parse(source.clone(), memory.clone()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(parsed, value);
        assert_eq!(
            proxy.counts().get("range_get").copied().unwrap_or(0),
            before,
            "first parse never polls the blocked Object reader"
        );
        gate.release();
        let mut replay = source.open_stream().await.unwrap().stream;
        let mut restored = Vec::new();
        while let Some(chunk) = replay.next().await {
            restored.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(restored, wire);
        assert_eq!(blake3::hash(&restored), blake3::hash(&wire));
        drop(parsed);
        drop(source);
        drop(memory);
    }

    async fn captured(body: Bytes) -> (crate::archive::ArchiveStore, Arc<RequestSpool>) {
        let archive = crate::archive::ArchiveStore::from_config(&crate::config::Config::for_test(
            "sqlite::memory:".into(),
        ))
        .await
        .unwrap();
        let admission =
            RequestSpoolAdmission::new(std::env::temp_dir()).with_archive(archive.clone());
        let source = admission
            .capture_with_memory(
                axum::body::Body::from(body.clone()),
                body.len(),
                Some(body.len()),
                None,
                0,
                None,
            )
            .await
            .unwrap();
        assert!(source.upload_outcome().await);
        source.release_retained();
        (archive, Arc::new(source))
    }

    #[tokio::test]
    async fn ram_carrier_parses_without_an_archive_upload() {
        let value = serde_json::json!({"model": "test", "input": "x".repeat(96 * 1024)});
        let body = Bytes::from(serde_json::to_vec(&value).unwrap());
        let admission = RequestSpoolAdmission::new(std::env::temp_dir());
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let memory = budget.reservation();
        let source = Arc::new(
            admission
                .capture_with_memory(
                    axum::body::Body::from(body.clone()),
                    body.len(),
                    Some(body.len()),
                    Some(&memory),
                    0,
                    None,
                )
                .await
                .unwrap(),
        );
        assert!(budget.snapshot().0 >= body.len());
        assert_eq!(parse(source.clone(), memory.clone()).await.unwrap(), value);
        assert!(
            source
                .carrier()
                .unwrap()
                .sealed_staged_reference()
                .is_none()
        );
        let mut replay = source.open_stream().await.unwrap().stream;
        let mut replayed = Vec::new();
        while let Some(chunk) = replay.next().await {
            replayed.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(replayed, body);
        drop(replay);
        drop(source);
        drop(memory);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn durable_body_parses_without_a_second_full_raw_allocation() {
        let content = "x".repeat(256 * 1024);
        let value = serde_json::json!({
            "model": "test",
            "messages": [{"role": "user", "content": content}],
            "tools": [{"type": "function", "function": {"name": "read"}}]
        });
        let body = Bytes::from(serde_json::to_vec(&value).unwrap());
        let (_, source) = captured(body.clone()).await;
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        assert!(!budget.reservation().try_grow(body.len(), 6));
        let memory = budget.reservation();
        assert_eq!(parse(source.clone(), memory.clone()).await.unwrap(), value);
        assert!(budget.snapshot().0 <= 1024 * 1024);
        drop(memory);
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(source.read_all().await.unwrap(), body);
    }

    #[tokio::test]
    async fn stored_body_parse_capacity_is_not_reported_as_ingress_or_store_failure() {
        let (archive, source) = captured(Bytes::from_static(br#"{"model":"test"}"#)).await;
        let memory = ProxyMemoryBudget::new(0).reservation();
        assert!(matches!(
            parse(source.clone(), memory).await,
            Err(AppError::Capacity {
                code: "proxy_memory_json",
                ..
            })
        ));
        assert_eq!(
            archive.get(source.object_locator().unwrap()).await.unwrap(),
            br#"{"model":"test"}"#[..]
        );
    }

    #[tokio::test]
    async fn streamed_source_keeps_duplicate_key_and_hash_checks() {
        for body in [
            br#"{"key":1,"key":2}"#.as_slice(),
            br#"{"key":1}{}"#,
            b"{",
            b"",
        ] {
            let (_, source) = captured(Bytes::copy_from_slice(body)).await;
            assert!(matches!(
                parse(source, ProxyMemoryBudget::new(1024 * 1024).reservation()).await,
                Err(AppError::BadRequest(_))
            ));
        }
        let (archive, source) = captured(Bytes::from_static(br#"{"key":1}"#)).await;
        archive
            .put(
                source.object_locator().unwrap(),
                Bytes::from_static(br#"{"key":2}"#),
            )
            .await
            .unwrap();
        assert!(matches!(
            parse(source, ProxyMemoryBudget::new(1024 * 1024).reservation()).await,
            Err(AppError::Capacity {
                code: "request_spool_read_failed",
                ..
            })
        ));
    }

    #[tokio::test]
    async fn dropped_request_interrupts_a_waiting_source_reader() {
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let reader = SourceReader {
            runtime: tokio::runtime::Handle::current(),
            stream: Box::pin(futures_util::stream::pending()),
            pending: Bytes::new(),
            cancelled,
        };
        let task = tokio::task::spawn_blocking(move || {
            super::super::super::sse::parse_unique_json_reader(reader)
        });
        drop(cancel);
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert!(result.unwrap_err().is_io());
    }
}
