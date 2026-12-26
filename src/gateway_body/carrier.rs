//! Immutable application bodies. Only RAM allocations and typed object-store
//! objects may carry bytes; migration journals are deliberately outside this API.
use std::{
    fmt::Display,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use tokio::sync::OwnedSemaphorePermit;

use super::memory::ProxyMemoryBudget;
use crate::{
    archive::{ArchiveStore, CarrierObjectOwner, StagedArchiveObject},
    archive_staging::ArchiveStagingKey,
    error::AppError,
};

const CAPTURE_PAGE_BYTES: usize = 64 * 1024;

struct CapturePage {
    bytes: Vec<u8>,
    lease: OwnedSemaphorePermit,
    retained: Option<OwnedSemaphorePermit>,
}

impl CapturePage {
    fn append(&mut self, fragment: &[u8], limit: usize) {
        // Grow fragmented requests geometrically within the leased page.
        let required = self.bytes.len() + fragment.len();
        if required > self.bytes.capacity() {
            let target = required.max(self.bytes.capacity() * 2).min(limit);
            self.bytes.reserve_exact(target - self.bytes.len());
        }
        self.bytes.extend_from_slice(fragment);
    }
}

pub(crate) type CarrierStream = Pin<Box<dyn Stream<Item = Result<Bytes, AppError>> + Send>>;

/// Constructed only after this carrier has acquired the allocation lease, or
/// verified that the original parent still owns it. Observers cannot wrap an
/// uncharged transport frame through a production constructor.
pub(super) struct LeasedCaptureSegment(Bytes);

impl LeasedCaptureSegment {
    pub(super) fn into_bytes(self) -> Bytes {
        self.0
    }

    #[cfg(test)]
    pub(super) fn from_leased_test_bytes(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

pub(crate) struct CarrierCapture {
    page_bytes: usize,
    memory: Arc<ProxyMemoryBudget>,
    workspace: Option<Arc<crate::api::proxy::persistence::Persistence>>,
    archive: Option<ArchiveStore>,
    staging: ArchiveStagingKey,
    parent: Option<Arc<BodyCarrier>>,
    background_spill: Option<Arc<crate::api::proxy::persistence::Persistence>>,
    capture_json: Option<Box<super::capture_json::CaptureJson>>,
    response_spill_groups: bool,
}

impl CarrierCapture {
    pub(crate) fn new(
        memory: Arc<ProxyMemoryBudget>,
        archive: Option<ArchiveStore>,
        staging: ArchiveStagingKey,
    ) -> Self {
        Self {
            page_bytes: CAPTURE_PAGE_BYTES,
            memory,
            workspace: None,
            archive,
            staging,
            parent: None,
            background_spill: None,
            capture_json: None,
            response_spill_groups: false,
        }
    }

    pub(crate) fn with_request_limit(mut self, maximum: usize) -> Self {
        self.page_bytes = maximum.clamp(1, CAPTURE_PAGE_BYTES);
        self
    }

    pub(crate) fn with_background_spill(
        mut self,
        persistence: Arc<crate::api::proxy::persistence::Persistence>,
    ) -> Self {
        // Only an archive-capable source can release its own retained window
        // through spill. Preserve the original no-archive and sub-quantum
        // retained-window capture semantics.
        self.background_spill = self
            .archive
            .as_ref()
            .filter(|_| self.memory.snapshot().3 != 0)
            .map(|_| persistence);
        self
    }

    pub(crate) fn with_response_spill_groups(mut self) -> Self {
        self.response_spill_groups = true;
        self
    }

    pub(crate) fn with_upload_workspace(
        mut self,
        workspace: Arc<crate::api::proxy::persistence::Persistence>,
    ) -> Self {
        self.workspace = Some(workspace);
        self
    }

    pub(crate) fn with_capture_json(
        mut self,
        observer: Option<Box<super::capture_json::CaptureJson>>,
    ) -> Self {
        self.capture_json = observer;
        self
    }

    /// Only pointer ranges owned by this sealed source may share its allocation
    /// credit. Copied or transformed bytes still acquire their own real lease.
    pub(crate) fn derived_from(source: &Arc<BodyCarrier>, staging: ArchiveStagingKey) -> Self {
        Self {
            workspace: source.workspace.clone(),
            parent: Some(source.clone()),
            ..Self::new(source.memory.clone(), source.archive.clone(), staging)
        }
    }
}

// Bytes::clone/slice retain this owner, so dropping the carrier cannot release
// an allocation while a parser or upstream transport still holds its bytes.
struct Allocation {
    bytes: Bytes,
    _lease: OwnedSemaphorePermit,
    _retained: Option<OwnedSemaphorePermit>,
}
struct AllocationView(Arc<Allocation>);
impl AsRef<[u8]> for AllocationView {
    fn as_ref(&self) -> &[u8] {
        &self.0.bytes
    }
}

#[derive(Clone)]
enum Segment {
    Ram(Bytes),
    Packed(Arc<PackedFrame>),
    Object(ObjectSegment),
}

/// A retained RAM allocation, never a staged reference or a PUT receipt.
struct PackedFrame {
    bytes: Bytes,
    length: usize,
    _lease: OwnedSemaphorePermit,
    _retained: OwnedSemaphorePermit,
}

impl PackedFrame {
    fn decode(&self) -> Result<Vec<u8>, AppError> {
        let (header, payload) = self
            .bytes
            .split_at(crate::archive::compressed::FRAME_HEADER);
        crate::archive::compressed::decode_frame(header, payload, self.length)
            .map_err(|_| AppError::storage("carrier_frame_integrity_failed"))
    }
}

#[derive(Clone)]
struct ObjectSegment {
    object: Arc<StagedArchiveObject>,
    offset: u64,
    length: u64,
}

impl From<StagedArchiveObject> for ObjectSegment {
    fn from(object: StagedArchiveObject) -> Self {
        Self {
            offset: 0,
            length: object.size_bytes,
            object: Arc::new(object),
        }
    }
}

type OwnedCarrierObjects = Vec<(CarrierObjectOwner, bool)>;

pub(crate) struct BodyCarrier {
    memory: Arc<ProxyMemoryBudget>,
    workspace: Option<Arc<crate::api::proxy::persistence::Persistence>>,
    archive: Option<ArchiveStore>,
    staging: ArchiveStagingKey,
    segments: Vec<Arc<Mutex<Segment>>>,
    offload: Arc<tokio::sync::Mutex<()>>,
    sealed_reference: Option<StagedArchiveObject>,
    parent: Option<Arc<BodyCarrier>>,
    allocations: Mutex<Vec<Weak<Allocation>>>,
    length: u64,
    digest: String,
    owned_objects: Arc<Mutex<OwnedCarrierObjects>>,
    _external_owner: Option<Arc<dyn Send + Sync>>,
    published: Mutex<Option<Arc<BodyCarrier>>>,
    readers: std::sync::atomic::AtomicUsize,
}

enum ResourceWake {
    Memory(OwnedSemaphorePermit),
    Workspace(Arc<crate::api::proxy::persistence::WorkspaceGuard>),
}

struct MultipartReplayOwner {
    _workspace: Arc<crate::api::proxy::persistence::WorkspaceGuard>,
    _exclusive: OwnedSemaphorePermit,
}

struct WorkspaceRead {
    bytes: Vec<u8>,
    _workspace: Arc<dyn Send + Sync>,
}
impl AsRef<[u8]> for WorkspaceRead {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct CarrierReadOwner(Arc<BodyCarrier>);
impl Drop for CarrierReadOwner {
    fn drop(&mut self) {
        if self
            .0
            .readers
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            self.0.release_published_ram();
        }
    }
}

#[path = "carrier_spill.rs"]
mod spill;
use spill::{CaptureSpill, PreparedSpill};
#[path = "carrier_spill_observation.rs"]
mod spill_observation;
use spill_observation::SpillObservation;

impl BodyCarrier {
    fn read_owner(self: &Arc<Self>) -> CarrierReadOwner {
        self.readers
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        CarrierReadOwner(self.clone())
    }

    fn release_published_ram(&self) {
        if self.readers.load(std::sync::atomic::Ordering::Acquire) != 0
            || self.published.lock().unwrap().is_none()
        {
            return;
        }
        // An owned spill still needs this exact generation until its ACK.
        let Ok(_offload) = self.offload.try_lock() else {
            return;
        };
        for segment in &self.segments {
            let mut segment = segment.lock().unwrap();
            if matches!(&*segment, Segment::Ram(_) | Segment::Packed(_)) {
                *segment = Segment::Ram(Bytes::new());
            }
        }
    }

    /// The caller has confirmed this exact content and registered its durable
    /// publication owner. No upload or cleanup ownership is created here.
    /// Readers already using RAM finish against the original segmentation;
    /// later readers use the durable reference. External Bytes keep real leases.
    pub(crate) fn handoff_verified_publication(
        self: &Arc<Self>,
        archive: ArchiveStore,
        reference: crate::archive::CasArchiveObject,
    ) -> Result<(), AppError> {
        if reference.size_bytes != self.length || reference.blake3_digest != self.digest {
            return Err(AppError::storage("carrier_publication_identity_mismatch"));
        }
        let staged = StagedArchiveObject {
            object_locator: reference.object_locator,
            size_bytes: reference.size_bytes,
            blake3_digest: reference.blake3_digest,
        };
        let replacement = Arc::new(Self {
            memory: self.memory.clone(),
            workspace: self.workspace.clone(),
            archive: Some(archive),
            staging: self.staging,
            segments: vec![Arc::new(Mutex::new(Segment::Object(staged.clone().into())))],
            offload: Arc::new(tokio::sync::Mutex::new(())),
            sealed_reference: Some(staged),
            parent: None,
            allocations: Mutex::new(Vec::new()),
            length: self.length,
            digest: self.digest.clone(),
            owned_objects: Arc::default(),
            _external_owner: None,
            published: Mutex::new(None),
            readers: std::sync::atomic::AtomicUsize::new(0),
        });
        *self.published.lock().unwrap() = Some(replacement);
        self.release_published_ram();
        Ok(())
    }

    /// Count first, then encode into an exactly preallocated destination while
    /// the old JSON envelope still owns both IR and serialization workspace.
    /// A non-fitting value is returned intact for the streaming object path.
    pub(crate) fn encode_normalized_prepaid(
        value: serde_json::Value,
        previous: &super::memory::ProxyMemoryReservation,
        capture: CarrierCapture,
    ) -> Result<Result<Arc<Self>, (serde_json::Value, CarrierCapture)>, AppError> {
        struct Count(usize);
        impl std::io::Write for Count {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = self
                    .0
                    .checked_add(bytes.len())
                    .ok_or_else(|| std::io::Error::other("normalized length overflow"))?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Count(0);
        serde_json::to_writer(&mut count, &value)
            .map_err(|_| AppError::internal("normalized_encode_failed"))?;
        if !previous.try_extend_normalized_envelope(count.0) {
            return Ok(Err((value, capture)));
        }
        let mut encoded = Vec::with_capacity(count.0);
        serde_json::to_writer(&mut encoded, &value)
            .map_err(|_| AppError::internal("normalized_encode_failed"))?;
        drop(value);
        Self::adopt_normalized(encoded, previous, capture).map(Ok)
    }

    /// Adopt an encoding already covered by the old JSON envelope. The caller
    /// must first drop the parsed Value and must use release_unretained_json
    /// afterwards; length-based legacy release assumes no credit transfer.
    pub(crate) fn adopt_normalized(
        encoded: Vec<u8>,
        previous: &super::memory::ProxyMemoryReservation,
        capture: CarrierCapture,
    ) -> Result<Arc<Self>, AppError> {
        let lease = previous
            .take_normalized_envelope(encoded.capacity())
            .ok_or_else(|| AppError::internal("normalized_envelope_not_owned"))?;
        let staging = match &capture.archive {
            Some(archive) => archive.select_staging_key(capture.staging)?,
            None => capture.staging,
        };
        let length = encoded.len() as u64;
        let digest = blake3::hash(&encoded).to_hex().to_string();
        let source = Self {
            memory: capture.memory,
            workspace: capture.workspace,
            archive: capture.archive,
            staging,
            segments: Vec::new(),
            offload: Arc::new(tokio::sync::Mutex::new(())),
            sealed_reference: None,
            parent: capture.parent,
            allocations: Mutex::new(Vec::new()),
            length,
            digest,
            owned_objects: Arc::default(),
            _external_owner: None,
            published: Mutex::new(None),
            readers: std::sync::atomic::AtomicUsize::new(0),
        };
        let owned = source.leased_bytes(Bytes::from(encoded), lease, None);
        let mut source = source;
        source
            .segments
            .push(Arc::new(Mutex::new(Segment::Ram(owned))));
        Ok(Arc::new(source))
    }

    /// Adopt a completely sealed typed object without reading or uploading it
    /// again. The creating scope remains responsible until the final reader is
    /// gone; unknown multipart results must never be passed to this constructor.
    pub(crate) fn from_owned_staged(
        reference: StagedArchiveObject,
        staging: ArchiveStagingKey,
        capture: CarrierCapture,
        owner: Arc<dyn Send + Sync>,
    ) -> Result<Arc<Self>, AppError> {
        let archive = capture
            .archive
            .as_ref()
            .ok_or_else(|| AppError::internal("carrier_staged_archive_missing"))?;
        let staging = archive.validate_staging_key(staging)?;
        let prefix = format!("{}/", staging.canonical_prefix());
        if !reference.object_locator.starts_with(&prefix)
            || reference.blake3_digest.len() != 64
            || !reference
                .blake3_digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(AppError::internal("carrier_staged_owner_mismatch"));
        }
        Ok(Arc::new(Self {
            memory: capture.memory,
            workspace: capture.workspace,
            archive: capture.archive,
            staging,
            length: reference.size_bytes,
            digest: reference.blake3_digest.clone(),
            segments: vec![Arc::new(Mutex::new(Segment::Object(
                reference.clone().into(),
            )))],
            offload: Arc::new(tokio::sync::Mutex::new(())),
            sealed_reference: Some(reference),
            parent: capture.parent,
            allocations: Mutex::new(Vec::new()),
            owned_objects: Arc::default(),
            _external_owner: Some(owner),
            published: Mutex::new(None),
            readers: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    /// The input is borrowed by this future: callers need not spawn or make it
    /// 'static. Bytes are never aggregated into a whole-body buffer.
    pub(crate) async fn capture<S, E>(
        input: S,
        capture: CarrierCapture,
    ) -> Result<Arc<Self>, AppError>
    where
        S: Stream<Item = Result<Bytes, E>> + Send,
        E: Display,
    {
        Self::capture_owned(input.map(|chunk| chunk.map(|bytes| (bytes, None))), capture).await
    }

    /// Adopt archival ingress credit with its allocation; never release and
    /// reacquire the same budget between the ordered tap and the carrier.
    pub(crate) async fn capture_owned<S, E>(
        input: S,
        capture: CarrierCapture,
    ) -> Result<Arc<Self>, AppError>
    where
        S: Stream<Item = Result<(Bytes, Option<OwnedSemaphorePermit>), E>> + Send,
        E: Display,
    {
        let response_spill_groups = capture.response_spill_groups;
        let background_spill = capture.background_spill;
        let mut capture_json = capture.capture_json;
        let parent = capture.parent;
        let staging = match &capture.archive {
            Some(archive) => archive.select_staging_key(capture.staging)?,
            None => capture.staging,
        };
        let mut source = Self {
            memory: capture.memory,
            workspace: capture.workspace,
            archive: capture.archive,
            staging,
            segments: Vec::new(),
            offload: Arc::new(tokio::sync::Mutex::new(())),
            sealed_reference: None,
            parent: parent.clone(),
            allocations: Mutex::new(Vec::new()),
            length: 0,
            digest: String::new(),
            owned_objects: Arc::default(),
            _external_owner: None,
            published: Mutex::new(None),
            readers: std::sync::atomic::AtomicUsize::new(0),
        };
        let mut spill_observation = SpillObservation::new(
            source.memory.clone(),
            source.workspace.clone(),
            source.staging,
        );
        let request_pages = matches!(
            source.staging.purpose,
            crate::archive_staging::ArchiveStagingPurpose::Request
        ) && parent.is_none();
        // The spool enforces this bound before handing us each frame.
        let page_bytes = if request_pages {
            capture.page_bytes
        } else {
            CAPTURE_PAGE_BYTES
        };
        let mut page: Option<CapturePage> = None;
        let mut hash = blake3::Hasher::new();
        let mut pending_spill: Option<CaptureSpill> = None;
        let mut groups = spill::ResponseGroups::default();
        // Single PUTs have no multipart minimum. Start returning paid source
        // credit before concurrent streams together consume the retained pool.
        // This is a dispatch point, not a per-stream reservation or limit.
        let response_group_bytes = (source.memory.snapshot().3
            / crate::PROXY_ARCHIVE_STREAM_CONCURRENCY)
            .clamp(1, crate::archive::ARCHIVE_MULTIPART_PART_BYTES);
        let mut spill_error = None;
        let mut pressure = false;
        futures_util::pin_mut!(input);
        loop {
            spill_observation.position = spill_observation::CapturePosition::NextInput;
            let next = if let Some(spill) = pending_spill.as_mut() {
                tokio::select! {
                    result = spill.completed() => {
                        match result {
                            Ok(_) => source.release_published_ram(),
                            Err(error) => { spill::observe_failure(&error); spill_error = Some(error); }
                        }
                        pending_spill.take();
                        // ACK has actually released paid backing. Continue the
                        // existing owner over paid backlog without waiting for
                        // another foreground frame to wake capture.
                        if response_spill_groups && pressure && spill_error.is_none()
                            && let Some(persistence) = &background_spill
                        {
                            match groups.prepare(&source) {
                                Ok(Some(attempt)) => pending_spill = Some(CaptureSpill::start(attempt, persistence)),
                                Ok(None) => pressure = false,
                                Err(error) => { spill::observe_failure(&error); spill_error = Some(error); }
                            }
                        }
                        continue;
                    }
                    chunk = input.next() => chunk,
                }
            } else {
                input.next().await
            };
            let Some(chunk) = next else {
                break;
            };
            spill_observation.position = spill_observation::CapturePosition::ChunkCredit;
            let (chunk, credit) = chunk.map_err(|_| AppError::storage("carrier_input_failed"))?;
            if chunk.is_empty() {
                continue;
            }
            source.length = source
                .length
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| AppError::storage("carrier_length_overflow"))?;
            hash.update(&chunk);
            if let Some(credit) = credit {
                if let Some(page) = page.take() {
                    source.finish_capture_page(page, &mut capture_json).await;
                }
                // Only background response capture may trade a native frame for
                // verified, paid v1 blocks. Keep the first group on the usual
                // path; never touch a submitted writer's original generation.
                if response_spill_groups
                    && source.length - chunk.len() as u64 >= response_group_bytes as u64
                    && let Some(blocks) = source.pack_response_frame(&chunk)
                {
                    source.segments.extend(
                        blocks
                            .into_iter()
                            .map(|frame| Arc::new(Mutex::new(Segment::Packed(Arc::new(frame))))),
                    );
                    spill_observation.accepted(chunk.len());
                    continue;
                }
                let mut retained = source.memory.try_reserve_carrier_retained(chunk.len());
                if retained.is_none() && background_spill.is_none() {
                    // Replace only pre-existing RAM, with a fixed finite budget.
                    // ACKed payload is not necessarily freed global credit: a
                    // reader or SDK clone may still own the original allocation.
                    let old_segments = source.segments.len();
                    let mut converted = 0usize;
                    for _ in 0..old_segments {
                        spill_observation.begin(chunk.len());
                        let result = source.offload_one_bytes(None).await;
                        spill_observation.finish(&result);
                        let Ok(Some(bytes)) = result else { break };
                        if bytes == 0 {
                            break;
                        }
                        converted = converted.saturating_add(bytes);
                        retained = source.memory.try_reserve_carrier_retained(chunk.len());
                        if retained.is_some() || converted >= chunk.len() {
                            break;
                        }
                    }
                }
                let needs_spill = retained.is_none();
                pressure |= needs_spill;
                let length = chunk.len();
                let bytes = source.leased_bytes(chunk, credit, retained);
                source
                    .segments
                    .push(Arc::new(Mutex::new(Segment::Ram(bytes))));
                spill_observation.accepted(length);
                if response_spill_groups {
                    groups.queued_bytes += length;
                }
                let full_group =
                    response_spill_groups && groups.queued_bytes >= response_group_bytes;
                // A partial spill turns a small response into a mix of object
                // and RAM segments that needs multipart workspace at EOF.
                // Keep its already charged frames together for the direct PUT.
                let direct_put = response_spill_groups
                    && source.length
                        <= crate::response_archive_spool::CAPTURE_COALESCE_BYTES as u64;
                let spill_due = if response_spill_groups {
                    pressure && !direct_put
                } else {
                    needs_spill
                };
                if (full_group || (spill_due && pending_spill.is_none()))
                    && spill_error.is_none()
                    && let Some(persistence) = &background_spill
                {
                    // The accepted allocation already owns its ingress credit.
                    // Submit one existing spill without waiting for its PUT ACK;
                    // later input and EOF keep the same source responsibility.
                    let attempt = if response_spill_groups {
                        groups.prepare(&source)
                    } else {
                        source.prepare_spill(None, true, false)
                    };
                    match attempt {
                        Ok(Some(attempt)) => {
                            let writer = CaptureSpill::start(attempt, persistence);
                            if pending_spill.is_some() {
                                // Only full, prepaid groups can overlap. Each
                                // writer returns credit on its own verified ACK.
                                groups.writers.retain(|spill| !spill.writer_finished());
                                groups.writers.push(writer);
                            } else {
                                pending_spill = Some(writer);
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            spill::observe_failure(&error);
                            spill_error = Some(error);
                        }
                    }
                }
                continue;
            }
            spill_observation.unobserved_segment_transition();
            let mut remaining = chunk;
            while !remaining.is_empty() {
                if let Some(tail) = page.as_mut() {
                    let count = remaining.len().min(page_bytes - tail.bytes.len());
                    tail.append(&remaining.split_to(count), page_bytes);
                    if tail.bytes.len() == page_bytes {
                        source
                            .finish_capture_page(page.take().unwrap(), &mut capture_json)
                            .await;
                    }
                    continue;
                }
                // Bounded owned allocations prevent a small slice from pinning
                // an arbitrarily large input frame for the lifetime of a request.
                let part = remaining.split_to(remaining.len().min(page_bytes));
                if parent.as_ref().is_some_and(|parent| parent.owns_ram(&part)) {
                    if let Some(observer) = capture_json.as_mut() {
                        spill_observation.position = spill_observation::CapturePosition::Observer;
                        observer.observe(LeasedCaptureSegment(part.clone())).await;
                        spill_observation.position =
                            spill_observation::CapturePosition::ChunkCredit;
                    }
                    source
                        .segments
                        .push(Arc::new(Mutex::new(Segment::Ram(part))));
                    continue;
                }
                let credit_bytes = if request_pages {
                    page_bytes
                } else {
                    part.len()
                };
                let mut retry = std::time::Duration::from_millis(100);
                let (lease, retained) = loop {
                    if let Some((lease, retained)) =
                        source.memory.try_reserve_carrier_ingress(credit_bytes)
                    {
                        break (lease, Some(retained));
                    }
                    if let Some(persistence) = &background_spill {
                        if pending_spill.is_none() {
                            if spill_error.take().is_some() {
                                tokio::select! {
                                    credit = source.memory.reserve_carrier_ingress(credit_bytes) => {
                                        let (allocation, retained) = credit?;
                                        break (allocation, Some(retained));
                                    }
                                    () = tokio::time::sleep(retry) => {}
                                }
                                retry = (retry * 2).min(std::time::Duration::from_secs(300));
                            }
                            if let Some(attempt) = source.prepare_offload(None).await? {
                                pending_spill = Some(CaptureSpill::start(attempt, persistence));
                            } else {
                                // No RAM segment is available to spill. Seed one
                                // bounded segment with ordinary global credit;
                                // the next miss must spill it before seeding again.
                                spill_observation.position =
                                    spill_observation::CapturePosition::WaitSeed;
                                break (
                                    source.memory.reserve_carrier_bytes(credit_bytes).await?,
                                    None,
                                );
                            }
                        }
                        spill_observation.position =
                            spill_observation::CapturePosition::WaitCreditOrSpill;
                        let spill = pending_spill.as_mut().expect("one owned spill");
                        tokio::select! {
                            result = spill.completed() => {
                                match result {
                                    Ok(_) => source.release_published_ram(),
                                    Err(error) => { spill::observe_failure(&error); spill_error = Some(error); }
                                }
                                pending_spill.take();
                            }
                            credit = source.memory.reserve_carrier_ingress(credit_bytes) => {
                                let (allocation, retained) = credit?;
                                break (allocation, Some(retained));
                            }
                        }
                        continue;
                    }
                    match source.offload_one().await {
                        Ok(true) => continue,
                        Ok(false) => {
                            break (source.reserve_workspace(credit_bytes).await?, None);
                        }
                        Err(error) => {
                            if let Some(lease) = source
                                .wait_after_spill(&source, credit_bytes, retry, &error)
                                .await?
                            {
                                break (lease, None);
                            }
                            retry = (retry * 2).min(std::time::Duration::from_secs(300));
                        }
                    }
                };
                if request_pages {
                    let mut next = CapturePage {
                        bytes: Vec::new(),
                        lease,
                        retained,
                    };
                    next.append(&part, page_bytes);
                    if part.len() == page_bytes {
                        source.finish_capture_page(next, &mut capture_json).await;
                    } else {
                        page = Some(next);
                    }
                    continue;
                }
                let bytes = source.leased_bytes(Bytes::copy_from_slice(&part), lease, retained);
                if let Some(observer) = capture_json.as_mut() {
                    spill_observation.position = spill_observation::CapturePosition::Observer;
                    observer.observe(LeasedCaptureSegment(bytes.clone())).await;
                    spill_observation.position = spill_observation::CapturePosition::ChunkCredit;
                }
                source
                    .segments
                    .push(Arc::new(Mutex::new(Segment::Ram(bytes))));
            }
        }
        let digest = hash.finalize();
        if let Some(mut page) = page.take() {
            // EOF freezes the tail. Return unused units before admitting the
            // tree, keeping the entire Vec capacity paid through all clones.
            let capacity = page.bytes.capacity();
            source.memory.trim_carrier_page(&mut page.lease, capacity);
            if let Some(retained) = &mut page.retained {
                source.memory.trim_carrier_page(retained, capacity);
            }
            if page.bytes.len() as u64 == source.length
                && let Some(mut observer) = capture_json.take()
            {
                observer.finish_resident(&page.bytes, *digest.as_bytes());
            }
            source.finish_capture_page(page, &mut capture_json).await;
        }
        // A reader may start at EOF without waiting for PUT. A later ACK must
        // preserve every slot's logical extent, even for a reader mid-group.
        if pending_spill.is_some() || !groups.writers.is_empty() {
            let _ledger = source.owned_objects.lock().unwrap();
            for spill in pending_spill.iter().chain(&groups.writers) {
                spill.preserve_group_layout();
            }
        }
        source.segments.retain(
            |slot| !matches!(&*slot.lock().unwrap(), Segment::Ram(bytes) if bytes.is_empty()),
        );
        spill_observation.completed = true;
        source.digest = digest.to_hex().to_string();
        if let Some(observer) = capture_json {
            spill_observation.position = spill_observation::CapturePosition::Observer;
            observer.finish(source.length, &source.digest).await;
        }
        source.sealed_reference = match source.segments.as_slice() {
            [segment] => match &*segment.lock().unwrap() {
                Segment::Object(reference)
                    if reference.offset == 0 && reference.length == reference.object.size_bytes =>
                {
                    Some((*reference.object).clone())
                }
                _ => None,
            },
            _ => None,
        };
        let source = Arc::new(source);
        for spill in groups.writers {
            spill.handoff(source.clone());
        }
        if let Some(spill) = pending_spill {
            // EOF is complete in RAM. The same submitted task applies its ACK
            // later; neither forwarding nor EOF joins optional object I/O.
            spill.handoff(source.clone());
        }
        Ok(source)
    }

    async fn finish_capture_page(
        &mut self,
        page: CapturePage,
        observer: &mut Option<Box<super::capture_json::CaptureJson>>,
    ) {
        let bytes = self.leased_bytes(Bytes::from(page.bytes), page.lease, page.retained);
        if let Some(observer) = observer.as_mut() {
            observer.observe(LeasedCaptureSegment(bytes.clone())).await;
        }
        self.segments
            .push(Arc::new(Mutex::new(Segment::Ram(bytes))));
    }

    fn pack_response_frame(&self, chunk: &Bytes) -> Option<Vec<PackedFrame>> {
        use crate::archive::compressed::{BLOCK, FRAME_HEADER, frame};
        const QUANTUM: usize = ProxyMemoryBudget::ARCHIVE_SOURCE_QUANTUM;
        if !(BLOCK..=crate::archive::ARCHIVE_MULTIPART_PART_BYTES).contains(&chunk.len()) {
            return None;
        }
        // The original credit stays live until every block round-trips.
        // Budget both scratch buffers, the resulting allocations and their
        // metadata independently. Failure falls back to the original frame.
        let bound = zstd::zstd_safe::compress_bound(BLOCK);
        let _scratch = self
            .memory
            .try_reserve_ingress_bytes(bound + FRAME_HEADER + bound.max(BLOCK))?;
        let mut packed = Vec::new();
        for part in chunk.chunks(BLOCK) {
            let encoded = frame(part).ok()?;
            let charge = encoded.len() + QUANTUM;
            if charge >= part.len() && part.len() == BLOCK {
                return None;
            }
            let lease = self.memory.try_reserve_ingress_bytes(charge)?;
            let retained = self.memory.try_reserve_carrier_retained(charge)?;
            let block = PackedFrame {
                bytes: encoded,
                length: part.len(),
                _lease: lease,
                _retained: retained,
            };
            if block.decode().ok()?.as_slice() != part {
                return None;
            }
            packed.push(block);
        }
        let charged: usize = packed
            .iter()
            .map(|p| (p.bytes.len() + QUANTUM).next_multiple_of(QUANTUM))
            .sum();
        (charged < chunk.len()).then_some(packed)
    }

    fn leased_bytes(
        &self,
        bytes: Bytes,
        lease: OwnedSemaphorePermit,
        retained: Option<OwnedSemaphorePermit>,
    ) -> Bytes {
        let allocation = Arc::new(Allocation {
            bytes,
            _lease: lease,
            _retained: retained,
        });
        let mut owners = self.allocations.lock().unwrap();
        // Discard expired identities as new transient replay buffers arrive.
        // Weak entries never pin bytes or their allocation credit.
        owners.retain(|owner| owner.strong_count() != 0);
        owners.push(Arc::downgrade(&allocation));
        Bytes::from_owner(AllocationView(allocation))
    }

    fn owns_ram(&self, bytes: &Bytes) -> bool {
        let start = bytes.as_ptr() as usize;
        let Some(end) = start.checked_add(bytes.len()) else {
            return false;
        };
        let owned_here = self.allocations.lock().unwrap().iter().any(|owner| {
            let Some(allocation) = owner.upgrade() else {
                return false;
            };
            let base = allocation.bytes.as_ptr() as usize;
            base.checked_add(allocation.bytes.len())
                .is_some_and(|limit| start >= base && end <= limit)
        });
        owned_here
            || self
                .parent
                .as_ref()
                .is_some_and(|parent| parent.owns_ram(bytes))
    }

    async fn offload_one(&self) -> Result<bool, AppError> {
        self.offload_one_with_workspace(None).await
    }

    async fn offload_one_with_workspace(
        &self,
        prepaid: Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>,
    ) -> Result<bool, AppError> {
        self.offload_one_bytes(prepaid)
            .await
            .map(|bytes| bytes.is_some())
    }

    async fn offload_one_bytes(
        &self,
        prepaid: Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>,
    ) -> Result<Option<usize>, AppError> {
        let Some(attempt) = self.prepare_offload(prepaid).await? else {
            return Ok(None);
        };
        // Keep the object-store upload future out of every in-memory capture.
        // Allocate it only when memory pressure actually triggers a spill.
        let completed = Box::pin(attempt.execute()).await?;
        self.release_published_ram();
        Ok(Some(completed.bytes))
    }

    async fn prepare_offload(
        &self,
        prepaid: Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>,
    ) -> Result<Option<PreparedSpill>, AppError> {
        self.prepare_spill(prepaid, false, false)
    }

    fn prepare_spill(
        &self,
        mut prepaid: Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>,
        prefer_largest: bool,
        capture_only: bool,
    ) -> Result<Option<PreparedSpill>, AppError> {
        let _owner = match self.offload.clone().try_lock_owned() {
            Ok(owner) => owner,
            Err(_) => {
                // A busy owner may be performing remote I/O. Release any
                // unneeded envelope and let the caller race credit with the
                // owner's readiness, without cancelling that actual write.
                drop(prepaid.take());
                return Err(AppError::storage("carrier_spill_in_progress"));
            }
        };
        let candidates = self
            .segments
            .iter()
            .enumerate()
            .filter_map(|(index, segment)| match &*segment.lock().unwrap() {
                Segment::Ram(bytes) if !bytes.is_empty() => {
                    Some((index, bytes.len(), !spill::needs_multipart(bytes)))
                }
                _ => None,
            });
        let selected = if capture_only {
            // Start at the earliest paid single-PUT slot so a tail of small
            // adjacent frames can share one ACK, rather than issuing tiny PUTs.
            candidates.max_by_key(|(index, _, single_put)| (*single_put, std::cmp::Reverse(*index)))
        } else if prefer_largest {
            // Replacing one larger paid allocation frees useful ingress credit
            // without copying or reordering the original segment sequence.
            candidates.max_by_key(|(_, length, single_put)| (*single_put, *length))
        } else {
            candidates.into_iter().next()
        };
        let Some((index, _, _)) = selected else {
            return Ok(None);
        };
        self.prepare_at(index, prepaid, capture_only, Arc::new(_owner))
    }

    fn prepare_at(
        &self,
        index: usize,
        prepaid: Option<Arc<crate::api::proxy::persistence::WorkspaceGuard>>,
        capture_only: bool,
        guard: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<Option<PreparedSpill>, AppError> {
        let Some(archive) = &self.archive else {
            return Ok(None);
        };
        let Segment::Ram(bytes) = self.segments[index].lock().unwrap().clone() else {
            unreachable!()
        };
        let mut following = Vec::new();
        let mut length = bytes.len();
        let mut digest = blake3::Hasher::new();
        digest.update(&bytes);
        if capture_only && !spill::needs_multipart(&bytes) {
            for slot in &self.segments[index + 1..] {
                let next = match slot.lock().unwrap().clone() {
                    Segment::Ram(next) => next,
                    Segment::Packed(_) => continue,
                    Segment::Object(_) => break,
                };
                if next.is_empty()
                    || next.len() > crate::archive::ARCHIVE_MULTIPART_PART_BYTES - length
                {
                    break;
                }
                length += next.len();
                digest.update(&next);
                following.push((slot.clone(), next));
            }
        }
        // Reclassify the current generation under the spill lock. A waiter
        // may have acquired a multipart envelope for a previous segment.
        let transport = if spill::needs_multipart(&bytes) {
            let workspace = match prepaid {
                Some(workspace) => Some(workspace),
                None => self
                    .workspace
                    .as_ref()
                    .map(|owner| {
                        owner
                            .try_multipart_workspace(
                                crate::api::proxy::persistence::WorkspaceRole::CarrierSpill,
                            )
                            .map_err(|_| AppError::storage("carrier_workspace_unavailable"))
                    })
                    .transpose()?,
            };
            spill::SpillTransport::Multipart(workspace)
        } else {
            drop(prepaid);
            spill::SpillTransport::SinglePut
        };
        let locator = format!(
            "{}/carrier-{}",
            self.staging.canonical_prefix(),
            uuid::Uuid::now_v7()
        );
        // Register exact ownership before any remote operation: a finish whose
        // acknowledgement is lost must not orphan an object outside cleanup.
        let owner = if following.is_empty() {
            CarrierObjectOwner::new(self.staging, locator.clone(), &bytes)?
        } else {
            CarrierObjectOwner::from_identity(
                self.staging,
                locator.clone(),
                length as u64,
                digest.finalize().to_hex().to_string(),
            )?
        };
        self.owned_objects
            .lock()
            .unwrap()
            .push((owner.clone(), false));
        Ok(Some(PreparedSpill {
            archive: archive.clone(),
            slot: self.segments[index].clone(),
            owned_objects: Arc::downgrade(&self.owned_objects),
            bytes,
            following,
            preserve_layout: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            owner,
            locator,
            transport,
            guard,
        }))
    }

    // Never join the semaphore queue while this source can release its own
    // allocations. One uploader owns each replacement; failed publication keeps
    // RAM and its lease intact and retries without discarding the source.
    async fn reserve_workspace(&self, bytes: usize) -> Result<OwnedSemaphorePermit, AppError> {
        let mut retry = std::time::Duration::from_millis(100);
        loop {
            if let Some(lease) = self.memory.try_reserve_ingress_bytes(bytes) {
                return Ok(lease);
            }
            match self.offload_one().await {
                Ok(true) => continue,
                Ok(false) => {
                    // A derived alias can retain the same allocation in its
                    // parent. Release that owner too before waiting for credit.
                    let mut parent = self.parent.as_ref();
                    let mut released = false;
                    while let Some(source) = parent {
                        match source.offload_one().await {
                            Ok(true) => {
                                released = true;
                                break;
                            }
                            Ok(false) => parent = source.parent.as_ref(),
                            Err(error) => {
                                if let Some(lease) =
                                    self.wait_after_spill(source, bytes, retry, &error).await?
                                {
                                    return Ok(lease);
                                }
                                retry = (retry * 2).min(std::time::Duration::from_secs(300));
                                released = true;
                                break;
                            }
                        }
                    }
                    if released {
                        continue;
                    }
                    return self.memory.reserve_carrier_bytes(bytes).await;
                }
                Err(error) => {
                    if let Some(lease) = self.wait_after_spill(self, bytes, retry, &error).await? {
                        return Ok(lease);
                    }
                    retry = (retry * 2).min(std::time::Duration::from_secs(300));
                }
            }
        }
    }

    /// Wait once on actual resource availability. Losing FIFO acquisitions are
    /// dropped before a winning workspace starts I/O; no PUT is raced/cancelled.
    async fn wait_after_spill(
        &self,
        target: &Self,
        bytes: usize,
        retry: std::time::Duration,
        error: &AppError,
    ) -> Result<Option<OwnedSemaphorePermit>, AppError> {
        if matches!(
            error,
            AppError::Storage {
                code: "carrier_spill_in_progress",
                ..
            }
        ) {
            return self.wait_for_spill_or_credit(target, bytes).await;
        }
        if matches!(
            error,
            AppError::Storage {
                code: "carrier_workspace_unavailable",
                ..
            }
        ) && let Some(persistence) = &target.workspace
        {
            let winner = {
                let memory = self.memory.reserve_carrier_bytes(bytes);
                let workspace = persistence.multipart_workspace(
                    crate::api::proxy::persistence::WorkspaceRole::CarrierSpill,
                );
                tokio::pin!(memory, workspace);
                tokio::select! {
                    biased;
                    lease = &mut memory => ResourceWake::Memory(lease?),
                    workspace = &mut workspace => ResourceWake::Workspace(workspace?),
                }
            };
            return match winner {
                ResourceWake::Memory(lease) => Ok(Some(lease)),
                ResourceWake::Workspace(workspace) => {
                    match target.offload_one_with_workspace(Some(workspace)).await {
                        Ok(_) => Ok(None),
                        // The remote attempt has ended. Retain source and
                        // receipt while real I/O retry remains throttled.
                        Err(AppError::Storage {
                            code: "carrier_spill_in_progress",
                            ..
                        }) => self.wait_for_spill_or_credit(target, bytes).await,
                        Err(_) => self.memory_or_retry(bytes, retry).await,
                    }
                }
            };
        }
        self.memory_or_retry(bytes, retry).await
    }

    async fn wait_for_spill_or_credit(
        &self,
        target: &Self,
        bytes: usize,
    ) -> Result<Option<OwnedSemaphorePermit>, AppError> {
        let memory = self.memory.reserve_carrier_bytes(bytes);
        let ready = target.offload.clone().lock_owned();
        tokio::pin!(memory, ready);
        tokio::select! {
            biased;
            lease = &mut memory => lease.map(Some),
            guard = &mut ready => {
                drop(guard);
                Ok(None)
            }
        }
    }

    async fn memory_or_retry(
        &self,
        bytes: usize,
        retry: std::time::Duration,
    ) -> Result<Option<OwnedSemaphorePermit>, AppError> {
        tokio::select! {
            biased;
            lease = self.memory.reserve_carrier_bytes(bytes) => lease.map(Some),
            () = tokio::time::sleep(retry) => Ok(None),
        }
    }

    /// Reserve a fixed metadata workspace after releasing this source's own
    /// offloadable allocations. The caller retains the permit through all
    /// resident scratch pages and publication buffers.
    pub(crate) async fn reserve_metadata_workspace(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<OwnedSemaphorePermit, AppError> {
        self.reserve_workspace(bytes).await
    }

    pub(crate) fn try_reserve_metadata_workspace(
        &self,
        bytes: usize,
    ) -> Option<OwnedSemaphorePermit> {
        self.memory.try_reserve_ingress_bytes(bytes)
    }

    /// A derived replay plan owns the workspace acquisition for itself and its
    /// ancestor body. This releases only as much of that chain as is needed.
    pub(crate) async fn read_leased_source_chunk(
        self: &Arc<Self>,
        source: &Arc<Self>,
        offset: u64,
        maximum: usize,
    ) -> Result<Bytes, AppError> {
        if !Arc::ptr_eq(&self.memory, &source.memory) {
            return Err(AppError::internal("carrier_source_budget_mismatch"));
        }
        let mut ancestor = Some(self);
        while let Some(current) = ancestor {
            if Arc::ptr_eq(current, source) {
                break;
            }
            ancestor = current.parent.as_ref();
        }
        if ancestor.is_none() {
            return Err(AppError::internal("carrier_source_not_ancestor"));
        }
        let remaining = source
            .length
            .checked_sub(offset)
            .ok_or_else(|| AppError::internal("carrier_range_invalid"))?;
        let count = remaining.min(maximum.min(64 * 1024) as u64) as usize;
        if count == 0 {
            return Ok(Bytes::new());
        }
        let lease = self.reserve_workspace(count).await?;
        let mut output = vec![0; count];
        source.read_into(offset, &mut output).await?;
        Ok(self.leased_bytes(Bytes::from(output), lease, None))
    }

    pub(crate) fn len(&self) -> u64 {
        self.length
    }
    pub(crate) fn digest(&self) -> &str {
        &self.digest
    }
    #[allow(
        dead_code,
        reason = "Sealed source handoff is consumed by the audio integration."
    )]
    pub(crate) fn sealed_staged_reference(&self) -> Option<&StagedArchiveObject> {
        self.sealed_reference.as_ref()
    }

    /// Borrow one complete capture page without building a replay stream.
    pub(crate) fn resident_page(self: &Arc<Self>) -> Option<Bytes> {
        let [slot] = self.segments.as_slice() else {
            return None;
        };
        let _reader = self.read_owner();
        if self.published.lock().unwrap().is_some() {
            return None;
        }
        match &*slot.lock().unwrap() {
            Segment::Ram(bytes)
                if bytes.len() <= CAPTURE_PAGE_BYTES && bytes.len() as u64 == self.length =>
            {
                Some(bytes.clone())
            }
            _ => None,
        }
    }

    /// Snapshot only complete, already paid RAM. Bytes clones keep each
    /// allocation's original credit through transport cancellation or retry.
    pub(crate) fn resident_segments(self: &Arc<Self>, maximum: usize) -> Option<Vec<Bytes>> {
        if self.length > maximum as u64 {
            return None;
        }
        let _reader = self.read_owner();
        if self.published.lock().unwrap().is_some() {
            return None;
        }
        self.segments
            .iter()
            .map(|segment| match &*segment.lock().unwrap() {
                Segment::Ram(bytes) => Some(bytes.clone()),
                Segment::Object(_) | Segment::Packed(_) => None,
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn object_segments_for_test(&self) -> Vec<StagedArchiveObject> {
        self.segments
            .iter()
            .filter_map(|segment| match &*segment.lock().unwrap() {
                Segment::Object(reference) if reference.offset == 0 => {
                    Some((*reference.object).clone())
                }
                _ => None,
            })
            .collect()
    }

    pub(crate) fn open_stream(self: &Arc<Self>) -> CarrierStream {
        self.open_stream_inner(None, 64 * 1024)
    }

    pub(crate) fn open_stream_with_workspace(
        self: &Arc<Self>,
        workspace: Arc<dyn Send + Sync>,
    ) -> CarrierStream {
        self.open_stream_inner(Some(workspace), 64 * 1024)
    }

    /// The larger scratch window never escapes as a general byte stream.
    /// The same exclusive owner follows both the sequential sink and any SDK
    /// body clones through completion or asynchronous cancellation/abort.
    pub(crate) async fn pump_to_staged(
        self: &Arc<Self>,
        archive: &ArchiveStore,
        location: &str,
        workspace: Arc<crate::api::proxy::persistence::WorkspaceGuard>,
    ) -> Result<StagedArchiveObject, AppError> {
        let exclusive = workspace.reader().await;
        let ownership: Arc<dyn Send + Sync> = Arc::new(MultipartReplayOwner {
            _workspace: workspace,
            _exclusive: exclusive,
        });
        let mut writer = archive.start_writer(location).await?;
        writer.retain_workspace(ownership.clone());
        let mut input = self.open_stream_inner(Some(ownership), 256 * 1024);
        while let Some(chunk) = input.next().await {
            match chunk {
                Ok(chunk) => {
                    if let Err(error) = writer.write(chunk).await {
                        let _ = writer.abort().await;
                        return Err(error);
                    }
                }
                Err(error) => {
                    let _ = writer.abort().await;
                    return Err(error);
                }
            }
        }
        drop(input);
        let staged = writer.finish_staged().await?;
        if staged.size_bytes != self.len() || staged.blake3_digest != self.digest() {
            return Err(AppError::storage("carrier_replay_identity_mismatch"));
        }
        Ok(staged)
    }

    fn open_stream_inner(
        self: &Arc<Self>,
        workspace: Option<Arc<dyn Send + Sync>>,
        range_bytes: usize,
    ) -> CarrierStream {
        let reader = self.read_owner();
        let published = self.published.lock().unwrap().clone();
        if let Some(published) = published {
            return published.open_stream_inner(workspace, range_bytes);
        }
        let source = self.clone();
        Box::pin(stream::unfold(
            (source, 0usize, None::<CarrierStream>, reader),
            move |(source, mut index, mut remote, reader)| {
                let workspace = workspace.clone();
                async move {
                    loop {
                        if let Some(stream) = &mut remote {
                            if let Some(chunk) = stream.next().await {
                                return Some((chunk, (source, index, remote, reader)));
                            }
                            remote = None;
                        }
                        let segment = source.segments.get(index)?.lock().unwrap().clone();
                        index += 1;
                        match &segment {
                            Segment::Ram(bytes) => {
                                return Some((Ok(bytes.clone()), (source, index, remote, reader)));
                            }
                            Segment::Packed(frame) => {
                                let chunk = async {
                                    if let Some(workspace) = workspace {
                                        Ok(Bytes::from_owner(WorkspaceRead {
                                            bytes: frame.decode()?,
                                            _workspace: workspace,
                                        }))
                                    } else {
                                        let lease = source.reserve_workspace(frame.length).await?;
                                        Ok(source.leased_bytes(
                                            Bytes::from(frame.decode()?),
                                            lease,
                                            None,
                                        ))
                                    }
                                }
                                .await;
                                return Some((chunk, (source, index, remote, reader)));
                            }
                            Segment::Object(reference) => {
                                let Some(archive) = &source.archive else {
                                    let end = source.segments.len();
                                    return Some((
                                        Err(AppError::storage("carrier_backend_missing")),
                                        (source, end, None, reader),
                                    ));
                                };
                                let _ = archive;
                                let reference = reference.clone();
                                let workspace = workspace.clone();
                                remote = Some(Box::pin(stream::try_unfold(
                                    (source.clone(), reference, 0u64),
                                    move |(source, reference, offset)| {
                                        let workspace = workspace.clone();
                                        async move {
                                            if offset == reference.length {
                                                return Ok(None);
                                            }
                                            let count = (reference.length - offset)
                                                .min(range_bytes as u64)
                                                as usize;
                                            // Reserve application destination before receiving the SDK
                                            // frame. Each HTTP range is bounded independently; no slow
                                            // consumer retains the backing of an entire object stream.
                                            let lease = if workspace.is_some() {
                                                None
                                            } else {
                                                Some(source.reserve_workspace(count).await?)
                                            };
                                            let archive =
                                                source.archive.as_ref().ok_or_else(|| {
                                                    AppError::storage("carrier_backend_missing")
                                                })?;
                                            let start = reference.offset + offset;
                                            let mut download = archive
                                                .open_stream(
                                                    &reference.object.object_locator,
                                                    Some(start..start + count as u64),
                                                )
                                                .await?
                                                .stream;
                                            let mut output = Vec::with_capacity(count);
                                            while let Some(chunk) = download.next().await {
                                                let chunk = chunk.map_err(|_| {
                                                    AppError::storage("carrier_object_read_failed")
                                                })?;
                                                if chunk.len() > count.saturating_sub(output.len())
                                                {
                                                    return Err(AppError::storage(
                                                        "carrier_object_read_failed",
                                                    ));
                                                }
                                                output.extend_from_slice(&chunk);
                                            }
                                            if output.len() != count {
                                                return Err(AppError::storage(
                                                    "carrier_object_read_failed",
                                                ));
                                            }
                                            drop(download);
                                            let owned = match lease {
                                                Some(lease) => source.leased_bytes(
                                                    Bytes::from(output),
                                                    lease,
                                                    None,
                                                ),
                                                None => Bytes::from_owner(WorkspaceRead {
                                                    bytes: output,
                                                    _workspace: workspace
                                                        .expect("read workspace owner"),
                                                }),
                                            };
                                            Ok(Some((
                                                owned,
                                                (source, reference, offset + count as u64),
                                            )))
                                        }
                                    },
                                )));
                            }
                        }
                    }
                }
            },
        ))
    }

    /// Wait for an existing writer, but never retry a failed write here.
    /// Failure or cancellation leaves unconfirmed segments in RAM for their owners.
    pub(crate) async fn seal_to_objects(self: &Arc<Self>) -> Result<(), AppError> {
        loop {
            if self.published.lock().unwrap().is_some() {
                return Ok(());
            }
            if self.archive.is_none() {
                return Err(AppError::internal("carrier_object_capability_missing"));
            }
            match self.offload_one().await {
                Ok(true) => {}
                Ok(false) => break,
                Err(AppError::Storage {
                    code: "carrier_spill_in_progress",
                    ..
                }) => drop(self.offload.lock().await),
                Err(error) => return Err(error),
            }
        }
        if self
            .segments
            .iter()
            .any(|slot| matches!(&*slot.lock().unwrap(), Segment::Packed(_)))
        {
            return Err(AppError::storage(
                "carrier_response_requires_stream_publication",
            ));
        }
        Ok(())
    }

    /// Bounded independently-owned replay output; its lease follows Bytes
    /// clones/slices rather than the caller's next poll.
    pub(crate) async fn read_leased_chunk(
        self: &Arc<Self>,
        offset: u64,
        maximum: usize,
    ) -> Result<Bytes, AppError> {
        let remaining = self
            .length
            .checked_sub(offset)
            .ok_or_else(|| AppError::internal("carrier_range_invalid"))?;
        let count = remaining.min(maximum.min(64 * 1024) as u64) as usize;
        if count == 0 {
            return Ok(Bytes::new());
        }
        let lease = self.reserve_workspace(count).await?;
        let mut output = vec![0; count];
        self.read_into(offset, &mut output).await?;
        Ok(self.leased_bytes(Bytes::from(output), lease, None))
    }

    #[cfg(test)]
    pub(crate) async fn read_range(
        self: &Arc<Self>,
        offset: u64,
        length: usize,
    ) -> Result<Bytes, AppError> {
        let _reader = self.read_owner();
        let published = self.published.lock().unwrap().clone();
        if let Some(published) = published {
            return Box::pin(published.read_range(offset, length)).await;
        }
        let end = offset
            .checked_add(length as u64)
            .filter(|end| *end <= self.length)
            .ok_or_else(|| AppError::storage("carrier_range_invalid"))?;
        if length == 0 {
            return Ok(Bytes::new());
        }
        let mut position = 0u64;
        for segment in &self.segments {
            let segment = segment.lock().unwrap().clone();
            let size = match &segment {
                Segment::Ram(bytes) => bytes.len() as u64,
                Segment::Packed(frame) => frame.length as u64,
                Segment::Object(reference) => reference.length,
            };
            if offset >= position
                && end <= position + size
                && let Segment::Ram(bytes) = &segment
            {
                return Ok(bytes.slice((offset - position) as usize..(end - position) as usize));
            }
            position += size;
        }
        if length > self.memory.snapshot().1 || self.archive.is_none() {
            return Err(AppError::internal(
                "carrier_contiguous_read_requires_stream_or_owned_workspace",
            ));
        }
        let lease = self.reserve_workspace(length).await?;
        let mut output = vec![0; length];
        self.read_into(offset, &mut output).await?;
        Ok(self.leased_bytes(Bytes::from(output), lease, None))
    }

    /// Read the entire body into prepaid scratch and reject even same-size
    /// object substitutions before a slice parser can inspect the bytes.
    pub(crate) async fn read_verified_page(
        self: &Arc<Self>,
        output: &mut [u8],
        digest: &[u8; 32],
    ) -> Result<(), AppError> {
        if output.len() as u64 != self.len() {
            return Err(AppError::storage("carrier_replay_identity_mismatch"));
        }
        self.read_into(0, output).await?;
        if blake3::hash(output).as_bytes() != digest {
            return Err(AppError::storage("carrier_replay_identity_mismatch"));
        }
        Ok(())
    }

    /// The caller supplies and owns this workspace. RAM slices copy directly;
    /// no second allocation or semaphore acquisition can depend on this source.
    pub(crate) async fn read_into(
        self: &Arc<Self>,
        offset: u64,
        output: &mut [u8],
    ) -> Result<(), AppError> {
        let _reader = self.read_owner();
        let published = self.published.lock().unwrap().clone();
        if let Some(published) = published {
            return Box::pin(published.read_into(offset, output)).await;
        }
        let length = output.len();
        let end = offset
            .checked_add(length as u64)
            .filter(|end| *end <= self.length)
            .ok_or_else(|| AppError::storage("carrier_range_invalid"))?;
        let mut position = 0u64;
        let mut written = 0usize;
        for segment in &self.segments {
            let segment = segment.lock().unwrap().clone();
            let size = match &segment {
                Segment::Ram(bytes) => bytes.len() as u64,
                Segment::Packed(frame) => frame.length as u64,
                Segment::Object(reference) => reference.length,
            };
            let next = position + size;
            if next > offset && position < end {
                let start = offset.saturating_sub(position);
                let stop = end.min(next) - position;
                match &segment {
                    Segment::Ram(bytes) => {
                        let bytes = &bytes[start as usize..stop as usize];
                        output[written..written + bytes.len()].copy_from_slice(bytes);
                        written += bytes.len();
                    }
                    Segment::Packed(frame) => {
                        let _scratch = self
                            .memory
                            .try_reserve_ingress_bytes(frame.length)
                            .ok_or_else(|| AppError::storage("carrier_workspace_unavailable"))?;
                        let plain = frame.decode()?;
                        let bytes = &plain[start as usize..stop as usize];
                        output[written..written + bytes.len()].copy_from_slice(bytes);
                        written += bytes.len();
                    }
                    Segment::Object(reference) => {
                        let archive = self
                            .archive
                            .as_ref()
                            .ok_or_else(|| AppError::storage("carrier_backend_missing"))?;
                        let mut download = archive
                            .open_stream(
                                &reference.object.object_locator,
                                Some(reference.offset + start..reference.offset + stop),
                            )
                            .await?
                            .stream;
                        let expected = written + (stop - start) as usize;
                        while let Some(chunk) = download.next().await {
                            let chunk = chunk
                                .map_err(|_| AppError::storage("carrier_object_read_failed"))?;
                            if chunk.len() > expected.saturating_sub(written) {
                                return Err(AppError::storage("carrier_range_overrun"));
                            }
                            output[written..written + chunk.len()].copy_from_slice(&chunk);
                            written += chunk.len();
                        }
                        if written != expected {
                            return Err(AppError::storage("carrier_range_truncated"));
                        }
                    }
                }
            }
            position = next;
            if position >= end {
                break;
            }
        }
        if written != length {
            return Err(AppError::storage("carrier_range_truncated"));
        }
        Ok(())
    }
}

impl Drop for BodyCarrier {
    fn drop(&mut self) {
        let Some(archive) = self.archive.clone() else {
            return;
        };
        let objects = std::mem::take(&mut *self.owned_objects.lock().unwrap());
        if objects.is_empty() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                for (owner, settled) in objects {
                    if !settled {
                        continue;
                    }
                    if archive.release_carrier_object(&owner).await.is_err() {
                        tracing::warn!(
                            stage = "carrier_cleanup",
                            "owned carrier object cleanup deferred"
                        );
                    }
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_staging::{ArchiveStagingOwner, ArchiveStagingPurpose};

    fn key() -> ArchiveStagingKey {
        ArchiveStagingKey::new(
            ArchiveStagingOwner::ProxyRequest(uuid::Uuid::now_v7()),
            ArchiveStagingPurpose::Request,
            uuid::Uuid::now_v7(),
        )
        .unwrap()
    }

    #[test]
    fn capture_page_grows_with_frames_and_stops_at_the_lease_boundary() {
        let mut page = CapturePage {
            bytes: Vec::new(),
            lease: Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
            retained: None,
        };
        page.append(b"abc", 9);
        assert_eq!(page.bytes.capacity(), 3);
        page.append(b"d", 9);
        assert_eq!(page.bytes.capacity(), 6);
        page.append(b"efghi", 9);
        assert_eq!(page.bytes.capacity(), 9);
        assert_eq!(page.bytes, b"abcdefghi");
    }

    #[tokio::test]
    async fn frozen_request_tail_keeps_only_its_allocated_capacity_until_last_clone() {
        let memory = Arc::new(ProxyMemoryBudget::gateway(512 * 1024));
        let chunks = [Bytes::from(vec![b'x'; 16384]), Bytes::from_static(b"yz")];
        let source = BodyCarrier::capture(
            stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>)),
            CarrierCapture::new(memory.clone(), None, key()),
        )
        .await
        .unwrap();
        let tail = source.resident_page().unwrap();
        drop(source);
        assert_eq!(&tail[16384..], b"yz");
        assert_eq!(memory.snapshot().0, 32768);
        assert_eq!(memory.snapshot().2, 32768);
        drop(tail);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(memory.snapshot().2, 0);
    }

    #[tokio::test]
    async fn request_carrier_same_bytes_single_and_split_use_one_paid_quantum_and_reach_eof() {
        let expected = Bytes::from(vec![b'x'; 15_287]);
        for chunks in [
            vec![expected.clone()],
            vec![expected.slice(..14_987), expected.slice(14_987..)],
            vec![
                expected.slice(..1),
                expected.slice(1..9_000),
                expected.slice(9_000..),
            ],
            vec![expected.clone(), Bytes::new()],
        ] {
            let memory = Arc::new(ProxyMemoryBudget::new(256 * 1024));
            let held = memory.try_reserve_ingress_bytes(192 * 1024).unwrap();
            let source = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                BodyCarrier::capture(
                    stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>)),
                    CarrierCapture::new(memory.clone(), None, key())
                        .with_request_limit(expected.len()),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(source.length, expected.len() as u64);
            assert_eq!(source.digest, blake3::hash(&expected).to_hex().as_str());
            assert_eq!(memory.snapshot().0, 256 * 1024);
            assert_eq!(memory.snapshot().2, 64 * 1024);
            let mut replay = source.open_stream();
            assert_eq!(replay.next().await.unwrap().unwrap(), expected);
            assert!(replay.next().await.is_none());
            drop(replay);
            drop(source);
            assert_eq!(memory.snapshot().0, 192 * 1024);
            assert_eq!(memory.snapshot().2, 0);
            drop(held);
            assert_eq!(memory.snapshot().0, 0);
        }

        let memory = Arc::new(ProxyMemoryBudget::new(512 * 1024));
        let (eof, trailer) = tokio::sync::oneshot::channel::<()>();
        let input =
            stream::iter([Ok::<_, std::io::Error>(expected)]).chain(stream::once(async move {
                trailer.await.unwrap();
                Ok(Bytes::new())
            }));
        let capture = BodyCarrier::capture(input, CarrierCapture::new(memory.clone(), None, key()));
        futures_util::pin_mut!(capture);
        assert!(futures_util::poll!(&mut capture).is_pending());
        assert_eq!(memory.snapshot().0, 64 * 1024);
        eof.send(()).unwrap();
        let source = capture.await.unwrap();
        drop(source);
        assert_eq!(memory.snapshot().0, 0);

        let input = stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"partial"))])
            .chain(stream::pending());
        let mut capture = Box::pin(BodyCarrier::capture(
            input,
            CarrierCapture::new(memory.clone(), None, key()),
        ));
        assert!(futures_util::poll!(&mut capture).is_pending());
        drop(capture);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(memory.snapshot().2, 0);

        let expected = Bytes::from(vec![b'y'; 64 * 1024 + 300]);
        let source = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(expected.clone())]),
            CarrierCapture::new(memory.clone(), None, key()).with_request_limit(expected.len()),
        )
        .await
        .unwrap();
        assert_eq!(source.digest, blake3::hash(&expected).to_hex().as_str());
        let mut replay = source.open_stream();
        let mut actual = Vec::new();
        while let Some(bytes) = replay.next().await {
            actual.extend_from_slice(&bytes.unwrap());
        }
        assert_eq!(actual, expected);
        drop(replay);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(memory.snapshot().2, 0);
    }

    #[tokio::test]
    async fn paid_response_returns_ingress_credit_before_a_multipart_part_or_eof() {
        use crate::api::proxy::persistence::{Persistence, WorkspaceRole};
        let persistence = Arc::new(Persistence::default());
        let memory = persistence.stream_memory.reservation().shared_budget();
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let staging = archive
            .new_response_staging_key(uuid::Uuid::now_v7(), None)
            .unwrap();
        let _first = persistence
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let _second = persistence
            .multipart_workspace(WorkspaceRole::RequestRaw)
            .await
            .unwrap();
        let mut expected = Vec::new();
        let chunks = (0..5u8)
            .map(|tag| {
                let bytes = Bytes::from(vec![tag; 417_792]);
                expected.extend_from_slice(&bytes);
                let credit = memory.try_reserve_ingress_bytes(bytes.len() + 256).unwrap();
                Ok::<_, std::io::Error>((bytes, Some(credit)))
            })
            .collect::<Vec<_>>();
        assert!(expected.len() < crate::archive::ARCHIVE_MULTIPART_PART_BYTES);
        let (eof, wait) = tokio::sync::oneshot::channel::<()>();
        let input = stream::iter(chunks).chain(stream::once(async move {
            wait.await.unwrap();
            Ok((Bytes::new(), None))
        }));
        let capture = tokio::spawn(BodyCarrier::capture_owned(
            input,
            CarrierCapture::new(memory.clone(), Some(archive), staging)
                .with_upload_workspace(persistence.clone())
                .with_background_spill(persistence.clone())
                .with_response_spill_groups(),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while memory.snapshot().0 != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the first paid group must release credit while input is still open");
        assert!(!capture.is_finished());
        eof.send(()).unwrap();
        let source = capture.await.unwrap().unwrap();
        assert_eq!(source.object_segments_for_test().len(), 1);
        let mut replay = source.open_stream();
        let mut actual = Vec::new();
        while let Some(chunk) = replay.next().await {
            actual.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(actual, expected);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn response_defers_pressure_spill_only_while_direct_put_is_possible() {
        use crate::api::proxy::persistence::Persistence;
        use crate::response_archive_spool::CAPTURE_COALESCE_BYTES;
        for tail in [18548, CAPTURE_COALESCE_BYTES] {
            let persistence = Arc::new(Persistence::default());
            let memory = persistence.stream_memory.reservation().shared_budget();
            let mut held = memory.try_reserve_carrier_retained(memory.snapshot().3);
            assert!(held.is_some());
            let archive = ArchiveStore::single_put_memory_transport_for_test();
            let staging = archive
                .new_response_staging_key(uuid::Uuid::now_v7(), None)
                .unwrap();
            let input = stream::iter([4096, tail]).map(|len| {
                // The second frame can acquire retained credit. The first could not.
                if len == tail {
                    drop(held.take());
                }
                let credit = memory.try_reserve_ingress_bytes(len + 256).unwrap();
                Ok::<_, std::io::Error>((Bytes::from(vec![1; len]), Some(credit)))
            });
            let source = BodyCarrier::capture_owned(
                input,
                CarrierCapture::new(memory.clone(), Some(archive), staging)
                    .with_upload_workspace(persistence.clone())
                    .with_background_spill(persistence.clone())
                    .with_response_spill_groups(),
            )
            .await
            .unwrap();
            if tail == CAPTURE_COALESCE_BYTES {
                persistence.drain_for_test().await;
                assert_eq!(memory.snapshot().0, 0);
                assert_eq!(source.len(), (4096 + tail) as u64);
            } else {
                assert_eq!(persistence.pending_archives_for_test(), 0);
                let frames = source.resident_segments(CAPTURE_COALESCE_BYTES).unwrap();
                assert_eq!(frames.iter().map(Bytes::len).sum::<usize>(), 22644);
            }
            drop(source);
            assert_eq!(memory.snapshot().0, 0);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_response_groups_replay_three_large_wire_bodies() {
        use crate::api::proxy::persistence::Persistence;
        const TOTAL: usize = 26_435_241;
        const FRAME: usize = 417_792;
        const SMALL: usize = 4_524;
        const PAIR: usize = SMALL + FRAME;
        let persistence = Arc::new(Persistence::default());
        let memory = persistence.stream_memory.reservation().shared_budget();
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let capture = |base: u8| {
            let staging = archive
                .new_response_staging_key(uuid::Uuid::now_v7(), None)
                .unwrap();
            let config = CarrierCapture::new(memory.clone(), Some(archive.clone()), staging)
                .with_upload_workspace(persistence.clone())
                .with_background_spill(persistence.clone())
                .with_response_spill_groups();
            let memory = memory.clone();
            async move {
                let frames = stream::unfold(0usize, move |offset| {
                    let memory = memory.clone();
                    async move {
                        if offset == TOTAL {
                            return None;
                        }
                        tokio::task::yield_now().await;
                        let len = if offset.is_multiple_of(PAIR) {
                            SMALL
                        } else {
                            FRAME
                        }
                        .min(TOTAL - offset);
                        let credit = memory.try_reserve_ingress_bytes(len + 256).unwrap();
                        let frame = Bytes::from(vec![base + (offset / PAIR) as u8; len]);
                        Some((Ok::<_, std::io::Error>((frame, Some(credit))), offset + len))
                    }
                });
                BodyCarrier::capture_owned(frames, config).await.unwrap()
            }
        };
        // Interleave all three input streams, but deliberately do not yield
        // the current-thread executor to any PUT until all inputs reach EOF.
        let captures = async { tokio::join!(capture(0), capture(64), capture(128)) };
        tokio::pin!(captures);
        let mut completed = None;
        for _ in 0..=2 * TOTAL.div_ceil(PAIR) {
            if let std::task::Poll::Ready(result) = futures_util::poll!(&mut captures) {
                completed = Some(result);
                break;
            }
        }
        let (a, b, c) = completed.expect("capture must not wait for PUT or more source credit");
        assert_eq!(persistence.pending_archives_for_test(), 3);
        assert!(memory.snapshot().0 < memory.snapshot().3);
        for source in [&a, &b, &c] {
            assert!(source.object_segments_for_test().is_empty());
            assert!(
                source
                    .segments
                    .iter()
                    .any(|slot| matches!(&*slot.lock().unwrap(), Segment::Packed(_)))
            );
        }
        persistence.drain_for_test().await;
        assert!(memory.snapshot().0 < 3 * 5 * (FRAME + 256));
        for (base, source) in [(0u8, a), (64, b), (128, c)] {
            let mut cross = [0; 4];
            source
                .read_into((6 * PAIR - 2) as u64, &mut cross)
                .await
                .unwrap();
            assert_eq!(cross, [base + 5, base + 5, base + 6, base + 6]);
            let mut reader = source.open_stream();
            let mut offset = 0;
            let mut digest = blake3::Hasher::new();
            while let Some(chunk) = reader.next().await {
                let chunk = chunk.unwrap();
                digest.update(&chunk);
                assert!(
                    chunk
                        .iter()
                        .enumerate()
                        .all(|(i, byte)| *byte == base + ((offset + i) / PAIR) as u8)
                );
                offset += chunk.len();
            }
            assert_eq!(offset, TOTAL);
            assert_eq!(source.digest(), digest.finalize().to_hex().as_str());
        }
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn early_ack_groups_raw_fragments_across_retained_blocks_without_reordering() {
        use crate::api::proxy::persistence::Persistence;
        const FRAME: usize = 417_792;
        let persistence = Arc::new(Persistence::default());
        let memory = persistence.stream_memory.reservation().shared_budget();
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let staging = archive
            .new_response_staging_key(uuid::Uuid::now_v7(), None)
            .unwrap();
        let mut random = blake3::Hasher::new().finalize_xof();
        let mut expected = blake3::Hasher::new();
        let mut frames = Vec::new();
        for i in 0..10u8 {
            if i >= 5 {
                for bytes in [Bytes::from(vec![i; 4524]), Bytes::from(vec![i; FRAME])] {
                    expected.update(&bytes);
                    let credit = memory.try_reserve_ingress_bytes(bytes.len() + 256).unwrap();
                    frames.push(Ok::<_, std::io::Error>((bytes, Some(credit))));
                }
            }
            let mut bytes = vec![0; FRAME];
            random.fill(&mut bytes);
            expected.update(&bytes);
            frames.push(Ok((
                Bytes::from(bytes),
                Some(memory.try_reserve_ingress_bytes(FRAME + 256).unwrap()),
            )));
        }
        let input = stream::iter(frames).chain(stream::once(async {
            while memory.snapshot().0 >= FRAME {
                tokio::task::yield_now().await;
            }
            Ok((Bytes::new(), None))
        }));
        let source = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            BodyCarrier::capture_owned(
                input,
                CarrierCapture::new(memory.clone(), Some(archive), staging)
                    .with_upload_workspace(persistence.clone())
                    .with_background_spill(persistence.clone())
                    .with_response_spill_groups(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        persistence.drain_for_test().await;
        assert_eq!(source.object_segments_for_test().len(), 2);
        let mut stream = source.open_stream();
        let mut actual = blake3::Hasher::new();
        while let Some(frame) = stream.next().await {
            actual.update(&frame.unwrap());
        }
        assert_eq!(actual.finalize(), expected.finalize());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incompressible_response_groups_keep_original_credit_until_put() {
        use crate::api::proxy::persistence::Persistence;
        const FRAME: usize = 417_792;
        let persistence = Arc::new(Persistence::default());
        let memory = persistence.stream_memory.reservation().shared_budget();
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let mut readers = Vec::new();
        for tag in 0..3u8 {
            let staging = archive
                .new_response_staging_key(uuid::Uuid::now_v7(), None)
                .unwrap();
            let mut expected = blake3::Hasher::new();
            let mut random = blake3::Hasher::new().update(&[tag]).finalize_xof();
            let frames = (0..10).map(|_| {
                let mut raw = vec![0; FRAME];
                random.fill(&mut raw);
                expected.update(&raw);
                Ok::<_, std::io::Error>((
                    Bytes::from(raw),
                    Some(memory.try_reserve_ingress_bytes(FRAME + 256).unwrap()),
                ))
            });
            let source = BodyCarrier::capture_owned(
                stream::iter(frames),
                CarrierCapture::new(memory.clone(), Some(archive.clone()), staging)
                    .with_upload_workspace(persistence.clone())
                    .with_background_spill(persistence.clone())
                    .with_response_spill_groups(),
            )
            .await
            .unwrap();
            assert!(
                source
                    .segments
                    .iter()
                    .all(|slot| matches!(&*slot.lock().unwrap(), Segment::Ram(_)))
            );
            readers.push((source, expected.finalize()));
        }
        assert_eq!(memory.snapshot().0, 30 * (FRAME + 256));
        persistence.drain_for_test().await;
        // Pressure may have dispatched a short first group on the third
        // stream, leaving a paid tail smaller than the dispatch target.
        assert!(memory.snapshot().0 < 5 * (FRAME + 256));
        for (source, digest) in readers {
            let mut stream = source.open_stream();
            let mut actual = blake3::Hasher::new();
            while let Some(frame) = stream.next().await {
                actual.update(&frame.unwrap());
            }
            assert_eq!(actual.finalize(), digest);
        }
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_response_groups_release_late_ack_credit_during_replay() {
        use crate::api::proxy::persistence::Persistence;
        const FRAME: usize = 417_792;
        let persistence = Arc::new(Persistence::default());
        let memory = persistence.stream_memory.reservation().shared_budget();
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let mut readers = Vec::new();
        // All input is ready. On this runtime none of the three spawned PUTs
        // can run before we expose the sources and consume their first frames.
        for stream_id in 0..3u8 {
            let staging = archive
                .new_response_staging_key(uuid::Uuid::now_v7(), None)
                .unwrap();
            let frames = (0..5u8).map(|tag| {
                Ok::<_, std::io::Error>((
                    Bytes::from(vec![stream_id * 5 + tag; FRAME]),
                    Some(memory.try_reserve_ingress_bytes(FRAME + 256).unwrap()),
                ))
            });
            let source = BodyCarrier::capture_owned(
                stream::iter(frames),
                CarrierCapture::new(memory.clone(), Some(archive.clone()), staging)
                    .with_upload_workspace(persistence.clone())
                    .with_background_spill(persistence.clone())
                    .with_response_spill_groups(),
            )
            .await
            .unwrap();
            let mut reader = source.open_stream();
            let first = reader.next().await.unwrap().unwrap();
            assert_eq!(first.len(), FRAME);
            readers.push((stream_id * 5, source, reader, first));
        }
        assert_eq!(memory.snapshot().0, 15 * (FRAME + 256));
        persistence.drain_for_test().await;
        assert_eq!(memory.snapshot().0, 3 * (FRAME + 256));
        for (base, source, mut reader, first) in readers {
            assert_eq!(source.object_segments_for_test().len(), 1);
            assert!(first.iter().all(|byte| *byte == base));
            drop(first);
            let mut boundary = [0; 4];
            source
                .read_into((2 * FRAME - 2) as u64, &mut boundary)
                .await
                .unwrap();
            assert_eq!(boundary, [base + 1, base + 1, base + 2, base + 2]);
            let mut offset = FRAME;
            while let Some(chunk) = reader.next().await {
                let chunk = chunk.unwrap();
                assert!(
                    chunk
                        .iter()
                        .enumerate()
                        .all(|(i, byte)| *byte == base + ((offset + i) / FRAME) as u8)
                );
                offset += chunk.len();
            }
            assert_eq!(offset, 5 * FRAME);
        }
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(memory.snapshot().2, 0);
    }

    #[tokio::test]
    async fn response_groups_return_credit_out_of_order_without_reordering_replay() {
        const PART: usize = crate::archive::ARCHIVE_MULTIPART_PART_BYTES;
        let memory = Arc::new(ProxyMemoryBudget::new((12 * PART) as u64));
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let chunks = (0..4u8).map(|tag| {
            Ok::<_, std::io::Error>((
                Bytes::from(vec![tag; PART / 2]),
                Some(memory.try_reserve_ingress_bytes(PART / 2 + 256).unwrap()),
            ))
        });
        let mut source = BodyCarrier::capture_owned(
            stream::iter(chunks),
            CarrierCapture::new(memory.clone(), Some(archive), key()),
        )
        .await
        .unwrap();
        let mut groups = spill::ResponseGroups::default();
        groups.queued_bytes = PART * 2;
        let first = groups.prepare(&source).unwrap().unwrap();
        let second = groups.prepare(&source).unwrap().unwrap();
        assert_eq!(groups.queued_bytes, 0);
        assert!(groups.prepare(&source).unwrap().is_none());
        let before = memory.snapshot().0;
        assert_eq!(second.execute().await.unwrap().bytes, PART);
        assert!(memory.snapshot().0 <= before - PART);
        assert!(source.offload.try_lock().is_err());
        assert_eq!(first.execute().await.unwrap().bytes, PART);
        drop(groups);
        assert_eq!(memory.snapshot().0, 0);
        Arc::get_mut(&mut source).unwrap().segments.retain(
            |slot| !matches!(&*slot.lock().unwrap(), Segment::Ram(bytes) if bytes.is_empty()),
        );
        let mut replay = source.open_stream();
        let mut offset = 0;
        while let Some(chunk) = replay.next().await {
            let bytes = chunk.unwrap();
            for byte in bytes {
                assert_eq!(byte, (offset / (PART / 2)) as u8);
                offset += 1;
            }
        }
        assert_eq!(offset, PART * 2);
    }

    #[tokio::test]
    async fn verified_spill_returns_source_credit_before_observer_joins() {
        const CHUNK: usize = 64 * 1024;
        for keep_reader in [false, true] {
            let memory = Arc::new(ProxyMemoryBudget::new((4 * CHUNK) as u64));
            let archive = ArchiveStore::single_put_memory_transport_for_test();
            let persistence = Arc::new(crate::api::proxy::persistence::Persistence::default());
            let credit = memory.try_reserve_ingress_bytes(CHUNK + 256).unwrap();
            let pressure = memory.try_reserve_ingress_bytes(2 * CHUNK).unwrap();
            let expected = vec![b's'; CHUNK];
            let source = BodyCarrier::capture_owned(
                stream::iter([Ok::<_, std::io::Error>((
                    Bytes::copy_from_slice(&expected),
                    Some(credit),
                ))]),
                CarrierCapture::new(memory.clone(), Some(archive), key()),
            )
            .await
            .unwrap();
            let old_reader = keep_reader.then(|| match &*source.segments[0].lock().unwrap() {
                Segment::Ram(bytes) => bytes.clone(),
                Segment::Object(_) | Segment::Packed(_) => panic!("spill has not started"),
            });
            assert!(memory.try_reserve_ingress_bytes(CHUNK + 256).is_none());
            let attempt = source.prepare_offload(None).await.unwrap().unwrap();
            let mut spill = CaptureSpill::start(attempt, &persistence);
            // Do not consume the receipt until after more input would fit.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !spill.writer_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(matches!(
                &*source.segments[0].lock().unwrap(),
                Segment::Object(_)
            ));
            if let Some(reader) = old_reader {
                assert_eq!(reader.as_ref(), expected.as_slice());
                assert!(memory.try_reserve_ingress_bytes(CHUNK + 256).is_none());
                drop(reader);
            }
            let next = memory.try_reserve_ingress_bytes(CHUNK + 256).unwrap();
            assert_eq!(spill.completed().await.unwrap().bytes, CHUNK);
            drop(spill);
            drop(next);
            drop(pressure);

            let mut stream = source.open_stream();
            let received = stream.next().await.unwrap().unwrap();
            assert_eq!(received.as_ref(), expected.as_slice());
            assert!(stream.next().await.is_none());
            drop(received);
            drop(stream);
            drop(source);
            assert_eq!(memory.snapshot().0, 0);
            assert_eq!(persistence.pending_archives_for_test(), 0);
        }
    }

    #[tokio::test]
    async fn published_handoff_preserves_old_readers_and_releases_only_real_ram_owners() {
        let archive = ArchiveStore::single_put_memory_transport_for_test();
        let tenant = uuid::Uuid::now_v7();
        let request = uuid::Uuid::now_v7();
        let memory = Arc::new(ProxyMemoryBudget::new(256 * 1024));
        let expected = Bytes::from(vec![b'x'; 128 * 1024]);
        let source = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(expected.clone())]),
            CarrierCapture::new(memory.clone(), Some(archive.clone()), key()),
        )
        .await
        .unwrap();
        let mut old_reader = source.open_stream();
        let first = old_reader.next().await.unwrap().unwrap();
        let object = archive
            .put_tenant_content(tenant, expected.clone())
            .await
            .unwrap();
        archive
            .publish_raw_capture(tenant, request, "request", &object)
            .await
            .unwrap();
        let mut wrong = object.clone();
        wrong.size_bytes += 1;
        assert!(
            source
                .handoff_verified_publication(archive.clone(), wrong)
                .is_err()
        );
        source
            .handoff_verified_publication(archive.clone(), object.clone())
            .unwrap();
        assert_eq!(
            memory.snapshot().0,
            128 * 1024,
            "old stream still owns the original source"
        );
        let mut old_bytes = first.to_vec();
        while let Some(chunk) = old_reader.next().await {
            old_bytes.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(old_bytes.as_slice(), expected.as_ref());
        drop(old_reader);
        assert_eq!(
            memory.snapshot().0,
            first.len(),
            "only the escaped allocation remains charged"
        );
        drop(first);
        assert_eq!(memory.snapshot().0, 0);
        let mut fresh = source.open_stream();
        let mut replay = Vec::new();
        while let Some(chunk) = fresh.next().await {
            replay.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(replay.as_slice(), expected.as_ref());
        drop(fresh);
        assert_eq!(memory.snapshot().0, 0);
        assert_eq!(
            archive
                .raw_capture_reference(tenant, request, "request")
                .await
                .unwrap()
                .unwrap()
                .blake3_digest,
            object.blake3_digest
        );
    }

    #[tokio::test]
    async fn adopted_normalized_bytes_keep_transferred_credit_until_last_reader() {
        let memory = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let previous = memory.reservation();
        let encoded = br#"{"input":"normalized"}"#.to_vec();
        assert!(previous.try_reserve_json_shape(encoded.capacity(), 8));
        assert!(previous.try_extend_normalized_envelope(encoded.capacity()));
        let source = BodyCarrier::adopt_normalized(
            encoded,
            &previous,
            CarrierCapture::new(memory.clone(), None, key()),
        )
        .unwrap();
        previous.release_unretained_json();
        let mut reader = source.open_stream();
        drop(source);
        let bytes = reader.next().await.unwrap().unwrap();
        drop(reader);
        assert!(memory.snapshot().0 > 0);
        assert_eq!(bytes.as_ref(), br#"{"input":"normalized"}"#);
        drop(bytes);
        drop(previous);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn derived_plan_replay_releases_its_own_ram_before_reading_ancestor() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = full_ram_source(memory.clone()).await;
        source.seal_to_objects().await.unwrap();
        // Ingress retention credit intentionally offloads early when an object
        // backend is present. Build the full-RAM fixture without that backend,
        // then enable object pressure handling, as full_ram_source does.
        let mut capture = CarrierCapture::derived_from(&source, key());
        capture.archive = None;
        let mut plan = BodyCarrier::capture(
            stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(vec![b'p'; 65536])),
                Ok(Bytes::from(vec![b'q'; 65536])),
            ]),
            capture,
        )
        .await
        .unwrap();
        Arc::get_mut(&mut plan).unwrap().archive = source.archive.clone();
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let bytes = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            plan.read_leased_source_chunk(&source, 65530, 12),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(bytes, b"aaaaaabbbbbb"[..]);
        assert!(memory.snapshot().0 <= 128 * 1024);
        drop(bytes);
        drop(plan);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn range_slice_and_stream_keep_real_allocation_after_source_drop() {
        let memory = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let source = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
                b"immutable raw body",
            ))]),
            CarrierCapture::new(memory.clone(), None, key()),
        )
        .await
        .unwrap();
        let bytes = source.read_range(10, 3).await.unwrap();
        assert_eq!(bytes, b"raw"[..]);
        let mut replay = source.open_stream();
        drop(source);
        assert!(memory.snapshot().0 > 0);
        assert_eq!(
            replay.next().await.unwrap().unwrap(),
            b"immutable raw body"[..]
        );
        drop(replay);
        assert!(memory.snapshot().0 > 0); // the returned range is still an owner
        drop(bytes);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn derived_alias_shares_allocation_but_copied_bytes_are_charged() {
        let memory = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let source = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
                b"raw WAV bytes",
            ))]),
            CarrierCapture::new(memory.clone(), None, key()),
        )
        .await
        .unwrap();
        let original_charge = memory.snapshot().0;
        let slice = source.read_range(4, 3).await.unwrap();
        let derived = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(slice)]),
            CarrierCapture::derived_from(&source, key()),
        )
        .await
        .unwrap();
        assert_eq!(memory.snapshot().0, original_charge);
        let copied = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(Bytes::copy_from_slice(b"WAV"))]),
            CarrierCapture::derived_from(&source, key()),
        )
        .await
        .unwrap();
        assert!(memory.snapshot().0 > original_charge);
        drop(copied);
        drop(source);
        assert_eq!(memory.snapshot().0, original_charge);
        assert_eq!(derived.read_range(0, 3).await.unwrap(), b"WAV"[..]);
        drop(derived);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn ram_only_full_source_reads_into_caller_workspace_and_streams() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = BodyCarrier::capture(
            stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(vec![b'a'; 65536])),
                Ok(Bytes::from(vec![b'b'; 65536])),
            ]),
            CarrierCapture::new(memory.clone(), None, key()),
        )
        .await
        .unwrap();
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let mut header = [0; 12];
        source.read_into(65530, &mut header).await.unwrap();
        assert_eq!(&header, b"aaaaaabbbbbb");
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let mut replay = source.open_stream();
        let mut hash = blake3::Hasher::new();
        while let Some(bytes) = replay.next().await {
            hash.update(&bytes.unwrap());
        }
        assert_eq!(hash.finalize().to_hex().as_str(), source.digest());
        drop(replay);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
    }

    async fn full_ram_source(memory: Arc<ProxyMemoryBudget>) -> Arc<BodyCarrier> {
        full_ram_source_with_archive(memory, ArchiveStore::single_put_memory_transport_for_test())
            .await
    }

    async fn full_ram_source_with_archive(
        memory: Arc<ProxyMemoryBudget>,
        archive: ArchiveStore,
    ) -> Arc<BodyCarrier> {
        let mut source = BodyCarrier::capture(
            stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(vec![b'a'; 65536])),
                Ok(Bytes::from(vec![b'b'; 65536])),
            ]),
            CarrierCapture::new(memory, None, key()),
        )
        .await
        .unwrap();
        Arc::get_mut(&mut source).unwrap().archive = Some(archive);
        source
    }

    #[tokio::test]
    async fn sealed_cross_segment_range_releases_its_own_full_budget() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = full_ram_source(memory.clone()).await;
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let bytes = source.read_range(65530, 12).await.unwrap();
        assert_eq!(bytes, b"aaaaaabbbbbb"[..]);
        assert_eq!(source.len(), 128 * 1024);
        drop(bytes);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn offloaded_parent_keeps_live_reader_allocation_provenance() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = full_ram_source_with_archive(
            memory.clone(),
            ArchiveStore::single_put_memory_transport_for_test(),
        )
        .await;
        let reader = source.read_range(0, 65536).await.unwrap();
        assert!(source.offload_one().await.unwrap());
        // The segment is now remote, but this old reader still owns its RAM.
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let derived = BodyCarrier::capture(
            stream::iter([Ok::<_, std::io::Error>(reader.slice(4..12))]),
            CarrierCapture::derived_from(&source, key()),
        )
        .await
        .unwrap();
        assert_eq!(memory.snapshot().0, 128 * 1024);
        assert_eq!(derived.read_range(0, 8).await.unwrap(), b"aaaaaaaa"[..]);
        drop(reader);
        drop(source);
        assert_eq!(memory.snapshot().0, 128 * 1024);
        drop(derived);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn derived_cross_segment_range_releases_both_alias_owners() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = full_ram_source(memory.clone()).await;
        let derived = BodyCarrier::capture(
            source.open_stream(),
            CarrierCapture::derived_from(&source, key()),
        )
        .await
        .unwrap();
        assert_eq!(memory.snapshot().0, 128 * 1024);
        assert_eq!(
            derived.read_range(65530, 12).await.unwrap(),
            b"aaaaaabbbbbb"[..]
        );
        assert_eq!(
            source.read_range(65530, 12).await.unwrap(),
            b"aaaaaabbbbbb"[..]
        );
        drop(derived);
        drop(source);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn object_replay_offloads_other_sealed_ram_before_waiting_for_credit() {
        let memory = Arc::new(ProxyMemoryBudget::new(128 * 1024));
        let source = full_ram_source_with_archive(
            memory.clone(),
            ArchiveStore::single_put_memory_transport_for_test(),
        )
        .await;
        assert!(source.offload_one().await.unwrap());
        let external = memory.try_reserve_ingress_bytes(65536).unwrap();
        assert_eq!(memory.snapshot().0, 128 * 1024);
        let mut replay = source.open_stream();
        let first = replay.next().await.unwrap().unwrap();
        assert_eq!(first, vec![b'a'; 65536]);
        drop(first);
        let second = replay.next().await.unwrap().unwrap();
        assert_eq!(second, vec![b'b'; 65536]);
        drop(second);
        assert!(replay.next().await.is_none());
        drop(replay);
        drop(source);
        drop(external);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[tokio::test]
    async fn pressure_seals_readable_objects_without_local_files_and_replays_ranges() {
        let memory = Arc::new(ProxyMemoryBudget::new(256 * 1024));
        let archive = ArchiveStore::memory_for_test();
        let body = vec![
            Bytes::from(vec![b'a'; 65536]),
            Bytes::from(vec![b'b'; 65536]),
            Bytes::from(vec![b'c'; 65536]),
        ];
        let expected_hash = {
            let mut hash = blake3::Hasher::new();
            for chunk in &body {
                hash.update(chunk);
            }
            hash.finalize().to_hex().to_string()
        };
        let source = BodyCarrier::capture(
            stream::iter(body.into_iter().map(Ok::<_, std::io::Error>)),
            CarrierCapture::new(memory.clone(), Some(archive), key()),
        )
        .await
        .unwrap();
        assert_eq!(source.len(), 3 * 65536);
        assert_eq!(source.digest(), expected_hash);
        assert!(
            source
                .segments
                .iter()
                .any(|segment| matches!(&*segment.lock().unwrap(), Segment::Object(_)))
        );
        assert_eq!(
            source.read_range(65530, 12).await.unwrap(),
            b"aaaaaabbbbbb"[..]
        );
        let mut replay = source.open_stream();
        let mut hash = blake3::Hasher::new();
        let mut size = 0;
        while let Some(chunk) = replay.next().await {
            let chunk = chunk.unwrap();
            size += chunk.len();
            hash.update(&chunk);
        }
        assert_eq!(size, source.len() as usize);
        assert_eq!(hash.finalize().to_hex().as_str(), source.digest());
    }
}

#[cfg(test)]
#[path = "carrier_small_put_tests.rs"]
mod small_put_tests;

#[cfg(test)]
#[path = "carrier_resource_wakeup_tests.rs"]
mod resource_wakeup_tests;
