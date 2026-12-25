use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::task::Poll;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) mod pressure;
use pressure::AllocationPool;

// Charge raw bytes, bounded JSON trees/clones and encrypted batch copies before
// retaining input. This is a process-wide admission budget, not a metric.
pub(crate) const REQUEST_MEMORY_WEIGHT: usize = 3;
pub(crate) const CAPTURE_MEMORY_WEIGHT: usize = 3;
pub(crate) const MAX_BUFFERED_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
#[cfg(test)]
const SSE_STREAMING_MEMORY_WEIGHT: usize = 2;
const UNIT_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(crate) struct JsonMemoryScanner {
    quoted: bool,
    escaped: bool,
    nodes: usize,
}

impl JsonMemoryScanner {
    pub(crate) fn observe(&mut self, body: &[u8]) -> usize {
        for byte in body {
            if self.quoted {
                if self.escaped {
                    self.escaped = false;
                } else if *byte == b'\\' {
                    self.escaped = true;
                } else if *byte == b'"' {
                    self.quoted = false;
                }
            } else if *byte == b'"' {
                self.quoted = true;
                self.nodes = self.nodes.saturating_add(1);
            } else if matches!(*byte, b'[' | b'{' | b',' | b':') {
                self.nodes = self.nodes.saturating_add(1);
            }
        }
        self.nodes.saturating_add(1)
    }
}

pub(crate) struct ProxyMemoryBudget {
    capacity: usize,
    unit_bytes: usize,
    permits: Arc<AllocationPool>,
    retained_requests: Arc<Semaphore>,
}

impl ProxyMemoryBudget {
    pub(crate) fn supports(bytes: u64) -> bool {
        usize::try_from(bytes).is_ok_and(|bytes| {
            let units = bytes / UNIT_BYTES;
            units <= u32::MAX as usize && units <= Semaphore::MAX_PERMITS
        })
    }

    pub(crate) fn new(bytes: u64) -> Self {
        assert!(
            Self::supports(bytes),
            "memory budget exceeds counter representation"
        );
        Self::with_unit(bytes, UNIT_BYTES)
    }

    pub(crate) const ARCHIVE_SOURCE_QUANTUM: usize = 256;

    /// A transport page is not a minimum allocation. Small request bodies,
    /// JSON trees and replay tails share the same fine-grained accounting.
    pub(crate) fn gateway(bytes: u64) -> Self {
        assert!(Self::supports(bytes));
        let max_units = Semaphore::MAX_PERMITS.min(u32::MAX as usize);
        let unit = (bytes as usize / max_units.saturating_add(1) + 1)
            .next_power_of_two()
            .max(Self::ARCHIVE_SOURCE_QUANTUM);
        Self::with_unit(bytes, unit)
    }

    /// Archive ingress includes many small wire fragments. A 256-byte quantum
    /// bounds metadata without charging each fragment as a 64-KiB allocation.
    pub(crate) fn new_archive_source(bytes: u64) -> Self {
        Self::with_unit(bytes, Self::ARCHIVE_SOURCE_QUANTUM)
    }

    fn with_unit(bytes: u64, unit_bytes: usize) -> Self {
        let capacity = usize::try_from(bytes).expect("memory budget representation");
        let units = capacity / unit_bytes;
        assert!(units <= u32::MAX as usize && units <= Semaphore::MAX_PERMITS);
        Self {
            capacity,
            unit_bytes,
            permits: Arc::new(AllocationPool::new(units)),
            retained_requests: Arc::new(Semaphore::new(capacity / 4 / unit_bytes)),
        }
    }

    pub(super) fn register_snapshot(
        &self,
        owner: &Arc<dyn pressure::Revocable>,
    ) -> Option<pressure::Registration> {
        self.permits.register(owner)
    }

    pub(super) fn idle_snapshot_epoch(&self) -> Option<u64> {
        self.permits.idle_epoch()
    }

    pub(super) fn register_snapshot_at_epoch(
        &self,
        owner: &Arc<dyn pressure::Revocable>,
        epoch: u64,
    ) -> Option<pressure::Registration> {
        self.permits.register_if_epoch(owner, Some(epoch))
    }

    pub(super) fn snapshot_epoch_live(&self, registration: &pressure::Registration) -> bool {
        self.permits.unpressured(registration.epoch)
    }

    pub(crate) fn reservation(&self) -> Arc<ProxyMemoryReservation> {
        self.reservation_with_kind(false)
    }

    pub(crate) fn speculative_reservation(&self) -> Arc<ProxyMemoryReservation> {
        self.reservation_with_kind(true)
    }

    fn reservation_with_kind(&self, speculative: bool) -> Arc<ProxyMemoryReservation> {
        Arc::new(ProxyMemoryReservation {
            speculative,
            permits: self.permits.clone(),
            capacity: self.capacity,
            unit_bytes: self.unit_bytes,
            held: Mutex::new((0, None)),
            response_reserved: AtomicBool::new(false),
            response_bytes: AtomicUsize::new(0),
            retained_requests: self.retained_requests.clone(),
            retained: Mutex::new(None),
            json_body_ceiling: AtomicUsize::new(0),
            json_node_ceiling: AtomicUsize::new(0),
            json_reserved_bytes: AtomicUsize::new(0),
            admission_live: AtomicBool::new(true),
            route_workspace_borrowed: AtomicBool::new(false),
        })
    }

    /// Wait for a fixed streaming envelope without retaining another body
    /// buffer. Cancellation releases the pending semaphore acquisition.
    pub(crate) async fn temporary_wait(
        &self,
        bytes: usize,
        weight: usize,
    ) -> Option<Arc<ProxyMemoryReservation>> {
        let weighted = bytes.checked_mul(weight)?;
        let units = u32::try_from(weighted.div_ceil(self.unit_bytes)).ok()?;
        if units as usize > self.capacity / self.unit_bytes {
            return None;
        }
        let permit = self.permits.clone().acquire_many_owned(units).await.ok()?;
        let reservation = self.reservation();
        *reservation.held.lock().ok()? = (weighted, Some(permit));
        Some(reservation)
    }

    #[cfg(test)]
    pub(crate) fn required_waiters_for_test(&self) -> usize {
        self.permits.required_waiters_for_test()
    }

    pub(crate) fn snapshot(&self) -> (usize, usize, usize, usize) {
        let lifecycle_limit = self.capacity / self.unit_bytes * self.unit_bytes;
        let retained_limit = self.capacity / 4 / self.unit_bytes * self.unit_bytes;
        (
            lifecycle_limit.saturating_sub(self.permits.available_permits() * self.unit_bytes),
            lifecycle_limit,
            retained_limit
                .saturating_sub(self.retained_requests.available_permits() * self.unit_bytes),
            retained_limit,
        )
    }

    pub(crate) fn temporary(
        &self,
        bytes: usize,
    ) -> Result<Arc<ProxyMemoryReservation>, crate::error::AppError> {
        let reservation = self.reservation();
        if !reservation.try_grow(bytes, 1) {
            return Err(crate::error::AppError::capacity(
                "proxy_memory_temporary",
                crate::error::ErrorFacts::new().bytes(bytes as u64),
            ));
        }
        Ok(reservation)
    }
    pub(crate) fn try_reserve_carrier_retained(
        &self,
        bytes: usize,
    ) -> Option<OwnedSemaphorePermit> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes)).ok()?;
        self.retained_requests
            .clone()
            .try_acquire_many_owned(units)
            .ok()
    }

    pub(super) fn trim_carrier_page(&self, lease: &mut OwnedSemaphorePermit, capacity: usize) {
        let needed = capacity.div_ceil(self.unit_bytes);
        if lease.num_permits() > needed {
            drop(lease.split(lease.num_permits() - needed));
        }
    }

    pub(crate) fn try_reserve_carrier_ingress(
        &self,
        bytes: usize,
    ) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes)).ok()?;
        let retained = self
            .retained_requests
            .clone()
            .try_acquire_many_owned(units)
            .ok()?;
        let allocation = match self.permits.try_speculative(units) {
            Ok(allocation) => allocation,
            Err(tokio::sync::TryAcquireError::NoPermits) if units > 0 => {
                drop(retained);
                let _pressure = self.permits.pressure();
                return None;
            }
            Err(_) => return None,
        };
        Some((allocation, retained))
    }

    /// Acquire the existing retained and allocation credits without holding
    /// either class while awaiting the other. The quarter-window is unchanged.
    pub(crate) async fn reserve_carrier_ingress(
        &self,
        bytes: usize,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), crate::error::AppError> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes))
            .map_err(|_| crate::error::AppError::internal("carrier_allocation_overflow"))?;
        if units as usize > self.capacity / 4 / self.unit_bytes {
            return Err(crate::error::AppError::storage(
                "carrier_retained_window_exceeded",
            ));
        }
        loop {
            let retained = self
                .retained_requests
                .clone()
                .acquire_many_owned(units)
                .await
                .map_err(|_| crate::error::AppError::internal("carrier_budget_closed"))?;
            if let Ok(allocation) = self.permits.try_speculative(units) {
                return Ok((allocation, retained));
            }
            drop(retained);
            // Wake on allocation availability, release that wakeup, then
            // compose both credits again. No partial reservation crosses await.
            drop(self.reserve_carrier_bytes(bytes).await?);
        }
    }

    pub(crate) async fn reserve_carrier_bytes(
        &self,
        bytes: usize,
    ) -> Result<OwnedSemaphorePermit, crate::error::AppError> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes))
            .map_err(|_| crate::error::AppError::internal("carrier_allocation_overflow"))?;
        self.permits
            .clone()
            .acquire_many_owned(units)
            .await
            .map_err(|_| crate::error::AppError::internal("carrier_budget_closed"))
    }

    pub(crate) fn try_reserve_ingress_bytes(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes)).ok()?;
        self.permits.clone().try_acquire_many_owned(units).ok()
    }
}

pub(crate) struct ProxyMemoryReservation {
    speculative: bool,
    capacity: usize,
    unit_bytes: usize,
    permits: Arc<AllocationPool>,
    held: Mutex<(usize, Option<OwnedSemaphorePermit>)>,
    response_reserved: AtomicBool,
    response_bytes: AtomicUsize,
    retained_requests: Arc<Semaphore>,
    retained: Mutex<Option<OwnedSemaphorePermit>>,
    json_body_ceiling: AtomicUsize,
    json_node_ceiling: AtomicUsize,
    json_reserved_bytes: AtomicUsize,
    admission_live: AtomicBool,
    route_workspace_borrowed: AtomicBool,
}

impl Drop for ProxyMemoryReservation {
    fn drop(&mut self) {
        let held = self
            .held
            .get_mut()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(permit) = held.1.take()
            && permit.num_permits() != 0
        {
            drop(permit);
            self.permits.source_json_released.notify_one();
        }
    }
}

/// Exclusive use of the prepaid third request copy. This borrows an existing
/// charge; it never creates or releases a second reservation for the same bytes.
pub(crate) struct RequestRouteWorkspace {
    reservation: Arc<ProxyMemoryReservation>,
}

impl RequestRouteWorkspace {
    pub(crate) fn covers(&self, bytes: usize) -> bool {
        bytes <= self.reservation.json_body_ceiling.load(Ordering::Acquire)
            && self.reservation.request_json_reserved_bytes() > 0
    }
}

impl Drop for RequestRouteWorkspace {
    fn drop(&mut self) {
        self.reservation
            .route_workspace_borrowed
            .store(false, Ordering::Release);
    }
}

pub(crate) struct ConversationDecodePermit {
    _permit: OwnedSemaphorePermit,
    unit_bytes: usize,
}

impl ConversationDecodePermit {
    pub(crate) fn covers(&self, bytes: usize) -> bool {
        bytes.div_ceil(self.unit_bytes) <= self._permit.num_permits()
    }
}

#[derive(Debug)]
pub(crate) struct BufferedResponsePermit(OwnedSemaphorePermit);

pub(crate) struct ArchiveOutputMemory {
    reservation: Arc<ProxyMemoryReservation>,
    bytes: usize,
}

impl ArchiveOutputMemory {
    pub(crate) fn capacity(&self) -> usize {
        self.bytes
    }
}

pub(crate) struct SseStreamingMemory {
    reservation: Arc<ProxyMemoryReservation>,
    bytes: usize,
}

impl Drop for ArchiveOutputMemory {
    fn drop(&mut self) {
        self.reservation.release(self.bytes, 1);
    }
}

/// Shared allocation context for framing, sanitizing and capturing one stream.
/// During a processing turn, released intermediates remain charged until all
/// consumers finish; the owner then reconciles retained allocation capacity.
pub(crate) struct SseAllocationBudget {
    memory: Mutex<SseStreamingMemory>,
}

struct ChargedStreamBytes {
    bytes: axum::body::Bytes,
    _memory: ArchiveOutputMemory,
}
impl AsRef<[u8]> for ChargedStreamBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl SseAllocationBudget {
    pub(crate) fn new(memory: SseStreamingMemory) -> Self {
        Self {
            memory: Mutex::new(memory),
        }
    }

    pub(crate) fn retain_output(&self, bytes: axum::body::Bytes) -> Option<axum::body::Bytes> {
        if bytes.is_empty() {
            return Some(bytes);
        }
        let memory = self.memory.lock().ok()?;
        let permit = memory.reservation.try_reserve_archive_output(bytes.len())?;
        // Give the queue an exact-sized backing allocation. The source may
        // be a slice of a larger Vec; its framing charge remains live until
        // processing ends, while this independent owner follows all clones.
        let bytes = axum::body::Bytes::copy_from_slice(&bytes);
        Some(axum::body::Bytes::from_owner(ChargedStreamBytes {
            bytes,
            _memory: permit,
        }))
    }

    /// Move an already charged backing allocation into the output owner.
    /// The request reservation total stays unchanged until the last Bytes
    /// clone drops; subsequent framing reconciliation excludes this backing.
    pub(crate) fn transfer_output(&self, bytes: Vec<u8>) -> Option<axum::body::Bytes> {
        let capacity = bytes.capacity();
        if bytes.is_empty() {
            return Some(axum::body::Bytes::new());
        }
        let mut memory = self.memory.lock().ok()?;
        memory.bytes = memory.bytes.checked_sub(capacity)?;
        Some(axum::body::Bytes::from_owner(ChargedStreamBytes {
            bytes: axum::body::Bytes::from(bytes),
            _memory: ArchiveOutputMemory {
                reservation: memory.reservation.clone(),
                bytes: capacity,
            },
        }))
    }

    pub(crate) fn reserve_allocation(&self, bytes: usize) -> bool {
        let Ok(mut memory) = self.memory.lock() else {
            return false;
        };
        let Some(total) = memory.bytes.checked_add(bytes) else {
            return false;
        };
        memory.try_resize(total)
    }

    pub(crate) fn reserve_vec<T>(&self, buffer: &mut Vec<T>, additional: usize) -> bool {
        let Some(required) = buffer.len().checked_add(additional) else {
            return false;
        };
        if required <= buffer.capacity() {
            return true;
        }
        let target = required.max(buffer.capacity().saturating_mul(2)).max(8);
        let Some(bytes) = target.checked_mul(std::mem::size_of::<T>()) else {
            return false;
        };
        // Reallocation can temporarily retain the original backing allocation.
        let Ok(mut memory) = self.memory.lock() else {
            return false;
        };
        let previous = memory.bytes;
        let old_backing = buffer.capacity() * std::mem::size_of::<T>();
        let Some(total) = previous.checked_add(bytes) else {
            return false;
        };
        if !memory.try_resize(total) {
            return false;
        }
        if buffer.try_reserve_exact(target - buffer.len()).is_err() {
            memory.try_resize(previous);
            return false;
        }
        // The old backing was live during reallocation, but subsequent
        // growth in this same network chunk only overlaps the new backing.
        memory.try_resize(total - old_backing)
    }

    pub(crate) fn reconcile_retained(&self, bytes: usize) -> bool {
        let Ok(mut memory) = self.memory.lock() else {
            return false;
        };
        memory.try_resize(bytes)
    }
}

impl SseStreamingMemory {
    /// Track allocated buffers owned by this stream, including transient peaks.
    /// Callers retain the charge until the corresponding allocations are freed.
    pub(crate) fn try_resize(&mut self, bytes: usize) -> bool {
        if bytes > self.bytes {
            if !self.reservation.try_grow(bytes - self.bytes, 1) {
                return false;
            }
        } else {
            self.reservation.release(self.bytes - bytes, 1);
        }
        self.bytes = bytes;
        true
    }
}

impl Drop for SseStreamingMemory {
    fn drop(&mut self) {
        self.reservation.release(self.bytes, 1);
        if self
            .reservation
            .permits
            .streaming
            .fetch_sub(1, Ordering::Release)
            == 1
        {
            self.reservation.permits.source_json_released.notify_one();
        }
    }
}

impl ProxyMemoryReservation {
    /// A handle to the same admission pool, not a second budget or reservation.
    pub(crate) fn shared_budget(&self) -> Arc<ProxyMemoryBudget> {
        Arc::new(ProxyMemoryBudget {
            capacity: self.capacity,
            unit_bytes: self.unit_bytes,
            permits: self.permits.clone(),
            retained_requests: self.retained_requests.clone(),
        })
    }

    // Existing request-source ingress uses the same global allocation permits.
    pub(crate) fn try_reserve_ingress_bytes(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let units = u32::try_from(bytes.div_ceil(self.unit_bytes)).ok()?;
        self.permits.clone().try_acquire_many_owned(units).ok()
    }

    pub(crate) fn covers_json_shape(&self, bytes: usize, nodes: usize) -> bool {
        self.request_json_reserved_bytes() > 0
            && bytes <= self.json_body_ceiling.load(Ordering::Acquire)
            && nodes <= self.json_node_ceiling.load(Ordering::Acquire)
    }
    pub(crate) fn borrow_route_workspace(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Option<RequestRouteWorkspace> {
        if self.request_json_reserved_bytes() == 0
            || bytes > self.json_body_ceiling.load(Ordering::Acquire)
            || self
                .route_workspace_borrowed
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return None;
        }
        Some(RequestRouteWorkspace {
            reservation: self.clone(),
        })
    }

    /// Mark the stream before returning its request JSON credit. Actual bytes
    /// are still acquired only as the parser grows.
    pub(crate) fn start_sse_streaming(self: &Arc<Self>) -> SseStreamingMemory {
        self.permits.streaming.fetch_add(1, Ordering::Release);
        SseStreamingMemory {
            reservation: self.clone(),
            bytes: 0,
        }
    }

    /// Reserve one request-local envelope for the two independently retained
    /// SSE maxima: framing/sanitizer state and terminal delivery state. This turns the
    /// configured per-stream byte ceiling into process-wide concurrency
    /// admission instead of allowing every active stream to allocate its
    /// maximum independently of the global proxy memory budget.
    #[cfg(test)]
    pub(crate) fn try_reserve_sse_streaming(
        self: &Arc<Self>,
        framed_bytes: usize,
    ) -> Option<SseStreamingMemory> {
        let bytes = framed_bytes.checked_mul(SSE_STREAMING_MEMORY_WEIGHT)?;
        let mut memory = self.start_sse_streaming();
        memory.try_resize(bytes).then_some(memory)
    }

    pub(crate) fn try_reserve_archive_output(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Option<ArchiveOutputMemory> {
        let bytes = bytes.max(256);
        self.try_grow(bytes, 1).then(|| ArchiveOutputMemory {
            reservation: self.clone(),
            bytes,
        })
    }

    pub(crate) fn try_reserve_archive_json_transform(
        self: &Arc<Self>,
        body: &[u8],
    ) -> Option<ArchiveOutputMemory> {
        let nodes = JsonMemoryScanner::default().observe(body);
        // SSE retention simultaneously owns bounded framing bytes/lines,
        // joined data, a parsed Value, serialized retained data, and the
        // reconstructed event. Charge all six byte-sized copies plus tree
        // nodes before parsing; the producer queue acquires its own permit
        // when the final Bytes is handed off.
        let bytes = body
            .len()
            .checked_mul(6)?
            .checked_add(nodes.checked_mul(256)?)?;
        self.try_reserve_archive_output(bytes)
    }

    /// Memory is only an accelerator. Try once and return `None` when the
    /// permits are not available right now. Callers must spill or fail; they
    /// must not queue.
    fn acquire(semaphore: &Arc<AllocationPool>, units: u32) -> Option<OwnedSemaphorePermit> {
        semaphore.try_speculative(units).ok()
    }

    pub(crate) fn has_buffered_response(&self) -> bool {
        self.response_reserved.load(Ordering::Acquire)
    }

    pub(crate) fn buffered_response_reserved_bytes(&self) -> usize {
        self.response_bytes.load(Ordering::Acquire)
    }

    pub(crate) fn finalize_request(&self, _deadline: tokio::time::Instant) -> bool {
        let units = {
            let Ok(held) = self.held.lock() else {
                return false;
            };
            let Ok(units) = u32::try_from(held.0.div_ceil(self.unit_bytes)) else {
                return false;
            };
            units
        };
        let Ok(permit) = self.retained_requests.clone().try_acquire_many_owned(units) else {
            return false;
        };
        let Ok(mut retained) = self.retained.lock() else {
            return false;
        };
        *retained = Some(permit);
        true
    }

    /// An actual SSE response does not allocate a buffered response body. It
    /// remains charged to the process-wide lifecycle budget, but must stop
    /// occupying the retained-request partition reserved for paths that can
    /// still need a maximum buffered response.
    pub(crate) fn release_retained_request_for_stream(&self) {
        if let Ok(mut retained) = self.retained.lock() {
            *retained = None;
        }
    }

    /// A requested native stream stays outside the retained partition until
    /// response headers prove that it must buffer after all. Claim its raw
    /// body plus terminal statistics write footprint without queuing. Losers fail
    /// immediately and release their raw bytes so a later try can reserve the
    /// buffered response.
    pub(crate) async fn reserve_unexpected_buffered_request(
        &self,
        decode_bytes: usize,
        decode_weight: usize,
    ) -> bool {
        let units = {
            let Ok(held) = self.held.lock() else {
                return false;
            };
            let Some(bytes) = decode_bytes
                .checked_mul(decode_weight)
                .and_then(|decode_budget| held.0.checked_add(decode_budget))
            else {
                return false;
            };
            let Ok(units) = u32::try_from(bytes.div_ceil(self.unit_bytes)) else {
                return false;
            };
            units
        };
        let mut acquire = Box::pin(self.retained_requests.clone().acquire_many_owned(units));
        let Some(Ok(permit)) = std::future::poll_fn(|context| {
            Poll::Ready(match acquire.as_mut().poll(context) {
                Poll::Ready(result) => Some(result),
                Poll::Pending => None,
            })
        })
        .await
        else {
            return false;
        };
        let Ok(mut retained) = self.retained.lock() else {
            return false;
        };
        if retained.is_some() {
            return true;
        }
        *retained = Some(permit);
        true
    }

    fn acquire_required_attempt(
        &self,
        units: u32,
        miss: &mut bool,
    ) -> Option<OwnedSemaphorePermit> {
        match self.permits.try_speculative(units) {
            Ok(permit) => Some(permit),
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                *miss = units != 0;
                None
            }
            Err(_) => None,
        }
    }

    fn required_try<T>(&self, mut attempt: impl FnMut(&mut bool) -> Option<T>) -> Option<T> {
        let mut missed_global = false;
        if let Some(value) = attempt(&mut missed_global) {
            return Some(value);
        }
        if self.speculative || !missed_global {
            return None;
        }
        let _pressure = self.permits.pressure();
        if !self.admission_live.load(Ordering::Acquire) {
            return None;
        }
        attempt(&mut false)
    }

    pub(crate) fn reserve_buffered_response(
        &self,
        maximum: usize,
        deadline: tokio::time::Instant,
    ) -> bool {
        self.required_try(|miss| {
            self.reserve_buffered_response_once(maximum, deadline, miss)
                .then_some(())
        })
        .is_some()
    }

    pub(crate) fn reserve_buffered_response_with_decode_budget(
        &self,
        maximum: usize,
        decode_bytes: usize,
        decode_weight: usize,
        deadline: tokio::time::Instant,
    ) -> Option<ConversationDecodePermit> {
        self.required_try(|miss| {
            self.reserve_buffered_response_with_decode_budget_once(
                maximum,
                decode_bytes,
                decode_weight,
                deadline,
                miss,
            )
        })
    }

    fn resize_buffered_response(&self, required: usize, shrink: bool) -> bool {
        self.required_try(|miss| {
            self.resize_buffered_response_once(required, shrink, miss)
                .then_some(())
        })
        .is_some()
    }

    pub(crate) fn own_response_bytes(&self, bytes: bytes::Bytes) -> Option<bytes::Bytes> {
        self.required_try(|miss| self.own_response_bytes_once(bytes.clone(), miss))
    }

    pub(crate) fn reserve_buffered_response_once(
        &self,
        maximum: usize,
        _deadline: tokio::time::Instant,
        miss: &mut bool,
    ) -> bool {
        if maximum > MAX_BUFFERED_RESPONSE_BYTES {
            return false;
        }
        let Ok(mut held) = self.held.lock() else {
            return false;
        };
        if !self.admission_live.load(Ordering::Acquire) {
            return false;
        }
        if self.has_buffered_response() {
            return true;
        }
        let bytes = maximum
            .saturating_mul(CAPTURE_MEMORY_WEIGHT)
            .max(self.unit_bytes);
        let units = bytes.div_ceil(self.unit_bytes) as u32;
        let Some(permit) = self.acquire_required_attempt(units, miss) else {
            return false;
        };
        held.0 += units as usize * self.unit_bytes;
        match held.1.as_mut() {
            Some(existing) => existing.merge(permit),
            None => held.1 = Some(permit),
        }
        self.response_reserved.store(true, Ordering::Release);
        self.response_bytes
            .store(units as usize * self.unit_bytes, Ordering::Release);
        true
    }

    /// Admit a buffered response envelope and its terminal conversation
    /// decode budget as one try. A miss returns immediately so the caller can
    /// fail the already-executed response instead of queueing.
    pub(crate) fn reserve_buffered_response_with_decode_budget_once(
        &self,
        maximum: usize,
        decode_bytes: usize,
        decode_weight: usize,
        _deadline: tokio::time::Instant,
        miss: &mut bool,
    ) -> Option<ConversationDecodePermit> {
        let Ok(mut held) = self.held.lock() else {
            return None;
        };
        if !self.admission_live.load(Ordering::Acquire) {
            return None;
        }
        if self.has_buffered_response() || maximum > MAX_BUFFERED_RESPONSE_BYTES {
            return None;
        }
        let response_bytes = maximum
            .saturating_mul(CAPTURE_MEMORY_WEIGHT)
            .max(self.unit_bytes);
        let response_units = u32::try_from(response_bytes.div_ceil(self.unit_bytes)).ok()?;
        let decode_bytes = decode_bytes.checked_mul(decode_weight)?;
        let decode_units = u32::try_from(decode_bytes.div_ceil(self.unit_bytes)).ok()?;
        let total_units = response_units.checked_add(decode_units)?;
        let mut permit = self.acquire_required_attempt(total_units, miss)?;
        let decode_budget = permit.split(decode_units as usize)?;
        held.0 = held
            .0
            .checked_add(response_units as usize * self.unit_bytes)?;
        match held.1.as_mut() {
            Some(existing) => existing.merge(permit),
            None => held.1 = Some(permit),
        }
        self.response_reserved.store(true, Ordering::Release);
        self.response_bytes
            .store(response_units as usize * self.unit_bytes, Ordering::Release);
        Some(ConversationDecodePermit {
            _permit: decode_budget,
            unit_bytes: self.unit_bytes,
        })
    }

    #[cfg(test)]
    pub(crate) fn response_json_fits(&self, bytes: &[u8]) -> bool {
        bounded_json_fits(bytes, self.response_bytes.load(Ordering::Acquire))
    }

    pub(crate) fn grow_buffered_response(&self, capacity: usize) -> bool {
        if capacity > MAX_BUFFERED_RESPONSE_BYTES {
            return false;
        }
        self.resize_buffered_response(capacity * CAPTURE_MEMORY_WEIGHT, false)
    }

    pub(crate) fn shrink_buffered_response_capacity(&self, capacity: usize) {
        if capacity <= MAX_BUFFERED_RESPONSE_BYTES {
            self.resize_buffered_response(capacity * CAPTURE_MEMORY_WEIGHT, true);
        }
    }

    fn buffered_shape_units(
        &self,
        bytes: usize,
        nodes: usize,
        adapter_envelope: usize,
        decode_bytes: usize,
        decode_weight: usize,
    ) -> Option<(u32, u32)> {
        if self.has_buffered_response() {
            return None;
        }
        let required = bytes
            .checked_mul(2)?
            .checked_add(nodes.checked_mul(256)?)?
            .max(bytes.checked_mul(CAPTURE_MEMORY_WEIGHT)?)
            .max(adapter_envelope.checked_mul(CAPTURE_MEMORY_WEIGHT)?)
            .max(self.unit_bytes);
        let response_units = u32::try_from(required.div_ceil(self.unit_bytes)).ok()?;
        let decode_units = u32::try_from(
            decode_bytes
                .checked_mul(decode_weight)?
                .div_ceil(self.unit_bytes),
        )
        .ok()?;
        let units = response_units.checked_add(decode_units)?;
        let held_bytes = self.held.lock().ok()?.0;
        if units as usize
            > (self.capacity / self.unit_bytes).saturating_sub(held_bytes.div_ceil(self.unit_bytes))
        {
            return None;
        }
        Some((response_units, decode_units))
    }

    fn install_buffered_shape(
        &self,
        mut permit: OwnedSemaphorePermit,
        response_units: u32,
        decode_units: u32,
    ) -> Option<ConversationDecodePermit> {
        let decode_budget = permit.split(decode_units as usize)?;
        let mut held = self.held.lock().ok()?;
        if !self.admission_live.load(Ordering::Acquire) {
            return None;
        }
        held.0 = held
            .0
            .checked_add(response_units as usize * self.unit_bytes)?;
        match held.1.as_mut() {
            Some(existing) => existing.merge(permit),
            None => held.1 = Some(permit),
        }
        self.response_bytes
            .store(response_units as usize * self.unit_bytes, Ordering::Release);
        self.response_reserved.store(true, Ordering::Release);
        Some(ConversationDecodePermit {
            _permit: decode_budget,
            unit_bytes: self.unit_bytes,
        })
    }

    pub(crate) fn try_reserve_buffered_shape_with_decode_budget(
        &self,
        bytes: usize,
        nodes: usize,
        adapter_envelope: usize,
        decode_bytes: usize,
        decode_weight: usize,
    ) -> Option<ConversationDecodePermit> {
        let (response_units, decode_units) =
            self.buffered_shape_units(bytes, nodes, adapter_envelope, decode_bytes, decode_weight)?;
        let permit = self
            .permits
            .clone()
            .try_acquire_many_owned(response_units.checked_add(decode_units)?)
            .ok()?;
        self.install_buffered_shape(permit, response_units, decode_units)
    }

    pub(crate) async fn reserve_buffered_shape_with_decode_budget(
        &self,
        bytes: usize,
        nodes: usize,
        adapter_envelope: usize,
        decode_bytes: usize,
        decode_weight: usize,
        deadline: tokio::time::Instant,
    ) -> Option<ConversationDecodePermit> {
        let (response_units, decode_units) =
            self.buffered_shape_units(bytes, nodes, adapter_envelope, decode_bytes, decode_weight)?;
        let permit = tokio::time::timeout_at(
            deadline,
            self.permits
                .clone()
                .acquire_many_owned(response_units.checked_add(decode_units)?),
        )
        .await
        .ok()?
        .ok()?;
        self.install_buffered_shape(permit, response_units, decode_units)
    }

    pub(crate) fn reserve_response_json(&self, body: &[u8]) -> bool {
        if body.len() > MAX_BUFFERED_RESPONSE_BYTES {
            return false;
        }
        buffered_response_json_bytes(body)
            .is_some_and(|required| self.resize_buffered_response(required, false))
    }

    pub(crate) fn shrink_buffered_response(&self, body: &[u8]) {
        if let Some(required) = buffered_response_json_bytes(body) {
            self.resize_buffered_response(required, true);
        }
    }

    fn resize_buffered_response_once(
        &self,
        required: usize,
        shrink: bool,
        miss: &mut bool,
    ) -> bool {
        let Ok(mut held) = self.held.lock() else {
            return false;
        };
        if !self.admission_live.load(Ordering::Acquire) {
            return false;
        }
        if !self.has_buffered_response() {
            return false;
        }
        let Some(required) = required
            .max(self.unit_bytes)
            .div_ceil(self.unit_bytes)
            .checked_mul(self.unit_bytes)
        else {
            return false;
        };
        let previous = self.response_bytes.load(Ordering::Acquire);
        if required > previous {
            let extra = required - previous;
            let Some(total) = held.0.checked_add(extra) else {
                return false;
            };
            let Ok(units) = u32::try_from(extra / self.unit_bytes) else {
                return false;
            };
            let Some(permit) = self.acquire_required_attempt(units, miss) else {
                return false;
            };
            match held.1.as_mut() {
                Some(existing) => existing.merge(permit),
                None => held.1 = Some(permit),
            }
            held.0 = total;
        } else if shrink {
            let released = previous - required;
            if let Some(permit) = held.1.as_mut() {
                drop(permit.split(released / self.unit_bytes));
            }
            held.0 -= released;
        } else {
            return true;
        }
        self.response_bytes.store(required, Ordering::Release);
        true
    }

    pub(crate) fn release_buffered_response(&self) {
        let Ok(mut held) = self.held.lock() else {
            return;
        };
        let released = self.response_bytes.swap(0, Ordering::AcqRel);
        if let Some(permit) = held.1.as_mut() {
            drop(permit.split(released / self.unit_bytes));
        }
        held.0 = held.0.saturating_sub(released);
        self.response_reserved.store(false, Ordering::Release);
    }

    pub(crate) fn take_response_envelope(&self) -> Option<BufferedResponsePermit> {
        let mut held = self.held.lock().ok()?;
        let previous = self.response_bytes.load(Ordering::Acquire);
        let permit = held.1.as_mut()?.split(previous / self.unit_bytes)?;
        held.0 -= previous;
        self.response_bytes.store(0, Ordering::Release);
        self.response_reserved.store(false, Ordering::Release);
        Some(BufferedResponsePermit(permit))
    }

    pub(crate) fn restore_response_envelope(&self, permit: BufferedResponsePermit) -> bool {
        let Ok(mut held) = self.held.lock() else {
            return false;
        };
        if self.has_buffered_response() {
            return false;
        }
        let bytes = permit.0.num_permits() * self.unit_bytes;
        held.0 += bytes;
        match held.1.as_mut() {
            Some(existing) => existing.merge(permit.0),
            None => held.1 = Some(permit.0),
        }
        self.response_bytes.store(bytes, Ordering::Release);
        self.response_reserved.store(true, Ordering::Release);
        true
    }

    pub(crate) fn own_response_bytes_once(
        &self,
        bytes: bytes::Bytes,
        miss: &mut bool,
    ) -> Option<bytes::Bytes> {
        struct Payload {
            bytes: bytes::Bytes,
            _permit: OwnedSemaphorePermit,
        }
        impl AsRef<[u8]> for Payload {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        let required = bytes.len().checked_mul(CAPTURE_MEMORY_WEIGHT)?;
        let mut held = self.held.lock().ok()?;
        if !self.admission_live.load(Ordering::Acquire) {
            return None;
        }
        let previous = self.response_bytes.load(Ordering::Acquire);
        let units = u32::try_from(required.div_ceil(self.unit_bytes)).ok()?;
        let previous_units = previous / self.unit_bytes;
        let permit = if units == 0 {
            Self::acquire(&self.permits, 0)?
        } else if units as usize <= previous_units {
            held.1.as_mut()?.split(units as usize)?
        } else {
            let mut permit = self.acquire_required_attempt(units - previous_units as u32, miss)?;
            if previous_units > 0 {
                permit.merge(held.1.as_mut()?.split(previous_units)?);
            }
            permit
        };
        if previous_units > units as usize {
            drop(held.1.as_mut()?.split(previous_units - units as usize));
        }
        held.0 = held.0.saturating_sub(previous);
        self.response_bytes.store(0, Ordering::Release);
        self.response_reserved.store(false, Ordering::Release);
        Some(bytes::Bytes::from_owner(Payload {
            bytes,
            _permit: permit,
        }))
    }

    pub(crate) fn release(&self, bytes: usize, weight: usize) {
        let Ok(mut held) = self.held.lock() else {
            return;
        };
        let total = held.0.saturating_sub(bytes.saturating_mul(weight));
        let units = held.0.div_ceil(self.unit_bytes) - total.div_ceil(self.unit_bytes);
        if let Some(permit) = held.1.as_mut() {
            drop(permit.split(units));
        }
        held.0 = total;
        if let Ok(mut retained) = self.retained.lock()
            && let Some(permit) = retained.as_mut()
        {
            drop(permit.split(units.min(permit.num_permits())));
        }
        drop(held);
        if units != 0 {
            self.permits.source_json_released.notify_one();
        }
    }

    /// Release every admission permit after all request-side owners have been
    /// dropped and the request has been rejected before response buffering.
    /// Terminal database settlement must not keep those permits, or a later
    /// admission cannot use the capacity.
    pub(crate) fn release_rejected_request(&self) {
        if let Ok(mut held) = self.held.lock() {
            self.admission_live.store(false, Ordering::Release);
            let released = held.0 != 0;
            *held = (0, None);
            drop(held);
            if released {
                self.permits.source_json_released.notify_one();
            }
        }
        if let Ok(mut retained) = self.retained.lock() {
            *retained = None;
        }
        self.response_reserved.store(false, Ordering::Release);
        self.response_bytes.store(0, Ordering::Release);
        self.json_body_ceiling.store(0, Ordering::Release);
        self.json_node_ceiling.store(0, Ordering::Release);
        self.json_reserved_bytes.store(0, Ordering::Release);
    }

    /// Keep one raw request-body copy charged after the routed request JSON and
    /// provider working buffers have both been dropped. terminal statistics write
    /// reacquires the two transient copies before reparsing the retained body.
    pub(crate) fn release_conversation_working_copies(&self, bytes: usize) {
        // Unlike a durable source, this path reparses with only a byte-copy
        // permit at terminal statistics write. Keep its existing node allowance.
        self.release(bytes, REQUEST_MEMORY_WEIGHT.saturating_sub(1));
    }

    /// A durable request spool can replace the raw in-memory conversation copy
    /// after routing. Unlike the in-memory path, no byte-sized reservation
    /// remains live while the upstream response is in flight.
    pub(crate) fn release_source_backed_conversation_working_copies(&self, bytes: usize) {
        let reserved = self.json_reserved_bytes.swap(0, Ordering::AcqRel);
        self.release(reserved.max(bytes.saturating_mul(REQUEST_MEMORY_WEIGHT)), 1);
    }

    pub(crate) fn release_unretained_json(&self) {
        self.release(self.json_reserved_bytes.swap(0, Ordering::AcqRel), 1);
    }

    /// Grow only when real global credit is immediately available; never wait
    /// for a permit held by the old JSON tree itself.
    pub(crate) fn try_extend_normalized_envelope(&self, bytes: usize) -> bool {
        let Some(rounded) = bytes
            .checked_add(self.unit_bytes - 1)
            .map(|value| value / self.unit_bytes * self.unit_bytes)
        else {
            return false;
        };
        let current = self.json_reserved_bytes.load(Ordering::Acquire);
        if rounded <= current {
            return true;
        }
        let extra = rounded - current;
        if !self.try_grow(extra, 1) {
            return false;
        }
        self.json_reserved_bytes.fetch_add(extra, Ordering::AcqRel);
        true
    }

    /// Called only after the parsed Value has been dropped. Transfer the
    /// remaining prepaid JSON envelope into independently owned encoded bytes.
    /// The caller subsequently uses release_unretained_json, never the legacy
    /// length-based release path (which assumes no envelope transfer).
    pub(crate) fn take_normalized_envelope(
        &self,
        encoded_len: usize,
    ) -> Option<OwnedSemaphorePermit> {
        let mut held = self.held.lock().ok()?;
        let reserved = self.json_reserved_bytes.load(Ordering::Acquire);
        let units = encoded_len.div_ceil(self.unit_bytes);
        if reserved == 0 || units > reserved / self.unit_bytes {
            return None;
        }
        let transferred = units.checked_mul(self.unit_bytes)?;
        let remaining = held.0.checked_sub(transferred)?;
        let lease = held.1.as_mut()?.split(units)?;
        held.0 = remaining;
        self.json_reserved_bytes
            .store(reserved - transferred, Ordering::Release);
        Some(lease)
    }

    pub(crate) fn request_json_reserved_bytes(&self) -> usize {
        self.json_reserved_bytes.load(Ordering::Acquire)
    }

    /// Reserve the transient JSON-tree copies required to project a retained
    /// raw conversation body. The returned permit is independent of the
    /// long-lived request reservation and never occupies the buffered
    /// retained-request partition. A miss returns immediately.
    pub(crate) fn reserve_conversation_decode(
        &self,
        bytes: usize,
        weight: usize,
        _deadline: tokio::time::Instant,
    ) -> Option<ConversationDecodePermit> {
        let weighted = bytes.checked_mul(weight)?;
        let units = u32::try_from(weighted.div_ceil(self.unit_bytes)).ok()?;
        self.permits
            .clone()
            .try_acquire_many_owned(units)
            .ok()
            .map(|permit| ConversationDecodePermit {
                _permit: permit,
                unit_bytes: self.unit_bytes,
            })
    }

    pub(crate) fn try_reserve_json(&self, body: &[u8]) -> bool {
        // Preflight without allocating a JSON tree. Charge string copies by
        // input bytes and tree/map nodes separately, so tiny-token arrays and
        // objects cannot evade the memory contract through expansion.
        let nodes = JsonMemoryScanner::default().observe(body);
        self.try_reserve_json_shape(body.len(), nodes)
    }

    fn source_json_charge(bytes: usize, nodes: usize) -> Option<(usize, usize)> {
        let json = bytes.checked_mul(3)?.checked_add(nodes.checked_mul(256)?)?;
        Some((json, bytes.clamp(1, 64 * 1024)))
    }

    // An admitted stream cannot replay a parser turn once it has consumed
    // provider bytes. Leave room for one shared framing/terminal envelope
    // ahead of replayable work, not a reservation per stream. This is a
    // scheduling hint only: never acquire that space, even transiently, or
    // an SSE allocation on another thread could fail during this check.
    fn source_json_ready(&self, bytes: usize) -> bool {
        use crate::provider::SseFramingLimits;
        if self.permits.streaming.load(Ordering::Acquire) == 0 {
            return true;
        }
        let room = (SseFramingLimits::DEFAULT_FRAMED_BYTES
            + SseFramingLimits::DEFAULT_TERMINAL_HOLD_BYTES)
            .min(self.capacity.saturating_sub(bytes) / 4);
        self.permits.available_permits() >= (bytes + room) / self.unit_bytes
    }

    pub(super) fn should_yield_json(&self, bytes: usize, nodes: usize) -> bool {
        if self.permits.source_json_waiters.load(Ordering::Acquire) == 0 {
            return false;
        }
        // A notified waiter stays counted until it runs. Don't discard a paid
        // tree if a peer of the same shape can already start from scratch.
        let Some(total) = Self::source_json_charge(bytes, nodes)
            .and_then(|(tree, scratch)| tree.checked_add(scratch))
        else {
            return true;
        };
        if self.permits.available_permits() < total.div_ceil(self.unit_bytes)
            || !self.source_json_ready(total)
        {
            return true;
        }
        self.permits.source_json_released.notify_one();
        false
    }

    /// Wait without joining the semaphore FIFO: a large JSON waiter must not
    /// prevent active requests from acquiring small response buffers and releasing
    /// their JSON owners. The caller retains only its locally replayable source.
    pub(crate) async fn reserve_source_json(
        self: &Arc<Self>,
        bytes: usize,
        nodes: usize,
    ) -> Option<ArchiveOutputMemory> {
        let (json, working) = Self::source_json_charge(bytes, nodes)?;
        let total = json.checked_add(working)?;
        if total.div_ceil(self.unit_bytes) > self.capacity / self.unit_bytes {
            return None;
        }
        // Keep speculative parsers paused across retries. Otherwise a new
        // capture may build a tree only to have the next timer revoke it.
        let pressure = self.permits.pressure();
        // Only signal actual replay contention, not ordinary ingress pressure.
        // Cancellation must restore single-page reuse as well as success.
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let mut waiting = None;
        // Only unbudgeted bodies enter the spool's resident queue. Scanning it
        // cannot return allocation permits. Wake one replay on actual release;
        // stagger bounded retries for direct permit drops and differently sized
        // waiters (the notified replay might not fit).
        let mut retry_ms = 10 + pressure.epoch % 16;
        let released = &self.permits.source_json_released;
        loop {
            // An existing partial unit can cover the remainder. Avoid a lock
            // and a fresh revocation pass when even the whole units cannot fit.
            if self.permits.available_permits() >= total / self.unit_bytes
                && let Some(working) = self.try_reserve_source_json(bytes, nodes)
            {
                if self.permits.available_permits() > 0 {
                    released.notify_one();
                }
                return Some(working);
            }
            waiting.get_or_insert_with(|| {
                self.permits
                    .source_json_waiters
                    .fetch_add(1, Ordering::AcqRel);
                Waiting(&self.permits.source_json_waiters)
            });
            let retry = std::time::Duration::from_millis(retry_ms);
            if tokio::time::timeout(retry, released.notified())
                .await
                .is_err()
                && retry_ms < 80
            {
                retry_ms *= 2;
            }
        }
    }

    pub(crate) fn try_reserve_source_json(
        self: &Arc<Self>,
        bytes: usize,
        nodes: usize,
    ) -> Option<ArchiveOutputMemory> {
        let (json, working) = Self::source_json_charge(bytes, nodes)?;
        let total = json.checked_add(working)?;
        if !self.source_json_ready(total) || !self.try_grow(total, 1) {
            return None;
        }
        self.json_body_ceiling.store(bytes, Ordering::Release);
        self.json_node_ceiling.store(nodes, Ordering::Release);
        self.json_reserved_bytes.fetch_add(json, Ordering::AcqRel);
        Some(ArchiveOutputMemory {
            reservation: self.clone(),
            bytes: working,
        })
    }

    /// Only the capture-local owner grows this envelope. A miss never waits
    /// while holding a partial JSON tree; its observer exits and falls back.
    pub(crate) fn try_extend_capture_json(&self, bytes: usize, nodes: usize) -> bool {
        let Some((required, _)) = Self::source_json_charge(bytes, nodes) else {
            return false;
        };
        let current = self.json_reserved_bytes.load(Ordering::Acquire);
        if required < current
            || !self.source_json_ready(required - current)
            || !self.try_grow(required - current, 1)
        {
            return false;
        }
        self.json_reserved_bytes.store(required, Ordering::Release);
        self.json_body_ceiling.store(bytes, Ordering::Release);
        self.json_node_ceiling.store(nodes, Ordering::Release);
        true
    }

    /// Move already paid JSON credit exactly once. The donor is private to a
    /// completed parser; no blocking reader or scratch allocation remains.
    pub(crate) fn adopt_capture_json(&self, donor: &Self) -> bool {
        if !Arc::ptr_eq(&self.permits, &donor.permits) || std::ptr::eq(self, donor) {
            return false;
        }
        let Ok(mut target) = self.held.lock() else {
            return false;
        };
        if !self.admission_live.load(Ordering::Acquire)
            || self.json_reserved_bytes.load(Ordering::Acquire) != 0
        {
            return false;
        }
        let Ok(mut source) = donor.held.lock() else {
            return false;
        };
        if !donor.admission_live.load(Ordering::Acquire) {
            return false;
        }
        let Some(total) = target.0.checked_add(source.0) else {
            return false;
        };
        let Some(credit) = source.1.take() else {
            return false;
        };
        match target.1.as_mut() {
            Some(existing) => existing.merge(credit),
            None => target.1 = Some(credit),
        }
        // Separate rounded owners can hold one extra quantum. Reconcile only
        // that rounding excess, never release and reacquire the tree's credit.
        let units = total.div_ceil(self.unit_bytes);
        if let Some(credit) = target.1.as_mut() {
            drop(credit.split(credit.num_permits().saturating_sub(units)));
        }
        target.0 = total;
        source.0 = 0;
        self.json_body_ceiling.store(
            donor.json_body_ceiling.swap(0, Ordering::AcqRel),
            Ordering::Release,
        );
        self.json_node_ceiling.store(
            donor.json_node_ceiling.swap(0, Ordering::AcqRel),
            Ordering::Release,
        );
        self.json_reserved_bytes.store(
            donor.json_reserved_bytes.swap(0, Ordering::AcqRel),
            Ordering::Release,
        );
        donor.admission_live.store(false, Ordering::Release);
        true
    }

    pub(crate) fn try_reserve_json_shape(&self, bytes: usize, nodes: usize) -> bool {
        let Some((required, _)) = Self::source_json_charge(bytes, nodes) else {
            return false;
        };
        self.reserve_json_tree(bytes, nodes, required)
    }

    fn reserve_json_tree(&self, bytes: usize, nodes: usize, required: usize) -> bool {
        if !self.try_grow(required, 1) {
            return false;
        }
        self.json_body_ceiling.store(bytes, Ordering::Release);
        self.json_node_ceiling.store(nodes, Ordering::Release);
        self.json_reserved_bytes
            .fetch_add(required, Ordering::AcqRel);
        true
    }

    pub(crate) fn try_reserve_resident_json(&self, bytes: usize, nodes: usize) -> bool {
        Self::source_json_charge(bytes, nodes).is_some_and(|(tree, _)| {
            self.source_json_ready(tree) && self.reserve_json_tree(bytes, nodes, tree)
        })
    }

    pub(crate) fn try_grow(&self, bytes: usize, weight: usize) -> bool {
        let Some(weighted) = bytes.checked_mul(weight) else {
            return false;
        };
        let mut pressure = None;
        loop {
            let Ok(mut held) = self.held.lock() else {
                return false;
            };
            if !self.admission_live.load(Ordering::Acquire) {
                return false;
            }
            // A revocation can release this owner's idle credits. Recompute
            // both total and rounding from the current state on every retry.
            let Some(total) = held.0.checked_add(weighted) else {
                return false;
            };
            let Ok(units) = u32::try_from(
                total
                    .div_ceil(self.unit_bytes)
                    .saturating_sub(held.0.div_ceil(self.unit_bytes)),
            ) else {
                return false;
            };
            match self.permits.try_speculative(units) {
                Ok(permit) => {
                    match held.1.as_mut() {
                        Some(existing) => existing.merge(permit),
                        None => held.1 = Some(permit),
                    }
                    held.0 = total;
                    return true;
                }
                Err(tokio::sync::TryAcquireError::NoPermits) if units > 0 => {}
                Err(_) => return false,
            }
            drop(held);
            if self.speculative || pressure.is_some() {
                return false;
            }
            // Never invoke a revocable owner's destructor while holding this
            // reservation lock. A synchronous try does not join the FIFO.
            pressure = Some(self.permits.pressure());
        }
    }
}

fn buffered_response_json_bytes(body: &[u8]) -> Option<usize> {
    let nodes = JsonMemoryScanner::default().observe(body);
    let tree = body
        .len()
        .checked_mul(2)?
        .checked_add(nodes.checked_mul(256)?)?;
    Some(body.len().checked_mul(CAPTURE_MEMORY_WEIGHT)?.max(tree))
}

pub(crate) fn bounded_json_fits(bytes: &[u8], budget: usize) -> bool {
    let nodes = JsonMemoryScanner::default().observe(bytes);
    bytes
        .len()
        .saturating_mul(2)
        .saturating_add(nodes.saturating_mul(256))
        <= budget
}

pub(crate) fn json_encoded_shape(
    value: &serde_json::Value,
) -> Result<(usize, usize), crate::error::AppError> {
    struct Count {
        bytes: usize,
        scanner: JsonMemoryScanner,
    }
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.bytes = self
                .bytes
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("JSON size overflow"))?;
            self.scanner.observe(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count {
        bytes: 0,
        scanner: JsonMemoryScanner::default(),
    };
    serde_json::to_writer(&mut count, value)
        .map_err(|_| crate::error::AppError::internal("memory_flush_1"))?;
    Ok((count.bytes, count.scanner.observe(&[])))
}

pub(crate) fn json_encoded_length(
    value: &serde_json::Value,
) -> Result<usize, crate::error::AppError> {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("JSON size overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)
        .map_err(|_| crate::error::AppError::internal("memory_flush_1"))?;
    Ok(count.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_shape_matches_the_captured_json_scanner() {
        for value in [
            serde_json::json!({"model":"escaped \"model\"", "stream":true}),
            serde_json::json!({"messages":[{"role":"user","content":"large unicode正文"}],
                "stream_options":{"include_usage":true}}),
        ] {
            let encoded = serde_json::to_vec(&value).unwrap();
            assert_eq!(
                json_encoded_shape(&value).unwrap(),
                (
                    encoded.len(),
                    JsonMemoryScanner::default().observe(&encoded)
                )
            );
        }
    }

    #[test]
    fn gateway_charges_small_requests_by_allocation_not_transport_page() {
        let budget = ProxyMemoryBudget::gateway(256 * 1024 * 1024);
        let active = (0..4096)
            .map(|_| budget.try_reserve_carrier_ingress(512).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(budget.snapshot().0, 4096 * 512);
        let request = budget.reservation();
        let decode = request
            .reserve_conversation_decode(512, 1, tokio::time::Instant::now())
            .unwrap();
        assert!(decode.covers(512));
        assert!(!decode.covers(513));
        drop((active, decode));
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(budget.snapshot().2, 0);
    }

    #[test]
    fn route_workspace_borrows_one_prepaid_copy_without_a_second_charge() {
        let budget = ProxyMemoryBudget::new(256 * 1024);
        let request = budget.reservation();
        assert!(request.try_reserve_json_shape(64 * 1024, 1));
        let charged = budget.snapshot().0;
        assert!(budget.temporary(64 * 1024).is_err());
        let workspace = request.borrow_route_workspace(64 * 1024).unwrap();
        assert!(workspace.covers(64 * 1024));
        assert!(!workspace.covers(64 * 1024 + 1));
        assert_eq!(budget.snapshot().0, charged);
        assert!(request.borrow_route_workspace(64 * 1024).is_none());
        drop(workspace);
        assert_eq!(budget.snapshot().0, charged);
        assert!(request.borrow_route_workspace(64 * 1024).is_some());
        request.release_unretained_json();
        assert_eq!(budget.snapshot().0, 0);
        assert!(request.borrow_route_workspace(1).is_none());
    }

    #[tokio::test]
    async fn source_json_wait_does_not_block_response_allocation_or_leak_on_cancel() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let active = budget.reservation();
        assert!(active.try_grow(768 * 1024, 1));
        let waiting = budget.reservation();
        let mut admission = Box::pin(waiting.reserve_source_json(128 * 1024, 1));
        assert!(futures_util::poll!(&mut admission).is_pending());
        assert!(budget.idle_snapshot_epoch().is_none());
        assert_eq!(budget.snapshot().0, 768 * 1024);
        // The waiter must not enter the semaphore FIFO ahead of this owner.
        let response = active.try_reserve_archive_output(64 * 1024).unwrap();
        drop(admission);
        assert!(budget.idle_snapshot_epoch().is_some());
        assert_eq!(budget.snapshot().0, 832 * 1024);
        drop(response);
        active.release(768 * 1024, 1);
        let working = waiting.reserve_source_json(128 * 1024, 1).await.unwrap();
        assert!(waiting.request_json_reserved_bytes() > 0);
        drop(working);
        waiting.release_unretained_json();
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn source_json_release_wakes_one_then_passes_remaining_credit_without_a_timer() {
        let budget = ProxyMemoryBudget::gateway(1024 * 1024);
        let active = budget.temporary(1024 * 1024).unwrap();
        let a = budget.reservation();
        let b = budget.reservation();
        let mut first = Box::pin(a.reserve_source_json(16_677, 16));
        let mut second = Box::pin(b.reserve_source_json(16_677, 16));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        active.release(256 * 1024, 1);
        assert!(futures_util::poll!(&mut second).is_pending());
        let Poll::Ready(Some(scratch_a)) = futures_util::poll!(&mut first) else {
            panic!("release must wake the first replay");
        };
        let Poll::Ready(Some(scratch_b)) = futures_util::poll!(&mut second) else {
            panic!("the second replay fits in the remaining credit");
        };
        assert_eq!(budget.required_waiters_for_test(), 0);
        drop((first, second));
        drop((scratch_a, scratch_b, a, b, active));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn smaller_source_json_progresses_after_a_large_miss_and_unobserved_permit_drop() {
        let budget = ProxyMemoryBudget::gateway(1024 * 1024);
        let raw = budget.try_reserve_ingress_bytes(64 * 1024).unwrap();
        let active = budget.temporary(960 * 1024).unwrap();
        let a = budget.reservation();
        let b = budget.reservation();
        let mut large = Box::pin(a.reserve_source_json(128 * 1024, 1));
        let mut small = Box::pin(b.reserve_source_json(16 * 1024, 4));
        assert!(futures_util::poll!(&mut large).is_pending());
        assert!(futures_util::poll!(&mut small).is_pending());
        active.release(1024, 1);
        assert!(futures_util::poll!(&mut large).is_pending());
        drop(raw);
        let scratch = tokio::time::timeout(std::time::Duration::from_millis(200), small)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(budget.required_waiters_for_test(), 1);
        assert_eq!(budget.snapshot().0, 1024 * 1024);
        drop(active);
        assert!(matches!(
            futures_util::poll!(&mut large),
            Poll::Ready(Some(_))
        ));
        drop(large);
        drop((scratch, a, b));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn four_gib_budget_keeps_full_capacity_and_releases_large_reservations() {
        let capacity = 4_u64 * 1024 * 1024 * 1024;
        let budget = ProxyMemoryBudget::new(capacity);
        assert_eq!(budget.snapshot().1 as u64, capacity);
        let request = budget.reservation();
        assert!(request.try_grow(3 * 1024 * 1024 * 1024, 1));
        assert_eq!(budget.snapshot().0, 3 * 1024 * 1024 * 1024);
        assert!(!request.try_grow(2 * 1024 * 1024 * 1024, 1));
        drop(request);
        assert_eq!(budget.snapshot().0, 0);
        assert!(!ProxyMemoryBudget::supports(u64::MAX));
    }

    #[test]
    fn dispatched_durable_source_releases_json_nodes_with_working_copies() {
        let budget = ProxyMemoryBudget::new(8 * 1024 * 1024);
        let memory = budget.reservation();
        let body = format!("[{}0]", "0,".repeat(2000));
        assert!(memory.try_grow(body.len(), REQUEST_MEMORY_WEIGHT));
        assert!(memory.try_reserve_json(body.as_bytes()));
        memory.release(body.len(), REQUEST_MEMORY_WEIGHT);
        assert!(budget.snapshot().0 > body.len() * REQUEST_MEMORY_WEIGHT);
        memory.release_source_backed_conversation_working_copies(body.len());
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(memory.request_json_reserved_bytes(), 0);
    }

    #[test]
    fn json_admission_is_atomic_when_bytes_fit_but_nodes_do_not() {
        let budget = ProxyMemoryBudget::new(4 * UNIT_BYTES as u64);
        let blocker = budget.reservation();
        assert!(blocker.try_grow(2 * UNIT_BYTES, 1));
        let memory = budget.reservation();
        assert!(memory.try_grow(17, 1));
        assert!(memory.finalize_request(tokio::time::Instant::now()));
        let baseline = budget.snapshot();
        let held = memory.held.lock().unwrap().0;
        let body = format!("[{}0]", "0,".repeat(499));
        assert!(!memory.try_reserve_json(body.as_bytes()));
        assert_eq!(budget.snapshot(), baseline);
        assert_eq!(memory.held.lock().unwrap().0, held);
        assert_eq!(memory.json_body_ceiling.load(Ordering::Acquire), 0);
        assert_eq!(memory.json_node_ceiling.load(Ordering::Acquire), 0);
    }

    #[test]
    fn dense_601_byte_response_grows_from_one_unit_without_changing_budget() {
        let budget = ProxyMemoryBudget::new(2 * 1024 * 1024 * 1024);
        let memory = budget.reservation();
        let body = format!("[{}0]", "0,".repeat(299));
        assert_eq!(body.len(), 601);
        assert_eq!(buffered_response_json_bytes(body.as_bytes()), Some(78_258));
        assert!(memory.reserve_buffered_response(body.len(), tokio::time::Instant::now()));
        assert_eq!(memory.buffered_response_reserved_bytes(), UNIT_BYTES);
        assert!(!memory.response_json_fits(body.as_bytes()));
        assert!(memory.reserve_response_json(body.as_bytes()));
        assert!(memory.response_json_fits(body.as_bytes()));
        assert_eq!(budget.snapshot().0, 2 * UNIT_BYTES);
        memory.release_buffered_response();
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn response_payload_owns_charge_across_client_archive_and_request_drop_orders() {
        for client_first in [false, true] {
            let budget = ProxyMemoryBudget::new(1024 * 1024);
            let memory = budget.reservation();
            assert!(memory.try_grow(17, 1));
            assert!(memory.reserve_buffered_response(128 * 1024, tokio::time::Instant::now()));
            let payload = memory
                .own_response_bytes(bytes::Bytes::from_static(b"{\"ok\":true}"))
                .unwrap();
            assert_eq!(memory.buffered_response_reserved_bytes(), 0);
            let archive = payload.clone();
            let client = axum::body::Body::from(payload);
            drop(memory);
            assert_eq!(budget.snapshot().0, UNIT_BYTES);
            if client_first {
                let delivered = axum::body::to_bytes(client, 1024).await.unwrap();
                drop(archive);
                assert_eq!(budget.snapshot().0, UNIT_BYTES);
                assert_eq!(delivered.as_ref(), b"{\"ok\":true}");
                drop(delivered);
            } else {
                drop(archive);
                assert_eq!(budget.snapshot().0, UNIT_BYTES);
                drop(client);
            }
            assert_eq!(budget.snapshot().0, 0);
        }
    }

    #[test]
    fn failed_response_growth_and_payload_transfer_preserve_existing_permits() {
        let budget = ProxyMemoryBudget::new(2 * UNIT_BYTES as u64);
        let memory = budget.reservation();
        assert!(memory.try_grow(1234, 1));
        assert!(memory.reserve_buffered_response(1, tokio::time::Instant::now()));
        let baseline = budget.snapshot();
        assert!(!memory.reserve_response_json(format!("[{}0]", "0,".repeat(2000)).as_bytes()));
        assert!(
            memory
                .own_response_bytes(bytes::Bytes::from(vec![0; UNIT_BYTES]))
                .is_none()
        );
        assert_eq!(budget.snapshot(), baseline);
        memory.release_buffered_response();
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        assert_eq!(memory.held.lock().unwrap().0, 1234);
    }

    #[test]
    fn unaligned_budget_snapshot_reports_actual_units_and_returns_to_zero() {
        let budget = ProxyMemoryBudget::new(256 * 1024 * 1024 + 1);
        assert_eq!(
            budget.snapshot(),
            (0, 256 * 1024 * 1024, 0, 64 * 1024 * 1024)
        );
        let owner = budget.reservation();
        assert!(owner.try_grow(1, 1));
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        drop(owner);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn json_scanner_ignores_code_punctuation_and_preserves_escape_state_across_chunks() {
        let body = br#"{"text":"[{},:] \"quoted\"", "values":[0,1]}"#;
        let whole = JsonMemoryScanner::default().observe(body);
        for split in 0..body.len() {
            let mut scanner = JsonMemoryScanner::default();
            scanner.observe(&body[..split]);
            assert_eq!(scanner.observe(&body[split..]), whole);
        }
        assert!(whole < 16);
    }

    #[test]
    fn weighted_budget_rejects_before_retention_and_releases_only_last_owner() {
        let budget = ProxyMemoryBudget::new(128 * 1024 * 1024);
        let first = budget.reservation();
        assert!(first.try_grow(128 * 1024 * 1024, 1));
        let background_owner = first.clone();
        let second = budget.reservation();
        assert!(!second.try_grow(1, REQUEST_MEMORY_WEIGHT));
        drop(first);
        assert!(!second.try_grow(1, REQUEST_MEMORY_WEIGHT));
        drop(background_owner);
        assert!(second.try_grow(128 * 1024 * 1024, 1));
    }

    #[test]
    fn oversized_and_overflow_requests_cannot_consume_permits() {
        let budget = ProxyMemoryBudget::new(128 * 1024 * 1024);
        let request = budget.reservation();
        assert!(!request.try_grow(64 * 1024 * 1024, REQUEST_MEMORY_WEIGHT));
        assert!(!request.try_grow(usize::MAX, REQUEST_MEMORY_WEIGHT));
        assert!(request.try_grow(1024, REQUEST_MEMORY_WEIGHT));
    }

    #[test]
    fn archive_json_transform_is_hard_bounded_and_releases_its_permit() {
        let budget = ProxyMemoryBudget::new(256 * 1024);
        let blocker = budget.reservation();
        assert!(blocker.try_grow(256 * 1024, 1));
        let archive = budget.reservation();
        assert!(
            archive
                .try_reserve_archive_json_transform(br#"{"data":"data:image/x,"}"#)
                .is_none()
        );
        drop(blocker);
        let permit = archive
            .try_reserve_archive_json_transform(br#"{"data":"data:image/x,"}"#)
            .expect("archive transform fits after capacity is released");
        assert!(budget.snapshot().0 > 0);
        drop(permit);
        drop(archive);
        assert_eq!(budget.snapshot().0, 0);

        let large_frame = vec![b'x'; 64 * 1024];
        let insufficient = ProxyMemoryBudget::new(6 * 64 * 1024);
        assert!(
            insufficient
                .reservation()
                .try_reserve_archive_json_transform(&large_frame)
                .is_none()
        );
        let sufficient = ProxyMemoryBudget::new(8 * 64 * 1024);
        assert!(
            sufficient
                .reservation()
                .try_reserve_archive_json_transform(&large_frame)
                .is_some()
        );
    }

    #[test]
    fn sse_growth_charges_the_overlap_but_releases_replaced_buffers() {
        let budget = ProxyMemoryBudget::new((3 * UNIT_BYTES) as u64);
        let request = budget.reservation();
        let allocation = SseAllocationBudget::new(request.try_reserve_sse_streaming(0).unwrap());
        let mut buffer = Vec::<u8>::new();
        for size in [UNIT_BYTES / 2, UNIT_BYTES, 2 * UNIT_BYTES] {
            let additional = size - buffer.len();
            assert!(allocation.reserve_vec(&mut buffer, additional));
            buffer.resize(size, 1);
        }
        assert_eq!(budget.snapshot().0, 2 * UNIT_BYTES);
        assert!(!allocation.reserve_vec(&mut buffer, 1));
        let output = allocation.transfer_output(buffer).unwrap();
        drop(output);
        assert_eq!(budget.snapshot().0, 0);

        // The new backing alone fits, but both backings must fit during growth.
        let blocker = budget.reservation();
        assert!(blocker.try_grow(UNIT_BYTES, 1));
        let mut buffer = Vec::<u8>::new();
        assert!(allocation.reserve_vec(&mut buffer, UNIT_BYTES));
        buffer.resize(UNIT_BYTES, 1);
        assert!(!allocation.reserve_vec(&mut buffer, 1));
        assert_eq!(buffer.capacity(), UNIT_BYTES);
        assert_eq!(budget.snapshot().0, 2 * UNIT_BYTES);
    }

    #[test]
    fn charged_sse_backing_transfers_at_full_capacity_until_last_clone() {
        let budget = ProxyMemoryBudget::new(UNIT_BYTES as u64);
        let request = budget.reservation();
        let allocation = SseAllocationBudget::new(request.try_reserve_sse_streaming(0).unwrap());
        let backing = vec![b'a'; UNIT_BYTES];
        assert!(allocation.reserve_allocation(backing.capacity()));
        let pointer = backing.as_ptr();
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        let downstream = allocation.transfer_output(backing).unwrap();
        let clone = downstream.clone();
        assert_eq!(downstream.as_ptr(), pointer);
        assert!(allocation.reconcile_retained(0));
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        drop(allocation);
        drop(downstream);
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        drop(clone);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn sse_streaming_envelope_limits_concurrency_and_releases_capacity() {
        let framed_bytes = 8 * UNIT_BYTES;
        let budget = ProxyMemoryBudget::new((framed_bytes * SSE_STREAMING_MEMORY_WEIGHT) as u64);
        let first = budget.reservation();
        let first_permit = first
            .try_reserve_sse_streaming(framed_bytes)
            .expect("one two-copy SSE envelope fits exactly");
        assert_eq!(
            budget.snapshot().0,
            framed_bytes * SSE_STREAMING_MEMORY_WEIGHT
        );

        let second = budget.reservation();
        assert!(second.try_reserve_sse_streaming(framed_bytes).is_none());
        assert!(second.try_reserve_sse_streaming(usize::MAX).is_none());

        drop(first_permit);
        assert_eq!(budget.snapshot().0, 0);
        assert!(second.try_reserve_sse_streaming(framed_bytes).is_some());
    }

    #[test]
    fn default_budget_admits_sixteen_mib_and_refuses_concurrent_large_capture() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let request = budget.reservation();
        assert!(request.try_grow(16 * 1024 * 1024, REQUEST_MEMORY_WEIGHT));
        assert!(request.try_grow(16 * 1024 * 1024, 3));
        assert!(request.try_grow(8, 256));
        let response = budget.reservation();
        assert!(!response.try_grow(64 * 1024 * 1024, CAPTURE_MEMORY_WEIGHT));
        assert!(response.try_grow(1024, CAPTURE_MEMORY_WEIGHT));
    }

    #[test]
    fn json_node_expansion_is_rejected_before_deserialization() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let request = budget.reservation();
        let body = format!("[{}0]", "0,".repeat(10_000));
        assert!(request.try_grow(body.len(), REQUEST_MEMORY_WEIGHT));
        assert!(!request.try_reserve_json(body.as_bytes()));
    }

    #[tokio::test]
    async fn queued_output_retains_charge_until_final_clone_is_released() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let request = budget.reservation();
        let allocation = SseAllocationBudget::new(request.try_reserve_sse_streaming(0).unwrap());
        let bytes = allocation
            .retain_output(axum::body::Bytes::from(vec![0; 100_000]))
            .unwrap();
        let last_reference = bytes.clone();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.send(bytes).await.unwrap();
        drop(allocation);
        assert_eq!(budget.snapshot().0, 2 * UNIT_BYTES);
        drop(receiver.recv().await.unwrap());
        assert_eq!(budget.snapshot().0, 2 * UNIT_BYTES);
        drop(last_reference);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn streaming_resize_tracks_live_allocations_and_releases_on_cancel() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let request = budget.reservation();
        let mut streams: Vec<_> = (0..32)
            .map(|_| request.try_reserve_sse_streaming(0).unwrap())
            .collect();
        for stream in &mut streams {
            assert!(stream.try_resize(1024));
        }
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        assert!(streams[0].try_resize(256 * 1024));
        let charged = budget.snapshot().0;
        assert!(!streams[0].try_resize(2 * 1024 * 1024));
        assert_eq!(budget.snapshot().0, charged);
        assert!(streams[0].try_resize(1024));
        assert_eq!(budget.snapshot().0, UNIT_BYTES);
        drop(streams);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn retained_request_partition_guarantees_one_maximum_response_can_progress() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let first = budget.reservation();
        assert!(first.try_grow(16 * 1024 * 1024, 3));
        assert!(
            first.finalize_request(tokio::time::Instant::now() + std::time::Duration::from_secs(1))
        );
        let second = budget.reservation();
        assert!(second.try_grow(16 * 1024 * 1024, 3));
        assert!(!second.finalize_request(tokio::time::Instant::now()));
        drop(second);
        assert!(first.reserve_buffered_response(
            MAX_BUFFERED_RESPONSE_BYTES,
            tokio::time::Instant::now() + std::time::Duration::from_secs(1)
        ));
    }

    #[test]
    fn multiple_small_content_length_responses_keep_concurrency() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let mut requests = Vec::new();
        for _ in 0..4 {
            let request = budget.reservation();
            assert!(request.try_grow(1024, 3));
            assert!(
                request.finalize_request(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1)
                )
            );
            assert!(request.reserve_buffered_response(
                16 * 1024 * 1024,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1)
            ));
            requests.push(request);
        }
        assert_eq!(requests.len(), 4);
    }

    #[test]
    fn completed_chunked_response_releases_unused_envelope_without_releasing_request() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let first = budget.reservation();
        assert!(first.try_grow(1024, REQUEST_MEMORY_WEIGHT));
        assert!(first.finalize_request(tokio::time::Instant::now()));
        let request_snapshot = budget.snapshot();
        assert!(
            first.reserve_buffered_response(
                MAX_BUFFERED_RESPONSE_BYTES,
                tokio::time::Instant::now()
            )
        );
        let second = budget.reservation();
        assert!(
            !second.reserve_buffered_response(
                MAX_BUFFERED_RESPONSE_BYTES,
                tokio::time::Instant::now()
            )
        );
        let body = br#"{"choices":[{"message":{"content":"complete"}}]}"#;
        first.shrink_buffered_response(body);
        assert!(first.response_json_fits(body));
        assert_eq!(budget.snapshot().0, request_snapshot.0 + UNIT_BYTES);
        assert_eq!(budget.snapshot().2, request_snapshot.2);
        first.shrink_buffered_response(body);
        assert_eq!(budget.snapshot().0, request_snapshot.0 + UNIT_BYTES);
        assert!(
            second.reserve_buffered_response(
                MAX_BUFFERED_RESPONSE_BYTES,
                tokio::time::Instant::now()
            )
        );
        drop(second);
        drop(first);
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(budget.snapshot().2, 0);
    }

    #[test]
    fn response_admission_fails_immediately_without_holding_partial_permits() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let held = budget.reservation();
        assert!(held.try_grow(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES as usize, 1));
        let response = budget.reservation();
        let started = std::time::Instant::now();
        assert!(!response.reserve_buffered_response(16 * 1024 * 1024, tokio::time::Instant::now()));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(!response.has_buffered_response());
        drop(held);
        assert!(response.reserve_buffered_response(
            MAX_BUFFERED_RESPONSE_BYTES,
            tokio::time::Instant::now() + std::time::Duration::from_secs(1)
        ));
    }

    fn assert_no_memory_queue(metrics: &crate::metrics::Metrics) {
        let rendered = metrics.render(&crate::metrics::RuntimeMetrics::default());
        for stage in ["retained", "response", "projection"] {
            assert!(
                rendered.contains(&format!("proxy_memory_waiting{{stage=\"{stage}\"}} 0")),
                "{rendered}"
            );
            for outcome in ["admitted", "timeout", "cancelled"] {
                assert!(
                    rendered.contains(&format!(
                        "proxy_memory_waits_total{{stage=\"{stage}\",outcome=\"{outcome}\"}} 0"
                    )),
                    "{rendered}"
                );
            }
        }
    }

    #[test]
    fn response_admission_fails_immediately_while_capacity_is_held() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let metrics = crate::metrics::Metrics::default();
        for absolute in [1_000_u64, 50] {
            let waiting = budget.reservation();
            let started = std::time::Instant::now();
            assert!(!waiting.reserve_buffered_response(
                1,
                tokio::time::Instant::now() + std::time::Duration::from_millis(absolute),
            ));
            assert!(started.elapsed() < std::time::Duration::from_secs(1));
            assert!(!waiting.has_buffered_response());
        }
        assert_no_memory_queue(&metrics);
        drop(held);
        let waiting = budget.reservation();
        assert!(waiting.reserve_buffered_response(1, tokio::time::Instant::now()));
        drop(waiting);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn response_admission_has_no_queue_to_cancel() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let metrics = crate::metrics::Metrics::default();
        let first = budget.reservation();
        let second = budget.reservation();
        assert!(!first.reserve_buffered_response(128 * 1024, tokio::time::Instant::now()));
        assert!(!second.reserve_buffered_response(64 * 1024, tokio::time::Instant::now()));
        assert!(!first.has_buffered_response());
        assert!(!second.has_buffered_response());
        drop(first);
        drop(held);
        assert!(second.reserve_buffered_response(64 * 1024, tokio::time::Instant::now()));
        assert_eq!(budget.snapshot().0, 3 * 64 * 1024);
        drop(second);
        assert_eq!(budget.snapshot().0, 0);
        assert_no_memory_queue(&metrics);
    }

    #[test]
    fn buffered_response_and_decode_are_one_immediate_reservation() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let metrics = crate::metrics::Metrics::default();
        let request = budget.reservation();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        assert!(
            request
                .reserve_buffered_response_with_decode_budget(
                    256 * 1024,
                    64 * 1024,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    deadline,
                )
                .is_none()
        );
        drop(held);
        let decode_budget = request
            .reserve_buffered_response_with_decode_budget(
                256 * 1024,
                64 * 1024,
                REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                deadline,
            )
            .expect("combined response and decode budget admission");
        assert_eq!(budget.snapshot().0, 14 * 64 * 1024);
        drop(decode_budget);
        assert_eq!(budget.snapshot().0, 12 * 64 * 1024);
        drop(request);
        assert_eq!(budget.snapshot().0, 0);
        assert_no_memory_queue(&metrics);
    }

    #[test]
    fn configured_budget_guarantees_one_buffered_conversation_transition() {
        for budget in [
            crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES as usize,
            512 * 1024 * 1024,
            2_usize * 1024 * 1024 * 1024,
        ] {
            let request = (budget - 1024 * 1024) / 12;
            let rounded = |bytes: usize| bytes.div_ceil(UNIT_BYTES) * UNIT_BYTES;
            let retained_limit = budget / 4 / UNIT_BYTES * UNIT_BYTES;
            assert!(rounded(request.saturating_mul(3)) <= retained_limit);
            assert!(
                rounded(request)
                    + rounded(request.saturating_mul(2))
                    + rounded(MAX_BUFFERED_RESPONSE_BYTES.saturating_mul(CAPTURE_MEMORY_WEIGHT))
                    <= budget / UNIT_BYTES * UNIT_BYTES
            );
        }
    }

    #[tokio::test]
    async fn unexpected_buffered_transition_rejects_extra_native_streams_to_make_progress() {
        const REQUEST_BYTES: usize = 16 * 1024 * 1024;

        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let mut streams = Vec::new();
        for _ in 0..4 {
            let stream = budget.reservation();
            assert!(stream.try_grow(REQUEST_BYTES, 1));
            streams.push(stream);
        }
        assert!(
            streams[0]
                .reserve_unexpected_buffered_request(
                    REQUEST_BYTES,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                )
                .await
        );
        for stream in &streams[1..] {
            assert!(
                !stream
                    .reserve_unexpected_buffered_request(
                        REQUEST_BYTES,
                        REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    )
                    .await
            );
        }
        assert_eq!(budget.snapshot().2, 3 * REQUEST_BYTES);

        let admitted = streams[0].clone();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        assert!(
            admitted
                .reserve_buffered_response_with_decode_budget(
                    MAX_BUFFERED_RESPONSE_BYTES,
                    REQUEST_BYTES,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    deadline,
                )
                .is_none()
        );
        for stream in &streams[1..] {
            stream.release_rejected_request();
        }
        assert_eq!(
            streams.len(),
            4,
            "loser owners remain alive through settlement"
        );
        let decode_budget = admitted
            .reserve_buffered_response_with_decode_budget(
                MAX_BUFFERED_RESPONSE_BYTES,
                REQUEST_BYTES,
                REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                deadline,
            )
            .expect("one unexpected buffered response must make progress");
        assert_eq!(budget.snapshot().0, 240 * 1024 * 1024);
        drop(decode_budget);
        assert_eq!(budget.snapshot().0, 208 * 1024 * 1024);
        admitted.release_retained_request_for_stream();
        assert_eq!(budget.snapshot().2, 0);
        drop(admitted);
        drop(streams);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn decode_fails_while_response_holds_memory_and_releases_transient_permits() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let metrics = crate::metrics::Metrics::default();
        let response = budget.reservation();
        let decode_budget = budget.reservation();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        assert!(!response.reserve_buffered_response(320 * 1024, deadline));
        assert!(
            decode_budget
                .reserve_conversation_decode(
                    64 * 1024,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    deadline,
                )
                .is_none()
        );
        drop(held);
        assert!(response.reserve_buffered_response(320 * 1024, deadline));
        assert!(
            decode_budget
                .reserve_conversation_decode(
                    64 * 1024,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    deadline,
                )
                .is_none(),
            "decode budget does not fit beside the buffered response"
        );
        drop(response);
        let permit = decode_budget
            .reserve_conversation_decode(
                64 * 1024,
                REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                deadline,
            )
            .expect("decode budget fits after the response releases");
        assert_eq!(budget.snapshot().0, 2 * 64 * 1024);
        drop(permit);
        drop(decode_budget);
        assert_eq!(budget.snapshot().0, 0);
        assert_no_memory_queue(&metrics);
    }

    #[test]
    fn decode_admission_fails_immediately_while_capacity_is_held() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let held = budget.reservation();
        assert!(held.try_grow(1024 * 1024, 1));
        let metrics = crate::metrics::Metrics::default();
        let decode_budget = budget.reservation();
        let started = std::time::Instant::now();
        assert!(
            decode_budget
                .reserve_conversation_decode(
                    64 * 1024,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    tokio::time::Instant::now() + std::time::Duration::from_millis(50),
                )
                .is_none()
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert_no_memory_queue(&metrics);
        drop(held);
        assert!(
            decode_budget
                .reserve_conversation_decode(
                    64 * 1024,
                    REQUEST_MEMORY_WEIGHT.saturating_sub(1),
                    tokio::time::Instant::now(),
                )
                .is_some()
        );
        drop(decode_budget);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn retained_admission_fails_immediately_until_the_holder_releases() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        let held = budget.reservation();
        assert!(held.try_grow(16 * 1024 * 1024, 3));
        assert!(held.finalize_request(deadline));

        let too_big = budget.reservation();
        assert!(too_big.try_grow(64 * 1024 * 1024, 1));
        assert!(!too_big.finalize_request(deadline));

        // A smaller request that fits is not stuck behind the failed try.
        let fits = budget.reservation();
        assert!(fits.try_grow(16 * 1024 * 1024, 1));
        assert!(fits.finalize_request(deadline));
        assert_eq!(budget.snapshot().2, 64 * 1024 * 1024);

        let blocked = budget.reservation();
        assert!(blocked.try_grow(16 * 1024 * 1024, 1));
        assert!(!blocked.finalize_request(deadline));
        fits.release_retained_request_for_stream();
        assert!(blocked.finalize_request(deadline));
        drop(held);
        drop(too_big);
        assert_eq!(budget.snapshot().2, 16 * 1024 * 1024);
    }

    #[test]
    fn confirmed_streams_release_retained_partition_without_blocking_buffered_progress() {
        let budget = ProxyMemoryBudget::new(crate::config::DEFAULT_PROXY_MEMORY_BUDGET_BYTES);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        let first_stream = budget.reservation();
        assert!(first_stream.try_grow(16 * 1024 * 1024, 3));
        assert!(first_stream.finalize_request(deadline));
        first_stream.release_retained_request_for_stream();
        let second_stream = budget.reservation();
        assert!(second_stream.try_grow(16 * 1024 * 1024, 3));
        assert!(second_stream.finalize_request(deadline));
        second_stream.release_retained_request_for_stream();

        let buffered = budget.reservation();
        assert!(buffered.try_grow(16 * 1024 * 1024, 3));
        assert!(buffered.finalize_request(deadline));
        assert_eq!(
            budget.snapshot(),
            (
                144 * 1024 * 1024,
                256 * 1024 * 1024,
                48 * 1024 * 1024,
                64 * 1024 * 1024
            )
        );

        assert!(!buffered.reserve_buffered_response(MAX_BUFFERED_RESPONSE_BYTES, deadline));
        assert!(!buffered.has_buffered_response());
        drop(first_stream);
        assert!(!buffered.reserve_buffered_response(MAX_BUFFERED_RESPONSE_BYTES, deadline));
        assert!(!buffered.has_buffered_response());
        drop(second_stream);
        assert!(buffered.reserve_buffered_response(MAX_BUFFERED_RESPONSE_BYTES, deadline));
        assert!(buffered.has_buffered_response());
    }
}
