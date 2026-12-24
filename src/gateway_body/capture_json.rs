//! Optional, explicitly charged RAM snapshot for the original first parser.
//! No blocking task exists until every input byte has arrived.
use std::{io, sync::Arc};

use serde_json::Value;
use tokio::sync::oneshot;

use super::memory::{
    ArchiveOutputMemory, JsonMemoryScanner, ProxyMemoryBudget, ProxyMemoryReservation,
};

const PAGE_BYTES: usize = 64 * 1024;

struct Page {
    bytes: Vec<u8>,
    _credit: ArchiveOutputMemory,
}

#[derive(Default)]
struct Snapshot {
    pages: Vec<Page>,
    index_credit: Option<ArchiveOutputMemory>,
}

impl Snapshot {
    fn matches(&self, length: usize, nodes: usize, digest: &[u8; 32]) -> bool {
        let mut actual_length = 0usize;
        let mut hash = blake3::Hasher::new();
        let mut scanner = JsonMemoryScanner::default();
        for page in &self.pages {
            let Some(next) = actual_length.checked_add(page.bytes.len()) else {
                return false;
            };
            actual_length = next;
            hash.update(&page.bytes);
            scanner.observe(&page.bytes);
        }
        actual_length == length
            && scanner.observe(&[]) == nodes
            && hash.finalize().as_bytes() == digest
    }

    fn append(&mut self, mut bytes: &[u8], memory: &Arc<ProxyMemoryReservation>) -> bool {
        while !bytes.is_empty() {
            if self
                .pages
                .last()
                .is_none_or(|page| page.bytes.len() == PAGE_BYTES)
            {
                if self.pages.len() == self.pages.capacity() {
                    let Some(capacity) = self.pages.capacity().max(1).checked_mul(2) else {
                        return false;
                    };
                    let Some(index_bytes) = capacity.checked_mul(std::mem::size_of::<Page>())
                    else {
                        return false;
                    };
                    let Some(index_credit) = memory.try_reserve_archive_output(index_bytes) else {
                        return false;
                    };
                    // Charge both old and new index allocations during the move.
                    let mut replacement = Vec::with_capacity(capacity);
                    replacement.extend(std::mem::take(&mut self.pages));
                    self.pages = replacement;
                    self.index_credit = Some(index_credit);
                }
                let capacity = bytes.len().min(PAGE_BYTES);
                let Some(credit) = memory.try_reserve_archive_output(capacity) else {
                    return false;
                };
                self.pages.push(Page {
                    bytes: Vec::with_capacity(capacity),
                    _credit: credit,
                });
            }
            let page = self.pages.last_mut().unwrap();
            let count = bytes.len().min(PAGE_BYTES - page.bytes.len());
            let required = page.bytes.len() + count;
            if required > page.bytes.capacity() {
                let capacity = required
                    .max(page.bytes.capacity().saturating_mul(2))
                    .min(PAGE_BYTES);
                let Some(credit) = memory.try_reserve_archive_output(capacity) else {
                    return false;
                };
                // Tiny frames grow one tail geometrically, rather than creating
                // one allocation/index per frame. Old and new capacity overlap
                // only while both explicit credits are held.
                let mut replacement = Vec::with_capacity(capacity);
                replacement.extend_from_slice(&page.bytes);
                *page = Page {
                    bytes: replacement,
                    _credit: credit,
                };
            }
            page.bytes.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
        }
        true
    }

    fn into_reader(self) -> Reader {
        Reader {
            pages: self.pages.into_iter(),
            pending: None,
            offset: 0,
            _index_credit: self.index_credit,
        }
    }
}

struct Reader {
    pages: std::vec::IntoIter<Page>,
    pending: Option<Page>,
    offset: usize,
    _index_credit: Option<ArchiveOutputMemory>,
}

impl io::Read for Reader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.pending.is_none() {
            self.pending = self.pages.next();
            self.offset = 0;
        }
        let Some(page) = self.pending.as_ref() else {
            return Ok(0);
        };
        let count = output.len().min(page.bytes.len() - self.offset);
        output[..count].copy_from_slice(&page.bytes[self.offset..self.offset + count]);
        self.offset += count;
        if self.offset == page.bytes.len() {
            // Release each consumed page and its charge before the next page.
            self.pending.take();
            self.offset = 0;
        }
        Ok(count)
    }
}

/// Value precedes credit in drop order, including cancelled task outputs.
struct ParsedJson {
    value: Result<Value, serde_json::Error>,
    credit: Arc<ProxyMemoryReservation>,
    length: usize,
    nodes: usize,
    digest: [u8; 32],
}

enum CapturedJsonStorage {
    /// A small single-page request is needed again as soon as routing completes.
    /// Keep its already charged tree in place instead of registering and replaying it.
    Retained(ParsedJson),
    Revocable {
        slot: Arc<super::memory::pressure::RevocableSlot<ParsedJson>>,
        _registration: super::memory::pressure::Registration,
    },
}

pub(crate) struct CapturedJson {
    storage: CapturedJsonStorage,
}

impl CapturedJson {
    /// Only an unchanged value from this exact spool can be reconstructed
    /// after revocation. Keep single-page values unless another replay
    /// is already waiting for memory at park time; larger values stay
    /// revocable so memory pressure can reclaim them during the wait.
    pub(crate) fn park(
        value: Value,
        credit: Arc<ProxyMemoryReservation>,
        source: &super::request_spool::RequestSpool,
    ) -> Option<Self> {
        let parsed = ParsedJson {
            value: Ok(value),
            credit,
            length: source.len(),
            nodes: source.json_nodes(),
            digest: source.digest(),
        };
        if source.len() <= PAGE_BYTES {
            // Dropping the charge wakes a replay before the routing wait.
            if parsed.credit.should_yield_json(parsed.length, parsed.nodes) {
                return None;
            }
            return Some(Self {
                storage: CapturedJsonStorage::Retained(parsed),
            });
        }
        let budget = parsed.credit.shared_budget();
        Self::register(&budget, parsed, None)
    }

    fn register(
        budget: &ProxyMemoryBudget,
        parsed: ParsedJson,
        previous: Option<u64>,
    ) -> Option<Self> {
        let slot = Arc::new(super::memory::pressure::RevocableSlot::new(parsed));
        let erased: Arc<dyn super::memory::pressure::Revocable> = slot.clone();
        let registration = match previous {
            Some(epoch) => budget.register_snapshot_at_epoch(&erased, epoch),
            None => budget.register_snapshot(&erased),
        }?;
        budget.snapshot_epoch_live(&registration).then_some(Self {
            storage: CapturedJsonStorage::Revocable {
                slot,
                _registration: registration,
            },
        })
    }

    pub(crate) fn into_value(
        self,
        target: &ProxyMemoryReservation,
        length: usize,
        digest: [u8; 32],
        required_bytes: usize,
        required_nodes: usize,
    ) -> Option<Result<Value, serde_json::Error>> {
        let parsed = match self.storage {
            CapturedJsonStorage::Retained(parsed) => parsed,
            CapturedJsonStorage::Revocable { slot, .. } => slot.take()?,
        };
        if parsed.length != length
            || parsed.digest != digest
            || required_bytes > parsed.length
            || required_nodes > parsed.nodes
            || !target.adopt_capture_json(&parsed.credit)
        {
            return None;
        }
        Some(parsed.value)
    }
}

struct Active {
    snapshot: Snapshot,
    scratch: Option<ArchiveOutputMemory>,
    credit: Arc<ProxyMemoryReservation>,
}

pub(crate) struct CaptureJson {
    active: Option<Arc<super::memory::pressure::RevocableSlot<Active>>>,
    registration: Option<super::memory::pressure::Registration>,
    budget: Arc<ProxyMemoryBudget>,
    pending_budget: Option<Arc<ProxyMemoryBudget>>,
    result: Option<oneshot::Sender<CapturedJson>>,
    scanner: JsonMemoryScanner,
    length: usize,
}

impl CaptureJson {
    pub(crate) fn for_request(
        budget: Arc<ProxyMemoryBudget>,
    ) -> (Box<Self>, oneshot::Receiver<CapturedJson>) {
        let (result, output) = oneshot::channel();
        (
            Box::new(Self {
                active: None,
                registration: None,
                budget: budget.clone(),
                pending_budget: Some(budget),
                result: Some(result),
                scanner: JsonMemoryScanner::default(),
                length: 0,
            }),
            output,
        )
    }

    fn start_active(budget: &ProxyMemoryBudget) -> Active {
        Active {
            snapshot: Snapshot::default(),
            scratch: None,
            credit: budget.speculative_reservation(),
        }
    }

    #[cfg(test)]
    fn start_for_test(budget: &ProxyMemoryBudget) -> (Box<Self>, oneshot::Receiver<CapturedJson>) {
        let active = Self::start_active(budget);
        let (result, output) = oneshot::channel();
        (
            Box::new(Self {
                active: Some(Arc::new(super::memory::pressure::RevocableSlot::new(
                    active,
                ))),
                registration: None,
                budget: budget.reservation().shared_budget(),
                pending_budget: None,
                result: Some(result),
                scanner: JsonMemoryScanner::default(),
                length: 0,
            }),
            output,
        )
    }

    /// The source allocation is already charged. The snapshot is an explicit
    /// separate allocation, so it does not pin that source's raw/retained lease.
    pub(super) async fn observe(&mut self, segment: super::carrier::LeasedCaptureSegment) {
        let bytes = segment.into_bytes();
        if let Some(budget) = self.pending_budget.take() {
            self.active = Some(Arc::new(super::memory::pressure::RevocableSlot::new(
                Self::start_active(&budget),
            )));
            if let Some(slot) = &self.active {
                let erased: Arc<dyn super::memory::pressure::Revocable> = slot.clone();
                self.registration = budget.register_snapshot(&erased);
                if self.registration.is_none() {
                    self.active.take();
                }
            }
            if self.active.is_none() {
                self.result.take();
            }
        }
        if self
            .registration
            .as_ref()
            .is_some_and(|registration| !self.budget.snapshot_epoch_live(registration))
        {
            self.fallback().await;
            return;
        }
        let Some(slot) = self.active.clone() else {
            return;
        };
        let Some(length) = self.length.checked_add(bytes.len()) else {
            self.fallback().await;
            return;
        };
        let nodes = self.scanner.observe(&bytes);
        // Keep the entire slot critical section in a synchronous scope. Even
        // error paths cannot carry its non-Send guard into fallback's future.
        let accepted = (|| {
            let mut state = slot.lock()?;
            let active = state.as_mut()?;
            if length > PAGE_BYTES && active.scratch.is_none() {
                active.scratch = Some(active.credit.try_reserve_archive_output(PAGE_BYTES)?);
            }
            Some(
                active.credit.try_extend_capture_json(length, nodes)
                    && active.snapshot.append(&bytes, &active.credit),
            )
        })()
        .unwrap_or(false);
        if !accepted {
            self.fallback().await;
            return;
        }
        self.length = length;
    }

    pub(crate) async fn fallback(&mut self) -> bool {
        self.pending_budget.take();
        // No worker/tree exists before EOF. Drop copied pages before their
        // envelope and immediately resume the original source's admission.
        let released = self.active.take().is_some();
        self.result.take();
        released
    }

    /// EOF arrived before the first page filled. Borrow the carrier's paid
    /// slice synchronously; only the parsed tree survives this call.
    pub(super) fn finish_resident(&mut self, bytes: &[u8], digest: [u8; 32]) {
        let Some(epoch) = self.budget.idle_snapshot_epoch() else {
            return;
        };
        let Some(result) = self.result.take() else {
            return;
        };
        let credit = self.budget.speculative_reservation();
        let nodes = self.scanner.observe(bytes);
        if !credit.try_extend_capture_json(bytes.len(), nodes) {
            return;
        }
        let parsed = ParsedJson {
            value: super::unique_json::parse_unique_json_slice(bytes),
            credit,
            length: bytes.len(),
            nodes,
            digest,
        };
        self.publish(result, parsed, Some(epoch));
    }

    pub(crate) async fn finish(self: Box<Self>, length: u64, digest: &str) {
        self.finish_with(length, digest, || {}).await;
    }

    async fn finish_with(
        mut self: Box<Self>,
        length: u64,
        digest: &str,
        before_parse: impl FnOnce() + Send + 'static,
    ) {
        let Some(active_slot) = self.active.take() else {
            return;
        };
        // Validate the copied pages against the carrier itself in snapshot.matches.
        let Ok(actual_digest) = blake3::Hash::from_hex(digest) else {
            return;
        };
        if u64::try_from(self.length).ok() != Some(length) {
            return;
        }
        let Some(result) = self.result.take() else {
            return;
        };
        let length = self.length;
        let nodes = self.scanner.observe(&[]);
        // All input is already present and paid. This CPU task cannot wait for
        // network input, object reads, offload locks or another memory permit.
        let registration = self.registration.take();
        let task = tokio::task::spawn_blocking(move || {
            // Queued blocking work keeps the original slot registered. Only
            // actual CPU execution removes the payload from revocation.
            let active = active_slot.take()?;
            let Active {
                snapshot,
                scratch: _scratch,
                credit,
            } = active;
            before_parse();
            if !snapshot.matches(length, nodes, actual_digest.as_bytes()) {
                return None;
            }
            let value = if let [page] = snapshot.pages.as_slice() {
                // The capture already owns contiguous bytes. Parse them in place
                // instead of allocating a second full page for the reader.
                super::unique_json::parse_unique_json_slice(&page.bytes)
            } else {
                super::unique_json::parse_unique_json_reader(io::BufReader::with_capacity(
                    PAGE_BYTES,
                    snapshot.into_reader(),
                ))
            };
            Some((
                ParsedJson {
                    value,
                    credit,
                    length,
                    nodes,
                    digest: *actual_digest.as_bytes(),
                },
                registration,
            ))
        });
        if let Ok(Some((parsed, previous))) = task.await {
            self.publish(result, parsed, previous.as_ref().map(|r| r.epoch));
        }
    }

    fn publish(
        &self,
        result: oneshot::Sender<CapturedJson>,
        parsed: ParsedJson,
        previous: Option<u64>,
    ) {
        if let Some(captured) = CapturedJson::register(&self.budget, parsed, previous) {
            let _ = result.send(captured);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::carrier::LeasedCaptureSegment;
    use super::*;
    use bytes::Bytes;

    fn leased(budget: &ProxyMemoryBudget, bytes: Bytes) -> Bytes {
        struct Leased {
            bytes: Bytes,
            _credit: tokio::sync::OwnedSemaphorePermit,
        }
        impl AsRef<[u8]> for Leased {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        let credit = budget.try_reserve_ingress_bytes(bytes.len()).unwrap();
        Bytes::from_owner(Leased {
            bytes,
            _credit: credit,
        })
    }

    #[tokio::test]
    async fn exhausted_source_budget_disables_optional_parser_after_ingress() {
        let budget = Arc::new(ProxyMemoryBudget::new(64 * 1024));
        let (mut parser, result) = CaptureJson::for_request(budget.clone());
        assert_eq!(
            budget.snapshot().0,
            0,
            "no parser credit is taken ahead of ingress"
        );
        let wire = leased(&budget, Bytes::from_static(br#"{"input":"original"}"#));
        parser
            .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
            .await;
        parser
            .finish(wire.len() as u64, blake3::hash(&wire).to_hex().as_str())
            .await;
        assert!(result.await.is_err());
        assert_eq!(budget.snapshot().0, 64 * 1024);
        drop(wire);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn queued_eof_parser_remains_revocable_until_its_blocking_closure_actually_runs() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let budget = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
            let (occupied, entered) = oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                occupied.send(()).unwrap();
                released.recv().unwrap();
            });
            entered.await.unwrap();
            let wire = leased(&budget, Bytes::from_static(br#"{"input":"queued"}"#));
            let (mut parser, result) = CaptureJson::for_request(budget.clone());
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
                .await;
            let length = wire.len() as u64;
            let digest = blake3::hash(&wire).to_hex().to_string();
            drop(wire);
            let mut finish = Box::pin(parser.finish(length, &digest));
            // Polling this exact future to Pending proves spawn_blocking has
            // queued the work behind the occupied thread before pressure.
            std::future::poll_fn(|context| {
                use std::future::Future;
                assert!(finish.as_mut().poll(context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let required = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                budget.temporary_wait(1024 * 1024, 1),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(budget.snapshot().0, 1024 * 1024);
            release.send(()).unwrap();
            blocker.await.unwrap();
            finish.await;
            assert!(result.await.is_err());
            drop(required);
            assert_eq!(budget.snapshot().0, 0);
        });
    }

    #[test]
    fn resident_result_cannot_outlive_pressure_during_parse() {
        let budget = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let (mut parser, mut result) = CaptureJson::for_request(budget.clone());
        let epoch = budget.idle_snapshot_epoch();
        let credit = budget.speculative_reservation();
        assert!(credit.try_extend_capture_json(2, 1));
        let parsed = ParsedJson {
            value: Ok(serde_json::json!({})),
            length: 2,
            digest: *blake3::hash(b"{}").as_bytes(),
            nodes: 1,
            credit,
        };
        assert!(budget.try_reserve_ingress_bytes(1024 * 1024).is_none());
        assert_ne!(epoch, budget.idle_snapshot_epoch());
        let sender = parser.result.take().unwrap();
        parser.publish(sender, parsed, epoch);
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[test]
    fn resident_tail_parses_with_no_snapshot_page_and_releases_credit() {
        for wire in [br#"{"a":1}"#.as_slice(), br#"{"a":1,"a":2}"#] {
            let budget = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
            let (mut parser, mut result) = CaptureJson::for_request(budget.clone());
            let digest = *blake3::hash(wire).as_bytes();
            parser.finish_resident(wire, digest);
            assert!(parser.active.is_none());
            let memory = budget.reservation();
            let parsed = result
                .try_recv()
                .unwrap()
                .into_value(&memory, wire.len(), digest, wire.len(), 0)
                .unwrap();
            assert_eq!(parsed.is_ok(), wire == br#"{"a":1}"#);
            drop(parsed);
            drop(memory);
            assert_eq!(budget.snapshot().0, 0);
        }
    }

    #[tokio::test]
    async fn parked_single_page_json_moves_its_charge_without_a_revocable_slot() {
        let budget = ProxyMemoryBudget::gateway(1024 * 1024);
        let admission =
            crate::gateway_body::request_spool::RequestSpoolAdmission::new(std::env::temp_dir());
        let value = serde_json::json!({"input": "x".repeat(1024)});
        let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
        assert!(wire.len() <= PAGE_BYTES);
        let source = admission
            .capture(
                axum::body::Body::from(wire.clone()),
                wire.len(),
                Some(wire.len()),
            )
            .await
            .unwrap();
        let credit = budget.reservation();
        assert!(credit.try_reserve_json(&wire));
        let used = budget.snapshot().0;
        let parked = CapturedJson::park(value.clone(), credit, &source).unwrap();
        assert!(matches!(&parked.storage, CapturedJsonStorage::Retained(_)));
        assert_eq!(budget.snapshot().0, used);

        let target = budget.reservation();
        let restored = parked
            .into_value(&target, source.len(), source.digest(), 0, 0)
            .unwrap()
            .unwrap();
        assert_eq!(restored, value);
        assert_eq!(budget.snapshot().0, used);
        assert!(target.covers_json_shape(wire.len(), source.json_nodes()));
        drop((restored, target, source));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn parked_multi_page_json_remains_revocable() {
        let budget = ProxyMemoryBudget::gateway(2 * 1024 * 1024);
        let admission =
            crate::gateway_body::request_spool::RequestSpoolAdmission::new(std::env::temp_dir());
        let value = serde_json::json!({"input": "x".repeat(PAGE_BYTES)});
        let wire = Bytes::from(serde_json::to_vec(&value).unwrap());
        assert!(wire.len() > PAGE_BYTES);
        let source = admission
            .capture(
                axum::body::Body::from(wire.clone()),
                wire.len(),
                Some(wire.len()),
            )
            .await
            .unwrap();
        let credit = budget.reservation();
        assert!(credit.try_reserve_json(&wire));
        let parked = CapturedJson::park(value, credit, &source).unwrap();
        assert!(matches!(
            &parked.storage,
            CapturedJsonStorage::Revocable { .. }
        ));
        drop((parked, source));
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn actual_shape_credit_moves_once_and_rejects_a_released_request() {
        for (bytes, rejected) in [
            (PAGE_BYTES, false),
            (PAGE_BYTES + 1, false),
            (PAGE_BYTES, true),
        ] {
            let budget = ProxyMemoryBudget::new(1024 * 1024);
            let overhead = br#"{"input":""}"#.len();
            let value = serde_json::json!({"input":"x".repeat(bytes - overhead)});
            let wire = leased(&budget, Bytes::from(serde_json::to_vec(&value).unwrap()));
            assert_eq!(wire.len(), bytes);
            let (mut parser, result) = CaptureJson::start_for_test(&budget);
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
                .await;
            assert_eq!(
                parser
                    .active
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .scratch
                    .is_some(),
                bytes > PAGE_BYTES
            );
            parser
                .finish(wire.len() as u64, blake3::hash(&wire).to_hex().as_str())
                .await;
            let parsed = result.await.unwrap();
            let CapturedJsonStorage::Revocable { slot, .. } = &parsed.storage else {
                panic!("the initial capture result must remain revocable");
            };
            let donor = slot.lock().unwrap().as_ref().unwrap().credit.clone();
            let target = budget.reservation();
            if rejected {
                target.release_rejected_request();
            }
            let result =
                parsed.into_value(&target, wire.len(), *blake3::hash(&wire).as_bytes(), 0, 0);
            if rejected {
                assert!(result.is_none());
            } else {
                assert_eq!(result.unwrap().unwrap(), value);
                assert!(target.covers_json_shape(wire.len(), 1));
                assert!(
                    !budget.reservation().adopt_capture_json(&donor),
                    "the same credit cannot move twice"
                );
            }
            drop(donor);
            drop(target);
            drop(wire);
            assert_eq!(budget.snapshot().0, 0);
        }
    }

    #[tokio::test]
    async fn competing_snapshots_fallback_without_waiting_on_their_credit() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let wire = leased(
            &budget,
            Bytes::from(format!("{{\"input\":\"{}", "x".repeat(32 * 1024))),
        );
        let (mut a, ra) = CaptureJson::start_for_test(&budget);
        let (mut b, rb) = CaptureJson::start_for_test(&budget);
        a.observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
            .await;
        b.observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
            .await;
        let available = budget.snapshot().1 - budget.snapshot().0;
        let outside = budget.try_reserve_ingress_bytes(available).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                a.observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone())),
                b.observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
            );
            a.finish(0, "").await;
            b.finish(0, "").await;
        })
        .await
        .expect("snapshots never wait for a permit they own");
        assert!(ra.await.is_err());
        assert!(rb.await.is_err());
        drop(outside);
        drop(wire);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn cancelling_eof_cpu_task_keeps_snapshot_and_json_credit_until_it_exits() {
        let budget = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let wire = leased(&budget, Bytes::from_static(br#"{"input":"original"}"#));
        let (mut parser, result) = CaptureJson::start_for_test(&budget);
        parser
            .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
            .await;
        let length = wire.len() as u64;
        let digest = blake3::hash(&wire).to_hex().to_string();
        drop(wire);
        let (entered, entry) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            parser
                .finish_with(length, &digest, move || {
                    let _ = entered.send(());
                    released.recv().unwrap();
                })
                .await;
        });
        entry.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(result);
        assert!(
            budget.snapshot().0 > 0,
            "CPU worker still owns the snapshot and JSON credit"
        );
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while budget.snapshot().0 != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn one_byte_frames_and_long_escapes_use_bounded_pages_and_account_peak_capacity() {
        let budget = ProxyMemoryBudget::new(4 * 1024 * 1024);
        let value = serde_json::json!({"input":"\n\\\"多字节".repeat(4096)});
        let wire = leased(&budget, Bytes::from(serde_json::to_vec(&value).unwrap()));
        let (mut parser, result) = CaptureJson::start_for_test(&budget);
        let mut peak = budget.snapshot().0;
        for index in 0..wire.len() {
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(
                    wire.slice(index..index + 1),
                ))
                .await;
            peak = peak.max(budget.snapshot().0);
            assert!(parser.active.is_some(), "fixture has enough real credit");
        }
        {
            let slot = parser.active.as_ref().unwrap();
            let state = slot.lock().unwrap();
            let active = state.as_ref().unwrap();
            assert_eq!(active.snapshot.pages.len(), wire.len().div_ceil(PAGE_BYTES));
            let snapshot_capacity = active
                .snapshot
                .pages
                .iter()
                .map(|page| page.bytes.capacity())
                .sum::<usize>()
                + active.snapshot.pages.capacity() * std::mem::size_of::<Page>();
            assert_eq!(active.scratch.is_some(), wire.len() > PAGE_BYTES);
            let minimum = active.credit.request_json_reserved_bytes()
                + snapshot_capacity
                + usize::from(active.scratch.is_some()) * PAGE_BYTES;
            assert!(budget.snapshot().0 >= minimum);
            assert!(peak <= budget.snapshot().1);
        }
        parser
            .finish(wire.len() as u64, blake3::hash(&wire).to_hex().as_str())
            .await;
        let parsed = result.await.unwrap();
        let target = budget.reservation();
        assert_eq!(
            parsed
                .into_value(&target, wire.len(), *blake3::hash(&wire).as_bytes(), 0, 0)
                .unwrap()
                .unwrap(),
            value
        );
        drop(target);
        drop(wire);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn snapshot_must_match_the_carrier_even_at_equal_length() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let wire = leased(&budget, Bytes::from_static(b"[]"));
        let (mut parser, result) = CaptureJson::start_for_test(&budget);
        parser
            .observe(LeasedCaptureSegment::from_leased_test_bytes(wire))
            .await;
        parser
            .finish(2, blake3::hash(b"{}").to_hex().as_str())
            .await;
        assert!(result.await.is_err());
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn duplicate_trailing_and_broken_json_keep_the_original_parser_semantics() {
        for bytes in [br#"{"a":1,"a":2}"#.as_slice(), br#"{"a":1}{}"#, b"{", b"[]"] {
            let budget = ProxyMemoryBudget::new(1024 * 1024);
            let wire = leased(&budget, Bytes::copy_from_slice(bytes));
            let (mut parser, result) = CaptureJson::start_for_test(&budget);
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
                .await;
            parser
                .finish(wire.len() as u64, blake3::hash(&wire).to_hex().as_str())
                .await;
            let parsed = result.await.unwrap();
            let target = budget.reservation();
            let actual = parsed
                .into_value(&target, wire.len(), *blake3::hash(&wire).as_bytes(), 0, 0)
                .unwrap();
            assert_eq!(
                actual.is_ok(),
                super::super::unique_json::parse_unique_json(bytes).is_ok()
            );
            drop(actual);
            drop(target);
            drop(wire);
            assert_eq!(budget.snapshot().0, 0);
        }
    }
}
