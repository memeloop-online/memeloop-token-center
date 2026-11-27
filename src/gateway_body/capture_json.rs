//! Optional first-parse observation of already leased request segments.
//! A credit miss discards this optimization; it never waits on its own tree.
use std::{io, sync::Arc};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::memory::{JsonMemoryScanner, ProxyMemoryBudget, ProxyMemoryReservation};

struct Segment {
    bytes: Bytes,
    consumed: Option<oneshot::Sender<()>>,
}

impl Drop for Segment {
    fn drop(&mut self) {
        // The sender may poll the next input only after this leased segment
        // leaves the reader. The carrier still owns the original allocation.
        self.bytes = Bytes::new();
        if let Some(consumed) = self.consumed.take() {
            let _ = consumed.send(());
        }
    }
}

struct Reader {
    input: mpsc::Receiver<Segment>,
    pending: Option<Segment>,
}

impl io::Read for Reader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|part| part.bytes.is_empty())
        {
            self.pending.take();
        }
        if self.pending.is_none() {
            self.pending = self.input.blocking_recv();
        }
        let Some(part) = self.pending.as_mut() else {
            return Ok(0);
        };
        let count = output.len().min(part.bytes.len());
        output[..count].copy_from_slice(&part.bytes[..count]);
        part.bytes = part.bytes.slice(count..);
        if part.bytes.is_empty() {
            self.pending.take();
        }
        Ok(count)
    }
}

/// Value precedes credit in drop order: a cancelled receiver cannot return the
/// allocation credit before dropping the parsed tree.
pub(crate) struct CapturedJson {
    value: Result<Value, serde_json::Error>,
    credit: Arc<ProxyMemoryReservation>,
    length: usize,
    nodes: usize,
    digest: [u8; 32],
}

impl CapturedJson {
    pub(crate) fn into_value(
        self,
        target: &ProxyMemoryReservation,
        length: usize,
        digest: [u8; 32],
        required_bytes: usize,
        required_nodes: usize,
    ) -> Option<Result<Value, serde_json::Error>> {
        if self.length != length
            || self.digest != digest
            || required_bytes > self.length
            || required_nodes > self.nodes
            || !target.adopt_capture_json(&self.credit)
        {
            return None;
        }
        Some(self.value)
    }
}

struct Active {
    input: mpsc::Sender<Segment>,
    task: tokio::task::JoinHandle<Parsed>,
    // The worker owns another reference until its reader/tree exits. Drop of
    // a cancelled capture therefore cannot invalidate the live allocation.
    credit: Arc<ProxyMemoryReservation>,
}

struct Parsed {
    value: Result<Value, serde_json::Error>,
    credit: Arc<ProxyMemoryReservation>,
}

pub(crate) struct CaptureJson {
    active: Option<Active>,
    pending_budget: Option<Arc<ProxyMemoryBudget>>,
    result: Option<oneshot::Sender<CapturedJson>>,
    scanner: JsonMemoryScanner,
    length: usize,
    hash: blake3::Hasher,
}

impl CaptureJson {
    pub(crate) fn for_request(
        budget: Arc<ProxyMemoryBudget>,
    ) -> (Self, oneshot::Receiver<CapturedJson>) {
        let (result, output) = oneshot::channel();
        (
            Self {
                active: None,
                pending_budget: Some(budget),
                result: Some(result),
                scanner: JsonMemoryScanner::default(),
                length: 0,
                hash: blake3::Hasher::new(),
            },
            output,
        )
    }

    #[cfg(test)]
    pub(crate) fn try_start(
        budget: &ProxyMemoryBudget,
    ) -> Option<(Self, oneshot::Receiver<CapturedJson>)> {
        Self::start(budget, || {})
    }

    #[cfg(test)]
    fn start(
        budget: &ProxyMemoryBudget,
        before_read: impl FnOnce() + Send + 'static,
    ) -> Option<(Self, oneshot::Receiver<CapturedJson>)> {
        let active = Self::start_active(budget, before_read)?;
        let (result, output) = oneshot::channel();
        Some((
            Self {
                active: Some(active),
                pending_budget: None,
                result: Some(result),
                scanner: JsonMemoryScanner::default(),
                length: 0,
                hash: blake3::Hasher::new(),
            },
            output,
        ))
    }

    fn start_active(
        budget: &ProxyMemoryBudget,
        before_read: impl FnOnce() + Send + 'static,
    ) -> Option<Active> {
        let credit = budget.reservation();
        // Only this BufReader allocates scratch. The channel holds a clone of
        // the original leased source, not another payload allocation.
        let scratch = credit.try_reserve_source_json(0, 0)?;
        let (input, receiver) = mpsc::channel(1);
        let worker_credit = credit.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _scratch = scratch;
            before_read();
            let value = super::unique_json::parse_unique_json_reader(io::BufReader::with_capacity(
                64 * 1024,
                Reader {
                    input: receiver,
                    pending: None,
                },
            ));
            Parsed {
                value,
                credit: worker_credit,
            }
        });
        Some(Active {
            input,
            task,
            credit,
        })
    }

    /// Called with an already charged segment, outside carrier/offload locks.
    pub(super) async fn observe(&mut self, segment: super::carrier::LeasedCaptureSegment) {
        let bytes = segment.into_bytes();
        if let Some(budget) = self.pending_budget.take() {
            self.active = Self::start_active(&budget, || {});
            if self.active.is_none() {
                self.result.take();
            }
        }
        let Some(active) = self.active.as_ref() else {
            return;
        };
        let Some(length) = self.length.checked_add(bytes.len()) else {
            self.fallback().await;
            return;
        };
        let nodes = self.scanner.observe(&bytes);
        if !active.credit.try_extend_capture_json(length, nodes) {
            self.fallback().await;
            return;
        }
        self.length = length;
        self.hash.update(&bytes);
        let (consumed, completion) = oneshot::channel();
        if active
            .input
            .send(Segment {
                bytes,
                consumed: Some(consumed),
            })
            .await
            .is_err()
            || completion.await.is_err()
        {
            self.fallback().await;
        }
    }

    pub(crate) async fn fallback(&mut self) -> bool {
        self.pending_budget.take();
        let mut released = false;
        if let Some(active) = self.active.take() {
            released = true;
            drop(active.input);
            // No carrier/offload guard is held. EOF wakes the blocking reader;
            // its partial tree is dropped before the independent credit owner.
            drop(active.task.await);
            drop(active.credit);
        }
        self.result.take();
        released
    }

    pub(crate) async fn finish(mut self, length: u64, digest: &str) {
        let Some(active) = self.active.take() else {
            return;
        };
        drop(active.input);
        let Ok(parsed) = active.task.await else {
            return;
        };
        let actual_digest = self.hash.finalize();
        if u64::try_from(self.length).ok() != Some(length)
            || actual_digest.to_hex().as_str() != digest
        {
            drop(parsed);
            return;
        }
        if let Some(result) = self.result.take() {
            let _ = result.send(CapturedJson {
                value: parsed.value,
                credit: parsed.credit,
                length: self.length,
                nodes: self.scanner.observe(&[]),
                digest: *actual_digest.as_bytes(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::carrier::LeasedCaptureSegment;
    use super::*;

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
    async fn no_scratch_credit_disables_optional_parser_after_the_source_is_charged() {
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

    #[tokio::test]
    async fn actual_shape_credit_moves_once_and_rejects_a_released_request() {
        for rejected in [false, true] {
            let budget = ProxyMemoryBudget::new(1024 * 1024);
            let value = serde_json::json!({"input":"多字节".repeat(4096)});
            let wire = leased(&budget, Bytes::from(serde_json::to_vec(&value).unwrap()));
            let (mut parser, result) = CaptureJson::try_start(&budget).unwrap();
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(wire.clone()))
                .await;
            parser
                .finish(wire.len() as u64, blake3::hash(&wire).to_hex().as_str())
                .await;
            let parsed = result.await.unwrap();
            let donor = parsed.credit.clone();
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
    async fn competing_partial_trees_fallback_without_waiting_on_their_credit() {
        let budget = ProxyMemoryBudget::new(1024 * 1024);
        let wire = leased(
            &budget,
            Bytes::from(format!("{{\"input\":\"{}", "x".repeat(32 * 1024))),
        );
        let (mut a, ra) = CaptureJson::try_start(&budget).unwrap();
        let (mut b, rb) = CaptureJson::try_start(&budget).unwrap();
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
        .expect("partial trees never wait for a permit they own");
        assert!(ra.await.is_err());
        assert!(rb.await.is_err());
        drop(outside);
        drop(wire);
        assert_eq!(budget.snapshot().0, 0);
    }

    #[tokio::test]
    async fn cancelling_capture_keeps_tree_and_segment_credit_until_reader_exits() {
        let budget = Arc::new(ProxyMemoryBudget::new(1024 * 1024));
        let wire = leased(&budget, Bytes::from_static(br#"{"input":"original"}"#));
        let (entered, entry) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let (mut parser, result) = CaptureJson::start(&budget, move || {
            let _ = entered.send(());
            released.recv().unwrap();
        })
        .unwrap();
        entry.await.unwrap();
        let task = tokio::spawn(async move {
            parser
                .observe(LeasedCaptureSegment::from_leased_test_bytes(wire))
                .await;
        });
        // The task must have enqueued the paid segment before cancellation.
        while budget.snapshot().0 <= 2 * 64 * 1024 {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(result);
        assert!(
            budget.snapshot().0 >= 2 * 64 * 1024,
            "paused reader still owns scratch and raw bytes"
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
    async fn duplicate_trailing_and_broken_json_keep_the_original_parser_semantics() {
        for bytes in [br#"{"a":1,"a":2}"#.as_slice(), br#"{"a":1}{}"#, b"{", b"[]"] {
            let budget = ProxyMemoryBudget::new(1024 * 1024);
            let wire = leased(&budget, Bytes::copy_from_slice(bytes));
            let (mut parser, result) = CaptureJson::try_start(&budget).unwrap();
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
