// Library-test controls; Cucumber includes only the shared transport and its own controls.
include!("../tests/support/recovery_object_proxy.rs");

impl RecoveryObjectProxy {
    pub(crate) fn counts(&self) -> HashMap<String, usize> {
        self.state.counts.lock().unwrap().clone()
    }
    pub(crate) fn timings(&self) -> HashMap<String, Vec<u64>> {
        self.state.timings.lock().unwrap().clone()
    }
    pub(crate) fn lose_body_put_ack(&self, enabled: bool) {
        self.state.lose_put_ack.store(enabled, Ordering::SeqCst);
    }
    pub(crate) fn gate_body_put(&self) -> Arc<ObjectReadGate> {
        let gate = Arc::new(ObjectReadGate::default());
        self.state.faults.lock().unwrap().body_put_gate = Some(gate.clone());
        gate
    }
    pub(crate) fn gate_multipart_part(&self) -> Arc<ObjectReadGate> {
        let gate = Arc::new(ObjectReadGate::default());
        self.state.faults.lock().unwrap().part_gate = Some(gate.clone());
        gate
    }
    pub(crate) fn gate_multipart_abort(&self) -> Arc<ObjectReadGate> {
        let gate = Arc::new(ObjectReadGate::default());
        self.state.faults.lock().unwrap().abort_gate = Some(gate.clone());
        gate
    }
    pub(crate) fn gate_get_response_prefix(&self, prefix: &str) -> Arc<ObjectReadGate> {
        let gate = Arc::new(ObjectReadGate::default());
        self.state.faults.lock().unwrap().response_get = Some((prefix.to_owned(), gate.clone()));
        gate
    }
}
