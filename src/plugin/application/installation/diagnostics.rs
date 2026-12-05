//! Closed-vocabulary lifecycle evidence. Never format errors or installation inputs.
use super::AppError;
use std::time::Instant;

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Attempt,
    StoragePrepare,
    InstallerDownloadVerify,
    CheckpointRead,
    CheckpointWrite,
    RetainSelection,
    RetainCopy,
    RuntimeLoad,
    GrantValidation,
    BaseValidation,
    LeaseRenew,
    FinishDb,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Attempt => "attempt",
            Self::StoragePrepare => "storage_prepare",
            Self::InstallerDownloadVerify => "installer_download_verify",
            Self::CheckpointRead => "checkpoint_read",
            Self::CheckpointWrite => "checkpoint_write",
            Self::RetainSelection => "retain_selection",
            Self::RetainCopy => "retain_copy",
            Self::RuntimeLoad => "runtime_load",
            Self::GrantValidation => "grant_validation",
            Self::BaseValidation => "base_validation",
            Self::LeaseRenew => "lease_renew",
            Self::FinishDb => "finish_db",
        }
    }
}

pub(super) struct Observation {
    phase: Phase,
    started: Instant,
    finished: bool,
}

impl Observation {
    pub(super) fn start(phase: Phase) -> Self {
        tracing::info!(
            phase = phase.name(),
            event = "start",
            "plugin installation lifecycle"
        );
        Self {
            phase,
            started: Instant::now(),
            finished: false,
        }
    }

    fn finish(&mut self, outcome: &'static str, category: &'static str) {
        self.finished = true;
        tracing::info!(
            phase = self.phase.name(),
            event = "finish",
            outcome,
            category,
            elapsed_ms = self.started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            "plugin installation lifecycle"
        );
    }

    pub(super) fn result<T>(&mut self, result: &Result<T, AppError>) {
        match result {
            Ok(_) => self.finish("success", "ok"),
            Err(error) => self.finish("failure", error.diagnostic_category()),
        }
    }

    pub(super) fn deadline(&mut self) {
        self.finish("timeout", "deadline");
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("cancelled", "future_dropped");
        }
    }
}

pub(super) async fn observe<T>(
    phase: Phase,
    work: impl std::future::Future<Output = Result<T, AppError>>,
) -> Result<T, AppError> {
    let mut observation = Observation::start(phase);
    let result = work.await;
    observation.result(&result);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Write,
        sync::{Arc, Mutex},
    };
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for Capture {
        type Writer = Self;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn fixed_phase_terminal_records_never_format_private_error_contents() {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(Capture(bytes.clone()))
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let phases = [
                Phase::Attempt,
                Phase::StoragePrepare,
                Phase::InstallerDownloadVerify,
                Phase::CheckpointRead,
                Phase::CheckpointWrite,
                Phase::RetainSelection,
                Phase::RetainCopy,
                Phase::RuntimeLoad,
                Phase::GrantValidation,
                Phase::BaseValidation,
                Phase::LeaseRenew,
                Phase::FinishDb,
            ];
            for phase in phases {
                Observation::start(phase).result(&Err::<(), _>(AppError::Conflict(
                    "private-path credential upstream-response manifest client-controlled".into(),
                )));
            }
            Observation::start(Phase::FinishDb).result(&Ok::<(), AppError>(()));
            Observation::start(Phase::FinishDb).deadline();
            drop(Observation::start(Phase::InstallerDownloadVerify));
        });
        let output = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        assert_eq!(output.matches("event=\"start\"").count(), 15);
        assert_eq!(output.matches("event=\"finish\"").count(), 15);
        assert_eq!(output.matches("elapsed_ms=").count(), 15);
        assert_eq!(output.matches("category=\"conflict\"").count(), 12);
        for expected in [
            "outcome=\"success\"",
            "outcome=\"failure\"",
            "outcome=\"timeout\"",
            "outcome=\"cancelled\"",
        ] {
            assert!(
                output.contains(expected),
                "missing fixed outcome {expected}"
            );
        }
        for private in [
            "private-path",
            "credential",
            "upstream-response",
            "manifest",
            "client-controlled",
        ] {
            assert!(!output.contains(private));
        }
    }
}
