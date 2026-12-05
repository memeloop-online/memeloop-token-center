//! Closed-vocabulary lifecycle evidence. Never format errors or installation inputs.
use super::AppError;
use std::time::Instant;

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Attempt,
    AttemptWindow,
    PrepareWindow,
    PackageWindow,
    ReviewWindow,
    ReviewFinalize,
    StoragePrepare,
    InstallerDownloadVerify,
    CheckpointRead,
    CheckpointPermit,
    CheckpointScan,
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
            Self::AttemptWindow => "attempt_window",
            Self::PrepareWindow => "prepare_window",
            Self::PackageWindow => "package_window",
            Self::ReviewWindow => "review_window",
            Self::ReviewFinalize => "review_finalize",
            Self::StoragePrepare => "storage_prepare",
            Self::InstallerDownloadVerify => "installer_download_verify",
            Self::CheckpointPermit => "checkpoint_permit",
            Self::CheckpointScan => "checkpoint_scan",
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

pub(super) enum Checkpoint {
    Reused,
    Mismatch,
    Computed,
    Persisted,
}

pub(super) fn checkpoint(outcome: Checkpoint, completed_packages: usize) {
    let checkpoint_outcome = match outcome {
        Checkpoint::Reused => "reused",
        Checkpoint::Mismatch => "mismatch",
        Checkpoint::Computed => "computed",
        Checkpoint::Persisted => "persisted",
    };
    tracing::info!(
        checkpoint_outcome,
        completed_packages,
        "plugin installation checkpoint"
    );
}

// A timeout/transport failure cannot prove whether COMMIT was acknowledged.
// Only a typed stale owner or explicit database rejection is conclusive.
pub(super) fn finish_failure(error: &AppError) -> &'static str {
    match error {
        AppError::Conflict(_) => "stale_attempt",
        AppError::DatabaseUnavailable(crate::error::DatabaseFailure::StorageFull) => {
            "database_failed"
        }
        AppError::Internal {
            code: "database_operation_failed",
            facts,
        } if matches!(
            facts.kind,
            Some("database" | "query_cancelled" | "lock_unavailable" | "database_busy")
        ) =>
        {
            "database_failed"
        }
        _ => "result_unconfirmed",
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
pub(super) mod tests {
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
            let mut captured = self.0.lock().unwrap();
            captured.extend_from_slice(bytes);
            // Diagnostic ref only: retain captured test events for a closed-field
            // CI filter. This is not present in the product branch.
            if bytes.ends_with(b"\n")
                && let Ok(path) = std::env::var("MTC_INSTALL_PHASE_RAW_RECEIPT")
                && let Some(line) = captured
                    .split(|byte| *byte == b'\n')
                    .rev()
                    .find(|line| !line.is_empty())
                && let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
            {
                let thread = std::thread::current();
                let _ = writeln!(
                    file,
                    "{}\t{}",
                    thread.name().unwrap_or("unknown"),
                    String::from_utf8_lossy(line)
                );
            }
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

    pub(crate) fn capture() -> (impl tracing::Subscriber + Send + Sync, Arc<Mutex<Vec<u8>>>) {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(Capture(bytes.clone()))
            .finish();
        (subscriber, bytes)
    }

    #[test]
    fn companion_protocol_discards_untrusted_lines_and_retains_attempt_correlation() {
        let (subscriber, bytes) = capture();
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                "plugin_installation",
                attempt_id = "019b0000-0000-7000-8000-000000000001",
                initial_completed_packages = 0
            );
            let _entered = span.enter();
            companion_line(
                b"MTC_DIAGNOSTIC_FINAL_FSYNC_START",
                std::time::Duration::from_millis(7),
            );
            companion_line(
                b"private-path credential upstream-response",
                std::time::Duration::ZERO,
            );
            checkpoint(Checkpoint::Persisted, 1);
        });
        let text = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        assert!(text.contains("installer_final_directory_fsync"));
        assert!(text.contains("elapsed_ms=7"));
        assert!(text.contains("019b0000-0000-7000-8000-000000000001"));
        assert!(text.contains("checkpoint_outcome=\"persisted\" completed_packages=1"));
        assert!(!text.contains("private-path"));
        assert!(!text.contains("credential"));
    }

    #[test]
    fn finish_distinguishes_stale_database_rejection_and_unconfirmed_commit() {
        assert_eq!(
            finish_failure(&AppError::Conflict("private".into())),
            "stale_attempt"
        );
        assert_eq!(
            finish_failure(&AppError::internal_kind(
                "database_operation_failed",
                "database"
            )),
            "database_failed"
        );
        assert_eq!(
            finish_failure(&AppError::internal_kind("database_operation_failed", "io")),
            "result_unconfirmed"
        );
        assert_eq!(
            finish_failure(&AppError::DatabaseUnavailable(
                crate::error::DatabaseFailure::Unavailable
            )),
            "result_unconfirmed"
        );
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
            for outcome in [
                Checkpoint::Reused,
                Checkpoint::Mismatch,
                Checkpoint::Computed,
                Checkpoint::Persisted,
            ] {
                checkpoint(outcome, 1);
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
            "checkpoint_outcome=\"reused\"",
            "checkpoint_outcome=\"mismatch\"",
            "checkpoint_outcome=\"computed\"",
            "checkpoint_outcome=\"persisted\"",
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

#[cfg(test)]
mod timeout_tests {
    use super::*;
    use tracing::instrument::WithSubscriber;

    #[tokio::test(start_paused = true)]
    async fn shared_review_window_reports_deadline_and_drops_owned_phase() {
        let (subscriber, bytes) = super::tests::capture();
        let result = super::super::bounded_install_phase(
            Phase::ReviewWindow,
            super::super::STORAGE_DEADLINE,
            observe(
                Phase::RuntimeLoad,
                std::future::pending::<Result<(), AppError>>(),
            ),
        )
        .with_subscriber(subscriber)
        .await;
        assert!(matches!(result, Err(AppError::Capacity { .. })));
        let output = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        assert!(
            output
                .lines()
                .any(|line| line.contains("phase=\"review_window\"")
                    && line.contains("outcome=\"timeout\""))
        );
        assert!(
            output
                .lines()
                .any(|line| line.contains("phase=\"runtime_load\"")
                    && line.contains("outcome=\"cancelled\""))
        );
    }
}

// Diagnostic companion protocol is closed and bounded by the parent reader.
// Never forward arbitrary stderr, package names, or paths.
pub(super) fn companion_line(line: &[u8], elapsed: std::time::Duration) {
    let event = match line {
        b"MTC_DIAGNOSTIC_FINAL_FSYNC_START" => "start",
        b"MTC_DIAGNOSTIC_FINAL_FSYNC_SUCCESS" => "success",
        b"MTC_DIAGNOSTIC_FINAL_FSYNC_FAILURE" => "failure",
        _ => return,
    };
    tracing::info!(
        phase = "installer_final_directory_fsync",
        elapsed_ms = elapsed.as_millis().min(u64::MAX as u128) as u64,
        event,
        "plugin installation diagnostic"
    );
}
