//! Opt-in capped global incremental delivery of already captured history.
//! The existing queue cannot filter session events before LIMIT. This process
//! therefore makes no session-only claim and never captures/backfills sources.
use std::time::Duration;

use super::{
    ClickHouse, HistoryError,
    migration::{ExportFailure, ExportReport},
};
use crate::{config::Config, db::Database};
use serde_json::{Value, json};

pub(super) async fn command(
    config: &Config,
    enabled: bool,
    page_size: i64,
) -> Result<Value, HistoryError> {
    if !enabled {
        return Ok(json!({"enabled": false, "scope": "capped_global_incremental_history"}));
    }
    if !(1..=64).contains(&page_size) {
        return Err(HistoryError::Invalid("delivery page size must be 1..64"));
    }
    if !config.database_url.starts_with("postgres") {
        return Err(HistoryError::Invalid(
            "incremental delivery requires PostgreSQL",
        ));
    }
    // Connect only; the existing exporter validates target authority. No migrations or broad Worker.
    let database = Database::connect_with_max(&config.database_url, 1)
        .await?
        .history_delivery_pool()
        .with_archive(crate::archive::ArchiveStore::from_config(config).await?);
    let lease = database.history_delivery_pool();
    let client = ClickHouse::from_env_role(
        database
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        "WRITER",
    )?
    .ok_or(HistoryError::Invalid("MTC_REQUEST_HISTORY_URL is required"))?;
    run_until(&database, &lease, &client, page_size, shutdown_signal()).await;
    lease.close().await;
    database.close().await;
    Ok(json!({"enabled": true, "stopped": true, "scope": "capped_global_incremental_history"}))
}

/// Shared production loop; shutdown is observed between bounded batches.
pub(crate) async fn run_until(
    database: &Database,
    lease: &Database,
    client: &ClickHouse,
    page_size: i64,
    shutdown: impl Future,
) {
    run_batches(page_size, shutdown, |size| {
        super::migration::export_batch(database, lease, client, size)
    })
    .await;
}

// Zero starts a new burst after the normal pause. Never continue on a
// partial ACK, an ambiguous export, or a short page.
pub(super) fn next_burst_page(
    report: Option<&ExportReport>,
    page_size: i64,
    page: usize,
    limit: usize,
) -> usize {
    if page + 1 < limit
        && report.is_some_and(|r| r.attempted == page_size as usize && r.acked == r.attempted)
    {
        page + 1
    } else {
        0
    }
}

async fn run_batches<F>(page_size: i64, shutdown: impl Future, mut export: impl FnMut(i64) -> F)
where
    F: Future<Output = Result<ExportReport, ExportFailure>>,
{
    // Four serial pages allow 64 revisions at the default page size.
    const MAX_BURST_PAGES: usize = 4;
    tokio::pin!(shutdown);
    let mut backoff = Duration::from_secs(1);
    let mut full_pages = 0;
    loop {
        // Drop a timed-out export (including any delivery lease) before backoff.
        let result = {
            let batch = tokio::time::timeout(Duration::from_secs(30), export(page_size));
            tokio::pin!(batch);
            tokio::select! {
                result = &mut batch => result,
                _ = &mut shutdown => {
                    // A finite grace period permits append/ACK to settle. Cancelling
                    // an ambiguous append leaves the immutable outbox unacknowledged.
                    let _ = tokio::time::timeout(Duration::from_secs(15), &mut batch).await;
                    break;
                }
            }
        };
        let report = match result {
            Ok(Ok(report)) => {
                tracing::info!(
                    attempted = report.attempted,
                    acked = report.acked,
                    "capped global incremental history batch completed"
                );
                Some(report)
            }
            Ok(Err(failure)) => {
                tracing::warn!(stage=failure.stage, attempted=failure.attempted, acked=?failure.acked,
                    diagnostic=%failure.error.safe_diagnostic(), "incremental history delivery deferred; queue retained");
                None
            }
            Err(_) => {
                tracing::warn!(
                    "incremental history batch deadline exceeded; unacknowledged work retained"
                );
                None
            }
        };
        // Only a full, committed page warrants another normal export. Do not
        // probe the queue, reuse the previous ceiling, or accelerate a lost ACK.
        full_pages = next_burst_page(report.as_ref(), page_size, full_pages, MAX_BURST_PAGES);
        if let Some(report) = report {
            backoff = next_delay(backoff, report.attempted, report.acked);
        } else {
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = tokio::task::yield_now(), if full_pages != 0 => {},
            _ = tokio::time::sleep(backoff), if full_pages == 0 => {}
        }
    }
}

fn next_delay(previous: Duration, attempted: usize, acked: usize) -> Duration {
    if attempted > 0 && acked == 0 {
        (previous * 2).min(Duration::from_secs(30))
    } else {
        Duration::from_secs(1)
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut term) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_ack_backs_off() {
        assert_eq!(
            next_delay(Duration::from_secs(1), 1, 0),
            Duration::from_secs(2)
        );
        assert_eq!(
            next_delay(Duration::from_secs(30), 1, 0),
            Duration::from_secs(30)
        );
        assert_eq!(
            next_delay(Duration::from_secs(30), 1, 1),
            Duration::from_secs(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn only_fully_acknowledged_pages_continue_in_bounded_bursts() {
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let mut stop = Some(stop);
        let start = tokio::time::Instant::now();
        let mut pages = [
            // Start second, attempted, committed ACKs.
            (0, 3, 3),
            (0, 3, 3),
            (0, 3, 3),
            (0, 3, 3),
            (1, 3, 3),
            (1, 2, 2),
            (2, 3, 2),
            (3, 0, 0),
            (4, 3, 3),
            (4, 3, 0),
            (6, 3, 0),
            (10, 3, 3),
        ]
        .into_iter();
        run_batches(3, stopped, |size| {
            assert_eq!(size, 3);
            let (second, attempted, acked) = pages.next().expect("export after shutdown");
            assert_eq!(start.elapsed().as_secs(), second);
            let last = pages.as_slice().is_empty().then(|| stop.take().unwrap());
            async move {
                if let Some(stop) = last {
                    stop.send(()).unwrap();
                }
                Ok(ExportReport { attempted, acked })
            }
        })
        .await;
        assert_eq!(pages.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_export_is_dropped_before_backoff() {
        let (lease, dropped) = tokio::sync::oneshot::channel::<()>();
        let mut lease = Some(lease);
        let start = tokio::time::Instant::now();
        run_batches(16, dropped, |_| {
            let held = lease.take().expect("export still held during backoff");
            async move {
                let _held = held;
                std::future::pending().await
            }
        })
        .await;
        assert_eq!(start.elapsed().as_secs(), 30);
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "sends SIGTERM to isolated sequential GHA test binary"]
    async fn incremental_delivery_real_services_sigterm() {
        let signal = tokio::spawn(shutdown_signal());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            tokio::process::Command::new("kill")
                .arg("-TERM")
                .arg(std::process::id().to_string())
                .status()
                .await
                .unwrap()
                .success()
        );
        tokio::time::timeout(Duration::from_secs(2), signal)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn disabled_delivery_does_not_open_dependencies() {
        let config = Config::for_test("postgres://unreachable.invalid/history".into());
        let result = command(&config, false, 16).await.unwrap();
        assert_eq!(result["enabled"], false);
    }

    #[tokio::test]
    async fn delivery_rejects_unbounded_batch_before_opening_dependencies() {
        let config = Config::for_test("postgres://unreachable.invalid/history".into());
        for size in [0, 65, i64::MAX] {
            assert!(matches!(
                command(&config, true, size).await,
                Err(HistoryError::Invalid(_))
            ));
        }
    }
}
