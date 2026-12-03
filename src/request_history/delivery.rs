//! Opt-in capped global incremental delivery of already captured history.
//! The existing queue cannot filter session events before LIMIT. This process
//! therefore makes no session-only claim and never captures/backfills sources.
use std::time::Duration;

use super::{ClickHouse, HistoryError};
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
        .with_archive(crate::archive::ArchiveStore::from_config(config).await?);
    let lease = database
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool();
    let client = ClickHouse::from_env_role(
        database
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        "WRITER",
    )?
    .ok_or(HistoryError::Invalid("MTC_REQUEST_HISTORY_URL is required"))?;
    run_until(
        &database,
        &lease,
        &client,
        page_size,
        tokio::signal::ctrl_c(),
    )
    .await;
    lease.close().await;
    database.close().await;
    Ok(json!({"enabled": true, "stopped": true, "scope": "capped_global_incremental_history"}))
}

/// Shared production loop; shutdown is observed between bounded batches.
pub(super) async fn run_until(
    database: &Database,
    lease: &Database,
    client: &ClickHouse,
    page_size: i64,
    shutdown: impl std::future::Future,
) {
    tokio::pin!(shutdown);
    let mut backoff = Duration::from_secs(1);
    loop {
        // Finish the single bounded append/ACK before observing shutdown. A
        // crash at any earlier point leaves the immutable queue retryable.
        let result =
            super::migration::export_page_with_lease(database, lease, client, page_size).await;
        match result {
            Ok(count) => {
                tracing::info!(count, "capped global incremental history batch completed");
                backoff = Duration::from_secs(1);
            }
            Err(error) => {
                tracing::warn!(diagnostic = %error.safe_diagnostic(), "incremental history delivery deferred; queue retained");
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tokio::time::sleep(backoff) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
