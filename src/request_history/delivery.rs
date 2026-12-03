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
    let database = Database::connect_with_max(&dedicated_url(&config.database_url)?, 1)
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
    shutdown: impl std::future::Future,
) {
    tokio::pin!(shutdown);
    let mut backoff = Duration::from_secs(1);
    loop {
        let batch = tokio::time::timeout(
            Duration::from_secs(30),
            super::migration::export_batch(database, lease, client, page_size),
        );
        tokio::pin!(batch);
        let result = tokio::select! {
            result = &mut batch => result,
            _ = &mut shutdown => {
                // A finite grace period permits append/ACK to settle. Cancelling
                // an ambiguous append leaves the immutable outbox unacknowledged.
                let _ = tokio::time::timeout(Duration::from_secs(15), &mut batch).await;
                break;
            }
        };
        match result {
            Ok(Ok(report)) => {
                tracing::info!(
                    attempted = report.attempted,
                    acked = report.acked,
                    "capped global incremental history batch completed"
                );
                backoff = next_delay(backoff, report.attempted, report.acked);
            }
            Ok(Err(failure)) => {
                tracing::warn!(stage=failure.stage, attempted=failure.attempted, acked=?failure.acked,
                    diagnostic=%failure.error.safe_diagnostic(), "incremental history delivery deferred; queue retained");
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            Err(_) => {
                tracing::warn!(
                    "incremental history batch deadline exceeded; unacknowledged work retained"
                );
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tokio::time::sleep(backoff) => {}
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

pub(crate) fn dedicated_url(input: &str) -> Result<String, HistoryError> {
    let mut url = url::Url::parse(input)
        .map_err(|_| HistoryError::Invalid("invalid delivery PostgreSQL URL"))?;
    let pairs: Vec<_> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut options = String::new();
    url.set_query(None);
    for (key, value) in pairs {
        if key == "options" {
            options.push_str(&value);
            options.push(' ');
        } else {
            url.query_pairs_mut().append_pair(&key, &value);
        }
    }
    options.push_str("-cstatement_timeout=15000 -clock_timeout=1000");
    url.query_pairs_mut().append_pair("options", &options);
    Ok(url.into())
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
    fn dedicated_limits_preserve_schema_options_and_no_ack_backs_off() {
        let result =
            dedicated_url("postgres://localhost/history?options=-csearch_path%3Dfixture").unwrap();
        let url = url::Url::parse(&result).unwrap();
        let options = url
            .query_pairs()
            .find(|(key, _)| key == "options")
            .unwrap()
            .1
            .into_owned();
        assert!(options.contains("-csearch_path=fixture"));
        assert!(options.contains("-cstatement_timeout=15000"));
        assert!(options.contains("-clock_timeout=1000"));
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

    #[tokio::test]
    #[ignore = "requires GHA PostgreSQL"]
    async fn incremental_delivery_real_services_connection_limits() {
        let url = dedicated_url(&std::env::var("MTC_TEST_POSTGRES_URL").unwrap()).unwrap();
        let source = Database::connect_with_max(&url, 1).await.unwrap();
        let lease = source
            .clone()
            .with_auxiliary_pool_max_connections(1)
            .independent_persistence_pool();
        for pool in [&source.pool, &lease.pool] {
            assert_eq!(
                sqlx::query_scalar::<_, String>("SHOW statement_timeout")
                    .fetch_one(pool)
                    .await
                    .unwrap(),
                "15s"
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>("SHOW lock_timeout")
                    .fetch_one(pool)
                    .await
                    .unwrap(),
                "1s"
            );
            assert!(pool.size() <= 1);
        }
        let mut held = source.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(11901190)")
            .execute(&mut *held)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        assert!(
            sqlx::query("SELECT pg_advisory_xact_lock(11901190)")
                .execute(&lease.pool)
                .await
                .is_err()
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        held.rollback().await.unwrap();
        lease.close().await;
        source.close().await;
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
