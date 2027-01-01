use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{StreamExt, stream};
use tokio::{sync::watch, task::JoinSet};
use uuid::Uuid;

use crate::{
    AppState, api, archive_reaper::ArchiveReaper, archive_staging::ArchiveStagingLeaseOwner,
    error::AppError, generation, metrics::BackgroundWriteKind,
};

#[cfg(test)]
mod background_actions_tests;
#[cfg(test)]
mod oauth_pool_tests;
#[cfg(test)]
mod oauth_refresh_cas_tests;
#[cfg(test)]
mod oauth_role_tests;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const ORPHANED_RESERVATION_REAPER_INTERVAL: Duration = Duration::from_secs(5 * 60);
// 已归档的会话 outbox 行回收节奏。表里存的是可达数 MB 的请求/语义快照，
// 必须在后台持续回收，否则会把存储 IO 拖垮。
const ARCHIVE_QUEUE_CLEANUP_INTERVAL: Duration = Duration::from_secs(5 * 60);
const GENERATION_INTERVAL: Duration = Duration::from_millis(500);
pub(crate) const WRITE_INTERVAL: Duration = Duration::from_secs(1);
const OAUTH_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const MODEL_CATALOG_INTERVAL: Duration = Duration::from_secs(60 * 60);
const PLUGIN_SERVICE_DATA_INTERVAL: Duration = Duration::from_secs(5);
const MODEL_CATALOG_RETRY_MILLIS: i64 = 60 * 60 * 1_000;

fn projection_batch_limit(state: &AppState, dedicated: bool) -> i64 {
    let default = if dedicated { 4 } else { 32 };
    let fallback = state
        .config
        .projection_batch_limit
        .map_or(default, |n| u64::from(n.get()));
    state
        .runtime_settings
        .resolve("projection_batch_limit", fallback) as i64
}

fn conversation_projection_capacity(state: &AppState, dedicated: bool, running: usize) -> i64 {
    let default = if dedicated { 2 } else { 32 };
    let fallback = state
        .config
        .conversation_projection_concurrency
        .map_or(default, |n| u64::from(n.get()));
    let parallelism = state
        .runtime_settings
        .resolve("conversation_projection_concurrency", fallback) as i64;
    // A smaller budget stops new claims without cancelling leases already in flight.
    (parallelism - running as i64).max(0)
}

async fn compact_conversation_receipts(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(5));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut cursor = None;
    let mut next_pass = tokio::time::Instant::now();
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { break; }
            }
            _ = ticker.tick() => {
                if *shutdown.borrow() { break; }
                if tokio::time::Instant::now() < next_pass { continue; }
                match state.db.compact_completed_conversation_receipts(cursor.as_deref()).await {
                    Ok((next, compacted)) => {
                        cursor = next;
                        if compacted > 0 {
                            tracing::info!(compacted, "worker compacted completed conversation receipts");
                        }
                        if cursor.is_none() {
                            next_pass = tokio::time::Instant::now() + Duration::from_secs(24 * 60 * 60);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "worker failed to compact completed conversation receipts");
                        next_pass = tokio::time::Instant::now() + Duration::from_secs(60);
                    }
                }
            }
        }
    }
}

async fn refresh_expiring_oauth(
    state: &AppState,
    account_id: Uuid,
    generation: i64,
    blocking: &BlockingTasks,
) -> Result<(), AppError> {
    tracing::info!(stage = "oauth_pin_start", %account_id, generation, "OAuth renewal phase");
    let mut background = crate::upstream_quota::oauth_recovery::background_state(state);
    #[cfg(feature = "experimental-plugin-revisions")]
    if let Some(authority) = &background.application_plugins {
        if let Some(snapshot) = authority.pin_for_oauth(&background.db).await? {
            background = background.with_pinned_application_plugins(snapshot);
        }
        background.application_plugins_pinned = true;
    }
    tracing::info!(stage = "oauth_pin_complete", %account_id, generation, "OAuth renewal phase");
    let state = &background;
    let recovery_key = state
        .db
        .upstream_oauth_refresh_recovery_key(account_id, generation)
        .await?
        .unwrap_or_else(|| format!("oauth-worker-{account_id}-generation-{generation}"));
    tracing::info!(stage = "oauth_claim_entry", %account_id, generation, "OAuth renewal phase");
    let result = api::refresh_managed_upstream_oauth_for_worker(
        state,
        account_id,
        &recovery_key,
        generation,
        blocking,
    )
    .await;
    match result {
        Err(AppError::Conflict(message))
            if message == "OAuth refresh is already in progress for this Idempotency-Key" =>
        {
            let takeover_key = format!("oauth-worker-{account_id}-{}", Uuid::now_v7());
            state
                .db
                .abort_expired_undispatched_upstream_oauth_refresh(account_id, &recovery_key)
                .await?;
            api::refresh_managed_upstream_oauth_for_worker(
                state,
                account_id,
                &takeover_key,
                generation,
                blocking,
            )
            .await?;
            Ok(())
        }
        result => result.map(|_| ()),
    }
}

async fn refresh_oauth_batch(
    state: &AppState,
    shutdown: &watch::Receiver<bool>,
    blocking: &BlockingTasks,
    cursor: &Mutex<crate::db::OAuthScanCursor>,
) -> Result<(), AppError> {
    tracing::info!(stage = "oauth_scan_start", "OAuth renewal phase");
    let pinned = state.clone().pin_application_plugins().await?;
    let refresh_at_percent = state.runtime_settings.resolve(
        crate::runtime_settings::RuntimeSettings::OAUTH_REFRESH_AT_PERCENT,
        state.config.oauth_refresh_at_percent.into(),
    );
    let mut after = *cursor.lock().unwrap_or_else(|e| e.into_inner());
    let accounts = state
        .routing_persistence_db
        .oauth_refresh_candidates_for_catalog(
            crate::db::unix_millis(),
            refresh_at_percent as i64,
            &mut after,
            20,
            &pinned.providers,
        )
        .await?;
    *cursor.lock().unwrap_or_else(|e| e.into_inner()) = after;
    tracing::info!(
        stage = "oauth_scan_complete",
        candidates = accounts.len(),
        "OAuth renewal phase"
    );
    // Reuse the auxiliary pool budget, bounded by this selection page.
    let concurrency = (state.db.auxiliary_pool_max_connections() as usize).min(accounts.len());
    if concurrency == 0 {
        return Ok(());
    }
    let mut candidates = stream::iter(accounts)
        .map(|(account_id, generation)| async move {
            if *shutdown.borrow() {
                return;
            }
            tracing::info!(stage = "oauth_selected", %account_id, generation, "OAuth renewal phase");
            match refresh_expiring_oauth(state, account_id, generation, blocking).await {
                Ok(()) => tracing::info!(stage = "oauth_complete", %account_id, generation, "OAuth renewal phase"),
                Err(error) => tracing::warn!(stage = "oauth_failed", %account_id, generation, %error, "worker failed to refresh managed OAuth credential"),
            }
        })
        .buffer_unordered(concurrency);
    while candidates.next().await.is_some() {}
    Ok(())
}

#[cfg(test)]
pub(crate) async fn run_oauth_batch_for_test(state: &AppState) {
    let (_sender, shutdown) = watch::channel(false);
    refresh_oauth_batch(state, &shutdown, &BlockingTasks::new(), &Mutex::default())
        .await
        .unwrap();
}

pub async fn run(state: AppState) {
    let (shutdown_sender, shutdown) = watch::channel(false);
    run_until_shutdown(state, shutdown).await;
    drop(shutdown_sender);
}

const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);
const OAUTH_REFRESH_SHUTDOWN_GRACE: Duration = Duration::from_secs(180);

/// Keep worker-owned blocking and asynchronous follow-up work joinable across
/// caller deadlines. Blocking calls retain independent execution deadlines;
/// asynchronous tasks are cancelled when the worker drains its task registry.
#[derive(Clone)]
pub(crate) struct BlockingTasks(Arc<Mutex<Option<JoinSet<()>>>>);

impl BlockingTasks {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Some(JoinSet::new()))))
    }

    pub(crate) async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let (send, receive) = tokio::sync::oneshot::channel();
        {
            let mut registry = self.0.lock().expect("blocking task registry poisoned");
            let tasks = registry.as_mut()?;
            Self::reap_finished(tasks);
            tasks.spawn_blocking(move || {
                let _ = send.send(operation());
            });
        }
        receive.await.ok()
    }

    /// Register an asynchronous follow-up in the same worker-owned task set.
    /// Returns `false` once shutdown has closed admission to new tasks.
    pub(crate) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> bool {
        let mut registry = self.0.lock().expect("blocking task registry poisoned");
        let Some(tasks) = registry.as_mut() else {
            return false;
        };
        Self::reap_finished(tasks);
        tasks.spawn(task);
        true
    }

    fn reap_finished(tasks: &mut JoinSet<()>) {
        while let Some(result) = tasks.try_join_next() {
            if let Err(error) = result {
                tracing::error!(%error, "worker component task failed");
            }
        }
    }

    fn close(&self) -> JoinSet<()> {
        self.0
            .lock()
            .expect("blocking task registry poisoned")
            .take()
            .unwrap_or_default()
    }
}

/// Connect the worker lifetime to the HTTP server's shutdown signal. Any
/// unsolicited worker exit is fatal, including an apparently successful exit.
pub async fn wait_for_server_shutdown(
    signal: impl Future<Output = ()>,
    worker: &mut Option<tokio::task::JoinHandle<()>>,
) -> bool {
    tokio::select! {
        _ = signal => false,
        outcome = async {
            match worker.as_mut() {
                Some(task) => task.await,
                None => std::future::pending().await,
            }
        } => {
            tracing::error!(?outcome, "background worker exited; stopping HTTP service");
            // The handle has been joined and must not be polled again.
            worker.take();
            true
        }
    }
}

/// Shared process lifecycle for gateway, control, worker and combined roles.
/// Every producer drains its own bounded queue; only worker roles renew OAuth.
pub async fn run_for_role_until_shutdown(
    state: AppState,
    role: crate::config::RuntimeRole,
    shutdown: watch::Receiver<bool>,
    oauth_shutdown: watch::Receiver<bool>,
) {
    if role == crate::config::RuntimeRole::ConversationProjector {
        run_conversation_projector(state, shutdown).await;
        return;
    }
    let delivery = async {
        run_periodic(Duration::from_secs(1), shutdown.clone(), || {
            state.upstream_quota.oauth_rejections.flush(&state)
        })
        .await;
        // Bounded best-effort drain before this process exits. An unpersisted
        // observation may be rediscovered by a later natural request.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            state.upstream_quota.oauth_rejections.flush(&state),
        )
        .await;
    };
    let background = async {
        if role.runs_worker() {
            run_until_shutdown_with_oauth_stop(state.clone(), shutdown.clone(), oauth_shutdown)
                .await;
        } else {
            let mut shutdown = shutdown.clone();
            wait_for_shutdown(&mut shutdown).await;
        }
    };
    tokio::pin!(background);
    tokio::select! {
        _ = &mut background => {
            // Preserve worker failure propagation to serve while draining
            // local observations without keeping a dead worker process alive.
            let _ = tokio::time::timeout(Duration::from_secs(3),
                state.upstream_quota.oauth_rejections.flush(&state)).await;
        }
        _ = delivery => background.await,
    }
}

pub async fn run_until_shutdown(state: AppState, shutdown: watch::Receiver<bool>) {
    run_until_shutdown_with_oauth_stop(state, shutdown.clone(), shutdown).await;
}

pub async fn run_until_shutdown_with_oauth_stop(
    state: AppState,
    shutdown: watch::Receiver<bool>,
    oauth_shutdown: watch::Receiver<bool>,
) {
    run_until_shutdown_with_reaper_period(
        state,
        shutdown,
        oauth_shutdown,
        ORPHANED_RESERVATION_REAPER_INTERVAL,
    )
    .await;
}

pub(crate) async fn run_until_shutdown_with_reaper_period(
    state: AppState,
    shutdown: watch::Receiver<bool>,
    oauth_shutdown: watch::Receiver<bool>,
    reaper_period: Duration,
) {
    if *shutdown.borrow() {
        return;
    }
    let (role_stop, role_shutdown) = watch::channel(false);
    let (oauth_stop, oauth_role_shutdown) = watch::channel(false);
    let mut roles = JoinSet::new();
    let mut oauth_refresh_roles = JoinSet::new();
    let history_state = state.clone();
    let history_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        crate::request_history::migration::run_worker(history_state, history_shutdown).await;
        "request_history"
    });
    let blocking_tasks = BlockingTasks::new();
    let oauth_blocking = blocking_tasks.clone();
    let service_data_blocking = blocking_tasks.clone();
    let background_action_blocking = blocking_tasks.clone();
    let catalog_blocking = blocking_tasks.clone();
    // Rotate even past pre-lease failures, which have no last_attempt_at.
    let catalog_after = Mutex::new(None);
    let oauth_after = Mutex::default();
    let worker_id = format!("worker-{}", Uuid::now_v7());
    let metered_owner = Uuid::now_v7();
    let reaper_owner = ArchiveStagingLeaseOwner::new(format!("archive-reaper-{}", Uuid::now_v7()))
        .expect("reaper owner is canonical safe ASCII");
    let reaper = ArchiveReaper::new(state.db.clone(), state.archive.clone(), reaper_owner);
    let reaper_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        reaper.run(reaper_shutdown).await;
        "archive_reaper"
    });
    let spool_state = state.clone();
    let spool_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        crate::response_archive_spool::run(spool_state, spool_shutdown).await;
        "response_spool"
    });
    let receipt_state = state.clone();
    let receipt_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        compact_conversation_receipts(receipt_state, receipt_shutdown).await;
        "conversation_receipts"
    });

    // No spawn-per-tick: generation is single-flight; OAuth owns a bounded batch.
    let quota_state = state.clone();
    let quota_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        crate::upstream_quota::observations::run(quota_state, quota_shutdown).await;
        "quota_observations"
    });
    let probe_state = state.clone();
    let probe_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        crate::api::run_upstream_service_probes(probe_state, probe_shutdown).await;
        "upstream_service_probes"
    });

    macro_rules! periodic {
        ($name:literal, $period:expr, $operation:expr) => {{
            let state = state.clone();
            let shutdown = if $name == "oauth_refresh" {
                oauth_role_shutdown.clone()
            } else {
                role_shutdown.clone()
            };
            let task = async move {
                let operation = $operation;
                run_periodic($period, shutdown.clone(), || operation(&state, &shutdown)).await;
                $name
            };
            if $name == "oauth_refresh" {
                oauth_refresh_roles.spawn(task);
            } else {
                roles.spawn(task);
            }
        }};
    }
    periodic!(
        "oauth_quota_verification",
        Duration::from_secs(5),
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            if let Err(error) = crate::upstream_quota::oauth_recovery::verify_batch(state).await {
                tracing::warn!(
                    error_category = error.diagnostic_category(),
                    "OAuth quota verification scan failed"
                );
            }
        }
    );
    periodic!(
        "weekly_budgets",
        Duration::from_secs(60),
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            if let Err(error) = state
                .db
                .renew_weekly_budgets(crate::db::unix_millis())
                .await
            {
                tracing::error!(%error, "weekly allowance renewal failed");
            }
        }
    );
    periodic!(
        "maintenance",
        MAINTENANCE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            if let Err(error) = state.db.maintain_partitions().await {
                tracing::error!(%error, "worker failed to maintain PostgreSQL partitions");
            }
            match state.db.expire_key_provisioning_responses(1_000).await {
                Ok(expired) if expired > 0 => {
                    tracing::info!(
                        expired,
                        "worker expired encrypted key provisioning responses"
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, "worker failed to expire key provisioning responses");
                }
            }
            match state.db.delete_expired_rate_windows(100_000).await {
                Ok(deleted) if deleted > 0 => {
                    tracing::info!(deleted, "worker deleted expired rate limit windows");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, "worker failed to delete expired rate limit windows");
                }
            }
            match state.db.delete_expired_budget_rollups(100_000).await {
                Ok(deleted) if deleted > 0 => {
                    tracing::info!(deleted, "worker deleted expired budget rollup detail");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, "worker failed to delete expired budget rollup detail");
                }
            }
            crate::upstream_quota::reset_receipt::recover(state).await;
            let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let mut deleted_total = 0_u64;
            loop {
                match state
                    .db
                    .delete_expired_session_routing_terminals(10_000)
                    .await
                {
                    Ok(deleted) => {
                        deleted_total = deleted_total.saturating_add(deleted);
                        if deleted < 10_000 || tokio::time::Instant::now() >= cleanup_deadline {
                            break;
                        }
                    }
                    Err(error) => {
                        tracing::error!(%error, "worker failed to delete expired session routing terminals");
                        break;
                    }
                }
            }
            if deleted_total > 0 {
                tracing::info!(
                    deleted = deleted_total,
                    "worker deleted expired session routing terminals"
                );
            }
            #[cfg(feature = "experimental-plugin-revisions")]
            if let Some(plugins) = &state.application_plugins {
                match plugins.reclaim_unreferenced_installation_attempts().await {
                    Ok(reclaimed) if reclaimed > 0 => {
                        tracing::info!(
                            reclaimed,
                            "worker reclaimed unpublished plugin installation attempts"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::error!(%error, "worker failed to reclaim unpublished plugin installation attempts");
                    }
                }
            }
        }
    );
    let orphan_reservation_scan = Mutex::new(crate::db::OrphanReservationScan::default());
    let expired_proxy_owner_scan = Mutex::new(crate::db::ExpiredProxyOwnerScan::default());
    let conversation_retention_scan = Mutex::new((None, None));
    periodic!(
        "archive_queue_cleanup",
        ARCHIVE_QUEUE_CLEANUP_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let mut deleted_total = 0_u64;
            loop {
                let mut scan = conversation_retention_scan.lock().unwrap().clone();
                let result = state
                    .db
                    .delete_projected_conversation_outbox_page(2_000, &mut scan)
                    .await;
                *conversation_retention_scan.lock().unwrap() = scan;
                match result {
                    Ok(deleted) => {
                        deleted_total = deleted_total.saturating_add(deleted);
                        if deleted < 2_000 || tokio::time::Instant::now() >= cleanup_deadline {
                            break;
                        }
                    }
                    Err(error) => {
                        tracing::error!(
                            %error,
                            "worker failed to delete projected conversation outbox rows"
                        );
                        break;
                    }
                }
            }
            if deleted_total > 0 {
                tracing::info!(
                    deleted = deleted_total,
                    "worker deleted projected conversation outbox rows"
                );
            }
        }
    );
    periodic!(
        "orphaned_reservations",
        reaper_period,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            let mut scan = orphan_reservation_scan.lock().unwrap().clone();
            let mut released = 0;
            while !*shutdown.borrow() {
                match state
                    .db
                    .release_orphaned_reservations_page(100, &mut scan)
                    .await
                {
                    Ok(count) => released += count,
                    Err(error) => {
                        tracing::error!(%error, "worker failed to release orphaned usage reservations");
                        break;
                    }
                }
                if !scan.has_more() {
                    break;
                }
            }
            *orphan_reservation_scan.lock().unwrap() = scan;
            if released > 0 {
                tracing::warn!(released, "worker released orphaned usage reservations");
            }
        }
    );
    periodic!(
        "expired_proxy_owners",
        reaper_period,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            let mut scan = expired_proxy_owner_scan.lock().unwrap().clone();
            let mut closed = 0;
            while !*shutdown.borrow() {
                match state
                    .db
                    .close_expired_proxy_owners_page(100, &mut scan)
                    .await
                {
                    Ok(count) => closed += count,
                    Err(error) => {
                        tracing::error!(%error, "worker failed to close expired proxy owners");
                        break;
                    }
                }
                if !scan.has_more() {
                    break;
                }
            }
            *expired_proxy_owner_scan.lock().unwrap() = scan;
            if closed > 0 {
                tracing::warn!(
                    closed,
                    "worker closed proxy requests whose owner lease expired"
                );
            }
        }
    );
    periodic!(
        "generation",
        GENERATION_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            match state.db.expire_preparing_generation_jobs(100).await {
                Ok(expired) if expired > 0 => {
                    tracing::warn!(
                        expired,
                        "worker refunded expired generation archive preparations"
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, "worker failed to expire generation archive preparations");
                }
            }
            if let Err(error) =
                generation::process_one_until_shutdown(state, &worker_id, shutdown.clone()).await
            {
                tracing::error!(%error, "worker failed to claim or update a generation job");
            }
        }
    );
    let archive_ready = Arc::new(tokio::sync::Notify::new());
    let settled = spawn_projection_inputs(
        &mut roles,
        &state,
        &role_shutdown,
        Some(archive_ready.clone()),
    );
    let terminal_recovery_cursor = Mutex::new(None::<(String, String)>);
    periodic!(
        "terminal_stats_write_recovery",
        WRITE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            let after = terminal_recovery_cursor.lock().unwrap().clone();
            match state.db.recover_unknown_terminal_stats_writes(after).await {
                Ok(next) => *terminal_recovery_cursor.lock().unwrap() = next,
                Err(error) => {
                    tracing::error!(%error, "worker failed to recover unknown terminal statistics write");
                }
            }
        }
    );
    let journal = state.pending_terminals.clone();
    let settlement_db = state.db.clone();
    let settlement_stop = role_shutdown.clone();
    roles.spawn(async move {
        journal
            .run_settlement_recovery(&settlement_db, reaper_period, settlement_stop)
            .await;
        "pending_proxy_settlement_recovery"
    });
    periodic!(
        "metered_usage_write",
        WRITE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            process_metered_usage_write_batch(state, metered_owner).await;
        }
    );
    let identity_update_cursor = Mutex::new((None::<String>, None::<String>));
    periodic!(
        "conversation_identity",
        WRITE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            update_conversation_identity_page(
                state,
                &identity_update_cursor,
                &settled,
                projection_batch_limit(state, false),
            )
            .await;
        }
    );
    // Recovery obligations have independent serial lanes: historical object IO
    // must not prevent already eligible body tasks from being claimed.
    periodic!(
        "session_body_rebuild_recovery",
        WRITE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            process_session_body_rebuild_recovery(state).await;
        }
    );
    periodic!(
        "semantic_coverage_recovery",
        WRITE_INTERVAL,
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            let started = std::time::Instant::now();
            tracing::debug!(stage = "coverage_start", "conversation recovery stage");
            if let Err(error) = state.db.recover_semantic_coverage().await {
                tracing::warn!(
                    error_category = error.diagnostic_category(),
                    "semantic coverage confirmation remains pending"
                );
            }
            tracing::debug!(
                stage = "coverage_done",
                elapsed_ms = started.elapsed().as_millis() as u64,
                "conversation recovery stage"
            );
        }
    );
    periodic!(
        "conversation_archive",
        WRITE_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            run_conversation_archive_with_limits(state, shutdown.clone(), Some(&archive_ready))
                .await;
        }
    );
    periodic!(
        "session_titles",
        Duration::from_secs(5),
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            if let Err(error) = api::process_session_title(state).await {
                tracing::error!(%error, "worker failed to claim or update a session title");
            }
        }
    );
    periodic!(
        "session_response_reading",
        Duration::from_secs(1),
        async |state: &AppState, _shutdown: &watch::Receiver<bool>| {
            if let Err(error) = crate::session_response_worker::process_one(state).await {
                tracing::error!(%error, "worker failed to update session response index");
            }
        }
    );
    periodic!(
        "oauth_device_login",
        Duration::from_secs(1),
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            match state
                .db
                .due_codex_login_sessions(crate::db::unix_millis(), 16)
                .await
            {
                Ok(sessions) => {
                    stream::iter(sessions).for_each_concurrent(4, |session_id| async move {
                        if *shutdown.borrow() { return; }
                        if api::poll_codex_oauth_for_worker(state, session_id).await.is_err() {
                            let _ = state.db.defer_codex_login_worker(session_id, crate::db::unix_millis()).await;
                            tracing::warn!(%session_id, "device login continuation deferred or stopped");
                        }
                    }).await;
                }
                Err(_) => tracing::error!("worker failed to list pending device logins"),
            }
        }
    );
    periodic!(
        "oauth_refresh",
        OAUTH_REFRESH_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            if let Err(error) =
                refresh_oauth_batch(state, shutdown, &oauth_blocking, &oauth_after).await
            {
                tracing::error!(%error, "worker failed to list expiring managed OAuth credentials");
            }
        }
    );
    periodic!(
        "model_catalog",
        MODEL_CATALOG_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            let pinned = match state.clone().pin_application_plugins().await {
                Ok(pinned) => pinned,
                Err(error) => {
                    tracing::warn!(%error, "worker could not pin catalog refresh providers");
                    return;
                }
            };
            let now = crate::db::unix_millis();
            if !pinned
                .config
                .required_model_catalog_drivers
                .is_subset(pinned.providers.catalog_refresh_drivers())
            {
                tracing::error!("required model catalog refresh grant is missing");
            } else if pinned.providers.catalog_refresh_drivers().is_empty() {
                tracing::warn!(
                    "scheduled model catalog refresh is inactive: no verified provider grant"
                );
            }
            let after = *catalog_after.lock().unwrap_or_else(|e| e.into_inner());
            let retry_before = now.saturating_sub(MODEL_CATALOG_RETRY_MILLIS);
            match pinned
                .db
                .list_model_catalog_refresh_candidates(
                    pinned.providers.catalog_refresh_drivers(),
                    after,
                    retry_before,
                    now,
                    20,
                )
                .await
            {
                Ok(accounts) => {
                    *catalog_after.lock().unwrap_or_else(|e| e.into_inner()) =
                        accounts.last().copied();
                    for account_id in accounts {
                        if *shutdown.borrow() {
                            break;
                        }
                        api::sync_scheduled_account_models(
                            &pinned,
                            account_id,
                            retry_before,
                            &catalog_blocking,
                        )
                        .await;
                    }
                }
                Err(error) => {
                    tracing::error!(%error, "worker failed to list model catalog refresh candidates");
                }
            }
        }
    );
    periodic!(
        "plugin_background_actions",
        PLUGIN_SERVICE_DATA_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            run_plugin_background_actions(state, shutdown, &background_action_blocking).await;
        }
    );
    periodic!(
        "plugin_service_data",
        PLUGIN_SERVICE_DATA_INTERVAL,
        async |state: &AppState, shutdown: &watch::Receiver<bool>| {
            refresh_plugin_service_data(state, shutdown, &service_data_blocking).await;
        }
    );
    supervise_roles_with_early_oauth_shutdown(
        roles,
        OAuthRefreshRoles {
            roles: oauth_refresh_roles,
            stop: oauth_stop,
            shutdown: oauth_shutdown,
            grace: OAUTH_REFRESH_SHUTDOWN_GRACE,
        },
        role_stop,
        shutdown,
        SHUTDOWN_GRACE,
        blocking_tasks,
    )
    .await;
}

async fn run_plugin_background_actions(
    state: &AppState,
    shutdown: &watch::Receiver<bool>,
    blocking: &BlockingTasks,
) {
    let pinned = match state.clone().pin_application_plugins().await {
        Ok(state) => state,
        Err(error) => {
            tracing::warn!(%error,"worker background action runtime pin failed");
            return;
        }
    };
    for (plugin, interval) in pinned.plugins.background_action_targets() {
        let now = crate::db::unix_millis();
        let grants = match pinned.db.due_background_action_grants(&plugin, now).await {
            Ok(grants) => grants,
            Err(error) => {
                tracing::warn!(%error,"worker background action grant enumeration failed");
                continue;
            }
        };
        for grant in grants {
            if *shutdown.borrow() {
                return;
            }
            let owner = format!("plugin-action-{}", Uuid::now_v7());
            match pinned
                .db
                .claim_background_action_tick(
                    &grant,
                    &owner,
                    crate::db::unix_millis(),
                    (interval as i64) * 1000,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    tracing::warn!(%error,"worker background action tick claim failed");
                    continue;
                }
            }
            let result = tokio::time::timeout(
                Duration::from_secs(90),
                crate::plugin::background_actions::execute_tick(
                    pinned.clone(),
                    grant.clone(),
                    owner.clone(),
                    blocking,
                ),
            )
            .await
            .unwrap_or_else(|_| {
                Err(crate::error::AppError::capacity_error(
                    "background_action_timeout",
                ))
            });
            let code = result
                .as_ref()
                .err()
                .map(|error| error.diagnostic_category());
            let operation = result
                .as_ref()
                .ok()
                .and_then(|operation| operation.as_ref());
            let outcome = Some(if let Some(operation) = operation {
                operation.state.as_str()
            } else if result.is_ok() {
                "no_action"
            } else if matches!(
                result,
                Err(crate::error::AppError::Capacity { .. }
                    | crate::error::AppError::Overloaded
                    | crate::error::AppError::DatabaseUnavailable(_))
            ) {
                "retryable_error"
            } else {
                "blocked"
            });
            if let Err(error) = pinned
                .db
                .finish_background_action_tick(
                    &grant,
                    &owner,
                    code,
                    outcome,
                    operation.map(|op| op.id.as_str()),
                )
                .await
            {
                tracing::warn!(%error,"worker background action tick completion failed");
            }
            if let Err(error) = result {
                tracing::warn!(plugin_id=%plugin,upstream_account_id=%grant.upstream_account_id,error_category=error.diagnostic_category(),"plugin background action tick failed");
            }
        }
    }
}

async fn refresh_plugin_service_data(
    state: &AppState,
    shutdown: &watch::Receiver<bool>,
    blocking: &BlockingTasks,
) {
    let pinned = match state.clone().pin_application_plugins().await {
        Ok(state) => state,
        Err(error) => {
            tracing::warn!(%error, "worker could not pin the plugin runtime for service data");
            return;
        }
    };
    let runtime_revision = pinned.application_plugin_revision().unwrap_or(0);
    let targets = match pinned.plugins.service_data_targets() {
        Ok(targets) => targets,
        Err(error) => {
            tracing::warn!(%error, "worker could not enumerate plugin service data");
            return;
        }
    };
    for target in targets {
        if *shutdown.borrow() {
            return;
        }
        let now = crate::db::unix_millis();
        let owner = format!("service-data-{}", Uuid::now_v7());
        let lease_ms = i64::try_from(target.endpoint.timeout_millis)
            .unwrap_or(10_000)
            .saturating_add(5_000);
        let claimed = match pinned
            .db
            .claim_plugin_service_data_refresh(
                runtime_revision,
                &target.plugin_id,
                &target.endpoint.id,
                &target.endpoint_revision,
                &owner,
                now,
                lease_ms,
                now,
            )
            .await
        {
            Ok(claimed) => claimed,
            Err(error) => {
                tracing::warn!(%error, plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "worker could not claim plugin service data refresh");
                continue;
            }
        };
        if !claimed {
            continue;
        }
        let previous_failures = pinned
            .db
            .plugin_service_data_snapshot(
                runtime_revision,
                &target.plugin_id,
                &target.endpoint.id,
                &target.endpoint_revision,
            )
            .await
            .ok()
            .flatten()
            .map(|snapshot| snapshot.consecutive_failures)
            .unwrap_or(0);
        let result = if target.endpoint.component_adapter.is_some() {
            let plugins = pinned.plugins.clone();
            let blocking_target = target.clone();
            blocking
                .run(move || plugins.collect_component_service_data(&blocking_target))
                .await
                .unwrap_or(Err(
                    crate::plugin::service_data::PluginServiceDataCollectionFailure {
                        code: crate::db::PluginServiceDataRefreshErrorCode::ComponentExecution,
                        error: Box::new(crate::error::AppError::internal(
                            "worker_refresh_plugin_service_data_1",
                        )),
                    },
                ))
        } else {
            pinned.plugins.collect_http_service_data(&target).await
        };
        let completed_at = crate::db::unix_millis();
        match result {
            Ok(collected) => {
                let data_json = match serde_json::to_string(&collected.data) {
                    Ok(data) => data,
                    Err(_) => {
                        tracing::warn!(plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "worker could not encode plugin service data");
                        continue;
                    }
                };
                let next_attempt_at = completed_at.saturating_add(
                    i64::try_from(target.endpoint.cache_ttl_seconds)
                        .unwrap_or(i64::MAX)
                        .saturating_mul(1_000),
                );
                match pinned
                    .db
                    .complete_plugin_service_data_refresh_success(
                        runtime_revision,
                        &target.plugin_id,
                        &target.endpoint.id,
                        &target.endpoint_revision,
                        &owner,
                        &data_json,
                        collected.source,
                        &collected.origin,
                        completed_at,
                        next_attempt_at,
                    )
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::debug!(plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "plugin service data lease expired before success was stored")
                    }
                    Err(error) => {
                        tracing::warn!(%error, plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "worker could not persist plugin service data")
                    }
                }
            }
            Err(failure) => {
                let shift = u32::try_from(previous_failures).unwrap_or(6);
                let backoff_seconds = 5_i64
                    .saturating_mul(1_i64.checked_shl(shift).unwrap_or(64))
                    .min(300);
                let next_attempt_at = completed_at.saturating_add(backoff_seconds * 1_000);
                match pinned
                    .db
                    .complete_plugin_service_data_refresh_failure(
                        runtime_revision,
                        &target.plugin_id,
                        &target.endpoint.id,
                        &target.endpoint_revision,
                        &owner,
                        failure.code,
                        completed_at,
                        next_attempt_at,
                    )
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::debug!(plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "plugin service data lease expired before failure was stored")
                    }
                    Err(error) => {
                        tracing::warn!(%error, plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, "worker could not persist plugin service data failure")
                    }
                }
                tracing::warn!(error_code=failure.code.as_str(), plugin_id=%target.plugin_id, endpoint_id=%target.endpoint.id, error=%failure.error, "plugin service data refresh failed");
            }
        }
    }
}

/// Finish the current operation on shutdown, but never start another tick.
async fn run_periodic<F, Fut>(
    period: Duration,
    mut shutdown: watch::Receiver<bool>,
    mut operation: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return,
            _ = ticks.tick() => operation().await,
        }
    }
}

pub(crate) async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow_and_update() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
async fn supervise_roles(
    roles: JoinSet<&'static str>,
    role_stop: watch::Sender<bool>,
    shutdown: watch::Receiver<bool>,
    grace: Duration,
    blocking_tasks: BlockingTasks,
) {
    supervise_roles_with_oauth_refresh(
        roles,
        JoinSet::new(),
        role_stop,
        shutdown,
        grace,
        grace,
        blocking_tasks,
    )
    .await;
}

#[cfg(test)]
async fn supervise_roles_with_oauth_refresh(
    roles: JoinSet<&'static str>,
    oauth_refresh_roles: JoinSet<&'static str>,
    role_stop: watch::Sender<bool>,
    shutdown: watch::Receiver<bool>,
    grace: Duration,
    oauth_grace: Duration,
    blocking_tasks: BlockingTasks,
) {
    supervise_roles_with_early_oauth_shutdown(
        roles,
        OAuthRefreshRoles {
            roles: oauth_refresh_roles,
            stop: role_stop.clone(),
            shutdown: shutdown.clone(),
            grace: oauth_grace,
        },
        role_stop,
        shutdown,
        grace,
        blocking_tasks,
    )
    .await;
}

struct OAuthRefreshRoles {
    roles: JoinSet<&'static str>,
    stop: watch::Sender<bool>,
    shutdown: watch::Receiver<bool>,
    grace: Duration,
}

async fn supervise_roles_with_early_oauth_shutdown(
    mut roles: JoinSet<&'static str>,
    oauth: OAuthRefreshRoles,
    role_stop: watch::Sender<bool>,
    mut shutdown: watch::Receiver<bool>,
    grace: Duration,
    blocking_tasks: BlockingTasks,
) {
    let OAuthRefreshRoles {
        roles: mut oauth_refresh_roles,
        stop: oauth_stop,
        shutdown: mut oauth_shutdown,
        grace: oauth_grace,
    } = oauth;
    let mut oauth_stopping = false;
    let mut oauth_aborted = false;
    let oauth_deadline = tokio::time::sleep(oauth_grace);
    tokio::pin!(oauth_deadline);
    let mut failed = loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break false,
            _ = wait_for_shutdown(&mut oauth_shutdown), if !oauth_stopping => {
                let _ = oauth_stop.send(true);
                oauth_stopping = true;
                oauth_deadline.as_mut().reset(tokio::time::Instant::now() + oauth_grace);
            }
            _ = &mut oauth_deadline, if oauth_stopping && !oauth_aborted && !oauth_refresh_roles.is_empty() => {
                tracing::error!(stage = "oauth_refresh_shutdown", "OAuth refresh drain deadline reached; an unpersisted result may be unknown");
                oauth_refresh_roles.abort_all();
                oauth_aborted = true;
            }
            result = roles.join_next(), if !roles.is_empty() => {
                tracing::error!(?result, "worker role exited unexpectedly; stopping worker roles");
                break true;
            }
            result = oauth_refresh_roles.join_next(), if !oauth_refresh_roles.is_empty() => {
                match result {
                    Some(Ok(_)) if oauth_stopping => {},
                    Some(Err(error)) if oauth_aborted && error.is_cancelled() => {},
                    _ => {
                        tracing::error!(?result, "OAuth refresh role exited unexpectedly; stopping worker roles");
                        break true;
                    }
                }
            }
        }
    };
    // No new blocking calls may start during drain. Calls already running
    // retain their independent plugin execution deadline and remain joinable.
    let mut blocking = blocking_tasks.close();
    let _ = role_stop.send(true);
    let _ = oauth_stop.send(true);
    let deadline = tokio::time::sleep(grace);
    if !oauth_stopping {
        oauth_deadline
            .as_mut()
            .reset(tokio::time::Instant::now() + oauth_grace);
    }
    tokio::pin!(deadline);
    let mut ordinary_aborted = false;
    while !roles.is_empty() || !oauth_refresh_roles.is_empty() {
        tokio::select! {
            biased;
            _ = &mut deadline, if !ordinary_aborted && !roles.is_empty() => {
                tracing::warn!("worker shutdown deadline reached; aborting remaining roles");
                roles.abort_all();
                ordinary_aborted = true;
            }
            _ = &mut oauth_deadline, if !oauth_aborted && !oauth_refresh_roles.is_empty() => {
                tracing::error!(stage = "oauth_refresh_shutdown", "OAuth refresh drain deadline reached; an unpersisted result may be unknown");
                oauth_refresh_roles.abort_all();
                oauth_aborted = true;
            }
            result = roles.join_next(), if !roles.is_empty() => {
                if let Some(Err(error)) = result
                    && (!ordinary_aborted || error.is_panic())
                {
                    tracing::error!(%error, "worker role failed during shutdown");
                    failed = true;
                }
            },
            result = oauth_refresh_roles.join_next(), if !oauth_refresh_roles.is_empty() => {
                if let Some(Err(error)) = result
                    && (!oauth_aborted || error.is_panic())
                {
                    tracing::error!(%error, "OAuth refresh role failed during shutdown");
                    failed = true;
                }
            },
        }
    }
    blocking.abort_all(); // Cancels queued calls, not already-running calls.
    while let Some(result) = blocking.join_next().await {
        if let Err(error) = result {
            failed |= error.is_panic();
        }
    }
    assert!(!failed, "background worker role failed");
}

async fn update_conversation_identity_page(
    state: &AppState,
    cursor: &Mutex<(Option<String>, Option<String>)>,
    settled: &Mutex<tokio::sync::mpsc::Receiver<Uuid>>,
    limit: i64,
) {
    // The forward scan can pass a request before settlement. Recheck committed
    // IDs without moving either durable scan boundary or blocking billing.
    let ids: Vec<_> = {
        let mut inbox = settled.lock().unwrap();
        std::iter::from_fn(|| inbox.try_recv().ok())
            .take(limit.clamp(1, 64) as usize)
            .map(|id| id.to_string())
            .collect()
    };
    if !ids.is_empty()
        && let Err(error) = state.db.update_conversation_identity_ids(&ids).await
    {
        tracing::warn!(%error, "settled identity refresh deferred to history scan");
    }
    let (live_after, history_before) = cursor.lock().unwrap().clone();
    tracing::debug!(target: "mtc_identity_update", stage = "tick_start",
                ?live_after, ?history_before, "conversation identity progress");
    match state
        .db
        .update_declared_conversation_identity_pages(
            live_after.as_deref(),
            history_before.as_deref(),
            limit,
        )
        .await
    {
        Ok(next) => {
            *cursor.lock().unwrap() = next;
            tracing::debug!(target: "mtc_identity_update", stage = "cursor_committed",
                        "conversation identity progress");
        }
        Err(error) => {
            tracing::debug!(target: "mtc_identity_update", stage = "tick_failed",
                        "conversation identity progress");
            tracing::error!(%error, "worker failed to publish declared conversation identities")
        }
    }
}

// Both roles must be able to make progress when the other is offline.
// Facts can commit before ordered notifications; body projection still waits
// for the terminal event. Keep all three lanes independent of archive I/O.
fn spawn_projection_inputs(
    roles: &mut JoinSet<&'static str>,
    state: &AppState,
    shutdown: &watch::Receiver<bool>,
    archive_ready: Option<Arc<tokio::sync::Notify>>,
) -> Mutex<tokio::sync::mpsc::Receiver<Uuid>> {
    let (settled, inbox) = tokio::sync::mpsc::channel(256);
    let ordered_settled = settled.clone();
    let dedicated = archive_ready.is_none();
    // Ordered projection must not wait for identity scans or response I/O.
    // Keep one writer per role: publication still serializes on the cursor.
    let ordered = state.clone();
    let stop = shutdown.clone();
    roles.spawn(async move {
        run_periodic(WRITE_INTERVAL, stop.clone(), || async {
            while !*stop.borrow() && stop.has_changed().is_ok() {
                let limit = projection_batch_limit(&ordered, dedicated);
                let projected = process_terminal_batch(
                    &ordered,
                    Uuid::now_v7(),
                    limit,
                    false,
                    &ordered_settled,
                )
                .await;
                if projected == 0 {
                    break;
                }
                if let Some(ready) = &archive_ready {
                    ready.notify_one();
                }
                // Never spin on a released lease, partial batch or failed write.
                if projected != limit {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        "terminal_stats_write"
    });
    let events = state.clone();
    let stop = shutdown.clone();
    roles.spawn(async move {
        run_periodic(WRITE_INTERVAL, stop, || async {
            if let Err(error) = events.db.publish_pending_proxy_started_events().await {
                tracing::warn!(%error, "worker failed to publish pending request events");
            }
        })
        .await;
        "request_event_delivery"
    });
    let state = state.clone();
    let shutdown = shutdown.clone();
    roles.spawn(async move {
        run_periodic(WRITE_INTERVAL, shutdown.clone(), || async {
            while !*shutdown.borrow() && shutdown.has_changed().is_ok() {
                let capacity = state
                    .db
                    .terminal_fact_capacity(projection_batch_limit(&state, dedicated));
                if capacity == 0
                    || process_terminal_batch(&state, Uuid::now_v7(), capacity, true, &settled)
                        .await
                        != capacity
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        "terminal_facts"
    });
    Mutex::new(inbox)
}

async fn run_conversation_projector(state: AppState, shutdown: watch::Receiver<bool>) {
    let (role_stop, role_shutdown) = watch::channel(false);
    let (oauth_stop, oauth_shutdown) = watch::channel(false);
    let mut roles = JoinSet::new();
    let settled = spawn_projection_inputs(&mut roles, &state, &role_shutdown, None);
    let archive_state = state.clone();
    let archive_shutdown = role_shutdown.clone();
    roles.spawn(async move {
        let cursor = Mutex::new((None, None));
        run_periodic(WRITE_INTERVAL, archive_shutdown, || async {
            // Each SQL statement uses the dedicated connection deadline. Archive
            // operations retain their existing individual I/O deadlines and lease
            // heartbeats; elapsed wall time alone never cancels progressing work.
            {
                let limit = projection_batch_limit(&archive_state, true);
                update_conversation_identity_page(&archive_state, &cursor, &settled, limit).await;
                if let Err(error) = crate::session_response_worker::process_one(&archive_state).await {
                    tracing::warn!(%error, "conversation projector response reading remains pending");
                }
            }
        }).await;
        "conversation_projector_identity"
    });
    roles.spawn(async move {
        run_conversation_archive_with_limits(&state, role_shutdown, None).await;
        "conversation_archive"
    });
    supervise_roles_with_early_oauth_shutdown(
        roles,
        OAuthRefreshRoles {
            roles: JoinSet::new(),
            stop: oauth_stop,
            shutdown: oauth_shutdown,
            grace: SHUTDOWN_GRACE,
        },
        role_stop,
        shutdown,
        SHUTDOWN_GRACE,
        BlockingTasks::new(),
    )
    .await;
}

async fn process_terminal_batch(
    state: &AppState,
    lease_owner: Uuid,
    limit: i64,
    facts_only: bool,
    settled: &tokio::sync::mpsc::Sender<Uuid>,
) -> i64 {
    let batch_started = std::time::Instant::now();
    let mut batch = crate::db::TerminalStatsWriteBatchTimings::default();
    let started = std::time::Instant::now();
    tracing::debug!(%lease_owner, stage = "claim_start", "terminal statistics write stage");
    let tasks = match state
        .db
        .claim_terminal_batch(lease_owner, limit, facts_only)
        .await
    {
        Ok(tasks) => tasks,
        Err(error) => {
            tracing::error!(%lease_owner, stage = "claim_failed",
                elapsed_ms = started.elapsed().as_millis() as u64,
                error_category = error.diagnostic_category(),
                "worker failed to claim terminal statistics write");
            return 0;
        }
    };
    tracing::debug!(%lease_owner, stage = "claim_done", count = tasks.len(),
        elapsed_ms = started.elapsed().as_millis() as u64, "terminal statistics write stage");
    let claim_ms = started.elapsed().as_millis() as u64;
    let concurrency = if facts_only { tasks.len().max(1) } else { 1 };
    let writes = stream::iter(tasks).map(|claim| async move {
        let request_id = claim.request_id;
        let started = std::time::Instant::now();
        tracing::debug!(%lease_owner, %request_id, stage = "apply_start", "terminal statistics write stage");
        let (result, timings) = state
            .db
            .write_claimed_terminal_stats_with_timings(lease_owner, claim)
            .await;
        (request_id, started, result, timings)
    }).buffer_unordered(concurrency);
    tokio::pin!(writes);
    while let Some((request_id, started, result, timings)) = writes.next().await {
        batch.observe(result.as_ref().ok().copied(), &timings);
        // Ok(false) can commit facts while deferring the ordered event. The
        // identity query checks actual settlement and skips uncommitted IDs.
        if result.is_ok() {
            let _ = settled.try_send(request_id);
        }
        match result {
            Ok(projected) => tracing::debug!(%lease_owner, %request_id, stage = "apply_done",
                projected, elapsed_ms = started.elapsed().as_millis() as u64,
                "terminal statistics write stage"),
            Err(error) => tracing::error!(%lease_owner, %request_id, stage = "apply_failed",
                elapsed_ms = started.elapsed().as_millis() as u64,
                error_category = error.diagnostic_category(),
                "worker failed to apply terminal statistics write"),
        }
    }
    // Nonempty batches emit one bounded diagnostic; idle passes stay silent.
    if batch.attempted > 0 {
        tracing::info!(facts_only, concurrency, claim_ms, claimed = batch.attempted, projected = batch.projected,
            deferred = batch.deferred, failed = batch.failed,
            cursor_busy = batch.cursor_busy, events_pending = batch.events_pending,
            batch_wall_ms = batch_started.elapsed().as_millis() as u64,
            stage_names = ?crate::db::TERMINAL_STATS_STAGE_NAMES,
            stage_sum_us = ?batch.stage_sum_us, stage_max_us = ?batch.stage_max_us,
            stage_failures = ?batch.stage_failures,
            "terminal statistics batch timing");
    }
    batch.projected as i64
}

async fn process_metered_usage_write_batch(state: &AppState, lease_owner: Uuid) {
    let tasks = match state
        .db
        .claim_metered_usage_write_tasks(lease_owner, projection_batch_limit(state, false))
        .await
    {
        Ok(tasks) => tasks,
        Err(error) => {
            state
                .metrics
                .observe_background_write(BackgroundWriteKind::MeteredUsage, false);
            tracing::error!(%error, "worker failed to claim metered usage write tasks");
            return;
        }
    };
    for task in tasks {
        match state
            .db
            .apply_claimed_metered_usage_task(lease_owner, task.reservation_id)
            .await
        {
            Ok(true) => state
                .metrics
                .observe_background_write(BackgroundWriteKind::MeteredUsage, true),
            Ok(false) => {}
            Err(error) => {
                state
                    .metrics
                    .observe_background_write(BackgroundWriteKind::MeteredUsage, false);
                tracing::error!(
                    %error,
                    reservation_id = %task.reservation_id,
                    "worker failed to project metered usage task"
                );
            }
        }
    }
}

async fn process_session_body_rebuild_recovery(state: &AppState) {
    let started = std::time::Instant::now();
    tracing::debug!(stage = "reopen_start", "conversation recovery stage");
    if let Err(error) = state
        .db
        .reopen_session_body_rebuilds((projection_batch_limit(state, false) / 4).max(1))
        .await
    {
        state
            .metrics
            .observe_background_write(BackgroundWriteKind::Conversation, false);
        tracing::error!(%error, "worker 未能把已有原始请求 JSON 和原始返回 JSON 的会话正文重新排队");
    }
    tracing::debug!(
        stage = "reopen_done",
        elapsed_ms = started.elapsed().as_millis() as u64,
        "conversation recovery stage"
    );
}

enum ArchiveRefill {
    Tick,
    Available,
    Committed(i64),
}

impl ArchiveRefill {
    fn limit(&self, available: i64) -> i64 {
        match self {
            Self::Tick | Self::Available => available,
            Self::Committed(count) => available.min(*count),
        }
    }
}

async fn next_archive_refill(
    running: &mut JoinSet<Result<bool, AppError>>,
    ticks: &mut tokio::time::Interval,
    archive_ready: Option<&tokio::sync::Notify>,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<ArchiveRefill> {
    loop {
        let result = if let Some(ready) = archive_ready {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown) => return None,
                Some(result) = running.join_next(), if !running.is_empty() => result,
                _ = ready.notified() => return Some(ArchiveRefill::Available),
                _ = ticks.tick() => return Some(ArchiveRefill::Tick),
            }
        } else {
            // A stream of successes must not starve slots waiting for backoff.
            tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown) => return None,
                _ = ticks.tick() => return Some(ArchiveRefill::Tick),
                Some(result) = running.join_next(), if !running.is_empty() => result,
            }
        };
        // A claim can take long enough for several writers to finish. Collect
        // only results already available now, before starting another claim.
        // Never wait for a slow sibling or add a batching delay.
        let mut committed = 0;
        for outcome in std::iter::once(result).chain(std::iter::from_fn(|| running.try_join_next()))
        {
            match outcome {
                Ok(Ok(true)) => committed += 1,
                Ok(Ok(false) | Err(_)) => {}
                Err(error) => tracing::error!(%error, "conversation archive task stopped"),
            }
        }
        if archive_ready.is_some() {
            return Some(ArchiveRefill::Available);
        }
        // In the dedicated role, skipped, deferred and failed siblings do
        // not earn replacements before the next tick.
        if committed > 0 {
            return Some(ArchiveRefill::Committed(committed));
        }
    }
}

#[derive(Default)]
pub(crate) struct ArchiveClaimSchedule {
    pub(crate) turn: usize,
    warm: bool,
}

impl ArchiveClaimSchedule {
    // Includes pool checkout and commit. A cold second turn must also
    // suppress acceleration on the next tick. Never cancel a transaction.
    const WARM_BUDGET: Duration = Duration::from_millis(20);

    fn extension<'a>(
        &self,
        idle_tick: Option<&'a watch::Receiver<bool>>,
        start: tokio::time::Instant,
    ) -> Option<impl FnOnce() -> bool + 'a> {
        let stop = idle_tick.filter(|_| self.warm)?;
        // Evaluate at the commit boundary, not when the tick is received.
        Some(move || {
            start.elapsed() < Self::WARM_BUDGET
                && matches!(stop.has_changed(), Ok(false))
                && !*stop.borrow()
        })
    }

    // At most two ordinary turns per idle tick. Keep their original lane
    // budgets and advance the turn only after each separate commit.
    pub(crate) async fn claim(
        &mut self,
        db: &crate::db::Database,
        owner: Uuid,
        limit: i64,
        idle_tick: Option<&watch::Receiver<bool>>,
    ) -> Result<Vec<crate::db::ConversationArchiveTask>, AppError> {
        let start = tokio::time::Instant::now();
        let mut turn = self.turn;
        let extend = self.extension(idle_tick, start);
        let result = db
            .claim_conversation_archive_segment(owner, limit, &mut turn, extend)
            .await;
        // A failed continuation must not rewind the committed first turn.
        self.turn = turn;
        self.warm = result.is_ok() && start.elapsed() < Self::WARM_BUDGET;
        result
    }
}

async fn run_conversation_archive_with_limits(
    state: &AppState,
    mut shutdown: watch::Receiver<bool>,
    archive_ready: Option<&tokio::sync::Notify>,
) {
    let dedicated = archive_ready.is_none();
    let mut running = JoinSet::new();
    let mut claims = ArchiveClaimSchedule::default();
    let mut ticks = tokio::time::interval(WRITE_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    while let Some(refill) =
        next_archive_refill(&mut running, &mut ticks, archive_ready, &mut shutdown).await
    {
        let available = conversation_projection_capacity(state, dedicated, running.len());
        let limit = refill.limit(available);
        if limit == 0 {
            continue;
        }
        let owner = Uuid::now_v7();
        let idle_tick =
            (running.is_empty() && matches!(refill, ArchiveRefill::Tick)).then_some(&shutdown);
        match claims.claim(&state.db, owner, limit, idle_tick).await {
            Ok(tasks) => {
                for task in tasks {
                    let state = state.clone();
                    running.spawn(async move {
                        let result = archive_session_body(&state, owner, task.request_id).await;
                        match &result {
                            Ok(true) => state
                                .metrics
                                .observe_background_write(BackgroundWriteKind::Conversation, true),
                            Ok(false) => {}
                            Err(error) => {
                                state.metrics.observe_background_write(
                                    BackgroundWriteKind::Conversation,
                                    false,
                                );
                                tracing::error!(
                                    error_category = error.diagnostic_category(),
                                    request_id = %task.request_id,
                                    "conversation archive remains pending"
                                );
                            }
                        }
                        result
                    });
                }
            }
            Err(error) => tracing::error!(%error, "worker could not claim conversation archives"),
        }
    }
    running.abort_all();
    while running.join_next().await.is_some() {}
}

/// 读取原始请求/返回，正文写对象存储，CNPG 仅记录引用和归档元数据。
/// locator 缺失或文档读不出来时记下原因并结束这条队列，不让客户端失败。
/// Rebuild one already claimed conversation using the normal canonical writer.
/// The caller must hold its durable archive write lease; this does not claim work
/// or apply financial archives. Missing/incomplete source remains governed
/// by the same durable outcome and coverage contract as background recovery.
pub async fn archive_session_body(
    state: &AppState,
    lease_owner: Uuid,
    request_id: Uuid,
) -> Result<bool, AppError> {
    let result = archive_session_body_with_lease(
        &state.db,
        &state.archive,
        lease_owner,
        request_id,
        false,
        None,
    )
    .await;
    // A failed locator checkout can leave the worker pool fully occupied.
    // Hand back the claim through the existing independent archive writer;
    // never queue this cleanup behind foreground work or replay the body.
    if let Err(error) = &result
        && let Err(retry_error) = state
            .persistence_db
            .defer_transient_archive_failure(&state.db, lease_owner, request_id, error)
            .await
    {
        tracing::warn!(%request_id, %retry_error, "conversation archive retry scheduling failed");
    }
    result
}

/// Exact repair keeps the same durable retry transition while returning its
/// underlying failure to the operator instead of collapsing it to `false`.
pub async fn recover_claimed_session_body(
    state: &AppState,
    lease_owner: Uuid,
    request_id: Uuid,
) -> Result<bool, AppError> {
    archive_session_body_with_lease(
        &state.db,
        &state.archive,
        lease_owner,
        request_id,
        true,
        None,
    )
    .await
}

/// Claim a single reviewed historical row, then use the normal archive writer.
pub async fn recover_exact_secondary_session_body(
    db: &crate::db::Database,
    archive: &crate::archive::ArchiveStore,
    exact: &crate::db::ExactSecondaryBodyClaim,
) -> Result<(bool, bool), AppError> {
    db.verify_reviewed_session_archive_schema().await?;
    let owner = Uuid::now_v7();
    if !db.claim_exact_secondary_session_body(exact, owner).await? {
        return Ok((false, false));
    }
    let projected =
        archive_session_body_with_lease(db, archive, owner, exact.request_id, true, Some(exact))
            .await;
    if !matches!(projected, Ok(true)) {
        db.release_exact_secondary_session_body(exact, owner)
            .await?;
    }
    Ok((true, projected?))
}

/// Finish the verified request copy and identify its exact native snapshot.
pub async fn deliver_exact_request_archive_copy(
    db: &crate::db::Database,
    exact: &crate::db::ExactRequestArchiveCopy,
) -> Result<bool, AppError> {
    deliver_exact_request_archive_copy_at_revision(db, exact, None).await
}

/// Pinning an export also requires the reviewed target and archive binding.
pub async fn deliver_exact_request_archive_copy_at_revision(
    db: &crate::db::Database,
    exact: &crate::db::ExactRequestArchiveCopy,
    expected_revision: Option<i64>,
) -> Result<bool, AppError> {
    if expected_revision.is_some_and(|revision| {
        revision <= 0 || !exact.has_expected_history_target() || !exact.has_valid_archive_identity()
    }) {
        return Err(AppError::storage("exact_request_archive_review_invalid"));
    }
    if !db.exact_request_archive_copy_is_bound(exact).await?
        || !db.exact_request_archive_root_is_readable(exact).await?
    {
        return Ok(false);
    }
    let identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        tenant_id: exact.tenant_id,
        key_id: exact.key_id,
        request_id: exact.request_id,
        created_at: exact.created_at,
    };
    deliver_reviewed_archive_history(
        db,
        &identity,
        &exact.request.object_locator,
        exact.response_gap.as_deref(),
        exact.expected_history_target.as_ref(),
        expected_revision,
    )
    .await?;
    db.exact_request_archive_copy_is_bound(exact).await
}

/// Open only the stores needed for this reviewed archive recovery.
pub async fn connect_reviewed_session_archive(
    config: &crate::config::Config,
) -> Result<(crate::db::Database, crate::archive::ArchiveStore), AppError> {
    let db = crate::db::Database::connect_for_conversation_projector(
        &config.database_url,
        config.database_max_connections,
        config.database_aux_pool_max_connections,
    )
    .await?;
    db.refresh_http_settings().await?;
    let archive = crate::archive::ArchiveStore::from_config(config).await?;
    let db = db.with_terminal_stats_write_enabled(config.terminal_stats_write_enabled);
    Ok((db.with_archive(archive.clone()), archive))
}

/// Deliver the current native history only for the reviewed and readable body.
pub async fn deliver_exact_secondary_session_history(
    db: &crate::db::Database,
    exact: &crate::db::ExactSecondaryBodyClaim,
    published_manifest: Option<&std::path::Path>,
) -> Result<bool, AppError> {
    let Some((binding, sources)) = db
        .reviewed_session_body_history_sources(exact, published_manifest)
        .await?
    else {
        return Ok(false);
    };
    let identity = crate::request_history::HistoryIdentity {
        source: "native".into(),
        tenant_id: exact.tenant_id,
        key_id: exact.key_id,
        request_id: exact.request_id,
        created_at: exact.created_at,
    };
    deliver_reviewed_archive_history(
        db,
        &identity,
        &sources[0].object_locator,
        Some(&sources[1].object_locator),
        exact.expected_history_target.as_ref(),
        None,
    )
    .await?;
    Ok(db.reviewed_history_binding(exact).await?.as_ref() == Some(&binding))
}

async fn deliver_reviewed_archive_history(
    db: &crate::db::Database,
    identity: &crate::request_history::HistoryIdentity,
    request: &str,
    response: Option<&str>,
    expected: Option<&crate::request_history::HistoryTargetIdentity>,
    expected_revision: Option<i64>,
) -> Result<(), AppError> {
    let http = db
        .http_clients
        .handle(crate::http_settings::HttpPurpose::General);
    let writer = crate::request_history::ClickHouse::from_env_role(http.clone(), "WRITER")?
        .ok_or_else(|| AppError::storage("exact_session_body_history_target_unavailable"))?;
    let reader = crate::request_history::ClickHouse::reader_from_env(http)?
        .ok_or_else(|| AppError::storage("exact_session_body_history_reader_unavailable"))?;
    let pin = expected_revision.map(
        |revision| crate::request_history::exact_native::ArchivePin {
            revision,
            request,
            response,
        },
    );
    let history = crate::request_history::exact_native::deliver(
        db, &writer, &reader, identity, expected, pin,
    )
    .await?;
    if !reviewed_archive_matches(&history.read_model["archive"], request, response) {
        return Err(AppError::storage("exact_session_body_history_changed"));
    }
    Ok(())
}

pub(crate) fn reviewed_archive_matches(
    archive: &serde_json::Value,
    request: &str,
    response: Option<&str>,
) -> bool {
    archive["request_object"].as_str() == Some(request)
        && archive.get("response_object") == Some(&serde_json::json!(response))
}

async fn archive_session_body_with_lease(
    db: &crate::db::Database,
    archive: &crate::archive::ArchiveStore,
    lease_owner: Uuid,
    request_id: Uuid,
    report_deferred_error: bool,
    exact: Option<&crate::db::ExactSecondaryBodyClaim>,
) -> Result<bool, AppError> {
    if !db
        .ensure_session_body_claim(lease_owner, request_id)
        .await?
    {
        return Ok(false);
    }
    let archive_write = Box::pin(archive_session_body_with_result(
        db,
        archive,
        lease_owner,
        request_id,
        report_deferred_error,
        exact,
    ));
    db.drive_session_body_archive_with_heartbeat(lease_owner, request_id, archive_write)
        .await
}

async fn archive_session_body_with_result(
    db: &crate::db::Database,
    archive: &crate::archive::ArchiveStore,
    lease_owner: Uuid,
    request_id: Uuid,
    report_deferred_error: bool,
    exact: Option<&crate::db::ExactSecondaryBodyClaim>,
) -> Result<bool, AppError> {
    tracing::debug!(%request_id, %lease_owner, stage = "context_start", "conversation archive stage");
    // Missing ownership evidence is not proof that the raw body is absent.
    // Keep the claim recoverable instead of acknowledging a skipped archive.
    let mut locators = db.session_body_locators(request_id).await?;
    let tenant_id = locators.tenant_id;
    let response_complete = locators.response_complete;
    if let Some(exact) = exact
        && (tenant_id != exact.tenant_id
            || !response_complete
            || locators.pending
            || locators.request != exact.request.object_locator
            || locators.response.as_deref() != Some(exact.response.object_locator.as_str()))
    {
        return Err(AppError::storage("exact_session_body_source_changed"));
    }
    #[cfg(test)]
    crate::db::Database::wait_raw_archive_gate_for_test(request_id).await;
    // A skipped, still-eligible row is contention, not a failed original.
    // Both deferrals yield only our own unfinished claim.
    let bind_capture =
        async |side: &str, object: &crate::archive::CasArchiveObject, prior: Option<&str>| {
            let binding = db
                .bind_raw_capture_for_archive(tenant_id, request_id, side, object, lease_owner)
                .await?;
            if !binding.is_bound() {
                let already_bound = binding.busy_locator_match();
                tracing::warn!(
                    %request_id, side, stage = "raw_binding_defer", busy = already_bound.is_some(),
                    matched_before = prior == Some(object.object_locator.as_str()), already_bound,
                    "conversation archive binding deferred"
                );
                if already_bound.is_some() {
                    db.defer_busy_session_body_archive(lease_owner, request_id)
                        .await?;
                } else {
                    db.defer_session_body_archive(lease_owner, request_id)
                        .await?;
                }
            }
            Ok::<_, AppError>(binding.is_bound())
        };
    tracing::debug!(%request_id, %lease_owner, stage = "raw_response_reference_start", "conversation archive stage");
    #[cfg(test)]
    crate::db::Database::semantic_coverage_test_boundary("raw_response_reference").map_err(
        |_| object_store::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::other("transient response reference read")),
        },
    )?;
    if let Some(response) = archive
        .raw_capture_reference(tenant_id, request_id, "response")
        .await?
    {
        if exact.is_some_and(|exact| !crate::archive::same_raw_bytes(&exact.response, &response)) {
            return Err(AppError::storage("exact_session_body_source_changed"));
        }
        if !db
            .ensure_session_body_claim(lease_owner, request_id)
            .await?
        {
            return Ok(false);
        }
        if exact.is_none()
            && !bind_capture("response", &response, locators.response.as_deref()).await?
        {
            return Ok(false);
        }
        locators.response = Some(response.object_locator);
        locators.pending = false;
    } else if archive
        .raw_capture_failed(tenant_id, request_id, "response")
        .await?
    {
        if exact.is_some() {
            return Err(AppError::storage("exact_session_body_source_changed"));
        }
        locators.response = None;
        locators.pending = false;
    }
    tracing::debug!(%request_id, %lease_owner, stage = "raw_request_reference_start", "conversation archive stage");
    if let Some(request) = archive
        .raw_capture_reference(tenant_id, request_id, "request")
        .await?
    {
        if exact.is_some_and(|exact| !crate::archive::same_raw_bytes(&exact.request, &request)) {
            return Err(AppError::storage("exact_session_body_source_changed"));
        }
        if !db
            .ensure_session_body_claim(lease_owner, request_id)
            .await?
        {
            return Ok(false);
        }
        if exact.is_none() && !bind_capture("request", &request, Some(&locators.request)).await? {
            return Ok(false);
        }
        locators.request = request.object_locator;
        locators.source_identity = None;
    }
    let request_capture_pending = locators.request == format!("gap://{request_id}/request")
        && !archive
            .raw_capture_failed(tenant_id, request_id, "request")
            .await?;
    if exact.is_some()
        && (locators.pending
            || request_capture_pending
            || missing_raw_document(&locators.request)
            || locators
                .response
                .as_deref()
                .is_none_or(missing_raw_document))
    {
        return Err(AppError::storage("exact_session_body_source_changed"));
    }
    if locators.pending || request_capture_pending {
        tracing::info!(%request_id, raw_pending = locators.pending, request_capture_pending, stage = "raw_pending_defer", "conversation archive stage");
        db.update_claimed_conversation_identity(lease_owner, request_id)
            .await?;
        db.defer_pending_session_body_archive(lease_owner, request_id)
            .await?;
        return Ok(false);
    }
    if missing_raw_document(&locators.request) {
        return skip_session_body(
            db,
            lease_owner,
            request_id,
            "session_body_skipped_missing_request_locator",
        )
        .await;
    }
    tracing::debug!(%request_id, %lease_owner, stage = "source_stream_start", "conversation archive stage");
    let prepared = archive
        .prepare_session_body_with_exact_sources(
            Some(db.clone()),
            tenant_id,
            request_id,
            locators.hints,
            locators.request.clone(),
            locators
                .response
                .clone()
                .filter(|locator| !missing_raw_document(locator)),
            response_complete,
            exact.map(|exact| [exact.request.clone(), exact.response.clone()]),
        )
        .await;
    #[cfg(test)]
    let prepared = prepared.and_then(|value| {
        crate::db::Database::semantic_coverage_test_boundary("source_prepare_transport").map_err(
            |_| {
                AppError::from(object_store::Error::Generic {
                    store: "test",
                    source: Box::new(std::io::Error::other("transient body preparation")),
                })
            },
        )?;
        Ok(value)
    });
    tracing::debug!(%request_id, %lease_owner, succeeded = prepared.is_ok(), stage = "source_stream_done", "conversation archive stage");
    let prepared = match prepared {
        Ok(Some(prepared)) => prepared,
        Ok(None) if exact.is_some() => {
            return Err(AppError::storage("exact_session_body_coverage_incomplete"));
        }
        Ok(None) => {
            return skip_session_body(
                db,
                lease_owner,
                request_id,
                "session_body_skipped_archive_unreadable",
            )
            .await;
        }
        Err(error) => {
            if exact.is_some() {
                return Err(error);
            }
            let transient = db.is_transient_archive_failure(&error);
            tracing::warn!(
                %request_id, stage = "source_prepare_failed", transient,
                error_category = error.diagnostic_category(),
                "conversation body preparation failed"
            );
            // The normal worker has an independent, owner-fenced handoff.
            // Do not mistake a transport failure for proof of missing source,
            // or consume its lease with the long missing-body backoff first.
            if transient && !report_deferred_error {
                return Err(error);
            }
            let retry = if let Some(identity) = locators.source_identity {
                archive.source_object_exists(&locators.request).await?
                    || (!locators.source_failed
                        && !db
                            .recover_request_source(identity, &locators.request)
                            .await?)
            } else {
                !missing_raw_document(&locators.request)
            };
            if retry {
                db.update_claimed_conversation_identity(lease_owner, request_id)
                    .await?;
                db.defer_session_body_archive(lease_owner, request_id)
                    .await?;
                return if report_deferred_error {
                    Err(error)
                } else {
                    Ok(false)
                };
            }
            if locators.source_identity.is_some() {
                // The writer's lease has been fenced and its actual source is
                // absent. Keep explicit loss evidence; SQL snapshots are not
                // substitutes for the missing original request.
                archive
                    .publish_raw_capture_failure(tenant_id, request_id, "request")
                    .await?;
                return skip_session_body(
                    db,
                    lease_owner,
                    request_id,
                    "session_body_skipped_missing_source",
                )
                .await;
            }
            return Err(error);
        }
    };
    if exact.is_some() && !prepared.coverage_complete {
        return Err(AppError::storage("exact_session_body_coverage_incomplete"));
    }
    if exact.is_none()
        && let Some(identity) = locators.source_identity
        && !locators.source_recorded
    {
        db.record_request_source(
            identity,
            &locators.request,
            prepared.request_size,
            prepared.request_digest,
            true,
        )
        .await?;
    }
    if exact.is_none() {
        for (side, prior) in [
            ("request", Some(locators.request.as_str())),
            ("response", locators.response.as_deref()),
        ] {
            if let Some(object) = archive
                .raw_capture_reference(tenant_id, request_id, side)
                .await?
                && !bind_capture(side, &object, prior).await?
            {
                return Ok(false);
            }
        }
    }
    let crate::archive::PreparedSessionBody {
        atoms,
        nodes,
        media,
        publication,
        coverage_complete,
        exact_raw_objects,
        ..
    } = prepared;
    tracing::debug!(%request_id, %lease_owner, stage = "semantic_archive_start", "conversation archive stage");
    let coverage_head = nodes.last().map(|node| node.node_hash.clone());
    let result = if let Some(exact) = exact {
        let objects = exact_raw_objects
            .ok_or_else(|| AppError::storage("exact_session_body_coverage_incomplete"))?;
        db.store_exact_secondary_session_body(
            lease_owner,
            exact,
            atoms,
            &nodes,
            &media,
            &publication,
            &objects,
        )
        .await
    } else {
        let Some(prefix) = db
            .prepare_archived_body(
                lease_owner,
                request_id,
                atoms,
                &nodes,
                &media,
                Some(tenant_id),
                coverage_complete.then_some(&publication),
            )
            .await?
        else {
            return Ok(false);
        };
        drop(nodes);
        drop(media);
        db.archive_prepared_conversation(lease_owner, request_id, prefix)
            .await
    };
    tracing::debug!(%request_id, %lease_owner, succeeded = result.is_ok(), projected = result.as_ref().ok().copied(), stage = "semantic_archive_done", "conversation archive stage");
    let projected = result?;
    #[cfg(test)]
    if projected && coverage_complete {
        // The database has actually committed. Simulate losing the result at
        // this boundary, without rolling it back or replaying archive write.
        crate::db::Database::semantic_coverage_test_boundary("archive_commit_ack")?;
    }
    if projected
        && coverage_complete
        && let Some(head) = coverage_head
    {
        let binding = db
            .semantic_archive_binding(tenant_id, request_id, &head)
            .await?
            .ok_or_else(|| AppError::storage("semantic_sql_binding_not_committed"))?;
        archive
            .confirm_semantic_coverage(&publication, &binding)
            .await?;
    }
    // Coverage confirmation is a separate durable handoff, not financial ACK
    // and not yet permission to delete raw still held by another retry owner.
    Ok(projected)
}

async fn skip_session_body(
    db: &crate::db::Database,
    lease_owner: Uuid,
    request_id: Uuid,
    reason: &'static str,
) -> Result<bool, AppError> {
    db.update_claimed_conversation_identity(lease_owner, request_id)
        .await?;
    tracing::warn!(%request_id, reason, "会话正文归档跳过这条请求");
    db.skip_session_body_archive(lease_owner, request_id, reason)
        .await?;
    Ok(false)
}

fn missing_raw_document(locator: &str) -> bool {
    locator.is_empty()
        || locator.starts_with("gap://")
        || locator.starts_with("metadata-only-json:")
        || locator.starts_with("provider-reference-json:")
}

#[cfg(test)]
#[path = "worker/supervision_tests.rs"]
mod supervision_tests;

#[cfg(test)]
mod tests {
    use crate::{
        config::Config,
        db::{CreateKeyInput, CreateUpstreamAccountInput, FinishProxyRequest, StartProxyRequest},
        metrics::RuntimeMetrics,
        model::{EnforcementMode, KeyPolicy, TokenUsage},
        provider::UpstreamCredential,
    };
    use rust_decimal::Decimal;
    use serde_json::json;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn only_a_warm_idle_archive_tick_can_extend_before_shutdown() {
        let (stop, shutdown) = watch::channel(false);
        let mut claims = ArchiveClaimSchedule::default();
        let start = tokio::time::Instant::now();
        assert!(claims.extension(Some(&shutdown), start).is_none());
        claims.warm = true;
        assert!(claims.extension(None, start).is_none());
        assert!(claims.extension(Some(&shutdown), start).unwrap()());
        let after_commit = claims.extension(Some(&shutdown), start).unwrap();
        stop.send(true).unwrap();
        assert!(!after_commit());
        let (stop, shutdown) = watch::channel(false);
        let after_commit = claims.extension(Some(&shutdown), start).unwrap();
        drop(stop);
        assert!(!after_commit());
        let (_stop, shutdown) = watch::channel(false);
        let after_commit = claims.extension(Some(&shutdown), start).unwrap();
        tokio::time::advance(ArchiveClaimSchedule::WARM_BUDGET).await;
        assert!(!after_commit());
    }

    #[tokio::test(start_paused = true)]
    async fn dedicated_archive_replaces_only_the_committed_slot_without_waiting_for_a_tick() {
        let (stop, mut shutdown) = watch::channel(false);
        let mut running = JoinSet::new();
        let mut ticks = tokio::time::interval(WRITE_INTERVAL);
        let first = next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
            .await
            .unwrap();
        assert!(matches!(first, ArchiveRefill::Tick));
        assert_eq!(first.limit(2), 2);
        let start = tokio::time::Instant::now();
        // A slow sibling must not prevent more than one batch of fast bodies.
        running.spawn(std::future::pending());
        for _ in 0..3 {
            running.spawn(async { Ok(true) });
            let refill = next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
                .await
                .unwrap();
            assert_eq!(running.len(), 1);
            assert!(matches!(refill, ArchiveRefill::Committed(1)));
            assert_eq!(
                refill.limit(2),
                1,
                "do not refill a sibling's backed-off slot"
            );
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        // A due tick still restores all slots, and a reduced budget can
        // suppress the replacement even when a successful result is waiting.
        running.spawn(async { Ok(true) });
        tokio::time::sleep(WRITE_INTERVAL).await;
        let tick = next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
            .await
            .unwrap();
        assert_eq!(tick.limit(2), 2);
        let refill = next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
            .await
            .unwrap();
        assert_eq!(refill.limit(0), 0);
        running.spawn(async { Ok(true) });
        stop.send(true).unwrap();
        tokio::time::advance(WRITE_INTERVAL).await;
        assert!(
            next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
                .await
                .is_none()
        );
        assert_eq!(running.len(), 2, "shutdown wins over completion and tick");
    }

    #[tokio::test(start_paused = true)]
    async fn archive_refill_coalesces_ready_results_but_respects_backoff_and_capacity() {
        for dedicated in [true, false] {
            let (_stop, mut shutdown) = watch::channel(false);
            let mut ticks = tokio::time::interval(WRITE_INTERVAL);
            ticks.tick().await;
            let start = tokio::time::Instant::now();
            let ready = tokio::sync::Notify::new();
            let mut running = JoinSet::new();
            running.spawn(std::future::pending());
            let finished = [
                running.spawn(async { Ok(true) }),
                running.spawn(async { Ok(false) }),
                running.spawn(async { Err(AppError::internal("archive fixture")) }),
                running.spawn(async { Ok(true) }),
            ];
            while !finished.iter().all(|task| task.is_finished()) {
                tokio::task::yield_now().await;
            }
            let refill = next_archive_refill(
                &mut running,
                &mut ticks,
                (!dedicated).then_some(&ready),
                &mut shutdown,
            )
            .await
            .unwrap();
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(running.len(), 1, "only the unfinished sibling remains");
            assert_eq!(refill.limit(4), if dedicated { 2 } else { 4 });
            assert_eq!(refill.limit(1), 1);
            assert_eq!(refill.limit(0), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dedicated_archive_waits_for_tick_after_no_progress_but_broad_worker_refills() {
        let (_stop, mut shutdown) = watch::channel(false);
        let mut running = JoinSet::new();
        let mut ticks = tokio::time::interval(WRITE_INTERVAL);
        let start = ticks.tick().await;
        running.spawn(async { Ok(false) });
        running.spawn(async { Err(AppError::NotFound) });
        running.spawn(std::future::pending()).abort();
        let refill = next_archive_refill(&mut running, &mut ticks, None, &mut shutdown)
            .await
            .unwrap();
        assert!(running.is_empty());
        assert_eq!(start.elapsed(), WRITE_INTERVAL);
        assert_eq!(refill.limit(3), 3);

        let ready = tokio::sync::Notify::new();
        let now = tokio::time::Instant::now();
        running.spawn(async { Ok(false) });
        let refill = next_archive_refill(&mut running, &mut ticks, Some(&ready), &mut shutdown)
            .await
            .unwrap();
        assert!(matches!(refill, ArchiveRefill::Available));
        assert_eq!(refill.limit(3), 3);
        ready.notify_one();
        let notified = next_archive_refill(&mut running, &mut ticks, Some(&ready), &mut shutdown)
            .await
            .unwrap();
        assert!(matches!(notified, ArchiveRefill::Available));
        assert_eq!(notified.limit(3), 3);
        assert_eq!(now.elapsed(), Duration::ZERO);
        assert!(matches!(
            next_archive_refill(&mut running, &mut ticks, Some(&ready), &mut shutdown).await,
            Some(ArchiveRefill::Tick)
        ));
    }

    #[tokio::test]
    async fn both_projectors_schedule_one_ordered_writer_without_the_identity_loop() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::initialize_for_maintenance(Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("projection-roles.db").display()
        )))
        .await
        .unwrap();
        // Pre-signal shutdown so we can inspect supervised roles without
        // racing timers, polling the database or starting the archive reader.
        let (_stop, shutdown) = watch::channel(true);
        for ready in [None, Some(Arc::new(tokio::sync::Notify::new()))] {
            let mut roles = JoinSet::new();
            let _inbox = spawn_projection_inputs(&mut roles, &state, &shutdown, ready);
            let mut names = Vec::new();
            while let Some(role) = roles.join_next().await {
                names.push(role.unwrap());
            }
            names.sort_unstable();
            assert_eq!(
                names,
                [
                    "request_event_delivery",
                    "terminal_facts",
                    "terminal_stats_write"
                ]
            );
        }
    }

    #[tokio::test]
    async fn projection_limits_use_role_defaults_and_honor_small_and_large_overrides() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("limits.db").display()
        ));
        let state = AppState::initialize_for_maintenance(config.clone())
            .await
            .unwrap();
        assert_eq!(projection_batch_limit(&state, false), 32);
        assert_eq!(projection_batch_limit(&state, true), 4);
        assert_eq!(conversation_projection_capacity(&state, false, 1), 31);
        assert_eq!(conversation_projection_capacity(&state, true, 1), 1);
        drop(state);
        config.projection_batch_limit = std::num::NonZeroU32::new(47);
        config.conversation_projection_concurrency = std::num::NonZeroU32::new(3);
        let state = AppState::initialize_for_maintenance(config).await.unwrap();
        for dedicated in [false, true] {
            assert_eq!(projection_batch_limit(&state, dedicated), 47);
            assert_eq!(conversation_projection_capacity(&state, dedicated, 1), 2);
            assert_eq!(conversation_projection_capacity(&state, dedicated, 4), 0);
        }
        state
            .runtime_settings
            .publish(crate::runtime_settings::Document {
                revision: 1,
                settings: [
                    ("projection_batch_limit".to_owned(), 1),
                    ("conversation_projection_concurrency".to_owned(), 43),
                ]
                .into(),
            });
        assert_eq!(projection_batch_limit(&state, false), 1);
        assert_eq!(conversation_projection_capacity(&state, true, 4), 39);
        state
            .runtime_settings
            .publish(crate::runtime_settings::Document {
                revision: 2,
                settings: Default::default(),
            });
        assert_eq!(projection_batch_limit(&state, true), 47);
        assert_eq!(conversation_projection_capacity(&state, true, 4), 0);
    }

    #[test]
    fn reviewed_archive_requires_an_explicit_response_gap() {
        use serde_json::json;

        let mut archive = json!({"request_object": "request"});
        assert!(!reviewed_archive_matches(&archive, "request", None));
        for value in [json!(1), json!({}), json!("response")] {
            archive["response_object"] = value;
            assert!(!reviewed_archive_matches(&archive, "request", None));
        }
        assert!(reviewed_archive_matches(
            &archive,
            "request",
            Some("response")
        ));
        archive["response_object"] = json!(null);
        assert!(reviewed_archive_matches(&archive, "request", None));
        assert!(!reviewed_archive_matches(&archive, "other", None));
    }

    #[tokio::test]
    async fn sqlite_archive_commits_while_heartbeat_renewal_is_pending() {
        use std::{future::Future, sync::Arc};

        let directory = tempfile::tempdir().unwrap();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(2)
            .connect(&format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("heartbeat.db").display()
            ))
            .await
            .unwrap();
        sqlx::query("CREATE TABLE lease (owner TEXT PRIMARY KEY, archived INTEGER NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        let owner = Uuid::now_v7();
        sqlx::query("INSERT INTO lease VALUES (?, 0)")
            .bind(owner.to_string())
            .execute(&pool)
            .await
            .unwrap();
        // Check out the renewal connection before taking the archive write lock.
        // Its UPDATE must not report pool acquisition as SQL Pending.
        let renewal_connection = pool.acquire().await.unwrap();
        let mut transaction = pool.begin().await.unwrap();
        assert_eq!(pool.size(), 2);
        assert_eq!(pool.num_idle(), 0);
        // Hold the same real SQLite write lock needed by the heartbeat UPDATE.
        sqlx::query("UPDATE lease SET archived = 1 WHERE owner = ?")
            .bind(owner.to_string())
            .execute(&mut *transaction)
            .await
            .unwrap();
        let pending = Arc::new(tokio::sync::Notify::new());
        let archive_pending = pending.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let archive = async move {
            started.send(()).unwrap();
            archive_pending.notified().await;
            transaction.commit().await?;
            eprintln!("archive heartbeat contract: renewal_pending -> archive_committed");
            Ok(true)
        };
        let mut renewal_connection = Some(renewal_connection);
        let renew_pending = pending.clone();
        tokio::time::pause();
        let task = tokio::spawn(crate::db::Database::drive_archive_with_heartbeat(
            owner,
            Uuid::now_v7(),
            archive,
            move || {
                let mut connection = renewal_connection
                    .take()
                    .expect("archive completes during its first pending heartbeat");
                let pending = renew_pending.clone();
                async move {
                    let renewal =
                        sqlx::query("UPDATE lease SET archived = archived WHERE owner = ?")
                            .bind(owner.to_string())
                            .execute(&mut *connection);
                    tokio::pin!(renewal);
                    std::future::poll_fn(|cx| {
                        let result = renewal.as_mut().poll(cx);
                        if result.is_pending() {
                            // This notification is emitted only after polling the actual SQL.
                            pending.notify_one();
                        }
                        result
                    })
                    .await?;
                    Ok(true)
                }
            },
        ));
        ready.await.unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::time::resume();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("archive must progress while its heartbeat waits")
                .unwrap()
                .unwrap()
        );
        let archived: i64 = sqlx::query_scalar("SELECT archived FROM lease WHERE owner = ?")
            .bind(owner.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(archived, 1);
        pool.close().await;
    }

    #[tokio::test]
    async fn oauth_worker_keeps_durable_refresh_and_continues_after_stalled_price_followup() {
        use tokio::io::AsyncReadExt;

        let directory = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        let price_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let price_url = format!("http://{}/prices", price_listener.local_addr().unwrap());
        let mut config = Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("worker-oauth-followup.db").display()
        ));
        config.pricing_models_dev_url = price_url.clone();
        config.pricing_litellm_url = price_url.clone();
        config.pricing_openrouter_url = price_url;
        let state = AppState::initialize(config).await.unwrap();
        Mock::given(method("POST"))
            .and(path("/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "accessToken": "fresh-access"
            })))
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"id":"test-model"}]
            })))
            .expect(2)
            .mount(&server)
            .await;
        let (price_started, price_started_rx) = tokio::sync::oneshot::channel();
        let (stop_price, stop_price_rx) = tokio::sync::oneshot::channel();
        let price_server = tokio::spawn(async move {
            let (mut stream, _) = price_listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            let read = stream.read(&mut request).await.unwrap();
            assert!(read > 0, "price request closed before sending bytes");
            price_started.send(()).unwrap();
            {
                let read_to_eof = async {
                    let mut eof = [0_u8; 1];
                    while stream.read(&mut eof).await.unwrap() != 0 {}
                };
                tokio::pin!(read_to_eof);
                tokio::select! {
                    biased;
                    _ = read_to_eof.as_mut() => {}
                    _ = stop_price_rx => {}
                }
            }
            drop(stream);
        });
        let blocking = BlockingTasks::new();
        let mut accounts = Vec::new();
        for name in ["first", "next"] {
            let account = state
                .db
                .create_upstream_account(
                    CreateUpstreamAccountInput {
                        tenant_external_id: "worker-oauth-followup".into(),
                        name: name.into(),
                        driver: "http-json".into(),
                        config: json!({"base_url": server.uri()}),
                        credential: UpstreamCredential::OAuth {
                            access_token: "expired-access".into(),
                            refresh_token: Some("refresh-token".into()),
                            expires_at: Some(1),
                            header: "authorization".into(),
                            prefix: "Bearer ".into(),
                            adapter_state: None,
                            proxy_url: None,
                            proxy_network_scope: None,
                        },
                        oauth_session_id: Some(Uuid::now_v7()),
                        oauth_driver: Some("cursor".into()),
                        oauth_refresh_url: Some(format!("{}/refresh", server.uri())),
                    },
                    state.config.key_pepper.as_bytes(),
                )
                .await
                .unwrap();
            accounts.push(account);
        }

        let mut price_started_rx = Some(price_started_rx);
        for (index, account) in accounts.iter().enumerate() {
            tokio::time::timeout(
                Duration::from_secs(5),
                refresh_expiring_oauth(&state, account.id, 1, &blocking),
            )
            .await
            .expect("catalog must not wait for stalled price follow-up")
            .unwrap();
            if index == 0 {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    price_started_rx
                        .take()
                        .expect("first price event is pending"),
                )
                .await
                .expect("background price request must reach the price source")
                .unwrap();
            }
            assert!(
                !price_server.is_finished(),
                "price request must remain blocked during both renewal checks"
            );
            let (current, _) = state
                .db
                .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
                .await
                .unwrap();
            assert_eq!(current.credential_generation, 2);
            let catalog = state
                .db
                .upstream_model_catalog(account.id, "worker-oauth-followup", None, 100)
                .await
                .unwrap();
            assert_eq!(catalog.status, "ready");
            assert_eq!(catalog.models.len(), 1);
        }

        let mut pending_tasks = blocking.close();
        pending_tasks.abort_all();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(result) = pending_tasks.join_next().await {
                if let Err(error) = result {
                    assert!(
                        error.is_cancelled(),
                        "background price task failed: {error}"
                    );
                }
            }
        })
        .await
        .expect("test cleanup must reap blocked price tasks");
        let _ = stop_price.send(());
        tokio::time::timeout(Duration::from_secs(5), price_server)
            .await
            .expect("test cleanup must terminate the stalled price request")
            .unwrap();
        server.verify().await;
    }

    #[tokio::test]
    async fn oauth_rejected_generation_renews_once_and_failed_readback_does_not_requeue() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::initialize(Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("oauth-rejection-cycle.db").display()
        )))
        .await
        .unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/refresh"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"accessToken":"fresh-access"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1internal:retrieveUserQuotaSummary"))
            .respond_with(ResponseTemplate::new(401))
            .expect(3)
            .mount(&server)
            .await;
        let account = state.db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id: "oauth-rejection-cycle".into(), name: "fixture".into(),
            driver: crate::provider::antigravity::DRIVER.into(), config: json!({"base_url":server.uri(), "control_url":server.uri(), "project_id":"fixture-project"}),
            credential: UpstreamCredential::OAuth {
                access_token: "old-access".into(), refresh_token: Some("fixture-refresh".into()),
                expires_at: Some(crate::db::unix_millis() + 86_400_000), header: "authorization".into(),
                prefix: "Bearer ".into(), adapter_state: None, proxy_url: None, proxy_network_scope: None,
            }, oauth_session_id: Some(Uuid::now_v7()), oauth_driver: Some("cursor".into()),
            oauth_refresh_url: Some(format!("{}/refresh", server.uri())),
        }, state.config.key_pepper.as_bytes()).await.unwrap();
        let read = async |trigger| {
            let (account, credential) = state
                .db
                .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
                .await
                .unwrap();
            let snapshot = state
                .upstream_quota
                .read_fresh(
                    &state,
                    &account,
                    &credential,
                    "oauth-rejection-cycle",
                    trigger,
                )
                .await;
            assert_eq!(
                serde_json::to_value(snapshot).unwrap()["error_code"],
                "quota_not_authorized"
            );
        };
        assert!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap()
                .is_empty()
        );
        read(crate::upstream_quota::QuotaReadTrigger::BackgroundRecovery).await;
        state.upstream_quota.oauth_rejections.flush(&state).await;
        assert_eq!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap(),
            vec![(account.id, 1)]
        );
        refresh_expiring_oauth(&state, account.id, 1, &BlockingTasks::new())
            .await
            .unwrap();
        // A process lost after claiming a read leaves a reclaimable read-only lease.
        let abandoned = crate::db::unix_millis() - 120_001;
        assert!(
            state
                .db
                .claim_rejected_oauth_verification(account.id, 1, abandoned)
                .await
                .unwrap()
        );
        // A's verification waits for quota admission while B's natural expiry
        // still completes its real mock refresh on the original renewal lane.
        let paused = state.upstream_quota.pause_reads_for_test().await;
        let verify_state = state.clone();
        let verification = tokio::spawn(async move {
            crate::upstream_quota::oauth_recovery::verify_batch(&verify_state)
                .await
                .unwrap();
        });
        Mock::given(method("POST"))
            .and(path("/refresh-b"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"accessToken":"fresh-b"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
            .mount(&server)
            .await;
        let next = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: "oauth-rejection-cycle".into(),
                    name: "naturally-expiring".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url":server.uri()}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "old-b".into(),
                        refresh_token: Some("fixture-refresh-b".into()),
                        expires_at: Some(crate::db::unix_millis() - 1),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: None,
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(format!("{}/refresh-b", server.uri())),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap(),
            vec![(next.id, 1)]
        );
        tokio::time::timeout(
            Duration::from_secs(10),
            refresh_expiring_oauth(&state, next.id, 1, &BlockingTasks::new()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            state
                .db
                .upstream_account_with_credential(next.id, state.config.key_pepper.as_bytes())
                .await
                .unwrap()
                .0
                .credential_generation,
            2
        );
        assert!(
            !verification.is_finished(),
            "B renewed while A's quota read remained paused"
        );
        drop(paused);
        verification.await.unwrap();
        state.upstream_quota.oauth_rejections.flush(&state).await;
        // A late finisher cannot overwrite the reclaimed verification result.
        state
            .db
            .finish_rejected_oauth_verification(account.id, 1, abandoned, None)
            .await
            .unwrap();
        assert!(
            state
                .db
                .list_rejected_oauth_verifications(crate::db::unix_millis(), 20)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            state
                .db
                .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
                .await
                .unwrap()
                .0
                .credential_generation,
            2
        );
        assert!(
            state
                .db
                .has_rejected_oauth_generation(account.id, 1)
                .await
                .unwrap()
        );
        assert!(
            !state
                .db
                .has_rejected_oauth_generation(account.id, 2)
                .await
                .unwrap()
        );
        assert!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap()
                .is_empty()
        );
        // A replayed completion retains the same claim and cannot reread again.
        refresh_expiring_oauth(&state, account.id, 1, &BlockingTasks::new())
            .await
            .unwrap();
        crate::upstream_quota::oauth_recovery::verify_batch(&state)
            .await
            .unwrap();
        // An independent user read can report new evidence without refreshing
        // inline. No second refresh is dispatched by this test or by readback.
        read(crate::upstream_quota::QuotaReadTrigger::Manual).await;
        state.upstream_quota.oauth_rejections.flush(&state).await;
        assert_eq!(
            state
                .db
                .list_managed_oauth_refresh_candidates(crate::db::unix_millis(), 20)
                .await
                .unwrap(),
            vec![(account.id, 2)]
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn oauth_worker_reclaims_stale_undispatched_claim_but_not_unknown_outcome() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("worker-oauth-claim.db").display()
        );
        let state = AppState::initialize(Config::for_test(database_url.clone()))
            .await
            .unwrap();
        let test_pool = sqlx::AnyPool::connect(&database_url).await.unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "accessToken": "fresh-access"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let make_account = |name: &str| CreateUpstreamAccountInput {
            tenant_external_id: "worker-oauth-claim".into(),
            name: name.into(),
            driver: "http-json".into(),
            config: json!({"base_url": "https://api.example.test"}),
            credential: UpstreamCredential::OAuth {
                access_token: "expired-access".into(),
                refresh_token: Some("refresh-token".into()),
                expires_at: Some(1),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            },
            oauth_session_id: Some(Uuid::now_v7()),
            oauth_driver: Some("cursor".into()),
            oauth_refresh_url: Some(format!("{}/refresh", server.uri())),
        };
        let account = state
            .db
            .create_upstream_account(
                make_account("undispatched"),
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let recovery_key = format!("oauth-worker-{}-generation-1", account.id);
        state
            .db
            .claim_upstream_oauth_refresh(
                account.id,
                &recovery_key,
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let blocking = BlockingTasks::new();
        assert!(matches!(
            refresh_expiring_oauth(&state, account.id, 1, &blocking).await,
            Err(AppError::Conflict(_))
        ));
        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
        )
        .bind(account.id.to_string())
        .execute(&test_pool)
        .await
        .unwrap();
        refresh_expiring_oauth(&state, account.id, 1, &blocking)
            .await
            .unwrap();
        let refreshed = state
            .db
            .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(refreshed.0.credential_generation, 2);

        let uncertain = state
            .db
            .create_upstream_account(
                make_account("dispatched"),
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let uncertain_key = format!("oauth-worker-{}-generation-1", uncertain.id);
        state
            .db
            .claim_upstream_oauth_refresh(
                uncertain.id,
                &uncertain_key,
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        state
            .db
            .mark_upstream_oauth_refresh_request_started(uncertain.id, &uncertain_key)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE upstream_oauth_refresh_leases SET lease_expires_at = 0 WHERE account_id = $1",
        )
        .bind(uncertain.id.to_string())
        .execute(&test_pool)
        .await
        .unwrap();
        assert!(matches!(
            refresh_expiring_oauth(&state, uncertain.id, 1, &blocking).await,
            Err(AppError::Conflict(message)) if message.contains("outcome is unknown")
        ));
        // Both a manual endpoint and a stale worker takeover may have saved a
        // result under a key different from the deterministic generation key.
        for pending_key in ["manual-refresh-result", "oauth-worker-takeover-result"] {
            let pending = state
                .db
                .create_upstream_account(
                    make_account(pending_key),
                    state.config.key_pepper.as_bytes(),
                )
                .await
                .unwrap();
            state
                .db
                .claim_upstream_oauth_refresh(
                    pending.id,
                    pending_key,
                    state.config.key_pepper.as_bytes(),
                )
                .await
                .unwrap();
            state
                .db
                .mark_upstream_oauth_refresh_request_started(pending.id, pending_key)
                .await
                .unwrap();
            let saved = UpstreamCredential::OAuth {
                access_token: "already-refreshed-access".into(),
                refresh_token: Some("already-rotated-refresh".into()),
                expires_at: Some(crate::db::unix_millis() + 900_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: None,
                proxy_url: None,
                proxy_network_scope: None,
            };
            let encrypted =
                crate::provider::seal_credential(&saved, state.config.key_pepper.as_bytes())
                    .unwrap();
            sqlx::query("UPDATE upstream_oauth_refresh_leases SET pending_credential_ciphertext = $1, pending_expires_at = $2, lease_expires_at = 0 WHERE account_id = $3")
                .bind(encrypted).bind(saved.expires_at()).bind(pending.id.to_string())
                .execute(&test_pool).await.unwrap();
            refresh_expiring_oauth(&state, pending.id, 1, &blocking)
                .await
                .unwrap();
            let installed = state
                .db
                .upstream_account_with_credential(pending.id, state.config.key_pepper.as_bytes())
                .await
                .unwrap();
            assert_eq!(installed.0.credential_generation, 2);
            assert_eq!(
                serde_json::to_value(&installed.1).unwrap()["refresh_token"],
                "already-rotated-refresh"
            );
        }

        // A new authorization installed after the scheduler's snapshot must
        // not be refreshed with the old selected generation.
        let replaced = state
            .db
            .create_upstream_account(
                make_account("manual-replacement"),
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let (_, replacement) = state
            .db
            .upstream_account_with_credential(replaced.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        state
            .db
            .rotate_upstream_credential(
                replaced.id,
                replacement,
                "operator-replacement",
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert!(matches!(
            refresh_expiring_oauth(&state, replaced.id, 1, &blocking).await,
            Err(AppError::Conflict(message)) if message.contains("changed after automatic refresh")
        ));
        let installed = state
            .db
            .upstream_account_with_credential(replaced.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(installed.0.credential_generation, 2);
        let claims: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM upstream_oauth_refresh_leases WHERE account_id = $1",
        )
        .bind(replaced.id.to_string())
        .fetch_one(&test_pool)
        .await
        .unwrap();
        assert_eq!(claims, 0, "stale scheduling must roll back its claim");
        server.verify().await;
    }

    #[tokio::test]
    async fn write_tick_drains_metered_usage_and_records_a_fixed_metric() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("worker-metered-write.db").display()
        );
        let state = AppState::initialize(Config::for_test(database_url))
            .await
            .unwrap();
        let pepper = state.config.key_pepper.as_bytes();
        let issued = state
            .db
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "worker-metered-write".to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "worker-metered-write".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        enforcement_mode: EnforcementMode::MeteredUnlimited,
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::ONE,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let key = state
            .db
            .authenticate_key(&issued.key, pepper)
            .await
            .unwrap();
        let price = state
            .db
            .upsert_model_price("worker-metered-write", "USD", Decimal::ONE, Decimal::ONE)
            .await
            .unwrap();
        let request_id = Uuid::now_v7();
        let reservation = state
            .db
            .start_proxy_request(StartProxyRequest {
                request_id,
                key: &key,
                price: &price,
                input_token_ceiling: 1,
                output_token_ceiling: 1,
                protocol: "openai",
                model: "worker-metered-write",
                request_object: "gap://worker-metered-write/request",
                upstream_account_id: None,
                model_route_id: None,
            })
            .await
            .unwrap();
        state
            .db
            .finish_proxy_request(FinishProxyRequest {
                terminal_cause: None,
                usage_basis: None,
                first_output_ms: None,
                generation_duration_ms: None,
                request_id,
                tenant_id: key.tenant_id,
                reservation: &reservation,
                input_token_ceiling: 1,
                output_token_ceiling: 1,
                requested_service_tier: None,
                status_code: 200,
                duration_ms: 1,
                usage: TokenUsage {
                    input_tokens: 1,
                    output_tokens: 1,
                    ..TokenUsage::default()
                },
                error_code: None,
                response_object: "gap://worker-metered-write/response",
                routing_session_id: None,
                routing_terminal_observed_at: None,
                conversation: None,
            })
            .await
            .unwrap();

        process_metered_usage_write_batch(&state, Uuid::now_v7()).await;

        assert!(
            state
                .db
                .claim_metered_usage_write_tasks(
                    Uuid::now_v7(),
                    projection_batch_limit(&state, false)
                )
                .await
                .unwrap()
                .is_empty()
        );
        assert!(state.metrics.render(&RuntimeMetrics::default()).contains(
            "memeloop_token_center_background_projections_total{queue=\"metered_usage\",outcome=\"completed\"} 1"
        ));
    }
}
