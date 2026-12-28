use std::collections::BTreeMap;

use clap::{Subcommand, ValueEnum};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use super::{ClickHouse, DailyBucket, HistoryError, HistoryIdentity, HistoryQuery, HistoryScope};
use crate::{
    AppState,
    config::Config,
    db::{Database, RequestListFilter},
};

#[derive(Debug, Subcommand)]
pub enum HistoryCommand {
    /// Opt-in capped global incremental delivery; no session-only filtering or backfill.
    DeliverIncremental {
        #[arg(long, default_value_t = false)]
        enabled: bool,
        #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(i64).range(1..=64))]
        page_size: i64,
    },
    Start,
    /// Verify a consistent source baseline; this does not authorize cutover.
    BaselineSource {
        #[arg(long)]
        owner: uuid::Uuid,
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(i64).range(1..=64))]
        page_size: i64,
        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=3600))]
        max_seconds: u64,
    },
    /// Abort a lost source snapshot and release only its exact delivery fence.
    AbortBaseline {
        #[arg(long)]
        owner: uuid::Uuid,
        #[arg(long)]
        epoch: i64,
    },
    /// Cap subsequent delivery revisions; capture continues, quiescence is not proved.
    FenceDelivery {
        #[arg(long)]
        owner: uuid::Uuid,
    },
    /// Resume exactly the inspected maintenance fence, preserving all queued work.
    ResumeDelivery {
        #[arg(long)]
        owner: uuid::Uuid,
        #[arg(long)]
        epoch: i64,
    },
    /// Install only free source tables while capture remains off; retry pending tables later.
    Bootstrap,
    /// Validate every installed definition, then atomically enable capture without DDL.
    Activate,
    /// Upgrade known off-mode functions without reinstalling source triggers.
    PrepareActivation,
    /// Upgrade only the known account-update capture function, preserving capture state.
    UpgradeUpstreamCapture,
    UpgradeTerminalCapture,
    /// Inspect the post-commit old-transaction cohort; Changed means still draining.
    CaptureHorizon,
    /// Re-export every retained source after upgrading the read-model contract.
    Refresh,
    Backfill {
        #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(i64).range(1..))]
        page_size: i64,
    },
    /// Queue one source page; delivery remains with the asynchronous exporter.
    BackfillPage {
        #[arg(long, value_enum)]
        source: Option<super::HistorySource>,
        /// Exact persisted native/event cursor JSON including activation epoch.
        #[arg(long)]
        expected_checkpoint: Option<String>,
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(i64).range(1..=64))]
        page_size: i64,
    },
    /// Export one bounded page through the ordinary lease and exact ACK path.
    ExportPage {
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(i64).range(1..=500))]
        page_size: i64,
        /// JSON manifest of reviewed native {identity,revision} pairs.
        #[arg(long, requires = "manifest_sha256")]
        native_page: Option<std::path::PathBuf>,
        #[arg(long, requires = "native_page")]
        manifest_sha256: Option<String>,
    },
    /// Deliver only one already-journaled event revision; no source cursor is advanced.
    ExportExactEvent {
        #[arg(long)]
        request_id: uuid::Uuid,
        #[arg(long)]
        tenant_id: uuid::Uuid,
        #[arg(long)]
        key_id: uuid::Uuid,
        #[arg(long)]
        created_at: i64,
        #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
        revision: i64,
    },
    Drain {
        #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(i64).range(1..))]
        page_size: i64,
    },
    Verify,
    Switch,
    Rollback,
    Status,
}

fn require_receipt_capability(
    database_url: &str,
    report: Option<&crate::db::capability::CapabilityReport>,
) -> Result<(), sqlx::Error> {
    // Keep the same backend classification as Database::connect. Only SQLite
    // has the pre-capability proof path; an uninitialized PostgreSQL does not.
    if database_url.starts_with("sqlite:") {
        return Ok(());
    }
    report
        .ok_or_else(|| {
            sqlx::Error::Protocol(
                "history proof requires a verified PostgreSQL schema at or above 163".into(),
            )
        })?
        .require("history.baseline_receipt.v1")
}

pub async fn command(config: &Config, command: HistoryCommand) -> Result<Value, HistoryError> {
    if let HistoryCommand::DeliverIncremental { enabled, page_size } = &command {
        return super::delivery::command(config, *enabled, *page_size).await;
    }
    let exact_scope = match &command {
        HistoryCommand::ExportExactEvent {
            request_id,
            tenant_id,
            key_id,
            created_at,
            revision,
        } => Some(super::ExactEventExport {
            identity: super::HistoryIdentity {
                source: "event".into(),
                request_id: *request_id,
                tenant_id: *tenant_id,
                key_id: *key_id,
                created_at: *created_at,
            },
            revision: *revision,
        }),
        _ => None,
    };
    let database =
        Database::connect_for_migration(&config.database_url, config.database_max_connections)
            .await?;
    let proof = matches!(
        &command,
        HistoryCommand::BaselineSource { .. } | HistoryCommand::Verify | HistoryCommand::Switch
    );
    let capture = matches!(
        &command,
        HistoryCommand::Start
            | HistoryCommand::Refresh
            | HistoryCommand::Bootstrap
            | HistoryCommand::PrepareActivation
            | HistoryCommand::Activate
    );
    // Each CLI invocation opens a fresh pool. Install the verified track before
    // deriving capture definitions, without requiring already-installed triggers
    // or enabling deferred producers in this maintenance process.
    let database = if proof || capture {
        let report = database
            .verify_capabilities(crate::db::capability::CapabilityRole::HistoryReader)
            .await?;
        if proof {
            require_receipt_capability(&config.database_url, report.as_ref())?;
        }
        database.with_deferred_request_events(crate::config::DeferredRequestEvents::Off)?
    } else {
        database
    };
    if matches!(command, HistoryCommand::Rollback) {
        database.history_switch(false).await?;
        return Ok(json!({"mode": "shadow"}));
    }
    if matches!(command, HistoryCommand::Status) {
        return Ok(json!({
            "mode": database.history_mode().await?,
            "pending": database.history_pending_count().await?,
            "backfill_done": database.history_backfill_done().await?,
            "revision": database.history_revision().await?,
            "delivery_fence": database.history_delivery_status().await?,
        }));
    }
    match &command {
        HistoryCommand::UpgradeTerminalCapture => {
            return database.history_upgrade_terminal_capture().await;
        }
        HistoryCommand::UpgradeUpstreamCapture => {
            return database.history_upgrade_upstream_capture().await;
        }
        HistoryCommand::BackfillPage {
            page_size,
            source,
            expected_checkpoint,
        } => {
            if let Some(expected) = expected_checkpoint {
                let expected: super::HistoryBackfillCheckpoint = serde_json::from_str(expected)?;
                if source.map(super::HistorySource::as_str) != Some(expected.source.as_str()) {
                    return Err(HistoryError::Invalid(
                        "expected checkpoint requires matching explicit source",
                    ));
                }
                return Ok(serde_json::to_value(
                    database
                        .history_backfill_expected_page(*page_size, &expected)
                        .await?,
                )?);
            }
            let queued = database
                .history_backfill_source_page(*page_size, *source)
                .await?;
            return Ok(json!({
                "queued": queued,
                "source": source.map(super::HistorySource::as_str),
                "backfill_done": database.history_backfill_done().await?,
            }));
        }
        HistoryCommand::PrepareActivation => {
            database.history_prepare_activation().await?;
            return Ok(json!({"mode":"off","functions_prepared":true}));
        }
        HistoryCommand::CaptureHorizon => {
            let ready = database.history_capture_horizon_ready().await?;
            return Ok(json!({"capture_horizon_ready":ready,"cutover_verified":false}));
        }
        HistoryCommand::AbortBaseline { owner, epoch } => {
            database
                .history_abort_source_snapshot(*owner, *epoch)
                .await?;
            return database.history_delivery_status().await;
        }
        HistoryCommand::FenceDelivery { owner } => {
            return database.history_fence_delivery(*owner).await;
        }
        HistoryCommand::ResumeDelivery { owner, epoch } => {
            database.history_resume_delivery(*owner, *epoch).await?;
            return database.history_delivery_status().await;
        }
        _ => {}
    }
    let database = if matches!(
        &command,
        HistoryCommand::Backfill { .. }
            | HistoryCommand::BaselineSource { .. }
            | HistoryCommand::Drain { .. }
            | HistoryCommand::ExportPage { .. }
            | HistoryCommand::ExportExactEvent { .. }
            | HistoryCommand::Verify
            | HistoryCommand::Switch
            | HistoryCommand::Refresh
    ) {
        database.with_archive(crate::archive::ArchiveStore::from_config(config).await?)
    } else {
        database
    };
    database.refresh_http_settings().await?;
    database.start_http_settings_refresh();
    let role = match command {
        HistoryCommand::Start
        | HistoryCommand::Bootstrap
        | HistoryCommand::Activate
        | HistoryCommand::PrepareActivation
        | HistoryCommand::Refresh => "ADMIN",
        HistoryCommand::Verify | HistoryCommand::Switch => "READER",
        _ => "WRITER",
    };
    let client = ClickHouse::from_env_role(
        database
            .http_clients
            .handle(crate::http_settings::HttpPurpose::General),
        role,
    )?
    .ok_or(HistoryError::Invalid("MTC_REQUEST_HISTORY_URL is required"))?;
    match command {
        HistoryCommand::DeliverIncremental { .. } => {
            unreachable!("handled before database startup")
        }
        HistoryCommand::BaselineSource {
            owner,
            page_size,
            max_seconds,
        } => {
            let reader = ClickHouse::reader_from_env(
                database
                    .http_clients
                    .handle(crate::http_settings::HttpPurpose::General),
            )?
            .ok_or(HistoryError::Invalid("request history reader is required"))?;
            let source_database = database
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool();
            let mut source = database
                .history_begin_source_snapshot(&source_database, owner)
                .await?;
            let epoch = source.receipt["epoch"]
                .as_i64()
                .ok_or(HistoryError::Mismatch)?;
            let result = tokio::time::timeout(std::time::Duration::from_secs(max_seconds), async {
                while source
                    .verify_next_page(&database, &client, &reader, page_size)
                    .await?
                    != 0
                {}
                source.verify_surface_parity(&database, &reader).await?;
                source.finish(&database).await
            })
            .await
            .unwrap_or(Err(HistoryError::Changed));
            match result {
                Ok(receipt) => return Ok(receipt),
                Err(error) => {
                    // No cursor is resumed with a replacement RR snapshot.
                    // All queued delta survives this exact-epoch release.
                    database.history_abort_source_snapshot(owner, epoch).await?;
                    return Err(error);
                }
            }
        }
        HistoryCommand::Start => {
            client.initialize().await?;
            database.history_start().await?;
        }
        HistoryCommand::Bootstrap => {
            client.initialize().await?;
            return database.history_bootstrap_capture().await;
        }
        HistoryCommand::PrepareActivation => {
            database.history_prepare_activation().await?;
            return Ok(json!({"mode":"off","functions_prepared":true}));
        }
        HistoryCommand::CaptureHorizon => {
            let ready = database.history_capture_horizon_ready().await?;
            return Ok(json!({"capture_horizon_ready":ready,"cutover_verified":false}));
        }
        HistoryCommand::Activate => {
            client.initialize().await?;
            database.history_activate_capture().await?;
        }
        HistoryCommand::Refresh => {
            client.initialize().await?;
            database.history_start().await?;
            // Frozen snapshots must be acknowledged before checkpoints replay
            // every source with the upgraded read model.
            drain(&database, &client, 500).await?;
            database.history_refresh().await?;
        }
        HistoryCommand::Backfill { page_size } => {
            let lease_database = database
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool();
            while !database.history_backfill_done().await? {
                database.history_backfill_page(page_size).await?;
                if export_page_with_lease(&database, &lease_database, &client, page_size).await?
                    == 0
                    && !database.history_delivery_status().await?["ceiling"].is_null()
                {
                    return Err(HistoryError::Changed);
                }
            }
            drain(&database, &client, page_size).await?;
        }
        HistoryCommand::ExportPage {
            page_size,
            native_page: Some(path),
            manifest_sha256,
        } => {
            let bytes = tokio::fs::read(path)
                .await
                .map_err(|_| HistoryError::Invalid("native history manifest unavailable"))?;
            if Some(format!("{:x}", Sha256::digest(&bytes))) != manifest_sha256 {
                return Err(HistoryError::Mismatch);
            }
            let scopes = super::exact_native::parse_page(bytes.as_slice(), page_size)?;
            let reader = ClickHouse::reader_from_env(
                database
                    .http_clients
                    .handle(crate::http_settings::HttpPurpose::General),
            )?
            .ok_or(HistoryError::Invalid("history reader required"))?;
            return super::exact_native::deliver_page(&database, &client, &reader, &scopes).await;
        }
        HistoryCommand::ExportPage { .. } | HistoryCommand::ExportExactEvent { .. } => {
            let page_size = if let HistoryCommand::ExportPage { page_size, .. } = command {
                page_size
            } else {
                1
            };
            let lease_database = database
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool();
            return Ok(
                match export_batch_scoped(
                    &database,
                    &lease_database,
                    &client,
                    page_size,
                    exact_scope.as_slice(),
                )
                .await
                {
                    Ok(report) if exact_scope.is_some() => exact_export_report(&report),
                    Ok(report) => {
                        json!({"status":"completed","attempted":report.attempted,"acked":report.acked,"deferred":report.attempted.saturating_sub(report.acked),"operation_failed":false})
                    }
                    Err(failure) => {
                        json!({"status":"failed","attempted":failure.attempted,"acked":failure.acked,"deferred":failure.acked.map(|acked| failure.attempted.saturating_sub(acked)),"operation_failed":true,"stage":failure.stage,"batch_first_source":failure.source,"batch_first_revision":failure.revision,"diagnostic":failure.error.safe_diagnostic()})
                    }
                },
            );
        }
        HistoryCommand::Drain { page_size } => drain(&database, &client, page_size).await?,
        HistoryCommand::Verify => return verify(&database, &client).await,
        HistoryCommand::Switch => {
            verify(&database, &client).await?;
            database.history_switch(true).await?;
        }
        HistoryCommand::Rollback
        | HistoryCommand::Status
        | HistoryCommand::UpgradeTerminalCapture
        | HistoryCommand::UpgradeUpstreamCapture
        | HistoryCommand::BackfillPage { .. }
        | HistoryCommand::FenceDelivery { .. }
        | HistoryCommand::ResumeDelivery { .. }
        | HistoryCommand::AbortBaseline { .. } => unreachable!(),
    }
    Ok(
        json!({"mode": database.history_mode().await?, "pending": database.history_pending_count().await?}),
    )
}

pub async fn export_page(
    database: &Database,
    client: &ClickHouse,
    page_size: i64,
) -> Result<usize, HistoryError> {
    let lease_database = database
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool();
    export_page_with_lease(database, &lease_database, client, page_size).await
}

pub(super) async fn export_page_with_lease(
    database: &Database,
    lease_database: &Database,
    client: &ClickHouse,
    page_size: i64,
) -> Result<usize, HistoryError> {
    export_batch(database, lease_database, client, page_size)
        .await
        .map(|report| report.attempted)
        .map_err(|failure| failure.error)
}

pub(super) struct ExportReport {
    pub(super) attempted: usize,
    pub(super) acked: usize,
}
pub(super) struct ExportFailure {
    pub(super) stage: &'static str,
    pub(super) attempted: usize,
    pub(super) acked: Option<usize>,
    source: Option<&'static str>,
    revision: Option<i64>,
    item: Option<ExportItem>,
    pub(super) error: HistoryError,
}

// A window can prepare several revisions concurrently. Carry the key only on
// the error that actually propagates, never in a shared "current row" slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExportItem {
    source: &'static str,
    id: uuid::Uuid,
    revision: i64,
}

impl ExportItem {
    fn source(identity: &HistoryIdentity) -> Option<&'static str> {
        super::HistorySource::value_variants()
            .iter()
            .map(|source| source.as_str())
            .find(|source| *source == identity.source.as_str())
    }

    pub(crate) fn new(identity: &HistoryIdentity, revision: i64) -> Option<Self> {
        if revision <= 0 {
            return None;
        }
        Some(Self {
            source: Self::source(identity)?,
            id: identity.request_id,
            revision,
        })
    }
}

fn singleton_batch<'a>(
    snapshots: &'a [super::HistorySnapshot],
    indices: &[usize],
) -> Option<&'a super::HistorySnapshot> {
    let [index] = indices else { return None };
    snapshots.get(*index)
}

#[derive(Debug)]
pub(crate) struct ItemError<E = HistoryError> {
    pub(crate) error: E,
    pub(crate) item: Option<ExportItem>,
}

impl<E> ItemError<E> {
    pub(crate) fn at(error: E, identity: &HistoryIdentity, revision: i64) -> Self {
        Self {
            error,
            item: ExportItem::new(identity, revision),
        }
    }
}

// Preserve each phase's existing error conversion for page-level failures.
impl<E: Into<HistoryError>> From<E> for ItemError {
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            item: None,
        }
    }
}

impl<E: Into<crate::error::AppError>> From<E> for ItemError<crate::error::AppError> {
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            item: None,
        }
    }
}

pub(super) async fn export_batch(
    database: &Database,
    lease_database: &Database,
    client: &ClickHouse,
    page_size: i64,
) -> Result<ExportReport, ExportFailure> {
    export_batch_scoped(database, lease_database, client, page_size, &[]).await
}

pub(super) async fn export_batch_scoped(
    database: &Database,
    lease_database: &Database,
    client: &ClickHouse,
    page_size: i64,
    scopes: &[super::ExactHistoryExport],
) -> Result<ExportReport, ExportFailure> {
    export_ordered(
        database,
        lease_database,
        client,
        page_size,
        scopes,
        PageOrder::Oldest,
    )
    .await
}

#[derive(Clone, Copy)]
pub(crate) enum PageOrder {
    Newest,
    Oldest,
}

impl PageOrder {
    pub(crate) fn sql(self) -> &'static str {
        match self {
            Self::Newest => "DESC",
            Self::Oldest => "ASC",
        }
    }
}

async fn export_ordered(
    database: &Database,
    lease_database: &Database,
    client: &ClickHouse,
    page_size: i64,
    scopes: &[super::ExactHistoryExport],
    order: PageOrder,
) -> Result<ExportReport, ExportFailure> {
    let started = std::time::Instant::now();
    let failure = |stage, cause: ItemError| ExportFailure {
        stage,
        attempted: 0,
        acked: Some(0),
        source: None,
        revision: None,
        item: cause.item,
        error: cause.error,
    };
    database
        .history_check_export_target(client)
        .await
        .map_err(|error| failure("target", error.into()))?;
    let ceiling = lease_database
        .history_delivery_ceiling()
        .await
        .map_err(|error| failure("lease", error.into()))?;
    let selection_ms = started.elapsed().as_millis() as u64;
    let phase = std::time::Instant::now();
    let snapshots = if scopes.is_empty() {
        database
            .history_pending_ordered(page_size, ceiling, None, order)
            .await
            .map_err(|error| failure("capture_materialize", error))?
    } else {
        let mut page = Vec::with_capacity(scopes.len());
        let mut native = Vec::new();
        // Multi-request pages have distinct native request IDs. Finish each
        // window before checking receipts so no future holds a pool slot.
        for window in scopes.chunks(database.exact_history_window()) {
            let reads = window.iter().map(|scope| {
                database.history_pending_ordered(1, ceiling, Some(scope), PageOrder::Oldest)
            });
            let prepared = futures_util::future::join_all(reads).await;
            for (scope, rows) in window.iter().zip(prepared) {
                let rows = rows.map_err(|error| failure("capture_materialize", error))?;
                if rows.iter().any(|row| !scope.matches(row)) {
                    return Err(failure(
                        "scope",
                        ItemError::at(HistoryError::Mismatch, &scope.identity, scope.revision),
                    ));
                }
                if scope.identity.source == "native" {
                    if rows.iter().any(|row| row.statistics.is_none()) {
                        return Err(failure(
                            "scope",
                            ItemError::at(HistoryError::Changed, &scope.identity, scope.revision),
                        ));
                    }
                    native.push((scope, !rows.is_empty()));
                }
                page.extend(rows);
            }
        }
        super::exact_native::validate_prepared(database, &native)
            .await
            .map_err(|error| failure("scope", error.into()))?;
        page
    };
    let build_envelope_ms = phase.elapsed().as_millis() as u64;
    let failure = |stage, acked, cause: ItemError| ExportFailure {
        stage,
        attempted: snapshots.len(),
        acked,
        source: snapshots
            .first()
            .and_then(|row| ExportItem::source(&row.identity)),
        revision: snapshots.first().map(|row| row.revision),
        item: cause.item,
        error: cause.error,
    };
    // Archive reads can be slow. Only the append/ACK interval needs to
    // exclude fence changes; recheck the selection under the shared lock.
    let phase = std::time::Instant::now();
    let lease = lease_database
        .history_delivery_lease(ceiling)
        .await
        .map_err(|error| failure("lease_validate", Some(0), error.into()))?;
    let lease_ms = phase.elapsed().as_millis() as u64;
    let prepared = ClickHouse::prepare_export(&snapshots)
        .map_err(|error| failure("append", Some(0), error))?;
    let append_batches = prepared.len();
    let mut append_ms = 0_u64;
    let mut acknowledge_ms = 0_u64;
    let mut acked = 0_usize;
    for batch in prepared {
        let phase = std::time::Instant::now();
        let singleton = singleton_batch(&snapshots, &batch.snapshot_indices);
        let batch_error = |error| match singleton {
            Some(row) => ItemError::at(error, &row.identity, row.revision),
            None => ItemError::from(error),
        };
        let indices = client
            .append_prepared(batch)
            .await
            .map_err(|error| failure("append", Some(acked), batch_error(error)))?;
        append_ms += phase.elapsed().as_millis() as u64;
        let phase = std::time::Instant::now();
        let acknowledged = indices
            .into_iter()
            .map(|index| &snapshots[index])
            .collect::<Vec<_>>();
        acked += database
            .history_acknowledge_refs(&acknowledged)
            .await
            .map_err(|error| failure("acknowledge", None, batch_error(error)))?;
        acknowledge_ms += phase.elapsed().as_millis() as u64;
    }
    if let Some(lease) = lease {
        lease
            .rollback()
            .await
            .map_err(|error| failure("lease_release", Some(acked), error.into()))?;
    }
    if !snapshots.is_empty() {
        tracing::info!(
            attempted = snapshots.len(),
            acked,
            selection_ms,
            lease_ms,
            build_envelope_ms,
            append_batches,
            append_ms,
            acknowledge_ms,
            total_ms = started.elapsed().as_millis() as u64,
            "request history export phase timings"
        );
    }
    Ok(ExportReport {
        attempted: snapshots.len(),
        acked,
    })
}

pub async fn drain(
    database: &Database,
    client: &ClickHouse,
    page_size: i64,
) -> Result<(), HistoryError> {
    let lease_database = database
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool();
    while database.history_pending_count().await? != 0 {
        if export_page_with_lease(database, &lease_database, client, page_size).await? == 0 {
            // A durable fence may leave newer work intentionally undelivered.
            // Never busy-spin or claim that the complete queue was drained.
            return Err(HistoryError::Changed);
        }
    }
    Ok(())
}

pub(crate) async fn run_worker(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let client = match ClickHouse::from_env(state.http.clone()) {
        Ok(Some(client)) => Some(client),
        Ok(None) => None,
        Err(_) => {
            tracing::error!("request history configuration invalid; forwarding remains available");
            None
        }
    };
    let database = state.db.independent_persistence_pool();
    let lease_database = database
        .clone()
        .with_auxiliary_pool_max_connections(1)
        .independent_persistence_pool();
    let mut failure_buckets = BTreeMap::new();
    // Alternate attempts, not ACKs: a failing page must not pin both ends.
    let mut orders = [PageOrder::Newest, PageOrder::Oldest].into_iter().cycle();
    loop {
        if *shutdown.borrow() {
            return;
        }
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = async {
                if let Some(client) = &client {
                    let result = match database.history_mode().await {
                        Ok(mode) if mode == "off" => Ok(ExportReport { attempted:0, acked:0 }),
                        Ok(_) => export_ordered(&database, &lease_database, client, 500, &[], orders.next().unwrap()).await,
                        Err(error) => Err(ExportFailure { stage:"mode",attempted:0,acked:Some(0),source:None,revision:None,item:None,error }),
                    };
                    if let Err(failure) = result {
                        failure.log_deferred(&mut failure_buckets, std::time::Instant::now());
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            } => {}
        }
    }
}

type FailureBuckets = BTreeMap<(&'static str, &'static str), (std::time::Instant, u64)>;

impl ExportFailure {
    fn log_deferred(&self, buckets: &mut FailureBuckets, now: std::time::Instant) {
        let diagnostic = self.error.safe_diagnostic();
        let Some(occurrences) = failure_log_occurrences(buckets, self.stage, &diagnostic, now)
        else {
            return;
        };
        // The event journal stores event_id in the request_id column.
        let id = |event| {
            self.item
                .filter(|item| (item.source == "event") == event)
                .map(|item| tracing::field::display(item.id))
        };
        tracing::warn!(
            parent: None,
            stage = self.stage, diagnostic = %diagnostic,
            batch_first_source = ?self.source, batch_first_revision = ?self.revision,
            source = self.item.map(|item| item.source),
            request_id = id(false), event_id = id(true),
            revision = self.item.map(|item| item.revision),
            occurrences, "request history export deferred; durable queue retained"
        );
    }
}

fn failure_log_occurrences(
    buckets: &mut FailureBuckets,
    stage: &'static str,
    diagnostic: &Value,
    now: std::time::Instant,
) -> Option<u64> {
    // The bucket space is the fixed export stages and fixed safe categories.
    // SQLSTATE/reason/identity values never create additional log buckets.
    let category = match diagnostic["category"].as_str() {
        Some("invalid") => "invalid",
        Some("verification") => "verification",
        Some("sql") => "sql",
        Some("clickhouse_rejected") => "clickhouse_rejected",
        Some("unavailable") => "unavailable",
        Some("changed") => "changed",
        Some("mismatch") => "mismatch",
        Some("database") => "database",
        Some("json") => "json",
        _ => "unknown",
    };
    match buckets.entry((stage, category)) {
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert((now, 0));
            Some(1)
        }
        std::collections::btree_map::Entry::Occupied(mut entry) => {
            let (last, count) = entry.get_mut();
            *count += 1;
            if now.duration_since(*last) < std::time::Duration::from_secs(60) {
                return None;
            }
            let occurrences = *count;
            *last = now;
            *count = 0;
            Some(occurrences)
        }
    }
}

#[cfg(test)]
mod export_diagnostic_tests {
    use super::*;

    #[test]
    fn export_failure_uses_only_the_actual_singleton_batch_and_known_sources() {
        let row = |source: &str, revision| super::super::HistorySnapshot {
            identity: HistoryIdentity {
                source: source.into(),
                request_id: uuid::Uuid::now_v7(),
                tenant_id: uuid::Uuid::now_v7(),
                key_id: uuid::Uuid::now_v7(),
                created_at: 0,
            },
            revision,
            filter_cost_micros: None,
            payload: None,
            statistics: None,
            read_model: Value::Null,
        };
        let rows = [row("event", 1), row("native", 2), row("unsafe/path", 3)];
        let item = |indices: &[usize]| {
            singleton_batch(&rows, indices)
                .and_then(|row| ExportItem::new(&row.identity, row.revision))
        };
        assert!(item(&[]).is_none());
        assert!(item(&[0, 1]).is_none());
        assert!(item(&[2]).is_none());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.jsonl");
        let file = std::fs::File::create(&path).unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(move || file.try_clone().unwrap())
            .finish();
        let mut buckets = FailureBuckets::new();
        let now = std::time::Instant::now();
        tracing::subscriber::with_default(subscriber, || {
            for (seconds, indices) in [(0, &[0][..]), (1, &[1]), (60, &[1]), (120, &[0, 1])] {
                ExportFailure {
                    stage: "append",
                    attempted: 2,
                    acked: Some(0),
                    source: Some("event"),
                    revision: Some(1),
                    item: item(indices),
                    error: HistoryError::Sql(sqlx::Error::Protocol("private/path".into())),
                }
                .log_deferred(&mut buckets, now + std::time::Duration::from_secs(seconds));
            }
        });
        assert_eq!(buckets.len(), 1);
        let log = std::fs::read_to_string(path).unwrap();
        assert!(!log.contains("private/path"));
        assert!(!log.contains(&rows[0].identity.tenant_id.to_string()));
        assert!(!log.contains(&rows[1].identity.key_id.to_string()));
        let fields: Vec<_> = log
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
            .collect();
        assert_eq!(fields.len(), 3);
        assert_eq!(
            fields[0]["event_id"],
            rows[0].identity.request_id.to_string()
        );
        assert!(fields[0].get("request_id").is_none());
        assert_eq!(fields[1]["source"], "native");
        assert_eq!(
            fields[1]["request_id"],
            rows[1].identity.request_id.to_string()
        );
        assert_eq!(fields[1]["revision"], 2);
        assert_eq!(fields[1]["occurrences"], 2);
        assert!(fields[1].get("event_id").is_none());
        for key in ["source", "revision", "request_id", "event_id"] {
            assert!(fields[2].get(key).is_none());
        }
    }

    #[tokio::test]
    async fn postgres_history_proof_guard_rejects_missing_and_below_floor_catalog() {
        let url = std::env::var("MTC_TEST_POSTGRES_URL")
            .expect("history proof contract requires PostgreSQL");
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let database = Database::connect_for_migration(isolated.url(), 2)
            .await
            .unwrap();
        use sqlx::Connection;
        let mut connection = sqlx::AnyConnection::connect(isolated.url()).await.unwrap();
        for below_floor in [false, true] {
            if below_floor {
                sqlx::raw_sql("CREATE TABLE schema_migrations(version BIGINT PRIMARY KEY,name TEXT NOT NULL); INSERT INTO schema_migrations VALUES(162,'below_floor');")
                    .execute(&mut connection).await.unwrap();
            }
            let report = database
                .verify_capabilities(crate::db::capability::CapabilityRole::HistoryReader)
                .await
                .unwrap();
            assert!(report.is_none());
            assert!(require_receipt_capability(isolated.url(), report.as_ref()).is_err());
        }
        connection.close().await.unwrap();
        database.close().await;
        isolated.cleanup().await;
    }

    #[test]
    fn history_proof_guard_rejects_missing_postgres_capability() {
        // Both a missing ledger and a below-floor ledger return no report.
        for url in [
            "postgres://localhost/missing",
            "postgresql://localhost/below163",
        ] {
            assert!(require_receipt_capability(url, None).is_err());
        }
        assert!(require_receipt_capability("sqlite::memory:", None).is_ok());
    }

    #[test]
    fn request_history_export_log_buckets_count_alternating_failures_independently() {
        let mut buckets = BTreeMap::new();
        let now = std::time::Instant::now();
        for category in ["sql", "database"] {
            assert_eq!(
                failure_log_occurrences(
                    &mut buckets,
                    "capture_materialize",
                    &json!({"category":category}),
                    now
                ),
                Some(1)
            );
        }
        for _ in 0..3 {
            for category in ["sql", "database"] {
                assert_eq!(
                    failure_log_occurrences(
                        &mut buckets,
                        "capture_materialize",
                        &json!({"category":category}),
                        now
                    ),
                    None
                );
            }
        }
        for category in ["sql", "database"] {
            assert_eq!(
                failure_log_occurrences(
                    &mut buckets,
                    "capture_materialize",
                    &json!({"category":category}),
                    now + std::time::Duration::from_secs(60)
                ),
                Some(4)
            );
        }
        assert_eq!(buckets.len(), 2);
    }
}

pub async fn verify(database: &Database, client: &ClickHouse) -> Result<Value, HistoryError> {
    if database.history_uses_watermark_proof() {
        return database.history_verify_watermark(client).await;
    }
    if !database.history_activation_baseline_proved().await?
        || !database.history_backfill_done().await?
        || database.history_pending_count().await? != 0
    {
        return Err(HistoryError::Changed);
    }
    let revision = database.history_revision().await?;
    let mut filter = RequestListFilter {
        limit: 500,
        ..RequestListFilter::default()
    };
    let mut count = 0_u64;
    let mut tenants = BTreeMap::<String, u64>::new();
    let mut credentials = BTreeMap::<(uuid::Uuid, uuid::Uuid), (u64, Sha256)>::new();
    let mut hash = Sha256::new();
    let mut daily = BTreeMap::new();
    loop {
        let source = database.source_history_list(&filter).await?;
        let query = crate::request_history_api::query_from_request_filter(
            HistoryScope::GlobalOperator,
            &filter,
        )?;
        let mut target = client.snapshots(&query).await?;
        target.truncate(query.limit);
        if source.len() != target.len() {
            return Err(HistoryError::Verification("request page count"));
        }
        for (view, snapshot) in source.iter().zip(target) {
            let identity = database.history_identity_for_view(view.request_id).await?;
            let expected = database
                .history_snapshot(identity, snapshot.revision)
                .await?;
            if expected.identity != snapshot.identity
                || expected.payload != snapshot.payload
                || expected.filter_cost_micros != snapshot.filter_cost_micros
                || expected.statistics != snapshot.statistics
                || expected.read_model != snapshot.read_model
                || snapshot.revision <= 0
                || snapshot.revision > revision
                || expected.payload != Some(serde_json::to_value(view)?)
            {
                return Err(HistoryError::Verification(
                    "request snapshot and read model",
                ));
            }
            count += 1;
            *tenants
                .entry(expected.identity.tenant_id.to_string())
                .or_default() += 1;
            let scoped = credentials
                .entry((expected.identity.tenant_id, expected.identity.key_id))
                .or_insert_with(|| (0, Sha256::new()));
            scoped.0 += 1;
            scoped.1.update(super::canonical_hash(&snapshot)?);
            hash.update(super::canonical_hash(&expected.identity)?);
            hash.update(super::canonical_hash(&expected.payload)?);
            hash.update(super::canonical_hash(&expected.filter_cost_micros)?);
            hash.update(super::canonical_hash(&expected.statistics)?);
            hash.update(snapshot.revision.to_be_bytes());
            add_daily(&mut daily, &expected.row()?)?;
        }
        let Some(last) = source.last() else { break };
        filter.before_created_at = Some(last.created_at);
        filter.before_id = Some(last.request_id);
    }
    let query = HistoryQuery {
        scope: HistoryScope::GlobalOperator,
        from_created_at: None,
        to_created_at: None,
        cursor: None,
        limit: 500,
        predicates: Vec::new(),
    };
    let actual = client
        .daily(&query)
        .await?
        .into_iter()
        .map(|bucket| (daily_key(&bucket), bucket))
        .collect::<BTreeMap<_, _>>();
    if daily != actual {
        return Err(HistoryError::Verification("daily aggregates"));
    }
    for ((tenant_id, key_id), (expected_count, expected_hash)) in &credentials {
        let mut scoped = HistoryQuery {
            scope: HistoryScope::Key {
                tenant_id: *tenant_id,
                key_id: *key_id,
            },
            ..query.clone()
        };
        let mut actual_count = 0_u64;
        let mut actual_hash = Sha256::new();
        loop {
            let mut page = client.snapshots(&scoped).await?;
            page.truncate(scoped.limit);
            if page.is_empty() {
                break;
            }
            for snapshot in &page {
                actual_count += 1;
                actual_hash.update(super::canonical_hash(snapshot)?);
            }
            let last = page.last().ok_or(HistoryError::Mismatch)?;
            scoped.cursor = Some(super::HistoryCursor {
                before_created_at: last.identity.created_at,
                before_id: last.identity.request_id,
            });
        }
        if actual_count != *expected_count
            || actual_hash.finalize() != expected_hash.clone().finalize()
        {
            return Err(HistoryError::Verification("credential count and hash"));
        }
        let hidden = client
            .list(&HistoryQuery {
                limit: 1,
                cursor: None,
                ..scoped
            })
            .await?;
        if hidden
            .requests
            .iter()
            .any(|payload| !payload["credential_identity"].is_null())
        {
            return Err(HistoryError::Verification("credential redaction"));
        }
        let absent_key = HistoryQuery {
            scope: HistoryScope::Key {
                tenant_id: *tenant_id,
                key_id: uuid::Uuid::new_v4(),
            },
            limit: 1,
            ..query.clone()
        };
        if !client.snapshots(&absent_key).await?.is_empty() {
            return Err(HistoryError::Verification("unknown credential scope"));
        }
    }
    if !client
        .snapshots(&HistoryQuery {
            scope: HistoryScope::EmptyTenant,
            ..query.clone()
        })
        .await?
        .is_empty()
    {
        return Err(HistoryError::Verification("unknown tenant scope"));
    }
    let days: std::collections::BTreeSet<_> = daily.keys().map(|key| key.0).collect();
    for day in days {
        let from = day
            .checked_mul(86_400_000)
            .ok_or(HistoryError::Invalid("verification date"))?;
        let to = from.saturating_add(86_399_999);
        let filter = crate::db::StatsFilter {
            from_created_at: Some(from),
            to_created_at: Some(to),
            ..Default::default()
        };
        let expected = database.source_history_stats(None, &filter).await?;
        let actual = client
            .statistics(&HistoryQuery {
                from_created_at: Some(from),
                to_created_at: Some(to),
                ..query.clone()
            })
            .await?;
        if serde_json::to_value(expected)? != serde_json::to_value(actual)? {
            return Err(HistoryError::Verification("source statistics"));
        }
    }
    // Event receipts have their own ascending, stable cursor and are never
    // included in request or financial totals. Compare the full inventory.
    let mut event_at = 0;
    let mut event_id = None;
    let mut event_count = 0_u64;
    let mut event_hash = Sha256::new();
    loop {
        let source = database
            .history_source_event_page(event_at, event_id, 500)
            .await?;
        let target = client
            .event_snapshots(HistoryScope::GlobalOperator, event_at, event_id, 500)
            .await?;
        if source.len() != target.len() {
            return Err(HistoryError::Verification("event page count"));
        }
        for (identity, actual) in source.iter().zip(target) {
            let expected = database
                .history_snapshot(identity.clone(), actual.revision)
                .await?;
            if super::canonical_hash(&expected)? != super::canonical_hash(&actual)?
                || actual.revision <= 0
                || actual.revision > revision
            {
                return Err(HistoryError::Verification("event snapshot and revision"));
            }
            event_count += 1;
            event_hash.update(super::canonical_hash(&expected)?);
            event_at = expected.identity.created_at;
            event_id = Some(expected.identity.request_id);
        }
        if source.is_empty() {
            break;
        }
    }
    if revision != database.history_revision().await?
        || database.history_pending_count().await? != 0
    {
        return Err(HistoryError::Changed);
    }
    let report = json!({
        "read_model_version": super::READ_MODEL_VERSION,
        "revision": revision, "count": count, "sha256": format!("{:x}", hash.finalize()),
        "tenants": tenants, "daily": daily.values().collect::<Vec<_>>(),
        "request_list_payloads_equal": true, "statistics_equal": true,
        "credential_scopes_verified": credentials.len(), "tenant_key_negative_probes": true,
        "event_count":event_count,"events_sha256":format!("{:x}",event_hash.finalize()),
        "read_surfaces": ["requests", "stats", "detail", "events", "usage", "pricing", "sessions", "monitoring"],
        "private_read_models_equal":true,
    });
    database
        .history_save_verification(revision, &report)
        .await?;
    Ok(report)
}

pub(crate) type DailyKey = (i64, String, Option<String>, Option<String>);

pub(crate) fn daily_key(bucket: &DailyBucket) -> DailyKey {
    (
        bucket.day_bucket,
        bucket.outcome.clone(),
        bucket.currency.clone(),
        bucket.billing_unit.clone(),
    )
}

pub(crate) fn add_daily(
    buckets: &mut BTreeMap<DailyKey, DailyBucket>,
    row: &Value,
) -> Result<(), HistoryError> {
    if row["source"] == "archive" {
        return Ok(());
    }
    let bucket = DailyBucket {
        day_bucket: row["created_at"].as_i64().unwrap_or_default() / 86_400_000,
        outcome: row["outcome"].as_str().unwrap_or_default().into(),
        currency: row["currency"].as_str().map(str::to_owned),
        billing_unit: row["billing_unit"].as_str().map(str::to_owned),
        requests: 0,
        input_tokens: None,
        input_known_requests: 0,
        output_tokens: None,
        output_known_requests: 0,
        cached_input_tokens: None,
        cache_write_tokens: None,
        generation_units: None,
        cost_micros: None,
        cost_known_requests: 0,
    };
    let bucket = buckets.entry(daily_key(&bucket)).or_insert(bucket);
    bucket.requests += 1;
    for (field, sum) in [
        ("input_tokens", &mut bucket.input_tokens),
        ("output_tokens", &mut bucket.output_tokens),
        ("cached_input_tokens", &mut bucket.cached_input_tokens),
        ("cache_write_tokens", &mut bucket.cache_write_tokens),
        ("generation_units", &mut bucket.generation_units),
        ("cost_micros", &mut bucket.cost_micros),
    ] {
        if let Some(value) = row[field].as_i64() {
            *sum = Some(
                sum.unwrap_or_default()
                    .checked_add(value)
                    .ok_or(HistoryError::Invalid("daily aggregate overflow"))?,
            );
        }
    }
    bucket.input_known_requests += u64::from(row["input_tokens"].is_i64());
    bucket.output_known_requests += u64::from(row["output_tokens"].is_i64());
    bucket.cost_known_requests += u64::from(row["cost_micros"].is_i64());
    Ok(())
}

fn exact_export_report(report: &ExportReport) -> Value {
    let completed = report.attempted == 1 && report.acked == 1;
    json!({"status":if completed {"completed"} else {"not_ready"},"proof":if completed {"exact_ack"} else {"unproven"},"attempted":report.attempted,"acked":report.acked,"deferred":report.attempted.saturating_sub(report.acked),"operation_failed":!completed})
}

#[cfg(test)]
mod exact_export_report_tests {
    use super::*;
    #[test]
    fn zero_match_or_zero_ack_is_not_completion() {
        for report in [
            ExportReport {
                attempted: 0,
                acked: 0,
            },
            ExportReport {
                attempted: 1,
                acked: 0,
            },
        ] {
            let value = exact_export_report(&report);
            assert_eq!(value["status"], "not_ready");
            assert_eq!(value["proof"], "unproven");
            assert_eq!(value["operation_failed"], true);
        }
        assert_eq!(
            exact_export_report(&ExportReport {
                attempted: 1,
                acked: 1
            })["status"],
            "completed"
        );
    }
}
