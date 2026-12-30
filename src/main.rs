use std::{net::SocketAddr, process::ExitCode};

use clap::{Parser, Subcommand};
use memeloop_token_center::{
    AppState, api,
    config::{Config, RuntimeRole},
    db::{
        Database, FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE, FailedRequestCostBackfillCursor,
        FailedRequestCostBackfillExactManifest, FailedRequestCostBackfillInput,
        TerminalRecoveryIdentity,
    },
    server::{self, ServerLimits},
    worker::{self, wait_for_server_shutdown},
};
use tokio::{net::TcpListener, sync::watch};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

mod request_archive_copy;

#[global_allocator]
#[cfg(not(target_env = "msvc"))]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(not(target_env = "msvc"), not(target_env = "musl")))]
union JemallocConfigPointer {
    byte: &'static u8,
    character: &'static std::ffi::c_char,
}

// This gateway favors a predictable container footprint over maximum allocator
// throughput. A small arena count limits fragmentation, while the background
// purger and short decay release transient stream/image pages promptly. Disable
// per-thread caches as well: the gateway's low-rate, long-lived Tokio workload
// otherwise strands small allocations across worker-thread caches after the
// large streaming probes have fragmented the arenas.
#[cfg(all(not(target_env = "msvc"), not(target_env = "musl")))]
#[unsafe(export_name = "_rjem_malloc_conf")]
static JEMALLOC_CONFIG: Option<&'static std::ffi::c_char> = Some(unsafe {
    JemallocConfigPointer {
        byte: &b"abort_conf:true,background_thread:true,narenas:2,tcache:false,dirty_decay_ms:1000,muzzy_decay_ms:0,prof:true,prof_active:false,lg_prof_sample:19\0"[0],
    }
    .character
});

#[derive(Debug, Parser)]
#[command(name = "memeloop-token-center")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Publish or reclaim disposable RustFS cache copies without opening SQL.
    ArchiveCache {
        #[command(subcommand)]
        command: memeloop_token_center::archive::cache_command::CacheCommand,
    },
    Serve {
        #[arg(long, value_enum, default_value_t)]
        role: RuntimeRole,
        /// Validate and serve exact163 without executing linear migrations.
        #[arg(long, default_value_t = false)]
        legacy163: bool,
    },
    /// Inspect or recover terminal statistics writes with the normal writer.
    #[command(name = "terminal-projection")]
    TerminalStatsWrite {
        #[command(subcommand)]
        command: TerminalStatsWriteCommand,
    },
    Migrate {
        /// Prebuild only the additive PostgreSQL indexes on a verified 177 database.
        #[arg(long = "prepare-178-indexes", conflicts_with_all = ["wait_for_started_column", "retire_legacy_started_publishers"])]
        prepare_178_indexes: bool,
        /// Compatibility flag; forward started duties require no parent-column DDL.
        #[arg(long, default_value_t = false)]
        wait_for_started_column: bool,
        /// Confirm every legacy started-event producer and publisher has stopped;
        /// request the bounded final marker sweep, then remain thin-table-only.
        #[arg(long, default_value_t = false)]
        retire_legacy_started_publishers: bool,
    },
    /// Recover one reviewed pending session body through the normal projector.
    RecoverSessionBody {
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long)]
        manifest_sha256: String,
        /// Continue verified retirement for this one old staging attempt.
        #[arg(long)]
        retire_staging_attempt: Option<uuid::Uuid>,
        /// Verify body readback and deliver this exact native history head before retirement.
        #[arg(long, conflicts_with = "retire_staging_attempt")]
        deliver_history: bool,
        /// Bind an already projected legacy request; never deliver history or delete staging.
        #[arg(long, conflicts_with_all = ["deliver_history", "retire_staging_attempt"])]
        bind_projected_request: bool,
        /// Original published manifest bytes, checked against the current acknowledged CAS reference.
        #[arg(long)]
        published_manifest: Option<std::path::PathBuf>,
    },
    /// Bind one reviewed request copy while preserving the original response gap.
    RecoverRequestArchiveCopy {
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long)]
        manifest_sha256: String,
        #[arg(long)]
        deliver_history: bool,
        /// Deliver only this reviewed native head, never a newer revision.
        #[arg(long, requires = "deliver_history", value_parser = clap::value_parser!(i64).range(1..))]
        expected_revision: Option<i64>,
        /// Project only the verified request; keep the recorded response gap.
        #[arg(long, conflicts_with_all = ["deliver_history", "retire_staging_attempt"])]
        project_session: bool,
        /// Authorize the reaper only for the verified old request attempt.
        #[arg(long, conflicts_with = "deliver_history")]
        retire_staging_attempt: Option<uuid::Uuid>,
    },
    /// Read-only check of one acknowledged request copy. Never deliver, bind or retire.
    VerifyRequestArchiveCopy {
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long)]
        manifest_sha256: String,
        #[arg(long)]
        request_id: uuid::Uuid,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_revision: i64,
    },
    /// Execute one reviewed stage in order (1–64 exact copies, at most 1 MiB).
    RecoverRequestArchiveCopyBatch {
        /// JSON {stage, items: [{manifest: original JSON string, manifest_sha256, retire_staging_attempt?}]}.
        #[arg(long)]
        manifest: std::path::PathBuf,
        /// SHA-256 of the exact reviewed batch bytes, including the stage.
        #[arg(long)]
        manifest_sha256: String,
        /// Must match the reviewed stage. No binding, scanning or automatic retries.
        #[arg(long, value_enum)]
        stage: request_archive_copy::Stage,
    },
    /// Bind one pre-verified archive to an existing observation in this database.
    ActivateExistingSessionArchive {
        #[arg(long)]
        manifest: std::path::PathBuf,
        /// SHA-256 of the reviewed exact activation input.
        #[arg(long)]
        manifest_sha256: String,
    },
    RequestHistory {
        #[command(subcommand)]
        command: memeloop_token_center::request_history::migration::HistoryCommand,
    },
    #[command(
        about = "Preview an exact USD contract-ceiling failure manifest; --apply only changes statistics"
    )]
    BackfillExactFailedRequestCosts {
        /// Each row binds expected_status_code (499/502/504) and expected_error_code together.
        /// Omit both for legacy 499/client_cancelled; null or empty error means no error code.
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long)]
        apply: bool,
        #[arg(long)]
        cost_only: bool,
    },
    /// Audit or correct one bounded batch of historical failed-request cost records.
    /// Without --apply this is a read-only dry run; resume from the returned JSON cursor.
    BackfillFailedRequestCosts {
        /// Persist fact corrections and rebuild affected aggregate dimensions.
        #[arg(long)]
        apply: bool,
        /// Inclusive request creation timestamp in milliseconds.
        #[arg(long)]
        from_created_at: i64,
        /// Exclusive request creation timestamp in milliseconds.
        #[arg(long)]
        to_created_at: i64,
        /// Audited request id whose legacy NULL usage basis is known to be a reservation ceiling.
        #[arg(long = "confirmed-legacy-null-request-id")]
        confirmed_legacy_null_request_ids: Vec<String>,
        /// Maximum eligible facts inspected in this transaction.
        #[arg(
            long,
            default_value_t = 100,
            value_parser = clap::value_parser!(i64).range(1..=FAILED_REQUEST_COST_BACKFILL_MAX_BATCH_SIZE)
        )]
        batch_size: i64,
        /// Resume strictly after this fact timestamp; must accompany --after-request-id.
        #[arg(long, requires = "after_request_id")]
        after_created_at: Option<i64>,
        /// Resume strictly after this request id at --after-created-at.
        #[arg(long, requires = "after_created_at")]
        after_request_id: Option<String>,
    },
    /// Initialize an empty shared inventory without replacing existing data.
    #[cfg(feature = "experimental-plugin-revisions")]
    PreparePluginInventory {
        #[arg(long)]
        directory: std::path::PathBuf,
        /// Reader roles validate the file without creating it.
        #[arg(long)]
        read_only: bool,
        /// Leave optional inventory recovery to the running application.
        #[arg(long)]
        allow_unavailable: bool,
    },
    /// Internal release-package check for the installer, runtime library path,
    /// and Cosign companion. It performs no registry or database access.
    #[cfg(all(
        feature = "experimental-plugin-revisions",
        feature = "plugin-distribution"
    ))]
    #[command(hide = true)]
    VerifyPluginRuntime,
}

#[derive(Debug, Subcommand)]
enum TerminalStatsWriteCommand {
    /// Inspect successful historical requests; apply statistics or drain their pending events.
    ///
    /// `next` advances past busy rows. If `busy` is nonzero, finish paging,
    /// then rescan the affected window without either --after flag once leases clear.
    RecoverBatch {
        /// Inclusive creation timestamp in milliseconds.
        #[arg(long)]
        from_created_at: i64,
        /// Exclusive creation timestamp in milliseconds.
        #[arg(long)]
        to_created_at: i64,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
        #[arg(long, requires = "after_request_id")]
        after_created_at: Option<i64>,
        #[arg(long, requires = "after_created_at")]
        after_request_id: Option<uuid::Uuid>,
        /// Only publish deferred events, without applying statistics again.
        #[arg(long)]
        events_only: bool,
        /// Pin exactly --limit reviewed identities (1-32) in a JSON array ordered
        /// by (created_at, request_id). The window is a guard, not a selector.
        #[arg(long, requires_all = ["events_only", "manifest_sha256"], conflicts_with_all = ["after_created_at", "after_request_id"])]
        manifest: Option<std::path::PathBuf>,
        /// Lowercase SHA-256 of the exact reviewed manifest bytes.
        #[arg(long, requires = "manifest")]
        manifest_sha256: Option<String>,
        #[arg(long)]
        apply: bool,
    },
    RecoverOne {
        #[arg(long)]
        request_id: uuid::Uuid,
        #[arg(long)]
        tenant_id: uuid::Uuid,
        #[arg(long)]
        key_id: uuid::Uuid,
        #[arg(long)]
        account_id: uuid::Uuid,
        #[arg(long)]
        reservation_id: uuid::Uuid,
        #[arg(long)]
        created_at: i64,
        /// Apply the original account receipt and historical statistics only.
        /// Leave all request events pending for their normal publisher.
        #[arg(long)]
        stats_only: bool,
        #[arg(long)]
        apply: bool,
    },
}

fn read_event_manifest(
    path: &std::path::Path,
    digest: &str,
) -> Result<Vec<TerminalRecoveryIdentity>, &'static str> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(524_289).read_to_end(&mut bytes))
        .map_err(|_| "terminal_event_manifest_unreadable")?;
    if bytes.len() > 524_288 {
        return Err("terminal_event_manifest_too_large");
    }
    if format!("{:x}", Sha256::digest(&bytes)) != digest {
        return Err("terminal_event_manifest_digest_mismatch");
    }
    serde_json::from_slice(&bytes).map_err(|_| "terminal_event_manifest_invalid")
}

fn read_request_archive_copy(
    manifest: &std::path::Path,
    digest: &str,
) -> Result<memeloop_token_center::db::ExactRequestArchiveCopy, &'static str> {
    let bytes = std::fs::read(manifest).map_err(|_| "session_body_manifest_unreadable")?;
    request_archive_copy::decode(&bytes, digest)
}

fn verification_exit(verified: bool) -> ExitCode {
    println!(
        "{}",
        serde_json::json!({"read_only": true, "request_copy_verified": verified})
    );
    if verified {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error)
            if error.use_stderr()
                && std::env::args_os().nth(1).as_deref()
                    == Some(std::ffi::OsStr::new("verify-request-archive-copy")) =>
        {
            // Clap diagnostics can include the supplied value.
            return verification_exit(false);
        }
        Err(error) => error.exit(),
    };
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if matches!(
        &cli.command,
        Command::Serve {
            role: RuntimeRole::Gateway,
            ..
        }
    ) {
        apply_gateway_glibc_default();
    }
    run_main(cli)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn apply_gateway_glibc_default() {
    use std::{env, os::unix::process::CommandExt, process};

    const REEXEC_PID: &str = "_MTC_GATEWAY_ALLOCATOR_REEXEC_PID";
    let pid = process::id().to_string();
    let Some(tunables) = gateway_glibc_tunables(
        env::var_os("GLIBC_TUNABLES").unwrap_or_default(),
        env::var_os("MALLOC_ARENA_MAX").is_some(),
        env::var_os(REEXEC_PID).as_deref() == Some(std::ffi::OsStr::new(&pid)),
    ) else {
        return;
    };
    let mut argv = env::args_os();
    let Some(argv0) = argv.next() else { return };
    let error = process::Command::new("/proc/self/exe")
        .arg0(argv0)
        .args(argv)
        .env("GLIBC_TUNABLES", tunables)
        .env(REEXEC_PID, pid)
        .exec();
    eprintln!("gateway allocator tuning unavailable: {error}");
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn gateway_glibc_tunables(
    mut tunables: std::ffi::OsString,
    legacy_arena_override: bool,
    already_restarted: bool,
) -> Option<std::ffi::OsString> {
    const ARENA_MAX: &str = "glibc.malloc.arena_max=";
    if already_restarted
        || legacy_arena_override
        || tunables
            .as_encoded_bytes()
            .split(|byte| *byte == b':')
            .any(|setting| setting.starts_with(ARENA_MAX.as_bytes()))
    {
        return None;
    }

    // glibc reads this before main. Keep the existing mmap threshold and any
    // other tunables when restarting before Tokio starts.
    if !tunables.is_empty() {
        tunables.push(":");
    }
    tunables.push(ARENA_MAX);
    tunables.push("2");
    Some(tunables)
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
#[test]
fn gateway_glibc_default_respects_overrides_and_restarts_only_once() {
    use std::ffi::OsString;

    for (input, expected) in [
        ("", "glibc.malloc.arena_max=2"),
        (
            "glibc.malloc.mmap_threshold=65536",
            "glibc.malloc.mmap_threshold=65536:glibc.malloc.arena_max=2",
        ),
    ] {
        assert_eq!(
            gateway_glibc_tunables(input.into(), false, false),
            Some(expected.into())
        );
    }
    assert!(gateway_glibc_tunables("glibc.malloc.arena_max=0".into(), false, false).is_none());
    assert!(gateway_glibc_tunables(OsString::new(), true, false).is_none());
    // Even if a loader strips GLIBC_TUNABLES, the exec keeps the same PID.
    assert!(gateway_glibc_tunables(OsString::new(), false, true).is_none());
}

#[tokio::main]
async fn run_main(cli: Cli) -> ExitCode {
    if matches!(&cli.command, Command::VerifyRequestArchiveCopy { .. }) {
        // No diagnostic subscriber: even verbose transport logs can identify
        // the target, object paths or request. Emit exactly one boolean result.
        return verification_exit(run(cli).await.is_ok());
    }
    // Reserve stdout for flushed, per-item JSONL receipts only.
    if matches!(&cli.command, Command::RecoverRequestArchiveCopyBatch { .. }) {
        return match run(cli).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(code) => {
                eprintln!("{code}");
                ExitCode::FAILURE
            }
        };
    }
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .json()
        .init();

    info!(
        version = memeloop_token_center::metrics::BUILD_VERSION,
        revision = memeloop_token_center::metrics::BUILD_GIT_SHA,
        build_timestamp = memeloop_token_center::metrics::BUILD_TIMESTAMP,
        target = memeloop_token_center::metrics::BUILD_TARGET,
        "token center build"
    );

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error_code) => {
            error!(
                error_code,
                "token center stopped before completing its lifecycle"
            );
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), &'static str> {
    if let Command::ArchiveCache { command } = cli.command {
        return memeloop_token_center::archive::cache_command::run(command)
            .await
            .map_err(|_| "archive_cache_operation_failed");
    }
    #[cfg(feature = "experimental-plugin-revisions")]
    if let Command::PreparePluginInventory {
        directory,
        read_only,
        allow_unavailable,
    } = &cli.command
    {
        let prepared = if *read_only {
            memeloop_token_center::plugin::application::prepare::check_inventory_directory(
                directory,
            )
        } else {
            memeloop_token_center::plugin::application::prepare::prepare_inventory_directory(
                directory,
            )
        };
        if prepared.is_err() && *allow_unavailable {
            eprintln!("plugin inventory unavailable; application will report status and retry");
            return Ok(());
        }
        return prepared.map_err(|_| "plugin_inventory_preparation_failed");
    }
    #[cfg(all(
        feature = "experimental-plugin-revisions",
        feature = "plugin-distribution"
    ))]
    if matches!(&cli.command, Command::VerifyPluginRuntime) {
        return memeloop_token_center::plugin_distribution::verify_plugin_runtime()
            .await
            .map_err(|_| "plugin_runtime_verification_failed");
    }
    let config = Config::from_env().map_err(|_| "configuration_invalid")?;

    match cli.command {
        Command::RecoverSessionBody {
            manifest,
            manifest_sha256,
            retire_staging_attempt,
            deliver_history,
            bind_projected_request,
            published_manifest,
        } => {
            use sha2::{Digest, Sha256};
            if published_manifest.is_some()
                && !deliver_history
                && !bind_projected_request
                && retire_staging_attempt.is_none()
            {
                return Err("session_body_manifest_requires_history_or_retirement");
            }
            let bytes = std::fs::read(manifest).map_err(|_| "session_body_manifest_unreadable")?;
            if format!("{:x}", Sha256::digest(&bytes)) != manifest_sha256 {
                return Err("session_body_manifest_digest_mismatch");
            }
            let (db, archive) = worker::connect_reviewed_session_archive(&config)
                .await
                .map_err(|_| "session_body_recovery_initialization_failed")?;
            let exact = if published_manifest.is_none()
                && (bind_projected_request || deliver_history || retire_staging_attempt.is_some())
            {
                db.reviewed_session_input(&bytes)
                    .await
                    .map_err(|_| "session_body_manifest_invalid")?
            } else {
                serde_json::from_slice(&bytes).map_err(|_| "session_body_manifest_invalid")?
            };
            if bind_projected_request {
                let bound = db
                    .bind_reviewed_projected_request(&exact, published_manifest.as_deref())
                    .await
                    .map_err(|_| "session_body_binding_failed")?;
                println!("{}", serde_json::json!({"request_bound": bound}));
                return Ok(());
            }
            if let Some(attempt) = retire_staging_attempt {
                let owner = memeloop_token_center::archive_staging::ArchiveStagingLeaseOwner::new(
                    "reviewed-session-body",
                )
                .map_err(|_| "session_body_recovery_initialization_failed")?;
                let reaper =
                    memeloop_token_center::archive_reaper::ArchiveReaper::new(db, archive, owner);
                if let Some(file) = published_manifest {
                    let prepared = reaper
                        .prepare_reviewed_staging(&exact, attempt, &file)
                        .await
                        .map_err(|_| "session_body_retirement_prepare_failed")?;
                    println!(
                        "{}",
                        serde_json::json!({"staging_retirement_prepared": prepared})
                    );
                    return Ok(());
                }
                let status = reaper
                    .reap_reviewed_staging(&exact, attempt)
                    .await
                    .map_err(|_| "session_body_retirement_failed")?;
                println!("{}", serde_json::json!({"staging_retirement": status}));
                return Ok(());
            }
            if deliver_history {
                let acknowledged = worker::deliver_exact_secondary_session_history(
                    &db,
                    &exact,
                    published_manifest.as_deref(),
                )
                .await
                .map_err(|_| "session_body_history_delivery_failed")?;
                println!(
                    "{}",
                    serde_json::json!({"history_acknowledged": acknowledged})
                );
                return Ok(());
            }
            let (claimed, projected) =
                worker::recover_exact_secondary_session_body(&db, &archive, &exact)
                    .await
                    .map_err(|_| "session_body_recovery_failed")?;
            println!(
                "{}",
                serde_json::json!({ "claimed": claimed, "projected": projected })
            );
        }
        Command::VerifyRequestArchiveCopy {
            manifest,
            manifest_sha256,
            request_id,
            expected_revision,
        } => {
            let exact = read_request_archive_copy(&manifest, &manifest_sha256)?;
            if !memeloop_token_center::archive_reaper::verify_request_copy_read_only(
                config,
                &exact,
                request_id,
                expected_revision,
            )
            .await
            .map_err(|_| "request_copy_verification_failed")?
            {
                return Err("request_copy_not_verified");
            }
        }
        Command::RecoverRequestArchiveCopy {
            manifest,
            manifest_sha256,
            deliver_history,
            expected_revision,
            project_session,
            retire_staging_attempt,
        } => {
            let exact = read_request_archive_copy(&manifest, &manifest_sha256)?;
            let (db, archive) = worker::connect_reviewed_session_archive(&config)
                .await
                .map_err(|_| "session_body_recovery_initialization_failed")?;
            let stage = if project_session {
                request_archive_copy::Stage::ProjectSession
            } else if deliver_history {
                request_archive_copy::Stage::DeliverHistory
            } else if retire_staging_attempt.is_some() {
                request_archive_copy::Stage::RetireStagingAttempt
            } else {
                let bound = db
                    .bind_exact_request_archive_copy(&exact)
                    .await
                    .map_err(|_| "exact_request_archive_binding_failed")?;
                println!("{}", serde_json::json!({"request_bound": bound}));
                return Ok(());
            };
            let (result, _) = request_archive_copy::execute(
                &db,
                &archive,
                &exact,
                stage,
                retire_staging_attempt,
                expected_revision,
            )
            .await?;
            println!("{result}");
        }
        Command::RecoverRequestArchiveCopyBatch {
            manifest,
            manifest_sha256,
            stage,
        } => {
            request_archive_copy::batch(&config, &manifest, &manifest_sha256, stage).await?;
        }
        Command::ActivateExistingSessionArchive {
            manifest,
            manifest_sha256,
        } => {
            use sha2::{Digest, Sha256};
            let bytes =
                std::fs::read(manifest).map_err(|_| "archive_activation_manifest_unreadable")?;
            if format!("{:x}", Sha256::digest(&bytes)) != manifest_sha256 {
                return Err("archive_activation_manifest_digest_mismatch");
            }
            let exact: memeloop_token_center::db::ExistingSessionActivation =
                serde_json::from_slice(&bytes)
                    .map_err(|_| "archive_activation_manifest_invalid")?;
            let db = Database::connect_for_migration(
                &config.database_url,
                config.database_max_connections,
            )
            .await
            .map_err(|_| "archive_activation_database_unavailable")?;
            db.verify_startup_capabilities(
                memeloop_token_center::db::capability::CapabilityRole::Maintenance,
            )
            .await
            .map_err(|_| "archive_activation_schema_unverified")?;
            let store = memeloop_token_center::archive::ArchiveStore::from_config(&config)
                .await
                .map_err(|_| "archive_activation_storage_unavailable")?;
            db.with_archive(store)
                .activate_existing_session_archive(&exact)
                .await
                .map_err(|_| "archive_activation_failed")?;
            println!("{{\"active\":true}}");
        }
        Command::ArchiveCache { .. } => unreachable!("handled before database configuration"),
        Command::TerminalStatsWrite { command } => {
            let (apply, reviewed) = match &command {
                TerminalStatsWriteCommand::RecoverOne { apply, .. } => (*apply, None),
                TerminalStatsWriteCommand::RecoverBatch {
                    apply,
                    manifest,
                    manifest_sha256,
                    ..
                } => {
                    let rows = match (manifest, manifest_sha256) {
                        (None, None) => None,
                        (Some(path), Some(digest)) => Some(read_event_manifest(path, digest)?),
                        _ => return Err("terminal_event_manifest_invalid"),
                    };
                    (*apply, rows)
                }
            };
            let mut maintenance_config = config;
            maintenance_config.run_migrations_on_start = false;
            if apply && !maintenance_config.terminal_stats_write_enabled {
                return Err("terminal_projection_disabled");
            }
            let state = AppState::initialize_for_maintenance(maintenance_config)
                .await
                .map_err(|_| "terminal_recovery_initialization_failed")?;
            let report = match command {
                TerminalStatsWriteCommand::RecoverOne {
                    request_id,
                    tenant_id,
                    key_id,
                    account_id,
                    reservation_id,
                    created_at,
                    stats_only,
                    ..
                } => {
                    let identity = TerminalRecoveryIdentity {
                        request_id,
                        tenant_id,
                        key_id,
                        account_id,
                        reservation_id,
                        created_at,
                    };
                    if stats_only {
                        state
                            .db
                            .recover_one_terminal_stats_only(identity, apply)
                            .await
                    } else {
                        state
                            .db
                            .recover_one_terminal_stats_write(identity, apply)
                            .await
                    }
                    .map(|report| serde_json::to_string(&report))
                }
                TerminalStatsWriteCommand::RecoverBatch {
                    from_created_at,
                    to_created_at,
                    limit,
                    after_created_at,
                    after_request_id,
                    events_only,
                    ..
                } => {
                    let batch = memeloop_token_center::db::TerminalRecoveryBatch {
                        from_created_at,
                        to_created_at,
                        limit,
                        after: after_created_at.zip(after_request_id),
                        events_only,
                        apply,
                    };
                    match reviewed {
                        Some(ids) => state.db.recover_reviewed_terminal_events(batch, &ids).await,
                        None => state.db.recover_terminal_stats_batch(batch).await,
                    }
                    .map(|report| serde_json::to_string(&report))
                }
            }
            .map_err(|_| {
                tracing::error!(
                    code = "terminal_recovery_failed",
                    "terminal recovery failed"
                );
                "terminal_recovery_failed"
            })?
            .map_err(|_| "terminal_recovery_report_failed")?;
            println!("{report}");
        }
        Command::RequestHistory { command } => {
            let result =
                memeloop_token_center::request_history::migration::command(&config, command)
                    .await
                    .map_err(|error| {
                        tracing::error!(diagnostic = %error.safe_diagnostic(), "request history CLI operation failed");
                        "request_history_operation_failed"
                    })?;
            println!("{result}");
        }
        #[cfg(feature = "experimental-plugin-revisions")]
        Command::PreparePluginInventory { .. } => {
            unreachable!("handled before configuration loading")
        }
        #[cfg(all(
            feature = "experimental-plugin-revisions",
            feature = "plugin-distribution"
        ))]
        Command::VerifyPluginRuntime => {
            unreachable!("handled before configuration loading")
        }
        Command::Migrate {
            prepare_178_indexes,
            wait_for_started_column,
            retire_legacy_started_publishers,
        } => {
            if prepare_178_indexes
                && !config.database_url.starts_with("postgres://")
                && !config.database_url.starts_with("postgresql://")
            {
                return Err("index_preparation_requires_postgres");
            }
            let database = Database::connect_for_migration(
                &config.database_url,
                config.database_max_connections,
            )
            .await
            .map_err(|_| "database_connect_failed")?;
            let result = if prepare_178_indexes {
                database.prepare_178_indexes().await
            } else {
                database
                    .migrate_with_started_column_wait(wait_for_started_column)
                    .await
            };
            if let Err(error) = result {
                let database_error = match &error {
                    sqlx::Error::Database(database_error) => Some(database_error.as_ref()),
                    sqlx::Error::Migrate(migration_error) => {
                        let mut source = std::error::Error::source(migration_error.as_ref());
                        let mut database_error = None;
                        while let Some(cause) = source {
                            if let Some(error) =
                                cause.downcast_ref::<sqlx::postgres::PgDatabaseError>()
                            {
                                database_error = Some(error as &dyn sqlx::error::DatabaseError);
                                break;
                            }
                            source = cause.source();
                        }
                        database_error
                    }
                    _ => None,
                };
                let postgres_error = match &error {
                    sqlx::Error::Database(database_error) => {
                        database_error.try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
                    }
                    sqlx::Error::Migrate(migration_error) => {
                        let mut source = std::error::Error::source(migration_error.as_ref());
                        let mut postgres_error = None;
                        while let Some(cause) = source {
                            if let Some(error) =
                                cause.downcast_ref::<sqlx::postgres::PgDatabaseError>()
                            {
                                postgres_error = Some(error);
                                break;
                            }
                            source = cause.source();
                        }
                        postgres_error
                    }
                    _ => None,
                };
                if let Some(database_error) = database_error {
                    error!(
                        sqlstate = database_error.code().as_deref().unwrap_or("unknown"),
                        constraint = database_error.constraint().unwrap_or(""),
                        table = database_error.table().unwrap_or(""),
                        column = postgres_error
                            .and_then(|error| error.column())
                            .unwrap_or(""),
                        "database migration failed"
                    );
                } else {
                    error!("database migration failed outside a database response");
                }
                return Err("database_migration_failed");
            }
            if prepare_178_indexes {
                info!("PostgreSQL indexes verified; schema remains at 177");
                return Ok(());
            }
            if retire_legacy_started_publishers {
                database
                    .retire_legacy_started_publishers()
                    .await
                    .map_err(|_| "started_duty_handoff_failed")?;
            }
            if let Err(error) = database
                .convert_sealed_state(config.key_pepper.as_bytes())
                .await
            {
                tracing::error!(%error, "converting sealed gateway state failed");
            }
            info!("database schema is current");
        }
        Command::BackfillExactFailedRequestCosts {
            manifest,
            apply,
            cost_only,
        } => {
            use tokio::io::AsyncReadExt;

            let file = tokio::fs::File::open(manifest)
                .await
                .map_err(|_| "exact_projection_manifest_unreadable")?;
            let mut bytes = Vec::new();
            file.take(524_289)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| "exact_projection_manifest_unreadable")?;
            if bytes.len() > 524_288 {
                return Err("exact_projection_manifest_too_large");
            }
            let manifest: FailedRequestCostBackfillExactManifest =
                serde_json::from_slice(&bytes).map_err(|_| "exact_projection_manifest_invalid")?;
            let database = Database::connect_with_max(&config.database_url, 1)
                .await
                .map_err(|_| "database_connect_failed")?;
            let operation = if cost_only {
                database
                    .backfill_failed_request_costs_exact_cost_only(manifest, apply)
                    .await
            } else {
                database
                    .backfill_failed_request_costs_exact(manifest, apply)
                    .await
            };
            let report = operation.map_err(|_| "exact_projection_backfill_failed")?;
            println!(
                "{}",
                serde_json::to_string(&report).map_err(|_| "exact_projection_report_failed")?
            );
        }
        Command::BackfillFailedRequestCosts {
            apply,
            batch_size,
            from_created_at,
            to_created_at,
            confirmed_legacy_null_request_ids,
            after_created_at,
            after_request_id,
        } => {
            let database = Database::connect_with_max(&config.database_url, 1)
                .await
                .map_err(|_| "database_connect_failed")?;
            let after = after_created_at
                .zip(after_request_id)
                .map(|(created_at, request_id)| FailedRequestCostBackfillCursor {
                    created_at,
                    request_id,
                });
            let report = database
                .backfill_failed_request_costs(FailedRequestCostBackfillInput {
                    apply,
                    batch_size,
                    from_created_at,
                    to_created_at,
                    confirmed_legacy_null_request_ids,
                    after,
                })
                .await
                .map_err(|_| "failed_request_cost_backfill_failed")?;
            let output = serde_json::to_string(&report)
                .map_err(|_| "failed_request_cost_backfill_report_failed")?;
            println!("{output}");
        }
        Command::Serve { role, legacy163 } => {
            let limits = ServerLimits::from_env().map_err(|error| {
                error!(%error, "invalid HTTP server limits");
                "configuration_invalid"
            })?;
            let address: SocketAddr = config
                .listen
                .parse()
                .map_err(|_| "listen_address_invalid")?;
            let listener = TcpListener::bind(address)
                .await
                .map_err(|_| "listen_bind_failed")?;
            let (app, startup) = api::startup::router(role);
            let (worker_shutdown, mut receiver) = watch::channel(false);
            let (oauth_shutdown, oauth_receiver) = watch::channel(false);
            let proxy_state = std::sync::Arc::new(std::sync::OnceLock::new());
            let initialized_proxy_state = proxy_state.clone();
            // Keep dependency initialization off the HTTP lifecycle. A database
            // outage retains the existing static shell and explicit 503 API
            // errors, then recovers through the original router/auth chain.
            let worker_task = tokio::spawn(async move {
                loop {
                    let initialized = tokio::select! {
                        _ = receiver.changed() => return,
                        result = async {
                            if legacy163 { AppState::initialize_legacy163_for_role(config.clone(), role).await }
                            else { AppState::initialize_for_role(config.clone(), role).await }
                        } => result,
                    };
                    match initialized {
                        Ok(state) => {
                            let _ = initialized_proxy_state.set(state.clone());
                            startup.install(api::router_for_role(state.clone(), role));
                            #[cfg(feature = "experimental-plugin-revisions")]
                            let refresh = async {
                                if role == RuntimeRole::ConversationProjector {
                                    std::future::pending::<()>().await;
                                }
                                let mut ticks =
                                    tokio::time::interval(std::time::Duration::from_secs(5));
                                ticks.set_missed_tick_behavior(
                                    tokio::time::MissedTickBehavior::Skip,
                                );
                                loop {
                                    ticks.tick().await;
                                    let _ = state.refresh_application_plugins().await;
                                }
                            };
                            let ordinary = worker::run_for_role_until_shutdown(
                                state.clone(),
                                role,
                                receiver,
                                oauth_receiver,
                            );
                            #[cfg(feature = "experimental-plugin-revisions")]
                            tokio::select! {
                                _ = ordinary => {},
                                _ = refresh => {},
                            }
                            #[cfg(not(feature = "experimental-plugin-revisions"))]
                            ordinary.await;
                            return;
                        }
                        Err(error) => {
                            startup.failed(role, &error);
                            tokio::select! {
                                _ = receiver.changed() => return,
                                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {},
                            }
                        }
                    }
                }
            });
            info!(%address, ?role, "token center static shell listening; dependencies initialize separately");
            serve_with_worker_shutdown(
                listener,
                app,
                limits,
                shutdown_signal(),
                Some(worker_task),
                (Some(worker_shutdown), Some(oauth_shutdown)),
                async move {
                    if let Some(state) = proxy_state.get() {
                        state.drain_proxy_tasks().await;
                    }
                },
            )
            .await?;
        }
    }

    Ok(())
}

async fn serve_with_worker_shutdown(
    listener: TcpListener,
    app: axum::Router,
    limits: ServerLimits,
    signal: impl std::future::Future<Output = ()>,
    mut worker_task: Option<tokio::task::JoinHandle<()>>,
    shutdown_senders: (Option<watch::Sender<bool>>, Option<watch::Sender<bool>>),
    proxy_drain: impl std::future::Future<Output = ()>,
) -> Result<(), &'static str> {
    let (worker_shutdown, oauth_shutdown) = shutdown_senders;
    let mut worker_failed = false;
    let result = server::serve_with_limits(
        listener,
        app,
        async {
            worker_failed = wait_for_server_shutdown(signal, &mut worker_task).await;
            if let Some(sender) = &oauth_shutdown {
                let _ = sender.send(true);
            }
        },
        limits,
    )
    .await;
    proxy_drain.await;
    if let Some(sender) = oauth_shutdown {
        let _ = sender.send(true);
    }
    if let Some(sender) = worker_shutdown {
        let _ = sender.send(true);
    }
    if let Some(task) = worker_task {
        worker_failed |= task.await.is_err();
    }
    if worker_failed {
        return Err("worker_task_failed");
    }
    result.map_err(|_| "http_server_failed")
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
#[path = "shutdown_durability_tests.rs"]
mod shutdown_durability_tests;

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[test]
    fn prepare_178_indexes_cannot_be_combined_with_migration_actions() {
        let args = ["mtc", "migrate", "--prepare-178-indexes"];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Migrate {
                prepare_178_indexes: true,
                ..
            }
        ));
        for flag in [
            "--wait-for-started-column",
            "--retire-legacy-started-publishers",
        ] {
            assert!(Cli::try_parse_from(args.into_iter().chain([flag])).is_err());
            assert!(Cli::try_parse_from(["mtc", "migrate", flag]).is_ok());
        }
    }

    #[tokio::test]
    async fn all_mode_starts_oauth_drain_before_long_http_drain_and_joins_both() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use std::time::Duration;
        use tokio::sync::{Notify, oneshot};

        let http_started = Arc::new(Notify::new());
        let release_http = Arc::new(Notify::new());
        let app = axum::Router::new().route(
            "/held",
            axum::routing::get({
                let http_started = http_started.clone();
                let release_http = release_http.clone();
                move || {
                    let http_started = http_started.clone();
                    let release_http = release_http.clone();
                    async move {
                        http_started.notify_one();
                        release_http.notified().await;
                        "complete HTTP result"
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (worker_stop, mut worker_shutdown) = watch::channel(false);
        let (oauth_stop, mut oauth_shutdown) = watch::channel(false);
        let mut observed_oauth_shutdown = oauth_shutdown.clone();
        let ordinary_stopped = Arc::new(AtomicUsize::new(0));
        let saved = Arc::new(AtomicUsize::new(0));
        let exchanges = Arc::new(AtomicUsize::new(0));
        let (begin_exchange, exchange_ready) = oneshot::channel();
        let (exchange_started, observed_exchange) = oneshot::channel();
        let worker = tokio::spawn({
            let ordinary_stopped = ordinary_stopped.clone();
            let saved = saved.clone();
            let exchanges = exchanges.clone();
            async move {
                let refresh = async {
                    exchange_ready.await.unwrap();
                    let mut started = Some(exchange_started);
                    let mut ticks = tokio::time::interval(Duration::from_secs(60));
                    loop {
                        tokio::select! {
                            biased;
                            _ = oauth_shutdown.changed() => break,
                            _ = ticks.tick() => {
                                exchanges.fetch_add(1, Ordering::SeqCst);
                                if let Some(started) = started.take() {
                                    started.send(()).unwrap();
                                }
                                tokio::time::sleep(Duration::from_secs(120)).await;
                                saved.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }
                };
                let ordinary = async {
                    worker_shutdown.changed().await.unwrap();
                    ordinary_stopped.fetch_add(1, Ordering::SeqCst);
                };
                tokio::join!(refresh, ordinary);
            }
        });
        let (terminate, termination) = oneshot::channel();
        let process = tokio::spawn(serve_with_worker_shutdown(
            listener,
            app,
            ServerLimits::default(),
            async { termination.await.unwrap() },
            Some(worker),
            (Some(worker_stop), Some(oauth_stop)),
            async {},
        ));
        let request = tokio::spawn(async move {
            reqwest::Client::builder()
                .no_proxy()
                .http1_only()
                .build()
                .unwrap()
                .get(format!("http://{address}/held"))
                .send()
                .await
                .unwrap()
        });
        http_started.notified().await;
        tokio::time::pause();
        begin_exchange.send(()).unwrap();
        observed_exchange.await.unwrap();
        let started = tokio::time::Instant::now();
        terminate.send(()).unwrap();
        observed_oauth_shutdown.changed().await.unwrap();
        assert!(*observed_oauth_shutdown.borrow());
        tokio::time::advance(Duration::from_secs(121)).await;
        tokio::task::yield_now().await;
        assert_eq!(saved.load(Ordering::SeqCst), 1);
        assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        assert_eq!(ordinary_stopped.load(Ordering::SeqCst), 0);
        assert!(!process.is_finished());
        assert!(!request.is_finished());
        tokio::time::advance(Duration::from_secs(1139)).await;
        assert_eq!(started.elapsed(), Duration::from_secs(1260));
        assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        assert_eq!(ordinary_stopped.load(Ordering::SeqCst), 0);
        release_http.notify_one();
        tokio::time::resume();
        let response = request.await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(response.text().await.unwrap(), "complete HTTP result");
        assert_eq!(process.await.unwrap(), Ok(()));
        assert_eq!(ordinary_stopped.load(Ordering::SeqCst), 1);
        assert_eq!(saved.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn request_copy_verification_is_pinned_and_cannot_select_recovery() {
        let args = [
            "mtc",
            "verify-request-archive-copy",
            "--manifest",
            "copy.json",
            "--manifest-sha256",
            "digest",
            "--request-id",
            "501746f7-3501-4566-b2bf-d7be33ea30bd",
            "--expected-revision",
            "7",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::VerifyRequestArchiveCopy {
                expected_revision: 7,
                ..
            }
        ));
        for index in [2, 4, 6, 8] {
            let mut missing = args.to_vec();
            missing.drain(index..index + 2);
            assert!(Cli::try_parse_from(missing).is_err());
        }
        for extra in [
            &["--deliver-history"][..],
            &["--project-session"][..],
            &["--retire-staging-attempt", args[7]][..],
            &["--stage", "deliver-history"][..],
        ] {
            assert!(Cli::try_parse_from(args.into_iter().chain(extra.iter().copied())).is_err());
        }
        let mut zero = args;
        zero[9] = "0";
        assert!(Cli::try_parse_from(zero).is_err());
        let manifest = tempfile::NamedTempFile::new().unwrap();
        assert!(matches!(
            read_request_archive_copy(manifest.path(), &"0".repeat(64)),
            Err("session_body_manifest_digest_mismatch")
        ));
    }

    #[test]
    fn exact_stats_backfill_requires_manifest_and_defaults_to_preview() {
        assert!(
            Cli::try_parse_from([
                "memeloop-token-center",
                "backfill-exact-failed-request-costs",
            ])
            .is_err()
        );
        let parsed = Cli::try_parse_from([
            "memeloop-token-center",
            "backfill-exact-failed-request-costs",
            "--manifest",
            "reviewed.json",
        ])
        .unwrap();
        assert!(matches!(
            parsed.command,
            Command::BackfillExactFailedRequestCosts {
                apply: false,
                cost_only: false,
                ..
            }
        ));
        let cost_only = Cli::try_parse_from([
            "memeloop-token-center",
            "backfill-exact-failed-request-costs",
            "--manifest",
            "reviewed.json",
            "--cost-only",
        ])
        .unwrap();
        assert!(matches!(
            cost_only.command,
            Command::BackfillExactFailedRequestCosts {
                apply: false,
                cost_only: true,
                ..
            }
        ));
        for disallowed in ["--batch-size", "--from-created-at", "--after-created-at"] {
            assert!(
                Cli::try_parse_from([
                    "memeloop-token-center",
                    "backfill-exact-failed-request-costs",
                    "--manifest",
                    "reviewed.json",
                    disallowed,
                    "1",
                ])
                .is_err()
            );
        }
    }

    #[test]
    fn failed_request_cost_backfill_is_explicit_bounded_and_dry_run_by_default() {
        assert!(
            Cli::try_parse_from(["memeloop-token-center", "backfill-failed-request-costs"])
                .is_err()
        );
        let parsed = Cli::try_parse_from([
            "memeloop-token-center",
            "backfill-failed-request-costs",
            "--from-created-at",
            "1",
            "--to-created-at",
            "2",
        ])
        .unwrap();
        let Command::BackfillFailedRequestCosts {
            apply,
            batch_size,
            from_created_at,
            to_created_at,
            confirmed_legacy_null_request_ids,
            after_created_at,
            after_request_id,
        } = parsed.command
        else {
            panic!("expected failed request cost backfill command");
        };
        assert!(!apply);
        assert_eq!(batch_size, 100);
        assert_eq!(from_created_at, 1);
        assert_eq!(to_created_at, 2);
        assert!(confirmed_legacy_null_request_ids.is_empty());
        assert_eq!(after_created_at, None);
        assert_eq!(after_request_id, None);

        assert!(
            Cli::try_parse_from([
                "memeloop-token-center",
                "backfill-failed-request-costs",
                "--from-created-at",
                "1",
                "--to-created-at",
                "2",
                "--after-created-at",
                "1",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "memeloop-token-center",
                "backfill-failed-request-costs",
                "--from-created-at",
                "1",
                "--to-created-at",
                "2",
                "--batch-size",
                "1001",
            ])
            .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_failure_stops_server_without_an_external_signal() {
        for panic in [false, true] {
            let mut task = Some(tokio::spawn(async move {
                assert!(!panic, "injected worker failure");
            }));
            assert!(wait_for_server_shutdown(std::future::pending(), &mut task).await);
            assert!(task.is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn external_shutdown_preserves_worker_owned_cleanup_deadline() {
        let (stop, mut shutdown) = watch::channel(false);
        let (joined, observed) = tokio::sync::oneshot::channel();
        let mut task = Some(tokio::spawn(async move {
            shutdown.changed().await.unwrap();
            // Deliberately exceeds the removed outer timeout. Main must
            // preserve the worker's deadline and its final join boundary.
            tokio::time::sleep(std::time::Duration::from_secs(31)).await;
            joined.send(()).unwrap();
        }));
        assert!(!wait_for_server_shutdown(async {}, &mut task).await);
        stop.send(true).unwrap();
        task.unwrap().await.unwrap();
        observed.await.unwrap();
    }
}

#[cfg(test)]
mod terminal_recovery_cli_tests {
    use super::*;
    #[test]
    fn reviewed_events_bind_the_exact_file_bytes() {
        use sha2::{Digest, Sha256};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.json");
        let id = uuid::Uuid::now_v7();
        let row = TerminalRecoveryIdentity {
            request_id: id,
            tenant_id: uuid::Uuid::now_v7(),
            key_id: uuid::Uuid::now_v7(),
            account_id: uuid::Uuid::now_v7(),
            reservation_id: uuid::Uuid::now_v7(),
            created_at: 1,
        };
        let bytes = serde_json::to_vec(&[row]).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        assert_eq!(
            read_event_manifest(&path, &digest).unwrap()[0].request_id,
            id
        );
        std::fs::write(&path, [bytes.as_slice(), b"\n"].concat()).unwrap();
        assert_eq!(
            read_event_manifest(&path, &digest).unwrap_err(),
            "terminal_event_manifest_digest_mismatch"
        );
    }

    #[test]
    fn batch_recovery_requires_a_bounded_window_and_defaults_to_inspection() {
        let args = [
            "mtc",
            "terminal-projection",
            "recover-batch",
            "--from-created-at",
            "1",
            "--to-created-at",
            "2",
            "--limit",
            "10",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::TerminalStatsWrite {
                command: TerminalStatsWriteCommand::RecoverBatch {
                    events_only: false,
                    apply: false,
                    ..
                }
            }
        ));
        assert!(Cli::try_parse_from(&args[..7]).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--after-created-at", "1"])).is_err());
        let pin = ["--manifest", "batch.json", "--manifest-sha256", "digest"];
        let pinned = || args.into_iter().chain(pin).chain(["--events-only"]);
        assert!(Cli::try_parse_from(pinned()).is_ok());
        assert!(Cli::try_parse_from(pinned().chain(["--apply"])).is_ok());
        assert!(Cli::try_parse_from(args.into_iter().chain(pin)).is_err());
        for half in pin.chunks_exact(2) {
            assert!(
                Cli::try_parse_from(
                    args.into_iter()
                        .chain(["--events-only"])
                        .chain(half.iter().copied())
                )
                .is_err()
            );
        }
        assert!(
            Cli::try_parse_from(pinned().chain([
                "--after-created-at",
                "1",
                "--after-request-id",
                "00000000-0000-0000-0000-000000000001"
            ]))
            .is_err()
        );
    }

    #[test]
    fn exact_recovery_requires_identity_and_defaults_to_inspection() {
        assert!(
            Cli::try_parse_from(["mtc", "terminal-projection", "recover-one", "--apply"]).is_err()
        );
        let id = "00000000-0000-0000-0000-000000000001";
        let args = [
            "mtc",
            "terminal-projection",
            "recover-one",
            "--request-id",
            id,
            "--tenant-id",
            id,
            "--key-id",
            id,
            "--account-id",
            id,
            "--reservation-id",
            id,
            "--created-at",
            "1",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::TerminalStatsWrite {
                command: TerminalStatsWriteCommand::RecoverOne {
                    stats_only: false,
                    apply: false,
                    ..
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--stats-only"]))
                .unwrap()
                .command,
            Command::TerminalStatsWrite {
                command: TerminalStatsWriteCommand::RecoverOne {
                    stats_only: true,
                    apply: false,
                    ..
                }
            }
        ));
        for field in (3..args.len()).step_by(2) {
            let mut incomplete = args.to_vec();
            incomplete.drain(field..field + 2);
            incomplete.extend(["--stats-only", "--apply"]);
            assert!(Cli::try_parse_from(incomplete).is_err());
        }
    }
}
