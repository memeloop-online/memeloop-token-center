pub mod api;
pub mod archive;
pub mod archive_reaper;
pub mod archive_staging;
mod codex_clients;
pub mod config;
mod connect_read;
pub mod conversation;
#[cfg(any(
    feature = "plugin-distribution",
    feature = "experimental-plugin-revisions"
))]
mod cosign_diagnostics;
pub mod crypto;
pub mod db;
mod early_request;
pub mod error;
pub mod filter_ast;
mod gateway_body;
pub mod generation;
mod group_routing;
pub mod http_settings;
#[cfg(not(target_env = "msvc"))]
mod jemalloc_control;
mod json_source;
pub mod metrics;
pub mod model;
#[cfg(unix)]
pub mod native_cli;
pub mod network;
pub mod oauth;
mod plain_json;
pub mod plugin;
#[cfg(feature = "plugin-distribution")]
pub mod plugin_distribution;
#[cfg(all(
    any(
        feature = "experimental-plugin-revisions",
        feature = "plugin-distribution"
    ),
    unix
))]
mod plugin_publication;
#[cfg(all(
    any(
        feature = "experimental-plugin-revisions",
        feature = "plugin-distribution"
    ),
    windows
))]
#[path = "plugin_publication_windows.rs"]
mod plugin_publication;
pub mod plugin_release;
#[cfg(any(
    feature = "experimental-plugin-revisions",
    feature = "plugin-distribution"
))]
mod plugin_runtime_companions;
pub mod pricing;
pub mod provider;
mod proxy_lifecycle;
#[cfg(test)]
mod recovery_object_proxy;
mod request_event_stream;
pub mod request_history;
pub mod request_history_api;
mod response_archive_spool;
pub mod runtime_settings;
pub mod schema;
pub mod server;
mod session_response;
mod session_response_worker;
mod simple_http;
pub mod supplier_error;
mod terminal_journal;
mod upstream_quota;
#[cfg(windows)]
mod windows_dir;
pub mod worker;

use std::sync::Arc;

use archive::ArchiveStore;
use config::Config;
use db::Database;
use plugin::PluginRuntime;
use provider::ProviderCatalog;

#[cfg(test)]
pub(crate) use simple_http::{
    CODEX_HTTP2_KEEP_ALIVE_INTERVAL, build_codex_http_client, build_codex_http2_test_client,
    codex_http_client_builder, codex_http_client_builder_with_proxy,
    codex_http_protocol_test_builder,
};
#[cfg(test)]
pub(crate) use simple_http::{
    build_codex_http_client_with_policy, build_codex_http_client_with_proxy,
};
// Each streaming response archive owns a 5 MiB multipart buffer. Keep the
// upstream/request concurrency independent, but bound simultaneous archive
// writers so one gateway cannot multiply that buffer by all active lifecycles.
const PROXY_ARCHIVE_STREAM_CONCURRENCY: usize = 4;

#[derive(Clone)]
pub struct AppState {
    pub runtime_settings: Arc<runtime_settings::RuntimeSettings>,
    request_body_backup: Option<bool>,
    pub config: Arc<Config>,
    pub(crate) service_auth_role: Option<config::RuntimeRole>,
    // Enabled only on explicitly assembled human-facing control routes.
    pub(crate) operator_browser_auth: bool,
    pub db: Database,
    pub(crate) observation_db: Arc<Database>,
    pub(crate) persistence_db: Database,
    pub(crate) persistence: Arc<api::proxy::persistence::Persistence>,
    pub(crate) routing_persistence: Arc<api::proxy::persistence::Persistence>,
    pub(crate) routing_persistence_db: Database,
    pub(crate) session_preferences: Arc<api::proxy::session_preferences::SessionPreferences>,
    pub archive: ArchiveStore,
    pub http: http_settings::HttpClient,
    pub(crate) codex_clients: Arc<codex_clients::CodexClients>,
    pub(crate) transport_proxy_groups: Arc<db::TransportProxyGroups>,
    pub providers: ProviderCatalog,
    pub plugins: PluginRuntime,
    /// Request-owned policy snapshot; never shared back into the router state.
    pub(crate) group_routing: Option<Arc<group_routing::RequestGroupRouting>>,
    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) application_plugins: Option<Arc<plugin::application::ApplicationPlugins>>,
    #[cfg(feature = "experimental-plugin-revisions")]
    application_plugins_pinned: bool,
    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) pinned_application_plugins:
        Option<Arc<plugin::application::ApplicationPluginSnapshot>>,
    pub metrics: metrics::Metrics,
    pub(crate) request_event_streams: request_event_stream::RequestEventStreams,
    pub(crate) gateway_body_read_permits: Arc<tokio::sync::Semaphore>,
    pub(crate) gateway_body_reads: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) responses_body_read_permits: Arc<tokio::sync::Semaphore>,
    pub(crate) responses_request_spool: gateway_body::request_spool::RequestSpoolAdmission,
    pub(crate) early_requests: Arc<early_request::Journal>,
    pub(crate) pending_terminals: Arc<proxy_lifecycle::pending_terminal::Journal>,
    /// Shared bounded lifecycle admission for synchronous media requests.
    pub(crate) image_response_permits: Arc<tokio::sync::Semaphore>,
    pub(crate) gateway_body_rejections: Arc<gateway_body::GatewayBodyRejectionMetrics>,
    pub(crate) proxy_lifecycles: Arc<proxy_lifecycle::ProxyLifecycleCounter>,
    pub(crate) proxy_memory_budget: Arc<gateway_body::memory::ProxyMemoryBudget>,
    pub(crate) proxy_archive_stream_permits: Arc<tokio::sync::Semaphore>,
    pub(crate) upstream_quota: Arc<upstream_quota::QuotaCache>,
}

#[derive(Debug, thiserror::Error)]
pub enum InitializationError {
    #[error("database initialization failed")]
    Database(crate::error::AppError),
    #[error("archive initialization failed")]
    Archive,
    #[error("a Control reader cannot migrate the shared database on startup")]
    ReaderMigration,
    #[error("PostgreSQL 177 background consumers require the dedicated Worker role")]
    WorkerRole,
    #[error("legacy root bridge requires an empty, readable Control spool")]
    ControlSpool,
    #[error("plugin initialization failed")]
    Plugin,
    #[error("HTTP client initialization failed")]
    HttpClient,
    #[error("invalid proxy memory budget")]
    ProxyMemoryBudget,
    #[error("invalid transport proxy groups")]
    TransportProxyGroups,
}

async fn pending_recovery_role(
    role: Option<config::RuntimeRole>,
    legacy_root_bridge: bool,
    spool: &std::path::Path,
) -> Result<Option<config::RuntimeRole>, InitializationError> {
    if role != Some(config::RuntimeRole::Control) || !legacy_root_bridge {
        return Ok(role);
    }
    // LocalOnly can publish and retire inherited receipts. During the bridge
    // require a dedicated empty spool across all namespaces; leave any evidence
    // for its owner and never start that lane.
    let mut entries = terminal_journal::read_directory(spool)
        .await
        .map_err(|_| InitializationError::ControlSpool)?;
    match entries.next_entry().await {
        Ok(None) => Ok(None),
        _ => Err(InitializationError::ControlSpool),
    }
}

fn plugin_initialization_error(error: crate::error::AppError) -> InitializationError {
    match error {
        crate::error::AppError::DatabaseUnavailable(_)
        | crate::error::AppError::Overloaded
        | crate::error::AppError::Capacity {
            code: "database_pool_exhausted",
            ..
        } => InitializationError::Database(error),
        _ => InitializationError::Plugin,
    }
}

tokio::task_local! {
    pub(crate) static REQUEST_BODY_BACKUP: bool;
}

pub(crate) const BODY_BACKUP_DISABLED: &str =
    r#"metadata-only-json:{"reason":"body_backup_disabled"}"#;

pub(crate) fn request_body_backup_allowed() -> bool {
    REQUEST_BODY_BACKUP
        .try_with(|enabled| *enabled)
        .unwrap_or(runtime_settings::RuntimeSettings::DEFAULT_RAW_BODY_BACKUP_ENABLED)
}

impl AppState {
    pub(crate) fn body_backup_enabled(&self) -> bool {
        self.request_body_backup
            .or_else(|| REQUEST_BODY_BACKUP.try_with(|enabled| *enabled).ok())
            .unwrap_or_else(|| {
                self.runtime_settings.resolve(
                    runtime_settings::RuntimeSettings::RAW_BODY_BACKUP_ENABLED,
                    u64::from(self.config.raw_body_backup_enabled),
                ) != 0
            })
    }

    // Explicitly carry the admission decision into detached stream owners,
    // which do not inherit task-local settings.
    pub(crate) fn pin_body_backup(mut self) -> Self {
        self.request_body_backup = Some(self.body_backup_enabled());
        self
    }

    pub(crate) fn response_body_locator(&self, request_id: uuid::Uuid) -> String {
        if self.body_backup_enabled() {
            format!("gap://{request_id}/response")
        } else {
            BODY_BACKUP_DISABLED.to_owned()
        }
    }

    pub async fn drain_proxy_tasks(&self) {
        self.proxy_lifecycles.wait_for_idle().await;
        // Header-only captures may still be waiting for their first body and
        // writer admission. Let them progress before taking every writer slot.
        let ordinary = async {
            self.persistence.drain().await;
            let _archives = self
                .proxy_archive_stream_permits
                .acquire_many(PROXY_ARCHIVE_STREAM_CONCURRENCY as u32)
                .await
                .expect("proxy archive admission remains open during shutdown");
            self.persistence.drain().await;
            self.pending_terminals.drain().await;
            self.early_requests.drain().await;
            self.responses_request_spool.drain_uploads().await;
            self.db.drain_gateway_persistence().await;
        };
        tokio::pin!(ordinary);
        tokio::select! {
            biased;
            _ = &mut ordinary => return,
            _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => {}
        }
        // The grace interval only starts a durable transfer. It never
        // cancels an unacknowledged original or bounds waiting for its ACK.
        self.db.begin_source_shutdown();
        ordinary.await;
    }

    pub async fn initialize(config: Config) -> Result<Self, InitializationError> {
        Self::initialize_for_role(config, config::RuntimeRole::All).await
    }

    /// Build the shared archive writer state without starting customer recovery work.
    pub async fn initialize_for_maintenance(config: Config) -> Result<Self, InitializationError> {
        Self::initialize_with_background(config, false, None, false).await
    }

    pub async fn initialize_for_role(
        config: Config,
        role: config::RuntimeRole,
    ) -> Result<Self, InitializationError> {
        Self::initialize_with_background(config, true, Some(role), false).await
    }

    pub async fn initialize_legacy163_for_role(
        mut config: Config,
        role: config::RuntimeRole,
    ) -> Result<Self, InitializationError> {
        // Explicit compatibility mode never runs the linear migrator.
        config.run_migrations_on_start = false;
        Self::initialize_with_background(config, true, Some(role), true).await
    }

    async fn initialize_with_background(
        mut config: Config,
        background: bool,
        runtime_role: Option<config::RuntimeRole>,
        legacy163_startup: bool,
    ) -> Result<Self, InitializationError> {
        let projector = runtime_role == Some(config::RuntimeRole::ConversationProjector);
        let background = background && !projector;
        if projector {
            // Runtime roles validate the existing schema; migrations belong to
            // the separately authorized maintenance process.
            config.run_migrations_on_start = false;
        }
        let transport_proxy_groups = db::TransportProxyGroups::parse(
            &config.transport_proxy_groups,
            config.key_pepper.as_bytes(),
        )
        .map_err(|_| InitializationError::TransportProxyGroups)?;
        config
            .validate_proxy_memory_budget()
            .map_err(|_| InitializationError::ProxyMemoryBudget)?;
        let proxy_memory_budget = Arc::new(gateway_body::memory::ProxyMemoryBudget::gateway(
            config.proxy_memory_budget_bytes,
        ));
        let gateway_body_read_concurrency = config.gateway_body_read_concurrency as usize;
        let responses_body_read_concurrency = config.responses_body_read_concurrency as usize;
        let persistence = Arc::new(api::proxy::persistence::Persistence::default());
        let mut responses_request_spool = gateway_body::request_spool::RequestSpoolAdmission::new(
            config.responses_request_spool_path.clone().into(),
        );
        let mut archive = ArchiveStore::from_config(&config)
            .await
            .map_err(|_| InitializationError::Archive)?;
        if config.run_migrations_on_start {
            if runtime_role == Some(config::RuntimeRole::Control) && archive.legacy_root_bridge() {
                return Err(InitializationError::ReaderMigration);
            }
            let migration_db = Database::connect_for_migration(
                &config.database_url,
                config.database_max_connections,
            )
            .await
            .map_err(|error| InitializationError::Database(error.into()))?;
            migration_db
                .migrate_on_start()
                .await
                .map_err(|error| InitializationError::Database(error.into()))?;
            migration_db.close().await;
        }
        let connect = async |main: u32, auxiliary: u32| {
            let db = if projector {
                Database::connect_for_conversation_projector(&config.database_url, main, auxiliary)
                    .await
            } else {
                Database::connect_with_max_and_auxiliary(&config.database_url, main, auxiliary)
                    .await
            }
            .map_err(|error| InitializationError::Database(error.into()))?
            .with_terminal_stats_write_enabled(config.terminal_stats_write_enabled);
            let roles = match runtime_role {
                Some(config::RuntimeRole::Gateway) => vec![db::capability::CapabilityRole::Gateway],
                Some(config::RuntimeRole::Control) => vec![db::capability::CapabilityRole::Control],
                Some(config::RuntimeRole::Worker | config::RuntimeRole::ConversationProjector) => {
                    vec![db::capability::CapabilityRole::Worker]
                }
                Some(config::RuntimeRole::All) => vec![
                    db::capability::CapabilityRole::Gateway,
                    db::capability::CapabilityRole::Control,
                    db::capability::CapabilityRole::Worker,
                ],
                None => vec![db::capability::CapabilityRole::Maintenance],
            };
            for role in roles {
                let report = db
                    .verify_startup_capabilities(role)
                    .await
                    .map_err(|error| InitializationError::Database(error.into()))?;
                // All and ConversationProjector also request Worker capabilities.
                // Neither may start consumers without the dedicated root pin and
                // readiness checks below, even if /readyz would stay red.
                if role == db::capability::CapabilityRole::Worker
                    && runtime_role != Some(config::RuntimeRole::Worker)
                    && db.original_worker_schema()
                {
                    return Err(InitializationError::WorkerRole);
                }
                let legacy = report
                    .as_ref()
                    .is_some_and(|r| r.track == db::capability::SchemaTrack::Legacy163);
                if legacy != legacy163_startup {
                    return Err(InitializationError::Database(
                        sqlx::Error::Protocol(
                            "schema startup mode differs from validated catalog".into(),
                        )
                        .into(),
                    ));
                }
            }
            db.with_deferred_request_events(config.deferred_request_events)
                .map_err(InitializationError::Database)
        };
        let defaults = (
            config.database_max_connections,
            config.database_aux_pool_max_connections,
        );
        let mut db = connect(defaults.0, defaults.1).await?;
        let runtime_settings = runtime_settings::RuntimeSettings::initialize(&db, false)
            .await
            .map_err(InitializationError::Database)?;
        // Read overrides only after schema verification. Replace the bootstrap
        // pools before starting background work or cloning any independent pool.
        let effective = (
            runtime_settings.resolve("database_max_connections", u64::from(defaults.0)) as u32,
            runtime_settings.resolve("database_aux_pool_max_connections", u64::from(defaults.1))
                as u32,
        );
        if effective != defaults {
            db.close().await;
            db = connect(effective.0, effective.1).await?;
        }
        // A Worker starts its consumers independently of /readyz. Validate the
        // final pool before any background work and pin roots before cloning
        // the archive into journals, persistence pools or recovery workers.
        if runtime_role == Some(config::RuntimeRole::Worker) && db.original_worker_schema() {
            if !config.original_archive_layout() {
                return Err(InitializationError::Archive);
            }
            archive
                .pin_original_worker_roots()
                .map_err(|_| InitializationError::Archive)?;
            db.readiness_for_service(&db::DatabaseReadinessProgress::new(), runtime_role)
                .await
                .map_err(|error| {
                    InitializationError::Database(match error {
                        db::DatabaseReadinessError::Dependency(error) => error,
                        db::DatabaseReadinessError::SchemaOutdated(_) => {
                            error::AppError::storage("worker_schema_not_ready")
                        }
                    })
                })?;
            archive
                .readiness_check()
                .await
                .map_err(|_| InitializationError::Archive)?;
        }
        if background || projector {
            runtime_settings.start_refresh(&db);
        }
        db.refresh_http_settings()
            .await
            .map_err(InitializationError::Database)?;
        if background {
            db.start_http_settings_refresh();
        }
        let http_clients = db.http_clients.clone();
        // Runs on every process start rather than behind the migration switch:
        // a row that still holds a sealed envelope must be rewritten before the
        // first request reads it, and the recorded schema version keeps every
        // later start to a single SELECT. A failure here must not stop the
        // process: an outage is worse than a few unreadable historic rows, and
        // the next start retries because the version marker is only written on
        // success.
        if background
            && let Err(error) = db.convert_sealed_state(config.key_pepper.as_bytes()).await
        {
            tracing::error!(%error, "converting sealed gateway state failed; serving existing rows");
        }
        let db = db.with_archive(archive.clone());
        responses_request_spool = responses_request_spool
            .with_archive(archive.clone())
            .with_upload_memory(persistence.clone());
        let persistence_db = db.independent_persistence_pool_for("raw-persistence");
        let routing_persistence_db = db.independent_persistence_pool_for("routing-persistence");
        let early_db = db.independent_persistence_pool_for("early-terminals");
        let proxy_lifecycles =
            proxy_lifecycle::ProxyLifecycleCounter::with_renewals(early_db.clone());
        let (early_path, pending_path) = config.terminal_journal_paths();
        let pending_role = pending_recovery_role(
            runtime_role.filter(|_| background),
            archive.legacy_root_bridge(),
            config.responses_request_spool_path.as_ref(),
        )
        .await?;
        let early_requests = early_request::Journal::with_background(
            early_path,
            archive.terminal_scope(),
            early_db,
            background,
        );
        let pending_terminals = proxy_lifecycle::pending_terminal::Journal::with_background(
            pending_path,
            db.independent_persistence_pool_for("pending-terminals"),
            archive.clone(),
            pending_role,
        );
        // The projector consumes durable canonical receipts, not application
        // plugins. A separate process owns plugin activation and refresh.
        let plugin_dir = if projector {
            None
        } else {
            config.plugin_dir.as_deref()
        };
        let plugins =
            PluginRuntime::load(plugin_dir, db.clone()).map_err(|_| InitializationError::Plugin)?;
        plugins
            .validate_stored_configurations()
            .await
            .map_err(plugin_initialization_error)?;
        let mut providers = ProviderCatalog::builtins();
        providers
            .extend(plugins.provider_types())
            .map_err(|_| InitializationError::Plugin)?;

        #[cfg(feature = "experimental-plugin-revisions")]
        let application_plugins = match if projector {
            None
        } else {
            config.plugin_inventory_file.as_deref()
        } {
            Some(path) => {
                if !std::path::Path::new(path).is_absolute() {
                    return Err(InitializationError::Plugin);
                }
                Some(Arc::new(
                    plugin::application::ApplicationPlugins::from_inventory_file(
                        db.clone(),
                        path.into(),
                        &plugins,
                    )
                    .await
                    .map_err(plugin_initialization_error)?
                    .with_cold_configuration_database(routing_persistence_db.clone())
                    .with_installation_policy_file(
                        config
                            .plugin_install_policy_file
                            .as_deref()
                            .map(std::path::PathBuf::from),
                    )
                    .map_err(|_| InitializationError::Plugin)?
                    .with_installer_network_key(config.key_pepper.as_bytes()),
                ))
            }
            None => None,
        };
        #[cfg(not(feature = "experimental-plugin-revisions"))]
        if config.plugin_inventory_file.is_some() || config.plugin_install_policy_file.is_some() {
            return Err(InitializationError::Plugin);
        }
        if config.plugin_install_policy_file.is_some() && config.plugin_inventory_file.is_none() {
            return Err(InitializationError::Plugin);
        }

        let transport_proxy_groups =
            Arc::new(transport_proxy_groups.with_http_clients(http_clients.clone()));
        if background {
            transport_proxy_groups
                .start(
                    &config.database_url,
                    plugins.clone(),
                    #[cfg(feature = "experimental-plugin-revisions")]
                    application_plugins.clone(),
                )
                .map_err(|_| InitializationError::TransportProxyGroups)?;
            if runtime_role.is_some_and(config::RuntimeRole::runs_worker) {
                transport_proxy_groups
                    .start_signal_merge(&config.database_url)
                    .map_err(|_| InitializationError::TransportProxyGroups)?;
            }
        }
        Ok(Self {
            config: Arc::new(config),
            service_auth_role: None,
            operator_browser_auth: false,
            request_body_backup: None,
            observation_db: Arc::new(db.observation_reader()),
            db,
            persistence_db,
            persistence,
            routing_persistence: Arc::new(api::proxy::persistence::Persistence::default()),
            routing_persistence_db,
            session_preferences: Arc::default(),
            archive,
            providers,
            plugins,
            group_routing: None,
            #[cfg(feature = "experimental-plugin-revisions")]
            application_plugins,
            #[cfg(feature = "experimental-plugin-revisions")]
            application_plugins_pinned: false,
            #[cfg(feature = "experimental-plugin-revisions")]
            pinned_application_plugins: None,
            metrics: metrics::Metrics::default(),
            request_event_streams: request_event_stream::RequestEventStreams::default(),
            upstream_quota: Arc::new(upstream_quota::QuotaCache::default()),
            gateway_body_read_permits: Arc::new(tokio::sync::Semaphore::new(
                gateway_body_read_concurrency,
            )),
            gateway_body_reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            responses_body_read_permits: Arc::new(tokio::sync::Semaphore::new(
                responses_body_read_concurrency,
            )),
            responses_request_spool,
            early_requests,
            pending_terminals,
            // Cloned request/router states share the same bounded synchronous
            // media budget (OpenAI Images and Audio transcription);
            // independently initialized applications do not contend with it.
            image_response_permits: Arc::new(tokio::sync::Semaphore::new(2)),
            gateway_body_rejections: Arc::new(gateway_body::GatewayBodyRejectionMetrics::default()),
            proxy_lifecycles: Arc::new(proxy_lifecycles),
            proxy_memory_budget,
            proxy_archive_stream_permits: Arc::new(tokio::sync::Semaphore::new(
                PROXY_ARCHIVE_STREAM_CONCURRENCY,
            )),
            runtime_settings,
            http: http_clients.handle(http_settings::HttpPurpose::General),
            codex_clients: Arc::new(codex_clients::CodexClients::with_http_clients(http_clients)),
            transport_proxy_groups,
        })
    }

    /// Host-only inventory override, also used by tests. HTTP input and plugin
    /// guests cannot grant inventory access or enable revision publication.
    #[cfg(feature = "experimental-plugin-revisions")]
    pub fn with_application_plugin_inventory(
        mut self,
        inventory: std::collections::BTreeMap<String, plugin::application::PreinstalledInventory>,
    ) -> Result<Self, error::AppError> {
        self.application_plugins = Some(Arc::new(plugin::application::ApplicationPlugins::new(
            self.db.clone(),
            inventory,
            &self.plugins,
        )?));
        self.pinned_application_plugins = None;
        self.application_plugins_pinned = false;
        Ok(self)
    }

    /// Receipt for a state already pinned at the authenticated entry point.
    pub(crate) fn application_plugin_revision(&self) -> Option<i64> {
        #[cfg(feature = "experimental-plugin-revisions")]
        {
            self.pinned_application_plugins
                .as_ref()
                .map(|snapshot| snapshot.receipt.revision)
        }
        #[cfg(not(feature = "experimental-plugin-revisions"))]
        {
            None
        }
    }

    /// Called on the router's startup state after session scope/expiry validation.
    /// None means startup runtime, never permission to advance to today's head.
    pub(crate) async fn pin_oauth_application_revision(
        self,
        revision: Option<i64>,
    ) -> Result<Self, error::AppError> {
        #[cfg(feature = "experimental-plugin-revisions")]
        {
            let mut state = self;
            if let Some(revision) = revision {
                let authority = state
                    .application_plugins
                    .as_ref()
                    .ok_or(error::AppError::Forbidden)?;
                let snapshot = authority.pin_historical(revision).await?;
                return Ok(state.with_pinned_application_plugins(snapshot));
            }
            if state.pinned_application_plugins.is_some() {
                return Err(error::AppError::Forbidden);
            }
            state.application_plugins_pinned = true;
            Ok(state)
        }
        #[cfg(not(feature = "experimental-plugin-revisions"))]
        {
            if revision.is_some() {
                return Err(error::AppError::Forbidden);
            }
            Ok(self)
        }
    }

    /// Install one authoritative historical or current snapshot as an indivisible
    /// request pin. Nested entry points must not replace it with today's head.
    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) fn with_pinned_application_plugins(
        mut self,
        snapshot: Arc<plugin::application::ApplicationPluginSnapshot>,
    ) -> Self {
        self.plugins = snapshot.runtime.runtime().clone();
        self.providers = snapshot.providers.clone();
        self.pinned_application_plugins = Some(snapshot);
        self.application_plugins_pinned = true;
        self
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    pub async fn refresh_application_plugins(&self) -> Result<(), error::AppError> {
        if let Some(authority) = &self.application_plugins {
            authority.refresh_current().await?;
        }
        Ok(())
    }

    /// Called once at a request entry point. A cloned request state retains the
    /// atomic runtime/catalog pair through policy, prepare, retries and normalize.
    pub(crate) async fn pin_application_plugins(self) -> Result<Self, error::AppError> {
        #[cfg(feature = "experimental-plugin-revisions")]
        {
            let mut state = self;
            if !state.application_plugins_pinned
                && let Some(authority) = &state.application_plugins
            {
                if let Some(snapshot) = authority.request_snapshot().await? {
                    state = state.with_pinned_application_plugins(snapshot);
                }
                state.application_plugins_pinned = true;
            }
            Ok(state)
        }
        #[cfg(not(feature = "experimental-plugin-revisions"))]
        Ok(self)
    }
}

#[cfg(test)]
fn base_http_client_builder() -> reqwest::ClientBuilder {
    http_settings::HttpClientFactory::default()
        .snapshot()
        .builder(http_settings::HttpPurpose::General)
}

#[cfg(test)]
pub(crate) fn build_http_client() -> Result<reqwest::Client, reqwest::Error> {
    base_http_client_builder().build()
}

#[cfg(test)]
pub(crate) fn build_pinned_http_client(
    hostname: &str,
    addresses: &[std::net::SocketAddr],
) -> Result<reqwest::Client, reqwest::Error> {
    base_http_client_builder()
        // These clients live for one outbound operation. Do not retain a pool
        // for arbitrary provider hostnames after the operation is dropped.
        .pool_max_idle_per_host(0)
        .resolve_to_addrs(hostname, addresses)
        .build()
}

#[cfg(test)]
pub(crate) fn build_no_retry_http_client(
    proxy_url: Option<&str>,
    pinned_hosts: &[(&str, &[std::net::SocketAddr])],
) -> Result<reqwest::Client, reqwest::Error> {
    no_retry_http_client_builder(proxy_url, pinned_hosts)?.build()
}

#[cfg(test)]
fn no_retry_http_client_builder(
    proxy_url: Option<&str>,
    pinned_hosts: &[(&str, &[std::net::SocketAddr])],
) -> Result<reqwest::ClientBuilder, reqwest::Error> {
    let mut builder = base_http_client_builder()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(0);
    if let Some(proxy_url) = proxy_url {
        builder = builder.proxy(reqwest::Proxy::all(proxy_url)?);
    }
    for (hostname, addresses) in pinned_hosts {
        builder = builder.resolve_to_addrs(hostname, addresses);
    }
    Ok(builder)
}

#[cfg(test)]
pub(crate) fn build_no_retry_http2_test_client() -> reqwest::Client {
    no_retry_http_client_builder(None, &[])
        .unwrap()
        .http2_prior_knowledge()
        .build()
        .unwrap()
}

#[cfg(test)]
pub(crate) fn build_explicit_proxy_http_client(
    proxy_url: &str,
    pinned_hosts: &[(&str, &[std::net::SocketAddr])],
) -> Result<reqwest::Client, reqwest::Error> {
    let mut builder = base_http_client_builder()
        .pool_max_idle_per_host(0)
        .proxy(reqwest::Proxy::all(proxy_url)?);
    for (hostname, addresses) in pinned_hosts {
        builder = builder.resolve_to_addrs(hostname, addresses);
    }
    builder.build()
}

#[cfg(test)]
mod http2_keepalive_tests;

#[cfg(test)]
mod http2_upload_tests;

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, SocketAddr};

    use reqwest::StatusCode;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, path},
    };

    use super::{
        build_codex_http_client_with_proxy, build_explicit_proxy_http_client, build_http_client,
        build_pinned_http_client,
    };

    #[tokio::test]
    async fn legacy_root_bridge_isolates_only_control_and_refuses_inherited_evidence() {
        use super::{InitializationError, config::RuntimeRole, pending_recovery_role};

        let directory = tempfile::tempdir().unwrap();
        let spool = directory.path().join("spool");
        let control = Some(RuntimeRole::Control);
        assert!(matches!(
            pending_recovery_role(control, true, &spool).await,
            Err(InitializationError::ControlSpool)
        ));
        std::fs::create_dir(&spool).unwrap();
        assert_eq!(
            pending_recovery_role(control, true, &spool).await.unwrap(),
            None
        );
        let inherited = spool.join("pending-terminals-v1").join("previous");
        std::fs::create_dir_all(&inherited).unwrap();
        let receipt = inherited.join(format!("{}.json", uuid::Uuid::now_v7()));
        std::fs::write(&receipt, b"retained").unwrap();
        assert!(matches!(
            pending_recovery_role(control, true, &spool).await,
            Err(InitializationError::ControlSpool)
        ));
        assert_eq!(std::fs::read(receipt).unwrap(), b"retained");
        assert_eq!(
            pending_recovery_role(control, false, &spool).await.unwrap(),
            control
        );
        for role in [RuntimeRole::All, RuntimeRole::Gateway, RuntimeRole::Worker] {
            assert_eq!(
                pending_recovery_role(Some(role), true, &spool)
                    .await
                    .unwrap(),
                Some(role)
            );
        }
    }

    #[tokio::test]
    async fn maintenance_initialization_never_starts_customer_recovery_workers() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("maintenance.db").display()
        );
        let maintenance =
            super::AppState::initialize_for_maintenance(super::Config::for_test(url.clone()))
                .await
                .unwrap();
        assert!(!maintenance.pending_terminals.background_started_for_test());
        tokio::task::yield_now().await;
        assert!(!maintenance.pending_terminals.background_started_for_test());
        let serve = super::AppState::initialize(super::Config::for_test(url))
            .await
            .unwrap();
        assert!(serve.pending_terminals.background_started_for_test());
    }

    #[tokio::test]
    async fn shared_http_client_does_not_follow_redirects() {
        let server = MockServer::start().await;
        Mock::given(path("/redirect"))
            .respond_with(ResponseTemplate::new(302).insert_header("location", "/target"))
            .mount(&server)
            .await;

        let response = build_http_client()
            .expect("shared HTTP client")
            .get(format!("{}/redirect", server.uri()))
            .send()
            .await
            .expect("redirect response");

        assert_eq!(response.status(), StatusCode::FOUND);
    }

    #[tokio::test]
    async fn pinned_client_keeps_the_original_http_host() {
        let server = MockServer::start().await;
        let expected_host = format!("pin-test.invalid:{}", server.address().port());
        Mock::given(path("/probe"))
            .and(header("host", expected_host))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let client = build_pinned_http_client("pin-test.invalid", &[*server.address()])
            .expect("pinned HTTP client");
        let response = client
            .get(format!(
                "http://pin-test.invalid:{}/probe",
                server.address().port()
            ))
            .send()
            .await
            .expect("pinned request");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn socks5_proxy_receives_the_locally_pinned_target_address() {
        let target = MockServer::start().await;
        let expected_host = format!("pin-target.invalid:{}", target.address().port());
        Mock::given(path("/through-proxy"))
            .and(header("host", expected_host))
            .respond_with(ResponseTemplate::new(204).insert_header("connection", "close"))
            .expect(1)
            .mount(&target)
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let target_address = *target.address();
        let proxy = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut greeting = [0_u8; 2];
            client.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting[0], 5);
            let mut methods = vec![0_u8; usize::from(greeting[1])];
            client.read_exact(&mut methods).await.unwrap();
            assert!(methods.contains(&0));
            client.write_all(&[5, 0]).await.unwrap();

            let mut request = [0_u8; 4];
            client.read_exact(&mut request).await.unwrap();
            assert_eq!(&request[..3], &[5, 1, 0]);
            let ip = match request[3] {
                1 => {
                    let mut bytes = [0_u8; 4];
                    client.read_exact(&mut bytes).await.unwrap();
                    IpAddr::from(bytes)
                }
                4 => {
                    let mut bytes = [0_u8; 16];
                    client.read_exact(&mut bytes).await.unwrap();
                    IpAddr::from(bytes)
                }
                3 => panic!("socks5 proxy received a hostname instead of the pinned target IP"),
                value => panic!("unexpected SOCKS5 address type {value}"),
            };
            let mut port = [0_u8; 2];
            client.read_exact(&mut port).await.unwrap();
            let requested = SocketAddr::new(ip, u16::from_be_bytes(port));
            assert_eq!(requested, target_address);

            let mut upstream = TcpStream::connect(requested).await.unwrap();
            client
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            tokio::io::copy_bidirectional(&mut client, &mut upstream)
                .await
                .unwrap();
        });

        let target_addresses = [*target.address()];
        let proxy_addresses = [proxy_address];
        let pins = [
            ("pin-target.invalid", &target_addresses[..]),
            ("proxy-test.invalid", &proxy_addresses[..]),
        ];
        let client = build_explicit_proxy_http_client(
            &format!("socks5://proxy-test.invalid:{}", proxy_address.port()),
            &pins,
        )
        .unwrap();
        let response = client
            .get(format!(
                "http://pin-target.invalid:{}/through-proxy",
                target.address().port()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        drop(response);
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), proxy)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn socks5h_clients_send_the_original_target_hostname() {
        let target = MockServer::start().await;
        let expected_host = format!("remote-target.invalid:{}", target.address().port());
        Mock::given(path("/through-remote-dns-proxy"))
            .and(header("host", expected_host))
            .respond_with(ResponseTemplate::new(204).insert_header("connection", "close"))
            .expect(2)
            .mount(&target)
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let target_address = *target.address();
        let proxy = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut greeting = [0_u8; 2];
                client.read_exact(&mut greeting).await.unwrap();
                assert_eq!(greeting[0], 5);
                let mut methods = vec![0_u8; usize::from(greeting[1])];
                client.read_exact(&mut methods).await.unwrap();
                assert!(methods.contains(&0));
                client.write_all(&[5, 0]).await.unwrap();

                let mut request = [0_u8; 4];
                client.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, &[5, 1, 0, 3]);
                let mut hostname_length = [0_u8; 1];
                client.read_exact(&mut hostname_length).await.unwrap();
                let mut hostname = vec![0_u8; usize::from(hostname_length[0])];
                client.read_exact(&mut hostname).await.unwrap();
                assert_eq!(hostname, b"remote-target.invalid");
                let mut port = [0_u8; 2];
                client.read_exact(&mut port).await.unwrap();
                assert_eq!(u16::from_be_bytes(port), target_address.port());

                let mut upstream = TcpStream::connect(target_address).await.unwrap();
                client
                    .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                    .await
                    .unwrap();
                tokio::io::copy_bidirectional(&mut client, &mut upstream)
                    .await
                    .unwrap();
            }
        });

        let client =
            build_explicit_proxy_http_client(&format!("socks5h://{proxy_address}"), &[]).unwrap();
        let response = client
            .get(format!(
                "http://remote-target.invalid:{}/through-remote-dns-proxy",
                target.address().port()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        drop(response);
        drop(client);

        let codex_client = build_codex_http_client_with_proxy(
            crate::provider::CodexTransportPolicy::default(),
            Some(&format!("socks5h://{proxy_address}")),
        )
        .unwrap();
        let response = codex_client
            .get(format!(
                "http://remote-target.invalid:{}/through-remote-dns-proxy",
                target.address().port()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        drop(response);
        drop(codex_client);
        tokio::time::timeout(std::time::Duration::from_secs(2), proxy)
            .await
            .unwrap()
            .unwrap();
    }
}
