use std::env;

use serde::{Deserialize, Serialize};

pub const DEFAULT_PRICING_MODELS_DEV_URL: &str = "https://models.dev/catalog.json";
pub const DEFAULT_PRICING_LITELLM_URL: &str =
    "https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json";
pub const DEFAULT_PRICING_OPENROUTER_URL: &str = "https://openrouter.ai/api/v1/models";
pub const DEFAULT_GATEWAY_BODY_READ_CONCURRENCY: u32 = 1_024;
pub const MAX_GATEWAY_BODY_READ_CONCURRENCY: u32 = 8_192;
pub const DEFAULT_RESPONSES_BODY_MAX_BYTES: u32 = 64 * 1024 * 1024;
pub const DEFAULT_RESPONSES_BODY_READ_CONCURRENCY: u32 = DEFAULT_GATEWAY_BODY_READ_CONCURRENCY;
pub const DEFAULT_RESPONSES_REQUEST_SPOOL_PATH: &str =
    "/var/lib/memeloop-token-center/request-spool";
pub const DEFAULT_PROXY_MEMORY_BUDGET_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_RESPONSES_BODY_READ_CONCURRENCY: u32 = MAX_GATEWAY_BODY_READ_CONCURRENCY;
pub const DEFAULT_AUDIO_BODY_MAX_BYTES: u32 = 25 * 1024 * 1024;
pub const DEFAULT_UPSTREAM_SHARED_PROBE_ATTEMPTS: u32 = 1;
pub const MAX_UPSTREAM_SHARED_PROBE_ATTEMPTS: u32 = 4;
pub const DEFAULT_ARCHIVE_SPOOL_COMPRESSION_ENABLED: bool = false;
pub const DEFAULT_TERMINAL_STATS_WRITE_ENABLED: bool = true;

/// Deployment-controlled activation after compatible publishers and consumers
/// have been verified on the same catalog. Off still drains accepted work.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferredRequestEvents {
    #[default]
    Off,
    Terminal,
    TerminalAndArchive,
}

impl DeferredRequestEvents {
    fn from_setting(value: &str) -> Result<Self, ConfigError> {
        match value {
            "off" => Ok(Self::Off),
            "terminal" => Ok(Self::Terminal),
            "terminal_and_archive" => Ok(Self::TerminalAndArchive),
            _ => Err(ConfigError::InvalidDeferredRequestEvents),
        }
    }
}

const fn default_terminal_stats_write_enabled() -> bool {
    DEFAULT_TERMINAL_STATS_WRITE_ENABLED
}
/// Runtime rollout starts in observation mode until every gateway understands
/// transport-scoped connection cohorts. Tests keep the historical breaker
/// semantics through `UpstreamHealthConfig::DEFAULT`; production config must
/// opt into enforcement explicitly after the mixed-version window closes.
const DEFAULT_FAILURE_DOMAIN_ENFORCEMENT_ENABLED: bool = false;

pub(crate) const fn default_oauth_refresh_at_percent() -> u32 {
    50
}

pub(crate) const OAUTH_REFRESH_PERCENT_RANGE: std::ops::RangeInclusive<u32> = 1..=100;

fn oauth_refresh_at_percent(value: u32) -> Result<u32, ConfigError> {
    if OAUTH_REFRESH_PERCENT_RANGE.contains(&value) {
        Ok(value)
    } else {
        Err(ConfigError::InvalidOAuthRefreshPercent)
    }
}

fn deserialize_oauth_refresh_at_percent<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u32, D::Error> {
    oauth_refresh_at_percent(u32::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

/// Global circuit-breaker safety defaults. Provider/account transport policy
/// may narrow or tune supported recovery controls at runtime; these values
/// remain the bounded fallback and lease timing authority.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpstreamHealthConfig {
    pub probe_lease_millis: i64,
    pub probe_heartbeat_millis: i64,
    /// Extra process-local attempts allowed to share the current half-open
    /// lease epoch after every other authorized candidate has been exhausted.
    /// The database probe remains the global recovery fence; this small local
    /// bound prevents one slow probe from turning the sole usable account into
    /// zero capacity without permitting an unbounded recovery wave.
    pub shared_probe_attempts: u32,
    pub rate_limited_cooldown_millis: i64,
    pub unavailable_cooldown_millis: i64,
    pub invalid_response_cooldown_millis: i64,
    pub connection_cooldown_millis: i64,
    /// Phase-two switch for cross-domain connection breaker enforcement.
    /// Keep disabled while any pre-v108 runtime may still write the legacy
    /// account-global connection breaker.
    pub failure_domain_enforcement_enabled: bool,
}

impl UpstreamHealthConfig {
    pub const DEFAULT: Self = Self {
        probe_lease_millis: 30_000,
        probe_heartbeat_millis: 10_000,
        shared_probe_attempts: DEFAULT_UPSTREAM_SHARED_PROBE_ATTEMPTS,
        rate_limited_cooldown_millis: 30_000,
        unavailable_cooldown_millis: 15_000,
        invalid_response_cooldown_millis: 15_000,
        connection_cooldown_millis: 5_000,
        failure_domain_enforcement_enabled: true,
    };

    fn from_env() -> Result<Self, ConfigError> {
        let config = Self {
            probe_lease_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_PROBE_LEASE_MILLIS",
                Self::DEFAULT.probe_lease_millis,
            )?,
            probe_heartbeat_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_PROBE_HEARTBEAT_MILLIS",
                Self::DEFAULT.probe_heartbeat_millis,
            )?,
            shared_probe_attempts: env_u32(
                "MTC_UPSTREAM_HEALTH_SHARED_PROBE_ATTEMPTS",
                Self::DEFAULT.shared_probe_attempts,
            )?,
            rate_limited_cooldown_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_RATE_LIMITED_COOLDOWN_MILLIS",
                Self::DEFAULT.rate_limited_cooldown_millis,
            )?,
            unavailable_cooldown_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_UNAVAILABLE_COOLDOWN_MILLIS",
                Self::DEFAULT.unavailable_cooldown_millis,
            )?,
            invalid_response_cooldown_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_INVALID_RESPONSE_COOLDOWN_MILLIS",
                Self::DEFAULT.invalid_response_cooldown_millis,
            )?,
            connection_cooldown_millis: health_millis(
                "MTC_UPSTREAM_HEALTH_CONNECTION_COOLDOWN_MILLIS",
                Self::DEFAULT.connection_cooldown_millis,
            )?,
            failure_domain_enforcement_enabled: env_bool(
                "MTC_UPSTREAM_HEALTH_FAILURE_DOMAIN_ENFORCEMENT_ENABLED",
                DEFAULT_FAILURE_DOMAIN_ENFORCEMENT_ENABLED,
            ),
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(self) -> Result<(), ConfigError> {
        if self.probe_heartbeat_millis >= self.probe_lease_millis {
            return Err(ConfigError::InvalidUpstreamHealthConfig(
                "probe heartbeat must be shorter than the probe lease",
            ));
        }
        if self.shared_probe_attempts > MAX_UPSTREAM_SHARED_PROBE_ATTEMPTS {
            return Err(ConfigError::InvalidUpstreamHealthConfig(
                "shared probe attempts must be between 0 and 4 per process",
            ));
        }
        Ok(())
    }
}

impl Default for UpstreamHealthConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeRole {
    Gateway,
    Control,
    Worker,
    /// Bounded durable conversation archive without other worker lanes.
    ConversationProjector,
    #[default]
    All,
}

impl RuntimeRole {
    pub fn serves_gateway(self) -> bool {
        matches!(self, Self::Gateway | Self::All)
    }

    pub fn serves_control(self) -> bool {
        matches!(self, Self::Control | Self::All)
    }

    pub fn runs_worker(self) -> bool {
        matches!(self, Self::Worker | Self::All)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ArchiveObjectS3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub allow_http: bool,
}

/// A single directory and object-key component, shared by all roles for one database.
#[derive(Clone, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct TerminalNamespace(String);

impl TryFrom<String> for TerminalNamespace {
    type Error = ConfigError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if !crate::archive::valid_receipt_namespace(&value) {
            return Err(ConfigError::InvalidTerminalNamespace);
        }
        Ok(Self(value))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default, skip_serializing)]
    pub transport_proxy_groups: String,
    pub listen: String,
    pub database_url: String,
    pub database_max_connections: u32,
    #[serde(default = "default_database_aux_pool_max_connections")]
    pub database_aux_pool_max_connections: u32,
    #[serde(default)]
    pub projection_batch_limit: Option<std::num::NonZeroU32>,
    #[serde(default)]
    pub conversation_projection_concurrency: Option<std::num::NonZeroU32>,
    #[serde(
        rename = "terminal_projection_enabled",
        default = "default_terminal_stats_write_enabled"
    )]
    pub terminal_stats_write_enabled: bool,
    #[serde(default)]
    pub deferred_request_events: DeferredRequestEvents,
    /// Weighted raw body/JSON/ciphertext memory admission, shared by all text routes.
    pub proxy_memory_budget_bytes: u64,
    /// Maximum concurrent readers without complete shared byte admission.
    /// Byte-metered default text bodies do not consume these count permits.
    pub gateway_body_read_concurrency: u32,
    /// Maximum `/v1/responses` request body size. It is separately admitted so
    /// its 16 MiB default cannot consume all general body-read capacity.
    pub responses_body_max_bytes: u32,
    /// Absolute writable directory mounted only into gateway-capable roles.
    #[serde(default = "default_responses_request_spool_path")]
    pub responses_request_spool_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_namespace: Option<TerminalNamespace>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terminal_history_namespaces: Vec<TerminalNamespace>,
    /// Maximum `/v1/audio/transcriptions` multipart body size. This is kept
    /// independent from Responses so audio uploads cannot widen text ingress.
    #[serde(default = "default_audio_body_max_bytes")]
    pub audio_body_max_bytes: u32,
    /// Legacy compatibility setting; Responses body reads use gateway_body_read_concurrency.
    pub responses_body_read_concurrency: u32,
    /// Shared per-upstream-account circuit-breaker and half-open probe timings.
    pub upstream_health: UpstreamHealthConfig,
    #[serde(
        default = "default_oauth_refresh_at_percent",
        deserialize_with = "deserialize_oauth_refresh_at_percent"
    )]
    pub oauth_refresh_at_percent: u32,
    pub quota_observation_interval_millis: u32,
    pub quota_observation_batch_limit: u32,
    pub quota_observation_timeout_millis: u32,
    pub run_migrations_on_start: bool,
    pub key_pepper: String,
    pub service_token: String,
    /// Shared HMAC secret for the MemeLoop Cloud subscription webhook.  The
    /// endpoint fails closed when this integration is not configured.
    pub memeloop_cloud_webhook_secret: Option<String>,
    pub archive_backend: ArchiveBackend,
    /// Enables new compressed spool writes only after every runtime role has
    /// deployed the format-compatible reader. Readers always accept both
    /// formats; this role-independent switch deliberately defaults off.
    #[serde(default)]
    pub archive_spool_compression_enabled: bool,
    #[serde(default = "default_raw_body_backup_enabled")]
    pub raw_body_backup_enabled: bool,
    /// Reader-first rollout: affects only new text objects, never legacy reads.
    #[serde(default)]
    pub archive_object_compression_enabled: bool,
    pub archive_path: Option<String>,
    pub s3_bucket: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_region: String,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub s3_allow_http: bool,
    #[serde(default)]
    pub s3_timeouts: S3Timeouts,
    /// Optional object backend. Primary S3 settings retain their meaning.
    #[serde(default)]
    pub archive_object_s3: Option<ArchiveObjectS3Config>,
    /// Opt into split storage: S3 is the frozen legacy reader, object S3
    /// owns permanent data, and staging S3 owns new temporary segments.
    #[serde(default, skip_serializing)]
    pub archive_staging_s3: Option<ArchiveObjectS3Config>,
    /// Optional read-only binding for existing qualified archive objects.
    #[serde(default)]
    pub archive_historical_object_s3: Option<ArchiveObjectS3Config>,
    #[serde(default)]
    pub archive_response_write_rules: Option<String>,
    pub upstream_openai_url: Option<String>,
    pub upstream_openai_key: Option<String>,
    pub upstream_anthropic_url: Option<String>,
    pub upstream_anthropic_key: Option<String>,
    pub pricing_models_dev_url: String,
    pub pricing_litellm_url: String,
    pub pricing_openrouter_url: String,
    pub plugin_dir: Option<String>,
    /// Private, fixed-tenant Health Intelligence companion. Never guest config.
    #[serde(default, skip_serializing)]
    pub plugin_advice_origin: Option<String>,
    #[serde(default, skip_serializing)]
    pub plugin_advice_tenant: Option<String>,
    #[serde(default, skip_serializing)]
    pub plugin_advice_read_token: Option<String>,
    /// Host-provisioned JSON inventory; never accepted from plugin/tenant input.
    #[serde(default)]
    pub plugin_inventory_file: Option<String>,
    /// Alerting only. This list never grants discovery rights or blocks startup.
    #[serde(default)]
    pub required_model_catalog_drivers: std::collections::BTreeSet<String>,
    #[serde(default)]
    pub plugin_install_policy_file: Option<String>,
    pub allow_oauth_loopback: bool,
    /// Not populated by environment or deserialization. `Config::for_test`
    /// is the only constructor that enables direct Codex loopback traffic.
    #[serde(skip)]
    pub(crate) codex_test_loopback: bool,
    /// Registers authenticated control-plane diagnostics when explicitly set.
    /// The routes remain absent (404) by default and on gateway/worker roles.
    pub runtime_profiling_enabled: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Config")
            .field("listen", &self.listen)
            .field("database_url", &"[redacted]")
            .field("database_max_connections", &self.database_max_connections)
            .field(
                "database_aux_pool_max_connections",
                &self.database_aux_pool_max_connections,
            )
            .field(
                "terminal_projection_enabled",
                &self.terminal_stats_write_enabled,
            )
            .field("proxy_memory_budget_bytes", &self.proxy_memory_budget_bytes)
            .field(
                "gateway_body_read_concurrency",
                &self.gateway_body_read_concurrency,
            )
            .field("responses_body_max_bytes", &self.responses_body_max_bytes)
            .field(
                "responses_request_spool_path",
                &self.responses_request_spool_path,
            )
            .field("audio_body_max_bytes", &self.audio_body_max_bytes)
            .field(
                "responses_body_read_concurrency",
                &self.responses_body_read_concurrency,
            )
            .field("upstream_health", &self.upstream_health)
            .field("run_migrations_on_start", &self.run_migrations_on_start)
            .field("key_pepper", &"[redacted]")
            .field("service_token", &"[redacted]")
            .field(
                "memeloop_cloud_webhook_secret",
                &self
                    .memeloop_cloud_webhook_secret
                    .as_ref()
                    .map(|_| "[redacted]"),
            )
            .field("archive_backend", &self.archive_backend)
            .field(
                "archive_spool_compression_enabled",
                &self.archive_spool_compression_enabled,
            )
            .field(
                "archive_object_compression_enabled",
                &self.archive_object_compression_enabled,
            )
            .field("archive_path", &self.archive_path)
            .field("s3_bucket", &self.s3_bucket)
            .field(
                "s3_endpoint",
                &self.s3_endpoint.as_ref().map(|_| "[configured]"),
            )
            .field("s3_region", &self.s3_region)
            .field(
                "s3_access_key",
                &self.s3_access_key.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "s3_secret_key",
                &self.s3_secret_key.as_ref().map(|_| "[redacted]"),
            )
            .field("s3_allow_http", &self.s3_allow_http)
            .field(
                "upstream_openai_url",
                &self.upstream_openai_url.as_ref().map(|_| "[configured]"),
            )
            .field(
                "upstream_openai_key",
                &self.upstream_openai_key.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "upstream_anthropic_url",
                &self.upstream_anthropic_url.as_ref().map(|_| "[configured]"),
            )
            .field(
                "upstream_anthropic_key",
                &self.upstream_anthropic_key.as_ref().map(|_| "[redacted]"),
            )
            .field("pricing_models_dev_url", &"[configured public HTTPS URL]")
            .field("pricing_litellm_url", &"[configured public HTTPS URL]")
            .field("pricing_openrouter_url", &"[configured public HTTPS URL]")
            .field("plugin_dir", &self.plugin_dir)
            .field("plugin_inventory_file", &self.plugin_inventory_file)
            .field(
                "required_model_catalog_drivers",
                &self.required_model_catalog_drivers,
            )
            .field(
                "plugin_install_policy_file",
                &self
                    .plugin_install_policy_file
                    .as_ref()
                    .map(|_| "[configured]"),
            )
            .field("allow_oauth_loopback", &self.allow_oauth_loopback)
            .field("codex_test_loopback", &self.codex_test_loopback)
            .field("runtime_profiling_enabled", &self.runtime_profiling_enabled)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveBackend {
    S3,
    Filesystem,
    Memory,
}

/// Role-independent settings, applied by rolling restart without rebuilding.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct S3Timeouts {
    pub connect_millis: u32,
    pub request_millis: u32,
    pub readiness_millis: u32,
}

impl Default for S3Timeouts {
    fn default() -> Self {
        Self {
            connect_millis: 5_000,
            request_millis: 30_000,
            readiness_millis: 5_000,
        }
    }
}

impl S3Timeouts {
    fn from_env() -> Result<Self, ConfigError> {
        let defaults = Self::default();
        let value = Self {
            connect_millis: env_u32("MTC_S3_CONNECT_TIMEOUT_MILLIS", defaults.connect_millis)?,
            request_millis: env_u32("MTC_S3_REQUEST_TIMEOUT_MILLIS", defaults.request_millis)?,
            readiness_millis: env_u32(
                "MTC_S3_READINESS_DEADLINE_MILLIS",
                defaults.readiness_millis,
            )?,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn validate(self) -> Result<(), ConfigError> {
        if !(100..=30_000).contains(&self.connect_millis)
            || !(100..=120_000).contains(&self.request_millis)
            || !(100..=30_000).contains(&self.readiness_millis)
            || self.connect_millis > self.request_millis
        {
            return Err(ConfigError::InvalidS3Timeouts);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct OperatorOidcTiming {
    pub session: i64,
    pub membership: i64,
    pub flow: i64,
}

impl OperatorOidcTiming {
    // Cover three calendar months including a daylight-saving change.
    pub(crate) const SESSION_SECONDS: u32 = 93 * 24 * 60 * 60;
    pub(crate) const MEMBERSHIP_SECONDS: u32 = 900;
    pub(crate) const FLOW_SECONDS: u32 = 300;

    pub(crate) fn from_env() -> Result<Self, ConfigError> {
        Self::load(env_u32)
    }

    pub(crate) fn load(
        read: impl Fn(&'static str, u32) -> Result<u32, ConfigError>,
    ) -> Result<Self, ConfigError> {
        let positive = |name, default| {
            let seconds = read(name, default)?;
            if seconds == 0 {
                return Err(ConfigError::InvalidInteger(name, seconds.to_string()));
            }
            Ok(seconds)
        };
        Ok(Self {
            session: positive("MTC_OPERATOR_OIDC_SESSION_SECONDS", Self::SESSION_SECONDS)?.into(),
            membership: positive(
                "MTC_OPERATOR_OIDC_MEMBERSHIP_SECONDS",
                Self::MEMBERSHIP_SECONDS,
            )?
            .into(),
            flow: positive("MTC_OPERATOR_OIDC_FLOW_SECONDS", Self::FLOW_SECONDS)?.into(),
        })
    }
}

impl Config {
    pub(crate) fn terminal_scope(&self) -> Result<Option<Vec<String>>, ConfigError> {
        let Some(current) = &self.terminal_namespace else {
            return if self.terminal_history_namespaces.is_empty() {
                Ok(None)
            } else {
                Err(ConfigError::InvalidTerminalHistory)
            };
        };
        let mut names = vec![current.0.clone()];
        for name in &self.terminal_history_namespaces {
            if names.contains(&name.0) {
                return Err(ConfigError::InvalidTerminalHistory);
            }
            names.push(name.0.clone());
        }
        Ok(Some(names))
    }

    pub(crate) fn terminal_journal_paths(&self) -> (std::path::PathBuf, std::path::PathBuf) {
        let root = std::path::Path::new(&self.responses_request_spool_path);
        // Keep the original URL fingerprint byte-for-byte unless explicitly pinned.
        let namespace = self.terminal_namespace.as_ref().map_or_else(
            || {
                blake3::hash(self.database_url.as_bytes())
                    .to_hex()
                    .to_string()
            },
            |pin| pin.0.clone(),
        );
        (
            root.join("early-terminals").join(&namespace),
            root.join("pending-terminals-v1").join(namespace),
        )
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        OperatorOidcTiming::from_env()?;
        let archive_backend = production_archive_backend(&env_string("MTC_ARCHIVE_BACKEND", "s3"))?;

        let key_pepper = required("MTC_KEY_PEPPER")?;
        if key_pepper.len() < 32 {
            return Err(ConfigError::WeakKeyPepper);
        }

        let service_token = required("MTC_SERVICE_TOKEN")?;
        validate_bootstrap_service_token(&service_token)?;

        let memeloop_cloud_webhook_secret =
            optional_secret("MTC_MEMELOOP_CLOUD_WEBHOOK_SECRET", 32)?;

        let allow_oauth_loopback = env_bool("MTC_ALLOW_OAUTH_LOOPBACK", false);
        let pricing_models_dev_url = pricing_source_url(
            "MTC_PRICING_MODELS_DEV_URL",
            env_string("MTC_PRICING_MODELS_DEV_URL", DEFAULT_PRICING_MODELS_DEV_URL),
            allow_oauth_loopback,
        )?;
        let pricing_litellm_url = pricing_source_url(
            "MTC_PRICING_LITELLM_URL",
            env_string("MTC_PRICING_LITELLM_URL", DEFAULT_PRICING_LITELLM_URL),
            allow_oauth_loopback,
        )?;
        let pricing_openrouter_url = pricing_source_url(
            "MTC_PRICING_OPENROUTER_URL",
            env_string("MTC_PRICING_OPENROUTER_URL", DEFAULT_PRICING_OPENROUTER_URL),
            allow_oauth_loopback,
        )?;
        let upstream_health = UpstreamHealthConfig::from_env()?;

        let config = Self {
            transport_proxy_groups: env_string("MTC_TRANSPORT_PROXY_GROUPS", "[]"),
            listen: env_string("MTC_LISTEN", "0.0.0.0:8080"),
            database_url: env_string(
                "MTC_DATABASE_URL",
                "postgres://postgres:postgres@127.0.0.1:5432/memeloop_token_center",
            ),
            // 不再对连接数做上限夹取：容量应由部署规模决定，而不是代码常量。
            // 只保留下限 1，因为 0 会让 sqlx 连接池无法工作。
            database_max_connections: optional_positive_u32("MTC_DATABASE_MAX_CONNECTIONS")?
                .map_or(4, |n| n.get()),
            database_aux_pool_max_connections: optional_positive_u32(
                "MTC_DATABASE_AUX_POOL_MAX_CONNECTIONS",
            )?
            .map_or_else(default_database_aux_pool_max_connections, |n| n.get()),
            projection_batch_limit: optional_positive_u32("MTC_PROJECTION_BATCH_LIMIT")?,
            conversation_projection_concurrency: optional_positive_u32(
                "MTC_CONVERSATION_PROJECTION_CONCURRENCY",
            )?,
            terminal_stats_write_enabled: env_bool(
                "MTC_TERMINAL_PROJECTION_ENABLED",
                DEFAULT_TERMINAL_STATS_WRITE_ENABLED,
            ),
            deferred_request_events: DeferredRequestEvents::from_setting(&env_string(
                "MTC_DEFERRED_REQUEST_EVENTS",
                "off",
            ))?,
            proxy_memory_budget_bytes: env_u64(
                "MTC_PROXY_MEMORY_BUDGET_BYTES",
                DEFAULT_PROXY_MEMORY_BUDGET_BYTES,
            )?,
            gateway_body_read_concurrency: gateway_body_read_concurrency(env_u32(
                "MTC_GATEWAY_BODY_READ_CONCURRENCY",
                DEFAULT_GATEWAY_BODY_READ_CONCURRENCY,
            )?),
            responses_body_max_bytes: env_u32(
                "MTC_RESPONSES_BODY_MAX_BYTES",
                DEFAULT_RESPONSES_BODY_MAX_BYTES,
            )?,
            responses_request_spool_path: env_string(
                "MTC_RESPONSES_REQUEST_SPOOL_PATH",
                DEFAULT_RESPONSES_REQUEST_SPOOL_PATH,
            ),
            terminal_namespace: match env::var("MTC_TERMINAL_NAMESPACE") {
                Ok(value) => Some(value.try_into()?),
                Err(env::VarError::NotPresent) => None,
                Err(env::VarError::NotUnicode(_)) => {
                    return Err(ConfigError::InvalidTerminalNamespace);
                }
            },
            terminal_history_namespaces: match env::var("MTC_TERMINAL_HISTORY_NAMESPACES") {
                Ok(value) => value
                    .split(',')
                    .map(|s| s.to_owned().try_into())
                    .collect::<Result<_, ConfigError>>()?,
                Err(env::VarError::NotPresent) => Vec::new(),
                Err(env::VarError::NotUnicode(_)) => {
                    return Err(ConfigError::InvalidTerminalHistory);
                }
            },
            audio_body_max_bytes: env_u32(
                "MTC_AUDIO_BODY_MAX_BYTES",
                DEFAULT_AUDIO_BODY_MAX_BYTES,
            )?,
            responses_body_read_concurrency: responses_body_read_concurrency(env_u32(
                "MTC_RESPONSES_BODY_READ_CONCURRENCY",
                DEFAULT_RESPONSES_BODY_READ_CONCURRENCY,
            )?),
            upstream_health,
            oauth_refresh_at_percent: oauth_refresh_at_percent(env_u32(
                "MTC_OAUTH_REFRESH_AT_PERCENT",
                default_oauth_refresh_at_percent(),
            )?)?,
            quota_observation_interval_millis: env_u32(
                "MTC_QUOTA_OBSERVATION_INTERVAL_MILLIS",
                10_000,
            )?,
            quota_observation_batch_limit: env_u32("MTC_QUOTA_OBSERVATION_BATCH_LIMIT", 4)?,
            quota_observation_timeout_millis: env_u32(
                "MTC_QUOTA_OBSERVATION_TIMEOUT_MILLIS",
                10_000,
            )?,
            run_migrations_on_start: env_bool("MTC_RUN_MIGRATIONS_ON_START", true),
            key_pepper,
            service_token,
            memeloop_cloud_webhook_secret,
            archive_backend,
            raw_body_backup_enabled: match env::var("MTC_RAW_BODY_BACKUP_ENABLED") {
                Err(env::VarError::NotPresent) => {
                    crate::runtime_settings::RuntimeSettings::DEFAULT_RAW_BODY_BACKUP_ENABLED
                }
                Ok(value) if value.trim() == "0" => false,
                Ok(value) if value.trim() == "1" => true,
                _ => {
                    return Err(ConfigError::InvalidInteger(
                        "MTC_RAW_BODY_BACKUP_ENABLED",
                        "expected 0 or 1".into(),
                    ));
                }
            },
            archive_spool_compression_enabled: env_bool(
                "MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED",
                DEFAULT_ARCHIVE_SPOOL_COMPRESSION_ENABLED,
            ),
            archive_object_compression_enabled: env_bool(
                "MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED",
                false,
            ),
            archive_path: env::var("MTC_ARCHIVE_PATH").ok(),
            s3_bucket: env::var("MTC_S3_BUCKET").ok(),
            s3_endpoint: env::var("MTC_S3_ENDPOINT").ok(),
            s3_region: env_string("MTC_S3_REGION", "us-east-1"),
            s3_access_key: env::var("MTC_S3_ACCESS_KEY").ok(),
            s3_secret_key: env::var("MTC_S3_SECRET_KEY").ok(),
            s3_allow_http: env_bool("MTC_S3_ALLOW_HTTP", false),
            s3_timeouts: S3Timeouts::from_env()?,
            archive_object_s3: match env::var("MTC_ARCHIVE_OBJECT_S3_ENDPOINT").ok() {
                Some(endpoint) => Some(ArchiveObjectS3Config {
                    endpoint,
                    bucket: required("MTC_ARCHIVE_OBJECT_S3_BUCKET")?,
                    region: env_string("MTC_ARCHIVE_OBJECT_S3_REGION", "us-east-1"),
                    access_key: required("MTC_ARCHIVE_OBJECT_S3_ACCESS_KEY")?,
                    secret_key: required("MTC_ARCHIVE_OBJECT_S3_SECRET_KEY")?,
                    allow_http: env_bool("MTC_ARCHIVE_OBJECT_S3_ALLOW_HTTP", false),
                }),
                None => None,
            },
            archive_historical_object_s3: match env::var(
                "MTC_ARCHIVE_HISTORICAL_OBJECT_S3_ENDPOINT",
            )
            .ok()
            {
                Some(endpoint) => Some(ArchiveObjectS3Config {
                    endpoint,
                    bucket: required("MTC_ARCHIVE_HISTORICAL_OBJECT_S3_BUCKET")?,
                    region: env_string("MTC_ARCHIVE_HISTORICAL_OBJECT_S3_REGION", "us-east-1"),
                    access_key: required("MTC_ARCHIVE_HISTORICAL_OBJECT_S3_ACCESS_KEY")?,
                    secret_key: required("MTC_ARCHIVE_HISTORICAL_OBJECT_S3_SECRET_KEY")?,
                    allow_http: env_bool("MTC_ARCHIVE_HISTORICAL_OBJECT_S3_ALLOW_HTTP", false),
                }),
                None => None,
            },
            archive_staging_s3: match env::var("MTC_ARCHIVE_STAGING_S3_ENDPOINT").ok() {
                Some(endpoint) => Some(ArchiveObjectS3Config {
                    endpoint,
                    bucket: required("MTC_ARCHIVE_STAGING_S3_BUCKET")?,
                    region: env_string("MTC_ARCHIVE_STAGING_S3_REGION", "us-east-1"),
                    access_key: required("MTC_ARCHIVE_STAGING_S3_ACCESS_KEY")?,
                    secret_key: required("MTC_ARCHIVE_STAGING_S3_SECRET_KEY")?,
                    allow_http: env_bool("MTC_ARCHIVE_STAGING_S3_ALLOW_HTTP", false),
                }),
                None => None,
            },
            archive_response_write_rules: env::var("MTC_ARCHIVE_RESPONSE_WRITE_RULES").ok(),
            upstream_openai_url: env::var("MTC_UPSTREAM_OPENAI_URL").ok(),
            upstream_openai_key: env::var("MTC_UPSTREAM_OPENAI_KEY").ok(),
            upstream_anthropic_url: env::var("MTC_UPSTREAM_ANTHROPIC_URL").ok(),
            upstream_anthropic_key: env::var("MTC_UPSTREAM_ANTHROPIC_KEY").ok(),
            pricing_models_dev_url,
            pricing_litellm_url,
            pricing_openrouter_url,
            plugin_dir: env::var("MTC_PLUGIN_DIR").ok(),
            plugin_advice_origin: env::var("MTC_PLUGIN_ADVICE_ORIGIN").ok(),
            plugin_advice_tenant: env::var("MTC_PLUGIN_ADVICE_TENANT").ok(),
            plugin_advice_read_token: env::var("MTC_PLUGIN_ADVICE_READ_TOKEN").ok(),
            plugin_inventory_file: env::var("MTC_PLUGIN_INVENTORY_FILE").ok(),
            required_model_catalog_drivers: env::var("MTC_REQUIRED_MODEL_CATALOG_DRIVERS")
                .ok()
                .map(|value| {
                    value
                        .split(',')
                        .map(str::trim)
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            plugin_install_policy_file: env::var("MTC_PLUGIN_INSTALL_POLICY_FILE").ok(),
            allow_oauth_loopback,
            codex_test_loopback: false,
            runtime_profiling_enabled: env_bool("MTC_RUNTIME_PROFILING_ENABLED", false),
        };
        config.validate_proxy_memory_budget()?;
        config.terminal_scope()?;
        Ok(config)
    }

    pub(crate) fn validate_proxy_memory_budget(&self) -> Result<(), ConfigError> {
        if self.proxy_memory_budget_bytes < DEFAULT_PROXY_MEMORY_BUDGET_BYTES
            || !crate::gateway_body::memory::ProxyMemoryBudget::supports(
                self.proxy_memory_budget_bytes,
            )
            || self.proxy_memory_budget_bytes < u64::from(self.audio_body_max_bytes) * 3
        {
            return Err(ConfigError::InvalidProxyMemoryBudget);
        }
        let spool_path = std::path::Path::new(&self.responses_request_spool_path);
        let valid_spool_path = spool_path.is_absolute()
            && spool_path != std::path::Path::new("/")
            && spool_path.components().all(|component| {
                matches!(
                    component,
                    std::path::Component::Prefix(_)
                        | std::path::Component::RootDir
                        | std::path::Component::Normal(_)
                )
            });
        if !valid_spool_path {
            return Err(ConfigError::InvalidResponsesRequestSpool);
        }
        Ok(())
    }

    pub fn for_test(database_url: String) -> Self {
        Self {
            transport_proxy_groups: "[]".to_owned(),
            listen: "127.0.0.1:0".to_owned(),
            database_url,
            database_max_connections: 8,
            database_aux_pool_max_connections: 2,
            projection_batch_limit: None,
            conversation_projection_concurrency: None,
            terminal_stats_write_enabled: false,
            deferred_request_events: DeferredRequestEvents::Off,
            proxy_memory_budget_bytes: DEFAULT_PROXY_MEMORY_BUDGET_BYTES,
            gateway_body_read_concurrency: DEFAULT_GATEWAY_BODY_READ_CONCURRENCY,
            responses_body_max_bytes: DEFAULT_RESPONSES_BODY_MAX_BYTES,
            responses_request_spool_path: std::env::temp_dir()
                .join("memeloop-token-center-request-spool")
                .to_string_lossy()
                .into_owned(),
            terminal_namespace: None,
            terminal_history_namespaces: Vec::new(),
            audio_body_max_bytes: DEFAULT_AUDIO_BODY_MAX_BYTES,
            responses_body_read_concurrency: DEFAULT_RESPONSES_BODY_READ_CONCURRENCY,
            upstream_health: UpstreamHealthConfig::DEFAULT,
            oauth_refresh_at_percent: default_oauth_refresh_at_percent(),
            quota_observation_interval_millis: 10_000,
            quota_observation_batch_limit: 4,
            quota_observation_timeout_millis: 10_000,
            run_migrations_on_start: true,
            key_pepper: "test-pepper-must-have-at-least-32-bytes".to_owned(),
            service_token: "test-service-token".to_owned(),
            memeloop_cloud_webhook_secret: Some(
                "test-memeloop-cloud-webhook-secret-long-enough".to_owned(),
            ),
            archive_backend: ArchiveBackend::Memory,
            raw_body_backup_enabled:
                crate::runtime_settings::RuntimeSettings::DEFAULT_RAW_BODY_BACKUP_ENABLED,
            archive_spool_compression_enabled: DEFAULT_ARCHIVE_SPOOL_COMPRESSION_ENABLED,
            archive_object_compression_enabled: false,
            archive_path: None,
            s3_bucket: None,
            s3_endpoint: None,
            s3_region: "us-east-1".to_owned(),
            s3_access_key: None,
            s3_secret_key: None,
            s3_allow_http: true,
            s3_timeouts: S3Timeouts::default(),
            archive_object_s3: None,
            archive_staging_s3: None,
            archive_historical_object_s3: None,
            archive_response_write_rules: None,
            upstream_openai_url: None,
            upstream_openai_key: None,
            upstream_anthropic_url: None,
            upstream_anthropic_key: None,
            // Automatic account/catalog refresh must never send test traffic to
            // public price services. Pricing tests supply explicit mock URLs.
            pricing_models_dev_url: String::new(),
            pricing_litellm_url: String::new(),
            pricing_openrouter_url: String::new(),
            plugin_dir: None,
            plugin_advice_origin: None,
            plugin_advice_tenant: None,
            plugin_advice_read_token: None,
            plugin_inventory_file: None,
            required_model_catalog_drivers: Default::default(),
            plugin_install_policy_file: None,
            allow_oauth_loopback: true,
            codex_test_loopback: true,
            runtime_profiling_enabled: false,
        }
    }
}

fn production_archive_backend(value: &str) -> Result<ArchiveBackend, ConfigError> {
    match value {
        "s3" => Ok(ArchiveBackend::S3),
        "filesystem" => Ok(ArchiveBackend::Filesystem),
        // The in-memory object store has no capacity or retention bound. Keep
        // it reachable only through Config::for_test, never through a serving
        // process or one-shot importer environment.
        other => Err(ConfigError::InvalidArchiveBackend(other.to_owned())),
    }
}

fn pricing_source_url(
    name: &'static str,
    value: String,
    allow_test_loopback: bool,
) -> Result<String, ConfigError> {
    let url = url::Url::parse(&value).map_err(|_| ConfigError::InvalidPricingSourceUrl(name))?;
    let host = url
        .host_str()
        .ok_or(ConfigError::InvalidPricingSourceUrl(name))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host.to_ascii_lowercase().ends_with(".localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    let allowed_scheme =
        url.scheme() == "https" || (allow_test_loopback && loopback && url.scheme() == "http");
    if !allowed_scheme
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(ConfigError::InvalidPricingSourceUrl(name));
    }
    Ok(value)
}

fn validate_bootstrap_service_token(value: &str) -> Result<(), ConfigError> {
    if value.len() < 32 {
        return Err(ConfigError::ServiceTokenTooShort);
    }
    if value
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(ConfigError::InvalidServiceTokenCharacters);
    }
    Ok(())
}

fn required(name: &'static str) -> Result<String, ConfigError> {
    env::var(name).map_err(|_| ConfigError::Missing(name))
}

fn optional_secret(
    name: &'static str,
    minimum_bytes: usize,
) -> Result<Option<String>, ConfigError> {
    let Ok(value) = env::var(name) else {
        return Ok(None);
    };
    if value.len() < minimum_bytes {
        return Err(ConfigError::SecretTooShort(name, minimum_bytes));
    }
    if value
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(ConfigError::InvalidSecretCharacters(name));
    }
    Ok(Some(value))
}

fn env_string(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn env_bool(name: &str, default: bool) -> bool {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn optional_positive_u32(name: &'static str) -> Result<Option<std::num::NonZeroU32>, ConfigError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map(Some)
            .map_err(|_| ConfigError::InvalidPositiveInteger(name)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::InvalidPositiveInteger(name)),
    }
}

fn env_u32(name: &'static str, default: u32) -> Result<u32, ConfigError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| ConfigError::InvalidInteger(name, value)),
        Err(_) => Ok(default),
    }
}

fn env_u64(name: &'static str, default: u64) -> Result<u64, ConfigError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| ConfigError::InvalidInteger(name, value)),
        Err(_) => Ok(default),
    }
}

fn health_millis(name: &'static str, default: i64) -> Result<i64, ConfigError> {
    const MINIMUM: i64 = 100;
    const MAXIMUM: i64 = 86_400_000;
    let value = match env::var(name) {
        Ok(value) => value
            .parse::<i64>()
            .map_err(|_| ConfigError::InvalidInteger(name, value))?,
        Err(_) => default,
    };
    if !(MINIMUM..=MAXIMUM).contains(&value) {
        return Err(ConfigError::InvalidUpstreamHealthConfig(
            "all upstream health durations must be between 100 ms and 24 hours",
        ));
    }
    Ok(value)
}

fn gateway_body_read_concurrency(value: u32) -> u32 {
    value
}

fn default_responses_request_spool_path() -> String {
    DEFAULT_RESPONSES_REQUEST_SPOOL_PATH.to_owned()
}

const fn default_raw_body_backup_enabled() -> bool {
    crate::runtime_settings::RuntimeSettings::DEFAULT_RAW_BODY_BACKUP_ENABLED
}

const fn default_audio_body_max_bytes() -> u32 {
    DEFAULT_AUDIO_BODY_MAX_BYTES
}

fn responses_body_read_concurrency(value: u32) -> u32 {
    value
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("MTC_OAUTH_REFRESH_AT_PERCENT must be between 1 and 100")]
    InvalidOAuthRefreshPercent,
    #[error("MTC_DEFERRED_REQUEST_EVENTS must be off, terminal, or terminal_and_archive")]
    InvalidDeferredRequestEvents,
    #[error(
        "MTC_PROXY_MEMORY_BUDGET_BYTES must be at least 256 MiB, fit the process memory counter, and be at least three times MTC_AUDIO_BODY_MAX_BYTES; pod memory must cover this budget plus 256 MiB"
    )]
    InvalidProxyMemoryBudget,
    #[error(
        "MTC_RESPONSES_REQUEST_SPOOL_PATH must be an absolute non-root path without traversal components"
    )]
    InvalidResponsesRequestSpool,
    #[error(
        "MTC_TERMINAL_NAMESPACE must be a single component of 1–128 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
    )]
    InvalidTerminalNamespace,
    #[error(
        "MTC_TERMINAL_HISTORY_NAMESPACES requires a pinned MTC_TERMINAL_NAMESPACE and distinct historical names"
    )]
    InvalidTerminalHistory,
    #[error(
        "S3 timeouts must be bounded: connect/readiness 100..30000 ms, request 100..120000 ms, connect <= request"
    )]
    InvalidS3Timeouts,
    #[error("missing required environment variable {0}")]
    Missing(&'static str),
    #[error("MTC_KEY_PEPPER must contain at least 32 bytes")]
    WeakKeyPepper,
    #[error("MTC_SERVICE_TOKEN must contain at least 32 bytes")]
    ServiceTokenTooShort,
    #[error("MTC_SERVICE_TOKEN must not contain any whitespace or control characters")]
    InvalidServiceTokenCharacters,
    #[error("{0} must contain at least {1} bytes")]
    SecretTooShort(&'static str, usize),
    #[error("{0} must not contain whitespace or control characters")]
    InvalidSecretCharacters(&'static str),
    #[error("unsupported archive backend: {0}")]
    InvalidArchiveBackend(String),
    #[error("{0} must be an unsigned integer, received {1}")]
    InvalidInteger(&'static str, String),
    #[error("{0} must be a positive 32-bit integer")]
    InvalidPositiveInteger(&'static str),
    #[error("invalid upstream health configuration: {0}")]
    InvalidUpstreamHealthConfig(&'static str),
    #[error("{0} must be a credential-free public HTTPS URL")]
    InvalidPricingSourceUrl(&'static str),
}

fn default_database_aux_pool_max_connections() -> u32 {
    2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_namespace_preserves_both_legacy_paths_across_pool_changes() {
        let mut config = Config::for_test(
            "postgres://example.invalid/ledger?statement-cache-capacity=3".to_owned(),
        );
        let fingerprint = blake3::hash(config.database_url.as_bytes())
            .to_hex()
            .to_string();
        let root = std::path::Path::new(&config.responses_request_spool_path);
        let legacy = (
            root.join("early-terminals").join(&fingerprint),
            root.join("pending-terminals-v1").join(&fingerprint),
        );
        let mut document = serde_json::to_value(&config).unwrap();
        assert!(document.get("terminal_namespace").is_none());
        let loaded: Config = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(loaded.terminal_journal_paths(), legacy);

        config.database_url =
            "postgres://example.invalid/ledger?statement-cache-capacity=17".to_owned();
        assert_ne!(config.terminal_journal_paths(), legacy);
        document["database_url"] = config.database_url.into();
        document["terminal_namespace"] = fingerprint.into();
        let pinned: Config = serde_json::from_value(document).unwrap();
        assert_eq!(pinned.terminal_journal_paths(), legacy);
    }

    #[test]
    fn terminal_history_requires_a_pin_and_distinct_names() {
        let mut config = Config::for_test("sqlite::memory:".into());
        assert!(config.terminal_scope().unwrap().is_none());
        config.terminal_history_namespaces = vec!["older".to_owned().try_into().unwrap()];
        assert!(config.terminal_scope().is_err());
        config.terminal_namespace = Some("active".to_owned().try_into().unwrap());
        config
            .terminal_history_namespaces
            .push("old".to_owned().try_into().unwrap());
        assert_eq!(
            config.terminal_scope().unwrap().unwrap(),
            ["active", "older", "old"]
        );
        for invalid in ["active", "older"] {
            config.terminal_history_namespaces[1] = invalid.to_owned().try_into().unwrap();
            assert!(config.terminal_scope().is_err());
        }
    }

    #[test]
    fn terminal_namespace_rejects_unsafe_or_empty_components() {
        for value in [
            "",
            ".",
            "..",
            "/root",
            "../escape",
            "a/b",
            "a\\b",
            " a",
            "a\n",
            "a%2Fb",
        ] {
            assert!(TerminalNamespace::try_from(value.to_owned()).is_err());
            assert!(serde_json::from_value::<TerminalNamespace>(serde_json::json!(value)).is_err());
        }
        assert!(TerminalNamespace::try_from("a".repeat(129)).is_err());
        let name = "Ledger-1.v2_".repeat(10) + "12345678";
        let namespace = TerminalNamespace::try_from(name.clone()).unwrap();
        assert_eq!(serde_json::to_value(namespace).unwrap(), name);
    }

    #[test]
    fn retired_spool_budget_deserializes_and_is_removed_on_configuration_rewrite() {
        let mut document =
            serde_json::to_value(Config::for_test("sqlite::memory:".to_owned())).unwrap();
        document["responses_request_spool_bytes"] = serde_json::json!(1);
        let loaded: Config = serde_json::from_value(document).unwrap();
        assert!(loaded.validate_proxy_memory_budget().is_ok());
        let rewritten = serde_json::to_value(loaded).unwrap();
        assert!(rewritten.get("responses_request_spool_bytes").is_none());
    }

    #[test]
    fn terminal_stats_write_default_and_explicit_rollback_survive_configuration_loading() {
        let mut document =
            serde_json::to_value(Config::for_test("sqlite::memory:".to_owned())).unwrap();
        document
            .as_object_mut()
            .unwrap()
            .remove("terminal_projection_enabled");
        let defaulted: Config = serde_json::from_value(document.clone()).unwrap();
        assert!(defaulted.terminal_stats_write_enabled);
        assert_eq!(
            defaulted.deferred_request_events,
            DeferredRequestEvents::Off
        );
        for (value, expected) in [
            ("off", DeferredRequestEvents::Off),
            ("terminal", DeferredRequestEvents::Terminal),
            (
                "terminal_and_archive",
                DeferredRequestEvents::TerminalAndArchive,
            ),
        ] {
            assert_eq!(
                DeferredRequestEvents::from_setting(value).unwrap(),
                expected
            );
        }
        assert!(DeferredRequestEvents::from_setting("true").is_err());
        document["terminal_projection_enabled"] = serde_json::json!(false);
        document["deferred_request_events"] = serde_json::json!("terminal_and_archive");
        let rollback: Config = serde_json::from_value(document).unwrap();
        assert!(!rollback.terminal_stats_write_enabled);
        assert_eq!(
            rollback.deferred_request_events,
            DeferredRequestEvents::TerminalAndArchive
        );
    }

    #[test]
    fn test_price_sources_require_explicit_mock_urls() {
        let config = Config::for_test("sqlite::memory:".to_owned());
        for (_, url) in crate::pricing::model_price_sources(&config) {
            assert!(reqwest::Url::parse(url).is_err());
        }
    }

    #[test]
    fn proxy_memory_budget_reserves_progress_headroom_and_request_capture() {
        let mut config = Config::for_test("sqlite::memory:".to_owned());
        assert!(config.validate_proxy_memory_budget().is_ok());
        config.proxy_memory_budget_bytes = 192 * 1024 * 1024;
        assert!(config.validate_proxy_memory_budget().is_err());
        config.proxy_memory_budget_bytes = DEFAULT_PROXY_MEMORY_BUDGET_BYTES;
        config.responses_body_max_bytes = u32::MAX;
        assert!(config.validate_proxy_memory_budget().is_ok());
        config.proxy_memory_budget_bytes = 2 * 1024 * 1024 * 1024 + 1;
        assert!(config.validate_proxy_memory_budget().is_ok());
        config.proxy_memory_budget_bytes = 4 * 1024 * 1024 * 1024;
        assert!(config.validate_proxy_memory_budget().is_ok());
        config.proxy_memory_budget_bytes = u64::MAX;
        assert!(config.validate_proxy_memory_budget().is_err());
        config.proxy_memory_budget_bytes = DEFAULT_PROXY_MEMORY_BUDGET_BYTES;
        config.audio_body_max_bytes = (config.proxy_memory_budget_bytes / 3 + 1) as u32;
        assert!(config.validate_proxy_memory_budget().is_err());
    }

    #[test]
    fn s3_timeout_defaults_and_bounds_are_role_independent() {
        let defaults = S3Timeouts::default();
        assert_eq!(
            (
                defaults.connect_millis,
                defaults.request_millis,
                defaults.readiness_millis
            ),
            (5000, 30000, 5000)
        );
        assert!(defaults.validate().is_ok());
        for value in [0, 99, 30_001, u32::MAX] {
            assert!(
                S3Timeouts {
                    connect_millis: value,
                    ..defaults
                }
                .validate()
                .is_err()
            );
            assert!(
                S3Timeouts {
                    readiness_millis: value,
                    ..defaults
                }
                .validate()
                .is_err()
            );
        }
        for value in [0, 99, 120_001, u32::MAX] {
            assert!(
                S3Timeouts {
                    request_millis: value,
                    ..defaults
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            S3Timeouts {
                request_millis: 100,
                ..defaults
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn debug_output_never_contains_runtime_credentials_or_credential_bearing_urls() {
        let secrets = [
            "postgres-password-secret",
            "pepper-secret-material",
            "bootstrap-service-secret",
            "cloud-webhook-secret",
            "s3-access-secret",
            "s3-secret-secret",
            "openai-upstream-secret",
            "anthropic-upstream-secret",
            "url-query-secret",
        ];
        let mut config = Config::for_test(
            "postgres://operator:postgres-password-secret@db.internal/token-center".to_owned(),
        );
        config.key_pepper = "pepper-secret-material".to_owned();
        config.service_token = "bootstrap-service-secret".to_owned();
        config.memeloop_cloud_webhook_secret = Some("cloud-webhook-secret".to_owned());
        config.s3_access_key = Some("s3-access-secret".to_owned());
        config.s3_secret_key = Some("s3-secret-secret".to_owned());
        config.s3_endpoint = Some("https://s3.example.test?signature=url-query-secret".to_owned());
        config.upstream_openai_url =
            Some("https://api.example.test/v1?token=url-query-secret".to_owned());
        config.upstream_openai_key = Some("openai-upstream-secret".to_owned());
        config.upstream_anthropic_url =
            Some("https://anthropic.example.test?token=url-query-secret".to_owned());
        config.upstream_anthropic_key = Some("anthropic-upstream-secret".to_owned());

        let debug = format!("{config:?}");
        for secret in secrets {
            assert!(!debug.contains(secret), "debug output leaked {secret}");
        }
        assert!(debug.contains("database_max_connections"));
        assert!(debug.contains("[redacted]"));
    }

    #[test]
    fn bootstrap_service_token_requires_at_least_32_bytes() {
        for value in [String::new(), "a".repeat(31)] {
            assert!(matches!(
                validate_bootstrap_service_token(&value),
                Err(ConfigError::ServiceTokenTooShort)
            ));
        }
        assert!(validate_bootstrap_service_token(&"a".repeat(32)).is_ok());
        assert!(validate_bootstrap_service_token(&"é".repeat(16)).is_ok());
    }

    #[test]
    fn bootstrap_service_token_rejects_whitespace_and_control_characters_anywhere() {
        for value in [
            format!(" {}", "a".repeat(32)),
            format!("{} ", "a".repeat(32)),
            format!("{}\t{}", "a".repeat(16), "b".repeat(16)),
            format!("{}\u{2003}{}", "a".repeat(16), "b".repeat(16)),
            format!("{}\u{001b}{}", "a".repeat(16), "b".repeat(16)),
        ] {
            assert!(matches!(
                validate_bootstrap_service_token(&value),
                Err(ConfigError::InvalidServiceTokenCharacters)
            ));
        }
    }

    #[test]
    fn pricing_sources_require_credential_free_https_except_explicit_test_loopback() {
        assert!(
            pricing_source_url(
                "SOURCE",
                "https://models.example.test/catalog.json".to_owned(),
                false,
            )
            .is_ok()
        );
        for value in [
            "http://models.example.test/catalog.json",
            "https://user:secret@models.example.test/catalog.json",
            "https://models.example.test/catalog.json#fragment",
            "file:///tmp/catalog.json",
        ] {
            assert!(
                pricing_source_url("SOURCE", value.to_owned(), false).is_err(),
                "{value}"
            );
        }
        assert!(
            pricing_source_url("SOURCE", "http://127.0.0.1:1234/catalog".to_owned(), false)
                .is_err()
        );
        assert!(
            pricing_source_url("SOURCE", "http://127.0.0.1:1234/catalog".to_owned(), true).is_ok()
        );
        assert!(
            pricing_source_url("SOURCE", "http://10.0.0.1:1234/catalog".to_owned(), true,).is_err()
        );
    }

    #[test]
    fn production_configuration_rejects_the_unbounded_memory_archive() {
        assert_eq!(
            production_archive_backend("s3").unwrap(),
            ArchiveBackend::S3
        );
        assert_eq!(
            production_archive_backend("filesystem").unwrap(),
            ArchiveBackend::Filesystem
        );
        assert!(matches!(
            production_archive_backend("memory"),
            Err(ConfigError::InvalidArchiveBackend(value)) if value == "memory"
        ));
        assert_eq!(
            Config::for_test("sqlite::memory:".to_owned()).archive_backend,
            ArchiveBackend::Memory
        );
        assert!(
            !Config::for_test("sqlite::memory:".to_owned()).archive_spool_compression_enabled,
            "new spool writers must remain disabled until every old reader has exited"
        );
    }

    #[test]
    fn gateway_body_read_concurrency_defaults_and_preserves_explicit_values() {
        assert_eq!(DEFAULT_GATEWAY_BODY_READ_CONCURRENCY, 1_024);
        assert_eq!(gateway_body_read_concurrency(0), 0);
        assert_eq!(gateway_body_read_concurrency(1_024), 1_024);
        assert_eq!(
            gateway_body_read_concurrency(MAX_GATEWAY_BODY_READ_CONCURRENCY + 1),
            MAX_GATEWAY_BODY_READ_CONCURRENCY + 1
        );
        assert_eq!(
            Config::for_test("sqlite::memory:".to_owned()).gateway_body_read_concurrency,
            DEFAULT_GATEWAY_BODY_READ_CONCURRENCY
        );
    }

    #[test]
    fn responses_body_configuration_keeps_large_reads_bounded() {
        assert_eq!(DEFAULT_RESPONSES_BODY_READ_CONCURRENCY, 1_024);
        assert_eq!(responses_body_read_concurrency(1_024), 1_024);
        assert_eq!(DEFAULT_RESPONSES_BODY_MAX_BYTES, 64 * 1024 * 1024);
        assert_eq!(
            responses_body_read_concurrency(MAX_RESPONSES_BODY_READ_CONCURRENCY + 1),
            MAX_RESPONSES_BODY_READ_CONCURRENCY + 1
        );
        assert_eq!(DEFAULT_AUDIO_BODY_MAX_BYTES, 25 * 1024 * 1024);
        let mut config = Config::for_test("sqlite::memory:".to_owned());
        assert_eq!(
            config.responses_body_max_bytes,
            DEFAULT_RESPONSES_BODY_MAX_BYTES
        );
        assert_eq!(
            config.responses_body_read_concurrency,
            DEFAULT_RESPONSES_BODY_READ_CONCURRENCY
        );
        assert!(std::path::Path::new(&config.responses_request_spool_path).is_absolute());
        assert!(config.validate_proxy_memory_budget().is_ok());
        config.responses_request_spool_path = "relative/request-spool".to_owned();
        assert!(matches!(
            config.validate_proxy_memory_budget(),
            Err(ConfigError::InvalidResponsesRequestSpool)
        ));
        config.responses_request_spool_path = "/var/lib/../request-spool".to_owned();
        assert!(matches!(
            config.validate_proxy_memory_budget(),
            Err(ConfigError::InvalidResponsesRequestSpool)
        ));
        config.responses_request_spool_path = "/".to_owned();
        assert!(matches!(
            config.validate_proxy_memory_budget(),
            Err(ConfigError::InvalidResponsesRequestSpool)
        ));
    }

    #[test]
    fn upstream_health_configuration_requires_a_bounded_half_open_lease() {
        assert!(UpstreamHealthConfig::DEFAULT.validate().is_ok());
        let invalid = UpstreamHealthConfig {
            probe_heartbeat_millis: UpstreamHealthConfig::DEFAULT.probe_lease_millis,
            ..UpstreamHealthConfig::DEFAULT
        };
        assert!(matches!(
            invalid.validate(),
            Err(ConfigError::InvalidUpstreamHealthConfig(_))
        ));
        let invalid = UpstreamHealthConfig {
            shared_probe_attempts: MAX_UPSTREAM_SHARED_PROBE_ATTEMPTS + 1,
            ..UpstreamHealthConfig::DEFAULT
        };
        assert!(matches!(
            invalid.validate(),
            Err(ConfigError::InvalidUpstreamHealthConfig(_))
        ));
        assert_eq!(
            Config::for_test("sqlite::memory:".to_owned()).upstream_health,
            UpstreamHealthConfig::DEFAULT
        );
    }
}
