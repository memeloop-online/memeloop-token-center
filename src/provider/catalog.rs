use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    error::AppError,
    plugin::provider_forward::{
        ForwardBinding, ForwardMethod, ForwardRequest, ForwardRequestMetadata, ProviderForwardPlan,
    },
};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OAuthAdapterContribution {
    /// Versioned host/adapter contract. Keeping this explicit lets future
    /// device-code and callback flows coexist without guessing from URLs.
    pub api_version: String,
    pub flow_kind: OAuthFlowKind,
    pub login_url: String,
    pub poll_url: String,
    pub refresh_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polling: Option<crate::oauth::PollingRecipe>,
    /// How the authorization code returns. Absent means the standard
    /// query-parameter callback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_mode: Option<OAuthResponseMode>,
    /// Optional account-identity binding used for same-account reauthorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<OAuthIdentityContribution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_code: Option<AuthorizationCodeContribution>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OAuthTokenEncoding {
    #[default]
    Form,
    Json,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthorizationCodeContribution {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub legacy_credentials: Vec<LegacyOAuthCredential>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revocation_url: Option<String>,
    #[serde(default)]
    pub token_encoding: OAuthTokenEncoding,
    #[serde(default)]
    pub include_state: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_default: Option<OAuthPublicClient>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LegacyOAuthCredential {
    pub schema: String,
    pub oauth_driver: String,
    pub provider_driver: String,
    pub identity_pointer: String,
    pub original_client: OAuthPublicClient,
    pub original_refresh_url: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OAuthPublicClient {
    pub client_id: String,
    pub redirect_uri: String,
    pub scopes: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FixedProtocolHeaders {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anthropic_version: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anthropic_beta: Vec<String>,
}

impl FixedProtocolHeaders {
    pub(crate) fn is_empty(&self) -> bool {
        self.anthropic_version.is_none() && self.anthropic_beta.is_empty()
    }

    pub(crate) fn validate(&self) -> Result<(), AppError> {
        let valid = |value: &str| {
            !value.is_empty()
                && value.len() <= 128
                && value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.' || byte == b'_'
                })
        };
        if self
            .anthropic_version
            .as_deref()
            .is_some_and(|value| !valid(value))
            || self.anthropic_beta.len() > 16
            || self.anthropic_beta.iter().any(|value| !valid(value))
        {
            return Err(AppError::BadRequest(
                "invalid fixed protocol headers".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn apply(
        &self,
        mut request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, AppError> {
        self.validate()?;
        if let Some(version) = &self.anthropic_version {
            request = request.header("anthropic-version", version);
        }
        if !self.anthropic_beta.is_empty() {
            request = request.header("anthropic-beta", self.anthropic_beta.join(","));
        }
        Ok(request)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OAuthResponseMode {
    /// The provider page displays `code#state` for the operator to paste
    /// manually; no reachable redirect is involved.
    FragmentManual,
}

/// Declared account-identity read. The URL ships inside the signed provider
/// contribution and is reviewed at install time, the same trust class as the
/// token/refresh URLs that also receive credentials; it is never accepted
/// from runtime request payloads.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OAuthIdentityContribution {
    /// HTTPS endpoint read with the fresh access token to bind the account id.
    pub url: String,
    /// RFC 6901 JSON pointer to the stable account id string.
    pub id_pointer: String,
    #[serde(default, skip_serializing_if = "FixedProtocolHeaders::is_empty")]
    pub headers: FixedProtocolHeaders,
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedManagedOAuthAdapter {
    backend: ManagedOAuthAdapterBackend,
}

/// The administrator-reviewed implementation selected by the server catalog.
/// Builtins never synthesize an HTTP contribution or accept a client URL.
#[derive(Clone, Debug)]
pub(crate) enum ManagedOAuthAdapterBackend {
    Kimi,
    SignedForm(ApprovedRefreshRecipe),
}

#[derive(Clone, Debug)]
pub(crate) struct ApprovedRefreshRecipe {
    pub(crate) recipe: crate::oauth::refresh_recipe::ManagedOAuthRefreshRecipe,
    pub(crate) static_headers: Option<Arc<reqwest::header::HeaderMap>>,
}

impl ResolvedManagedOAuthAdapter {
    pub(crate) fn backend(&self) -> &ManagedOAuthAdapterBackend {
        &self.backend
    }

    pub(crate) fn refresh_url(&self) -> &str {
        match &self.backend {
            ManagedOAuthAdapterBackend::Kimi => crate::oauth::managed::kimi::TOKEN_ENDPOINT,
            ManagedOAuthAdapterBackend::SignedForm(approved) => &approved.recipe.token_endpoint,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OAuthFlowKind {
    /// Host-owned standard authorization code flow with S256 PKCE.
    AuthorizationCodePkce,
    /// Server-mediated polling with an explicit wire contract.
    #[serde(alias = "cursor_pkce")]
    PollingPkce,
    /// OpenAI's server-owned Codex device authorization flow.
    OpenaiDevice,
    /// GitHub device authorization followed by a Copilot token exchange.
    GithubDeviceCopilot,
    /// Native Kimi Code RFC 8628 device authorization.
    KimiDevice,
}

/// Explicit opt-in to the executable provider ABI. Component providers are
/// buffered-only in this contract; streaming requests fail closed rather than
/// silently falling back to the built-in HTTP JSON driver.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ComponentAdapterContribution {
    pub api_version: String,
    pub max_response_bytes: usize,
}

/// Versioned generation transport guarantees declared by a provider type.
/// Unknown and omitted guarantees always fail closed.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationAdapterContribution {
    pub api_version: String,
    #[serde(default)]
    pub provable_submit_idempotency: bool,
    #[serde(default)]
    pub provider_asset_reads_repeatable: bool,
}

/// Fixed reasoning metadata accepted by the Codex model-directory contract.
/// Codex 0.154 requires a non-empty description for every advertised effort.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CodexReasoningLevel {
    pub effort: String,
    pub description: String,
}

/// Versioned, non-secret model-directory capabilities contributed by a
/// provider. A capability is never inferred from a model name or URL.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CodexModelCapabilities {
    pub version: String,
    /// A bounded strategy identifier. Providers select a gateway-owned
    /// instruction template; they never inject arbitrary prompt text.
    #[serde(default = "default_codex_agent_instructions_template")]
    pub agent_instructions_template: String,
    /// Codex's model-directory value for the shell tool.  Keep this an
    /// explicit provider declaration rather than inferring it from a model
    /// slug or upstream URL.
    pub shell_type: String,
    #[serde(default)]
    pub apply_patch_tool_type: Option<String>,
    #[serde(default)]
    pub fallback_context_window: Option<u64>,
    #[serde(default)]
    pub input_modalities: Vec<String>,
    #[serde(default)]
    pub supports_image_detail_original: bool,
    #[serde(default)]
    pub include_skills_usage_instructions: bool,
    #[serde(default)]
    pub include_plugin_usage_instructions: bool,
    #[serde(default)]
    pub include_apps_usage_instructions: bool,
    #[serde(default)]
    pub supported_reasoning_levels: Vec<CodexReasoningLevel>,
    #[serde(default)]
    pub default_reasoning_level: Option<String>,
}

pub(crate) const CODEX_MODEL_CAPABILITIES_VERSION: &str = "codex-model-capabilities-v1";
pub(crate) const CODEX_AGENT_INSTRUCTIONS_TEMPLATE_V1: &str = "codex-generic-agent-v1";
// Codex 0.154 bundled slugs. The reserved gpt-/codex- namespaces below also
// protect future bundled additions until this fixture is refreshed.
const BUNDLED_CODEX_MODEL_SLUGS: &[&str] = &[
    "codex-auto-review",
    "gpt-6-astra",
    "gpt-daybreak-blue-latest",
    "gpt-daybreak-red-latest",
    "gpt-5.2",
    "gpt-5.4",
    "gpt-5.4-mini",
    "gpt-5.5",
    "gpt-5.6-luna",
    "gpt-5.6-sol",
    "gpt-5.6-terra",
];

pub(crate) fn is_bundled_codex_model_slug(model: &str) -> bool {
    BUNDLED_CODEX_MODEL_SLUGS.contains(&model)
        || model.starts_with("gpt-")
        || model.starts_with("codex-")
}

fn default_codex_agent_instructions_template() -> String {
    CODEX_AGENT_INSTRUCTIONS_TEMPLATE_V1.to_owned()
}

/// Explicit request-shape compatibility declarations owned by the provider
/// catalog.  A capability is never inferred from a model name or URL: a
/// third-party upstream must opt in before the gateway rewrites Codex
/// collaboration payloads for it.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ResponsesViaChatDialect {
    #[serde(rename = "openai_chat_v1")]
    OpenAiChatV1,
    #[serde(rename = "kimi_v1")]
    KimiV1,
}

/// Upstream account config key that opts a Responses-via-Chat upstream into
/// compaction translation. Declared in the managed provider's config_schema
/// (so the operator form renders it with an explanatory description) and read
/// by the routing bridge when converting Responses requests.
pub const RESPONSES_VIA_CHAT_COMPACTION_CONFIG: &str = "responses_via_chat_compaction";
pub const HTTP_JSON_PROVIDER_DRIVER: &str = "http-json";
pub const NEW_API_PROVIDER_DRIVER: &str = "new-api";
pub const ONE_API_PROVIDER_ALIAS: &str = "one-api";

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RequestCompatibility {
    #[serde(default, skip_serializing_if = "FixedProtocolHeaders::is_empty")]
    pub anthropic_messages_headers: FixedProtocolHeaders,
    #[serde(default)]
    pub third_party: bool,
    /// The provider translates OpenAI Responses requests through the host's
    /// Chat transport. This is an explicit hook for future DeepSeek/GLM-style
    /// adapters; it is not inferred from a URL or model name.
    #[serde(default)]
    pub responses_via_chat_v1: bool,
    /// Closed, versioned dialect implemented by the Responses-via-Chat bridge.
    /// This is required whenever `responses_via_chat_v1` is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub responses_via_chat_dialect: Option<ResponsesViaChatDialect>,
    /// Select the declared Responses transport from the account's closed
    /// `responses_transport` configuration instead of fixing it for every
    /// account of this Provider type.
    #[serde(default)]
    pub responses_transport_configurable: bool,
    /// The provider accepts OpenAI Responses traffic through the host's
    /// versioned Anthropic Messages adapter.  This capability is explicit so
    /// an Anthropic-looking URL or model name can never enable translation.
    #[serde(default)]
    pub responses_via_anthropic_messages_v1: bool,
    #[serde(default)]
    pub codex_multi_agent_v2: bool,
}

impl RequestCompatibility {
    pub(crate) fn is_default(&self) -> bool {
        self.anthropic_messages_headers.is_empty()
            && !self.third_party
            && !self.responses_via_chat_v1
            && self.responses_via_chat_dialect.is_none()
            && !self.responses_transport_configurable
            && !self.responses_via_anthropic_messages_v1
            && !self.codex_multi_agent_v2
    }

    pub fn supports_codex_multi_agent_v2(&self) -> bool {
        // Native Codex and http-json already speak `/v1/responses` and do not
        // use this flag unless a declared translation adapter is selected.
        self.third_party
            && self.codex_multi_agent_v2
            && ((self.responses_via_chat_v1 && self.responses_via_chat_dialect.is_some())
                || self.responses_via_anthropic_messages_v1)
    }

    pub(crate) fn allows_codex_multi_agent_v2(&self, config: &Value) -> bool {
        self.supports_codex_multi_agent_v2()
            && (!self.responses_transport_configurable
                || matches!(
                    Self::responses_transport(config),
                    "native_responses" | "chat_completions"
                ))
    }

    fn responses_transport(config: &Value) -> &str {
        config
            .get("responses_transport")
            .and_then(Value::as_str)
            .unwrap_or("native_responses")
    }

    fn supports_responses_via_chat_v1(&self) -> bool {
        self.third_party && self.responses_via_chat_v1 && self.responses_via_chat_dialect.is_some()
    }

    pub(crate) fn responses_via_chat_dialect(
        &self,
        config: &Value,
    ) -> Option<ResponsesViaChatDialect> {
        self.responses_via_chat_dialect.filter(|_| {
            self.supports_responses_via_chat_v1()
                && (!self.responses_transport_configurable
                    || Self::responses_transport(config) == "chat_completions")
        })
    }

    pub(crate) fn supports_responses_via_anthropic_messages_v1(&self) -> bool {
        self.third_party && self.responses_via_anthropic_messages_v1
    }
}

const DRIVER_ALIASES: &[(&str, &str)] = &[
    ("cbcnx", HTTP_JSON_PROVIDER_DRIVER),
    ("openai-compatible", HTTP_JSON_PROVIDER_DRIVER),
    (ONE_API_PROVIDER_ALIAS, NEW_API_PROVIDER_DRIVER),
];

/// Normalize public connector aliases before provider lookup, persistence, or
/// protocol selection. `new-api` remains its own reviewed transport contract.
pub fn canonicalize_provider_driver(driver: &str) -> &str {
    DRIVER_ALIASES
        .iter()
        .find_map(|&(alias, target)| (alias == driver).then_some(target))
        .unwrap_or(driver)
}

pub fn is_openai_compatible_http_driver(driver: &str) -> bool {
    canonicalize_provider_driver(driver) == HTTP_JSON_PROVIDER_DRIVER
}

pub fn is_new_api_driver(driver: &str) -> bool {
    canonicalize_provider_driver(driver) == NEW_API_PROVIDER_DRIVER
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderType {
    pub id: String,
    pub display_name: String,
    pub protocols: Vec<String>,
    pub modalities: Vec<String>,
    pub config_schema: Value,
    pub credential_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_adapter: Option<OAuthAdapterContribution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component_adapter: Option<ComponentAdapterContribution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_adapter: Option<GenerationAdapterContribution>,
    #[serde(default, skip_serializing_if = "RequestCompatibility::is_default")]
    pub request_compatibility: RequestCompatibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_model_capabilities: Option<CodexModelCapabilities>,
    #[serde(default)]
    pub source: String,
}

#[derive(Clone)]
pub struct ProviderCatalog {
    pub(super) types: Arc<Vec<ProviderType>>,
    pub(super) builtin_managed_oauth: Arc<Vec<BuiltinManagedOAuthRegistration>>,
    signed_refresh: Arc<std::collections::BTreeMap<(String, String), SignedRefreshRecipe>>,
    signed_adoptions: Arc<std::collections::BTreeSet<String>>,
    signed_client_headers: Arc<std::collections::BTreeMap<String, crate::plugin::ClientHeaders>>,
    signed_forward: Arc<std::collections::BTreeMap<String, SignedForwardPlan>>,
    responses_policy: Option<Arc<ResponsesPolicy>>,
    signed_catalogs: Arc<std::collections::BTreeMap<String, SignedCatalog>>,
    catalog_refresh_drivers: Arc<std::collections::BTreeSet<String>>,
}

struct ResponsesPolicy {
    summary_instruction: String,
    models: std::collections::HashMap<String, ResponsesAdaptations>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ResponsesAdaptations {
    pub(crate) developer_as_system: bool,
    pub(crate) omit_unreferenced_tool_search: bool,
}

#[derive(Clone)]
struct SignedCatalog {
    package_digest: String,
    connect: Option<crate::plugin::upstream_read::ConnectRead>,
    drivers: Vec<String>,
}

#[derive(Clone)]
struct SignedForwardPlan {
    provider_id: String,
    package_digest: String,
    plan: ProviderForwardPlan,
}

#[derive(Clone)]
struct SignedRefreshRecipe {
    package_digest: String,
    approved: ApprovedRefreshRecipe,
}

#[derive(Clone)]
pub(super) struct BuiltinManagedOAuthRegistration {
    provider_driver: &'static str,
    backend: ManagedOAuthAdapterBackend,
}

impl ProviderCatalog {
    pub(crate) fn quota_window_bindings(&self) -> Vec<(String, String, String)> {
        self.signed_forward
            .iter()
            .filter(|(_, entry)| entry.plan.quota_windows.is_some())
            .map(|(package, entry)| {
                (
                    entry.provider_id.clone(),
                    package.clone(),
                    entry.package_digest.clone(),
                )
            })
            .collect()
    }

    pub fn builtins() -> Self {
        let config_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "required": ["base_url"],
            "properties": {
                "base_url": {"type": "string", "format": "uri", "title": "Base URL"},
                "probe_model": {
                    "title": "Probe model",
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 200,
                    "description": "Exact upstream model for the short health probe. Leave unset to use the cheapest catalog model, then the lowest numeric version, then the first listed model. The probe is billed to the filter-assistant credential and does not use that assistant's model."
                },
                "network_scope": {
                    "title": "Network scope",
                    "type": "string",
                    "enum": ["public", "private"],
                    "default": "public",
                    "description": "Private destinations require a global operator credential."
                },
                "timeout_seconds": {"type": "integer", "minimum": 1, "description": "Legacy compatibility value. Inference waits for completion or caller cancellation; this value does not limit the request or response duration."},
                "reservation_token_bounds": {
                    "type": "object",
                    "propertyNames": {"minLength": 1, "maxLength": 500},
                    "additionalProperties": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 1000000000
                    },
                    "description": "Trusted token reservation bounds keyed by exact upstream model for pass-through Responses requests without max_output_tokens. These reserve credit before dispatch and do not alter the forwarded request or advertise provider output limits. Unconfigured accounts retain the legacy 4096 reservation."
                },
                "input_token_overhead_ceiling": {
                    "title": "Input token overhead ceiling",
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 1000000,
                    "default": 0,
                    "description": "Trusted reservation allowance for input tokens added by a compatible upstream outside the forwarded request body."
                },
                "stream_usage_contract": {
                    "title": "Streaming usage contract",
                    "type": "string",
                    "enum": ["none", "openai-chat-usage-only"],
                    "default": "none",
                    "description": "Require the OpenAI Chat include_usage terminal chunk for this compatible upstream."
                },
                "responses_transport": {
                    "title": "Responses transport",
                    "type": "string",
                    "enum": ["native_responses", "chat_completions"],
                    "default": "native_responses",
                    "description": "Send Responses requests to the upstream Responses API, or translate them through the upstream Chat Completions API."
                },
                "image_api_mode": {
                    "title": "Image generation API",
                    "type": "string",
                    "enum": ["images", "responses-tool"],
                    "default": "images",
                    "description": "Use responses-tool when a Codex-compatible upstream exposes image_generation through /v1/responses."
                },
                "provider_asset_reads_repeatable": {
                    "type": "boolean",
                    "default": false,
                    "description": "Whether generated-asset GET URLs remain usable after a bounded validation GET. Set false for one-use URLs."
                },
                "image_main_model": {
                    "title": "Image generation model",
                    "type": "string",
                    "minLength": 1,
                    "description": "Responses model used to invoke image_generation when image_api_mode is responses-tool."
                },
                "video_api": {
                    "title": "Video generation API",
                    "type": "string",
                    "enum": ["siliconflow-v1", "wasu-wan-v1", "tkmarket-seedance-v1"],
                    "description": "Explicit asynchronous video contract: SiliconFlow submit/status or Wasu Wan video-synthesis/tasks. Wasu Wan supports only the verified wan3.0-video reference-image profile. tkmarket Seedance supports the exact seedance-2.0-idle-ts and seedance-2.5-idle-ts text-only 720p/5s profile."
                },
                "video_models": {
                    "title": "Video generation models",
                    "type": "array",
                    "maxItems": 100,
                    "uniqueItems": true,
                    "items": {"type": "string", "minLength": 1, "maxLength": 500},
                    "description": "Exact upstream model IDs that use the configured video API; at least one is required when a video API is enabled. Other routes on this account retain their normal text/image capabilities."
                },
                "result_origins": {
                    "title": "Generated asset origins",
                    "type": "array",
                    "uniqueItems": true,
                    "items": {"type": "string", "format": "uri"},
                    "description": "Exact origins allowed for generated asset archival."
                },
                "oauth": {
                    "type": "object",
                    "readOnly": true,
                    "additionalProperties": false,
                    "required": ["driver", "refresh_url"],
                    "properties": {
                        "driver": {"type": "string"},
                        "refresh_url": {"type": "string", "format": "uri"}
                    }
                }
            }
        });
        let credential_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "oneOf": [
                {
                    "title": "No authentication",
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["type"],
                    "properties": {
                        "type": {"const": "none", "title": "Credential type"}
                    }
                },
                {
                    "title": "API key",
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["type", "value"],
                    "properties": {
                        "type": {"const": "api_key", "title": "Credential type"},
                        "value": {"type": "string", "minLength": 1, "writeOnly": true, "title": "Credential value"},
                        "header": {"type": "string", "default": "authorization"},
                        "prefix": {"type": "string", "default": "Bearer "}
                    }
                },
                {
                    "title": "API key through an account proxy",
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["type", "value", "proxy_url", "proxy_network_scope"],
                    "properties": {
                        "type": {"const": "api_key_proxy", "title": "Credential type"},
                        "value": {"type": "string", "minLength": 1, "writeOnly": true, "title": "Credential value"},
                        "header": {"type": "string", "default": "authorization"},
                        "prefix": {"type": "string", "default": "Bearer "},
                        "proxy_url": {"type": "string", "pattern": "^socks5h?://", "minLength": 1, "maxLength": 2048, "writeOnly": true, "title": "Proxy URL"},
                        "proxy_network_scope": {"type": "string", "const": "private"}
                    }
                },
                {
                    "title": "OAuth",
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["type", "access_token"],
                    "properties": {
                        "type": {"const": "oauth"},
                        "access_token": {"type": "string", "minLength": 1, "writeOnly": true},
                        "refresh_token": {"type": "string", "writeOnly": true},
                        "expires_at": {"type": "integer", "description": "Unix milliseconds"},
                        "header": {"type": "string", "default": "authorization"},
                        "prefix": {"type": "string", "default": "Bearer "},
                        "proxy_url": {"type": "string", "pattern": "^socks5h?://", "minLength": 1, "maxLength": 2048, "writeOnly": true},
                        "proxy_network_scope": {"type": "string", "const": "private"},
                        "adapter_state": {
                            "description": "Opaque encrypted state for a server-owned OAuth driver.",
                            "writeOnly": true
                        }
                    }
                }
            ]
        });
        let mut http_json_config_schema = config_schema.clone();
        http_json_config_schema["properties"]["responses_compact_v2_bridge"] = json!({
            "title": "Responses compact v2 bridge",
            "type": "boolean",
            "default": false,
            "description": "Only enable when this account supports POST /v1/responses/compact. Converts Responses compaction_trigger into that endpoint and wraps the result as Responses SSE when requested."
        });
        let mut types = vec![ProviderType {
            id: HTTP_JSON_PROVIDER_DRIVER.to_owned(),
            display_name: "OpenAI Compatible".to_owned(),
            protocols: vec![
                "openai".to_owned(),
                "anthropic".to_owned(),
                "openai-audio".to_owned(),
                "generation".to_owned(),
            ],
            modalities: vec![
                "text".to_owned(),
                "embedding".to_owned(),
                "audio".to_owned(),
                "image".to_owned(),
                "video".to_owned(),
            ],
            config_schema: http_json_config_schema,
            credential_schema: credential_schema.clone(),
            oauth_adapter: None,
            component_adapter: None,
            generation_adapter: Some(GenerationAdapterContribution {
                api_version: "generation-adapter-v1".to_owned(),
                provable_submit_idempotency: false,
                provider_asset_reads_repeatable: false,
            }),
            request_compatibility: RequestCompatibility {
                anthropic_messages_headers: Default::default(),
                third_party: true,
                responses_via_chat_v1: true,
                responses_via_chat_dialect: Some(ResponsesViaChatDialect::OpenAiChatV1),
                responses_transport_configurable: true,
                responses_via_anthropic_messages_v1: false,
                codex_multi_agent_v2: true,
            },
            codex_model_capabilities: None,
            source: "builtin".to_owned(),
        }];
        types.push(ProviderType {
            id: NEW_API_PROVIDER_DRIVER.to_owned(),
            display_name: "New API".to_owned(),
            protocols: vec!["openai".to_owned(), "anthropic".to_owned()],
            modalities: vec!["text".to_owned()],
            config_schema: config_schema.clone(),
            credential_schema: credential_schema.clone(),
            oauth_adapter: None,
            component_adapter: None,
            generation_adapter: None,
            request_compatibility: Default::default(),
            codex_model_capabilities: None,
            source: "builtin".to_owned(),
        });
        types.push(ProviderType {
            id: "volcengine-seedance".to_owned(),
            display_name: "Volcengine Seedance".to_owned(),
            protocols: vec!["generation".to_owned()],
            modalities: vec!["video".to_owned()],
            config_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "required": ["base_url"],
                "properties": {
                    "base_url": {"type": "string", "format": "uri", "default": "https://ark.cn-beijing.volces.com"},
                    "network_scope": {
                        "title": "Network scope",
                        "type": "string",
                        "enum": ["public", "private"],
                        "default": "public",
                        "description": "Private Seedance destinations require a global operator credential."
                    },
                    "result_origins": {
                        "type": "array",
                        "uniqueItems": true,
                        "items": {"type": "string", "format": "uri"},
                        "description": "Exact origins allowed for generated asset archival."
                    }
                }
            }),
            credential_schema: credential_schema.clone(),
            oauth_adapter: None,
            component_adapter: None,
            generation_adapter: Some(GenerationAdapterContribution {
                api_version: "generation-adapter-v1".to_owned(),
                provable_submit_idempotency: false,
                provider_asset_reads_repeatable: true,
            }),
            request_compatibility: Default::default(),
            codex_model_capabilities: None,
            source: "builtin".to_owned(),
        });
        types.push(ProviderType {
            id: "comfyui".to_owned(),
            display_name: "ComfyUI".to_owned(),
            protocols: vec!["generation".to_owned()],
            modalities: vec!["image".to_owned(), "video".to_owned()],
            config_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "required": ["base_url", "workflow_id", "workflow_template"],
                "properties": {
                    "base_url": {"type": "string", "format": "uri"},
                    "network_scope": {
                        "title": "Network scope",
                        "type": "string",
                        "enum": ["public", "private"],
                        "default": "private",
                        "description": "Private ComfyUI destinations require a global operator credential."
                    },
                    "api_prefix": {"type": "string", "enum": ["", "/api"], "default": ""},
                    "workflow_id": {"type": "string", "minLength": 1},
                    "workflow_template": {
                        "type": "object",
                        "description": "Versioned administrator-owned graph. Use {\"$mtc_param\":\"name\"} placeholders for downstream scalar parameters."
                    },
                    "parameter_schema": {
                        "type": "object",
                        "description": "Optional closed scalar JSON Schema. properties and required must exactly match workflow placeholders; unsafe keywords such as $ref are rejected."
                    }
                }
            }),
            credential_schema,
            oauth_adapter: None,
            component_adapter: None,
            generation_adapter: Some(GenerationAdapterContribution {
                api_version: "generation-adapter-v1".to_owned(),
                provable_submit_idempotency: false,
                provider_asset_reads_repeatable: true,
            }),
            request_compatibility: Default::default(),
            codex_model_capabilities: None,
            source: "builtin".to_owned(),
        });
        types.push(builtin_managed_oauth_provider(
            crate::oauth::codex_device::PROVIDER_DRIVER,
            "OpenAI Codex",
            crate::oauth::codex_device::BASE_URL,
            true,
        ));
        let codex = types
            .last_mut()
            .expect("OpenAI Codex provider was just inserted");
        codex.protocols.push("generation".to_owned());
        codex.modalities.push("image".to_owned());
        codex.generation_adapter = Some(GenerationAdapterContribution {
            api_version: "generation-adapter-v1".to_owned(),
            provable_submit_idempotency: false,
            provider_asset_reads_repeatable: false,
        });
        let forwarding_binding = json!({
            "type": ["object", "null"],
            "title": "Signed forwarding package",
            "additionalProperties": false,
            "required": ["package_id", "package_digest"],
            "properties": {
                "package_id": {"type": "string", "pattern": "^[a-z0-9-]{1,64}$"},
                "package_digest": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"}
            }
        });
        codex.config_schema["properties"][crate::plugin::provider_forward::CONFIG_KEY] =
            forwarding_binding.clone();
        codex.config_schema["properties"]["image_main_model"] = json!({
            "title": "Image generation main model",
            "type": "string",
            "minLength": 1,
            "maxLength": 200,
            "description": "Codex Responses model that invokes the image_generation tool. The verified image tool model is gpt-image-2; the public model name remains configurable on the generation route."
        });
        codex.config_schema["properties"]["transport_policy"] = json!({
            "type": "object",
            "additionalProperties": false,
            "default": {},
            "description": "Runtime-adjustable transport policy for this account and its encrypted SOCKS5H binding. Changes apply to newly prepared requests without a service release.",
            "properties": {
                "version": {
                    "type": "integer",
                    "enum": [1],
                    "default": 1
                },
                "http_protocol": {
                    "type": "string",
                    "enum": ["provider_default", "http1_only"],
                    "default": "provider_default",
                    "title": "Upstream HTTP protocol",
                    "description": "Provider default preserves native TLS protocol negotiation. HTTP/1.1 only is an explicit account override for controlled compatibility checks; it does not enable automatic fallback. Changes affect new account clients, including model and quota reads; existing requests retain their client."
                },
                "connect_timeout_millis": {
                    "type": ["integer", "null"], "minimum": 100, "maximum": 600000, "default": null,
                    "description": "Optional connection-establishment timeout. Unset by default; no application connection deadline is imposed. An explicit value covers connection establishment, including TLS and the configured proxy, without limiting response duration."
                },
                "read_timeout_millis": {
                    "type": ["integer", "null"], "minimum": 1000, "maximum": 1260000, "default": null,
                    "description": "Stored with the account; optional. When unset (the default) a quiet upstream is never aborted. When set, the value is a read-inactivity window that restarts on every byte. A Codex forward does not apply it as an absolute deadline."
                },
                "request_timeout_millis": {
                    "type": "integer", "minimum": 1000, "maximum": 1260000, "default": 1260000,
                    "description": "HTTP/2 keepalive PING acknowledgement timeout, and explicit total budget for model catalog and quota reads. This does not impose an absolute deadline on inference or compaction. Quiet upstream responses continue while the connection remains healthy."
                },
                "memory_admission_wait_millis": {
                    "type": "integer", "minimum": 100, "maximum": 300000, "default": 30000,
                    "title": "Memory queue timeout (ms)",
                    "description": "Maximum wait for gateway memory capacity within the request deadline."
                },
                "dispatch_max_in_flight": {
                    "type": "integer", "minimum": 0, "maximum": 64, "default": 0,
                    "description": "Optional concurrent-request limit per Codex account and proxy endpoint. Zero (default) disables this dispatch limit and its queue. Positive values include active response streams; lowering a configured limit drains existing requests."
                },
                "dispatch_max_queued": {
                    "type": "integer", "minimum": 0, "maximum": 1024, "default": 32,
                    "description": "Maximum FIFO waiters before durable request admission. Zero rejects immediately when busy."
                },
                "dispatch_queue_timeout_millis": {
                    "type": "integer", "minimum": 1, "maximum": 300000, "default": 30000,
                    "description": "Maximum dispatch queue wait before returning 503 with Retry-After, without request or billing admission."
                },
                "max_sse_event_bytes": {
                    "type": "integer", "minimum": 262144, "maximum": 16777216, "default": 8388608,
                    "title": "Maximum SSE event bytes",
                    "description": "Maximum bytes retained for one upstream SSE event. Responses terminal events may contain the complete response object."
                },
                "max_sse_framed_bytes": {
                    "type": "integer", "minimum": 262144, "maximum": 16842752, "default": 8454144,
                    "title": "Maximum framed bytes per network chunk",
                    "description": "Maximum completed SSE bytes buffered from one upstream network chunk. Must be at least max_sse_event_bytes."
                },
                "max_sse_terminal_hold_bytes": {
                    "type": "integer", "minimum": 262144, "maximum": 16842752, "default": 8454144,
                    "title": "Maximum terminal hold bytes",
                    "description": "Maximum validated Responses terminal bytes held until EOF. Must be between max_sse_event_bytes and max_sse_framed_bytes."
                },
                "candidate_attempts": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 8,
                    "default": 3
                },
                "connect_attempts": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 4,
                    "default": 2
                },
                "connect_retry_delay_millis": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 2000,
                    "default": 150
                },
                "shared_probe_attempts": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 4,
                    "default": 1
                },
                "chat_controls": {
                    "type": "string",
                    "enum": ["provider_default", "strict"],
                    "default": "provider_default",
                    "title": "Chat controls",
                    "description": "Provider default validates and removes unsupported Chat sampling and output-limit controls; the upstream applies its own defaults and does not promise the requested sampling settings or token cap. Explicit strict accepts neutral sampling values only and rejects output-limit hints. Quota reservations still use the trusted model ceiling."
                },
                "responses_output_limits": {
                    "type": "string",
                    "enum": ["provider_default", "strict"],
                    "default": "provider_default",
                    "title": "Responses output limits",
                    "description": "Provider default validates and removes the client's output-limit hint; the upstream applies its own defaults and does not enforce the requested token cap. Explicit strict rejects any output-limit hint because Codex OAuth cannot guarantee it. Quota always reserves against the trusted model ceiling and settles against observed usage."
                }
            }
        });
        codex.oauth_adapter = Some(OAuthAdapterContribution {
            api_version: "oauth-adapter-v1".to_owned(),
            flow_kind: OAuthFlowKind::OpenaiDevice,
            login_url: "https://auth.openai.com/codex/device".to_owned(),
            poll_url: "https://auth.openai.com/api/accounts/deviceauth/token".to_owned(),
            refresh_url: crate::oauth::codex_device::TOKEN_ENDPOINT.to_owned(),
            response_mode: None,
            identity: None,
            polling: None,
            authorization_code: None,
        });
        let mut copilot = builtin_interactive_oauth_provider(
            "github-copilot",
            "GitHub Copilot",
            vec!["openai"],
            "https://api.githubcopilot.com",
            InteractiveOAuthDefinition {
                flow_kind: OAuthFlowKind::GithubDeviceCopilot,
                login_url: "https://github.com/login/device/code",
                poll_url: "https://github.com/login/oauth/access_token",
                refresh_url: "https://api.github.com/copilot_internal/v2/token",
            },
        );
        copilot.config_schema["properties"]["base_url"] = json!({
            "type": "string",
            "format": "uri",
            "readOnly": true
        });
        types.push(copilot);
        let mut kimi = builtin_managed_oauth_provider(
            crate::oauth::managed::kimi::PROVIDER_DRIVER,
            "Kimi Code OAuth",
            crate::oauth::managed::kimi::BASE_URL,
            true,
        );
        kimi.protocols = vec!["openai".to_owned(), "anthropic".to_owned()];
        kimi.config_schema["properties"][crate::plugin::provider_forward::CONFIG_KEY] =
            forwarding_binding;
        kimi.config_schema["properties"]["timeout_seconds"] = json!({
            "type": "integer",
            "minimum": 1,
            "description": "Legacy compatibility value. Inference waits for completion or caller cancellation; this value does not limit the request or response duration."
        });
        kimi.oauth_adapter = Some(OAuthAdapterContribution {
            api_version: "oauth-adapter-v1".to_owned(),
            flow_kind: OAuthFlowKind::KimiDevice,
            login_url: crate::oauth::kimi_device::DEVICE_ENDPOINT.to_owned(),
            poll_url: crate::oauth::managed::kimi::TOKEN_ENDPOINT.to_owned(),
            refresh_url: crate::oauth::managed::kimi::TOKEN_ENDPOINT.to_owned(),
            response_mode: None,
            identity: None,
            polling: None,
            authorization_code: None,
        });
        kimi.request_compatibility = RequestCompatibility {
            anthropic_messages_headers: Default::default(),
            third_party: true,
            responses_via_chat_v1: true,
            responses_via_chat_dialect: Some(ResponsesViaChatDialect::KimiV1),
            responses_transport_configurable: false,
            responses_via_anthropic_messages_v1: false,
            codex_multi_agent_v2: true,
        };
        kimi.config_schema["properties"][RESPONSES_VIA_CHAT_COMPACTION_CONFIG] = json!({
            "type": "boolean",
            "default": false,
            "description": "Translate Codex Responses v2 compaction_trigger requests into direct chat summarization for this upstream. The answer is returned as a gateway-owned checkpoint, stored verbatim by the client and restored as untrusted conversation history on later Kimi requests. This is not native provider encryption or support for /v1/responses/compact. Enable only when the upstream reliably produces a concise structured summary; the opt-in is per account, not model-wide. / 将 Codex Responses v2 的 compaction_trigger 请求转换为该账号的普通对话摘要请求。摘要作为网关检查点原样保存在客户端，后续 Kimi 请求将其还原为非特权历史数据。这不是供应商原生加密，也不表示支持 /v1/responses/compact。仅当上游能可靠生成简洁结构化摘要时开启；开关按账号生效，并非模型级配置。"
        });
        kimi.codex_model_capabilities = Some(CodexModelCapabilities {
            version: CODEX_MODEL_CAPABILITIES_VERSION.to_owned(),
            agent_instructions_template: CODEX_AGENT_INSTRUCTIONS_TEMPLATE_V1.to_owned(),
            shell_type: "unified_exec".to_owned(),
            apply_patch_tool_type: Some("freeform".to_owned()),
            fallback_context_window: Some(256 * 1024),
            input_modalities: vec!["text".to_owned(), "image".to_owned()],
            supports_image_detail_original: false,
            include_skills_usage_instructions: true,
            include_plugin_usage_instructions: true,
            include_apps_usage_instructions: true,
            supported_reasoning_levels: vec![
                CodexReasoningLevel {
                    effort: "low".to_owned(),
                    description: "Fast responses with lighter reasoning".to_owned(),
                },
                CodexReasoningLevel {
                    effort: "medium".to_owned(),
                    description: "Balances speed and reasoning depth for everyday tasks".to_owned(),
                },
                CodexReasoningLevel {
                    effort: "high".to_owned(),
                    description: "Greater reasoning depth for complex problems".to_owned(),
                },
                CodexReasoningLevel {
                    effort: "xhigh".to_owned(),
                    description: "Extra high reasoning depth for complex problems".to_owned(),
                },
                CodexReasoningLevel {
                    effort: "max".to_owned(),
                    description: "Maximum reasoning depth for the hardest problems".to_owned(),
                },
            ],
            default_reasoning_level: Some("medium".to_owned()),
        });
        kimi.credential_schema["properties"]["expires_at"] = json!({"type": ["integer", "null"], "description": "Unix milliseconds, absent source expiry remains unknown"});
        types.push(kimi);
        for provider in &mut types {
            if matches!(provider.id.as_str(), "openai-codex" | "kimi-oauth") {
                provider.config_schema["properties"]["quota_read_policy"] = json!({
                    "type": "object", "additionalProperties": false, "default": {},
                    "description": "Runtime-adjustable read-only quota retry policy. Does not affect inference, reset consumption or OAuth; max_attempts includes the first request.",
                    "properties": {
                        "max_attempts": {"type":"integer", "minimum":1, "maximum":4, "default":3},
                        "initial_delay_millis": {"type":"integer", "minimum":50, "maximum":2000, "default":200},
                        "total_timeout_millis": {"type":"integer", "minimum":1000, "maximum":30000, "default":20000}
                    }
                });
            }
        }
        Self {
            types: Arc::new(types),
            signed_refresh: Arc::default(),
            signed_adoptions: Arc::default(),
            signed_client_headers: Arc::default(),
            signed_forward: Arc::default(),
            responses_policy: None,
            signed_catalogs: Arc::default(),
            catalog_refresh_drivers: Arc::default(),
            builtin_managed_oauth: Arc::new(vec![BuiltinManagedOAuthRegistration {
                provider_driver: crate::oauth::managed::kimi::PROVIDER_DRIVER,
                backend: ManagedOAuthAdapterBackend::Kimi,
            }]),
        }
    }

    pub fn list(&self) -> &[ProviderType] {
        &self.types
    }

    pub(crate) fn oauth_refresh_driver_ids(&self) -> impl Iterator<Item = &str> {
        self.list()
            .iter()
            .map(|provider| provider.id.as_str())
            .chain(
                DRIVER_ALIASES
                    .iter()
                    .filter_map(|&(alias, target)| self.is_public(target).then_some(alias)),
            )
            // Quota rejection recovery also serves existing Antigravity accounts
            // independently of the plugin that exposes interactive onboarding.
            .chain(std::iter::once(crate::provider::antigravity::DRIVER))
    }

    pub(crate) fn allows_oauth_refresh(&self, driver: &str) -> bool {
        self.oauth_refresh_driver_ids().any(|id| id == driver)
    }

    /// Public provider types are the only drivers accepted for new accounts,
    /// OAuth sessions, and proxy routing.
    pub fn is_public(&self, driver: &str) -> bool {
        let driver = canonicalize_provider_driver(driver);
        self.types.iter().any(|provider| provider.id == driver)
    }

    /// Interactive OAuth material must be provisioned through the server-owned
    /// authorization flow. Providers may still declare API-key or unauthenticated
    /// credentials alongside OAuth; those remain equal direct connection methods.
    pub fn supports_direct_credential(&self, driver: &str, credential_kind: &str) -> bool {
        self.get(driver).is_some_and(|provider| {
            self.is_public(driver)
                && driver != crate::oauth::managed::kimi::PROVIDER_DRIVER
                && (provider.oauth_adapter.is_none() || credential_kind != "oauth")
        })
    }

    pub fn extend(
        &mut self,
        contributions: impl IntoIterator<Item = ProviderType>,
    ) -> Result<(), AppError> {
        for contribution in contributions {
            if contribution.id.trim().is_empty()
                || self
                    .types
                    .iter()
                    .any(|provider| provider.id == contribution.id)
            {
                return Err(AppError::BadRequest(format!(
                    "duplicate or empty provider type: {}",
                    contribution.id
                )));
            }
            crate::schema::validate_definition(&contribution.config_schema)?;
            crate::schema::validate_definition(&contribution.credential_schema)?;
            if contribution
                .generation_adapter
                .as_ref()
                .is_some_and(|adapter| adapter.api_version != "generation-adapter-v1")
            {
                return Err(AppError::BadRequest(
                    "unsupported provider generation adapter version".into(),
                ));
            }
            Arc::make_mut(&mut self.types).push(contribution);
        }
        Ok(())
    }

    pub fn contains(&self, driver: &str) -> bool {
        self.get(driver).is_some()
    }

    #[cfg(test)]
    pub(crate) fn messages_fixture(driver: &str) -> ProviderType {
        let mut manifest: crate::plugin::PluginManifest = serde_json::from_str(include_str!(
            "../../tests/fixtures/claude-wire-subscription-1.1.0.json"
        ))
        .unwrap();
        let mut provider = manifest.contributions.providers.remove(0);
        provider.id = driver.to_owned();
        provider
    }

    pub(crate) fn client_headers(&self, driver: &str) -> Option<&crate::plugin::ClientHeaders> {
        self.signed_client_headers.get(driver)
    }

    // Conversation affinity is determined before routing. Never choose between
    // different client identities by provider iteration order.
    pub(crate) fn client_session<'a>(
        &self,
        protocol: &str,
        headers: &'a axum::http::HeaderMap,
    ) -> Option<&'a str> {
        let mut names = self
            .signed_client_headers
            .iter()
            .filter_map(|(driver, policy)| {
                let name = policy.session_id.as_str();
                (headers.contains_key(name)
                    && self.get(driver)?.protocols.iter().any(|p| p == protocol))
                .then_some(name)
            });
        let name = names.next()?;
        if names.any(|other| other != name) {
            return None;
        }
        crate::plugin::ClientHeaders::single(headers, name)
    }

    pub(crate) fn legacy_adapter(
        &self,
        driver: &str,
        lifecycle: &str,
    ) -> Option<&OAuthAdapterContribution> {
        if !self.signed_adoptions.contains(driver) {
            return None;
        }
        let adapter = self.get(driver)?.oauth_adapter.as_ref()?;
        adapter
            .authorization_code
            .as_ref()?
            .legacy_credentials
            .iter()
            .any(|old| old.provider_driver == driver && old.oauth_driver == lifecycle)
            .then_some(adapter)
    }

    pub fn get(&self, driver: &str) -> Option<&ProviderType> {
        let driver = canonicalize_provider_driver(driver);
        self.types.iter().find(|provider| provider.id == driver)
    }

    #[cfg(all(test, feature = "experimental-plugin-revisions"))]
    pub(crate) fn set_config_base_url_for_test(&mut self, driver: &str, base_url: &str) {
        let provider = Arc::make_mut(&mut self.types)
            .iter_mut()
            .find(|provider| provider.id == driver)
            .expect("test provider is registered");
        provider.config_schema["properties"]["base_url"]["const"] = json!(base_url);
    }

    pub fn supports_codex_multi_agent_v2(&self, driver: &str, config: &Value) -> bool {
        self.get(driver).is_some_and(|provider| {
            provider
                .request_compatibility
                .allows_codex_multi_agent_v2(config)
        })
    }

    pub fn supports_responses_via_chat_v1(&self, driver: &str) -> bool {
        self.get(driver).is_some_and(|provider| {
            provider
                .request_compatibility
                .supports_responses_via_chat_v1()
        })
    }

    pub fn responses_via_chat_dialect(
        &self,
        driver: &str,
        config: &Value,
    ) -> Option<ResponsesViaChatDialect> {
        self.get(driver).and_then(|provider| {
            provider
                .request_compatibility
                .responses_via_chat_dialect(config)
        })
    }

    pub fn supports_responses_via_anthropic_messages_v1(&self, driver: &str) -> bool {
        self.get(driver).is_some_and(|provider| {
            provider
                .request_compatibility
                .supports_responses_via_anthropic_messages_v1()
        })
    }

    /// Model catalogs also include native Codex routes, whose transport reads
    /// MultiAgentV2 without the third-party normalization hook.
    pub fn supports_codex_multi_agent_v2_model_catalog(
        &self,
        driver: &str,
        config: &Value,
    ) -> bool {
        driver == crate::oauth::codex_device::PROVIDER_DRIVER
            || self.get(driver).is_some_and(|provider| {
                let compatibility = &provider.request_compatibility;
                compatibility.supports_codex_multi_agent_v2()
                    && (!compatibility.responses_transport_configurable
                        || compatibility.responses_via_chat_dialect(config).is_some())
            })
    }

    pub(crate) fn codex_model_capabilities_for_catalog(
        &self,
        driver: &str,
    ) -> Option<CodexModelCapabilities> {
        self.get(driver)
            .filter(|provider| {
                provider
                    .request_compatibility
                    .supports_codex_multi_agent_v2()
            })
            .filter(|provider| {
                provider.request_compatibility.responses_via_chat_dialect
                    != Some(ResponsesViaChatDialect::OpenAiChatV1)
                    || provider
                        .codex_model_capabilities
                        .as_ref()
                        .is_none_or(|capabilities| {
                            capabilities.supported_reasoning_levels.is_empty()
                                && capabilities.default_reasoning_level.is_none()
                        })
            })
            .and_then(|provider| provider.codex_model_capabilities.clone())
    }

    /// Only ApplicationPluginSnapshot's verified loader may populate this map.
    /// Directory-only runtimes never activate these provider contracts.
    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) fn extend_verified_provider_contracts(
        &mut self,
        runtime: &crate::plugin::PluginRuntime,
    ) -> Result<(), AppError> {
        let identities = runtime.package_identities();
        for manifest in runtime.manifests() {
            let client = manifest.contributions.wire_shim.as_ref().and_then(|shim| {
                shim.client_headers
                    .as_ref()
                    .map(|headers| (&shim.drivers[0], headers))
            });
            let adoptions = manifest
                .contributions
                .providers
                .iter()
                .filter(|provider| {
                    provider
                        .oauth_adapter
                        .as_ref()
                        .and_then(|adapter| adapter.authorization_code.as_ref())
                        .is_some_and(|code| !code.legacy_credentials.is_empty())
                })
                .collect::<Vec<_>>();
            if manifest.contributions.managed_oauth_refresh.is_empty()
                && client.is_none()
                && adoptions.is_empty()
                && manifest.contributions.provider_forward.is_none()
                && manifest.contributions.client_compaction.is_none()
                && manifest.contributions.upstream_read.is_none()
                && manifest.contributions.model_catalog_refresh.is_none()
            {
                continue;
            }
            let provenance = identities
                .get(&manifest.id)
                .and_then(|i| i.provenance.as_ref())
                .ok_or(AppError::Forbidden)?;
            for provider in adoptions {
                Arc::make_mut(&mut self.signed_adoptions).insert(provider.id.clone());
            }
            if let Some((driver, headers)) = client
                && Arc::make_mut(&mut self.signed_client_headers)
                    .insert(driver.clone(), headers.clone())
                    .is_some()
            {
                return Err(AppError::Conflict("Duplicate client header policy".into()));
            }
            if let Some(crate::plugin::ClientCompaction::ResponsesV2 {
                summary_instruction,
                developer_as_system_models,
                omit_unreferenced_tool_search_models,
            }) = manifest.contributions.client_compaction
            {
                if self.responses_policy.is_some() {
                    return Err(AppError::Conflict(
                        "Multiple client plugins provide Responses v2 compaction".into(),
                    ));
                }
                let mut models = std::collections::HashMap::<_, ResponsesAdaptations>::new();
                for name in developer_as_system_models {
                    models.entry(name).or_default().developer_as_system = true;
                }
                for name in omit_unreferenced_tool_search_models {
                    models
                        .entry(name)
                        .or_default()
                        .omit_unreferenced_tool_search = true;
                }
                self.responses_policy = Some(Arc::new(ResponsesPolicy {
                    summary_instruction,
                    models,
                }));
            }
            if let Some(refresh) = manifest.contributions.model_catalog_refresh {
                Arc::make_mut(&mut self.catalog_refresh_drivers).insert(refresh.provider_id);
            }
            if let Some(read) = manifest.contributions.upstream_read {
                if read.connect.is_some() {
                    let mut providers = manifest.contributions.providers;
                    for provider in &mut providers {
                        provider.source = format!("plugin:{}@{}", manifest.id, manifest.version);
                    }
                    self.extend(providers)?;
                }
                Arc::make_mut(&mut self.signed_catalogs).insert(
                    manifest.id.clone(),
                    SignedCatalog {
                        package_digest: provenance.digest.clone(),
                        connect: read.connect,
                        drivers: read.drivers,
                    },
                );
            }
            let forward = manifest
                .contributions
                .provider_forward
                .map(|forward| {
                    Ok::<_, AppError>(SignedForwardPlan {
                        provider_id: forward.provider_id.clone(),
                        package_digest: provenance.digest.clone(),
                        plan: forward.compile()?,
                    })
                })
                .transpose()?;
            for recipe in manifest.contributions.managed_oauth_refresh {
                recipe.validate_for_package(
                    forward.as_ref().map(|entry| entry.provider_id.as_str()),
                )?;
                let static_headers = if recipe.profile()
                    == Some(crate::oauth::refresh_recipe::NativeRefreshProfile::Kimi)
                {
                    // Reuse only the non-secret wire profile approved in this
                    // same package. The caller binds refresh independently.
                    let header_profile = forward.as_ref().ok_or_else(|| {
                        AppError::internal("missing_approved_oauth_refresh_headers")
                    })?;
                    Some(Arc::new(
                        header_profile.plan.approved_static_headers().clone(),
                    ))
                } else {
                    None
                };
                // The grant pins this recipe's driver and endpoint along with
                // its source identity. Recipes never replace provider entries.
                let key = (manifest.id.clone(), recipe.id.clone());
                if Arc::make_mut(&mut self.signed_refresh)
                    .insert(
                        key,
                        SignedRefreshRecipe {
                            package_digest: provenance.digest.clone(),
                            approved: ApprovedRefreshRecipe {
                                recipe,
                                static_headers,
                            },
                        },
                    )
                    .is_some()
                {
                    return Err(AppError::BadRequest(
                        "duplicate managed OAuth refresh recipe".into(),
                    ));
                }
            }
            if let Some(forward) = forward {
                Arc::make_mut(&mut self.signed_forward).insert(manifest.id, forward);
            }
        }
        // Reserve the entire namespace against static injection, including
        // unknown extensions. Check after loading so package order is irrelevant.
        if self.signed_forward.values().any(|forward| {
            forward.plan.approved_static_headers().keys().any(|name| {
                self.signed_client_headers
                    .values()
                    .any(|client| client.owns_namespace(name.as_str()))
            })
        }) {
            return Err(AppError::Conflict(
                "Static headers overlap a client namespace".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn catalog_refresh_drivers(&self) -> &std::collections::BTreeSet<String> {
        &self.catalog_refresh_drivers
    }

    pub(crate) fn has_connect_reader(&self, driver: &str) -> bool {
        self.signed_catalogs
            .values()
            .any(|entry| entry.connect.is_some() && entry.drivers.iter().any(|id| id == driver))
    }

    /// Registration is unique by provider ID. A stored pin may narrow the
    /// active owner but must never redirect a credential to another package.
    pub(crate) fn connect_reader(
        &self,
        driver: &str,
        config: &Value,
    ) -> Result<(&str, &crate::plugin::upstream_read::ConnectRead), AppError> {
        let pin = self.bound_model_catalog(driver, config)?;
        let provider = self.get(driver).ok_or(AppError::Forbidden)?;
        let origin = provider
            .config_schema
            .pointer("/properties/base_url/const")
            .and_then(Value::as_str)
            .ok_or(AppError::Forbidden)?;
        if config.get("base_url").and_then(Value::as_str) != Some(origin) {
            return Err(AppError::Forbidden);
        }
        self.signed_catalogs
            .iter()
            .find_map(|(package, entry)| {
                let rpc = entry.connect.as_ref()?;
                (entry.drivers.iter().any(|id| id == driver) && pin.is_none_or(|id| id == package))
                    .then_some((package.as_str(), rpc))
            })
            .ok_or(AppError::Forbidden)
    }

    pub(crate) fn bound_model_catalog<'a>(
        &self,
        driver: &str,
        config: &'a Value,
    ) -> Result<Option<&'a str>, AppError> {
        let Some(pin) = ForwardBinding::from_key(config, crate::plugin::upstream_read::CONFIG_KEY)?
        else {
            return Ok(None);
        };
        if !self
            .signed_catalogs
            .get(pin.package_id)
            .is_some_and(|catalog| {
                catalog.package_digest == pin.package_digest
                    && catalog.drivers.iter().any(|d| d == driver)
            })
        {
            return Err(AppError::Conflict(
                "model catalog package binding is unavailable".into(),
            ));
        }
        Ok(Some(pin.package_id))
    }

    pub(crate) fn prepare_bound_post(
        &self,
        driver: &str,
        config: &Value,
        path: &'static str,
    ) -> Result<Option<ForwardRequest<'_>>, AppError> {
        self.bound_forward_plan(driver, config)?
            .map(|plan| {
                plan.prepare(ForwardRequestMetadata {
                    method: ForwardMethod::Post,
                    path,
                })
            })
            .transpose()
    }

    pub(crate) fn client_summary_instruction(&self) -> Option<&str> {
        self.responses_policy
            .as_ref()
            .map(|policy| policy.summary_instruction.as_str())
    }

    pub(crate) fn responses_adaptations(&self, upstream_model: &str) -> ResponsesAdaptations {
        self.responses_policy
            .as_ref()
            .and_then(|policy| policy.models.get(upstream_model))
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn bound_forward_plan(
        &self,
        driver: &str,
        config: &Value,
    ) -> Result<Option<&ProviderForwardPlan>, AppError> {
        let Some(binding) = ForwardBinding::from_config(config)? else {
            return Ok(None);
        };
        let entry = self
            .signed_forward
            .get(binding.package_id)
            .filter(|entry| {
                entry.provider_id == driver && entry.package_digest == binding.package_digest
            })
            .ok_or_else(|| {
                AppError::Conflict("provider forwarding package binding is unavailable".into())
            })?;
        Ok(Some(&entry.plan))
    }

    pub(crate) fn bound_refresh_adapter(
        &self,
        binding: &crate::oauth::refresh_recipe::RefreshRecipeBinding,
        account_id: uuid::Uuid,
        provider_driver: &str,
    ) -> Result<ResolvedManagedOAuthAdapter, AppError> {
        let entry = self
            .signed_refresh
            .get(&(binding.package_id.clone(), binding.recipe_id.clone()));
        let Some(entry) = entry.filter(|entry| {
            entry.package_digest == binding.package_digest
                && entry.approved.recipe.provider_id == provider_driver
                && binding.account_id == account_id
        }) else {
            return Err(AppError::Conflict(
                "OAuth refresh package binding is unavailable".into(),
            ));
        };
        Ok(ResolvedManagedOAuthAdapter {
            backend: ManagedOAuthAdapterBackend::SignedForm(entry.approved.clone()),
        })
    }

    #[cfg(test)]
    pub(crate) fn install_device_fixture(&mut self) {
        let mut recipe = crate::oauth::refresh_recipe::ManagedOAuthRefreshRecipe::codex_fixture();
        let login =
            crate::oauth::codex_device::CodexDeviceEndpoints::for_test("https://auth.openai.com")
                .login;
        recipe.device_login = Some(Box::new(login));
        recipe.validate().unwrap();
        Arc::make_mut(&mut self.signed_refresh).insert(
            ("device-fixture".into(), recipe.id.clone()),
            SignedRefreshRecipe {
                package_digest: "fixture".into(),
                approved: ApprovedRefreshRecipe {
                    recipe,
                    static_headers: None,
                },
            },
        );
    }

    #[cfg(all(test, feature = "experimental-plugin-revisions"))]
    pub(crate) fn restore_refresh_fixture(&mut self, package: &str, recipe: &str, digest: &str) {
        Arc::make_mut(&mut self.signed_refresh)
            .get_mut(&(package.to_owned(), recipe.to_owned()))
            .unwrap()
            .package_digest = digest.to_owned();
        Arc::make_mut(&mut self.signed_forward)
            .get_mut(package)
            .unwrap()
            .package_digest = digest.to_owned();
    }

    pub(crate) fn device_recipe(
        &self,
        driver: &str,
    ) -> Result<
        (
            &crate::oauth::refresh_recipe::ManagedOAuthRefreshRecipe,
            &str,
            &str,
        ),
        AppError,
    > {
        let mut candidates = self.signed_refresh.iter().filter(|(_, entry)| {
            entry.approved.recipe.provider_id == driver
                && entry.approved.recipe.device_login.is_some()
        });
        match (candidates.next(), candidates.next()) {
            (Some(((package, _), entry)), None) => {
                Ok((&entry.approved.recipe, package, &entry.package_digest))
            }
            _ => Err(AppError::Conflict(
                "OAuth device login requires one approved package".into(),
            )),
        }
    }

    pub(crate) fn managed_oauth_adapter_for_driver(
        &self,
        driver: &str,
    ) -> Result<ResolvedManagedOAuthAdapter, AppError> {
        let driver = if driver == crate::oauth::codex_device::OAUTH_DRIVER {
            crate::oauth::codex_device::PROVIDER_DRIVER
        } else {
            driver
        };
        if let Some(registration) = self
            .builtin_managed_oauth
            .iter()
            .find(|registration| registration.provider_driver == driver)
        {
            return Ok(ResolvedManagedOAuthAdapter {
                backend: registration.backend.clone(),
            });
        }
        Err(AppError::BadRequest(
            "managed OAuth provider driver is unavailable".into(),
        ))
    }
}

fn builtin_managed_oauth_provider(
    id: &str,
    display_name: &str,
    base_url: &str,
    routes_openai_responses: bool,
) -> ProviderType {
    ProviderType {
        id: id.to_owned(),
        display_name: display_name.to_owned(),
        // The provider protocol vocabulary is coarse-grained. The dedicated
        // transport still rejects chat completions and embeddings before
        // reservation, archive creation, or an upstream request.
        protocols: if routes_openai_responses {
            vec!["openai".to_owned()]
        } else {
            Vec::new()
        },
        modalities: vec!["text".to_owned()],
        config_schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "required": if routes_openai_responses {
                json!(["base_url", "network_scope", "reservation_token_bounds"])
            } else {
                json!(["base_url"])
            },
            "properties": {
                "base_url": {"const": base_url, "readOnly": true},
                "network_scope": {"const": "public", "readOnly": true},
                "probe_model": {
                    "title": "Probe model",
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 200,
                    "description": "Exact upstream model for the short health probe. Leave unset to use the cheapest catalog model, then the lowest numeric version, then the first listed model. The probe is billed to the filter-assistant credential and does not use that assistant's model."
                },
                "reservation_token_bounds": {
                    "type": "object",
                    "default": {},
                    "propertyNames": {"minLength": 1, "maxLength": 500},
                    "additionalProperties": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 1000000000
                    },
                    "description": "Conservative token reservation bounds keyed by exact upstream model. Values come from trusted synchronized model metadata and prevent under-reservation; they are not advertised provider output limits."
                }
            }
        }),
        credential_schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "required": ["type", "access_token", "refresh_token", "expires_at", "adapter_state"],
            "properties": {
                "type": {"const": "oauth"},
                "access_token": {"type": "string", "minLength": 1, "writeOnly": true},
                "refresh_token": {"type": "string", "minLength": 1, "writeOnly": true},
                "expires_at": {"type": "integer", "description": "Unix milliseconds"},
                "header": {"const": "authorization"},
                "prefix": {"const": "Bearer "},
                "proxy_url": {"type": "string", "pattern": "^socks5h://", "minLength": 1, "maxLength": 2048, "writeOnly": true},
                "proxy_network_scope": {"type": "string", "const": "private"},
                "adapter_state": {"type": "object", "writeOnly": true}
            }
        }),
        oauth_adapter: None,
        component_adapter: None,
        generation_adapter: None,
        request_compatibility: Default::default(),
        codex_model_capabilities: None,
        source: "builtin".to_owned(),
    }
}

struct InteractiveOAuthDefinition<'a> {
    flow_kind: OAuthFlowKind,
    login_url: &'a str,
    poll_url: &'a str,
    refresh_url: &'a str,
}

fn builtin_interactive_oauth_provider(
    id: &str,
    display_name: &str,
    protocols: Vec<&str>,
    base_url: &str,
    oauth: InteractiveOAuthDefinition<'_>,
) -> ProviderType {
    ProviderType {
        id: id.to_owned(),
        display_name: display_name.to_owned(),
        protocols: protocols.into_iter().map(str::to_owned).collect(),
        modalities: vec!["text".to_owned()],
        config_schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "required": ["base_url", "network_scope"],
            "properties": {
                "base_url": {"const": base_url, "readOnly": true},
                "network_scope": {"const": "public", "readOnly": true},
                "probe_model": {
                    "title": "Probe model",
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 200,
                    "description": "Exact upstream model for the short health probe. Leave unset to use the cheapest catalog model, then the lowest numeric version, then the first listed model. The probe is billed to the filter-assistant credential and does not use that assistant's model."
                }
            }
        }),
        credential_schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "required": ["type", "access_token", "expires_at", "adapter_state"],
            "properties": {
                "type": {"const": "oauth"},
                "access_token": {"type": "string", "minLength": 1, "writeOnly": true},
                "refresh_token": {"type": "string", "writeOnly": true},
                "expires_at": {"type": "integer", "description": "Unix milliseconds"},
                "header": {"const": "authorization"},
                "prefix": {"const": "Bearer "},
                "proxy_url": {"type": "string", "pattern": "^socks5h://", "minLength": 1, "maxLength": 2048, "writeOnly": true},
                "proxy_network_scope": {"type": "string", "const": "private"},
                "adapter_state": {"type": "object", "writeOnly": true}
            }
        }),
        oauth_adapter: Some(OAuthAdapterContribution {
            api_version: "oauth-adapter-v1".to_owned(),
            flow_kind: oauth.flow_kind,
            login_url: oauth.login_url.to_owned(),
            poll_url: oauth.poll_url.to_owned(),
            refresh_url: oauth.refresh_url.to_owned(),
            response_mode: None,
            identity: None,
            polling: None,
            authorization_code: None,
        }),
        component_adapter: None,
        generation_adapter: None,
        request_compatibility: Default::default(),
        codex_model_capabilities: None,
        source: "builtin".to_owned(),
    }
}
