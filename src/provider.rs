pub(crate) mod antigravity;
mod catalog;
mod codex_agent_profile;
mod credential;
mod transport_policy;
mod types;

pub use catalog::{
    AuthorizationCodeContribution, CodexModelCapabilities, CodexReasoningLevel,
    ComponentAdapterContribution, FixedProtocolHeaders, GenerationAdapterContribution,
    HTTP_JSON_PROVIDER_DRIVER, NEW_API_PROVIDER_DRIVER, OAuthAdapterContribution, OAuthFlowKind,
    OAuthIdentityContribution, OAuthPublicClient, OAuthResponseMode, OAuthTokenEncoding,
    ONE_API_PROVIDER_ALIAS, ProviderCatalog, ProviderType, RESPONSES_VIA_CHAT_COMPACTION_CONFIG,
    RequestCompatibility, ResponsesViaChatDialect, canonicalize_provider_driver, is_new_api_driver,
    is_openai_compatible_http_driver,
};
pub(crate) use catalog::{
    CODEX_AGENT_INSTRUCTIONS_TEMPLATE_V1, CODEX_MODEL_CAPABILITIES_VERSION,
    is_bundled_codex_model_slug,
};
pub(crate) use catalog::{ManagedOAuthAdapterBackend, ResolvedManagedOAuthAdapter};
pub(crate) use codex_agent_profile::CODEX_GENERIC_AGENT_INSTRUCTIONS_V1;
#[cfg(test)]
pub(crate) use credential::seal_envelope;
pub use credential::{
    UpstreamCredential, open_credential, seal_credential, validate_adapter_state, validate_config,
};
pub(crate) use credential::{
    build_configured_request_headers, configured_request_headers, open_envelope,
    seal_envelope_with_nonce, validate_codex_proxy_url, validate_oauth_remote_dns_proxy_url,
    validate_provider_adapter_secret_patch, validate_proxy_url,
};
pub(crate) use transport_policy::{
    CodexChatControlPolicy, CodexHttpProtocol, CodexResponsesOutputLimitPolicy,
    CodexTransportPolicy, SseFramingLimits,
};
pub use types::{
    AuthorizedUpstreamCandidate, ModelRouteView, ResolvedUpstream, UpstreamAccountNotes,
    UpstreamAccountView, UpstreamDeletionReadiness,
};
pub(crate) use types::{PROXY_ROUTING_POLICY, UpstreamTransportSnapshot};

#[cfg(test)]
mod tests;
