mod accounts;
mod model_catalog;
mod model_picker;
mod native_oauth_imports;
mod native_oauth_sources;
mod oauth;
pub(super) mod oauth_catalog;
mod oauth_diagnostics;
#[cfg(test)]
mod route_counts;
mod routes;

pub use accounts::{
    BatchUpstreamAccountCredential, CreateUpstreamAccountInput, UpdateUpstreamAccountInput,
};
pub use model_catalog::{
    AggregatedUpstreamModelCatalogView, AggregatedUpstreamModelView, DiscoveredUpstreamModel,
    ReplaceModelCatalogResult, UpstreamModelCatalogView, UpstreamModelView,
};
pub use model_picker::{
    MODEL_PICKER_GROUP_LIMIT, MODEL_PICKER_ITEM_LIMIT, MODEL_PICKER_SOURCE_LIMIT,
    ModelPickerCatalogEvidence, ModelPickerConfigurationAvailability, ModelPickerFilter,
    ModelPickerHealthEvidence, ModelPickerItem, ModelPickerNamedIdentity,
    ModelPickerProviderIdentity, ModelPickerSelectionIdentity, ModelPickerSelectionKind,
    ModelPickerSource, ModelPickerSourceCapabilities,
};
pub use native_oauth_imports::{
    NativeOAuthImportAccountInput, NativeOAuthImportApproval, NativeOAuthImportCohortResult,
};
pub use native_oauth_sources::{PollingImportInput, PollingImportResult};
pub(crate) use oauth::OAuthScanCursor;
pub use oauth::{
    ClaimUpstreamOAuthRefreshResult, ClaimedUpstreamOAuthRefresh, ReauthorizeUpstreamAccountInput,
};
pub use routes::{CreateModelRouteInput, UpdateModelRouteInput};

const UPSTREAM_CREDENTIAL_ROTATION_RESOURCE: &str = "upstream_credential";
const UPSTREAM_TRANSPORT_PROXY_ROTATION_RESOURCE: &str = "upstream_transport_proxy";
const UPSTREAM_OAUTH_REFRESH_RESOURCE: &str = "upstream_oauth_refresh";
const UPSTREAM_OAUTH_REFRESH_LEASE_MILLIS: i64 = 2 * 60 * 1_000;

pub(super) fn upstream_connection_method(_driver: &str, auth_kind: &str) -> String {
    auth_kind.to_owned()
}

pub(super) fn upstream_can_reauthorize(
    _driver: &str,
    auth_kind: &str,
    oauth_session_id: Option<&str>,
    oauth_driver: Option<&str>,
) -> bool {
    auth_kind == "oauth"
        && oauth_session_id.is_some()
        && matches!(
            oauth_driver,
            Some(
                crate::oauth::LEGACY_READ_DRIVER
                    | "provider_adapter"
                    | "openai_codex_device"
                    | "anthropic_claude_manual_pkce"
                    | "github_copilot_device"
                    | "kimi-oauth"
                    | "generic_authorization_code"
            )
        )
}
