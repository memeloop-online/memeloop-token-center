mod accounts;
mod availability;
mod config_secret_graph;
mod config_secret_paths;
mod config_secrets;
mod health;
#[cfg(test)]
pub(in crate::api) use health::run_upstream_service_probe;
mod models;
mod native_cursor_import;
mod native_oauth_import;
mod oauth;
mod oauth_authorization_code;
mod oauth_claude;
mod oauth_copilot;
mod oauth_device;
#[cfg(test)]
mod oauth_device_worker_tests;
mod oauth_kimi;
mod probe_model;
mod proxy_settings;
mod quota;
mod rejections;

// Provider configuration alone does not grant access to traffic or costs.
async fn require_upstream_statistics(
    headers: &axum::http::HeaderMap,
    state: &crate::AppState,
) -> Result<crate::model::AuthenticatedService, crate::error::AppError> {
    let service = super::require_service(headers, state, "providers:read").await?;
    if !service.allows("requests:read") {
        return Err(crate::error::AppError::Forbidden);
    }
    Ok(service)
}

fn restrict_transport_proxy_capability(
    service: &crate::model::AuthenticatedService,
    account: &mut crate::provider::UpstreamAccountView,
) {
    // Both private proxy reads and updates require a global providers:write service.
    // This is the caller check only; single-proxy credentials need no group adapter.
    account.can_update_transport_proxy &= super::transport_proxy_groups::can_manage_groups(service);
}

pub(in crate::api) use accounts::{
    create_upstream, delete_upstream, get_upstream_deletion_readiness, get_upstream_notes,
    list_upstreams, rotate_codex_transport_proxy, rotate_upstream_credential, set_upstream_status,
    update_upstream, update_upstream_notes,
};
pub(in crate::api) use availability::upstream_account_availability;
pub(crate) use health::run_upstream_service_probes;
pub(in crate::api) use health::{
    get_health_probe_settings, probe_upstream_health, put_health_probe_settings,
    read_upstream_service_probe,
};
pub(crate) use models::sync_scheduled_account_models;
pub(crate) use models::trigger_upstream_model_sync;
pub(in crate::api) use models::{
    aggregate_upstream_models, discover_upstream_model, list_upstream_models, sync_upstream_models,
    sync_upstream_models_and_routes,
};
pub(in crate::api) use native_cursor_import::import_native_cursor_oauth;
pub(in crate::api) use native_oauth_import::{
    MAX_NATIVE_KIMI_COHORT_REQUEST, import_native_kimi_oauth_cohort,
    native_oauth_import_capabilities,
};
pub(in crate::api) use proxy_settings::get_upstream_proxy_settings;
pub(in crate::api) use quota::{
    confirm_quota_reset, current_quota_reset, get_quota_reset, prepare_quota_reset,
    reconcile_quota_reset, recover_quota_reset,
};
pub(in crate::api) use quota::{
    upstream_quota, upstream_quota_batch, upstream_quota_history, upstream_quota_windows,
};

pub(in crate::api) use oauth::{
    disconnect_upstream_oauth, poll_codex_oauth, poll_cursor_oauth, recover_upstream_oauth,
    refresh_upstream_oauth, start_codex_oauth, start_cursor_oauth, start_provider_adapter_oauth,
};
pub(crate) use oauth::{poll_codex_oauth_for_worker, refresh_managed_upstream_oauth_for_worker};
pub(in crate::api) use oauth_authorization_code::{
    complete_authorization_code_oauth, start_authorization_code_oauth,
};
pub(in crate::api) use oauth_claude::{complete_claude_oauth, start_claude_oauth};
pub(crate) use oauth_copilot::trigger_copilot_remint_on_auth_failure;
pub(in crate::api) use oauth_copilot::{poll_copilot_oauth, start_copilot_oauth};
pub(in crate::api) use oauth_kimi::{poll_kimi_oauth, start_kimi_oauth};
