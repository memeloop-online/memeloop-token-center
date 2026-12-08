use crate::{
    error::AppError,
    provider::{
        ManagedOAuthAdapterBackend, ProviderCatalog, ResolvedManagedOAuthAdapter,
        UpstreamCredential,
    },
};

use super::{OAuthRefreshRequestGuard, managed};

pub async fn refresh_managed_oauth_credential(
    http: &dyn crate::http_settings::HttpClientSource,
    adapter: &ResolvedManagedOAuthAdapter,
    credential: &UpstreamCredential,
    allow_test_loopback: bool,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    if !matches!(credential, UpstreamCredential::OAuth { .. })
        || !credential.has_oauth_refresh_state()
    {
        return Err(AppError::BadRequest(
            "managed OAuth credential has no refresh state".into(),
        ));
    }
    match adapter.backend() {
        ManagedOAuthAdapterBackend::SignedForm(recipe) => {
            super::form_refresh::refresh(
                http,
                credential,
                recipe,
                allow_test_loopback,
                &recipe.token_endpoint,
                request_guard,
            )
            .await
        }
        ManagedOAuthAdapterBackend::Kimi => {
            managed::kimi::refresh(http, credential, allow_test_loopback, request_guard).await
        }
        ManagedOAuthAdapterBackend::Codex => {
            managed::codex::refresh(http, credential, allow_test_loopback, request_guard).await
        }
    }
}

/// Resolve the server-owned refresh implementation from the current catalog
/// and compare the stored endpoint only as consistency evidence.
pub fn resolve_managed_oauth_refresh_adapter(
    catalog: &ProviderCatalog,
    driver: &str,
    stored_refresh_url: &str,
) -> Result<ResolvedManagedOAuthAdapter, AppError> {
    let adapter = catalog.managed_oauth_adapter_for_driver(driver)?;
    if adapter.refresh_url() != stored_refresh_url {
        return Err(AppError::Conflict(
            "managed OAuth adapter lifecycle metadata no longer matches the active catalog".into(),
        ));
    }
    Ok(adapter)
}

/// Binding resolution precedes network construction and the durable send fence.
/// A bound recipe that is absent or mismatched never falls back to a builtin.
pub(crate) fn resolve_bound_refresh_for_credential(
    catalog: &ProviderCatalog,
    driver: &str,
    stored_refresh_url: &str,
    credential: &UpstreamCredential,
    account_id: uuid::Uuid,
    provider_driver: &str,
) -> Result<Option<ResolvedManagedOAuthAdapter>, AppError> {
    let state = match credential {
        UpstreamCredential::OAuth { adapter_state, .. } => adapter_state.as_ref(),
        _ => None,
    };
    if provider_driver != super::codex_device::PROVIDER_DRIVER
        && state
            .and_then(|state| state.get("schema"))
            .and_then(serde_json::Value::as_str)
            != Some(managed::codex::NATIVE_ADAPTER_SCHEMA)
    {
        return Ok(None);
    }
    let Some(binding) = super::refresh_recipe::binding(state)? else {
        return Ok(None);
    };
    if provider_driver != super::codex_device::PROVIDER_DRIVER
        || !matches!(
            driver,
            super::codex_device::PROVIDER_DRIVER | super::codex_device::OAUTH_DRIVER
        )
    {
        return Err(AppError::Conflict(
            "OAuth refresh package lifecycle does not match".into(),
        ));
    }
    let adapter = catalog.bound_refresh_adapter(&binding, account_id, provider_driver)?;
    if adapter.refresh_url() != stored_refresh_url {
        return Err(AppError::Conflict(
            "managed OAuth adapter lifecycle metadata no longer matches the active catalog".into(),
        ));
    }
    Ok(Some(adapter))
}
