//! A package may describe a prior credential for its own driver. Never
//! rediscover a client from process defaults or replace a frozen adapter.
use super::*;

pub(super) fn validate(adapter: &OAuthAdapterContribution) -> Result<(), AppError> {
    let Some(settings) = &adapter.authorization_code else {
        return Ok(());
    };
    if let Some(endpoint) = &settings.revocation_url {
        let invalid = || AppError::BadRequest("invalid OAuth revocation endpoint".into());
        let url = Url::parse(endpoint).map_err(|_| invalid())?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.origin()
                != Url::parse(&adapter.refresh_url)
                    .map_err(|_| invalid())?
                    .origin()
            || settings.token_encoding != OAuthTokenEncoding::Json
        {
            return Err(invalid());
        }
    }
    let mut drivers = std::collections::HashSet::new();
    for old in &settings.legacy_credentials {
        if old.schema.trim().is_empty()
            || old.oauth_driver.trim().is_empty()
            || old.oauth_driver == FLOW
            || !drivers.insert(&old.oauth_driver)
            || old.provider_driver.trim().is_empty()
            || !old.identity_pointer.starts_with('/')
            || old.original_refresh_url != adapter.refresh_url
            || settings.client_default.as_ref() != Some(&old.original_client)
            || adapter.identity.is_none()
        {
            return Err(AppError::BadRequest(
                "invalid legacy OAuth declaration".into(),
            ));
        }
    }
    Ok(())
}

/// Only called for the account's own active contribution and durable
/// lifecycle. The caller commits the result under the existing generation CAS.
pub(crate) fn adopt_legacy(
    credential: &UpstreamCredential,
    adapter: &OAuthAdapterContribution,
    provider: &str,
    lifecycle: &str,
    refresh_url: &str,
) -> Result<UpstreamCredential, AppError> {
    validate_contribution(adapter)?;
    let invalid =
        || AppError::Conflict("Legacy OAuth credential does not match this provider".into());
    let mapping = adapter
        .authorization_code
        .as_ref()
        .and_then(|code| {
            code.legacy_credentials.iter().find(|old| {
                old.provider_driver == provider
                    && old.oauth_driver == lifecycle
                    && old.original_refresh_url == refresh_url
            })
        })
        .ok_or_else(invalid)?;
    let old = credential.adapter_state().ok_or_else(invalid)?;
    if old.get("schema").and_then(Value::as_str) != Some(mapping.schema.as_str()) {
        return Err(invalid());
    }
    let id = old
        .pointer(&mapping.identity_pointer)
        .and_then(Value::as_str)
        .filter(|id| valid_provider_identity_id(id))
        .ok_or_else(invalid)?;
    let identity = ProviderIdentity {
        url: adapter.identity.as_ref().ok_or_else(invalid)?.url.clone(),
        id: id.to_owned(),
    };
    if old.get("authorization_code").is_some() {
        validate_installed_contribution(credential, adapter)?;
        if installed_state(credential)?.provider_identity != Some(identity) {
            return Err(invalid());
        }
        return Ok(credential.clone());
    }
    let client = default_client(provider, adapter)?;
    let mut next = credential.clone();
    let UpstreamCredential::OAuth {
        adapter_state: Some(state),
        ..
    } = &mut next
    else {
        return Err(invalid());
    };
    state["authorization_code"] = json!(RefreshState {
        adapter: Some(adapter.clone()),
        client_id: client.client_id.clone(),
        client_secret: None,
        refresh_url: refresh_url.to_owned(),
        network_scope: OutboundScope::Public,
        login_client: Some(client),
        identity: None,
        provider_identity: Some(identity),
    });
    crate::provider::validate_adapter_state(state)?;
    Ok(next)
}

/// Repeat the identity check on the locked row using the staged login's
/// frozen declaration, not the currently installed package.
pub(crate) fn adopt_for_reauthorization(
    current: &UpstreamCredential,
    next: &UpstreamCredential,
    provider: &str,
    lifecycle: &str,
    refresh_url: &str,
) -> Result<UpstreamCredential, AppError> {
    let adapter = installed_state(next)?.adapter.ok_or_else(|| {
        AppError::Conflict("Original authorization declaration is unavailable".into())
    })?;
    adopt_legacy(current, &adapter, provider, lifecycle, refresh_url)
}

/// Disconnect is already durable. Only a matching frozen public client may
/// send the refresh token to the same-origin revocation endpoint.
pub(crate) async fn revoke(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    adapter: &OAuthAdapterContribution,
    allow_loopback: bool,
) -> Option<Value> {
    let endpoint = adapter
        .authorization_code
        .as_ref()?
        .revocation_url
        .as_ref()?;
    validate_installed_contribution(credential, adapter).ok()?;
    let state = installed_state(credential).ok()?;
    if state.client_secret.is_some() || state.refresh_url != adapter.refresh_url {
        return None;
    }
    let UpstreamCredential::OAuth {
        refresh_token: Some(token),
        ..
    } = credential
    else {
        return None;
    };
    #[cfg(test)]
    let (endpoint, allow_loopback) = super::contract_tests::transport(endpoint, allow_loopback);
    let client = network::client_for_oauth_url_no_retry(
        http,
        endpoint.as_str(),
        credential.proxy(),
        allow_loopback,
    )
    .await
    .ok()?;
    let response = client
        .post(endpoint.as_str())
        .json(&json!({
            "client_id": state.client_id, "token": token, "token_type_hint": "refresh_token"
        }))
        .send()
        .await;
    let status = response.ok().map(|response| response.status());
    Some(json!({
        "kind": "provider_and_local", "attempted": true,
        "revoked": status.is_some_and(|code| code.is_success()),
        "status_code": status.map(|code| code.as_u16())
    }))
}
