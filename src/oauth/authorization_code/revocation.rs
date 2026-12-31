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
    Ok(())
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
    let state = validated_state(credential, adapter).ok()?;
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
