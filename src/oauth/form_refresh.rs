//! One host transport and response interpreter for built-in and signed recipes.
use super::{
    OAuthRefreshFailure, OAuthRefreshFailureKind, OAuthRefreshRequestGuard,
    refresh_recipe::ManagedOAuthRefreshRecipe,
};
use crate::{error::AppError, network, provider::UpstreamCredential};
use serde::Deserialize;
const MAX_EXPIRES_IN_SECONDS: i64 = 365 * 24 * 60 * 60;
#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    expires_in: i64,
}

pub(super) async fn refresh(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    recipe: &ManagedOAuthRefreshRecipe,
    allow_test_loopback: bool,
    endpoint: &str,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    recipe.validate()?;
    let UpstreamCredential::OAuth {
        refresh_token: Some(refresh_token),
        adapter_state,
        ..
    } = credential
    else {
        return Err(AppError::BadRequest(
            "OpenAI Codex OAuth credential has no refresh token".into(),
        ));
    };
    super::managed::required_secret(refresh_token, "OpenAI Codex")
        .map_err(|_| AppError::BadRequest("OpenAI Codex OAuth credential is invalid".into()))?;
    super::managed::codex::validate_adapter_state(adapter_state.as_ref())?;

    let client = network::client_for_codex_oauth_url(
        http,
        endpoint,
        credential.proxy(),
        allow_test_loopback,
    )
    .await
    .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;
    let form = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "refresh_token")
        .append_pair("client_id", &recipe.client_id)
        .append_pair("refresh_token", refresh_token)
        .append_pair("scope", &recipe.scope)
        .finish();
    let request = client
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form)
        .build()
        .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;
    let (status, body) = super::refresh_exchange::execute(&client, request, request_guard).await?;
    if !(200..300).contains(&status) {
        return Err(super::refresh_exchange::rejected(status, &body));
    }
    let response: TokenResponse = serde_json::from_slice(&body)
        .map_err(|_| refresh_failure(OAuthRefreshFailureKind::ResponseDecode, Some(status)))?;
    super::managed::bearer_token(&response.access_token, "OpenAI Codex")
        .map_err(|_| refresh_failed())?;
    if response.refresh_token.as_deref().is_some_and(str::is_empty) {
        return Err(refresh_failed());
    }
    super::managed::optional_secret(response.refresh_token.as_deref(), "OpenAI Codex")
        .map_err(|_| refresh_failed())?;
    if !(1..=MAX_EXPIRES_IN_SECONDS).contains(&response.expires_in) {
        return Err(refresh_failed());
    }
    let expires_at = crate::db::unix_millis()
        .checked_add(
            response
                .expires_in
                .checked_mul(1_000)
                .ok_or_else(refresh_failed)?,
        )
        .ok_or_else(refresh_failed)?;

    Ok(UpstreamCredential::OAuth {
        access_token: response.access_token,
        refresh_token: response
            .refresh_token
            .or_else(|| Some(refresh_token.to_owned())),
        expires_at: Some(expires_at),
        header: "authorization".to_owned(),
        prefix: "Bearer ".to_owned(),
        adapter_state: adapter_state.clone(),
        proxy_url: credential.proxy().map(|(url, _)| url.to_owned()),
        proxy_network_scope: credential.proxy().map(|(_, scope)| scope),
    })
}
fn refresh_failure(kind: OAuthRefreshFailureKind, status: Option<u16>) -> AppError {
    AppError::OAuthRefresh(OAuthRefreshFailure::new(kind, status))
}
fn refresh_failed() -> AppError {
    refresh_failure(OAuthRefreshFailureKind::ResponseValidation, Some(200))
}
