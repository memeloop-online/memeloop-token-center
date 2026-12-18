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

pub(super) fn codex_refresh_token(credential: &UpstreamCredential) -> Result<&str, AppError> {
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
    Ok(refresh_token)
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
    let refresh_token = codex_refresh_token(credential)?;
    let scope = recipe
        .scope
        .as_deref()
        .ok_or_else(|| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;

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
        .append_pair("scope", scope)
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
        adapter_state: credential.adapter_state().cloned(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, Ordering};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    struct OnceGuard(AtomicBool);
    #[async_trait::async_trait]
    impl OAuthRefreshRequestGuard for OnceGuard {
        async fn mark_request_started(&self) -> Result<(), AppError> {
            if self.0.swap(true, Ordering::SeqCst) {
                Err(AppError::Conflict(
                    "synthetic exchange already started".into(),
                ))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn declared_form_preserves_binding_rotates_or_retains_refresh_and_never_replays_send() {
        for rotated in [false, true] {
            let server = MockServer::start().await;
            let mut response = json!({"access_token":"synthetic-new-access", "expires_in":60});
            if rotated {
                response["refresh_token"] = json!("synthetic-new-refresh");
            }
            Mock::given(method("POST"))
                .and(path("/oauth/token"))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&server)
                .await;
            let account_id = uuid::Uuid::new_v4();
            let state = json!({"schema":"openai-codex-oauth-v1", "account_id":"synthetic-provider-account",
                "refresh_binding":{"package_id":"synthetic-codex", "package_digest":format!("sha256:{}", "a".repeat(64)), "recipe_id":"codex-refresh-v1", "account_id":account_id}});
            let credential = UpstreamCredential::OAuth {
                access_token: "synthetic-old-access".into(),
                refresh_token: Some("synthetic-old-refresh".into()),
                expires_at: Some(1),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: Some(state.clone()),
                proxy_url: None,
                proxy_network_scope: None,
            };
            let mut recipe = ManagedOAuthRefreshRecipe::codex_fixture();
            recipe.client_id = "synthetic-client".into();
            let client = crate::build_http_client().unwrap();
            let guard = OnceGuard(AtomicBool::new(false));
            let endpoint = format!("{}/oauth/token", server.uri());
            let refreshed = refresh(&client, &credential, &recipe, true, &endpoint, &guard)
                .await
                .unwrap();
            let encoded = serde_json::to_value(&refreshed).unwrap();
            assert_eq!(encoded["access_token"], "synthetic-new-access");
            assert_eq!(
                encoded["refresh_token"],
                if rotated {
                    "synthetic-new-refresh"
                } else {
                    "synthetic-old-refresh"
                }
            );
            assert_eq!(encoded["adapter_state"], state);
            assert!(
                refresh(&client, &credential, &recipe, true, &endpoint, &guard)
                    .await
                    .is_err()
            );
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            let form = url::form_urlencoded::parse(&request.body)
                .into_owned()
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(
                form,
                std::collections::BTreeMap::from([
                    ("grant_type".into(), "refresh_token".into()),
                    ("client_id".into(), "synthetic-client".into()),
                    ("refresh_token".into(), "synthetic-old-refresh".into()),
                    ("scope".into(), "openid profile email".into())
                ])
            );
            assert!(request.headers.get("authorization").is_none());
            assert_eq!(
                request.headers.get("content-type").unwrap(),
                "application/x-www-form-urlencoded"
            );
        }
    }
}
