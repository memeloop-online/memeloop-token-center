//! Native Kimi OAuth refresh and request identity handling.
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use crate::oauth::{OAuthRefreshPhase, OAuthRefreshTimeoutSource};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    error::AppError,
    network,
    oauth::{OAuthRefreshFailure, OAuthRefreshFailureKind, OAuthRefreshRequestGuard},
    provider::UpstreamCredential,
};

pub const PROVIDER_DRIVER: &str = "kimi-oauth";
pub const BASE_URL: &str = "https://api.kimi.com/coding";
pub const TOKEN_ENDPOINT: &str = "https://auth.kimi.com/api/oauth/token";
pub(crate) const CLIENT_ID: &str = "17e5f671-d194-4dfb-9706-5516cb48c098";
pub(crate) const SCHEMA: &str = "kimi-oauth-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeImportDocument {
    #[serde(rename = "type")]
    kind: String,
    access_token: String,
    refresh_token: String,
    token_type: String,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    device_id: Option<String>,
    #[serde(default)]
    expired: Option<String>,
    #[serde(default)]
    last_refresh: Option<String>,
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    proxy_url: Option<String>,
}

fn invalid() -> AppError {
    AppError::BadRequest("Kimi OAuth credential is invalid".into())
}

fn failed() -> AppError {
    refresh_failure(OAuthRefreshFailureKind::ResponseValidation, Some(200))
}

fn refresh_failure(kind: OAuthRefreshFailureKind, http_status: Option<u16>) -> AppError {
    AppError::OAuthRefresh(OAuthRefreshFailure::new(kind, http_status))
}

fn optional_text(value: Option<&str>) -> Result<(), AppError> {
    if let Some(value) = value {
        super::controlled_text(value, 2048, true, "Kimi")?;
    }
    Ok(())
}

/// Parse the fixed native Kimi import document without constructing a network
/// client, resolving DNS, refreshing, or contacting the provider.
pub(crate) fn credential_from_native_import(
    payload: &Value,
) -> Result<UpstreamCredential, AppError> {
    let source: NativeImportDocument =
        serde_json::from_value(payload.clone()).map_err(|_| invalid())?;
    if source.kind != "kimi" || source.disabled || !source.token_type.eq_ignore_ascii_case("bearer")
    {
        return Err(invalid());
    }
    super::bearer_token(&source.access_token, "Kimi")?;
    super::required_secret(&source.refresh_token, "Kimi")?;
    optional_text(source.scope.as_deref())?;
    optional_text(source.device_id.as_deref())?;
    if let Some(last_refresh) = source
        .last_refresh
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        rfc3339_millis(last_refresh)?;
    }
    let expires_at = source
        .expired
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(rfc3339_millis)
        .transpose()?;
    let credential = UpstreamCredential::OAuth {
        access_token: source.access_token,
        refresh_token: Some(source.refresh_token),
        expires_at,
        header: "authorization".to_owned(),
        prefix: "Bearer ".to_owned(),
        adapter_state: Some(json!({
            "schema": SCHEMA,
            "device_id": source.device_id,
            "scope": source.scope,
            "token_type": source.token_type,
        })),
        proxy_network_scope: source
            .proxy_url
            .as_ref()
            .map(|_| crate::network::OutboundScope::Private),
        proxy_url: source.proxy_url,
    };
    validate_credential(&credential)?;
    if credential.proxy().is_some_and(|(proxy_url, _)| {
        url::Url::parse(proxy_url)
            .ok()
            .is_none_or(|proxy| !network::has_safe_private_ip_literal_host(&proxy))
    }) {
        return Err(invalid());
    }
    Ok(credential)
}

pub(crate) fn native_import_config() -> Value {
    json!({
        "base_url": BASE_URL,
        "network_scope": "public",
        "reservation_token_bounds": {},
    })
}

fn rfc3339_millis(value: &str) -> Result<i64, AppError> {
    crate::db::parse_rfc3339_millis(value).ok_or_else(invalid)
}

pub(crate) fn validate_credential(credential: &UpstreamCredential) -> Result<(), AppError> {
    let UpstreamCredential::OAuth {
        access_token,
        refresh_token: Some(refresh_token),
        header,
        prefix,
        adapter_state: Some(state),
        ..
    } = credential
    else {
        return Err(invalid());
    };
    credential.validate(i64::MIN).map_err(|_| invalid())?;
    if let Some((proxy_url, crate::network::OutboundScope::Private)) = credential.proxy() {
        let parsed = url::Url::parse(proxy_url).map_err(|_| invalid())?;
        if parsed.scheme() != "socks5h" {
            return Err(invalid());
        }
    }
    super::bearer_token(access_token, "Kimi")?;
    super::required_secret(refresh_token, "Kimi")?;
    let object = state.as_object().ok_or_else(invalid)?;
    // Inference needs only the existing credential shape; attaching,
    // refreshing, or replacing a binding verifies the complete pin.
    let has_refresh_binding = object.contains_key(super::super::refresh_recipe::BINDING_KEY);
    if header != "authorization"
        || prefix != "Bearer "
        || object.len() != 4 + usize::from(has_refresh_binding)
        || state["schema"].as_str() != Some(SCHEMA)
        || !state["token_type"]
            .as_str()
            .is_some_and(|v| v.eq_ignore_ascii_case("bearer"))
    {
        return Err(invalid());
    }
    for name in ["device_id", "scope"] {
        let value = object.get(name).ok_or_else(invalid)?;
        if !value.is_null() && !value.is_string() {
            return Err(invalid());
        }
        optional_text(value.as_str())?;
    }
    Ok(())
}

/// Account device identity stays inside the encrypted credential envelope.
/// Authorization itself is applied by the shared send-time credential path.
pub(crate) fn apply_headers(
    request: reqwest::RequestBuilder,
    credential: &UpstreamCredential,
) -> Result<reqwest::RequestBuilder, AppError> {
    Ok(apply_client_headers(apply_account_device_header(
        request, credential,
    )?))
}

pub(crate) const DEVICE_ID_HEADER: &str = "x-msh-device-id";

pub(crate) fn account_device_id(credential: &UpstreamCredential) -> Option<&str> {
    credential
        .adapter_state()
        .and_then(|state| state.get("device_id"))
        .and_then(Value::as_str)
        .filter(|device| !device.is_empty())
}

pub(crate) fn apply_account_device_header(
    request: reqwest::RequestBuilder,
    credential: &UpstreamCredential,
) -> Result<reqwest::RequestBuilder, AppError> {
    validate_credential(credential)?;
    let device = account_device_id(credential).unwrap_or("cli-proxy-api-device");
    Ok(request.header(DEVICE_ID_HEADER, device))
}

pub(crate) fn apply_device_headers(
    request: reqwest::RequestBuilder,
    device: &str,
) -> reqwest::RequestBuilder {
    apply_client_headers(request.header(DEVICE_ID_HEADER, device))
}

fn apply_client_headers(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request
        .header(
            "User-Agent",
            concat!("memeloop-token-center/", env!("CARGO_PKG_VERSION")),
        )
        .header("X-Msh-Platform", "MemeLoop")
        .header("X-Msh-Version", env!("CARGO_PKG_VERSION"))
        .header("X-Msh-Device-Name", "memeloop-token-center")
        .header("X-Msh-Device-Model", "Linux")
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<f64>,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    scope: Option<String>,
}

pub async fn refresh(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    allow_test_loopback: bool,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    refresh_at(
        http,
        credential,
        allow_test_loopback,
        TOKEN_ENDPOINT,
        request_guard,
    )
    .await
}

async fn refresh_at(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    allow_test_loopback: bool,
    endpoint: &str,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    refresh_at_with_wire(
        http,
        credential,
        allow_test_loopback,
        endpoint,
        RefreshWire::legacy(),
        request_guard,
    )
    .await
}

#[derive(Clone, Copy)]
struct RefreshWire<'a> {
    client_id: &'a str,
    static_headers: Option<&'a reqwest::header::HeaderMap>,
}

impl RefreshWire<'_> {
    fn legacy() -> Self {
        Self {
            client_id: CLIENT_ID,
            static_headers: None,
        }
    }
}

pub(in crate::oauth) async fn refresh_signed(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    recipe: &super::super::refresh_recipe::ManagedOAuthRefreshRecipe,
    static_headers: &reqwest::header::HeaderMap,
    allow_test_loopback: bool,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    refresh_at_with_wire(
        http,
        credential,
        allow_test_loopback,
        &recipe.token_endpoint,
        RefreshWire {
            client_id: &recipe.client_id,
            static_headers: Some(static_headers),
        },
        request_guard,
    )
    .await
}

async fn refresh_at_with_wire(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    allow_test_loopback: bool,
    endpoint: &str,
    wire: RefreshWire<'_>,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    validate_credential(credential)
        .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;
    let client = network::client_for_config_url_no_retry(
        &crate::http_settings::scoped(http, crate::http_settings::HttpPurpose::Oauth),
        endpoint,
        &json!({"network_scope": "public"}),
        credential.proxy(),
        allow_test_loopback,
    )
    .await
    .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;
    refresh_with_wire_client(&client, credential, endpoint, wire, request_guard).await
}

#[cfg(test)]
async fn refresh_with_client(
    client: &reqwest::Client,
    credential: &UpstreamCredential,
    endpoint: &str,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    refresh_with_wire_client(
        client,
        credential,
        endpoint,
        RefreshWire::legacy(),
        request_guard,
    )
    .await
}

async fn refresh_with_wire_client(
    client: &reqwest::Client,
    credential: &UpstreamCredential,
    endpoint: &str,
    wire: RefreshWire<'_>,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    let UpstreamCredential::OAuth {
        refresh_token: Some(refresh_token),
        expires_at,
        adapter_state,
        ..
    } = credential
    else {
        return Err(refresh_failure(
            OAuthRefreshFailureKind::Configuration,
            None,
        ));
    };
    let form = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("client_id", wire.client_id)
        .append_pair("grant_type", "refresh_token")
        .append_pair("refresh_token", refresh_token)
        .finish();
    let request = client.post(endpoint);
    let request = match wire.static_headers {
        Some(headers) => apply_account_device_header(request.headers(headers.clone()), credential),
        None => apply_headers(request, credential),
    }
    .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?
    .header("Accept", "application/json")
    .header("Content-Type", "application/x-www-form-urlencoded")
    .body(form)
    .build()
    .map_err(|_| refresh_failure(OAuthRefreshFailureKind::Configuration, None))?;
    // A dispatched refresh may rotate the token even when its response is lost.
    // Only the shared connector boundary can prove that no request was sent.
    request_guard.mark_request_started().await?;
    let (status, bytes) =
        super::super::refresh_exchange::execute_started(client, request, request_guard, true)
            .await?;
    if status != 200 {
        return Err(super::super::refresh_exchange::rejected(status, &bytes));
    }
    let response: TokenResponse = serde_json::from_slice(&bytes)
        .map_err(|_| refresh_failure(OAuthRefreshFailureKind::ResponseDecode, Some(200)))?;
    super::bearer_token(&response.access_token, "Kimi").map_err(|_| failed())?;
    let refreshed_token = response.refresh_token.filter(|v| !v.is_empty());
    super::optional_secret(refreshed_token.as_deref(), "Kimi").map_err(|_| failed())?;
    let expiry = match response.expires_in {
        None | Some(0.0) => *expires_at,
        Some(seconds) if seconds.is_finite() && seconds > 0.0 && seconds <= 31_536_000.0 => Some(
            crate::db::unix_millis()
                .checked_add((seconds * 1000.0) as i64)
                .ok_or_else(failed)?,
        ),
        _ => return Err(failed()),
    };
    let mut state = adapter_state.clone().ok_or_else(failed)?;
    if let Some(scope) = response.scope {
        optional_text(Some(&scope)).map_err(|_| failed())?;
        state["scope"] = Value::String(scope);
    }
    if let Some(token_type) = response.token_type {
        if !token_type.eq_ignore_ascii_case("bearer") {
            return Err(failed());
        }
        state["token_type"] = Value::String(token_type);
    }
    Ok(UpstreamCredential::OAuth {
        access_token: response.access_token,
        refresh_token: Some(refreshed_token.unwrap_or_else(|| refresh_token.clone())),
        expires_at: expiry,
        header: "authorization".to_owned(),
        prefix: "Bearer ".to_owned(),
        adapter_state: Some(state),
        proxy_url: credential.proxy().map(|(v, _)| v.to_owned()),
        proxy_network_scope: credential.proxy().map(|(_, scope)| scope),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_string_contains, header, method, path},
    };

    mod http1_request {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/http1_request.rs"
        ));
    }

    struct RecordingRequestGuard(AtomicBool);

    #[async_trait::async_trait]
    impl OAuthRefreshRequestGuard for RecordingRequestGuard {
        async fn mark_request_started(&self) -> Result<(), AppError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    fn credential(device_id: &str) -> UpstreamCredential {
        UpstreamCredential::OAuth {
            access_token: "fixture-access".to_owned(),
            refresh_token: Some("fixture-refresh".to_owned()),
            // Managed refresh must accept an already-expired access token.
            // Send-time traffic validation still fences this credential.
            expires_at: Some(1),
            header: "authorization".to_owned(),
            prefix: "Bearer ".to_owned(),
            adapter_state: Some(json!({
                "schema": SCHEMA,
                "device_id": device_id,
                "scope": "coding",
                "token_type": "Bearer"
            })),
            proxy_url: None,
            proxy_network_scope: None,
        }
    }

    fn with_proxy(mut credential: UpstreamCredential, proxy_url: String) -> UpstreamCredential {
        if let UpstreamCredential::OAuth {
            proxy_url: stored_url,
            proxy_network_scope,
            ..
        } = &mut credential
        {
            *stored_url = Some(proxy_url);
            *proxy_network_scope = Some(crate::network::OutboundScope::Private);
        }
        credential
    }

    fn native_document(expired: &str) -> Value {
        json!({
            "type": "kimi",
            "access_token": "native-fixture-access",
            "refresh_token": "native-fixture-refresh",
            "token_type": "Bearer",
            "scope": "coding",
            "device_id": "native-fixture-device",
            "expired": expired,
            "last_refresh": "2026-09-01T00:00:00Z",
            "disabled": false
        })
    }

    #[test]
    fn native_import_parsing_is_local_strict_and_preserves_expiry() {
        let mut document = native_document("2099-01-01T00:00:00Z");
        document["proxy_url"] = json!("socks5h://10.0.0.1:1080");
        let credential = credential_from_native_import(&document).unwrap();
        assert_eq!(
            credential.adapter_state().unwrap()["device_id"],
            "native-fixture-device"
        );
        assert_eq!(credential.expires_at(), Some(4_070_908_800_000));
        assert_eq!(native_import_config()["base_url"], BASE_URL);
        assert_eq!(
            credential.proxy(),
            Some((
                "socks5h://10.0.0.1:1080",
                crate::network::OutboundScope::Private
            ))
        );

        let mut disabled = document.clone();
        disabled["disabled"] = json!(true);
        assert!(credential_from_native_import(&disabled).is_err());
        let mut unknown = document;
        unknown["unexpected"] = json!("rejected");
        assert!(credential_from_native_import(&unknown).is_err());

        let mut local_dns_proxy = native_document("2099-01-01T00:00:00Z");
        local_dns_proxy["proxy_url"] = json!("socks5://10.0.0.1:1080");
        assert!(credential_from_native_import(&local_dns_proxy).is_err());
    }

    #[test]
    fn catalog_resolves_native_adapter_and_account_specific_headers() {
        let catalog = crate::provider::ProviderCatalog::builtins();
        let adapter = catalog
            .managed_oauth_adapter_for_driver(PROVIDER_DRIVER)
            .unwrap();
        assert_eq!(adapter.refresh_url(), TOKEN_ENDPOINT);
        assert!(!catalog.supports_direct_credential(PROVIDER_DRIVER, "oauth"));
        assert!(!catalog.supports_direct_credential(PROVIDER_DRIVER, "api_key"));
        for device in ["device-one", "device-two"] {
            let credential = credential(device);
            let request = apply_headers(reqwest::Client::new().get(BASE_URL), &credential)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(request.headers()["x-msh-device-id"], device);
            assert!(!request.headers().contains_key("authorization"));
        }
    }

    #[tokio::test]
    async fn refresh_keeps_device_and_rotates_only_returned_fields() {
        for rotate in [false, true] {
            let server = MockServer::start().await;
            let mut response = json!({"access_token": "next-access", "expires_in": 3600.5});
            if rotate {
                response["refresh_token"] = json!("next-refresh");
                response["scope"] = json!("coding-next");
            }
            Mock::given(method("POST"))
                .and(path("/token"))
                .and(header("x-msh-device-id", "fixture-device"))
                .and(header("content-type", "application/x-www-form-urlencoded"))
                .and(body_string_contains(format!("client_id={CLIENT_ID}")))
                .and(body_string_contains("grant_type=refresh_token"))
                .and(body_string_contains("refresh_token=fixture-refresh"))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&server)
                .await;
            let credential = credential("fixture-device");
            let result = refresh_at(
                &crate::build_http_client().unwrap(),
                &credential,
                true,
                &format!("{}/token", server.uri()),
                &crate::oauth::TEST_OAUTH_REFRESH_REQUEST_GUARD,
            )
            .await
            .unwrap();
            validate_credential(&result).unwrap();
            let value = serde_json::to_value(result).unwrap();
            assert_eq!(value["access_token"], "next-access");
            assert_eq!(
                value["refresh_token"],
                if rotate {
                    "next-refresh"
                } else {
                    "fixture-refresh"
                }
            );
            assert_eq!(
                value["adapter_state"]["scope"],
                if rotate { "coding-next" } else { "coding" }
            );
            assert_eq!(value["adapter_state"]["device_id"], "fixture-device");
            assert!(value["expires_at"].as_i64().unwrap() > crate::db::unix_millis());
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn signed_refresh_wire_keeps_device_and_pin_without_bearer_or_scope() {
        struct OnlyOnce(AtomicBool);
        #[async_trait::async_trait]
        impl OAuthRefreshRequestGuard for OnlyOnce {
            async fn mark_request_started(&self) -> Result<(), AppError> {
                if self.0.swap(true, Ordering::SeqCst) {
                    return Err(AppError::Conflict(
                        "fixture exchange already started".into(),
                    ));
                }
                Ok(())
            }
        }

        for rotated in [false, true] {
            let server = MockServer::start().await;
            let mut response = if rotated {
                json!({"access_token":"next-access","refresh_token":"next-refresh",
                    "expires_in":3600.5,"token_type":"Bearer","scope":"coding-next"})
            } else {
                json!({"access_token":"next-access","refresh_token":""})
            };
            // Zero TTL and a missing TTL use the same existing account expiry.
            if !rotated {
                response["expires_in"] = json!(0);
            }
            Mock::given(method("POST"))
                .and(path("/token"))
                .and(header("x-msh-device-id", "signed-device"))
                .and(header("x-fixture-signed-refresh", "chosen"))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&server)
                .await;
            let pin = json!({
                "package_id":"kimi-refresh-fixture", "recipe_id":"kimi-refresh-v1",
                "package_digest":format!("sha256:{}", "a".repeat(64)),
                "account_id":uuid::Uuid::new_v4()
            });
            let mut credential = credential("signed-device");
            let UpstreamCredential::OAuth {
                adapter_state: Some(state),
                ..
            } = &mut credential
            else {
                unreachable!()
            };
            state["refresh_binding"] = pin.clone();
            let endpoint = format!("{}/token", server.uri());
            let client = crate::build_http_client().unwrap();
            let guard = OnlyOnce(AtomicBool::new(false));
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert("x-fixture-signed-refresh", "chosen".parse().unwrap());
            let wire = RefreshWire {
                client_id: "selected-client",
                static_headers: Some(&headers),
            };
            let start = crate::db::unix_millis();
            let result = refresh_at_with_wire(&client, &credential, true, &endpoint, wire, &guard)
                .await
                .unwrap();
            assert!(
                refresh_at_with_wire(&client, &credential, true, &endpoint, wire, &guard)
                    .await
                    .is_err()
            );
            let value = serde_json::to_value(result).unwrap();
            assert_eq!(value["adapter_state"]["refresh_binding"], pin);
            assert_eq!(value["adapter_state"]["device_id"], "signed-device");
            assert_eq!(
                value["adapter_state"]["scope"],
                if rotated { "coding-next" } else { "coding" }
            );
            assert_eq!(
                value["refresh_token"],
                if rotated {
                    "next-refresh"
                } else {
                    "fixture-refresh"
                }
            );
            let expiry = value["expires_at"].as_i64().unwrap();
            if rotated {
                assert!(
                    (start + 3_600_500..=crate::db::unix_millis() + 3_600_500).contains(&expiry)
                );
            } else {
                assert_eq!(expiry, 1);
            }
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert!(!request.headers.contains_key("authorization"));
            assert!(!request.headers.contains_key("x-msh-platform"));
            assert_eq!(
                request.headers.get("content-type").unwrap(),
                "application/x-www-form-urlencoded"
            );
            assert_eq!(
                request.body.as_slice(),
                b"client_id=selected-client&grant_type=refresh_token&refresh_token=fixture-refresh"
            );
            server.verify().await;
        }
    }

    async fn assert_disconnected_refresh_is_not_replayed(status: Option<u16>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = attempts.clone();
        let (shutdown, shutdown_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            tokio::pin!(shutdown_rx);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        let request = http1_request::read_bounded_http1_request(&mut stream)
                            .await
                            .unwrap();
                        assert_eq!(request.method, "POST");
                        assert_eq!(request.path, "/token");
                        assert_eq!(
                            request.body,
                            format!(
                                "client_id={CLIENT_ID}&grant_type=refresh_token&refresh_token=fixture-refresh"
                            )
                            .into_bytes()
                        );
                        server_attempts.fetch_add(1, Ordering::SeqCst);
                        if let Some(status) = status {
                            stream.write_all(format!("HTTP/1.1 {status} OK\r\nContent-Length: 128\r\n\r\n{{").as_bytes()).await.unwrap();
                        }
                        drop(stream);
                    }
                }
            }
        });
        let guard = UnsentRequestGuard {
            started: AtomicBool::new(false),
            not_sent: AtomicBool::new(false),
        };
        let error = refresh_at(
            &crate::http_settings::tests::configured_timeout(100),
            &credential("fixture-device"),
            true,
            &format!("http://{address}/token"),
            &guard,
        )
        .await
        .unwrap_err();
        let AppError::OAuthRefresh(failure) = error else {
            panic!("expected typed network failure")
        };
        assert_eq!(failure.kind, OAuthRefreshFailureKind::Network);
        assert_eq!(failure.http_status, status);
        assert_eq!(
            failure.observation.unwrap().phase,
            if status.is_some() {
                OAuthRefreshPhase::ResponseBody
            } else {
                OAuthRefreshPhase::BeforeHeaders
            }
        );
        assert!(guard.started.load(Ordering::SeqCst));
        assert!(!guard.not_sent.load(Ordering::SeqCst));
        shutdown.send(()).unwrap();
        server.await.unwrap();
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "a possibly consumed refresh must not be replayed"
        );
    }

    #[tokio::test]
    async fn refresh_disconnects_before_and_after_headers_are_not_replayed() {
        assert_disconnected_refresh_is_not_replayed(None).await;
        assert_disconnected_refresh_is_not_replayed(Some(200)).await;
        assert_disconnected_refresh_is_not_replayed(Some(503)).await;
    }

    async fn assert_stalled_refresh_preserves_observed_status(status: Option<u16>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = attempts.clone();
        let (shutdown, shutdown_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut connections = Vec::new();
            tokio::pin!(shutdown_rx);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let (mut connection, _) = accepted.unwrap();
                        let request = http1_request::read_bounded_http1_request(&mut connection)
                            .await
                            .unwrap();
                        assert_eq!(request.method, "POST");
                        assert_eq!(request.path, "/token");
                        assert_eq!(request.body, format!(
                            "client_id={CLIENT_ID}&grant_type=refresh_token&refresh_token=fixture-refresh"
                        ).into_bytes());
                        server_attempts.fetch_add(1, Ordering::SeqCst);
                        if let Some(status) = status {
                            connection.write_all(format!(
                                "HTTP/1.1 {status} OK\r\nContent-Length: 128\r\n\r\n{{"
                            ).as_bytes()).await.unwrap();
                        }
                        connections.push(connection);
                    }
                }
            }
        });
        let guard = UnsentRequestGuard {
            started: AtomicBool::new(false),
            not_sent: AtomicBool::new(false),
        };
        let error = refresh_at(
            &crate::http_settings::tests::configured_timeout(100),
            &credential("fixture-device"),
            true,
            &format!("http://{address}/token"),
            &guard,
        )
        .await
        .unwrap_err();
        shutdown.send(()).unwrap();
        server.await.unwrap();
        let AppError::OAuthRefresh(failure) = error else {
            panic!("expected a classified refresh failure");
        };
        assert_eq!(failure.http_status, status);
        let observation = failure.observation.unwrap();
        assert_eq!(
            observation.phase,
            if status.is_some() {
                OAuthRefreshPhase::ResponseBody
            } else {
                OAuthRefreshPhase::BeforeHeaders
            }
        );
        assert_eq!(observation.budget_ms, 0);
        assert!(!observation.connector_failure);
        assert!(matches!(
            failure.kind,
            OAuthRefreshFailureKind::Timeout | OAuthRefreshFailureKind::Network
        ));
        assert!(!failure.requires_reauthorization());
        assert!(guard.started.load(Ordering::SeqCst));
        assert!(!guard.not_sent.load(Ordering::SeqCst));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn refresh_timeout_before_headers_preserves_status_without_replay() {
        assert_stalled_refresh_preserves_observed_status(None).await;
    }

    #[tokio::test]
    async fn shorter_client_timeout_is_not_reported_as_the_operation_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/token", listener.local_addr().unwrap());
        let (release, released) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = http1_request::read_bounded_http1_request(&mut socket)
                .await
                .unwrap();
            assert_eq!(request.method, "POST");
            let _ = released.await;
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .read_timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let guard = UnsentRequestGuard {
            started: AtomicBool::new(false),
            not_sent: AtomicBool::new(false),
        };
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            refresh_with_client(&client, &credential("fixture-device"), &endpoint, &guard),
        )
        .await
        .unwrap()
        .unwrap_err();
        release.send(()).unwrap();
        server.await.unwrap();
        let AppError::OAuthRefresh(failure) = error else {
            panic!("expected classified refresh failure");
        };
        let observation = failure.observation.unwrap();
        assert_eq!(failure.kind, OAuthRefreshFailureKind::Timeout);
        assert_eq!(observation.phase, OAuthRefreshPhase::BeforeHeaders);
        assert!(observation.elapsed_ms >= 100);
        assert!(observation.elapsed_ms < 120_000);
        assert_eq!(observation.budget_ms, 0);
        assert_eq!(
            observation.timeout_source,
            Some(OAuthRefreshTimeoutSource::HttpClient)
        );
        assert!(!observation.connector_failure);
        assert!(guard.started.load(Ordering::SeqCst));
        assert!(!guard.not_sent.load(Ordering::SeqCst));
        assert!(!failure.requires_reauthorization());
    }

    #[tokio::test]
    async fn refresh_timeout_after_headers_preserves_status_without_replay() {
        assert_stalled_refresh_preserves_observed_status(Some(200)).await;
        assert_stalled_refresh_preserves_observed_status(Some(503)).await;
        assert_stalled_refresh_preserves_observed_status(Some(401)).await;
    }

    #[tokio::test]
    async fn refresh_accepts_a_complete_rotated_result_after_the_old_ten_second_cutoff() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(body_string_contains("refresh_token=fixture-refresh"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(11))
                    .set_body_json(json!({
                        "access_token": "delayed-access",
                        "refresh_token": "delayed-refresh",
                        "expires_in": 900
                    })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let guard = RecordingRequestGuard(AtomicBool::new(false));
        let result = refresh_at(
            &crate::build_http_client().unwrap(),
            &credential("fixture-device"),
            true,
            &format!("{}/token", server.uri()),
            &guard,
        )
        .await
        .unwrap();
        let result = serde_json::to_value(result).unwrap();
        assert_eq!(result["access_token"], "delayed-access");
        assert_eq!(result["refresh_token"], "delayed-refresh");
        assert!(guard.0.load(Ordering::SeqCst));
        server.verify().await;
    }

    #[tokio::test]
    async fn refresh_slow_body_is_durably_installed_once_without_another_post() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server =
            tokio::spawn(async move {
                let (mut connection, _) = listener.accept().await.unwrap();
                let request = http1_request::read_bounded_http1_request(&mut connection)
                    .await
                    .unwrap();
                assert_eq!(request.method, "POST");
                assert_eq!(request.path, "/token");
                assert_eq!(request.body, format!(
                "client_id={CLIENT_ID}&grant_type=refresh_token&refresh_token=fixture-refresh"
            ).into_bytes());
                let body = serde_json::to_vec(&json!({
                    "access_token": "slow-body-access",
                    "refresh_token": "slow-body-refresh",
                    "expires_in": 900
                }))
                .unwrap();
                connection
                    .write_all(
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len())
                            .as_bytes(),
                    )
                    .await
                    .unwrap();
                connection.write_all(&body[..1]).await.unwrap();
                tokio::time::sleep(Duration::from_secs(11)).await;
                connection.write_all(&body[1..]).await.unwrap();
            });
        let directory = tempfile::tempdir().unwrap();
        let database = crate::db::Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("kimi-slow-body.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        let pepper = b"kimi-slow-body-fixture-pepper";
        let account = database
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: "kimi-slow-body".into(),
                    name: "Kimi slow body".into(),
                    driver: PROVIDER_DRIVER.into(),
                    config: native_import_config(),
                    credential: credential("fixture-device"),
                    oauth_session_id: Some(uuid::Uuid::now_v7()),
                    oauth_driver: Some(PROVIDER_DRIVER.into()),
                    oauth_refresh_url: Some(TOKEN_ENDPOINT.into()),
                },
                pepper,
            )
            .await
            .unwrap();
        database
            .claim_upstream_oauth_refresh(account.id, "slow-body-refresh", pepper)
            .await
            .unwrap();
        let guard = crate::oauth::DurableOAuthRefreshRequestGuard::new(
            &database,
            account.id,
            "slow-body-refresh",
            1,
        );
        let received = refresh_at(
            &crate::build_http_client().unwrap(),
            &credential("fixture-device"),
            true,
            &format!("http://{address}/token"),
            &guard,
        )
        .await
        .unwrap();
        server.await.unwrap();
        let saved = database
            .finish_upstream_oauth_refresh(account.id, received, "slow-body-refresh", pepper)
            .await
            .unwrap();
        assert_eq!(saved.credential_generation, 2);
        let (_, stored) = database
            .upstream_account_with_credential(account.id, pepper)
            .await
            .unwrap();
        let stored = serde_json::to_value(stored).unwrap();
        assert_eq!(stored["access_token"], "slow-body-access");
        assert_eq!(stored["refresh_token"], "slow-body-refresh");
        let replay = database
            .claim_upstream_oauth_refresh(account.id, "slow-body-refresh", pepper)
            .await
            .unwrap();
        let crate::db::ClaimUpstreamOAuthRefreshResult::Replay(replay) = replay else {
            panic!("saved refresh must replay locally without another POST");
        };
        assert_eq!(replay.credential_generation, 2);
    }

    struct UnsentRequestGuard {
        started: AtomicBool,
        not_sent: AtomicBool,
    }

    #[async_trait::async_trait]
    impl OAuthRefreshRequestGuard for UnsentRequestGuard {
        async fn mark_request_started(&self) -> Result<(), AppError> {
            self.started.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn mark_request_not_sent(&self, error: &reqwest::Error) -> Result<(), AppError> {
            assert!(error.is_connect());
            assert!(self.started.load(Ordering::SeqCst));
            self.not_sent.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn refresh_connector_failure_releases_only_proven_unsent_fence() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = proxy.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = proxy.accept().await.unwrap();
            let mut greeting = [0_u8; 3];
            socket.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, [5, 1, 0]);
            socket.write_all(&[5, 255]).await.unwrap();
        });
        let guard = UnsentRequestGuard {
            started: AtomicBool::new(false),
            not_sent: AtomicBool::new(false),
        };
        let proxy_url = format!("socks5h://{address}");
        let client = crate::build_no_retry_http_client(Some(&proxy_url), &[]).unwrap();
        let result = refresh_with_client(
            &client,
            &with_proxy(credential("fixture-device"), proxy_url),
            "https://kimi-refresh.test/token",
            &guard,
        )
        .await;
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(AppError::OAuthRefresh(_))));
        assert!(guard.started.load(Ordering::SeqCst));
        assert!(guard.not_sent.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn refresh_request_uses_socks5h_remote_dns_and_preserves_account_proxy() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(header("x-msh-device-id", "fixture-device"))
            .and(header("content-type", "application/x-www-form-urlencoded"))
            .and(body_string_contains(format!("client_id={CLIENT_ID}")))
            .and(body_string_contains("grant_type=refresh_token"))
            .and(body_string_contains("refresh_token=fixture-refresh"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("connection", "close")
                    .set_body_json(json!({
                        "access_token": "proxy-refreshed-access",
                        "refresh_token": "proxy-refreshed-token",
                        "expires_in": 3600,
                        "token_type": "Bearer"
                    })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let target_address = *server.address();
        let proxy = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut greeting = [0_u8; 2];
            client.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting[0], 5);
            let mut methods = vec![0_u8; usize::from(greeting[1])];
            client.read_exact(&mut methods).await.unwrap();
            assert!(methods.contains(&0));
            client.write_all(&[5, 0]).await.unwrap();

            let mut request = [0_u8; 4];
            client.read_exact(&mut request).await.unwrap();
            assert_eq!(&request, &[5, 1, 0, 3]);
            let mut hostname_length = [0_u8; 1];
            client.read_exact(&mut hostname_length).await.unwrap();
            let mut hostname = vec![0_u8; usize::from(hostname_length[0])];
            client.read_exact(&mut hostname).await.unwrap();
            assert_eq!(hostname, b"kimi-refresh.test");
            let mut port = [0_u8; 2];
            client.read_exact(&mut port).await.unwrap();
            assert_eq!(u16::from_be_bytes(port), target_address.port());

            let mut upstream = TcpStream::connect(target_address).await.unwrap();
            client
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            tokio::io::copy_bidirectional(&mut client, &mut upstream)
                .await
                .unwrap();
        });

        let proxy_url = format!("socks5h://{proxy_address}");
        let current = with_proxy(credential("fixture-device"), proxy_url.clone());
        // The production network layer passes the same account proxy URL to
        // `reqwest::Proxy::all` after validating the fixed Kimi destination.
        // Keep this hostname absent from local DNS so this request can succeed
        // only when the SOCKS5H client sends the original name to the proxy.
        let client = crate::build_no_retry_http_client(Some(&proxy_url), &[]).unwrap();
        let refreshed = refresh_with_client(
            &client,
            &current,
            &format!("http://kimi-refresh.test:{}/token", target_address.port()),
            &crate::oauth::TEST_OAUTH_REFRESH_REQUEST_GUARD,
        )
        .await
        .unwrap();
        let rendered = serde_json::to_value(refreshed).unwrap();
        assert_eq!(rendered["access_token"], "proxy-refreshed-access");
        assert_eq!(rendered["refresh_token"], "proxy-refreshed-token");
        assert_eq!(rendered["adapter_state"]["device_id"], "fixture-device");
        assert_eq!(rendered["proxy_url"], proxy_url);
        assert_eq!(rendered["proxy_network_scope"], "private");
        tokio::time::timeout(Duration::from_secs(2), proxy)
            .await
            .unwrap()
            .unwrap();
        server.verify().await;
    }

    #[tokio::test]
    async fn invalid_refresh_proxy_fails_before_the_request_fence() {
        let current = with_proxy(
            credential("fixture-device"),
            "socks5h://8.8.8.8:1080".to_owned(),
        );
        let guard = RecordingRequestGuard(AtomicBool::new(false));
        let error = refresh_at(
            &crate::build_http_client().unwrap(),
            &current,
            true,
            "http://localhost:9/token",
            &guard,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, AppError::OAuthRefresh(failure) if failure.kind == OAuthRefreshFailureKind::Configuration)
        );
        assert!(!guard.0.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn refresh_failures_do_not_echo_remote_secrets() {
        for (status, response) in [
            (401, json!({"error": "fixture-refresh"})),
            (200, json!({"access_token": "", "expires_in": 3600})),
            (
                200,
                json!({"access_token": "remote-secret", "expires_in": -1}),
            ),
            (
                200,
                json!({"access_token": "remote-secret", "token_type": "Basic"}),
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_json(response))
                .mount(&server)
                .await;
            let credential = credential("fixture-device");
            let error = refresh_at(
                &crate::build_http_client().unwrap(),
                &credential,
                true,
                &format!("{}/token", server.uri()),
                &crate::oauth::TEST_OAUTH_REFRESH_REQUEST_GUARD,
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(!error.contains("fixture-refresh"));
            assert!(!error.contains("remote-secret"));
        }
    }

    #[test]
    fn refresh_rejection_only_recognizes_explicit_allowlisted_codes() {
        for (status, response, expected) in [
            (
                400,
                json!({"error":"invalid_grant","error_description":"remote-fixture-secret"}),
                OAuthRefreshFailureKind::InvalidGrant,
            ),
            (
                401,
                json!({"error":"refresh_revoked"}),
                OAuthRefreshFailureKind::RefreshRevoked,
            ),
            (
                400,
                json!({"error":"invalid_refresh_token"}),
                OAuthRefreshFailureKind::InvalidRefreshToken,
            ),
            (
                401,
                json!({"error":"remote-fixture-secret"}),
                OAuthRefreshFailureKind::HttpRejected,
            ),
            (
                403,
                json!({"error_description":"invalid_grant"}),
                OAuthRefreshFailureKind::HttpRejected,
            ),
            (
                503,
                json!({"error":"temporarily_unavailable"}),
                OAuthRefreshFailureKind::HttpRejected,
            ),
        ] {
            let error = super::super::super::refresh_exchange::rejected(
                status,
                &serde_json::to_vec(&response).unwrap(),
            );
            assert!(!error.to_string().contains("remote-fixture-secret"));
            assert!(!format!("{error:?}").contains("remote-fixture-secret"));
            let AppError::OAuthRefresh(failure) = error else {
                panic!("expected a typed refresh failure");
            };
            assert_eq!(failure.kind, expected);
            assert_eq!(failure.http_status, Some(status));
        }
    }
    #[tokio::test]
    async fn transient_kimi_rejection_is_not_replayed_with_the_same_token() {
        struct CountFence(AtomicUsize);
        #[async_trait::async_trait]
        impl OAuthRefreshRequestGuard for CountFence {
            async fn mark_request_started(&self) -> Result<(), AppError> {
                assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 0);
                Ok(())
            }
        }
        let server = MockServer::start().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=fixture-refresh"))
            .respond_with(move |_: &wiremock::Request| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503).insert_header("Retry-After", "60").set_body_json(json!({"error":"temporarily_unavailable"}))
                } else {
                    ResponseTemplate::new(200).set_body_json(json!({
                        "access_token":"retry-access", "refresh_token":"retry-refresh", "expires_in":600
                    }))
                }
            }).expect(1).mount(&server).await;
        let guard = CountFence(AtomicUsize::new(0));
        let result = refresh_at(
            &crate::build_http_client().unwrap(),
            &credential("fixture-device"),
            true,
            &format!("{}/token", server.uri()),
            &guard,
        )
        .await;
        let Err(AppError::OAuthRefresh(failure)) = result else {
            panic!("typed rejection required");
        };
        assert_eq!(failure.kind, OAuthRefreshFailureKind::HttpRejected);
        assert_eq!(failure.http_status, Some(503));
        assert_eq!(guard.0.load(Ordering::SeqCst), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        server.verify().await;
    }

    #[tokio::test]
    async fn refresh_responses_never_trigger_another_exchange() {
        for (status, attempts) in [(401, 1), (403, 1), (400, 1), (200, 1), (429, 1), (503, 1)] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(status).set_body_json(json!({"error":"rejected"})),
                )
                .expect(attempts)
                .mount(&server)
                .await;
            let error = refresh_at(
                &crate::build_http_client().unwrap(),
                &credential("fixture-device"),
                true,
                &format!("{}/token", server.uri()),
                &crate::oauth::TEST_OAUTH_REFRESH_REQUEST_GUARD,
            )
            .await
            .unwrap_err();
            let AppError::OAuthRefresh(failure) = error else {
                panic!("typed refresh failure required")
            };
            assert_eq!(failure.http_status, Some(status));
            assert!(!failure.requires_reauthorization());
            server.verify().await;
        }
    }
}
