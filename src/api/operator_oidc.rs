//! Operator console OIDC.
//!
//! The browser navigates to the configured identity provider. This process
//! exchanges the authorization code, checks the identity token, and stores a
//! signed HttpOnly session. Management routes accept that session as a global
//! operator with the scopes needed to list tenants, manage upstream accounts
//! and start reauthorization. A presented bearer credential still wins, so an
//! explicit service credential is never upgraded by the cookie.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::{
    Json,
    extract::{RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::{
    AppState,
    config::{Config, OperatorOidcConfig, operator_oidc_origin},
    model::AuthenticatedService,
};

const SESSION_COOKIE: &str = "mtc_operator_oidc";
const TXN_COOKIE: &str = "mtc_operator_oidc_txn";
const SESSION_SECONDS: u64 = 12 * 60 * 60;
const TXN_SECONDS: u64 = 10 * 60;
const OPERATOR_SCOPES: &[&str] = &[
    "tenants:read",
    "providers:read",
    "providers:write",
    "oauth:write",
];

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct SessionClaims {
    sub: String,
    exp: u64,
}

#[derive(Serialize, Deserialize)]
struct TransactionClaims {
    state: String,
    nonce: String,
    verifier: String,
    exp: u64,
}

#[derive(Deserialize)]
struct DiscoveryDocument {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}

#[derive(Deserialize)]
struct IdentityClaims {
    sub: String,
    nonce: String,
}

struct ProviderEndpoints {
    authorization: String,
    token: String,
    jwks: String,
    issuer: String,
}

pub(super) async fn session(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let authenticated = service_from_session(&headers, &state.config).is_some();
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(json!({
            "authenticated": authenticated,
            "oidc_enabled": state.config.operator_oidc.is_some(),
        })),
    )
        .into_response()
}

pub(super) async fn login(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let Some(oidc) = state.config.operator_oidc.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(redirect_uri) = resolve_redirect_uri(&oidc, &headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let endpoints = match provider_endpoints(&oidc).await {
        Ok(endpoints) => endpoints,
        Err(()) => return StatusCode::BAD_GATEWAY.into_response(),
    };
    let state_value = random_token();
    let nonce = random_token();
    let verifier = random_token();
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let Ok(location) = authorize_url(
        &endpoints.authorization,
        &oidc.client_id,
        &redirect_uri,
        &state_value,
        &nonce,
        &challenge,
    ) else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let exp = now_seconds().saturating_add(TXN_SECONDS);
    let Ok(txn) = seal(
        state.config.key_pepper.as_bytes(),
        &TransactionClaims {
            state: state_value,
            nonce,
            verifier,
            exp,
        },
    ) else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    redirect_with_cookies(
        &location,
        &[set_cookie(
            TXN_COOKIE,
            &txn,
            TXN_SECONDS,
            redirect_uri.starts_with("https://"),
            "/internal/v1/operator/oidc",
        )],
    )
}

pub(super) async fn callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let query = callback_query(if raw.is_empty() { None } else { Some(&raw) });
    let failed = || Redirect::to("/operator?oidc=failed").into_response();
    if query.error.is_some() {
        return failed();
    }
    let Some(oidc) = state.config.operator_oidc.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (Some(code), Some(returned_state)) = (query.code, query.state) else {
        return failed();
    };
    if code.len() > 2048
        || returned_state.len() > 512
        || code
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return failed();
    }
    let Some(redirect_uri) = resolve_redirect_uri(&oidc, &headers) else {
        return failed();
    };
    let Some(transaction) = cookie(&headers, TXN_COOKIE).and_then(|value| {
        open::<TransactionClaims>(state.config.key_pepper.as_bytes(), value).ok()
    }) else {
        return failed();
    };
    if transaction.exp + 30 < now_seconds() || transaction.state != returned_state {
        return failed();
    }
    let endpoints = match provider_endpoints(&oidc).await {
        Ok(endpoints) => endpoints,
        Err(()) => return failed(),
    };
    let subject = match exchange_identity(
        &oidc,
        &endpoints,
        &redirect_uri,
        &code,
        &transaction.verifier,
        &transaction.nonce,
    )
    .await
    {
        Ok(subject) => subject,
        Err(()) => return failed(),
    };
    let exp = now_seconds().saturating_add(SESSION_SECONDS);
    let Ok(session_value) = seal(
        state.config.key_pepper.as_bytes(),
        &SessionClaims { sub: subject, exp },
    ) else {
        return failed();
    };
    let secure = redirect_uri.starts_with("https://");
    redirect_with_cookies(
        "/operator",
        &[
            set_cookie(SESSION_COOKIE, &session_value, SESSION_SECONDS, secure, "/"),
            set_cookie(TXN_COOKIE, "", 0, secure, "/internal/v1/operator/oidc"),
        ],
    )
}

pub(super) async fn logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let secure = state.config.operator_oidc.as_ref().is_some_and(|oidc| {
        oidc.redirect_uri
            .as_deref()
            .is_some_and(|uri| uri.starts_with("https://"))
            || headers
                .get("x-forwarded-proto")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| {
                    value
                        .split(',')
                        .next()
                        .is_some_and(|item| item.trim() == "https")
                })
    });
    (
        StatusCode::NO_CONTENT,
        [(
            header::SET_COOKIE,
            HeaderValue::from_str(&set_cookie(SESSION_COOKIE, "", 0, secure, "/")).unwrap_or(
                HeaderValue::from_static("mtc_operator_oidc=; Max-Age=0; Path=/; HttpOnly"),
            ),
        )],
    )
        .into_response()
}

pub(super) fn service_from_session(
    headers: &HeaderMap,
    config: &Config,
) -> Option<AuthenticatedService> {
    // A caller that supplied Authorization already chose a credential. Do not
    // let a session cookie replace a missing or rejected bearer.
    if headers.contains_key(header::AUTHORIZATION) {
        return None;
    }
    let oidc = config.operator_oidc.as_ref()?;
    let _ = oidc;
    let claims = open::<SessionClaims>(
        config.key_pepper.as_bytes(),
        cookie(headers, SESSION_COOKIE)?,
    )
    .ok()?;
    if claims.exp + 30 < now_seconds() || !safe_subject(&claims.sub) {
        return None;
    }
    Some(AuthenticatedService {
        service_id: None,
        credential_generation: None,
        scopes: OPERATOR_SCOPES
            .iter()
            .map(|scope| (*scope).to_owned())
            .collect(),
        tenant_external_id: None,
    })
}

fn endpoint_on_identity_origin(oidc: &OperatorOidcConfig, endpoint: &str) -> bool {
    operator_oidc_origin(endpoint, oidc.allow_http_loopback)
        .ok()
        .as_deref()
        == Some(oidc.identity_origin.as_str())
}

fn authorize_url(
    endpoint: &str,
    client_id: &str,
    redirect_uri: &str,
    state: &str,
    nonce: &str,
    challenge: &str,
) -> Result<String, ()> {
    let mut url = url::Url::parse(endpoint).map_err(|_| ())?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", client_id)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("scope", "openid")
        .append_pair("state", state)
        .append_pair("nonce", nonce)
        .append_pair("code_challenge", challenge)
        .append_pair("code_challenge_method", "S256");
    let value = url.to_string();
    if value.contains("client_secret") {
        return Err(());
    }
    Ok(value)
}

fn resolve_redirect_uri(oidc: &OperatorOidcConfig, headers: &HeaderMap) -> Option<String> {
    if let Some(uri) = &oidc.redirect_uri {
        return Some(uri.clone());
    }
    let origin = public_origin(headers, oidc.allow_http_loopback)?;
    Some(format!("{origin}/internal/v1/operator/oidc/callback"))
}

fn public_origin(headers: &HeaderMap, allow_http_loopback: bool) -> Option<String> {
    let host =
        first_header(headers, "x-forwarded-host").or_else(|| first_header(headers, "host"))?;
    if !host.chars().all(|character| {
        character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | ':' | '[' | ']')
    }) || host.contains("..")
        || host.len() > 255
    {
        return None;
    }
    let proto = first_header(headers, "x-forwarded-proto");
    let scheme = match proto {
        Some("https") => "https",
        Some("http") if allow_http_loopback => "http",
        None if allow_http_loopback
            && (host.starts_with("127.0.0.1") || host.starts_with("localhost")) =>
        {
            "http"
        }
        None => "https",
        _ => return None,
    };
    let candidate = format!("{scheme}://{host}");
    operator_oidc_origin(&candidate, allow_http_loopback)
        .ok()
        .filter(|origin| origin == &candidate)
}

async fn provider_endpoints(oidc: &OperatorOidcConfig) -> Result<ProviderEndpoints, ()> {
    if let (Some(authorization), Some(token), Some(jwks)) = (
        oidc.authorization_endpoint.clone(),
        oidc.token_endpoint.clone(),
        oidc.jwks_uri.clone(),
    ) {
        return Ok(ProviderEndpoints {
            authorization,
            token,
            jwks,
            issuer: oidc.issuer.clone(),
        });
    }
    let discovery_url = format!(
        "{}/.well-known/openid-configuration",
        oidc.issuer.trim_end_matches('/')
    );
    let document: DiscoveryDocument = get_json(&discovery_url).await?;
    let configured = oidc.issuer.trim_end_matches('/');
    let discovered = document.issuer.trim_end_matches('/');
    if discovered != configured {
        return Err(());
    }
    for endpoint in [
        &document.authorization_endpoint,
        &document.token_endpoint,
        &document.jwks_uri,
    ] {
        if !endpoint_on_identity_origin(oidc, endpoint) {
            return Err(());
        }
    }
    Ok(ProviderEndpoints {
        authorization: document.authorization_endpoint,
        token: document.token_endpoint,
        jwks: document.jwks_uri,
        issuer: document.issuer,
    })
}

async fn exchange_identity(
    oidc: &OperatorOidcConfig,
    endpoints: &ProviderEndpoints,
    redirect_uri: &str,
    code: &str,
    verifier: &str,
    nonce: &str,
) -> Result<String, ()> {
    let client = oidc_http()?;
    let mut body = url::form_urlencoded::Serializer::new(String::new());
    body.append_pair("grant_type", "authorization_code");
    body.append_pair("code", code);
    body.append_pair("redirect_uri", redirect_uri);
    body.append_pair("client_id", &oidc.client_id);
    body.append_pair("code_verifier", verifier);
    if let Some(secret) = &oidc.client_secret {
        body.append_pair("client_secret", secret);
    }
    let response = client
        .post(&endpoints.token)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(body.finish())
        .send()
        .await
        .map_err(|_| ())?;
    if !response.status().is_success() {
        return Err(());
    }
    let body = response.bytes().await.map_err(|_| ())?;
    if body.len() > 65_536 {
        return Err(());
    }
    let token: TokenResponse = serde_json::from_slice(&body).map_err(|_| ())?;
    verify_identity(&client, endpoints, &oidc.client_id, &token.id_token, nonce).await
}

async fn verify_identity(
    client: &reqwest::Client,
    endpoints: &ProviderEndpoints,
    client_id: &str,
    id_token: &str,
    nonce: &str,
) -> Result<String, ()> {
    if id_token.len() > 16_384 {
        return Err(());
    }
    let header = decode_header(id_token).map_err(|_| ())?;
    if header.alg != Algorithm::RS256 {
        return Err(());
    }
    let kid = header.kid.ok_or(())?;
    let response = client.get(&endpoints.jwks).send().await.map_err(|_| ())?;
    if !response.status().is_success() {
        return Err(());
    }
    let body = response.bytes().await.map_err(|_| ())?;
    if body.len() > 65_536 {
        return Err(());
    }
    let jwks: JwkSet = serde_json::from_slice(&body).map_err(|_| ())?;
    let jwk = jwks.find(&kid).ok_or(())?;
    let key = DecodingKey::from_jwk(jwk).map_err(|_| ())?;
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_audience(&[client_id]);
    validation.set_issuer(&[&endpoints.issuer]);
    validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
    let token = decode::<IdentityClaims>(id_token, &key, &validation).map_err(|_| ())?;
    if token.claims.nonce != nonce || !safe_subject(&token.claims.sub) {
        return Err(());
    }
    Ok(token.claims.sub)
}

fn oidc_http() -> Result<reqwest::Client, ()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| ())
}

async fn get_json<T: for<'de> Deserialize<'de>>(url: &str) -> Result<T, ()> {
    let response = oidc_http()?.get(url).send().await.map_err(|_| ())?;
    if !response.status().is_success() {
        return Err(());
    }
    let body = response.bytes().await.map_err(|_| ())?;
    if body.len() > 65_536 {
        return Err(());
    }
    serde_json::from_slice(&body).map_err(|_| ())
}

fn seal(pepper: &[u8], payload: &impl Serialize) -> Result<String, ()> {
    let body = serde_json::to_vec(payload).map_err(|_| ())?;
    if body.len() > 2048 {
        return Err(());
    }
    let mut mac = HmacSha256::new_from_slice(pepper).map_err(|_| ())?;
    mac.update(&body);
    let tag = mac.finalize().into_bytes();
    Ok(format!(
        "v1.{}.{}",
        URL_SAFE_NO_PAD.encode(body),
        URL_SAFE_NO_PAD.encode(tag)
    ))
}

fn open<T: for<'de> Deserialize<'de>>(pepper: &[u8], token: &str) -> Result<T, ()> {
    if token.len() > 4096 {
        return Err(());
    }
    let mut parts = token.split('.');
    let version = parts.next();
    let body = parts.next().ok_or(())?;
    let tag = parts.next().ok_or(())?;
    if version != Some("v1") || parts.next().is_some() {
        return Err(());
    }
    let body = URL_SAFE_NO_PAD.decode(body).map_err(|_| ())?;
    let tag = URL_SAFE_NO_PAD.decode(tag).map_err(|_| ())?;
    if body.len() > 2048 {
        return Err(());
    }
    let mut mac = HmacSha256::new_from_slice(pepper).map_err(|_| ())?;
    mac.update(&body);
    mac.verify_slice(&tag).map_err(|_| ())?;
    serde_json::from_slice(&body).map_err(|_| ())
}

fn callback_query(raw: Option<&str>) -> CallbackQuery {
    let mut query = CallbackQuery {
        code: None,
        state: None,
        error: None,
    };
    let Some(raw) = raw else {
        return query;
    };
    for (key, value) in url::form_urlencoded::parse(raw.as_bytes()) {
        let slot = match key.as_ref() {
            "code" => &mut query.code,
            "state" => &mut query.state,
            "error" => &mut query.error,
            _ => continue,
        };
        *slot = Some(value.into_owned());
    }
    query
}

fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';').find_map(|part| {
        let (key, value) = part.trim().split_once('=')?;
        (key == name).then_some(value)
    })
}

fn set_cookie(name: &str, value: &str, max_age: u64, secure: bool, path: &str) -> String {
    format!(
        "{name}={value}; HttpOnly; SameSite=Lax; Path={path}; Max-Age={max_age}{}",
        if secure { "; Secure" } else { "" }
    )
}

fn redirect_with_cookies(location: &str, cookies: &[String]) -> Response {
    let mut response = Redirect::temporary(location).into_response();
    let headers = response.headers_mut();
    for cookie in cookies {
        if let Ok(value) = HeaderValue::from_str(cookie) {
            headers.append(header::SET_COOKIE, value);
        }
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn first_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn random_token() -> String {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).expect("operating system random source");
    URL_SAFE_NO_PAD.encode(bytes)
}

fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn safe_subject(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
}

pub(super) fn content_security_policy(identity_origin: Option<&str>) -> String {
    let extra = identity_origin
        .filter(|origin| {
            operator_oidc_origin(origin, false).ok().as_deref() == Some(*origin)
                || operator_oidc_origin(origin, true).ok().as_deref() == Some(*origin)
        })
        .map(|origin| format!(" {origin}"))
        .unwrap_or_default();
    format!(
        "default-src 'none'; script-src 'self' 'sha256-XON9Vo1xKu4g0Ro9kQujwC0clU/XLRu/4dTJ6h2ZH0c='; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'{extra}; font-src 'self'; form-action 'self'{extra}; frame-ancestors 'none'; base-uri 'none'; object-src 'none'"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(secret: Option<&str>) -> OperatorOidcConfig {
        OperatorOidcConfig {
            issuer: "https://auth.onetwo.website/application/o/operator".to_owned(),
            identity_origin: "https://auth.onetwo.website".to_owned(),
            client_id: "operator-client".to_owned(),
            client_secret: secret.map(str::to_owned),
            redirect_uri: Some(
                "https://token-operator.k3s.onetwo.website/internal/v1/operator/oidc/callback"
                    .to_owned(),
            ),
            authorization_endpoint: Some(
                "https://auth.onetwo.website/application/o/authorize/".to_owned(),
            ),
            token_endpoint: Some("https://auth.onetwo.website/application/o/token/".to_owned()),
            jwks_uri: Some("https://auth.onetwo.website/application/o/operator/jwks/".to_owned()),
            allow_http_loopback: false,
        }
    }

    #[test]
    fn authorize_url_uses_the_identity_endpoint_and_omits_the_client_secret() {
        let url = authorize_url(
            "https://auth.onetwo.website/application/o/authorize/",
            "operator-client",
            "https://token-operator.k3s.onetwo.website/internal/v1/operator/oidc/callback",
            "state-value",
            "nonce-value",
            "challenge-value",
        )
        .expect("authorize url");
        assert!(url.starts_with("https://auth.onetwo.website/application/o/authorize/?"));
        assert!(url.contains("client_id=operator-client"));
        assert!(url.contains("code_challenge=challenge-value"));
        assert!(url.contains("code_challenge_method=S256"));
        assert!(!url.contains("client_secret"));
        assert!(!url.contains("test-client-secret"));
    }

    #[test]
    fn signed_session_is_a_global_operator_for_upstream_and_reauthorization() {
        let pepper = b"test-pepper-must-have-at-least-32-bytes";
        let token = seal(
            pepper,
            &SessionClaims {
                sub: "operator-subject".to_owned(),
                exp: now_seconds().saturating_add(60),
            },
        )
        .expect("session");
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{SESSION_COOKIE}={token}")).expect("cookie"),
        );
        let mut configuration = Config::for_test("sqlite::memory:".to_owned());
        configuration.operator_oidc = Some(config(Some("test-client-secret")));
        configuration.key_pepper = String::from_utf8(pepper.to_vec()).expect("pepper");
        let service = service_from_session(&headers, &configuration).expect("session service");
        assert!(service.tenant_external_id.is_none());
        assert!(service.allows("providers:write"));
        assert!(service.allows("oauth:write"));
        assert!(service.allows("providers:read"));
        assert!(service.allows("tenants:read"));
        assert!(!service.allows("plugins:write"));
        let mut tampered = token.clone();
        tampered.push('a');
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{SESSION_COOKIE}={tampered}")).expect("cookie"),
        );
        assert!(service_from_session(&headers, &configuration).is_none());
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer service-credential"),
        );
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{SESSION_COOKIE}={token}")).expect("cookie"),
        );
        assert!(service_from_session(&headers, &configuration).is_none());
    }

    #[test]
    fn content_security_policy_allows_only_the_configured_identity_origin() {
        let policy = content_security_policy(Some("https://auth.onetwo.website"));
        assert!(policy.contains("connect-src 'self' https://auth.onetwo.website;"));
        assert!(policy.contains("form-action 'self' https://auth.onetwo.website;"));
        assert_eq!(
            content_security_policy(None),
            content_security_policy(Some("https://user:secret@auth.onetwo.website"))
        );
        assert!(!content_security_policy(Some("javascript:alert(1)")).contains("javascript"));
    }

    #[test]
    fn discovery_endpoints_must_stay_on_the_identity_origin() {
        let oidc = config(None);
        assert!(endpoint_on_identity_origin(
            &oidc,
            "https://auth.onetwo.website/application/o/authorize/"
        ));
        assert!(!endpoint_on_identity_origin(
            &oidc,
            "https://evil.example/authorize"
        ));
        assert!(!endpoint_on_identity_origin(
            &oidc,
            "https://auth.onetwo.website.evil.example/authorize"
        ));
    }
}
