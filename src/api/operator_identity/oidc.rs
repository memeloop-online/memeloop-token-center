use super::*;
use axum::response::Redirect;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;
use sha2::{Digest, Sha256};

const COOKIE: &str = "__Host-mtc-operator";
const FLOW_COOKIE: &str = "__Host-mtc-operator-flow";
const SESSION_SECONDS: i64 = 900;

pub(super) struct OidcConfig {
    pub origin: url::Url,
    pub issuer: url::Url,
    client_id: String,
    client_secret: String,
}

impl OidcConfig {
    pub(super) fn configured() -> Option<Self> {
        let origin = url::Url::parse(&std::env::var("MTC_OPERATOR_ORIGIN").ok()?).ok()?;
        let issuer = url::Url::parse(&std::env::var("MTC_OPERATOR_OIDC_ISSUER").ok()?).ok()?;
        let client_id = std::env::var("MTC_OPERATOR_OIDC_CLIENT_ID").ok()?;
        let client_secret = std::env::var("MTC_OPERATOR_OIDC_CLIENT_SECRET").ok()?;
        for value in [&origin, &issuer] {
            if value.scheme() != "https"
                || value.host_str().is_none()
                || !value.username().is_empty()
                || value.password().is_some()
                || value.query().is_some()
                || value.fragment().is_some()
            {
                return None;
            }
        }
        if origin.path() != "/" || client_id.is_empty() || client_secret.is_empty() {
            return None;
        }
        Some(Self {
            origin,
            issuer,
            client_id,
            client_secret,
        })
    }
    fn callback(&self) -> String {
        format!("{}operator/auth/callback", self.origin)
    }
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
    code_challenge_methods_supported: Option<Vec<String>>,
}

fn client() -> Result<reqwest::Client, AppError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| AppError::internal("oidc_client"))
}
fn trusted_endpoint(value: &str) -> Result<(), AppError> {
    let u = url::Url::parse(value).map_err(|_| AppError::Unauthorized)?;
    if u.scheme() != "https"
        || u.host_str().is_none()
        || !u.username().is_empty()
        || u.password().is_some()
        || u.fragment().is_some()
    {
        return Err(AppError::Unauthorized);
    }
    Ok(())
}
async fn discover(c: &OidcConfig, http: &reqwest::Client) -> Result<Discovery, AppError> {
    let endpoint = format!(
        "{}/.well-known/openid-configuration",
        c.issuer.as_str().trim_end_matches('/')
    );
    let d: Discovery = http
        .get(endpoint)
        .send()
        .await
        .map_err(|_| AppError::internal("oidc_discovery"))?
        .error_for_status()
        .map_err(|_| AppError::Unauthorized)?
        .json()
        .await
        .map_err(|_| AppError::Unauthorized)?;
    if d.issuer != c.issuer.as_str()
        || !d
            .code_challenge_methods_supported
            .as_ref()
            .is_some_and(|v| v.iter().any(|m| m == "S256"))
    {
        return Err(AppError::Unauthorized);
    }
    for endpoint in [&d.authorization_endpoint, &d.token_endpoint, &d.jwks_uri] {
        trusted_endpoint(endpoint)?;
    }
    Ok(d)
}
fn random() -> Result<String, AppError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| AppError::internal("oidc_random"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}
fn digest(s: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(s.as_bytes()))
}
fn cookie(headers: &HeaderMap, name: &str) -> Result<String, AppError> {
    let raw = only_header(headers, "cookie").ok_or(AppError::Unauthorized)?;
    let mut found = raw
        .split(';')
        .filter_map(|pair| pair.trim().split_once('='))
        .filter(|(key, _)| *key == name)
        .map(|(_, v)| v);
    let value = found.next().ok_or(AppError::Unauthorized)?;
    if found.next().is_some()
        || value.len() != 43
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(AppError::Unauthorized);
    }
    Ok(value.to_owned())
}
fn set_cookie(
    response: &mut Response,
    name: &str,
    value: &str,
    age: i64,
    same_site: &str,
) -> Result<(), AppError> {
    response.headers_mut().append(
        header::SET_COOKIE,
        HeaderValue::from_str(&format!(
            "{name}={value}; Path=/; Secure; HttpOnly; SameSite={same_site}; Max-Age={age}"
        ))
        .map_err(|_| AppError::internal("oidc_cookie"))?,
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(())
}
#[derive(Serialize, Deserialize)]
struct Flow {
    state: String,
    nonce: String,
    verifier: String,
}
#[derive(Serialize, Deserialize)]
struct Session {
    issuer: String,
    subject: String,
    principal: Uuid,
    generation: i64,
}

pub(in crate::api) async fn login(State(state): State<AppState>) -> Result<Response, AppError> {
    let config = OidcConfig::configured().ok_or(AppError::NotFound)?;
    let http = client()?;
    let d = discover(&config, &http).await?;
    let flow = Flow {
        state: random()?,
        nonce: random()?,
        verifier: random()?,
    };
    let binding = random()?;
    state
        .db
        .save_operator_session(
            &format!("flow:{}", digest(&binding)),
            &serde_json::to_string(&flow).map_err(|_| AppError::internal("oidc_serialization"))?,
            (crate::db::unix_millis() / 1000) + 300,
        )
        .await?;
    let mut url = url::Url::parse(&d.authorization_endpoint).map_err(|_| AppError::Unauthorized)?;
    url.query_pairs_mut().extend_pairs([
        ("response_type", "code"),
        ("scope", "openid"),
        ("client_id", config.client_id.as_str()),
        ("redirect_uri", config.callback().as_str()),
        ("state", flow.state.as_str()),
        ("nonce", flow.nonce.as_str()),
        ("code_challenge", digest(&flow.verifier).as_str()),
        ("code_challenge_method", "S256"),
    ]);
    let mut response = Redirect::to(url.as_str()).into_response();
    set_cookie(&mut response, FLOW_COOKIE, &binding, 300, "Lax")?;
    Ok(response)
}
#[derive(Deserialize)]
pub(in crate::api) struct Callback {
    code: String,
    state: String,
}
#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}
#[derive(Clone, Deserialize)]
struct Claims {
    sub: String,
    nonce: String,
    exp: i64,
    iat: i64,
    #[serde(default)]
    azp: Option<String>,
    aud: serde_json::Value,
}

pub(in crate::api) async fn callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(input): Query<Callback>,
) -> Result<Response, AppError> {
    let config = OidcConfig::configured().ok_or(AppError::NotFound)?;
    let binding = cookie(&headers, FLOW_COOKIE)?;
    let now = (crate::db::unix_millis() / 1000);
    let raw = state
        .db
        .read_operator_session(&format!("flow:{}", digest(&binding)), now, true)
        .await?;
    let flow: Flow = serde_json::from_str(&raw).map_err(|_| AppError::Unauthorized)?;
    use subtle::ConstantTimeEq;
    if !bool::from(flow.state.as_bytes().ct_eq(input.state.as_bytes())) {
        return Err(AppError::Unauthorized);
    }
    let http = client()?;
    let d = discover(&config, &http).await?;
    let tokens: TokenResponse = http
        .post(&d.token_endpoint)
        .basic_auth(&config.client_id, Some(&config.client_secret))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(
            url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs([
                    ("grant_type", "authorization_code"),
                    ("code", &input.code),
                    ("redirect_uri", &config.callback()),
                    ("code_verifier", &flow.verifier),
                ])
                .finish(),
        )
        .send()
        .await
        .map_err(|_| AppError::internal("oidc_token"))?
        .error_for_status()
        .map_err(|_| AppError::Unauthorized)?
        .json()
        .await
        .map_err(|_| AppError::Unauthorized)?;
    let header =
        jsonwebtoken::decode_header(&tokens.id_token).map_err(|_| AppError::Unauthorized)?;
    if header.alg != jsonwebtoken::Algorithm::RS256 {
        return Err(AppError::Unauthorized);
    }
    let kid = header.kid.ok_or(AppError::Unauthorized)?;
    let keys: jsonwebtoken::jwk::JwkSet = http
        .get(&d.jwks_uri)
        .send()
        .await
        .map_err(|_| AppError::internal("oidc_jwks"))?
        .error_for_status()
        .map_err(|_| AppError::Unauthorized)?
        .json()
        .await
        .map_err(|_| AppError::Unauthorized)?;
    let jwk = keys.find(&kid).ok_or(AppError::Unauthorized)?;
    let key = jsonwebtoken::DecodingKey::from_jwk(jwk).map_err(|_| AppError::Unauthorized)?;
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    validation.set_issuer(&[config.issuer.as_str()]);
    validation.set_audience(&[&config.client_id]);
    validation.set_required_spec_claims(&["iss", "aud", "exp", "sub", "iat"]);
    let claims = jsonwebtoken::decode::<Claims>(&tokens.id_token, &key, &validation)
        .map_err(|_| AppError::Unauthorized)?
        .claims;
    if !bool::from(claims.nonce.as_bytes().ct_eq(flow.nonce.as_bytes()))
        || !valid_uid(&claims.sub)
        || claims.iat > now + 60
        || claims.exp <= now
        || claims.azp.as_ref().is_some_and(|v| v != &config.client_id)
        || (claims.aud.as_array().is_some_and(|a| a.len() > 1)
            && claims.azp.as_deref() != Some(&config.client_id))
    {
        return Err(AppError::Unauthorized);
    }
    let identity = state
        .db
        .authenticate_operator_identity(config.issuer.as_str(), &claims.sub)
        .await?;
    let session = Session {
        issuer: config.issuer.to_string(),
        subject: claims.sub,
        principal: identity.service_id.ok_or(AppError::Unauthorized)?,
        generation: identity
            .credential_generation
            .ok_or(AppError::Unauthorized)?,
    };
    let token = random()?;
    state
        .db
        .save_operator_session(
            &format!("session:{}", digest(&token)),
            &serde_json::to_string(&session)
                .map_err(|_| AppError::internal("oidc_serialization"))?,
            (now + SESSION_SECONDS).min(claims.exp),
        )
        .await?;
    let mut response = Redirect::to("/operator").into_response();
    set_cookie(&mut response, COOKIE, &token, SESSION_SECONDS, "Strict")?;
    set_cookie(&mut response, FLOW_COOKIE, "", 0, "Lax")?;
    Ok(response)
}
pub(super) async fn authenticate(
    headers: &HeaderMap,
    state: &AppState,
    config: &OidcConfig,
) -> Result<AuthenticatedService, AppError> {
    let token = cookie(headers, COOKIE)?;
    let raw = state
        .db
        .read_operator_session(
            &format!("session:{}", digest(&token)),
            (crate::db::unix_millis() / 1000),
            false,
        )
        .await?;
    let session: Session = serde_json::from_str(&raw).map_err(|_| AppError::Unauthorized)?;
    if session.issuer != config.issuer.as_str() {
        return Err(AppError::Unauthorized);
    }
    let identity = state
        .db
        .authenticate_operator_identity(&session.issuer, &session.subject)
        .await?;
    if identity.service_id != Some(session.principal)
        || identity.credential_generation != Some(session.generation)
    {
        return Err(AppError::Unauthorized);
    }
    Ok(identity)
}
pub(in crate::api) async fn logout(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let config = OidcConfig::configured().ok_or(AppError::NotFound)?;
    if !browser_request(&headers, &config.origin.origin().ascii_serialization()) {
        return Err(AppError::Forbidden);
    }
    if let Ok(token) = cookie(&headers, COOKIE) {
        state
            .db
            .delete_operator_session(&format!("session:{}", digest(&token)))
            .await?;
    }
    let mut response = StatusCode::NO_CONTENT.into_response();
    set_cookie(&mut response, COOKIE, "", 0, "Strict")?;
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;
    #[test]
    fn cookie_rejects_duplicates_and_non_opaque_values() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("__Host-mtc-operator=bad"),
        );
        assert!(cookie(&headers, COOKIE).is_err());
        let token = "a".repeat(43);
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{COOKIE}={token}")).unwrap(),
        );
        assert_eq!(cookie(&headers, COOKIE).unwrap(), token);
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{COOKIE}={token}; {COOKIE}={token}")).unwrap(),
        );
        assert!(cookie(&headers, COOKIE).is_err());
    }
    #[test]
    fn pkce_s256_matches_rfc7636() {
        assert_eq!(
            digest("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }
    #[test]
    fn endpoints_require_tls_without_embedded_credentials() {
        assert!(trusted_endpoint("https://issuer.example.test/token").is_ok());
        for value in [
            "http://issuer.example.test/token",
            "https://user:secret@issuer.example.test/token",
            "https://issuer.example.test/token#fragment",
        ] {
            assert!(trusted_endpoint(value).is_err());
        }
    }
}
