use super::*;
use crate::config::OperatorOidcTiming;
use axum::response::Redirect;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;
use sha2::{Digest, Sha256};

const COOKIE: &str = "__Host-mtc-operator";
fn flow_cookie(state: &str) -> String {
    format!("__Host-mtc-operator-flow-{}", digest(state))
}

fn session_seconds(
    timing: OperatorOidcTiming,
    session: &Session,
    now: i64,
    id_token_exp: i64,
) -> Result<i64, AppError> {
    if id_token_exp <= now {
        return Err(AppError::Unauthorized);
    }
    // Subject grants are checked against the database on every request.
    // External memberships are snapshots and require fresh signed claims.
    if session.groups.as_ref().is_some_and(|ids| !ids.is_empty())
        || session.roles.as_ref().is_some_and(|ids| !ids.is_empty())
    {
        return Ok(timing
            .session
            .min(timing.membership)
            .min(id_token_exp - now));
    }
    Ok(timing.session)
}

pub(super) struct OidcConfig {
    pub origin: url::Url,
    pub issuer: url::Url,
    client_id: String,
    client_secret: String,
    timing: OperatorOidcTiming,
}

impl OidcConfig {
    pub(super) fn configured() -> Option<Self> {
        let origin = super::operator_origin()?;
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
            timing: OperatorOidcTiming::from_env().ok()?,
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
    let mut found = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|raw| raw.split(';'))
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
    #[serde(default)]
    return_to: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Session {
    session_epoch: Uuid,
    issuer: String,
    subject: String,
    principal: Uuid,
    human_grant_id: Uuid,
    groups: Option<Vec<String>>,
    roles: Option<Vec<String>>,
}

#[derive(Deserialize)]
pub(in crate::api) struct LoginQuery {
    return_to: Option<String>,
}

fn operator_return_to(value: &str) -> Option<String> {
    if value.len() > 4096 || value.contains(['#', '\\']) || value.chars().any(char::is_control) {
        return None;
    }
    let (path, query) = value.split_once('?').unwrap_or((value, ""));
    let slug = path.strip_prefix('/')?;
    if !crate::api::web::known_operator_slug(slug) {
        return None;
    }
    if slug == "overview" {
        return query.is_empty().then(|| "/".to_owned());
    }
    if query.is_empty() {
        return Some(path.to_owned());
    }
    if path != "/proxy-groups" {
        return None;
    }
    let mut account = None;
    let mut tenant = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let field = match key.as_ref() {
            "account" => &mut account,
            "tenant" => &mut tenant,
            _ => return None,
        };
        if field.is_some()
            || value.is_empty()
            || value.len() > 200
            || value.chars().any(|ch| ch.is_control() || ch == '\u{fffd}')
        {
            return None;
        }
        *field = Some(value);
    }
    let mut context = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in [("account", account), ("tenant", tenant)] {
        if let Some(value) = value {
            context.append_pair(key, &value);
        }
    }
    let query = context.finish();
    (!query.is_empty()).then(|| format!("{path}?{query}"))
}

pub(in crate::api) async fn login(
    State(state): State<AppState>,
    Query(query): Query<LoginQuery>,
) -> Result<Response, AppError> {
    let config = OidcConfig::configured().ok_or(AppError::NotFound)?;
    let timing = state.runtime_settings.oidc_timing(config.timing);
    start_cleanup(state.db.clone());
    let http = client()?;
    let d = discover(&config, &http).await?;
    let flow = Flow {
        state: random()?,
        nonce: random()?,
        verifier: random()?,
        return_to: query.return_to.as_deref().and_then(operator_return_to),
    };
    let binding = random()?;
    state
        .db
        .save_operator_session(
            &format!("flow:{}", digest(&binding)),
            &serde_json::to_string(&flow).map_err(|_| AppError::internal("oidc_serialization"))?,
            crate::db::unix_millis() / 1000 + timing.flow,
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
    set_cookie(
        &mut response,
        &flow_cookie(&flow.state),
        &binding,
        timing.flow,
        "Lax",
    )?;
    Ok(response)
}
#[derive(Deserialize)]
pub(in crate::api) struct Callback {
    code: Option<String>,
    error: Option<String>,
    state: String,
}
#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
    access_token: Option<String>,
}
#[derive(Clone, Deserialize)]
struct Claims {
    #[serde(default)]
    at_hash: Option<String>,
    sub: String,
    nonce: String,
    exp: i64,
    iat: i64,
    #[serde(default)]
    azp: Option<String>,
    aud: serde_json::Value,
    #[serde(flatten)]
    other: std::collections::BTreeMap<String, serde_json::Value>,
}

fn signed_membership(claims: &Claims, setting: &str) -> Result<Option<Vec<String>>, AppError> {
    let claim = match std::env::var(setting) {
        Ok(claim) => claim,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(_) => return Err(AppError::Unauthorized),
    };
    if claim.is_empty() || claim.len() > 128 || claim.chars().any(char::is_control) {
        return Err(AppError::Unauthorized);
    }
    let values = claims
        .other
        .get(&claim)
        .and_then(serde_json::Value::as_array)
        .ok_or(AppError::Unauthorized)?;
    if values.len() > 32 {
        return Err(AppError::Unauthorized);
    }
    let mut ids = std::collections::BTreeSet::new();
    for value in values {
        let id = value
            .as_str()
            .filter(|id| super::valid_uid(id))
            .ok_or(AppError::Unauthorized)?;
        if !ids.insert(id.to_owned()) {
            return Err(AppError::Unauthorized);
        }
    }
    Ok(Some(ids.into_iter().collect()))
}

async fn matching_grant(
    db: &crate::db::Database,
    issuer: &str,
    subject: &str,
    groups: Option<&[String]>,
    roles: Option<&[String]>,
) -> Result<(Uuid, AuthenticatedService, String), AppError> {
    use crate::db::OperatorGrantSelector::{Group, Role, Subject};
    let selectors: Vec<_> = std::iter::once(Subject(subject))
        .chain(groups.into_iter().flatten().map(|id| Group(id)))
        .chain(roles.into_iter().flatten().map(|id| Role(id)))
        .collect();
    db.read_matching_operator_human_grant(issuer, &selectors)
        .await?
        .ok_or(AppError::Forbidden)
}

pub(in crate::api) async fn callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<Callback>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, AppError> {
    let Ok(Query(input)) = query else {
        tracing::warn!(stage = "callback_query", "operator OIDC callback failed");
        return Ok(axum::http::StatusCode::BAD_REQUEST.into_response());
    };
    let mut stage = "configuration";
    let result = finish_login(state, headers, input, &mut stage).await;
    if result.is_err() {
        tracing::warn!(stage, "operator OIDC callback failed");
    } else {
        tracing::info!("operator OIDC session issued");
    }
    result
}

async fn finish_login(
    state: AppState,
    headers: HeaderMap,
    input: Callback,
    stage: &mut &'static str,
) -> Result<Response, AppError> {
    let config = OidcConfig::configured().ok_or(AppError::NotFound)?;
    *stage = "authorization";
    if input.error.is_some() {
        return Err(AppError::Unauthorized);
    }
    *stage = "callback_query";
    let code = input
        .code
        .filter(|v| !v.is_empty())
        .ok_or(AppError::Unauthorized)?;
    *stage = "flow_cookie";
    let name = flow_cookie(&input.state);
    let binding = cookie(&headers, &name)?;
    *stage = "flow_lookup";
    let now = crate::db::unix_millis() / 1000;
    let raw = state
        .db
        .read_operator_session(&format!("flow:{}", digest(&binding)), now, true)
        .await?;
    *stage = "flow_state";
    let flow: Flow = serde_json::from_str(&raw).map_err(|_| AppError::Unauthorized)?;
    use subtle::ConstantTimeEq;
    if !bool::from(flow.state.as_bytes().ct_eq(input.state.as_bytes())) {
        return Err(AppError::Unauthorized);
    }
    *stage = "discovery";
    let http = client()?;
    let d = discover(&config, &http).await?;
    *stage = "token_exchange";
    let form = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs([
            ("grant_type", "authorization_code"),
            ("code", code.as_str()),
            ("redirect_uri", config.callback().as_str()),
            ("code_verifier", flow.verifier.as_str()),
        ])
        .finish();
    let tokens: TokenResponse = http
        .post(&d.token_endpoint)
        .basic_auth(
            basic_component(&config.client_id),
            Some(basic_component(&config.client_secret)),
        )
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(form)
        .send()
        .await
        .map_err(|_| AppError::internal("oidc_token"))?
        .error_for_status()
        .map_err(|_| AppError::Unauthorized)?
        .json()
        .await
        .map_err(|_| AppError::Unauthorized)?;
    *stage = "token_header";
    let header =
        jsonwebtoken::decode_header(&tokens.id_token).map_err(|_| AppError::Unauthorized)?;
    if header.alg != jsonwebtoken::Algorithm::RS256 {
        return Err(AppError::Unauthorized);
    }
    let kid = header.kid.ok_or(AppError::Unauthorized)?;
    *stage = "signing_keys";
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
    *stage = "token_claims";
    let claims = verify_id_token(
        &tokens.id_token,
        &key,
        config.issuer.as_str(),
        &config.client_id,
        &flow.nonce,
        now,
    )?;
    verify_access_token_hash(claims.at_hash.as_deref(), tokens.access_token.as_deref())?;
    let groups = signed_membership(&claims, "MTC_OPERATOR_OIDC_GROUP_IDS_CLAIM")?;
    let roles = signed_membership(&claims, "MTC_OPERATOR_OIDC_ROLE_IDS_CLAIM")?;
    *stage = "account_access";
    let (human_grant_id, identity, _) = matching_grant(
        &state.db,
        config.issuer.as_str(),
        &claims.sub,
        groups.as_deref(),
        roles.as_deref(),
    )
    .await?;
    let session = Session {
        session_epoch: Uuid::new_v4(),
        issuer: config.issuer.to_string(),
        subject: claims.sub,
        principal: identity.service_id.ok_or(AppError::Unauthorized)?,
        human_grant_id,
        groups,
        roles,
    };
    let return_to = flow.return_to.as_deref().and_then(operator_return_to);
    let mut response = Redirect::to(return_to.as_deref().unwrap_or("/")).into_response();
    *stage = "session_issue";
    issue_session(
        &state.db,
        &session,
        &mut response,
        claims.exp,
        state.runtime_settings.oidc_timing(config.timing),
    )
    .await?;
    set_cookie(&mut response, &name, "", 0, "Lax")?;
    Ok(response)
}

async fn issue_session(
    db: &crate::db::Database,
    session: &Session,
    response: &mut Response,
    id_token_exp: i64,
    timing: OperatorOidcTiming,
) -> Result<(), AppError> {
    let now = crate::db::unix_millis() / 1000;
    let age = session_seconds(timing, session, now, id_token_exp)?;
    let token = random()?;
    db.save_operator_session(
        &format!("session:{}", digest(&token)),
        &serde_json::to_string(session).map_err(|_| AppError::internal("oidc_serialization"))?,
        now + age,
    )
    .await?;
    set_cookie(response, COOKIE, &token, age, "Strict")
}
pub(super) async fn authenticate_context(
    headers: &HeaderMap,
    state: &AppState,
    config: &OidcConfig,
) -> Result<(AuthenticatedService, Uuid), AppError> {
    let (identity, session, _) = validated_session(headers, state, config).await?;
    Ok((identity, session.session_epoch))
}

pub(super) async fn refresh_grant(
    headers: &HeaderMap,
    state: &AppState,
    config: &OidcConfig,
) -> Result<Uuid, AppError> {
    let (identity, session, _) = validated_session(headers, state, config).await?;
    if !identity.allows("oauth:write") {
        return Err(AppError::Forbidden);
    }
    Ok(session.human_grant_id)
}

async fn validated_session(
    headers: &HeaderMap,
    state: &AppState,
    config: &OidcConfig,
) -> Result<(AuthenticatedService, Session, String), AppError> {
    let token = cookie(headers, COOKIE)?;
    let raw = state
        .db
        .read_operator_session(
            &format!("session:{}", digest(&token)),
            crate::db::unix_millis() / 1000,
            false,
        )
        .await?;
    let session: Session = serde_json::from_str(&raw).map_err(|_| AppError::Unauthorized)?;
    if session.issuer != config.issuer.as_str() {
        return Err(AppError::Unauthorized);
    }
    let (current_grant, identity, display_name) = matching_grant(
        &state.db,
        &session.issuer,
        &session.subject,
        session.groups.as_deref(),
        session.roles.as_deref(),
    )
    .await?;
    if session.human_grant_id != current_grant || identity.service_id != Some(session.principal) {
        return Err(AppError::Unauthorized);
    }
    Ok((identity, session, display_name))
}

pub(in crate::api) async fn session_context(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let result = async {
        let config = OidcConfig::configured().ok_or(AppError::Unauthorized)?;
        if !browser_request(&headers, &config.origin.origin().ascii_serialization()) {
            return Err(AppError::Unauthorized);
        }
        let (identity, session, display_name) =
            validated_session(&headers, &state, &config).await?;
        let authorization_scope = if identity.tenant_external_id.is_some() {
            "tenant"
        } else {
            "global"
        };
        let mut context = json!({
            "session_epoch": session.session_epoch,
            "display_name": display_name,
            "authorization_scope": authorization_scope,
            "scopes": identity.scopes,
            "groups": session.groups,
            "roles": session.roles,
        });
        // A tenant-bound operator already has one exact resource scope, even
        // without the request-log permission required by the tenant directory.
        if let Some(tenant) = identity.tenant_external_id {
            context["tenant_external_id"] = json!(tenant);
        }
        Ok::<_, AppError>(Json(context).into_response())
    }
    .await;
    let mut response = match result {
        Ok(response) => response,
        Err(error) => error.into_response(),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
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

fn start_cleanup(db: crate::db::Database) {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(60));
            loop {
                timer.tick().await;
                if db
                    .cleanup_operator_sessions(crate::db::unix_millis() / 1000)
                    .await
                    .is_err()
                {
                    tracing::warn!("operator_session_cleanup_failed");
                }
            }
        });
    });
}

fn verify_id_token(
    encoded: &str,
    key: &jsonwebtoken::DecodingKey,
    issuer: &str,
    client_id: &str,
    nonce: &str,
    now: i64,
) -> Result<Claims, AppError> {
    use subtle::ConstantTimeEq;
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    validation.validate_nbf = true;
    validation.set_issuer(&[issuer]);
    validation.set_audience(&[client_id]);
    validation.set_required_spec_claims(&["iss", "aud", "exp", "sub", "iat"]);
    let claims = jsonwebtoken::decode::<Claims>(encoded, key, &validation)
        .map_err(|_| AppError::Unauthorized)?
        .claims;
    if !bool::from(claims.nonce.as_bytes().ct_eq(nonce.as_bytes()))
        || !valid_uid(&claims.sub)
        || claims.iat > now + 60
        || claims.exp <= now
        || claims.azp.as_ref().is_some_and(|v| v != client_id)
        || (claims.aud.as_array().is_some_and(|a| a.len() > 1)
            && claims.azp.as_deref() != Some(client_id))
    {
        return Err(AppError::Unauthorized);
    }
    Ok(claims)
}

fn verify_access_token_hash(expected: Option<&str>, token: Option<&str>) -> Result<(), AppError> {
    use subtle::ConstantTimeEq;
    if let Some(expected) = expected {
        let token = token.ok_or(AppError::Unauthorized)?;
        let hash = Sha256::digest(token.as_bytes());
        let actual = URL_SAFE_NO_PAD.encode(&hash[..16]);
        if !bool::from(expected.as_bytes().ct_eq(actual.as_bytes())) {
            return Err(AppError::Unauthorized);
        }
    }
    Ok(())
}

fn basic_component(value: &str) -> String {
    // OAuth client_secret_basic encodes each component before HTTP Basic.
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("", value)
        .finish()
        .trim_start_matches('=')
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subject_session_outlives_login_proof_but_not_its_cookie() {
        let (state, _directory) = crate::api::tests::test_state().await;
        let mut session = Session {
            session_epoch: Uuid::new_v4(),
            issuer: "https://issuer.example.test/".into(),
            subject: "direct".into(),
            principal: Uuid::new_v4(),
            human_grant_id: Uuid::new_v4(),
            groups: None,
            roles: None,
        };
        let timing = OperatorOidcTiming::load(|_, default| Ok(default)).unwrap();
        assert!(session_seconds(timing, &session, 100, 100).is_err());
        assert_eq!(
            session_seconds(timing, &session, 100, 160).unwrap(),
            8_035_200
        );
        session.groups = Some(vec![]);
        session.roles = Some(vec![]);
        assert_eq!(
            session_seconds(timing, &session, 100, 160).unwrap(),
            8_035_200
        );
        let custom = OperatorOidcTiming::load(|name, _| {
            Ok(match name {
                "MTC_OPERATOR_OIDC_SESSION_SECONDS" => 7200,
                "MTC_OPERATOR_OIDC_MEMBERSHIP_SECONDS" => 120,
                "MTC_OPERATOR_OIDC_FLOW_SECONDS" => 45,
                _ => unreachable!(),
            })
        })
        .unwrap();
        assert_eq!(custom.flow, 45);
        let overrides = crate::runtime_settings::RuntimeSettings::default();
        overrides.publish(crate::runtime_settings::Document {
            revision: 1,
            settings: [
                ("operator_oidc_session_seconds".into(), 4321),
                ("operator_oidc_membership_seconds".into(), 151),
                ("operator_oidc_flow_seconds".into(), 61),
            ]
            .into(),
        });
        let resolved = overrides.oidc_timing(custom);
        assert_eq!(
            (resolved.session, resolved.membership, resolved.flow),
            (4321, 151, 61)
        );
        overrides.publish(crate::runtime_settings::Document {
            revision: 2,
            ..Default::default()
        });
        assert_eq!(overrides.oidc_timing(custom).flow, 45);
        assert!(OperatorOidcTiming::load(|_, _| Ok(0)).is_err());
        assert_eq!(session_seconds(custom, &session, 100, 160).unwrap(), 7200);
        for (settings, expected) in [(timing, 8_035_200), (custom, 7200)] {
            let mut response = Redirect::to("/").into_response();
            let before = crate::db::unix_millis() / 1000;
            issue_session(&state.db, &session, &mut response, before + 60, settings)
                .await
                .unwrap();
            let after = crate::db::unix_millis() / 1000;
            let header = response.headers()["set-cookie"].to_str().unwrap();
            assert!(header.ends_with(&format!("Max-Age={expected}")));
            let token = header.split_once(';').unwrap().0.split_once('=').unwrap().1;
            let key = format!("session:{}", digest(token));
            let read = |now| state.db.read_operator_session(&key, now, false);
            assert!(read(before + expected - 1).await.is_ok());
            assert!(read(after + expected).await.is_err());
        }
        session.groups = Some(vec!["group".into()]);
        assert_eq!(session_seconds(custom, &session, 100, 160).unwrap(), 60);
        assert_eq!(session_seconds(custom, &session, 100, 500).unwrap(), 120);
        session.groups = None;
        session.roles = Some(vec!["role".into()]);
        assert_eq!(session_seconds(timing, &session, 100, 2000).unwrap(), 900);
    }

    #[tokio::test]
    async fn browser_sessions_do_not_authorize_machine_integrations() {
        // Re-exec with settings fixed before any runtime threads start. Never
        // mutate the environment of concurrently executing test processes.
        if std::env::var_os("MTC_OIDC_ROUTING_TEST_CHILD").is_none() {
            let name = format!(
                "{}::browser_sessions_do_not_authorize_machine_integrations",
                module_path!().split_once("::").unwrap().1
            );
            let assets = tempfile::tempdir().unwrap();
            std::fs::write(
                assets.path().join("index.html"),
                "<!doctype html><title>portal fixture</title>",
            )
            .unwrap();
            std::fs::write(
                assets.path().join("operator.html"),
                "<!doctype html><title>operator fixture</title>",
            )
            .unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name, "--nocapture"])
                .env("MTC_OIDC_ROUTING_TEST_CHILD", "1")
                .env("MTC_WEB_ROOT", assets.path())
                .env("MTC_OPERATOR_ORIGIN", "https://operator.example.test/")
                .env("MTC_OPERATOR_OIDC_ISSUER", "https://issuer.example.test/")
                .env("MTC_OPERATOR_OIDC_CLIENT_ID", "console-fixture")
                .env(
                    "MTC_OPERATOR_OIDC_CLIENT_SECRET",
                    "synthetic-test-only-client-secret",
                )
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{stdout}\n{stderr}");
            assert!(stdout.contains("1 passed; 0 failed"), "{stdout}\n{stderr}");
            return;
        }
        use axum::body::Body;
        use tower::ServiceExt;
        let (state, _directory) = crate::api::tests::test_state().await;
        let principal = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "interactive and machine boundary fixture".into(),
                    scopes: vec![
                        "keys:write".into(),
                        "requests:read".into(),
                        "plugins:read".into(),
                        "metrics:read".into(),
                        "upstreams:import:write".into(),
                    ],
                    tenant_external_id: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let copy_subject = "credential-copy-fixture";
        let copy_grant = state
            .db
            .create_operator_human_grant(
                "https://issuer.example.test/",
                crate::db::OperatorGrantSelector::Subject(copy_subject),
                principal.service_id,
                &["service_tokens:write".into()],
                None,
            )
            .await
            .unwrap();
        let copy_cookie = random().unwrap();
        let copy_session = Session {
            session_epoch: Uuid::new_v4(),
            issuer: "https://issuer.example.test/".into(),
            subject: copy_subject.into(),
            principal: principal.service_id,
            human_grant_id: copy_grant,
            groups: None,
            roles: None,
        };
        state
            .db
            .save_operator_session(
                &format!("session:{}", digest(&copy_cookie)),
                &serde_json::to_string(&copy_session).unwrap(),
                crate::db::unix_millis() / 1000 + 900,
            )
            .await
            .unwrap();
        let issuer = "https://issuer.example.test/";
        let subject = "route-boundary-fixture";
        let selector = crate::db::OperatorGrantSelector::Subject(subject);
        let human_grant_id = state
            .db
            .create_operator_human_grant(
                issuer,
                selector,
                principal.service_id,
                &[
                    "keys:write".into(),
                    "requests:read".into(),
                    "plugins:read".into(),
                    "metrics:read".into(),
                    "upstreams:import:write".into(),
                ],
                None,
            )
            .await
            .unwrap();
        let session = Session {
            session_epoch: Uuid::new_v4(),
            issuer: issuer.into(),
            subject: subject.into(),
            principal: principal.service_id,
            human_grant_id,
            groups: None,
            roles: None,
        };
        let token = random().unwrap();
        state
            .db
            .save_operator_session(
                &format!("session:{}", digest(&token)),
                &serde_json::to_string(&session).unwrap(),
                crate::db::unix_millis() / 1000 + 900,
            )
            .await
            .unwrap();
        let db = state.db.clone();
        let gateway =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Gateway);
        let app = crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let page = |path: &str, host: &str| {
            axum::http::Request::get(path)
                .header(header::HOST, host)
                .body(Body::empty())
                .unwrap()
        };
        for path in ["/sessions", "/plugin--fixture--workspace"] {
            let response = app
                .clone()
                .oneshot(page(path, "operator.example.test"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(
                app.clone()
                    .oneshot(page(path, "portal.example.test"))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NOT_FOUND
            );
            assert_eq!(
                gateway
                    .clone()
                    .oneshot(page(path, "operator.example.test"))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
        for path in [
            "/unknown",
            "/sessions/",
            "/v1",
            "/internal",
            "/operator/auth/missing",
        ] {
            assert_eq!(
                app.clone()
                    .oneshot(page(path, "operator.example.test"))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
        let overview = app
            .clone()
            .oneshot(page("/overview", "operator.example.test"))
            .await
            .unwrap();
        assert_eq!(overview.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(overview.headers()[header::LOCATION], "/");
        let browser = |method: &str, path: &str, body: &str| {
            axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header(header::COOKIE, format!("{COOKIE}={token}"))
                .header(header::ORIGIN, "https://operator.example.test")
                .header("sec-fetch-site", "same-origin")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap()
        };
        for (query, expected) in [
            ("error=access_denied&state=test", StatusCode::UNAUTHORIZED),
            ("state=test&state=duplicate", StatusCode::BAD_REQUEST),
        ] {
            let path = format!("/operator/auth/callback?{query}");
            let response = app
                .clone()
                .oneshot(browser("GET", &path, ""))
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
        for path in ["/internal/v1/tenants", "/version"] {
            assert_eq!(
                app.clone()
                    .oneshot(browser("GET", path, ""))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK,
                "human route {path}"
            );
        }
        for path in [
            "/internal/v1/tenants",
            "/internal/v1/tenants?after_external_id=route-boundary&limit=1",
            "/internal/v1/plugins",
        ] {
            let response = app.clone().oneshot(browser("GET", path, "")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()["x-mtc-operator-session-epoch"],
                session.session_epoch.to_string()
            );
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert!(
                value.is_array(),
                "directory payload remains an array: {path}"
            );
            if path == "/internal/v1/plugins" {
                assert_eq!(
                    value,
                    serde_json::to_value(state.plugins.manifests()).unwrap()
                );
            } else {
                assert!(
                    value.as_array().unwrap().iter().all(|tenant| tenant
                        .as_object()
                        .unwrap()
                        .len()
                        == 1
                        && tenant["external_id"].is_string())
                );
            }
        }
        // A new login for the same principal has a distinct epoch on both reads.
        let mut new_session: Session =
            serde_json::from_str(&serde_json::to_string(&session).unwrap()).unwrap();
        new_session.session_epoch = Uuid::new_v4();
        let new_token = random().unwrap();
        state
            .db
            .save_operator_session(
                &format!("session:{}", digest(&new_token)),
                &serde_json::to_string(&new_session).unwrap(),
                crate::db::unix_millis() / 1000 + 900,
            )
            .await
            .unwrap();
        for path in ["/internal/v1/tenants", "/internal/v1/plugins"] {
            let mut request = browser("GET", path, "");
            request.headers_mut().insert(
                header::COOKIE,
                HeaderValue::from_str(&format!("{COOKIE}={new_token}")).unwrap(),
            );
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()["x-mtc-operator-session-epoch"],
                new_session.session_epoch.to_string()
            );
            assert_ne!(new_session.session_epoch, session.session_epoch);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        }
        db.create_tenant("route-boundary", None).await.unwrap();
        let limited = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "tenant discovery without plugin permission".into(),
                    scopes: vec!["requests:read".into()],
                    tenant_external_id: Some("route-boundary".into()),
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let limited_subject = "limited-route-boundary";
        let limited_grant = db
            .create_operator_human_grant(
                issuer,
                crate::db::OperatorGrantSelector::Subject(limited_subject),
                limited.service_id,
                &["requests:read".into()],
                Some("route-boundary"),
            )
            .await
            .unwrap();
        let limited_session = Session {
            session_epoch: Uuid::new_v4(),
            issuer: issuer.into(),
            subject: limited_subject.into(),
            principal: limited.service_id,
            human_grant_id: limited_grant,
            groups: None,
            roles: None,
        };
        let limited_token = random().unwrap();
        state
            .db
            .save_operator_session(
                &format!("session:{}", digest(&limited_token)),
                &serde_json::to_string(&limited_session).unwrap(),
                crate::db::unix_millis() / 1000 + 900,
            )
            .await
            .unwrap();
        for path in ["/internal/v1/tenants", "/internal/v1/plugins"] {
            let expected = if path.ends_with("tenants") {
                StatusCode::OK
            } else {
                StatusCode::FORBIDDEN
            };
            let mut request = browser("GET", path, "");
            request.headers_mut().insert(
                header::COOKIE,
                HeaderValue::from_str(&format!("{COOKIE}={limited_token}")).unwrap(),
            );
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(
                response.status(),
                expected,
                "cookie scope remains endpoint-specific: {path}"
            );
            if expected == StatusCode::OK {
                let bytes = axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                    json!([{"external_id":"route-boundary"}])
                );
            }
            // Explicit bearer is authoritative even alongside the privileged cookie.
            for (bearer, status) in [
                (&principal.token, StatusCode::OK),
                (&limited.token, expected),
            ] {
                let mut request = browser("GET", path, "");
                request.headers_mut().insert(
                    header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap(),
                );
                let response = app.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), status);
                assert!(
                    !response
                        .headers()
                        .contains_key("x-mtc-operator-session-epoch")
                );
            }
            let mut invalid = browser("GET", path, "");
            invalid.headers_mut().insert(
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer invalid"),
            );
            assert_eq!(
                app.clone().oneshot(invalid).await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
            let mut foreign_origin = browser("GET", path, "");
            foreign_origin.headers_mut().insert(
                header::ORIGIN,
                HeaderValue::from_static("https://foreign.example.test"),
            );
            assert_eq!(
                app.clone().oneshot(foreign_origin).await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let machine_directory = axum::http::Request::get("/internal/v1/tenants")
            .header(header::AUTHORIZATION, format!("Bearer {}", principal.token))
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(machine_directory).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !response
                .headers()
                .contains_key("x-mtc-operator-session-epoch")
        );
        for host in ["operator.example.test", "portal.example.test"] {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::get("/?view=providers")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "root serves the SPA directly for {host}"
            );
            assert!(!response.headers().contains_key(header::LOCATION));
        }
        // An explicit invalid bearer never falls back to a valid browser cookie.
        let mut invalid = browser("GET", "/internal/v1/tenants", "");
        invalid.headers_mut().insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer mtc:authentik-browser"),
        );
        assert_eq!(
            app.clone().oneshot(invalid).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        let body = r#"{"tenant_external_id":"route-boundary","principal_external_id":"cloud-person","currency":"USD"}"#;
        let cloud = "/internal/v1/integrations/memeloop-cloud/principals/ensure";
        assert_eq!(
            app.clone()
                .oneshot(browser("POST", cloud, body))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let machine = axum::http::Request::post(cloud)
            .header(header::AUTHORIZATION, format!("Bearer {}", principal.token))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(machine).await.unwrap().status(),
            StatusCode::OK
        );
        for path in ["/metrics", "/internal/v1/native-oauth-imports/capabilities"] {
            assert_eq!(
                app.clone()
                    .oneshot(browser("GET", path, ""))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            let machine = axum::http::Request::get(path)
                .header(header::AUTHORIZATION, format!("Bearer {}", principal.token))
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                app.clone().oneshot(machine).await.unwrap().status(),
                StatusCode::OK,
                "machine route {path}"
            );
        }
        let no_cookie = axum::http::Request::get("/operator/auth/session")
            .header("sec-fetch-site", "same-origin")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(no_cookie).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        let copy_path = format!("/internal/v1/service-tokens/{}/copy", principal.service_id);
        let anonymous_copy = axum::http::Request::post(copy_path.as_str())
            .header(header::ORIGIN, "https://operator.example.test")
            .header("sec-fetch-site", "same-origin")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(anonymous_copy).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            app.clone()
                .oneshot(browser("POST", &copy_path, ""))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        let mut permitted = browser("POST", &copy_path, "");
        permitted.headers_mut().insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{COOKIE}={copy_cookie}")).unwrap(),
        );
        let copied = app.clone().oneshot(permitted).await.unwrap();
        assert_eq!(copied.status(), StatusCode::OK);
        assert_eq!(copied.headers()[header::CACHE_CONTROL], "no-store");
        let bytes = axum::body::to_bytes(copied.into_body(), 4096)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes)
            .expect("credential-copy response must decode without exposing credentials");
        assert!(
            value["token"].as_str() == Some(principal.token.as_str()),
            "credential copy returns the original token"
        );
        assert_eq!(value["credential_generation"], 1);
        let mut epochs = Vec::new();
        for _ in 0..2 {
            let response = app
                .clone()
                .oneshot(browser("GET", "/operator/auth/session", ""))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            let bytes = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                value,
                json!({
                    "session_epoch": session.session_epoch,
                    "display_name": "interactive and machine boundary fixture",
                    "authorization_scope": "global",
                    "scopes": ["keys:write", "requests:read", "plugins:read", "metrics:read", "upstreams:import:write"],
                    "groups": null,
                    "roles": null,
                })
            );
            let epoch = value["session_epoch"].as_str().unwrap();
            assert_eq!(Uuid::parse_str(epoch).unwrap(), session.session_epoch);
            assert_ne!(epoch, token);
            epochs.push(epoch.to_owned());
        }
        assert_eq!(epochs[0], epochs[1], "F5 keeps the login cycle");
        assert_eq!(
            app.clone()
                .oneshot(browser("POST", "/operator/auth/logout", ""))
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
        for path in ["/internal/v1/tenants", "/internal/v1/plugins"] {
            assert_eq!(
                app.clone()
                    .oneshot(browser("GET", path, ""))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(
            app.clone()
                .oneshot(browser("GET", "/operator/auth/session", ""))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        db.save_operator_session(
            &format!("session:{}", digest(&token)),
            &serde_json::to_string(&session).unwrap(),
            crate::db::unix_millis() / 1000 + 900,
        )
        .await
        .unwrap();
        db.revoke_operator_human_grant(issuer, selector)
            .await
            .unwrap();
        assert_eq!(
            app.clone()
                .oneshot(browser("GET", "/operator/auth/session", ""))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        db.create_operator_human_grant(
            issuer,
            selector,
            principal.service_id,
            &["requests:read".into()],
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            app.oneshot(browser("GET", "/operator/auth/session", ""))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    #[test]
    fn return_to_accepts_only_builtin_routes_and_known_navigation_context() {
        assert_eq!(
            operator_return_to("/requests").as_deref(),
            Some("/requests")
        );
        assert_eq!(
            operator_return_to("/proxy-groups?tenant=team&account=account-1").as_deref(),
            Some("/proxy-groups?account=account-1&tenant=team")
        );
        for rejected in [
            "/",
            "//external.example/requests",
            "https://external.example/requests",
            r"/\external.example",
            "/%72equests",
            "/requests/",
            "/requests?token=example",
            "/requests#fragment",
            "/v1",
            "/portal",
            "/operator/auth/login",
            "/unknown",
            "/proxy-groups?account=a&account=b",
            "/proxy-groups?tenant=%0a",
        ] {
            assert_eq!(operator_return_to(rejected), None, "{rejected}");
        }
    }

    #[test]
    fn client_secret_basic_encodes_reserved_characters() {
        assert_eq!(basic_component("id:with space+"), "id%3Awith+space%2B");
    }
    #[test]
    fn access_token_hash_is_required_when_claimed() {
        let hash = Sha256::digest(b"access-token-fixture");
        let expected = URL_SAFE_NO_PAD.encode(&hash[..16]);
        assert!(verify_access_token_hash(Some(&expected), Some("access-token-fixture")).is_ok());
        assert!(verify_access_token_hash(Some(&expected), None).is_err());
        assert!(verify_access_token_hash(Some(&expected), Some("other-token")).is_err());
    }
    #[test]
    fn signed_id_token_validation_matrix() {
        use std::process::{Command, Stdio};
        let dir = tempfile::tempdir().unwrap();
        let private = dir.path().join("generated-test-key.pem");
        let public = dir.path().join("generated-test-public.pem");
        assert!(
            Command::new("openssl")
                .args([
                    "genpkey",
                    "-algorithm",
                    "RSA",
                    "-pkeyopt",
                    "rsa_keygen_bits:2048",
                    "-out"
                ])
                .arg(&private)
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("openssl")
                .args(["rsa", "-in"])
                .arg(&private)
                .args(["-RSAPublicKey_out", "-outform", "DER", "-out"])
                .arg(&public)
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        let private_der = dir.path().join("generated-test-key.der");
        assert!(
            Command::new("openssl")
                .args(["rsa", "-in"])
                .arg(&private)
                .args(["-traditional", "-outform", "DER", "-out"])
                .arg(&private_der)
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        let signing = jsonwebtoken::EncodingKey::from_rsa_der(&std::fs::read(private_der).unwrap());
        let verifying = jsonwebtoken::DecodingKey::from_rsa_der(&std::fs::read(public).unwrap());
        let now = crate::db::unix_millis() / 1000;
        let base = json!({"iss":"https://issuer.example.test/", "aud":"console", "sub":"opaque-sub", "nonce":"browser-nonce", "iat":now, "exp":now+600});
        let check = |claims: &serde_json::Value| {
            let token = jsonwebtoken::encode(
                &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
                claims,
                &signing,
            )
            .unwrap();
            verify_id_token(
                &token,
                &verifying,
                "https://issuer.example.test/",
                "console",
                "browser-nonce",
                now,
            )
        };
        assert!(check(&base).is_ok());
        for (field, value) in [
            ("iss", json!("https://other.example.test/")),
            ("aud", json!("other")),
            ("nonce", json!("other")),
            ("exp", json!(now - 600)),
            ("iat", json!(now + 600)),
            ("nbf", json!(now + 600)),
            ("azp", json!("other")),
            ("sub", json!("")),
            ("aud", json!(["console", "other"])),
        ] {
            let mut claims = base.clone();
            claims[field] = value;
            assert!(check(&claims).is_err(), "must reject invalid {field}");
        }
        let mut multi = base.clone();
        multi["aud"] = json!(["console", "other"]);
        multi["azp"] = json!("console");
        assert!(check(&multi).is_ok());
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::default(),
            &base,
            &jsonwebtoken::EncodingKey::from_secret(b"generated-test-only-hmac-key"),
        )
        .unwrap();
        assert!(
            verify_id_token(
                &token,
                &verifying,
                "https://issuer.example.test/",
                "console",
                "browser-nonce",
                now
            )
            .is_err()
        );
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
            &base,
            &signing,
        )
        .unwrap();
        let mut forged = token.into_bytes();
        let offset = forged.iter().rposition(|v| *v == b'.').unwrap() + 1;
        forged[offset] = if forged[offset] == b'A' { b'B' } else { b'A' };
        assert!(
            verify_id_token(
                std::str::from_utf8(&forged).unwrap(),
                &verifying,
                "https://issuer.example.test/",
                "console",
                "browser-nonce",
                now
            )
            .is_err()
        );
    }
    #[test]
    fn tabs_keep_independent_login_cookies_across_split_headers() {
        let mut headers = HeaderMap::new();
        for tab in ["first", "second"] {
            let pair = format!("{}={}", flow_cookie(tab), digest(tab));
            headers.append(header::COOKIE, HeaderValue::from_str(&pair).unwrap());
        }
        for tab in ["second", "first"] {
            assert_eq!(cookie(&headers, &flow_cookie(tab)).unwrap(), digest(tab));
        }
    }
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
