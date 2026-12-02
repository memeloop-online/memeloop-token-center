use super::*;

const SESSION_MARKER: &str = "mtc:authentik-browser";
const UID_HEADER: &str = "x-authentik-uid";

struct AuthentikOperator {
    origin: url::Url,
    outpost: url::Url,
    issuer: url::Url,
}

impl AuthentikOperator {
    fn configured() -> Option<Self> {
        let origin = url::Url::parse(&std::env::var("MTC_OPERATOR_ORIGIN").ok()?).ok()?;
        let outpost =
            url::Url::parse(&std::env::var("MTC_OPERATOR_AUTHENTIK_OUTPOST").ok()?).ok()?;
        let issuer = url::Url::parse(&std::env::var("MTC_OPERATOR_AUTHENTIK_ISSUER").ok()?).ok()?;
        if origin.scheme() != "https"
            || origin.host_str().is_none()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || !matches!(outpost.scheme(), "https" | "http")
            || outpost.host_str().is_none()
            || !outpost.username().is_empty()
            || outpost.password().is_some()
            || outpost.path() != "/outpost.goauthentik.io/auth/traefik"
            || outpost.query().is_some()
            || outpost.fragment().is_some()
            || issuer.scheme() != "https"
            || issuer.host_str().is_none()
            || !issuer.username().is_empty()
            || issuer.password().is_some()
            || issuer.query().is_some()
            || issuer.fragment().is_some()
        {
            return None;
        }
        Some(Self {
            origin,
            outpost,
            issuer,
        })
    }
}

pub(super) fn is_session_marker(value: &str) -> bool {
    value == SESSION_MARKER
}

fn browser_request(headers: &HeaderMap, origin: &str) -> bool {
    // Fetch Metadata and Origin both come from the browser. The marker is
    // not a credential, and we never accept ingress-supplied identity headers.
    only_header(headers, "sec-fetch-site") == Some("same-origin")
        && (!headers.contains_key(header::ORIGIN) || only_header(headers, "origin") == Some(origin))
}

fn only_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn valid_uid(uid: &str) -> bool {
    uid.len() == 64 && uid.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(super) async fn authenticate(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<AuthenticatedService, AppError> {
    let config = AuthentikOperator::configured().ok_or(AppError::Unauthorized)?;
    let origin = config.origin.origin().ascii_serialization();
    if !browser_request(headers, &origin)
        || !state
            .service_auth_role
            .is_some_and(RuntimeRole::serves_control)
    {
        return Err(AppError::Unauthorized);
    }
    let cookie = only_header(headers, "cookie")
        .filter(|value| !value.is_empty() && value.len() <= 12_288)
        .ok_or(AppError::Unauthorized)?;
    // This client only calls the configured, trusted outpost. Never follow a
    // redirect or forward application bearer credentials, supplied host, or
    // identity headers.
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    let client = if let Some(client) = CLIENT.get() {
        client
    } else {
        let initialized = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| AppError::internal("operator_outpost_client"))?;
        CLIENT.get_or_init(|| initialized)
    };
    let response = client
        .get(config.outpost)
        .header(header::COOKIE, cookie)
        .header("X-Forwarded-Proto", "https")
        .header("X-Forwarded-Host", origin.trim_start_matches("https://"))
        .header("X-Forwarded-Uri", "/operator")
        .header("X-Forwarded-Method", "GET")
        .send()
        .await
        .map_err(|_| AppError::internal("operator_outpost_unavailable"))?;
    if !response.status().is_success() {
        return Err(AppError::Unauthorized);
    }
    let subject = only_header(response.headers(), UID_HEADER)
        .filter(|uid| valid_uid(uid))
        .ok_or(AppError::Unauthorized)?;
    state
        .db
        .authenticate_operator_identity(config.issuer.as_str(), subject)
        .await
}

pub(super) async fn mode() -> Response {
    let unified = AuthentikOperator::configured().is_some();
    let has_settings = [
        "MTC_OPERATOR_ORIGIN",
        "MTC_OPERATOR_AUTHENTIK_OUTPOST",
        "MTC_OPERATOR_AUTHENTIK_ISSUER",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some());
    let status = if has_settings && !unified {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "unified": unified })),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IdentityLink {
    subject: String,
    service_principal_id: Uuid,
}

pub(super) async fn link(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<IdentityLink>,
) -> Result<StatusCode, AppError> {
    // Link management remains an explicit operation by an existing global
    // credential administrator; a browser session cannot grant other logins.
    if only_header(&headers, "authorization") == Some("Bearer mtc:authentik-browser") {
        return Err(AppError::Forbidden);
    }
    let service = super::auth::require_service(&headers, &state, "service_tokens:write").await?;
    super::auth::require_global_service(&service)?;
    let config = AuthentikOperator::configured().ok_or(AppError::NotFound)?;
    if !valid_uid(&input.subject) {
        return Err(AppError::BadRequest("Invalid authentik subject".into()));
    }
    state
        .db
        .link_operator_identity(
            config.issuer.as_str(),
            &input.subject,
            input.service_principal_id,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn unlink(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(subject): Path<String>,
) -> Result<StatusCode, AppError> {
    if only_header(&headers, "authorization") == Some("Bearer mtc:authentik-browser") {
        return Err(AppError::Forbidden);
    }
    let service = super::auth::require_service(&headers, &state, "service_tokens:write").await?;
    super::auth::require_global_service(&service)?;
    let config = AuthentikOperator::configured().ok_or(AppError::NotFound)?;
    if !valid_uid(&subject) {
        return Err(AppError::BadRequest("Invalid authentik subject".into()));
    }
    state
        .db
        .unlink_operator_identity(config.issuer.as_str(), &subject)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_same_origin_browser_fetch_metadata() {
        let origin = "https://operator.example.test";
        let mut h = HeaderMap::new();
        assert!(!browser_request(&h, origin));
        h.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
        assert!(browser_request(&h, origin));
        h.insert(
            "origin",
            HeaderValue::from_static("https://other.example.test"),
        );
        assert!(!browser_request(&h, origin));
        h.insert(
            "origin",
            HeaderValue::from_static("https://operator.example.test"),
        );
        assert!(browser_request(&h, origin));
        h.append("sec-fetch-site", HeaderValue::from_static("cross-site"));
        assert!(!browser_request(&h, origin));
    }
}
