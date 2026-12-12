use super::*;

mod oidc;
use oidc::OidcConfig as AuthentikOperator;
pub(super) use oidc::{callback, login, logout, session_context};

fn browser_request(headers: &HeaderMap, origin: &str) -> bool {
    // Fetch Metadata and Origin come from the browser; ingress identity headers
    // never establish a session.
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
    !uid.is_empty() && uid.len() <= 255 && !uid.chars().any(char::is_control)
}

pub(super) async fn authenticate(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<AuthenticatedService, AppError> {
    Ok(authenticate_context(headers, state).await?.0)
}

pub(super) async fn authenticate_context(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<(AuthenticatedService, Uuid), AppError> {
    let config = AuthentikOperator::configured().ok_or(AppError::Unauthorized)?;
    if !browser_request(headers, &config.origin.origin().ascii_serialization())
        || !state
            .service_auth_role
            .is_some_and(RuntimeRole::serves_control)
    {
        return Err(AppError::Unauthorized);
    }
    oidc::authenticate_context(headers, state, &config).await
}

pub(super) async fn refresh_grant(headers: &HeaderMap, state: &AppState) -> Result<Uuid, AppError> {
    let config = AuthentikOperator::configured().ok_or(AppError::Unauthorized)?;
    if !browser_request(headers, &config.origin.origin().ascii_serialization())
        || !state.operator_browser_auth
        || !state
            .service_auth_role
            .is_some_and(RuntimeRole::serves_control)
    {
        return Err(AppError::Unauthorized);
    }
    oidc::refresh_grant(headers, state, &config).await
}

pub(super) fn operator_origin() -> Option<url::Url> {
    let origin = url::Url::parse(&std::env::var("MTC_OPERATOR_ORIGIN").ok()?).ok()?;
    (origin.scheme() == "https"
        && origin.host_str().is_some()
        && origin.path() == "/"
        && origin.username().is_empty()
        && origin.password().is_none()
        && origin.query().is_none()
        && origin.fragment().is_none())
    .then_some(origin)
}

pub(super) async fn mode() -> Response {
    let unified = AuthentikOperator::configured().is_some();
    let operator_origin = operator_origin().map(|origin| origin.origin().ascii_serialization());
    let status = if !unified
        && [
            "MTC_OPERATOR_ORIGIN",
            "MTC_OPERATOR_OIDC_CLIENT_ID",
            "MTC_OPERATOR_OIDC_CLIENT_SECRET",
            "MTC_OPERATOR_OIDC_ISSUER",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "unified": unified, "operator_origin": operator_origin })),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IdentityLink {
    subject: String,
    service_principal_id: Uuid,
    scopes: Vec<String>,
    #[serde(default)]
    kind: SelectorKind,
    tenant_external_id: Option<String>,
}

pub(super) async fn link(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<IdentityLink>,
) -> Result<StatusCode, AppError> {
    // Link management remains an explicit operation by an existing global
    // credential administrator; a browser session cannot grant other logins.
    let service = super::auth::require_service(&headers, &state, "service_tokens:write").await?;
    super::auth::require_global_service(&service)?;
    let config = AuthentikOperator::configured().ok_or(AppError::NotFound)?;
    if !valid_uid(&input.subject) {
        return Err(AppError::BadRequest("Invalid authentik subject".into()));
    }
    state
        .db
        .create_operator_human_grant(
            config.issuer.as_str(),
            input.kind.selector(&input.subject),
            input.service_principal_id,
            &input.scopes,
            input.tenant_external_id.as_deref(),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SelectorKind {
    #[default]
    Subject,
    Group,
    Role,
}

impl SelectorKind {
    fn selector<'a>(&self, id: &'a str) -> crate::db::OperatorGrantSelector<'a> {
        use crate::db::OperatorGrantSelector;
        match self {
            Self::Subject => OperatorGrantSelector::Subject(id),
            Self::Group => OperatorGrantSelector::Group(id),
            Self::Role => OperatorGrantSelector::Role(id),
        }
    }
}

#[derive(Deserialize)]
pub(super) struct UnlinkQuery {
    #[serde(default)]
    kind: SelectorKind,
}

pub(super) async fn unlink(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(subject): Path<String>,
    Query(query): Query<UnlinkQuery>,
) -> Result<StatusCode, AppError> {
    let service = super::auth::require_service(&headers, &state, "service_tokens:write").await?;
    super::auth::require_global_service(&service)?;
    let config = AuthentikOperator::configured().ok_or(AppError::NotFound)?;
    if !valid_uid(&subject) {
        return Err(AppError::BadRequest("Invalid authentik subject".into()));
    }
    state
        .db
        .revoke_operator_human_grant(config.issuer.as_str(), query.kind.selector(&subject))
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
