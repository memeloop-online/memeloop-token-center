use super::*;

const SESSION_MARKER: &str = "mtc:authentik-browser";

mod oidc;
use oidc::OidcConfig as AuthentikOperator;
pub(super) use oidc::{callback, login, logout};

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
    !uid.is_empty() && uid.len() <= 255 && !uid.chars().any(char::is_control)
}

pub(super) async fn authenticate(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<AuthenticatedService, AppError> {
    let config = AuthentikOperator::configured().ok_or(AppError::Unauthorized)?;
    if !browser_request(headers, &config.origin.origin().ascii_serialization())
        || !state
            .service_auth_role
            .is_some_and(RuntimeRole::serves_control)
    {
        return Err(AppError::Unauthorized);
    }
    oidc::authenticate(headers, state, &config).await
}

fn has_login_settings(present: impl Fn(&str) -> bool) -> bool {
    [
        "MTC_OPERATOR_ORIGIN",
        "MTC_OPERATOR_OIDC_CLIENT_ID",
        "MTC_OPERATOR_OIDC_CLIENT_SECRET",
        "MTC_OPERATOR_OIDC_ISSUER",
    ]
    .iter()
    .any(|name| present(name))
}

pub(super) async fn mode() -> Response {
    let unified = AuthentikOperator::configured().is_some();
    let has_settings = has_login_settings(|name| std::env::var_os(name).is_some());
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
    fn secret_only_configuration_is_not_legacy() {
        assert!(has_login_settings(
            |name| name == "MTC_OPERATOR_OIDC_CLIENT_SECRET"
        ));
        assert!(!has_login_settings(|_| false));
    }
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
