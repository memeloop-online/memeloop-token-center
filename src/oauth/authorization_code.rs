//! Host-owned standard authorization-code + S256 flow for provider contributions.
//! Plugins declare endpoints; the host owns state, credentials and proxy transport.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use url::Url;
use uuid::Uuid;

use super::OAuthRefreshRequestGuard;
use crate::{
    db::{BeginOAuthLoginSession, Database, OAuthLoginClaim, OAuthLoginSessionReference},
    error::AppError,
    network::{self, OutboundScope},
    plain_json::{decode_handle, encode_handle},
    provider::{
        OAuthAdapterContribution, OAuthFlowKind, OAuthIdentityContribution, OAuthResponseMode,
        OAuthTokenEncoding, UpstreamCredential,
    },
};

pub const FLOW: &str = "generic_authorization_code";
pub(crate) fn supports_managed_transport(credential: &UpstreamCredential) -> bool {
    credential.auth_kind() == "oauth" && installed_state(credential).is_ok()
}
pub const CLIENT_DEFAULTS_ENV: &str = "MTC_PROVIDER_OAUTH_CLIENT_DEFAULTS_JSON";
const READY_RECOVERY_MILLIS: i64 = 24 * 60 * 60 * 1000;

pub(crate) fn validate_contribution(adapter: &OAuthAdapterContribution) -> Result<(), AppError> {
    if (adapter.authorization_code.is_some()
        || adapter.identity.is_some()
        || adapter.response_mode.is_some())
        && adapter.flow_kind != OAuthFlowKind::AuthorizationCodePkce
    {
        return Err(AppError::BadRequest(
            "authorization-code settings require PKCE".into(),
        ));
    }
    if let Some(identity) = &adapter.identity {
        validate_identity_contribution(identity)?;
    }
    if let Some(client) = adapter
        .authorization_code
        .as_ref()
        .and_then(|settings| settings.client_default.as_ref())
    {
        validate_client(&ClientConfig {
            client_id: client.client_id.clone(),
            redirect_uri: client.redirect_uri.clone(),
            scopes: client.scopes.clone(),
            client_secret: None,
        })?;
    }
    Ok(())
}

pub(crate) fn default_client(
    provider: &str,
    adapter: &OAuthAdapterContribution,
) -> Result<ClientConfig, AppError> {
    validate_contribution(adapter)?;
    if let Some(client) = adapter
        .authorization_code
        .as_ref()
        .and_then(|settings| settings.client_default.as_ref())
    {
        return Ok(ClientConfig {
            client_id: client.client_id.clone(),
            redirect_uri: client.redirect_uri.clone(),
            scopes: client.scopes.clone(),
            client_secret: None,
        });
    }
    deployment_client_default(provider)
}

pub(crate) fn validate_installed_contribution(
    credential: &UpstreamCredential,
    adapter: &OAuthAdapterContribution,
) -> Result<(), AppError> {
    validate_contribution(adapter)?;
    let installed = installed_state(credential)?;
    if installed
        .adapter
        .as_ref()
        .is_some_and(|original| original != adapter)
        || (installed.adapter.is_none()
            && (adapter.authorization_code.is_some()
                || adapter.identity.as_ref().is_some_and(|identity| {
                    !identity.headers.is_empty()
                        || installed
                            .provider_identity
                            .as_ref()
                            .is_none_or(|original| original.url != identity.url)
                })))
    {
        return Err(AppError::Conflict(
            "OAuth contribution changed; reconnect this account".into(),
        ));
    }
    Ok(())
}

/// Deployment-owned Secret injection. Values never appear in config debug or
/// public catalog JSON; the chosen client is snapshotted into the AEAD session.
pub fn deployment_client_default(provider: &str) -> Result<ClientConfig, AppError> {
    let raw = std::env::var(CLIENT_DEFAULTS_ENV).map_err(|_| {
        AppError::Conflict("default OAuth client configuration is not provisioned".into())
    })?;
    if raw.len() > 64 * 1024 {
        return Err(AppError::Conflict(
            "default OAuth client configuration exceeds limits".into(),
        ));
    }
    let mut clients: std::collections::BTreeMap<String, ClientConfig> = serde_json::from_str(&raw)
        .map_err(|_| AppError::Conflict("default OAuth client configuration is invalid".into()))?;
    let client = clients.remove(provider).ok_or_else(|| {
        AppError::Conflict(
            "default OAuth client configuration is not provisioned for this provider".into(),
        )
    })?;
    validate_client(&client)?;
    Ok(client)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    pub client_id: String,
    pub redirect_uri: String,
    pub scopes: Vec<String>,
    /// Only needed by clients whose token endpoint requires this parameter.
    /// This struct belongs in encrypted session/credential state, never public config.
    pub client_secret: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RefreshState {
    #[serde(default)]
    adapter: Option<OAuthAdapterContribution>,
    client_id: String,
    client_secret: Option<String>,
    refresh_url: String,
    network_scope: OutboundScope,
    #[serde(default)]
    login_client: Option<ClientConfig>,
    #[serde(default)]
    identity: Option<GoogleIdentity>,
    #[serde(default)]
    provider_identity: Option<ProviderIdentity>,
}

/// Explicit migration declaration supplied by a verified provider manifest.
/// Callers must bind the declaration to the old driver and perform credential
/// generation CAS before publishing the returned credential.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LegacyCredentialMapping {
    pub schema: String,
    pub oauth_driver: String,
    pub provider_driver: String,
    pub identity_pointer: String,
    pub original_client: ClientConfig,
    pub original_refresh_url: String,
}

pub(crate) fn adopt_legacy_credential(
    current: &UpstreamCredential,
    adapter: &OAuthAdapterContribution,
    mapping: &LegacyCredentialMapping,
) -> Result<UpstreamCredential, AppError> {
    validate_contribution(adapter)?;
    validate_client(&mapping.original_client)?;
    let fail = || {
        AppError::Conflict(
            "Legacy OAuth identity or client cannot be proven; reconnect this account".into(),
        )
    };
    let old = current.adapter_state().ok_or_else(fail)?;
    if mapping.schema.is_empty()
        || old.get("schema").and_then(Value::as_str) != Some(mapping.schema.as_str())
        || mapping.original_refresh_url != adapter.refresh_url
        || !mapping.identity_pointer.starts_with('/')
    {
        return Err(fail());
    }
    let identity = old
        .pointer(&mapping.identity_pointer)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(fail)?;
    let declaration = adapter.identity.as_ref().ok_or_else(fail)?;
    let client = default_client("", adapter)?;
    if client != mapping.original_client {
        return Err(fail());
    }
    let mut next = current.clone();
    let UpstreamCredential::OAuth { adapter_state, .. } = &mut next else {
        return Err(fail());
    };
    let mut migrated = old.clone();
    migrated["authorization_code"] = json!(RefreshState {
        adapter: Some(adapter.clone()),
        client_id: client.client_id.clone(),
        client_secret: client.client_secret.clone(),
        refresh_url: adapter.refresh_url.clone(),
        network_scope: OutboundScope::Public,
        login_client: Some(client),
        identity: None,
        provider_identity: Some(ProviderIdentity {
            url: declaration.url.clone(),
            id: identity.to_owned()
        }),
    });
    *adapter_state = Some(migrated);
    validate_installed_contribution(&next, adapter)?;
    Ok(next)
}

/// Account id bound through the signed provider contribution's declared
/// identity read. The URL is persisted so reauthorization compares the exact
/// declared source, not just the id value.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ProviderIdentity {
    url: String,
    id: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct GoogleIdentity {
    issuer: String,
    subject: String,
}

const GOOGLE_ISSUER: &str = "https://accounts.google.com";
const GOOGLE_USERINFO: &str = "https://www.googleapis.com/oauth2/v2/userinfo";

fn installed_state(credential: &UpstreamCredential) -> Result<RefreshState, AppError> {
    serde_json::from_value(
        credential
            .adapter_state()
            .and_then(|value| value.get("authorization_code"))
            .cloned()
            .ok_or_else(|| {
                AppError::Conflict(
                    "original OAuth identity and client settings are unavailable".into(),
                )
            })?,
    )
    .map_err(|_| {
        AppError::Conflict("original OAuth identity and client settings are invalid".into())
    })
}

pub(crate) fn supports_reauthorization(credential: &UpstreamCredential) -> bool {
    installed_state(credential).is_ok_and(|state| {
        state.login_client.as_ref().is_some_and(|client| {
            validate_client(client).is_ok()
                && client.client_id == state.client_id
                && client.client_secret == state.client_secret
        }) && (state.identity.as_ref().is_some_and(|identity| {
            identity.issuer == GOOGLE_ISSUER && valid_google_subject(&identity.subject)
        }) || state
            .provider_identity
            .as_ref()
            .is_some_and(|identity| valid_provider_identity_id(&identity.id)))
    })
}

fn valid_google_subject(subject: &str) -> bool {
    !subject.is_empty()
        && subject.len() <= 512
        && subject.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

fn valid_provider_identity_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 512 && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

/// The identity endpoint ships inside the signed provider contribution and is
/// reviewed at install time, the same trust class as the token/refresh URLs
/// that also receive credentials. It is never accepted from runtime request
/// payloads. Validation here is defense in depth: HTTPS only, no embedded
/// credentials, no fragment, bounded length, and a bounded RFC 6901 pointer.
fn validate_identity_contribution(identity: &OAuthIdentityContribution) -> Result<(), AppError> {
    identity.headers.validate()?;
    if identity.url.len() > 2048 {
        return Err(AppError::BadRequest(
            "OAuth identity URL is too long".into(),
        ));
    }
    let url = Url::parse(&identity.url)
        .map_err(|_| AppError::BadRequest("invalid OAuth identity URL".into()))?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none()
    {
        return Err(AppError::BadRequest(
            "OAuth identity URL must be a credential-free HTTPS URL".into(),
        ));
    }
    let pointer = &identity.id_pointer;
    if pointer.len() > 256
        || !pointer.starts_with('/')
        || pointer.split('/').skip(1).any(|segment| segment.is_empty())
        || pointer.bytes().any(|byte| byte < 0x20)
    {
        return Err(AppError::BadRequest(
            "OAuth identity id pointer must be a non-empty-segment JSON pointer".into(),
        ));
    }
    Ok(())
}

/// Fragment-manual completion: the provider page displays `code#state` and the
/// operator pastes it verbatim. There is no reachable redirect to match.
fn fragment_manual_code(pasted: &str, state: &str) -> Result<String, AppError> {
    let invalid = || AppError::BadRequest("OAuth completion must be code#state".into());
    let Some((code, pasted_state)) = pasted.split_once('#') else {
        return Err(invalid());
    };
    if code.is_empty()
        || code.len() > 8192
        || pasted_state.is_empty()
        || pasted_state.len() > 8192
        || pasted_state.contains('#')
        || pasted_state.as_bytes().ct_eq(state.as_bytes()).unwrap_u8() != 1
    {
        return Err(invalid());
    }
    Ok(code.to_owned())
}

/// Google owns both this fixed HTTPS endpoint and the returned account id.
/// Never use a display email, Cloud project, or decoded/unverified JWT as identity.
pub(crate) async fn bind_google_identity(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &mut UpstreamCredential,
) -> Result<(), AppError> {
    let identity = read_google_identity(http, credential, GOOGLE_USERINFO, false).await?;
    let UpstreamCredential::OAuth {
        adapter_state: Some(state),
        ..
    } = credential
    else {
        return Err(AppError::internal(
            "authorization_code_bind_google_identity_1",
        ));
    };
    state["authorization_code"]["identity"] = serde_json::to_value(identity)
        .map_err(|_| AppError::internal("authorization_code_bind_google_identity_1"))?;
    Ok(())
}

async fn read_google_identity(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &UpstreamCredential,
    endpoint: &str,
    test_loopback: bool,
) -> Result<GoogleIdentity, AppError> {
    let http = network::client_for_config_url_no_retry(
        &crate::http_settings::scoped(http, crate::http_settings::HttpPurpose::Oauth),
        endpoint,
        &json!({"network_scope":"public"}),
        credential.proxy(),
        test_loopback,
    )
    .await?;
    let response = credential
        .apply(http.get(endpoint), crate::db::unix_millis())?
        .send()
        .await
        .map_err(|_| AppError::upstream("google_account_identity_request_failed"))?;
    let status = response.status();
    let bytes = super::bounded_body(response).await?;
    if !status.is_success() {
        return Err(AppError::upstream_status(
            "google_account_identity_returned_http",
            status.as_u16(),
        ));
    }
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| AppError::upstream("google_account_identity_response_is_invalid"))?;
    let subject = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|subject| valid_google_subject(subject))
        .ok_or_else(|| AppError::upstream("google_account_identity_is_missing"))?;
    Ok(GoogleIdentity {
        issuer: GOOGLE_ISSUER.into(),
        subject: subject.into(),
    })
}

/// Read the declared identity endpoint with the fresh token and persist the
/// account id. Mirrors the Google path: bounded body, provider network scope,
/// and only the declared pointer is read.
pub(crate) async fn bind_declared_identity(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &mut UpstreamCredential,
    contribution: &OAuthIdentityContribution,
    provider_config: &Value,
) -> Result<(), AppError> {
    validate_identity_contribution(contribution)?;
    bind_declared_identity_with_transport(http, credential, contribution, provider_config, false)
        .await
}

async fn bind_declared_identity_with_transport(
    http: &dyn crate::http_settings::HttpClientSource,
    credential: &mut UpstreamCredential,
    contribution: &OAuthIdentityContribution,
    provider_config: &Value,
    allow_test_loopback: bool,
) -> Result<(), AppError> {
    contribution.headers.validate()?;
    let http = network::client_for_config_url_no_retry(
        &crate::http_settings::scoped(http, crate::http_settings::HttpPurpose::Oauth),
        &contribution.url,
        provider_config,
        credential.proxy(),
        allow_test_loopback,
    )
    .await?;
    let response = credential
        .apply(
            contribution.headers.apply(http.get(&contribution.url))?,
            crate::db::unix_millis(),
        )?
        .send()
        .await
        .map_err(|_| AppError::upstream("account_identity_request_failed"))?;
    let status = response.status();
    let bytes = super::bounded_body(response).await?;
    if !status.is_success() {
        return Err(AppError::upstream_status(
            "account_identity_returned_http",
            status.as_u16(),
        ));
    }
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| AppError::upstream("account_identity_response_is_invalid"))?;
    let id = value
        .pointer(&contribution.id_pointer)
        .and_then(Value::as_str)
        .filter(|id| valid_provider_identity_id(id))
        .ok_or_else(|| AppError::upstream("account_identity_is_missing"))?;
    let identity = ProviderIdentity {
        url: contribution.url.clone(),
        id: id.to_owned(),
    };
    let UpstreamCredential::OAuth {
        adapter_state: Some(state),
        ..
    } = credential
    else {
        return Err(AppError::internal(
            "authorization_code_bind_declared_identity_with_transport_1",
        ));
    };
    state["authorization_code"]["provider_identity"] =
        serde_json::to_value(identity).map_err(|_| {
            AppError::internal("authorization_code_bind_declared_identity_with_transport_1")
        })?;
    Ok(())
}

pub(crate) fn same_reauthorization_identity(
    current: &UpstreamCredential,
    next: &UpstreamCredential,
) -> bool {
    supports_reauthorization(current)
        && supports_reauthorization(next)
        && installed_state(next).is_ok_and(|state| match state.adapter {
            Some(adapter) => validate_installed_contribution(current, &adapter).is_ok(),
            None => installed_state(current).is_ok_and(|state| state.adapter.is_none()),
        })
        && installed_state(current).ok().map(|state| state.refresh_url)
            == installed_state(next).ok().map(|state| state.refresh_url)
        && installed_state(current)
            .ok()
            .and_then(|state| state.login_client)
            == installed_state(next)
                .ok()
                .and_then(|state| state.login_client)
        && installed_state(current)
            .ok()
            .and_then(|state| state.identity)
            == installed_state(next).ok().and_then(|state| state.identity)
        && installed_state(current)
            .ok()
            .and_then(|state| state.provider_identity)
            == installed_state(next)
                .ok()
                .and_then(|state| state.provider_identity)
}

fn refresh_state(input: &StartInput) -> Result<Value, AppError> {
    let state = json!({"authorization_code": RefreshState {
        adapter: Some(input.adapter.clone()),
        client_id: input.client.client_id.clone(),
        client_secret: input.client.client_secret.clone(),
        refresh_url: input.adapter.refresh_url.clone(),
        network_scope: network::scope_from_config(&input.provider_config),
        login_client: Some(input.client.clone()),
        identity: None,
        provider_identity: None,
    }});
    crate::provider::validate_adapter_state(&state)?;
    Ok(state)
}

/// Reuse the proven original identity and complete OAuth client. Legacy
/// credentials cannot establish missing callbacks/scopes from a new default.
pub(crate) fn reauthorization_client(
    credential: &UpstreamCredential,
    requested: Option<ClientConfig>,
    _provider_driver: &str,
    refresh_url: &str,
) -> Result<ClientConfig, AppError> {
    if !supports_reauthorization(credential) {
        return Err(AppError::Conflict(
            "original OAuth account identity and client settings are required for reauthorization"
                .into(),
        ));
    }
    let state = installed_state(credential)?;
    let client = match (state.login_client, requested) {
        (Some(installed), None) => installed,
        (Some(installed), Some(requested)) => {
            if serde_json::to_value(&installed)
                .map_err(|_| AppError::internal("authorization_code_reauthorization_client_1"))?
                != serde_json::to_value(&requested).map_err(|_| {
                    AppError::internal("authorization_code_reauthorization_client_2")
                })?
            {
                return Err(AppError::BadRequest(
                    "reauthorization cannot change the installed OAuth client or scopes".into(),
                ));
            }
            installed
        }
        (None, _) => {
            return Err(AppError::Conflict(
                "original OAuth client settings are unavailable".into(),
            ));
        }
    };
    if client.client_id != state.client_id
        || client.client_secret != state.client_secret
        || refresh_url != state.refresh_url
    {
        return Err(AppError::Conflict(
            "reauthorization must use the installed OAuth client and refresh endpoint".into(),
        ));
    }
    Ok(client)
}

fn validate_start_proxy(input: &StartInput) -> Result<(), AppError> {
    match (input.proxy_url.as_deref(), input.proxy_network_scope) {
        (None, None) => Ok(()),
        (Some(proxy), Some(OutboundScope::Private)) => {
            crate::provider::validate_proxy_url(proxy)?;
            let parsed = Url::parse(proxy)
                .map_err(|_| AppError::BadRequest("invalid OAuth proxy".into()))?;
            if parsed.scheme() == "socks5h" && !network::has_safe_private_ip_literal_host(&parsed) {
                return Err(AppError::BadRequest(
                    "remote-DNS OAuth proxy must use a private IP endpoint".into(),
                ));
            }
            Ok(())
        }
        _ => Err(AppError::BadRequest(
            "OAuth proxy must use private network scope".into(),
        )),
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct StartInput {
    #[serde(default)]
    pub(crate) transport_group: Option<crate::db::transport_proxy_management::OAuthGroupSnapshot>,
    #[serde(default)]
    pub reauthorize: Option<super::OAuthReauthorizationTarget>,
    #[serde(default)]
    pub application_plugin_revision: Option<i64>,
    pub tenant_external_id: String,
    pub account_name: String,
    pub provider_driver: String,
    pub provider_config: Value,
    pub operator_service_id: Option<Uuid>,
    pub client: ClientConfig,
    pub adapter: OAuthAdapterContribution,
    pub proxy_url: Option<String>,
    pub proxy_network_scope: Option<OutboundScope>,
}

#[derive(Serialize)]
pub struct LoginStart {
    pub driver: String,
    pub login_url: String,
    pub session_token: String,
    pub expires_at: i64,
    pub recovery_expires_at: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Session {
    #[serde(default)]
    transport_group: Option<crate::db::transport_proxy_management::OAuthGroupSnapshot>,
    #[serde(default)]
    application_plugin_revision: Option<i64>,
    session_id: Uuid,
    tenant_external_id: String,
    operator_service_id: Option<Uuid>,
    expires_at: i64,
}

#[derive(Serialize, Deserialize)]
struct LoginState {
    #[serde(default)]
    exchange_started: bool,
    input: StartInput,
    state: String,
    verifier: String,
}

#[derive(Serialize, Deserialize)]
pub struct ReadyLogin {
    #[serde(default)]
    pub(crate) transport_group: Option<crate::db::transport_proxy_management::OAuthGroupSnapshot>,
    #[serde(default)]
    pub reauthorize: Option<super::OAuthReauthorizationTarget>,
    #[serde(default)]
    pub application_plugin_revision: Option<i64>,
    pub session_id: Uuid,
    pub tenant_external_id: String,
    pub account_name: String,
    pub provider_driver: String,
    pub provider_config: Value,
    pub refresh_url: String,
    pub credential: UpstreamCredential,
}

pub enum CompleteResult {
    Pending {
        retry_after_seconds: u64,
    },
    Consumed {
        account_id: Uuid,
        tenant_external_id: String,
    },
    Ready {
        lease_owner: Uuid,
        login: Box<ReadyLogin>,
    },
}

/// Validate the sealed session's authority before selecting its historical runtime.
pub fn session_application_revision(
    token: &str,
    _key: &[u8],
    required_tenant: Option<&str>,
    operator_service_id: Option<Uuid>,
    now: i64,
) -> Result<Option<i64>, AppError> {
    let session: Session =
        decode_handle(token).map_err(|_| AppError::BadRequest("invalid OAuth session".into()))?;
    if required_tenant.is_some_and(|tenant| tenant != session.tenant_external_id)
        || session.operator_service_id != operator_service_id
    {
        return Err(AppError::Forbidden);
    }
    if session.expires_at.saturating_add(READY_RECOVERY_MILLIS) <= now {
        return Err(AppError::BadRequest("OAuth session expired".into()));
    }
    Ok(session.application_plugin_revision)
}

fn open_ready(
    ciphertext: &str,
    _key: &[u8],
    session: &Session,
) -> Result<Box<ReadyLogin>, AppError> {
    let ready: ReadyLogin = decode_handle(ciphertext)?;
    if ready.application_plugin_revision != session.application_plugin_revision
        || ready.transport_group != session.transport_group
        || ready.session_id != session.session_id
        || ready.tenant_external_id != session.tenant_external_id
    {
        return Err(AppError::Conflict(
            "OAuth ready session binding changed".into(),
        ));
    }
    if let Some(snapshot) = &ready.transport_group {
        snapshot.validate_proxy(ready.credential.proxy())?;
    }
    Ok(Box::new(ready))
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    expires_in: i64,
    #[serde(default)]
    token_type: Option<String>,
}

pub async fn start(
    db: &Database,
    mut input: StartInput,
    _key: &[u8],
    now: i64,
) -> Result<LoginStart, AppError> {
    validate_client(&input.client)?;
    input.client.redirect_uri = Url::parse(&input.client.redirect_uri)
        .map_err(|_| AppError::BadRequest("invalid OAuth redirect URI".into()))?
        .to_string();
    validate_start_proxy(&input)?;
    if let Some(snapshot) = &input.transport_group {
        snapshot.validate_proxy(input.proxy_url.as_deref().zip(input.proxy_network_scope))?;
    }
    let _ = refresh_state(&input)?;
    if input.provider_driver == crate::provider::antigravity::DRIVER {
        let _ = crate::provider::antigravity::Config::from_account(&input.provider_config)?;
    }
    if input.adapter.flow_kind != OAuthFlowKind::AuthorizationCodePkce
        || input.adapter.api_version != "oauth-adapter-v1"
    {
        return Err(AppError::BadRequest(
            "provider does not declare standard authorization-code OAuth".into(),
        ));
    }
    validate_contribution(&input.adapter)?;
    if let Some(identity) = &input.adapter.identity {
        validate_identity_contribution(identity)?;
    }
    if input.adapter.response_mode == Some(OAuthResponseMode::FragmentManual)
        && !input.client.redirect_uri.starts_with("https://")
    {
        return Err(AppError::BadRequest(
            "fragment-manual OAuth requires an HTTPS redirect URI".into(),
        ));
    }
    for endpoint in [
        &input.adapter.login_url,
        &input.adapter.poll_url,
        &input.adapter.refresh_url,
    ] {
        super::validate_oauth_adapter_endpoint(endpoint, "OAuth endpoint")?;
    }
    if input.account_name.trim().is_empty() || input.account_name.len() > 200 {
        return Err(AppError::BadRequest("account name is required".into()));
    }
    let mut random = [0u8; 64];
    getrandom::fill(&mut random).map_err(|_| AppError::internal("authorization_code_start_1"))?;
    let verifier = URL_SAFE_NO_PAD.encode(&random[..32]);
    let state = URL_SAFE_NO_PAD.encode(&random[32..]);
    let mut url = Url::parse(&input.adapter.login_url)
        .map_err(|_| AppError::internal("authorization_code_start_2"))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &input.client.client_id)
        .append_pair("redirect_uri", &input.client.redirect_uri)
        .append_pair("scope", &input.client.scopes.join(" "))
        .append_pair("state", &state)
        .append_pair(
            "code_challenge",
            &URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
        )
        .append_pair("code_challenge_method", "S256")
        .append_pair("access_type", "offline");
    let session_id = Uuid::now_v7();
    if let Some(snapshot) = &mut input.transport_group {
        snapshot.session_id = Some(session_id);
    }
    let session = Session {
        transport_group: input.transport_group.clone(),
        application_plugin_revision: input.application_plugin_revision,
        session_id,
        tenant_external_id: input.tenant_external_id.clone(),
        operator_service_id: input.operator_service_id,
        expires_at: now.saturating_add(600_000),
    };
    let driver = input.provider_driver.clone();
    db.begin_oauth_login_session(BeginOAuthLoginSession {
        session_id: session.session_id,
        flow_kind: FLOW.into(),
        tenant_external_id: session.tenant_external_id.clone(),
        operator_service_id: session.operator_service_id,
        state_ciphertext: super::seal_oauth_login_state(&LoginState {
            exchange_started: false,
            input,
            state,
            verifier,
        })?,
        next_poll_at: now,
        expires_at: session.expires_at,
    })
    .await?;
    Ok(LoginStart {
        driver,
        login_url: url.into(),
        session_token: encode_handle(&session)?,
        expires_at: session.expires_at,
        recovery_expires_at: session.expires_at.saturating_add(READY_RECOVERY_MILLIS),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn complete(
    db: &Database,
    http: &dyn crate::http_settings::HttpClientSource,
    token: &str,
    callback_url: &str,
    required_tenant: Option<&str>,
    operator_service_id: Option<Uuid>,
    key: &[u8],
    now: i64,
    allow_test_loopback: bool,
) -> Result<CompleteResult, AppError> {
    let session: Session =
        decode_handle(token).map_err(|_| AppError::BadRequest("invalid OAuth session".into()))?;
    if required_tenant.is_some_and(|tenant| tenant != session.tenant_external_id)
        || session.operator_service_id != operator_service_id
    {
        return Err(AppError::Forbidden);
    }
    if session.expires_at.saturating_add(READY_RECOVERY_MILLIS) <= now {
        return Err(AppError::BadRequest("OAuth session expired".into()));
    }
    let reference = OAuthLoginSessionReference {
        session_id: session.session_id,
        flow_kind: FLOW.into(),
        tenant_external_id: session.tenant_external_id.clone(),
        operator_service_id,
        expires_at: session.expires_at,
    };
    let (lease_owner, ciphertext) =
        match db.claim_oauth_code_ready_recovery(&reference, now).await? {
            OAuthLoginClaim::Pending {
                retry_after_seconds,
            } => {
                return Ok(CompleteResult::Pending {
                    retry_after_seconds,
                });
            }
            OAuthLoginClaim::Consumed { account_id } => {
                return Ok(CompleteResult::Consumed {
                    account_id,
                    tenant_external_id: session.tenant_external_id,
                });
            }
            OAuthLoginClaim::Ready {
                lease_owner,
                ready_ciphertext,
            } => {
                return Ok(CompleteResult::Ready {
                    lease_owner,
                    login: open_ready(&ready_ciphertext, key, &session)?,
                });
            }
            OAuthLoginClaim::Claimed {
                lease_owner,
                state_ciphertext,
            } => (lease_owner, state_ciphertext),
        };
    let mut login: LoginState = decode_handle(&ciphertext)?;
    if login.input.application_plugin_revision != session.application_plugin_revision {
        return Err(AppError::Conflict(
            "OAuth application revision binding changed".into(),
        ));
    }
    if login.input.transport_group != session.transport_group {
        return Err(AppError::Conflict(
            "OAuth transport group binding changed".into(),
        ));
    }
    if let Some(snapshot) = &login.input.transport_group
        && let Err(error) = snapshot.validate_proxy(
            login
                .input
                .proxy_url
                .as_deref()
                .zip(login.input.proxy_network_scope),
        )
    {
        db.release_oauth_login_poll(session.session_id, lease_owner, now)
            .await?;
        return Err(error);
    }
    if let Some(snapshot) = &login.input.transport_group
        && let Err(error) = db.validate_oauth_transport_group(snapshot, key).await
    {
        db.release_oauth_login_poll(session.session_id, lease_owner, now)
            .await?;
        return Err(error);
    }
    // Empty callbacks are explicit status/finalization checks from the UI.
    // They may claim a Ready result, but may never arm, exchange or fail a code.
    if callback_url.is_empty() {
        db.release_oauth_login_poll(session.session_id, lease_owner, now)
            .await?;
        return Err(AppError::Conflict(
            "OAuth credentials are not ready for finalization".into(),
        ));
    }
    if login.exchange_started {
        db.fail_oauth_login_poll(session.session_id, lease_owner, now)
            .await?;
        return Err(AppError::Conflict(
            "OAuth code exchange outcome is unknown; start a new login".into(),
        ));
    }
    let parsed_code =
        if login.input.adapter.response_mode == Some(OAuthResponseMode::FragmentManual) {
            fragment_manual_code(callback_url, &login.state)
        } else {
            callback_code(callback_url, &login.input.client.redirect_uri, &login.state)
        };
    let code = match parsed_code {
        Ok(code) => code,
        Err(error) => {
            db.release_oauth_login_poll(session.session_id, lease_owner, now)
                .await?;
            return Err(error);
        }
    };
    let mut form = vec![
        ("grant_type", "authorization_code".to_owned()),
        ("code", code),
        ("redirect_uri", login.input.client.redirect_uri.clone()),
        ("code_verifier", login.verifier.clone()),
    ];
    add_client(&mut form, &login.input.client);
    if login
        .input
        .adapter
        .authorization_code
        .as_ref()
        .is_some_and(|settings| settings.include_state)
    {
        form.push(("state", login.state.clone()));
    }
    let prepared = match prepare_token_request(
        http,
        &login.input.adapter.poll_url,
        &login.input.provider_config,
        login
            .input
            .proxy_url
            .as_deref()
            .zip(login.input.proxy_network_scope),
        &form,
        token_encoding(&login.input.adapter),
        allow_test_loopback,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(error) => {
            db.release_oauth_login_poll(session.session_id, lease_owner, now)
                .await?;
            return Err(error);
        }
    };
    // Validate the final encrypted refresh envelope before crossing the send fence.
    if let Err(error) = refresh_state(&login.input) {
        db.release_oauth_login_poll(session.session_id, lease_owner, now)
            .await?;
        return Err(error);
    }
    // A reclaimed lease may not replay an authorization code after a crash.
    // This one-way marker is encrypted with the existing session state and
    // becomes durable before any token request can be dispatched.
    login.exchange_started = true;
    db.replace_oauth_login_poll_state_with_transport(
        session.session_id,
        lease_owner,
        super::seal_oauth_login_state(&login)?,
        login.input.transport_group.as_ref(),
        key,
    )
    .await?;
    let tokens = dispatch_token_request(prepared)
        .await
        .and_then(|tokens| credential(tokens, &login.input, now, None));
    let credential = match tokens {
        Ok(credential) => credential,
        Err(error) => {
            db.fail_oauth_login_poll(session.session_id, lease_owner, now)
                .await?;
            return Err(error);
        }
    };
    let ready = ReadyLogin {
        transport_group: login.input.transport_group,
        reauthorize: login.input.reauthorize,
        application_plugin_revision: session.application_plugin_revision,
        session_id: session.session_id,
        tenant_external_id: login.input.tenant_external_id,
        account_name: login.input.account_name,
        provider_driver: login.input.provider_driver,
        provider_config: login.input.provider_config,
        refresh_url: login.input.adapter.refresh_url,
        credential,
    };
    db.stage_oauth_login_ready(session.session_id, lease_owner, encode_handle(&ready)?, now)
        .await?;
    match db.claim_oauth_code_ready_recovery(&reference, now).await? {
        OAuthLoginClaim::Ready {
            lease_owner,
            ready_ciphertext,
        } => Ok(CompleteResult::Ready {
            lease_owner,
            login: open_ready(&ready_ciphertext, key, &session)?,
        }),
        OAuthLoginClaim::Consumed { account_id } => Ok(CompleteResult::Consumed {
            account_id,
            tenant_external_id: session.tenant_external_id,
        }),
        OAuthLoginClaim::Pending {
            retry_after_seconds,
        } => Ok(CompleteResult::Pending {
            retry_after_seconds,
        }),
        OAuthLoginClaim::Claimed { .. } => Err(AppError::internal("authorization_code_site_1")),
    }
}

pub async fn refresh(
    http: &dyn crate::http_settings::HttpClientSource,
    current: &UpstreamCredential,
    active_adapter: &OAuthAdapterContribution,
    now: i64,
    allow_test_loopback: bool,
    guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    validate_installed_contribution(current, active_adapter)?;
    let UpstreamCredential::OAuth {
        refresh_token: Some(refresh),
        adapter_state: Some(state),
        ..
    } = current
    else {
        return Err(AppError::BadRequest(
            "OAuth refresh state is missing".into(),
        ));
    };
    let input: RefreshState = serde_json::from_value(
        state
            .get("authorization_code")
            .cloned()
            .ok_or(AppError::internal("authorization_code_refresh_1"))?,
    )
    .map_err(|_| AppError::BadRequest("invalid OAuth refresh state".into()))?;
    if active_adapter.flow_kind != OAuthFlowKind::AuthorizationCodePkce
        || active_adapter.refresh_url != input.refresh_url
    {
        return Err(AppError::Conflict(
            "OAuth contribution changed; reconnect this account".into(),
        ));
    }
    let mut form = vec![
        ("grant_type", "refresh_token".to_owned()),
        ("refresh_token", refresh.clone()),
    ];
    form.push(("client_id", input.client_id.clone()));
    if let Some(secret) = &input.client_secret {
        form.push(("client_secret", secret.clone()));
    }
    let tokens = token_request(
        http,
        &active_adapter.refresh_url,
        &json!({"network_scope": input.network_scope}),
        current.proxy(),
        &form,
        token_encoding(active_adapter),
        allow_test_loopback,
        Some(guard),
    )
    .await?;
    Ok(
        credential_with_state(tokens, state.clone(), now, Some(refresh))?
            .preserve_proxy_from(current),
    )
}

fn credential(
    tokens: TokenResponse,
    input: &StartInput,
    now: i64,
    old_refresh: Option<&String>,
) -> Result<UpstreamCredential, AppError> {
    let mut credential = credential_with_state(tokens, refresh_state(input)?, now, old_refresh)?;
    if let UpstreamCredential::OAuth {
        proxy_url,
        proxy_network_scope,
        ..
    } = &mut credential
    {
        *proxy_url = input.proxy_url.clone();
        *proxy_network_scope = input.proxy_network_scope;
    }
    Ok(credential)
}

fn credential_with_state(
    tokens: TokenResponse,
    state: Value,
    now: i64,
    old_refresh: Option<&String>,
) -> Result<UpstreamCredential, AppError> {
    crate::provider::validate_adapter_state(&state)?;
    if tokens.access_token.is_empty()
        || tokens.access_token.len() > 128 * 1024
        || tokens.expires_in <= 0
        || tokens.expires_in > 31_536_000
        || tokens
            .token_type
            .as_deref()
            .is_some_and(|kind| !kind.eq_ignore_ascii_case("bearer"))
    {
        return Err(AppError::upstream("invalid_oauth_token_response"));
    }
    Ok(UpstreamCredential::OAuth {
        access_token: tokens.access_token,
        refresh_token: tokens
            .refresh_token
            .filter(|token| !token.is_empty())
            .or_else(|| old_refresh.cloned()),
        expires_at: Some(
            now.checked_add(tokens.expires_in * 1000)
                .ok_or(AppError::internal(
                    "authorization_code_credential_with_state_1",
                ))?,
        ),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(state),
        proxy_url: None,
        proxy_network_scope: None,
    })
}

#[allow(clippy::too_many_arguments)]
async fn token_request(
    http: &dyn crate::http_settings::HttpClientSource,
    endpoint: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    form: &[(&str, String)],
    encoding: OAuthTokenEncoding,
    allow_test_loopback: bool,
    guard: Option<&dyn OAuthRefreshRequestGuard>,
) -> Result<TokenResponse, AppError> {
    let prepared = prepare_token_request(
        http,
        endpoint,
        config,
        proxy,
        form,
        encoding,
        allow_test_loopback,
    )
    .await?;
    if let Some(guard) = guard {
        guard.mark_request_started().await?;
    }
    dispatch_token_request(prepared).await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_token_request(
    http: &dyn crate::http_settings::HttpClientSource,
    endpoint: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    form: &[(&str, String)],
    encoding: OAuthTokenEncoding,
    allow_test_loopback: bool,
) -> Result<(reqwest::Client, reqwest::Request), AppError> {
    let http = network::client_for_config_url_no_retry(
        &crate::http_settings::scoped(http, crate::http_settings::HttpPurpose::Oauth),
        endpoint,
        config,
        proxy,
        allow_test_loopback,
    )
    .await?;
    let request = http
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "application/json");
    let request = match encoding {
        OAuthTokenEncoding::Form => request
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(encode_token_form(form)),
        OAuthTokenEncoding::Json => request.json(
            &form
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect::<std::collections::BTreeMap<_, _>>(),
        ),
    };
    let request = request
        .build()
        .map_err(|_| AppError::BadRequest("OAuth token request is invalid".into()))?;
    Ok((http, request))
}

async fn dispatch_token_request(
    (http, request): (reqwest::Client, reqwest::Request),
) -> Result<TokenResponse, AppError> {
    let response = http
        .execute(request)
        .await
        .map_err(|_| AppError::upstream("oauth_token_request_failed"))?;
    let status = response.status();
    let body = super::bounded_body(response).await?;
    if !status.is_success() {
        return Err(AppError::upstream_status(
            "oauth_token_endpoint_returned_http",
            status.as_u16(),
        ));
    }
    serde_json::from_slice(&body).map_err(|_| AppError::upstream("invalid_oauth_token_response"))
}

fn encode_token_form(form: &[(&str, String)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(form.iter().map(|(name, value)| (*name, value.as_str())))
        .finish()
}

fn token_encoding(adapter: &OAuthAdapterContribution) -> OAuthTokenEncoding {
    adapter
        .authorization_code
        .as_ref()
        .map(|settings| settings.token_encoding)
        .unwrap_or_default()
}

fn add_client(form: &mut Vec<(&'static str, String)>, client: &ClientConfig) {
    form.push(("client_id", client.client_id.clone()));
    if let Some(secret) = &client.client_secret {
        form.push(("client_secret", secret.clone()));
    }
}

fn validate_client(client: &ClientConfig) -> Result<(), AppError> {
    let redirect = Url::parse(&client.redirect_uri)
        .map_err(|_| AppError::BadRequest("invalid OAuth redirect URI".into()))?;
    let loopback = redirect
        .host_str()
        .is_some_and(|host| matches!(host, "localhost" | "127.0.0.1" | "[::1]"));
    if client.client_id.is_empty()
        || client.client_id.len() > 1024
        || client.scopes.is_empty()
        || client.scopes.len() > 32
        || client.scopes.iter().any(|scope| {
            scope.is_empty() || scope.len() > 512 || scope.chars().any(char::is_whitespace)
        })
        || (redirect.scheme() != "https" && !(redirect.scheme() == "http" && loopback))
        || redirect.query().is_some()
        || redirect.fragment().is_some()
        || !redirect.username().is_empty()
        || redirect.password().is_some()
    {
        return Err(AppError::BadRequest(
            "invalid OAuth client configuration".into(),
        ));
    }
    Ok(())
}

fn callback_code(callback: &str, redirect: &str, state: &str) -> Result<String, AppError> {
    let mut callback = Url::parse(callback)
        .map_err(|_| AppError::BadRequest("paste the complete OAuth callback URL".into()))?;
    let pairs: Vec<_> = callback
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    callback.set_query(None);
    let expected = Url::parse(redirect)
        .map_err(|_| AppError::BadRequest("invalid OAuth redirect URI".into()))?;
    if callback != expected || callback.fragment().is_some() {
        return Err(AppError::BadRequest(
            "OAuth callback destination did not match".into(),
        ));
    }
    let values = |key: &str| {
        pairs
            .iter()
            .filter(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
            .collect::<Vec<_>>()
    };
    let states = values("state");
    let codes = values("code");
    if states.len() != 1
        || states[0].as_bytes().ct_eq(state.as_bytes()).unwrap_u8() != 1
        || codes.len() != 1
        || codes[0].is_empty()
        || codes[0].len() > 8192
        || !values("error").is_empty()
    {
        return Err(AppError::BadRequest(
            "OAuth callback code/state is invalid".into(),
        ));
    }
    Ok(codes[0].to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn legacy_claude_manifest_refresh_cas_and_inventory_rollback() {
        use crate::provider::{AuthorizationCodeContribution, OAuthPublicClient};
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token":"refreshed-fixture", "refresh_token":"rotated-fixture", "expires_in":3600
            }))).expect(1).mount(&server).await;
        let mut setup = input(format!("{}/token", server.uri()));
        setup.client.client_secret = None;
        setup.adapter.identity = Some(OAuthIdentityContribution {
            url: "https://provider.example/profile".into(),
            id_pointer: "/account/id".into(),
            headers: Default::default(),
        });
        setup.adapter.authorization_code = Some(AuthorizationCodeContribution {
            client_default: Some(OAuthPublicClient {
                client_id: setup.client.client_id.clone(),
                redirect_uri: setup.client.redirect_uri.clone(),
                scopes: setup.client.scopes.clone(),
            }),
            ..Default::default()
        });
        let identity = Uuid::now_v7();
        let original = credential_with_state(
            TokenResponse {
                access_token: "old-fixture".into(),
                refresh_token: Some("refresh-fixture".into()),
                expires_in: 3600,
                token_type: None,
            },
            json!({"schema":"anthropic-claude-oauth-v1", "account_id":identity}),
            1000,
            None,
        )
        .unwrap();
        let mapping = LegacyCredentialMapping {
            schema: "anthropic-claude-oauth-v1".into(),
            provider_driver: "anthropic-claude".into(),
            oauth_driver: "anthropic_claude_manual_pkce".into(),
            identity_pointer: "/account_id".into(),
            original_client: setup.client.clone(),
            original_refresh_url: setup.adapter.refresh_url.clone(),
        };
        setup
            .adapter
            .authorization_code
            .as_mut()
            .unwrap()
            .legacy_credentials
            .push(mapping.clone());
        let directory = tempfile::tempdir().unwrap();
        let persisted = std::env::var("MTC_CLAUDE_ROLLBACK_DIR")
            .ok()
            .map(std::path::PathBuf::from);
        let db_file = persisted
            .as_deref()
            .unwrap_or(directory.path())
            .join("legacy.db");
        let db = Database::connect(&format!("sqlite://{}?mode=rwc", db_file.display()))
            .await
            .unwrap();
        db.migrate().await.unwrap();
        let key = b"legacy synthetic fixture encryption";
        let account = db.create_upstream_account(crate::db::CreateUpstreamAccountInput {
            tenant_external_id:"legacy-fixture".into(), name:"Legacy fixture".into(), driver:mapping.provider_driver.clone(),
            config:json!({"base_url":"https://api.anthropic.com","network_scope":"public"}), credential:original.clone(),
            oauth_session_id:Some(Uuid::now_v7()), oauth_driver:Some(mapping.oauth_driver.clone()), oauth_refresh_url:Some(mapping.original_refresh_url.clone()),
        },key).await.unwrap();
        let adopted = adopt_legacy_credential(&original, &setup.adapter, &mapping).unwrap();
        assert_eq!(
            db.upstream_account_with_credential(account.id, key)
                .await
                .unwrap()
                .0
                .credential_generation,
            account.credential_generation
        );
        assert!(
            db.begin_upstream_oauth_refresh(account.id, "legacy-refresh", key)
                .await
                .unwrap()
                .is_none()
        );
        let guard = crate::oauth::DurableOAuthRefreshRequestGuard::new(
            &db,
            account.id,
            "legacy-refresh",
            account.credential_generation,
        );
        let refreshed = refresh(
            &reqwest::Client::new(),
            &adopted,
            &setup.adapter,
            2000,
            true,
            &guard,
        )
        .await
        .unwrap();
        let committed = db
            .finish_upstream_oauth_refresh(account.id, refreshed, "legacy-refresh", key)
            .await
            .unwrap();
        assert_eq!(committed.id, account.id);
        assert_eq!(committed.driver, account.driver);
        if let Some(path) = persisted {
            std::fs::write(path.join("account-id"), account.id.to_string()).unwrap();
        }
        assert_eq!(
            committed.credential_generation,
            account.credential_generation + 1
        );
        // Explicit inventory rollback removes the external claim. The historical
        // native reader must still recognize the persisted credential identity.
        setup
            .adapter
            .authorization_code
            .as_mut()
            .unwrap()
            .legacy_credentials
            .clear();
        let (_, rolled_back) = db
            .upstream_account_with_credential(account.id, key)
            .await
            .unwrap();
        assert_eq!(
            crate::oauth::claude::claude_account_id(&rolled_back).unwrap(),
            identity
        );
        assert!(
            db.begin_upstream_oauth_refresh(account.id, "legacy-refresh", key)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn legacy_mapping_requires_exact_original_client_and_endpoint() {
        use crate::provider::{AuthorizationCodeContribution, OAuthPublicClient};
        let mut setup = input("https://provider.example/token".into());
        setup.client.client_secret = None;
        setup.adapter.authorization_code = Some(AuthorizationCodeContribution {
            client_default: Some(OAuthPublicClient {
                client_id: setup.client.client_id.clone(),
                redirect_uri: setup.client.redirect_uri.clone(),
                scopes: setup.client.scopes.clone(),
            }),
            ..Default::default()
        });
        setup.adapter.identity = Some(OAuthIdentityContribution {
            url: "https://provider.example/profile".into(),
            id_pointer: "/account/id".into(),
            headers: Default::default(),
        });
        let mut original = credential_with_state(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            json!({"schema":"legacy-fixture-v1", "account_id":"fixed-account"}),
            1000,
            None,
        )
        .unwrap();
        let mut mapping = LegacyCredentialMapping {
            schema: "legacy-fixture-v1".into(),
            oauth_driver: "legacy-fixture".into(),
            provider_driver: "legacy-fixture-provider".into(),
            identity_pointer: "/account_id".into(),
            original_client: setup.client.clone(),
            original_refresh_url: setup.adapter.refresh_url.clone(),
        };
        let adopted = adopt_legacy_credential(&original, &setup.adapter, &mapping).unwrap();
        assert!(supports_reauthorization(&adopted));
        mapping.original_client.client_id = "different-client".into();
        assert!(adopt_legacy_credential(&original, &setup.adapter, &mapping).is_err());
        mapping.original_client = setup.client;
        mapping.original_refresh_url = "https://different.example/token".into();
        assert!(adopt_legacy_credential(&original, &setup.adapter, &mapping).is_err());
        if let UpstreamCredential::OAuth { adapter_state, .. } = &mut original {
            *adapter_state = None;
        }
        assert!(adopt_legacy_credential(&original, &setup.adapter, &mapping).is_err());
    }

    #[test]
    fn fragment_manual_code_requires_exact_code_hash_state() {
        let code = fragment_manual_code("the-code#the-state", "the-state").unwrap();
        assert_eq!(code, "the-code");
        for invalid in [
            "the-code#wrong-state",
            "the-code",
            "#the-state",
            "the-code#",
            "the-code#the-state#extra",
            "the-code#the-state\n",
        ] {
            assert!(
                fragment_manual_code(invalid, "the-state").is_err(),
                "{invalid}"
            );
        }
        let long = format!("{}#the-state", "a".repeat(8193));
        assert!(fragment_manual_code(&long, "the-state").is_err());
    }

    #[test]
    fn identity_contribution_requires_credential_free_https_and_bounded_pointer() {
        let valid = OAuthIdentityContribution {
            headers: Default::default(),
            url: "https://api.example.com/v1/profile".into(),
            id_pointer: "/account/uuid".into(),
        };
        validate_identity_contribution(&valid).unwrap();
        for (url, pointer) in [
            ("http://api.example.com/profile", "/account/uuid"),
            ("https://user:pass@api.example.com/profile", "/account/uuid"),
            ("https://api.example.com/profile#frag", "/account/uuid"),
            ("https://api.example.com/profile", ""),
            ("https://api.example.com/profile", "account/uuid"),
            ("https://api.example.com/profile", "/account//uuid"),
        ] {
            let contribution = OAuthIdentityContribution {
                headers: Default::default(),
                url: url.into(),
                id_pointer: pointer.into(),
            };
            assert!(
                validate_identity_contribution(&contribution).is_err(),
                "{url} {pointer}"
            );
        }
        let long_url = OAuthIdentityContribution {
            headers: Default::default(),
            url: format!("https://api.example.com/{}", "a".repeat(2048)),
            id_pointer: "/id".into(),
        };
        assert!(validate_identity_contribution(&long_url).is_err());
    }

    #[test]
    fn provider_identity_drives_same_account_reauthorization() {
        let credential = |url: &str, id: &str| {
            let state = json!({"authorization_code": {
                "client_id": "client",
                "client_secret": null,
                "refresh_url": "https://tokens.example.com/token",
                "network_scope": "public",
                "login_client": {
                    "client_id": "client",
                    "client_secret": null,
                    "redirect_uri": "https://provider.example.com/callback",
                    "scopes": ["profile"]
                },
                "identity": null,
                "provider_identity": {"url": url, "id": id}
            }});
            serde_json::from_value::<UpstreamCredential>(json!({
                "type": "oauth",
                "access_token": "token",
                "expires_at": 4102444800000i64,
                "adapter_state": state
            }))
            .unwrap()
        };
        let original = credential("https://api.example.com/profile", "account-1");
        assert!(supports_reauthorization(&original));
        assert!(same_reauthorization_identity(
            &original,
            &credential("https://api.example.com/profile", "account-1")
        ));
        assert!(!same_reauthorization_identity(
            &original,
            &credential("https://api.example.com/profile", "account-2")
        ));
        assert!(!same_reauthorization_identity(
            &original,
            &credential("https://other.example.com/profile", "account-1")
        ));
        let without_identity = serde_json::from_value::<UpstreamCredential>(json!({
            "type": "oauth",
            "access_token": "token",
            "expires_at": 4102444800000i64,
            "adapter_state": {"authorization_code": {
                "client_id": "client",
                "client_secret": null,
                "refresh_url": "https://tokens.example.com/token",
                "network_scope": "public",
                "login_client": {
                    "client_id": "client",
                    "client_secret": null,
                    "redirect_uri": "https://provider.example.com/callback",
                    "scopes": ["profile"]
                }
            }}
        }))
        .unwrap();
        assert!(!supports_reauthorization(&without_identity));
    }

    #[tokio::test]
    async fn google_userinfo_uses_authenticated_id_not_email_or_project() {
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path("/userinfo"))
            .and(wiremock::matchers::header("authorization", "Bearer fixture-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"stable-google-id","email":"display@example.test","project":"not-an-account"})))
            .expect(1).mount(&server).await;
        Mock::given(method("GET"))
            .and(path("/missing-id"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(
                    json!({"email":"display@example.test","project":"not-an-account"}),
                ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let input = input("https://tokens.example.com/token".into());
        let issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &input,
            crate::db::unix_millis(),
            None,
        )
        .unwrap();
        let identity = read_google_identity(
            &reqwest::Client::new(),
            &issued,
            &format!("{}/userinfo", server.uri()),
            true,
        )
        .await
        .unwrap();
        assert_eq!(identity.issuer, GOOGLE_ISSUER);
        assert_eq!(identity.subject, "stable-google-id");
        assert!(
            read_google_identity(
                &reqwest::Client::new(),
                &issued,
                &format!("{}/missing-id", server.uri()),
                true
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn reauthorization_preserves_installed_client_and_encrypted_target() {
        let mut original = input("https://tokens.example.com/token".into());
        let target = super::super::OAuthReauthorizationTarget {
            account_id: Uuid::now_v7(),
            expected_updated_at: 123,
            expected_credential_generation: 4,
        };
        original.reauthorize = Some(target.clone());
        let mut issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &original,
            1000,
            None,
        )
        .unwrap();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut issued
        {
            state["authorization_code"]["identity"] =
                json!({"issuer":GOOGLE_ISSUER,"subject":"original-google-user"});
        }
        let reused = reauthorization_client(
            &issued,
            None,
            "fixture-provider",
            &original.adapter.refresh_url,
        )
        .unwrap();
        assert_eq!(reused.scopes, original.client.scopes);
        assert_eq!(reused.redirect_uri, original.client.redirect_uri);
        let mut legacy = issued.clone();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut legacy
        {
            state["authorization_code"]
                .as_object_mut()
                .unwrap()
                .remove("login_client");
        }
        let mut changed_redirect = original.client.clone();
        changed_redirect.redirect_uri = "http://127.0.0.1:59999/other".into();
        assert!(!supports_reauthorization(&legacy));
        assert!(
            reauthorization_client(
                &legacy,
                Some(changed_redirect),
                "fixture-provider",
                &original.adapter.refresh_url
            )
            .is_err()
        );
        let mut different = issued.clone();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut different
        {
            state["authorization_code"]["identity"]["subject"] = json!("another-google-user");
        }
        assert!(!same_reauthorization_identity(&issued, &different));
        assert!(same_reauthorization_identity(&issued, &issued));
        let mut changed = original.client.clone();
        changed.scopes.push("unrequested-scope".into());
        assert!(
            reauthorization_client(
                &issued,
                Some(changed),
                "fixture-provider",
                &original.adapter.refresh_url
            )
            .is_err()
        );
        assert!(
            reauthorization_client(
                &issued,
                None,
                "fixture-provider",
                "https://other.example.com/token"
            )
            .is_err()
        );
        let _key = b"generic reauthorization fixture encryption key";
        let cipher = encode_handle(&original).unwrap();
        let restored: StartInput = decode_handle(&cipher).unwrap();
        assert_eq!(restored.reauthorize, Some(target));
        let mut legacy = serde_json::to_value(&original).unwrap();
        legacy.as_object_mut().unwrap().remove("reauthorize");
        assert!(
            serde_json::from_value::<StartInput>(legacy)
                .unwrap()
                .reauthorize
                .is_none()
        );
    }
    #[tokio::test]
    async fn issued_ready_result_recovers_after_authorization_expiry_without_reexchange() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("ready-recovery.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"fixture encryption key at least 32 bytes long";
        let input = input("https://tokens.example.com/token".into());
        let started = start(&db, input.clone(), key, 1000).await.unwrap();
        let session: Session = decode_handle(&started.session_token).unwrap();
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id.clone(),
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed { lease_owner, .. } = db
            .claim_oauth_login_poll(&reference, started.expires_at - 1000, 1)
            .await
            .unwrap()
        else {
            panic!("initial lease")
        };
        let issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &input,
            started.expires_at - 500,
            None,
        )
        .unwrap();
        let ready = ReadyLogin {
            transport_group: None,
            reauthorize: None,
            application_plugin_revision: session.application_plugin_revision,
            session_id: session.session_id,
            tenant_external_id: session.tenant_external_id,
            account_name: input.account_name,
            provider_driver: input.provider_driver,
            provider_config: input.provider_config,
            refresh_url: input.adapter.refresh_url,
            credential: issued,
        };
        db.stage_oauth_login_ready(
            session.session_id,
            lease_owner,
            encode_handle(&ready).unwrap(),
            started.expires_at - 500,
        )
        .await
        .unwrap();
        let now = started.expires_at + 1000;
        let result = complete(
            &db,
            &reqwest::Client::new(),
            &started.session_token,
            "unused-for-ready-recovery",
            None,
            None,
            key,
            now,
            false,
        )
        .await
        .unwrap();
        let CompleteResult::Ready { lease_owner, login } = result else {
            panic!("issued credentials remain recoverable")
        };
        let ready = *login;
        let account = db
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: ready.tenant_external_id,
                    name: ready.account_name,
                    driver: ready.provider_driver,
                    config: ready.provider_config,
                    credential: ready.credential,
                    oauth_session_id: Some(ready.session_id),
                    oauth_driver: Some(FLOW.into()),
                    oauth_refresh_url: Some(ready.refresh_url),
                },
                key,
            )
            .await
            .unwrap();
        db.finish_oauth_login_session(ready.session_id, lease_owner, account.id, now)
            .await
            .unwrap();
        assert!(matches!(
            complete(
                &db,
                &reqwest::Client::new(),
                &started.session_token,
                "unused-for-consumed-replay",
                None,
                None,
                key,
                now + 1,
                false
            )
            .await
            .unwrap(),
            CompleteResult::Consumed { .. }
        ));
        assert!(
            complete(
                &db,
                &reqwest::Client::new(),
                &started.session_token,
                "unused",
                None,
                None,
                key,
                started.recovery_expires_at,
                false
            )
            .await
            .is_err()
        );
    }
    #[test]
    fn compact_refresh_state_excludes_provider_headers_and_normalizes_redirect_comparison() {
        let mut input = input("https://tokens.example.com/token".into());
        input.provider_config["request_headers"] = json!({"x-one": "a".repeat(6000), "x-two": "b".repeat(6000), "x-three": "c".repeat(6000)});
        let state = refresh_state(&input).unwrap();
        assert!(serde_json::to_vec(&state).unwrap().len() < 1024);
        assert!(state["authorization_code"].get("provider_config").is_none());
        input.client.client_secret = Some("x".repeat(17000));
        assert!(refresh_state(&input).is_err());
        assert_eq!(
            callback_code(
                "https://client.example/?code=fixture&state=fixture",
                "https://client.example:443",
                "fixture"
            )
            .unwrap(),
            "fixture"
        );
        assert_eq!(
            callback_code(
                "https://client.example/?code=fixture&state=fixture",
                "https://client.example",
                "fixture"
            )
            .unwrap(),
            "fixture"
        );
    }

    #[tokio::test]
    async fn rejected_proxy_or_native_config_precedes_login_and_transport_preflight_does_not_arm() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("preflight.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"fixture encryption key at least 32 bytes long";
        let mut invalid = input("https://tokens.example.com/token".into());
        invalid.proxy_url = Some("socks5://192.168.1.10:1080".into());
        invalid.proxy_network_scope = Some(OutboundScope::Public);
        assert!(matches!(
            start(&db, invalid, key, 1000).await,
            Err(AppError::BadRequest(_))
        ));
        for configuration in [
            json!({"base_url": "https://api.example.com", "control_url": "ftp://api.example.com"}),
            json!({"base_url": "https://api.example.com", "request_headers": {"bad header": "fixture"}}),
        ] {
            let mut invalid = input("https://tokens.example.com/token".into());
            invalid.provider_driver = crate::provider::antigravity::DRIVER.into();
            invalid.provider_config = configuration;
            assert!(matches!(
                start(&db, invalid, key, 1000).await,
                Err(AppError::BadRequest(_))
            ));
        }
        let mut input = input("https://tokens.example.com/token".into());
        input.client.redirect_uri = "https://client.example:443".into();
        input.provider_config["request_headers"] = json!({"x-one": "a".repeat(6000), "x-two": "b".repeat(6000), "x-three": "c".repeat(6000)});
        let started = start(&db, input, key, 1000).await.unwrap();
        let login_url = Url::parse(&started.login_url).unwrap();
        assert!(
            login_url
                .query_pairs()
                .any(|(name, value)| name == "redirect_uri" && value == "https://client.example/")
        );
        let session: Session = decode_handle(&started.session_token).unwrap();
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id,
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 1001, 1)
            .await
            .unwrap()
        else {
            panic!("initial lease")
        };
        let mut login: LoginState = decode_handle(&state_ciphertext).unwrap();
        let mock = MockServer::start().await;
        login.input.adapter.poll_url = format!("{}/token", mock.uri());
        let callback = format!(
            "{}?code=fixture&state={}",
            login.input.client.redirect_uri, login.state
        );
        db.replace_oauth_login_poll_state(
            session.session_id,
            lease_owner,
            encode_handle(&login).unwrap(),
        )
        .await
        .unwrap();
        db.release_oauth_login_poll(session.session_id, lease_owner, 1001)
            .await
            .unwrap();
        // Production transport rejects the loopback destination before any dispatch.
        let result = complete(
            &db,
            &reqwest::Client::new(),
            &started.session_token,
            &callback,
            None,
            None,
            key,
            2002,
            false,
        )
        .await;
        assert!(matches!(result, Err(AppError::BadRequest(_))));
        assert!(mock.received_requests().await.unwrap().is_empty());
        let OAuthLoginClaim::Claimed {
            state_ciphertext, ..
        } = db
            .claim_oauth_login_poll(&reference, 3003, 1)
            .await
            .unwrap()
        else {
            panic!("preflight remains retryable")
        };
        let login: LoginState = decode_handle(&state_ciphertext).unwrap();
        assert!(!login.exchange_started);
        let issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &login.input,
            1000,
            None,
        )
        .unwrap();
        crate::provider::seal_credential(&issued, key).unwrap();
    }
    #[test]
    fn token_form_escapes_reserved_characters_without_changing_credentials() {
        let fields = [
            ("code", "fixture+code&scope=other /?".to_owned()),
            ("client_secret", "fixture=secret+%".to_owned()),
        ];
        let encoded = encode_token_form(&fields);
        let decoded = url::form_urlencoded::parse(encoded.as_bytes())
            .into_owned()
            .collect::<Vec<_>>();
        assert_eq!(
            decoded,
            fields
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect::<Vec<_>>()
        );
    }
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_string_contains, method, path},
    };

    fn input(token_endpoint: String) -> StartInput {
        StartInput {
            transport_group: None,
            reauthorize: None,
            application_plugin_revision: Some(7),
            tenant_external_id: "fixture-tenant".into(),
            account_name: "fixture-account".into(),
            provider_driver: "fixture-provider".into(),
            provider_config: json!({"base_url": "https://api.example.com", "network_scope": "public"}),
            operator_service_id: None,
            client: ClientConfig {
                client_id: "fixture-client".into(),
                client_secret: Some("fixture-client-parameter".into()),
                redirect_uri: "http://127.0.0.1:51121/oauth-callback".into(),
                scopes: vec!["profile".into()],
            },
            adapter: OAuthAdapterContribution {
                api_version: "oauth-adapter-v1".into(),
                flow_kind: OAuthFlowKind::AuthorizationCodePkce,
                login_url: "https://accounts.example.com/authorize".into(),
                poll_url: token_endpoint.clone(),
                refresh_url: token_endpoint,
                response_mode: None,
                identity: None,
                authorization_code: None,
            },
            proxy_url: None,
            proxy_network_scope: None,
        }
    }

    #[tokio::test]
    async fn missing_group_snapshot_never_dispatches_a_token_exchange() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("missing-group.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"generic missing-group encryption fixture";
        let mut initial = input("https://tokens.example.com/token".into());
        initial.transport_group = Some(crate::db::transport_proxy_management::OAuthGroupSnapshot {
            reference: crate::db::transport_proxy_management::OAuthGroupReference {
                group_id: Uuid::now_v7(),
                expected_group_version: 1,
                initial_member_id: Uuid::now_v7(),
            },
            tenant_external_id: initial.tenant_external_id.clone(),
            proxy_url: "socks5h://10.20.30.40:1080".into(),
            account_binding: None,
            selected_member_id: Uuid::now_v7(),
            selected_proxy_url: "socks5h://10.20.30.40:1080".into(),
            account_revision: None,
            session_id: None,
        });
        initial.proxy_url = Some("socks5h://10.20.30.40:1080".into());
        initial.proxy_network_scope = Some(OutboundScope::Private);
        let started = start(&db, initial, key, 1000).await.unwrap();
        let session: Session = decode_handle(&started.session_token).unwrap();
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id,
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 1001, 1)
            .await
            .unwrap()
        else {
            panic!("initial lease")
        };
        let mut login: LoginState = decode_handle(&state_ciphertext).unwrap();
        login.input.adapter.poll_url = server.uri();
        db.replace_oauth_login_poll_state(
            reference.session_id,
            lease_owner,
            encode_handle(&login).unwrap(),
        )
        .await
        .unwrap();
        db.release_oauth_login_poll(reference.session_id, lease_owner, 1001)
            .await
            .unwrap();
        let state = Url::parse(&started.login_url)
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == "state")
            .unwrap()
            .1
            .into_owned();
        let callback = format!("http://127.0.0.1:51121/oauth-callback?code=fixture&state={state}");
        let result = complete(
            &db,
            &reqwest::Client::new(),
            &started.session_token,
            &callback,
            Some("fixture-tenant"),
            None,
            key,
            2002,
            true,
        )
        .await;
        assert!(matches!(result, Err(AppError::NotFound)));
        assert!(!started.session_token.contains("socks5h"));
    }

    #[tokio::test]
    async fn reauthorization_freezes_selected_proxy_for_token_and_identity_without_rebasing() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("selected-reauth.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"selected-member-reauthorization-fixture";
        let primary = "socks5h://10.20.30.40:1080";
        let backup = "socks5h://10.20.30.41:1080";
        let account_id = Uuid::now_v7();
        let group_id = Uuid::now_v7();
        let selected_member_id = Uuid::now_v7();
        let mut initial = input("https://tokens.example.com/token".into());
        initial.reauthorize = Some(super::super::OAuthReauthorizationTarget {
            account_id,
            expected_updated_at: 100,
            expected_credential_generation: 2,
        });
        initial.proxy_url = Some(backup.into());
        initial.proxy_network_scope = Some(OutboundScope::Private);
        initial.transport_group = Some(crate::db::transport_proxy_management::OAuthGroupSnapshot {
            reference: crate::db::transport_proxy_management::OAuthGroupReference {
                group_id,
                expected_group_version: 1,
                initial_member_id: Uuid::now_v7(),
            },
            tenant_external_id: initial.tenant_external_id.clone(),
            proxy_url: primary.into(),
            selected_member_id,
            selected_proxy_url: backup.into(),
            account_binding: Some((
                account_id,
                crate::db::transport_proxy_management::BindingStamp {
                    mode: None,
                    selection_version: 1,
                    binding_version: 1,
                    group_id: Some(group_id),
                    group_version: Some(1),
                },
            )),
            account_revision: Some((2, 100)),
            session_id: None,
        });
        let started = start(&db, initial, key, 1000).await.unwrap();
        let session: Session = decode_handle(&started.session_token).unwrap();
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id.clone(),
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 1001, 1)
            .await
            .unwrap()
        else {
            panic!("initial lease")
        };
        let mut login: LoginState = decode_handle(&state_ciphertext).unwrap();
        assert!(login.input.transport_group == session.transport_group);
        let snapshot = login.input.transport_group.as_ref().unwrap();
        assert_eq!(snapshot.selected_member_id, selected_member_id);
        assert_eq!(snapshot.proxy_url, primary);
        snapshot
            .validate_proxy(
                login
                    .input
                    .proxy_url
                    .as_deref()
                    .zip(login.input.proxy_network_scope),
            )
            .unwrap();
        let issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &login.input,
            1001,
            None,
        )
        .unwrap();
        let mut ready = ReadyLogin {
            transport_group: session.transport_group.clone(),
            reauthorize: login.input.reauthorize.clone(),
            application_plugin_revision: session.application_plugin_revision,
            session_id: session.session_id,
            tenant_external_id: session.tenant_external_id.clone(),
            account_name: login.input.account_name.clone(),
            provider_driver: login.input.provider_driver.clone(),
            provider_config: login.input.provider_config.clone(),
            refresh_url: login.input.adapter.refresh_url.clone(),
            credential: issued,
        };
        let identity_input = open_ready(&encode_handle(&ready).unwrap(), key, &session).unwrap();
        assert_eq!(
            identity_input.credential.proxy(),
            Some((backup, OutboundScope::Private))
        );
        ready.credential = ready
            .credential
            .with_transport_proxy(primary.into())
            .unwrap();
        assert!(open_ready(&encode_handle(&ready).unwrap(), key, &session).is_err());
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        login.input.adapter.poll_url = server.uri();
        login.input.proxy_url = Some(primary.into());
        db.replace_oauth_login_poll_state(
            session.session_id,
            lease_owner,
            encode_handle(&login).unwrap(),
        )
        .await
        .unwrap();
        db.release_oauth_login_poll(session.session_id, lease_owner, 1001)
            .await
            .unwrap();
        for now in [2002, 3003] {
            let result = complete(
                &db,
                &reqwest::Client::new(),
                &started.session_token,
                "http://127.0.0.1:51121/oauth-callback?code=fixture&state=unused",
                Some("fixture-tenant"),
                None,
                key,
                now,
                true,
            )
            .await;
            assert!(matches!(
                result,
                Err(AppError::ProxyGroupConflict("proxy_group_binding_conflict"))
            ));
        }
    }

    #[tokio::test]
    async fn session_binds_operator_revision_and_never_exposes_client_parameter() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("oauth.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"fixture encryption key at least 32 bytes long";
        let started = start(
            &db,
            input("https://tokens.example.com/token".into()),
            key,
            1000,
        )
        .await
        .unwrap();
        assert!(started.login_url.contains("code_challenge_method=S256"));
        assert!(!started.login_url.contains("fixture-client-parameter"));
        assert!(!started.session_token.contains("fixture-client-parameter"));
        assert_eq!(
            session_application_revision(
                &started.session_token,
                key,
                Some("fixture-tenant"),
                None,
                1001
            )
            .unwrap(),
            Some(7)
        );
        assert!(
            session_application_revision(
                &started.session_token,
                key,
                Some("other-tenant"),
                None,
                1001
            )
            .is_err()
        );
        assert!(
            session_application_revision(
                &started.session_token,
                key,
                None,
                Some(Uuid::now_v7()),
                1001
            )
            .is_err()
        );
        assert!(
            session_application_revision(
                &started.session_token,
                key,
                None,
                None,
                started.recovery_expires_at
            )
            .is_err()
        );
        let session: Session = decode_handle(&started.session_token).unwrap();
        let ready = ReadyLogin {
            transport_group: None,
            reauthorize: None,
            application_plugin_revision: Some(8),
            session_id: session.session_id,
            tenant_external_id: session.tenant_external_id.clone(),
            account_name: "fixture".into(),
            provider_driver: "fixture".into(),
            provider_config: json!({}),
            refresh_url: "https://tokens.example.com/token".into(),
            credential: UpstreamCredential::None,
        };
        assert!(open_ready(&encode_handle(&ready).unwrap(), key, &session).is_err());
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id.clone(),
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 1001, 1)
            .await
            .unwrap()
        else {
            panic!("expected initial lease")
        };
        let mut login: LoginState = decode_handle(&state_ciphertext).unwrap();
        login.exchange_started = true;
        db.replace_oauth_login_poll_state(
            session.session_id,
            lease_owner,
            encode_handle(&login).unwrap(),
        )
        .await
        .unwrap();
        let check_only = complete(
            &db,
            &reqwest::Client::new(),
            &started.session_token,
            "",
            Some("fixture-tenant"),
            None,
            key,
            31_002,
            false,
        )
        .await;
        assert!(matches!(check_only, Err(AppError::Conflict(_))));
        let OAuthLoginClaim::Claimed {
            lease_owner: check_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 32_003, 1)
            .await
            .unwrap()
        else {
            panic!("empty callback must not fail the session")
        };
        let state_after_check: LoginState = decode_handle(&state_ciphertext).unwrap();
        assert!(state_after_check.exchange_started);
        db.release_oauth_login_poll(session.session_id, check_owner, 32_003)
            .await
            .unwrap();
        let reclaimed = complete(
            &db,
            &reqwest::Client::new(),
            &started.session_token,
            "http://127.0.0.1:51121/oauth-callback?code=fixture&state=unused",
            Some("fixture-tenant"),
            None,
            key,
            33_004,
            false,
        )
        .await;
        assert!(
            matches!(reclaimed, Err(AppError::Conflict(_))),
            "a dispatched code exchange must not be retried after lease takeover"
        );
    }

    #[tokio::test]
    async fn json_exchange_binds_state_and_refresh_preserves_contract() {
        use crate::provider::AuthorizationCodeContribution;
        use wiremock::matchers::{body_partial_json, header};
        let server = MockServer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("json-oauth.db").display()
        ))
        .await
        .unwrap();
        db.migrate().await.unwrap();
        let key = b"json PKCE fixture encryption key";
        let mut input = input("https://provider.example/token".into());
        input.client.redirect_uri = "https://provider.example/callback".into();
        input.adapter.response_mode = Some(OAuthResponseMode::FragmentManual);
        input.adapter.authorization_code = Some(AuthorizationCodeContribution {
            legacy_credentials: Vec::new(),
            token_encoding: OAuthTokenEncoding::Json,
            include_state: true,
            client_default: None,
        });
        let started = start(&db, input, key, 1000).await.unwrap();
        let session: Session = decode_handle(&started.session_token).unwrap();
        let reference = OAuthLoginSessionReference {
            session_id: session.session_id,
            flow_kind: FLOW.into(),
            tenant_external_id: session.tenant_external_id,
            operator_service_id: None,
            expires_at: session.expires_at,
        };
        let OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } = db
            .claim_oauth_login_poll(&reference, 1001, 1)
            .await
            .unwrap()
        else {
            panic!("initial lease")
        };
        let mut login: LoginState = decode_handle(&state_ciphertext).unwrap();
        login.input.adapter.poll_url = format!("{}/token", server.uri());
        login.input.adapter.refresh_url = login.input.adapter.poll_url.clone();
        let adapter = login.input.adapter.clone();
        db.replace_oauth_login_poll_state(
            session.session_id,
            lease_owner,
            encode_handle(&login).unwrap(),
        )
        .await
        .unwrap();
        db.release_oauth_login_poll(session.session_id, lease_owner, 1001)
            .await
            .unwrap();
        let login_url = Url::parse(&started.login_url).unwrap();
        let state = login_url
            .query_pairs()
            .find(|(name, _)| name == "state")
            .unwrap()
            .1
            .into_owned();
        Mock::given(method("POST")).and(path("/token"))
            .and(header("content-type", "application/json"))
            .and(body_partial_json(json!({"grant_type":"authorization_code", "code":"fixture+code", "state":state, "client_id":"fixture-client", "redirect_uri":"https://provider.example/callback"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token":"fixture-access", "refresh_token":"fixture-refresh", "expires_in":3600})))
            .expect(1).mount(&server).await;
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let wrong = complete(
            &db,
            &http,
            &started.session_token,
            "fixture+code#wrong",
            Some("fixture-tenant"),
            None,
            key,
            2002,
            true,
        )
        .await;
        assert!(matches!(wrong, Err(AppError::BadRequest(_))));
        assert!(server.received_requests().await.unwrap().is_empty());
        let complete_result = complete(
            &db,
            &http,
            &started.session_token,
            &format!("fixture+code#{state}"),
            Some("fixture-tenant"),
            None,
            key,
            4003,
            true,
        )
        .await
        .unwrap();
        let CompleteResult::Ready { login, .. } = complete_result else {
            panic!("expected ready")
        };
        let exchanged = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&exchanged[0].body).unwrap();
        assert!(
            body["code_verifier"]
                .as_str()
                .is_some_and(|value| value.len() >= 43)
        );
        assert_ne!(body["code_verifier"], body["state"]);
        let _ = complete(
            &db,
            &http,
            &started.session_token,
            &format!("fixture+code#{state}"),
            Some("fixture-tenant"),
            None,
            key,
            5004,
            true,
        )
        .await
        .unwrap();
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        Mock::given(method("POST")).and(path("/token"))
            .and(header("content-type", "application/json"))
            .and(body_partial_json(json!({"grant_type":"refresh_token", "refresh_token":"fixture-refresh", "client_id":"fixture-client"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token":"refreshed-fixture", "expires_in":3600})))
            .expect(1).mount(&server).await;
        let mut changed = adapter.clone();
        changed.authorization_code.as_mut().unwrap().token_encoding = OAuthTokenEncoding::Form;
        assert!(
            refresh(
                &http,
                &login.credential,
                &changed,
                5000,
                true,
                &super::super::TEST_OAUTH_REFRESH_REQUEST_GUARD
            )
            .await
            .is_err()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        let refreshed = refresh(
            &http,
            &login.credential,
            &adapter,
            5000,
            true,
            &super::super::TEST_OAUTH_REFRESH_REQUEST_GUARD,
        )
        .await
        .unwrap();
        assert_eq!(refreshed.adapter_state(), login.credential.adapter_state());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        let refresh_body: Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert!(refresh_body.get("state").is_none());
    }

    #[tokio::test]
    async fn declared_identity_headers_bind_the_account_and_reauthorization_contract() {
        use crate::provider::FixedProtocolHeaders;
        use wiremock::matchers::header;
        let server = MockServer::start().await;
        let identity = OAuthIdentityContribution {
            url: "https://provider.example/profile".into(),
            id_pointer: "/account/id".into(),
            headers: FixedProtocolHeaders {
                anthropic_version: None,
                anthropic_beta: vec!["subscription-v1".into()],
            },
        };
        let mut input = input("https://provider.example/token".into());
        input.adapter.identity = Some(identity.clone());
        let now = crate::db::unix_millis();
        let mut issued = credential(
            TokenResponse {
                access_token: "fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: None,
            },
            &input,
            now,
            None,
        )
        .unwrap();
        Mock::given(method("GET"))
            .and(path("/profile"))
            .and(header("authorization", "Bearer fixture-access"))
            .and(header("anthropic-beta", "subscription-v1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"account":{"id":"fixture-account"},"organization":{"id":"wrong-account"}}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let mut transport_identity = identity.clone();
        transport_identity.url = format!("{}/profile", server.uri());
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        bind_declared_identity_with_transport(
            &http,
            &mut issued,
            &transport_identity,
            &input.provider_config,
            true,
        )
        .await
        .unwrap();
        assert!(supports_reauthorization(&issued));
        validate_installed_contribution(&issued, &input.adapter).unwrap();
        let client = reauthorization_client(
            &issued,
            None,
            "fixture-provider",
            &input.adapter.refresh_url,
        )
        .unwrap();
        assert_eq!(client.scopes, input.client.scopes);
        let mut changed = input.adapter.clone();
        changed
            .identity
            .as_mut()
            .unwrap()
            .headers
            .anthropic_beta
            .push("changed-v2".into());
        assert!(validate_installed_contribution(&issued, &changed).is_err());
        let mut other = issued.clone();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut other
        {
            state["authorization_code"]["provider_identity"]["id"] = json!("other-account");
        }
        assert!(!same_reauthorization_identity(&issued, &other));
        assert!(same_reauthorization_identity(&issued, &issued));
    }

    #[test]
    fn signed_public_client_defaults_reject_secrets_and_invalid_callbacks() {
        use crate::provider::{AuthorizationCodeContribution, OAuthPublicClient};
        let mut adapter = input("https://provider.example/token".into()).adapter;
        adapter.authorization_code = Some(AuthorizationCodeContribution {
            client_default: Some(OAuthPublicClient {
                client_id: "public-client".into(),
                redirect_uri: "https://provider.example/callback".into(),
                scopes: vec!["inference".into()],
            }),
            ..Default::default()
        });
        let client = default_client("fixture-provider", &adapter).unwrap();
        assert_eq!(client.client_id, "public-client");
        assert!(client.client_secret.is_none());
        let mut json = serde_json::to_value(&adapter).unwrap();
        json["authorization_code"]["client_default"]["client_secret"] = json!("forbidden");
        assert!(serde_json::from_value::<OAuthAdapterContribution>(json).is_err());
        adapter
            .authorization_code
            .as_mut()
            .unwrap()
            .client_default
            .as_mut()
            .unwrap()
            .redirect_uri = "https://user:secret@provider.example/callback".into();
        assert!(default_client("fixture-provider", &adapter).is_err());
        adapter.flow_kind = OAuthFlowKind::CursorPkce;
        assert!(validate_contribution(&adapter).is_err());
    }

    #[tokio::test]
    async fn refresh_is_form_encoded_preserves_identity_and_retains_missing_refresh_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/token"))
            .and(body_string_contains("grant_type=refresh_token"))
            .and(body_string_contains("client_secret=fixture-client-parameter"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": "new-fixture-access", "expires_in": 3600, "token_type": "Bearer"}))).expect(1).mount(&server).await;
        let input = input(format!("{}/token", server.uri()));
        let mut current = credential(
            TokenResponse {
                access_token: "old-fixture-access".into(),
                refresh_token: Some("fixture-refresh".into()),
                expires_in: 3600,
                token_type: Some("Bearer".into()),
            },
            &input,
            1000,
            None,
        )
        .unwrap();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut current
        {
            state["authorization_code"]["identity"] =
                json!({"issuer":GOOGLE_ISSUER,"subject":"same-refreshed-account"});
        }
        current = current
            .with_provider_adapter_secret_patch(&json!([
                {"path":["client_secret"],"value":"provider-config-secret"}
            ]))
            .unwrap();
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let refreshed = refresh(
            &http,
            &current,
            &input.adapter,
            2000,
            true,
            &super::super::TEST_OAUTH_REFRESH_REQUEST_GUARD,
        )
        .await
        .unwrap();
        assert_eq!(
            refreshed.adapter_state(),
            current.adapter_state(),
            "refresh preserves identity and complete client context"
        );
        assert!(same_reauthorization_identity(&current, &refreshed));
        assert_eq!(
            refreshed
                .hydrate_provider_adapter_config(json!({"base_url":"https://provider.example"}))
                .unwrap()["client_secret"],
            "provider-config-secret"
        );
        match refreshed {
            UpstreamCredential::OAuth {
                access_token,
                refresh_token,
                expires_at,
                ..
            } => {
                assert_eq!(access_token, "new-fixture-access");
                assert_eq!(refresh_token.as_deref(), Some("fixture-refresh"));
                assert_eq!(expires_at, Some(3_602_000));
            }
            _ => panic!("expected OAuth credential"),
        }
    }
    #[test]
    fn callback_binds_destination_and_unique_state() {
        assert_eq!(
            callback_code(
                "http://127.0.0.1:51121/oauth-callback?code=fixture&state=state",
                "http://127.0.0.1:51121/oauth-callback",
                "state"
            )
            .unwrap(),
            "fixture"
        );
        for callback in [
            "https://other.example/callback?code=x&state=state",
            "http://127.0.0.1:51121/oauth-callback?code=x&state=state&state=state",
            "http://127.0.0.1:51121/oauth-callback?code=x&state=wrong",
        ] {
            assert!(
                callback_code(callback, "http://127.0.0.1:51121/oauth-callback", "state").is_err()
            );
        }
    }
}
