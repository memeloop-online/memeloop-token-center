use base64::{
    Engine as _,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use getrandom::fill;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    db::{BeginOAuthLoginSession, Database, OAuthLoginClaim, OAuthLoginSessionReference},
    error::AppError,
    network::{self, OutboundScope},
    plain_json::{decode_handle, encode_handle},
    provider::{ProviderCatalog, UpstreamCredential},
};

use super::{
    OAuthRefreshRequestGuard, bounded_body,
    endpoint::{
        oauth_adapter_endpoint_scope, validate_oauth_endpoint, validate_oauth_endpoint_with_scope,
    },
    validate_oauth_login_config,
};

const LEGACY_IDENTITY_SCHEMA: &str = "cursor-oauth-v1";
const MAX_IDENTITY_BYTES: usize = 512;
const MAX_TOKEN_BYTES: usize = 128 * 1024;
const MAX_JWT_PAYLOAD_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceImport {
    pub contract: String,
    pub access_field: String,
    pub refresh_field: String,
    pub config: Value,
}

impl SourceImport {
    pub(crate) fn valid(&self, provider: &crate::provider::ProviderType) -> bool {
        let valid_key = |name: &str| {
            (1..=128).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        };
        valid_key(&self.contract)
            && valid_key(&self.access_field)
            && valid_key(&self.refresh_field)
            && self.access_field != self.refresh_field
            && self.config.get("base_url")
                == provider.config_schema.pointer("/properties/base_url/const")
            && self.config["network_scope"] == "public"
            && self
                .config
                .get(crate::plugin::upstream_read::CONFIG_KEY)
                .is_none()
            && crate::schema::validate_instance(&provider.config_schema, &self.config).is_ok()
    }
}

pub(crate) struct PollingSource {
    providers: ProviderCatalog,
    pub driver: String,
    pub mapping: SourceImport,
    pub refresh_url: String,
}

impl PollingSource {
    #[cfg(test)]
    pub(crate) fn fixture() -> Self {
        Self {
            providers: ProviderCatalog::builtins(),
            driver: super::LEGACY_READ_DRIVER.into(),
            mapping: SourceImport {
                contract: "test-source".into(),
                access_field: "accessToken".into(),
                refresh_field: "refreshToken".into(),
                config: json!({"base_url":"https://example.test", "network_scope":"public", "reservation_token_bounds":{}}),
            },
            refresh_url: "https://example.test/refresh".into(),
        }
    }

    pub(crate) fn validate_existing(&self, config: &Value) -> Result<(), AppError> {
        if config
            .get(crate::plugin::upstream_read::CONFIG_KEY)
            .is_some()
        {
            self.providers.connect_reader(&self.driver, config)?;
        }
        Ok(())
    }

    pub(crate) fn resolve(providers: &ProviderCatalog, driver: &str) -> Result<Self, AppError> {
        // Migration 0097 currently admits just this persisted driver. Do not
        // advertise other namespaces before their provenance can be stored.
        if driver != super::LEGACY_READ_DRIVER {
            return Err(AppError::Forbidden);
        }
        let provider = providers
            .get(driver)
            .filter(|provider| provider.id == driver)
            .ok_or_else(|| AppError::Conflict("OAuth source provider unavailable".into()))?;
        let adapter = provider.oauth_adapter.as_ref().ok_or(AppError::Forbidden)?;
        let origin = provider
            .config_schema
            .pointer("/properties/base_url/const")
            .and_then(Value::as_str)
            .ok_or(AppError::Forbidden)?;
        let (_, rpc) = providers.connect_reader(driver, &json!({"base_url":origin}))?;
        Ok(Self {
            providers: providers.clone(),
            driver: provider.id.clone(),
            mapping: rpc.source_import.clone(),
            refresh_url: adapter.refresh_url.clone(),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PollingRecipe {
    pub login_parameters: std::collections::BTreeMap<String, String>,
    pub challenge_parameter: String,
    pub session_parameter: String,
    pub verifier_parameter: String,
    pub pending_status: u16,
    pub access_field: String,
    pub refresh_field: String,
    refresh_exchange: RefreshExchange,
    pub identity_fields: Vec<String>,
    pub opaque_ttl_seconds: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum RefreshExchange {
    BearerEmptyJson,
}

impl PollingRecipe {
    pub(crate) fn bound(
        providers: &ProviderCatalog,
        driver: &str,
        config: &Value,
        lifecycle: &str,
        refresh_url: &str,
        poll_url: Option<&str>,
    ) -> Result<Self, AppError> {
        let unavailable =
            || AppError::Conflict("OAuth polling contract unavailable or changed".into());
        // Worker unit fixtures use a synthetic lifecycle on unrelated drivers
        // to exercise refresh leases. They cannot stand in for a read provider.
        #[cfg(test)]
        if poll_url.is_none()
            && lifecycle == super::LEGACY_READ_DRIVER
            && driver != super::LEGACY_READ_DRIVER
            && !providers.has_connect_reader(driver)
            && refresh_url.starts_with("http://127.0.0.1:")
        {
            return Ok(serde_json::from_str(include_str!(
                "../../tests/fixtures/polling-wire.json"
            ))
            .unwrap());
        }
        let reader = providers.has_connect_reader(driver);
        if reader || driver == super::LEGACY_READ_DRIVER {
            providers.connect_reader(driver, config)?;
        }
        let adapter = providers
            .get(driver)
            .and_then(|p| p.oauth_adapter.as_ref())
            .filter(|a| {
                a.flow_kind == crate::provider::OAuthFlowKind::PollingPkce
                    && a.api_version == "oauth-adapter-v1"
                    && a.refresh_url == refresh_url
                    && poll_url.is_none_or(|url| a.poll_url == url)
            })
            .ok_or_else(unavailable)?;
        if (driver == super::LEGACY_READ_DRIVER) != (lifecycle == super::LEGACY_READ_DRIVER) {
            return Err(unavailable());
        }
        adapter
            .polling
            .clone()
            .filter(Self::valid)
            .ok_or_else(unavailable)
    }

    pub(crate) fn valid(&self) -> bool {
        let name = |s: &str| {
            (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        };
        let reserved = [
            &self.challenge_parameter,
            &self.session_parameter,
            &self.verifier_parameter,
        ];
        let fields = [&self.access_field, &self.refresh_field];
        reserved.iter().chain(fields.iter()).all(|s| name(s))
            && reserved
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == 3
            && self.access_field != self.refresh_field
            && self.login_parameters.len() <= 8
            && self
                .login_parameters
                .iter()
                .all(|(key, value)| name(key) && !reserved.contains(&key) && name(value))
            && matches!(self.pending_status, 202 | 404)
            && (1..=3600).contains(&self.opaque_ttl_seconds)
            && self.identity_fields.len() <= 8
            && self
                .identity_fields
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == self.identity_fields.len()
            && self.identity_fields.iter().all(|path| {
                let (parent, field) = path.split_once('.').unwrap_or(("", path));
                (parent.is_empty() && !path.contains('.') || name(parent))
                    && name(field)
                    && matches!(
                        field,
                        "id" | "accountId" | "userId" | "account_id" | "user_id" | "sub"
                    )
                    && !fields.iter().any(|key| *key == field || *key == parent)
            })
    }

    #[cfg(test)]
    pub(crate) fn fixture() -> Self {
        Self {
            login_parameters: [
                ("mode".into(), "login".into()),
                ("redirectTarget".into(), "cli".into()),
            ]
            .into(),
            challenge_parameter: "challenge".into(),
            session_parameter: "uuid".into(),
            verifier_parameter: "verifier".into(),
            pending_status: 404,
            access_field: "accessToken".into(),
            refresh_field: "refreshToken".into(),
            refresh_exchange: RefreshExchange::BearerEmptyJson,
            identity_fields: ["accountId", "account.id", "userId", "user.id"]
                .map(String::from)
                .into(),
            opaque_ttl_seconds: 3600,
        }
    }

    fn decode(&self, body: &[u8]) -> Result<PollingTokens, AppError> {
        let invalid = || AppError::upstream("upstream_invalid_response");
        let doc =
            crate::gateway_body::unique_json::parse_unique_json(body).map_err(|_| invalid())?;
        let access_token = doc[&self.access_field]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(invalid)?;
        let refresh_token = match &doc[&self.refresh_field] {
            Value::Null => None,
            value => Some(value.as_str().ok_or_else(invalid)?.to_owned()),
        };
        let mut identity = None;
        for path in &self.identity_fields {
            let value = if let Some((parent, key)) = path.split_once('.') {
                if doc[parent].is_null() {
                    continue;
                }
                doc[parent][key].as_str().ok_or_else(invalid)?
            } else {
                if doc[path].is_null() {
                    continue;
                }
                doc[path].as_str().ok_or_else(invalid)?
            };
            // Keep the first authoritative ID, but reject malformed secondary
            // fields too, just as the typed v1 decoder did.
            identity.get_or_insert_with(|| value.to_owned());
        }
        Ok(PollingTokens {
            access_token: access_token.to_owned(),
            refresh_token,
            identity,
        })
    }
}

struct PollingTokens {
    access_token: String,
    refresh_token: Option<String>,
    identity: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PollingIdentity {
    schema: String,
    account_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PollingEndpoints {
    pub login_url: String,
    pub poll_url: String,
    pub refresh_url: String,
}

#[cfg(test)]
impl Default for PollingEndpoints {
    fn default() -> Self {
        Self {
            login_url: "https://example.test/login".into(),
            poll_url: "https://example.test/poll".into(),
            refresh_url: "https://example.test/refresh".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct StartPollingLogin {
    pub application_plugin_revision: Option<i64>,
    pub tenant_external_id: String,
    pub account_name: String,
    pub provider_driver: String,
    pub provider_config: Value,
    pub endpoints: PollingEndpoints,
    pub oauth_driver: String,
    pub proxy_url: Option<String>,
    pub reauthorize: Option<OAuthReauthorizationTarget>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OAuthReauthorizationTarget {
    pub account_id: Uuid,
    pub expected_updated_at: i64,
    #[serde(default)]
    pub expected_credential_generation: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct OAuthLoginStart {
    pub driver: String,
    pub login_url: String,
    pub session_token: String,
    pub expires_at: i64,
    pub poll_after_seconds: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PollingLoginState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recipe: Option<PollingRecipe>,
    #[serde(default)]
    application_plugin_revision: Option<i64>,
    session_id: Uuid,
    tenant_external_id: String,
    account_name: String,
    provider_driver: String,
    provider_config: Value,
    oauth_driver: String,
    uuid: String,
    verifier: String,
    poll_url: String,
    refresh_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proxy_url: Option<String>,
    expires_at: i64,
    #[serde(default)]
    reauthorize: Option<OAuthReauthorizationTarget>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PollingSessionToken {
    #[serde(default)]
    application_plugin_revision: Option<i64>,
    session_id: Uuid,
    flow_kind: String,
    tenant_external_id: String,
    operator_service_id: Option<Uuid>,
    expires_at: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReadyPollingLogin {
    #[serde(default)]
    pub application_plugin_revision: Option<i64>,
    pub session_id: Uuid,
    pub tenant_external_id: String,
    pub account_name: String,
    pub provider_driver: String,
    pub provider_config: Value,
    pub oauth_driver: String,
    pub refresh_url: String,
    pub credential: UpstreamCredential,
    pub reauthorize: Option<OAuthReauthorizationTarget>,
}

#[derive(Clone, Debug)]
pub enum PollResult {
    Pending {
        retry_after_seconds: u64,
    },
    Consumed {
        account_id: Uuid,
        tenant_external_id: String,
    },
    Ready {
        lease_owner: Uuid,
        login: Box<ReadyPollingLogin>,
    },
}

#[cfg(test)]
pub(crate) async fn start_cursor_login(
    db: &Database,
    input: StartPollingLogin,
    operator_service_id: Option<Uuid>,
    _key_material: &[u8],
    now: i64,
) -> Result<OAuthLoginStart, AppError> {
    start_polling_login(
        db,
        input,
        operator_service_id,
        &PollingRecipe::fixture(),
        now,
        true,
    )
    .await
}

pub(crate) async fn start_polling_login(
    db: &Database,
    input: StartPollingLogin,
    operator_service_id: Option<Uuid>,
    wire: &PollingRecipe,
    now: i64,
    allow_test_loopback: bool,
) -> Result<OAuthLoginStart, AppError> {
    if input.account_name.trim().is_empty()
        || input.account_name.trim().len() > 200
        || input.account_name.chars().any(char::is_control)
    {
        return Err(AppError::BadRequest(
            "OAuth account name must contain 1 to 200 non-control characters".into(),
        ));
    }
    if !matches!(
        input.oauth_driver.as_str(),
        super::LEGACY_READ_DRIVER | "provider_adapter"
    ) {
        return Err(AppError::BadRequest(
            "unsupported OAuth adapter protocol".into(),
        ));
    }
    let oauth_driver = input.oauth_driver.clone();
    let _ = validate_oauth_login_config(&input.provider_config)?;
    let provider_scope = network::scope_from_config(&input.provider_config);
    let (mut login_url, poll_url, refresh_url) = if oauth_driver == "provider_adapter" {
        (
            oauth_adapter_endpoint_scope(
                &input.endpoints.login_url,
                "login_url",
                allow_test_loopback,
                provider_scope,
            )?
            .0,
            oauth_adapter_endpoint_scope(
                &input.endpoints.poll_url,
                "poll_url",
                allow_test_loopback,
                provider_scope,
            )?
            .0,
            oauth_adapter_endpoint_scope(
                &input.endpoints.refresh_url,
                "refresh_url",
                allow_test_loopback,
                provider_scope,
            )?
            .0,
        )
    } else {
        (
            validate_oauth_endpoint(&input.endpoints.login_url, "login_url")?,
            validate_oauth_endpoint(&input.endpoints.poll_url, "poll_url")?,
            validate_oauth_endpoint(&input.endpoints.refresh_url, "refresh_url")?,
        )
    };
    let mut verifier_bytes = [0_u8; 32];
    fill(&mut verifier_bytes).map_err(|_| AppError::internal("polling_login_nonce"))?;
    let verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let uuid = Uuid::now_v7().to_string();
    login_url
        .query_pairs_mut()
        .append_pair(&wire.challenge_parameter, &challenge)
        .append_pair(&wire.session_parameter, &uuid)
        .extend_pairs(&wire.login_parameters);
    let expires_at = now.saturating_add(10 * 60 * 1000);
    let session_id = Uuid::now_v7();
    let state = PollingLoginState {
        recipe: Some(wire.clone()),
        application_plugin_revision: input.application_plugin_revision,
        session_id,
        tenant_external_id: input.tenant_external_id,
        account_name: input.account_name.trim().to_owned(),
        provider_driver: input.provider_driver,
        provider_config: input.provider_config,
        oauth_driver: oauth_driver.clone(),
        uuid,
        verifier,
        poll_url: poll_url.to_string(),
        refresh_url: refresh_url.to_string(),
        proxy_url: input.proxy_url,
        expires_at,
        reauthorize: input.reauthorize,
    };
    let session = PollingSessionToken {
        application_plugin_revision: state.application_plugin_revision,
        session_id,
        // Durable identifiers constrained by both SQL backends (migration 0096).
        flow_kind: if oauth_driver == super::LEGACY_READ_DRIVER {
            "cursor_pkce"
        } else {
            "provider_adapter_cursor_pkce"
        }
        .into(),
        tenant_external_id: state.tenant_external_id.clone(),
        operator_service_id,
        expires_at,
    };
    db.begin_oauth_login_session(BeginOAuthLoginSession {
        session_id,
        flow_kind: session.flow_kind.clone(),
        tenant_external_id: state.tenant_external_id.clone(),
        operator_service_id,
        state_ciphertext: super::seal_oauth_login_state(&state)?,
        next_poll_at: now,
        expires_at,
    })
    .await?;
    let session_token = encode_handle(&session)?;
    Ok(OAuthLoginStart {
        driver: oauth_driver,
        login_url: login_url.to_string(),
        session_token,
        expires_at,
        poll_after_seconds: 1,
    })
}

// This is the transport/database boundary for one poll operation. Keeping the
// authorization context explicit makes every caller provide tenant, operator,
// clock, and loopback policy instead of hiding authority in shared state.
#[derive(Clone, Copy)]
pub struct PollAuthority<'a> {
    pub required_tenant: Option<&'a str>,
    pub operator_service_id: Option<Uuid>,
    pub allow_test_loopback: bool,
}

pub(crate) fn polling_login_application_revision(
    session_token: &str,
    _key_material: &[u8],
    now: i64,
    authority: PollAuthority<'_>,
) -> Result<Option<i64>, AppError> {
    let session: PollingSessionToken = decode_handle(session_token)
        .map_err(|_| AppError::BadRequest("invalid OAuth session token".into()))?;
    if authority
        .required_tenant
        .is_some_and(|tenant| tenant != session.tenant_external_id)
        || session.operator_service_id != authority.operator_service_id
    {
        return Err(AppError::Forbidden);
    }
    if session.expires_at <= now {
        return Err(AppError::BadRequest("OAuth login session expired".into()));
    }
    if session
        .application_plugin_revision
        .is_some_and(|revision| revision <= 0)
    {
        return Err(AppError::Forbidden);
    }
    Ok(session.application_plugin_revision)
}

pub async fn poll_login(
    db: &Database,
    providers: &ProviderCatalog,
    http: &dyn crate::http_settings::HttpClientSource,
    session_token: &str,
    _key_material: &[u8],
    now: i64,
    authority: PollAuthority<'_>,
) -> Result<PollResult, AppError> {
    let session: PollingSessionToken = decode_handle(session_token)
        .map_err(|_| AppError::BadRequest("invalid OAuth session token".into()))?;
    if authority
        .required_tenant
        .is_some_and(|tenant| tenant != session.tenant_external_id)
        || session.operator_service_id != authority.operator_service_id
    {
        return Err(AppError::Forbidden);
    }
    if session.expires_at <= now {
        return Err(AppError::BadRequest("OAuth login session expired".into()));
    }
    let reference = OAuthLoginSessionReference {
        session_id: session.session_id,
        flow_kind: session.flow_kind.clone(),
        tenant_external_id: session.tenant_external_id.clone(),
        operator_service_id: session.operator_service_id,
        expires_at: session.expires_at,
    };
    let (lease_owner, state) = match db.claim_oauth_login_poll(&reference, now, 1).await? {
        OAuthLoginClaim::Pending {
            retry_after_seconds,
        } => {
            return Ok(PollResult::Pending {
                retry_after_seconds,
            });
        }
        OAuthLoginClaim::Consumed { account_id } => {
            return Ok(PollResult::Consumed {
                account_id,
                tenant_external_id: session.tenant_external_id,
            });
        }
        OAuthLoginClaim::Ready {
            lease_owner,
            ready_ciphertext,
        } => {
            let login: ReadyPollingLogin = decode_handle(&ready_ciphertext)?;
            if login.application_plugin_revision != session.application_plugin_revision {
                return Err(AppError::Forbidden);
            }
            if !providers.is_public(&login.provider_driver) {
                let _ = db
                    .release_oauth_login_poll(session.session_id, lease_owner, now)
                    .await;
                return Err(AppError::BadRequest(
                    "OAuth provider driver is no longer available".into(),
                ));
            }
            if let Err(error) = PollingRecipe::bound(
                providers,
                &login.provider_driver,
                &login.provider_config,
                &login.oauth_driver,
                &login.refresh_url,
                None,
            ) {
                db.release_oauth_login_poll(session.session_id, lease_owner, now)
                    .await?;
                return Err(error);
            }
            return Ok(PollResult::Ready {
                lease_owner,
                login: Box::new(login),
            });
        }
        OAuthLoginClaim::Claimed {
            lease_owner,
            state_ciphertext,
        } => (
            lease_owner,
            decode_handle::<PollingLoginState>(&state_ciphertext)?,
        ),
    };
    if state.application_plugin_revision != session.application_plugin_revision {
        return Err(AppError::Forbidden);
    }
    if !providers.is_public(&state.provider_driver) {
        let _ = db
            .release_oauth_login_poll(state.session_id, lease_owner, now)
            .await;
        return Err(AppError::BadRequest(
            "OAuth provider driver is no longer available".into(),
        ));
    }
    let wire = match PollingRecipe::bound(
        providers,
        &state.provider_driver,
        &state.provider_config,
        &state.oauth_driver,
        &state.refresh_url,
        Some(&state.poll_url),
    ) {
        Ok(wire) if state.recipe.as_ref().is_none_or(|stored| stored == &wire) => wire,
        _ => {
            db.release_oauth_login_poll(state.session_id, lease_owner, now)
                .await?;
            return Err(AppError::Conflict("OAuth polling contract changed".into()));
        }
    };
    let (mut poll_url, scope) = if state.oauth_driver == "provider_adapter" {
        oauth_adapter_endpoint_scope(
            &state.poll_url,
            "poll_url",
            authority.allow_test_loopback,
            network::scope_from_config(&state.provider_config),
        )?
    } else {
        (
            validate_oauth_endpoint(&state.poll_url, "poll_url")?,
            OutboundScope::Public,
        )
    };
    poll_url
        .query_pairs_mut()
        .append_pair(&wire.session_parameter, &state.uuid)
        .append_pair(&wire.verifier_parameter, &state.verifier);
    let outbound_http = if let Some(proxy_url) = state.proxy_url.as_deref() {
        network::client_for_oauth_url_no_retry(
            http,
            poll_url.as_str(),
            Some((proxy_url, OutboundScope::Private)),
            authority.allow_test_loopback,
        )
        .await?
    } else {
        network::client_for_url(
            &crate::http_settings::scoped(http, crate::http_settings::HttpPurpose::Oauth),
            poll_url.as_str(),
            scope,
            authority.allow_test_loopback,
        )
        .await?
    };
    let response = outbound_http
        .get(poll_url)
        .send()
        .await
        .map_err(AppError::from);
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            let _ = db
                .release_oauth_login_poll(state.session_id, lease_owner, now)
                .await;
            return Err(error);
        }
    };
    if response.status().as_u16() == wire.pending_status {
        drop(response);
        db.release_oauth_login_poll(state.session_id, lease_owner, now)
            .await?;
        return Ok(PollResult::Pending {
            retry_after_seconds: 1,
        });
    }
    if !response.status().is_success() {
        let status = response.status();
        drop(response);
        let _ = db
            .release_oauth_login_poll(state.session_id, lease_owner, now)
            .await;
        return Err(AppError::upstream_status(
            "polling_oauth_poll_returned",
            status.as_u16(),
        ));
    }
    let body = match bounded_body(response).await {
        Ok(body) => body,
        Err(error) => {
            let _ = db
                .release_oauth_login_poll(state.session_id, lease_owner, now)
                .await;
            return Err(error);
        }
    };
    let tokens = match wire.decode(&body) {
        Ok(tokens) => tokens,
        Err(error) => {
            db.release_oauth_login_poll(state.session_id, lease_owner, now)
                .await?;
            return Err(error);
        }
    };
    let expires_at = token_expiry_millis(&tokens.access_token)
        .unwrap_or_else(|| now.saturating_add(i64::from(wire.opaque_ttl_seconds) * 1000));
    let adapter_state = if state.oauth_driver == super::LEGACY_READ_DRIVER {
        let account_id = match required_stable_account_id(&tokens) {
            Ok(account_id) => account_id,
            Err(_) => {
                let _ = db
                    .release_oauth_login_poll(state.session_id, lease_owner, now)
                    .await;
                return Err(polling_identity_upstream_error());
            }
        };
        Some(
            serde_json::to_value(PollingIdentity {
                schema: LEGACY_IDENTITY_SCHEMA.to_owned(),
                account_id,
            })
            .map_err(|_| AppError::internal("polling_login_state"))?,
        )
    } else {
        None
    };
    let ready = ReadyPollingLogin {
        application_plugin_revision: state.application_plugin_revision,
        session_id: state.session_id,
        tenant_external_id: state.tenant_external_id,
        account_name: state.account_name,
        provider_driver: state.provider_driver,
        provider_config: state.provider_config,
        oauth_driver: state.oauth_driver,
        refresh_url: state.refresh_url,
        credential: UpstreamCredential::OAuth {
            access_token: tokens.access_token,
            refresh_token: tokens.refresh_token.filter(|value| !value.is_empty()),
            expires_at: Some(expires_at),
            header: "authorization".to_owned(),
            prefix: "Bearer ".to_owned(),
            adapter_state,
            proxy_network_scope: state.proxy_url.as_ref().map(|_| OutboundScope::Private),
            proxy_url: state.proxy_url,
        },
        reauthorize: state.reauthorize,
    };
    db.stage_oauth_login_ready(ready.session_id, lease_owner, encode_handle(&ready)?, now)
        .await?;
    match db.claim_oauth_login_poll(&reference, now, 1).await? {
        OAuthLoginClaim::Ready {
            lease_owner,
            ready_ciphertext,
        } => Ok(PollResult::Ready {
            lease_owner,
            login: Box::new(decode_handle(&ready_ciphertext)?),
        }),
        OAuthLoginClaim::Consumed { account_id } => Ok(PollResult::Consumed {
            account_id,
            tenant_external_id: session.tenant_external_id,
        }),
        OAuthLoginClaim::Pending {
            retry_after_seconds,
        } => Ok(PollResult::Pending {
            retry_after_seconds,
        }),
        OAuthLoginClaim::Claimed { .. } => Err(AppError::internal("polling_login_state")),
    }
}

#[cfg(test)]
pub(crate) async fn refresh_cursor_credential(
    http: &dyn crate::http_settings::HttpClientSource,
    refresh_url: &str,
    credential: &UpstreamCredential,
    now: i64,
    configured_scope: OutboundScope,
    request_guard: &dyn OAuthRefreshRequestGuard,
) -> Result<UpstreamCredential, AppError> {
    refresh_polling_credential(
        http,
        refresh_url,
        credential,
        now,
        configured_scope,
        request_guard,
        &PollingRecipe::fixture(),
    )
    .await
}

pub(crate) async fn refresh_polling_credential(
    http: &dyn crate::http_settings::HttpClientSource,
    refresh_url: &str,
    credential: &UpstreamCredential,
    now: i64,
    configured_scope: OutboundScope,
    request_guard: &dyn OAuthRefreshRequestGuard,
    wire: &PollingRecipe,
) -> Result<UpstreamCredential, AppError> {
    let UpstreamCredential::OAuth {
        refresh_token: Some(refresh_token),
        ..
    } = credential
    else {
        return Err(AppError::BadRequest(
            "upstream account has no OAuth refresh token".into(),
        ));
    };
    let refresh_url =
        validate_oauth_endpoint_with_scope(refresh_url, "refresh_url", configured_scope)?;
    let current_account_id = has_polling_identity(credential)
        .then(|| polling_account_id(credential))
        .transpose()?;
    if !wire.identity_fields.is_empty()
        && current_account_id.is_none()
        && credential.provider_identity_state()?.is_some()
    {
        return Err(polling_identity_error());
    }
    let http = http.http_client(crate::http_settings::ClientOptions {
        purpose: Some(crate::http_settings::HttpPurpose::Oauth),
        no_retry: true,
        ..Default::default()
    })?;
    let request = match wire.refresh_exchange {
        RefreshExchange::BearerEmptyJson => http
            .post(refresh_url.as_str())
            .bearer_auth(refresh_token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body("{}"),
    }
    .build()
    .map_err(|_| AppError::upstream("polling_oauth_refresh_failed"))?;
    request_guard.mark_request_started().await?;
    let response = http
        .execute(request)
        .await
        .map_err(|_| AppError::upstream("polling_oauth_refresh_failed"))?;
    if !response.status().is_success() {
        return Err(AppError::upstream_status(
            "polling_oauth_refresh_returned",
            response.status().as_u16(),
        ));
    }
    let body = bounded_body(response).await?;
    let tokens = wire.decode(&body)?;
    let expires_at = token_expiry_millis(&tokens.access_token)
        .unwrap_or_else(|| now.saturating_add(i64::from(wire.opaque_ttl_seconds) * 1000));
    let manages_identity = !wire.identity_fields.is_empty() || current_account_id.is_some();
    let refreshed_account_id = if manages_identity {
        stable_account_id_from_tokens(&tokens).map_err(|_| polling_identity_upstream_error())?
    } else {
        None
    };
    if manages_identity && current_account_id.is_none() && refreshed_account_id.is_none() {
        return Err(polling_identity_upstream_error());
    }
    if current_account_id
        .as_ref()
        .zip(refreshed_account_id.as_ref())
        .is_some_and(|(current, refreshed)| current != refreshed)
    {
        return Err(AppError::Conflict(
            "OAuth refresh changed account identity".into(),
        ));
    }
    let adapter_state = match refreshed_account_id {
        _ if current_account_id.is_some() => credential.adapter_state().cloned(),
        Some(account_id) => {
            let mut state = credential
                .adapter_state()
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            state["schema"] = Value::String(LEGACY_IDENTITY_SCHEMA.to_owned());
            state["account_id"] = Value::String(account_id);
            Some(state)
        }
        None => credential.adapter_state().cloned(),
    };
    Ok(UpstreamCredential::OAuth {
        access_token: tokens.access_token,
        refresh_token: tokens
            .refresh_token
            .filter(|value| !value.is_empty())
            .or_else(|| {
                if refresh_token.is_empty() {
                    None
                } else {
                    Some(refresh_token.clone())
                }
            }),
        expires_at: Some(expires_at),
        header: "authorization".to_owned(),
        prefix: "Bearer ".to_owned(),
        adapter_state,
        proxy_url: credential.proxy().map(|(url, _)| url.to_owned()),
        proxy_network_scope: credential.proxy().map(|(_, scope)| scope),
    })
}

pub fn polling_account_id(credential: &UpstreamCredential) -> Result<String, AppError> {
    let value = credential
        .provider_identity_state()?
        .ok_or_else(polling_identity_error)?;
    let state: PollingIdentity =
        serde_json::from_value(value).map_err(|_| polling_identity_error())?;
    if state.schema != LEGACY_IDENTITY_SCHEMA || !valid_stable_identity(&state.account_id) {
        return Err(polling_identity_error());
    }
    Ok(state.account_id)
}

/// Project a source-bound auth store into the polling lifecycle.
/// Only OAuth fields are copied: the file may contain unrelated CLI settings.
/// The importer owns provenance verification; a filename or display email is
/// never used as account identity, and expired tokens are left expired for the
/// existing generation-locked worker to refresh before any model dispatch.
pub(crate) fn credential_from_auth_store(
    wire: &SourceImport,
    document: &Value,
    proxy_url: Option<String>,
) -> Result<UpstreamCredential, AppError> {
    let invalid =
        || AppError::BadRequest("OAuth source has no usable native identity or expiry".into());
    let access = document[&wire.access_field].as_str().ok_or_else(invalid)?;
    let refresh = document[&wire.refresh_field].as_str().ok_or_else(invalid)?;
    if access.is_empty()
        || refresh.is_empty()
        || refresh.len() > MAX_TOKEN_BYTES
        || refresh.trim() != refresh
        || refresh.chars().any(char::is_control)
    {
        return Err(invalid());
    }
    let claims = jwt_payload(access).ok_or_else(invalid)?;
    let account_id = claims["sub"]
        .as_str()
        .filter(|id| valid_stable_identity(id))
        .ok_or_else(invalid)?;
    let expires_at = token_expiry_millis(access)
        .filter(|at| *at > 0)
        .ok_or_else(invalid)?;
    let credential = UpstreamCredential::OAuth {
        access_token: access.to_owned(),
        refresh_token: Some(refresh.to_owned()),
        expires_at: Some(expires_at),
        header: "authorization".into(),
        prefix: "Bearer ".into(),
        adapter_state: Some(json!({"schema":LEGACY_IDENTITY_SCHEMA,"account_id":account_id})),
        proxy_network_scope: proxy_url.as_ref().map(|_| OutboundScope::Private),
        proxy_url,
    };
    credential.validate(i64::MIN).map_err(|_| invalid())?;
    Ok(credential)
}

fn stable_account_id_from_tokens(tokens: &PollingTokens) -> Result<Option<String>, AppError> {
    if let Some(explicit) = tokens.identity.as_deref() {
        if !valid_stable_identity(explicit) {
            return Err(polling_identity_upstream_error());
        }
        return Ok(Some(explicit.to_owned()));
    }
    Ok(jwt_payload(&tokens.access_token)
        .and_then(|value| value.get("sub").and_then(Value::as_str).map(str::to_owned))
        .filter(|subject| valid_stable_identity(subject)))
}

fn required_stable_account_id(tokens: &PollingTokens) -> Result<String, AppError> {
    stable_account_id_from_tokens(tokens)?.ok_or_else(polling_identity_upstream_error)
}

fn has_polling_identity(credential: &UpstreamCredential) -> bool {
    credential
        .adapter_state()
        .and_then(|state| state.get("schema"))
        .and_then(Value::as_str)
        == Some(LEGACY_IDENTITY_SCHEMA)
}

fn valid_stable_identity(value: &str) -> bool {
    (1..=MAX_IDENTITY_BYTES).contains(&value.len())
        && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

fn jwt_payload(token: &str) -> Option<Value> {
    if token.len() > MAX_TOKEN_BYTES {
        return None;
    }
    let mut segments = token.split('.');
    let header = segments.next()?;
    let payload = segments.next()?;
    let signature = segments.next()?;
    if header.is_empty() || payload.is_empty() || signature.is_empty() || segments.next().is_some()
    {
        return None;
    }
    let header = decode_base64url(header)?;
    if header.len() > MAX_JWT_PAYLOAD_BYTES {
        return None;
    }
    let header: Value = serde_json::from_slice(&header).ok()?;
    let algorithm = header.get("alg")?.as_str()?;
    if algorithm.is_empty() || algorithm.eq_ignore_ascii_case("none") {
        return None;
    }
    let payload = decode_base64url(payload)?;
    if payload.len() > MAX_JWT_PAYLOAD_BYTES {
        return None;
    }
    serde_json::from_slice(&payload).ok()
}

fn decode_base64url(value: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(value)
        .or_else(|_| URL_SAFE.decode(value))
        .ok()
}

fn token_expiry_millis(token: &str) -> Option<i64> {
    jwt_payload(token)?.get("exp")?.as_i64()?.checked_mul(1_000)
}

fn polling_identity_error() -> AppError {
    AppError::BadRequest("OAuth credential has no stable account identity".into())
}

fn polling_identity_upstream_error() -> AppError {
    AppError::upstream("polling_oauth_did_not_return_a_stable_account_identity")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn jwt(payload: Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
        format!("{header}.{payload}.trusted-endpoint-signature")
    }

    fn tokens(access_token: String) -> PollingTokens {
        PollingTokens {
            access_token,
            refresh_token: Some("refresh-secret".into()),
            identity: None,
        }
    }

    fn credential(account_id: &str, access_token: &str) -> UpstreamCredential {
        UpstreamCredential::OAuth {
            access_token: access_token.into(),
            refresh_token: Some("refresh-secret".into()),
            expires_at: Some(4_000_000_000_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({
                "schema": LEGACY_IDENTITY_SCHEMA,
                "account_id": account_id,
            })),
            proxy_url: None,
            proxy_network_scope: None,
        }
    }

    #[test]
    fn unavailable_reader_cannot_import_poll_or_refresh_stored_accounts() {
        let providers = ProviderCatalog::builtins();
        let driver = super::super::LEGACY_READ_DRIVER;
        let source = PollingSource::fixture();
        assert!(PollingSource::resolve(&providers, driver).is_err());
        assert!(!providers.allows_oauth_refresh(driver));
        for poll_url in [None, Some("https://example.test/poll")] {
            assert!(
                PollingRecipe::bound(
                    &providers,
                    driver,
                    &source.mapping.config,
                    driver,
                    &source.refresh_url,
                    poll_url
                )
                .is_err()
            );
        }
    }

    #[test]
    fn polling_wire_fields_are_bounded_and_do_not_select_display_identity() {
        let mut wire = PollingRecipe::fixture();
        assert!(wire.valid());
        wire.identity_fields = vec!["email".into()];
        assert!(!wire.valid());
        wire.identity_fields = vec!["owner.id".into(), "user_id".into()];
        wire.access_field = "token".into();
        wire.refresh_field = "rotate".into();
        assert!(wire.valid());
        let response = wire.decode(br#"{"token":"opaque","rotate":"next","owner":{"id":"primary"},"user_id":"secondary"}"#).unwrap();
        assert_eq!(required_stable_account_id(&response).unwrap(), "primary");
        assert_eq!(response.refresh_token.as_deref(), Some("next"));
        for invalid in [
            r#"{"token":"a","token":"b"}"#,
            r#"{"token":"a","owner":{"id":"a","id":"b"}}"#,
            r#"{"token":"a","owner":{"id":"a"},"user_id":123}"#,
            r#"{"token":"a","owner":{},"user_id":"fallback"}"#,
            r#"{"accessToken":"legacy","accountId":"legacy"}"#,
        ] {
            assert!(wire.decode(invalid.as_bytes()).is_err());
        }
        wire.login_parameters
            .insert(wire.session_parameter.clone(), "collision".into());
        assert!(!wire.valid());
    }

    #[tokio::test]
    async fn polling_rotation_preserves_identity_proxy_and_refresh_secret_and_rejects_switches() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };
        let server = MockServer::start().await;
        let mut current = credential("original", "before")
            .with_provider_adapter_secret_patch(&json!([{"path":["secret"],"value":"synthetic"}]))
            .unwrap();
        if let UpstreamCredential::OAuth {
            proxy_url,
            proxy_network_scope,
            ..
        } = &mut current
        {
            *proxy_url = Some("socks5h://private.example:1080".into());
            *proxy_network_scope = Some(OutboundScope::Private);
        }
        let mut wire = PollingRecipe::fixture();
        wire.access_field = "session".into();
        wire.refresh_field = "renewal".into();
        wire.opaque_ttl_seconds = 30;
        for (route, body) in [
            ("/keep", json!({"session":"new"})),
            (
                "/rotate",
                json!({"session":"new","account":{"id":"original"},"renewal":"rotated"}),
            ),
            ("/switch", json!({"session":"new","accountId":"different"})),
            (
                "/adopt",
                json!({"session":"new","accountId":"original","renewal":"rotated"}),
            ),
        ] {
            if route == "/adopt" {
                let patch = current.provider_adapter_secret_patch().unwrap().unwrap();
                if let UpstreamCredential::OAuth { adapter_state, .. } = &mut current {
                    *adapter_state = None;
                }
                current = current.with_provider_adapter_secret_patch(&patch).unwrap();
            }
            Mock::given(method("POST"))
                .and(path(route))
                .and(header("authorization", "Bearer refresh-secret"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .expect(1)
                .mount(&server)
                .await;
            let refreshed = refresh_polling_credential(
                &crate::build_http_client().unwrap(),
                &format!("{}{route}", server.uri()),
                &current,
                10,
                OutboundScope::Public,
                &crate::oauth::TEST_OAUTH_REFRESH_REQUEST_GUARD,
                &wire,
            )
            .await;
            if route == "/switch" {
                assert!(matches!(refreshed, Err(AppError::Conflict(_))));
                continue;
            }
            let refreshed = refreshed.unwrap();
            assert_eq!(polling_account_id(&refreshed).unwrap(), "original");
            assert_eq!(
                refreshed.provider_adapter_secret_patch().unwrap(),
                current.provider_adapter_secret_patch().unwrap()
            );
            assert_eq!(refreshed.proxy(), current.proxy());
            assert_eq!(refreshed.expires_at(), Some(30_010));
            let UpstreamCredential::OAuth { refresh_token, .. } = refreshed else {
                panic!()
            };
            assert_eq!(
                refresh_token.as_deref(),
                Some(if route == "/keep" {
                    "refresh-secret"
                } else {
                    "rotated"
                })
            );
        }
    }

    #[test]
    fn native_auth_fields_ignores_settings_but_requires_subject_and_real_expiry() {
        let source = json!({
            "accessToken":jwt(json!({"sub":"cursor-native-subject", "exp":100})),
            "refreshToken":"native-refresh-fixture", "email":"display@example.test",
            "accountId":"unrelated-setting-must-not-override-subject",
            "theme":"dark", "permissions":{"allow":["Read"]}
        });
        let credential =
            credential_from_auth_store(&PollingSource::fixture().mapping, &source, None).unwrap();
        assert_eq!(
            polling_account_id(&credential).unwrap(),
            "cursor-native-subject"
        );
        assert_eq!(credential.expires_at(), Some(100_000));
        assert!(
            credential.validate(100_001).is_err(),
            "expired imported access never becomes dispatchable"
        );
        assert_eq!(
            credential
                .adapter_state()
                .unwrap()
                .as_object()
                .unwrap()
                .len(),
            2
        );
        for claims in [
            json!({"email":"display@example.test","exp":100}),
            json!({"sub":"cursor-native-subject"}),
            json!({"sub":"cursor-native-subject","exp":"100"}),
        ] {
            let invalid =
                json!({"accessToken":jwt(claims),"refreshToken":"native-refresh-fixture"});
            assert!(
                credential_from_auth_store(&PollingSource::fixture().mapping, &invalid, None)
                    .is_err()
            );
        }
    }

    #[test]
    fn official_identity_wins_and_same_account_is_stable() {
        let mut response = tokens(jwt(json!({
            "sub": "jwt-subject-must-not-override-official-id",
            "name": "untrusted-display-name"
        })));
        response.identity = Some("cursor-account-123".into());
        assert_eq!(
            required_stable_account_id(&response).unwrap(),
            "cursor-account-123"
        );

        let first = credential("cursor-account-123", "first-access-secret");
        let second = credential("cursor-account-123", "second-access-secret");
        assert_eq!(
            polling_account_id(&first).unwrap(),
            polling_account_id(&second).unwrap()
        );
        assert_ne!(
            polling_account_id(&first).unwrap(),
            polling_account_id(&credential("cursor-account-456", "third-secret")).unwrap()
        );
    }

    #[test]
    fn jwt_subject_is_the_only_token_payload_identity_fallback() {
        let response = tokens(jwt(json!({
            "sub": "auth0|cursor-stable-subject",
            "name": "changeable display name",
            "email": "changeable@example.test",
            "exp": 4_000_000_000_i64
        })));
        assert_eq!(
            required_stable_account_id(&response).unwrap(),
            "auth0|cursor-stable-subject"
        );
        assert_eq!(
            token_expiry_millis(&response.access_token),
            Some(4_000_000_000_000)
        );
    }

    #[test]
    fn missing_stable_identity_fails_closed_without_leaking_secrets() {
        let opaque_secret = "opaque-access-secret-without-identity";
        let response = PollingRecipe::fixture()
            .decode(
                json!({
                    "accessToken": opaque_secret,
                    "refreshToken": "refresh-secret-that-must-not-leak",
                    "name": "arbitrary-display-name-secret",
                    "email": "display-secret@example.test"
                })
                .to_string()
                .as_bytes(),
            )
            .unwrap();
        let error = required_stable_account_id(&response).unwrap_err();
        let rendered = error.to_string();
        assert_eq!(
            rendered,
            "configured upstream is unavailable: polling_oauth_did_not_return_a_stable_account_identity"
        );
        for secret in [
            opaque_secret,
            "refresh-secret-that-must-not-leak",
            "arbitrary-display-name-secret",
            "display-secret@example.test",
        ] {
            assert!(!rendered.contains(secret));
        }

        let no_subject = tokens(jwt(json!({
            "name": "jwt-display-secret",
            "email": "jwt-secret@example.test"
        })));
        assert!(required_stable_account_id(&no_subject).is_err());
        let unsigned_header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
        let payload = URL_SAFE_NO_PAD.encode(br#"{"sub":"forged-subject"}"#);
        assert!(
            required_stable_account_id(&tokens(format!("{unsigned_header}.{payload}.forged")))
                .is_err()
        );
    }

    #[test]
    fn credential_identity_errors_and_debug_are_redacted() {
        let malformed = UpstreamCredential::OAuth {
            access_token: "access-secret".into(),
            refresh_token: Some("refresh-secret".into()),
            expires_at: Some(4_000_000_000_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({
                "schema": LEGACY_IDENTITY_SCHEMA,
                "display_name": "identity-display-secret"
            })),
            proxy_url: None,
            proxy_network_scope: None,
        };
        let rendered = polling_account_id(&malformed).unwrap_err().to_string();
        assert_eq!(
            rendered,
            "invalid request: OAuth credential has no stable account identity"
        );
        let debug = format!("{malformed:?}");
        for secret in ["access-secret", "refresh-secret", "identity-display-secret"] {
            assert!(!rendered.contains(secret));
            assert!(!debug.contains(secret));
        }
    }
}
