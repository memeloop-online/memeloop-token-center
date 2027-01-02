use super::super::*;
use crate::{
    oauth::refresh_recipe::{self, RefreshRecipeBinding},
    provider::canonicalize_provider_driver,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct CreateUpstreamRequest {
    #[serde(default = "default_tenant")]
    tenant_external_id: String,
    name: String,
    #[serde(default = "default_provider_driver")]
    driver: String,
    config: Value,
    /// Kept as raw JSON until the provider-owned schema has validated it.
    /// Serde defaults belong to the core credential ABI and must not become
    /// undeclared provider fields before provider validation.
    credential: Value,
}

pub(super) fn default_provider_driver() -> String {
    "http-json".to_owned()
}

pub(in crate::api) async fn create_upstream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateUpstreamRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    let driver = canonicalize_provider_driver(&body.driver).to_owned();
    if state.providers.has_connect_reader(&driver)
        && body
            .config
            .get(crate::plugin::upstream_read::CONFIG_KEY)
            .is_some()
    {
        return Err(AppError::BadRequest(
            "bind a model catalog after connecting the account".into(),
        ));
    }
    if !state.providers.is_public(&driver) {
        return Err(AppError::BadRequest("unknown provider driver".into()));
    }
    validate_provider_config_schema(&state, &driver, &body.config)?;
    if driver == "http-json" && body.credential.get("pending").is_some() {
        if body.credential != serde_json::json!({"type": "api_key", "pending": true})
            || !state
                .providers
                .supports_direct_credential(&driver, "api_key")
        {
            return Err(AppError::BadRequest(
                "a pending API key cannot include a credential value or other fields".into(),
            ));
        }
        validate_upstream_destination(&driver, &body.config, &service, &state).await?;
        let account = state
            .db
            .create_pending_http_api_key(
                body.tenant_external_id,
                body.name,
                body.config,
                state.config.key_pepper.as_bytes(),
            )
            .await?;
        return Ok((
            StatusCode::CREATED,
            Json(super::config_secrets::public_account(&state, account)?),
        ));
    }
    validate_provider_credential_schema(&state, &driver, &body.credential)?;
    let credential: UpstreamCredential = serde_json::from_value(body.credential)
        .map_err(|error| AppError::BadRequest(format!("invalid upstream credential: {error}")))?;
    if credential.provider_adapter_secret_patch()?.is_some() {
        return Err(AppError::BadRequest(
            "provider OAuth secret state is managed by the authorization flow".into(),
        ));
    }
    if !state
        .providers
        .supports_direct_credential(&driver, credential.auth_kind())
    {
        return Err(AppError::BadRequest(
            "this upstream must be connected with its authorization flow".into(),
        ));
    }
    if state.plugins.image_wire(&driver).is_some() && body.config.get("request_headers").is_some() {
        return Err(AppError::BadRequest(
            "configure image request headers through managed authorization".into(),
        ));
    }
    validate_upstream_destination(&driver, &body.config, &service, &state).await?;
    credential.validate(unix_millis())?;
    validate_upstream_proxy(&driver, &body.config, &credential, &service, &state, true).await?;
    let mut account = state
        .db
        .create_upstream_account(
            CreateUpstreamAccountInput {
                tenant_external_id: body.tenant_external_id,
                name: body.name,
                driver,
                config: body.config,
                credential,
                oauth_session_id: None,
                oauth_driver: None,
                oauth_refresh_url: None,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    super::restrict_transport_proxy_capability(&service, &mut account);
    super::trigger_upstream_model_sync(state.clone(), account.id);
    Ok((
        StatusCode::CREATED,
        Json(super::config_secrets::public_account(&state, account)?),
    ))
}

pub(super) fn validate_provider_schema(
    state: &AppState,
    driver: &str,
    config: &Value,
    credential: &UpstreamCredential,
) -> Result<(), AppError> {
    validate_provider_config_schema(state, driver, config)?;
    validate_provider_credential_schema_from_canonical(state, driver, credential)
}

pub(super) fn validate_provider_credential_schema(
    state: &AppState,
    driver: &str,
    credential: &Value,
) -> Result<(), AppError> {
    let provider = state
        .providers
        .get(driver)
        .ok_or_else(|| AppError::BadRequest(format!("unknown provider driver: {driver}")))?;
    crate::schema::validate_instance(&provider.credential_schema, credential)
}

/// OAuth flows produce a canonical core credential with default header fields.
/// Provider schemas describe their external credential shape, so first accept
/// a schema that explicitly declares those fields, then retry with core-owned
/// defaults and transport metadata removed. Custom non-default header behaviour
/// is never stripped; proxy validity remains enforced by the canonical
/// credential and transport validators.
fn validate_provider_credential_schema_from_canonical(
    state: &AppState,
    driver: &str,
    credential: &UpstreamCredential,
) -> Result<(), AppError> {
    let value = serde_json::to_value(credential).map_err(|_| {
        AppError::internal("accounts_validate_provider_credential_schema_from_canonical_1")
    })?;
    if validate_provider_credential_schema(state, driver, &value).is_ok() {
        return Ok(());
    }
    let value = external_provider_credential_fields(value);
    validate_provider_credential_schema(state, driver, &value)
}

fn external_provider_credential_fields(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        if object.get("header").and_then(Value::as_str) == Some("authorization") {
            object.remove("header");
        }
        if object.get("prefix").and_then(Value::as_str) == Some("Bearer ") {
            object.remove("prefix");
        }
        object.remove("proxy_url");
        object.remove("proxy_network_scope");
    }
    value
}

pub(super) fn validate_provider_config_schema(
    state: &AppState,
    driver: &str,
    config: &Value,
) -> Result<(), AppError> {
    let provider = state
        .providers
        .get(driver)
        .ok_or_else(|| AppError::BadRequest(format!("unknown provider driver: {driver}")))?;
    let mut public_config = config.clone();
    if let Some(config) = public_config.as_object_mut() {
        config.remove(crate::db::transport_proxy_management::CONFIG_KEY);
    }
    if state.plugins.image_wire(driver).is_some() {
        crate::provider::configured_request_headers(&public_config)?;
    }
    crate::schema::validate_instance(&provider.config_schema, &public_config)?;
    // Shared by direct creation, OAuth start/ready/reauthorization and account
    // edits. No lifecycle may write an unsupported secret cycle or discover
    // that configuration analysis failed only after its account mutation.
    super::config_secrets::validate_create(&provider.config_schema)
}

pub(super) async fn validate_upstream_destination(
    driver: &str,
    config: &Value,
    service: &AuthenticatedService,
    state: &AppState,
) -> Result<(), AppError> {
    validate_upstream_destination_with_proxy(driver, config, None, service, state).await
}

pub(super) async fn validate_upstream_destination_with_proxy(
    driver: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    service: &AuthenticatedService,
    state: &AppState,
) -> Result<(), AppError> {
    let base_url = validate_config(config)?;
    let scope = network::scope_from_config(config);
    if scope == OutboundScope::Private {
        require_global_service(service)?;
    }
    if driver == crate::oauth::codex_device::PROVIDER_DRIVER {
        if base_url != crate::oauth::codex_device::BASE_URL || scope != OutboundScope::Public {
            return Err(AppError::BadRequest(
                "OpenAI Codex must use the fixed official upstream endpoint".into(),
            ));
        }
        network::validate_codex_transport(
            &base_url,
            config,
            proxy,
            state.config.codex_test_loopback,
        )
        .await?;
        return validate_provider_config(driver, config);
    }
    validate_destination_url(&base_url, config, proxy, state).await?;
    validate_secondary_outbound_urls(config, scope, proxy, state).await?;
    validate_provider_config(driver, config)
}

async fn validate_destination_url(
    url: &str,
    config: &Value,
    proxy: Option<(&str, OutboundScope)>,
    state: &AppState,
) -> Result<(), AppError> {
    let parsed = network::checked_http_url(url)?;
    if proxy.is_some() && parsed.scheme() == "https" {
        // A remote-DNS account proxy owns provider hostname resolution. This
        // validates the explicit proxy without leaking a local DNS lookup.
        let _ = network::client_for_oauth_url_no_retry(
            &state.http,
            url,
            proxy,
            state.config.allow_oauth_loopback,
        )
        .await?;
    } else {
        let _ = network::client_for_config_url(
            &state.http,
            url,
            config,
            proxy,
            state.config.allow_oauth_loopback,
        )
        .await?;
    }
    Ok(())
}

async fn validate_upstream_proxy(
    driver: &str,
    config: &Value,
    credential: &UpstreamCredential,
    service: &AuthenticatedService,
    state: &AppState,
    require_proxy_authority: bool,
) -> Result<(), AppError> {
    let Some((_, scope)) = credential.proxy() else {
        return Ok(());
    };
    if require_proxy_authority && scope == OutboundScope::Private {
        require_global_service(service)?;
    }
    let base_url = validate_config(config)?;
    if driver == crate::oauth::codex_device::PROVIDER_DRIVER {
        network::validate_codex_transport(&base_url, config, credential.proxy(), false).await?;
    } else {
        let _ = network::client_for_config_url(
            &state.http,
            &base_url,
            config,
            credential.proxy(),
            state.config.allow_oauth_loopback,
        )
        .await?;
    }
    Ok(())
}

async fn validate_secondary_outbound_urls(
    config: &Value,
    scope: OutboundScope,
    proxy: Option<(&str, OutboundScope)>,
    state: &AppState,
) -> Result<(), AppError> {
    if let Some(refresh_url) = config.pointer("/oauth/refresh_url").and_then(Value::as_str) {
        let oauth_scope = if config.pointer("/oauth/driver").and_then(Value::as_str)
            == Some("provider_adapter")
        {
            scope
        } else {
            OutboundScope::Public
        };
        if proxy.is_some() && network::checked_http_url(refresh_url)?.scheme() == "https" {
            let _ = network::client_for_oauth_url_no_retry(
                &state.http,
                refresh_url,
                proxy,
                state.config.allow_oauth_loopback,
            )
            .await?;
        } else {
            let refresh_config = json!({
                "base_url": refresh_url,
                "network_scope": match oauth_scope {
                    OutboundScope::Public => "public",
                    OutboundScope::Private => "private",
                }
            });
            let _ = network::client_for_config_url(
                &state.http,
                refresh_url,
                &refresh_config,
                proxy,
                state.config.allow_oauth_loopback,
            )
            .await?;
        }
    }
    for result_origin in config
        .get("result_origins")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let parsed = network::checked_http_url(result_origin)?;
        if parsed.origin().ascii_serialization() != result_origin || parsed.path() != "/" {
            return Err(AppError::BadRequest(
                "generation result_origins must be exact HTTP(S) origins".into(),
            ));
        }
        if proxy.is_some() && parsed.scheme() == "https" {
            let _ = network::client_for_oauth_url_no_retry(
                &state.http,
                result_origin,
                proxy,
                state.config.allow_oauth_loopback,
            )
            .await?;
        } else {
            let _ = network::client_for_config_url(
                &state.http,
                result_origin,
                config,
                proxy,
                state.config.allow_oauth_loopback,
            )
            .await?;
        }
    }
    Ok(())
}

fn validate_provider_config(driver: &str, config: &Value) -> Result<(), AppError> {
    if driver == "http-json"
        && config.get("video_api").and_then(Value::as_str) == Some("tkmarket-seedance-v1")
    {
        let base_url = validate_config(config)?;
        let parsed = url::Url::parse(&base_url)
            .map_err(|_| AppError::BadRequest("invalid tkmarket base URL".into()))?;
        if parsed.path() != "/v1"
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || config
                .get("video_models")
                .and_then(Value::as_array)
                .is_none_or(|models| {
                    models.is_empty()
                        || models.iter().any(|model| {
                            !matches!(
                                model.as_str(),
                                Some("seedance-2.0-idle-ts" | "seedance-2.5-idle-ts")
                            )
                        })
                })
            || config
                .get("result_origins")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
            || config
                .get("provider_asset_reads_repeatable")
                .and_then(Value::as_bool)
                != Some(true)
        {
            return Err(AppError::BadRequest(
                "tkmarket Seedance requires /v1, exact supported video models, result origins and repeatable asset reads".into(),
            ));
        }
    }
    if driver == "http-json"
        && config.get("video_api").and_then(Value::as_str) == Some("wasu-wan-v1")
    {
        let base_url = validate_config(config)?;
        let parsed = url::Url::parse(&base_url)
            .map_err(|_| AppError::internal("accounts_validate_provider_config_1"))?;
        if parsed.path() != "/v1"
            || config.get("video_models") != Some(&json!(["wan3.0-video"]))
            || config
                .get("result_origins")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
        {
            return Err(AppError::BadRequest(
                "Wasu Wan requires a /v1 base URL, only wan3.0-video, and exact result origins"
                    .into(),
            ));
        }
    }
    if driver == "http-json"
        && config.get("video_api").and_then(Value::as_str) == Some("siliconflow-v1")
    {
        let base_url = validate_config(config)?;
        let parsed = url::Url::parse(&base_url)
            .map_err(|_| AppError::internal("accounts_validate_provider_config_2"))?;
        if parsed.path() != "/v1"
            || config
                .get("result_origins")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
            || config
                .get("video_models")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
        {
            return Err(AppError::BadRequest(
                "SiliconFlow video requires a /v1 base URL, exact video models, and at least one exact result origin".into(),
            ));
        }
    }
    if driver == "comfyui"
        && (config
            .get("workflow_id")
            .and_then(Value::as_str)
            .is_none_or(|value| value.trim().is_empty() || value.len() > 200)
            || !config
                .get("workflow_template")
                .is_some_and(Value::is_object))
    {
        return Err(AppError::BadRequest(format!(
            "{driver} requires an administrator-owned workflow_id and workflow_template"
        )));
    }
    if driver == "comfyui" {
        crate::generation::validate_comfyui_config(config)?;
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct UpstreamAccountReadView {
    #[serde(flatten)]
    account: crate::provider::UpstreamAccountView,
    can_bind_transport_group: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_refresh: Option<crate::oauth::OAuthRefreshStatus>,
}

pub(in crate::api) async fn list_upstreams(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<UpstreamListQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:read").await?;
    let state = state.pin_application_plugins().await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    let can_manage_groups = crate::api::transport_proxy_groups::can_manage_groups(&service);
    let mut bindable = std::collections::HashSet::new();
    let mut values = state
        .db
        .list_upstream_accounts_with_transport_projection(
            tenant.as_deref(),
            query.before_created_at,
            query.before_id,
            query.limit,
            state.config.key_pepper.as_bytes(),
            |account, credential, flow, _| {
                if can_manage_groups
                    && crate::api::transport_proxy_groups::validate_binding_credential(
                        &state, account, credential, flow,
                    )
                    .is_ok()
                {
                    bindable.insert(account.id);
                }
            },
        )
        .await?;
    for account in &mut values {
        super::restrict_transport_proxy_capability(&service, account);
        super::config_secrets::redact_account(&state, account)?;
    }
    let projected = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        state.db.upstream_oauth_refresh_statuses(&values),
    )
    .await;
    let mut statuses = match projected {
        Ok(Ok(statuses)) => statuses,
        Ok(Err(error)) => {
            tracing::warn!(
                error_kind = error.diagnostic_category(),
                "could not read authorization refresh diagnostics"
            );
            std::collections::HashMap::new()
        }
        Err(_) => {
            tracing::warn!(
                error_kind = "timeout",
                "could not read authorization refresh diagnostics"
            );
            std::collections::HashMap::new()
        }
    };
    Ok(Json(
        values
            .into_iter()
            .map(|account| UpstreamAccountReadView {
                can_bind_transport_group: bindable.contains(&account.id),
                oauth_refresh: statuses.remove(&account.id),
                account,
            })
            .collect::<Vec<_>>(),
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct UpstreamDeletionReadinessQuery {
    tenant_external_id: String,
}

/// Shows the lifecycle and immutable-data constraints that DELETE will check.
/// This endpoint is intentionally read-only: the delete operation repeats the
/// same checks inside its own transaction.
pub(in crate::api) async fn get_upstream_deletion_readiness(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<UpstreamDeletionReadinessQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:read").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &query.tenant_external_id)?;
    Ok(Json(
        state
            .db
            .upstream_deletion_readiness(account_id, &query.tenant_external_id)
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct UpstreamNotesQuery {
    tenant_external_id: String,
}

pub(in crate::api) async fn get_upstream_notes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<UpstreamNotesQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:read").await?;
    require_service_tenant(&service, &query.tenant_external_id)?;
    Ok(Json(
        state
            .db
            .get_upstream_account_notes(account_id, &query.tenant_external_id)
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct UpdateUpstreamNotesRequest {
    tenant_external_id: String,
    #[serde(default, deserialize_with = "deserialize_supplied_config")]
    notes: Option<Value>,
    expected_updated_at: i64,
}

pub(in crate::api) async fn update_upstream_notes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(body): Json<UpdateUpstreamNotesRequest>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    let Some(notes) = body.notes else {
        return Ok((
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "error": {
                    "code": "invalid_request",
                    "message": "invalid request: upstream notes field is required; use null to clear it"
                }
            })),
        )
            .into_response());
    };
    let notes = match notes {
        Value::Null => None,
        Value::String(notes) => Some(notes),
        _ => {
            return Err(AppError::BadRequest(
                "upstream notes must be a Markdown string or null".into(),
            ));
        }
    };
    Ok(Json(
        state
            .db
            .update_upstream_account_notes(
                account_id,
                &body.tenant_external_id,
                notes,
                body.expected_updated_at,
            )
            .await?,
    )
    .into_response())
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct UpstreamListQuery {
    tenant_external_id: Option<String>,
    before_created_at: Option<i64>,
    before_id: Option<Uuid>,
    #[serde(default = "default_upstream_list_limit")]
    limit: i64,
}

fn default_upstream_list_limit() -> i64 {
    100
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct UpdateUpstreamRequest {
    tenant_external_id: String,
    name: String,
    #[serde(default, deserialize_with = "deserialize_supplied_config")]
    config: Option<Value>,
    expected_updated_at: i64,
    #[serde(default, deserialize_with = "deserialize_refresh_binding")]
    oauth_refresh_binding: Option<RefreshBindingUpdate>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RefreshBindingUpdate {
    package_id: String,
    package_digest: String,
    recipe_id: String,
    expected_credential_generation: i64,
    #[serde(default, deserialize_with = "deserialize_migration_digest")]
    migrate_from_digest: Option<String>,
}

fn deserialize_migration_digest<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    let digest = String::deserialize(deserializer)?;
    if !digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }) {
        return Err(serde::de::Error::custom("invalid previous package digest"));
    }
    Ok(Some(digest))
}

#[derive(serde::Serialize)]
struct RefreshBindingReceipt {
    account: crate::provider::UpstreamAccountView,
    oauth_refresh_binding: RefreshRecipeBinding,
}

fn deserialize_refresh_binding<'de, D>(
    deserializer: D,
) -> Result<Option<RefreshBindingUpdate>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    RefreshBindingUpdate::deserialize(deserializer).map(Some)
}

fn deserialize_supplied_config<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

pub(in crate::api) async fn update_upstream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(mut body): Json<UpdateUpstreamRequest>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    state
        .db
        .require_upstream_tenant(account_id, &body.tenant_external_id)
        .await?;
    if let Some(binding) = body.oauth_refresh_binding.take() {
        require_global_service(&service)?;
        return configure_refresh_binding(&state, account_id, body, binding).await;
    }
    let Some(mut config) = body.config.take() else {
        let receipt = state
            .db
            .rename_upstream_account(
                account_id,
                &body.tenant_external_id,
                &body.name,
                body.expected_updated_at,
            )
            .await?;
        return Ok(Json(receipt).into_response());
    };
    let state = state.pin_application_plugins().await?;
    let driver = state.db.upstream_driver(account_id).await?;
    let (current, current_credential, credential_active, oauth_driver) = state
        .db
        .upstream_account_with_current_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    let provider = state
        .providers
        .get(&driver)
        .ok_or_else(|| AppError::BadRequest("unknown provider driver".into()))?;
    let mut previous_config = current.config.clone();
    if state.plugins.image_wire(&driver).is_some() && config.get("request_headers").is_some() {
        require_global_service(&service)?;
        if oauth_driver.as_deref() != Some(crate::oauth::authorization_code::FLOW) {
            return Err(AppError::BadRequest(
                "configure image request headers through managed authorization".into(),
            ));
        }
        crate::provider::configured_request_headers(&config)?;
    }
    if driver == crate::provider::antigravity::DRIVER {
        crate::provider::antigravity::authorize_config_update(
            &current.config,
            &config,
            service.tenant_external_id.is_none(),
        )?;
        if config
            .get("request_headers")
            .and_then(Value::as_object)
            .is_some_and(serde_json::Map::is_empty)
        {
            // Explicit operator clearing is different from omission/preservation.
            if let Some(config) = previous_config.as_object_mut() {
                config.remove("request_headers");
            }
            if let Some(config) = config.as_object_mut() {
                config.remove("request_headers");
            }
        }
    }
    if oauth_driver.as_deref() == Some(crate::oauth::authorization_code::FLOW) {
        super::config_secrets::preserve_managed_oauth(
            &provider.config_schema,
            &previous_config,
            &mut config,
            service.tenant_external_id.is_none(),
        )?;
    } else {
        super::config_secrets::preserve(&provider.config_schema, &previous_config, &mut config)?;
    }
    let managed_binding = match driver.as_str() {
        crate::oauth::managed::kimi::PROVIDER_DRIVER
        | crate::oauth::codex_device::PROVIDER_DRIVER => {
            Some(crate::plugin::provider_forward::CONFIG_KEY)
        }
        driver if state.providers.has_connect_reader(driver) => {
            Some(crate::plugin::upstream_read::CONFIG_KEY)
        }
        _ => None,
    };
    if let Some(key) = managed_binding
        && let Some(config) = config.as_object_mut()
    {
        // Authorize against the same revision the database will compare and
        // swap, including when the caller omits the host-managed binding.
        if current.updated_at != body.expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        let previous = current.config.get(key);
        if let Some(requested) = config.get(key) {
            if previous != (!requested.is_null()).then_some(requested) {
                require_global_service(&service)?;
            }
            if requested.is_null() {
                config.remove(key);
            }
        } else if let Some(previous) = previous {
            config.insert(key.into(), previous.clone());
        }
    }
    validate_provider_config_schema(&state, &driver, &config)?;
    let signed_forwarding = managed_binding == Some(crate::plugin::provider_forward::CONFIG_KEY);
    if signed_forwarding {
        state.providers.bound_forward_plan(&driver, &config)?;
    } else if managed_binding == Some(crate::plugin::upstream_read::CONFIG_KEY) {
        state.providers.connect_reader(&driver, &config)?;
    }
    validate_upstream_destination(&driver, &config, &service, &state).await?;
    let should_sync_models = !signed_forwarding
        || model_sync_config(&current.config, &driver) != model_sync_config(&config, &driver);
    let policy_change = if driver == crate::oauth::codex_device::PROVIDER_DRIVER
        && current.config.get("transport_policy") != config.get("transport_policy")
    {
        Some(
            crate::provider::CodexTransportPolicy::parse(config.get("transport_policy"))
                .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?,
        )
    } else {
        None
    };
    let credential = if current.auth_kind == "oauth" && provider.oauth_adapter.is_some() {
        let (public_config, secret_patch) =
            super::config_secrets::split_for_storage(&provider.config_schema, &config)?;
        config = public_config;
        let current_patch = current_credential
            .provider_adapter_secret_patch()?
            .unwrap_or_else(|| Value::Array(Vec::new()));
        if current_patch == secret_patch {
            None
        } else {
            Some(
                current_credential
                    .clone()
                    .with_provider_adapter_secret_patch(&secret_patch)?,
            )
        }
    } else {
        None
    };
    let mut account = state
        .db
        .update_upstream_account(
            account_id,
            &body.tenant_external_id,
            UpdateUpstreamAccountInput {
                name: body.name,
                config,
                expected_updated_at: body.expected_updated_at,
                expected_credential_generation: credential
                    .as_ref()
                    .map(|_| current.credential_generation),
                credential,
            },
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    if let Some(policy) = policy_change {
        tracing::info!(%account_id, tenant_id = %account.tenant_id,
            actor_service_id = ?service.service_id,
            expected_revision = body.expected_updated_at, accepted_revision = account.updated_at,
            policy_version = policy.version, candidate_attempts = policy.candidate_attempts,
            http_protocol = policy.http_protocol.as_str(),
            connect_attempts = policy.connect_attempts,
            connect_retry_delay_millis = policy.connect_retry_delay_millis,
            shared_probe_attempts = ?policy.shared_probe_attempts,
            connect_timeout_millis = policy.connect_timeout_millis,
            read_timeout_millis = policy.read_timeout_millis,
            request_timeout_millis = policy.request_timeout_millis,
            max_sse_event_bytes = policy.max_sse_event_bytes,
            max_sse_framed_bytes = policy.max_sse_framed_bytes,
            max_sse_terminal_hold_bytes = policy.max_sse_terminal_hold_bytes,
            stage = "upstream_transport_policy_update_accepted",
            "authorized upstream transport policy update accepted");
    }
    account.attach_proxy_metadata(&current_credential, state.config.key_pepper.as_bytes())?;
    account.can_update_transport_proxy &= credential_active;
    super::restrict_transport_proxy_capability(&service, &mut account);
    if should_sync_models {
        super::trigger_upstream_model_sync(state.clone(), account_id);
    }
    Ok(Json(super::config_secrets::public_account(&state, account)?).into_response())
}

async fn configure_refresh_binding(
    state: &AppState,
    account_id: Uuid,
    body: UpdateUpstreamRequest,
    requested: RefreshBindingUpdate,
) -> Result<Response, AppError> {
    if body.config.is_some() {
        return Err(AppError::BadRequest(
            "save provider configuration separately from its OAuth refresh binding".into(),
        ));
    }
    let state = state.clone().pin_application_plugins().await?;
    let key = state.config.key_pepper.as_bytes();
    let snapshot = state
        .db
        .upstream_account_credential_snapshot(account_id, key)
        .await?;
    let current = snapshot.account;
    let profile = refresh_recipe::NativeRefreshProfile::provider(&current.driver)
        .filter(|_| current.can_refresh && snapshot.credential_active)
        .ok_or_else(|| {
            AppError::Conflict(
                "OAuth refresh binding requires a current supported native credential".into(),
            )
        })?;
    if current.updated_at != body.expected_updated_at
        || current.credential_generation != requested.expected_credential_generation
    {
        return Err(AppError::Conflict(
            "reload the upstream provider before saving its OAuth refresh binding".into(),
        ));
    }
    if current.name != body.name.trim() {
        return Err(AppError::BadRequest(
            "rename the provider separately from its OAuth refresh binding".into(),
        ));
    }
    let pin = RefreshRecipeBinding {
        package_id: requested.package_id,
        package_digest: requested.package_digest,
        recipe_id: requested.recipe_id,
        account_id,
    };
    let mut config = current.config;
    if let Some(previous_digest) = requested.migrate_from_digest.as_deref() {
        let previous = refresh_recipe::binding(snapshot.credential.adapter_state())?
            .ok_or_else(|| AppError::Conflict("no refresh binding to migrate".into()))?;
        if previous.package_id != pin.package_id
            || previous.recipe_id != pin.recipe_id
            || previous.account_id != account_id
            || (previous.package_digest != previous_digest
                && previous.package_digest != pin.package_digest)
        {
            return Err(AppError::Conflict(
                "refresh binding changed before migration".into(),
            ));
        }
        // Never create a forwarding grant or transfer one from another package.
        let key = crate::plugin::provider_forward::CONFIG_KEY;
        if let Some(forward) =
            crate::plugin::provider_forward::ForwardBinding::from_config(&config)?
            && forward.package_id == pin.package_id
        {
            if forward.package_digest != previous_digest
                && forward.package_digest != pin.package_digest
            {
                return Err(AppError::Conflict(
                    "forwarding binding changed before migration".into(),
                ));
            }
            config[key]["package_digest"] = Value::String(pin.package_digest.clone());
            state
                .providers
                .bound_forward_plan(&current.driver, &config)?;
        }
    }
    let credential = refresh_recipe::with_verified_binding(
        &state.providers,
        profile,
        &current.driver,
        snapshot.oauth_driver.as_deref().unwrap_or_default(),
        snapshot.oauth_refresh_url.as_deref().unwrap_or_default(),
        &snapshot.credential,
        &pin,
    )?;
    let mut account = state
        .db
        .update_account_with_digest_migration(
            account_id,
            &body.tenant_external_id,
            UpdateUpstreamAccountInput {
                name: current.name,
                config,
                expected_updated_at: body.expected_updated_at,
                expected_credential_generation: Some(requested.expected_credential_generation),
                credential,
            },
            key,
            requested.migrate_from_digest.as_deref(),
        )
        .await?;
    account.attach_proxy_metadata(&snapshot.credential, key)?;
    Ok(Json(RefreshBindingReceipt {
        account: super::config_secrets::public_account(&state, account)?,
        oauth_refresh_binding: pin,
    })
    .into_response())
}

fn model_sync_config(config: &Value, driver: &str) -> Value {
    let mut config = config.clone();
    if let Some(config) = config.as_object_mut() {
        config.remove(crate::plugin::provider_forward::CONFIG_KEY);
        if driver == crate::oauth::codex_device::PROVIDER_DRIVER {
            config.remove("transport_policy");
        }
    }
    config
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct SetUpstreamStatusRequest {
    tenant_external_id: String,
    status: String,
    expected_updated_at: i64,
}

pub(in crate::api) async fn set_upstream_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(body): Json<SetUpstreamStatusRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    state
        .db
        .require_upstream_tenant(account_id, &body.tenant_external_id)
        .await?;
    if state
        .db
        .upstream_rotation_target(account_id)
        .await?
        .1
        .is_some()
    {
        if body.status == "disabled" {
            let mut account = state
                .db
                .upstream_account_for_reauthorization(account_id, &body.tenant_external_id)
                .await?;
            if account.credential_generation != 0 {
                return Err(AppError::Conflict(
                    "reload the updated upstream account".into(),
                ));
            }
            account.can_update_transport_proxy = false;
            return Ok(Json(super::config_secrets::public_account(
                &state, account,
            )?));
        }
        return Err(AppError::Conflict(
            "set an API key before enabling this upstream".into(),
        ));
    }
    let (account_before_status, credential, credential_active, _) = state
        .db
        .upstream_account_with_current_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    if body.status == "active" {
        if !credential_active {
            return Err(AppError::BadRequest(
                "a disconnected upstream must be reauthorized before activation".into(),
            ));
        }
        let driver = &account_before_status.driver;
        if !state.providers.is_public(driver) {
            return Err(AppError::BadRequest(
                "retired upstream providers cannot be enabled".into(),
            ));
        }
        credential.validate(unix_millis())?;
        if driver == crate::oauth::codex_device::PROVIDER_DRIVER {
            if account_before_status
                .config
                .get("base_url")
                .and_then(Value::as_str)
                != Some(crate::oauth::codex_device::BASE_URL)
            {
                return Err(AppError::BadRequest(
                    "OpenAI Codex must use the fixed official upstream endpoint".into(),
                ));
            }
            network::validate_codex_transport(
                crate::oauth::codex_device::BASE_URL,
                &account_before_status.config,
                credential.proxy(),
                false,
            )
            .await?;
        }
    }
    let should_sync = body.status == "active";
    let mut account = state
        .db
        .set_upstream_account_status(
            account_id,
            &body.tenant_external_id,
            &body.status,
            body.expected_updated_at,
        )
        .await?;
    account.attach_proxy_metadata(&credential, state.config.key_pepper.as_bytes())?;
    account.can_update_transport_proxy &= credential_active;
    super::restrict_transport_proxy_capability(&service, &mut account);
    if should_sync {
        super::trigger_upstream_model_sync(state.clone(), account_id);
    }
    Ok(Json(super::config_secrets::public_account(
        &state, account,
    )?))
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct DeleteUpstreamQuery {
    tenant_external_id: String,
    expected_updated_at: i64,
}

pub(in crate::api) async fn delete_upstream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<DeleteUpstreamQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &query.tenant_external_id)?;
    state
        .db
        .delete_upstream_account(
            account_id,
            &query.tenant_external_id,
            query.expected_updated_at,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct RotateUpstreamCredentialRequest {
    credential: Value,
}

pub(in crate::api) async fn rotate_upstream_credential(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(body): Json<RotateUpstreamCredentialRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    let idempotency_key = headers
        .get("idempotency-key")
        .ok_or_else(|| AppError::BadRequest("Idempotency-Key is required".into()))?
        .to_str()
        .map_err(|_| AppError::BadRequest("Idempotency-Key must be valid ASCII".into()))?;
    if let Some(tenant) = service.tenant_external_id.as_deref() {
        state.db.require_upstream_tenant(account_id, tenant).await?;
    }
    let (driver, pending_config) = state.db.upstream_rotation_target(account_id).await?;
    let provider = state
        .providers
        .get(&driver)
        .ok_or_else(|| AppError::BadRequest(format!("unknown provider driver: {driver}")))?;
    crate::schema::validate_instance(&provider.credential_schema, &body.credential)?;
    let credential: UpstreamCredential = serde_json::from_value(body.credential)
        .map_err(|error| AppError::BadRequest(format!("invalid upstream credential: {error}")))?;
    if credential.provider_adapter_secret_patch()?.is_some() {
        return Err(AppError::BadRequest(
            "provider OAuth secret state is managed by the authorization flow".into(),
        ));
    }
    let changes_proxy = credential.proxy().is_some();
    let (credential, expected_generation) = if let Some(config) = pending_config {
        if !matches!(&credential, UpstreamCredential::ApiKey { .. }) {
            return Err(AppError::BadRequest(
                "a pending API key account requires an API key".into(),
            ));
        }
        validate_upstream_destination(&driver, &config, &service, &state).await?;
        credential.validate(unix_millis())?;
        (credential, 0)
    } else {
        let (account_before_rotation, current_credential, _, _) = state
            .db
            .upstream_account_with_current_credential(
                account_id,
                state.config.key_pepper.as_bytes(),
            )
            .await?;
        if driver == crate::oauth::codex_device::PROVIDER_DRIVER
            && credential
                .proxy()
                .is_some_and(|proxy| Some(proxy) != current_credential.proxy())
        {
            return Err(AppError::BadRequest(
                "use the transport-proxy endpoint to change an OpenAI Codex proxy".into(),
            ));
        }
        require_proxied_rotation_kind(&current_credential, &credential)?;
        let credential = credential.preserve_proxy_from(&current_credential);
        credential.validate(unix_millis())?;
        validate_upstream_proxy(
            &driver,
            &account_before_rotation.config,
            &credential,
            &service,
            &state,
            changes_proxy,
        )
        .await?;
        (credential, account_before_rotation.credential_generation)
    };
    let response_credential = credential.clone();
    let (mut account, changed) = state
        .db
        .rotate_upstream_credential_with_outcome(
            account_id,
            credential,
            idempotency_key,
            Some(expected_generation),
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    account.attach_proxy_metadata(&response_credential, state.config.key_pepper.as_bytes())?;
    super::restrict_transport_proxy_capability(&service, &mut account);
    if changed && account.status == "active" {
        super::trigger_upstream_model_sync(state.clone(), account_id);
    }
    Ok(Json(super::config_secrets::public_account(
        &state, account,
    )?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct RotateCodexTransportProxyRequest {
    tenant_external_id: String,
    proxy_url: String,
    expected_updated_at: i64,
    expected_credential_generation: i64,
}

pub(in crate::api) async fn rotate_codex_transport_proxy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(body): Json<RotateCodexTransportProxyRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    require_global_service(&service)?;
    let idempotency_key = headers
        .get("idempotency-key")
        .ok_or_else(|| AppError::BadRequest("Idempotency-Key is required".into()))?
        .to_str()
        .map_err(|_| AppError::BadRequest("Idempotency-Key must be valid ASCII".into()))?;
    state
        .db
        .require_upstream_tenant(account_id, &body.tenant_external_id)
        .await?;
    if let Some(account) = state
        .db
        .upstream_transport_proxy_rotation_replay(
            account_id,
            &body.tenant_external_id,
            &body.proxy_url,
            body.expected_updated_at,
            body.expected_credential_generation,
            idempotency_key,
            state.config.key_pepper.as_bytes(),
        )
        .await?
    {
        return Ok(Json(super::config_secrets::public_account(
            &state, account,
        )?));
    }
    let (current_account, credential, _, oauth_driver) = state
        .db
        .upstream_account_with_current_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    if current_account.driver == crate::oauth::codex_device::PROVIDER_DRIVER {
        crate::provider::validate_codex_proxy_url(&body.proxy_url)?;
    } else if matches!(
        oauth_driver.as_deref(),
        Some(crate::oauth::LEGACY_READ_DRIVER) | Some(crate::oauth::copilot::OAUTH_DRIVER)
    ) {
        crate::provider::validate_oauth_remote_dns_proxy_url(
            &body.proxy_url,
            state.config.allow_oauth_loopback,
        )?;
    }
    let replacement = credential.with_transport_proxy(body.proxy_url.clone())?;
    validate_upstream_proxy(
        &current_account.driver,
        &current_account.config,
        &replacement,
        &service,
        &state,
        true,
    )
    .await?;
    let (account, changed) = state
        .db
        .rotate_codex_transport_proxy(
            account_id,
            &body.tenant_external_id,
            body.proxy_url,
            body.expected_updated_at,
            body.expected_credential_generation,
            idempotency_key,
            service.service_id,
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    if changed && account.status == "active" {
        super::trigger_upstream_model_sync(state.clone(), account_id);
    }
    Ok(Json(super::config_secrets::public_account(
        &state, account,
    )?))
}

fn require_proxied_rotation_kind(
    current: &UpstreamCredential,
    replacement: &UpstreamCredential,
) -> Result<(), AppError> {
    if current.proxy().is_some() && current.auth_kind() != replacement.auth_kind() {
        return Err(AppError::BadRequest(
            "a proxied upstream must retain its credential kind".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "experimental-plugin-revisions")]
    #[tokio::test]
    async fn existing_codex_account_put_binds_only_signed_refresh_to_the_checked_generation() {
        use crate::oauth::codex_device;
        use crate::plugin::{
            PluginRuntime,
            application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
            lifecycle::{PluginGrant, manifest_digest},
        };
        use axum::{body::Body, http::Request};
        use std::{collections::BTreeMap, sync::Arc};
        use tower::ServiceExt;

        let (state, directory) = crate::api::tests::test_state().await;
        let inventory = directory.path().join("codex-refresh-inventory");
        let package_id = "codex-refresh-fixture";
        let next_package = "codex-refresh-next-fixture";
        let digest = |repeat: char| format!("sha256:{}", repeat.to_string().repeat(64));
        let package_digest = digest('a');
        let next_digest = digest('b');
        let kimi_package = "kimi-refresh-fixture";
        let kimi_digest = digest('c');
        for (id, digest) in [
            (package_id, &package_digest),
            (next_package, &next_digest),
            (kimi_package, &kimi_digest),
        ] {
            let root = inventory.join(id);
            std::fs::create_dir_all(&root).unwrap();
            let contributions = if id == kimi_package {
                json!({
                    "managed_oauth_refresh": [{
                        "id": "kimi-refresh-v1", "provider_id": "kimi-oauth",
                        "api_version": "managed-oauth-refresh-v1",
                        "token_endpoint": "https://auth.kimi.com/api/oauth/token",
                        "client_id": "signed-fixture-client", "token_encoding": "form",
                        "adapter_state_schema": "kimi-oauth-v1"
                    }],
                    "provider_forward": {
                        "provider_id":"kimi-oauth", "api_version":"provider-forward-v1",
                        "method":"post", "decision":"forward", "path":"host",
                        "headers":{"x-fixture-signed-refresh":"chosen"}
                    }
                })
            } else {
                json!({
                    "managed_oauth_refresh": [refresh_recipe::ManagedOAuthRefreshRecipe::codex_fixture()],
                    "provider_forward": {
                        "provider_id": codex_device::PROVIDER_DRIVER, "api_version": "provider-forward-v1",
                        "method": "post", "decision": "forward", "path": "host", "headers": {}
                    }
                })
            };
            let manifest = json!({
                "id": id, "version": "1.0.0", "wit_version": "0.2.0", "wasm": null,
                "contributions": contributions
            });
            if id == kimi_package {
                let mut missing_headers = manifest.clone();
                missing_headers["contributions"]
                    .as_object_mut()
                    .unwrap()
                    .remove("provider_forward");
                let mut foreign_headers = manifest.clone();
                foreign_headers["contributions"]["provider_forward"]["provider_id"] =
                    json!("openai-codex");
                for invalid in [missing_headers, foreign_headers] {
                    std::fs::write(
                        root.join("plugin.json"),
                        serde_json::to_vec(&invalid).unwrap(),
                    )
                    .unwrap();
                    assert!(matches!(
                        crate::plugin::validate_plugin_package(&root),
                        Err(AppError::BadRequest(_))
                    ));
                }
            }
            let provenance = json!({
                "format_version": 1, "source": format!("ghcr.io/example/{id}"),
                "digest": digest, "signature_policy": "cosign-public-key"
            });
            for (filename, value) in [
                ("plugin.json", manifest),
                (".mtc-oci-install.json", provenance),
            ] {
                std::fs::write(root.join(filename), serde_json::to_vec(&value).unwrap()).unwrap();
            }
        }
        let runtime = PluginRuntime::load(inventory.to_str(), state.db.clone()).unwrap();
        let identities = runtime.package_identities();
        let grants = runtime
            .manifests()
            .into_iter()
            .map(|manifest| {
                let grant = PluginGrant {
                    version: manifest.version.clone(),
                    capabilities: Vec::new(),
                    manifest_digest: manifest_digest(&manifest).unwrap(),
                    identity: identities[&manifest.id].clone(),
                };
                (manifest.id, vec![grant])
            })
            .collect();
        let authority = Arc::new(
            ApplicationPlugins::new(
                state.db.clone(),
                BTreeMap::from([(
                    "signed".into(),
                    PreinstalledInventory {
                        root: inventory,
                        grants,
                    },
                )]),
                &state.plugins,
            )
            .unwrap(),
        );
        authority
            .publish(
                PublishApplicationPlugin {
                    inventory_id: "signed".into(),
                    expected_revision: 0,
                },
                "attach-codex-refresh-fixture",
            )
            .await
            .unwrap();
        let untrusted =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let state = state
            .with_pinned_application_plugins(authority.request_snapshot().await.unwrap().unwrap());
        let control =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let tenant = "codex-bind-fixture";
        let key = state.config.key_pepper.as_bytes();
        let existing_credential = UpstreamCredential::OAuth {
            access_token: "fixture-access-token".into(),
            refresh_token: Some("fixture-refresh-token".into()),
            expires_at: Some(1),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({
                "schema": "openai-codex-oauth-v1", "account_id": "fixture-provider-account"
            })),
            proxy_url: Some("socks5h://10.0.0.17:1080".into()),
            proxy_network_scope: Some(crate::network::OutboundScope::Private),
        };
        let database = &state.db;
        let create = |name: &str, endpoint: &str, managed: bool| {
            let input = CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: name.into(),
                driver: codex_device::PROVIDER_DRIVER.into(),
                config: json!({"base_url": codex_device::BASE_URL}),
                credential: existing_credential.clone(),
                oauth_session_id: managed.then(Uuid::now_v7),
                oauth_driver: Some(codex_device::OAUTH_DRIVER.into()),
                oauth_refresh_url: Some(endpoint.into()),
            };
            async move { database.create_upstream_account(input, key).await.unwrap() }
        };
        let original = create("codex attach fixture", codex_device::TOKEN_ENDPOINT, true).await;
        let migration = create("codex upgrade fixture", codex_device::TOKEN_ENDPOINT, true).await;
        let wrong_audience = create(
            "codex wrong audience",
            "https://example.invalid/refresh",
            true,
        )
        .await;
        let busy = create("codex already sent", codex_device::TOKEN_ENDPOINT, true).await;
        let no_session = create(
            "codex without managed session",
            codex_device::TOKEN_ENDPOINT,
            false,
        )
        .await;
        let scoped = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "tenant bind operator".into(),
                    scopes: vec!["providers:write".into()],
                    tenant_external_id: Some(tenant.into()),
                },
                key,
            )
            .await
            .unwrap()
            .token;
        let bootstrap = &state.config.service_token;
        let body = |account: &crate::provider::UpstreamAccountView, id: &str, digest: &str| {
            json!({
                "tenant_external_id": tenant, "name": account.name,
                "expected_updated_at": account.updated_at,
                "oauth_refresh_binding": {
                    "package_id": id, "package_digest": digest, "recipe_id": "codex-refresh-v1",
                    "expected_credential_generation": account.credential_generation
                }
            })
        };
        let put = |router: axum::Router, token: &str, id: Uuid, body: Value| {
            let request = Request::put(format!("/internal/v1/upstreams/{id}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap();
            async move { router.oneshot(request).await.unwrap() }
        };
        let kimi_driver = crate::oauth::managed::kimi::PROVIDER_DRIVER;
        let kimi_endpoint = crate::oauth::managed::kimi::TOKEN_ENDPOINT;
        let kimi = database
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "Kimi refresh fixture".into(),
                    driver: kimi_driver.into(),
                    config: crate::oauth::managed::kimi::native_import_config(),
                    credential: UpstreamCredential::OAuth {
                        access_token: "kimi-fixture-access".into(),
                        refresh_token: Some("kimi-fixture-refresh".into()),
                        expires_at: Some(1),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: Some(json!({
                            "schema":"kimi-oauth-v1", "device_id":"fixture-device",
                            "scope":"coding", "token_type":"Bearer"
                        })),
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(kimi_driver.into()),
                    oauth_refresh_url: Some(kimi_endpoint.into()),
                },
                key,
            )
            .await
            .unwrap();
        assert_eq!(
            put(
                control.clone(),
                bootstrap,
                kimi.id,
                body(&kimi, package_id, &package_digest)
            )
            .await
            .status(),
            StatusCode::CONFLICT,
        );
        let (_, unbound) = database
            .upstream_account_with_credential(kimi.id, key)
            .await
            .unwrap();
        let device = database
            .create_device_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "Device renewal".into(),
                    driver: kimi_driver.into(),
                    config: kimi.config.clone(),
                    credential: unbound,
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some(kimi_driver.into()),
                    oauth_refresh_url: Some(kimi_endpoint.into()),
                },
                &state.providers,
                key,
            )
            .await
            .unwrap();
        let (_, saved) = database
            .upstream_account_with_credential(device.id, key)
            .await
            .unwrap();
        let pin = refresh_recipe::binding(saved.adapter_state())
            .unwrap()
            .unwrap();
        assert_eq!(pin.account_id, device.id);
        assert_eq!(pin.package_digest, kimi_digest);
        assert_eq!(pin.recipe_id, "kimi-refresh-v1");
        assert_eq!(device.credential_generation, 1);
        let mut kimi_binding = body(&kimi, kimi_package, &kimi_digest);
        kimi_binding["oauth_refresh_binding"]["recipe_id"] = json!("kimi-refresh-v1");
        assert_eq!(
            put(control.clone(), bootstrap, kimi.id, kimi_binding)
                .await
                .status(),
            StatusCode::OK,
        );
        let (bound_kimi, kimicred) = database
            .upstream_account_with_credential(kimi.id, key)
            .await
            .unwrap();
        assert_eq!(
            bound_kimi.credential_generation,
            kimi.credential_generation + 1
        );
        assert_eq!(bound_kimi.config, kimi.config);
        let plan = crate::oauth::resolve_bound_refresh_for_credential(
            &state.providers,
            kimi_driver,
            kimi_endpoint,
            &kimicred,
            kimi.id,
            kimi_driver,
        )
        .unwrap()
        .unwrap();
        assert_eq!(plan.recipe.client_id, "signed-fixture-client");
        assert_eq!(
            plan.static_headers.as_ref().unwrap()["x-fixture-signed-refresh"],
            "chosen"
        );
        assert!(
            state
                .providers
                .bound_forward_plan(kimi_driver, &bound_kimi.config)
                .unwrap()
                .is_none(),
            "refresh must not also bind gateway forwarding"
        );
        let ready = |device: &str| crate::db::ReauthorizeUpstreamAccountInput {
            tenant_external_id: tenant.into(),
            expected_updated_at: bound_kimi.updated_at,
            expected_credential_generation: bound_kimi.credential_generation,
            driver: kimi_driver.into(),
            oauth_session_id: Uuid::now_v7(),
            oauth_driver: crate::oauth::kimi_device::OAUTH_DRIVER.into(),
            oauth_refresh_url: Some(kimi_endpoint.into()),
            provider_config: Some(bound_kimi.config.clone()),
            credential: UpstreamCredential::OAuth {
                access_token: "replacement-fixture-access".into(),
                refresh_token: Some("replacement-fixture-refresh".into()),
                expires_at: Some(crate::db::unix_millis() + 60_000),
                header: "authorization".into(),
                prefix: "Bearer ".into(),
                adapter_state: Some(json!({
                    "schema": "kimi-oauth-v1", "device_id": device,
                    "scope": "coding", "token_type": "Bearer"
                })),
                proxy_url: None,
                proxy_network_scope: None,
            },
        };
        assert!(matches!(
            database
                .reauthorize_upstream_account(kimi.id, ready("foreign-device"), key)
                .await,
            Err(AppError::Conflict(_))
        ));
        let reauthorized = database
            .reauthorize_upstream_account(kimi.id, ready("fixture-device"), key)
            .await
            .unwrap();
        assert_eq!(
            reauthorized.credential_generation,
            bound_kimi.credential_generation + 1
        );
        let (_, recovered) = database
            .upstream_account_with_credential(kimi.id, key)
            .await
            .unwrap();
        assert_eq!(
            recovered.adapter_state().unwrap()["refresh_binding"],
            kimicred.adapter_state().unwrap()["refresh_binding"]
        );

        let valid = body(&original, package_id, &package_digest);
        assert_eq!(
            put(control.clone(), &scoped, original.id, valid.clone())
                .await
                .status(),
            StatusCode::FORBIDDEN,
        );
        assert_eq!(
            put(untrusted, bootstrap, original.id, valid.clone())
                .await
                .status(),
            StatusCode::CONFLICT,
        );
        for (id, invalid) in [
            (original.id, body(&original, package_id, &digest('f'))),
            (
                wrong_audience.id,
                body(&wrong_audience, package_id, &package_digest),
            ),
            (
                no_session.id,
                body(&no_session, package_id, &package_digest),
            ),
        ] {
            assert_eq!(
                put(control.clone(), bootstrap, id, invalid).await.status(),
                StatusCode::CONFLICT,
            );
        }
        for invalid in [
            Value::Null,
            json!({}),
            json!({
                "package_id": package_id, "package_digest": package_digest, "recipe_id": "codex-refresh-v1",
                "expected_credential_generation": 1, "account_id": wrong_audience.id
            }),
        ] {
            let mut rejected = valid.clone();
            rejected["oauth_refresh_binding"] = invalid;
            let response = put(control.clone(), bootstrap, original.id, rejected).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = axum::body::to_bytes(response.into_body(), 32 * 1024)
                .await
                .unwrap();
            let problem: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(problem["error"]["code"], "invalid_request");
        }
        assert!(
            state
                .db
                .begin_upstream_oauth_refresh(busy.id, "already-sent", key)
                .await
                .unwrap()
                .is_none()
        );
        state
            .db
            .mark_upstream_oauth_refresh_request_started(busy.id, "already-sent")
            .await
            .unwrap();
        assert_eq!(
            put(
                control.clone(),
                bootstrap,
                busy.id,
                body(&busy, package_id, &package_digest)
            )
            .await
            .status(),
            StatusCode::CONFLICT,
        );
        for account in [&original, &busy, &wrong_audience, &no_session] {
            let (view, credential) = state
                .db
                .upstream_account_with_credential(account.id, key)
                .await
                .unwrap();
            assert!(
                refresh_recipe::binding(credential.adapter_state())
                    .unwrap()
                    .is_none()
            );
            assert_eq!(view.credential_generation, account.credential_generation);
        }

        assert!(
            state
                .db
                .begin_upstream_oauth_refresh(original.id, "claimed-before-bind", key)
                .await
                .unwrap()
                .is_none()
        );
        let receipt = put(control.clone(), bootstrap, original.id, valid.clone()).await;
        assert_eq!(receipt.status(), StatusCode::OK);
        let receipt = axum::body::to_bytes(receipt.into_body(), 32 * 1024)
            .await
            .unwrap();
        let receipt: Value = serde_json::from_slice(&receipt).unwrap();
        assert_eq!(receipt["account"]["id"], json!(original.id));
        assert!(receipt.get("id").is_none());
        let new_pin = &receipt["oauth_refresh_binding"];
        assert_eq!(new_pin["account_id"], json!(original.id));
        assert_eq!(new_pin["package_digest"], package_digest);
        assert!(!receipt.to_string().contains("fixture-refresh-token"));
        assert!(!receipt.to_string().contains("10.0.0.17"));
        let (bound, actual) = state
            .db
            .upstream_account_with_credential(original.id, key)
            .await
            .unwrap();
        assert_eq!(
            bound.credential_generation,
            original.credential_generation + 1
        );
        assert_eq!(bound.config, original.config);
        assert_eq!(actual.proxy(), existing_credential.proxy());
        let mut expected = serde_json::to_value(&existing_credential).unwrap();
        expected["adapter_state"]["refresh_binding"] = new_pin.clone();
        assert_eq!(serde_json::to_value(actual).unwrap(), expected);
        assert!(matches!(
            state
                .db
                .mark_upstream_oauth_refresh_request_started(original.id, "claimed-before-bind")
                .await,
            Err(AppError::Conflict(_)),
        ));

        assert_eq!(
            put(control.clone(), bootstrap, original.id, valid)
                .await
                .status(),
            StatusCode::CONFLICT,
        );
        let same = body(&bound, package_id, &package_digest);
        assert_eq!(
            put(control.clone(), bootstrap, original.id, same.clone())
                .await
                .status(),
            StatusCode::OK,
        );
        let mut stale = same;
        stale["oauth_refresh_binding"]["expected_credential_generation"] =
            json!(original.credential_generation);
        assert_eq!(
            put(control.clone(), bootstrap, original.id, stale)
                .await
                .status(),
            StatusCode::CONFLICT,
        );
        let (unchanged, _) = state
            .db
            .upstream_account_with_credential(original.id, key)
            .await
            .unwrap();
        assert_eq!(unchanged.updated_at, bound.updated_at);
        assert_eq!(unchanged.credential_generation, bound.credential_generation);
        assert_eq!(
            put(
                control.clone(),
                bootstrap,
                original.id,
                body(&unchanged, next_package, &next_digest)
            )
            .await
            .status(),
            StatusCode::OK,
        );
        let (rebound, _) = state
            .db
            .upstream_account_with_credential(original.id, key)
            .await
            .unwrap();
        assert_eq!(
            rebound.credential_generation,
            bound.credential_generation + 1
        );
        let old_digest = digest('d');
        let mut config = migration.config.clone();
        config["provider_forward"] =
            json!({"package_id": package_id, "package_digest": old_digest});
        let (_, mut old_credential) = state
            .db
            .upstream_account_with_credential(migration.id, key)
            .await
            .unwrap();
        let UpstreamCredential::OAuth {
            adapter_state: Some(adapter_state),
            ..
        } = &mut old_credential
        else {
            panic!("expected OAuth")
        };
        adapter_state["refresh_binding"] = json!({
            "account_id": migration.id, "package_id": package_id, "package_digest": old_digest,
            "recipe_id": "codex-refresh-v1"
        });
        let old = state
            .db
            .update_upstream_account(
                migration.id,
                tenant,
                UpdateUpstreamAccountInput {
                    name: migration.name,
                    config,
                    expected_updated_at: migration.updated_at,
                    expected_credential_generation: Some(migration.credential_generation),
                    credential: Some(old_credential),
                },
                key,
            )
            .await
            .unwrap();
        let mut upgrade = body(&old, package_id, &package_digest);
        upgrade["oauth_refresh_binding"]["migrate_from_digest"] = json!(next_digest);
        assert_eq!(
            put(control.clone(), bootstrap, old.id, upgrade.clone())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        upgrade["oauth_refresh_binding"]["migrate_from_digest"] = json!(old_digest);
        assert!(
            database
                .begin_upstream_oauth_refresh(old.id, "migration-unsent", key)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            put(control.clone(), bootstrap, old.id, upgrade.clone())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        database.expire_refresh_migration_fixture(old.id).await;
        assert_eq!(
            put(control.clone(), bootstrap, old.id, upgrade)
                .await
                .status(),
            StatusCode::OK
        );
        assert!(
            database
                .mark_upstream_oauth_refresh_request_started(old.id, "migration-unsent")
                .await
                .is_err()
        );
        let (new, credential) = state
            .db
            .upstream_account_with_credential(old.id, key)
            .await
            .unwrap();
        assert_eq!(
            new.config["provider_forward"]["package_digest"],
            package_digest
        );
        assert_eq!(
            refresh_recipe::binding(credential.adapter_state())
                .unwrap()
                .unwrap()
                .package_digest,
            package_digest
        );
        assert_eq!(new.credential_generation, old.credential_generation);
        assert_eq!(credential.proxy(), existing_credential.proxy());
        let mut repeat = body(&new, package_id, &package_digest);
        repeat["oauth_refresh_binding"]["migrate_from_digest"] = json!(old_digest);
        assert_eq!(
            put(control.clone(), bootstrap, old.id, repeat)
                .await
                .status(),
            StatusCode::OK
        );
        let (repeated, _) = state
            .db
            .upstream_account_with_credential(old.id, key)
            .await
            .unwrap();
        assert_eq!(repeated.credential_generation, new.credential_generation);
        assert_eq!(repeated.updated_at, new.updated_at);
        let mut reverse = body(&repeated, package_id, &old_digest);
        reverse["oauth_refresh_binding"]["migrate_from_digest"] = json!(package_digest);
        assert_eq!(
            put(control.clone(), bootstrap, old.id, reverse.clone())
                .await
                .status(),
            StatusCode::CONFLICT,
            "the rollback target must be approved before changing account metadata"
        );
        let mut restored = state.clone();
        restored
            .providers
            .restore_refresh_fixture(package_id, "codex-refresh-v1", &old_digest);
        let reverse_control =
            crate::api::router_for_role(restored, crate::config::RuntimeRole::Control);
        assert_eq!(
            put(reverse_control, bootstrap, old.id, reverse)
                .await
                .status(),
            StatusCode::OK
        );
        let (rolled_back, stored) = database
            .upstream_account_with_credential(old.id, key)
            .await
            .unwrap();
        assert_eq!(rolled_back.credential_generation, old.credential_generation);
        assert_eq!(rolled_back.config, old.config);
        assert!(
            database
                .begin_upstream_oauth_refresh(old.id, "migration-sent", key)
                .await
                .unwrap()
                .is_none()
        );
        database
            .mark_upstream_oauth_refresh_request_started(old.id, "migration-sent")
            .await
            .unwrap();
        database.expire_refresh_migration_fixture(old.id).await;
        let mut blocked = body(&rolled_back, package_id, &package_digest);
        blocked["oauth_refresh_binding"]["migrate_from_digest"] = json!(old_digest);
        assert_eq!(
            put(control.clone(), bootstrap, old.id, blocked)
                .await
                .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(stored.proxy(), existing_credential.proxy());
        assert_eq!(
            refresh_recipe::binding(stored.adapter_state())
                .unwrap()
                .unwrap()
                .package_digest,
            old_digest
        );
        let rename = json!({
            "tenant_external_id": tenant, "name": "renamed",
            "expected_updated_at": rebound.updated_at
        });
        assert_eq!(
            put(control, &scoped, original.id, rename).await.status(),
            StatusCode::OK
        );
        let (renamed, credential) = state
            .db
            .upstream_account_with_credential(original.id, key)
            .await
            .unwrap();
        assert_eq!(renamed.credential_generation, rebound.credential_generation);
        let pin = refresh_recipe::binding(credential.adapter_state())
            .unwrap()
            .unwrap();
        assert_eq!(pin.package_id, next_package);
        assert_eq!(pin.package_digest, next_digest);
    }

    #[test]
    fn upstream_edit_distinguishes_omitted_config_from_explicit_null() {
        let rename = json!({
            "tenant_external_id": "rename-tenant",
            "name": "Kimi OAuth 0142",
            "expected_updated_at": 42
        });
        let request: UpdateUpstreamRequest = serde_json::from_value(rename.clone()).unwrap();
        assert!(request.config.is_none());

        for config in [
            Value::Null,
            json!({}),
            json!({"base_url": "https://example.test"}),
        ] {
            let mut edit = rename.clone();
            edit["config"] = config.clone();
            let request: UpdateUpstreamRequest = serde_json::from_value(edit).unwrap();
            assert_eq!(request.config, Some(config));
        }
        for field in ["credential", "status", "driver", "proxy_url", "unexpected"] {
            let mut edit = rename.clone();
            edit[field] = Value::Null;
            assert!(serde_json::from_value::<UpdateUpstreamRequest>(edit).is_err());
        }
        for field in ["tenant_external_id", "name", "expected_updated_at"] {
            let mut edit = rename.clone();
            edit.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<UpdateUpstreamRequest>(edit).is_err());
        }
    }

    #[test]
    fn upstream_notes_request_distinguishes_missing_notes_from_explicit_null() {
        let base = json!({
            "tenant_external_id": "notes-tenant",
            "expected_updated_at": 42
        });
        let request: UpdateUpstreamNotesRequest = serde_json::from_value(base.clone()).unwrap();
        assert!(request.notes.is_none());

        let mut clear = base.clone();
        clear["notes"] = Value::Null;
        let request: UpdateUpstreamNotesRequest = serde_json::from_value(clear).unwrap();
        assert_eq!(request.notes, Some(Value::Null));

        let mut save = base.clone();
        save["notes"] = json!("**markdown**");
        let request: UpdateUpstreamNotesRequest = serde_json::from_value(save).unwrap();
        assert_eq!(request.notes, Some(json!("**markdown**")));

        for invalid in [json!(7), json!(true), json!({}), json!([])] {
            let mut edit = base.clone();
            edit["notes"] = invalid.clone();
            let request: UpdateUpstreamNotesRequest = serde_json::from_value(edit).unwrap();
            assert_eq!(request.notes, Some(invalid));
        }
        let mut unknown = base.clone();
        unknown["unexpected"] = Value::Null;
        assert!(serde_json::from_value::<UpdateUpstreamNotesRequest>(unknown).is_err());
        for field in ["tenant_external_id", "expected_updated_at"] {
            let mut edit = base.clone();
            edit.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<UpdateUpstreamNotesRequest>(edit).is_err());
        }
    }

    #[test]
    fn codex_transport_policy_does_not_change_model_sync_inputs() {
        let base = json!({
            "base_url": "https://chatgpt.com/backend-api/codex",
            "network_scope": "public",
            "reservation_token_bounds": {"gpt-codex": 100}
        });
        let mut policy = base.clone();
        policy.as_object_mut().unwrap().insert(
            "transport_policy".to_owned(),
            json!({"connect_attempts": 2}),
        );
        assert_eq!(
            model_sync_config(&base, crate::oauth::codex_device::PROVIDER_DRIVER),
            model_sync_config(&policy, crate::oauth::codex_device::PROVIDER_DRIVER)
        );
        policy["reservation_token_bounds"]["gpt-codex"] = json!(200);
        assert_ne!(
            model_sync_config(&base, crate::oauth::codex_device::PROVIDER_DRIVER),
            model_sync_config(&policy, crate::oauth::codex_device::PROVIDER_DRIVER)
        );
    }

    #[test]
    fn proxied_rotation_retains_api_key_or_oauth_kind() {
        let api_key = UpstreamCredential::ProxiedApiKey {
            value: "api-secret".into(),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            proxy_url: "socks5://100.64.0.16:1080".into(),
            proxy_network_scope: crate::network::OutboundScope::Private,
        };
        let oauth = UpstreamCredential::OAuth {
            access_token: "oauth-secret".into(),
            refresh_token: Some("refresh-secret".into()),
            expires_at: None,
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: Some("socks5://100.64.0.16:1080".into()),
            proxy_network_scope: Some(crate::network::OutboundScope::Private),
        };
        let plain_api_key = UpstreamCredential::ApiKey {
            value: "replacement".into(),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
        };
        let plain_oauth = UpstreamCredential::OAuth {
            access_token: "replacement".into(),
            refresh_token: Some("replacement-refresh".into()),
            expires_at: None,
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: None,
            proxy_network_scope: None,
        };

        assert!(require_proxied_rotation_kind(&api_key, &plain_api_key).is_ok());
        assert!(require_proxied_rotation_kind(&oauth, &plain_oauth).is_ok());
        assert!(require_proxied_rotation_kind(&api_key, &plain_oauth).is_err());
        assert!(require_proxied_rotation_kind(&oauth, &plain_api_key).is_err());
    }

    #[test]
    fn plugin_credential_filter_omits_core_transport_metadata() {
        let credential = UpstreamCredential::OAuth {
            access_token: "oauth-access".into(),
            refresh_token: Some("oauth-refresh".into()),
            expires_at: Some(4_102_444_800_000),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: None,
            proxy_url: Some("socks5h://100.64.0.16:1080".into()),
            proxy_network_scope: Some(crate::network::OutboundScope::Private),
        };
        let projected = external_provider_credential_fields(
            serde_json::to_value(credential).expect("canonical OAuth credential"),
        );
        assert_eq!(
            projected,
            json!({
                "type": "oauth",
                "access_token": "oauth-access",
                "refresh_token": "oauth-refresh",
                "expires_at": 4_102_444_800_000_i64,
                "adapter_state": null
            })
        );
    }

    #[test]
    fn siliconflow_video_profile_requires_fixed_base_path_and_result_allowlist() {
        validate_provider_config(
            "http-json",
            &json!({
                "base_url": "https://api.siliconflow.cn/v1",
                "video_api": "siliconflow-v1",
                "video_models": ["Wan-AI/Wan2.2-T2V-A14B"],
                "result_origins": ["https://s3.siliconflow.cn"]
            }),
        )
        .unwrap();
        for invalid in [
            json!({
                "base_url": "https://api.siliconflow.cn",
                "video_api": "siliconflow-v1",
                "video_models": ["Wan-AI/Wan2.2-T2V-A14B"],
                "result_origins": ["https://s3.siliconflow.cn"]
            }),
            json!({
                "base_url": "https://api.siliconflow.cn/v1/arbitrary",
                "video_api": "siliconflow-v1",
                "video_models": ["Wan-AI/Wan2.2-T2V-A14B"],
                "result_origins": ["https://s3.siliconflow.cn"]
            }),
            json!({
                "base_url": "https://api.siliconflow.cn/v1",
                "video_api": "siliconflow-v1",
                "video_models": ["Wan-AI/Wan2.2-T2V-A14B"],
                "result_origins": []
            }),
            json!({
                "base_url": "https://api.siliconflow.cn/v1",
                "video_api": "siliconflow-v1",
                "video_models": [],
                "result_origins": ["https://s3.siliconflow.cn"]
            }),
            json!({
                "base_url": "https://api.siliconflow.cn/v1",
                "video_api": "siliconflow-v1",
                "result_origins": ["https://s3.siliconflow.cn"]
            }),
        ] {
            assert!(
                validate_provider_config("http-json", &invalid).is_err(),
                "{invalid}"
            );
        }
    }
}
