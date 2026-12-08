use super::super::*;
use crate::provider::canonicalize_provider_driver;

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
    if !state.providers.is_public(&driver) {
        return Err(AppError::BadRequest("unknown provider driver".into()));
    }
    validate_provider_config_schema(&state, &driver, &body.config)?;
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
    let value = external_provider_credential_projection(value);
    validate_provider_credential_schema(state, driver, &value)
}

fn external_provider_credential_projection(mut value: Value) -> Value {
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
    let mut values = state
        .db
        .list_upstream_accounts_page_with_transport(
            tenant.as_deref(),
            query.before_created_at,
            query.before_id,
            query.limit,
            state.config.key_pepper.as_bytes(),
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
    if driver == crate::oauth::managed::kimi::PROVIDER_DRIVER
        && let Some(config) = config.as_object_mut()
    {
        // Authorize against the same revision the database will compare and
        // swap, including when the caller omits the host-managed binding.
        if current.updated_at != body.expected_updated_at {
            return Err(AppError::Conflict(
                "reload the upstream provider before saving it again".into(),
            ));
        }
        let key = crate::plugin::provider_forward::CONFIG_KEY;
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
    if driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
        state.providers.bound_forward_plan(&driver, &config)?;
    }
    validate_upstream_destination(&driver, &config, &service, &state).await?;
    let model_sync_irrelevant_field = match driver.as_str() {
        crate::oauth::codex_device::PROVIDER_DRIVER => Some("transport_policy"),
        crate::oauth::managed::kimi::PROVIDER_DRIVER => {
            Some(crate::plugin::provider_forward::CONFIG_KEY)
        }
        _ => None,
    };
    let should_sync_models = model_sync_irrelevant_field.is_none_or(|field| {
        config_without_field(&current.config, field) != config_without_field(&config, field)
    });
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

fn config_without_field(config: &Value, field: &str) -> Value {
    let mut config = config.clone();
    if let Some(config) = config.as_object_mut() {
        config.remove(field);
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
    let driver = state.db.upstream_driver(account_id).await?;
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
    let (account_before_rotation, current_credential, _, _) = state
        .db
        .upstream_account_with_current_credential(account_id, state.config.key_pepper.as_bytes())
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
    let response_credential = credential.clone();
    let (mut account, changed) = state
        .db
        .rotate_upstream_credential_with_outcome(
            account_id,
            credential,
            idempotency_key,
            Some(account_before_rotation.credential_generation),
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    account.attach_proxy_metadata(&response_credential, state.config.key_pepper.as_bytes())?;
    super::restrict_transport_proxy_capability(&service, &mut account);
    if changed {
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
        Some("cursor") | Some(crate::oauth::copilot::OAUTH_DRIVER)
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
            config_without_field(&base, "transport_policy"),
            config_without_field(&policy, "transport_policy")
        );
        policy["reservation_token_bounds"]["gpt-codex"] = json!(200);
        assert_ne!(
            config_without_field(&base, "transport_policy"),
            config_without_field(&policy, "transport_policy")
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
    fn plugin_credential_projection_omits_core_transport_metadata() {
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
        let projected = external_provider_credential_projection(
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
