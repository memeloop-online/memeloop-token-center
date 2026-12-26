use super::super::*;
use super::accounts::{
    default_provider_driver, validate_provider_config_schema, validate_provider_schema,
    validate_upstream_destination_with_proxy,
};

pub(super) async fn fixed_oauth_start_config(
    state: &AppState,
    account_id: Option<Uuid>,
    tenant_external_id: &str,
    account_name: &str,
    provider_driver: &str,
    oauth_driver: &str,
    new_config: impl FnOnce() -> Value,
) -> Result<(Value, Option<OAuthReauthorizationTarget>), AppError> {
    if let Some(account_id) = account_id {
        let snapshot = state
            .db
            .oauth_reauthorization_snapshot(
                account_id,
                tenant_external_id,
                account_name,
                provider_driver,
                oauth_driver,
                None,
            )
            .await?;
        validate_provider_config_schema(state, provider_driver, &snapshot.config)?;
        Ok((snapshot.config, Some(snapshot.target?)))
    } else {
        let config = new_config();
        validate_provider_config_schema(state, provider_driver, &config)?;
        Ok((config, None))
    }
}

/// Operator account responses omit schema-owned secrets. Reauthorization is
/// not a configuration edit, so accept only those exact public fields and
/// restore the current complete configuration before schema, destination and
/// compare-and-swap validation. A submitted secret or non-secret change never
/// reaches the OAuth session.
async fn reauthorization_target_from_public_config(
    state: &AppState,
    account_id: Option<Uuid>,
    tenant_external_id: &str,
    account_name: &str,
    provider_driver: &str,
    provider_config: &mut Value,
    oauth_driver: &str,
) -> Result<Option<OAuthReauthorizationTarget>, AppError> {
    let Some(account_id) = account_id else {
        if (state.providers.has_connect_reader(provider_driver)
            || provider_driver == crate::oauth::LEGACY_READ_DRIVER)
            && provider_config
                .get(crate::plugin::upstream_read::CONFIG_KEY)
                .is_some()
        {
            return Err(AppError::BadRequest(
                "bind a model catalog after connecting the account".into(),
            ));
        }
        return Ok(None);
    };
    let snapshot = state
        .db
        .oauth_reauthorization_snapshot(
            account_id,
            tenant_external_id,
            account_name,
            provider_driver,
            oauth_driver,
            Some(state.config.key_pepper.as_bytes()),
        )
        .await?;
    let complete_config = snapshot
        .credential
        .ok_or(AppError::NotFound)?
        .hydrate_provider_adapter_config(snapshot.config)?;
    // Compare against the same public fields that the operator received.
    validate_provider_config_schema(state, &snapshot.driver, &complete_config)?;
    let mut public_config = complete_config.clone();
    super::config_secrets::redact_provider_config(state, &snapshot.driver, &mut public_config)?;
    if public_config != *provider_config {
        return Err(AppError::Conflict(
            "reauthorization must use the existing upstream name, driver, configuration, and OAuth lifecycle".into(),
        ));
    }
    *provider_config = complete_config;
    Ok(Some(snapshot.target?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct StartCodexOAuthRequest {
    #[serde(default = "default_tenant")]
    tenant_external_id: String,
    account_name: String,
    #[serde(default)]
    upstream_account_id: Option<Uuid>,
    #[serde(default)]
    proxy_url: Option<String>,
}

pub(in crate::api) async fn start_codex_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<StartCodexOAuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    if body.upstream_account_id.is_some() && body.proxy_url.is_some() {
        require_global_service(&service)?;
    }
    let (provider_config, session_proxy_url, reauthorize) = if let Some(account_id) =
        body.upstream_account_id
    {
        let (account, credential, _, oauth_driver) = state
            .db
            .upstream_account_with_current_credential(
                account_id,
                state.config.key_pepper.as_bytes(),
            )
            .await?;
        if account.tenant_external_id.as_deref() != Some(body.tenant_external_id.as_str()) {
            return Err(AppError::Forbidden);
        }
        if !account.can_reauthorize
            || account.driver != CODEX_PROVIDER_DRIVER
            || account.name != body.account_name.trim()
            || oauth_driver.as_deref() != Some(CODEX_OAUTH_DRIVER)
        {
            return Err(AppError::Conflict(
                "reauthorization must use the existing OpenAI Codex upstream and OAuth lifecycle"
                    .into(),
            ));
        }
        if let Some(pin) = crate::oauth::refresh_recipe::binding(credential.adapter_state())? {
            let (recipe, package, digest) = state.providers.device_recipe(CODEX_PROVIDER_DRIVER)?;
            if pin.account_id != account_id
                || pin.package_id != package
                || pin.package_digest != digest
                || pin.recipe_id != recipe.id
            {
                return Err(AppError::Conflict(
                    "OAuth device login must use the account's approved refresh package".into(),
                ));
            }
        }
        let proxy_url = body
            .proxy_url
            .clone()
            .or_else(|| credential.proxy().map(|(url, _)| url.to_owned()));
        let target = OAuthReauthorizationTarget {
            account_id,
            expected_updated_at: account.updated_at,
            expected_credential_generation: account.credential_generation,
        };
        (account.config, proxy_url, Some(target))
    } else {
        require_global_service(&service)?;
        (
            json!({
                "base_url": crate::oauth::codex_device::BASE_URL,
                "network_scope": "public",
                "reservation_token_bounds": {},
            }),
            body.proxy_url.clone(),
            None,
        )
    };
    validate_provider_config_schema(&state, CODEX_PROVIDER_DRIVER, &provider_config)?;
    if let Some(proxy_url) = session_proxy_url.as_deref() {
        crate::provider::validate_codex_proxy_url(proxy_url)?;
    }
    validate_upstream_destination_with_proxy(
        CODEX_PROVIDER_DRIVER,
        &provider_config,
        session_proxy_url
            .as_deref()
            .map(|url| (url, OutboundScope::Private)),
        &service,
        &state,
    )
    .await?;
    Ok(Json(
        start_codex_device_login(
            &state.db,
            &state.http,
            StartCodexDeviceLogin {
                tenant_external_id: body.tenant_external_id,
                account_name: body.account_name,
                operator_service_id: service.service_id,
                provider_config,
                proxy_url: session_proxy_url,
                reauthorize,
            },
            &state.providers,
            unix_millis(),
            state.config.codex_test_loopback,
        )
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct PollCodexOAuthRequest {
    session_token: Option<String>,
    session_id: Option<Uuid>,
}

pub(in crate::api) async fn poll_codex_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PollCodexOAuthRequest>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let state = state.pin_application_plugins().await?;
    let session_token = match (body.session_token, body.session_id) {
        (Some(token), None) => token,
        (None, Some(session_id)) => {
            let (reference, _) = state.db.codex_login_session_reference(session_id).await?;
            require_service_tenant(&service, &reference.tenant_external_id)?;
            if reference.operator_service_id != service.service_id {
                return Err(AppError::Forbidden);
            }
            let progress = match state
                .db
                .codex_login_progress(&reference, unix_millis())
                .await?
            {
                crate::db::OAuthLoginClaim::Pending {
                    retry_after_seconds,
                } => CodexDevicePollResult::Pending {
                    retry_after_seconds,
                },
                crate::db::OAuthLoginClaim::Consumed { account_id } => {
                    CodexDevicePollResult::Consumed {
                        account_id,
                        tenant_external_id: reference.tenant_external_id,
                    }
                }
                _ => return Err(AppError::internal("oauth_poll_codex_oauth_1")),
            };
            return codex_oauth_response(state, service, progress).await;
        }
        _ => {
            return Err(AppError::BadRequest(
                "provide exactly one session token or session ID".into(),
            ));
        }
    };
    poll_codex_oauth_impl(state, service, &session_token).await
}

pub(crate) async fn poll_codex_oauth_for_worker(
    state: &AppState,
    session_id: Uuid,
) -> Result<(), AppError> {
    let state = state.clone().pin_application_plugins().await?;
    let (reference, _) = state.db.codex_login_session_reference(session_id).await?;
    let service = state.db.oauth_login_worker_authority(&reference).await?;
    let token = crate::oauth::codex_device::recover_codex_device_session_token(
        &state.db,
        session_id,
        state.config.key_pepper.as_bytes(),
        CodexDevicePollScope {
            required_tenant: service.tenant_external_id.as_deref(),
            operator_service_id: service.service_id,
        },
    )
    .await?;
    poll_codex_oauth_impl(state, service, &token).await?;
    Ok(())
}

async fn poll_codex_oauth_impl(
    state: AppState,
    service: AuthenticatedService,
    session_token: &str,
) -> Result<Response, AppError> {
    let result = poll_codex_device_login(
        &state.db,
        &state.http,
        session_token,
        &state.providers,
        unix_millis(),
        CodexDevicePollScope {
            required_tenant: service.tenant_external_id.as_deref(),
            operator_service_id: service.service_id,
        },
        state.config.codex_test_loopback,
    )
    .await?;
    codex_oauth_response(state, service, result).await
}

async fn codex_oauth_response(
    state: AppState,
    service: AuthenticatedService,
    result: CodexDevicePollResult,
) -> Result<Response, AppError> {
    match result {
        CodexDevicePollResult::Pending {
            retry_after_seconds,
        } => Ok((
            StatusCode::ACCEPTED,
            Json(json!({
                "status": "pending",
                "retry_after_seconds": retry_after_seconds,
            })),
        )
            .into_response()),
        CodexDevicePollResult::Consumed {
            account_id,
            tenant_external_id,
        } => {
            require_service_tenant(&service, &tenant_external_id)?;
            let (mut account, credential, credential_active, _) = state
                .db
                .upstream_account_with_current_credential(
                    account_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await?;
            if credential_active {
                account.attach_proxy_metadata(&credential, state.config.key_pepper.as_bytes())?;
            }
            super::restrict_transport_proxy_capability(&service, &mut account);
            Ok((
                StatusCode::OK,
                Json(super::config_secrets::public_account(&state, account)?),
            )
                .into_response())
        }
        CodexDevicePollResult::Ready { lease_owner, login } => {
            let ready = *login;
            let session_id = ready.session_id;
            let result = async {
                require_service_tenant(&service, &ready.tenant_external_id)?;
                let (recipe, _, _) = state.providers.device_recipe(CODEX_PROVIDER_DRIVER)?;
                validate_provider_schema(
                    &state,
                    CODEX_PROVIDER_DRIVER,
                    &ready.provider_config,
                    &ready.credential,
                )?;
                validate_upstream_destination_with_proxy(
                    CODEX_PROVIDER_DRIVER,
                    &ready.provider_config,
                    ready.credential.proxy(),
                    &service,
                    &state,
                )
                .await?;
                let reauthorizing = ready.reauthorize.is_some();
                let mut account = match ready.reauthorize {
                    Some(target) => {
                        let current_credential = state
                            .db
                            .upstream_oauth_identity_credential(
                                target.account_id,
                                state.config.key_pepper.as_bytes(),
                            )
                            .await?;
                        if crate::oauth::managed::codex::account_header_value(&current_credential)?
                            != crate::oauth::managed::codex::account_header_value(
                                &ready.credential,
                            )?
                        {
                            return Err(AppError::Conflict(
                                "reauthorization must use the same OpenAI account".into(),
                            ));
                        }
                        state
                            .db
                            .reauthorize_upstream_account(
                                target.account_id,
                                ReauthorizeUpstreamAccountInput {
                                    tenant_external_id: ready.tenant_external_id,
                                    expected_updated_at: target.expected_updated_at,
                                    expected_credential_generation: target
                                        .expected_credential_generation,
                                    driver: CODEX_PROVIDER_DRIVER.to_owned(),
                                    oauth_session_id: ready.session_id,
                                    oauth_driver: CODEX_OAUTH_DRIVER.to_owned(),
                                    oauth_refresh_url: Some(recipe.token_endpoint.clone()),
                                    provider_config: None,
                                    credential: ready.credential,
                                },
                                state.config.key_pepper.as_bytes(),
                            )
                            .await?
                    }
                    None => {
                        state
                            .db
                            .create_device_account(
                                CreateUpstreamAccountInput {
                                    tenant_external_id: ready.tenant_external_id,
                                    name: ready.account_name,
                                    driver: CODEX_PROVIDER_DRIVER.to_owned(),
                                    config: ready.provider_config,
                                    credential: ready.credential,
                                    oauth_session_id: Some(ready.session_id),
                                    oauth_driver: Some(CODEX_OAUTH_DRIVER.to_owned()),
                                    oauth_refresh_url: Some(recipe.token_endpoint.clone()),
                                },
                                &state.providers,
                                state.config.key_pepper.as_bytes(),
                            )
                            .await?
                    }
                };
                state
                    .db
                    .finish_oauth_login_session(
                        ready.session_id,
                        lease_owner,
                        account.id,
                        unix_millis(),
                    )
                    .await?;
                super::restrict_transport_proxy_capability(&service, &mut account);
                if account.status == "active" {
                    super::trigger_upstream_model_sync(state.clone(), account.id);
                }
                Ok((
                    if reauthorizing {
                        StatusCode::OK
                    } else {
                        StatusCode::CREATED
                    },
                    Json(super::config_secrets::public_account(&state, account)?),
                )
                    .into_response())
            }
            .await;
            if matches!(
                &result,
                Err(AppError::Forbidden
                    | AppError::NotFound
                    | AppError::Conflict(_)
                    | AppError::BadRequest(_))
            ) {
                state
                    .db
                    .fail_codex_login_finalization(session_id, lease_owner, unix_millis())
                    .await?;
            }
            result
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct StartCursorOAuthRequest {
    #[serde(default = "default_tenant")]
    tenant_external_id: String,
    account_name: String,
    #[serde(default = "default_provider_driver")]
    provider_driver: String,
    provider_config: Value,
    #[serde(default)]
    endpoints: Option<CursorOAuthEndpoints>,
    #[serde(default)]
    upstream_account_id: Option<Uuid>,
    #[serde(default)]
    proxy_url: Option<String>,
}

pub(in crate::api) async fn start_cursor_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<StartCursorOAuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    body.provider_driver =
        crate::provider::canonicalize_provider_driver(&body.provider_driver).to_owned();
    if body.upstream_account_id.is_some() && body.proxy_url.is_some() {
        return Err(AppError::BadRequest(
            "reauthorization cannot change the transport proxy; use the transport-proxy endpoint"
                .into(),
        ));
    }
    if let Some(proxy_url) = body.proxy_url.as_deref() {
        require_global_service(&service)?;
        crate::provider::validate_oauth_remote_dns_proxy_url(
            proxy_url,
            state.config.allow_oauth_loopback,
        )?;
    }
    if !state.providers.is_public(&body.provider_driver) {
        return Err(AppError::BadRequest(format!(
            "unknown provider driver: {}",
            body.provider_driver
        )));
    }
    let reauthorize = reauthorization_target_from_public_config(
        &state,
        body.upstream_account_id,
        &body.tenant_external_id,
        &body.account_name,
        &body.provider_driver,
        &mut body.provider_config,
        "cursor",
    )
    .await?;
    let session_proxy_url = if let Some(target) = reauthorize.as_ref() {
        state
            .db
            .upstream_oauth_reauthorization_proxy_snapshot(
                target.account_id,
                &body.tenant_external_id,
                target.expected_updated_at,
                target.expected_credential_generation,
                "cursor",
                state.config.key_pepper.as_bytes(),
            )
            .await?
    } else {
        body.proxy_url
    };
    if let Some(proxy_url) = session_proxy_url.as_deref() {
        crate::provider::validate_oauth_remote_dns_proxy_url(
            proxy_url,
            state.config.allow_oauth_loopback,
        )?;
    }
    validate_provider_config_schema(&state, &body.provider_driver, &body.provider_config)?;
    validate_upstream_destination_with_proxy(
        &body.provider_driver,
        &body.provider_config,
        session_proxy_url
            .as_deref()
            .map(|url| (url, OutboundScope::Private)),
        &service,
        &state,
    )
    .await?;
    let mut configured = CursorOAuthEndpoints::default();
    if state.providers.has_connect_reader(&body.provider_driver) {
        let adapter = state
            .providers
            .get(&body.provider_driver)
            .and_then(|provider| provider.oauth_adapter.as_ref())
            .ok_or(AppError::Forbidden)?;
        configured.login_url = adapter.login_url.clone();
        configured.poll_url = adapter.poll_url.clone();
        configured.refresh_url = adapter.refresh_url.clone();
    }
    let endpoints = body.endpoints.unwrap_or_else(|| configured.clone());
    if !state.config.allow_oauth_loopback && endpoints != configured {
        return Err(AppError::BadRequest(
            "custom Cursor OAuth endpoints are disabled".into(),
        ));
    }
    Ok(Json(
        start_cursor_login(
            &state.db,
            StartCursorLogin {
                application_plugin_revision: state.application_plugin_revision(),
                tenant_external_id: body.tenant_external_id,
                account_name: body.account_name,
                provider_driver: body.provider_driver,
                provider_config: body.provider_config,
                endpoints,
                oauth_driver: "cursor".to_owned(),
                proxy_url: session_proxy_url,
                reauthorize,
            },
            service.service_id,
            state.config.key_pepper.as_bytes(),
            unix_millis(),
        )
        .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct StartProviderAdapterOAuthRequest {
    #[serde(default = "default_tenant")]
    tenant_external_id: String,
    account_name: String,
    provider_driver: String,
    provider_config: Value,
    #[serde(default)]
    upstream_account_id: Option<Uuid>,
    #[serde(default)]
    proxy_url: Option<String>,
}

pub(in crate::api) async fn start_provider_adapter_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<StartProviderAdapterOAuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    body.provider_driver =
        crate::provider::canonicalize_provider_driver(&body.provider_driver).to_owned();
    if body.upstream_account_id.is_some() && body.proxy_url.is_some() {
        return Err(AppError::BadRequest(
            "reauthorization cannot change the transport proxy; use the transport-proxy endpoint"
                .into(),
        ));
    }
    if let Some(proxy_url) = body.proxy_url.as_deref() {
        require_global_service(&service)?;
        crate::provider::validate_oauth_remote_dns_proxy_url(
            proxy_url,
            state.config.allow_oauth_loopback,
        )?;
    }
    let provider = state.providers.get(&body.provider_driver).ok_or_else(|| {
        AppError::BadRequest(format!("unknown provider driver: {}", body.provider_driver))
    })?;
    let adapter = provider.oauth_adapter.as_ref().ok_or_else(|| {
        AppError::BadRequest(format!(
            "provider {} does not contribute an OAuth adapter",
            body.provider_driver
        ))
    })?;
    if adapter.api_version != "oauth-adapter-v1"
        || adapter.flow_kind != crate::provider::OAuthFlowKind::CursorPkce
    {
        return Err(AppError::BadRequest(format!(
            "provider {} uses an unsupported OAuth adapter contract",
            body.provider_driver
        )));
    }
    // The contributed provider is presented through the adapter endpoint,
    // but existing polling accounts retain their durable identity lifecycle.
    let lifecycle = if state.providers.has_connect_reader(&body.provider_driver) {
        crate::oauth::LEGACY_READ_DRIVER
    } else {
        "provider_adapter"
    };
    let reauthorize = reauthorization_target_from_public_config(
        &state,
        body.upstream_account_id,
        &body.tenant_external_id,
        &body.account_name,
        &body.provider_driver,
        &mut body.provider_config,
        lifecycle,
    )
    .await?;
    let (_, secret_patch) =
        super::config_secrets::split_for_storage(&provider.config_schema, &body.provider_config)?;
    crate::provider::validate_provider_adapter_secret_patch(&secret_patch)?;
    let session_proxy_url = if let Some(target) = reauthorize.as_ref() {
        state
            .db
            .upstream_oauth_reauthorization_proxy_snapshot(
                target.account_id,
                &body.tenant_external_id,
                target.expected_updated_at,
                target.expected_credential_generation,
                lifecycle,
                state.config.key_pepper.as_bytes(),
            )
            .await?
    } else {
        body.proxy_url
    };
    validate_provider_config_schema(&state, &body.provider_driver, &body.provider_config)?;
    validate_upstream_destination_with_proxy(
        &body.provider_driver,
        &body.provider_config,
        session_proxy_url
            .as_deref()
            .map(|url| (url, OutboundScope::Private)),
        &service,
        &state,
    )
    .await?;
    Ok(Json(
        start_cursor_login(
            &state.db,
            StartCursorLogin {
                application_plugin_revision: state.application_plugin_revision(),
                tenant_external_id: body.tenant_external_id,
                account_name: body.account_name,
                provider_driver: body.provider_driver,
                provider_config: body.provider_config,
                endpoints: CursorOAuthEndpoints {
                    login_url: adapter.login_url.clone(),
                    poll_url: adapter.poll_url.clone(),
                    refresh_url: adapter.refresh_url.clone(),
                },
                oauth_driver: lifecycle.to_owned(),
                proxy_url: session_proxy_url,
                reauthorize,
            },
            service.service_id,
            state.config.key_pepper.as_bytes(),
            unix_millis(),
        )
        .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct PollCursorOAuthRequest {
    session_token: String,
}

pub(in crate::api) async fn poll_cursor_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PollCursorOAuthRequest>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let revision = crate::oauth::cursor_login_application_revision(
        &body.session_token,
        state.config.key_pepper.as_bytes(),
        unix_millis(),
        crate::oauth::CursorPollAuthority {
            required_tenant: service.tenant_external_id.as_deref(),
            operator_service_id: service.service_id,
            allow_test_loopback: state.config.allow_oauth_loopback,
        },
    )?;
    let state = state.pin_oauth_application_revision(revision).await?;
    match poll_cursor_login(
        &state.db,
        &state.providers,
        &state.http,
        &body.session_token,
        state.config.key_pepper.as_bytes(),
        unix_millis(),
        crate::oauth::CursorPollAuthority {
            required_tenant: service.tenant_external_id.as_deref(),
            operator_service_id: service.service_id,
            allow_test_loopback: state.config.allow_oauth_loopback,
        },
    )
    .await?
    {
        CursorPollResult::Pending {
            retry_after_seconds,
        } => Ok((
            StatusCode::ACCEPTED,
            Json(json!({
                "status": "pending",
                "retry_after_seconds": retry_after_seconds
            })),
        )
            .into_response()),
        CursorPollResult::Consumed {
            account_id,
            tenant_external_id,
        } => {
            require_service_tenant(&service, &tenant_external_id)?;
            let account = state
                .db
                .upstream_account_for_reauthorization(account_id, &tenant_external_id)
                .await?;
            Ok((
                StatusCode::OK,
                Json(super::config_secrets::public_account(&state, account)?),
            )
                .into_response())
        }
        CursorPollResult::Ready { lease_owner, login } => {
            let mut ready = *login;
            require_service_tenant(&service, &ready.tenant_external_id)?;
            validate_provider_schema(
                &state,
                &ready.provider_driver,
                &ready.provider_config,
                &ready.credential,
            )?;
            validate_upstream_destination_with_proxy(
                &ready.provider_driver,
                &ready.provider_config,
                ready.credential.proxy(),
                &service,
                &state,
            )
            .await?;
            if ready.oauth_driver == "provider_adapter" {
                let provider = state.providers.get(&ready.provider_driver).ok_or_else(|| {
                    AppError::BadRequest(format!(
                        "unknown provider driver: {}",
                        ready.provider_driver
                    ))
                })?;
                let (public_config, secret_patch) = super::config_secrets::split_for_storage(
                    &provider.config_schema,
                    &ready.provider_config,
                )?;
                ready.credential = ready
                    .credential
                    .with_provider_adapter_secret_patch(&secret_patch)?;
                ready.provider_config = public_config;
            }
            let reauthorizing = ready.reauthorize.is_some();
            let account = match ready.reauthorize {
                Some(target) => {
                    if ready.oauth_driver == "cursor" {
                        let current = state
                            .db
                            .upstream_oauth_identity_credential(
                                target.account_id,
                                state.config.key_pepper.as_bytes(),
                            )
                            .await?;
                        if crate::oauth::cursor_account_id(&current)?
                            != crate::oauth::cursor_account_id(&ready.credential)?
                        {
                            return Err(AppError::Conflict(
                                "reauthorization must use the same Cursor account".into(),
                            ));
                        }
                    }
                    state
                        .db
                        .reauthorize_upstream_account(
                            target.account_id,
                            ReauthorizeUpstreamAccountInput {
                                tenant_external_id: ready.tenant_external_id,
                                expected_updated_at: target.expected_updated_at,
                                expected_credential_generation: target
                                    .expected_credential_generation,
                                driver: ready.provider_driver,
                                oauth_session_id: ready.session_id,
                                oauth_driver: ready.oauth_driver,
                                oauth_refresh_url: Some(ready.refresh_url),
                                provider_config: Some(ready.provider_config),
                                credential: ready.credential,
                            },
                            state.config.key_pepper.as_bytes(),
                        )
                        .await?
                }
                None => {
                    state
                        .db
                        .create_upstream_account(
                            CreateUpstreamAccountInput {
                                tenant_external_id: ready.tenant_external_id,
                                name: ready.account_name,
                                driver: ready.provider_driver,
                                config: ready.provider_config,
                                credential: ready.credential,
                                oauth_session_id: Some(ready.session_id),
                                oauth_driver: Some(ready.oauth_driver),
                                oauth_refresh_url: Some(ready.refresh_url),
                            },
                            state.config.key_pepper.as_bytes(),
                        )
                        .await?
                }
            };
            let status = if reauthorizing {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            state
                .db
                .finish_oauth_login_session(
                    ready.session_id,
                    lease_owner,
                    account.id,
                    unix_millis(),
                )
                .await?;
            super::trigger_upstream_model_sync(state.clone(), account.id);
            Ok((
                status,
                Json(super::config_secrets::public_account(&state, account)?),
            )
                .into_response())
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct RefreshUpstreamOAuthQuery {
    expected_credential_generation: Option<i64>,
}

pub(in crate::api) async fn refresh_upstream_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<RefreshUpstreamOAuthQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    if query
        .expected_credential_generation
        .is_some_and(|generation| generation < 1)
    {
        return Err(AppError::BadRequest(
            "expected_credential_generation must be a positive i64".into(),
        ));
    }
    let state = state.pin_application_plugins().await?;
    let idempotency_key = headers
        .get("idempotency-key")
        .ok_or_else(|| AppError::BadRequest("Idempotency-Key is required".into()))?
        .to_str()
        .map_err(|_| AppError::BadRequest("Idempotency-Key must be valid ASCII".into()))?;
    if let Some(tenant) = service.tenant_external_id.as_deref() {
        state.db.require_upstream_tenant(account_id, tenant).await?;
    }
    let mut account = refresh_managed_upstream_oauth_impl(
        &state,
        account_id,
        idempotency_key,
        query.expected_credential_generation,
        None,
        (!headers.contains_key(header::AUTHORIZATION)).then_some(&headers),
    )
    .await?;
    super::restrict_transport_proxy_capability(&service, &mut account);
    Ok(Json(super::config_secrets::public_account(
        &state, account,
    )?))
}

/// Resume only an encrypted result that is already durable. A new
/// refresh-token request is deliberately unavailable from this endpoint.
pub(in crate::api) async fn recover_upstream_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    if let Some(tenant) = service.tenant_external_id.as_deref() {
        state.db.require_upstream_tenant(account_id, tenant).await?;
    }
    let mut account = state
        .db
        .recover_upstream_oauth_refresh(account_id, state.config.key_pepper.as_bytes())
        .await?;
    super::restrict_transport_proxy_capability(&service, &mut account);
    super::trigger_upstream_model_sync(state.clone(), account_id);
    Ok(Json(super::config_secrets::public_account(
        &state, account,
    )?))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct DisconnectUpstreamOAuthRequest {
    #[serde(default = "default_tenant")]
    tenant_external_id: String,
    expected_updated_at: i64,
}

pub(in crate::api) async fn disconnect_upstream_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Json(body): Json<DisconnectUpstreamOAuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "oauth:write").await?;
    let state = state.pin_application_plugins().await?;
    require_service_tenant(&service, &body.tenant_external_id)?;
    let (mut account, oauth_driver, credential) = state
        .db
        .disconnect_upstream_oauth(
            account_id,
            &body.tenant_external_id,
            body.expected_updated_at,
            state.config.key_pepper.as_bytes(),
        )
        .await?;
    account.attach_proxy_metadata(&credential, state.config.key_pepper.as_bytes())?;
    account.can_update_transport_proxy = false;
    super::restrict_transport_proxy_capability(&service, &mut account);
    let provider_revocation = if oauth_driver == crate::oauth::claude::OAUTH_DRIVER {
        let status = crate::oauth::claude::revoke_claude_credential(
            &state.http,
            &credential,
            state.config.allow_oauth_loopback,
        )
        .await?;
        json!({
            "kind": "provider_and_local",
            "attempted": status.attempted,
            "revoked": status.revoked,
            "status_code": status.status_code
        })
    } else {
        json!({
            "kind": "local_only",
            "attempted": false,
            "revoked": false
        })
    };
    Ok(Json(json!({
        "account": super::config_secrets::public_account(&state, account)?,
        "provider_revocation": provider_revocation
    })))
}

/// Shared by the control endpoint and the proactive worker. It never retries
/// an inference request: refresh is a separate, generation-guarded operation.
pub(crate) async fn refresh_managed_upstream_oauth(
    state: &AppState,
    account_id: Uuid,
    idempotency_key: &str,
) -> Result<crate::provider::UpstreamAccountView, AppError> {
    refresh_managed_upstream_oauth_impl(state, account_id, idempotency_key, None, None, None).await
}

pub(crate) async fn refresh_managed_upstream_oauth_for_worker(
    state: &AppState,
    account_id: Uuid,
    idempotency_key: &str,
    expected_generation: i64,
    blocking: &crate::worker::BlockingTasks,
) -> Result<crate::provider::UpstreamAccountView, AppError> {
    refresh_managed_upstream_oauth_impl(
        state,
        account_id,
        idempotency_key,
        Some(expected_generation),
        Some(blocking),
        None,
    )
    .await
}

async fn refresh_managed_upstream_oauth_impl(
    state: &AppState,
    account_id: Uuid,
    idempotency_key: &str,
    expected_generation: Option<i64>,
    blocking: Option<&crate::worker::BlockingTasks>,
    browser_headers: Option<&HeaderMap>,
) -> Result<crate::provider::UpstreamAccountView, AppError> {
    let pinned = state.clone().pin_application_plugins().await?;
    let state = &pinned;
    tracing::info!(stage = "oauth_claim_start", %account_id, expected_generation, "OAuth renewal phase");
    let human_grant = match browser_headers {
        Some(headers) => Some(crate::api::operator_identity::refresh_grant(headers, state).await?),
        None => None,
    };
    let claim = match state
        .db
        .claim_upstream_oauth_refresh_for_actor(
            account_id,
            idempotency_key,
            expected_generation,
            state.config.key_pepper.as_bytes(),
            human_grant,
        )
        .await?
    {
        crate::db::ClaimUpstreamOAuthRefreshResult::Replay(replay) => return Ok(*replay),
        crate::db::ClaimUpstreamOAuthRefreshResult::Claimed(claim) => claim,
    };
    let crate::db::ClaimedUpstreamOAuthRefresh {
        credential_generation,
        attempt_created_at,
        driver,
        refresh_url,
    } = claim;
    tracing::info!(stage = "oauth_claim_complete", %account_id, generation = credential_generation, "OAuth renewal phase");
    let request_guard = crate::oauth::DurableOAuthRefreshRequestGuard::new(
        &state.db,
        account_id,
        idempotency_key,
        credential_generation,
    );
    let refreshed: Result<UpstreamCredential, AppError> = async {
        let (account, credential) = state
            .db
            .upstream_account_with_credential(account_id, state.config.key_pepper.as_bytes())
            .await?;
        if account.credential_generation != credential_generation {
            return Err(AppError::Conflict(
                "OAuth credential changed before its refresh request was dispatched".into(),
            ));
        }
        if !state.providers.allows_oauth_refresh(&account.driver) {
            return Err(AppError::Conflict("OAuth provider is unavailable".into()));
        }
        if credential.proxy().is_some() && !supports_oauth_refresh_proxy(&driver) {
            return Err(AppError::BadRequest(
                "this OAuth lifecycle does not support a private proxy".into(),
            ));
        }
        // The existing generation CAS persists the grant together with a
        // successful rotation; a failed exchange does not mutate the account.
        let credential = if account.driver == crate::oauth::codex_device::PROVIDER_DRIVER
            && crate::oauth::refresh_recipe::NativeRefreshProfile::Codex.supports_lifecycle(&driver)
        {
            crate::oauth::refresh_recipe::adopt_device_recipe(
                &state.providers,
                account_id,
                &driver,
                &refresh_url,
                &credential,
            )?
            .unwrap_or(credential)
        } else {
            credential
        };
        let transport_selection = if account.driver == crate::oauth::codex_device::PROVIDER_DRIVER
            || crate::oauth::authorization_code::supports_managed_transport(&credential)
        {
            Some(state.transport_proxy_groups.select_config(
                account_id,
                credential_generation,
                &credential,
                &account.config,
            )?)
        } else {
            None
        };
        let transport_credential = transport_selection
            .as_ref()
            .map_or(&credential, |selection| &selection.credential);
        // A bound package is resolved before any legacy dispatcher branch.
        // Missing, replaced or cross-account bindings fail without sending.
        let bound_adapter = crate::oauth::resolve_bound_refresh_for_credential(
            &state.providers,
            &driver,
            &refresh_url,
            transport_credential,
            account_id,
            &account.driver,
        )?;
        let refreshed = match (bound_adapter, driver.as_str()) {
            (None, crate::oauth::authorization_code::FLOW) => {
                let adapter = state
                    .providers
                    .get(&account.driver)
                    .and_then(|provider| provider.oauth_adapter.as_ref())
                    .ok_or_else(|| {
                        AppError::Conflict("OAuth provider contribution is unavailable".into())
                    })?;
                crate::oauth::authorization_code::refresh(
                    &state.http,
                    transport_credential,
                    adapter,
                    unix_millis(),
                    state.config.allow_oauth_loopback,
                    &request_guard,
                )
                .await?
            }
            (None, crate::oauth::claude::OAUTH_DRIVER) => {
                crate::oauth::claude::refresh_claude_credential(
                    &state.http,
                    &credential,
                    unix_millis(),
                    state.config.allow_oauth_loopback,
                    &request_guard,
                )
                .await?
            }
            (None, crate::oauth::copilot::OAUTH_DRIVER) => {
                crate::oauth::copilot::refresh_copilot_credential(
                    &state.http,
                    &credential,
                    unix_millis(),
                    state.config.allow_oauth_loopback,
                    &request_guard,
                )
                .await?
            }
            (None, "cursor" | "provider_adapter") => {
                let refresh_scope = if driver == "provider_adapter" {
                    crate::oauth::oauth_adapter_endpoint_scope(
                        &refresh_url,
                        "refresh_url",
                        state.config.allow_oauth_loopback,
                        network::scope_from_config(&account.config),
                    )?
                    .1
                } else {
                    OutboundScope::Public
                };
                let refresh_http = if credential.proxy().is_some() {
                    network::client_for_oauth_url_no_retry(
                        &state.http,
                        &refresh_url,
                        credential.proxy(),
                        state.config.allow_oauth_loopback,
                    )
                    .await?
                } else {
                    network::client_for_url_no_retry(
                        &state.http,
                        &refresh_url,
                        refresh_scope,
                        state.config.allow_oauth_loopback,
                    )
                    .await?
                };
                refresh_cursor_credential(
                    &refresh_http,
                    &refresh_url,
                    &credential,
                    unix_millis(),
                    refresh_scope,
                    &request_guard,
                )
                .await?
            }
            (bound, _) => {
                let use_codex_loopback = driver == crate::oauth::codex_device::OAUTH_DRIVER
                    || (bound.is_some()
                        && account.driver == crate::oauth::codex_device::PROVIDER_DRIVER);
                let adapter = match bound {
                    Some(adapter) => adapter,
                    None => crate::oauth::resolve_managed_oauth_refresh_adapter(
                        &state.providers,
                        &driver,
                        &refresh_url,
                    )?,
                };
                refresh_managed_oauth_credential(
                    &state.http,
                    &adapter,
                    transport_credential,
                    if use_codex_loopback {
                        state.config.codex_test_loopback
                    } else {
                        state.config.allow_oauth_loopback
                    },
                    &request_guard,
                )
                .await?
            }
        };
        if transport_selection.is_some()
            && let Some((proxy, _)) = credential.proxy()
        {
            return refreshed.with_transport_proxy(proxy.to_owned());
        }
        Ok(refreshed.preserve_proxy_from(&credential))
    }
    .await;
    let refreshed = match refreshed {
        Ok(refreshed) => refreshed,
        Err(error) => {
            let failure = match &error {
                AppError::OAuthRefresh(failure) => *failure,
                _ => crate::oauth::OAuthRefreshFailure::new(
                    crate::oauth::OAuthRefreshFailureKind::Other,
                    None,
                ),
            };
            record_refresh_failure_best_effort(
                state,
                account_id,
                credential_generation,
                attempt_created_at,
                idempotency_key,
                failure,
            )
            .await;
            if let Err(cleanup_error) = state
                .db
                .abort_upstream_oauth_refresh(account_id, idempotency_key)
                .await
            {
                tracing::warn!(%cleanup_error, %account_id, "failed to release OAuth refresh lease");
            }
            return Err(error);
        }
    };
    // A successful authorization-server refresh may have invalidated the old
    // refresh token. Finalize retries therefore stay local; on exhaustion the
    // encrypted pending result and lease remain for exact same-key recovery.
    let finalized = state
        .db
        .finish_upstream_oauth_refresh(
            account_id,
            refreshed,
            idempotency_key,
            state.config.key_pepper.as_bytes(),
        )
        .await;
    let account = match finalized {
        Ok(account) => account,
        Err(error) => {
            tracing::error!(
                %account_id,
                credential_generation,
                error_kind = error.diagnostic_category(),
                stage = "oauth_refresh_local_persistence",
                "received authorization refresh result could not be finalized; do not repeat the remote refresh"
            );
            record_refresh_failure_best_effort(
                state,
                account_id,
                credential_generation,
                attempt_created_at,
                idempotency_key,
                crate::oauth::OAuthRefreshFailure::new(
                    crate::oauth::OAuthRefreshFailureKind::LocalPersistence,
                    None,
                ),
            )
            .await;
            return Err(error);
        }
    };
    if let Some(blocking) = blocking {
        // The credential is already durable. Catalog and public price-source
        // work must yield renewal capacity even when a price semaphore
        // or a remote catalog never completes. This deadline never wraps the
        // OAuth exchange, and blocking plugin work remains worker-owned.
        if tokio::time::timeout(
            std::time::Duration::from_secs(30),
            super::models::sync_upstream_models_after_refresh(state, account.id, Some(blocking)),
        )
        .await
        .is_err()
        {
            tracing::warn!(
                %account_id,
                credential_generation = account.credential_generation,
                stage = "oauth_refresh_catalog_followup",
                "credential renewal completed; catalog follow-up yielded the renewal lane"
            );
        }
    } else {
        super::trigger_upstream_model_sync(state.clone(), account.id);
    }
    Ok(account)
}

async fn record_refresh_failure_best_effort(
    state: &AppState,
    account_id: Uuid,
    generation: i64,
    attempt_created_at: i64,
    idempotency_key: &str,
    failure: crate::oauth::OAuthRefreshFailure,
) {
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        state.db.record_upstream_oauth_refresh_failure(
            account_id,
            generation,
            attempt_created_at,
            idempotency_key,
            failure,
        ),
    )
    .await;
    match result {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(
            %account_id,
            error_kind = error.diagnostic_category(),
            "could not save authorization refresh diagnostic"
        ),
        Err(_) => tracing::warn!(
            %account_id,
            error_kind = "timeout",
            "could not save authorization refresh diagnostic"
        ),
    }
}

fn supports_oauth_refresh_proxy(driver: &str) -> bool {
    matches!(
        driver,
        crate::oauth::codex_device::OAUTH_DRIVER
            | crate::oauth::managed::kimi::PROVIDER_DRIVER
            | crate::oauth::authorization_code::FLOW
            | crate::oauth::claude::OAUTH_DRIVER
            | crate::oauth::copilot::OAUTH_DRIVER
            | "cursor"
            | "provider_adapter"
    )
}

#[cfg(test)]
mod oauth_proxy_tests {
    use super::supports_oauth_refresh_proxy;

    #[tokio::test]
    #[ignore = "requires the external read-provider manifest built by CI"]
    async fn cursor_login_cannot_inject_or_replace_a_catalog_binding() {
        use super::*;
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let (mut state, _directory) = crate::api::tests::test_state().await;
        let package = std::env::var("MTC_CURSOR_READ_PACKAGE").unwrap();
        let runtime = crate::plugin::PluginRuntime::load(Some(&package), state.db.clone()).unwrap();
        state
            .providers
            .extend(runtime.manifests().remove(0).contributions.providers)
            .unwrap();
        let key = state.config.key_pepper.as_bytes();
        let tenant = "catalog-tenant";
        let driver = "cursor";
        let mut config = json!({
            "base_url": "https://api2.cursor.sh", "network_scope": "public",
            "reservation_token_bounds": {},
            "model_catalog_binding": {"package_id":"mtc-cursor-read","package_digest":format!("sha256:{}", "a".repeat(64))}
        });
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "catalog-fixture".into(),
                    driver: driver.into(),
                    config: config.clone(),
                    credential: UpstreamCredential::OAuth {
                        access_token: "fixture-access".into(),
                        refresh_token: Some("fixture-refresh".into()),
                        expires_at: Some(i64::MAX),
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: Some(
                            json!({"schema":"cursor-oauth-v1","account_id":"catalog-fixture"}),
                        ),
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: Some(Uuid::now_v7()),
                    oauth_driver: Some("cursor".into()),
                    oauth_refresh_url: Some(crate::oauth::DEFAULT_CURSOR_REFRESH_URL.into()),
                },
                key,
            )
            .await
            .unwrap();
        let token = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    name: "catalog-login".into(),
                    scopes: vec!["oauth:write".into()],
                    tenant_external_id: Some(tenant.into()),
                },
                key,
            )
            .await
            .unwrap()
            .token;
        let router =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        for endpoint in ["cursor", "provider-adapter"] {
            let request = Request::post(format!("/internal/v1/oauth/{endpoint}/start"))
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({
                    "tenant_external_id":tenant, "account_name":"another", "provider_driver":driver,
                    "provider_config":config
                }).to_string())).unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let original = config.clone();
        assert!(
            reauthorization_target_from_public_config(
                &state,
                Some(account.id),
                tenant,
                &account.name,
                driver,
                &mut config,
                "cursor"
            )
            .await
            .unwrap()
            .is_some()
        );
        assert_eq!(config, original);
        config["model_catalog_binding"] = Value::Null;
        assert!(matches!(
            reauthorization_target_from_public_config(
                &state,
                Some(account.id),
                tenant,
                &account.name,
                driver,
                &mut config,
                "cursor"
            )
            .await,
            Err(AppError::Conflict(_))
        ));
    }

    #[test]
    fn only_proxy_aware_managed_refresh_lifecycles_accept_private_proxy_credentials() {
        assert!(supports_oauth_refresh_proxy(
            crate::oauth::codex_device::OAUTH_DRIVER
        ));
        assert!(supports_oauth_refresh_proxy(
            crate::oauth::managed::kimi::PROVIDER_DRIVER
        ));
        assert!(supports_oauth_refresh_proxy(
            crate::oauth::authorization_code::FLOW
        ));
        assert!(supports_oauth_refresh_proxy(
            crate::oauth::copilot::OAUTH_DRIVER
        ));
        assert!(supports_oauth_refresh_proxy(
            crate::oauth::claude::OAUTH_DRIVER
        ));
        assert!(supports_oauth_refresh_proxy("cursor"));
        assert!(supports_oauth_refresh_proxy("provider_adapter"));
    }
}
