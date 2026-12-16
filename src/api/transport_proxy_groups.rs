use super::*;
use crate::db::transport_proxy_management::{
    BindGroup, CreateGroup, DeleteGroup, UnbindGroup, UpdateGroup,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TenantQuery {
    tenant_external_id: String,
}

async fn authority(
    headers: &HeaderMap,
    state: &AppState,
    tenant: &str,
) -> Result<Option<Uuid>, AppError> {
    let service = require_service(headers, state, "providers:write").await?;
    require_global_service(&service)?;
    require_service_tenant(&service, tenant)?;
    Ok(service.service_id)
}

fn response(result: Result<(StatusCode, Value), AppError>) -> axum::response::Response {
    let mut response = match result {
        Ok((StatusCode::NO_CONTENT, _)) => StatusCode::NO_CONTENT.into_response(),
        Ok((status, body)) => (status, Json(body)).into_response(),
        Err(AppError::Storage { .. }) => {
            AppError::capacity_error("transport_proxy_storage_unavailable").into_response()
        }
        Err(error) => error.into_response(),
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

pub(super) async fn transport_group_response(
    mut response: axum::response::Response,
) -> axum::response::Response {
    if matches!(
        response.status(),
        StatusCode::UNPROCESSABLE_ENTITY | StatusCode::BAD_REQUEST
    ) {
        response =
            AppError::BadRequest("invalid transport proxy group request".into()).into_response();
    }
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

pub(super) async fn transport_group_headers(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let managed = path == "/internal/v1/transport-proxy-groups"
        || path == "/internal/v1/transport-proxies"
        || path == "/internal/v1/transport-proxy-strategies"
        || path.starts_with("/internal/v1/transport-proxies/")
        || path.ends_with("/transport-proxy-selection")
        || path.starts_with("/internal/v1/transport-proxy-groups/")
        || (path.starts_with("/internal/v1/upstreams/")
            && path.ends_with("/transport-proxy-group"));
    let proxy_settings_read = request.method() == axum::http::Method::GET
        && path
            .strip_prefix("/internal/v1/upstreams/")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(_, endpoint)| endpoint == "transport-proxy");
    let mut response = next.run(request).await;
    if proxy_settings_read {
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        return response;
    }
    if managed {
        transport_group_response(response).await
    } else {
        response
    }
}

pub(super) fn can_manage_groups(service: &crate::model::AuthenticatedService) -> bool {
    service.tenant_external_id.is_none() && service.allows("providers:write")
}

pub(super) async fn transport_group_access(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> axum::response::Response {
    response(
        async {
            let service = require_service(&headers, &state, "providers:read").await?;
            Ok((
                StatusCode::OK,
                json!({
                    "can_manage": can_manage_groups(&service),
                }),
            ))
        }
        .await,
    )
}

pub(super) async fn list_transport_groups(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<TenantQuery>,
) -> axum::response::Response {
    response(
        async {
            authority(&headers, &state, &query.tenant_external_id).await?;
            Ok((
                StatusCode::OK,
                state
                    .db
                    .list_transport_groups(
                        &query.tenant_external_id,
                        state.config.key_pepper.as_bytes(),
                    )
                    .await?,
            ))
        }
        .await,
    )
}

pub(super) async fn get_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<TenantQuery>,
) -> axum::response::Response {
    response(
        async {
            authority(&headers, &state, &query.tenant_external_id).await?;
            Ok((
                StatusCode::OK,
                state
                    .db
                    .get_transport_group(
                        id,
                        &query.tenant_external_id,
                        state.config.key_pepper.as_bytes(),
                    )
                    .await?,
            ))
        }
        .await,
    )
}

pub(super) async fn probe_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<TenantQuery>,
) -> axum::response::Response {
    response(
        async {
            authority(&headers, &state, &query.tenant_external_id).await?;
            state
                .db
                .get_transport_group(
                    id,
                    &query.tenant_external_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await?;
            let accounts = state.db.transport_group_bound_accounts(id).await?;
            let requested = accounts
                .iter()
                .filter(|account| {
                    state
                        .transport_proxy_groups
                        .request_account_probe(**account)
                })
                .count();
            Ok((
                StatusCode::ACCEPTED,
                serde_json::json!({ "requested_accounts": requested }),
            ))
        }
        .await,
    )
}

pub(super) async fn create_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateGroup>,
) -> axum::response::Response {
    response(
        async {
            let actor = authority(&headers, &state, &body.tenant_external_id).await?;
            Ok((
                StatusCode::CREATED,
                state
                    .db
                    .create_transport_group(body, actor, state.config.key_pepper.as_bytes())
                    .await?,
            ))
        }
        .await,
    )
}

pub(super) async fn update_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<UpdateGroup>,
) -> axum::response::Response {
    response(
        async {
            let actor = authority(&headers, &state, &body.tenant_external_id).await?;
            Ok((
                StatusCode::OK,
                state
                    .db
                    .update_transport_group(id, body, actor, state.config.key_pepper.as_bytes())
                    .await?,
            ))
        }
        .await,
    )
}

pub(super) async fn delete_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<DeleteGroup>,
) -> axum::response::Response {
    response(
        async {
            let actor = authority(&headers, &state, &body.tenant_external_id).await?;
            state.db.delete_transport_group(id, body, actor).await?;
            Ok((StatusCode::NO_CONTENT, Value::Null))
        }
        .await,
    )
}

pub(super) async fn get_transport_binding(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<TenantQuery>,
) -> axum::response::Response {
    response(
        async {
            authority(&headers, &state, &query.tenant_external_id).await?;
            let mut body = state
                .db
                .get_transport_binding(id, &query.tenant_external_id)
                .await?;
            state.transport_proxy_groups.describe_binding(&mut body);
            Ok((StatusCode::OK, body))
        }
        .await,
    )
}

pub(super) async fn bind_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<BindGroup>,
) -> axum::response::Response {
    response(
        async {
            let actor = authority(&headers, &state, &body.tenant_external_id).await?;
            let state = state.pin_application_plugins().await?;
            validate_binding_provider(&state, id).await?;
            let body = state
                .db
                .bind_transport_group(id, body, actor, state.config.key_pepper.as_bytes())
                .await?;
            Ok((StatusCode::ACCEPTED, body))
        }
        .await,
    )
}

pub(super) async fn unbind_transport_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<UnbindGroup>,
) -> axum::response::Response {
    response(
        async {
            let actor = authority(&headers, &state, &body.tenant_external_id).await?;
            let state = state.pin_application_plugins().await?;
            validate_binding_provider(&state, id).await?;
            let body = state
                .db
                .unbind_transport_group(id, body, actor, state.config.key_pepper.as_bytes())
                .await?;
            Ok((StatusCode::ACCEPTED, body))
        }
        .await,
    )
}

pub(super) async fn validate_binding_provider(
    state: &AppState,
    account_id: Uuid,
) -> Result<(), AppError> {
    let (account, credential, _, flow) = state
        .db
        .upstream_account_with_current_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    validate_binding_credential(state, &account, &credential, flow.as_deref())
}

pub(super) fn validate_binding_credential(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &crate::provider::UpstreamCredential,
    flow: Option<&str>,
) -> Result<(), AppError> {
    if account.auth_kind != "oauth" || credential.auth_kind() != "oauth" {
        return Err(AppError::BadRequest(
            "provider does not support managed OAuth transport".into(),
        ));
    }
    if account.driver == crate::oauth::codex_device::PROVIDER_DRIVER {
        return Ok(());
    }
    if flow != Some(crate::oauth::authorization_code::FLOW) {
        return Err(AppError::BadRequest(
            "provider does not support managed OAuth transport".into(),
        ));
    }
    let adapter = state
        .providers
        .get(&account.driver)
        .and_then(|provider| provider.oauth_adapter.as_ref())
        .ok_or_else(|| AppError::Conflict("OAuth provider contribution is unavailable".into()))?;
    crate::oauth::authorization_code::validate_installed_contribution(credential, adapter)
}
