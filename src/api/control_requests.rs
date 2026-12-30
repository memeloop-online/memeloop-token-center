use std::{convert::Infallible, time::Duration};

use axum::{
    Json,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::sse::{Event, KeepAlive, Sse},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use super::{
    RequestsQuery, StatsQuery, generation_asset_response, management_tenant,
    request_archive_content_response, request_detail_response_with_transport_diagnostics,
    require_global_service, require_service,
};
use crate::{
    AppState,
    db::{TenantSelection, unix_millis},
    error::AppError,
    filter_ast::TypedFilterAst,
    model::{AuthenticatedService, RequestListCursor, RequestListResponse, RequestView},
};

const TYPED_FILTER_KV_NAMESPACE: &str = "typed-filter";
const MAX_FILTER_PRESETS: usize = 20;
const MAX_RECENT_FILTERS: usize = 8;
const MAX_ASSISTANT_PROMPT_BYTES: usize = 2_000;

pub(super) async fn provider_types(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    require_service(&headers, &state, "providers:read").await?;
    let state = state.pin_application_plugins().await?;
    #[derive(Serialize)]
    struct DirectoryProvider<'a> {
        #[serde(flatten)]
        provider: &'a crate::provider::ProviderType,
        quota_capabilities: crate::upstream_quota::QuotaCapabilities,
    }
    let directory: Vec<_> = state
        .providers
        .list()
        .iter()
        .map(|provider| DirectoryProvider {
            provider,
            quota_capabilities: crate::upstream_quota::QuotaCapabilities::for_reader(
                &provider.id,
                state.providers.has_connect_reader(&provider.id),
            ),
        })
        .collect();
    Ok(Json(directory).into_response())
}

// Preserve explicit bearer precedence and each endpoint's existing scope.
pub(super) async fn require_directory_service(
    headers: &HeaderMap,
    state: &AppState,
    scope: &str,
) -> Result<(AuthenticatedService, Option<Uuid>), AppError> {
    if !headers.contains_key(axum::http::header::AUTHORIZATION) && state.operator_browser_auth {
        let (service, epoch) =
            super::operator_identity::authenticate_context(headers, state).await?;
        if !service.allows(scope) {
            return Err(AppError::Forbidden);
        }
        Ok((service, Some(epoch)))
    } else {
        Ok((require_service(headers, state, scope).await?, None))
    }
}

pub(super) fn directory_response(
    value: impl IntoResponse,
    epoch: Option<Uuid>,
) -> Result<Response, AppError> {
    let mut response = value.into_response();
    if let Some(epoch) = epoch {
        response.headers_mut().insert(
            "x-mtc-operator-session-epoch",
            axum::http::HeaderValue::from_str(&epoch.to_string())
                .map_err(|_| AppError::internal("operator_session_epoch"))?,
        );
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
    }
    Ok(response)
}

pub(super) async fn plugin_manifests(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let (_, epoch) = require_directory_service(&headers, &state, "plugins:read").await?;
    let state = state.pin_application_plugins().await?;
    let manifests = state.plugins.manifests();
    super::web::prewarm_plugin_encodings(&state.plugins, &manifests);
    directory_response(Json(manifests), epoch)
}

pub(super) async fn configuration_schemas(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    require_service(&headers, &state, "schemas:read").await?;
    fn schema(source: &str) -> Result<Value, AppError> {
        serde_json::from_str(source).map_err(|_| AppError::internal("control_requests_schema_1"))
    }
    Ok(Json(json!({
        "core_config": schema(include_str!("../../schemas/core-config.schema.json"))?,
        "key_create": schema(include_str!("../../schemas/key-create.schema.json"))?,
        "key_policy": schema(include_str!("../../schemas/key-policy.schema.json"))?,
        "generation_create": schema(include_str!("../../schemas/generation-create.schema.json"))?,
        "generation_price": schema(include_str!("../../schemas/generation-price.schema.json"))?,
        "model_price": schema(include_str!("../../schemas/model-price.schema.json"))?,
        "model_route": schema(include_str!("../../schemas/model-route.schema.json"))?,
        "plugin_manifest": schema(include_str!("../../schemas/plugin-manifest.schema.json"))?,
        "provider_account": schema(include_str!("../../schemas/provider-account.schema.json"))?,
        "service_token": schema(include_str!("../../schemas/service-token.schema.json"))?
    })))
}

pub(super) async fn list_tenants(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<TenantListQuery>,
) -> Result<impl IntoResponse, AppError> {
    let (service, epoch) = require_directory_service(&headers, &state, "requests:read").await?;
    let selection = query.selection()?;
    let tenants = if let Some(scoped_tenant) = service.tenant_external_id {
        let visible = match selection {
            TenantSelection::After(after) => scoped_tenant.as_str() > after,
            TenantSelection::Exact(id) => scoped_tenant == id,
        };
        if visible {
            vec![crate::model::TenantView {
                external_id: scoped_tenant,
            }]
        } else {
            Vec::new()
        }
    } else {
        state.db.active_tenants(selection, query.limit).await?
    };
    directory_response(Json(tenants), epoch)
}

#[derive(Debug, Deserialize)]
pub(super) struct TenantListQuery {
    external_id: Option<String>,
    after_external_id: Option<String>,
    #[serde(default = "default_control_list_limit")]
    pub(super) limit: i64,
    #[serde(default)]
    pub(super) active_only: bool,
}

impl TenantListQuery {
    pub(super) fn selection(&self) -> Result<TenantSelection<'_>, AppError> {
        match (
            self.external_id.as_deref(),
            self.after_external_id.as_deref(),
        ) {
            (Some(_), Some(_)) => Err(AppError::BadRequest(
                "external_id and after_external_id are mutually exclusive".into(),
            )),
            (Some(id), None) => {
                crate::db::validate_tenant_external_id(id)?;
                Ok(TenantSelection::Exact(id))
            }
            (None, after) => Ok(TenantSelection::After(after.unwrap_or_default())),
        }
    }
}

fn default_control_list_limit() -> i64 {
    100
}

pub(super) async fn internal_requests(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RequestsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id.clone())?;
    let mut filter = query.to_filter(true)?;
    // The database fetches one bounded extra row only for clients that opted
    // into the envelope. Existing clients retain their exact requested array
    // length and wire format.
    filter.lookahead = query.requests_page_requested();
    operator_request_list(&state.db, tenant.as_deref(), &filter).await
}

async fn operator_request_list(
    db: &crate::db::Database,
    tenant: Option<&str>,
    filter: &crate::db::RequestListFilter,
) -> Result<Json<Value>, AppError> {
    let paged = filter.lookahead;
    if filter.limit < 1 || filter.limit.checked_add(i64::from(paged)).is_none() {
        return Err(AppError::BadRequest("invalid request page size".into()));
    }
    // Select the backend once. Only ClickHouse needs the internal tenant UUID;
    // each SQL source already applies the authorized external tenant scope.
    if let Some(client) = db.history_reader().await? {
        let scope = db.history_scope(tenant).await?;
        let query = crate::request_history_api::query_from_request_filter(scope, filter)?;
        return Ok(Json(client.list(&query).await?.into_api_response(paged)?));
    }
    let values = db.source_operator_request_list(tenant, filter).await?;
    if !paged {
        return Ok(Json(json!(values)));
    }
    Ok(Json(json!(request_page(values, filter.limit as usize))))
}

pub(super) fn request_page(mut requests: Vec<RequestView>, limit: usize) -> RequestListResponse {
    let has_more = requests.len() > limit;
    if has_more {
        requests.truncate(limit);
    }
    let next_cursor = has_more.then(|| {
        let last = requests
            .last()
            .expect("a page with another request has a visible last request");
        RequestListCursor {
            before_created_at: last.created_at,
            before_id: last.request_id,
        }
    });
    RequestListResponse {
        requests,
        next_cursor,
    }
}

/// POST is deliberately separate from the long-lived GET request-history
/// contract.  A typed AST can be sent without serializing JSON into a URL, and
/// older API clients retain the original array/envelope behavior unchanged.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TypedRequestQueryBody {
    pub tenant_external_id: Option<String>,
    #[serde(default = "default_control_list_limit")]
    pub limit: i64,
    #[serde(default)]
    pub paged: bool,
    pub before_created_at: Option<i64>,
    pub before_id: Option<Uuid>,
    pub ast: TypedFilterAst,
}

pub(super) async fn typed_internal_requests(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TypedRequestQueryBody>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, body.tenant_external_id)?;
    body.ast.validate()?;
    let filter = crate::db::RequestListFilter {
        limit: body.limit,
        lookahead: body.paged,
        before_created_at: body.before_created_at,
        before_id: body.before_id,
        typed_ast: Some(body.ast),
        ..crate::db::RequestListFilter::default()
    };
    operator_request_list(&state.db, tenant.as_deref(), &filter).await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FilterPresetQuery {
    tenant_external_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct NamedFilterPreset {
    pub name: String,
    pub ast: TypedFilterAst,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct FilterPresetState {
    pub named: Vec<NamedFilterPreset>,
    pub recent: Vec<TypedFilterAst>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PutFilterPresetBody {
    tenant_external_id: Option<String>,
    /// Omit `name` to record a bounded recent filter.  A name is a user-owned
    /// label, never a SQL identifier.
    name: Option<String>,
    ast: TypedFilterAst,
}

pub(super) async fn get_filter_presets(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FilterPresetQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    Ok(Json(
        load_filter_preset_state(&state, &service, tenant.as_deref()).await?,
    ))
}

pub(super) async fn put_filter_preset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PutFilterPresetBody>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, body.tenant_external_id)?;
    body.ast.validate()?;
    let mut stored = load_filter_preset_state(&state, &service, tenant.as_deref()).await?;
    if let Some(name) = body.name {
        let name = validate_filter_preset_name(name)?;
        stored.named.retain(|preset| preset.name != name);
        stored.named.insert(
            0,
            NamedFilterPreset {
                name,
                ast: body.ast.clone(),
                updated_at: unix_millis(),
            },
        );
        stored.named.truncate(MAX_FILTER_PRESETS);
    }
    stored.recent.retain(|ast| ast != &body.ast);
    stored.recent.insert(0, body.ast);
    stored.recent.truncate(MAX_RECENT_FILTERS);
    store_filter_preset_state(&state, &service, tenant.as_deref(), &stored).await?;
    Ok(Json(stored))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct FilterAssistantSettings {
    /// The only persisted execution reference.  The associated upstream
    /// credential remains encrypted and is never serialized by this API.
    pub model_route_id: Uuid,
    #[serde(default)]
    pub billing_key_id: Option<Uuid>,
    pub updated_at: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FilterAssistantSettingsQuery {
    tenant_external_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FilterAssistantBillingQuery {
    tenant_external_id: Option<String>,
    model_route_id: Uuid,
    before_created_at: Option<i64>,
    before_id: Option<Uuid>,
}

pub(super) async fn filter_assistant_billing_choices(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FilterAssistantBillingQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "keys:read").await?;
    let tenant = required_filter_tenant(&service, query.tenant_external_id)?;
    state
        .db
        .filter_assistant_route(&tenant, query.model_route_id)
        .await?;
    let before = match (query.before_created_at, query.before_id) {
        (Some(created_at), Some(id)) => Some((created_at, id)),
        (None, None) => None,
        _ => {
            return Err(AppError::BadRequest(
                "billing choice cursor requires timestamp and ID".into(),
            ));
        }
    };
    let keys = state
        .db
        .list_managed_keys_page(Some(&tenant), None, None, 100, before)
        .await?;
    let next_cursor = if keys.len() == 100 {
        keys.last()
            .map(|key| json!({"before_created_at": key.created_at, "before_id": key.key_id}))
    } else {
        None
    };
    let mut choices = Vec::new();
    for key in keys {
        if key.status != "active" {
            continue;
        }
        match assistant_execution_context(&state, &tenant, query.model_route_id, key.key_id).await {
            Ok(_) => choices.push(json!({"key_id": key.key_id, "alias": key.alias, "principal": key.principal_external_id})),
            Err(AppError::Forbidden | AppError::Unauthorized | AppError::BadRequest(_) | AppError::NotFound) => {},
            Err(error) => return Err(error),
        }
    }
    Ok(Json(json!({"data": choices, "next_cursor": next_cursor})))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PutFilterAssistantSettingsBody {
    tenant_external_id: Option<String>,
    model_route_id: Uuid,
    billing_key_id: Uuid,
    expected_updated_at: Option<i64>,
}

pub(super) async fn get_filter_assistant_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FilterAssistantSettingsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = required_filter_tenant(&service, query.tenant_external_id)?;
    Ok(Json(load_filter_assistant_settings(&state, &tenant).await?))
}

pub(super) async fn put_filter_assistant_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PutFilterAssistantSettingsBody>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    // An assistant route is a system policy: scoped operator credentials can
    // consume it but cannot redirect it to another model route.
    require_global_service(&service)?;
    let tenant = required_filter_tenant(&service, body.tenant_external_id)?;
    require_service(&headers, &state, "keys:write").await?;
    if state
        .db
        .health_probe_credential_in_use(&tenant, body.billing_key_id)
        .await?
    {
        return Err(AppError::BadRequest(
            "system AI and health probes require different credentials".into(),
        ));
    }
    let previous = load_filter_assistant_settings(&state, &tenant).await?;
    if previous.as_ref().map(|value| value.updated_at) != body.expected_updated_at {
        return Err(AppError::Conflict(
            "filter assistant settings changed; reload before saving".into(),
        ));
    }
    assistant_execution_context(&state, &tenant, body.model_route_id, body.billing_key_id).await?;
    let settings = FilterAssistantSettings {
        model_route_id: body.model_route_id,
        billing_key_id: Some(body.billing_key_id),
        updated_at: unix_millis().max(body.expected_updated_at.unwrap_or(0).saturating_add(1)),
    };
    let storage_key = filter_assistant_settings_storage_key(&tenant);
    let expected = state
        .db
        .plugin_kv_get(TYPED_FILTER_KV_NAMESPACE, &storage_key)
        .await?;
    // Match the exact stored generation as well as its timestamp.
    if expected
        .as_deref()
        .map(serde_json::from_slice::<FilterAssistantSettings>)
        .transpose()
        .map_err(|_| AppError::internal("control_requests_put_filter_assistant_settings_1"))?
        .map(|value| value.updated_at)
        != body.expected_updated_at
    {
        return Err(AppError::Conflict(
            "filter assistant settings changed; reload before saving".into(),
        ));
    }
    let value = serde_json::to_vec(&settings)
        .map_err(|_| AppError::internal("control_requests_put_filter_assistant_settings_2"))?;
    state
        .db
        .replace_filter_assistant_settings(
            &storage_key,
            expected.as_deref(),
            &value,
            service.service_id,
        )
        .await?;
    Ok(Json(Some(settings)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FilterAssistantPlanBody {
    tenant_external_id: Option<String>,
    prompt: String,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct FilterAssistantPlan {
    pub model_route_id: Uuid,
    pub ast: TypedFilterAst,
}

pub(super) async fn plan_filter_with_assistant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<FilterAssistantPlanBody>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "filter_assistant:execute").await?;
    let tenant = required_filter_tenant(&service, body.tenant_external_id)?;
    validate_assistant_prompt(&body.prompt)?;
    let settings = load_filter_assistant_settings(&state, &tenant)
        .await?
        .ok_or_else(|| AppError::BadRequest("filter assistant is not configured".into()))?;
    let billing_key_id = settings.billing_key_id.ok_or_else(|| AppError::BadRequest("filter assistant model execution is not enabled; configure a billing credential in System settings".into()))?;
    let (key, model, protocol) =
        assistant_execution_context(&state, &tenant, settings.model_route_id, billing_key_id)
            .await?;
    tracing::info!(actor_service_id = ?service.service_id, %billing_key_id, model_route_id = %settings.model_route_id, "filter assistant model execution admitted");
    let ast = super::filter_assistant::execute(
        state,
        key,
        settings.model_route_id,
        &model,
        &protocol,
        &body.prompt,
    )
    .await?;
    Ok(Json(FilterAssistantPlan {
        model_route_id: settings.model_route_id,
        ast,
    }))
}

fn required_filter_tenant(
    service: &AuthenticatedService,
    requested: Option<String>,
) -> Result<String, AppError> {
    management_tenant(service, requested)?.ok_or_else(|| {
        AppError::BadRequest("tenant_external_id is required for filter assistant settings".into())
    })
}

async fn load_filter_preset_state(
    state: &AppState,
    service: &AuthenticatedService,
    tenant: Option<&str>,
) -> Result<FilterPresetState, AppError> {
    let Some(value) = state
        .db
        .plugin_kv_get(
            TYPED_FILTER_KV_NAMESPACE,
            &filter_preset_storage_key(service, tenant),
        )
        .await?
    else {
        return Ok(FilterPresetState::default());
    };
    serde_json::from_slice(&value)
        .map_err(|_| AppError::internal("control_requests_load_filter_preset_state_1"))
}

async fn store_filter_preset_state(
    state: &AppState,
    service: &AuthenticatedService,
    tenant: Option<&str>,
    stored: &FilterPresetState,
) -> Result<(), AppError> {
    let value = serde_json::to_vec(stored)
        .map_err(|_| AppError::internal("control_requests_store_filter_preset_state_1"))?;
    state
        .db
        .plugin_kv_put(
            TYPED_FILTER_KV_NAMESPACE,
            &filter_preset_storage_key(service, tenant),
            &value,
        )
        .await
}

pub(in crate::api) async fn load_filter_assistant_settings(
    state: &AppState,
    tenant: &str,
) -> Result<Option<FilterAssistantSettings>, AppError> {
    let Some(value) = state
        .db
        .plugin_kv_get(
            TYPED_FILTER_KV_NAMESPACE,
            &filter_assistant_settings_storage_key(tenant),
        )
        .await?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&value)
        .map(Some)
        .map_err(|_| AppError::internal("control_requests_load_filter_assistant_settings_1"))
}

pub(super) async fn assistant_execution_context(
    state: &AppState,
    tenant: &str,
    route_id: Uuid,
    billing_key_id: Uuid,
) -> Result<(crate::model::AuthenticatedKey, String, String), AppError> {
    let (model, protocol) = state.db.filter_assistant_route(tenant, route_id).await?;
    let key = state
        .db
        .filter_assistant_identity(tenant, billing_key_id)
        .await?;
    let candidates = state
        .db
        .list_authorized_upstream_candidates_with_hint(
            key.key_id,
            key.tenant_id,
            &model,
            &protocol,
            crate::db::RouteSelectionOptions {
                request_endpoint: None,
                upstream_account_hint: None,
                avoid_route_account: None,
                selection_seed: Uuid::now_v7(),
            },
        )
        .await?;
    if !candidates.iter().any(|candidate| {
        candidate.route_id == route_id
            && state
                .providers
                .get(&candidate.driver)
                .is_some_and(|provider| {
                    provider
                        .modalities
                        .iter()
                        .any(|modality| modality == "text")
                })
    }) {
        return Err(AppError::BadRequest(
            "billing credential has no available text account on the selected route".into(),
        ));
    }
    Ok((key, model, protocol))
}

fn filter_preset_storage_key(service: &AuthenticatedService, tenant: Option<&str>) -> String {
    let identity = service
        .service_id
        .map(|id| id.to_string())
        .unwrap_or_else(|| "bootstrap".to_owned());
    format!(
        "presets/{identity}/{}",
        storage_digest(tenant.unwrap_or("all"))
    )
}

fn filter_assistant_settings_storage_key(tenant: &str) -> String {
    format!("settings/{}", storage_digest(tenant))
}

fn storage_digest(value: &str) -> String {
    let digest = blake3::hash(value.as_bytes()).to_hex().to_string();
    digest[..32].to_owned()
}

fn validate_filter_preset_name(name: String) -> Result<String, AppError> {
    let name = name.trim().to_owned();
    if name.is_empty() || name.len() > 80 || name.chars().any(char::is_control) {
        return Err(AppError::BadRequest(
            "filter preset name must contain 1 to 80 non-control characters".into(),
        ));
    }
    Ok(name)
}

fn validate_assistant_prompt(prompt: &str) -> Result<(), AppError> {
    if prompt.trim().is_empty()
        || prompt.len() > MAX_ASSISTANT_PROMPT_BYTES
        || prompt.chars().any(char::is_control)
    {
        return Err(AppError::BadRequest(format!(
            "assistant prompt must contain 1 to {MAX_ASSISTANT_PROMPT_BYTES} non-control characters"
        )));
    }
    Ok(())
}

pub(super) async fn internal_request_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(request_id): Path<Uuid>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    let refs = match tenant {
        Some(tenant) => {
            state
                .db
                .request_archive_refs_for_tenant(&tenant, request_id)
                .await?
        }
        None => state.db.request_archive_refs_global(request_id).await?,
    };
    let diagnostics = state
        .db
        .request_upstream_transport_diagnostics(request_id)
        .await?;
    let egress_attempts = state.db.request_egress_attempts(request_id).await?;
    request_detail_response_with_transport_diagnostics(
        &state,
        refs,
        diagnostics,
        Some(egress_attempts),
    )
    .await
}

pub(super) async fn internal_request_archive_content(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((request_id, side)): Path<(Uuid, crate::api::RequestArchiveSide)>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    let refs = match tenant {
        Some(tenant) => {
            state
                .db
                .request_archive_refs_for_tenant(&tenant, request_id)
                .await?
        }
        None => state.db.request_archive_refs_global(request_id).await?,
    };
    request_archive_content_response(&state, &headers, &refs, side).await
}

pub(super) async fn internal_generation_asset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((job_id, asset_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let requested_tenant = query.tenant_external_id.as_deref();
    let tenant = match service.tenant_external_id.as_deref() {
        Some(scoped) if requested_tenant.is_some_and(|requested| requested != scoped) => {
            return Err(AppError::NotFound);
        }
        Some(scoped) => Some(scoped),
        None => requested_tenant,
    };
    let asset = match tenant {
        Some(tenant) => {
            state
                .db
                .generation_asset_for_tenant(
                    tenant,
                    job_id,
                    asset_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await?
        }
        None => {
            state
                .db
                .generation_asset_global(job_id, asset_id, state.config.key_pepper.as_bytes())
                .await?
        }
    };
    generation_asset_response(&state, &headers, asset).await
}

#[derive(Debug, Deserialize)]
pub(super) struct GenerationJobsQuery {
    tenant_external_id: Option<String>,
    #[serde(default = "default_control_list_limit")]
    limit: i64,
}

pub(super) async fn internal_generations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<GenerationJobsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    Ok(Json(
        state
            .db
            .operator_generation_jobs(tenant.as_deref(), query.limit)
            .await?,
    ))
}

pub(super) async fn internal_generation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<Uuid>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    Ok(Json(
        state
            .db
            .operator_generation_job(tenant.as_deref(), job_id)
            .await?,
    ))
}

pub(super) async fn cancel_internal_generation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<Uuid>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "generations:write").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?.ok_or_else(|| {
        AppError::BadRequest("tenant_external_id is required when cancelling a generation".into())
    })?;
    let mut scoped = state
        .db
        .operator_generation_job(Some(&tenant), job_id)
        .await?;
    scoped.job = state
        .db
        .cancel_generation_job(scoped.key_id, job_id)
        .await?;
    Ok(Json(scoped))
}

pub(super) async fn internal_request_asset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((request_id, asset_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<ManagementTenantQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let requested_tenant = query.tenant_external_id.as_deref();
    let tenant = match service.tenant_external_id.as_deref() {
        Some(scoped) if requested_tenant.is_some_and(|requested| requested != scoped) => {
            return Err(AppError::NotFound);
        }
        Some(scoped) => Some(scoped),
        None => requested_tenant,
    };
    let asset = match tenant {
        Some(tenant) => {
            state
                .db
                .synchronous_generation_asset_for_tenant(
                    tenant,
                    request_id,
                    asset_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await?
        }
        None => {
            state
                .db
                .synchronous_generation_asset_global(
                    request_id,
                    asset_id,
                    state.config.key_pepper.as_bytes(),
                )
                .await?
        }
    };
    generation_asset_response(&state, &headers, asset).await
}

pub(super) async fn internal_stats(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<StatsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id.clone())?;
    let filter = query.to_filter(true, None)?;
    let scope = state.db.history_scope(tenant.as_deref()).await?;
    if let Some(stats) =
        crate::request_history_api::statistics_if_enabled(&state.db, scope, &filter).await?
    {
        return Ok(Json(stats));
    }
    let stats = match tenant {
        Some(tenant) => state.db.operator_stats_filtered(&tenant, filter).await?,
        None => state.db.global_operator_stats_filtered(filter).await?,
    };
    Ok(Json(stats))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EgressSummaryQuery {
    start: i64,
    end: i64,
    tenant_external_id: Option<String>,
}

pub(super) async fn internal_egress_summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<EgressSummaryQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    let groups = state
        .observation_db
        .request_egress_summary_for_tenant(query.start, query.end, tenant.as_deref())
        .await?;
    let mut response = Json(json!({
        "start": query.start,
        "end": query.end,
        "coverage": "recorded_codex_attempts_only",
        "measurement_basis": "application_payload_estimate",
        "wire_bytes": null,
        "supplier_billed_bytes": null,
        "groups": groups,
    }))
    .into_response();
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("private, no-store"),
    );
    Ok(response)
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct ManagementTenantQuery {
    pub(super) tenant_external_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct RequestEventsQuery {
    after_event_at: Option<i64>,
    after_event_id: Option<Uuid>,
    tenant_external_id: Option<String>,
}

pub(super) async fn internal_request_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RequestEventsQuery>,
) -> Result<Response, AppError> {
    let service = require_service(&headers, &state, "requests:read").await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?;
    let stream_owner = state.request_event_streams.start();
    let stream_activity = state
        .metrics
        .active_stream(crate::metrics::ActiveStreamKind::RequestEvents);
    let database = state.db.clone();
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let _stream_owner = stream_owner;
        let _stream_activity = stream_activity;
        let mut event_at = query
            .after_event_at
            .unwrap_or_else(|| unix_millis().saturating_sub(5_000));
        let mut event_id = query.after_event_id;
        loop {
            if sender.is_closed() {
                return;
            }
            let result = match tenant.as_deref() {
                Some(tenant) => {
                    database
                        .request_events_after(tenant, event_at, event_id, 500)
                        .await
                }
                None => {
                    database
                        .all_request_events_after(event_at, event_id, 500)
                        .await
                }
            };
            match result {
                Ok(events) => {
                    for request_event in events {
                        event_at = request_event.event_at;
                        event_id = Some(request_event.event_id);
                        let event = Event::default()
                            .id(request_event.event_id.to_string())
                            .event(format!("request.{}", request_event.event_kind))
                            .json_data(request_event);
                        let Ok(event) = event else {
                            continue;
                        };
                        if sender.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, tenant = ?tenant, "request event tail query failed");
                }
            }
            tokio::select! {
                () = sender.closed() => return,
                () = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    });
    Ok(Sse::new(ReceiverStream::new(receiver))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        )
        .into_response())
}
