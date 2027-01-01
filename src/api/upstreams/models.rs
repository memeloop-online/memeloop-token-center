use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use futures_util::StreamExt;
use serde::Serialize;

use super::super::*;
use crate::db::{
    DiscoveredUpstreamModel, ManagedModelRouteSyncResult, ReplaceModelCatalogResult,
    UpstreamModelCatalogView,
};

const MODEL_CATALOG_TIMEOUT: Duration = Duration::from_secs(8);
const CODEX_MODEL_CATALOG_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_MODEL_CATALOG_BODY: usize = 2 * 1024 * 1024;
const MAX_MODEL_COUNT: usize = 10_000;
const MAX_MODEL_ID_BYTES: usize = 500;

#[derive(Debug, Serialize)]
struct CatalogSyncResult {
    #[serde(flatten)]
    catalog: UpstreamModelCatalogView,
    price_sync: CatalogPriceSyncResult,
}

#[derive(Debug, Serialize)]
struct ManagedCatalogSyncResult {
    catalog: UpstreamModelCatalogView,
    routes: ManagedModelRouteSyncResult,
    price_sync: CatalogPriceSyncResult,
}

#[derive(Debug, Serialize)]
struct CatalogPriceSyncResult {
    status: &'static str,
    currency: &'static str,
    imported: usize,
    preserved: usize,
    unmatched: usize,
    ambiguous: usize,
    failed_sources: Vec<String>,
    error_code: Option<&'static str>,
}

impl CatalogPriceSyncResult {
    fn skipped() -> Self {
        Self {
            status: "skipped",
            currency: "USD",
            imported: 0,
            preserved: 0,
            unmatched: 0,
            ambiguous: 0,
            failed_sources: Vec::new(),
            error_code: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CatalogBudget {
    total: Duration,
    read: Duration,
}

fn codex_catalog_budget(config: &Value) -> Result<CatalogBudget, &'static str> {
    let value = config.get("transport_policy");
    let policy = crate::provider::CodexTransportPolicy::parse(value)?;
    // Retry-only account policies must not silently opt a directory read into
    // the generation default (21 minutes). Explicit timeout fields do apply.
    let total = if value.is_some_and(|p| p.get("request_timeout_millis").is_some()) {
        Duration::from_millis(policy.request_timeout_millis)
    } else {
        CODEX_MODEL_CATALOG_TIMEOUT
    };
    let read = policy
        .read_timeout_millis
        .filter(|_| value.is_some_and(|p| p.get("read_timeout_millis").is_some()))
        .map_or(total, |millis| Duration::from_millis(millis).min(total));
    Ok(CatalogBudget { total, read })
}

#[derive(Debug, PartialEq, Eq)]
struct CatalogFailure {
    code: &'static str,
    stage: &'static str,
    kind: &'static str,
    retryable_connect: bool,
}

impl CatalogFailure {
    fn transport(stage: &'static str, timeout: bool, connect: bool) -> Self {
        Self {
            code: "connection_failed",
            stage,
            kind: if timeout {
                "timeout"
            } else if connect {
                "connect"
            } else if stage == "body" {
                "body"
            } else {
                "transport"
            },
            retryable_connect: stage == "send" && connect,
        }
    }

    fn send(error: reqwest::Error) -> Self {
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        while let Some(current) = source {
            if let Some(frame) = current.downcast_ref::<http2::Error>()
                && (frame.is_reset() || frame.is_go_away())
            {
                return Self::transport("send", error.is_timeout(), false);
            }
            if let Some(frame) = current.downcast_ref::<h2::Error>()
                && (frame.is_reset() || frame.is_go_away())
            {
                return Self::transport("send", error.is_timeout(), false);
            }
            source = match current
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
            {
                Some(inner) => Some(inner),
                None => current.source(),
            };
        }
        Self::transport(
            "send",
            error.is_timeout(),
            crate::simple_http::classify_transport(&error).pre_delivery(),
        )
    }

    fn response(code: &'static str) -> Self {
        Self {
            code,
            stage: "response",
            kind: code,
            retryable_connect: false,
        }
    }
}

fn log_catalog_failure(
    account: &crate::provider::UpstreamAccountView,
    failure: &CatalogFailure,
    started: std::time::Instant,
) {
    // Never log the underlying error: its URL or proxy source can carry secrets.
    tracing::warn!(account_id = %account.id, credential_generation = account.credential_generation,
        stage = failure.stage, failure_kind = failure.kind, error_code = failure.code,
        retryable_connect = failure.retryable_connect,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "upstream model catalog request failed");
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct UpstreamModelsQuery {
    tenant_external_id: Option<String>,
    q: Option<String>,
    #[serde(default = "default_model_limit")]
    limit: i64,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct SyncUpstreamModelsQuery {
    tenant_external_id: Option<String>,
    model: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct DiscoverUpstreamModelQuery {
    tenant_external_id: Option<String>,
    model: String,
}

pub(in crate::api) async fn discover_upstream_model(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<DiscoverUpstreamModelQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:read").await?;
    let tenant = account_tenant(&state, &service, account_id, query.tenant_external_id).await?;
    validate_model_id(&query.model)
        .map_err(|_| AppError::BadRequest("invalid exact model slug".into()))?;
    let (account, credential) = state
        .db
        .upstream_account_with_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    if account.tenant_external_id.as_deref() != Some(tenant.as_str()) {
        return Err(AppError::NotFound);
    }
    if account.driver != "openai-codex" {
        return Err(AppError::BadRequest(
            "exact discovery requires a Codex account".into(),
        ));
    }
    let budget = codex_catalog_budget(&account.config)
        .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?;
    let values = tokio::time::timeout(
        budget.total,
        fetch_codex_models(&state, &account, &credential, true),
    )
    .await
    .unwrap_or(Err("connection_failed"))
    .map_err(|_code| {
        AppError::upstream_with(
            "upstream_unavailable",
            crate::error::ErrorFacts::new().stage("models_discover_upstream_model"),
        )
    })?;
    let matches = values
        .iter()
        .filter(|value| value.get("slug").and_then(Value::as_str) == Some(query.model.as_str()))
        .collect::<Vec<_>>();
    if matches.len() > 1 {
        return Err(AppError::upstream("invalid_response"));
    }
    let metadata = matches.first().copied();
    let configured = state
        .db
        .configured_upstream_model_ids(account_id)
        .await?
        .into_iter()
        .collect();
    let visibility = metadata.map(
        |value| match value.get("visibility").and_then(Value::as_str) {
            Some("list") => "list",
            Some("hide") => "hide",
            None => "missing",
            Some(_) => "unknown",
        },
    );
    let filter_decision = match metadata {
        None => "absent",
        Some(value) if codex_model_is_selected(value, &configured, None) => "included",
        Some(_) => "excluded_visibility",
    };
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "account_id": account_id,
            "credential_generation": account.credential_generation,
            "model": query.model,
            "present": metadata.is_some(),
            "visibility": visibility,
            "filter_decision": filter_decision,
            "metadata_valid": metadata.is_some_and(|value| normalize_codex_model(value).is_ok()),
            "client_version": crate::oauth::managed::codex::CLIENT_VERSION
        })),
    ))
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct AggregateUpstreamModelsQuery {
    tenant_external_id: Option<String>,
    account_ids: Option<String>,
    include_provider_group_ids: Option<String>,
    exclude_provider_group_ids: Option<String>,
    q: Option<String>,
    #[serde(default = "default_model_limit")]
    limit: i64,
}

fn default_model_limit() -> i64 {
    100
}

pub(in crate::api) async fn list_upstream_models(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<UpstreamModelsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service_any(&headers, &state, &["providers:read", "routes:read"]).await?;
    let tenant = account_tenant(&state, &service, account_id, query.tenant_external_id).await?;
    if query
        .q
        .as_ref()
        .is_some_and(|value| value.len() > MAX_MODEL_ID_BYTES)
    {
        return Err(AppError::BadRequest(
            "model search contains too many bytes".into(),
        ));
    }
    Ok(Json(
        state
            .db
            .upstream_model_catalog(account_id, &tenant, query.q.as_deref(), query.limit)
            .await?,
    ))
}

pub(in crate::api) async fn aggregate_upstream_models(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AggregateUpstreamModelsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service_any(&headers, &state, &["providers:read", "routes:read"]).await?;
    let tenant = management_tenant(&service, query.tenant_external_id)?.ok_or_else(|| {
        AppError::BadRequest("tenant_external_id is required for a global service".into())
    })?;
    if query
        .q
        .as_ref()
        .is_some_and(|value| value.len() > MAX_MODEL_ID_BYTES)
    {
        return Err(AppError::BadRequest(
            "model search contains too many bytes".into(),
        ));
    }
    let explicit = parse_uuid_list(query.account_ids.as_deref())?;
    let included = parse_uuid_list(query.include_provider_group_ids.as_deref())?;
    let excluded = parse_uuid_list(query.exclude_provider_group_ids.as_deref())?;
    Ok(Json(
        state
            .db
            .aggregate_upstream_models(
                &tenant,
                &explicit,
                &included,
                &excluded,
                query.q.as_deref(),
                query.limit,
            )
            .await?,
    ))
}

fn parse_uuid_list(value: Option<&str>) -> Result<Vec<Uuid>, AppError> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(Vec::new());
    };
    let values = value
        .split(',')
        .map(|value| {
            value
                .parse::<Uuid>()
                .map_err(|_| AppError::BadRequest("invalid model catalog selection ID".into()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.len() > 100 {
        return Err(AppError::BadRequest(
            "model catalog selection is too large".into(),
        ));
    }
    Ok(values)
}

pub(in crate::api) async fn sync_upstream_models(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<SyncUpstreamModelsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    let state = state.pin_application_plugins().await?;
    let tenant = account_tenant(&state, &service, account_id, query.tenant_external_id).await?;
    Ok(Json(
        sync_account_models_selected(
            &state,
            account_id,
            CatalogScope::Tenant(&tenant),
            None,
            query.model.as_deref(),
        )
        .await?,
    ))
}

/// Explicit opt-in to route ownership; normal/background catalog refresh keeps
/// its historical directory-only route lifecycle semantics.
pub(in crate::api) async fn sync_upstream_models_and_routes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(account_id): Path<Uuid>,
    Query(query): Query<SyncUpstreamModelsQuery>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    if !service.allows("routes:write") {
        return Err(AppError::Forbidden);
    }
    if query.model.is_some() {
        return Err(AppError::BadRequest(
            "exact selection uses models/sync before explicit route creation".into(),
        ));
    }
    let tenant = account_tenant(&state, &service, account_id, query.tenant_external_id).await?;
    let state = state.pin_application_plugins().await?;
    let (account, credential) = state
        .db
        .upstream_account_with_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    if account.tenant_external_id.as_deref() != Some(tenant.as_str()) {
        return Err(AppError::NotFound);
    }
    let generation = account.credential_generation;
    let timeout = if account.driver == "openai-codex" {
        codex_catalog_budget(&account.config)
            .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?
            .total
    } else {
        MODEL_CATALOG_TIMEOUT
    };
    let lease = Uuid::now_v7();
    let claimed = state
        .db
        .claim_upstream_model_catalog_sync_with_timeout(
            account_id,
            &tenant,
            generation,
            lease,
            timeout.as_millis() as u64,
        )
        .await?;
    let mut price_sync = CatalogPriceSyncResult::skipped();
    let routes = if !claimed {
        ManagedModelRouteSyncResult::skipped("sync_in_progress")
    } else {
        let discovery = tokio::time::timeout(
            timeout,
            discover_models(&state, &account, &credential, None, true),
        )
        .await
        .unwrap_or(Err("connection_failed"))
        .and_then(|snapshot| {
            if snapshot.1.is_empty() {
                Err("empty_catalog_protected")
            } else {
                Ok(snapshot)
            }
        });
        match discovery {
            Ok((source, models)) => {
                let replaced = state
                    .db
                    .replace_upstream_model_catalog(
                        account_id, &tenant, generation, lease, source, &models,
                    )
                    .await?;
                if replaced == ReplaceModelCatalogResult::Replaced {
                    let routes = state
                        .db
                        .reconcile_managed_model_routes(account_id, &tenant, generation, &models)
                        .await?;
                    if managed_route_snapshot_is_current(&routes) {
                        price_sync =
                            sync_discovered_model_prices(&state, account_id, &models, None).await;
                    }
                    routes
                } else {
                    ManagedModelRouteSyncResult::skipped("account_or_lease_changed")
                }
            }
            Err(code) => {
                // Preserve the legacy catalog failure vocabulary; the explicit
                // reconcile response carries the more specific protection code.
                let catalog_code = match code {
                    "partial_catalog"
                    | "empty_catalog_protected"
                    | "complete_catalog_unsupported" => "invalid_response",
                    code => code,
                };
                state
                    .db
                    .record_upstream_model_catalog_failure(
                        account_id,
                        &tenant,
                        generation,
                        lease,
                        catalog_code,
                    )
                    .await?;
                ManagedModelRouteSyncResult::skipped(code)
            }
        }
    };
    Ok(Json(ManagedCatalogSyncResult {
        catalog: state
            .db
            .upstream_model_catalog(account_id, &tenant, None, MAX_MODEL_COUNT as i64)
            .await?,
        routes,
        price_sync,
    }))
}

fn managed_route_snapshot_is_current(result: &ManagedModelRouteSyncResult) -> bool {
    !result.warnings.iter().any(|warning| {
        matches!(
            warning.as_str(),
            "account_changed" | "catalog_not_ready" | "catalog_changed"
        )
    })
}

pub(crate) fn trigger_upstream_model_sync(state: AppState, account_id: Uuid) {
    tokio::spawn(async move {
        sync_upstream_models_after_refresh(&state, account_id, None).await;
    });
}

pub(crate) async fn sync_upstream_models_after_refresh(
    state: &AppState,
    account_id: Uuid,
    blocking: Option<&crate::worker::BlockingTasks>,
) {
    let Ok((account, _)) = state
        .db
        .upstream_account_with_credential(account_id, state.config.key_pepper.as_bytes())
        .await
    else {
        return;
    };
    let Some(tenant) = account.tenant_external_id.as_deref() else {
        return;
    };
    let _ = sync_account_models(state, account_id, tenant, blocking).await;
}

async fn account_tenant(
    state: &AppState,
    service: &AuthenticatedService,
    account_id: Uuid,
    requested: Option<String>,
) -> Result<String, AppError> {
    let tenant = state
        .db
        .upstream_account_tenant_external_id(account_id)
        .await?;
    if let Some(requested) = requested {
        require_service_tenant(service, &requested)?;
        if requested != tenant {
            return Err(AppError::NotFound);
        }
    }
    require_service_tenant(service, &tenant)?;
    Ok(tenant)
}

async fn sync_account_models(
    state: &AppState,
    account_id: Uuid,
    tenant_external_id: &str,
    blocking: Option<&crate::worker::BlockingTasks>,
) -> Result<CatalogSyncResult, AppError> {
    sync_account_models_selected(
        state,
        account_id,
        CatalogScope::Tenant(tenant_external_id),
        blocking,
        None,
    )
    .await
}

#[derive(Clone, Copy)]
enum CatalogScope<'a> {
    Tenant(&'a str),
    Scheduled { retry_before: i64 },
}

pub(crate) async fn sync_scheduled_account_models(
    state: &AppState,
    account_id: Uuid,
    retry_before: i64,
    blocking: &crate::worker::BlockingTasks,
) {
    if let Err(error) = sync_account_models_selected(
        state,
        account_id,
        CatalogScope::Scheduled { retry_before },
        Some(blocking),
        None,
    )
    .await
    {
        tracing::warn!(%account_id, error_category = error.diagnostic_category(), "scheduled catalog refresh failed");
    }
}

async fn sync_account_models_selected(
    state: &AppState,
    account_id: Uuid,
    scope: CatalogScope<'_>,
    blocking: Option<&crate::worker::BlockingTasks>,
    selected_model: Option<&str>,
) -> Result<CatalogSyncResult, AppError> {
    let pinned = state.clone().pin_application_plugins().await?;
    let state = &pinned;
    let (account, credential) = state
        .db
        .upstream_account_with_credential(account_id, state.config.key_pepper.as_bytes())
        .await?;
    let tenant_external_id = account
        .tenant_external_id
        .as_deref()
        .ok_or(AppError::NotFound)?;
    let background_price_sync = if matches!(scope, CatalogScope::Tenant(_)) {
        blocking
    } else {
        None
    };
    let scheduled_retry_before = match scope {
        CatalogScope::Tenant(expected) if expected != tenant_external_id => {
            return Err(AppError::NotFound);
        }
        CatalogScope::Tenant(_) => None,
        CatalogScope::Scheduled { retry_before } => {
            if !state
                .providers
                .catalog_refresh_drivers()
                .contains(&account.driver)
            {
                return Err(AppError::NotFound);
            }
            Some(retry_before)
        }
    };
    if account.driver == "http-json" && account.status != "active" {
        return Err(AppError::Conflict(
            "enable this upstream before synchronizing models".into(),
        ));
    }
    if let Some(model) = selected_model {
        validate_model_id(model)
            .map_err(|_| AppError::BadRequest("invalid exact model slug".into()))?;
        if account.driver != "openai-codex" {
            return Err(AppError::BadRequest(
                "exact selection requires a Codex account".into(),
            ));
        }
    }
    let generation = account.credential_generation;
    let catalog_timeout = if account.driver == "openai-codex" {
        codex_catalog_budget(&account.config)
            .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?
            .total
    } else {
        MODEL_CATALOG_TIMEOUT
    };
    let lease_id = Uuid::now_v7();
    if !state
        .db
        .claim_upstream_model_catalog_sync_with_policy(
            account_id,
            tenant_external_id,
            generation,
            lease_id,
            catalog_timeout.as_millis() as u64,
            scheduled_retry_before,
        )
        .await?
    {
        if selected_model.is_some() {
            return Err(AppError::Conflict(
                "model catalog sync is in progress".into(),
            ));
        }
        return Ok(CatalogSyncResult {
            catalog: state
                .db
                .upstream_model_catalog(
                    account_id,
                    tenant_external_id,
                    None,
                    MAX_MODEL_COUNT as i64,
                )
                .await?,
            price_sync: CatalogPriceSyncResult::skipped(),
        });
    }
    let discovery = if selected_model.is_some() {
        tokio::time::timeout(
            catalog_timeout,
            discover_codex_models_selected(state, &account, &credential, true, selected_model),
        )
        .await
        .unwrap_or(Err("connection_failed"))
    } else {
        discover_models(
            state,
            &account,
            &credential,
            blocking,
            account.driver == "openai-codex",
        )
        .await
    };
    let mut price_sync = CatalogPriceSyncResult::skipped();
    match discovery {
        Ok((source_kind, models)) => {
            let replaced = state
                .db
                .replace_upstream_model_catalog(
                    account_id,
                    tenant_external_id,
                    generation,
                    lease_id,
                    source_kind,
                    &models,
                )
                .await?;
            if replaced != ReplaceModelCatalogResult::Replaced {
                return Err(AppError::Conflict(
                    "upstream credential changed while models were synchronizing".into(),
                ));
            }
            // Routing availability commits first. Price-source outages must not
            // undo a confirmed disappearance or turn discovery into a failure.
            // Manual and scheduled refreshes keep their foreground price
            // contract. Only the OAuth worker follow-up detaches pricing from
            // the renewal lane after the directory is durable.
            price_sync = if let Some(blocking) = background_price_sync {
                schedule_discovered_model_prices_background(
                    state.clone(),
                    account_id,
                    models,
                    blocking,
                )
            } else {
                sync_discovered_model_prices(state, account_id, &models, None).await
            };
        }
        Err(code) => {
            let catalog_code = match code {
                "selected_model_not_found" | "partial_catalog" => "invalid_response",
                code => code,
            };
            let replaced = state
                .db
                .record_upstream_model_catalog_failure(
                    account_id,
                    tenant_external_id,
                    generation,
                    lease_id,
                    catalog_code,
                )
                .await?;
            if replaced != ReplaceModelCatalogResult::Replaced {
                return Err(AppError::Conflict(
                    "upstream credential changed while models were synchronizing".into(),
                ));
            }
            if selected_model.is_some() {
                return Err(if code == "selected_model_not_found" {
                    AppError::BadRequest(
                        "selected model is absent from authenticated upstream metadata".into(),
                    )
                } else {
                    AppError::upstream_with(
                        "upstream_unavailable",
                        crate::error::ErrorFacts::new()
                            .stage("models_sync_account_models_selected"),
                    )
                });
            }
        }
    }
    Ok(CatalogSyncResult {
        catalog: state
            .db
            .upstream_model_catalog(account_id, tenant_external_id, None, MAX_MODEL_COUNT as i64)
            .await?,
        price_sync,
    })
}

/// Synchronize only the identities supplied by the just-verified catalog.
///
/// This is a server-owned catalog side effect, not delegated `prices:write`:
/// callers cannot supply a currency, source URL, or price value. The pricing
/// service fixes those to USD and the configured public catalogs and preserves
/// manual prices and last-known prices when a preferred source is unavailable.
async fn sync_discovered_model_prices(
    state: &AppState,
    account_id: Uuid,
    models: &[DiscoveredUpstreamModel],
    reserved_permit: Option<crate::pricing::CatalogModelPriceSyncPermit>,
) -> CatalogPriceSyncResult {
    let price_models = models
        .iter()
        .map(|model| model.model_id.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if price_models.is_empty() {
        return CatalogPriceSyncResult::skipped();
    }
    let sources = crate::pricing::model_price_sources(&state.config);
    match crate::pricing::sync_catalog_model_prices(
        &state.db,
        &state.http,
        price_models,
        &sources,
        state.config.allow_oauth_loopback,
        reserved_permit,
    )
    .await
    {
        Ok(result) => {
            let failed_sources = result
                .source_results
                .into_iter()
                .filter(|source| source.error.is_some())
                .map(|source| source.source)
                .collect::<Vec<_>>();
            CatalogPriceSyncResult {
                status: if failed_sources.is_empty()
                    && result.unmatched.is_empty()
                    && result.candidates.is_empty()
                {
                    "ready"
                } else {
                    "partial"
                },
                currency: "USD",
                imported: result.imported,
                preserved: result.preserved.len(),
                unmatched: result.unmatched.len(),
                ambiguous: result.candidates.len(),
                failed_sources,
                error_code: None,
            }
        }
        Err(error) => {
            tracing::warn!(%account_id, error_category = error.diagnostic_category(),
                "catalog committed but model price synchronization failed");
            CatalogPriceSyncResult {
                status: "error",
                error_code: Some("price_sync_failed"),
                ..CatalogPriceSyncResult::skipped()
            }
        }
    }
}

fn schedule_discovered_model_prices_background(
    state: AppState,
    account_id: Uuid,
    models: Vec<DiscoveredUpstreamModel>,
    blocking: &crate::worker::BlockingTasks,
) -> CatalogPriceSyncResult {
    if models.is_empty() {
        return CatalogPriceSyncResult::skipped();
    }
    let Some(permit) = crate::pricing::try_reserve_catalog_model_price_sync() else {
        tracing::warn!(
            %account_id,
            "catalog committed; model price synchronization is deferred to the scheduled catalog refresh because pricing capacity is occupied"
        );
        return CatalogPriceSyncResult::skipped();
    };
    if !blocking.spawn(async move {
        let _ = sync_discovered_model_prices(&state, account_id, &models, Some(permit)).await;
    }) {
        tracing::warn!(
            %account_id,
            "catalog committed but worker shutdown prevented background model price synchronization"
        );
    }
    CatalogPriceSyncResult::skipped()
}

async fn discover_models(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    blocking: Option<&crate::worker::BlockingTasks>,
    require_complete: bool,
) -> Result<(&'static str, Vec<DiscoveredUpstreamModel>), &'static str> {
    let selected_credential =
        if crate::oauth::authorization_code::supports_managed_transport(credential) {
            Some(
                state
                    .transport_proxy_groups
                    .select_config(
                        account.id,
                        account.credential_generation,
                        credential,
                        &account.config,
                    )
                    .map_err(|_| "transport_selection_unavailable")?
                    .credential,
            )
        } else {
            None
        };
    let credential = selected_credential.as_ref().unwrap_or(credential);
    // Never send a read-only account to the generic compatibility endpoint.
    if state.providers.has_connect_reader(&account.driver)
        || account.driver == crate::oauth::LEGACY_READ_DRIVER
    {
        let (package, rpc) = state
            .providers
            .connect_reader(&account.driver, &account.config)
            .map_err(|_| "model_catalog_plugin_unavailable")?;
        let body = crate::connect_read::unary(
            state,
            credential,
            account,
            crate::connect_read::Method::UsableModels,
        )
        .await?;
        return connect_catalog(
            &state.plugins,
            package,
            &account.driver,
            rpc,
            &body,
            blocking,
        )
        .await;
    }
    if let Some(provider) = state.providers.get(&account.driver)
        && provider.component_adapter.is_none()
        && provider
            .protocols
            .iter()
            .any(|protocol| protocol == "anthropic")
        && !provider
            .request_compatibility
            .anthropic_messages_headers
            .is_empty()
        && let Some(adapter) = &provider.oauth_adapter
        && adapter.flow_kind == crate::provider::OAuthFlowKind::AuthorizationCodePkce
    {
        return discover_anthropic_models(state, account, credential, provider, adapter).await;
    }
    if account.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
        credential
            .validate(unix_millis())
            .map_err(|_| "credential_invalid")?;
        crate::oauth::managed::kimi::validate_credential(credential)
            .map_err(|_| "credential_invalid")?;
        if account.config.get("base_url").and_then(Value::as_str)
            != Some(crate::oauth::managed::kimi::BASE_URL)
        {
            return Err("destination_invalid");
        }
        let plan = state
            .providers
            .bound_forward_plan(&account.driver, &account.config)
            .map_err(|_| "model_catalog_plugin_unavailable")?
            .ok_or("model_catalog_plugin_unavailable")?;
        return Ok(("component", signed_catalog(plan)?));
    }
    let plugins = state.plugins.clone();
    let driver = account.driver.clone();
    let config = account.config.clone();
    let operation = move || plugins.list_provider_models(&driver, &config);
    let plugin_result = run_catalog_operation(blocking, operation)
        .await?
        .map_err(|_| "upstream_unavailable")?;
    if let Some(value) = plugin_result {
        return parse_component_model_catalog(&value, require_complete)
            .map(|models| ("component", models));
    }
    if account.driver == "openai-codex" {
        return discover_codex_models(state, account, credential, require_complete).await;
    }
    if account.driver == crate::provider::antigravity::DRIVER {
        let config = crate::provider::antigravity::Config::from_account(&account.config)
            .map_err(|_| "destination_invalid")?;
        let client = crate::provider::antigravity::NativeClient {
            http: &state.http,
            credential,
            config: &config,
            allow_test_loopback: state.config.allow_oauth_loopback,
        };
        let ids = client
            .list_models()
            .await
            .map_err(|_| "upstream_unavailable")?;
        let models = ids
            .into_iter()
            .filter(|id| id.contains("image"))
            .map(|model_id| DiscoveredUpstreamModel {
                model_id,
                protocol: "generation".into(),
                context_window: None,
                reservation_token_bound: None,
                reservation_bound_source: None,
            })
            .collect();
        return Ok(("antigravity_native", models));
    }
    if !crate::provider::is_openai_compatible_http_driver(&account.driver)
        && !crate::provider::is_new_api_driver(&account.driver)
    {
        return Err("unsupported");
    }
    credential
        .validate(unix_millis())
        .map_err(|_| "credential_invalid")?;
    let base_url = validate_config(&account.config).map_err(|_| "destination_invalid")?;
    let client = network::client_for_config_url(
        &state.http,
        &base_url,
        &account.config,
        credential.proxy(),
        state.config.allow_oauth_loopback,
    )
    .await
    .map_err(|_| "destination_invalid")?;
    let url = if base_url.ends_with("/v1") {
        format!("{base_url}/models")
    } else {
        format!("{base_url}/v1/models")
    };
    let request = credential
        .apply(
            client
                .get(url)
                .header(header::ACCEPT, "application/json")
                .timeout(MODEL_CATALOG_TIMEOUT),
            unix_millis(),
        )
        .map_err(|_| "credential_invalid")?;
    let started = std::time::Instant::now();
    let response = request.send().await.map_err(|error| {
        let failure = CatalogFailure::transport("send", error.is_timeout(), error.is_connect());
        log_catalog_failure(account, &failure, started);
        failure.code
    })?;
    let status = response.status();
    if status.is_redirection() {
        return Err("redirect_rejected");
    }
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return Err(super::rejections::classify_auth_rejection(response).await);
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err("rate_limited");
    }
    if !status.is_success() {
        return Err("upstream_unavailable");
    }
    if require_complete
        && (status == StatusCode::PARTIAL_CONTENT
            || response.headers().contains_key(header::CONTENT_RANGE)
            || response
                .headers()
                .get(header::LINK)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.to_ascii_lowercase().contains("next")))
    {
        return Err("partial_catalog");
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_MODEL_CATALOG_BODY as u64)
    {
        return Err("response_too_large");
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            let failure = CatalogFailure::transport("body", error.is_timeout(), error.is_connect());
            log_catalog_failure(account, &failure, started);
            failure.code
        })?;
        if body.len().saturating_add(chunk.len()) > MAX_MODEL_CATALOG_BODY {
            return Err("response_too_large");
        }
        body.extend_from_slice(&chunk);
    }
    let value: Value = serde_json::from_slice(&body).map_err(|_| "invalid_response")?;
    if require_complete {
        require_complete_catalog(&value)?;
    }
    let data = value.get("data").ok_or("invalid_response")?;
    parse_model_array(data).map(|models| ("openai_v1", models))
}

async fn discover_anthropic_models(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    provider: &crate::provider::ProviderType,
    adapter: &crate::provider::OAuthAdapterContribution,
) -> Result<(&'static str, Vec<DiscoveredUpstreamModel>), &'static str> {
    credential
        .validate(unix_millis())
        .map_err(|_| "credential_invalid")?;
    crate::oauth::authorization_code::validate_installed_contribution(credential, adapter)
        .map_err(|_| "credential_invalid")?;
    super::accounts::validate_provider_config_schema(state, &account.driver, &account.config)
        .map_err(|_| "destination_invalid")?;
    let base_url = validate_config(&account.config).map_err(|_| "destination_invalid")?;
    let endpoint = format!(
        "{}/v1/models",
        base_url.strip_suffix("/v1").unwrap_or(&base_url)
    );
    let client = network::client_for_oauth_url_no_retry(
        &state.http,
        &endpoint,
        credential.proxy(),
        state.config.allow_oauth_loopback,
    )
    .await
    .map_err(|_| "destination_invalid")?;
    let started = std::time::Instant::now();
    let discovery = async {
        let mut models = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors = std::collections::HashSet::new();
        loop {
            let mut url = url::Url::parse(&endpoint).map_err(|_| "destination_invalid")?;
            {
                let mut query = url.query_pairs_mut();
                query.append_pair("limit", "100");
                if let Some(cursor) = cursor.as_deref() {
                    query.append_pair("after_id", cursor);
                }
            }
            let request = credential
                .apply(
                    crate::api::anthropic::apply_declared_request_headers(
                        client
                            .get(url)
                            .header(header::ACCEPT, "application/json")
                            .timeout(MODEL_CATALOG_TIMEOUT),
                        &HeaderMap::new(),
                        &provider.request_compatibility.anthropic_messages_headers,
                    )
                    .map_err(|_| "destination_invalid")?,
                    unix_millis(),
                )
                .map_err(|_| "credential_invalid")?;
            let response = request.send().await.map_err(|error| {
                let failure =
                    CatalogFailure::transport("send", error.is_timeout(), error.is_connect());
                log_catalog_failure(account, &failure, started);
                failure.code
            })?;
            let status = response.status();
            if status.is_redirection() {
                return Err("redirect_rejected");
            }
            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
                return Err("authentication_failed");
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                return Err("rate_limited");
            }
            if !status.is_success() {
                return Err("upstream_unavailable");
            }
            if status == StatusCode::PARTIAL_CONTENT
                || response.headers().contains_key(header::CONTENT_RANGE)
                || response.headers().contains_key(header::LINK)
            {
                return Err("partial_catalog");
            }
            if response
                .content_length()
                .is_some_and(|length| length > MAX_MODEL_CATALOG_BODY as u64)
            {
                return Err("response_too_large");
            }
            let mut body = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|error| {
                    let failure =
                        CatalogFailure::transport("body", error.is_timeout(), error.is_connect());
                    log_catalog_failure(account, &failure, started);
                    failure.code
                })?;
                if body.len().saturating_add(chunk.len()) > MAX_MODEL_CATALOG_BODY {
                    return Err("response_too_large");
                }
                body.extend_from_slice(&chunk);
            }
            let value: Value = serde_json::from_slice(&body).map_err(|_| "invalid_response")?;
            let (page, next) = parse_anthropic_model_page(&value)?;
            if models.len().saturating_add(page.len()) > MAX_MODEL_COUNT {
                return Err("invalid_response");
            }
            models.extend(page);
            match next {
                Some(next) if seen_cursors.insert(next.clone()) => cursor = Some(next),
                Some(_) => return Err("partial_catalog"),
                None => break,
            }
        }
        if models.is_empty() {
            return Err("empty_catalog_protected");
        }
        parse_discovered_models(models).map(|models| ("anthropic_models", models))
    };
    tokio::time::timeout(MODEL_CATALOG_TIMEOUT, discovery)
        .await
        .unwrap_or(Err("connection_failed"))
}

fn parse_anthropic_model_page(
    value: &Value,
) -> Result<(Vec<DiscoveredUpstreamModel>, Option<String>), &'static str> {
    if value.get("error").is_some() {
        return Err("partial_catalog");
    }
    let data = value
        .get("data")
        .and_then(Value::as_array)
        .ok_or("invalid_response")?;
    let has_more = value
        .get("has_more")
        .and_then(Value::as_bool)
        .ok_or("partial_catalog")?;
    if data.len() > MAX_MODEL_COUNT {
        return Err("invalid_response");
    }
    let models = data
        .iter()
        .map(|item| {
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .ok_or("invalid_response")?;
            validate_model_id(id)?;
            Ok(DiscoveredUpstreamModel {
                model_id: id.to_owned(),
                protocol: "anthropic".to_owned(),
                context_window: None,
                reservation_token_bound: None,
                reservation_bound_source: None,
            })
        })
        .collect::<Result<Vec<_>, &'static str>>()?;
    let next = if has_more {
        let last_id = value
            .get("last_id")
            .and_then(Value::as_str)
            .ok_or("partial_catalog")?;
        if models.last().is_none_or(|model| model.model_id != last_id) {
            return Err("partial_catalog");
        }
        Some(last_id.to_owned())
    } else {
        None
    };
    Ok((models, next))
}

async fn discover_codex_models(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    require_complete: bool,
) -> Result<(&'static str, Vec<DiscoveredUpstreamModel>), &'static str> {
    discover_codex_models_selected(state, account, credential, require_complete, None).await
}

async fn fetch_codex_models(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    require_complete: bool,
) -> Result<Vec<Value>, &'static str> {
    let base_url = validate_config(&account.config).map_err(|_| "destination_invalid")?;
    let url = format!(
        "{}/models?client_version={}",
        base_url.trim_end_matches('/'),
        crate::oauth::managed::codex::CLIENT_VERSION,
    );
    let value = codex_catalog_response(
        state,
        account,
        credential,
        require_complete,
        |credential, generation| {
            let client = state
                .codex_clients
                .account_transport_snapshot(account, credential, generation)?;
            let account_id = crate::oauth::managed::codex::account_header_value(credential)
                .map_err(|_| "credential_invalid")?;
            let (credential_header, credential_value) = credential
                .request_header(unix_millis())
                .map_err(|_| "credential_invalid")?
                .ok_or("credential_invalid")?;
            let request = client
                .get(&url)
                .header(credential_header, credential_value)
                .header(header::ACCEPT, "application/json")
                .header(header::ACCEPT_ENCODING, "identity")
                .header(header::USER_AGENT, crate::oauth::managed::codex::USER_AGENT)
                .header("originator", crate::oauth::managed::codex::ORIGINATOR)
                .header("chatgpt-account-id", account_id);
            Ok(request)
        },
    )
    .await?;
    if require_complete {
        require_complete_catalog(&value)?;
    }
    let values = value
        .get("models")
        .and_then(Value::as_array)
        .ok_or("invalid_response")?;
    if values.len() > MAX_MODEL_COUNT {
        return Err("invalid_response");
    }
    Ok(values.clone())
}

async fn codex_catalog_response(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    require_complete: bool,
    mut build_request: impl FnMut(
        &UpstreamCredential,
        i64,
    ) -> Result<reqwest::RequestBuilder, &'static str>,
) -> Result<Value, &'static str> {
    let policy =
        crate::provider::CodexTransportPolicy::parse(account.config.get("transport_policy"))?;
    let budget = codex_catalog_budget(&account.config)?;
    let deadline = tokio::time::Instant::now() + budget.total;
    let retry_delay = Duration::from_millis(policy.connect_retry_delay_millis);
    let base_url = validate_config(&account.config).map_err(|_| "destination_invalid")?;
    let started = std::time::Instant::now();
    tracing::info!(account_id = %account.id, credential_generation = account.credential_generation,
        transport = "codex_account_client", total_timeout_ms = budget.total.as_millis() as u64,
        read_timeout_ms = budget.read.as_millis() as u64,
        "upstream model catalog request started");
    let mut attempted = Vec::with_capacity(4);
    for connect_attempt in 1..=policy.connect_attempts {
        if tokio::time::Instant::now() >= deadline {
            return Err("connection_failed");
        }
        let selection = state
            .transport_proxy_groups
            .select_config(
                account.id,
                account.credential_generation,
                credential,
                &account.config,
            )
            .map_err(|_| "transport_selection_unavailable")?;
        if let Some(member) = selection.member() {
            if attempted.contains(&member) {
                return Err("connection_failed");
            }
            attempted.push(member);
        }
        selection
            .credential
            .validate(unix_millis())
            .map_err(|_| "credential_invalid")?;
        tokio::time::timeout_at(
            deadline,
            network::validate_codex_transport(
                &base_url,
                &account.config,
                selection.credential.proxy(),
                state.config.codex_test_loopback,
            ),
        )
        .await
        .map_err(|_| "connection_failed")?
        .map_err(|_| "destination_invalid")?;
        let request = build_request(&selection.credential, selection.generation)?;
        let failure = match bounded_json_response(request, budget, deadline, require_complete).await
        {
            Ok(value) => return Ok(value),
            Err(failure) => failure,
        };
        log_catalog_failure(account, &failure, started);
        if !failure.retryable_connect || selection.member().is_none() {
            return Err(failure.code);
        }
        selection
            .advance_after_connect_failure(&attempted)
            .map_err(|_| "transport_selection_unavailable")?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if connect_attempt == policy.connect_attempts || retry_delay >= remaining {
            return Err(failure.code);
        }
        tokio::time::sleep(retry_delay).await;
    }
    Err("connection_failed")
}

async fn discover_codex_models_selected(
    state: &AppState,
    account: &crate::provider::UpstreamAccountView,
    credential: &UpstreamCredential,
    require_complete: bool,
    selected_model: Option<&str>,
) -> Result<(&'static str, Vec<DiscoveredUpstreamModel>), &'static str> {
    let values = fetch_codex_models(state, account, credential, require_complete).await?;
    if let Some(selected) = selected_model
        && !values
            .iter()
            .any(|value| value.get("slug").and_then(Value::as_str) == Some(selected))
    {
        return Err("selected_model_not_found");
    }
    let configured_models = state
        .db
        .configured_upstream_model_ids(account.id)
        .await
        .map_err(|_| "upstream_unavailable")?
        .into_iter()
        .collect();
    let normalized = values
        .iter()
        .filter(|value| codex_model_is_selected(value, &configured_models, selected_model))
        .map(normalize_codex_model)
        .collect::<Result<Vec<_>, &'static str>>()?;
    if normalized.is_empty() {
        return Err("codex_no_trusted_models");
    }
    parse_discovered_models(normalized).map(|models| ("codex_models", models))
}

fn codex_model_is_selected(
    value: &Value,
    configured_models: &HashSet<String>,
    selected_model: Option<&str>,
) -> bool {
    value.get("visibility").and_then(Value::as_str) == Some("list")
        || value
            .get("slug")
            .and_then(Value::as_str)
            .is_some_and(|slug| selected_model == Some(slug) || configured_models.contains(slug))
}

fn normalize_codex_model(value: &Value) -> Result<DiscoveredUpstreamModel, &'static str> {
    let id = value
        .get("slug")
        .and_then(Value::as_str)
        .ok_or("invalid_response")?;
    validate_model_id(id)?;
    let context_window = value
        .get("context_window")
        .and_then(Value::as_i64)
        .filter(|limit| (1..=10_000_000).contains(limit))
        .ok_or("invalid_response")?;
    Ok(DiscoveredUpstreamModel {
        model_id: id.to_owned(),
        protocol: "openai".to_owned(),
        context_window: Some(context_window),
        // Codex does not publish an output maximum. The authenticated
        // total context window is stored as a conservative reservation
        // bound because output cannot exceed total context.
        reservation_token_bound: Some(context_window),
        reservation_bound_source: Some("mtc_context_window_bound".to_owned()),
    })
}

async fn bounded_json_response(
    request: reqwest::RequestBuilder,
    budget: CatalogBudget,
    deadline: tokio::time::Instant,
    require_complete: bool,
) -> Result<Value, CatalogFailure> {
    if tokio::time::Instant::now() >= deadline {
        return Err(CatalogFailure::transport("send", true, false));
    }
    let response = tokio::time::timeout_at(deadline, request.send())
        .await
        .map_err(|_| CatalogFailure::transport("send", true, false))?
        .map_err(CatalogFailure::send)?;
    let status = response.status();
    if status.is_redirection() {
        return Err(CatalogFailure::response("redirect_rejected"));
    }
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return Err(CatalogFailure::response("authentication_failed"));
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(CatalogFailure::response("rate_limited"));
    }
    if !status.is_success() {
        return Err(CatalogFailure::response("upstream_unavailable"));
    }
    if require_complete
        && (status == StatusCode::PARTIAL_CONTENT
            || response.headers().contains_key(header::CONTENT_RANGE)
            || response
                .headers()
                .get(header::LINK)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.to_ascii_lowercase().contains("next")))
    {
        return Err(CatalogFailure::response("partial_catalog"));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_MODEL_CATALOG_BODY as u64)
    {
        return Err(CatalogFailure::response("response_too_large"));
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    loop {
        let read_deadline = deadline.min(tokio::time::Instant::now() + budget.read);
        let chunk = tokio::time::timeout_at(read_deadline, stream.next())
            .await
            .map_err(|_| CatalogFailure::transport("body", true, false))?;
        let Some(chunk) = chunk else {
            break;
        };
        let chunk = chunk.map_err(|error| {
            CatalogFailure::transport("body", error.is_timeout(), error.is_connect())
        })?;
        if body.len().saturating_add(chunk.len()) > MAX_MODEL_CATALOG_BODY {
            return Err(CatalogFailure::response("response_too_large"));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| CatalogFailure::response("invalid_response"))
}

// We do not follow provider-supplied pagination URLs. A page is not a full
// snapshot and therefore cannot authorize additions or disappearance updates.
fn require_complete_catalog(value: &Value) -> Result<(), &'static str> {
    if value.get("error").is_some_and(|error| !error.is_null())
        || value.get("errors").is_some_and(|errors| {
            !errors.is_null() && errors.as_array().is_none_or(|errors| !errors.is_empty())
        })
        || value
            .get("success")
            .is_some_and(|success| success != &Value::Bool(true))
    {
        return Err("partial_catalog");
    }
    let count = value
        .get("data")
        .or_else(|| value.get("models"))
        .and_then(Value::as_array)
        .map(Vec::len);
    for object in [Some(value), value.get("pagination"), value.get("meta")]
        .into_iter()
        .flatten()
    {
        let total = object
            .get("total")
            .or_else(|| object.get("total_count"))
            .and_then(Value::as_u64);
        if count
            .zip(total)
            .is_some_and(|(count, total)| total != count as u64)
        {
            return Err("partial_catalog");
        }
        if ["has_more", "hasMore", "partial", "truncated"]
            .iter()
            .any(|key| {
                object
                    .get(key)
                    .is_some_and(|value| value != &Value::Bool(false) && !value.is_null())
            })
            || [
                "next",
                "next_page",
                "next_cursor",
                "next_page_token",
                "continuation_token",
            ]
            .iter()
            .any(|key| {
                object.get(key).is_some_and(|value| {
                    !value.is_null()
                        && value != &Value::String(String::new())
                        && value != &Value::Bool(false)
                })
            })
            || object
                .get("complete")
                .is_some_and(|value| value != &Value::Bool(true))
        {
            return Err("partial_catalog");
        }
    }
    if value
        .get("links")
        .and_then(|links| links.get("next"))
        .is_some_and(|next| !next.is_null() && next.as_str() != Some(""))
    {
        return Err("partial_catalog");
    }
    Ok(())
}

async fn run_catalog_operation<T: Send + 'static>(
    blocking: Option<&crate::worker::BlockingTasks>,
    operation: impl FnOnce() -> T + Send + 'static,
) -> Result<T, &'static str> {
    match blocking {
        Some(tasks) => tasks.run(operation).await.ok_or("upstream_unavailable"),
        None => tokio::task::spawn_blocking(operation)
            .await
            .map_err(|_| "upstream_unavailable"),
    }
}

async fn connect_catalog(
    plugins: &crate::plugin::PluginRuntime,
    package: &str,
    driver: &str,
    rpc: &crate::plugin::upstream_read::ConnectRead,
    body: &[u8],
    blocking: Option<&crate::worker::BlockingTasks>,
) -> Result<(&'static str, Vec<DiscoveredUpstreamModel>), &'static str> {
    let ids = crate::connect_read::models::project_public_ids(
        body,
        rpc.fields.models,
        rpc.fields.model_id,
    )?;
    let plugins = plugins.clone();
    let package = package.to_owned();
    let driver = driver.to_owned();
    let protocol = rpc.protocol.clone();
    let models = run_catalog_operation(blocking, move || {
        let order = plugins.decode_model_catalog(&package, &driver, &ids)?;
        collect_public_catalog(ids, order, &protocol)
    })
    .await??;
    Ok(("component", models))
}

fn public_catalog_model(model_id: String, protocol: &str) -> DiscoveredUpstreamModel {
    DiscoveredUpstreamModel {
        model_id,
        protocol: protocol.into(),
        context_window: None,
        reservation_token_bound: None,
        reservation_bound_source: None,
    }
}

fn collect_public_catalog(
    ids: Vec<String>,
    order: Vec<u32>,
    protocol: &str,
) -> Result<Vec<DiscoveredUpstreamModel>, &'static str> {
    let mut remaining: HashSet<&str> = ids.iter().map(String::as_str).collect();
    let mut models = Vec::with_capacity(order.len());
    for index in order {
        let id = ids.get(index as usize).ok_or("invalid_response")?;
        if models
            .last()
            .is_some_and(|last: &DiscoveredUpstreamModel| last.model_id.as_str() >= id.as_str())
            || !remaining.remove(id.as_str())
        {
            return Err("invalid_response");
        }
        models.push(public_catalog_model(id.clone(), protocol));
    }
    if !remaining.is_empty() {
        return Err("invalid_response");
    }
    Ok(models)
}

fn parse_component_model_catalog(
    value: &Value,
    require_complete: bool,
) -> Result<Vec<DiscoveredUpstreamModel>, &'static str> {
    // The current plugin ABI exposes only a bare array, with no versioned
    // completeness/continuation contract. Preserve refresh-only support, but
    // never use an unverifiable component snapshot for managed route changes.
    if require_complete {
        return Err("complete_catalog_unsupported");
    }
    parse_model_array(value)
}

fn parse_model_array(value: &Value) -> Result<Vec<DiscoveredUpstreamModel>, &'static str> {
    if serde_json::to_vec(value)
        .map_err(|_| "invalid_response")?
        .len()
        > MAX_MODEL_CATALOG_BODY
    {
        return Err("response_too_large");
    }
    let values = value.as_array().ok_or("invalid_response")?;
    if values.len() > MAX_MODEL_COUNT {
        return Err("invalid_response");
    }
    let mut parsed = BTreeMap::<(String, String), Option<i64>>::new();
    for value in values {
        let (id, protocol, context_window) = match value {
            Value::String(id) => (id.as_str(), "any", None),
            Value::Object(object) => {
                let id = object
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or("invalid_response")?;
                let protocol = object
                    .get("protocol")
                    .and_then(Value::as_str)
                    .unwrap_or("any");
                let context_window = object.get("context_window").and_then(Value::as_i64);
                (id, protocol, context_window)
            }
            _ => return Err("invalid_response"),
        };
        validate_model_id(id)?;
        if protocol.is_empty()
            || protocol.len() > 64
            || !protocol.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b'.')
            })
            || context_window.is_some_and(|limit| !(1..=10_000_000).contains(&limit))
        {
            return Err("invalid_response");
        }
        let key = (id.to_owned(), protocol.to_owned());
        if parsed
            .insert(key, context_window)
            .is_some_and(|previous| previous != context_window)
        {
            return Err("invalid_response");
        }
    }
    Ok(parsed
        .into_iter()
        .map(
            |((model_id, protocol), context_window)| DiscoveredUpstreamModel {
                model_id,
                protocol,
                context_window,
                reservation_token_bound: None,
                reservation_bound_source: None,
            },
        )
        .collect())
}

fn parse_discovered_models(
    models: Vec<DiscoveredUpstreamModel>,
) -> Result<Vec<DiscoveredUpstreamModel>, &'static str> {
    if models.len() > MAX_MODEL_COUNT {
        return Err("invalid_response");
    }
    let mut parsed = BTreeMap::new();
    for model in models {
        validate_model_id(&model.model_id)?;
        if model.protocol.is_empty()
            || model.protocol.len() > 64
            || !model.protocol.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b'.')
            })
            || model
                .context_window
                .is_some_and(|limit| !(1..=10_000_000).contains(&limit))
            || model
                .reservation_token_bound
                .is_some_and(|limit| !(1..=10_000_000).contains(&limit))
            || model
                .reservation_bound_source
                .as_deref()
                .is_some_and(|source| {
                    source != "mtc_context_window_bound" && source != "administrator_override"
                })
        {
            return Err("invalid_response");
        }
        let key = (model.model_id.clone(), model.protocol.clone());
        if parsed.insert(key, model).is_some() {
            return Err("invalid_response");
        }
    }
    Ok(parsed.into_values().collect())
}

fn signed_catalog(
    plan: &crate::plugin::provider_forward::ProviderForwardPlan,
) -> Result<Vec<DiscoveredUpstreamModel>, &'static str> {
    let entries = plan
        .model_catalog
        .as_deref()
        .ok_or("model_catalog_plugin_unavailable")?;
    Ok(entries
        .iter()
        .flat_map(|entry| {
            ["openai", "anthropic"].map(|protocol| DiscoveredUpstreamModel {
                model_id: entry.id.clone(),
                protocol: protocol.into(),
                context_window: Some(entry.context_window),
                reservation_token_bound: Some(entry.max_output_tokens),
                reservation_bound_source: Some("provider_max_output_tokens".into()),
            })
        })
        .collect())
}

fn validate_model_id(id: &str) -> Result<(), &'static str> {
    if id.is_empty()
        || id.len() > MAX_MODEL_ID_BYTES
        || id.trim() != id
        || id.chars().any(char::is_control)
    {
        return Err("invalid_response");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn signed_catalog_only_publishes_valid_bound_entries() {
        let compile = |items: Value| {
            serde_json::from_value::<crate::plugin::provider_forward::ProviderForwardContribution>(
                serde_json::json!({
                    "api_version":"provider-forward-v1","provider_id":"kimi-oauth","method":"post",
                    "decision":"forward","path":"host","headers":{},"model_catalog":items
                }),
            )
            .unwrap()
            .compile()
        };
        let entry =
            serde_json::json!({"id":"fixture-new","context_window":8192,"max_output_tokens":3072});
        let plan = compile(serde_json::json!([entry])).unwrap();
        let models = signed_catalog(&plan).unwrap();
        assert_eq!(models.len(), 2);
        for (model, protocol) in models.iter().zip(["openai", "anthropic"]) {
            assert_eq!(model.protocol, protocol);
            assert_eq!(model.model_id, "fixture-new");
            assert_eq!(model.context_window, Some(8192));
            assert_eq!(model.reservation_token_bound, Some(3072));
        }
        assert!(compile(serde_json::json!([])).is_err());
        assert!(compile(serde_json::json!([entry, entry])).is_err());
        assert!(
            compile(serde_json::json!([{"id":"bad","context_window":1,"max_output_tokens":2}]))
                .is_err()
        );
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    #[tokio::test]
    #[ignore = "requires the external Cursor component built by the example repository"]
    async fn cursor_catalog_external_component_fields() {
        check_cursor_reader(false).await;
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    #[tokio::test]
    #[ignore = "requires the Cursor quota component built by the example repository"]
    async fn cursor_read_external_component_and_quota() {
        check_cursor_reader(true).await;
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    async fn check_cursor_reader(with_quota: bool) {
        use crate::plugin::{
            application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
            lifecycle::{PluginGrant, manifest_digest},
        };
        let path = std::env::var("MTC_CURSOR_READ_PACKAGE").expect("external component path");
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::initialize(crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("cursor-catalog.db").display()
        )))
        .await
        .unwrap();
        let root = directory.path().join("mtc-cursor-read");
        std::fs::create_dir(&root).unwrap();
        for name in ["plugin.json", "plugin.wasm"] {
            std::fs::copy(std::path::Path::new(&path).join(name), root.join(name)).unwrap();
        }
        if !with_quota {
            let path = root.join("plugin.json");
            let original = std::fs::read(&path).unwrap();
            let mut manifest: Value = serde_json::from_slice(&original).unwrap();
            manifest["contributions"]["upstream_read"]["operations"] =
                json!(["model_catalog", "period_usage"]);
            std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
            assert!(crate::plugin::PluginRuntime::load(root.to_str(), state.db.clone()).is_err());
            std::fs::write(&path, original).unwrap();
        }
        let digest = format!("sha256:{}", "a".repeat(64));
        std::fs::write(
            root.join(".mtc-oci-install.json"),
            serde_json::to_vec(&json!({
                "format_version":1, "source":"ghcr.io/memeloop-online/mtc-cursor-read", "digest":digest,
                "signature_policy":"cosign-public-key"
            }))
            .unwrap(),
        )
        .unwrap();
        let plugins = crate::plugin::PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
        let driver = "cursor";
        let unbound = json!({"base_url":"https://api2.cursor.sh","network_scope":"public","reservation_token_bounds":{}});
        let mut config = unbound.clone();
        config["model_catalog_binding"] =
            json!({"package_id":"mtc-cursor-read","package_digest":digest});
        assert!(!state.providers.is_public(driver));
        assert!(plugins.provider_types().is_empty());
        assert!(state.providers.connect_reader(driver, &unbound).is_err());
        assert!(
            state
                .providers
                .bound_model_catalog(driver, &config)
                .is_err()
        );
        let manifest = plugins.manifests().pop().unwrap();
        let grant = PluginGrant {
            version: manifest.version.clone(),
            capabilities: Vec::new(),
            manifest_digest: manifest_digest(&manifest).unwrap(),
            identity: plugins.package_identities().remove(&manifest.id).unwrap(),
        };
        let inventory = BTreeMap::from([(
            "cursor".into(),
            PreinstalledInventory {
                root,
                grants: BTreeMap::from([(manifest.id, vec![grant])]),
            },
        )]);
        let cold = || {
            std::sync::Arc::new(
                ApplicationPlugins::new(state.db.clone(), inventory.clone(), &state.plugins)
                    .unwrap(),
            )
        };
        cold()
            .publish(
                PublishApplicationPlugin {
                    inventory_id: "cursor".into(),
                    expected_revision: 0,
                },
                "cursor-catalog-binding",
            )
            .await
            .unwrap();
        let snapshot = cold().request_snapshot().await.unwrap().unwrap();
        let pinned = state.clone().with_pinned_application_plugins(snapshot);
        let providers = &pinned.providers;
        let plugins = &pinned.plugins;
        assert!(providers.bound_model_catalog("other", &config).is_err());
        let pin = providers
            .bound_model_catalog(driver, &config)
            .unwrap()
            .unwrap();
        assert_eq!(pin, "mtc-cursor-read");
        assert_eq!(providers.is_public(driver), with_quota);
        let fields = crate::plugin::upstream_read::Evidence {
            period_end: None,
            plan_end: Some(1_800_000_123_456),
            amounts: vec![(2, 20), (5, 80)],
            percentages: vec![(12, 0.0)],
        };
        if !with_quota {
            assert!(providers.connect_reader(driver, &config).is_err());
            assert!(plugins.decode_period_usage(pin, driver, &fields).is_err());
            assert_eq!(
                plugins.decode_model_catalog(pin, driver, &["z".into(), "a".into()]),
                Ok(vec![1, 0])
            );
            return;
        }
        let (package, rpc) = providers.connect_reader(driver, &config).unwrap();
        assert_eq!(package, pin);
        let source = crate::oauth::PollingSource::resolve(providers, driver).unwrap();
        assert_eq!(source.mapping.config, unbound);
        let adapter = providers
            .get(driver)
            .unwrap()
            .oauth_adapter
            .as_ref()
            .unwrap();
        assert_eq!(source.refresh_url, adapter.refresh_url);
        let wire = crate::oauth::PollingRecipe::bound(
            providers,
            driver,
            &config,
            driver,
            &source.refresh_url,
            Some(&adapter.poll_url),
        )
        .unwrap();
        assert_eq!(wire, crate::oauth::PollingRecipe::fixture());
        assert!(
            crate::oauth::PollingRecipe::bound(
                providers,
                driver,
                &config,
                driver,
                "https://changed.invalid/refresh",
                None
            )
            .is_err()
        );
        let started = crate::oauth::start_polling_login(
            &pinned.db,
            crate::oauth::StartPollingLogin {
                application_plugin_revision: pinned.application_plugin_revision(),
                tenant_external_id: "polling-tenant".into(),
                account_name: "existing".into(),
                provider_driver: driver.into(),
                provider_config: config.clone(),
                endpoints: crate::oauth::PollingEndpoints {
                    login_url: adapter.login_url.clone(),
                    poll_url: adapter.poll_url.clone(),
                    refresh_url: adapter.refresh_url.clone(),
                },
                oauth_driver: driver.into(),
                proxy_url: None,
                reauthorize: None,
            },
            None,
            &wire,
            unix_millis(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(started.driver, driver);
        let login = url::Url::parse(&started.login_url).unwrap();
        let query = login.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(query["mode"], "login");
        assert_eq!(query["redirectTarget"], "cli");
        assert!(query.contains_key("challenge") && query.contains_key("uuid"));
        assert!(!query.contains_key("verifier"));
        use base64::Engine as _;
        let jwt = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let store = json!({
            "accessToken":format!("{}.{}.fixture",jwt.encode(br#"{"alg":"RS256"}"#),jwt.encode(br#"{"sub":"existing","exp":42}"#)),
            "refreshToken":"fixture-refresh-secret", "accountId":"untrusted-display-field"
        });
        let imported =
            crate::oauth::credential_from_auth_store(&source.mapping, &store, None).unwrap();
        assert_eq!(
            crate::oauth::polling_account_id(&imported).unwrap(),
            "existing"
        );
        assert_eq!(imported.expires_at(), Some(42_000));
        super::super::polling_import::verify_source_upgrade(&state, &pinned, store).await;
        assert_eq!(providers.connect_reader(driver, &unbound).unwrap().0, pin);
        assert!(
            providers
                .connect_reader(driver, &json!({"base_url":"https://other.invalid"}))
                .is_err()
        );
        let provider = providers.get(driver).unwrap();
        crate::schema::validate_instance(&provider.config_schema, &unbound).unwrap();
        crate::schema::validate_instance(&provider.config_schema, &config).unwrap();
        let usage = plugins
            .decode_period_usage(package, driver, &fields)
            .unwrap();
        assert_eq!(usage.reset_at, Some(1_800_000_123_456));
        assert_eq!(usage.windows.len(), 2);
        assert!(matches!(
            usage.windows[0].basis,
            crate::plugin::upstream_read::Source::Ratio((2, 5))
        ));
        assert!(matches!(
            usage.windows[1].basis,
            crate::plugin::upstream_read::Source::Reported(12)
        ));
        let body = [
            10, 3, 10, 1, b'z', 10, 6, 10, 1, b'a', 66, 1, b'k', 10, 3, 10, 1, b'z',
        ];
        let ids = crate::connect_read::models::project_public_ids(
            &body,
            rpc.fields.models,
            rpc.fields.model_id,
        )
        .unwrap();
        let (source, models) = connect_catalog(plugins, package, driver, rpc, &body, None)
            .await
            .unwrap();
        assert_eq!(source, "component");
        assert!(models.iter().all(|model| model.protocol == "cursor_agent"));
        config["model_catalog_binding"]["package_digest"] =
            json!(format!("sha256:{}", "b".repeat(64)));
        assert!(providers.connect_reader(driver, &config).is_err());
        assert_eq!(
            models
                .iter()
                .map(|model| model.model_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "z"]
        );
        for invalid in [vec![0], vec![0, 1], vec![1, 0, 2], vec![99]] {
            assert!(collect_public_catalog(ids.clone(), invalid, &rpc.protocol).is_err());
        }
    }

    #[test]
    fn managed_pricing_requires_the_reconciled_catalog_to_remain_current() {
        for warning in ["account_changed", "catalog_not_ready", "catalog_changed"] {
            assert!(!managed_route_snapshot_is_current(
                &ManagedModelRouteSyncResult::skipped(warning)
            ));
        }
        let result = ManagedModelRouteSyncResult {
            warnings: vec![
                "operator_route_preserved".into(),
                "unsupported_route_model_or_protocol".into(),
            ],
            ..ManagedModelRouteSyncResult::default()
        };
        assert!(managed_route_snapshot_is_current(&result));
    }

    #[tokio::test]
    async fn codex_background_and_manual_refresh_preserve_availability_on_partial_catalogs() {
        use sqlx::Connection;
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("partial-catalog.db").display()
        ));
        config.pricing_models_dev_url = format!("{}/prices-models-dev", server.uri());
        config.pricing_litellm_url = format!("{}/prices-litellm", server.uri());
        config.pricing_openrouter_url = format!("{}/prices-openrouter", server.uri());
        let state = AppState::initialize(config).await.unwrap();
        let tenant = "partial-catalog";
        let account = state
            .db
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "partial-catalog".into(),
                    driver: "openai-codex".into(),
                    config: json!({"base_url": server.uri(), "network_scope": "public"}),
                    credential: UpstreamCredential::OAuth {
                        access_token: "catalog-test-access".into(),
                        refresh_token: None,
                        expires_at: None,
                        header: "authorization".into(),
                        prefix: "Bearer ".into(),
                        adapter_state: Some(json!({
                            "schema": "openai-codex-oauth-v1",
                            "account_id": "catalog-test-account",
                            "refresh_binding": {
                                "package_id": "synthetic-codex",
                                "package_digest": format!("sha256:{}", "a".repeat(64)),
                                "recipe_id": "codex-refresh-v1",
                                "account_id": "catalog-test-account"
                            }
                        })),
                        proxy_url: None,
                        proxy_network_scope: None,
                    },
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let metadata =
            |model: &str| json!({"slug": model, "visibility": "list", "context_window": 272000});
        for names in [vec!["previously-removed"], vec!["keep", "retain"]] {
            let lease = Uuid::now_v7();
            assert!(
                state
                    .db
                    .claim_upstream_model_catalog_sync(account.id, tenant, 1, lease)
                    .await
                    .unwrap()
            );
            let models = names
                .into_iter()
                .map(|name| normalize_codex_model(&metadata(name)).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                state
                    .db
                    .replace_upstream_model_catalog(
                        account.id,
                        tenant,
                        1,
                        lease,
                        "codex_models",
                        &models,
                    )
                    .await
                    .unwrap(),
                ReplaceModelCatalogResult::Replaced
            );
        }
        for model in ["keep", "retain"] {
            state
                .db
                .create_model_route(crate::db::CreateModelRouteInput {
                    tenant_external_id: tenant.into(),
                    public_model: model.into(),
                    upstream_account_id: account.id,
                    upstream_model: model.into(),
                    protocol: "openai".into(),
                    priority: 0,
                })
                .await
                .unwrap();
        }
        let before = state
            .db
            .upstream_model_catalog(account.id, tenant, None, 100)
            .await
            .unwrap();
        let (account_before, _) = state
            .db
            .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        let mut observer = sqlx::AnyConnection::connect(&state.config.database_url)
            .await
            .unwrap();
        let snapshot_before: String = sqlx::query_scalar(
            "SELECT current_snapshot_id FROM upstream_model_catalog_state WHERE upstream_account_id=$1",
        )
        .bind(account.id.to_string())
        .fetch_one(&mut observer)
        .await
        .unwrap();
        let partial = json!({"models": [metadata("keep")]});
        let responses = [
            ResponseTemplate::new(206).set_body_json(partial.clone()),
            ResponseTemplate::new(200)
                .insert_header("Content-Range", "models 0-0/2")
                .set_body_json(partial.clone()),
            ResponseTemplate::new(200)
                .insert_header("Link", "</models?page=2>; rel=\"next\"")
                .set_body_json(partial.clone()),
            ResponseTemplate::new(200)
                .set_body_json(json!({"models": [metadata("keep")], "has_more": true})),
            ResponseTemplate::new(200).set_body_json(json!({
                "models": [metadata("keep")], "pagination": {"next_page_token": "next"}
            })),
            ResponseTemplate::new(200)
                .set_body_json(json!({"models": [metadata("keep")], "total": 2})),
            ResponseTemplate::new(200)
                .set_body_json(json!({"models": [metadata("keep")], "truncated": true})),
            ResponseTemplate::new(200).set_body_json(json!({
                "models": [metadata("keep")], "error": {"message": "incomplete"}
            })),
        ];
        for response in responses {
            for background in [false, true] {
                server.reset().await;
                Mock::given(path("/models"))
                    .respond_with(response.clone())
                    .expect(1)
                    .mount(&server)
                    .await;
                if background {
                    sync_upstream_models_after_refresh(&state, account.id, None).await;
                } else {
                    let result = sync_account_models(&state, account.id, tenant, None)
                        .await
                        .unwrap();
                    assert_eq!(result.price_sync.status, "skipped");
                }
                let after = state
                    .db
                    .upstream_model_catalog(account.id, tenant, None, 100)
                    .await
                    .unwrap();
                assert_eq!(after.status, "stale");
                assert_eq!(after.error_code.as_deref(), Some("invalid_response"));
                assert_eq!(after.last_success_at, before.last_success_at);
                assert_eq!(after.expires_at, before.expires_at);
                assert_eq!(
                    serde_json::to_value(&after.models).unwrap(),
                    serde_json::to_value(&before.models).unwrap()
                );
                assert_eq!(
                    serde_json::to_value(&after.disabled_models).unwrap(),
                    serde_json::to_value(&before.disabled_models).unwrap()
                );
                let (snapshot, lease, expires): (String, Option<String>, Option<i64>) =
                    sqlx::query_as("SELECT current_snapshot_id, sync_lease_id, sync_lease_expires_at FROM upstream_model_catalog_state WHERE upstream_account_id=$1")
                        .bind(account.id.to_string()).fetch_one(&mut observer).await.unwrap();
                assert_eq!(snapshot, snapshot_before);
                assert_eq!((lease, expires), (None, None));
                let eligible: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM model_route_eligible_upstream_accounts WHERE upstream_account_id=$1",
                )
                .bind(account.id.to_string())
                .fetch_one(&mut observer)
                .await
                .unwrap();
                assert_eq!(eligible, 2);
                let (account_after, _) = state
                    .db
                    .upstream_account_with_credential(
                        account.id,
                        state.config.key_pepper.as_bytes(),
                    )
                    .await
                    .unwrap();
                assert_eq!(account_after.config, account_before.config);
                assert_eq!(account_after.updated_at, account_before.updated_at);
                assert_eq!(account_after.credential_generation, 1);
                let now = unix_millis();
                assert!(
                    state
                        .db
                        .list_model_catalog_refresh_candidates(
                            &[account.driver.clone()].into(),
                            None,
                            now - 3_600_000,
                            now,
                            20
                        )
                        .await
                        .unwrap()
                        .is_empty()
                );
                let retry_at = now + 3_601_000;
                assert_eq!(
                    state
                        .db
                        .list_model_catalog_refresh_candidates(
                            &[account.driver.clone()].into(),
                            None,
                            retry_at - 3_600_000,
                            retry_at,
                            20,
                        )
                        .await
                        .unwrap(),
                    vec![account.id]
                );
                server.verify().await;
                let requests = server.received_requests().await.unwrap();
                assert_eq!(requests.len(), 1, "no pagination, pricing or OAuth request");
                assert_eq!(requests[0].method.as_str(), "GET");
                assert_eq!(
                    requests[0].headers["chatgpt-account-id"],
                    "catalog-test-account"
                );
                assert_eq!(
                    requests[0].headers["authorization"],
                    "Bearer catalog-test-access"
                );
            }
        }
        server.reset().await;
        Mock::given(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "models": [metadata("keep"), metadata("new-model")], "has_more": false
            })))
            .expect(1)
            .mount(&server)
            .await;
        sync_upstream_models_after_refresh(&state, account.id, None).await;
        let recovered = state
            .db
            .upstream_model_catalog(account.id, tenant, None, 100)
            .await
            .unwrap();
        assert_eq!(recovered.status, "ready");
        assert!(recovered.error_code.is_none());
        assert!(recovered.models.iter().any(|model| model.id == "new-model"));
        assert!(
            recovered
                .disabled_models
                .iter()
                .any(|model| model.id == "retain")
        );
        let eligible: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM model_route_eligible_upstream_accounts WHERE upstream_account_id=$1",
        )
        .bind(account.id.to_string())
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(eligible, 1);
        assert_eq!(
            state
                .db
                .list_model_routes(Some(tenant))
                .await
                .unwrap()
                .len(),
            2
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn manual_and_background_catalog_sync_share_full_catalog_pricing_and_failure_isolation() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let server = MockServer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("catalog-pricing.db").display()
        ));
        config.pricing_models_dev_url = format!("{}/models-dev", server.uri());
        config.pricing_litellm_url = format!("{}/litellm", server.uri());
        config.pricing_openrouter_url = format!("{}/openrouter", server.uri());
        let state = AppState::initialize(config).await.unwrap();
        let tenant = "catalog-pricing";
        let account = state
            .db
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: tenant.into(),
                    name: "catalog-pricing".into(),
                    driver: "http-json".into(),
                    config: json!({"base_url": server.uri()}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        state
            .db
            .upsert_model_price("manual", "USD", Decimal::ONE, Decimal::TWO)
            .await
            .unwrap();

        // Cross both the old 100-item response page and the 500-item public pricing
        // limit. Only two models need prices, keeping the regression inexpensive.
        let mut models = (0..500)
            .map(|index| json!({"id": format!("unpriced-{index:03}")}))
            .collect::<Vec<_>>();
        // Discovery accepts 500-byte IDs; pricing must report a long unmatched
        // identity rather than silently dropping it during normalization.
        models[0] = json!({"id": "long-unpriced-".repeat(30)});
        models.extend([json!({"id": "manual"}), json!({"id": "zz-priced-tail"})]);
        Mock::given(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": models})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/models-dev"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"provider": {"models": {
                    "manual": {"cost": {"input": 9, "output": 9}},
                    "zz-priced-tail": {"cost": {"input": 2, "output": 4}}
                }}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let result = sync_account_models(&state, account.id, tenant, None)
            .await
            .unwrap();
        assert_eq!(result.catalog.status, "ready");
        assert_eq!(result.catalog.models.len(), 502);
        assert_eq!(result.price_sync.status, "partial");
        assert_eq!(result.price_sync.imported, 1);
        assert_eq!(result.price_sync.preserved, 1);
        assert_eq!(result.price_sync.unmatched, 500);
        assert_eq!(result.price_sync.failed_sources, ["litellm", "openrouter"]);
        assert_eq!(
            state
                .db
                .model_price_view("manual", "USD")
                .await
                .unwrap()
                .input_per_million,
            "1"
        );
        assert_eq!(
            state
                .db
                .model_price_view("zz-priced-tail", "USD")
                .await
                .unwrap()
                .input_per_million,
            "2"
        );
        server.verify().await;
        server.reset().await;

        Mock::given(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [
                {"id": "zz-priced-tail"}
            ]})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/models-dev"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"provider": {"models": {
                    "zz-priced-tail": {"cost": {"input": 3, "output": 6}}
                }}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        sync_upstream_models_after_refresh(&state, account.id, None).await;
        assert_eq!(
            state
                .db
                .model_price_view("zz-priced-tail", "USD")
                .await
                .unwrap()
                .input_per_million,
            "3",
            "background refresh must perform the same price synchronization"
        );
        let catalog = state
            .db
            .upstream_model_catalog(account.id, tenant, None, 10_000)
            .await
            .unwrap();
        assert_eq!(catalog.models.len(), 1);
        assert_eq!(catalog.disabled_models.len(), 501);
        let disabled_before = serde_json::to_value(&catalog.disabled_models).unwrap();
        server.verify().await;
        server.reset().await;

        // A failed catalog fetch must not trigger price traffic or turn the
        // last successful directory into an empty/disabled snapshot.
        let failed = sync_account_models(&state, account.id, tenant, None)
            .await
            .unwrap();
        assert_eq!(failed.catalog.status, "stale");
        assert_eq!(failed.price_sync.status, "skipped");
        assert_eq!(failed.catalog.disabled_models.len(), 501);
        let catalog = state
            .db
            .upstream_model_catalog(account.id, tenant, None, 10_000)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&catalog.disabled_models).unwrap(),
            disabled_before
        );
        assert_eq!(catalog.models[0].id, "zz-priced-tail");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), "/v1/models");
    }

    #[test]
    fn directory_budget_uses_only_explicit_account_timeouts() {
        for config in [
            json!({}),
            json!({"transport_policy":{"connect_attempts":4}}),
        ] {
            assert_eq!(
                codex_catalog_budget(&config).unwrap(),
                CatalogBudget {
                    total: Duration::from_secs(30),
                    read: Duration::from_secs(30)
                }
            );
        }
        let budget = codex_catalog_budget(&json!({"transport_policy":{
            "connect_timeout_millis":1000,"read_timeout_millis":2000,"request_timeout_millis":20000
        }}))
        .unwrap();
        assert_eq!(budget.total, Duration::from_secs(20));
        assert_eq!(budget.read, Duration::from_secs(2));
        assert!(
            codex_catalog_budget(&json!({"transport_policy":{"request_timeout_millis":0}}))
                .is_err()
        );
    }

    const CATALOG_PRIMARY_PROXY: &str = "socks5h://10.20.30.40:1080";
    const CATALOG_BACKUP_PROXY: &str = "socks5h://10.20.30.41:1080";

    fn direct_catalog_client(
        account: &crate::provider::UpstreamAccountView,
    ) -> Result<reqwest::Client, &'static str> {
        // 成员地址在这些测试里只用来区分选择结果，并不是真的 SOCKS 监听。
        // 请求打到夹具 URL。生产客户端仍然会走账号代理。
        let policy =
            crate::provider::CodexTransportPolicy::parse(account.config.get("transport_policy"))
                .map_err(|_| "transport_client_unavailable")?;
        crate::build_codex_http_client_with_policy(policy)
            .map_err(|_| "transport_client_unavailable")
    }

    async fn catalog_proxy_fixture(
        policy: Value,
    ) -> (
        AppState,
        crate::provider::UpstreamAccountView,
        UpstreamCredential,
        tempfile::TempDir,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let config = crate::config::Config::for_test(format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("catalog-proxy.db").display()
        ));
        let mut state = AppState::initialize(config).await.unwrap();
        let credential = UpstreamCredential::OAuth {
            access_token: "catalog-test-access".into(),
            refresh_token: None,
            expires_at: None,
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(json!({
                "schema": "openai-codex-oauth-v1", "account_id": "catalog-test-account"
            })),
            proxy_url: Some(CATALOG_PRIMARY_PROXY.into()),
            proxy_network_scope: Some(network::OutboundScope::Private),
        };
        let account = state
            .db
            .create_upstream_account(
                crate::db::CreateUpstreamAccountInput {
                    tenant_external_id: "catalog-proxy".into(),
                    name: "catalog-proxy".into(),
                    driver: "openai-codex".into(),
                    config: json!({
                        "base_url": "https://chatgpt.com/backend-api/codex",
                        "network_scope": "public",
                        "transport_policy": policy,
                    }),
                    credential: credential.clone(),
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        state.transport_proxy_groups = std::sync::Arc::new(
            crate::db::TransportProxyGroups::parse(
                &json!([{
                    "account_id": account.id, "version": 1,
                    "proxies": [CATALOG_PRIMARY_PROXY, CATALOG_BACKUP_PROXY],
                }])
                .to_string(),
                state.config.key_pepper.as_bytes(),
            )
            .unwrap(),
        );
        (state, account, credential, directory)
    }

    async fn closed_catalog_endpoint() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}/models", listener.local_addr().unwrap())
    }

    #[tokio::test]
    async fn codex_catalog_connect_failure_uses_backup_and_reuses_selection() {
        assert_catalog_proxy_fallback(json!({"connect_retry_delay_millis": 0})).await;
    }

    #[tokio::test]
    async fn codex_catalog_fallback_succeeds_with_less_time_than_connect_timeout() {
        let policy = json!({"connect_timeout_millis": 30_000});
        let budget = codex_catalog_budget(&json!({"transport_policy": policy.clone()})).unwrap();
        assert_eq!(budget.total, Duration::from_secs(30));
        assert_catalog_proxy_fallback(policy).await;
    }

    async fn assert_catalog_proxy_fallback(policy: Value) {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        let primary = closed_catalog_endpoint().await;
        let backup = MockServer::start().await;
        let catalog = json!({"models": [{
            "slug": "gpt-6.1-sol", "visibility": "list", "context_window": 272000
        }]});
        Mock::given(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&catalog))
            .expect(2)
            .mount(&backup)
            .await;
        let (state, account, credential, _directory) = catalog_proxy_fixture(policy).await;
        let mut attempts = Vec::new();
        for _ in 0..2 {
            let result = codex_catalog_response(
                &state,
                &account,
                &credential,
                true,
                |selected, generation| {
                    let proxy = selected.proxy().unwrap().0;
                    attempts.push((proxy.to_owned(), generation));
                    let _proxied = state
                        .codex_clients
                        .account_transport_snapshot(&account, selected, generation)?;
                    let client = direct_catalog_client(&account)?;
                    Ok(client.get(if proxy == CATALOG_PRIMARY_PROXY {
                        primary.clone()
                    } else {
                        format!("{}/models", backup.uri())
                    }))
                },
            )
            .await
            .unwrap();
            assert_eq!(result, catalog);
        }
        assert_eq!(
            attempts,
            vec![
                (CATALOG_PRIMARY_PROXY.into(), 1),
                (CATALOG_BACKUP_PROXY.into(), 2),
                (CATALOG_BACKUP_PROXY.into(), 2),
            ]
        );
        let (current, stored) = state
            .db
            .upstream_account_with_credential(account.id, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(current.credential_generation, account.credential_generation);
        assert_eq!(stored.proxy(), credential.proxy());
    }

    #[tokio::test]
    async fn codex_catalog_connect_fallback_is_bounded_by_members_attempts_and_budget() {
        for (policy, expected_attempts) in [
            (
                // These are unreachable SOCKS fixture members. Bound each
                // connect so both fit inside the management catalog budget;
                // an absent connect timeout intentionally has no deadline.
                json!({
                    "connect_attempts": 4, "connect_retry_delay_millis": 0,
                    "connect_timeout_millis": 100,
                }),
                2,
            ),
            (
                json!({"connect_attempts": 1, "connect_timeout_millis": 100}),
                1,
            ),
            (
                json!({
                    "connect_attempts": 4, "connect_retry_delay_millis": 1000,
                    "connect_timeout_millis": 100, "request_timeout_millis": 1000,
                    "read_timeout_millis": 1000,
                }),
                1,
            ),
        ] {
            let endpoint = closed_catalog_endpoint().await;
            let (state, account, credential, _directory) = catalog_proxy_fixture(policy).await;
            let mut attempts = Vec::new();
            let result = codex_catalog_response(
                &state,
                &account,
                &credential,
                false,
                |selected, generation| {
                    attempts.push(selected.proxy().unwrap().0.to_owned());
                    let client = state
                        .codex_clients
                        .account_transport_snapshot(&account, selected, generation)?;
                    Ok(client.get(&endpoint))
                },
            )
            .await;
            assert_eq!(result.unwrap_err(), "connection_failed");
            assert_eq!(attempts.len(), expected_attempts);
            assert_eq!(attempts[0], CATALOG_PRIMARY_PROXY);
            if expected_attempts == 2 {
                assert_eq!(attempts[1], CATALOG_BACKUP_PROXY);
            }
        }
    }

    #[tokio::test]
    async fn codex_catalog_response_failures_do_not_change_proxy_selection() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

        for (response, expected) in [
            (ResponseTemplate::new(401), "authentication_failed"),
            (ResponseTemplate::new(403), "authentication_failed"),
            (ResponseTemplate::new(429), "rate_limited"),
            (ResponseTemplate::new(502), "upstream_unavailable"),
            (
                ResponseTemplate::new(200).set_body_string("{"),
                "invalid_response",
            ),
            (
                ResponseTemplate::new(200).set_delay(Duration::from_secs(2)),
                "connection_failed",
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(path("/models"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
            let (state, account, credential, _directory) = catalog_proxy_fixture(json!({
                "connect_attempts": 4, "connect_retry_delay_millis": 0,
                "connect_timeout_millis": 100, "request_timeout_millis": 1000,
                "read_timeout_millis": 1000,
            }))
            .await;
            let mut attempts = 0;
            let result = codex_catalog_response(
                &state,
                &account,
                &credential,
                true,
                |selected, generation| {
                    attempts += 1;
                    let _proxied = state
                        .codex_clients
                        .account_transport_snapshot(&account, selected, generation)?;
                    let client = direct_catalog_client(&account)?;
                    Ok(client.get(format!("{}/models", server.uri())))
                },
            )
            .await;
            assert_eq!(result.unwrap_err(), expected);
            assert_eq!(attempts, 1);
            let selected = state
                .transport_proxy_groups
                .select_config(
                    account.id,
                    account.credential_generation,
                    &credential,
                    &account.config,
                )
                .unwrap();
            assert_eq!(selected.member(), Some(0));
            assert_eq!(selected.generation, 1);
        }
    }

    #[tokio::test]
    async fn codex_catalog_http2_reset_and_goaway_do_not_change_proxy_selection() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        for goaway in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}/models", listener.local_addr().unwrap());
            let received = Arc::new(AtomicUsize::new(0));
            let count = received.clone();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut connection = http2::server::handshake(socket).await.unwrap();
                while let Some(Ok((request, mut response))) = connection.accept().await {
                    assert_eq!(request.method(), http::Method::GET);
                    count.fetch_add(1, Ordering::SeqCst);
                    if goaway {
                        connection.abrupt_shutdown(http2::Reason::INTERNAL_ERROR);
                    } else {
                        response.send_reset(http2::Reason::CANCEL);
                    }
                }
            });
            let (state, account, credential, _directory) = catalog_proxy_fixture(
                json!({"connect_attempts": 4, "connect_retry_delay_millis": 0}),
            )
            .await;
            let mut attempts = 0;
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                codex_catalog_response(
                    &state,
                    &account,
                    &credential,
                    true,
                    |_selected, _generation| {
                        attempts += 1;
                        let client = crate::build_codex_http2_test_client(
                            crate::provider::CodexTransportPolicy::default(),
                            crate::CODEX_HTTP2_KEEP_ALIVE_INTERVAL,
                        )
                        .map_err(|_| "transport_client_unavailable")?;
                        Ok(client.get(&endpoint).version(http::Version::HTTP_2))
                    },
                ),
            )
            .await;
            server.abort();
            assert_eq!(result.unwrap().unwrap_err(), "connection_failed");
            assert_eq!(received.load(Ordering::SeqCst), 1);
            assert_eq!(attempts, 1);
            let selected = state
                .transport_proxy_groups
                .select_config(
                    account.id,
                    account.credential_generation,
                    &credential,
                    &account.config,
                )
                .unwrap();
            assert_eq!(selected.member(), Some(0));
            assert_eq!(selected.generation, 1);
        }
    }

    #[tokio::test]
    async fn codex_catalog_fallback_keeps_the_original_absolute_deadline() {
        let primary = closed_catalog_endpoint().await;
        let backup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/models", backup.local_addr().unwrap());
        let (state, account, credential, _directory) = catalog_proxy_fixture(json!({
            "connect_attempts": 4, "connect_retry_delay_millis": 500,
            "connect_timeout_millis": 100, "request_timeout_millis": 2000,
            "read_timeout_millis": 2000,
        }))
        .await;
        let (start_sender, start_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut attempts = Vec::new();
            let mut start_sender = Some(start_sender);
            let result = codex_catalog_response(
                &state,
                &account,
                &credential,
                true,
                |selected, generation| {
                    if let Some(sender) = start_sender.take() {
                        sender.send(tokio::time::Instant::now()).unwrap();
                    }
                    let proxy = selected.proxy().unwrap().0;
                    attempts.push(proxy.to_owned());
                    let _proxied = state
                        .codex_clients
                        .account_transport_snapshot(&account, selected, generation)?;
                    let client = direct_catalog_client(&account)?;
                    Ok(client.get(if proxy == CATALOG_PRIMARY_PROXY {
                        &primary
                    } else {
                        &endpoint
                    }))
                },
            )
            .await;
            (result, attempts)
        });
        let started = start_receiver.await.unwrap();
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(3), backup.accept())
            .await
            .unwrap()
            .unwrap();
        let mut bytes = [0; 4096];
        assert!(socket.read(&mut bytes).await.unwrap() > 0);
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(2010).saturating_sub(started.elapsed())).await;
        let result = tokio::time::timeout(Duration::from_millis(50), task).await;
        tokio::time::resume();
        let (result, attempts) = result
            .expect("fallback must not reset the catalog deadline")
            .unwrap();
        assert_eq!(result.unwrap_err(), "connection_failed");
        assert_eq!(attempts, vec![CATALOG_PRIMARY_PROXY, CATALOG_BACKUP_PROXY]);
    }

    #[test]
    fn catalog_only_retries_proven_connection_failures() {
        assert!(CatalogFailure::transport("send", false, true).retryable_connect);
        assert!(CatalogFailure::transport("send", true, true).retryable_connect);
        for failure in [
            CatalogFailure::transport("send", true, false),
            CatalogFailure::transport("send", false, false),
            CatalogFailure::transport("body", false, true),
            CatalogFailure::transport("body", true, false),
            CatalogFailure::response("authentication_failed"),
            CatalogFailure::response("rate_limited"),
            CatalogFailure::response("invalid_response"),
        ] {
            assert!(!failure.retryable_connect, "{failure:?}");
        }
    }

    async fn pending_catalog(
        budget: CatalogBudget,
    ) -> (
        tokio::net::TcpStream,
        tokio::task::JoinHandle<Result<Value, CatalogFailure>>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/models?private-query-must-not-be-logged=secret",
            listener.local_addr().unwrap()
        );
        let client = crate::build_codex_http_client_with_policy(
            crate::provider::CodexTransportPolicy::default(),
        )
        .unwrap();
        let task = tokio::spawn(bounded_json_response(
            client.get(url),
            budget,
            tokio::time::Instant::now() + budget.total,
            false,
        ));
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 4096];
        let mut received = 0;
        loop {
            assert!(
                received < bytes.len(),
                "catalog request headers exceed fixture bound"
            );
            let count = socket.read(&mut bytes[received..]).await.unwrap();
            assert_ne!(count, 0, "catalog request ended before complete headers");
            received += count;
            if bytes[..received]
                .windows(4)
                .any(|window| window == b"\r\n\r\n")
            {
                break;
            }
        }
        (socket, task)
    }

    #[tokio::test]
    async fn catalog_classifies_delayed_headers_and_incomplete_body_without_error_urls() {
        let budget = CatalogBudget {
            total: Duration::from_secs(2),
            read: Duration::from_millis(100),
        };
        let (_socket, task) = pending_catalog(budget).await;
        assert_eq!(
            task.await.unwrap().unwrap_err(),
            CatalogFailure::transport("send", true, false)
        );

        let (mut socket, task) = pending_catalog(budget).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(
            task.await.unwrap().unwrap_err(),
            CatalogFailure::transport("body", true, false)
        );

        let (mut socket, task) = pending_catalog(budget).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
        let failure = task.await.unwrap().unwrap_err();
        assert_eq!(failure, CatalogFailure::transport("body", false, false));
        assert!(!format!("{failure:?}").contains("private-query"));
    }

    #[tokio::test]
    async fn catalog_explicit_budget_allows_headers_after_legacy_deadline() {
        let budget = codex_catalog_budget(&json!({"transport_policy":{
            "request_timeout_millis":20000,"read_timeout_millis":1000
        }}))
        .unwrap();
        let (mut socket, task) = pending_catalog(budget).await;
        // The connection and request are established before advancing time;
        // no real external sleep or flaky elapsed-time comparison is needed.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(!task.is_finished());
        tokio::time::resume();
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
            .await
            .unwrap();
        assert_eq!(task.await.unwrap().unwrap(), json!({}));
    }

    #[tokio::test]
    async fn catalog_connection_failure_is_distinct_from_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = crate::build_codex_http_client_with_policy(
            crate::provider::CodexTransportPolicy::default(),
        )
        .unwrap();
        let failure = bounded_json_response(
            client.get(format!("http://{address}/models")),
            CatalogBudget {
                total: Duration::from_secs(5),
                read: Duration::from_secs(5),
            },
            tokio::time::Instant::now() + Duration::from_secs(5),
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(failure, CatalogFailure::transport("send", false, true));
    }

    #[test]
    fn component_catalog_cannot_authorize_managed_route_changes_without_complete_contract() {
        let value = json!([{"id": "a-valid-but-possibly-partial-model"}]);
        assert_eq!(
            parse_component_model_catalog(&value, true).unwrap_err(),
            "complete_catalog_unsupported"
        );
        assert_eq!(
            parse_component_model_catalog(&value, false).unwrap().len(),
            1
        );
    }

    #[test]
    fn anthropic_catalog_requires_explicit_complete_pages() {
        let (models, cursor) = parse_anthropic_model_page(&json!({
            "data": [{"id": "claude-a"}], "has_more": true, "last_id": "claude-a"
        }))
        .unwrap();
        assert_eq!(models[0].model_id, "claude-a");
        assert_eq!(models[0].protocol, "anthropic");
        assert_eq!(cursor.as_deref(), Some("claude-a"));
        assert!(
            parse_anthropic_model_page(&json!({
                "data": [{"id": "claude-b"}], "has_more": false, "last_id": "claude-b"
            }))
            .unwrap()
            .1
            .is_none()
        );
        for invalid in [
            json!({"data": [{"id": "claude-a"}]}),
            json!({"data": [{"id": "claude-a"}], "has_more": true}),
            json!({"data": [{"id": "claude-a"}], "has_more": true, "last_id": "other"}),
            json!({"data": [{"id": "bad\nmodel"}], "has_more": false}),
            json!({"error": {"type": "error"}, "data": [], "has_more": false}),
        ] {
            assert!(parse_anthropic_model_page(&invalid).is_err());
        }
    }

    #[test]
    fn model_parser_is_bounded_deduplicated_and_rejects_control_characters() {
        let models = parse_model_array(&json!([
            {"id": "gpt-5", "context_window": 8192},
            {"id": "gpt-5", "context_window": 8192},
            "text-embedding-3-small"
        ]))
        .unwrap();
        assert_eq!(models.len(), 2);
        assert!(parse_model_array(&json!([{"id": "bad\nmodel"}])).is_err());
        assert!(parse_model_array(&json!([{"id": "gpt", "protocol": "UPPER"}])).is_err());
        assert!(
            parse_model_array(&json!([
                {"id": "gpt", "context_window": 1},
                {"id": "gpt", "context_window": 2}
            ]))
            .is_err()
        );
    }
}
