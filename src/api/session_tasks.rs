use super::{authenticate_downstream, management_tenant, require_service};
use crate::{
    AppState,
    db::RequestListFilter,
    db::session_tasks::{SessionIdentity, SessionNameUpdate, ThreadTenant},
    error::AppError,
    filter_ast::{
        TypedFilterAst, TypedFilterCondition, TypedFilterField, TypedFilterOperator,
        TypedFilterValue,
    },
    model::RequestListResponse,
};
use axum::{
    Json,
    extract::{Path, Query, RawQuery, State},
    http::HeaderMap,
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ParentsRequest {
    tenant_external_id: Option<String>,
    parents: Vec<crate::db::session_tasks::ThreadParent>,
}

pub(super) async fn parents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ParentsRequest>,
) -> Result<Json<Value>, AppError> {
    let tenant = tenant(&state, &headers, request.tenant_external_id, true).await?;
    Ok(Json(
        state
            .db
            .import_session_parents(tenant, &request.parents)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TaskRequest {
    tenant_external_id: Option<String>,
    identities: Vec<SessionIdentity>,
    scope: String,
    #[serde(default = "default_task_timezone")]
    timezone: String,
    timezone_offset_minutes: Option<i32>,
    #[serde(default)]
    include_subtrees: bool,
}

fn default_task_timezone() -> String {
    "UTC".into()
}

impl TaskRequest {
    fn options(&self) -> crate::db::session_tasks::SessionTaskOptions {
        crate::db::session_tasks::SessionTaskOptions {
            timezone: self.timezone.clone(),
            timezone_offset_minutes: self.timezone_offset_minutes,
            include_subtrees: self.include_subtrees,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolveRequest {
    tenant_external_id: Option<String>,
    explicit_session_ids: Vec<String>,
    key_id: Option<Uuid>,
    #[serde(default)]
    usage_only: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RelationshipQuery {
    tenant_external_id: Option<String>,
    key_id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RelationshipChange {
    target: SessionIdentity,
    kind: String,
    evidence: Option<String>,
}

async fn tenant(
    state: &AppState,
    headers: &HeaderMap,
    external: Option<String>,
    write: bool,
) -> Result<Uuid, AppError> {
    let external = authorized_tenant(state, headers, external, write).await?;
    state.db.session_task_tenant(&external).await
}

async fn authorized_tenant(
    state: &AppState,
    headers: &HeaderMap,
    external: Option<String>,
    write: bool,
) -> Result<String, AppError> {
    let service = require_service(
        headers,
        state,
        if write { "keys:write" } else { "requests:read" },
    )
    .await?;
    management_tenant(&service, external)?
        .ok_or_else(|| AppError::BadRequest("tenant_external_id is required".into()))
}

pub(super) async fn resolve(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ResolveRequest>,
) -> Result<Json<Value>, AppError> {
    let external = authorized_tenant(&state, &headers, request.tenant_external_id, false).await?;
    let db = if request.usage_only {
        state.observation_db.as_ref()
    } else {
        &state.db
    };
    Ok(Json(
        db.resolve_session_threads(
            ThreadTenant::Managed(external),
            request.key_id,
            &request.explicit_session_ids,
            request.usage_only,
        )
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SelfResolveRequest {
    explicit_session_ids: Vec<String>,
}

pub(super) async fn self_resolve(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    Json(request): Json<SelfResolveRequest>,
) -> Result<Json<Value>, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    if query.is_some_and(|query| !query.is_empty()) {
        return Err(AppError::BadRequest("unexpected query parameters".into()));
    }
    Ok(Json(
        state
            .observation_db
            .resolve_session_threads(
                key.tenant_id,
                Some(key.key_id),
                &request.explicit_session_ids,
                true,
            )
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SelfHistoryQuery {
    explicit_session_id: String,
    #[serde(default = "super::default_limit")]
    limit: i64,
    before_created_at: Option<i64>,
    before_id: Option<Uuid>,
}

pub(super) async fn self_history(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SelfHistoryQuery>,
) -> Result<Json<RequestListResponse>, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    if Uuid::parse_str(&query.explicit_session_id).is_err() || !(1..=100).contains(&query.limit) {
        return Err(AppError::BadRequest(
            "expected a thread UUID and limit from 1 to 100".into(),
        ));
    }
    if query.before_created_at.is_some() != query.before_id.is_some()
        || query.before_created_at.is_some_and(|at| at < 0)
        || query.before_id.is_some_and(|id| id.is_nil())
    {
        return Err(AppError::BadRequest(
            "expected both a nonnegative before_created_at and a non-nil before_id".into(),
        ));
    }
    let filter = RequestListFilter {
        limit: query.limit,
        lookahead: true,
        before_created_at: query.before_created_at,
        before_id: query.before_id,
        typed_ast: Some(TypedFilterAst {
            conditions: vec![TypedFilterCondition {
                field: TypedFilterField::ClientSessionId,
                operator: TypedFilterOperator::Equals,
                value: TypedFilterValue::Text(query.explicit_session_id),
                upper: None,
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    let requests = state
        .observation_db
        .list_key_requests_filtered(key.key_id, Some(key.tenant_id), filter)
        .await?;
    Ok(Json(super::control_requests::request_page(
        requests,
        query.limit as usize,
    )))
}

pub(super) async fn analyze(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<TaskRequest>,
) -> Result<Json<Value>, AppError> {
    let options = request.options();
    let tenant = tenant(&state, &headers, request.tenant_external_id, false).await?;
    Ok(Json(
        state
            .db
            .analyze_session_tasks(tenant, &request.identities, &request.scope, None, &options)
            .await?,
    ))
}

pub(super) async fn self_analyze(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<TaskRequest>,
) -> Result<Json<Value>, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    Ok(Json(
        state
            .db
            .analyze_session_tasks(
                key.tenant_id,
                &request.identities,
                &request.scope,
                Some(key.key_id),
                &request.options(),
            )
            .await?,
    ))
}

pub(super) async fn relationships(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<Uuid>,
    Query(query): Query<RelationshipQuery>,
) -> Result<Json<Value>, AppError> {
    let tenant = tenant(&state, &headers, query.tenant_external_id, false).await?;
    Ok(Json(
        state
            .db
            .session_relationships(
                tenant,
                &SessionIdentity {
                    key_id: query.key_id,
                    session_id,
                },
                None,
            )
            .await?,
    ))
}

pub(super) async fn put_relationship(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<Uuid>,
    Query(query): Query<RelationshipQuery>,
    Json(change): Json<RelationshipChange>,
) -> Result<Json<Value>, AppError> {
    change_relationship(&state, &headers, session_id, query, change, false).await
}

pub(super) async fn delete_relationship(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<Uuid>,
    Query(query): Query<RelationshipQuery>,
    Json(change): Json<RelationshipChange>,
) -> Result<Json<Value>, AppError> {
    change_relationship(&state, &headers, session_id, query, change, true).await
}

async fn change_relationship(
    state: &AppState,
    headers: &HeaderMap,
    session_id: Uuid,
    query: RelationshipQuery,
    change: RelationshipChange,
    remove: bool,
) -> Result<Json<Value>, AppError> {
    let tenant = tenant(state, headers, query.tenant_external_id, true).await?;
    state
        .db
        .change_session_relationship(
            tenant,
            &SessionIdentity {
                key_id: query.key_id,
                session_id,
            },
            &change.target,
            &change.kind,
            change.evidence.as_deref(),
            remove,
        )
        .await?;
    Ok(Json(json!({"ok":true})))
}

pub(super) async fn name(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<Uuid>,
    Query(query): Query<RelationshipQuery>,
    Json(update): Json<SessionNameUpdate>,
) -> Result<Json<crate::db::SessionTitleView>, AppError> {
    let tenant = tenant(&state, &headers, query.tenant_external_id, true).await?;
    Ok(Json(
        state
            .db
            .update_session_name(
                tenant,
                &SessionIdentity {
                    key_id: query.key_id,
                    session_id,
                },
                update,
            )
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TitleBatchRequest {
    tenant_external_id: Option<String>,
    identities: Vec<SessionIdentity>,
}

pub(super) async fn titles(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<TitleBatchRequest>,
) -> Result<Json<Value>, AppError> {
    require_service(&headers, &state, "filter_assistant:execute").await?;
    let tenant = tenant(&state, &headers, request.tenant_external_id, true).await?;
    if request.identities.is_empty() {
        return Err(AppError::BadRequest("identities must be nonempty".into()));
    }
    Ok(Json(
        state
            .db
            .enqueue_unnamed_session_titles(tenant, &request.identities)
            .await?,
    ))
}
