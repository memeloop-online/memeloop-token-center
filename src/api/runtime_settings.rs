use super::*;
use crate::runtime_settings::{Document, KEY, Overrides, decode, validate};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PutRuntimeSettings {
    expected_revision: u64,
    settings: Overrides,
}

pub(super) async fn get(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:read").await?;
    require_global_service(&service)?;
    state.runtime_settings.refresh(&state.db).await?;
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(state.runtime_settings.view()),
    ))
}

pub(super) async fn put(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<PutRuntimeSettings>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "providers:write").await?;
    require_global_service(&service)?;
    let Json(body) =
        body.map_err(|_| AppError::BadRequest("invalid runtime settings document".into()))?;
    validate(&body.settings)?;
    let document = state
        .db
        .replace_system_settings(
            KEY,
            "runtime-settings-audit",
            service.service_id,
            |previous| {
                if decode(previous)?.revision != body.expected_revision
                    || body.expected_revision >= crate::http_settings::MAX_SAFE_INTEGER
                {
                    return Err(AppError::Conflict(
                        "Runtime settings changed; reload before saving".into(),
                    ));
                }
                Ok(Document {
                    revision: body.expected_revision + 1,
                    settings: body.settings,
                })
            },
        )
        .await?;
    state.runtime_settings.publish(document);
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(state.runtime_settings.view()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    #[tokio::test]
    async fn runtime_settings_persist_refresh_clear_and_reject_invalid_or_stale_writes() {
        let (state, _directory) = crate::api::tests::test_state().await;
        let app = router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let second = crate::runtime_settings::RuntimeSettings::initialize(&state.db, false)
            .await
            .unwrap();
        let put = |revision: u64, settings: Value, authenticated: bool| {
            let mut builder = axum::http::Request::builder()
                .method("PUT")
                .uri("/internal/v1/system-settings/runtime")
                .header(header::CONTENT_TYPE, "application/json");
            if authenticated {
                builder = builder.header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", state.config.service_token),
                );
            }
            app.clone().oneshot(
                builder
                    .body(Body::from(
                        json!({"expected_revision":revision,"settings":settings}).to_string(),
                    ))
                    .unwrap(),
            )
        };
        assert_eq!(
            put(0, json!({}), false).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        for invalid in [
            json!({"projection_batch_limit":0}),
            json!({"raw_body_backup_enabled":2}),
            json!({"raw_body_backup_enabled":true}),
            json!({"unknown":7}),
            json!({"database_max_connections":4294967296_u64}),
        ] {
            assert_eq!(
                put(0, invalid, true).await.unwrap().status(),
                StatusCode::BAD_REQUEST
            );
        }
        let response = put(
            0,
            json!({
                "projection_batch_limit":71, "group_routing_preparation_timeout_millis":0,
                "operator_oidc_session_seconds":5555, "raw_body_backup_enabled":0
            }),
            true,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
        assert_eq!(
            state
                .runtime_settings
                .resolve("operator_oidc_session_seconds", 42),
            5555
        );
        assert_eq!(
            state
                .runtime_settings
                .resolve("group_routing_preparation_timeout_millis", 250),
            0
        );
        second.refresh(&state.db).await.unwrap();
        assert_eq!(second.resolve("projection_batch_limit", 93), 71);
        assert_eq!(second.resolve("raw_body_backup_enabled", 1), 0);
        assert_eq!(
            put(0, json!({}), true).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            put(1, json!({}), true).await.unwrap().status(),
            StatusCode::OK
        );
        second.refresh(&state.db).await.unwrap();
        assert_eq!(second.resolve("projection_batch_limit", 93), 93);
        assert_eq!(second.resolve("raw_body_backup_enabled", 1), 1);
    }
}
