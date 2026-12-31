//! Serve the existing static shell before any durable dependency initializes.
//! The only route installed during failure is a static/health router; no
//! authentication, data, billing or forwarding handler can run in this state.
use super::*;
use std::sync::{Arc, RwLock};
use tower::Service;

#[derive(Clone)]
pub struct StartupRouter {
    app: Arc<RwLock<Router>>,
    root: PathBuf,
}

pub fn router(role: RuntimeRole) -> (Router, StartupRouter) {
    router_at(role, super::web::web_root())
}

fn router_at(role: RuntimeRole, root: PathBuf) -> (Router, StartupRouter) {
    let handle = StartupRouter {
        app: Arc::new(RwLock::new(degraded_router(
            role,
            "service_initializing",
            "The service is starting. Data and authorization are not yet available.",
            root.clone(),
        ))),
        root,
    };
    let request_id = header::HeaderName::from_static(REQUEST_ID_HEADER);
    let app = Router::new()
        .fallback(dispatch)
        .layer(middleware::from_fn(security_headers))
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id, MakeRequestUuid))
        .with_state(handle.clone());
    (app, handle)
}

impl StartupRouter {
    pub fn install(&self, app: Router) {
        *self.app.write().expect("startup router lock") = app;
    }

    pub fn failed(&self, role: RuntimeRole, error: &crate::InitializationError) {
        use crate::{InitializationError, error::AppError};
        let (code, message) = match error {
            InitializationError::Database(AppError::DatabaseUnavailable(failure)) =>
                (failure.code(), failure.to_string()),
            InitializationError::Database(_) => (
                "database_initialization_failed",
                "Database initialization failed. Data and authorization cannot be verified. Service credentials do not need to be re-entered.".to_owned(),
            ),
            _ => (
                "application_initialization_failed",
                "Service initialization failed. Data and authorization are unavailable; contact the service operator. Service credentials do not need to be re-entered.".to_owned(),
            ),
        };
        tracing::error!(
            error_code = code,
            "application initialization unavailable; static shell retained"
        );
        self.install(degraded_router(role, code, &message, self.root.clone()));
    }
}

async fn dispatch(State(state): State<StartupRouter>, request: Request) -> Response {
    let mut app = state.app.read().expect("startup router lock").clone();
    match app.call(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    }
}

fn degraded_router(role: RuntimeRole, code: &'static str, message: &str, root: PathBuf) -> Router {
    let body = json!({
        "status": "not_ready",
        "checks": {
            "application": if code == "service_initializing" { "initializing" } else { "failed" },
            "database": "unknown", "database_schema": {"status": "unknown"}, "archive": "unknown"
        },
        "error": {"code": code, "message": message},
    });
    let unavailable = |body: Value| {
        move || {
            let body = body.clone();
            async move {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(header::CACHE_CONTROL, "no-store")],
                    Json(body),
                )
                    .into_response()
            }
        }
    };
    let mut status = body.clone();
    status["checks"]["database_write"] = json!("unknown");
    let service_status = unavailable(status);
    let unavailable = unavailable(body);
    let index = {
        let root = root.clone();
        move || super::web::index_at(root.clone())
    };
    let operator_index = {
        let root = root.clone();
        move || super::web::operator_index_at(root.clone())
    };
    let asset = move |Path(path): Path<String>, headers: HeaderMap| {
        static_asset(root.clone(), path, headers)
    };
    let mut app = Router::new()
        .route("/livez", get(liveness))
        .route("/healthz", get(deprecated_health))
        .route("/startupz", get(unavailable.clone()))
        .route("/readyz", get(unavailable.clone()))
        .route("/ui-assets/service-status", get(service_status))
        .route("/ui-assets/{*path}", get(asset))
        .fallback(unavailable);
    if role.serves_control() {
        app = app.route("/operator", get(operator_index));
    }
    if role.serves_control() || role.serves_gateway() {
        app = app.route("/portal", get(index));
    }
    app
}

async fn static_asset(root: PathBuf, path: String, headers: HeaderMap) -> Response {
    // Plugin modules require a fully validated runtime and are never served
    // from disk as a substitute for the existing plugin verification path.
    if path.starts_with("plugins/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    super::web::disk_asset_at_encoded(root, path, headers).await
}

/// Public, fixed health metadata through the already routed asset prefix.
/// The existing readiness cache coalesces probes; this adds no write probe.
pub(super) async fn service_status(State(state): State<AppState>) -> Response {
    let serve = state.db.clone();
    let (status, mut body) = super::health::readiness_snapshot(state).await;
    let write = serve.last_confirmed_write();
    let incident = crate::error::DatabaseFailure::last_observed();
    add_write_evidence(&mut body, write, incident, Instant::now());
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn add_write_evidence(
    body: &mut Value,
    write: Option<Instant>,
    incident: Option<(Instant, Value)>,
    now: Instant,
) {
    let verified = body["checks"]["database"] == "ok"
        && write.is_some_and(|start| {
            incident
                .as_ref()
                .is_none_or(|(failure, _)| start > *failure)
                && now
                    .checked_duration_since(start)
                    .is_some_and(|age| age < Duration::from_secs(300))
        });
    body["checks"]["database_write"] = json!(if verified {
        "recently_verified"
    } else {
        "unknown"
    });
    body["last_database_error"] = incident.map_or(Value::Null, |(_, public)| public);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use tower::ServiceExt;

    async fn call(app: &Router, method: &str, path: &str) -> Response {
        app.clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::AUTHORIZATION, "Bearer invalid-private-credential")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn database_failure_keeps_existing_shell_assets_and_truthful_health() {
        let root = tempfile::tempdir().unwrap();
        for name in ["index.html", "operator.html"] {
            std::fs::write(root.path().join(name), "<html>existing shell</html>").unwrap();
        }
        std::fs::write(root.path().join("app.js"), "/* existing bundle */").unwrap();
        for (role, path) in [
            (RuntimeRole::Control, "/operator"),
            (RuntimeRole::Control, "/portal"),
            (RuntimeRole::Gateway, "/portal"),
            (RuntimeRole::All, "/operator"),
            (RuntimeRole::All, "/portal"),
        ] {
            let (app, startup) = router_at(role, root.path().to_owned());
            startup.failed(
                role,
                &crate::InitializationError::Database(AppError::DatabaseUnavailable(
                    crate::error::DatabaseFailure::StorageFull,
                )),
            );
            let shell = call(&app, "GET", path).await;
            assert_eq!(shell.status(), StatusCode::OK);
            assert_eq!(shell.headers()[header::CACHE_CONTROL], "no-store");
            assert!(
                shell
                    .headers()
                    .contains_key(header::CONTENT_SECURITY_POLICY)
            );
            assert_eq!(
                to_bytes(shell.into_body(), 4096).await.unwrap(),
                "<html>existing shell</html>"
            );
            assert_eq!(
                call(&app, "GET", "/ui-assets/app.js").await.status(),
                StatusCode::OK
            );
            assert_eq!(call(&app, "GET", "/livez").await.status(), StatusCode::OK);
            for path in [
                "/startupz",
                "/readyz",
                "/ui-assets/service-status",
                "/internal/v1/keys",
                "/self/v1/key",
                "/v1/responses",
            ] {
                let response = call(&app, "GET", path).await;
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let body = to_bytes(response.into_body(), 8192).await.unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["error"]["code"], "database_storage_full");
                if path == "/ui-assets/service-status" {
                    assert_eq!(body["checks"]["database_write"], "unknown");
                } else {
                    assert!(body["checks"].get("database_write").is_none());
                }
                assert!(!body.to_string().contains("invalid-private-credential"));
            }
            for path in [
                "/v1/responses",
                "/internal/v1/keys",
                "/internal/v1/integrations/memeloop-cloud/subscription",
            ] {
                assert_eq!(
                    call(&app, "POST", path).await.status(),
                    StatusCode::SERVICE_UNAVAILABLE
                );
            }
            assert_eq!(
                call(&app, "GET", "/ui-assets/plugins/private/module.js")
                    .await
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
    }

    #[test]
    fn write_evidence_requires_a_recent_commit_after_the_incident() {
        let before = Instant::now();
        let failure = before + Duration::from_millis(1);
        let write = failure + Duration::from_millis(1);
        let history = json!({"code":"database_storage_full","observed_at":1});
        for (read, start, now, expected) in [
            ("ok", None, write, "unknown"),
            ("ok", Some(before), write, "unknown"),
            ("ok", Some(failure), write, "unknown"),
            ("ok", Some(write), failure, "unknown"),
            ("ok", Some(write), write, "recently_verified"),
            ("failed", Some(write), write, "unknown"),
            (
                "ok",
                Some(write),
                write + Duration::from_secs(300),
                "unknown",
            ),
        ] {
            let mut body = json!({"checks":{"database":read}});
            add_write_evidence(&mut body, start, Some((failure, history.clone())), now);
            assert_eq!(body["checks"]["database_write"], expected);
            assert_eq!(body["last_database_error"], history);
        }
    }

    #[tokio::test]
    async fn service_status_observes_local_committed_rows_without_writing() {
        use sqlx::Connection as _;

        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("status.db").display()
        );
        let state =
            AppState::initialize_for_maintenance(crate::config::Config::for_test(url.clone()))
                .await
                .unwrap();
        let db = state.db.clone();
        let other = crate::db::Database::connect_with_max(&url, 1)
            .await
            .unwrap();
        let mut observer = sqlx::AnyConnection::connect(&url).await.unwrap();
        sqlx::query(
            "CREATE TRIGGER skip_session BEFORE INSERT ON operator_browser_sessions
             WHEN NEW.token_hash='ignored' BEGIN SELECT RAISE(IGNORE); END",
        )
        .execute(&mut observer)
        .await
        .unwrap();
        let app = super::super::router_for_role(state, RuntimeRole::Control);
        let status = async || {
            let response = call(&app, "GET", "/ui-assets/service-status").await;
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        };
        other
            .save_operator_session("other", "{}", i64::MAX)
            .await
            .unwrap();
        db.save_operator_session("ignored", "{}", i64::MAX)
            .await
            .unwrap();
        assert!(db.last_confirmed_write().is_none());
        let before: i64 = sqlx::query_scalar("PRAGMA data_version")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(status().await["checks"]["database_write"], "unknown");
        assert_eq!(status().await["checks"]["database_write"], "unknown");
        let after: i64 = sqlx::query_scalar("PRAGMA data_version")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(before, after);
        db.save_operator_session("saved", "{}", i64::MAX)
            .await
            .unwrap();
        let committed = db.last_confirmed_write().unwrap();
        assert!(
            db.save_operator_session("saved", "{}", i64::MAX)
                .await
                .is_err()
        );
        assert_eq!(db.last_confirmed_write(), Some(committed));
        assert_eq!(
            status().await["checks"]["database_write"],
            "recently_verified"
        );
    }

    #[tokio::test]
    async fn recovery_installs_original_authentication_without_replacing_http_listener() {
        let root = tempfile::tempdir().unwrap();
        let (app, startup) = router_at(RuntimeRole::Control, root.path().to_owned());
        assert_eq!(
            call(&app, "GET", "/internal/v1/keys").await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(call(&app, "GET", "/livez").await.status(), StatusCode::OK);
        assert_eq!(
            call(&app, "GET", "/startupz").await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let (state, _directory) = super::super::tests::test_state().await;
        let database = state.db.clone();
        startup.install(super::super::router_for_role(state, RuntimeRole::Control));
        assert_eq!(
            call(&app, "GET", "/internal/v1/keys").await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/startupz").await.status(),
            StatusCode::OK
        );
        assert_eq!(call(&app, "GET", "/livez").await.status(), StatusCode::OK);
        assert_eq!(call(&app, "GET", "/readyz").await.status(), StatusCode::OK);
        database.close().await;
        assert_eq!(
            call(&app, "GET", "/startupz").await.status(),
            StatusCode::OK
        );
        assert_eq!(call(&app, "GET", "/livez").await.status(), StatusCode::OK);
    }
}
