use super::*;

// The database timeout is independent of configurable archive deadlines.
const CHECK_TIMEOUT: Duration = Duration::from_secs(6);

async fn check_database_readiness(
    database: &crate::db::Database,
    serve: &crate::db::Database,
    progress: &crate::db::DatabaseReadinessProgress,
    control_reader: bool,
) -> (
    Result<Result<(), crate::db::DatabaseReadinessError>, tokio::time::error::Elapsed>,
    crate::db::DatabaseReadinessSnapshot,
) {
    let result = tokio::time::timeout(
        CHECK_TIMEOUT,
        database.readiness_for_service(progress, control_reader),
    )
    .await;
    if !matches!(result, Ok(Ok(()))) {
        // The probe can use the observation pool, but service-status reports
        // writes committed through the serving pool, including after a timeout.
        serve.invalidate_write_evidence();
    }
    (result, progress.snapshot(database))
}

fn warn_database_readiness(timed_out: bool, snapshot: crate::db::DatabaseReadinessSnapshot) {
    tracing::warn!(
        timed_out,
        stage = snapshot.stage,
        phase = snapshot.phase,
        elapsed_ms = snapshot.elapsed_ms,
        pool_size = snapshot.pool_size,
        pool_idle = snapshot.pool_idle,
        "readiness database check failed"
    );
}

pub(super) async fn liveness() -> impl IntoResponse {
    Json(json!({"status": "ok"}))
}

pub(super) async fn deprecated_health() -> Response {
    let mut response = liveness().await.into_response();
    response.headers_mut().insert(
        header::HeaderName::from_static("deprecation"),
        HeaderValue::from_static("true"),
    );
    response.headers_mut().insert(
        header::LINK,
        HeaderValue::from_static("</livez>; rel=\"successor-version\""),
    );
    response
}

fn readiness_contract(
    database: crate::metrics::DatabaseReadiness,
    archive_ready: bool,
) -> (StatusCode, Value) {
    // Kubernetes may safely send traffic while the durable database is
    // reachable. Archive availability is still surfaced as an explicit
    // degradation, but must not withdraw every gateway endpoint during an
    // object-store outage.
    let database_ready = database.is_ready();
    let status = if database_ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let readiness = match (database_ready, archive_ready) {
        (true, true) => "ready",
        (true, false) => "degraded",
        (false, _) => "not_ready",
    };
    let database_schema = match database {
        crate::metrics::DatabaseReadiness::Ready => json!({"status": "ok"}),
        crate::metrics::DatabaseReadiness::Unavailable => json!({"status": "unknown"}),
        crate::metrics::DatabaseReadiness::SchemaOutdated {
            required_version,
            latest_applied_version,
            missing_migration_count,
        } => json!({
            "status": "outdated",
            "required_version": required_version,
            "latest_applied_version": latest_applied_version,
            "missing_migration_count": missing_migration_count,
        }),
    };
    (
        status,
        json!({
            "status": readiness,
            "checks": {
                "database": if database_ready { "ok" } else { "failed" },
                "database_schema": database_schema,
                "archive": if archive_ready { "ok" } else { "failed" }
            }
        }),
    )
}

pub(super) async fn readiness(State(state): State<AppState>) -> Response {
    let (status, body) = readiness_snapshot(state).await;
    (status, Json(body)).into_response()
}

// This is only eligibility for the database's live, startup-bound PG 177
// recheck. The original S3 layout still needs its writer probe and journal.
fn existing_control_layout(role: Option<RuntimeRole>, config: &crate::config::Config) -> bool {
    if role != Some(RuntimeRole::Control)
        || config.run_migrations_on_start
        || config.archive_backend != crate::config::ArchiveBackend::S3
        || config.archive_staging_s3.is_some()
        || config.archive_response_write_rules.is_some()
    {
        return false;
    }
    let (Some(endpoint), Some(bucket), Some(active)) = (
        config.s3_endpoint.as_deref(),
        config.s3_bucket.as_deref(),
        config.archive_object_s3.as_ref(),
    ) else {
        return false;
    };
    let distinct = |store: &crate::config::ArchiveObjectS3Config| {
        !store.bucket.trim().is_empty()
            && !store.endpoint.trim().is_empty()
            && (store.bucket != bucket
                || store.endpoint.trim_end_matches('/') != endpoint.trim_end_matches('/'))
    };
    !endpoint.trim().is_empty()
        && !bucket.trim().is_empty()
        && distinct(active)
        && config
            .archive_historical_object_s3
            .as_ref()
            .is_none_or(distinct)
}

pub(super) async fn readiness_snapshot(state: AppState) -> (StatusCode, Value) {
    let observation = state.observation_db.clone();
    let serve = state.db.clone();
    let archive = state.archive.clone();
    let archive_reader =
        state.service_auth_role == Some(RuntimeRole::Control) && archive.legacy_root_bridge();
    let reader = archive_reader || existing_control_layout(state.service_auth_role, &state.config);
    let (database_ready, archive_ready) = state
        .metrics
        .readiness(reader, move || async move {
            let progress = crate::db::DatabaseReadinessProgress::new();
            // Both pools target the same database. Prefer observation, including
            // cold starts. If history reads occupy it, use an idle serve slot.
            // These are hints only: run one complete check, never retry failures.
            let pool = progress.snapshot(&observation);
            let database = if pool.pool_size > 0
                && pool.pool_idle == 0
                && progress.snapshot(&serve).pool_idle > 0
            {
                &serve
            } else {
                observation.as_ref()
            };
            let ((database, snapshot), archive) = tokio::join!(
                check_database_readiness(database, &serve, &progress, reader),
                tokio::time::timeout(
                    archive.readiness_deadline() + Duration::from_secs(1),
                    async {
                        if archive_reader {
                            archive.reader_readiness_check().await
                        } else {
                            archive.readiness_check().await
                        }
                    }
                ),
            );
            let database_timed_out = database.is_err();
            let database_readiness = match database {
                Ok(Ok(())) => crate::metrics::DatabaseReadiness::Ready,
                Ok(Err(crate::db::DatabaseReadinessError::SchemaOutdated(schema))) => {
                    tracing::warn!(
                        required_schema_version = schema.required_version,
                        latest_applied_schema_version = ?schema.latest_applied_version,
                        missing_migration_count = schema.missing_migration_count,
                        "readiness database schema is outdated"
                    );
                    crate::metrics::DatabaseReadiness::SchemaOutdated {
                        required_version: schema.required_version,
                        latest_applied_version: schema.latest_applied_version,
                        missing_migration_count: schema.missing_migration_count,
                    }
                }
                Ok(Err(crate::db::DatabaseReadinessError::Dependency(error))) => {
                    tracing::warn!(
                        error_category = error.diagnostic_category(),
                        "readiness database dependency check failed"
                    );
                    crate::metrics::DatabaseReadiness::Unavailable
                }
                Err(_) => crate::metrics::DatabaseReadiness::Unavailable,
            };
            let archive_ready = matches!(archive, Ok(Ok(())));
            if !database_readiness.is_ready() {
                warn_database_readiness(database_timed_out, snapshot);
            }
            if !archive_ready {
                tracing::warn!(
                    timed_out = archive.is_err(),
                    "readiness archive check failed"
                );
            }
            (database_readiness, archive_ready)
        })
        .await;
    let (status, mut body) = readiness_contract(database_ready, archive_ready);
    if reader && database_ready.is_ready() && !state.db.supports_quota_history() {
        body["checks"]["upstream_quota_history"] = json!({"status": "migration_required"});
    }
    #[cfg(feature = "experimental-plugin-revisions")]
    if let Some(authority) = &state.application_plugins {
        // Optional application runtime refresh does not determine whether the
        // core gateway can receive traffic. Required plugin dependencies are
        // resolved by their request path.
        body["application_plugins"] = authority.refresh_status();
    }
    if !database_ready.is_ready() {
        let code = match database_ready {
            crate::metrics::DatabaseReadiness::SchemaOutdated { .. } => "database_schema_outdated",
            _ => "database_unavailable",
        };
        body["error"] = json!({"code": code, "message": "Database readiness could not be verified. Data may be unavailable; service credentials do not need to be re-entered."});
    }
    (status, body)
}

pub(super) async fn prometheus_metrics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    require_service(&headers, &state, "metrics:read").await?;
    let runtime = match state.db.runtime_metrics().await {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::warn!(%error, "database runtime metrics collection failed");
            None
        }
    };
    let plugin = state.plugins.runtime_metrics().await;
    let (
        proxy_memory_used_bytes,
        proxy_memory_limit_bytes,
        retained_request_memory_used_bytes,
        retained_request_memory_limit_bytes,
    ) = state.proxy_memory_budget.snapshot();
    let request_spool = state.responses_request_spool.snapshot();
    let runtime = crate::metrics::RuntimeMetrics {
        database: runtime,
        request_event_streams: state.request_event_streams.active_count(),
        gateway_body_rejections: state.gateway_body_rejections.snapshot(),
        proxy_memory_used_bytes,
        proxy_memory_limit_bytes,
        retained_request_memory_used_bytes,
        retained_request_memory_limit_bytes,
        gateway_body_reads: state
            .gateway_body_reads
            .load(std::sync::atomic::Ordering::Acquire),
        responses_request_spools: request_spool.active_files,
        responses_request_spool_used_bytes: request_spool.used_bytes,
        proxy_lifecycles: state.proxy_lifecycles.active(),
        archive_activities: state.persistence.archive_activity_count(),
        proxy_archive_streams: crate::PROXY_ARCHIVE_STREAM_CONCURRENCY
            .saturating_sub(state.proxy_archive_stream_permits.available_permits()),
        plugin_cache_entries: plugin.cache_entries,
        plugin_cache_bytes: plugin.cache_bytes,
        loaded_plugins: plugin.loaded_plugins,
    };
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        state.metrics.render(&runtime)
            + &state.archive.readiness_metrics()
            + &state.persistence.render()
            + &state.routing_persistence.render_routing()
            + &state.early_requests.metrics()
            + &state.db.gateway_persistence_metrics(),
    )
        .into_response())
}

pub(super) async fn version(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    require_service(&headers, &state, "metrics:read").await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
        "service": "memeloop-token-center",
        "version": crate::metrics::BUILD_VERSION,
        "revision": crate::metrics::BUILD_GIT_SHA,
        "build_timestamp": crate::metrics::BUILD_TIMESTAMP,
        "target": crate::metrics::BUILD_TARGET,
        "api": {
            "current": "v1",
            "supported": ["v1"],
            "compatibility": "additive changes may occur within v1; removals require a documented deprecation window",
            "deprecated": [{
                "path": "/healthz",
                "replacement": "/livez"
            }]
        }
        })),
    )
        .into_response())
}

pub(super) async fn observe_http(
    State(metrics): State<crate::metrics::Metrics>,
    request: Request,
    next: Next,
) -> Response {
    let _active_request = metrics.active_http_request();
    let method = request.method().clone();
    // `MatchedPath` is a route template, never a concrete URI containing a key,
    // tenant, request id or other user-controlled high-cardinality value.
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or("unmatched")
        .to_owned();
    let started = Instant::now();
    let response = if let Some(route_class) = proxy_diagnostics::route_class(request.uri().path()) {
        let context = proxy_diagnostics::Context::new();
        let ingress_request_id = proxy_diagnostics::ingress_request_id(
            request
                .headers()
                .get("x-request-id")
                .and_then(|value| value.to_str().ok()),
        );
        // Parse only UUID-shaped client identifiers. These are declarations,
        // not authorization, and remain separate from the server-owned id.
        // Recording them before admission also covers failures without a
        // durable request record; no request body or arbitrary header is logged.
        let client_thread_id = request
            .headers()
            .get("thread-id")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok());
        let client_session_id = request
            .headers()
            .get("session-id")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok());
        proxy_diagnostics::CONTEXT.scope(context, async move {
            tracing::info!(request_id = %context.request_id, ?ingress_request_id, ?client_thread_id, ?client_session_id, route_class, phase = "gateway_entry", "proxy request entered gateway");
            let phase = proxy_diagnostics::Phase::new(context, "gateway_response_headers");
            let mut response = next.run(request).await;
            phase.finish("completed", Some(response.status().as_u16()), None);
            // The same server-owned ID is used by durable proxy admission.
            // Also return it on failures before a request record can exist.
            let response_request_id = response.extensions()
                .get::<proxy_diagnostics::ReplayRequestIdentity>()
                .map_or(context.request_id, |identity| identity.0);
            if let Ok(value) = HeaderValue::from_str(&response_request_id.to_string()) {
                response.headers_mut().insert(REQUEST_ID_HEADER, value);
            }
            proxy_diagnostics::observe_response(response, context)
        }).await
    } else if let Some(route_class) = proxy_diagnostics::control_route_class(&route) {
        let context = proxy_diagnostics::Context::new();
        let ingress_request_id = proxy_diagnostics::ingress_request_id(
            request
                .headers()
                .get("x-request-id")
                .and_then(|value| value.to_str().ok()),
        );
        proxy_diagnostics::CONTEXT
            .scope(context, async move {
                tracing::info!(request_id = %context.request_id, ?ingress_request_id, route_class,
                phase = "control_entry", "control request entered service");
                let phase = proxy_diagnostics::Phase::new(context, "control_response_headers");
                let mut response = next.run(request).await;
                phase.finish("completed", Some(response.status().as_u16()), None);
                if let Ok(value) = HeaderValue::from_str(&context.request_id.to_string()) {
                    response.headers_mut().insert(REQUEST_ID_HEADER, value);
                }
                response
            })
            .await
    } else {
        next.run(request).await
    };
    metrics.observe_http(&method, &route, response.status(), started.elapsed());
    response
}

pub(super) async fn security_headers(request: Request, next: Next) -> Response {
    let authenticated_api = matches!(
        request.uri().path().split('/').nth(1),
        Some("internal" | "self" | "v1")
    );
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    if authenticated_api {
        if !headers.contains_key(header::CACHE_CONTROL) {
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        }
        headers.insert(
            header::HeaderName::from_static("x-mtc-api-version"),
            HeaderValue::from_static("v1"),
        );
    }
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::STRICT_TRANSPORT_SECURITY,
        HeaderValue::from_static("max-age=31536000"),
    );
    headers.insert(
        header::HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static(
            "accelerometer=(), camera=(), geolocation=(), microphone=(), payment=(), usb=()",
        ),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn original_control_layout_only_changes_database_readiness() {
        use crate::config::{ArchiveBackend, ArchiveObjectS3Config, Config, RuntimeRole::*};

        let mut config = Config::for_test("sqlite::memory:".into());
        config.run_migrations_on_start = false;
        config.archive_backend = ArchiveBackend::S3;
        config.s3_endpoint = Some("https://storage.invalid/".into());
        config.s3_bucket = Some("root".into());
        config.s3_access_key = Some("fixture".into());
        config.s3_secret_key = Some("fixture".into());
        let binding = |bucket: &str| ArchiveObjectS3Config {
            endpoint: "https://storage.invalid".into(),
            bucket: bucket.into(),
            region: "other-region".into(),
            access_key: "fixture".into(),
            secret_key: "fixture".into(),
            allow_http: false,
        };
        let eligible = |config: &Config| existing_control_layout(Some(Control), config);
        assert!(!eligible(&config));
        config.archive_object_s3 = Some(binding("active"));
        assert!(eligible(&config));
        config.archive_historical_object_s3 = Some(binding("historical"));
        assert!(eligible(&config));
        let archive = crate::archive::ArchiveStore::from_config(&config)
            .await
            .unwrap();
        assert!(!archive.legacy_root_bridge());
        assert_eq!(
            crate::pending_recovery_role(
                Some(Control),
                archive.legacy_root_bridge(),
                std::path::Path::new("unused")
            )
            .await
            .unwrap(),
            Some(Control)
        );
        for role in [
            None,
            Some(All),
            Some(Gateway),
            Some(Worker),
            Some(ConversationProjector),
        ] {
            assert!(!existing_control_layout(role, &config));
        }
        config.run_migrations_on_start = true;
        assert!(!eligible(&config));
        config.run_migrations_on_start = false;
        config.archive_response_write_rules = Some("{}".into());
        assert!(!eligible(&config));
        config.archive_response_write_rules = None;
        config.archive_staging_s3 = Some(binding("cache"));
        assert!(!eligible(&config));
        config.archive_staging_s3 = None;
        config.archive_historical_object_s3 = Some(binding("root"));
        assert!(!eligible(&config));
        config.archive_historical_object_s3 = None;
        config.archive_object_s3 = Some(binding("root"));
        assert!(!eligible(&config));
        config.archive_object_s3 = Some(binding("active"));
        config.archive_backend = ArchiveBackend::Memory;
        assert!(!eligible(&config));
    }

    #[test]
    fn dependency_readiness_checks_have_a_bounded_six_second_deadline() {
        assert_eq!(CHECK_TIMEOUT, Duration::from_secs(6));
    }

    #[test]
    fn healthy_database_and_archive_report_ready() {
        let (status, body) = readiness_contract(crate::metrics::DatabaseReadiness::Ready, true);

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ready");
        assert_eq!(body["checks"]["database"], "ok");
        assert_eq!(body["checks"]["archive"], "ok");
    }

    #[test]
    fn archive_failure_is_reported_as_degraded_without_withdrawing_readiness() {
        let (status, body) = readiness_contract(crate::metrics::DatabaseReadiness::Ready, false);

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "degraded");
        assert_eq!(body["checks"]["database"], "ok");
        assert_eq!(body["checks"]["archive"], "failed");
    }

    #[test]
    fn database_failure_withdraws_readiness_even_when_archive_is_healthy() {
        let (status, body) =
            readiness_contract(crate::metrics::DatabaseReadiness::Unavailable, true);

        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["checks"]["database"], "failed");
        assert_eq!(body["checks"]["archive"], "ok");
    }

    #[test]
    fn simultaneous_database_and_archive_failure_remains_not_ready() {
        let (status, body) =
            readiness_contract(crate::metrics::DatabaseReadiness::Unavailable, false);

        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["checks"]["database"], "failed");
        assert_eq!(body["checks"]["archive"], "failed");
    }

    #[test]
    fn outdated_schema_is_explicitly_not_ready() {
        let (status, body) = readiness_contract(
            crate::metrics::DatabaseReadiness::SchemaOutdated {
                required_version: 111,
                latest_applied_version: Some(105),
                missing_migration_count: 6,
            },
            true,
        );

        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["checks"]["database"], "failed");
        assert_eq!(body["checks"]["database_schema"]["status"], "outdated");
        assert_eq!(body["checks"]["database_schema"]["required_version"], 111);
        assert_eq!(
            body["checks"]["database_schema"]["latest_applied_version"],
            105
        );
        assert_eq!(
            body["checks"]["database_schema"]["missing_migration_count"],
            6
        );
    }

    #[tokio::test]
    async fn readiness_uses_the_other_pool_when_one_is_occupied() {
        use crate::db::{Database, DatabaseReadinessProgress, DatabaseReadinessStage};

        for busy_serve in [true, false] {
            let (mut state, directory) = crate::api::tests::test_state().await;
            // Model PostgreSQL's separate pools against one file-backed database.
            let url = format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("probe.db").display()
            );
            let busy = Database::connect_with_max(&url, 1).await.unwrap();
            busy.migrate().await.unwrap();
            let progress = DatabaseReadinessProgress::new();
            let held = busy
                .acquire_readiness_connection(&progress, DatabaseReadinessStage::Ping)
                .await
                .unwrap();
            let free = Database::connect_with_max(&url, 1).await.unwrap();
            free.readiness_check_detailed().await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while progress.snapshot(&free).pool_idle == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let (serve, observation) = if busy_serve {
                (busy, free)
            } else {
                (free, busy)
            };
            state.db = serve;
            state.observation_db = observation.into();
            let (status, body) = readiness_snapshot(state).await;
            assert_eq!(status, StatusCode::OK, "busy_serve={busy_serve}: {body}");
            assert_eq!(body["checks"]["database_schema"]["status"], "ok");
            drop(held);
        }
    }

    #[tokio::test]
    async fn database_timeout_preserves_every_pending_stage_and_phase() {
        use crate::db::{
            Database, DatabaseReadinessPhase, DatabaseReadinessProgress, DatabaseReadinessStage,
        };

        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("readiness-stages.db").display()
        );
        let database = Database::connect_with_max(&database_url, 1).await.unwrap();
        database.migrate().await.unwrap();
        let serve = Database::connect_with_max(&database_url, 1).await.unwrap();
        serve
            .save_operator_session("before", "{}", i64::MAX)
            .await
            .unwrap();
        assert!(serve.last_confirmed_write().is_some());
        for (stage, expected_stage) in [
            (DatabaseReadinessStage::Ping, "ping"),
            (DatabaseReadinessStage::Schema, "schema"),
            (DatabaseReadinessStage::ArchiveMarker, "archive_marker"),
            (DatabaseReadinessStage::ArchiveShape, "archive_shape"),
        ] {
            for (phase, expected_phase) in [
                (DatabaseReadinessPhase::Acquire, "acquire"),
                (DatabaseReadinessPhase::Query, "query"),
            ]
            .into_iter()
            .filter(|(phase, _)| {
                stage == DatabaseReadinessStage::Ping || *phase == DatabaseReadinessPhase::Query
            }) {
                let mut progress = DatabaseReadinessProgress::new();
                progress.stalled_at = Some((stage, phase));
                let progress = std::sync::Arc::new(progress);
                let check_database = database.clone();
                let check_serve = serve.clone();
                let check_progress = progress.clone();
                let check = tokio::spawn(async move {
                    check_database_readiness(&check_database, &check_serve, &check_progress, false)
                        .await
                });
                tokio::time::timeout(Duration::from_secs(5), progress.stalled.notified())
                    .await
                    .expect("check reaches the exact pending stage before the outer deadline");
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(5)).await;
                assert!(!check.is_finished(), "the six-second deadline is unchanged");
                tokio::time::advance(Duration::from_secs(1)).await;
                let (result, snapshot) = check.await.unwrap();
                tokio::time::resume();
                assert!(
                    result.is_err(),
                    "outer timeout must cancel the pending check"
                );
                assert!(serve.last_confirmed_write().is_none());
                assert_eq!(snapshot.stage, expected_stage);
                assert_eq!(snapshot.phase, expected_phase);
                assert!((6000..7000).contains(&snapshot.elapsed_ms));
                assert!(snapshot.pool_idle <= snapshot.pool_size as usize);
                let retained = progress.snapshot(&database);
                assert_eq!(retained.stage, expected_stage);
                assert_eq!(retained.phase, expected_phase);
                let (status, body) =
                    readiness_contract(crate::metrics::DatabaseReadiness::Unavailable, true);
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(body["checks"]["database"], "failed");
                tokio::time::timeout(Duration::from_secs(5), database.readiness_check_detailed())
                    .await
                    .expect("each cancelled check releases its connection")
                    .unwrap();
            }
        }
        let progress = DatabaseReadinessProgress::new();
        let (result, snapshot) =
            check_database_readiness(&database, &serve, &progress, false).await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "cancelled checks release their connections"
        );
        assert_eq!(snapshot.stage, "archive_shape");
        assert_eq!(snapshot.phase, "query");
        assert!(
            serve.last_confirmed_write().is_none(),
            "read recovery is not a write"
        );
        serve
            .save_operator_session("after", "{}", i64::MAX)
            .await
            .unwrap();
        assert!(serve.last_confirmed_write().is_some());
    }

    #[derive(Clone, Default)]
    struct ReadinessLogCapture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    struct ReadinessLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for ReadinessLogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for ReadinessLogCapture {
        type Writer = ReadinessLogWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            ReadinessLogWriter(self.0.clone())
        }
    }

    #[tokio::test]
    async fn database_timeout_warning_contains_only_fixed_safe_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let canary = "private-sql-parameter-token-canary";
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join(format!("{canary}.db")).display()
        );
        let database = crate::db::Database::connect_with_max(&database_url, 1)
            .await
            .unwrap();
        let mut progress = crate::db::DatabaseReadinessProgress::new();
        progress.stalled_at = Some((
            crate::db::DatabaseReadinessStage::Ping,
            crate::db::DatabaseReadinessPhase::Query,
        ));
        let progress = std::sync::Arc::new(progress);
        let check_database = database.clone();
        let check_progress = progress.clone();
        let check = tokio::spawn(async move {
            check_database_readiness(&check_database, &check_database, &check_progress, false).await
        });
        tokio::time::timeout(Duration::from_secs(5), progress.stalled.notified())
            .await
            .unwrap();
        tokio::time::pause();
        tokio::time::advance(CHECK_TIMEOUT).await;
        let (result, snapshot) = check.await.unwrap();
        tokio::time::resume();
        assert!(result.is_err());
        let capture = ReadinessLogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(capture.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || warn_database_readiness(true, snapshot));
        let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        assert!(!output.contains(canary));
        assert!(!output.contains(&database_url));
        assert!(!output.contains("SELECT"));
        let event: Value = serde_json::from_str(output.trim()).unwrap();
        let fields = event["fields"].as_object().unwrap();
        let mut names: Vec<_> = fields.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "elapsed_ms",
                "message",
                "phase",
                "pool_idle",
                "pool_size",
                "stage",
                "timed_out"
            ]
        );
        assert_eq!(fields["stage"], "ping");
        assert_eq!(fields["phase"], "query");
        assert_eq!(fields["timed_out"], true);
        assert_eq!(fields["message"], "readiness database check failed");
        assert!(fields["elapsed_ms"].as_u64().unwrap() >= 6000);
        assert!(fields["pool_size"].is_u64());
        assert!(fields["pool_idle"].is_u64());
    }
}
