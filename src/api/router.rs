use super::*;

pub fn router(state: AppState) -> Router {
    router_for_role(state, RuntimeRole::All)
}

pub fn router_for_role(mut state: AppState, role: RuntimeRole) -> Router {
    state.service_auth_role = Some(role);
    state.operator_browser_auth = false;
    let mut operator_state = state.clone();
    operator_state.operator_browser_auth = role.serves_control();
    let request_id_header = header::HeaderName::from_static(REQUEST_ID_HEADER);
    let mut application = Router::new()
        .route("/healthz", get(deprecated_health))
        // This router is installed only after AppState initialization succeeds.
        // Keep traffic admission independent of recurring remote dependency checks.
        .route("/startupz", get(liveness))
        .route("/livez", get(liveness))
        .route("/readyz", get(readiness));
    if matches!(
        role,
        RuntimeRole::Gateway | RuntimeRole::Control | RuntimeRole::All
    ) {
        application = application.route("/metrics", get(prometheus_metrics));
    }
    if role.serves_control() || role.serves_gateway() {
        application = application.route("/portal", get(portal_index));
    }
    if matches!(role, RuntimeRole::Control | RuntimeRole::All) {
        application = application
            .route("/{operator_slug}", get(super::web::operator_page))
            .route(
                "/version",
                get(version).with_state::<AppState>(operator_state),
            )
            .route("/operator/auth/login", get(super::operator_identity::login))
            .route(
                "/operator/auth/session",
                get(super::operator_identity::session_context),
            )
            .route(
                "/operator/auth/callback",
                get(super::operator_identity::callback),
            )
            .route(
                "/operator/auth/logout",
                post(super::operator_identity::logout),
            )
            .route(
                "/ui-assets/operator-login-mode",
                get(super::operator_identity::mode),
            )
            .route(
                "/internal/v1/operator/identity-link",
                put(super::operator_identity::link),
            )
            .route(
                "/internal/v1/operator/identity-link/{subject}",
                axum::routing::delete(super::operator_identity::unlink),
            );
        if state.config.runtime_profiling_enabled {
            application =
                application.route("/internal/v1/diagnostics/runtime", get(runtime_diagnostics));
            #[cfg(target_os = "linux")]
            {
                application =
                    application.route("/internal/v1/diagnostics/cpu-profile", post(cpu_profile));
            }
            #[cfg(all(not(target_env = "msvc"), not(target_env = "musl")))]
            {
                application =
                    application.route("/internal/v1/diagnostics/heap-profile", post(heap_profile));
            }
        }
    }
    application = application
        .route(
            "/ui-assets/service-status",
            get(super::startup::service_status),
        )
        .route("/ui-assets/{*path}", get(web_asset));
    if role.serves_control() {
        application = application.merge(control_router(state.clone()));
    }
    if role.serves_gateway() {
        application = application.merge(gateway_router(state.clone()));
    }
    application
        .layer(DefaultBodyLimit::max(MAX_DEFAULT_REQUEST_BODY))
        .layer(middleware::from_fn(security_headers))
        .layer(PropagateRequestIdLayer::new(request_id_header.clone()))
        .layer(SetRequestIdLayer::new(request_id_header, MakeRequestUuid))
        // Never attach the raw URI to tracing spans: paths and query strings
        // are attacker-controlled and commonly carry API keys or signed URLs.
        // Matched route templates are already recorded by `observe_http` after
        // routing; the request span only needs the non-secret method.
        .layer(TraceLayer::new_for_http().make_span_with(
            |request: &Request| tracing::info_span!("http_request", method = %request.method()),
        ))
        .layer(middleware::from_fn_with_state(
            state.metrics.clone(),
            observe_http,
        ))
        .with_state(state)
}
