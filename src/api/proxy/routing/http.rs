use super::compact_file::CompactOutput;
use super::*;
use crate::gateway_body::carrier::{BodyCarrier, CarrierCapture};
use bytes::Bytes;
#[cfg(test)]
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

fn log_preparation_failure(
    request_id: Uuid,
    account_id: Uuid,
    error: Option<&AppError>,
) -> &'static str {
    let failure_category = error
        .map(network::preparation_failure_category)
        .unwrap_or("preparation_timeout");
    tracing::warn!(
        %request_id,
        upstream_account_id = %account_id,
        stage = "http_json_preparation",
        failure_category,
        dispatched = false,
        "upstream preparation failed"
    );
    failure_category
}

fn record_preparation_failure(
    state: &AppState,
    request_id: Uuid,
    route: &ResolvedUpstream,
    error: Option<&AppError>,
) {
    let failure_category = log_preparation_failure(request_id, route.account_id, error);
    super::probe::record_preparation_failure(
        state,
        super::probe::PreparationFailure {
            request_id,
            route_id: route.route_id,
            upstream_account_id: route.account_id,
            credential_generation: route.credential_generation,
            transport_revision: route.transport_revision,
            failure_stage: failure_category,
        },
    );
}

pub(super) async fn send_reqwest_proxy_route(
    state: &AppState,
    headers: &HeaderMap,
    protocol: Protocol,
    request_id: Uuid,
    route: &PreparedProxyRoute,
    outbound_attempt: usize,
) -> Result<ProxyRouteResponse, ProxySendError> {
    let managed =
        crate::oauth::authorization_code::supports_managed_transport(&route.route.credential);
    if !managed
        && route
            .route
            .config
            .get(crate::db::transport_proxy_management::CONFIG_KEY)
            .is_none()
    {
        return send_reqwest_proxy_route_once(
            state,
            headers,
            protocol,
            request_id,
            route,
            &route.route.credential,
            outbound_attempt,
            None,
        )
        .await;
    }
    let adapter = state
        .providers
        .get(&route.route.driver)
        .and_then(|provider| provider.oauth_adapter.as_ref())
        .ok_or(ProxySendError::CandidateUnavailable)?;
    crate::oauth::authorization_code::validate_installed_contribution(
        &route.route.credential,
        adapter,
    )
    .map_err(|_| ProxySendError::CandidateUnavailable)?;
    let selection = state
        .transport_proxy_groups
        .select_config(
            route.route.account_id,
            route.route.credential_generation,
            &route.route.credential,
            &route.route.config,
        )
        .map_err(|_| ProxySendError::CandidateUnavailable)?;
    let result = send_reqwest_proxy_route_once(
        state,
        headers,
        protocol,
        request_id,
        route,
        &selection.credential,
        outbound_attempt,
        selection.egress_snapshot(),
    )
    .await;
    if matches!(result, Err(ProxySendError::RetryableConnection(_))) {
        selection.request_independent_probe();
    }
    result
}

#[cfg(test)]
tokio::task_local! {
    static FAIL_PROBE_PREPARATION: bool;
}

#[cfg(test)]
pub(in crate::api::proxy) async fn with_failed_probe_preparation<F: std::future::Future>(
    future: F,
) -> F::Output {
    FAIL_PROBE_PREPARATION.scope(true, future).await
}

#[cfg(test)]
tokio::task_local! { static NATIVE_KIMI_MOCK_TARGET: String; }

#[cfg(test)]
pub(in crate::api::proxy) async fn with_native_kimi_mock_target<F: std::future::Future>(
    target: String,
    future: F,
) -> F::Output {
    NATIVE_KIMI_MOCK_TARGET.scope(target, future).await
}

#[cfg(test)]
pub(in crate::api::proxy) async fn with_direct_deepseek_mock_target<F: std::future::Future>(
    target: String,
    future: F,
) -> F::Output {
    let url = url::Url::parse(&target).unwrap();
    assert!(
        url.host_str()
            .and_then(|host| host.parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback())
    );
    NATIVE_KIMI_MOCK_TARGET.scope(target, future).await
}

#[cfg(test)]
fn declared_deepseek_url(route: &PreparedProxyRoute) -> Option<url::Url> {
    let url = url::Url::parse(&network::upstream_api_url(
        &route.route.base_url,
        route.upstream_path,
    ))
    .ok()?;
    super::capacity::SupplierAdmissionAuthority::from_urls(
        &route.route.driver,
        route.route.credential.auth_kind(),
        &url,
        &url,
    )?;
    Some(url)
}

fn transport_base_url(route: &PreparedProxyRoute) -> String {
    #[cfg(test)]
    if ((route.route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER
        && route.route.base_url == crate::oauth::managed::kimi::BASE_URL)
        || declared_deepseek_url(route).is_some())
        && let Ok(target) = NATIVE_KIMI_MOCK_TARGET.try_with(Clone::clone)
    {
        return target;
    }
    route.route.base_url.clone()
}

#[allow(clippy::too_many_arguments)]
async fn send_reqwest_proxy_route_once(
    state: &AppState,
    headers: &HeaderMap,
    protocol: Protocol,
    request_id: Uuid,
    route: &PreparedProxyRoute,
    transport_credential: &UpstreamCredential,
    outbound_attempt: usize,
    selected: Option<crate::db::egress::SelectedEgress>,
) -> Result<ProxyRouteResponse, ProxySendError> {
    let selected = selected.or_else(|| {
        let mut selected = crate::db::egress::SelectedEgress::capture(
            transport_credential.proxy().map(|value| value.0),
        )
        .ok()?;
        if transport_credential.proxy().is_none() {
            selected.kind = "direct".into();
        }
        Some(selected)
    });
    send_reqwest_proxy_route_with_preparation(
        state,
        headers,
        protocol,
        request_id,
        route,
        outbound_attempt,
        selected,
        async {
            #[cfg(test)]
            if FAIL_PROBE_PREPARATION
                .try_with(|stall| *stall)
                .unwrap_or(false)
            {
                return Err(AppError::BadRequest(
                    "outbound host could not be resolved".into(),
                ));
            }
            network::client_for_config_url_no_retry(
                &crate::http_settings::inference(&state.http),
                &transport_base_url(route),
                &route.route.config,
                transport_credential.proxy(),
                state.config.allow_oauth_loopback,
            )
            .await
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn send_reqwest_proxy_route_with_preparation<F>(
    state: &AppState,
    headers: &HeaderMap,
    protocol: Protocol,
    request_id: Uuid,
    route: &PreparedProxyRoute,
    outbound_attempt: usize,
    selected: Option<crate::db::egress::SelectedEgress>,
    preparation: F,
) -> Result<ProxyRouteResponse, ProxySendError>
where
    F: std::future::Future<Output = Result<reqwest::Client, AppError>>,
{
    let sse_framing_limits = crate::provider::SseFramingLimits::default();
    tracing::info!(
        %request_id,
        upstream_account_id = %route.route.account_id,
        transport_policy_source = "global_default",
        transport_policy_version = 1,
        max_sse_event_bytes = sse_framing_limits.event_bytes,
        max_sse_framed_bytes = sse_framing_limits.framed_bytes,
        max_sse_terminal_hold_bytes = sse_framing_limits.terminal_hold_bytes,
        stage = "sse_framing_policy_snapshot",
        "upstream SSE framing policy frozen"
    );
    let forward = if route.route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
        state
            .providers
            .prepare_bound_post(
                &route.route.driver,
                &route.route.config,
                route.upstream_path,
            )
            .map_err(|_| ProxySendError::CandidateUnavailable)?
    } else {
        None
    };
    let outbound_base_url = transport_base_url(route);
    let outbound_http = match preparation.await {
        Ok(client) => client,
        Err(error) => {
            record_preparation_failure(state, request_id, &route.route, Some(&error));
            return Err(ProxySendError::CandidateUnavailable);
        }
    };
    let path = forward
        .as_ref()
        .map_or(route.upstream_path, |forward| forward.path);
    let target_url = network::upstream_api_url(&outbound_base_url, path);
    let mut request = outbound_http
        .post(target_url)
        .body(route.forwarded_body.clone());
    let accept = if ((route.responses_chat.is_some() || route.responses_anthropic.is_some())
        && route.upstream_stream)
        || (crate::provider::is_openai_compatible_http_driver(&route.route.driver)
            && matches!(protocol, Protocol::OpenAiResponses)
            && route.upstream_stream)
        || (crate::provider::is_new_api_driver(&route.route.driver)
            && matches!(protocol, Protocol::OpenAiResponses)
            && route.upstream_stream)
    {
        HeaderValue::from_static("text/event-stream")
    } else {
        headers
            .get(header::ACCEPT)
            .cloned()
            .unwrap_or(HeaderValue::from_static("application/json"))
    };
    request = request
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, accept);
    let credential_now = credential_application_now();
    request = route
        .route
        .credential
        .apply(request, credential_now)
        .map_err(|_| credential_application_error(&route.route.credential, credential_now))?;
    if let Some(forward) = forward {
        request = crate::oauth::managed::kimi::apply_account_device_header(
            request.headers(forward.headers.clone()),
            &route.route.credential,
        )
        .map_err(|_| ProxySendError::Credential)?;
    } else if route.route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
        request = crate::oauth::managed::kimi::apply_headers(request, &route.route.credential)
            .map_err(|_| ProxySendError::Credential)?;
    }
    if route.route.driver == crate::oauth::copilot::PROVIDER_DRIVER {
        let product = format!("memeloop-token-center/{}", env!("CARGO_PKG_VERSION"));
        request = request
            .header(header::USER_AGENT, &product)
            .header("X-GitHub-Api-Version", "2026-06-01")
            .header("X-Request-Id", request_id.to_string())
            .header("Editor-Version", &product)
            .header("Editor-Plugin-Version", &product);
    }
    if protocol.is_anthropic() || route.responses_anthropic.is_some() {
        let declared = state
            .providers
            .get(&route.route.driver)
            .map(|provider| {
                provider
                    .request_compatibility
                    .anthropic_messages_headers
                    .clone()
            })
            .unwrap_or_default();
        request =
            crate::api::anthropic::apply_declared_request_headers(request, headers, &declared)
                .map_err(|_| ProxySendError::CandidateUnavailable)?;
        if let Some(policy) = state.providers.client_headers(&route.route.driver) {
            request = policy.apply(request, headers);
        }
    }
    let upstream_activity = state.metrics.active_upstream(&route.route.driver, "proxy");
    let upstream_started = Instant::now();
    let request_body = super::codex::send_diagnostics::BodyConsumption::default();
    let mut egress_recorder = None;
    let observe_error = |error: Option<&reqwest::Error>| {
        let evidence = send_error_evidence(error);
        tracing::warn!(
            %request_id,
            upstream_account_id = %route.route.account_id,
            route_id = %route.route.route_id,
            credential_generation = route.route.credential_generation,
            transport_revision = route.route.transport_revision,
            outbound_attempt,
            stage = "http_json_send_failure",
            failure_phase = evidence.phase,
            timeout_source = evidence.timeout_source,
            io_error_kind = evidence.io_kind,
            io_raw_os_error = evidence.io_raw_os_error,
            hyper_timeout = evidence.hyper_timeout,
            reqwest_timeout = error.is_some_and(reqwest::Error::is_timeout),
            response_headers_received = false,
            elapsed_ms = upstream_started.elapsed().as_millis() as u64,
            total_deadline_policy = "inference_completion_or_cancellation",
            wire_delivery_state = "unknown",
            "upstream send failed before response headers"
        );
    };
    let (client, prepared) = request.build_split();
    let upstream_result = match prepared {
        Err(error) => Err(error),
        Ok(mut request) => {
            request_body.attach(&mut request);
            egress_recorder = super::codex::egress::AttemptRecorder::begin_http(
                state,
                &route.route,
                request_id,
                outbound_attempt,
                selected,
                request_body,
            );
            IndependentProbeTarget::dispatched(&route.route);
            let account_bearer = super::oauth_rejection::uses_account_bearer(
                request.headers(),
                &route.route.credential,
            );
            let send_observation = proxy_diagnostics::UpstreamSend::start(
                proxy_diagnostics::Context::for_request(request_id),
                outbound_attempt,
                1,
            );
            match client.execute(request).await {
                Err(error) => {
                    observe_error(Some(&error));
                    Err(error)
                }
                Ok(response) => {
                    send_observation.headers_available(response.status().as_u16());
                    super::oauth_rejection::observe(
                        state,
                        route.route.account_id,
                        route.route.credential_generation,
                        response.status(),
                        account_bearer,
                    )
                    .await;
                    IndependentProbeTarget::response(response.status());
                    Ok(response)
                }
            }
        }
    }
    .map_err(classify_reqwest_send_error);
    state.metrics.observe_upstream(
        &route.route.driver,
        "proxy",
        upstream_result.as_ref().ok().map(reqwest::Response::status),
        upstream_started.elapsed(),
    );
    match upstream_result {
        Ok(response) => {
            let sent = url::Url::parse(&network::upstream_api_url(
                &transport_base_url(route),
                route.upstream_path,
            ))
            .ok();
            let admission_authority = sent.as_ref().and_then(|sent| {
                #[cfg(test)]
                if NATIVE_KIMI_MOCK_TARGET.try_with(|_| ()).is_ok()
                    && sent == response.url()
                    && let Some(declared) = declared_deepseek_url(route)
                {
                    return super::capacity::SupplierAdmissionAuthority::from_urls(
                        &route.route.driver,
                        route.route.credential.auth_kind(),
                        &declared,
                        &declared,
                    );
                }
                super::capacity::SupplierAdmissionAuthority::from_urls(
                    &route.route.driver,
                    route.route.credential.auth_kind(),
                    sent,
                    response.url(),
                )
                .or_else(|| {
                    (route.route.driver == "http-json"
                        && route.route.credential.auth_kind() == "api_key"
                        && sent == response.url()
                        && response.status() == StatusCode::TOO_MANY_REQUESTS
                        && upstream_error::rejection_content_class(response.headers()) == "json")
                        .then_some(super::SupplierAdmissionAuthority::HttpJsonQueue)
                })
            });
            let (response, egress_selection) = super::codex::egress::observe_response(
                UpstreamResponse::Reqwest(response),
                egress_recorder,
            );
            let response = if route.compact_v2_bridge {
                translate_compact_carrier(
                    response,
                    CompactOutput {
                        sse: route.wrap_compact_as_sse,
                        summary: route.upstream_path == Protocol::OpenAiResponses.path(),
                    },
                    request_id,
                    state.archive.clone(),
                    Some(state.db.clone()),
                    CarrierCapture::new(
                        state.proxy_memory_budget.clone(),
                        Some(state.archive.clone()),
                        compact_staging(request_id)?,
                    ),
                )
                .await?
            } else {
                response
            };
            let (response, preoutput_quota) =
                if route.inspect_stream_rejection && response.validated_compact().is_none() {
                    super::classify_stream_quota(
                        response,
                        sse_framing_limits,
                        &state.proxy_memory_budget,
                    )
                    .await
                } else {
                    (response, None)
                };
            let response = if preoutput_quota.is_some() {
                response
            } else if let Some(context) = route.responses_chat.clone() {
                super::kimi::translate(
                    response,
                    context,
                    route.upstream_stream,
                    sse_framing_limits,
                )?
            } else if let Some(context) = route.responses_anthropic.clone() {
                super::anthropic::translate(
                    response,
                    context,
                    route.upstream_stream,
                    sse_framing_limits,
                )?
            } else {
                response
            };
            Ok(ProxyRouteResponse {
                rejection_quota: None,
                admission_authority,
                codex_transient_bad_request: false,
                preoutput_quota,
                deferred_replay: None,
                preoutput_replay_proven: false,
                egress_selection,
                response,
                upstream_activity,
                codex_retry: CodexRetryTerminalGuard::inactive(),
                sse_framing_limits,
            })
        }
        Err(error) => Err(error),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SendErrorEvidence {
    phase: &'static str,
    timeout_source: &'static str,
    io_kind: &'static str,
    io_raw_os_error: Option<i32>,
    hyper_timeout: bool,
}

fn send_error_evidence(error: Option<&reqwest::Error>) -> SendErrorEvidence {
    let mut evidence = SendErrorEvidence {
        phase: "before_response_headers",
        timeout_source: "account_request_deadline",
        io_kind: "none",
        io_raw_os_error: None,
        hyper_timeout: false,
    };
    let Some(error) = error else {
        return evidence;
    };
    evidence.phase = if error.is_connect() {
        "connect"
    } else if error.is_body() {
        "request_body"
    } else {
        // An unconsumed response head cannot prove whether sending or reading
        // stalled. Body polling is not acknowledgement by the upstream.
        "before_response_headers"
    };
    evidence.timeout_source = if error.is_timeout() {
        "http_client_timeout_unresolved"
    } else {
        "not_timeout"
    };
    observe_error_sources(error, &mut evidence);
    evidence
}

fn observe_error_sources(
    error: &(dyn std::error::Error + 'static),
    evidence: &mut SendErrorEvidence,
) {
    let mut source = Some(error);
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<hyper::Error>() {
            evidence.hyper_timeout |= error.is_timeout();
        }
        if let Some(error) = error.downcast_ref::<std::io::Error>() {
            evidence.io_kind = match error.kind() {
                std::io::ErrorKind::TimedOut => "timed_out",
                std::io::ErrorKind::ConnectionReset => "connection_reset",
                std::io::ErrorKind::ConnectionAborted => "connection_aborted",
                std::io::ErrorKind::ConnectionRefused => "connection_refused",
                std::io::ErrorKind::BrokenPipe => "broken_pipe",
                std::io::ErrorKind::NotConnected => "not_connected",
                std::io::ErrorKind::UnexpectedEof => "unexpected_eof",
                _ => "other",
            };
            evidence.io_raw_os_error = error.raw_os_error();
            if error.kind() == std::io::ErrorKind::TimedOut {
                evidence.timeout_source = "io_timeout";
            }
        }
        source = error.source();
    }
    if evidence.hyper_timeout && evidence.timeout_source == "http_client_timeout_unresolved" {
        evidence.timeout_source = "hyper_timeout";
    }
}

fn classify_reqwest_send_error(error: reqwest::Error) -> ProxySendError {
    if error.is_connect() {
        return ProxySendError::RetryableConnection("connect");
    }
    // Do not replay ambiguous POST delivery. Persist only allowlisted error
    // classes; the error may contain the upstream URL and must not escape.
    let kind = if error.is_timeout() {
        TransportFailureKind::Timeout
    } else if error.is_body() {
        TransportFailureKind::Body
    } else if error.is_decode() {
        TransportFailureKind::Decode
    } else if error.is_request() {
        TransportFailureKind::Request
    } else {
        TransportFailureKind::Other
    };
    ProxySendError::NonRetryableTransport(kind)
}

async fn translate_compact_carrier(
    response: UpstreamResponse,
    format: CompactOutput,
    request_id: Uuid,
    scratch_archive: crate::archive::ArchiveStore,
    scratch_database: Option<crate::db::Database>,
    capture: CarrierCapture,
) -> Result<UpstreamResponse, ProxySendError> {
    let wrap_as_sse = format.sse;
    let status = response.status();
    // Only successful compact payloads require translation. Preserve an
    // upstream rejection as a live response so ordinary error handling owns
    // its body, accounting, and delivery without waiting for EOF here.
    if !status.is_success() {
        return Ok(response);
    }
    let version = response.version();
    let mut headers = response.headers().clone();
    let input = BodyCarrier::capture(
        response
            .bytes_stream()
            .map(|chunk| chunk.map_err(|_| AppError::internal("compact_capture"))),
        capture,
    )
    .await
    .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let runtime = tokio::runtime::Handle::current();
    let staging = compact_staging(request_id)?;
    let output_capture = CarrierCapture::derived_from(&input, staging);
    let (plan_sender, plan_receiver) = tokio::sync::mpsc::channel::<Bytes>(2);
    let plan_stream = futures_util::stream::unfold(plan_receiver, |mut receiver| async move {
        receiver
            .recv()
            .await
            .map(|bytes| (Ok::<_, AppError>(bytes), receiver))
    });
    let (sender, receiver) = tokio::sync::mpsc::channel::<Bytes>(2);
    let output_stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver
            .recv()
            .await
            .map(|bytes| (Ok::<_, AppError>(bytes), receiver))
    });
    struct CancelTranslation(
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::sync::Arc<tokio::sync::Notify>,
    );
    impl Drop for CancelTranslation {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
            self.1.notify_waiters();
        }
    }
    let cancellation = CancelTranslation(
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        std::sync::Arc::new(tokio::sync::Notify::new()),
    );
    let cancelled = cancellation.0.clone();
    let wake = cancellation.1.clone();
    let key = compact_staging(request_id)?;
    let scope = match scratch_database {
        Some(database) => {
            crate::archive::scratch_scope::ScratchScope::new(scratch_archive, database, key)
                .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?
        }
        #[cfg(test)]
        None => crate::archive::scratch_scope::ScratchScope::for_test(scratch_archive, key),
        #[cfg(not(test))]
        None => {
            return Err(ProxySendError::AmbiguousResponse(
                "upstream_invalid_response",
            ));
        }
    };
    let lease = input
        .reserve_metadata_workspace(crate::json_source::pager::WORKSPACE_BYTES)
        .await
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let index = crate::json_source::index::Index::scratch(
        scope,
        lease,
        runtime.clone(),
        cancelled.clone(),
        wake.clone(),
        input.clone(),
    )
    .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let worker = tokio::task::spawn_blocking(move || {
        let translated = super::compact_file::prepare_carrier(
            input,
            CompactWriter {
                sender,
                position: 0,
            },
            format,
            cancelled,
            runtime,
            wake,
            index,
        )?;
        Ok::<_, &'static str>(translated.close_output())
    });
    let capture = BodyCarrier::capture(output_stream, output_capture);
    let (prepared, output) = tokio::join!(worker, capture);
    let prepared = prepared
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let output =
        output.map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    // Stages never compete while retaining an unfinished sibling carrier.
    let plan_capture = CarrierCapture::derived_from(&output, compact_staging(request_id)?);
    let cancelled = cancellation.0.clone();
    let worker = tokio::task::spawn_blocking(move || {
        let translated = prepared.finish(
            CompactWriter {
                sender: plan_sender,
                position: 0,
            },
            wrap_as_sse,
            &cancelled,
        )?;
        drop(translated.pieces);
        Ok::<_, &'static str>((translated.evidence, translated.physical_body_bytes))
    });
    let (translated, pieces) =
        tokio::join!(worker, BodyCarrier::capture(plan_stream, plan_capture));
    let (evidence, physical_body_bytes) = translated
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let pieces =
        pieces.map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
    let content_type = if wrap_as_sse {
        HeaderValue::from_static("text/event-stream")
    } else {
        HeaderValue::from_static("application/json")
    };
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::CONTENT_ENCODING);
    headers.insert(header::CONTENT_TYPE, content_type);
    let stream = compact_carrier_stream(
        output,
        pieces,
        physical_body_bytes,
        evidence.expected_body_bytes(),
    );
    Ok(UpstreamResponse::ValidatedCompact {
        status,
        headers,
        version,
        content_length: None,
        stream,
        evidence,
    })
}

fn compact_staging(
    request: Uuid,
) -> Result<crate::archive_staging::ArchiveStagingKey, ProxySendError> {
    use crate::archive_staging::*;
    ArchiveStagingKey::new(
        ArchiveStagingOwner::ProxyRequest(request),
        ArchiveStagingPurpose::Response,
        Uuid::new_v4(),
    )
    .map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))
}

struct CompactWriter {
    sender: tokio::sync::mpsc::Sender<Bytes>,
    position: u64,
}
impl std::io::Write for CompactWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = bytes.len().min(crate::json_source::CHUNK);
        if count == 0 {
            return Ok(0);
        }
        self.sender
            .blocking_send(Bytes::copy_from_slice(&bytes[..count]))
            .map_err(|_| std::io::Error::other("compact_capture_closed"))?;
        self.position += count as u64;
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl std::io::Seek for CompactWriter {
    fn seek(&mut self, offset: std::io::SeekFrom) -> std::io::Result<u64> {
        match offset {
            std::io::SeekFrom::Current(0) => Ok(self.position),
            // Translation initializes and finally rewinds its output. The sealed
            // carrier is replayed separately; neither operation changes bytes.
            std::io::SeekFrom::Start(0) => Ok(0),
            _ => Err(std::io::Error::other("compact_output_seek")),
        }
    }
}

fn compact_carrier_stream(
    output: std::sync::Arc<BodyCarrier>,
    pieces: std::sync::Arc<BodyCarrier>,
    physical_bytes: u64,
    expected_bytes: u64,
) -> crate::api::proxy::upstream_response::UpstreamByteStream {
    Box::pin(futures_util::stream::try_unfold(
        (output, pieces, 0u64, None::<std::ops::Range<u64>>, 0u64),
        move |(output, pieces, mut plan_at, mut active, mut delivered)| async move {
            loop {
                if let Some(range) = active.as_mut() {
                    let count =
                        (range.end - range.start).min(crate::json_source::CHUNK as u64) as usize;
                    let bytes = pieces
                        .read_leased_source_chunk(&output, range.start, count)
                        .await
                        .map_err(|_| "upstream_invalid_response")?;
                    range.start += count as u64;
                    if range.start == range.end {
                        active = None;
                    }
                    delivered += count as u64;
                    if delivered > expected_bytes {
                        return Err("upstream_invalid_response");
                    }
                    return Ok(Some((bytes, (output, pieces, plan_at, active, delivered))));
                }
                if plan_at == pieces.len() {
                    if delivered != expected_bytes || output.len() != physical_bytes {
                        return Err("upstream_invalid_response");
                    }
                    return Ok(None);
                }
                let mut header = [0; 9];
                pieces
                    .read_into(plan_at, &mut header)
                    .await
                    .map_err(|_| "upstream_invalid_response")?;
                plan_at += 9;
                let first = u64::from_le_bytes(header[1..].try_into().unwrap());
                match header[0] {
                    0 => {
                        let mut word = [0; 8];
                        pieces
                            .read_into(plan_at, &mut word)
                            .await
                            .map_err(|_| "upstream_invalid_response")?;
                        plan_at += 8;
                        let end = u64::from_le_bytes(word);
                        if first > end || end > physical_bytes {
                            return Err("upstream_invalid_response");
                        }
                        if first != end {
                            active = Some(first..end);
                        }
                    }
                    1 => {
                        if first > 256 {
                            return Err("upstream_invalid_response");
                        }
                        if first == 0 {
                            continue;
                        }
                        let bytes = pieces
                            .read_leased_chunk(plan_at, first as usize)
                            .await
                            .map_err(|_| "upstream_invalid_response")?;
                        plan_at += first;
                        delivered += first;
                        if delivered > expected_bytes {
                            return Err("upstream_invalid_response");
                        }
                        return Ok(Some((bytes, (output, pieces, plan_at, active, delivered))));
                    }
                    _ => return Err("upstream_invalid_response"),
                }
            }
        },
    ))
}

#[cfg(test)]
async fn translate_new_api_compact_v2(
    response: UpstreamResponse,
    sse: bool,
    _path: &std::path::Path,
) -> Result<UpstreamResponse, ProxySendError> {
    let archive = crate::archive::ArchiveStore::memory_for_test();
    translate_compact_carrier(
        response,
        CompactOutput {
            sse,
            summary: false,
        },
        Uuid::new_v4(),
        archive.clone(),
        None,
        CarrierCapture::new(
            std::sync::Arc::new(crate::gateway_body::memory::ProxyMemoryBudget::new(
                256 * 1024 * 1024,
            )),
            Some(archive),
            compact_staging(Uuid::new_v4())?,
        ),
    )
    .await
}

#[cfg(test)]
fn compact_file_stream(
    output: std::fs::File,
    pieces: std::fs::File,
    physical_bytes: u64,
    expected_bytes: u64,
) -> crate::api::proxy::upstream_response::UpstreamByteStream {
    let source: crate::api::proxy::upstream_response::UpstreamByteStream =
        Box::pin(futures_util::stream::try_unfold(
            (
                tokio::fs::File::from_std(output),
                tokio::fs::File::from_std(pieces),
                None::<std::ops::Range<u64>>,
            ),
            move |(mut file, mut plan, mut active)| async move {
                loop {
                    if let Some(range) = active.as_mut() {
                        let length = (range.end - range.start).min(64 * 1024) as usize;
                        let mut bytes = vec![0; length];
                        file.read_exact(&mut bytes)
                            .await
                            .map_err(|_| "upstream_compact_spool_read_failed")?;
                        range.start += length as u64;
                        if range.start == range.end {
                            active = None;
                        }
                        return Ok(Some((Bytes::from(bytes), (file, plan, active))));
                    }
                    let mut tag = [0];
                    if plan
                        .read(&mut tag)
                        .await
                        .map_err(|_| "upstream_compact_spool_read_failed")?
                        == 0
                    {
                        file.seek(std::io::SeekFrom::Start(physical_bytes))
                            .await
                            .map_err(|_| "upstream_compact_spool_read_failed")?;
                        if file
                            .read(&mut [0; 1])
                            .await
                            .map_err(|_| "upstream_compact_spool_read_failed")?
                            != 0
                        {
                            return Err("upstream_compact_spool_read_failed");
                        }
                        return Ok(None);
                    }
                    let first = plan
                        .read_u64_le()
                        .await
                        .map_err(|_| "upstream_compact_spool_read_failed")?;
                    match tag[0] {
                        0 => {
                            let end = plan
                                .read_u64_le()
                                .await
                                .map_err(|_| "upstream_compact_spool_read_failed")?;
                            if first > end || end > physical_bytes {
                                return Err("upstream_compact_spool_read_failed");
                            }
                            if first == end {
                                continue;
                            }
                            file.seek(std::io::SeekFrom::Start(first))
                                .await
                                .map_err(|_| "upstream_compact_spool_read_failed")?;
                            active = Some(first..end);
                        }
                        1 => {
                            // Literals are generated protocol punctuation and event names,
                            // never provider data. Their record has a fixed representation.
                            let mut literal = [0; 256];
                            let length = usize::try_from(first)
                                .map_err(|_| "upstream_compact_spool_read_failed")?;
                            let bytes = literal
                                .get_mut(..length)
                                .ok_or("upstream_compact_spool_read_failed")?;
                            plan.read_exact(bytes)
                                .await
                                .map_err(|_| "upstream_compact_spool_read_failed")?;
                            if bytes.is_empty() {
                                continue;
                            }
                            return Ok(Some((Bytes::copy_from_slice(bytes), (file, plan, active))));
                        }
                        _ => return Err("upstream_compact_spool_read_failed"),
                    }
                }
            },
        ));
    // Retain one chunk until the next read confirms progress or exact EOF. In
    // particular a completed SSE event cannot escape before its file tail has
    // been verified. These are chunk buffers, not whole-event buffers.
    Box::pin(futures_util::stream::try_unfold(
        (source, None::<Bytes>, 0u64, false),
        move |(mut source, mut pending, mut read_bytes, finished)| async move {
            if finished {
                return Ok(None);
            }
            loop {
                let Some(next) = source.next().await else {
                    if read_bytes != expected_bytes {
                        return Err("upstream_compact_spool_read_failed");
                    }
                    return Ok(pending
                        .take()
                        .map(|chunk| (chunk, (source, None, read_bytes, true))));
                };
                let next = next?;
                read_bytes = read_bytes
                    .checked_add(next.len() as u64)
                    .filter(|count| *count <= expected_bytes)
                    .ok_or("upstream_compact_spool_read_failed")?;
                if let Some(chunk) = pending.replace(next) {
                    return Ok(Some((chunk, (source, pending, read_bytes, false))));
                }
            }
        },
    ))
}

#[cfg(test)]
async fn new_compact_file(spool_path: &std::path::Path) -> Result<tokio::fs::File, ProxySendError> {
    tokio::fs::create_dir_all(spool_path)
        .await
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_compact_spool_unavailable"))?;
    let directory = spool_path.to_owned();
    let file = tokio::task::spawn_blocking(move || tempfile::tempfile_in(directory))
        .await
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_compact_spool_unavailable"))?
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_compact_spool_unavailable"))?;
    Ok(tokio::fs::File::from_std(file))
}

#[cfg(test)]
async fn capture_compact_body<Error>(
    stream: impl futures_util::Stream<Item = Result<Bytes, Error>>,
    spool_path: &std::path::Path,
) -> Result<tokio::fs::File, ProxySendError> {
    tokio::pin!(stream);
    let mut file = new_compact_file(spool_path).await?;
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|_| ProxySendError::AmbiguousResponse("upstream_invalid_response"))?;
        file.write_all(&chunk).await.map_err(|_| {
            ProxySendError::AmbiguousResponse("upstream_compact_spool_write_failed")
        })?;
    }
    file.flush()
        .await
        .map_err(|_| ProxySendError::AmbiguousResponse("upstream_compact_spool_write_failed"))?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[cfg(feature = "experimental-plugin-revisions")]
    #[tokio::test]
    async fn signed_kimi_metadata_reaches_supplier_once_without_changing_request_or_sse_bytes() {
        use crate::plugin::{
            PluginRuntime,
            application::{ApplicationPlugins, PreinstalledInventory, PublishApplicationPlugin},
            lifecycle::{PluginGrant, manifest_digest},
        };
        use futures_util::StreamExt;
        use std::{collections::BTreeMap, sync::Arc};
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header as matches_header, method, path},
        };

        const REQUEST: &[u8] = br#"{"stream":true, "model":"kimi-fixture", "messages":[{"role":"user","content":"fixture"}]}"#;
        const SSE: &[u8] = b"data: {\"choices\":[]}\n\ndata: [DONE]\n\n";
        const MESSAGES_REQUEST: &[u8] = br#"{"stream":true, "model":"kimi-fixture", "max_tokens":16, "messages":[{"role":"user","content":"fixture"}]}"#;
        const MESSAGES_SSE: &[u8] = b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let (state, directory) = crate::api::tests::test_state().await;
        let root = directory.path().join("signed-forward");
        std::fs::create_dir(&root).unwrap();
        let package_id = "kimi-forward-fixture";
        let package_digest = format!("sha256:{}", "a".repeat(64));
        let manifest = json!({
            "id": package_id, "version": "1.0.0", "wit_version": "0.2.0", "wasm": null,
            "contributions": {"provider_forward": {
                "provider_id": "kimi-oauth", "api_version": "provider-forward-v1", "method": "post",
                "decision": "forward", "path": "host", "headers": {
                    "user-agent": concat!("memeloop-token-center/", env!("CARGO_PKG_VERSION")),
                    "x-msh-platform": "MemeLoop",
                    "x-msh-version": env!("CARGO_PKG_VERSION"),
                    "x-msh-device-name": "memeloop-token-center",
                    "x-msh-device-model": "Linux",
                    "x-fixture-signed-forward": "selected"
                }
            }}
        });
        let manifest_path = root.join("plugin.json");
        for forbidden in [
            "authorization",
            "x-msh-device-id",
            "anthropic-version",
            "anthropic-beta",
            "x-claude-code-client-extension",
            "x-claude-code-telemetry-event",
            "x-claude-code-analytics-session",
        ] {
            let mut rejected_manifest = manifest.clone();
            rejected_manifest["contributions"]["provider_forward"]["headers"][forbidden] =
                json!("untrusted-fixture-header");
            std::fs::write(
                &manifest_path,
                serde_json::to_vec(&rejected_manifest).unwrap(),
            )
            .unwrap();
            assert!(
                crate::plugin::validate_plugin_package(&root).is_err(),
                "accepted host-owned header {forbidden}"
            );
        }
        std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        std::fs::write(root.join(".mtc-oci-install.json"), serde_json::to_vec(&json!({
            "format_version": 1, "source": "ghcr.io/example/kimi-forward-fixture", "digest": package_digest, "signature_policy": "cosign-public-key"
        })).unwrap()).unwrap();
        let runtime = PluginRuntime::load(root.to_str(), state.db.clone()).unwrap();
        let manifest = runtime.manifests().pop().unwrap();
        let grant = PluginGrant {
            version: manifest.version.clone(),
            capabilities: Vec::new(),
            manifest_digest: manifest_digest(&manifest).unwrap(),
            identity: runtime.package_identities().remove(package_id).unwrap(),
        };
        let authority = Arc::new(
            ApplicationPlugins::new(
                state.db.clone(),
                BTreeMap::from([(
                    "signed-forward".into(),
                    PreinstalledInventory {
                        root,
                        grants: BTreeMap::from([(package_id.into(), vec![grant])]),
                    },
                )]),
                &state.plugins,
            )
            .unwrap(),
        );
        authority
            .publish(
                PublishApplicationPlugin {
                    inventory_id: "signed-forward".into(),
                    expected_revision: 0,
                },
                "signed-forward-fixture-publish",
            )
            .await
            .unwrap();
        let mut state = state
            .with_pinned_application_plugins(authority.request_snapshot().await.unwrap().unwrap());

        let upstream = MockServer::start().await;
        // Exercise the normal control and transport paths without resolving or
        // contacting a real provider. Only the fixture's endpoint const changes.
        state.providers.set_config_base_url_for_test(
            crate::oauth::managed::kimi::PROVIDER_DRIVER,
            &upstream.uri(),
        );
        let (account, credential) = exercise_signed_forward_binding_put(
            &state,
            &upstream.uri(),
            package_id,
            &package_digest,
        )
        .await;
        let legacy_headers = crate::oauth::managed::kimi::apply_headers(
            crate::build_http_client().unwrap().post(upstream.uri()),
            &credential,
        )
        .unwrap()
        .build()
        .unwrap();
        for (supplier_path, response) in [
            ("/v1/chat/completions", SSE),
            ("/v1/messages", MESSAGES_SSE),
        ] {
            Mock::given(method("POST"))
                .and(path(supplier_path))
                .and(matches_header("x-fixture-signed-forward", "selected"))
                .and(matches_header("x-msh-device-id", "fixture-device"))
                .and(matches_header("authorization", "Bearer fixture-access"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(response.to_vec(), "text/event-stream"),
                )
                .expect(1)
                .mount(&upstream)
                .await;
        }
        let mut route = PreparedProxyRoute {
            request_workspace: None,
            inspect_stream_rejection: false,
            route: ResolvedUpstream {
                route_id: Uuid::now_v7(),
                account_id: account.id,
                transport_revision: account.updated_at,
                credential_generation: account.credential_generation,
                driver: account.driver,
                base_url: upstream.uri(),
                config: account.config,
                upstream_model: "kimi-fixture".into(),
                credential,
            },
            forwarded_body: Bytes::from_static(REQUEST),
            component_input_bytes: 0,
            upstream_stream: true,
            codex: None,
            component_request: None,
            responses_chat: None,
            upstream_path: "/v1/chat/completions",
            wait_for_compaction: false,
            compact_v2_bridge: false,
            wrap_compact_as_sse: false,
            responses_anthropic: None,
        };
        let bound_config = route.route.config.clone();
        route.route.config["provider_forward"]["package_digest"] =
            json!(format!("sha256:{}", "b".repeat(64)));
        let result = send_reqwest_proxy_route_with_preparation(
            &state,
            &HeaderMap::new(),
            Protocol::OpenAiChat,
            Uuid::now_v7(),
            &route,
            1,
            None,
            async { panic!("incorrect signed binding reached transport preparation") },
        )
        .await;
        assert!(matches!(result, Err(ProxySendError::CandidateUnavailable)));
        assert!(upstream.received_requests().await.unwrap().is_empty());

        route.route.config = bound_config;
        let mut messages_headers = HeaderMap::new();
        messages_headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        messages_headers.append("anthropic-beta", HeaderValue::from_static("feature-one"));
        messages_headers.append("anthropic-beta", HeaderValue::from_static("feature-two"));
        messages_headers.append(
            "x-claude-code-client-extension",
            HeaderValue::from_static("fixture"),
        );
        for (protocol, headers, supplier_path, request, response) in [
            (
                Protocol::OpenAiChat,
                HeaderMap::new(),
                "/v1/chat/completions",
                REQUEST,
                SSE,
            ),
            (
                Protocol::AnthropicMessages,
                messages_headers,
                "/v1/messages",
                MESSAGES_REQUEST,
                MESSAGES_SSE,
            ),
        ] {
            route.upstream_path = supplier_path;
            route.forwarded_body = Bytes::from_static(request);
            let result = send_reqwest_proxy_route_with_preparation(
                &state,
                &headers,
                protocol,
                Uuid::now_v7(),
                &route,
                1,
                None,
                async { Ok(crate::build_http_client().unwrap()) },
            )
            .await
            .unwrap();
            assert_eq!(result.response.status(), StatusCode::OK);
            let mut stream = result.response.bytes_stream();
            let mut body = Vec::new();
            while let Some(chunk) = stream.next().await {
                body.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(body, response);
        }
        let received = upstream.received_requests().await.unwrap();
        assert_eq!(received.len(), 2);
        for (request, body) in received.iter().zip([REQUEST, MESSAGES_REQUEST]) {
            assert_eq!(request.body, body);
            for (name, value) in legacy_headers.headers() {
                assert_eq!(
                    request.headers.get_all(name).iter().collect::<Vec<_>>(),
                    [value]
                );
            }
            assert_eq!(request.headers.get_all("authorization").iter().count(), 1);
        }
        let protocol_headers = [
            ("anthropic-version", "2023-06-01"),
            ("anthropic-beta", "feature-one,feature-two"),
        ];
        assert!(received.iter().all(|request| {
            !request
                .headers
                .contains_key("x-claude-code-client-extension")
        }));
        for (name, value) in protocol_headers {
            assert!(!received[0].headers.contains_key(name));
            assert_eq!(
                received[1].headers.get_all(name).iter().collect::<Vec<_>>(),
                [&HeaderValue::from_static(value)]
            );
        }
        let mut config = route.route.config;
        config["provider_forward"] = serde_json::Value::Null;
        let control =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let name = "kimi after binding";
        let body = json!({
            "tenant_external_id": "forward-fixture-tenant", "name": name,
            "config": config, "expected_updated_at": route.route.transport_revision,
        });
        assert_eq!(
            signed_forward_put(
                control,
                route.route.account_id,
                &state.config.service_token,
                body
            )
            .await,
            StatusCode::OK
        );
        let (unbound, _) = state
            .db
            .upstream_account_with_credential(
                route.route.account_id,
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        assert!(unbound.config.get("provider_forward").is_none());
        assert_eq!(
            unbound.credential_generation,
            route.route.credential_generation
        );
        assert!(
            state
                .providers
                .bound_forward_plan(&route.route.driver, &unbound.config)
                .unwrap()
                .is_none()
        );
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    async fn exercise_signed_forward_binding_put(
        state: &AppState,
        base_url: &str,
        package_id: &str,
        package_digest: &str,
    ) -> (crate::provider::UpstreamAccountView, UpstreamCredential) {
        let tenant = "forward-fixture-tenant";
        let key = state.config.key_pepper.as_bytes();
        let bootstrap = &state.config.service_token;
        let mut base_config = crate::oauth::managed::kimi::native_import_config();
        base_config["base_url"] = json!(base_url);
        let account = state.db.create_upstream_account(
            crate::db::CreateUpstreamAccountInput {
                tenant_external_id: tenant.into(),
                name: "kimi before binding".into(),
                driver: crate::oauth::managed::kimi::PROVIDER_DRIVER.into(),
                config: base_config.clone(),
                credential: UpstreamCredential::OAuth {
                    access_token: "fixture-access".into(),
                    refresh_token: Some("fixture-refresh".into()),
                    expires_at: None,
                    header: "authorization".into(),
                    prefix: "Bearer ".into(),
                    adapter_state: Some(
                        json!({"schema":"kimi-oauth-v1","device_id":"fixture-device","scope":"coding","token_type":"Bearer"}),
                    ),
                    proxy_url: None,
                    proxy_network_scope: None,
                },
                oauth_session_id: None,
                oauth_driver: Some(crate::oauth::managed::kimi::PROVIDER_DRIVER.into()),
                oauth_refresh_url: Some(crate::oauth::managed::kimi::TOKEN_ENDPOINT.into()),
            },
            key,
        ).await.unwrap();
        let scoped = state
            .db
            .create_service_token(
                crate::db::CreateServiceTokenInput {
                    tenant_external_id: Some(tenant.into()),
                    name: "forward-fixture-operator".into(),
                    scopes: vec!["providers:write".into()],
                },
                key,
            )
            .await
            .unwrap()
            .token;
        let control =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control);
        let account_id = account.id;
        let put = |token: &str, name: &str, config: serde_json::Value, revision: i64| {
            signed_forward_put(
                control.clone(),
                account_id,
                token,
                json!({
                    "tenant_external_id": tenant, "name": name,
                    "config": config, "expected_updated_at": revision
                }),
            )
        };
        let reload = || state.db.upstream_account_with_credential(account_id, key);
        let binding = json!({"package_id":package_id,"package_digest":package_digest});
        let mut proposed = base_config.clone();
        proposed["provider_forward"] = binding.clone();
        assert_eq!(
            put(&scoped, &account.name, proposed.clone(), account.updated_at).await,
            StatusCode::FORBIDDEN
        );
        let mut untrusted = proposed.clone();
        untrusted["provider_forward"]["package_digest"] =
            json!(format!("sha256:{}", "b".repeat(64)));
        assert_eq!(
            put(bootstrap, &account.name, untrusted, account.updated_at).await,
            StatusCode::CONFLICT
        );
        assert!(
            reload()
                .await
                .unwrap()
                .0
                .config
                .get("provider_forward")
                .is_none()
        );

        assert_eq!(
            put(bootstrap, &account.name, proposed, account.updated_at).await,
            StatusCode::OK
        );
        let (bound, _) = reload().await.unwrap();
        assert_eq!(bound.config["provider_forward"], binding);

        let mut clear = base_config.clone();
        clear["provider_forward"] = serde_json::Value::Null;
        assert_eq!(
            put(&scoped, &bound.name, clear.clone(), bound.updated_at).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            put(&scoped, "kimi after binding", base_config, bound.updated_at).await,
            StatusCode::OK
        );
        let (kept, credential) = reload().await.unwrap();
        assert_eq!(kept.name, "kimi after binding");
        assert_eq!(kept.config["provider_forward"], binding);
        assert_eq!(kept.credential_generation, account.credential_generation);
        assert_eq!(
            put(bootstrap, &kept.name, clear.clone(), bound.updated_at).await,
            StatusCode::CONFLICT
        );
        assert_eq!(
            reload().await.unwrap().0.config["provider_forward"],
            binding
        );

        (kept, credential)
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    fn signed_forward_put(
        control: axum::Router,
        account_id: Uuid,
        token: &str,
        body: serde_json::Value,
    ) -> impl Future<Output = StatusCode> + use<> {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;

        let request = Request::put(format!("/internal/v1/upstreams/{account_id}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::from(body.to_string()))
            .unwrap();
        async move { control.oneshot(request).await.unwrap().status() }
    }

    #[tokio::test]
    async fn compact_ram_metadata_growth_ignores_unavailable_database_and_object_store() {
        use crate::gateway_body::memory::ProxyMemoryBudget;
        let database = crate::db::Database::connect("sqlite::memory:")
            .await
            .unwrap();
        database.close().await;
        let (archive, store) =
            crate::archive::ArchiveStore::memory_for_test().with_read_delay_for_test();
        store.config_mut(|config| {
            config.wait_get_per_call = Duration::from_secs(60);
            config.wait_put_per_call = Duration::from_secs(60);
        });
        let memory = std::sync::Arc::new(ProxyMemoryBudget::new(4 * 1024 * 1024));
        let unknown_key = "unknown".repeat(20_000);
        let mut fixture =
            json!({"id":"ram-only","output":[{"type":"compaction","encrypted_content":"opaque"}]});
        fixture
            .as_object_mut()
            .unwrap()
            .insert(unknown_key.clone(), json!("preserved"));
        let response: reqwest::Response = http::Response::builder()
            .status(200)
            .body(reqwest::Body::from(serde_json::to_vec(&fixture).unwrap()))
            .unwrap()
            .into();
        let request_id = Uuid::new_v4();
        let translated = tokio::time::timeout(
            Duration::from_secs(2),
            translate_compact_carrier(
                response.into(),
                CompactOutput {
                    sse: false,
                    summary: false,
                },
                request_id,
                archive.clone(),
                Some(database),
                CarrierCapture::new(
                    memory.clone(),
                    Some(archive),
                    compact_staging(request_id).unwrap(),
                ),
            ),
        )
        .await
        .expect("RAM-only compact must not wait for PostgreSQL or S3")
        .unwrap();
        let mut stream = translated.bytes_stream();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk.unwrap());
            }
        })
        .await
        .expect("RAM replay must not force object publication");
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value[&unknown_key], "preserved");
        assert_eq!(value["output"][0]["encrypted_content"], "opaque");
        drop(stream);
        assert_eq!(memory.snapshot().0, 0);
    }

    #[test]
    fn transport_timeout_evidence_distinguishes_local_deadline_from_io_without_error_text() {
        let deadline = send_error_evidence(None);
        assert_eq!(deadline.timeout_source, "account_request_deadline");
        assert_eq!(deadline.phase, "before_response_headers");
        let mut io = deadline;
        let error = std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "sensitive upstream URL and authorization must never enter diagnostics",
        );
        observe_error_sources(&error, &mut io);
        assert_eq!(io.timeout_source, "io_timeout");
        assert_eq!(io.io_kind, "timed_out");
        assert_eq!(io.io_raw_os_error, None);
        assert!(!format!("{io:?}").contains("sensitive"));
    }

    #[tokio::test]
    async fn real_http_client_timeout_retains_before_headers_phase_without_url_or_replay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            // Keep the accepted socket alive without producing response headers.
            std::future::pending::<()>().await;
            drop(socket);
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(50))
            .build()
            .unwrap();
        let error = client
            .get(format!("http://{address}/?token=diagnostic-secret"))
            .send()
            .await
            .unwrap_err();
        let evidence = send_error_evidence(Some(&error));
        assert_eq!(evidence.phase, "before_response_headers");
        assert_eq!(evidence.timeout_source, "http_client_timeout_unresolved");
        assert_eq!(evidence.io_kind, "none");
        assert!(!format!("{evidence:?}").contains("diagnostic-secret"));
        assert!(matches!(
            classify_reqwest_send_error(error),
            ProxySendError::NonRetryableTransport(TransportFailureKind::Timeout)
        ));
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn generic_group_connection_failure_keeps_the_sticky_exit() {
        let account_id = Uuid::now_v7();
        let groups = crate::db::TransportProxyGroups::parse(
            &json!([{
                "account_id":account_id, "version":1,
                "proxies":["socks5h://10.20.30.40:1080", "socks5h://10.20.30.41:1080"]
            }])
            .to_string(),
            b"generic-http-fixture-key",
        )
        .unwrap();
        let credential: UpstreamCredential = serde_json::from_value(json!({
            "type":"oauth", "access_token":"fixture", "proxy_url":"socks5h://10.20.30.40:1080", "proxy_network_scope":"private"
        })).unwrap();
        let selected = groups.select(account_id, 1, &credential).unwrap();
        selected.request_independent_probe();
        assert_eq!(
            groups.select(account_id, 1, &credential).unwrap().member(),
            Some(0)
        );
        assert!(groups.advance_sticky_after_probe(account_id));
        assert_eq!(
            groups.select(account_id, 1, &credential).unwrap().member(),
            Some(1)
        );
        assert!(groups.advance_sticky_after_probe(account_id));
        assert_eq!(
            groups.select(account_id, 1, &credential).unwrap().member(),
            Some(0)
        );
    }

    fn compact_response(status: StatusCode, body: &'static str) -> reqwest::Response {
        http::Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::from(body))
            .unwrap()
            .into()
    }

    #[tokio::test]
    async fn compact_translation_preserves_upstream_error_status_headers_and_body() {
        let directory = tempfile::tempdir().unwrap();
        let response = translate_new_api_compact_v2(
            compact_response(StatusCode::TOO_MANY_REQUESTS, "private-canary error").into(),
            true,
            directory.path(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let mut stream = response.bytes_stream();
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            Bytes::from_static(b"private-canary error")
        );
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn compact_rejection_returns_before_body_is_polled() {
        let directory = tempfile::tempdir().unwrap();
        for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::BAD_GATEWAY] {
            let body = futures_util::stream::poll_fn(
                |_| -> std::task::Poll<Option<Result<Bytes, std::io::Error>>> {
                    panic!("compact translation must not poll an upstream rejection body")
                },
            );
            let response: reqwest::Response = http::Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, "text/plain")
                .header(header::RETRY_AFTER, "7")
                .body(reqwest::Body::wrap_stream(body))
                .unwrap()
                .into();
            let response = translate_new_api_compact_v2(response.into(), true, directory.path())
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain");
            assert_eq!(response.headers()[header::RETRY_AFTER], "7");
            assert!(matches!(response, UpstreamResponse::Reqwest(_)));
        }
    }

    #[tokio::test]
    async fn compact_translation_never_returns_completed_for_failed_or_incomplete_body() {
        let directory = tempfile::tempdir().unwrap();
        for body in [
            r#"{"status":"failed","output":[{"type":"compaction","encrypted_content":"opaque"}]}"#,
            r#"{"status":"incomplete","output":[{"type":"compaction","encrypted_content":"opaque"}]}"#,
        ] {
            for wrap_as_sse in [false, true] {
                let result = translate_new_api_compact_v2(
                    compact_response(StatusCode::OK, body).into(),
                    wrap_as_sse,
                    directory.path(),
                )
                .await;
                assert!(matches!(
                    result,
                    Err(ProxySendError::AmbiguousResponse(
                        "upstream_invalid_response"
                    ))
                ));
            }
        }
    }

    #[tokio::test]
    async fn compact_file_validation_evidence_survives_body_timeout_wrapper() {
        let directory = tempfile::tempdir().unwrap();
        let response = translate_new_api_compact_v2(
            compact_response(
                StatusCode::OK,
                r#"{"id":"response-compact","usage":{"input_tokens":11,"output_tokens":3},"output":[{"type":"compaction","encrypted_content":"opaque"}]}"#,
            ).into(),
            true,
            directory.path(),
        )
        .await
        .unwrap();
        let evidence = response.validated_compact().expect("host evidence");
        let length = evidence.expected_body_bytes();
        assert_eq!(evidence.summary().usage.unwrap().input_tokens, 11);
        let response = response.with_body_timeouts(
            tokio::time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        let evidence = response.validated_compact().expect("preserved evidence");
        assert_eq!(evidence.expected_body_bytes(), length);
        assert_eq!(evidence.summary().usage.unwrap().output_tokens, 3);
        let mut stream = response.bytes_stream();
        let mut received = 0u64;
        while let Some(chunk) = stream.next().await {
            received += chunk.unwrap().len() as u64;
        }
        assert_eq!(received, length);
    }

    #[tokio::test]
    async fn compact_body_capture_preserves_chunks_and_empty_chunks() {
        let directory = tempfile::tempdir().unwrap();
        let stream = futures_util::stream::iter([
            Ok::<_, &'static str>(Bytes::from_static(b"ab")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"cd")),
        ]);
        let mut file = capture_compact_body(stream, directory.path())
            .await
            .unwrap();
        tokio::io::AsyncSeekExt::rewind(&mut file).await.unwrap();
        let mut body = Vec::new();
        file.read_to_end(&mut body).await.unwrap();
        assert_eq!(body, b"abcd");
    }

    #[tokio::test]
    async fn compact_body_capture_has_no_old_64_mib_cutoff() {
        let directory = tempfile::tempdir().unwrap();
        let chunk = Bytes::from(vec![b'x'; 64 * 1024]);
        let count = 1025usize;
        let stream =
            futures_util::stream::iter((0..count).map(|_| Ok::<_, &'static str>(chunk.clone())));
        let file = capture_compact_body(stream, directory.path())
            .await
            .unwrap();
        assert_eq!(
            file.metadata().await.unwrap().len(),
            (count * chunk.len()) as u64
        );
    }

    #[tokio::test]
    async fn compact_body_read_failure_preserves_ambiguous_nonreplayable_error() {
        let directory = tempfile::tempdir().unwrap();
        let stream =
            futures_util::stream::iter([Ok(Bytes::from_static(b"partial")), Err("private-canary")]);
        assert!(matches!(
            capture_compact_body(stream, directory.path()).await,
            Err(ProxySendError::AmbiguousResponse(
                "upstream_invalid_response"
            ))
        ));
    }

    #[tokio::test]
    async fn compact_file_tail_requires_exact_eof_before_last_chunk() {
        use std::io::{Seek as _, Write as _};
        for (body, expected, expected_error) in [
            (b"complete".as_slice(), 8u64, false),
            (b"short".as_slice(), 8, true),
            (b"unexpected-tail".as_slice(), 8, true),
        ] {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(body).unwrap();
            file.rewind().unwrap();
            let mut plan = tempfile::tempfile().unwrap();
            plan.write_all(&[0]).unwrap();
            plan.write_all(&0u64.to_le_bytes()).unwrap();
            plan.write_all(&expected.to_le_bytes()).unwrap();
            plan.rewind().unwrap();
            let mut stream = compact_file_stream(file, plan, expected, expected);
            let first = stream.next().await.unwrap();
            if expected_error {
                assert_eq!(first.unwrap_err(), "upstream_compact_spool_read_failed");
            } else {
                assert_eq!(first.unwrap(), body);
                assert!(stream.next().await.is_none());
            }
        }
    }

    #[test]
    fn preparation_logs_only_fixed_categories_and_dispatch_state() {
        use std::sync::{Arc, Mutex};
        #[derive(Clone)]
        struct Writer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = Writer(captured.clone());
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(move || sink.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            log_preparation_failure(
                Uuid::nil(),
                Uuid::nil(),
                Some(&AppError::BadRequest(
                    "https://user:secret@example.test/?token=secret".into(),
                )),
            );
            log_preparation_failure(Uuid::nil(), Uuid::nil(), None);
        });
        let output = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
        assert!(!output.contains("secret"));
        assert!(!output.contains("example.test"));
        let events: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0]["fields"]["failure_category"],
            "destination_rejected"
        );
        assert_eq!(
            events[1]["fields"]["failure_category"],
            "preparation_timeout"
        );
        for event in events {
            assert_eq!(event["fields"]["dispatched"], false);
            assert_eq!(event["fields"]["stage"], "http_json_preparation");
        }
    }

    #[tokio::test]
    async fn real_route_execute_observes_error_headers_and_disconnect_without_headers() {
        use std::sync::{Arc, Mutex};
        use tracing::instrument::WithSubscriber as _;
        #[derive(Clone)]
        struct Writer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let (state, _directory) = crate::api::tests::test_state().await;
        for headers_arrive in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut input = [0u8; 4096];
                let _ = socket.read(&mut input).await.unwrap();
                if headers_arrive {
                    socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                }
            });
            let request_id = Uuid::now_v7();
            let account_id = Uuid::now_v7();
            let route = PreparedProxyRoute {
                request_workspace: None,
                inspect_stream_rejection: false,
                route: ResolvedUpstream {
                    route_id: Uuid::now_v7(),
                    account_id,
                    transport_revision: 42,
                    credential_generation: 7,
                    driver: "http-json".into(),
                    base_url: "http://unused.invalid".into(),
                    config: json!({"timeout_seconds": 1}),
                    upstream_model: "preparation-test".into(),
                    credential: UpstreamCredential::None,
                },
                forwarded_body: Bytes::from_static(b"{}"),
                component_input_bytes: 0,
                upstream_stream: false,
                codex: None,
                component_request: None,
                responses_chat: None,
                upstream_path: "/v1/chat/completions",
                wait_for_compaction: false,
                compact_v2_bridge: false,
                wrap_compact_as_sse: false,
                responses_anthropic: None,
            };

            let mut route = route;
            route.route.base_url = format!("http://{address}");
            let captured = Arc::new(Mutex::new(Vec::new()));
            let sink = Writer(captured.clone());
            let subscriber = tracing_subscriber::fmt()
                .json()
                .without_time()
                .with_writer(move || sink.clone())
                .finish();
            let context = proxy_diagnostics::Context::new();
            let result = proxy_diagnostics::CONTEXT
                .scope(
                    context,
                    send_reqwest_proxy_route_with_preparation(
                        &state,
                        &HeaderMap::new(),
                        Protocol::OpenAiChat,
                        request_id,
                        &route,
                        3,
                        None,
                        async { Ok(reqwest::Client::new()) },
                    ),
                )
                .with_subscriber(subscriber)
                .await;
            server.await.unwrap();
            if headers_arrive {
                assert!(result.is_ok());
            } else {
                assert!(result.is_err());
            }
            let bytes = captured.lock().unwrap();
            let events: Vec<serde_json::Value> = std::str::from_utf8(&bytes)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|event| event["fields"]["message"] == "proxy upstream execute observation")
                .collect();
            assert_eq!(events.len(), if headers_arrive { 2 } else { 1 });
            assert_eq!(events[0]["fields"]["phase"], "send_started");
            for event in &events {
                assert_eq!(event["fields"]["request_id"], request_id.to_string());
                assert_eq!(event["fields"]["outbound_attempt"], 3);
                assert_eq!(event["fields"]["connect_attempt"], 1);
                assert!(!event.to_string().contains(&address.to_string()));
            }
            if headers_arrive {
                assert_eq!(events[1]["fields"]["phase"], "headers_available");
                assert_eq!(events[1]["fields"]["status"], 503);
                assert!(
                    events[1]["fields"]["elapsed_ms"].as_u64().unwrap()
                        >= events[0]["fields"]["elapsed_ms"].as_u64().unwrap()
                );
            }
        }
    }

    async fn assert_preparation_failure_has_one_terminal_writer(drain_before_terminal: bool) {
        let (mut state, _directory) = crate::api::tests::test_state().await;
        let request_id = Uuid::now_v7();
        // Keep the immediate case cold. For the delayed case, block only the
        // background writer until after the route has returned for failover.
        let held = if drain_before_terminal {
            state.routing_persistence_db = state
                .db
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool_for("routing-persistence");
            Some(
                state
                    .routing_persistence_db
                    .acquire_readiness_connection(
                        &crate::db::DatabaseReadinessProgress::new(),
                        crate::db::DatabaseReadinessStage::Ping,
                    )
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let account_id = Uuid::now_v7();
        let route = PreparedProxyRoute {
            request_workspace: None,
            inspect_stream_rejection: false,
            route: ResolvedUpstream {
                route_id: Uuid::now_v7(),
                account_id,
                transport_revision: 42,
                credential_generation: 7,
                driver: "http-json".into(),
                base_url: "https://preparation.invalid".into(),
                config: json!({"timeout_seconds": 1}),
                upstream_model: "preparation-test".into(),
                credential: UpstreamCredential::None,
            },
            forwarded_body: Bytes::from_static(b"{}"),
            component_input_bytes: 0,
            upstream_stream: false,
            codex: None,
            component_request: None,
            responses_chat: None,
            upstream_path: "/v1/chat/completions",
            wait_for_compaction: false,
            compact_v2_bridge: false,
            wrap_compact_as_sse: false,
            responses_anthropic: None,
        };
        let pool = sqlx::AnyPool::connect(&state.config.database_url)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO upstream_accounts (
                 id, tenant_id, name, driver, auth_kind, config_json, status,
                 credential_generation, created_at, updated_at
             ) VALUES ($1, $2, 'preparation-test', 'http-json', 'none', '{}', 'active', 7, 0, 42)",
        )
        .bind(account_id.to_string())
        .bind(Uuid::now_v7().to_string())
        .execute(&pool)
        .await
        .unwrap();
        let admission = state
            .db
            .claim_upstream_account_attempt_at_revision_with_health_config(
                account_id,
                7,
                42,
                state.config.upstream_health,
                Some(current_gateway_failure_domain()),
            )
            .await
            .unwrap();
        assert!(admission.is_healthy());
        let mut guard = UpstreamAttemptGuard::new(
            &state,
            request_id,
            route.route.route_id,
            account_id,
            7,
            42,
            admission,
            None,
        );
        let result = send_reqwest_proxy_route_with_preparation(
            &state,
            &HeaderMap::new(),
            Protocol::OpenAiChat,
            request_id,
            &route,
            1,
            None,
            async { Err(AppError::BadRequest("fixture rejected target".into())) },
        )
        .await;
        assert!(matches!(result, Err(ProxySendError::CandidateUnavailable)));
        assert_eq!(
            failover_disposition(None, result.as_ref().err(), None),
            super::super::outcome::FailoverDisposition::CandidateNotDispatched
        );
        if let Some(mut held) = held {
            // Advance past the former 250 ms deadline without timing SQLite I/O.
            tokio::time::pause();
            let drained = tokio::time::timeout(
                std::time::Duration::from_millis(300),
                state.routing_persistence.drain(),
            )
            .await;
            tokio::time::resume();
            assert!(drained.is_err(), "diagnostic must still be pending");
            held.return_to_pool().await;
            state.routing_persistence.drain_for_test().await;
            let queue = state.routing_persistence.render_routing();
            assert_eq!(
                state
                    .db
                    .request_upstream_transport_diagnostics(request_id)
                    .await
                    .unwrap()
                    .len(),
                1,
                "{queue}"
            );
        }
        assert!(classify_attempt_failure(&result, None).is_none());
        guard.complete(UpstreamAttemptTerminal::Inconclusive).await;
        state.routing_persistence.drain_for_test().await;
        let diagnostics = state
            .db
            .request_upstream_transport_diagnostics(request_id)
            .await
            .unwrap();
        let queue = state.routing_persistence.render_routing();
        assert!(queue.contains("outcome=\"failed\"} 0\n"), "{queue}");
        assert_eq!(diagnostics.len(), 1, "{queue}");
        let diagnostic = &diagnostics[0];
        assert_eq!(diagnostic.route_id, route.route.route_id);
        assert_eq!(diagnostic.upstream_account_id, account_id);
        assert_eq!(diagnostic.credential_generation, 7);
        assert_eq!(diagnostic.transport_revision, 42);
        assert_eq!(diagnostic.failure_kind, "preparation");
        assert_eq!(diagnostic.failure_stage, "destination_rejected");
        // The queue accepts both the diagnostic and the terminal probe completion.
        assert!(
            queue.contains(
                "memeloop_token_center_routing_persistence_total{outcome=\"accepted\"} 2\n"
            ),
            "{queue}"
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn preparation_failure_immediate_terminal_preserves_diagnostic() {
        assert_preparation_failure_has_one_terminal_writer(false).await;
    }

    #[tokio::test]
    async fn preparation_failure_delayed_terminal_does_not_duplicate_diagnostic() {
        assert_preparation_failure_has_one_terminal_writer(true).await;
    }
}

#[cfg(test)]
mod inference_lifetime_tests;
