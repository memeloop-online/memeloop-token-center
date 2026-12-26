use super::*;

#[cfg(test)]
pub(super) fn parse_cache_usage_contract(value: &Value) -> TokenUsage {
    response_metadata::usage_from_value_checked(value)
        .unwrap()
        .unwrap()
}
pub(crate) use routing::RequestAttemptBudget as MediaAttemptBudget;
pub(crate) use routing::{
    UpstreamAttemptGuard as MediaAttemptGuard, UpstreamAttemptTerminal as MediaAttemptTerminal,
};

pub(crate) async fn classify_media_rate_limit(
    response: reqwest::Response,
) -> crate::db::UpstreamFailureKind {
    classify_archived_media_rate_limit(response.into()).await
}

pub(in crate::api) async fn classify_archived_media_rate_limit(
    response: upstream_response::UpstreamResponse,
) -> crate::db::UpstreamFailureKind {
    let (response, kind) = routing::classify_rate_limit(response).await;
    drop(response);
    kind
}

pub(in crate::api) async fn classify_image_rate_limit(
    response: UpstreamResponse,
) -> (UpstreamResponse, crate::db::UpstreamFailureKind) {
    routing::classify_rate_limit(response).await
}

#[path = "codex_transport.rs"]
pub(in crate::api) mod codex_transport;

mod buffered_carrier;
mod buffered_upstream;
mod independent_probe;
pub(in crate::api) use independent_probe::IndependentProbeTarget;
mod supplier_quota;
use supplier_quota::{observe_quota_body, publish_supplier_quota};
mod chat_sse_usage;
mod conversation_hints;
mod lifecycle;
pub(crate) mod persistence;
mod request_source;
mod response_metadata;
mod routing;
pub(crate) mod session_preferences;
mod sse_capture;
mod streaming;
mod transport_protocol;
pub(in crate::api) mod upstream_error;
pub(in crate::api) mod upstream_response;

#[cfg(test)]
use crate::db::UpstreamFailureKind;
use crate::{
    db::{ProxyRequestUpstreamAttribution, SwitchProxyCandidateInput, UpstreamAttemptAdmission},
    metrics::{UpstreamHealthEvent, UpstreamHealthReason},
    provider::AuthorizedUpstreamCandidate,
};
#[cfg(test)]
use buffered_upstream::read_bounded_upstream;
use buffered_upstream::upstream_error_health_terminal;
use chat_sse_usage::ChatSseUsageContract;
pub(in crate::api) use conversation_hints::safe_conversation_hint as safe_response_id;
use conversation_hints::{client_name, conversation_hints};
use lifecycle::{finish_unavailable, run_bounded_proxy_lifecycle};
use routing::{
    AdmittedProxyRouteInput, CandidatePreparationSummary, CodexRetryTerminal,
    CodexRetryTerminalGuard, NextSendableProxyRouteInput, PlannedProxyRoute, PreparedProxyRoute,
    PreparedRouteReadiness, ProxyRequestContext, ProxyRoutePlanInput, ProxySendError,
    UpstreamAttemptGuard, UpstreamAttemptTerminal, candidate_reservation_bounds,
    exhausted_candidate_error, load_proxy_route, next_planned_proxy_candidate, plan_proxy_route,
    prepare_admitted_proxy_route, prepared_input_reservation_bound, refresh_route_snapshot,
    retain_pinned_text_candidates, send_proxy_route,
};
use upstream_response::UpstreamResponse;

use response_metadata::{
    ExtractedUsage, append_bounded, extract_response_id, extract_usage_checked,
    is_supported_service_tier, should_capture_buffered_usage,
};
#[cfg(test)]
use response_metadata::{completed_response_id, usage_from_value, usage_from_value_checked};
use sse_capture::{
    ResponsesSseCapture, ResponsesSseOutcome, ResponsesSseSummary, SseDeliveryFrame,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sse_delivery_tests;

const PROXY_BODY_CHANNEL_CAPACITY: usize = 1;
const MAX_INPUT_TOKEN_OVERHEAD_CEILING: i64 = 1_000_000;

fn validate_openai_chat_choice_count(request: &Value) -> Result<(), AppError> {
    if openai_chat_choice_count(request)? == 1 {
        Ok(())
    } else {
        Err(AppError::BadRequest(
            "OpenAI Chat requests must use n = 1".to_owned(),
        ))
    }
}

/// Return the number of Chat completions the upstream is allowed to produce.
///
/// `n` multiplies only completion-side usage. Parsing it before admission
/// avoids creating a reservation that can never cover a valid multi-choice
/// response from a compatible (non-strict) route.
fn openai_chat_choice_count(request: &Value) -> Result<i64, AppError> {
    match request.get("n") {
        None => Ok(1),
        Some(Value::Number(number)) => {
            number.as_i64().filter(|count| *count >= 1).ok_or_else(|| {
                AppError::BadRequest("OpenAI Chat n must be a positive integer".to_owned())
            })
        }
        Some(_) => Err(AppError::BadRequest(
            "OpenAI Chat n must be a positive integer".to_owned(),
        )),
    }
}

fn requires_strict_openai_chat_usage(
    protocol: Protocol,
    route_driver: &str,
    route_config: &Value,
    request: &Value,
) -> bool {
    if route_driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
        // Native Kimi always requests terminal usage, including when omitted
        // downstream. Do not make billing validation a customer opt-in.
        return matches!(protocol, Protocol::OpenAiChat)
            && request.get("stream").and_then(Value::as_bool) == Some(true);
    }
    matches!(protocol, Protocol::OpenAiChat)
        && crate::provider::is_openai_compatible_http_driver(route_driver)
        && ChatSseUsageContract::from_route_config(route_config).requires_terminal_usage()
        && request.get("stream").and_then(Value::as_bool) == Some(true)
        && request
            .pointer("/stream_options/include_usage")
            .and_then(Value::as_bool)
            == Some(true)
}

fn shared_candidate_upstream_model(candidates: &[AuthorizedUpstreamCandidate]) -> Option<String> {
    let first = candidates.first()?;
    candidates
        .iter()
        .all(|candidate| candidate.upstream_model == first.upstream_model)
        .then(|| first.upstream_model.clone())
}

async fn load_model_price_for_admission(
    database: &crate::db::Database,
    model: &str,
    currency: &str,
    diagnostic_context: proxy_diagnostics::Context,
) -> Result<
    (
        crate::model::ModelPrice,
        Option<crate::db::AdmissionConnection>,
    ),
    AppError,
> {
    let phase = proxy_diagnostics::Phase::new(diagnostic_context, "model_price_lookup");
    let result = database
        .model_price_for_admission(model, currency, true)
        .await;
    if result.is_ok() {
        phase.finish("completed", None, None);
    }
    result
}

struct AuthorizedProxyRoutes {
    // One request-owned metadata snapshot; never contains decrypted secrets.
    refreshed_candidates: Option<Vec<AuthorizedUpstreamCandidate>>,
    primary: PlannedProxyRoute,
    remaining_candidates: std::vec::IntoIter<AuthorizedUpstreamCandidate>,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    output_token_limit: Option<i64>,
    output_choice_count: i64,
}

struct AuthorizedProxyRoutesInput<'a> {
    request: ProxyRequestContext<'a>,
    original_body_length: usize,
    candidates: Vec<AuthorizedUpstreamCandidate>,
    selection: RouteSelectionOptions,
    snapshot_refresh_used: &'a mut bool,
}

impl AuthorizedProxyRoutes {
    fn primary_route(&self) -> &ResolvedUpstream {
        &self.primary.route
    }
}

async fn prepare_authorized_proxy_routes(
    input: AuthorizedProxyRoutesInput<'_>,
) -> Result<Box<AuthorizedProxyRoutes>, AppError> {
    let AuthorizedProxyRoutesInput {
        request,
        original_body_length,
        candidates,
        selection,
        snapshot_refresh_used,
    } = input;
    let protocol = request.protocol;
    let candidate_preparation = proxy_diagnostics::Phase::new(
        proxy_diagnostics::Context::for_request(request.request_id),
        "authorized_candidate_preparation",
    );
    let request_json = request.request_json;
    let openai_chat_choice_count = matches!(protocol, Protocol::OpenAiChat)
        .then(|| openai_chat_choice_count(request_json))
        .transpose()?;
    let output_choice_count = openai_chat_choice_count.unwrap_or(1);
    let strict_choice_count_is_incompatible =
        openai_chat_choice_count.is_some_and(|count| count != 1);
    let mut remaining_candidates = candidates.into_iter();
    let mut summary = CandidatePreparationSummary::default();
    let mut refreshed_candidates = None;
    let mut primary = next_planned_proxy_candidate(
        request,
        &mut remaining_candidates,
        strict_choice_count_is_incompatible,
        &mut summary,
    )
    .await?;
    // Only a pre-dispatch stale snapshot can trigger this one fresh pass.
    // Repeat current authorization, eligibility and quota admission as a whole;
    // never combine an old route plan with a new credential generation.
    if primary.is_none() && !*snapshot_refresh_used && !summary.stale_pairs.is_empty() {
        *snapshot_refresh_used = true;
        let refresh = proxy_diagnostics::Phase::new(
            proxy_diagnostics::Context::for_request(request.request_id),
            "authorized_candidate_refresh",
        );
        let mut refreshed = Box::pin(request.state.db.refresh_authorized_dispatch_candidates(
            request.key.key_id,
            request.key.tenant_id,
            request.model,
            request.protocol.name(),
            selection,
        ))
        .await?;
        refresh.finish("completed", None, None);
        // Preserve request pins and group-policy narrowing from the first pass.
        refreshed.retain(|candidate| {
            summary
                .stale_pairs
                .contains_key(&(candidate.route_id, candidate.account_id))
        });
        refreshed.sort_by_key(|candidate| {
            summary.stale_pairs[&(candidate.route_id, candidate.account_id)]
        });
        refreshed_candidates = Some(refreshed.clone());
        remaining_candidates = refreshed.into_iter();
        tracing::info!(
            stage = "candidate_snapshot_refresh",
            "revalidated stale authorized candidate snapshots once"
        );
        primary = next_planned_proxy_candidate(
            request,
            &mut remaining_candidates,
            strict_choice_count_is_incompatible,
            &mut summary,
        )
        .await?;
    }
    let Some(primary) = primary else {
        // The candidate query already widened to any active account on this
        // route. Reaching here means nothing active remains to send. Do not
        // invent a credential that is not an upstream account.
        return Err(exhausted_candidate_error(protocol, request_json, &summary)?);
    };
    candidate_preparation.finish("completed", None, None);
    let (input_token_ceiling, output_token_ceiling, output_token_limit) =
        candidate_reservation_bounds(&primary, original_body_length, output_choice_count)?;
    // The group selection queue needs a pointer, not the full provider plan.
    Ok(Box::new(AuthorizedProxyRoutes {
        refreshed_candidates,
        primary,
        remaining_candidates,
        input_token_ceiling,
        output_token_ceiling,
        output_token_limit,
        output_choice_count,
    }))
}

struct SelectedProxyRoute {
    route: PreparedProxyRoute,
    guard: UpstreamAttemptGuard,
    candidate_rank: usize,
    outbound_attempt: usize,
    checkout: Option<crate::db::AdmissionConnection>,
}

async fn next_sendable_proxy_route(
    input: NextSendableProxyRouteInput<'_>,
) -> Result<Option<SelectedProxyRoute>, AppError> {
    let NextSendableProxyRouteInput {
        mut billing_checkout,
        request,
        price,
        reservation,
        input_token_ceiling,
        output_token_ceiling,
        output_token_limit,
        original_body_length,
        output_choice_count,
        assigned_route,
        planned_candidate,
        candidates,
        mut failover_reason,
        candidate_rank,
        outbound_attempts,
        recovery_wait_deadline,
        deferred_shared_probes,
    } = input;
    let state = request.state;
    let request_id = request.request_id;
    let outbound_attempt = outbound_attempts.saturating_add(1);
    // Admission validated Chat `n` and uses one choice for all other protocols.
    let strict_choice_count_is_incompatible = output_choice_count != 1;
    let mut summary = CandidatePreparationSummary::default();
    let transient_candidate = None;
    // The primary route was planned before request admission and needs its
    // send-time revalidation. A fallback is loaded immediately before this
    // loop by next_planned_proxy_candidate; that diagnostic read already
    // checks the exact route, account, revision, and credential generation, so
    // refreshing it again would only add a serial database wait.
    while let Some((mut planned, is_primary)) = match planned_candidate.take() {
        Some(planned) => Some((planned, true)),
        None => next_planned_proxy_candidate(
            request,
            candidates,
            strict_choice_count_is_incompatible,
            &mut summary,
        )
        .await?
        .map(|planned| (planned, false)),
    } {
        *candidate_rank = (*candidate_rank).saturating_add(1);
        let rank = *candidate_rank;
        if planned.is_component() {
            // Component hooks can have external effects and are only eligible
            // as the initial selected candidate.
            tracing::warn!(
                %request_id,
                upstream_account_id = %planned.route.account_id,
                candidate_rank = rank,
                stage = "component_standby_skip",
                "proxy skipped a component standby after direct routing began"
            );
            continue;
        }
        let (readiness, checkout) = if is_primary {
            planned
                .refresh_for_dispatch(
                    state,
                    rank == 1 && outbound_attempts == 0,
                    billing_checkout.take(),
                )
                .await?
        } else {
            (PreparedRouteReadiness::Ready, None)
        };
        if readiness != PreparedRouteReadiness::Ready {
            drop(checkout);
            tracing::warn!(
                %request_id,
                upstream_account_id = %planned.route.account_id,
                candidate_rank = rank,
                outbound_attempt,
                admission_reason = "route_snapshot_unavailable",
                stage = "upstream_admission_skip",
                "proxy skipped an authorized upstream before sending"
            );
            state.metrics.observe_upstream_health(
                UpstreamHealthEvent::Skipped,
                UpstreamHealthReason::Unavailable,
            );
            failover_reason = Some(UpstreamHealthReason::Unavailable);
            continue;
        }
        let preparation_now = unix_millis();
        if planned
            .route
            .credential
            .expires_at()
            .is_some_and(|expires_at| expires_at <= preparation_now)
        {
            drop(checkout);
            tracing::warn!(
                %request_id,
                upstream_account_id = %planned.route.account_id,
                candidate_rank = rank,
                outbound_attempt,
                admission_reason = "credential_expired",
                stage = "upstream_admission_skip",
                "proxy skipped an authorized upstream before sending"
            );
            state.metrics.observe_upstream_health(
                UpstreamHealthEvent::Skipped,
                UpstreamHealthReason::Unavailable,
            );
            failover_reason = Some(UpstreamHealthReason::Unavailable);
            continue;
        }
        // The one-shot primary supplied the admitted bounds. Refresh rejects
        // driver/config changes and does not alter the planned payload or limits.
        let (next_input_token_ceiling, next_output_token_ceiling, next_output_token_limit) =
            if is_primary && *assigned_route == (planned.route.account_id, planned.route.route_id) {
                (
                    *input_token_ceiling,
                    *output_token_ceiling,
                    *output_token_limit,
                )
            } else {
                candidate_reservation_bounds(&planned, original_body_length, output_choice_count)?
            };
        // Scoped quota and legacy account quota were consumed by the existing
        // candidate snapshot. Customer forwarding never starts a probe.
        let admission = UpstreamAttemptAdmission::Observed;
        return prepare_admitted_proxy_route(AdmittedProxyRouteInput {
            checkout,
            request,
            price,
            reservation,
            input_token_ceiling,
            output_token_ceiling,
            output_token_limit,
            next_input_token_ceiling,
            next_output_token_ceiling,
            next_output_token_limit,
            assigned_route,
            failover_reason,
            planned,
            admission,
            existing_guard: None,
            shared_probe_permit: None,
            candidate_rank: rank,
            outbound_attempt,
        })
        .await
        .map(Some);
    }
    while let Some(mut deferred) = deferred_shared_probes.pop_front() {
        if refresh_route_snapshot(state, &mut deferred.route).await?
            != PreparedRouteReadiness::Ready
        {
            tracing::warn!(
                %request_id,
                upstream_account_id = %deferred.route.account_id,
                candidate_rank = deferred.candidate_rank,
                outbound_attempt,
                admission_reason = "deferred_route_snapshot_unavailable",
                stage = "upstream_admission_skip",
                "proxy skipped a stale deferred recovery route before sending"
            );
            continue;
        }
        let preparation_now = unix_millis();
        if deferred
            .route
            .credential
            .expires_at()
            .is_some_and(|expires_at| expires_at <= preparation_now)
        {
            tracing::warn!(
                %request_id,
                upstream_account_id = %deferred.route.account_id,
                candidate_rank = deferred.candidate_rank,
                outbound_attempt,
                admission_reason = "deferred_credential_expired",
                stage = "upstream_admission_skip",
                "proxy skipped an expired deferred recovery route before sending"
            );
            continue;
        }
        let planned = plan_proxy_route(ProxyRoutePlanInput {
            request,
            route: deferred.route,
            preparation_now,
        })?;
        if planned.is_component() {
            return Err(AppError::internal("proxy_site_1"));
        }
        let (next_input_token_ceiling, next_output_token_ceiling, next_output_token_limit) =
            candidate_reservation_bounds(&planned, original_body_length, output_choice_count)?;
        let transport_policy = routing::runtime_transport_policy(
            &planned.route.config,
            state.config.upstream_health.shared_probe_attempts,
        )?;
        match routing::join_shared_probe(
            state,
            planned.route.account_id,
            planned.route.credential_generation,
            planned.route.transport_revision,
            transport_policy.shared_probe_attempts,
        )
        .await?
        {
            Some((admission, permit)) => {
                tracing::warn!(
                    %request_id,
                    upstream_account_id = %planned.route.account_id,
                    candidate_rank = deferred.candidate_rank,
                    outbound_attempt,
                    probe_lease_until = deferred.probe_lease_until,
                    shared_probe_limit = transport_policy.shared_probe_attempts,
                    transport_policy_source = transport_policy.source,
                    stage = "upstream_shared_probe_admission",
                    "proxy admitted bounded recovery traffic after exhausting other candidates"
                );
                return prepare_admitted_proxy_route(AdmittedProxyRouteInput {
                    checkout: None,
                    request,
                    price,
                    reservation,
                    input_token_ceiling,
                    output_token_ceiling,
                    output_token_limit,
                    next_input_token_ceiling,
                    next_output_token_ceiling,
                    next_output_token_limit,
                    assigned_route,
                    failover_reason,
                    planned,
                    admission,
                    existing_guard: None,
                    shared_probe_permit: Some(permit),
                    candidate_rank: deferred.candidate_rank,
                    outbound_attempt,
                })
                .await
                .map(Some);
            }
            None => {
                tracing::warn!(
                    %request_id,
                    upstream_account_id = %planned.route.account_id,
                    candidate_rank = deferred.candidate_rank,
                    outbound_attempt,
                    shared_probe_limit = transport_policy.shared_probe_attempts,
                    transport_policy_source = transport_policy.source,
                    stage = "upstream_shared_probe_rejected",
                    "bounded shared probe capacity is unavailable"
                );
            }
        }
    }
    if let Some((route, rank)) = transient_candidate
        && let Some((route, admission, guard)) =
            routing::recovery_wait::wait(state, request_id, route, recovery_wait_deadline).await?
    {
        let prepared = async {
            let planned = plan_proxy_route(ProxyRoutePlanInput {
                request,
                route,
                preparation_now: unix_millis(),
            })?;
            let (next_input, next_output, next_output_limit) =
                candidate_reservation_bounds(&planned, original_body_length, output_choice_count)?;
            prepare_admitted_proxy_route(AdmittedProxyRouteInput {
                checkout: None,
                request,
                price,
                reservation,
                input_token_ceiling,
                output_token_ceiling,
                output_token_limit,
                next_input_token_ceiling: next_input,
                next_output_token_ceiling: next_output,
                next_output_token_limit: next_output_limit,
                assigned_route,
                failover_reason,
                planned,
                admission,
                existing_guard: Some(guard),
                shared_probe_permit: None,
                candidate_rank: rank,
                outbound_attempt,
            })
            .await
        }
        .await;
        return prepared.map(Some);
    }
    Ok(None)
}

struct NonSseProxyResponseInput<'buffered, 'state, 'attempt> {
    buffered_request: &'buffered BufferedRequest<'state>,
    selected_driver: &'buffered str,
    upstream: UpstreamResponse,
    status: StatusCode,
    content_type: Option<HeaderValue>,
    protocol: Protocol,
    capture_json_usage: bool,
    response_headers: HeaderMap,
    upstream_attempt: &'attempt mut UpstreamAttemptGuard,
}

async fn finish_non_sse_proxy_response(
    input: NonSseProxyResponseInput<'_, '_, '_>,
) -> Result<Response, AppError> {
    let NonSseProxyResponseInput {
        buffered_request,
        selected_driver,
        upstream,
        status,
        content_type,
        protocol,
        capture_json_usage,
        response_headers,
        upstream_attempt,
    } = input;
    let response_content_type = content_type
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/json")
        .to_owned();
    let buffer_phase = proxy_diagnostics::Phase::new(
        proxy_diagnostics::Context::for_request(buffered_request.request_id),
        "buffered_response",
    );
    let response_body = match buffered_carrier::read(
        upstream,
        MAX_PROXY_RESPONSE_BODY,
        buffered_request,
        buffered_request.state,
        false,
    )
    .await
    {
        Ok(body) => Bytes::from(body),
        Err(error) => {
            buffer_phase.finish(error.code(), Some(status.as_u16()), None);
            let result = finish_proxy_failure_with_cause(
                buffered_request,
                error.code(),
                error.terminal_cause(),
            )
            .await;
            upstream_attempt
                .complete(upstream_error_health_terminal(error.code()))
                .await;
            return result;
        }
    };
    buffer_phase.finish(
        "completed",
        Some(status.as_u16()),
        Some(response_body.len()),
    );
    let mut validated_chat_usage = None;
    let validation = match protocol {
        Protocol::OpenAiChat if capture_json_usage && selected_driver == "http-json" => {
            validate_buffered_chat_usage(&response_body).map(|usage| {
                validated_chat_usage = Some(usage);
            })
        }
        Protocol::OpenAiChat => validate_buffered_chat_success(&response_body),
        Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact => {
            validate_buffered_responses_success(&response_body)
        }
        _ => Ok(()),
    };
    if let Err(error_code) = validation {
        if status == StatusCode::OK
            && matches!(protocol, Protocol::OpenAiResponses)
            && let Some(usage) = trusted_buffered_responses_incomplete_usage(&response_body)
        {
            let valid_output = buffered_responses_incomplete_output_is_valid(&response_body);
            let (response_status, response_body, terminal_error) = if valid_output {
                (status, response_body, "upstream_incomplete_response")
            } else {
                drop(response_body);
                (
                    StatusCode::BAD_GATEWAY,
                    Bytes::from(crate::error::explained_failure_body(
                        "上游请求失败",
                        "upstream request failed",
                        "upstream_invalid_response",
                        crate::error::ErrorFacts::new(),
                    )),
                    "upstream_invalid_response",
                )
            };
            let result = finish_buffered_request(
                buffered_request,
                response_status,
                response_body,
                "application/json",
                (usage, crate::model::RequestUsageBasis::ProviderReported),
                Some(terminal_error.to_owned()),
            )
            .await;
            upstream_attempt
                .complete(if valid_output {
                    UpstreamAttemptTerminal::Inconclusive
                } else {
                    UpstreamAttemptTerminal::invalid_response()
                })
                .await;
            return result;
        }
        drop(response_body);
        let result = finish_proxy_failure(buffered_request, error_code).await;
        upstream_attempt
            .complete(UpstreamAttemptTerminal::invalid_response())
            .await;
        return result;
    }
    let usage = if capture_json_usage {
        match validated_chat_usage.unwrap_or_else(|| {
            response_metadata::extract_buffered_usage_checked(
                &response_body,
                selected_driver,
                protocol,
            )
        }) {
            ExtractedUsage::Valid(usage) => {
                (usage, crate::model::RequestUsageBasis::ProviderReported)
            }
            ExtractedUsage::Missing => (
                TokenUsage::default(),
                crate::model::RequestUsageBasis::NotObserved,
            ),
            ExtractedUsage::Invalid => {
                response_metadata::observe_buffered_usage_rejection(
                    buffered_request.request_id,
                    status.as_u16(),
                    &response_body,
                    selected_driver,
                    protocol,
                );
                drop(response_body);
                let result = finish_proxy_failure(buffered_request, "upstream_invalid_usage").await;
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::invalid_response())
                    .await;
                return result;
            }
        }
    } else {
        (
            TokenUsage::default(),
            crate::model::RequestUsageBasis::NotObserved,
        )
    };
    let mut result = finish_buffered_request(
        buffered_request,
        status,
        response_body,
        &response_content_type,
        usage,
        None,
    )
    .await;
    if let Ok(response) = result.as_mut()
        && !response_headers.is_empty()
    {
        crate::api::anthropic::append_response_headers(response.headers_mut(), &response_headers);
    }
    let attempt_terminal = match result.as_ref() {
        Ok(response) if response.status().is_success() => UpstreamAttemptTerminal::Succeeded,
        Ok(_) => UpstreamAttemptTerminal::invalid_response(),
        Err(_) => UpstreamAttemptTerminal::Inconclusive,
    };
    upstream_attempt.complete(attempt_terminal).await;
    result
}

fn requested_service_tier(
    request_json: &Value,
    price: &crate::model::ModelPrice,
) -> Result<Option<String>, AppError> {
    let requested = match request_json.get("service_tier") {
        None => None,
        Some(Value::String(tier)) if is_supported_service_tier(tier) => Some(tier.clone()),
        Some(_) => {
            return Err(AppError::BadRequest(
                "service_tier must be default, auto, priority, flex, scale, batch, or standard_only"
                    .into(),
            ));
        }
    };
    if let Some(tier) = requested.as_deref()
        && !matches!(tier, "auto" | "standard_only")
        && !(tier == "default" && price.tiers.is_empty())
        && !price
            .tiers
            .iter()
            .any(|price_tier| price_tier.service_tier == tier)
    {
        return Err(AppError::BadRequest(
            "the requested service_tier has no configured price".into(),
        ));
    }
    Ok(requested)
}

fn note_in_flight_stage(request: &BufferedRequest<'_>, stage: &'static str) {
    let db = request.state.routing_persistence_db.clone();
    let persistence = request.state.routing_persistence.clone();
    let created_at = request.request_created_at;
    let (request_id, tenant_id, key_id, reservation_id) = (
        request.request_id,
        request.tenant_id,
        request.reservation.key_id,
        request.reservation.id,
    );
    request
        .state
        .routing_persistence
        .submit_observation(1024, async move {
            if stage == "response_delivery"
                && db.batches_delivery_stages()
                && let Some(at) = created_at
                && persistence
                    .delivery_stages
                    .store(&db, (request_id, tenant_id, key_id, reservation_id, at))
                    .await
            {
                return Ok(());
            }
            // A failed batch must not lose unrelated observations. The
            // original guarded update is idempotent even on unknown commit.
            db.record_proxy_in_flight_stage(
                request_id,
                tenant_id,
                key_id,
                reservation_id,
                stage,
                created_at,
            )
            .await
            .inspect_err(|error| {
                tracing::warn!(
                    %request_id,
                    stage,
                    error_category = error.diagnostic_category(),
                    "in-flight request stage was not stored"
                );
            })
        });
}

async fn execute_component_primary(
    mut request: BufferedRequest<'_>,
    cancellation: &mut lifecycle::CancellationGuard,
    key: &AuthenticatedKey,
    price: &crate::model::ModelPrice,
    mut primary: PlannedProxyRoute,
    original_body_length: usize,
    recovery_wait_deadline: tokio::time::Instant,
) -> Result<Response, AppError> {
    let readiness = match refresh_route_snapshot(request.state, &mut primary.route).await {
        Ok(readiness) => readiness,
        Err(error) => {
            tracing::warn!(
                request_id = %request.request_id,
                upstream_account_id = %primary.route.account_id,
                error_category = error.diagnostic_category(),
                "current upstream credential is invalid"
            );
            return finish_proxy_failure(&request, "upstream_credential_invalid").await;
        }
    };
    if readiness != PreparedRouteReadiness::Ready {
        return finish_unavailable(&request, readiness.error_code(), None).await;
    }
    // A customer request does not wait on, or become, an account health probe.
    let _ = recovery_wait_deadline;
    let upstream_attempt = Some(UpstreamAttemptGuard::new(
        request.state,
        request.request_id,
        primary.route.route_id,
        primary.route.account_id,
        primary.route.credential_generation,
        primary.route.transport_revision,
        UpstreamAttemptAdmission::Observed,
        None,
    ));
    let mut active_route = match load_proxy_route(request.state, primary).await {
        Ok(prepared) => prepared,
        Err(_) => return finish_proxy_failure(&request, "provider_candidate_invalid").await,
    };
    let next_input_token_ceiling =
        match prepared_input_reservation_bound(&active_route, original_body_length) {
            Ok(ceiling) => ceiling,
            Err(_) => return finish_proxy_failure(&request, "provider_candidate_invalid").await,
        };
    if next_input_token_ceiling != request.input_token_ceiling {
        let assignment = (active_route.route.account_id, active_route.route.route_id);
        let resized = match request
            .state
            .db
            .switch_pending_proxy_candidate(SwitchProxyCandidateInput {
                request_id: request.request_id,
                tenant_id: request.tenant_id,
                key,
                price,
                reservation: &request.reservation,
                input_token_ceiling: next_input_token_ceiling,
                output_token_ceiling: request.output_token_ceiling,
                output_token_limit: request.output_token_limit,
                upstream_model: &active_route.route.upstream_model,
                expected_assignment: assignment,
                next_assignment: assignment,
            })
            .await
        {
            Ok(resized) => resized,
            Err(_) => return finish_proxy_failure(&request, "provider_candidate_invalid").await,
        };
        request.reservation = resized;
        request.input_token_ceiling = next_input_token_ceiling;
    }
    let Some((prepared, component_context)) = active_route.component_request.take() else {
        return finish_proxy_failure(&request, "provider_candidate_invalid").await;
    };
    active_route.release_request_buffers();
    cancellation.prepare_dispatch(&request, None, None).await?;
    execute_component_provider(
        request,
        &active_route.route,
        prepared,
        component_context,
        upstream_attempt,
    )
    .await
}

pub(super) fn proxy(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    protocol: Protocol,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
) -> impl std::future::Future<Output = Result<Response, AppError>> {
    proxy_gateway_request(state, headers, body, memory, None, protocol)
}

pub(super) fn proxy_gateway_request(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    spool: Option<std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>>,
    protocol: Protocol,
) -> impl std::future::Future<Output = Result<Response, AppError>> {
    proxy_with_identity_and_conversation_spool(
        state, headers, body, protocol, None, None, None, memory, spool,
    )
}

/// Internal callers must establish an explicit billing identity. A pinned route
/// or account narrows normal grants; it never grants access or falls back.
#[allow(clippy::too_many_arguments)]
pub(in crate::api) fn proxy_with_identity(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    protocol: Protocol,
    key: AuthenticatedKey,
    pinned_route: Option<Uuid>,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    pinned_account: Option<Uuid>,
) -> impl std::future::Future<Output = Result<Response, AppError>> {
    proxy_with_identity_and_conversation_spool(
        state,
        headers,
        body,
        protocol,
        Some(key),
        pinned_route,
        pinned_account,
        memory,
        None,
    )
}

/// The billing key and route grant still decide access. The account pin only
/// keeps candidates for that account after those checks.
#[allow(clippy::too_many_arguments)]
pub(in crate::api) async fn proxy_with_pinned_account(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    protocol: Protocol,
    key: AuthenticatedKey,
    pinned_route: Uuid,
    pinned_account: Uuid,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    target: IndependentProbeTarget,
) -> Result<Response, AppError> {
    independent_probe::TARGET
        .scope(
            target,
            proxy_with_identity(
                state,
                headers,
                body,
                protocol,
                key,
                Some(pinned_route),
                memory,
                Some(pinned_account),
            ),
        )
        .await
}

/// The byte carrier, not this parsed tree, owns the original conversation.
/// Only pinned requests need an independent tree to check policy rewrites.
fn traffic_policy_input(request: Value, pinned_route: Option<Uuid>) -> (Value, Option<Value>) {
    let pinned_envelope = pinned_route.map(|_| request.clone());
    (request, pinned_envelope)
}

#[allow(clippy::too_many_arguments)]
async fn proxy_with_identity_and_conversation_spool(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    protocol: Protocol,
    internal_identity: Option<AuthenticatedKey>,
    pinned_route: Option<Uuid>,
    pinned_account: Option<Uuid>,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    conversation_spool: Option<std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>>,
) -> Result<Response, AppError> {
    // Revalidate external requests after upload. Keep authentication in this
    // frame so the caller need not embed a second state/headers/body tuple.
    let key = match internal_identity {
        Some(key) => key,
        None => Box::pin(authenticate_downstream(&headers, &state)).await?,
    };
    let mut cancellation = lifecycle::CancellationGuard::default();
    let state = state.pin_body_backup();
    let result = crate::REQUEST_BODY_BACKUP
        .scope(
            state.body_backup_enabled(),
            Box::pin(proxy_with_cancellation_guard(
                state,
                headers,
                body,
                protocol,
                key,
                pinned_route,
                pinned_account,
                memory,
                conversation_spool,
                &mut cancellation,
            )),
        )
        .await;
    cancellation.disarm();
    result
}

// Normal gateway requests already have a spool. Keep the upload state machine
// out of their routing future and allocate it only for a missing source.
async fn capture_missing_source(
    state: &AppState,
    body: &Bytes,
    memory: &std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    request_id: Uuid,
) -> Result<std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>, AppError> {
    state
        .responses_request_spool
        .capture_with_memory(
            Body::from(body.clone()),
            body.len(),
            Some(body.len()),
            Some(memory),
            0,
            Some(&request_id.to_string()),
        )
        .await
        .map(std::sync::Arc::new)
        .map_err(|_| AppError::capacity_error("request_spool_read_failed"))
}

#[allow(clippy::too_many_arguments)]
async fn proxy_with_cancellation_guard(
    state: AppState,
    headers: HeaderMap,
    body: Bytes,
    protocol: Protocol,
    key: AuthenticatedKey,
    pinned_route: Option<Uuid>,
    pinned_account: Option<Uuid>,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    conversation_spool: Option<std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>>,
    cancellation: &mut lifecycle::CancellationGuard,
) -> Result<Response, AppError> {
    let diagnostic_context = proxy_diagnostics::Context::current();
    let request_id = diagnostic_context.request_id;
    let conversation_spool =
        conversation_spool.or_else(|| state.responses_request_spool.source(request_id));
    let request_body_length = conversation_spool
        .as_ref()
        .map_or(body.len(), |source| source.len());
    let streamed_source = conversation_spool.is_some() && body.is_empty();
    let preparation = proxy_diagnostics::Phase::new(diagnostic_context, "request_preparation");
    let _request_buffer = state
        .metrics
        .memory_usage(crate::metrics::MemoryComponent::RequestBuffer, body.len());
    let plugin_snapshot =
        proxy_diagnostics::Phase::new(diagnostic_context, "application_plugin_snapshot");
    // Release snapshot lookup state before policy, admission and delivery.
    let mut state = Box::pin(state.pin_application_plugins()).await?;
    plugin_snapshot.finish("completed", None, None);
    let proxy_lifecycle_permit = state.proxy_lifecycles.start();
    if !streamed_source
        && !state
            .responses_request_spool
            .reclaim_for(|| memory.try_reserve_json(&body))
    {
        let (used_bytes, capacity_bytes, _, _) = state.proxy_memory_budget.snapshot();
        tracing::warn!(%request_id, stage = "request_json_admission",
            actual_body_bytes = body.len(), used_bytes, capacity_bytes,
            has_durable_source = conversation_spool.is_some(),
            "request JSON working allocation unavailable after durable cache reclamation");
        state
            .metrics
            .record_proxy_memory_rejection(crate::metrics::ProxyMemoryRejectionStage::Json);
        return Err(AppError::capacity_error("proxy_memory_json"));
    }
    let json_parse = proxy_diagnostics::Phase::new(diagnostic_context, "request_json_parse");
    // Keep the parser independent of ingress leases so a queued original
    // can return its entire tree without releasing the durable source.
    let parser = conversation_spool
        .as_ref()
        .filter(|_| {
            streamed_source && pinned_route.is_none() && memory.request_json_reserved_bytes() == 0
        })
        .map(|source| (source, state.proxy_memory_budget.reservation()));
    let parse_memory = parser.as_ref().map_or(&memory, |(_, credit)| credit);
    let original_request_json: Value = if streamed_source {
        match request_source::parse(
            conversation_spool.as_ref().unwrap().clone(),
            parse_memory.clone(),
        )
        .await
        {
            Ok(value) => value,
            Err(error) => {
                if matches!(
                    error,
                    AppError::Capacity {
                        code: "proxy_memory_json",
                        ..
                    }
                ) {
                    state.metrics.record_proxy_memory_rejection(
                        crate::metrics::ProxyMemoryRejectionStage::Json,
                    );
                }
                return Err(error);
            }
        }
    } else {
        crate::api::sse::parse_unique_json(&body)
            .map_err(|_| AppError::BadRequest("request body must be valid JSON".into()))?
    };
    super::early_request::observe_model(original_request_json.get("model"));
    json_parse.finish("completed", None, Some(request_body_length));
    let official_codex_client =
        crate::api::request_normalization::is_official_codex_user_agent(&headers);
    let conversation_hints = conversation_hints(protocol, &headers, &original_request_json);
    tracing::info!(%request_id, phase = "request_shape", bytes = request_body_length, compaction_hint = conversation_hints.compaction, "proxy request metadata");
    let traffic_policy =
        proxy_diagnostics::Phase::new(diagnostic_context, "request_traffic_policy");
    let (policy_input, pinned_envelope) = traffic_policy_input(original_request_json, pinned_route);
    let applied = Box::pin(super::traffic::prepare_dispatch_traffic(
        &state,
        &key,
        TrafficPolicyProtocols::same(protocol.name()),
        policy_input,
        Some(parse_memory.clone()),
    ))
    .await?;
    traffic_policy.finish("completed", None, None);
    if pinned_envelope.is_some_and(|original| applied.changes_pinned_envelope(&original)) {
        // Pinned internal callers establish their own reviewed request
        // envelope. Traffic policy may still deny it or rank an already
        // authorized account, but must never add tools, replace instructions,
        // redirect model input, enable streaming, or alter token ceilings.
        // Keep the diagnostic fixed and exclude both request bodies.
        tracing::warn!(
            %request_id,
            stage = "pinned_request_rewrite_rejected",
            "traffic policy attempted to rewrite a pinned internal request"
        );
        return Err(AppError::Forbidden);
    }
    let request_json = applied.request_json;
    let model = applied.model;
    preparation.finish("completed", None, Some(request_body_length));
    let route_preparation = proxy_diagnostics::Phase::new(diagnostic_context, "route_preparation");
    let candidate_query =
        proxy_diagnostics::Phase::new(diagnostic_context, "authorized_candidate_query");
    let request_endpoint = Some(protocol.path());
    let queued = request_source::QueuedJson::park(
        request_json,
        parser,
        applied.request_rewrite_supplied,
        &memory,
    )?;
    let snapshot = Box::pin(state.db.authorize_proxy_dispatch(
        key.key_id,
        key.tenant_id,
        &model,
        protocol.name(),
        request_endpoint,
        &key.currency,
    ))
    .await?;
    // Session lookups can schedule background reads. Only touch the effective
    // model's routing state after the candidate snapshot has proved the grant.
    super::early_request::observe_model(Some(&Value::String(model.clone())));
    let avoid_route_account = session_route_account_to_avoid(
        &state,
        &key,
        request_id,
        &conversation_hints,
        &model,
        protocol.name(),
        applied.upstream_account_hint,
    );
    let route_selection = RouteSelectionOptions {
        request_endpoint,
        upstream_account_hint: applied.upstream_account_hint,
        avoid_route_account,
        // Native weighted rendezvous balances requests, including within
        // a session. Session affinity is opt-in through a group policy;
        // its stable seed is still passed to group_routing::prepare.
        selection_seed: request_id,
    };
    let candidate_price = snapshot.price.clone();
    let candidates = snapshot.select(route_selection, pinned_account.is_some())?;
    candidate_query.finish("completed", None, None);
    let request_json = Box::pin(queued.resume(memory.clone())).await?;
    let codex_multi_agent_v2_request = matches!(protocol, Protocol::OpenAiResponses)
        && official_codex_client
        && crate::api::request_normalization::has_codex_multi_agent_v2_shape(&request_json);
    // Allocate the admission and settlement future only once both policy
    // and candidate lookups have returned. Neither queue needs that state.
    Box::pin(route_parsed_request(
        &mut state,
        headers,
        body,
        protocol,
        key,
        pinned_route,
        pinned_account,
        memory,
        conversation_spool,
        cancellation,
        proxy_lifecycle_permit,
        request_json,
        request_body_length,
        route_preparation,
        diagnostic_context,
        conversation_hints,
        model,
        codex_multi_agent_v2_request,
        route_selection,
        candidates,
        candidate_price,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn route_parsed_request(
    state: &mut AppState,
    headers: HeaderMap,
    mut body: Bytes,
    protocol: Protocol,
    key: AuthenticatedKey,
    pinned_route: Option<Uuid>,
    pinned_account: Option<Uuid>,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    mut conversation_spool: Option<
        std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>,
    >,
    cancellation: &mut lifecycle::CancellationGuard,
    proxy_lifecycle_permit: crate::proxy_lifecycle::ProxyLifecycleActivity,
    mut request_json: Value,
    request_body_length: usize,
    route_preparation: proxy_diagnostics::Phase,
    diagnostic_context: proxy_diagnostics::Context,
    conversation_hints: crate::conversation::ConversationHints,
    model: String,
    codex_multi_agent_v2_request: bool,
    route_selection: RouteSelectionOptions,
    mut candidates: Vec<AuthorizedUpstreamCandidate>,
    candidate_price: Option<std::sync::Arc<(String, crate::model::ModelPrice)>>,
) -> Result<Response, AppError> {
    let request_id = diagnostic_context.request_id;
    let selection_seed = routing_selection_seed(&key, request_id, &conversation_hints);
    tracing::info!(
        request_id = %request_id,
        key_id = %key.key_id,
        tenant_id = %key.tenant_id,
        model = super::early_request::safe_model(&model),
        protocol = protocol.name(),
        candidate_count = candidates.len(),
        "authorized candidate query completed"
    );
    retain_pinned_text_candidates(state, pinned_route, &mut candidates)?;
    if let Some(account_id) = pinned_account {
        candidates.retain(|candidate| candidate.account_id == account_id);
        if candidates.is_empty() {
            return Err(AppError::Forbidden);
        }
    }
    if let Some(turn) = super::responses_ws::current()
        && let Some(response) = turn.route(&mut candidates, &request_json)?
    {
        route_preparation.finish("completed", None, None);
        return Ok(response);
    }
    if let Some((required_bytes, required_nodes)) =
        routing::native_chat_candidate_shape(protocol, &mut request_json, &candidates)?
        && !memory.covers_json_shape(required_bytes, required_nodes)
    {
        // Preserve the original request for archiving independently of the
        // normalized replay. No provider-specific rewrite becomes its source.
        if conversation_spool.is_none() {
            conversation_spool =
                Some(Box::pin(capture_missing_source(state, &body, &memory, request_id)).await?);
        }
        conversation_spool
            .as_ref()
            .unwrap()
            .release_local_retained();
        memory.release(
            body.len(),
            crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT,
        );
        body = Bytes::new();
        request_json = Box::pin(request_source::parse_normalized(
            std::mem::take(&mut request_json),
            state,
            request_id,
            memory.clone(),
            required_bytes,
            required_nodes,
        ))
        .await?;
    }
    // Native plans can share the normalized tree while waiting for admission.
    let request_json = std::sync::Arc::new(request_json);
    let mut strategy_candidates =
        crate::group_routing::candidate_snapshot_if_enabled(state, &candidates);
    // A shared upstream model makes this the request's only price read even
    // before group selection. A stale refresh can still change the model; the
    // final exact-key check below then falls back to a fresh lookup.
    let source_backed = conversation_spool.is_some();
    let shared_upstream_model =
        shared_candidate_upstream_model(strategy_candidates.as_deref().unwrap_or(&candidates));
    let prefetch_key = shared_upstream_model.clone();
    let price_currency = key.currency.clone();
    let price_database = state.db.clone();
    let price_lookup = prefetch_key.clone().map(|model| {
        Box::pin(async move {
            if let Some(batch) = candidate_price
                && batch.0 == model
            {
                return Ok((batch.1.clone(), None));
            }
            load_model_price_for_admission(
                &price_database,
                &model,
                &price_currency,
                diagnostic_context,
            )
            .await
        })
    });
    let mut snapshot_refresh_used = false;
    let route_planning = Box::pin(async {
        let mut bindings = strategy_candidates.as_deref().map(|batch| {
            crate::group_routing::binding_snapshot(
                state.db.clone(),
                key.tenant_id,
                request_id,
                batch,
            )
        });
        let mut first_plan = Box::pin(prepare_authorized_proxy_routes(
            AuthorizedProxyRoutesInput {
                request: ProxyRequestContext {
                    state: &*state,
                    key: &key,
                    model: &model,
                    protocol,
                    request_id,
                    request_json: &request_json,
                    request_memory: Some(&memory),
                    codex_multi_agent_v2_request,
                },
                original_body_length: request_body_length,
                candidates,
                selection: route_selection,
                snapshot_refresh_used: &mut snapshot_refresh_used,
            },
        ));
        // Poll both in this request. Only the primary gates budget creation;
        // unfinished binding work remains subject to the frozen deadline.
        let mut route_plan = if let Some(read) = bindings.as_mut() {
            tokio::select! {
                result = &mut first_plan => result,
                () = read => first_plan.as_mut().await,
            }
        } else {
            first_plan.as_mut().await
        }?;
        drop(first_plan);
        if strategy_candidates.is_some()
            && let Some(refreshed) = route_plan.refreshed_candidates.take()
        {
            strategy_candidates = Some(refreshed);
            bindings = None;
        }
        let primary = route_plan.primary_route();
        // Freeze before reservation and archive work: later candidates/reloads may
        // change account transport settings, never replenish the request budget.
        let attempt_budget = routing::RequestAttemptBudget::from_primary(primary, request_id)?;
        let route_preparation_recovery_wait_deadline =
            attempt_budget.recovery_wait_deadline(state.config.upstream_health);
        if let Some(mut candidates) = strategy_candidates {
            let strategy =
                proxy_diagnostics::Phase::new(diagnostic_context, "group_routing_preparation");
            Box::pin(crate::group_routing::prepare_with_snapshot(
                state,
                key.tenant_id,
                selection_seed,
                request_id,
                route_preparation_recovery_wait_deadline,
                (&mut candidates, bindings),
                conversation_hints.session_id.as_deref().map(|session| {
                    crate::db::allocation::AllocationSession {
                        key: &key,
                        session,
                        model: &model,
                        protocol: protocol.name(),
                    }
                }),
            ))
            .await?;
            strategy.finish("completed", None, None);
            if state.group_routing.is_some() {
                // Policy execution may outlive route eligibility or a model
                // mapping, even when the same account still ranks first.
                // Release the previous plan before building its replacement.
                drop(route_plan);
                route_plan = Box::pin(prepare_authorized_proxy_routes(
                    AuthorizedProxyRoutesInput {
                        request: ProxyRequestContext {
                            state: &*state,
                            key: &key,
                            model: &model,
                            protocol,
                            request_id,
                            request_json: &request_json,
                            request_memory: Some(&memory),
                            codex_multi_agent_v2_request,
                        },
                        original_body_length: request_body_length,
                        candidates,
                        selection: route_selection,
                        snapshot_refresh_used: &mut snapshot_refresh_used,
                    },
                ))
                .await?;
            }
        }
        Ok::<_, AppError>((route_plan, attempt_budget))
    });
    let (route_plan, attempt_budget, prefetched_price) = if let Some(price_lookup) = price_lookup {
        match futures_util::future::select(route_planning, price_lookup).await {
            futures_util::future::Either::Left((route_plan, price_lookup)) => {
                let (route_plan, attempt_budget) = route_plan?;
                let prefetched_price = if prefetch_key
                    .as_ref()
                    .is_some_and(|model| model == &route_plan.primary_route().upstream_model)
                {
                    Some(price_lookup.await.map(|(price, checkout)| {
                        if route_plan.primary.is_codex() {
                            drop(checkout);
                            (price, None)
                        } else {
                            (price, checkout)
                        }
                    }))
                } else {
                    None
                };
                (route_plan, attempt_budget, prefetched_price)
            }
            futures_util::future::Either::Right((price, route_planning)) => {
                let price = price.map(|(price, checkout)| {
                    drop(checkout);
                    (price, None)
                });
                let (route_plan, attempt_budget) = route_planning.await?;
                (route_plan, attempt_budget, Some(price))
            }
        }
    } else {
        let (route_plan, attempt_budget) = route_planning.await?;
        (route_plan, attempt_budget, None)
    };
    let primary = route_plan.primary_route();
    let upstream_account_id = Some(primary.account_id);
    let model_route_id = Some(primary.route_id);
    let dispatch_permit = if route_plan.primary.is_codex() {
        match state
            .codex_clients
            .acquire_dispatch(primary, &state.metrics)
            .await
        {
            Ok(permit) => Some(permit),
            Err(crate::codex_clients::DispatchError::InvalidPolicy) => {
                return Err(AppError::BadRequest(
                    "invalid Codex transport policy".into(),
                ));
            }
            Err(error) => return Ok(error.response()),
        }
    } else {
        None
    };
    let memory_wait = if route_plan.primary.is_codex() {
        crate::provider::CodexTransportPolicy::parse(primary.config.get("transport_policy"))
            .map_err(|_| AppError::BadRequest("invalid Codex transport policy".into()))?
            .memory_admission_wait_millis
    } else {
        crate::provider::CodexTransportPolicy::default().memory_admission_wait_millis
    };
    let requested_native_stream = request_json.get("stream").and_then(Value::as_bool) == Some(true)
        && !route_plan.primary.is_component()
        && matches!(
            protocol,
            Protocol::OpenAiChat
                | Protocol::OpenAiResponses
                | Protocol::OpenAiResponsesCompact
                | Protocol::OpenAiAlphaSearch
                | Protocol::AnthropicMessages
        );
    let prefetched_price = prefetched_price.filter(|_| {
        prefetch_key
            .as_ref()
            .is_some_and(|model| model == &primary.upstream_model)
    });
    let (price, checkout) = match prefetched_price {
        Some(price) => price?,
        None => {
            load_model_price_for_admission(
                &state.db,
                &primary.upstream_model,
                &key.currency,
                diagnostic_context,
            )
            .await?
        }
    };
    let input_token_ceiling = route_plan.input_token_ceiling;
    let output_token_ceiling = route_plan.output_token_ceiling;
    let output_token_limit = route_plan.output_token_limit;
    let requested_service_tier = requested_service_tier(&request_json, &price)?;
    route_preparation.finish("completed", None, None);
    let admission = proxy_diagnostics::Phase::account(
        diagnostic_context,
        "request_billing_admission",
        upstream_account_id,
        Some(primary.credential_generation),
    );
    let backup = state.body_backup_enabled();
    // No capture is needed when backup is disabled, even without a spool.
    // Otherwise release before capture can wait on memory or storage.
    let checkout = checkout.filter(|_| !backup || source_backed);
    let source = match conversation_spool {
        Some(source) => Some(source),
        None if !backup => None,
        None => Some(Box::pin(capture_missing_source(state, &body, &memory, request_id)).await?),
    };
    let archival_source = source.as_ref().filter(|_| backup);
    let admitted_request_object = match archival_source {
        Some(source) => source
            .object_locator()
            .ok_or_else(|| AppError::internal("proxy_request_source_locator"))?,
        None => crate::BODY_BACKUP_DISABLED,
    };
    let conversation_body = if !backup {
        ConversationBody::RoutingOnly { source_backed }
    } else if let Some(source) = source.as_ref().filter(|_| source_backed) {
        ConversationBody::ProjectedSpool {
            spool: source.clone(),
            json_memory_bytes: memory.request_json_reserved_bytes(),
        }
    } else {
        ConversationBody::InMemory(body.clone())
    };
    let input = StartProxyRequest {
        request_id,
        key: &key,
        price: &price,
        input_token_ceiling,
        output_token_ceiling,
        protocol: protocol.name(),
        model: &model,
        request_object: admitted_request_object,
        upstream_account_id,
        model_route_id,
    };
    // Neither the candidate nor the group snapshot queues need storage for
    // a billing transaction. Allocate only the selected admission at handoff.
    let mut billing_checkout = checkout;
    let owner = if route_plan.primary.is_component() || route_plan.primary.is_codex() {
        crate::db::AdmissionOwner::Initialize(billing_checkout.take())
    } else {
        crate::db::AdmissionOwner::Dispatch(&mut billing_checkout)
    };
    let started = if let Some(source) = archival_source {
        Box::pin(state.db.start_proxy_request_with_source(
            input,
            source,
            Some(&primary.upstream_model),
            output_token_limit,
            owner,
        ))
        .await
    } else {
        Box::pin(state.db.start_proxy_forwarding_admission(
            input,
            Some(&primary.upstream_model),
            output_token_limit,
            owner,
        ))
        .await
    };
    // Providers own any replay handles they still need. Do not retain a
    // second spool owner through response delivery for routing alone.
    drop(source);
    let started_request = match started {
        Ok(started) => started,
        Err(error) => {
            admission.finish(error.diagnostic_category(), None, Some(request_body_length));
            tracing::error!(%request_id, stage = "request_transaction_admission", failure_domain = "local_admission", error_category = error.diagnostic_category(), "proxy request admission failed");
            return Err(error);
        }
    };
    let Some(initial_owner) = started_request.initial_owner else {
        admission.finish("owner_unavailable", None, Some(request_body_length));
        return Err(AppError::internal("initial_proxy_owner_missing"));
    };
    super::early_request::mark_admitted();
    let request_created_at = Some(initial_owner.2);
    cancellation.arm(
        state.db.clone(),
        state.pending_terminals.clone(),
        diagnostic_context,
        started_request.reservation.clone(),
        proxy_lifecycle_permit,
        initial_owner,
    );
    match started_request.archive_admission {
        crate::db::RequestArchiveAdmission::Captured
        | crate::db::RequestArchiveAdmission::Queued => {}
    }
    let reservation = started_request.reservation;
    admission.finish("completed", None, Some(request_body_length));
    let recovery_wait_deadline =
        attempt_budget.recovery_wait_deadline(state.config.upstream_health);
    let client_name = client_name(&headers);
    let conversation = matches!(
        protocol,
        Protocol::OpenAiChat
            | Protocol::OpenAiResponses
            | Protocol::OpenAiResponsesCompact
            | Protocol::AnthropicMessages
    )
    .then(|| ProxyConversation {
        key: key.clone(),
        request_body: conversation_body,
        hints: conversation_hints,
        client_name,
        decode_admission: std::sync::Mutex::new(ConversationDecodeAdmission::Deferred),
    });
    memory.release(
        body.len(),
        crate::gateway_body::memory::CAPTURE_MEMORY_WEIGHT,
    );
    drop(body);
    let buffered_request = BufferedRequest {
        request_created_at,
        archive_write_scope: Some(crate::archive::TrustedArchiveWriteScope::from(&key)),
        session_preference: conversation.as_ref().and_then(|conversation| {
            Some(session_preferences::identity(
                &key,
                conversation.hints.session_id.as_deref()?,
                &model,
                protocol.name(),
            ))
        }),
        state,
        reservation,
        request_id,
        memory_admission_wait: Duration::from_millis(memory_wait),
        input_token_ceiling,
        output_token_ceiling,
        output_token_limit,
        requested_service_tier,
        conversation,
        protocol,
        tenant_id: key.tenant_id,
        original_response_capture: false,
        memory: memory.clone(),
    };
    // Native streams and source-backed Responses retain their charged request
    // under the process-wide budget without occupying buffered-response
    // headroom while waiting for headers. An unexpected JSON response must
    // reserve capacity before its first body read. Other non-stream and
    // component paths keep their retained partition.
    let retained_admission =
        proxy_diagnostics::Phase::new(diagnostic_context, "retained_memory_admission");
    let source_backed_conversation = buffered_request
        .conversation
        .as_ref()
        .is_some_and(ProxyConversation::is_source_backed);
    if !requested_native_stream
        && !source_backed_conversation
        && !buffered_request
            .memory
            .finalize_request(recovery_wait_deadline)
    {
        drop(billing_checkout);
        retained_admission.finish("rejected", Some(503), None);
        state
            .metrics
            .record_proxy_memory_rejection(crate::metrics::ProxyMemoryRejectionStage::Retained);
        let mut response = Box::pin(finish_buffered_request(
            &buffered_request,
            StatusCode::SERVICE_UNAVAILABLE,
            Bytes::from_static(
                b"{\"error\":{\"code\":\"proxy_memory_capacity\",\"message\":\"the retained request partition was full\"}}",
            ),
            "application/json",
            (
                TokenUsage::default(),
                crate::model::RequestUsageBasis::NotObserved,
            ),
            Some("proxy_memory_capacity".to_owned()),
        ))
        .await?;
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        return Ok(response);
    }
    retained_admission.finish(
        if requested_native_stream {
            "stream_deferred"
        } else if source_backed_conversation {
            "source_backed_deferred"
        } else {
            "completed"
        },
        None,
        None,
    );
    let AuthorizedProxyRoutes {
        refreshed_candidates: _,
        primary,
        remaining_candidates,
        input_token_ceiling: _,
        output_token_ceiling: _,
        output_token_limit: _,
        output_choice_count,
    } = *{ route_plan };
    if primary.is_component() {
        drop(request_json);
        return Box::pin(execute_component_primary(
            buffered_request,
            cancellation,
            &key,
            &price,
            primary,
            request_body_length,
            recovery_wait_deadline,
        ))
        .await;
    }
    dispatch_admitted_proxy_request(
        state,
        &headers,
        &key,
        &model,
        &price,
        protocol,
        request_id,
        diagnostic_context,
        request_json,
        codex_multi_agent_v2_request,
        buffered_request,
        cancellation,
        primary,
        billing_checkout,
        remaining_candidates,
        output_choice_count,
        upstream_account_id,
        model_route_id,
        attempt_budget,
        recovery_wait_deadline,
        dispatch_permit,
        requested_native_stream,
        request_body_length,
    )
    .await
}

// Construct the dispatch future outside the caller's poll frame. This
// boundary must remain out of line so its large state is allocated here.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn dispatch_admitted_proxy_request<'a>(
    state: &'a AppState,
    headers: &'a HeaderMap,
    key: &'a AuthenticatedKey,
    model: &'a str,
    price: &'a crate::model::ModelPrice,
    protocol: Protocol,
    request_id: Uuid,
    diagnostic_context: proxy_diagnostics::Context,
    request_json: std::sync::Arc<Value>,
    codex_multi_agent_v2_request: bool,
    mut buffered_request: BufferedRequest<'a>,
    cancellation: &'a mut lifecycle::CancellationGuard,
    primary: PlannedProxyRoute,
    mut billing_checkout: Option<crate::db::AdmissionConnection>,
    remaining_candidates: std::vec::IntoIter<AuthorizedUpstreamCandidate>,
    output_choice_count: i64,
    upstream_account_id: Option<Uuid>,
    model_route_id: Option<Uuid>,
    mut attempt_budget: routing::RequestAttemptBudget,
    recovery_wait_deadline: tokio::time::Instant,
    mut dispatch_permit: Option<crate::codex_clients::DispatchPermit>,
    requested_native_stream: bool,
    request_body_length: usize,
) -> std::pin::Pin<Box<impl std::future::Future<Output = Result<Response, AppError>> + Send + 'a>> {
    Box::pin(async move {
        let request_context = ProxyRequestContext {
            state,
            key,
            model,
            protocol,
            request_id,
            request_json: &request_json,
            request_memory: Some(&buffered_request.memory),
            codex_multi_agent_v2_request,
        };
        let mut planned_candidate = Some(primary);
        let mut route_candidates = remaining_candidates;
        let mut assigned_route = (
            upstream_account_id.ok_or(AppError::internal("proxy_site_2"))?,
            model_route_id.ok_or(AppError::internal("proxy_site_3"))?,
        );
        let mut outbound_attempts = 0_usize;
        let mut preexecution_recovery = routing::PreExecutionRecovery::new(recovery_wait_deadline);
        let mut rejected_models = std::collections::HashSet::new();
        let mut last_dispatch = None;
        let mut candidate_rank = 0_usize;
        let mut deferred_shared_probes = std::collections::VecDeque::new();
        let mut next_failover_reason = None;
        let (
            mut active_route,
            upstream,
            deferred_replay,
            upstream_activity,
            mut codex_retry,
            sse_framing_limits,
            mut upstream_attempt,
        ) = loop {
            if let Some(reason) = attempt_budget.terminal_reason(outbound_attempts) {
                drop(billing_checkout);
                tracing::warn!(%request_id, outbound_attempts, stage = reason,
                policy_version = attempt_budget.version, "proxy request budget exhausted");
                return finish_unavailable(&buffered_request, reason, last_dispatch).await;
            }
            let selection =
                proxy_diagnostics::Phase::new(diagnostic_context, "candidate_selection");
            let selected = match next_sendable_proxy_route(NextSendableProxyRouteInput {
                billing_checkout: billing_checkout.take(),
                request: request_context,
                price,
                reservation: &mut buffered_request.reservation,
                input_token_ceiling: &mut buffered_request.input_token_ceiling,
                output_token_ceiling: &mut buffered_request.output_token_ceiling,
                output_token_limit: &mut buffered_request.output_token_limit,
                original_body_length: request_body_length,
                output_choice_count,
                assigned_route: &mut assigned_route,
                planned_candidate: &mut planned_candidate,
                candidates: &mut route_candidates,
                failover_reason: next_failover_reason.take(),
                candidate_rank: &mut candidate_rank,
                outbound_attempts,
                recovery_wait_deadline,
                deferred_shared_probes: &mut deferred_shared_probes,
            })
            .await
            {
                Ok(selected) => selected,
                Err(error) => {
                    selection.finish(error.diagnostic_category(), None, None);
                    tracing::warn!(
                        %request_id,
                        error_category = error.diagnostic_category(),
                        failure_domain = "local_admission",
                        stage = "upstream_candidate_selection",
                        "proxy candidate selection failed"
                    );
                    if matches!(error, AppError::Capacity { .. } | AppError::Overloaded) {
                        let code = error.diagnostic_category().to_owned();
                        let response = error.into_response();
                        let (parts, body) = response.into_parts();
                        let body = axum::body::to_bytes(body, 64 * 1024)
                            .await
                            .map_err(|_| AppError::internal("local_admission_error_body"))?;
                        let mut response = finish_buffered_request(
                            &buffered_request,
                            parts.status,
                            body,
                            "application/json",
                            (
                                TokenUsage::default(),
                                crate::model::RequestUsageBasis::NotObserved,
                            ),
                            Some(code),
                        )
                        .await?;
                        response
                            .headers_mut()
                            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
                        return Ok(response);
                    }
                    return finish_proxy_failure(&buffered_request, "upstream_candidate_invalid")
                        .await;
                }
            };
            selection.finish(
                if selected.is_some() {
                    "completed"
                } else {
                    "unavailable"
                },
                None,
                None,
            );
            let Some(SelectedProxyRoute {
                route: mut active_route,
                guard: mut upstream_attempt,
                candidate_rank: selected_candidate_rank,
                outbound_attempt,
                mut checkout,
            }) = selected
            else {
                return finish_unavailable(
                    &buffered_request,
                    "upstream_unavailable",
                    last_dispatch,
                )
                .await;
            };
            let candidate_model = (
                active_route.route.account_id,
                active_route.route.upstream_model.clone(),
                active_route.route.credential_generation,
                active_route.route.transport_revision,
            );
            if rejected_models.contains(&candidate_model) {
                drop(checkout);
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Inconclusive)
                    .await;
                continue;
            }
            if !active_route.is_codex()
                || !dispatch_permit
                    .as_ref()
                    .is_some_and(|permit| permit.matches(&active_route.route))
            {
                // Never occupy two account/endpoint lanes during failover.
                drop(dispatch_permit.take());
                if active_route.is_codex() {
                    drop(checkout.take());
                    match state
                        .codex_clients
                        .acquire_dispatch(&active_route.route, &state.metrics)
                        .await
                    {
                        Ok(permit) => dispatch_permit = Some(permit),
                        Err(error) => {
                            upstream_attempt
                                .complete(UpstreamAttemptTerminal::Inconclusive)
                                .await;
                            return lifecycle::finish_dispatch_failure(
                                &buffered_request,
                                error,
                                last_dispatch,
                            )
                            .await;
                        }
                    }
                }
            }
            if let Some(reason) = attempt_budget.terminal_reason(outbound_attempts) {
                drop(checkout);
                tracing::warn!(%request_id, outbound_attempts, stage = reason,
                failure_domain = "local_admission", delivery_evidence = "candidate_not_dispatched",
                "proxy request budget expired during candidate selection");
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Inconclusive)
                    .await;
                return finish_unavailable(&buffered_request, reason, last_dispatch).await;
            }
            let attempt = proxy_diagnostics::Phase::account(
                diagnostic_context,
                "upstream_response_admission",
                Some(active_route.route.account_id),
                Some(active_route.route.credential_generation),
            );
            let first = (outbound_attempt == 1 && selected_candidate_rank == 1).then_some(
                crate::db::FirstDispatch {
                    reservation: &buffered_request.reservation,
                    price,
                    output_limit: buffered_request.output_token_limit,
                    assignment: assigned_route,
                    upstream_model: &active_route.route.upstream_model,
                },
            );
            let prepare = proxy_diagnostics::Phase::new(diagnostic_context, "prepare_dispatch");
            if let Err(error) = cancellation
                .prepare_dispatch(&buffered_request, checkout, first)
                .await
            {
                prepare.finish(error.diagnostic_category(), None, None);
                attempt.finish(error.diagnostic_category(), None, None);
                let response = error.into_response();
                cancellation.record_dispatch_failure(&response);
                return Ok(response);
            }
            prepare.finish("completed", None, None);
            IndependentProbeTarget::validate_target(&active_route.route)?;
            active_route.inspect_stream_rejection = !route_candidates.as_slice().is_empty()
                || !deferred_shared_probes.is_empty()
                || independent_probe::TARGET.try_with(|_| ()).is_ok();
            let additional_attempts_before = preexecution_recovery.additional_attempts();
            let within_attempt_budget = attempt_budget.terminal_reason(outbound_attempt).is_none();
            let send = proxy_diagnostics::Phase::new(diagnostic_context, "send_proxy_route");
            let result = attempt_budget
                .send(
                    routing::codex::RESPONSE_ARCHIVE_IDENTITY.scope(
                        crate::db::ArchiveSpoolIdentity {
                            request_id,
                            tenant_id: buffered_request.tenant_id,
                            reservation_id: buffered_request.reservation.id,
                        },
                        send_proxy_route(
                            state,
                            headers,
                            protocol,
                            request_id,
                            &active_route,
                            selected_candidate_rank,
                            outbound_attempt,
                            &mut preexecution_recovery,
                            within_attempt_budget,
                        ),
                    ),
                    active_route.wait_for_compaction,
                )
                .await;
            send.finish(
                if result.is_ok() {
                    "completed"
                } else {
                    "failed"
                },
                result.as_ref().ok().map(|r| r.response.status().as_u16()),
                None,
            );
            if result.is_ok() {
                cancellation.response_headers_received();
            }
            let mut stream_rejected = false;
            let rate_limit_replay = result.as_ref().ok().and_then(|result| {
                result
                    .rejection_quota
                    .as_ref()
                    .filter(|quota| quota.rejected_before_execution)
                    .map(|quota| quota.kind)
            });
            let (result, rate_limit) = match result {
                Ok(mut result)
                    if result.response.status() == StatusCode::FORBIDDEN
                        || (active_route.is_codex()
                            && result.response.status() == StatusCode::TOO_MANY_REQUESTS) =>
                {
                    let observed_at = unix_millis();
                    let (response, kind, evidence) = match result.rejection_quota.take() {
                        Some(quota) => (result.response, quota.kind, quota.evidence),
                        None => {
                            routing::classify_account_supplier_quota(
                                state,
                                &active_route.route,
                                result.response,
                            )
                            .await
                        }
                    };
                    if response.status() == StatusCode::TOO_MANY_REQUESTS || evidence.exhausted {
                        publish_supplier_quota(
                            state,
                            &active_route.route,
                            request_id,
                            observed_at,
                            evidence,
                        );
                    }
                    result.response = response;
                    (Ok(result), Some(kind))
                }
                Ok(mut result) if result.response.status() == StatusCode::TOO_MANY_REQUESTS => {
                    let observed_at = unix_millis();
                    let evidence =
                        routing::quota_evidence(result.response.headers(), None, observed_at);
                    publish_supplier_quota(
                        state,
                        &active_route.route,
                        request_id,
                        observed_at,
                        evidence,
                    );
                    result.response = observe_quota_body(
                        result.response,
                        state,
                        &active_route.route,
                        request_id,
                        observed_at,
                    );
                    (Ok(result), None)
                }
                Ok(mut result) if result.response.status().is_success() => {
                    let observed_at = unix_millis();
                    let kind = result.preoutput_quota.take().map(|quota| {
                        stream_rejected = quota.rejected_before_execution;
                        publish_supplier_quota(
                            state,
                            &active_route.route,
                            request_id,
                            observed_at,
                            quota.evidence,
                        );
                        quota.kind
                    });
                    (Ok(result), kind)
                }
                result => (result, None),
            };
            let (result, model_rejected) = match result {
                Ok(mut result)
                    if !(route_candidates.as_slice().is_empty()
                        && deferred_shared_probes.is_empty()
                        || active_route.is_codex()
                            && result.response.status() == StatusCode::BAD_REQUEST) =>
                {
                    let (response, rejected) =
                        upstream_error::inspect_model_rejection(result.response).await;
                    result.response = response;
                    (Ok(result), rejected)
                }
                result => (result, false),
            };
            if active_route.is_codex()
                && let Ok(response) = &result
            {
                transport_protocol::record_response(
                    request_id,
                    &active_route.route,
                    selected_candidate_rank,
                    outbound_attempt,
                    response.response.version(),
                    response.response.status(),
                );
            }
            attempt.finish(
                if result.is_ok() {
                    "completed"
                } else {
                    "failed"
                },
                result
                    .as_ref()
                    .ok()
                    .map(|response| response.response.status().as_u16()),
                None,
            );
            let consumed_outbound_attempt = !matches!(
                &result,
                Err(ProxySendError::CandidateUnavailable
                    | ProxySendError::ContinuationContextLost
                    | ProxySendError::CredentialUnavailable)
            );
            // Only the transport's pre-delivery classification proves that an
            // attempted send did not execute. Preserve uncertainty from any prior
            // candidate even if the final connection fails before delivery.
            cancellation.record_transport_non_delivery(matches!(
                &result,
                Err(ProxySendError::RetryableConnection(_)
                    | ProxySendError::CandidateUnavailable
                    | ProxySendError::ContinuationContextLost
                    | ProxySendError::CredentialUnavailable)
            ));
            outbound_attempts += preexecution_recovery
                .additional_attempts()
                .saturating_sub(additional_attempts_before);
            if consumed_outbound_attempt {
                outbound_attempts += 1;
                last_dispatch = Some((active_route.route.account_id, active_route.route.route_id));
            }
            let failure = routing::classify_attempt_failure(&result, rate_limit);
            // Health classification alone cannot authorize cross-account replay.
            let replay_quota = if result
                .as_ref()
                .is_ok_and(|response| response.response.status() == StatusCode::TOO_MANY_REQUESTS)
            {
                rate_limit_replay
            } else {
                rate_limit
            };
            routing::diagnostics::observe_send(
                request_id,
                selected_candidate_rank,
                outbound_attempt,
                &result,
                replay_quota,
                model_rejected,
            );
            let candidate_unavailable = matches!(
                &result,
                Err(ProxySendError::CandidateUnavailable | ProxySendError::CredentialUnavailable)
            );
            if candidate_unavailable {
                tracing::warn!(
                    %request_id,
                    upstream_account_id = %active_route.route.account_id,
                    candidate_rank = selected_candidate_rank,
                    outbound_attempt,
                    send_error = ?result.as_ref().err(),
                    stage = "upstream_send_preparation_skip",
                    "proxy candidate became unusable before an outbound attempt"
                );
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Inconclusive)
                    .await;
                state.metrics.observe_upstream_health(
                    UpstreamHealthEvent::Skipped,
                    UpstreamHealthReason::Unavailable,
                );
            }
            if let Some((kind, reason)) = failure {
                let status = result
                    .as_ref()
                    .ok()
                    .map(|result| result.response.status().as_u16());
                tracing::warn!(
                    %request_id,
                    upstream_account_id = %active_route.route.account_id,
                    candidate_rank = selected_candidate_rank,
                    outbound_attempt,
                    failure_kind = kind.as_str(),
                    ?status,
                    send_error = ?result.as_ref().err(),
                    stage = "upstream_send_failure",
                    "proxy upstream attempt failed"
                );
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Failed {
                        kind,
                        reason,
                        failure_stage: routing::attempt_failure_stage(&result),
                    })
                    .await;
            }
            let disposition = if model_rejected {
                routing::outcome::FailoverDisposition::ModelRejected
            } else if stream_rejected {
                routing::outcome::quota_disposition(rate_limit)
            } else {
                routing::failover_disposition(
                    result.as_ref().ok().map(|result| result.response.status()),
                    result.as_ref().err(),
                    replay_quota,
                )
            };
            if disposition.is_definite_rejection() {
                attempt_budget.note_definite_rejection();
                rejected_models.insert(candidate_model);
            }
            let has_standby =
                !route_candidates.as_slice().is_empty() || !deferred_shared_probes.is_empty();
            let failover_reason = disposition.reason().filter(|_| has_standby);
            if disposition.is_definite_rejection()
                || !result
                    .as_ref()
                    .is_ok_and(|result| result.response.status().is_success())
            {
                tracing::warn!(%request_id, route_id = %active_route.route.route_id,
                upstream_account_id = %active_route.route.account_id,
                candidate_rank = selected_candidate_rank, outbound_attempt,
                policy_version = attempt_budget.version,
                disposition = disposition.as_str(), has_standby,
                budget_terminal = attempt_budget.terminal_reason(outbound_attempts),
                stage = "upstream_failover_decision", "proxy evaluated delivery evidence");
            }
            if let Some(reason) = failover_reason
                && (!consumed_outbound_attempt
                    || attempt_budget.terminal_reason(outbound_attempts).is_none())
            {
                // Same-account transport retries happen inside send_proxy_route.
                // A candidate transition is different: release before selection
                // can wait on health/database admission, then rejoin the new lane.
                drop(dispatch_permit.take());
                if let Ok(discarded) = result {
                    let attempt = crate::archive::RawResponseAttempt {
                        subattempt: 0,
                        outbound_attempt,
                        upstream_account_id: active_route.route.account_id,
                        model_route_id: active_route.route.route_id,
                        status_code: discarded.response.status().as_u16(),
                    };
                    // A definite supplier rejection remains original evidence even
                    // if the next candidate fails local admission. The immutable
                    // attempt root is independent of the final response root.
                    let response = discarded.response.with_discarded_attempt_capture(
                        state,
                        crate::db::ArchiveSpoolIdentity {
                            request_id,
                            tenant_id: key.tenant_id,
                            reservation_id: buffered_request.reservation.id,
                        },
                        attempt,
                    );
                    if response.status() == StatusCode::TOO_MANY_REQUESTS
                        && !active_route.is_codex()
                    {
                        state.routing_persistence.submit(
                            upstream_error::MAX_ERROR_BYTES,
                            async move {
                                let _ = upstream_error::read_rejection(response).await;
                                Ok(())
                            },
                        );
                    } else {
                        drop(response);
                    }
                }
                next_failover_reason = Some(reason);
                continue;
            }
            match result {
                Ok(mut result) => {
                    if let Some(replay) = &mut result.deferred_replay {
                        replay.hold_selection(result.egress_selection.take());
                    } else if let Some(selection) = &result.egress_selection {
                        selection.select();
                    }
                    break (
                        active_route,
                        result.response,
                        result.deferred_replay,
                        result.upstream_activity,
                        result.codex_retry,
                        result.sse_framing_limits,
                        upstream_attempt,
                    );
                }
                Err(ProxySendError::Credential) => {
                    upstream_attempt
                        .complete(UpstreamAttemptTerminal::invalid_response())
                        .await;
                    return finish_proxy_failure(&buffered_request, "provider_credential").await;
                }
                Err(ProxySendError::CredentialUnavailable) => {
                    return finish_unavailable(
                        &buffered_request,
                        "upstream_credential_unavailable",
                        last_dispatch,
                    )
                    .await;
                }
                Err(ProxySendError::RetryableConnection(stage)) => {
                    return finish_unavailable(
                        &buffered_request,
                        connection_stage_code(stage),
                        last_dispatch,
                    )
                    .await;
                }
                Err(ProxySendError::CandidateUnavailable) => {
                    return finish_unavailable(
                        &buffered_request,
                        "upstream_connection",
                        last_dispatch,
                    )
                    .await;
                }
                Err(ProxySendError::ContinuationContextLost) => {
                    upstream_attempt
                        .complete(UpstreamAttemptTerminal::Inconclusive)
                        .await;
                    let code = "previous_response_not_found";
                    return finish_local_buffered_error_with_upstream_attribution(
                        &buffered_request,
                        StatusCode::BAD_REQUEST,
                        Bytes::from(crate::api::responses_ws::error_event(400, code)),
                        "application/json",
                        (
                            TokenUsage::default(),
                            crate::model::RequestUsageBasis::NotObserved,
                        ),
                        Some(code.to_owned()),
                        ProxyRequestUpstreamAttribution::LastDispatched(last_dispatch),
                    )
                    .await;
                }
                Err(ProxySendError::AmbiguousResponse(error_code)) => {
                    upstream_attempt
                        .complete(UpstreamAttemptTerminal::Inconclusive)
                        .await;
                    return finish_proxy_failure_with_cause(
                        &buffered_request,
                        error_code,
                        upstream_response::terminal_cause_from_stream_error(error_code),
                    )
                    .await;
                }
                Err(ProxySendError::NonRetryableTransport(kind)) => {
                    upstream_attempt
                        .complete(UpstreamAttemptTerminal::Inconclusive)
                        .await;
                    return finish_proxy_failure_with_cause(
                        &buffered_request,
                        kind.error_code(),
                        Some(kind.terminal_cause()),
                    )
                    .await;
                }
            }
        };
        // Keep response processing out of the candidate-dispatch poll frame. At
        // this boundary the upstream headers are available and the dispatch loop
        // has ended; move its existing owners without copying request/response bytes.
        Box::pin(async move {
        let strict_openai_chat_usage = requires_strict_openai_chat_usage(
            protocol,
            &active_route.route.driver,
            &active_route.route.config,
            &request_json,
        );
        let codex_chat_include_usage = active_route.is_codex()
            && matches!(protocol, Protocol::OpenAiChat)
            && request_json
                .pointer("/stream_options/include_usage")
                .and_then(Value::as_bool)
                == Some(true);
        let responses_anthropic_route = active_route.is_responses_via_anthropic();
        let status = upstream.status();
        if status == StatusCode::FORBIDDEN {
            let headers = upstream.headers();
            tracing::warn!(
                stage = "upstream_response_headers",
                source = "upstream_http_response",
                %request_id,
                status = status.as_u16(),
                content_class = upstream_error::rejection_content_class(headers),
                content_type_count = headers.get_all(header::CONTENT_TYPE).iter().count(),
                content_encoding_present = headers.contains_key(header::CONTENT_ENCODING),
                www_authenticate_present = headers.contains_key(header::WWW_AUTHENTICATE),
                server_present = headers.contains_key(header::SERVER),
                cf_ray_present = headers.contains_key("cf-ray"),
                "Upstream rejection header structure"
            );
        }
        // Capture before any delivery/validation branch can discard a supplier
        // response, including successful envelopes rejected by local boundaries.
        let upstream = buffered_request.capture_original_response(upstream).await;
        let buffer_codex_response = active_route.buffers_codex_response();
        let validated_compact = upstream.validated_compact().is_some();
        let content_type = upstream.headers().get(header::CONTENT_TYPE).cloned();
        let is_sse = content_type
            .as_ref()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
        let sse_memory = (status.is_success() && is_sse && !validated_compact && !buffer_codex_response)
            .then(|| buffered_request.memory.start_sse_streaming());
        // Direct SSE hands the unread body straight to stream_response, which
        // records response_delivery. Avoid a competing stage write and its
        // history export; buffered and error paths still read the body here.
        if sse_memory.is_none() {
            note_in_flight_stage(&buffered_request, "upstream_response_body");
        }
        drop(request_json);
        active_route.release_request_buffers();
        if let Some(conversation) = buffered_request.conversation.as_ref() {
            conversation.release_working_copies(&buffered_request.memory);
        } else {
            buffered_request.memory.release_unretained_json();
        }
        let is_codex_route = active_route.is_codex();
        let upstream_account_id = Some(active_route.route.account_id);
        let route_driver = Some(active_route.route.driver.as_str());
        if !status.is_success() {
            crate::api::trigger_copilot_remint_on_auth_failure(
                state,
                route_driver,
                upstream_account_id,
                request_id,
                status,
            );
            let result = finish_upstream_http_error(&buffered_request, upstream).await;
            upstream_attempt
                .complete(if status.is_client_error() {
                    // Typed auth, rate-limit and transient statuses were handled
                    // by routing; ordinary caller-dependent rejections are neutral.
                    UpstreamAttemptTerminal::Inconclusive
                } else {
                    UpstreamAttemptTerminal::invalid_response()
                })
                .await;
            codex_retry.complete(CodexRetryTerminal::Failed);
            return result.map(|response| {
                super::auth::hold_response_body_permit(response, (upstream_activity, dispatch_permit))
            });
        }
        let response_headers = if protocol.is_anthropic() || responses_anthropic_route {
            crate::api::anthropic::downstream_response_headers(upstream.headers())
        } else {
            HeaderMap::new()
        };
        let will_buffer_response =
            !validated_compact && (buffer_codex_response || (!is_sse && !strict_openai_chat_usage));
        if requested_native_stream
            && will_buffer_response
            && let Some(conversation) = buffered_request.projection()
            && !buffered_request
                .memory
                .reserve_unexpected_buffered_request(
                    conversation.request_body.len(),
                    conversation.request_body.decode_weight(),
                )
                .await
        {
            conversation.reject_decode();
            drop(buffered_request.conversation.take());
            buffered_request.memory.release_rejected_request();
            drop(upstream);
            let result =
                finish_proxy_failure(&buffered_request, "upstream_response_memory_capacity").await;
            upstream_attempt
                .complete(UpstreamAttemptTerminal::Inconclusive)
                .await;
            codex_retry.complete(CodexRetryTerminal::Failed);
            return result;
        }
        if buffer_codex_response && !validated_compact {
            let buffer_phase = proxy_diagnostics::Phase::account(
                diagnostic_context,
                "codex_buffered_response",
                Some(active_route.route.account_id),
                Some(active_route.route.credential_generation),
            );
            let mut error_details = None;
            let buffered = match codex_transport::buffer_response_with_details(
                upstream,
                &buffered_request.memory,
                buffered_request.memory_admission_wait,
                buffered_request.projection(),
                sse_framing_limits,
                &mut error_details,
            )
            .await
            {
                Ok(buffered) => buffered,
                Err(error_code) => {
                    buffer_phase.finish(error_code, None, None);
                    tracing::warn!(%request_id, stage = error_code, "Codex upstream response failed");
                    if let Some(body) = error_details {
                        let result =
                            finish_buffered_request_with_upstream_attribution_and_response_object(
                                &buffered_request,
                                StatusCode::BAD_GATEWAY,
                                body,
                                "application/json",
                                (
                                    TokenUsage::default(),
                                    crate::model::RequestUsageBasis::NotObserved,
                                ),
                                Some(error_code.to_owned()),
                                BufferedFinishPolicy {
                                    upstream_attribution: ProxyRequestUpstreamAttribution::KeepSelected,
                                    terminal_cause: None,
                                },
                            )
                            .await;
                        upstream_attempt
                            .complete(UpstreamAttemptTerminal::Inconclusive)
                            .await;
                        codex_retry.complete(CodexRetryTerminal::Failed);
                        return result;
                    }
                    let result = finish_proxy_failure_with_cause(
                        &buffered_request,
                        error_code,
                        upstream_response::terminal_cause_from_stream_error(error_code),
                    )
                    .await;
                    upstream_attempt
                        .complete(upstream_error_health_terminal(error_code))
                        .await;
                    codex_retry.complete(CodexRetryTerminal::Failed);
                    return result;
                }
            };
            if matches!(protocol, Protocol::OpenAiResponses) && buffered.terminal.is_incomplete() {
                let buffered_body_length = buffered.body.len();
                let valid_output = buffered_responses_incomplete_output_is_valid(&buffered.body);
                let terminal_error = if valid_output {
                    "upstream_incomplete_response"
                } else {
                    "upstream_invalid_response"
                };
                let (response_status, response_body) = if status == StatusCode::OK && valid_output {
                    (StatusCode::OK, buffered.body)
                } else if !valid_output {
                    (
                        StatusCode::BAD_GATEWAY,
                        Bytes::from(crate::error::explained_failure_body(
                            "上游请求失败",
                            "upstream request failed",
                            "upstream_invalid_response",
                            crate::error::ErrorFacts::new(),
                        )),
                    )
                } else {
                    (
                        StatusCode::BAD_GATEWAY,
                        Bytes::from_static(
                            b"{\"error\":{\"message\":\"upstream response was incomplete\",\"type\":\"upstream_error\"}}",
                        ),
                    )
                };
                buffer_phase.finish(terminal_error, Some(200), Some(buffered_body_length));
                let result = finish_buffered_request(
                    &buffered_request,
                    response_status,
                    response_body,
                    "application/json",
                    (
                        buffered.usage,
                        crate::model::RequestUsageBasis::ProviderReported,
                    ),
                    Some(terminal_error.to_owned()),
                )
                .await;
                upstream_attempt
                    .complete(if valid_output {
                        UpstreamAttemptTerminal::Inconclusive
                    } else {
                        UpstreamAttemptTerminal::invalid_response()
                    })
                    .await;
                codex_retry.complete(CodexRetryTerminal::Failed);
                return result;
            }
            let buffered = if matches!(protocol, Protocol::OpenAiChat) {
                match codex_transport::translate_buffered_chat_response(buffered, request_id, model) {
                    Ok(buffered) => buffered,
                    Err(error_code) => {
                        buffer_phase.finish(error_code, None, None);
                        tracing::warn!(%request_id, stage = error_code, "Codex Chat response translation failed");
                        let result = finish_proxy_failure_with_cause(
                            &buffered_request,
                            error_code,
                            upstream_response::terminal_cause_from_stream_error(error_code),
                        )
                        .await;
                        upstream_attempt
                            .complete(upstream_error_health_terminal(error_code))
                            .await;
                        codex_retry.complete(CodexRetryTerminal::Failed);
                        return result;
                    }
                }
            } else {
                buffered
            };
            buffer_phase.finish("completed", Some(200), Some(buffered.body.len()));
            let result = finish_buffered_request(
                &buffered_request,
                StatusCode::OK,
                buffered.body,
                "application/json",
                (
                    buffered.usage,
                    crate::model::RequestUsageBasis::ProviderReported,
                ),
                None,
            )
            .await;
            let succeeded = result
                .as_ref()
                .is_ok_and(|response| response.status().is_success());
            let attempt_terminal = match result.as_ref() {
                Ok(response) if response.status().is_success() => UpstreamAttemptTerminal::Succeeded,
                Ok(_) => UpstreamAttemptTerminal::invalid_response(),
                Err(_) => UpstreamAttemptTerminal::Inconclusive,
            };
            upstream_attempt.complete(attempt_terminal).await;
            codex_retry.complete(if succeeded {
                CodexRetryTerminal::Succeeded
            } else {
                CodexRetryTerminal::Failed
            });
            return result;
        }
        // An opted-in Chat usage stream has a terminal SSE usage contract. A
        // successful JSON envelope cannot prove that contract and must never be
        // forwarded or settled as a compatible buffered response.
        if strict_openai_chat_usage && !is_sse {
            drop(upstream);
            let result = finish_proxy_failure(&buffered_request, "upstream_invalid_response").await;
            upstream_attempt
                .complete(UpstreamAttemptTerminal::invalid_response())
                .await;
            return result;
        }
        let capture_json_usage =
            !validated_compact && should_capture_buffered_usage(is_sse, content_type.as_ref());
        if !is_sse && !validated_compact {
            return finish_non_sse_proxy_response(NonSseProxyResponseInput {
                buffered_request: &buffered_request,
                selected_driver: active_route.route.driver.as_str(),
                upstream,
                status,
                content_type,
                protocol,
                capture_json_usage,
                response_headers,
                upstream_attempt: &mut upstream_attempt,
            })
            .await;
        }
        buffered_request
            .memory
            .release_retained_request_for_stream();
        streaming::stream_response(streaming::StreamingResponse {
            state,
            sse_memory,
            upstream,
            deferred_replay: deferred_replay.map(|replay| (replay, preexecution_recovery)),
            status,
            content_type,
            is_sse,
            capture_json_usage,
            protocol,
            is_codex_route,
            codex_retry,
            strict_openai_chat_usage,
            codex_chat_model: (is_codex_route && matches!(protocol, Protocol::OpenAiChat))
                .then(|| model.to_owned()),
            codex_chat_include_usage,
            is_kimi_route: active_route.route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER,
            upstream_attempt,
            upstream_activity,
            request_id,
            public_model: model.to_owned(),
            upstream_model: active_route.route.upstream_model.clone(),
            upstream_account_id: active_route.route.account_id,
            credential_generation: active_route.route.credential_generation,
            sse_framing_limits,
            response_headers,
            buffered_request,
            proxy_lifecycle_permit: cancellation.handoff()?,
            dispatch_permit,
        })
        .await
    })
    .await
    })
}

fn trusted_input_token_overhead_ceiling(
    route_driver: Option<&str>,
    route_config: Option<&Value>,
) -> Result<i64, AppError> {
    if !route_driver.is_some_and(crate::provider::is_openai_compatible_http_driver) {
        return Ok(0);
    }
    let Some(value) = route_config.and_then(|config| config.get("input_token_overhead_ceiling"))
    else {
        return Ok(0);
    };
    value
        .as_i64()
        .filter(|ceiling| (0..=MAX_INPUT_TOKEN_OVERHEAD_CEILING).contains(ceiling))
        .ok_or_else(|| {
            AppError::upstream_with(
                "upstream_unavailable",
                crate::error::ErrorFacts::new().stage("proxy_trusted_input_token_overhead_ceiling"),
            )
        })
}

fn validate_buffered_responses_success(body: &[u8]) -> Result<(), &'static str> {
    let value: Value = serde_json::from_slice(body).map_err(|_| "upstream_invalid_response")?;
    if value.get("error").is_some_and(|error| !error.is_null()) {
        return Err("upstream_failed_response");
    }
    match value.get("status") {
        None => Ok(()),
        Some(Value::String(status)) if status == "completed" => Ok(()),
        Some(Value::String(status))
            if matches!(status.as_str(), "failed" | "incomplete" | "cancelled") =>
        {
            Err("upstream_failed_response")
        }
        Some(Value::String(status)) if matches!(status.as_str(), "queued" | "in_progress") => {
            Err("upstream_incomplete_response")
        }
        Some(_) => Err("upstream_invalid_response"),
    }
}

fn trusted_buffered_responses_incomplete_usage(body: &[u8]) -> Option<TokenUsage> {
    let value = crate::api::sse::parse_unique_json(body).ok()?;
    if value.get("object").and_then(Value::as_str) != Some("response")
        || value.get("status").and_then(Value::as_str) != Some("incomplete")
        || !value.get("error").is_some_and(Value::is_null)
        || value.get("type").is_some()
        || !matches!(
            value
                .pointer("/incomplete_details/reason")
                .and_then(Value::as_str),
            Some("max_output_tokens" | "content_filter")
        )
        || !value
            .get("output")
            .and_then(Value::as_array)
            .is_some_and(|items| items.iter().all(Value::is_object))
    {
        return None;
    }
    value
        .get("id")
        .and_then(Value::as_str)
        .and_then(safe_response_id)?;
    // Reuse the typed terminal accounting contract from streaming incomplete
    // and Codex buffered Responses, not the permissive generic JSON extractor.
    codex_transport::canonical_responses_usage(&value).ok()
}

fn buffered_responses_incomplete_output_is_valid(body: &[u8]) -> bool {
    let Ok(value) = crate::api::sse::parse_unique_json(body) else {
        return false;
    };
    let Some(output) = value.get("output").and_then(Value::as_array) else {
        return false;
    };
    output.iter().all(|item| {
        let Some(kind) = item.get("type").and_then(Value::as_str) else {
            return false;
        };
        match kind {
            "message" => {
                item.get("role").and_then(Value::as_str) == Some("assistant")
                    && item
                        .get("content")
                        .is_some_and(buffered_responses_content_is_valid)
                    && item.get("status").is_none_or(|status| {
                        matches!(
                            status.as_str(),
                            Some("in_progress" | "completed" | "incomplete")
                        )
                    })
            }
            "reasoning" => {
                item.get("summary")
                    .is_none_or(buffered_responses_content_is_valid)
                    && item
                        .get("content")
                        .is_none_or(buffered_responses_content_is_valid)
                    && item
                        .get("encrypted_content")
                        .is_none_or(|content| content.is_null() || content.is_string())
            }
            "function_call" => ["call_id", "name", "arguments"]
                .iter()
                .all(|field| item.get(*field).is_some_and(Value::is_string)),
            "custom_tool_call" => ["call_id", "name", "input"]
                .iter()
                .all(|field| item.get(*field).is_some_and(Value::is_string)),
            _ => !kind.is_empty(),
        }
    })
}

fn buffered_responses_content_is_valid(content: &Value) -> bool {
    content.as_array().is_some_and(|parts| {
        parts.iter().all(|part| {
            let Some(kind) = part.get("type").and_then(Value::as_str) else {
                return false;
            };
            match kind {
                "output_text" | "summary_text" | "reasoning_text" => {
                    part.get("text").is_some_and(Value::is_string)
                        && part.get("annotations").is_none_or(|annotations| {
                            annotations
                                .as_array()
                                .is_some_and(|items| items.iter().all(Value::is_object))
                        })
                }
                "refusal" => part.get("refusal").is_some_and(Value::is_string),
                _ => !kind.is_empty(),
            }
        })
    })
}

fn validate_buffered_chat_success(body: &[u8]) -> Result<(), &'static str> {
    let value: Value = serde_json::from_slice(body).map_err(|_| "upstream_invalid_response")?;
    validate_buffered_chat_value(&value)
}

fn validate_buffered_chat_usage(body: &[u8]) -> Result<ExtractedUsage, &'static str> {
    let value: Value = serde_json::from_slice(body).map_err(|_| "upstream_invalid_response")?;
    validate_buffered_chat_value(&value)?;
    Ok(response_metadata::extract_usage_from_value_checked(&value))
}

fn validate_buffered_chat_value(value: &Value) -> Result<(), &'static str> {
    if !value.is_object() {
        return Err("upstream_invalid_response");
    }
    if value.get("error").is_some_and(|error| !error.is_null()) {
        return Err("upstream_failed_response");
    }
    Ok(())
}

struct ProxyConversation {
    key: AuthenticatedKey,
    request_body: ConversationBody,
    hints: crate::conversation::ConversationHints,
    client_name: Option<String>,
    decode_admission: std::sync::Mutex<ConversationDecodeAdmission>,
}

#[derive(Clone)]
enum ConversationBody {
    RoutingOnly {
        source_backed: bool,
    },
    InMemory(Bytes),
    #[cfg(test)]
    Spool(std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>),
    ProjectedSpool {
        spool: std::sync::Arc<crate::gateway_body::request_spool::RequestSpool>,
        json_memory_bytes: usize,
    },
}

impl ConversationBody {
    fn len(&self) -> usize {
        match self {
            Self::RoutingOnly { .. } => 0,
            Self::InMemory(body) => body.len(),
            #[cfg(test)]
            Self::Spool(spool) => spool.len(),
            Self::ProjectedSpool { spool, .. } => spool.len(),
        }
    }

    fn decode_weight(&self) -> usize {
        match self {
            Self::RoutingOnly { .. } => 0,
            Self::InMemory(_) => {
                crate::gateway_body::memory::REQUEST_MEMORY_WEIGHT.saturating_sub(1)
            }
            #[cfg(test)]
            Self::Spool(_) => crate::gateway_body::memory::REQUEST_MEMORY_WEIGHT,
            Self::ProjectedSpool { .. } => crate::gateway_body::memory::REQUEST_MEMORY_WEIGHT,
        }
    }

    async fn read(
        &self,
        decode_memory: &crate::gateway_body::memory::ConversationDecodePermit,
    ) -> Result<Bytes, AppError> {
        match self {
            Self::RoutingOnly { .. } => Err(AppError::internal("conversation_body_disabled")),
            Self::InMemory(body) => Ok(body.clone()),
            #[cfg(test)]
            Self::Spool(spool) => spool
                .read_all()
                .await
                .map_err(|_| AppError::capacity_error("request_spool_read_failed")),
            Self::ProjectedSpool { spool, .. } => spool
                .read_with_decode_permit(decode_memory)
                .await
                .map_err(|_| AppError::capacity_error("request_spool_read_failed")),
        }
    }

    fn release_working_copies(&self, memory: &crate::gateway_body::memory::ProxyMemoryReservation) {
        match self {
            Self::RoutingOnly { .. } => memory.release_unretained_json(),
            Self::InMemory(body) => memory.release_conversation_working_copies(body.len()),
            #[cfg(test)]
            Self::Spool(spool) => {
                // The test double still has to reread the retained bytes. Dropping
                // them here made decoded fail after the budget charge was released.
                memory.release_source_backed_conversation_working_copies(spool.len())
            }
            Self::ProjectedSpool { spool, .. } => {
                spool.release_durable_retained();
                memory.release_source_backed_conversation_working_copies(spool.len())
            }
        }
    }
}

enum ConversationDecodeAdmission {
    Deferred,
    Reserved(crate::gateway_body::memory::ConversationDecodePermit),
    Rejected,
}

struct DecodedProxyConversation<'a> {
    conversation: &'a ProxyConversation,
    request_json: Value,
    permit: crate::gateway_body::memory::ConversationDecodePermit,
}

impl ProxyConversation {
    fn projection(&self) -> Option<&Self> {
        (!matches!(self.request_body, ConversationBody::RoutingOnly { .. })).then_some(self)
    }

    fn terminal_receipt_seed(
        &self,
        upstream_response_id: Option<&str>,
    ) -> crate::proxy_lifecycle::pending_terminal::OwnedConversation {
        crate::proxy_lifecycle::pending_terminal::OwnedConversation::capture(
            ProxyConversationInput {
                key: &self.key,
                request_json: &serde_json::json!({}),
                hints: &self.hints,
                client_name: self.client_name.as_deref(),
                upstream_response_id,
            },
        )
    }

    fn take_for_terminal(&self) -> Option<Self> {
        let admission = std::mem::replace(
            &mut *self.decode_admission.lock().ok()?,
            ConversationDecodeAdmission::Rejected,
        );
        Some(Self {
            key: self.key.clone(),
            request_body: self.request_body.clone(),
            hints: self.hints.clone(),
            client_name: self.client_name.clone(),
            decode_admission: std::sync::Mutex::new(admission),
        })
    }

    fn is_source_backed(&self) -> bool {
        match &self.request_body {
            ConversationBody::RoutingOnly { source_backed } => *source_backed,
            ConversationBody::InMemory(_) => false,
            #[cfg(test)]
            ConversationBody::Spool(_) => true,
            ConversationBody::ProjectedSpool { .. } => true,
        }
    }

    fn release_working_copies(&self, memory: &crate::gateway_body::memory::ProxyMemoryReservation) {
        self.request_body.release_working_copies(memory);
    }

    fn release_retained_upload(&self) {
        match &self.request_body {
            ConversationBody::RoutingOnly { .. } | ConversationBody::InMemory(_) => {}
            #[cfg(test)]
            ConversationBody::Spool(spool) => spool.release_retained(),
            ConversationBody::ProjectedSpool { spool, .. } => spool.release_durable_retained(),
        }
    }

    fn reject_decode(&self) {
        if let Ok(mut admission) = self.decode_admission.lock() {
            *admission = ConversationDecodeAdmission::Rejected;
        }
    }

    async fn reserve_for_buffered_shape(
        &self,
        memory: &crate::gateway_body::memory::ProxyMemoryReservation,
        bytes: usize,
        nodes: usize,
        adapter_envelope: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> bool {
        let (decode_bytes, decode_weight) = match &self.request_body {
            ConversationBody::ProjectedSpool {
                json_memory_bytes, ..
            } => (*json_memory_bytes, 1),
            body => (body.len(), body.decode_weight()),
        };
        let permit = if let Some(deadline) = deadline {
            memory
                .reserve_buffered_shape_with_decode_budget(
                    bytes,
                    nodes,
                    adapter_envelope,
                    decode_bytes,
                    decode_weight,
                    deadline,
                )
                .await
        } else {
            memory.try_reserve_buffered_shape_with_decode_budget(
                bytes,
                nodes,
                adapter_envelope,
                decode_bytes,
                decode_weight,
            )
        };
        let admission = permit.map_or(
            ConversationDecodeAdmission::Rejected,
            ConversationDecodeAdmission::Reserved,
        );
        let reserved = matches!(&admission, ConversationDecodeAdmission::Reserved(_));
        if let Ok(mut current) = self.decode_admission.lock() {
            *current = admission;
        }
        reserved
    }

    fn reserve_for_buffered_response(
        &self,
        memory: &crate::gateway_body::memory::ProxyMemoryReservation,
        response_maximum: usize,
        deadline: tokio::time::Instant,
    ) -> bool {
        let (decode_bytes, decode_weight) = match &self.request_body {
            ConversationBody::ProjectedSpool {
                json_memory_bytes, ..
            } => (*json_memory_bytes, 1),
            body => (body.len(), body.decode_weight()),
        };
        let admission = memory
            .reserve_buffered_response_with_decode_budget(
                response_maximum,
                decode_bytes,
                decode_weight,
                deadline,
            )
            .map_or(
                ConversationDecodeAdmission::Rejected,
                ConversationDecodeAdmission::Reserved,
            );
        let reserved = matches!(&admission, ConversationDecodeAdmission::Reserved(_));
        if let Ok(mut current) = self.decode_admission.lock() {
            *current = admission;
        }
        reserved
    }

    async fn project<'a>(
        &'a self,
        memory: &crate::gateway_body::memory::ProxyMemoryReservation,
        deadline: tokio::time::Instant,
    ) -> Result<DecodedProxyConversation<'a>, AppError> {
        let admission = {
            let mut current = self
                .decode_admission
                .lock()
                .map_err(|_| AppError::internal("proxy_project_1"))?;
            std::mem::replace(&mut *current, ConversationDecodeAdmission::Rejected)
        };
        let (decode_bytes, decode_weight) = match &self.request_body {
            ConversationBody::ProjectedSpool {
                json_memory_bytes, ..
            } => (*json_memory_bytes, 1),
            body => (body.len(), body.decode_weight()),
        };
        let decode_memory = match admission {
            ConversationDecodeAdmission::Deferred => memory
                .reserve_conversation_decode(decode_bytes, decode_weight, deadline)
                .ok_or(AppError::capacity_error("proxy_memory_projection"))?,
            ConversationDecodeAdmission::Reserved(permit) => permit,
            ConversationDecodeAdmission::Rejected => {
                return Err(AppError::capacity_error("proxy_memory_projection"));
            }
        };
        let request_body = self.request_body.read(&decode_memory).await?;
        let request_json = serde_json::from_slice(&request_body)
            .map_err(|_| AppError::internal("proxy_project_2"))?;
        Ok(DecodedProxyConversation {
            conversation: self,
            request_json,
            permit: decode_memory,
        })
    }

    fn log_archive_error(request_id: Uuid, error: &AppError) {
        tracing::warn!(
            %request_id,
            stage = "conversation_archive",
            error_category = error.diagnostic_category(),
            "proxy conversation archive skipped"
        );
    }
}

async fn prepare_terminal_conversation(
    conversation: Option<ProxyConversation>,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
    response_id: Option<String>,
    request_id: Uuid,
    deadline: tokio::time::Instant,
) -> Option<crate::proxy_lifecycle::pending_terminal::PreparedConversation> {
    let conversation = conversation?;
    match conversation.project(&memory, deadline).await {
        Ok(decoded) => {
            let conversation =
                crate::proxy_lifecycle::pending_terminal::OwnedConversation::capture_owned(
                    &decoded.conversation.key,
                    decoded.request_json,
                    &decoded.conversation.hints,
                    decoded.conversation.client_name.as_deref(),
                    response_id,
                );
            Some(
                crate::proxy_lifecycle::pending_terminal::PreparedConversation {
                    conversation,
                    retained: Box::new((decoded.permit, memory)),
                },
            )
        }
        Err(error) => {
            ProxyConversation::log_archive_error(request_id, &error);
            None
        }
    }
}

struct BufferedRequest<'a> {
    request_created_at: Option<i64>,
    archive_write_scope: Option<crate::archive::TrustedArchiveWriteScope>,
    session_preference: Option<[u8; 32]>,
    state: &'a AppState,
    reservation: crate::model::UsageReservation,
    request_id: Uuid,
    memory_admission_wait: Duration,
    input_token_ceiling: i64,
    output_token_ceiling: i64,
    output_token_limit: Option<i64>,
    requested_service_tier: Option<String>,
    conversation: Option<ProxyConversation>,
    protocol: Protocol,
    tenant_id: Uuid,
    original_response_capture: bool,
    memory: std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>,
}

impl BufferedRequest<'_> {
    fn projection(&self) -> Option<&ProxyConversation> {
        self.conversation
            .as_ref()
            .and_then(ProxyConversation::projection)
    }

    async fn capture_original_response(&mut self, upstream: UpstreamResponse) -> UpstreamResponse {
        self.original_response_capture = true;
        let identity = crate::db::ArchiveSpoolIdentity {
            request_id: self.request_id,
            tenant_id: self.tenant_id,
            reservation_id: self.reservation.id,
        };
        upstream.with_scoped_original_archive_capture(
            self.state,
            identity,
            self.archive_write_scope,
        )
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_component_provider(
    mut request: BufferedRequest<'_>,
    route: &ResolvedUpstream,
    prepared: PreparedProviderRequest,
    context: RequestContext,
    mut upstream_attempt: Option<UpstreamAttemptGuard>,
) -> Result<Response, AppError> {
    let ResolvedUpstream {
        driver,
        base_url,
        config,
        credential,
        ..
    } = route;
    let target = match component_provider_url(base_url, &prepared.path) {
        Ok(target) => target,
        Err(_) => {
            tracing::warn!(request_id = %request.request_id, stage = "component_target", "component provider request failed");
            return finish_component_provider_failure(
                &request,
                Some("component_target"),
                "provider_unsafe_target",
            )
            .await;
        }
    };
    // The component chooses the HTTP method. Treat every prepared operation
    // as non-replayable unless a future adapter contract proves otherwise.
    let outbound_http = match network::client_for_config_url_no_retry(
        &crate::http_settings::inference(&request.state.http),
        &target,
        config,
        credential.proxy(),
        request.state.config.allow_oauth_loopback,
    )
    .await
    {
        Ok(client) => client,
        Err(_) => {
            tracing::warn!(request_id = %request.request_id, stage = "component_network_client", "component provider request failed");
            return finish_component_provider_failure(
                &request,
                Some("component_network_client"),
                "provider_unsafe_target",
            )
            .await;
        }
    };
    let mut upstream_request = outbound_http
        .request(prepared.method, target)
        .body(prepared.body);
    for (name, value) in prepared.headers {
        let name = match reqwest::header::HeaderName::from_bytes(name.as_bytes()) {
            Ok(name) => name,
            Err(_) => {
                return finish_component_provider_failure(
                    &request,
                    Some("component_request_header"),
                    "provider_invalid_request",
                )
                .await;
            }
        };
        let value = match reqwest::header::HeaderValue::from_str(&value) {
            Ok(value) => value,
            Err(_) => {
                return finish_component_provider_failure(
                    &request,
                    Some("component_request_header"),
                    "provider_invalid_request",
                )
                .await;
            }
        };
        upstream_request = upstream_request.header(name, value);
    }
    upstream_request = match credential.apply(upstream_request, unix_millis()) {
        Ok(request) => request,
        Err(_) => {
            tracing::warn!(request_id = %request.request_id, stage = "component_credential", "component provider request failed");
            return finish_component_provider_failure(
                &request,
                Some("component_credential"),
                "provider_credential",
            )
            .await;
        }
    };
    let upstream_activity = request
        .state
        .metrics
        .active_upstream(driver, "component_provider");
    let upstream_started = Instant::now();
    IndependentProbeTarget::validate_target(route)?;
    let body_consumption = routing::codex::send_diagnostics::BodyConsumption::default();
    let selected_egress =
        crate::db::egress::SelectedEgress::capture(credential.proxy().map(|value| value.0))
            .ok()
            .map(|mut selected| {
                if credential.proxy().is_none() {
                    selected.kind = "direct".into();
                }
                selected
            });
    let mut egress_recorder = None;
    let (client, prepared) = upstream_request.build_split();
    let upstream_result = match prepared {
        Err(error) => Err(error),
        Ok(mut prepared) => {
            body_consumption.attach(&mut prepared);
            egress_recorder = routing::codex::egress::AttemptRecorder::begin_http(
                request.state,
                route,
                request.request_id,
                1,
                selected_egress,
                body_consumption,
            );
            IndependentProbeTarget::dispatched(route);
            let send_observation = proxy_diagnostics::UpstreamSend::start(
                proxy_diagnostics::Context::for_request(request.request_id),
                1,
                1,
            );
            match client.execute(prepared).await {
                Err(error) => Err(error),
                Ok(response) => {
                    send_observation.headers_available(response.status().as_u16());
                    IndependentProbeTarget::response(response.status());
                    Ok(response)
                }
            }
        }
    };
    if let Some(conversation) = request.conversation.as_ref() {
        conversation.release_working_copies(&request.memory);
    } else {
        request.memory.release_unretained_json();
    }
    request.state.metrics.observe_upstream(
        driver,
        "component_provider",
        upstream_result.as_ref().ok().map(reqwest::Response::status),
        upstream_started.elapsed(),
    );
    let upstream = match upstream_result {
        Ok(response) => {
            let (response, selected) =
                routing::codex::egress::observe_response(response.into(), egress_recorder);
            if let Some(selected) = selected {
                selected.select();
            }
            response
        }
        Err(error) => {
            tracing::warn!(
                request_id = %request.request_id,
                is_timeout = error.is_timeout(),
                is_connect = error.is_connect(),
                failure_code = reqwest_connection_code(&error),
                "component provider upstream request failed"
            );
            if let Some(attempt) = upstream_attempt.as_mut() {
                attempt
                    .complete(UpstreamAttemptTerminal::Failed {
                        kind: crate::db::UpstreamFailureKind::Connection,
                        reason: UpstreamHealthReason::Connection,
                        failure_stage: if error.is_connect() {
                            "connect"
                        } else if error.is_timeout() {
                            "request_timeout"
                        } else {
                            "request"
                        },
                    })
                    .await;
            }
            return finish_component_provider_failure(
                &request,
                None,
                reqwest_connection_code(&error),
            )
            .await;
        }
    };
    let upstream_status = upstream.status();
    note_in_flight_stage(&request, "upstream_response_body");
    let upstream = request.capture_original_response(upstream).await;

    IndependentProbeTarget::response(upstream_status);
    if !upstream_status.is_success() {
        let (upstream, terminal) = if matches!(
            upstream_status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::FORBIDDEN
        ) && upstream_attempt.is_some()
        {
            let observed_at = unix_millis();
            let (response, kind, evidence) = routing::classify_supplier_quota(upstream).await;
            if upstream_status == StatusCode::TOO_MANY_REQUESTS || evidence.exhausted {
                publish_supplier_quota(
                    request.state,
                    route,
                    request.request_id,
                    observed_at,
                    evidence,
                );
            }
            (
                response,
                UpstreamAttemptTerminal::Failed {
                    kind,
                    reason: if kind == crate::db::UpstreamFailureKind::Authentication {
                        UpstreamHealthReason::Unavailable
                    } else {
                        UpstreamHealthReason::RateLimited
                    },
                    failure_stage: "upstream_response",
                },
            )
        } else {
            let terminal = if upstream_status == StatusCode::UNAUTHORIZED {
                UpstreamAttemptTerminal::Failed {
                    kind: crate::db::UpstreamFailureKind::Authentication,
                    reason: UpstreamHealthReason::Unavailable,
                    failure_stage: "upstream_response",
                }
            } else if upstream_status.is_server_error() {
                UpstreamAttemptTerminal::Failed {
                    kind: crate::db::UpstreamFailureKind::Unavailable,
                    reason: UpstreamHealthReason::Unavailable,
                    failure_stage: "upstream_response",
                }
            } else {
                UpstreamAttemptTerminal::Inconclusive
            };
            (upstream, terminal)
        };
        if let Some(attempt) = upstream_attempt.as_mut() {
            attempt.complete(terminal).await;
        }
        return finish_upstream_http_error(&request, upstream)
            .await
            .map(|response| super::auth::hold_response_body_permit(response, upstream_activity));
    }
    let mut upstream_headers = BTreeMap::new();
    for (name, value) in upstream.headers() {
        let value = match value.to_str() {
            Ok(value) => value,
            Err(_) => {
                if let Some(attempt) = upstream_attempt.as_mut() {
                    attempt
                        .complete(UpstreamAttemptTerminal::invalid_response())
                        .await;
                }
                return finish_component_provider_failure(
                    &request,
                    Some("component_response"),
                    "upstream_invalid_headers",
                )
                .await;
            }
        };
        upstream_headers.insert(name.to_string(), value.to_owned());
    }
    let Some(maximum) = request
        .state
        .providers
        .get(driver)
        .and_then(|provider| provider.component_adapter.as_ref())
        .map(|adapter| adapter.max_response_bytes)
    else {
        return finish_component_provider_failure(&request, None, "provider_configuration").await;
    };
    let has_content_length = upstream.content_length().is_some();
    let upstream_body = match buffered_carrier::read(
        upstream,
        maximum.min(MAX_PROXY_RESPONSE_BODY),
        &request,
        request.state,
        true,
    )
    .await
    {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(request_id = %request.request_id, stage = "component_response", "component provider request failed");
            if let Some(attempt) = upstream_attempt.as_mut() {
                attempt
                    .complete(upstream_error_health_terminal(error.code()))
                    .await;
            }
            return finish_component_provider_failure(
                &request,
                Some("component_response"),
                error.code(),
            )
            .await;
        }
    };
    let mut normalized = match normalize_component_provider(
        request.state,
        driver,
        context,
        upstream_status.as_u16(),
        upstream_headers,
        upstream_body,
        request.memory.clone(),
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(request_id = %request.request_id, stage = "component_normalize", "component provider request failed");
            // The adapter currently reports guest traps and invalid normalized
            // envelopes through the same typed Upstream error. Both are a
            // failed response-processing attempt, never a client cancellation.
            // Local memory/storage/runtime setup errors remain inconclusive.
            if matches!(error, AppError::Upstream { .. })
                && let Some(attempt) = upstream_attempt.as_mut()
            {
                attempt
                    .complete(UpstreamAttemptTerminal::invalid_response())
                    .await;
            }
            return finish_component_provider_failure(
                &request,
                Some("component_normalize"),
                "provider_normalize",
            )
            .await;
        }
    };
    if normalized.body.len() > maximum.min(MAX_PROXY_RESPONSE_BODY) {
        drop(normalized);
        request.memory.release_buffered_response();
        return finish_component_provider_failure(
            &request,
            Some("component_response"),
            "upstream_response_too_large",
        )
        .await;
    }
    if !normalized
        .input_memory
        .take()
        .is_some_and(|permit| request.memory.restore_response_envelope(permit))
        || !request.memory.reserve_response_json(&normalized.body)
    {
        tracing::warn!(request_id = %request.request_id,
            stage = "component_response_json", reserved_bytes = request.memory.buffered_response_reserved_bytes(),
            actual_bytes = normalized.body.len(), has_content_length, "normalized response JSON memory unavailable");
        drop(normalized);
        request.memory.release_buffered_response();
        return finish_component_provider_failure(
            &request,
            Some("component_response"),
            "upstream_response_memory_capacity",
        )
        .await;
    }
    normalized.body.shrink_to_fit();
    request.memory.shrink_buffered_response(&normalized.body);
    tracing::debug!(request_id = %request.request_id,
        stage = "component_response_ready", reserved_bytes = request.memory.buffered_response_reserved_bytes(),
        actual_bytes = normalized.body.len(), has_content_length, "normalized response memory accounted");
    let status = match StatusCode::from_u16(normalized.status) {
        Ok(status) => status,
        Err(_) => {
            drop(normalized);
            if let Some(attempt) = upstream_attempt.as_mut() {
                attempt
                    .complete(UpstreamAttemptTerminal::invalid_response())
                    .await;
            }
            return finish_component_provider_failure(&request, None, "provider_invalid_response")
                .await;
        }
    };
    if !status.is_success() {
        drop(normalized);
        if let Some(attempt) = upstream_attempt.as_mut() {
            attempt
                .complete(UpstreamAttemptTerminal::invalid_response())
                .await;
        }
        return finish_buffered_request(
            &request,
            status,
            Bytes::from_static(
                b"{\"error\":{\"message\":\"component provider rejected the request\"}}",
            ),
            "application/json",
            (
                TokenUsage::default(),
                crate::model::RequestUsageBasis::NotObserved,
            ),
            Some(format!("http_{}", status.as_u16())),
        )
        .await;
    }
    let input_tokens = i64::try_from(normalized.input_tokens).ok();
    let output_tokens = i64::try_from(normalized.output_tokens).ok();
    let usage_is_valid = input_tokens.is_some_and(|tokens| {
        (0..=MAX_REPORTED_TOKENS).contains(&tokens) && tokens <= request.input_token_ceiling
    }) && output_tokens.is_some_and(|tokens| {
        (0..=MAX_REPORTED_TOKENS).contains(&tokens)
            && request
                .output_token_limit
                .is_none_or(|limit| tokens <= limit)
    });
    if !usage_is_valid {
        drop(normalized);
        if let Some(attempt) = upstream_attempt.as_mut() {
            attempt
                .complete(UpstreamAttemptTerminal::invalid_response())
                .await;
        }
        return finish_component_provider_failure(&request, None, "upstream_invalid_usage").await;
    }
    if normalized.estimated {
        tracing::debug!(request_id = %request.request_id, stage = "component_usage", "component provider reported estimated usage");
    }
    let usage = if status.is_success() {
        (
            TokenUsage {
                input_tokens: input_tokens.unwrap_or_default(),
                output_tokens: output_tokens.unwrap_or_default(),
                ..TokenUsage::default()
            },
            if normalized.estimated {
                crate::model::RequestUsageBasis::ProviderEstimated
            } else {
                crate::model::RequestUsageBasis::ProviderReported
            },
        )
    } else {
        (
            TokenUsage::default(),
            crate::model::RequestUsageBasis::NotObserved,
        )
    };
    let content_type = normalized
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        .map(|(_, value)| value.as_str())
        .unwrap_or("application/json");
    let result = finish_buffered_request(
        &request,
        status,
        Bytes::from(normalized.body),
        content_type,
        usage,
        None,
    )
    .await;
    // A component's 2xx headers or normalized output do not prove recovery.
    // Only a successful durable terminal settlement may heal the probe.
    if let Some(attempt) = upstream_attempt.as_mut()
        && result
            .as_ref()
            .is_ok_and(|response| response.status().is_success())
    {
        attempt.complete(UpstreamAttemptTerminal::Succeeded).await;
    }
    result
}

fn connection_stage_code(stage: &str) -> &'static str {
    match stage {
        "proxy_connect" => "proxy_connect_failed",
        "dns" => "dns_resolution_failed",
        "tls" => "tls_handshake_failed",
        "connect" => "upstream_connect_failed",
        _ => "upstream_connection",
    }
}

fn reqwest_connection_code(error: &reqwest::Error) -> &'static str {
    let mut stage = if error.is_connect() {
        "upstream_connect_failed"
    } else if error.is_timeout() {
        "upstream_transport_timeout"
    } else {
        "upstream_connection"
    };
    let mut source = std::error::Error::source(error);
    for _ in 0..16 {
        let Some(current) = source else {
            break;
        };
        let name = std::any::type_name_of_val(current);
        if name.contains("TunnelError") {
            return "proxy_connect_failed";
        }
        if name.contains("rustls") {
            stage = "tls_handshake_failed";
        } else if stage == "upstream_connect_failed"
            && (name.contains("ResolveError") || name.contains("dns::"))
        {
            stage = "dns_resolution_failed";
        }
        source = current.source();
    }
    stage
}

async fn finish_component_provider_failure(
    request: &BufferedRequest<'_>,
    stage: Option<&'static str>,
    error_code: &str,
) -> Result<Response, AppError> {
    let memory_capacity = error_code == "upstream_response_memory_capacity";
    if memory_capacity {
        request
            .state
            .metrics
            .record_proxy_memory_rejection(crate::metrics::ProxyMemoryRejectionStage::Response);
    }
    finish_local_buffered_error(
        request,
        StatusCode::BAD_GATEWAY,
        Bytes::from(crate::error::explained_failure_body(
            "组件提供商请求失败",
            "component provider request failed",
            error_code,
            match stage {
                Some(stage) => crate::error::ErrorFacts::new().stage(stage),
                None => crate::error::ErrorFacts::new(),
            },
        )),
        "application/json",
        (
            TokenUsage::default(),
            crate::model::RequestUsageBasis::NotObserved,
        ),
        Some(error_code.to_owned()),
    )
    .await
}

async fn finish_proxy_failure(
    request: &BufferedRequest<'_>,
    error_code: &str,
) -> Result<Response, AppError> {
    finish_proxy_failure_with_cause(request, error_code, None).await
}

async fn finish_proxy_failure_with_cause(
    request: &BufferedRequest<'_>,
    error_code: &str,
    terminal_cause: Option<crate::model::RequestTerminalCause>,
) -> Result<Response, AppError> {
    let memory_capacity = error_code == "upstream_response_memory_capacity";
    if memory_capacity {
        request
            .state
            .metrics
            .record_proxy_memory_rejection(crate::metrics::ProxyMemoryRejectionStage::Response);
    }
    let mut facts = crate::error::ErrorFacts::new();
    if let Some(cause) = terminal_cause {
        let stage = cause.as_str();
        if stage != error_code {
            facts = facts.stage(stage);
        }
    }
    let body = Bytes::from(crate::error::explained_failure_body(
        "上游请求失败",
        "upstream request failed",
        error_code,
        facts,
    ));
    finish_buffered_request_with_upstream_attribution_and_response_object(
        request,
        StatusCode::BAD_GATEWAY,
        body,
        "application/json",
        (
            TokenUsage::default(),
            crate::model::RequestUsageBasis::NotObserved,
        ),
        Some(error_code.to_owned()),
        BufferedFinishPolicy {
            upstream_attribution: ProxyRequestUpstreamAttribution::KeepSelected,
            terminal_cause,
        },
    )
    .await
}

async fn finish_local_buffered_error(
    request: &BufferedRequest<'_>,
    status: StatusCode,
    body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    error_code: Option<String>,
) -> Result<Response, AppError> {
    finish_local_buffered_error_with_upstream_attribution(
        request,
        status,
        body,
        content_type,
        usage,
        error_code,
        ProxyRequestUpstreamAttribution::KeepSelected,
    )
    .await
}

async fn finish_local_buffered_error_with_upstream_attribution(
    request: &BufferedRequest<'_>,
    status: StatusCode,
    body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    error_code: Option<String>,
    upstream_attribution: ProxyRequestUpstreamAttribution,
) -> Result<Response, AppError> {
    finish_buffered_request_with_upstream_attribution_and_response_object(
        request,
        status,
        body,
        content_type,
        usage,
        error_code,
        BufferedFinishPolicy {
            upstream_attribution,
            terminal_cause: None,
        },
    )
    .await
}

struct BufferedFinishPolicy {
    upstream_attribution: ProxyRequestUpstreamAttribution,
    terminal_cause: Option<crate::model::RequestTerminalCause>,
}

async fn finish_buffered_request(
    request: &BufferedRequest<'_>,
    status: StatusCode,
    body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    error_code: Option<String>,
) -> Result<Response, AppError> {
    finish_buffered_request_with_upstream_attribution(
        request,
        status,
        body,
        content_type,
        usage,
        error_code,
        ProxyRequestUpstreamAttribution::KeepSelected,
    )
    .await
}

async fn finish_buffered_request_with_upstream_attribution(
    request: &BufferedRequest<'_>,
    status: StatusCode,
    body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    error_code: Option<String>,
    upstream_attribution: ProxyRequestUpstreamAttribution,
) -> Result<Response, AppError> {
    finish_buffered_request_with_upstream_attribution_and_response_object(
        request,
        status,
        body,
        content_type,
        usage,
        error_code,
        BufferedFinishPolicy {
            upstream_attribution,
            terminal_cause: None,
        },
    )
    .await
}

/// Complete the local terminal record independently of the supplier's wire
/// response. The bounded preview feeds only internal diagnostics; the same
/// consumed chunks and unread tail are delivered without parsing or re-encoding.
async fn finish_upstream_http_error(
    request: &BufferedRequest<'_>,
    upstream: UpstreamResponse,
) -> Result<Response, AppError> {
    let status = upstream.status();
    let headers = upstream_error::forwarded_http_error_headers(upstream.headers());
    let (diagnostic, upstream) =
        upstream_error::read_response_diagnostic_preserving(upstream).await;
    let terminal = finish_buffered_request_with_upstream_attribution_and_response_object(
        request,
        status,
        diagnostic.body,
        "application/json",
        (
            TokenUsage::default(),
            crate::model::RequestUsageBasis::NotObserved,
        ),
        Some(format!("http_{}", status.as_u16())),
        BufferedFinishPolicy {
            upstream_attribution: ProxyRequestUpstreamAttribution::KeepSelected,
            terminal_cause: diagnostic.terminal_cause,
        },
    )
    .await?;
    let mut response = Response::new(Body::from_stream(upstream.bytes_stream()));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    if let Some(request_id) = terminal.headers().get(REQUEST_ID_HEADER) {
        response
            .headers_mut()
            .insert(REQUEST_ID_HEADER, request_id.clone());
    }
    Ok(response)
}

async fn finish_buffered_request_with_upstream_attribution_and_response_object(
    request: &BufferedRequest<'_>,
    status: StatusCode,
    body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    error_code: Option<String>,
    policy: BufferedFinishPolicy,
) -> Result<Response, AppError> {
    let deadline = tokio::time::Instant::now() + MAX_PROXY_FINALIZATION_LIFETIME;
    finish_buffered_request_before_deadline(
        request,
        status,
        body,
        content_type,
        usage,
        error_code,
        policy,
        deadline,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finish_buffered_request_before_deadline(
    request: &BufferedRequest<'_>,
    mut status: StatusCode,
    mut body: Bytes,
    content_type: &str,
    usage: (TokenUsage, crate::model::RequestUsageBasis),
    mut error_code: Option<String>,
    policy: BufferedFinishPolicy,
    archive_deadline: tokio::time::Instant,
) -> Result<Response, AppError> {
    let BufferedFinishPolicy {
        upstream_attribution,
        terminal_cause,
    } = policy;
    if let Some(conversation) = request.conversation.as_ref() {
        conversation.release_retained_upload();
    }
    let request_id = request.request_id;
    let (usage, mut usage_basis) = usage;
    let usage = match crate::db::normalize_proxy_usage_with_output_limit(
        &usage,
        request.input_token_ceiling,
        request.output_token_limit,
        request.requested_service_tier.as_deref(),
    ) {
        Ok(usage) => usage,
        Err(AppError::Upstream { .. }) => {
            status = StatusCode::BAD_GATEWAY;
            body = Bytes::from_static(
                b"{\"error\":{\"message\":\"upstream returned invalid usage\",\"type\":\"upstream_error\"}}",
            );
            error_code = Some("upstream_invalid_usage".to_owned());
            usage_basis = crate::model::RequestUsageBasis::NotObserved;
            TokenUsage::default()
        }
        Err(error) => return Err(error),
    };
    let response_buffer = request
        .state
        .metrics
        .memory_usage(crate::metrics::MemoryComponent::ResponseBuffer, body.len());
    let response_id = (status.is_success()
        && error_code.is_none()
        && matches!(request.protocol, Protocol::OpenAiResponses))
    .then(|| extract_response_id(&body))
    .flatten();
    if request.memory.has_buffered_response() {
        body = request
            .memory
            .own_response_bytes(body)
            .ok_or_else(|| AppError::capacity_error("upstream_response_memory_capacity"))?;
    }
    // Keep both the payload permit and its diagnostic guard with the actual
    // HTTP bytes, rather than the unrelated financial acknowledgement.
    struct BufferedResponseBytes {
        bytes: Bytes,
        _memory: crate::metrics::MemoryUsageGuard,
    }
    impl AsRef<[u8]> for BufferedResponseBytes {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    body = Bytes::from_owner(BufferedResponseBytes {
        bytes: body,
        _memory: response_buffer,
    });
    let stored_response = request.state.response_body_locator(request_id);
    let routing_session_id = request
        .conversation
        .as_ref()
        .and_then(|conversation| conversation.hints.session_id.clone());
    let conversation = request
        .conversation
        .as_ref()
        .filter(|_| request.state.body_backup_enabled())
        .and_then(ProxyConversation::take_for_terminal);
    let terminal = FinishProxyRequest {
        terminal_cause,
        first_output_ms: None,
        generation_duration_ms: None,
        request_id,
        tenant_id: request.tenant_id,
        reservation: &request.reservation,
        input_token_ceiling: request.input_token_ceiling,
        output_token_ceiling: request.output_token_ceiling,
        requested_service_tier: request.requested_service_tier.as_deref(),
        status_code: i64::from(status.as_u16()),
        duration_ms: proxy_diagnostics::Context::for_request(request_id)
            .elapsed_millis_at(Instant::now()),
        usage,
        usage_basis: Some(usage_basis),
        error_code: error_code.as_deref(),
        response_object: &stored_response,
        routing_session_id: routing_session_id.as_deref(),
        routing_terminal_observed_at: None,
        conversation: None,
    };
    let snapshot = crate::proxy_lifecycle::pending_terminal::Snapshot::capture(
        terminal,
        upstream_attribution,
        response_id.clone(),
        false,
        "buffered_response_ready",
    );
    let snapshot = if request.state.body_backup_enabled()
        && error_code.as_deref() != Some("previous_response_not_found")
    {
        snapshot.with_supplier_summary(&body)
    } else {
        snapshot
    };
    let receipt_id = request.state.pending_terminals.submit_with_preparation(
        snapshot,
        (),
        conversation
            .as_ref()
            .map(|conversation| conversation.terminal_receipt_seed(response_id.as_deref())),
        prepare_terminal_conversation(
            conversation,
            request.memory.clone(),
            response_id,
            request_id,
            archive_deadline,
        ),
    );
    request
        .state
        .pending_terminals
        .start_operational_observation(receipt_id);
    if !request.original_response_capture {
        // Local transport/validation errors are delivery artifacts, not
        // supplier responses. Preserve their safe summary separately and
        // retain explicit evidence that no original response was received.
        persistence::record_capture_failure(
            request.state,
            crate::db::ArchiveSpoolIdentity {
                request_id,
                tenant_id: request.tenant_id,
                reservation_id: request.reservation.id,
            },
        );
    }
    if let Some(identity) = request.session_preference {
        request
            .state
            .session_preferences
            .invalidate(request.state, identity);
    }
    Response::builder()
        .status(status)
        .header(REQUEST_ID_HEADER, request_id.to_string())
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .map_err(|_| AppError::internal("proxy_site_2"))
}

fn routing_selection_seed(
    key: &AuthenticatedKey,
    request_id: Uuid,
    hints: &crate::conversation::ConversationHints,
) -> Uuid {
    let Some(session_id) = hints.session_id.as_deref() else {
        return request_id;
    };
    let mut hasher = blake3::Hasher::new_derive_key("memeloop routing session affinity v1");
    hasher.update(key.tenant_id.as_bytes());
    hasher.update(key.key_id.as_bytes());
    hasher.update(session_id.as_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    Uuid::from_bytes(bytes)
}

fn session_route_account_to_avoid(
    state: &AppState,
    key: &AuthenticatedKey,
    request_id: Uuid,
    hints: &crate::conversation::ConversationHints,
    model: &str,
    protocol: &str,
    upstream_account_hint: Option<Uuid>,
) -> Option<(Uuid, Uuid)> {
    // An explicit application-policy hint is authoritative for this request.
    // Group-routing hooks still receive the complete ordered candidate set and
    // may override the native ordering in their later bounded stage.
    if upstream_account_hint.is_some() {
        return None;
    }
    let session_id = hints.session_id.as_deref()?;
    state
        .session_preferences
        .lookup(state, key, request_id, session_id, model, protocol)
}
