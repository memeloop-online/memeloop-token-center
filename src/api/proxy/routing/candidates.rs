use super::*;

pub(in crate::api::proxy) fn retain_pinned_text_candidates(
    state: &AppState,
    pinned_route: Option<Uuid>,
    candidates: &mut Vec<AuthorizedUpstreamCandidate>,
) -> Result<(), AppError> {
    let Some(route_id) = pinned_route else {
        return Ok(());
    };
    candidates.retain(|candidate| {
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
    });
    if candidates.is_empty() {
        return Err(AppError::Forbidden);
    }
    Ok(())
}

fn candidate_allowed_for_multi_agent_request(
    driver: &str,
    multi_agent_request: bool,
    supports_multi_agent: bool,
) -> bool {
    !multi_agent_request
        || codex_transport::is_driver(driver)
        || crate::provider::is_openai_compatible_http_driver(driver)
        || crate::provider::is_new_api_driver(driver)
        || supports_multi_agent
}

pub(in crate::api::proxy) fn candidate_reservation_bounds(
    planned: &PlannedProxyRoute,
    original_body_length: usize,
    output_choice_count: i64,
) -> Result<(i64, i64, Option<i64>), AppError> {
    let candidate_output_token_ceiling = planned
        .output_token_ceiling
        .checked_mul(output_choice_count)
        .filter(|ceiling| (0..=MAX_REPORTED_TOKENS).contains(ceiling))
        .ok_or_else(|| {
            AppError::BadRequest(
                "aggregate OpenAI Chat output token reservation is outside the supported range"
                    .into(),
            )
        })?;
    let request_body_ceiling = original_body_length.max(planned.forwarded_length);
    let candidate_ceiling = input_reservation_bound(&planned.route, request_body_ceiling)?;
    let output_token_limit = planned
        .output_token_limit
        .map(|limit| {
            limit
                .checked_mul(output_choice_count)
                .ok_or(AppError::internal(
                    "candidates_candidate_reservation_bounds_1",
                ))
        })
        .transpose()?;
    Ok((
        candidate_ceiling,
        candidate_output_token_ceiling,
        output_token_limit,
    ))
}

pub(in crate::api::proxy) fn prepared_input_reservation_bound(
    prepared: &PreparedProxyRoute,
    original_body_length: usize,
) -> Result<i64, AppError> {
    let prepared_body_length = prepared
        .component_request
        .as_ref()
        .map(|(request, _)| request.body.len())
        .unwrap_or_default();
    let request_body_ceiling = original_body_length
        .max(prepared.forwarded_body.len())
        .max(prepared.component_input_bytes)
        .max(prepared_body_length);
    input_reservation_bound(&prepared.route, request_body_ceiling)
}

fn input_reservation_bound(
    route: &ResolvedUpstream,
    request_body_ceiling: usize,
) -> Result<i64, AppError> {
    let body_ceiling = i64::try_from(request_body_ceiling).unwrap_or(i64::MAX);
    body_ceiling
        .checked_add(trusted_input_token_overhead_ceiling(
            Some(&route.driver),
            Some(&route.config),
        )?)
        .filter(|ceiling| *ceiling <= MAX_REPORTED_TOKENS)
        .ok_or_else(|| {
            AppError::upstream_with(
                "upstream_unavailable",
                crate::error::ErrorFacts::new().stage("candidates_input_reservation_bound"),
            )
        })
}

#[derive(Default)]
pub(in crate::api::proxy) struct CandidatePreparationSummary {
    examined: usize,
    retired_provider: usize,
    unavailable_snapshot: usize,
    // Preserve selection order only for pairs eligible for a fresh pass.
    pub(in crate::api::proxy) stale_pairs: std::collections::BTreeMap<(Uuid, Uuid), usize>,
    protocol_mismatch: usize,
    incompatible_usage: usize,
    reservation_metadata_unavailable: usize,
    codex_chat_incompatible: usize,
    multi_agent_incompatible: usize,
    compaction_producer_incompatible: usize,
    codex_chat_rejection: Option<String>,
    skipped_incompatible_strict_route: bool,
    skipped_local_protocol_mismatch: bool,
    skipped_kimi_protocol_mismatch: bool,
}

pub(in crate::api::proxy) async fn next_planned_proxy_candidate(
    request: ProxyRequestContext<'_>,
    candidates: &mut std::vec::IntoIter<AuthorizedUpstreamCandidate>,
    strict_choice_count_is_incompatible: bool,
    summary: &mut CandidatePreparationSummary,
) -> Result<Option<PlannedProxyRoute>, AppError> {
    for candidate in candidates.by_ref() {
        summary.examined += 1;
        if !request.state.providers.is_public(&candidate.driver) {
            summary.retired_provider += 1;
            tracing::warn!(
                %request.request_id,
                route_id = %candidate.route_id,
                upstream_account_id = %candidate.account_id,
                stage = "candidate_retired_provider",
                "proxy skipped a candidate whose provider is not public"
            );
            continue;
        }
        let context = proxy_diagnostics::Context::for_request(request.request_id);
        // Includes shared-reader wait and credential hydration, not just SQL.
        let load = proxy_diagnostics::Phase::account(
            context,
            "authorized_candidate_detail",
            Some(candidate.account_id),
            Some(candidate.credential_generation),
        );
        let loaded = request
            .state
            .db
            .load_authorized_upstream_candidate_diagnostic(
                &candidate,
                request.state.config.key_pepper.as_bytes(),
            )
            .await;
        if loaded.is_ok() {
            load.finish("completed", None, None);
        } else {
            load.finish("failed", None, None);
        }
        let route = match loaded {
            Ok((Some(route), _)) => route,
            Ok((None, reason)) => {
                let reason = reason.unwrap_or("snapshot_unavailable");
                if matches!(
                    reason,
                    "credential_generation_changed" | "transport_revision_changed"
                ) {
                    summary
                        .stale_pairs
                        .entry((candidate.route_id, candidate.account_id))
                        .or_insert(summary.examined);
                }
                tracing::info!(
                    stage = "candidate_snapshot_unavailable",
                    reason,
                    "proxy skipped an unavailable authorized snapshot"
                );
                summary.unavailable_snapshot += 1;
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    %request.request_id,
                    route_id = %candidate.route_id,
                    upstream_account_id = %candidate.account_id,
                    error_category = error.diagnostic_category(),
                    stage = "candidate_load",
                    "selected authorized proxy candidate is invalid"
                );
                return Err(AppError::upstream_with(
                    "upstream_unavailable",
                    crate::error::ErrorFacts::new()
                        .stage("candidates_next_planned_proxy_candidate"),
                ));
            }
        };
        if !candidate_allowed_for_multi_agent_request(
            &route.driver,
            request.codex_multi_agent_v2_request,
            request
                .state
                .providers
                .supports_codex_multi_agent_v2(&route.driver, &route.config),
        ) {
            summary.multi_agent_incompatible += 1;
            tracing::info!(
                %request.request_id,
                route_id = %route.route_id,
                upstream_account_id = %route.account_id,
                driver = %route.driver,
                stage = "candidate_multi_agent_incompatible",
                "proxy skipped a candidate without MultiAgentV2 compatibility"
            );
            continue;
        }
        if candidate_compatibility(request.protocol, &route)
            == CandidateCompatibility::ProtocolMismatch
        {
            summary.protocol_mismatch += 1;
            if route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER {
                summary.skipped_kimi_protocol_mismatch = true;
            } else {
                summary.skipped_local_protocol_mismatch = true;
            }
            continue;
        }
        if strict_choice_count_is_incompatible
            && requires_strict_openai_chat_usage(
                request.protocol,
                &route.driver,
                &route.config,
                request.request_json,
            )
        {
            summary.incompatible_usage += 1;
            summary.skipped_incompatible_strict_route = true;
            continue;
        }
        let route_id = route.route_id;
        let account_id = route.account_id;
        if codex_transport::is_driver(&route.driver)
            && codex_transport::trusted_reservation_token_bound(
                &route.config,
                &route.upstream_model,
            )
            .is_err()
        {
            summary.reservation_metadata_unavailable += 1;
            tracing::warn!(
                request_id = %request.request_id,
                %route_id,
                upstream_account_id = %account_id,
                stage = "candidate_reservation_metadata_unavailable",
                "Codex candidate awaits verified model reservation metadata; no reservation or dispatch"
            );
            continue;
        }
        let planning = proxy_diagnostics::Phase::account(
            context,
            "authorized_candidate_plan",
            Some(account_id),
            Some(candidate.credential_generation),
        );
        let planned = plan_proxy_route(ProxyRoutePlanInput {
            request,
            route,
            preparation_now: unix_millis(),
        });
        let outcome = if planned.is_ok() {
            "completed"
        } else {
            "failed"
        };
        planning.finish(outcome, None, None);
        match planned {
            Ok(planned) => return Ok(Some(planned)),
            Err(AppError::CompactionProducerUnavailable) => {
                summary.compaction_producer_incompatible += 1;
                tracing::info!(
                    %request.request_id,
                    %route_id,
                    upstream_account_id = %account_id,
                    stage = "candidate_compaction_producer_incompatible",
                    "proxy skipped a candidate without Responses compaction production"
                );
                continue;
            }
            Err(AppError::BadRequest(message))
                if codex_transport::is_driver(&candidate.driver)
                    && matches!(request.protocol, Protocol::OpenAiChat)
                    && codex_transport::is_chat_candidate_incompatibility(&message) =>
            {
                summary.codex_chat_incompatible += 1;
                summary.codex_chat_rejection.get_or_insert(message);
                tracing::warn!(
                    %request.request_id,
                    %route_id,
                    upstream_account_id = %account_id,
                    stage = "candidate_codex_chat_incompatible",
                    "proxy skipped a Codex candidate that cannot preserve Chat semantics"
                );
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    %request.request_id,
                    %route_id,
                    upstream_account_id = %account_id,
                    error_category = error.diagnostic_category(),
                    stage = "candidate_prepare",
                    "selected authorized proxy candidate is unusable"
                );
                return Err(error);
            }
        }
    }
    tracing::warn!(
        request_id = %request.request_id,
        phase = "candidate_preparation_exhausted",
        examined = summary.examined,
        retired_provider = summary.retired_provider,
        unavailable_snapshot = summary.unavailable_snapshot,
        protocol_mismatch = summary.protocol_mismatch,
        incompatible_usage = summary.incompatible_usage,
        reservation_metadata_unavailable = summary.reservation_metadata_unavailable,
        codex_chat_incompatible = summary.codex_chat_incompatible,
        multi_agent_incompatible = summary.multi_agent_incompatible,
        compaction_producer_incompatible = summary.compaction_producer_incompatible,
        "authorized candidate preparation exhausted without dispatch"
    );
    Ok(None)
}

pub(in crate::api::proxy) fn exhausted_candidate_error(
    protocol: Protocol,
    request_json: &Value,
    summary: &CandidatePreparationSummary,
) -> Result<AppError, AppError> {
    if summary.examined == 0 {
        return Ok(AppError::NoAuthorizedUpstreamCandidate);
    }
    if summary.skipped_local_protocol_mismatch {
        codex_transport::validate_protocol(protocol)?;
    }
    if summary.skipped_kimi_protocol_mismatch {
        return Ok(AppError::BadRequest(
            "native Kimi OAuth does not support this request protocol".into(),
        ));
    }
    if summary.skipped_incompatible_strict_route {
        validate_openai_chat_choice_count(request_json)?;
    }
    if let Some(message) = summary.codex_chat_rejection.as_ref() {
        return Ok(AppError::BadRequest(message.clone()));
    }
    if summary.compaction_producer_incompatible > 0 {
        return Ok(AppError::CompactionProducerUnavailable);
    }
    if summary.reservation_metadata_unavailable > 0 {
        return Ok(AppError::upstream_with(
            "upstream_unavailable",
            crate::error::ErrorFacts::new().stage("candidates_exhausted_candidate_error"),
        ));
    }
    Ok(AppError::capacity_error(
        "upstream_candidate_preparation_exhausted",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_agent_requests_require_native_or_declared_compatibility() {
        assert!(candidate_allowed_for_multi_agent_request(
            "http-json",
            false,
            false
        ));
        assert!(candidate_allowed_for_multi_agent_request(
            "openai-codex",
            true,
            false
        ));
        assert!(candidate_allowed_for_multi_agent_request(
            "kimi-oauth",
            true,
            true
        ));
        assert!(candidate_allowed_for_multi_agent_request(
            "http-json",
            true,
            false
        ));
        assert!(candidate_allowed_for_multi_agent_request(
            "new-api", true, false
        ));
        assert!(!candidate_allowed_for_multi_agent_request(
            "volcengine-seedance",
            true,
            false
        ));
    }

    #[test]
    fn prepared_component_body_expands_the_input_reservation_bound() {
        const ORIGINAL_BODY_LENGTH: usize = 64;
        const REPORTED_INPUT_TOKENS: i64 = 4_096;
        const PREPARED_BODY_LENGTH: usize = 8_192;

        let prepared = PreparedProxyRoute {
            request_workspace: None,
            inspect_stream_rejection: false,
            route: ResolvedUpstream {
                route_id: Uuid::nil(),
                account_id: Uuid::nil(),
                transport_revision: 1,
                credential_generation: 1,
                driver: "component-test".into(),
                base_url: "https://example.com".into(),
                config: json!({}),
                upstream_model: "component-model".into(),
                credential: UpstreamCredential::None,
            },
            forwarded_body: Bytes::from_static(b"{}"),
            component_input_bytes: 0,
            upstream_stream: false,
            codex: None,
            component_request: Some((
                PreparedProviderRequest {
                    method: reqwest::Method::POST,
                    path: "/infer".into(),
                    headers: Default::default(),
                    body: vec![b'x'; PREPARED_BODY_LENGTH],
                },
                RequestContext {
                    tenant_id: "tenant".into(),
                    principal_id: "principal".into(),
                    key_id: "key".into(),
                    protocol: "openai".into(),
                    model: "public-model".into(),
                    config_json: "{}".into(),
                },
            )),
            responses_chat: None,
            upstream_path: "/v1/responses",
            wait_for_compaction: false,
            compact_v2_bridge: false,
            wrap_compact_as_sse: false,
            responses_anthropic: None,
        };

        let initial_bound = input_reservation_bound(&prepared.route, ORIGINAL_BODY_LENGTH).unwrap();
        let prepared_bound =
            prepared_input_reservation_bound(&prepared, ORIGINAL_BODY_LENGTH).unwrap();

        assert!(REPORTED_INPUT_TOKENS > initial_bound);
        assert!(REPORTED_INPUT_TOKENS <= prepared_bound);
        assert_eq!(prepared_bound, PREPARED_BODY_LENGTH as i64);
    }
}
