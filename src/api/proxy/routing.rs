use super::*;
use crate::db::UpstreamFailureKind;
use std::sync::Arc;

mod anthropic;
mod candidates;
mod capacity;
mod clock;
pub(super) mod codex;
mod compact_file;
pub(super) mod diagnostics;
mod http;
#[cfg(test)]
pub(super) use http::{
    with_direct_deepseek_mock_target, with_failed_probe_preparation, with_native_kimi_mock_target,
};
#[cfg(test)]
mod component_workspace_tests;
pub(super) mod kimi;
#[cfg(test)]
mod kimi_workspace_tests;
mod oauth_rejection;
pub(super) mod outcome;
mod policy;
pub(super) use capacity::SupplierAdmissionAuthority;
pub(super) use policy::PreExecutionRecovery;
#[cfg(test)]
pub(super) use policy::test_preexecution_wait;
mod probe;
mod readiness;
mod route_types;

pub(super) use crate::provider::PROXY_ROUTING_POLICY;
pub(super) use candidates::{
    CandidatePreparationSummary, candidate_reservation_bounds, exhausted_candidate_error,
    next_planned_proxy_candidate, prepared_input_reservation_bound, retain_pinned_text_candidates,
};
pub(super) use clock::credential_application_now;
#[cfg(test)]
pub(super) use clock::with_test_credential_application_now_once;
pub(super) use codex::quota::classify_rate_limit;
pub(super) use codex::quota::{classify_stream_quota, classify_supplier_quota, quota_evidence};
#[cfg(test)]
pub(super) use codex::with_test_pre_delivery_connect_failures;
#[cfg(test)]
pub(super) use codex::with_test_send_failures;
pub(super) use codex::{CodexRetryTerminal, CodexRetryTerminalGuard};
pub(in crate::api) use compact_file::ValidatedCompact;
pub(super) use outcome::{attempt_failure_stage, classify_attempt_failure, failover_disposition};
pub(crate) use policy::RequestAttemptBudget;
pub(crate) use probe::{UpstreamAttemptGuard, UpstreamAttemptTerminal};
pub(super) use readiness::{
    CandidateCompatibility, PreparedRouteReadiness, candidate_compatibility,
    credential_application_error, refresh_route_snapshot,
};
pub(super) use route_types::{
    PlannedProxyRoute, PreparedProxyRoute, ProxyRequestContext, ProxyRoutePlanInput,
    ProxyRouteResponse, ProxySendError, TransportFailureKind,
};

pub(super) fn native_chat_candidate_shape(
    protocol: Protocol,
    request: &mut Value,
    candidates: &[AuthorizedUpstreamCandidate],
) -> Result<Option<(usize, usize)>, AppError> {
    kimi::candidate_shape(protocol, request, candidates)
}

fn route_temporary_memory(
    state: &AppState,
    bytes: usize,
) -> Result<std::sync::Arc<crate::gateway_body::memory::ProxyMemoryReservation>, AppError> {
    let mut reservation = None;
    state.responses_request_spool.reclaim_for(|| {
        reservation = state.proxy_memory_budget.temporary(bytes).ok();
        reservation.is_some()
    });
    reservation.ok_or_else(|| {
        state.metrics.observe_proxy_memory_error(
            crate::metrics::ProxyMemoryRejectionStage::Route,
            AppError::capacity(
                "proxy_memory_temporary",
                crate::error::ErrorFacts::new()
                    .stage("proxy_memory_route")
                    .bytes(bytes as u64),
            ),
        )
    })
}

fn set_upstream_model(route: &ResolvedUpstream, forwarded: &mut Arc<Value>) {
    if forwarded
        .get("model")
        .is_some_and(|model| model.as_str() != Some(route.upstream_model.as_str()))
    {
        Arc::make_mut(forwarded)["model"] = Value::String(route.upstream_model.clone());
    }
}

pub(super) fn plan_proxy_route(
    input: ProxyRoutePlanInput<'_>,
) -> Result<PlannedProxyRoute, AppError> {
    let ProxyRoutePlanInput {
        request:
            ProxyRequestContext {
                state,
                key,
                model,
                protocol,
                request_id,
                request_json,
                request_memory,
                codex_multi_agent_v2_request,
            },
        route,
        preparation_now,
    } = input;
    let provider = state
        .providers
        .get(&route.driver)
        .ok_or_else(|| AppError::upstream("provider_driver_is_not_loaded"))?;
    let compatibility = &provider.request_compatibility;
    let rules = state
        .providers
        .bound_forward_plan(&route.driver, &route.config)
        .map_err(|_| AppError::upstream("provider_forward_binding_unavailable"))?
        .and_then(|plan| plan.request_rules.as_ref());
    route.credential.validate(preparation_now)?;
    let is_codex = codex_transport::is_driver(&route.driver);
    if is_codex {
        codex::validate_route(&route, protocol)?;
    }
    let responses_via_chat_dialect = compatibility.responses_via_chat_dialect(&route.config);
    let http_json = crate::provider::is_openai_compatible_http_driver(&route.driver);
    let new_api = crate::provider::is_new_api_driver(&route.driver);
    let passthrough_responses = http_json || new_api;
    let responses_protocol = matches!(protocol, Protocol::OpenAiResponses);
    let responses_input =
        responses_protocol || matches!(protocol, Protocol::OpenAiResponsesCompact);
    let compact_input = if responses_input {
        crate::api::new_api_transport::compact_input(request_json)
    } else {
        Default::default()
    };
    let multi_agent_responses = responses_protocol && codex_multi_agent_v2_request;
    // Kimi still rewrites MultiAgent into Chat. http-json and New API keep
    // native Responses semantics; do not reuse the Kimi rewrite for them.
    let bridge_multi_agent =
        multi_agent_responses && compatibility.allows_codex_multi_agent_v2(&route.config);
    let responses_via_anthropic =
        responses_protocol && compatibility.supports_responses_via_anthropic_messages_v1();
    // Direct HTTP can share the normalized tree. Model rewrites and clone-only
    // native Kimi Chat use the third tree already prepaid by admission.
    // Histories requiring copied tool/reasoning repair,
    // dialect/component/compact transforms retain their separate workspace.
    let is_kimi = route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER;
    let native_kimi_chat = is_kimi && kimi::reuses_chat_workspace(protocol, request_json);
    let component_adapter = provider.component_adapter.is_some();
    let direct_http = (native_kimi_chat
        || (passthrough_responses && responses_via_chat_dialect.is_none()))
        && !responses_via_anthropic
        && !matches!(protocol, Protocol::OpenAiResponsesCompact)
        && !compact_input.trigger
        && !component_adapter;
    let request_bytes = crate::gateway_body::memory::json_encoded_length(request_json)?;
    let request_workspace = direct_http
        .then(|| request_memory.and_then(|memory| memory.borrow_route_workspace(request_bytes)))
        .flatten();
    let _planning_memory = if request_workspace.is_some() {
        None
    } else {
        Some(route_temporary_memory(
            state,
            request_bytes.saturating_mul(3),
        )?)
    };
    let (mut forwarded_json, responses_chat, responses_anthropic) = if responses_via_anthropic {
        let (forwarded, context) =
            anthropic::prepare_forwarded_request(&route, request_json, bridge_multi_agent)?;
        (Arc::new(forwarded), None, Some(context))
    } else if responses_protocol && (is_kimi || responses_via_chat_dialect.is_some()) {
        let (forwarded, context) =
            crate::api::responses_via_chat::responses_request::with_input_rejection_diagnostics(
                request_id,
                route.account_id,
                route.credential_generation,
                || {
                    kimi::prepare_with_rules(
                        &route,
                        protocol,
                        request_json,
                        bridge_multi_agent && responses_via_chat_dialect.is_some(),
                        responses_via_chat_dialect,
                        rules,
                    )
                },
            )?;
        (Arc::new(forwarded), context, None)
    } else if is_kimi {
        let (forwarded, _) =
            kimi::prepare_with_rules(&route, protocol, request_json, false, None, rules)?;
        (Arc::new(forwarded), None, None)
    } else {
        (Arc::clone(request_json), None, None)
    };
    // A compact request already carries the upstream model. Rewriting an
    // alias first would copy the entire history only to discard it.
    let native = Arc::ptr_eq(&forwarded_json, request_json);
    let compact = prepare_compact_bridge(
        &route,
        protocol,
        &compact_input,
        passthrough_responses && responses_chat.is_none(),
        state.providers.client_summary_instruction(),
        &mut forwarded_json,
    )?;
    if native {
        set_upstream_model(&route, &mut forwarded_json);
    }
    if http_json && responses_input && responses_chat.is_none() && !responses_via_anthropic {
        let adaptations = state.providers.responses_adaptations(&route.upstream_model);
        if adaptations.developer_as_system {
            adapt_developer_messages(&mut forwarded_json);
        }
        if adaptations.omit_unreferenced_tool_search {
            omit_unreferenced_tool_search(&mut forwarded_json);
        }
    }
    let compact_v2_bridge = compact != CompactBridge::Off;
    let wrap_compact_as_sse =
        compact_v2_bridge && request_json.get("stream").and_then(Value::as_bool) == Some(true);
    let upstream_path = if responses_anthropic.is_some() {
        Protocol::AnthropicMessages.path()
    } else {
        upstream_path_for(protocol, compact, responses_chat.is_some())
    };
    let codex_plan = if is_codex {
        Some(codex_transport::prepare_with_rules(
            Arc::make_mut(&mut forwarded_json),
            &route.upstream_model,
            &route.config,
            request_id,
            protocol,
            rules,
        )?)
    } else {
        None
    };
    let (output_token_ceiling, output_token_limit) = match codex_plan.as_ref() {
        Some(plan) => (plan.output_token_ceiling, Some(plan.output_token_ceiling)),
        None if compact_v2_bridge
            || matches!(
                protocol,
                Protocol::OpenAiResponsesCompact | Protocol::OpenAiAlphaSearch
            )
            || (http_json && multi_agent_responses && responses_chat.is_none())
            || (new_api
                && matches!(
                    protocol,
                    Protocol::OpenAiResponses
                        | Protocol::OpenAiResponsesCompact
                        | Protocol::OpenAiAlphaSearch
                )) =>
        {
            let estimate = passthrough_output_reservation_bound(
                &forwarded_json,
                &route.config,
                &route.upstream_model,
            )?;
            let limit = if matches!(protocol, Protocol::OpenAiResponses) && !compact_v2_bridge {
                forwarded_json
                    .get("max_output_tokens")
                    .and_then(Value::as_i64)
            } else {
                Some(estimate)
            };
            (estimate, limit)
        }
        None => match inject_controlled_output_ceiling(
            if responses_chat.is_some() {
                Protocol::OpenAiChat
            } else if responses_anthropic.is_some() {
                Protocol::AnthropicMessages
            } else {
                protocol
            },
            &mut forwarded_json,
        )? {
            Some(ceiling) => (ceiling, Some(ceiling)),
            None => (
                configured_output_reservation_bound(&route.config, &route.upstream_model)?,
                None,
            ),
        },
    };
    let upstream_stream =
        forwarded_json.get("stream").and_then(Value::as_bool) == Some(true) && !compact_v2_bridge;
    let component_context = if component_adapter {
        match forwarded_json.get("stream") {
            Some(Value::Bool(false)) | None => {}
            Some(Value::Bool(true)) => {
                return Err(AppError::BadRequest(
                    "component providers support buffered requests only; stream=true is unavailable"
                        .into(),
                ));
            }
            Some(_) => return Err(AppError::BadRequest("stream must be a boolean".into())),
        }
        let context = RequestContext {
            tenant_id: key.tenant_id.to_string(),
            principal_id: key.principal_id.to_string(),
            key_id: key.key_id.to_string(),
            protocol: protocol.name().to_owned(),
            model: model.to_owned(),
            config_json: serde_json::to_string(&route.config)
                .map_err(|_| AppError::internal("routing_site_1"))?,
        };
        Some(context)
    } else {
        None
    };
    let plugins = wire_shim_runtime(state);
    let wire_protocol = if responses_anthropic.is_some() {
        "anthropic"
    } else {
        protocol.name()
    };
    let wire_shim_context = (upstream_path == Protocol::AnthropicMessages.path()
        && plugins.wire_shim_matches(&route.driver, wire_protocol))
    .then(
        || crate::plugin::memeloop::token_center::types::RequestContext {
            tenant_id: key.tenant_id.to_string(),
            principal_id: key.principal_id.to_string(),
            key_id: key.key_id.to_string(),
            protocol: wire_protocol.to_owned(),
            model: model.to_owned(),
            config_json: "{}".to_owned(),
        },
    );
    // The forwarded tree is final. Size it before dispatch revalidation so
    // neither reservation nor materialization counts JSON on a DB checkout.
    let forwarded_length = if Arc::ptr_eq(&forwarded_json, request_json) {
        request_bytes
    } else {
        crate::gateway_body::memory::json_encoded_length(&forwarded_json)?
    };
    Ok(PlannedProxyRoute {
        forwarded_length,
        request_workspace,
        route,
        forwarded_json,
        output_token_ceiling,
        output_token_limit,
        upstream_stream,
        codex: codex_plan,
        component_context,
        responses_chat,
        upstream_path,
        compact_v2_bridge,
        wrap_compact_as_sse,
        responses_anthropic,
        wire_shim_context,
    })
}

fn wire_shim_runtime(state: &AppState) -> crate::plugin::PluginRuntime {
    #[cfg(feature = "experimental-plugin-revisions")]
    if let Some(snapshot) = &state.pinned_application_plugins {
        return snapshot.runtime.runtime().clone();
    }
    state.plugins.clone()
}

pub(super) fn passthrough_output_reservation_bound(
    request: &Value,
    config: &Value,
    upstream_model: &str,
) -> Result<i64, AppError> {
    if let Some(limit) = request.get("max_output_tokens") {
        return limit
            .as_i64()
            .filter(|limit| (0..=MAX_REPORTED_TOKENS).contains(limit))
            .ok_or_else(|| AppError::BadRequest("max_output_tokens is invalid".into()));
    }
    configured_output_reservation_bound(config, upstream_model)
}

fn configured_output_reservation_bound(
    config: &Value,
    upstream_model: &str,
) -> Result<i64, AppError> {
    if let Some(bounds) = config.get("reservation_token_bounds") {
        let bounds = bounds.as_object().ok_or_else(|| {
            AppError::upstream("compatible_upstream_reservation_metadata_must_be_an_object")
        })?;
        // Generic accounts can opt in one model at a time. An absent entry
        // preserves that model's legacy admission; native Codex remains strict.
        if !bounds.contains_key(upstream_model) {
            return Ok(4_096);
        }
        return codex_transport::trusted_reservation_token_bound(config, upstream_model).map_err(
            |_| {
                AppError::upstream_with(
                    "upstream_unavailable",
                    crate::error::ErrorFacts::new()
                        .stage("routing_configured_output_reservation_bound"),
                )
            },
        );
    }
    // Preserve existing admission for accounts not yet configured with
    // trusted metadata. Their historical bound is not a supplier output cap.
    Ok(4_096)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompactBridge {
    Off,
    Dedicated,
    Summary,
}

fn omit_unreferenced_tool_search(request: &mut Arc<Value>) {
    use crate::api::request_normalization::request_references_host_tool;
    // Incremental requests can hide search calls in unresolved history.
    if request["previous_response_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty())
        || request["input"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item["type"] == "item_reference"))
    {
        return;
    }
    let search = |tool: &Value| tool["type"] == "tool_search";
    let declares = |item: &Value| {
        item["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(search))
    };
    let additional = |item: &Value| item["type"] == "additional_tools" && declares(item);
    if !(declares(request)
        || request["input"]
            .as_array()
            .is_some_and(|items| items.iter().any(additional)))
        || request_references_host_tool(request, "tool_search")
    {
        return;
    }
    let strip = |item: &mut Value| {
        if let Some(tools) = item.get_mut("tools").and_then(Value::as_array_mut) {
            tools.retain(|tool| !search(tool));
        }
    };
    let body = Arc::make_mut(request);
    strip(body);
    if let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) {
        items.retain_mut(|item| {
            if additional(item) {
                strip(item);
                return item["tools"]
                    .as_array()
                    .is_some_and(|tools| !tools.is_empty());
            }
            true
        });
    }
}

fn adapt_developer_messages(request: &mut Arc<Value>) {
    let developer = |item: &Value| {
        item["role"] == "developer" && item.get("type").is_none_or(|kind| kind == "message")
    };
    let Some(first) = request["input"]
        .as_array()
        .and_then(|items| items.iter().position(developer))
    else {
        return;
    };
    if let Some(items) = Arc::make_mut(request)["input"].as_array_mut() {
        for item in &mut items[first..] {
            if developer(item) {
                item["role"] = Value::from("system");
            }
        }
    }
}

fn prepare_compact_bridge(
    route: &ResolvedUpstream,
    protocol: Protocol,
    input: &crate::api::new_api_transport::CompactInput,
    passthrough_responses: bool,
    instruction: Option<&str>,
    forwarded_json: &mut Arc<Value>,
) -> Result<CompactBridge, AppError> {
    let instruction = instruction.filter(|_| {
        passthrough_responses
            && matches!(
                protocol,
                Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact
            )
            && crate::provider::is_openai_compatible_http_driver(&route.driver)
    });
    let bridge = if !passthrough_responses
        || !matches!(protocol, Protocol::OpenAiResponses)
        || !input.trigger
    {
        CompactBridge::Off
    } else if crate::provider::is_new_api_driver(&route.driver)
        || (crate::provider::is_openai_compatible_http_driver(&route.driver)
            && route
                .config
                .get("responses_compact_v2_bridge")
                .and_then(Value::as_bool)
                == Some(true))
    {
        CompactBridge::Dedicated
    } else if instruction.is_some() {
        CompactBridge::Summary
    } else {
        CompactBridge::Off
    };
    if passthrough_responses
        && (bridge != CompactBridge::Off || matches!(protocol, Protocol::OpenAiResponsesCompact))
    {
        let mut compact = crate::api::new_api_transport::prepare_compact_request(
            forwarded_json,
            &route.upstream_model,
        )?;
        if bridge == CompactBridge::Summary
            && let Some(input) = compact["input"].as_array_mut()
        {
            input.push(serde_json::json!({
                "role": "user",
                "content": instruction
            }));
        }
        *forwarded_json = Arc::new(compact);
    }
    if input.restore_context && instruction.is_some() {
        crate::api::new_api_transport::restore_client_context(forwarded_json)?;
    }
    Ok(bridge)
}

fn upstream_path_for(
    protocol: Protocol,
    compact: CompactBridge,
    responses_chat: bool,
) -> &'static str {
    if compact == CompactBridge::Dedicated || matches!(protocol, Protocol::OpenAiResponsesCompact) {
        crate::api::new_api_transport::compact_path()
    } else if matches!(protocol, Protocol::OpenAiAlphaSearch) {
        crate::api::new_api_transport::alpha_search_path()
    } else if responses_chat {
        Protocol::OpenAiChat.path()
    } else {
        protocol.path()
    }
}

pub(super) async fn load_proxy_route(
    state: &AppState,
    planned: PlannedProxyRoute,
) -> Result<PreparedProxyRoute, AppError> {
    let encoded_length = planned.forwarded_length;
    // Allocate temporary serialization/adapter work before cloning any payload.
    let temporary_bytes = if planned.component_context.is_some() {
        encoded_length.saturating_mul(6)
    } else if planned.wire_shim_context.is_some() {
        encoded_length.saturating_mul(2)
    } else {
        // Serialization creates one Vec; Bytes::from takes ownership without
        // copying. A plain HTTP route does not allocate a second encoded body.
        encoded_length
    };
    // The plan may retain the normalized tree itself. Keep the same prepaid
    // workspace for serialization regardless of whether a rewrite was needed.
    let borrowed_serialization = planned.component_context.is_none()
        && planned.wire_shim_context.is_none()
        && planned
            .request_workspace
            .as_ref()
            .is_some_and(|workspace| workspace.covers(encoded_length));
    let _temporary_memory = if borrowed_serialization {
        None
    } else {
        Some(route_temporary_memory(state, temporary_bytes)?)
    };
    let component_input_bytes = if planned.component_context.is_some() {
        encoded_length
    } else {
        0
    };
    let (component_request, forwarded_body) = if let Some(context) = planned.component_context {
        let prepared = prepare_component_provider(
            state,
            &planned.route.driver,
            context.clone(),
            planned.route.config.clone(),
            planned.forwarded_json,
            _temporary_memory
                .as_ref()
                .expect("component workspace reserved independently")
                .clone(),
        )
        .await?;
        // Only the prepared body is dispatched by execute_component_primary.
        (Some((prepared, context)), Vec::new())
    } else {
        let mut forwarded_body = Vec::with_capacity(encoded_length);
        serde_json::to_writer(&mut forwarded_body, planned.forwarded_json.as_ref())
            .map_err(|_| AppError::internal("routing_load_proxy_route_1"))?;
        if let Some(context) = planned.wire_shim_context {
            let plugins = wire_shim_runtime(state);
            let configurations = plugins
                .resolved_traffic_configurations(
                    context
                        .tenant_id
                        .parse()
                        .map_err(|_| AppError::internal("routing_load_proxy_route_2"))?,
                )
                .await?;
            let body = String::from_utf8(forwarded_body)
                .map_err(|_| AppError::internal("routing_load_proxy_route_3"))?;
            let driver = planned.route.driver.clone();
            let protocol = context.protocol.clone();
            let outcome = crate::api::plugin_execution::run(
                state.metrics.clone(),
                crate::api::plugin_execution::Phase::WireShimFinalize,
                move || {
                    plugins.finalize_wire_shim(
                        &driver,
                        &protocol,
                        context,
                        &body,
                        "{}",
                        &configurations,
                    )
                },
            )
            .await?
            .ok_or(AppError::internal("routing_load_proxy_route_1"))?;
            forwarded_body = outcome.request_json.into_bytes();
        }
        (None, forwarded_body)
    };
    Ok(PreparedProxyRoute {
        request_workspace: planned.request_workspace,
        inspect_stream_rejection: false,
        route: planned.route,
        forwarded_body: Bytes::from(forwarded_body),
        component_input_bytes,
        upstream_stream: planned.upstream_stream,
        codex: planned.codex,
        component_request,
        responses_chat: planned.responses_chat,
        upstream_path: planned.upstream_path,
        compact_v2_bridge: planned.compact_v2_bridge,
        wrap_compact_as_sse: planned.wrap_compact_as_sse,
        responses_anthropic: planned.responses_anthropic,
    })
}

fn concurrency_policy_for_account<'a>(
    state: &'a AppState,
    route: &ResolvedUpstream,
) -> codex::quota::ConcurrencyPolicy<'a> {
    use codex::quota::ConcurrencyPolicy;
    if route.driver != crate::oauth::managed::kimi::PROVIDER_DRIVER {
        return ConcurrencyPolicy::Legacy;
    }
    match state
        .providers
        .bound_forward_plan(&route.driver, &route.config)
    {
        Ok(None) => ConcurrencyPolicy::Legacy,
        Ok(Some(plan)) if route.base_url == crate::oauth::managed::kimi::BASE_URL => {
            ConcurrencyPolicy::Signed(plan.concurrency_refusal())
        }
        _ => ConcurrencyPolicy::Signed(None),
    }
}

async fn signed_forward_revision_is_current(state: &AppState, route: &ResolvedUpstream) -> bool {
    matches!(
        refresh_route_snapshot(state, &mut route.clone()).await,
        Ok(PreparedRouteReadiness::Ready)
    )
}

pub(super) async fn classify_account_supplier_quota(
    state: &AppState,
    route: &ResolvedUpstream,
    response: UpstreamResponse,
    identity: crate::db::ArchiveSpoolIdentity,
) -> codex::quota::SupplierInspection {
    let policy = if response.status() == StatusCode::FORBIDDEN {
        concurrency_policy_for_account(state, route)
    } else {
        codex::quota::ConcurrencyPolicy::Legacy
    };
    let mut inspection =
        codex::quota::inspect_supplier_quota(response, policy, Some((state, identity))).await;
    if inspection.quota.can_retry_same_account()
        && matches!(policy, codex::quota::ConcurrencyPolicy::Signed(_))
        && !signed_forward_revision_is_current(state, route).await
    {
        // A stale pin cannot authorize a different candidate either.
        inspection.quota.invalidate_signed_rejection();
    }
    inspection
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn send_proxy_route<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
    protocol: Protocol,
    request_id: Uuid,
    route: &PreparedProxyRoute,
    candidate_rank: usize,
    outbound_attempt: usize,
    recovery: &mut policy::PreExecutionRecovery,
    within_attempt_budget: bool,
    held: &mut Option<Box<upstream_error::RetainedResponse<'a>>>,
) -> Result<ProxyRouteResponse, ProxySendError> {
    // Read-only registrations do not authorize inference. Preserve this
    // boundary even for pre-plugin routes while their provider is disabled.
    if route.route.driver == crate::oauth::LEGACY_READ_DRIVER
        || state.providers.has_connect_reader(&route.route.driver)
    {
        return Err(ProxySendError::CandidateUnavailable);
    }
    let mut retained: Option<Box<upstream_error::RetainedResponse<'a>>> = None;
    let mut bad_request_retry = None;
    let archive = codex::RESPONSE_ARCHIVE_IDENTITY
        .try_with(|id| (state, *id))
        .ok();
    let retain = |result| {
        upstream_error::RetainedResponse::hold(
            archive,
            &route.route,
            outbound_attempt,
            1,
            result,
            None,
        )
    };
    let replayable_codex = route.codex.as_ref().is_some_and(|plan| plan.store_disabled);
    loop {
        // Codex supersedes the previous response before its first body await.
        // Snapshot the attempt number before that handoff consumes the guard.
        let is_retry = retained.is_some();
        let previous = if is_retry { &mut retained } else { &mut *held };
        let attempt = outbound_attempt.saturating_add(usize::from(is_retry));
        let mut can_retry = recovery.can_claim(within_attempt_budget);
        let sent = if let Some(plan) = &route.codex {
            codex::send_proxy_route(
                state,
                headers,
                request_id,
                route,
                plan,
                candidate_rank,
                attempt,
                can_retry,
                previous,
            )
            .await
        } else {
            http::send_reqwest_proxy_route(state, headers, protocol, request_id, route, attempt)
                .await
        };
        if sent.as_ref().is_err_and(ProxySendError::is_undispatched) {
            if let Some(mut original) = retained.take() {
                return Ok(original.take());
            }
        } else {
            if is_retry {
                recovery.record_dispatch();
            }
            upstream_error::supersede(previous);
        }
        let mut result = sent?;
        if let Some(guard) = bad_request_retry.take() {
            result.codex_retry = guard;
        }
        let status = result.response.status();
        let check_standby =
            status == StatusCode::TOO_MANY_REQUESTS && route.inspect_stream_rejection;
        if !can_retry && !check_standby {
            return Ok(result);
        }
        // The complete native 400 inspection already fenced the signed plan.
        // It needs no pacing wait, but shares the same single replay allowance.
        if replayable_codex && result.codex_transient_bad_request {
            if !recovery.claim(within_attempt_budget) {
                return Ok(result);
            }
            retained = Some(retain(result));
            bad_request_retry = Some(CodexRetryTerminalGuard::start(&state.metrics));
            continue;
        }
        let kimi = route.route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER
            && status == StatusCode::FORBIDDEN;
        let direct_admission = if replayable_codex
            && (status == StatusCode::TOO_MANY_REQUESTS || codex::quota::capacity_status(status))
        {
            Some(SupplierAdmissionAuthority::ReplayableCodex)
        } else if check_standby && route.codex.is_some() {
            Some(SupplierAdmissionAuthority::CodexStatusOnly)
        } else if status == StatusCode::TOO_MANY_REQUESTS {
            result.admission_authority
        } else {
            None
        };
        let preoutput = replayable_codex && result.preoutput_replay_proven;
        if !kimi && direct_admission.is_none() && !preoutput && !check_standby {
            return Ok(result);
        }
        let retry_at =
            match codex::quota::parse_retry_after(result.response.headers(), unix_millis()) {
                codex::quota::RetryAfter::Missing => None,
                codex::quota::RetryAfter::Valid(at) => Some(at),
                // Keep the original rejection if its required delay is unknown.
                codex::quota::RetryAfter::Unusable if check_standby => {
                    can_retry = false;
                    None
                }
                codex::quota::RetryAfter::Unusable => return Ok(result),
            };
        let policy = codex::retry::policy_for(state, &route.route);
        let mut signed_retry = replayable_codex && policy.signed();
        let retry_at = if preoutput {
            // A structured first-event delay may be stricter than Retry-After.
            retry_at.max(
                result
                    .preoutput_quota
                    .as_ref()
                    .and_then(|quota| quota.evidence.reset_at),
            )
        } else {
            let inspection = if direct_admission.is_some() || check_standby {
                codex::quota::inspect_direct_admission(
                    result.response,
                    direct_admission,
                    policy,
                    archive,
                )
                .await
            } else {
                let policy = concurrency_policy_for_account(state, &route.route);
                signed_retry = matches!(policy, codex::quota::ConcurrencyPolicy::Signed(_));
                codex::quota::inspect_supplier_quota(result.response, policy, archive).await
            };
            result.response = inspection.response;
            let reset_at = inspection.quota.evidence.reset_at;
            let rejected_before_execution = inspection.quota.can_retry_same_account();
            result.rejection_quota = Some(inspection.quota);
            if !can_retry || !rejected_before_execution {
                return Ok(result);
            }
            retry_at.max(reset_at)
        };
        let mut previous = retain(result);
        #[cfg(test)]
        test_preexecution_wait(route.route.account_id).notify_one();
        let retry = recovery
            .wait_and_claim(within_attempt_budget, retry_at)
            .await;
        // Keep archive ownership in the guard across the recheck. A signed
        // retry belongs to the exact revision that used the plan; rebinding
        // or rotation while waiting invalidates that admission evidence.
        let current =
            !signed_retry || signed_forward_revision_is_current(state, &route.route).await;
        if !retry || !current {
            let mut result = previous.take();
            if !current && let Some(quota) = &mut result.rejection_quota {
                quota.invalidate_signed_rejection();
            }
            return Ok(result);
        }
        retained = Some(previous);
    }
}

pub(super) fn retryable_upstream_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
    ) || status.is_server_error()
}

#[cfg(test)]
mod compact_bridge_tests {
    use super::*;

    #[tokio::test]
    async fn route_workspace_reclaims_only_durably_uploaded_source_cache() {
        use crate::gateway_body::{
            memory::ProxyMemoryBudget,
            request_spool::{MemoryObjectStore, RequestSpoolAdmission},
        };
        let (mut state, directory) = crate::api::tests::test_state().await;
        state.proxy_memory_budget = std::sync::Arc::new(ProxyMemoryBudget::new(256 * 1024));
        state.responses_request_spool = RequestSpoolAdmission::new(directory.path().to_owned())
            .with_memory_store(MemoryObjectStore::new());
        let request_id = Uuid::now_v7();
        let tenant_id = Uuid::now_v7();
        let memory = state.proxy_memory_budget.reservation();
        let original = Bytes::from(vec![b'x'; 128 * 1024]);
        eprintln!("route_workspace_phase=capture");
        let source = state
            .responses_request_spool
            .capture_with_memory(
                Body::from(original.clone()),
                original.len(),
                Some(original.len()),
                Some(&memory),
                0,
                Some(&request_id.to_string()),
            )
            .await
            .unwrap();
        eprintln!("route_workspace_phase=staging_ack");
        assert!(source.upload_outcome().await);
        assert!(state.proxy_memory_budget.temporary(192 * 1024).is_err());
        eprintln!("route_workspace_phase=typed_publication");
        // A staging ACK alone does not authorize dropping the carrier's RAM.
        // Use the same typed publication and verified handoff as archival completion.
        let object = state
            .archive
            .put_tenant_content(tenant_id, original.clone())
            .await
            .unwrap();
        state
            .archive
            .publish_raw_capture(tenant_id, request_id, "request", &object)
            .await
            .unwrap();
        source
            .carrier()
            .unwrap()
            .handoff_verified_publication(state.archive.clone(), object)
            .unwrap();
        eprintln!("route_workspace_phase=handoff_complete");
        let workspace = route_temporary_memory(&state, 192 * 1024).unwrap();
        drop(workspace);
        assert_eq!(source.read_all().await.unwrap(), original);
        eprintln!("route_workspace_phase=readback_complete");
        drop(source);
        drop(memory);
        assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
    }
    use serde_json::json;

    fn route(driver: &str, config: Value) -> ResolvedUpstream {
        ResolvedUpstream {
            route_id: Uuid::nil(),
            account_id: Uuid::nil(),
            transport_revision: 1,
            credential_generation: 1,
            driver: driver.into(),
            base_url: "https://upstream.invalid".into(),
            config,
            upstream_model: "upstream-model".into(),
            credential: crate::provider::UpstreamCredential::None,
        }
    }

    #[test]
    fn dedicated_compaction_takes_precedence_over_client_summaries() {
        let request = json!({
            "model": "public-model",
            "stream": true,
            "tools": [{"type": "function", "name": "exec"}],
            "input": [
                {"type": "message", "role": "user", "content": "earlier"},
                {"type": "compaction_trigger"}
            ]
        });
        let request = Arc::new(request);
        let summary = Some("Summarize this conversation.");
        for (driver, config, instruction, expected) in [
            ("http-json", json!({}), None, CompactBridge::Off),
            ("http-json", json!({}), summary, CompactBridge::Summary),
            (
                "http-json",
                json!({"responses_compact_v2_bridge": false}),
                summary,
                CompactBridge::Summary,
            ),
            ("cbcnx", json!({}), summary, CompactBridge::Summary),
            ("openai-codex", json!({}), summary, CompactBridge::Off),
            (
                "http-json",
                json!({"responses_compact_v2_bridge": true}),
                summary,
                CompactBridge::Dedicated,
            ),
            ("new-api", json!({}), summary, CompactBridge::Dedicated),
        ] {
            let route = route(driver, config);
            let mut forwarded = Arc::clone(&request);
            let bridge = prepare_compact_bridge(
                &route,
                Protocol::OpenAiResponses,
                &crate::api::new_api_transport::compact_input(&request),
                true,
                instruction,
                &mut forwarded,
            )
            .unwrap();
            set_upstream_model(&route, &mut forwarded);
            assert_eq!(forwarded["model"], "upstream-model");
            assert_eq!(bridge, expected, "{driver}");
            assert_eq!(
                upstream_path_for(Protocol::OpenAiResponses, bridge, false),
                if expected == CompactBridge::Dedicated {
                    "/v1/responses/compact"
                } else {
                    "/v1/responses"
                },
                "{driver}"
            );
            if expected != CompactBridge::Off {
                assert_eq!(forwarded["stream"], false);
                assert_eq!(
                    forwarded["input"].as_array().unwrap().len(),
                    if expected == CompactBridge::Summary {
                        2
                    } else {
                        1
                    }
                );
                assert!(forwarded.get("tools").is_none());
            } else {
                let mut original = (*request).clone();
                original["model"] = json!("upstream-model");
                assert_eq!(*forwarded, original, "{driver}: unchanged request body");
            }
        }
    }

    #[test]
    fn native_search_keeps_declarations_until_history_is_expanded() {
        for mut body in [
            json!({"previous_response_id":"resp_1","input":[]}),
            json!({"input":[{"type":"item_reference","id":"item_1"}]}),
        ] {
            body["tools"] = json!([{"type":"tool_search"}]);
            body["input"].as_array_mut().unwrap().push(json!({
                "type":"additional_tools","tools":[{"type":"tool_search"}]
            }));
            let original = Arc::new(body);
            let mut forwarded = original.clone();
            omit_unreferenced_tool_search(&mut forwarded);
            assert!(Arc::ptr_eq(&original, &forwarded));
        }
    }

    #[test]
    fn native_search_preserves_choices_history_and_ordinary_tools() {
        let mut body = Arc::new(
            json!({"previous_response_id":"","tools":[{"type":"tool_search"},{"type":"function","name":"tool_search"}],"input":[
                {"type":"additional_tools","tools":[{"type":"tool_search"}]},
                {"type":"additional_tools","tools":[{"type":"namespace","name":"functions"},{"type":"tool_search"}]},
                {"type":"function_call","call_id":"c"},
                {"type":"function_call_output","call_id":"c","output":"ok"}
            ]}),
        );
        let original = body.clone();
        omit_unreferenced_tool_search(&mut body);
        assert_eq!(
            body["input"],
            json!([
                {"type":"additional_tools","tools":[{"type":"namespace","name":"functions"}]},
                original["input"][2], original["input"][3]
            ])
        );
        assert_eq!(
            body["tools"],
            json!([{"type":"function","name":"tool_search"}])
        );
        let unchanged = body.clone();
        omit_unreferenced_tool_search(&mut body);
        assert!(Arc::ptr_eq(&unchanged, &body));
        for mut guarded in [
            json!({"tool_choice":"required"}),
            json!({"tool_choice":{"type":"tool_search"}}),
            json!({"tool_choice":{"type":"allowed_tools","tools":[{"type":"tool_search"}]}}),
            json!({"input":[{"type":"tool_search_call_output"}]}),
            json!({"input":[{"type":"tool_search_output"}]}),
            json!({"input":[{"type":"tool_search_call"}]}),
        ] {
            guarded["tools"] = original["tools"].clone();
            let mut forwarded = Arc::new(guarded);
            let shared = forwarded.clone();
            omit_unreferenced_tool_search(&mut forwarded);
            assert!(Arc::ptr_eq(&shared, &forwarded));
        }
    }

    #[test]
    fn developer_adaptation_changes_only_message_roles_in_place() {
        let original = Arc::new(json!({"input":[
            {"role":"developer","content":"first"},
            {"role":"user","content":"question"},
            {"type":"function_call","call_id":"c","arguments":"{}"},
            {"type":"function_call_output","call_id":"c","output":"result"},
            {"type":"message","role":"developer","content":[{"type":"input_text","text":"next"}]},
            {"type":"other","role":"developer"}
        ]}));
        let mut forwarded = original.clone();
        adapt_developer_messages(&mut forwarded);
        let mut expected = (*original).clone();
        for index in [0, 4] {
            expected["input"][index]["role"] = json!("system");
        }
        assert_eq!(*forwarded, expected);
        let shared = forwarded.clone();
        adapt_developer_messages(&mut forwarded);
        assert!(Arc::ptr_eq(&shared, &forwarded));
    }

    #[test]
    fn client_bridge_preserves_thread_context_and_paired_tool_results() {
        let route = route("http-json", json!({}));
        let request = Arc::new(json!({"input":[
            {"type":"function_call_output","namespace":"codex_app","name":"send_message_to_thread","output":"context"},
            {"type":"function_call_output","namespace":"codex_app","name":"send_message_to_thread","call_id":"c","output":"sent"}
        ]}));
        let mut forwarded = request.clone();
        for instruction in [None, Some("Summarize this conversation.")] {
            prepare_compact_bridge(
                &route,
                Protocol::OpenAiResponses,
                &crate::api::new_api_transport::compact_input(&request),
                true,
                instruction,
                &mut forwarded,
            )
            .unwrap();
            if instruction.is_none() {
                assert!(Arc::ptr_eq(&request, &forwarded));
            }
        }
        assert_eq!(forwarded["input"][0]["role"], "user");
        assert_eq!(forwarded["input"][0]["content"][1]["text"], "context");
        assert_eq!(forwarded["input"][1], request["input"][1]);
    }

    #[test]
    fn client_summary_shares_ordinary_inputs_and_opaque_checkpoints() {
        let route = route("http-json", json!({}));
        let request = Arc::new(json!({"input":[
            {"type":"compaction","encrypted_content":"opaque"},
            {"role":"user","content":"continue"}
        ]}));
        let mut forwarded = request.clone();
        let mode = prepare_compact_bridge(
            &route,
            Protocol::OpenAiResponses,
            &crate::api::new_api_transport::compact_input(&request),
            true,
            Some("Summarize this conversation."),
            &mut forwarded,
        )
        .unwrap();
        assert_eq!(mode, CompactBridge::Off);
        assert!(Arc::ptr_eq(&request, &forwarded));
    }

    #[test]
    fn single_native_route_preserves_foreign_state_across_model_changes() {
        let request = Arc::new(
            json!({"model":"source-model","previous_response_id":"resp_source","input":[
                {"id":"cmp_resp_source","type":"compaction","encrypted_content":"opaque"},
                {"type":"function_call_output","namespace":"agent","name":"goal_objective","output":"goal"},
                {"type":"compaction","encrypted_content":"foreign","content":[
                    {"type":"input_text","text":"first"},{"type":"output_text","text":"second"}]},
                {"type":"function_call_output","namespace":"codex_app","name":"send_message_to_thread","output":"context"},
                {"type":"function_call","call_id":"c","name":"read","arguments":"{}"},
                {"type":"function_call_output","call_id":"c","output":"done"}
            ]}),
        );
        for model in ["GLM-5.3", "kimi-k3.1-pro"] {
            let mut route = route("http-json", json!({}));
            route.upstream_model = model.into();
            let mut forwarded = Arc::clone(&request);
            prepare_compact_bridge(
                &route,
                Protocol::OpenAiResponses,
                &crate::api::new_api_transport::compact_input(&request),
                true,
                Some("Summarize this conversation."),
                &mut forwarded,
            )
            .unwrap();
            set_upstream_model(&route, &mut forwarded);
            assert_eq!(forwarded["model"], model);
            assert_eq!(forwarded["previous_response_id"], "resp_source");
            let items = &forwarded["input"];
            for index in [0, 4, 5] {
                assert_eq!(items[index], request["input"][index]);
            }
            for index in [1, 2, 3] {
                assert_eq!(items[index]["role"], "user");
            }
            assert!(
                items[2]["content"]
                    .as_str()
                    .unwrap()
                    .ends_with("first\nsecond")
            );
            assert_eq!(request["input"][2]["type"], "compaction");
        }
    }

    #[test]
    fn unreadable_checkpoint_keeps_its_parent_for_http_and_websocket() {
        let mut checkpoint = crate::api::responses_via_chat::responses::compaction_item(
            "cmp_resp_test",
            "continue the task",
        );
        checkpoint["summary"] = json!([{"type":"future_part"}]);
        let original = json!({"previous_response_id":"resp_test","input":[checkpoint]});
        let mut request = Arc::new(original.clone());
        crate::api::new_api_transport::detach_checkpoint_parent(Arc::make_mut(&mut request));
        assert_eq!(*request, original);
        crate::api::new_api_transport::restore_client_context(&mut request).unwrap();
        assert_eq!(*request, original);
    }

    #[test]
    fn summary_bridge_restores_tool_history_and_can_compact_again() {
        let route = route("http-json", json!({}));
        let checkpoint = crate::api::responses_via_chat::responses::compaction_item(
            "cmp_resp_test",
            "continue the task",
        );
        let mut request = json!({"stream":true,"previous_response_id":"resp_test","tools":[{"type":"function","name":"read"}],
            "input":[checkpoint,{"type":"function_call","call_id":"c","name":"read","arguments":"{}"},
                {"type":"function_call_output","call_id":"c","output":"done"}]});
        for expected in [CompactBridge::Off, CompactBridge::Summary] {
            if expected == CompactBridge::Summary {
                request["input"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"type":"compaction_trigger"}));
            }
            let mut forwarded = Arc::new(request.clone());
            let mode = prepare_compact_bridge(
                &route,
                Protocol::OpenAiResponses,
                &crate::api::new_api_transport::compact_input(&request),
                true,
                Some("Summarize this conversation."),
                &mut forwarded,
            )
            .unwrap();
            assert_eq!(mode, expected);
            assert!(forwarded.get("previous_response_id").is_none());
            assert_eq!(
                upstream_path_for(Protocol::OpenAiResponses, mode, false),
                "/v1/responses"
            );
            assert_eq!(forwarded["input"][0]["role"], "user");
            assert!(
                forwarded["input"][0]["content"]
                    .as_str()
                    .unwrap()
                    .contains("continue the task")
            );
            assert_eq!(forwarded["input"][2], request["input"][2]);
            if mode == CompactBridge::Summary {
                assert_eq!(forwarded["stream"], false);
                assert!(forwarded.get("tools").is_none());
                assert_eq!(
                    forwarded["input"][3]["content"],
                    "Summarize this conversation."
                );
            } else {
                assert_eq!(forwarded["tools"], request["tools"]);
            }
        }
    }

    #[test]
    fn explicit_compact_uses_client_context_without_triggering_a_second_summary() {
        let route = route("http-json", json!({}));
        let mut forwarded = Arc::new(json!({"model": "upstream-model", "input": [
            {"type":"compaction","summary":"history"},
            {"type":"function_call_output","namespace":"agent","name":"goal_objective","output":"goal"},
            {"type":"function_call_output","call_id":"call","output":"paired"},
            {"type":"compaction_trigger"}
        ]}));
        let bridge = prepare_compact_bridge(
            &route,
            Protocol::OpenAiResponsesCompact,
            &crate::api::new_api_transport::compact_input(&forwarded),
            true,
            Some("Summarize this conversation."),
            &mut forwarded,
        )
        .unwrap();
        assert_eq!(bridge, CompactBridge::Off);
        assert_eq!(
            upstream_path_for(Protocol::OpenAiResponsesCompact, bridge, false),
            "/v1/responses/compact"
        );
        let items = forwarded["input"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert!(items[0]["content"].as_str().unwrap().ends_with("history"));
        assert_eq!(items[1]["role"], "user");
        assert_eq!(items[1]["content"][1]["text"], "goal");
        assert_eq!(items[2]["call_id"], "call");
    }
}
