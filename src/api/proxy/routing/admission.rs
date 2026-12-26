use super::*;
use crate::{
    model::{ModelPrice, UsageReservation},
    provider::AuthorizedUpstreamCandidate,
};

pub(in crate::api::proxy) struct NextSendableProxyRouteInput<'a> {
    pub(in crate::api::proxy) billing_checkout: Option<crate::db::AdmissionConnection>,
    pub(in crate::api::proxy) request: ProxyRequestContext<'a>,
    pub(in crate::api::proxy) price: &'a ModelPrice,
    pub(in crate::api::proxy) reservation: &'a mut UsageReservation,
    pub(in crate::api::proxy) input_token_ceiling: &'a mut i64,
    pub(in crate::api::proxy) output_token_ceiling: &'a mut i64,
    pub(in crate::api::proxy) output_token_limit: &'a mut Option<i64>,
    pub(in crate::api::proxy) original_body_length: usize,
    pub(in crate::api::proxy) output_choice_count: i64,
    pub(in crate::api::proxy) assigned_route: &'a mut (Uuid, Uuid),
    pub(in crate::api::proxy) planned_candidate: &'a mut Option<PlannedProxyRoute>,
    pub(in crate::api::proxy) candidates: &'a mut std::vec::IntoIter<AuthorizedUpstreamCandidate>,
    pub(in crate::api::proxy) failover_reason: Option<UpstreamHealthReason>,
    pub(in crate::api::proxy) candidate_rank: &'a mut usize,
    pub(in crate::api::proxy) outbound_attempts: usize,
}

pub(in crate::api::proxy) struct AdmittedProxyRouteInput<'a> {
    pub(in crate::api::proxy) checkout: Option<crate::db::AdmissionConnection>,
    pub(in crate::api::proxy) request: ProxyRequestContext<'a>,
    pub(in crate::api::proxy) price: &'a ModelPrice,
    pub(in crate::api::proxy) reservation: &'a mut UsageReservation,
    pub(in crate::api::proxy) input_token_ceiling: &'a mut i64,
    pub(in crate::api::proxy) output_token_ceiling: &'a mut i64,
    pub(in crate::api::proxy) output_token_limit: &'a mut Option<i64>,
    pub(in crate::api::proxy) next_input_token_ceiling: i64,
    pub(in crate::api::proxy) next_output_token_ceiling: i64,
    pub(in crate::api::proxy) next_output_token_limit: Option<i64>,
    pub(in crate::api::proxy) assigned_route: &'a mut (Uuid, Uuid),
    pub(in crate::api::proxy) failover_reason: Option<UpstreamHealthReason>,
    pub(in crate::api::proxy) planned: PlannedProxyRoute,
    pub(in crate::api::proxy) candidate_rank: usize,
    pub(in crate::api::proxy) outbound_attempt: usize,
}

pub(in crate::api::proxy) async fn prepare_admitted_proxy_route(
    input: AdmittedProxyRouteInput<'_>,
) -> Result<SelectedProxyRoute, AppError> {
    let AdmittedProxyRouteInput {
        mut checkout,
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
        candidate_rank,
        outbound_attempt,
    } = input;
    let state = request.state;
    let request_id = request.request_id;
    let next_assignment = (planned.route.account_id, planned.route.route_id);
    let reassigned = *assigned_route != next_assignment;
    let resize = reassigned
        || *input_token_ceiling != next_input_token_ceiling
        || *output_token_ceiling != next_output_token_ceiling
        || *output_token_limit != next_output_token_limit;
    // A failed standby must not replace the reservation or attribution of
    // the response we still hold. Do not hold a checkout across plugin work.
    if reassigned || planned.component_context.is_some() || planned.wire_shim_context.is_some() {
        drop(checkout.take());
    }
    let prepared = load_proxy_route(state, planned).await?;
    let (candidate_price, switch_checkout) = if reassigned {
        // Hand the price checkout directly to the switch transaction.
        let (price, checkout) = state
            .db
            .model_price_for_admission(&prepared.route.upstream_model, &request.key.currency, true)
            .await?;
        (Some(price), checkout)
    } else {
        (None, None)
    };
    if resize {
        *reservation = state
            .db
            .switch_pending_proxy_candidate_with_checkout(
                SwitchProxyCandidateInput {
                    request_id,
                    tenant_id: request.key.tenant_id,
                    key: request.key,
                    price: candidate_price.as_ref().unwrap_or(price),
                    reservation,
                    input_token_ceiling: next_input_token_ceiling,
                    output_token_ceiling: next_output_token_ceiling,
                    output_token_limit: next_output_token_limit,
                    upstream_model: &prepared.route.upstream_model,
                    expected_assignment: *assigned_route,
                    next_assignment,
                },
                switch_checkout.or_else(|| checkout.take()),
            )
            .await?;
        tracing::warn!(
            %request_id,
            failed_upstream_account_id = %assigned_route.0,
            next_upstream_account_id = %next_assignment.0,
            candidate_rank,
            outbound_attempt,
            reason = ?failover_reason.unwrap_or(UpstreamHealthReason::Unavailable),
            stage = "upstream_failover",
            "proxy is switching to the next authorized upstream before downstream delivery"
        );
        state.metrics.observe_upstream_health(
            UpstreamHealthEvent::Failover,
            failover_reason.unwrap_or(UpstreamHealthReason::Unavailable),
        );
        *assigned_route = next_assignment;
        *input_token_ceiling = next_input_token_ceiling;
        *output_token_ceiling = next_output_token_ceiling;
        *output_token_limit = next_output_token_limit;
    }
    Ok(SelectedProxyRoute {
        guard: UpstreamAttemptGuard::new(
            state,
            request_id,
            prepared.route.route_id,
            prepared.route.account_id,
            prepared.route.credential_generation,
            prepared.route.transport_revision,
        ),
        route: prepared,
        candidate_rank,
        outbound_attempt,
        checkout,
    })
}
