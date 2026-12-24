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
    pub(in crate::api::proxy) recovery_wait_deadline: tokio::time::Instant,
    pub(in crate::api::proxy) deferred_shared_probes:
        &'a mut std::collections::VecDeque<DeferredSharedProbe>,
}

pub(in crate::api::proxy) struct DeferredSharedProbe {
    pub(in crate::api::proxy) route: ResolvedUpstream,
    pub(in crate::api::proxy) candidate_rank: usize,
    pub(in crate::api::proxy) probe_lease_until: i64,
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
    pub(in crate::api::proxy) admission: UpstreamAttemptAdmission,
    pub(in crate::api::proxy) existing_guard: Option<UpstreamAttemptGuard>,
    pub(in crate::api::proxy) shared_probe_permit: Option<SharedProbePermit>,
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
        admission,
        existing_guard,
        shared_probe_permit,
        candidate_rank,
        outbound_attempt,
    } = input;
    let state = request.state;
    let request_id = request.request_id;
    let mut upstream_attempt = existing_guard.unwrap_or_else(|| {
        UpstreamAttemptGuard::new(
            state,
            request_id,
            planned.route.route_id,
            planned.route.account_id,
            planned.route.credential_generation,
            planned.route.transport_revision,
            admission,
            shared_probe_permit,
        )
    });
    let next_assignment = (planned.route.account_id, planned.route.route_id);
    let reassigned = *assigned_route != next_assignment;
    let resize = reassigned
        || *input_token_ceiling != next_input_token_ceiling
        || *output_token_ceiling != next_output_token_ceiling
        || *output_token_limit != next_output_token_limit;
    let (candidate_price, mut switch_checkout) = if reassigned {
        // The refreshed route checkout cannot span the price read. Keep the
        // same one-checkout handoff on the price read so the switch transaction
        // does not queue for a second connection.
        drop(checkout.take());
        match state
            .db
            .model_price_for_admission(&planned.route.upstream_model, &request.key.currency, true)
            .await
        {
            Ok((price, checkout)) => (Some(price), checkout),
            Err(error) => {
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Inconclusive)
                    .await;
                return Err(error);
            }
        }
    } else {
        (None, None)
    };
    if resize {
        let switch_checkout = switch_checkout.take().or_else(|| checkout.take());
        let resized = match state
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
                    upstream_model: &planned.route.upstream_model,
                    expected_assignment: *assigned_route,
                    next_assignment,
                },
                switch_checkout,
            )
            .await
        {
            Ok(resized) => resized,
            Err(error) => {
                upstream_attempt
                    .complete(UpstreamAttemptTerminal::Inconclusive)
                    .await;
                return Err(error);
            }
        };
        *reservation = resized;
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
    let prepared = match load_proxy_route(state, planned).await {
        Ok(prepared) => prepared,
        Err(error) => {
            drop(checkout);
            upstream_attempt
                .complete(UpstreamAttemptTerminal::Inconclusive)
                .await;
            return Err(error);
        }
    };
    Ok(SelectedProxyRoute {
        route: prepared,
        guard: upstream_attempt,
        candidate_rank,
        outbound_attempt,
        checkout,
    })
}
