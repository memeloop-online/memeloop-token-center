use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) enum CandidateCompatibility {
    Compatible,
    ProtocolMismatch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) enum PreparedRouteReadiness {
    Ready,
    Unavailable,
}

impl PreparedRouteReadiness {
    pub(in crate::api::proxy) const fn error_code(self) -> &'static str {
        match self {
            Self::Ready | Self::Unavailable => "upstream_credential_unavailable",
        }
    }
}

/// Reject candidate-specific protocol mismatches before any component prepare
/// hook can observe the request. Other preparation errors remain explicit:
/// they may follow an externally effectful component hook and are not safe to
/// hide through failover.
pub(in crate::api::proxy) fn candidate_compatibility(
    protocol: Protocol,
    route: &ResolvedUpstream,
) -> CandidateCompatibility {
    if (codex_transport::is_driver(&route.driver)
        && !matches!(
            protocol,
            Protocol::OpenAiChat | Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact
        ))
        || (route.driver == crate::oauth::managed::kimi::PROVIDER_DRIVER
            && !crate::api::kimi_transport::supports(protocol))
    {
        CandidateCompatibility::ProtocolMismatch
    } else {
        CandidateCompatibility::Compatible
    }
}

/// Revalidate the exact account revision and credential generation used by
/// request preparation, then replace every transport field from one atomic DB
/// snapshot. A rotation or reconfiguration is a normal readiness transition;
/// the caller may safely try another already-prepared candidate.
pub(in crate::api::proxy) async fn refresh_route_snapshot(
    state: &AppState,
    route: &mut ResolvedUpstream,
) -> Result<PreparedRouteReadiness, AppError> {
    Ok(refresh_snapshot(state, route, None).await?.0)
}

type RefreshedRoute = (
    PreparedRouteReadiness,
    Option<crate::db::AdmissionConnection>,
);

impl PlannedProxyRoute {
    pub(in crate::api::proxy) async fn refresh_for_dispatch(
        &mut self,
        state: &AppState,
        first_choice: bool,
        billing_checkout: Option<crate::db::AdmissionConnection>,
    ) -> Result<RefreshedRoute, AppError> {
        if self.is_codex() {
            return Ok((PreparedRouteReadiness::Ready, None));
        }
        let (readiness, checkout) =
            refresh_snapshot(state, &mut self.route, billing_checkout).await?;
        // Plain route materialization is synchronous. Plugin hooks may await
        // configuration queries or external work and must not pin a checkout.
        let reuse = first_choice && !self.is_component() && self.wire_shim_context.is_none();
        Ok((readiness, checkout.filter(|_| reuse)))
    }
}

async fn refresh_snapshot(
    state: &AppState,
    route: &mut ResolvedUpstream,
    billing_checkout: Option<crate::db::AdmissionConnection>,
) -> Result<RefreshedRoute, AppError> {
    let expected_revision = route.transport_revision;
    let expected_generation = route.credential_generation;
    let Some((snapshot, checkout)) = state
        .db
        .reload_dispatch_snapshot_with(
            route.account_id,
            expected_revision,
            expected_generation,
            state.config.key_pepper.as_bytes(),
            billing_checkout,
        )
        .await?
    else {
        return Ok((PreparedRouteReadiness::Unavailable, None));
    };
    if snapshot.transport_revision != expected_revision
        || snapshot.credential_generation != expected_generation
        || snapshot.driver != route.driver
        || snapshot.base_url != route.base_url
        || snapshot.config != route.config
    {
        return Ok((PreparedRouteReadiness::Unavailable, None));
    }
    route.transport_revision = snapshot.transport_revision;
    route.credential_generation = snapshot.credential_generation;
    route.driver = snapshot.driver;
    route.base_url = snapshot.base_url;
    route.config = snapshot.config;
    route.credential = snapshot.credential;
    Ok((PreparedRouteReadiness::Ready, checkout))
}

/// Credential expiry at the exact header-application timestamp is a readiness
/// transition, not evidence that the upstream failed. All other local
/// credential errors remain explicit configuration failures.
pub(in crate::api::proxy) fn credential_application_error(
    credential: &UpstreamCredential,
    now: i64,
) -> ProxySendError {
    if credential
        .expires_at()
        .is_some_and(|expires_at| expires_at <= now)
    {
        ProxySendError::CredentialUnavailable
    } else {
        ProxySendError::Credential
    }
}
