// The catalog view expands groups independently of direct assignments. A
// missing direct model must not revive the group's different model.
macro_rules! route_sql {
    ($before:literal, $after:literal) => {
        concat!(
            $before,
            "(SELECT source.* FROM model_route_eligible_upstream_accounts source
              WHERE NOT EXISTS (
                SELECT 1 FROM model_route_upstream_accounts selected
                WHERE selected.tenant_id = source.tenant_id
                  AND selected.model_route_id = source.model_route_id
                  AND selected.upstream_account_id = source.upstream_account_id
                  AND selected.upstream_model <> source.upstream_model
              ))",
            $after
        )
    };
}

pub(super) use route_sql;

mod associations;
mod availability;
pub(crate) use availability::SupplierAvailabilityDecision;
mod catalog_policy;
mod create_idempotency;
pub mod egress;
mod equivalence;
mod grant_revisions;
mod grants;
mod health;
mod input;
mod list;
mod managed_models;
mod resolver;
mod routes;
mod types;

pub use managed_models::ManagedModelRouteSyncResult;

pub use types::{
    CreateRoutedModelRouteInput, CreateRoutedModelRouteResult, CredentialRoutingView,
    GrantedModelCapabilitySource, ReplaceCredentialRoutingInput, ReplaceRouteRoutingInput,
    RouteCreateDisposition, RouteCreateIdempotencyKey, RouteRoutingView, RouteSelectionOptions,
    UpdateRoutedModelRouteInput,
};

pub(in crate::db) use associations::{
    bump_model_route_relation_timestamps, bump_route_group_relation_timestamps,
    ensure_explicit_custom_reservation_bounds, ensure_route_has_eligible_candidate,
};
pub(in crate::db) use catalog_policy::record_group_catalog_evidence;
pub(crate) use grant_revisions::{
    bump_credential_grant_revisions, bump_route_grant_revisions, lock_catalog, lock_endpoints,
    lock_reverse_routes, lock_route,
};
pub(crate) use health::{
    TransientHealthSignal, UpstreamAttemptAdmission, UpstreamFailureKind,
    UpstreamTransportDiagnostic, upstream_probe_heartbeat_interval,
};
