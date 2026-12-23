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
