use serde::Serialize;
use uuid::Uuid;

pub type AccountModels = std::collections::BTreeMap<Uuid, String>;

#[derive(Default, PartialEq)]
pub(super) struct Overrides {
    pub names: AccountModels,
    pub confirmed: std::collections::BTreeSet<Uuid>,
}

impl Overrides {
    pub fn is_custom(&self, id: &Uuid, default: bool) -> bool {
        if self.names.contains_key(id) {
            self.confirmed.contains(id)
        } else {
            default
        }
    }
}

/// One concrete, currently usable provider candidate behind a model route that
/// the credential may use. Callers use it only to derive downstream model
/// capabilities, without exposing provider or route identifiers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantedModelCapabilitySource {
    pub context_window: Option<i64>,
    pub public_model: String,
    pub upstream_model: String,
    pub protocol: String,
    pub driver: String,
    pub config_json: String,
}

#[derive(Clone, Copy, Debug)]
pub struct RouteSelectionOptions {
    /// Exact business endpoint; None preserves the original candidate order.
    pub request_endpoint: Option<&'static str>,
    pub upstream_account_hint: Option<Uuid>,
    /// Exact route/account pair used by the latest completed request for this
    /// model and protocol in the same explicit session when that request ended
    /// in an ambiguous transport 502. This is only a next-request ordering
    /// preference: the candidate remains an authorized fallback.
    pub avoid_route_account: Option<(Uuid, Uuid)>,
    pub selection_seed: Uuid,
}

#[derive(Clone, Debug, Default)]
pub struct ReplaceRouteRoutingInput {
    pub custom_model_confirmed_accounts: Option<Vec<Uuid>>,
    pub upstream_models_by_account: Option<AccountModels>,
    pub tenant_external_id: String,
    pub upstream_account_ids: Vec<Uuid>,
    pub included_provider_group_ids: Vec<Uuid>,
    pub excluded_provider_group_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub route_group_names: Vec<String>,
    pub granted_credential_ids: Vec<Uuid>,
    pub expected_updated_at: i64,
    pub expected_grant_revision: i64,
    pub custom_model_confirmed: bool,
}

#[derive(Clone, Debug)]
pub struct CreateRoutedModelRouteInput {
    pub custom_model_confirmed_accounts: Vec<Uuid>,
    pub upstream_models_by_account: AccountModels,
    pub tenant_external_id: String,
    pub public_model: String,
    pub upstream_model: String,
    pub protocol: String,
    pub priority: i64,
    pub context_window: Option<i64>,
    pub enabled: bool,
    pub upstream_account_ids: Vec<Uuid>,
    pub included_provider_group_ids: Vec<Uuid>,
    pub excluded_provider_group_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub route_group_names: Vec<String>,
    pub granted_credential_ids: Vec<Uuid>,
    pub custom_model_confirmed: bool,
}

/// A fixed-width, keyed digest of an operator-supplied route-create
/// idempotency key. The raw header is deliberately never persisted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteCreateIdempotencyKey([u8; 32]);

impl RouteCreateIdempotencyKey {
    pub const fn from_hmac_sha256(value: [u8; 32]) -> Self {
        Self(value)
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// The ownership semantics of a route-create response.
///
/// Only `Created` and `Reused` are backed by the caller's explicit
/// idempotency claim. `EquivalentUnowned` exists solely to preserve the
/// historical header-less create behaviour; automation must not treat it as
/// proof that it created the route.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RouteCreateDisposition {
    Created,
    Reused,
    EquivalentUnowned,
}

impl RouteCreateDisposition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Reused => "reused",
            Self::EquivalentUnowned => "equivalent_unowned",
        }
    }
}

#[derive(Clone, Debug)]
pub struct CreateRoutedModelRouteResult {
    pub route: crate::provider::ModelRouteView,
    pub routing: RouteRoutingView,
    pub disposition: RouteCreateDisposition,
}

#[derive(Clone, Debug)]
pub struct UpdateRoutedModelRouteInput {
    pub custom_model_confirmed_accounts: Option<Vec<Uuid>>,
    pub upstream_models_by_account: Option<AccountModels>,
    pub tenant_external_id: String,
    pub public_model: String,
    pub upstream_model: String,
    pub protocol: String,
    pub priority: i64,
    pub context_window: Option<i64>,
    pub upstream_account_ids: Vec<Uuid>,
    pub included_provider_group_ids: Vec<Uuid>,
    pub excluded_provider_group_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub route_group_names: Vec<String>,
    pub granted_credential_ids: Vec<Uuid>,
    pub expected_updated_at: i64,
    pub expected_grant_revision: i64,
    pub custom_model_confirmed: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct RouteRoutingView {
    pub custom_model_confirmed_accounts: Vec<Uuid>,
    pub upstream_models_by_account: AccountModels,
    pub route_id: Uuid,
    pub upstream_account_ids: Vec<Uuid>,
    pub included_provider_group_ids: Vec<Uuid>,
    pub excluded_provider_group_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub granted_credential_ids: Vec<Uuid>,
    pub candidate_upstream_account_ids: Vec<Uuid>,
    pub updated_at: i64,
    pub grant_revision: i64,
    pub custom_model_confirmed: bool,
}

#[derive(Clone, Debug)]
pub struct ReplaceCredentialRoutingInput {
    pub tenant_external_id: String,
    pub route_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub expected_grant_revision: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct CredentialRoutingView {
    pub key_id: Uuid,
    pub route_ids: Vec<Uuid>,
    pub route_group_ids: Vec<Uuid>,
    pub effective_route_ids: Vec<Uuid>,
    pub updated_at: i64,
    pub grant_revision: i64,
}
