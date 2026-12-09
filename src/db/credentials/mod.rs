use super::*;

mod copy;
mod keys;
mod lifecycle;
mod operator_grants;
pub(crate) use operator_grants::OperatorGrantSelector;
mod operator_sessions;
mod service_tokens;

pub(crate) use keys::{
    CloudCredentialProvisioningInput, replace_key_routing_grants_in_transaction,
    validate_key_policy,
};
pub use keys::{CreateKeyInput, ProvisionedCloudCredential};
pub use service_tokens::CreateServiceTokenInput;
pub(crate) use service_tokens::validate_service_scopes;

fn authenticated_key_from_row(
    row: AnyRow,
    value: &str,
    pepper: &[u8],
) -> Result<AuthenticatedKey, AppError> {
    let status: String = row.try_get("status")?;
    let expected: Vec<u8> = row.try_get("secret_hash")?;
    if status != "active" || !crypto::verify_credential(value, pepper, &expected) {
        return Err(AppError::Unauthorized);
    }

    active_key_identity_from_row(row)
}

fn active_key_identity_from_row(row: AnyRow) -> Result<AuthenticatedKey, AppError> {
    let policy_json: String = row.try_get("policy_json")?;
    Ok(AuthenticatedKey {
        key_id: parse_uuid(row.try_get("key_id")?)?,
        tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
        principal_id: parse_uuid(row.try_get("principal_id")?)?,
        account_id: parse_uuid(row.try_get("account_id")?)?,
        alias: row.try_get("alias")?,
        currency: row.try_get("currency")?,
        credential_generation: row.try_get("generation")?,
        policy: serde_json::from_str(&policy_json)
            .map_err(|_| AppError::internal("credentials_mod_authenticated_key_from_row_1"))?,
    })
}
