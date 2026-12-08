//! Declarative, host-executed refresh contracts. No guest receives credentials.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ManagedOAuthRefreshRecipe {
    pub id: String,
    pub provider_id: String,
    pub api_version: String,
    pub token_endpoint: String,
    pub client_id: String,
    pub scope: String,
    pub token_encoding: RefreshTokenEncoding,
    pub adapter_state_schema: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RefreshTokenEncoding {
    Form,
}

/// Stored only inside the existing encrypted, generation-bound credential.
/// There is deliberately no API that attaches a package to a live account.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RefreshRecipeBinding {
    pub package_id: String,
    pub package_digest: String,
    pub recipe_id: String,
    pub account_id: Uuid,
}

impl ManagedOAuthRefreshRecipe {
    pub(crate) fn legacy_codex() -> Self {
        Self {
            id: "codex-refresh-v1".into(),
            provider_id: "openai-codex".into(),
            api_version: "managed-oauth-refresh-v1".into(),
            token_endpoint: super::managed::codex::TOKEN_ENDPOINT.into(),
            client_id: "app_EMoamEEZ73f0CkXaXp7hrann".into(),
            scope: "openid profile email".into(),
            token_encoding: RefreshTokenEncoding::Form,
            adapter_state_schema: "openai-codex-oauth-v1".into(),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), AppError> {
        // V1 is the closed native Codex response/state profile. Additional
        // protocols require an explicit host contract, never arbitrary templates.
        let identifier = |s: &str| {
            !s.is_empty()
                && s.len() <= 64
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        let plain = |s: &str| {
            !s.is_empty()
                && s.len() <= 512
                && s.bytes().all(|b| (0x20..=0x7e).contains(&b))
                && !s.contains(['{', '}'])
        };
        if !identifier(&self.id)
            || !identifier(&self.provider_id)
            || self.api_version != "managed-oauth-refresh-v1"
            || self.token_endpoint != super::managed::codex::TOKEN_ENDPOINT
            || self.adapter_state_schema != "openai-codex-oauth-v1"
            || !plain(&self.client_id)
            || !plain(&self.scope)
        {
            return Err(AppError::BadRequest(
                "invalid managed OAuth refresh recipe".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn binding(
    state: Option<&serde_json::Value>,
) -> Result<Option<RefreshRecipeBinding>, AppError> {
    state
        .and_then(|value| value.get("refresh_binding"))
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|_| AppError::Conflict("invalid OAuth refresh package binding".into()))
        })
        .transpose()
}
