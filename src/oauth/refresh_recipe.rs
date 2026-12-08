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
/// Only the authorized account control path can attach or replace this binding.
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
            provider_id: super::codex_device::PROVIDER_DRIVER.into(),
            api_version: "managed-oauth-refresh-v1".into(),
            token_endpoint: super::managed::codex::TOKEN_ENDPOINT.into(),
            client_id: "app_EMoamEEZ73f0CkXaXp7hrann".into(),
            scope: "openid profile email".into(),
            token_encoding: RefreshTokenEncoding::Form,
            adapter_state_schema: super::managed::codex::NATIVE_ADAPTER_SCHEMA.into(),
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
            || self.provider_id != super::codex_device::PROVIDER_DRIVER
            || self.api_version != "managed-oauth-refresh-v1"
            || self.token_endpoint != super::managed::codex::TOKEN_ENDPOINT
            || self.adapter_state_schema != super::managed::codex::NATIVE_ADAPTER_SCHEMA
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
            RefreshRecipeBinding::deserialize(value)
                .map_err(|_| AppError::Conflict("invalid OAuth refresh package binding".into()))
        })
        .transpose()
}

/// Prepare a replacement of the existing native credential, with only its
/// host-managed binding changed. Resolve against the same pinned catalog the
/// refresh executor uses; a signed plan must match this account's lifecycle.
pub(crate) fn with_verified_codex_binding(
    catalog: &crate::provider::ProviderCatalog,
    lifecycle_driver: &str,
    stored_refresh_url: &str,
    credential: &crate::provider::UpstreamCredential,
    selected: &RefreshRecipeBinding,
) -> Result<Option<crate::provider::UpstreamCredential>, AppError> {
    use crate::provider::UpstreamCredential;

    super::form_refresh::codex_refresh_token(credential)?;
    let previous = binding(credential.adapter_state())?;
    if previous
        .as_ref()
        .is_some_and(|pin| pin.account_id != selected.account_id)
    {
        return Err(AppError::Conflict(
            "OAuth refresh package account does not match".into(),
        ));
    }
    let mut replacement = credential.clone();
    let UpstreamCredential::OAuth {
        adapter_state: Some(serde_json::Value::Object(state)),
        ..
    } = &mut replacement
    else {
        return Err(AppError::BadRequest(
            "OpenAI Codex OAuth credential is invalid".into(),
        ));
    };
    state.insert(
        "refresh_binding".into(),
        serde_json::to_value(selected)
            .map_err(|_| AppError::internal("encode_oauth_refresh_recipe_binding"))?,
    );
    super::adapter::resolve_bound_refresh_for_credential(
        catalog,
        lifecycle_driver,
        stored_refresh_url,
        &replacement,
        selected.account_id,
        super::codex_device::PROVIDER_DRIVER,
    )?
    .ok_or_else(|| AppError::Conflict("OAuth refresh package binding is unavailable".into()))?;
    Ok((previous.as_ref() != Some(selected)).then_some(replacement))
}

pub(crate) fn reject_supplied_codex_binding(
    credential: &crate::provider::UpstreamCredential,
) -> Result<(), AppError> {
    if credential
        .adapter_state()
        .is_some_and(|state| state.get("refresh_binding").is_some())
    {
        return Err(AppError::BadRequest(
            "OAuth refresh binding is managed by the host".into(),
        ));
    }
    Ok(())
}

/// A device reauthorization has proven the upstream account identity. Keep
/// the binding from the locked current credential, never from the replacement.
pub(crate) fn preserve_codex_reauthorization_binding(
    account_id: Uuid,
    current: &crate::provider::UpstreamCredential,
    mut replacement: crate::provider::UpstreamCredential,
    native_lifecycle: bool,
) -> Result<crate::provider::UpstreamCredential, AppError> {
    use super::managed::codex::account_header_value;
    use crate::provider::UpstreamCredential;

    reject_supplied_codex_binding(&replacement)?;
    let current_state = current.adapter_state();
    let Some(binding) = binding(current_state)? else {
        return Ok(replacement);
    };
    if !native_lifecycle
        || binding.account_id != account_id
        || account_header_value(current)? != account_header_value(&replacement)?
    {
        return Err(AppError::Conflict(
            "OAuth reauthorization must retain the bound OpenAI account and lifecycle".into(),
        ));
    }
    let UpstreamCredential::OAuth {
        adapter_state: Some(serde_json::Value::Object(state)),
        ..
    } = &mut replacement
    else {
        return Err(AppError::Conflict(
            "OAuth reauthorization could not retain the refresh binding".into(),
        ));
    };
    let value = current_state
        .and_then(|state| state.get("refresh_binding"))
        .ok_or_else(|| AppError::internal("missing_codex_reauthorization_binding"))?;
    state.insert("refresh_binding".into(), value.clone());
    Ok(replacement)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{ProviderCatalog, UpstreamCredential};
    use serde_json::json;

    #[test]
    fn closed_form_recipe_rejects_templates_headers_and_other_protocols() {
        let valid = ManagedOAuthRefreshRecipe::legacy_codex();
        valid.validate().unwrap();
        for key in ["headers", "body_template", "client_secret", "pkce"] {
            let mut value = serde_json::to_value(&valid).unwrap();
            value[key] = json!("not a host contract");
            assert!(serde_json::from_value::<ManagedOAuthRefreshRecipe>(value).is_err());
        }
        for (key, value) in [
            ("provider_id", "kimi-oauth"),
            ("token_endpoint", "https://other.invalid/oauth/token"),
            ("scope", "${refresh_token}"),
            ("adapter_state_schema", "unknown"),
        ] {
            let mut encoded = serde_json::to_value(&valid).unwrap();
            encoded[key] = json!(value);
            assert!(
                serde_json::from_value::<ManagedOAuthRefreshRecipe>(encoded)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
    }

    #[test]
    fn bound_refresh_never_falls_back_when_package_is_missing_or_binding_is_malformed() {
        let account_id = Uuid::new_v4();
        let mut credential = UpstreamCredential::OAuth {
            access_token: "synthetic-access".into(),
            refresh_token: Some("synthetic-refresh".into()),
            expires_at: Some(1),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            adapter_state: Some(
                json!({"schema":"openai-codex-oauth-v1", "account_id":"synthetic-provider-account",
                "refresh_binding": {"package_id":"synthetic-codex", "package_digest":format!("sha256:{}", "a".repeat(64)), "recipe_id":"codex-refresh-v1", "account_id":account_id}}),
            ),
            proxy_url: None,
            proxy_network_scope: None,
        };
        let catalog = ProviderCatalog::builtins();
        let resolve = |credential: &UpstreamCredential| {
            super::super::adapter::resolve_bound_refresh_for_credential(
                &catalog,
                "openai-codex",
                super::super::managed::codex::TOKEN_ENDPOINT,
                credential,
                account_id,
                "openai-codex",
            )
        };
        assert!(
            resolve(&credential).is_err(),
            "native driver must not rescue a missing signed binding"
        );
        let mut foreign = credential.clone();
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut foreign
        {
            state["schema"] = json!("foreign-oauth-v1");
        }
        assert!(
            super::super::adapter::resolve_bound_refresh_for_credential(
                &catalog,
                "external-oauth",
                "https://external.invalid/token",
                &foreign,
                account_id,
                "external-provider",
            )
            .unwrap()
            .is_none()
        );
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut credential
        {
            state["refresh_binding"] = json!({"package_id":"malformed"});
        }
        assert!(resolve(&credential).is_err());
        if let UpstreamCredential::OAuth {
            adapter_state: Some(state),
            ..
        } = &mut credential
        {
            state.as_object_mut().unwrap().remove("refresh_binding");
        }
        assert!(resolve(&credential).unwrap().is_none());
    }
}
