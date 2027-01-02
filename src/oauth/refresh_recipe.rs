//! Declarative, host-executed refresh contracts. No guest receives credentials.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;

pub(crate) const BINDING_KEY: &str = "refresh_binding";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ManagedOAuthRefreshRecipe {
    pub id: String,
    pub provider_id: String,
    pub api_version: String,
    pub token_endpoint: String,
    pub client_id: String,
    #[serde(
        default,
        deserialize_with = "deserialize_scope",
        skip_serializing_if = "Option::is_none"
    )]
    pub scope: Option<String>,
    pub token_encoding: RefreshTokenEncoding,
    pub adapter_state_schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_login: Option<Box<DeviceLoginRecipe>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeviceLoginRecipe {
    pub issuer: String,
    pub user_code: String,
    pub device_token: String,
    pub verification_url: String,
    pub redirect_uri: String,
    pub jwks: String,
    pub pending_statuses: Vec<u16>,
    pub device_id_field: String,
    pub user_code_field: String,
    pub user_code_alias: String,
    pub account_pointer: String,
}

impl DeviceLoginRecipe {
    fn valid(&self, endpoint: &str) -> bool {
        let Ok(token) = url::Url::parse(endpoint) else {
            return false;
        };
        // Keep the native origin trust boundary, including browser destinations.
        self.issuer == token.origin().ascii_serialization()
            && [
                &self.user_code,
                &self.device_token,
                &self.verification_url,
                &self.redirect_uri,
                &self.jwks,
            ]
            .into_iter()
            .all(|value| {
                url::Url::parse(value).is_ok_and(|url| {
                    url.origin() == token.origin()
                        && url.as_str() == value.as_str()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                })
            })
            && !self.pending_statuses.is_empty()
            && self
                .pending_statuses
                .iter()
                .all(|status| (400..500).contains(status))
            && [
                &self.device_id_field,
                &self.user_code_field,
                &self.user_code_alias,
            ]
            .into_iter()
            .all(|field| {
                !field.is_empty()
                    && field.len() <= 64
                    && field
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
            && self.device_id_field != self.user_code_field
            && self.device_id_field != self.user_code_alias
            && self.account_pointer.starts_with('/')
            && self.account_pointer.len() <= 512
            && !self.account_pointer.chars().any(char::is_control)
    }
}

fn deserialize_scope<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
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
    #[cfg(test)]
    pub(crate) fn codex_fixture() -> Self {
        Self {
            id: "codex-refresh-v1".into(),
            provider_id: super::codex_device::PROVIDER_DRIVER.into(),
            api_version: "managed-oauth-refresh-v1".into(),
            token_endpoint: super::managed::codex::TOKEN_ENDPOINT.into(),
            client_id: "app_EMoamEEZ73f0CkXaXp7hrann".into(),
            scope: Some("openid profile email".into()),
            token_encoding: RefreshTokenEncoding::Form,
            adapter_state_schema: super::managed::codex::NATIVE_ADAPTER_SCHEMA.into(),
            device_login: None,
        }
    }

    pub(crate) fn profile(&self) -> Option<NativeRefreshProfile> {
        NativeRefreshProfile::provider(&self.provider_id)
    }

    pub(crate) fn validate_for_package(
        &self,
        forward_provider: Option<&str>,
    ) -> Result<(), AppError> {
        self.validate()?;
        if self.profile() == Some(NativeRefreshProfile::Kimi)
            && forward_provider != Some(self.provider_id.as_str())
        {
            return Err(AppError::BadRequest(
                "managed Kimi refresh requires a Kimi forwarding header profile in the same package"
                    .into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<(), AppError> {
        // Native endpoints and state profiles are closed. The package only
        // supplies approved wire metadata, never a template for its secrets.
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
        let valid_profile = self.profile().is_some_and(|profile| {
            self.token_endpoint == profile.endpoint()
                && self.adapter_state_schema == profile.schema()
                && match profile {
                    NativeRefreshProfile::Codex => {
                        self.scope.as_deref().is_some_and(plain)
                            && self
                                .device_login
                                .as_ref()
                                .is_none_or(|login| login.valid(&self.token_endpoint))
                    }
                    NativeRefreshProfile::Kimi => {
                        self.scope.is_none() && self.device_login.is_none()
                    }
                }
        });
        if !identifier(&self.id)
            || self.api_version != "managed-oauth-refresh-v1"
            || !plain(&self.client_id)
            || !valid_profile
        {
            return Err(AppError::BadRequest(
                "invalid managed OAuth refresh recipe".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NativeRefreshProfile {
    Codex,
    Kimi,
}

impl NativeRefreshProfile {
    pub(crate) fn provider(value: &str) -> Option<Self> {
        match value {
            super::codex_device::PROVIDER_DRIVER => Some(Self::Codex),
            super::managed::kimi::PROVIDER_DRIVER => Some(Self::Kimi),
            _ => None,
        }
    }

    pub(crate) fn from_credential(
        credential: &crate::provider::UpstreamCredential,
    ) -> Option<Self> {
        match credential.adapter_state()?.get("schema")?.as_str()? {
            super::managed::codex::NATIVE_ADAPTER_SCHEMA => Some(Self::Codex),
            super::managed::kimi::SCHEMA => Some(Self::Kimi),
            _ => None,
        }
    }

    pub(crate) fn schema(self) -> &'static str {
        match self {
            Self::Codex => super::managed::codex::NATIVE_ADAPTER_SCHEMA,
            Self::Kimi => super::managed::kimi::SCHEMA,
        }
    }

    pub(crate) fn endpoint(self) -> &'static str {
        match self {
            Self::Codex => super::managed::codex::TOKEN_ENDPOINT,
            Self::Kimi => super::managed::kimi::TOKEN_ENDPOINT,
        }
    }

    pub(crate) fn supports_lifecycle(self, lifecycle: &str) -> bool {
        match self {
            Self::Codex => matches!(
                lifecycle,
                super::codex_device::PROVIDER_DRIVER | super::codex_device::OAUTH_DRIVER
            ),
            Self::Kimi => lifecycle == super::kimi_device::OAUTH_DRIVER,
        }
    }

    fn validate_credential(
        self,
        credential: &crate::provider::UpstreamCredential,
    ) -> Result<(), AppError> {
        match self {
            Self::Codex => super::form_refresh::codex_refresh_token(credential).map(|_| ()),
            Self::Kimi => {
                super::managed::kimi::validate_credential(credential)?;
                if super::managed::kimi::account_device_id(credential).is_none() {
                    return Err(AppError::Conflict(
                        "Kimi refresh binding requires an authorized account device".into(),
                    ));
                }
                Ok(())
            }
        }
    }
}

pub(crate) fn binding(
    state: Option<&serde_json::Value>,
) -> Result<Option<RefreshRecipeBinding>, AppError> {
    state
        .and_then(|value| value.get(BINDING_KEY))
        .map(|value| {
            RefreshRecipeBinding::deserialize(value)
                .map_err(|_| AppError::Conflict("invalid OAuth refresh package binding".into()))
        })
        .transpose()
}

/// Adopt only unbound credentials. Existing grants are never retargeted,
/// including when an operator upgrades or uninstalls the device package.
pub(crate) fn adopt_device_recipe(
    catalog: &crate::provider::ProviderCatalog,
    account_id: Uuid,
    provider: &str,
    lifecycle: &str,
    refresh_url: &str,
    credential: &crate::provider::UpstreamCredential,
) -> Result<Option<crate::provider::UpstreamCredential>, AppError> {
    if binding(credential.adapter_state())?.is_some() {
        return Ok(None);
    }
    let (recipe, package, digest) = catalog.device_recipe(provider)?;
    let profile = recipe.profile().ok_or_else(|| {
        AppError::Conflict("OAuth device account requires a supported refresh profile".into())
    })?;
    with_verified_binding(
        catalog,
        profile,
        &recipe.provider_id,
        lifecycle,
        refresh_url,
        credential,
        &RefreshRecipeBinding {
            account_id,
            package_id: package.to_owned(),
            package_digest: digest.to_owned(),
            recipe_id: recipe.id.clone(),
        },
    )
}

/// Prepare a replacement of the existing native credential, with only its
/// host-managed binding changed. Resolve against the same pinned catalog the
/// refresh executor uses; a signed plan must match this account's lifecycle.
pub(crate) fn with_verified_binding(
    catalog: &crate::provider::ProviderCatalog,
    profile: NativeRefreshProfile,
    provider_driver: &str,
    lifecycle_driver: &str,
    stored_refresh_url: &str,
    credential: &crate::provider::UpstreamCredential,
    selected: &RefreshRecipeBinding,
) -> Result<Option<crate::provider::UpstreamCredential>, AppError> {
    use crate::provider::UpstreamCredential;

    profile.validate_credential(credential)?;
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
            "native OAuth credential is invalid".into(),
        ));
    };
    state.insert(
        BINDING_KEY.into(),
        serde_json::to_value(selected)
            .map_err(|_| AppError::internal("encode_oauth_refresh_recipe_binding"))?,
    );
    super::adapter::resolve_bound_refresh_for_credential(
        catalog,
        lifecycle_driver,
        stored_refresh_url,
        &replacement,
        selected.account_id,
        provider_driver,
    )?
    .ok_or_else(|| AppError::Conflict("OAuth refresh package binding is unavailable".into()))?;
    Ok((previous.as_ref() != Some(selected)).then_some(replacement))
}

pub(crate) fn reject_supplied_binding(
    credential: &crate::provider::UpstreamCredential,
) -> Result<(), AppError> {
    if credential
        .adapter_state()
        .is_some_and(|state| state.get(BINDING_KEY).is_some())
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

    reject_supplied_binding(&replacement)?;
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
        .and_then(|state| state.get(BINDING_KEY))
        .ok_or_else(|| AppError::internal("missing_codex_reauthorization_binding"))?;
    state.insert(BINDING_KEY.into(), value.clone());
    Ok(replacement)
}

/// Retain the approved package when an already authorized native Kimi
/// replacement proves the same account, lifecycle and local device slot.
pub(crate) fn preserve_kimi_refresh_binding(
    account_id: Uuid,
    current: &crate::provider::UpstreamCredential,
    mut replacement: crate::provider::UpstreamCredential,
    native_lifecycle: bool,
) -> Result<crate::provider::UpstreamCredential, AppError> {
    use crate::provider::UpstreamCredential;

    reject_supplied_binding(&replacement)?;
    let Some(pin) = binding(current.adapter_state())? else {
        return Ok(replacement);
    };
    let current_device = super::managed::kimi::account_device_id(current);
    if !native_lifecycle
        || pin.account_id != account_id
        || current_device.is_none()
        || current_device != super::managed::kimi::account_device_id(&replacement)
    {
        return Err(AppError::Conflict(
            "Kimi credential replacement must retain the bound account and device".into(),
        ));
    }
    let UpstreamCredential::OAuth {
        adapter_state: Some(serde_json::Value::Object(state)),
        ..
    } = &mut replacement
    else {
        return Err(AppError::Conflict(
            "Kimi refresh binding could not be retained".into(),
        ));
    };
    state.insert(
        BINDING_KEY.into(),
        serde_json::to_value(pin).map_err(|_| AppError::internal("encode_kimi_refresh_binding"))?,
    );
    Ok(replacement)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{ProviderCatalog, UpstreamCredential};
    use serde_json::json;

    #[test]
    fn device_recipe_rejects_redirects_and_ambiguous_poll_fields() {
        let mut catalog = ProviderCatalog::builtins();
        catalog.install_device_fixture();
        let (recipe, _, _) = catalog.device_recipe("openai-codex").unwrap();
        let mut changed = recipe.clone();
        let login = changed.device_login.as_mut().unwrap();
        for invalid in [
            "https://other.invalid/device",
            "https://user@auth.openai.com/device",
            "https://auth.openai.com/device?redirect=foreign",
        ] {
            login.verification_url = invalid.into();
            assert!(!login.valid(&changed.token_endpoint));
        }
        login.verification_url = recipe
            .device_login
            .as_ref()
            .unwrap()
            .verification_url
            .clone();
        login.device_id_field.clone_from(&login.user_code_field);
        assert!(changed.validate().is_err());
    }

    #[test]
    fn closed_form_recipe_rejects_templates_headers_and_other_protocols() {
        let valid = ManagedOAuthRefreshRecipe::codex_fixture();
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
        let adopt = |catalog: &ProviderCatalog, credential: &UpstreamCredential| {
            adopt_device_recipe(
                catalog,
                account_id,
                super::super::codex_device::PROVIDER_DRIVER,
                "openai_codex_device",
                super::super::managed::codex::TOKEN_ENDPOINT,
                credential,
            )
        };
        assert!(adopt(&catalog, &credential).is_err());
        let mut approved = catalog.clone();
        approved.install_device_fixture();
        let migrated = adopt(&approved, &credential).unwrap().unwrap();
        let pin = binding(migrated.adapter_state()).unwrap().unwrap();
        assert_eq!(pin.account_id, account_id);
        assert!(binding(credential.adapter_state()).unwrap().is_none());
        assert!(adopt(&approved, &migrated).unwrap().is_none());
        assert!(resolve(&migrated).is_err());
    }
}
