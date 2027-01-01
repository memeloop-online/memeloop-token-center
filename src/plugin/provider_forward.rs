//! Signed request metadata plans. HTTP bodies and credentials stay with the host.
use std::collections::BTreeMap;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::AppError;

pub(crate) const CONFIG_KEY: &str = "provider_forward";
pub(crate) mod model;
pub(crate) mod retry;
mod websocket;
pub(crate) use websocket::{WebSocketControl, WebSocketPlan};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderForwardContribution {
    pub(crate) provider_id: String,
    api_version: ForwardVersion,
    method: ForwardMethod,
    decision: ForwardDecision,
    path: ForwardPath,
    headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_rules: Option<RequestRules>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    concurrency_refusal: Option<ConcurrencyRefusalMatcher>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quota_windows: Option<QuotaWindows>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model_catalog: Option<Vec<model::CatalogEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_refusal: Option<retry::RetryRefusal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    websocket: Option<websocket::WebSocketRule>,
}

/// Signed mapping for an amount-based read. Selectors are direct response
/// members only; the package never receives the payload or controls transport.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QuotaWindows {
    pub(crate) summary: String,
    pub(crate) windows: String,
    pub(crate) detail: String,
    pub(crate) summary_seconds: i64,
    pub(crate) duration_unit_seconds: i64,
    pub(crate) account_wide_totals: bool,
    pub(crate) total_labels: Vec<String>,
    pub(crate) calendar_month_labels: Vec<String>,
}

impl QuotaWindows {
    fn validate(&self) -> Result<(), AppError> {
        let mut labels = std::collections::BTreeSet::new();
        if self.summary == self.windows
            || [&self.summary, &self.windows, &self.detail]
                .iter()
                .any(|key| {
                    key.is_empty() || !key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                })
            || self.summary_seconds <= 0
            || self.duration_unit_seconds <= 0
            || self
                .total_labels
                .iter()
                .chain(&self.calendar_month_labels)
                .any(|label| {
                    label.is_empty()
                        || label.trim() != label
                        || label.chars().any(char::is_control)
                        || !labels.insert(label.to_ascii_lowercase())
                })
        {
            return Err(invalid_contribution());
        }
        Ok(())
    }
}

/// Operations are evaluated locally against the already-owned wire tree.
/// Neither arbitrary JSON pointers nor replacement payloads are accepted.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RequestRules {
    OmitResponseOptions {
        fields: Vec<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        omit_reasoning_content: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        omit_indexed_reasoning_refs: bool,
    },
    RepairChatHistory {
        infer_unique_tool_id: bool,
        reuse_previous_reasoning: bool,
        model_aliases: BTreeMap<String, String>,
    },
}

impl RequestRules {
    pub(crate) fn prepare_replay(&self, body: &mut serde_json::Map<String, Value>) {
        let Self::OmitResponseOptions {
            omit_reasoning_content,
            omit_indexed_reasoning_refs,
            ..
        } = *self
        else {
            return;
        };
        if !omit_reasoning_content && !omit_indexed_reasoning_refs {
            return;
        }
        let Some(Value::Array(items)) = body.get_mut("input") else {
            return;
        };
        items.retain_mut(|value| {
            let Some(item) = value.as_object_mut() else {
                return true;
            };
            if item.get("type").and_then(Value::as_str) != Some("reasoning") {
                return true;
            }
            // An indexed response handle is meaningful only to its issuing provider.
            if omit_indexed_reasoning_refs
                && let Some((id, index)) = item
                    .get("encrypted_content")
                    .and_then(Value::as_str)
                    .and_then(|s| s.rsplit_once('-'))
                && id.len() == uuid::fmt::Hyphenated::LENGTH
                && uuid::Uuid::try_parse(id).is_ok()
                && !index.is_empty()
                && index.bytes().all(|b| b.is_ascii_digit())
            {
                return false;
            }
            if omit_reasoning_content
                && matches!(item.get("content"), Some(Value::Array(parts)) if !parts.is_empty())
            {
                item.remove("content");
            }
            true
        });
    }

    fn validate(&self, provider: &str) -> Result<(), AppError> {
        match self {
            Self::OmitResponseOptions { fields, .. }
                if provider == crate::oauth::codex_device::PROVIDER_DRIVER
                    && !fields.is_empty()
                    && fields.iter().enumerate().all(|(i, key)| {
                        matches!(
                            key.as_str(),
                            "temperature"
                                | "top_p"
                                | "truncation"
                                | "context_management"
                                | "generate"
                                | "prompt_cache_retention"
                                | "prompt_cache_options"
                                | "stream_options"
                        ) && !fields[..i].contains(key)
                    }) =>
            {
                Ok(())
            }
            Self::RepairChatHistory { model_aliases, .. }
                if provider == crate::oauth::managed::kimi::PROVIDER_DRIVER =>
            {
                model::validate(model_aliases)
            }
            _ => Err(invalid_contribution()),
        }
    }
}

/// Match only decoded fields from the host's complete bounded error envelope.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConcurrencyRefusalMatcher {
    #[serde(rename = "type")]
    kind: String,
    message: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SupplierErrorEvidence {
    Unknown,
    ConcurrencyRefused,
}

impl ConcurrencyRefusalMatcher {
    fn validate(&self) -> Result<(), AppError> {
        let literal = |value: &str, limit| {
            !value.is_empty()
                && value.len() <= limit
                && value == value.trim()
                && value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
        };
        if !literal(&self.kind, 64) || !literal(&self.message, 256) {
            return Err(invalid_contribution());
        }
        Ok(())
    }

    pub(crate) fn evidence(&self, kind: &str, message: &str) -> SupplierErrorEvidence {
        if self.kind == kind && self.message == message {
            SupplierErrorEvidence::ConcurrencyRefused
        } else {
            SupplierErrorEvidence::Unknown
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
enum ForwardVersion {
    #[serde(rename = "provider-forward-v1")]
    V1,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ForwardMethod {
    Post,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ForwardDecision {
    Forward,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ForwardPath {
    Host,
}

#[derive(Clone)]
pub(crate) struct ProviderForwardPlan {
    #[cfg(all(test, feature = "experimental-plugin-revisions"))]
    pub(crate) preparations: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    method: ForwardMethod,
    decision: ForwardDecision,
    path: ForwardPath,
    headers: HeaderMap,
    account_identity_header: Option<&'static str>,
    pub(crate) request_rules: Option<RequestRules>,
    pub(crate) quota_windows: Option<QuotaWindows>,
    pub(crate) model_catalog: Option<std::sync::Arc<[model::CatalogEntry]>>,
    websocket: Option<WebSocketPlan>,
    concurrency_refusal: Option<ConcurrencyRefusalMatcher>,
    pub(crate) retry_refusal: Option<retry::RetryRefusal>,
}

#[derive(Clone, Copy)]
pub(crate) struct ForwardRequestMetadata {
    pub(crate) method: ForwardMethod,
    /// Already selected and validated by the existing host protocol planner.
    pub(crate) path: &'static str,
}

pub(crate) struct ForwardRequest<'a> {
    pub(crate) websocket: Option<&'a WebSocketPlan>,
    pub(crate) path: &'static str,
    pub(crate) headers: &'a HeaderMap,
}

impl ProviderForwardContribution {
    pub(crate) fn compile(&self) -> Result<ProviderForwardPlan, AppError> {
        let ForwardVersion::V1 = self.api_version;
        if !super::safe_plugin_token(&self.provider_id, super::MAX_PLUGIN_ID_BYTES) {
            return Err(invalid_contribution());
        }
        // Existing provider header limits apply. The signed manifest defines
        // the exact static header set; transport and credential headers stay
        // exclusively with the host.
        super::validate_provider_headers(&self.headers, true)
            .map_err(|_| invalid_contribution())?;
        let mut headers = HeaderMap::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid_contribution())?;
            if headers.contains_key(&name) {
                return Err(invalid_contribution());
            }
            headers.insert(
                name,
                HeaderValue::from_str(value).map_err(|_| invalid_contribution())?,
            );
        }
        let native_kimi = self.provider_id == crate::oauth::managed::kimi::PROVIDER_DRIVER;
        if let Some(entries) = &self.model_catalog {
            if !native_kimi {
                return Err(invalid_contribution());
            }
            model::validate_catalog(entries)?;
        }
        if let Some(mapping) = &self.quota_windows {
            if !native_kimi {
                return Err(invalid_contribution());
            }
            mapping.validate()?;
        }
        if let Some(rules) = &self.request_rules {
            rules.validate(&self.provider_id)?;
        }
        // Codex HTTP and WebSocket requests share a host-owned wire identity.
        if self.provider_id == crate::oauth::codex_device::PROVIDER_DRIVER && !headers.is_empty() {
            return Err(invalid_contribution());
        }
        if let Some(matcher) = &self.concurrency_refusal {
            if !native_kimi {
                return Err(invalid_contribution());
            }
            matcher.validate()?;
        }
        if let Some(rule) = &self.retry_refusal {
            rule.validate(&self.provider_id)?;
        }
        let plan = ProviderForwardPlan {
            #[cfg(all(test, feature = "experimental-plugin-revisions"))]
            preparations: Default::default(),
            method: self.method,
            decision: self.decision,
            path: self.path,
            headers,
            request_rules: self.request_rules.clone(),
            quota_windows: self.quota_windows.clone(),
            model_catalog: self.model_catalog.as_deref().map(Into::into),
            account_identity_header: native_kimi
                .then_some(crate::oauth::managed::kimi::DEVICE_ID_HEADER),
            concurrency_refusal: self.concurrency_refusal.clone(),
            retry_refusal: self.retry_refusal.clone(),
            websocket: self
                .websocket
                .as_ref()
                .map(|rule| rule.compile(&self.provider_id))
                .transpose()?,
        };
        plan.validate_header_ownership()?;
        Ok(plan)
    }
}

impl ProviderForwardPlan {
    pub(crate) fn approved_static_headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) fn concurrency_refusal(&self) -> Option<&ConcurrencyRefusalMatcher> {
        self.concurrency_refusal.as_ref()
    }

    fn validate_header_ownership(&self) -> Result<(), AppError> {
        if self.headers.keys().any(|name| {
            let name = name.as_str();
            self.account_identity_header == Some(name)
                || super::forbidden_plugin_transport_header(name)
                || crate::api::anthropic::owns_request_header(name)
                || super::ClientHeaders::reserved(name)
                || matches!(
                    name,
                    "accept"
                        | "accept-encoding"
                        | "content-type"
                        | "content-encoding"
                        | "expect"
                        | "range"
                        | "content-range"
                        | "api-key"
                        | "x-auth-token"
                )
        }) {
            return Err(invalid_contribution());
        }
        Ok(())
    }

    pub(crate) fn prepare(
        &self,
        request: ForwardRequestMetadata,
    ) -> Result<ForwardRequest<'_>, AppError> {
        if request.method != self.method {
            return Err(AppError::Conflict(
                "provider forwarding method no longer matches".into(),
            ));
        }
        self.validate_header_ownership()?;
        #[cfg(all(test, feature = "experimental-plugin-revisions"))]
        self.preparations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match (self.decision, self.path) {
            (ForwardDecision::Forward, ForwardPath::Host) => Ok(ForwardRequest {
                websocket: self.websocket.as_ref(),
                path: request.path,
                headers: &self.headers,
            }),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ForwardBinding<'a> {
    pub(crate) package_id: &'a str,
    pub(crate) package_digest: &'a str,
}

impl<'a> ForwardBinding<'a> {
    pub(crate) fn from_config(config: &'a Value) -> Result<Option<Self>, AppError> {
        Self::from_key(config, CONFIG_KEY)
    }

    pub(crate) fn from_key(config: &'a Value, key: &str) -> Result<Option<Self>, AppError> {
        config
            .get(key)
            .filter(|value| !value.is_null())
            .map(|value| {
                Self::deserialize(value)
                    .map_err(|_| AppError::BadRequest("invalid provider package binding".into()))
            })
            .transpose()
    }
}

#[test]
fn replay_omission_matches_the_signed_manifest_schema() {
    let schema: Value =
        serde_json::from_str(include_str!("../../schemas/plugin-manifest.schema.json")).unwrap();
    let manifest = serde_json::json!({
        "id":"codex-provider","version":"1.4.1","wit_version":"0.2.0","wasm":null,
        "contributions":{"provider_forward":{
            "provider_id":"openai-codex","api_version":"provider-forward-v1",
            "method":"post","decision":"forward","path":"host","headers":{},
            "request_rules":{"operation":"omit_response_options","fields":["temperature"],
                "omit_reasoning_content":true,"omit_indexed_reasoning_refs":true}
        }}
    });
    crate::schema::validate_instance(&schema, &manifest).unwrap();
    let plan = serde_json::from_value::<ProviderForwardContribution>(
        manifest["contributions"]["provider_forward"].clone(),
    )
    .unwrap()
    .compile()
    .unwrap();
    assert!(matches!(
        plan.request_rules,
        Some(RequestRules::OmitResponseOptions {
            omit_reasoning_content: true,
            ..
        })
    ));
}

#[test]
fn signed_operations_cannot_target_unrelated_providers_or_protected_fields() {
    let compile = |provider: &str, fields: Value| {
        serde_json::from_value::<ProviderForwardContribution>(serde_json::json!({
            "provider_id": provider, "api_version": "provider-forward-v1", "method":"post",
            "decision":"forward","path":"host","headers":{},
            "request_rules":{"operation":"omit_response_options","fields":fields}
        }))
        .unwrap()
        .compile()
    };
    assert!(compile("openai-codex", serde_json::json!(["temperature"])).is_ok());
    assert!(compile("kimi-oauth", serde_json::json!(["temperature"])).is_err());
    for fields in [
        serde_json::json!([]),
        serde_json::json!(["input"]),
        serde_json::json!(["temperature", "temperature"]),
    ] {
        assert!(compile("openai-codex", fields).is_err());
    }
}

fn invalid_contribution() -> AppError {
    AppError::BadRequest("invalid provider forwarding contribution".into())
}
