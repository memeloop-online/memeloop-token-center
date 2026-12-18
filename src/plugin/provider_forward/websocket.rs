use super::*;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WebSocketRule {
    protocol: Protocol,
    beta: String,
    continuation_missing_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control: Option<WebSocketControl>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct WebSocketControl {
    pub(crate) request: String,
    pub(crate) mode: String,
    pub(crate) accepted: String,
    pub(crate) failed: String,
}

impl WebSocketControl {
    fn valid(&self) -> bool {
        // The Responses sanitizer intentionally drops opaque provider metadata.
        // A signed acknowledgement must be deliverable through that boundary.
        if [&self.accepted, &self.failed].iter().any(|name| {
            name.strip_prefix("response.")
                .is_none_or(|suffix| suffix.is_empty())
        }) {
            return false;
        }
        let events = [&self.request, &self.accepted, &self.failed];
        events.iter().enumerate().all(|(i, name)| {
            !events[..i].contains(name)
                && !matches!(
                    name.as_str(),
                    "response.create"
                        | "response.cancel"
                        | "response.created"
                        | "response.completed"
                        | "response.failed"
                        | "response.incomplete"
                        | "response.error"
                        | "error"
                )
        }) && events.into_iter().chain([&self.mode]).all(|name| {
            (1..=64).contains(&name.len())
                && name.as_bytes()[0].is_ascii_lowercase()
                && name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.')
                })
        })
    }

    pub(crate) fn acknowledgement(&self, event: &serde_json::Value) -> Option<bool> {
        let kind = event.get("type")?.as_str()?;
        if kind == self.accepted {
            Some(true)
        } else if kind == self.failed {
            Some(false)
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
enum Protocol {
    #[serde(rename = "responses-v2")]
    ResponsesV2,
}

#[derive(Clone, PartialEq)]
pub(crate) struct WebSocketPlan {
    pub(crate) beta: HeaderValue,
    pub(crate) continuation_missing_code: Arc<str>,
    pub(crate) control: Option<Arc<WebSocketControl>>,
}

impl WebSocketRule {
    pub(super) fn compile(&self, provider: &str) -> Result<WebSocketPlan, AppError> {
        let date = self
            .beta
            .strip_prefix("responses_websockets=")
            .ok_or_else(invalid_contribution)?;
        let code = &self.continuation_missing_code;
        if provider != crate::oauth::codex_device::PROVIDER_DRIVER
            || self
                .control
                .as_ref()
                .is_some_and(|control| !control.valid())
            || date.len() != 10
            || !date.bytes().enumerate().all(|(index, b)| match index {
                4 | 7 => b == b'-',
                _ => b.is_ascii_digit(),
            })
            || !(1..=64).contains(&code.len())
            || !code
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(invalid_contribution());
        }
        Ok(WebSocketPlan {
            beta: HeaderValue::from_str(&self.beta).map_err(|_| invalid_contribution())?,
            continuation_missing_code: Arc::from(code.as_str()),
            control: self.control.clone().map(Arc::new),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn websocket_rule_restricts_provider_and_handshake_metadata() {
        let mut rule = WebSocketRule {
            protocol: Protocol::ResponsesV2,
            beta: "responses_websockets=2026-02-06".into(),
            continuation_missing_code: "unknown_turn".into(),
            control: None,
        };
        assert!(rule.compile("other").is_err());
        assert!(rule.compile("openai-codex").is_ok());
        rule.control = Some(WebSocketControl {
            request: "task.stop".into(),
            mode: "discard".into(),
            accepted: "response.task.stopped".into(),
            failed: "response.task.rejected".into(),
        });
        assert!(rule.compile("openai-codex").is_ok());
        rule.control.as_mut().unwrap().failed = "task.rejected".into();
        assert!(rule.compile("openai-codex").is_err());
        rule.control.as_mut().unwrap().failed = "response.completed".into();
        assert!(rule.compile("openai-codex").is_err());
        rule.control = None;
        rule.beta.push_str(",another-feature");
        assert!(rule.compile("openai-codex").is_err());
        rule.beta = "responses_websockets=2026-02-06".into();
        rule.continuation_missing_code = "*".into();
        assert!(rule.compile("openai-codex").is_err());
    }
}
