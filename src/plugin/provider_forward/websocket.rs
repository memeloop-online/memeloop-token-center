use super::*;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WebSocketRule {
    protocol: Protocol,
    beta: String,
    continuation_missing_code: String,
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
}

impl WebSocketRule {
    pub(super) fn compile(&self, provider: &str) -> Result<WebSocketPlan, AppError> {
        let date = self
            .beta
            .strip_prefix("responses_websockets=")
            .ok_or_else(invalid_contribution)?;
        let code = &self.continuation_missing_code;
        if provider != crate::oauth::codex_device::PROVIDER_DRIVER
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
        };
        assert!(rule.compile("other").is_err());
        assert!(rule.compile("openai-codex").is_ok());
        rule.beta.push_str(",another-feature");
        assert!(rule.compile("openai-codex").is_err());
        rule.beta = "responses_websockets=2026-02-06".into();
        rule.continuation_missing_code = "*".into();
        assert!(rule.compile("openai-codex").is_err());
    }
}
