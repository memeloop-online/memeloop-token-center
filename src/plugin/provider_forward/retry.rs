//! Signed literals supply evidence only. The host owns protocol boundaries,
//! bounded inspection, revision checks, delay and the one-shot replay budget.
use super::*;
use crate::supplier_error::SafeReason;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetryRefusal {
    bad_request_types: Vec<String>,
    capacity_codes: Vec<String>,
    rate_limit_codes: Vec<String>,
}

impl RetryRefusal {
    pub(super) fn validate(&self, provider: &str) -> Result<(), AppError> {
        let valid = |tokens: &[String]| {
            !tokens.is_empty()
                && tokens.len() <= 16
                && tokens.iter().enumerate().all(|(index, token)| {
                    !token.is_empty()
                        && token.len() <= 64
                        && token
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                        && !tokens[..index].contains(token)
                })
        };
        if provider != crate::oauth::codex_device::PROVIDER_DRIVER
            || !valid(&self.bad_request_types)
            || !valid(&self.capacity_codes)
            || !valid(&self.rate_limit_codes)
            || self
                .bad_request_types
                .iter()
                .any(|kind| !transient_type(kind))
            || self
                .capacity_codes
                .iter()
                .any(|code| SafeReason::from_code(code) != Some(SafeReason::ServerOverloaded))
            || self.rate_limit_codes.iter().any(|code| !rate_limit(code))
        {
            return Err(invalid_contribution());
        }
        Ok(())
    }
}

fn rate_limit(code: &str) -> bool {
    code == "rate_limit_error" || SafeReason::from_code(code) == Some(SafeReason::RateLimited)
}

// A package may narrow the host's pre-execution vocabulary, never promote
// unknown types (including provider-specific auth and quota failures).
fn transient_type(kind: &str) -> bool {
    matches!(
        kind,
        "server_error"
            | "internal_error"
            | "temporarily_unavailable"
            | "service_unavailable"
            | "overloaded_error"
            | "high_demand"
            | "high_demand_error"
    )
}

#[derive(Clone, Copy)]
pub(crate) enum RetryPolicy<'a> {
    Legacy,
    Signed(Option<&'a RetryRefusal>),
}

impl RetryPolicy<'_> {
    pub(crate) fn signed(self) -> bool {
        matches!(self, Self::Signed(_))
    }

    pub(crate) fn capacity(self, code: &str) -> bool {
        match self {
            Self::Legacy => SafeReason::from_code(code) == Some(SafeReason::ServerOverloaded),
            Self::Signed(rule) => rule.is_some_and(|r| r.capacity_codes.iter().any(|v| v == code)),
        }
    }

    pub(crate) fn rate_limit(self, code: &str) -> bool {
        match self {
            Self::Legacy => rate_limit(code),
            Self::Signed(rule) => {
                rule.is_some_and(|r| r.rate_limit_codes.iter().any(|v| v == code))
            }
        }
    }

    pub(crate) fn transient(self, kind: &str, message: Option<&str>) -> bool {
        match self {
            Self::Signed(rule) => {
                transient_type(kind)
                    && SafeReason::from_supplier(None, message).is_none()
                    && rule.is_some_and(|r| r.bad_request_types.iter().any(|v| v == kind))
            }
            Self::Legacy => {
                transient_type(kind)
                    || (!matches!(
                        kind,
                        "usage_limit_reached" | "authentication_error" | "permission_error"
                    ) && message.is_some_and(|message| {
                        let lower = message.to_ascii_lowercase();
                        lower.contains("high demand") || lower.contains("high-demand")
                    }))
            }
        }
    }
}
