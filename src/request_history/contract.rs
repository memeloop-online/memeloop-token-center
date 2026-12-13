use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error("invalid request history configuration or query: {0}")]
    Invalid(&'static str),
    #[error("request history unavailable")]
    Unavailable,
    #[error("request history HTTP request rejected (status {status}, ClickHouse code {code:?})")]
    Rejected { status: u16, code: Option<u32> },
    #[error("history changed during verification; retry after export catches up")]
    Changed,
    #[error("request history verification mismatch")]
    Mismatch,
    #[error("request history verification mismatch: {0}")]
    Verification(&'static str),
    #[error(transparent)]
    Database(Box<crate::error::AppError>),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl HistoryError {
    /// CLI diagnostics deliberately exclude SQL, URLs, payloads and dynamic
    /// error messages. Preserve the actionable category and server SQLSTATE.
    pub fn safe_diagnostic(&self) -> Value {
        match self {
            Self::Invalid(reason) => json!({"category":"invalid","reason":reason}),
            Self::Verification(reason) => json!({"category":"verification","reason":reason}),
            Self::Sql(error) => {
                json!({"category":"sql","sql_state":error.as_database_error().and_then(|error| error.code()).map(|code| code.into_owned())})
            }
            Self::Rejected { status, code } => {
                json!({"category":"clickhouse_rejected","status":status,"code":code})
            }
            Self::Unavailable => json!({"category":"unavailable"}),
            Self::Changed => json!({"category":"changed"}),
            Self::Mismatch => json!({"category":"mismatch"}),
            Self::Database(_) => json!({"category":"database"}),
            Self::Json(_) => json!({"category":"json"}),
        }
    }
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;

    #[test]
    fn request_history_cli_diagnostic_preserves_static_cause_without_dynamic_secrets() {
        let error = HistoryError::Sql(sqlx::Error::Protocol("password=must-never-appear".into()));
        assert_eq!(
            error.safe_diagnostic(),
            json!({"category":"sql","sql_state":null})
        );
        assert_eq!(
            HistoryError::Verification("capture bootstrap incomplete or changed").safe_diagnostic(),
            json!({"category":"verification","reason":"capture bootstrap incomplete or changed"})
        );
    }
}

impl From<crate::error::AppError> for HistoryError {
    fn from(error: crate::error::AppError) -> Self {
        Self::Database(Box::new(error))
    }
}

impl From<HistoryError> for crate::error::AppError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::Database(error) => *error,
            HistoryError::Invalid(message) => Self::BadRequest(message.into()),
            _ => Self::internal("request_history_unavailable"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct HistoryIdentity {
    pub tenant_id: Uuid,
    pub key_id: Uuid,
    pub created_at: i64,
    pub request_id: Uuid,
    pub source: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HistorySnapshot {
    pub identity: HistoryIdentity,
    pub revision: i64,
    pub filter_cost_micros: Option<i64>,
    pub payload: Option<Value>,
    pub statistics: Option<HistoryStatistics>,
    /// Private locator/analysis metadata; never part of the public RequestView.
    #[serde(default)]
    pub read_model: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct HistoryStatistics {
    pub status: String,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_known_read_tokens: Option<i64>,
    pub cache_known_input_tokens: Option<i64>,
    pub cost_micros: Option<i64>,
    pub currency: Option<String>,
}

// The reference is a string in a slot whose legacy value is a RequestView
// object. It never appears in the source journal or the logical snapshot.
const PAYLOAD_VIEW: &str = "@mtc:payload:v1";

impl HistorySnapshot {
    pub(super) fn from_clickhouse(raw: &str, hash: &str) -> Result<Self, HistoryError> {
        let mut snapshot: Self = serde_json::from_str(raw)?;
        if snapshot.read_model["archive"]["view"] == PAYLOAD_VIEW {
            let payload = snapshot
                .payload
                .as_ref()
                .filter(|p| p.is_object())
                .ok_or(HistoryError::Mismatch)?;
            if snapshot.identity.source != "native" {
                return Err(HistoryError::Mismatch);
            }
            snapshot.read_model["archive"]["view"] = payload.clone();
        }
        // All receipts and checksums describe the complete logical snapshot.
        if canonical_hash(&snapshot)? != hash {
            return Err(HistoryError::Mismatch);
        }
        Ok(snapshot)
    }

    pub fn row(&self) -> Result<Value, HistoryError> {
        // Reader-first rollout. Only a release whose entire rollback set
        // understands PAYLOAD_VIEW may switch writers to the compact format.
        self.storage_row(false)
    }

    pub(super) fn storage_row(&self, compact: bool) -> Result<Value, HistoryError> {
        let payload = self.payload.as_ref().unwrap_or(&Value::Null);
        let cost = payload["billing"]["cost"]
            .as_str()
            .map(str::parse::<Decimal>)
            .transpose()
            .map_err(|_| HistoryError::Invalid("stored cost"))?
            .map(|cost| {
                cost.checked_mul(Decimal::from(1_000_000))
                    .ok_or(HistoryError::Invalid("stored cost overflow"))?
                    .to_i64()
                    .ok_or(HistoryError::Invalid("stored cost overflow"))
            })
            .transpose()?;
        let outcome = match payload["lifecycle_state"].as_str() {
            Some("succeeded") => "succeeded",
            Some("failed") => "failed",
            Some("cancelled") => "cancelled",
            _ => "pending",
        };
        let filter_status = if self.identity.source == "generation" {
            match outcome {
                "succeeded" => "success",
                "failed" | "cancelled" => "error",
                _ => "pending",
            }
        } else {
            match payload["status_code"].as_i64() {
                None => "pending",
                Some(200..=399) => "success",
                Some(400..) => "error",
                _ => "other",
            }
        };
        let fact = &self.read_model["fact"];
        let dimension = |name: &str| fact.get(name).unwrap_or(&payload[name]).clone();
        let uuid_dimension = |name: &str| {
            let value = dimension(name);
            if value.as_str().is_some_and(str::is_empty) {
                Value::Null
            } else {
                value
            }
        };
        // Reuse the canonical hash tree rather than cloning the payload or
        // building another read model for the wire representation.
        let (hash, encoded) = if compact
            && self.identity.source == "native"
            && payload.is_object()
            // Value equality alone conflates e.g. 0.0 with -0.0. Receipts
            // distinguish both, as well as any retained object key order.
            && serde_json::to_vec(&self.read_model["archive"]["view"])? == serde_json::to_vec(payload)?
        {
            let mut canonical = serde_json::to_value(self)?;
            let hash = hash_value(&canonical)?;
            canonical["read_model"]["archive"]["view"] = Value::String(PAYLOAD_VIEW.into());
            (hash, serde_json::to_string(&canonical)?)
        } else {
            (canonical_hash(self)?, serde_json::to_string(self)?)
        };
        Ok(json!({
            "tenant_id": self.identity.tenant_id,
            "key_id": self.identity.key_id,
            "created_at": self.identity.created_at,
            "request_id": self.identity.request_id,
            "source": self.identity.source,
            "revision": self.revision,
            "deleted": u8::from(self.payload.is_none()),
            "snapshot_hash": hash,
            "stats_status": self.statistics.as_ref().map(|value| value.status.as_str()).unwrap_or("pending"),
            "model": payload["model"].as_str().unwrap_or_default(),
            "protocol": payload["protocol"].as_str().unwrap_or_default(),
            "outcome": outcome,
            "filter_status": filter_status,
            "filter_cost_micros": self.filter_cost_micros,
            "stats_filter_cost_micros": self.statistics.as_ref().and_then(|s|s.cost_micros),
            "stats_model": dimension("model").as_str().unwrap_or_default(),
            "stats_protocol": dimension("protocol").as_str().unwrap_or_default(),
            "stats_error_code": dimension("error_code"),
            "stats_upstream_account_id": uuid_dimension("upstream_account_id"),
            "stats_route_id": uuid_dimension("route_id"),
            "stats_duration_ms": dimension("duration_ms"),
            "settlement_state": payload["operational_terminal"]["financial_state"].as_str()
                .unwrap_or("unknown"),
            "error_code": payload["error_code"],
            "upstream_account_id": payload["upstream_account_id"],
            "route_id": payload["route_id"],
            "duration_ms": payload["duration_ms"],
            "cost_micros": cost,
            "currency": payload["billing"]["currency"],
            "input_tokens": payload["input_tokens"],
            "output_tokens": payload["output_tokens"],
            "cached_input_tokens": payload["cached_input_tokens"],
            "cache_write_tokens": payload["cache_write_tokens"],
            "generation_units": payload["usage"]["generation"]["billed_units"],
            "billing_unit": payload["usage"]["generation"]["billing_unit"],
            "key_alias": payload["credential_identity"]["key_alias"],
            "principal": payload["credential_identity"]["principal_external_id"],
            "session_id": payload["session_context"]["session_id"],
            "task_kind": payload["session_context"]["task_kind"],
            "snapshot": encoded,
        }))
    }
}

pub(crate) fn canonical_hash(value: &impl Serialize) -> Result<String, HistoryError> {
    hash_value(&serde_json::to_value(value)?)
}

fn hash_value(value: &Value) -> Result<String, HistoryError> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct HistoryCursor {
    pub before_created_at: i64,
    pub before_id: Uuid,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryPage {
    pub requests: Vec<Value>,
    pub next_cursor: Option<HistoryCursor>,
}

impl HistoryPage {
    pub fn into_api_response(self, paged: bool) -> Result<Value, HistoryError> {
        Ok(if paged {
            serde_json::to_value(self)?
        } else {
            serde_json::to_value(self.requests)?
        })
    }
}

/// Existing history sources selectable for one bounded maintenance page.
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum HistorySource {
    Native,
    Generation,
    Archive,
    Event,
}
impl HistorySource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Generation => "generation",
            Self::Archive => "archive",
            Self::Event => "event",
        }
    }
}

/// Exact persisted source cursor and activation generation for maintenance CAS.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HistoryBackfillCheckpoint {
    pub source: String,
    pub after_id: String,
    pub after_created_at: Option<i64>,
    pub legacy_after_id: Option<String>,
    pub epoch: i64,
    pub done: bool,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct HistoryBackfillPageReport {
    pub before: Option<HistoryBackfillCheckpoint>,
    pub after: Option<HistoryBackfillCheckpoint>,
    pub visited: usize,
    pub actually_enqueued: usize,
    pub covered: usize,
    pub conflict: usize,
    pub identities: Vec<serde_json::Value>,
}
