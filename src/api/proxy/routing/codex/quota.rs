//! Classify structured supplier quota rejections while preserving response ownership.
use super::super::super::*;
use crate::api::proxy::routing::SupplierAdmissionAuthority;
use crate::plugin::provider_forward::retry::RetryPolicy;
use crate::{
    db::{SupplierQuotaEvidence, UpstreamFailureKind},
    plugin::provider_forward::{ConcurrencyRefusalMatcher, SupplierErrorEvidence},
};
use futures_util::{FutureExt, StreamExt, stream};

const MAX_BODY: usize = 64 * 1024;
const MAX_CHUNKS: usize = 256;
fn bounded_future(deadline: i64, now: i64) -> Option<i64> {
    (deadline > now).then_some(deadline)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) enum RetryAfter {
    Missing,
    Valid(i64),
    Unusable,
}

pub(in crate::api::proxy) fn parse_retry_after(headers: &HeaderMap, now: i64) -> RetryAfter {
    let mut values = headers.get_all(header::RETRY_AFTER).iter();
    let Some(value) = values.next() else {
        return RetryAfter::Missing;
    };
    if values.next().is_some() {
        return RetryAfter::Unusable;
    }
    let Ok(value) = value.to_str() else {
        return RetryAfter::Unusable;
    };
    let value = value.trim();
    if value.is_empty() || value.len() > 128 {
        return RetryAfter::Unusable;
    }
    let deadline = if value.bytes().all(|byte| byte.is_ascii_digit()) {
        value
            .parse::<i64>()
            .ok()
            .and_then(|seconds| seconds.checked_mul(1000))
            .and_then(|delay| now.checked_add(delay))
    } else {
        crate::db::parse_rfc2822_millis(value)
    };
    deadline.map_or(RetryAfter::Unusable, RetryAfter::Valid)
}

fn retry_after(headers: &HeaderMap, now: i64) -> Option<i64> {
    match parse_retry_after(headers, now) {
        RetryAfter::Valid(at) => bounded_future(at, now),
        RetryAfter::Missing | RetryAfter::Unusable => None,
    }
}

fn quota_failure_kind(evidence: &SupplierQuotaEvidence) -> UpstreamFailureKind {
    match (evidence.exhausted, evidence.reset_at) {
        (false, None) => UpstreamFailureKind::RateLimited,
        (exhausted, deadline) => UpstreamFailureKind::RateLimitedUntil {
            exhausted,
            // Diagnostic compatibility only. Durable evidence retains None.
            until: deadline.unwrap_or(0),
        },
    }
}

fn exhausted_error(error: &Value) -> bool {
    use crate::supplier_error::SafeReason;
    let message = match (error.get("message"), error.get("msg")) {
        (Some(_), Some(_)) => return false,
        (Some(message), None) | (None, Some(message)) => message.as_str(),
        _ => None,
    };
    let code = error.get("code").and_then(Value::as_str);
    let kind = error.get("type").and_then(Value::as_str);
    let reason = SafeReason::from_supplier(code.or(kind), message);
    if kind == Some("usage_limit_reached") {
        return [
            SafeReason::from_supplier(code, None),
            SafeReason::from_supplier(None, message),
        ]
        .into_iter()
        .all(|reason| reason.is_none_or(|reason| reason == SafeReason::InsufficientQuota));
    }
    matches!(
        code.or(kind),
        Some("insufficient_quota" | "insufficient_user_quota")
    ) && reason == Some(SafeReason::InsufficientQuota)
}

#[derive(Clone, Copy)]
pub(in crate::api::proxy) enum ConcurrencyPolicy<'a> {
    Legacy,
    Signed(Option<&'a ConcurrencyRefusalMatcher>),
}

// A supplier's type alone can also mean authorization loss. Only the complete
// error-only envelope and an exact match provide concurrency evidence.
fn concurrency_rejected_before_execution(value: &Value, policy: ConcurrencyPolicy<'_>) -> bool {
    let Some(root) = value.as_object().filter(|root| root.len() == 1) else {
        return false;
    };
    let Some(error) = root.get("error").and_then(Value::as_object) else {
        return false;
    };
    if !error
        .keys()
        .all(|key| matches!(key.as_str(), "type" | "message" | "code"))
        || !error.get("code").is_none_or(Value::is_null)
    {
        return false;
    }
    let (Some(kind), Some(message)) = (
        error.get("type").and_then(Value::as_str),
        error.get("message").and_then(Value::as_str),
    ) else {
        return false;
    };
    match policy {
        // Kept for accounts that have not migrated to a signed plan.
        ConcurrencyPolicy::Legacy => {
            kind == "access_terminated_error"
                && message
                    == "You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again."
        }
        ConcurrencyPolicy::Signed(matcher) => matcher.is_some_and(|matcher| {
            matcher.evidence(kind, message) == SupplierErrorEvidence::ConcurrencyRefused
        }),
    }
}

pub(in crate::api::proxy) fn quota_evidence(
    headers: &HeaderMap,
    body: Option<&[u8]>,
    now: i64,
) -> SupplierQuotaEvidence {
    let value = body.and_then(|body| crate::api::sse::parse_unique_json(body).ok());
    quota_evidence_from_value(headers, value.as_ref(), now)
}

fn quota_evidence_from_value(
    headers: &HeaderMap,
    value: Option<&Value>,
    now: i64,
) -> SupplierQuotaEvidence {
    let header_deadline = retry_after(headers, now);
    let error = value
        .and_then(|value| match value.get("error") {
            Some(error) if error.is_object() => Some(error),
            None if value.is_object() => Some(value),
            _ => None,
        })
        .filter(|error| exhausted_error(error));
    let reset = error.and_then(|error| {
        error
            .get("resets_at")
            .and_then(Value::as_i64)
            .and_then(|seconds| seconds.checked_mul(1_000))
            .and_then(|deadline| bounded_future(deadline, now))
            .or_else(|| {
                error
                    .get("resets_in_seconds")
                    .and_then(Value::as_i64)
                    .filter(|seconds| *seconds > 0)
                    .and_then(|seconds| {
                        bounded_future(now.checked_add(seconds.checked_mul(1_000)?)?, now)
                    })
            })
    });
    let deadline = header_deadline.into_iter().chain(reset).max();
    SupplierQuotaEvidence {
        capacity_scope: error.map_or(crate::db::SupplierQuotaScope::Unknown, |error| {
            use crate::db::SupplierQuotaScope;
            let metered = error
                .get("metered_feature")
                .filter(|value| !value.is_null());
            let named = error.get("limit_name").filter(|value| !value.is_null());
            if metered.is_some_and(|value| !value.is_string())
                || named.is_some_and(|value| !value.is_string())
                || matches!((metered, named), (Some(left), Some(right)) if left != right)
            {
                return SupplierQuotaScope::Unknown;
            }
            match metered.or(named).and_then(Value::as_str) {
                Some("codex") => SupplierQuotaScope::OrdinaryCode,
                Some("code_review") => SupplierQuotaScope::CodeReview,
                Some(_) => SupplierQuotaScope::ModelSpecific,
                None if error.get("model").is_some_and(|model| !model.is_null()) => {
                    SupplierQuotaScope::ModelSpecific
                }
                None if error.get("type").and_then(Value::as_str)
                    == Some("usage_limit_reached") =>
                {
                    SupplierQuotaScope::OrdinaryCode
                }
                None => SupplierQuotaScope::Unknown,
            }
        }),
        exhausted: error.is_some(),
        reset_at: deadline,
        reset_source: match (header_deadline, reset) {
            (Some(header), Some(reset)) if reset > header => "provider_reset",
            (Some(_), _) => "retry_after",
            (_, Some(_)) => "provider_reset",
            _ => "unknown",
        },
    }
}

pub(in crate::api::proxy) async fn classify_rate_limit(
    response: UpstreamResponse,
) -> (UpstreamResponse, UpstreamFailureKind) {
    let SupplierInspection { response, quota } = classify_supplier_quota(response).await;
    // Media calls this entry point only for an HTTP 429.
    (
        response,
        quota.kind.unwrap_or(UpstreamFailureKind::RateLimited),
    )
}

/// Only the body inspector can establish this proof. Account health alone
/// (including an exact quota reset) cannot authorize a second dispatch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::api::proxy) struct QuotaRejection {
    exhausted: bool,
}

impl QuotaRejection {
    pub(in crate::api::proxy) fn is_exhausted(self) -> bool {
        self.exhausted
    }
}

pub(in crate::api::proxy) struct SupplierInspection {
    pub(in crate::api::proxy) response: UpstreamResponse,
    pub(in crate::api::proxy) quota: SupplierRejection,
}

impl SupplierInspection {
    fn health_only(
        response: UpstreamResponse,
        kind: UpstreamFailureKind,
        evidence: SupplierQuotaEvidence,
    ) -> Self {
        Self {
            response,
            quota: SupplierRejection {
                kind: Some(kind),
                evidence,
                diagnostic: None,
                observe_body: false,
                same_account: false,
                failover: None,
            },
        }
    }
}

pub(in crate::api::proxy) struct SupplierRejection {
    /// An incomplete 403 cannot distinguish a quota refusal from authentication.
    pub(in crate::api::proxy) kind: Option<UpstreamFailureKind>,
    pub(in crate::api::proxy) evidence: SupplierQuotaEvidence,
    /// None only if inspection left the response body untouched.
    pub(in crate::api::proxy) diagnostic: Option<upstream_error::Rejection>,
    observe_body: bool,
    same_account: bool,
    failover: Option<QuotaRejection>,
}

impl SupplierRejection {
    pub(in crate::api::proxy) fn observe(
        &self,
        response: UpstreamResponse,
        state: &AppState,
        route: &ResolvedUpstream,
        request_id: Uuid,
    ) -> UpstreamResponse {
        let observed_at = unix_millis();
        if response.status() == StatusCode::TOO_MANY_REQUESTS || self.evidence.exhausted {
            publish_supplier_quota(state, route, request_id, observed_at, self.evidence);
        }
        if self.needs_body_observation() {
            observe_quota_body(response, state, route, request_id, observed_at)
        } else {
            response
        }
    }

    pub(in crate::api::proxy) fn needs_body_observation(&self) -> bool {
        self.observe_body
    }

    pub(in crate::api::proxy) fn can_retry_same_account(&self) -> bool {
        self.same_account
    }

    pub(in crate::api::proxy) fn failover_proof(&self) -> Option<QuotaRejection> {
        self.failover
    }

    pub(in crate::api::proxy) fn invalidate_signed_rejection(&mut self) {
        self.kind = Some(UpstreamFailureKind::Authentication);
        self.same_account = false;
        self.failover = None;
    }
}

pub(in crate::api::proxy) struct StreamQuota {
    pub(in crate::api::proxy) kind: UpstreamFailureKind,
    pub(in crate::api::proxy) evidence: SupplierQuotaEvidence,
    rejected_before_execution: bool,
}

impl StreamQuota {
    pub(in crate::api::proxy) fn failover_proof(&self) -> Option<QuotaRejection> {
        self.rejected_before_execution.then_some(QuotaRejection {
            exhausted: self.evidence.exhausted,
        })
    }
}

pub(in crate::api::proxy) async fn classify_stream_quota(
    response: UpstreamResponse,
    limits: crate::provider::SseFramingLimits,
    memory: &crate::gateway_body::memory::ProxyMemoryBudget,
) -> (UpstreamResponse, Option<StreamQuota>) {
    let (response, rejection, _) =
        classify_stream_quota_with_replay(response, limits, memory).await;
    (response, rejection)
}

pub(in crate::api::proxy) async fn classify_stream_quota_with_replay(
    response: UpstreamResponse,
    limits: crate::provider::SseFramingLimits,
    memory: &crate::gateway_body::memory::ProxyMemoryBudget,
) -> (UpstreamResponse, Option<StreamQuota>, bool) {
    inspect_stream(response, limits, memory, None, RetryPolicy::Legacy).await
}

pub(super) async fn inspect_stream(
    response: UpstreamResponse,
    limits: crate::provider::SseFramingLimits,
    memory: &crate::gateway_body::memory::ProxyMemoryBudget,
    downstream: Option<&tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>>,
    policy: RetryPolicy<'_>,
) -> (UpstreamResponse, Option<StreamQuota>, bool) {
    let is_sse = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
    if !response.status().is_success()
        || !is_sse
        || response
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return (response, None, false);
    }
    let mut reservation = None;
    let mut parts = response.into_parts();
    let mut framer = crate::api::sse::BoundedSseFramer::with_limits(limits);
    let mut identity = crate::api::sse::ResponseIdentityGate::default();
    let mut prefix = Vec::new();
    let mut inspected = 0_usize;
    let mut preexecution_replay = false;
    let mut capacity_prefix = None;
    let rejection = 'read: loop {
        if prefix.len() >= MAX_CHUNKS {
            break None;
        }
        if capacity_prefix.is_none() && !prefix.is_empty() && prefix.len().is_multiple_of(16) {
            tokio::task::yield_now().await;
        }
        let next = if capacity_prefix.is_some() {
            if downstream.is_some_and(|sender| sender.is_closed()) {
                break None;
            }
            match parts.stream.next().now_or_never() {
                Some(next) => next,
                None => break None,
            }
        } else {
            match downstream {
                Some(sender) => tokio::select! {
                    biased;
                    _ = sender.closed() => break None,
                    next = parts.stream.next() => next,
                },
                None => parts.stream.next().await,
            }
        };
        let Some(chunk) = next else {
            break None;
        };
        if reservation.is_none() && chunk.as_ref().is_ok_and(|bytes| !bytes.is_empty()) {
            let Ok(permit) = memory.temporary(MAX_BODY * 8) else {
                prefix.push(chunk);
                break None;
            };
            reservation = Some(permit);
        }
        let batch = match &chunk {
            Ok(bytes) if bytes.len() <= MAX_BODY.saturating_sub(inspected) => {
                inspected += bytes.len();
                Some(framer.push(bytes))
            }
            _ => None,
        };
        prefix.push(chunk);
        let Some(batch) = batch else {
            break None;
        };
        if batch.rejection.is_some() {
            break None;
        }
        let one_complete_event = batch.events.len() == 1 && framer.is_complete();
        let mut events = batch.events.into_iter().peekable();
        while let Some(event) = events.next() {
            let Ok((name, data)) = crate::api::sse::parse_sse_event(&event) else {
                break 'read None;
            };
            let Some(data) = data else {
                break 'read None;
            };
            let Ok(value) = crate::api::sse::parse_unique_json(&data) else {
                break 'read None;
            };
            let payload_name = value.get("type").and_then(Value::as_str);
            if name
                .as_deref()
                .is_some_and(|name| payload_name.is_some_and(|payload| name != payload))
                || has_execution_evidence(&value)
                || value.get("response").is_some_and(has_execution_evidence)
            {
                break 'read None;
            }
            let event_name = payload_name.or(name.as_deref());
            if let Some(event_name) = event_name
                && identity.observe(event_name, &value).is_err()
            {
                break 'read None;
            }
            if let Some(event_name @ ("response.created" | "response.in_progress")) = event_name {
                let Some(prefix) =
                    strict_capacity_metadata(event_name, &value, capacity_prefix.as_ref())
                else {
                    break 'read None;
                };
                capacity_prefix = Some(prefix);
                continue;
            }
            if capacity_prefix.is_some() && event_name != Some("response.failed") {
                break 'read None;
            }
            let rejection_complete = if capacity_prefix.is_some() {
                events.peek().is_none() && framer.is_complete()
            } else {
                one_complete_event
            };
            match event_name {
                Some("error" | "response.failed" | "response.error") | None => {
                    let error = if event_name.is_some_and(|name| name.starts_with("response.")) {
                        value.pointer("/response/error")
                    } else {
                        value
                            .get("error")
                            .or_else(|| (event_name == Some("error")).then_some(&value))
                    };
                    let evidence = if capacity_prefix.is_none() {
                        error
                            .filter(|error| error.is_object())
                            .and_then(|error| stream_quota_evidence(&parts.headers, error))
                    } else {
                        None
                    };
                    // Both retry paths must prove that a tool event cannot follow.
                    // A chunked response can deliver EOF on a later transport poll.
                    let rejected_before_execution = rejection_complete
                        && if evidence.is_some() {
                            quota_only_event(event_name, &value, error)
                        } else {
                            strict_capacity_event(
                                event_name,
                                &value,
                                error,
                                policy,
                                capacity_prefix.as_ref(),
                            )
                        }
                        && match parts.content_length {
                            Some(length) => length == inspected as u64,
                            None if capacity_prefix.is_some() => {
                                !downstream.is_some_and(|sender| sender.is_closed())
                                    && match parts.stream.next().now_or_never() {
                                        Some(None) => {
                                            parts.stream = Box::pin(stream::empty());
                                            true
                                        }
                                        Some(Some(chunk)) => {
                                            prefix.push(chunk);
                                            false
                                        }
                                        None => false,
                                    }
                            }
                            None => {
                                let tail = tokio::time::timeout(
                                    upstream_error::MAX_ERROR_WAIT,
                                    parts.stream.next(),
                                );
                                let next = match downstream {
                                    Some(sender) => tokio::select! {
                                        biased;
                                        _ = sender.closed() => break 'read None,
                                        next = tail => next,
                                    },
                                    None => tail.await,
                                };
                                match next {
                                    Ok(None) => {
                                        parts.stream = Box::pin(stream::empty());
                                        true
                                    }
                                    Ok(Some(chunk)) => {
                                        prefix.push(chunk);
                                        false
                                    }
                                    Err(_) => false,
                                }
                            }
                        };
                    if let Some((kind, evidence)) = evidence {
                        preexecution_replay = rejected_before_execution
                            && !evidence.exhausted
                            && strict_preexecution_stream_error(event_name, &value, error, policy);
                        break 'read Some(StreamQuota {
                            kind,
                            evidence,
                            rejected_before_execution,
                        });
                    }
                    preexecution_replay = rejected_before_execution;
                    break 'read None;
                }
                _ => break 'read None,
            }
        }
    };
    if downstream.is_some_and(|sender| sender.is_closed()) {
        reservation.take();
    }
    let response = UpstreamResponse::Prefetched {
        status: parts.status,
        headers: parts.headers,
        version: parts.version,
        content_length: parts.content_length,
        stream: Box::pin(
            stream::iter(prefix)
                .map(move |chunk| {
                    let _retained = &reservation;
                    chunk
                })
                .chain(parts.stream),
        ),
    };
    (response, rejection, preexecution_replay)
}

// This evidence authorizes a single same-account retry, not a quota write or
// a candidate transition. Never infer it from sanitized output or prose.
fn capacity_error(error: &serde_json::Map<String, Value>, policy: RetryPolicy<'_>) -> bool {
    use crate::supplier_error::SafeReason;
    let overload = |code: &str| policy.capacity(code);
    error
        .get("code")
        .and_then(Value::as_str)
        .is_some_and(overload)
        && error.iter().all(|(key, value)| match key.as_str() {
            "code" => true,
            "type" => {
                value.is_null()
                    || value.as_str().is_some_and(|kind| {
                        matches!(kind, "server_error" | "overloaded_error" | "error")
                            || overload(kind)
                    })
            }
            "param" => value.is_null(),
            "message" => {
                value.is_null()
                    || value.as_str().is_some_and(|message| {
                        SafeReason::from_supplier(None, Some(message)).is_none()
                    })
            }
            _ => false,
        })
}

fn strict_capacity_event(
    event: Option<&str>,
    value: &Value,
    error: Option<&Value>,
    policy: RetryPolicy<'_>,
    prefix: Option<&CapacityPrefix>,
) -> bool {
    let (Some(root), Some(error)) = (value.as_object(), error.and_then(Value::as_object)) else {
        return false;
    };
    if !capacity_error(error, policy)
        || !valid_capacity_sequence_number(root, prefix)
        || prefix.is_some_and(|meta| {
            value.pointer("/response/id").and_then(Value::as_str) != Some(meta.response_id.as_str())
                || !value
                    .pointer("/response/output")
                    .is_some_and(|field| field.as_array().is_some_and(Vec::is_empty))
        })
    {
        return false;
    }
    // The caller has already checked event/payload agreement.
    root.iter().all(|(key, field)| match key.as_str() {
        "type" => field.as_str() == event,
        "sequence_number" => true,
        "error" => matches!(event, Some("error") | None),
        "response" if matches!(event, Some("response.failed" | "response.error")) => {
            field.as_object().is_some_and(|response| {
                response.iter().all(|(key, field)| match key.as_str() {
                    "id" | "error" => true,
                    "object" => field.as_str() == Some("response"),
                    "status" => field.as_str() == Some("failed"),
                    "usage" => field.is_null(),
                    "output" => field.as_array().is_some_and(Vec::is_empty),
                    _ => false,
                })
            })
        }
        _ => event == Some("error") && !root.contains_key("error"),
    })
}

struct CapacityPrefix {
    response_id: String,
    sequenced: bool,
    in_progress: bool,
}

fn valid_capacity_sequence_number(
    root: &serde_json::Map<String, Value>,
    previous: Option<&CapacityPrefix>,
) -> bool {
    match (previous, root.get("sequence_number")) {
        (None, None) => true,
        (None, Some(field)) => field.as_u64() == Some(0),
        (Some(meta), None) => !meta.sequenced,
        (Some(meta), Some(field)) => {
            meta.sequenced && field.as_u64() == Some(1 + u64::from(meta.in_progress))
        }
    }
}

fn strict_capacity_metadata(
    event: &str,
    value: &Value,
    existing: Option<&CapacityPrefix>,
) -> Option<CapacityPrefix> {
    let root = value.as_object()?;
    let response = root.get("response")?.as_object()?;
    let response_id = response
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    let in_progress = match (event, existing) {
        ("response.created", None) => false,
        ("response.in_progress", Some(prefix))
            if !prefix.in_progress && prefix.response_id == response_id =>
        {
            true
        }
        _ => return None,
    };
    let sequenced = root.contains_key("sequence_number");
    let sequence_number = valid_capacity_sequence_number(root, existing);
    let strict_fields = root
        .keys()
        .all(|key| matches!(key.as_str(), "type" | "sequence_number" | "response"))
        && root.get("type").and_then(Value::as_str) == Some(event)
        && response.keys().all(|key| {
            matches!(
                key.as_str(),
                "id" | "object" | "status" | "output" | "usage" | "error"
            )
        })
        && response
            .get("object")
            .is_none_or(|field| field.as_str() == Some("response"))
        && response
            .get("status")
            .is_none_or(|field| field.as_str() == Some("in_progress"))
        && response
            .get("output")
            .is_some_and(|field| field.as_array().is_some_and(Vec::is_empty))
        && response.get("usage").is_none_or(Value::is_null)
        && response.get("error").is_none_or(Value::is_null);
    (strict_fields && sequence_number).then(|| CapacityPrefix {
        response_id: response_id.to_owned(),
        sequenced,
        in_progress,
    })
}

fn quota_error_fields(error: &serde_json::Map<String, Value>) -> bool {
    error.iter().all(|(key, field)| match key.as_str() {
        "code" | "type" | "message" | "msg" => field.is_null() || field.is_string(),
        "param" => field.is_null(),
        "resets_at" | "resets_in_seconds" => field.is_i64(),
        "metered_feature" | "limit_name" | "model" => field.is_null() || field.is_string(),
        _ => false,
    })
}

fn quota_only_http_error(value: &Value) -> bool {
    let Some(root) = value.as_object() else {
        return false;
    };
    match root.get("error") {
        Some(Value::Object(error)) => root.len() == 1 && quota_error_fields(error),
        None => quota_error_fields(root),
        _ => false,
    }
}

fn quota_only_event(event: Option<&str>, value: &Value, error: Option<&Value>) -> bool {
    let (Some(root), Some(error)) = (value.as_object(), error.and_then(Value::as_object)) else {
        return false;
    };
    let flat = event == Some("error") && !root.contains_key("error");
    quota_error_fields(error)
        && (flat
            || root.iter().all(|(key, field)| match key.as_str() {
                "type" => field.as_str() == event,
                "error" => matches!(event, None | Some("error")),
                "response" if matches!(event, Some("response.failed" | "response.error")) => {
                    field.as_object().is_some_and(|response| {
                        response.iter().all(|(key, field)| match key.as_str() {
                            "id" | "error" => true,
                            "status" => field.as_str() == Some("failed"),
                            _ => false,
                        })
                    })
                }
                _ => false,
            }))
}

fn strict_preexecution_stream_error(
    event: Option<&str>,
    value: &Value,
    error: Option<&Value>,
    policy: RetryPolicy<'_>,
) -> bool {
    let (Some(root), Some(error)) = (value.as_object(), error.and_then(Value::as_object)) else {
        return false;
    };
    let safe_envelope = match event {
        Some("error") => root
            .keys()
            .all(|key| matches!(key.as_str(), "type" | "error")),
        Some("response.failed" | "response.error") => {
            root.keys()
                .all(|key| matches!(key.as_str(), "type" | "response"))
                && root
                    .get("response")
                    .and_then(Value::as_object)
                    .is_some_and(|response| {
                        response
                            .keys()
                            .all(|key| matches!(key.as_str(), "error" | "status"))
                            && response
                                .get("status")
                                .is_none_or(|status| status.as_str() == Some("failed"))
                    })
        }
        _ => false,
    };
    safe_envelope && machine_temporary_error(error, policy)
}

const EXECUTION_FIELDS: [&str; 7] = [
    "usage",
    "output",
    "choices",
    "content",
    "delta",
    "item",
    "tool_calls",
];

fn contains_execution_evidence(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            EXECUTION_FIELDS.contains(&key.as_str())
                || matches!(
                    key.as_str(),
                    "id" | "response_id"
                        | "output_text"
                        | "finish_reason"
                        | "tool_call"
                        | "function_call"
                        | "completion_tokens"
                        | "output_tokens"
                        | "total_tokens"
                )
                || matches!(
                    (key.as_str(), value.as_str()),
                    ("status", Some("in_progress" | "completed" | "queued"))
                )
                || (key == "accepted" && value.as_bool() == Some(true))
                || contains_execution_evidence(value)
        }),
        Value::Array(items) => items.iter().any(contains_execution_evidence),
        _ => false,
    }
}

fn has_execution_evidence(value: &Value) -> bool {
    EXECUTION_FIELDS.into_iter().any(|field| {
        value
            .get(field)
            .is_some_and(|value| !value.is_null() && !value.as_array().is_some_and(Vec::is_empty))
    })
}

fn stream_quota_evidence(
    headers: &HeaderMap,
    error: &Value,
) -> Option<(UpstreamFailureKind, SupplierQuotaEvidence)> {
    use crate::supplier_error::SafeReason;
    let field = |name| match error.get(name) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(value)) => Some(Some(value.as_str())),
        _ => None,
    };
    let code = field("code")?;
    let kind = field("type")?;
    let reason_for = |value| match value {
        "rate_limit_error" => Some(SafeReason::RateLimited),
        "usage_limit_reached" => Some(SafeReason::InsufficientQuota),
        "authentication_error" | "permission_error" => Some(SafeReason::AuthenticationInvalid),
        _ => SafeReason::from_supplier(Some(value), None),
    };
    let reason = reason_for(code.or(kind)?)?;
    if !matches!(
        reason,
        SafeReason::RateLimited | SafeReason::InsufficientQuota
    ) || [code, kind]
        .into_iter()
        .flatten()
        .filter_map(reason_for)
        .any(|other| other != reason)
        || [code, kind]
            .into_iter()
            .flatten()
            .any(|value| matches!(value, "overloaded_error" | "api_error"))
    {
        return None;
    }
    let message = match (error.get("message"), error.get("msg")) {
        (Some(_), Some(_)) => return None,
        (Some(message), None) | (None, Some(message)) => Some(message.as_str()?),
        _ => None,
    };
    if SafeReason::from_supplier(None, message).is_some_and(|other| other != reason) {
        return None;
    }
    let body = serde_json::to_vec(error).ok()?;
    let now = unix_millis();
    let mut evidence = quota_evidence(headers, Some(&body), now);
    evidence.exhausted = reason == SafeReason::InsufficientQuota;
    let failure = if evidence.exhausted || evidence.reset_at.is_some() {
        UpstreamFailureKind::RateLimitedUntil {
            exhausted: evidence.exhausted,
            until: evidence.reset_at.unwrap_or(0),
        }
    } else {
        UpstreamFailureKind::RateLimited
    };
    Some((failure, evidence))
}

pub(in crate::api::proxy) async fn classify_supplier_quota(
    response: UpstreamResponse,
) -> SupplierInspection {
    inspect_supplier_quota(response, ConcurrencyPolicy::Legacy).await
}

pub(in crate::api::proxy) async fn inspect_supplier_quota(
    response: UpstreamResponse,
    concurrency: ConcurrencyPolicy<'_>,
) -> SupplierInspection {
    inspect_supplier_rejection(response, None, concurrency, RetryPolicy::Legacy).await
}

pub(in crate::api::proxy) async fn inspect_direct_admission(
    response: UpstreamResponse,
    authority: Option<SupplierAdmissionAuthority>,
    policy: RetryPolicy<'_>,
) -> SupplierInspection {
    inspect_supplier_rejection(response, authority, ConcurrencyPolicy::Legacy, policy).await
}

fn direct_temporary_rejection(value: &Value, policy: Option<RetryPolicy<'_>>) -> bool {
    let Some(root) = value.as_object().filter(|root| root.len() == 1) else {
        return false;
    };
    let Some(error) = root
        .get("error")
        .and_then(Value::as_object)
        .filter(|e| !e.is_empty())
    else {
        return false;
    };
    if let Some(policy) = policy {
        machine_temporary_error(error, policy)
    } else {
        structured_temporary_error(error)
    }
}

fn machine_temporary_error(
    error: &serde_json::Map<String, Value>,
    policy: RetryPolicy<'_>,
) -> bool {
    error
        .get("code")
        .and_then(Value::as_str)
        .is_some_and(|value| policy.rate_limit(value))
        && structured_temporary_error(error)
}

fn structured_temporary_error(error: &serde_json::Map<String, Value>) -> bool {
    use crate::supplier_error::SafeReason;
    if error
        .keys()
        .any(|key| !matches!(key.as_str(), "code" | "type" | "message" | "param"))
    {
        return false;
    }
    if error.get("param").is_some_and(|value| !value.is_null()) {
        return false;
    }
    if ["code", "type"].into_iter().any(|field| {
        error.get(field).and_then(Value::as_str) == Some("ModelAccountTpmRateLimitExceeded")
    }) {
        return false;
    }
    // Native 429 is the documented admission boundary, but ambiguous text
    // cannot be erased by a generic rate-limit type.
    if error.get("message").is_some_and(|message| {
        !message.is_null()
            && !matches!(
                message.as_str(),
                Some("Rate limit exceeded" | "Too many requests")
            )
    }) {
        return false;
    }
    let mut reasons = Vec::new();
    for name in ["code", "type", "message"] {
        match error.get(name) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => {
                let reason = if name == "message" {
                    SafeReason::from_supplier(None, Some(text))
                } else {
                    let reason = if text == "rate_limit_error" {
                        Some(SafeReason::RateLimited)
                    } else {
                        SafeReason::from_supplier(Some(text), None)
                    };
                    if reason.is_none() {
                        return false;
                    }
                    reason
                };
                if let Some(reason) = reason {
                    reasons.push(reason);
                }
            }
            _ => return false,
        }
    }
    !reasons.is_empty()
        && reasons
            .iter()
            .all(|reason| *reason == SafeReason::RateLimited)
}

fn queue_rejected(value: &Value) -> bool {
    // Only the error-only envelope with an explicit pacing refusal is replayable.
    // A generic rate-limit type alone can also indicate exhausted credit.
    let Some(root) = value.as_object() else {
        return false;
    };
    let Some(error) = value["error"].as_object() else {
        return false;
    };
    root.keys()
        .all(|k| matches!(k.as_str(), "type" | "error" | "request_id"))
        && error
            .keys()
            .all(|k| matches!(k.as_str(), "type" | "code" | "message" | "request_id"))
        && [root, error]
            .iter()
            .all(|obj| obj.get("request_id").is_none_or(Value::is_string))
        && error
            .get("message")
            .is_none_or(|message| message == "当前模型请求较多，排队已满或等待超时，请稍后重试。")
        && value["type"] == "error"
        && value["error"]["type"] == "rate_limit_error"
        && value["error"]["code"].as_str().is_some_and(|code| {
            code == "pacing_busy"
                || code.strip_suffix("_pacing_busy").is_some_and(|namespace| {
                    !namespace.is_empty()
                        && namespace
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
        })
}

async fn inspect_supplier_rejection(
    response: UpstreamResponse,
    direct: Option<SupplierAdmissionAuthority>,
    concurrency: ConcurrencyPolicy<'_>,
    policy: RetryPolicy<'_>,
) -> SupplierInspection {
    use upstream_error::InspectionEnd;

    let codex = direct == Some(SupplierAdmissionAuthority::ReplayableCodex);
    let queue = direct == Some(SupplierAdmissionAuthority::HttpJsonQueue);
    let codex_capacity = codex && capacity_status(response.status());
    if !codex_capacity
        && !matches!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::FORBIDDEN
        )
    {
        let evidence = quota_evidence(response.headers(), None, unix_millis());
        return SupplierInspection::health_only(
            response,
            UpstreamFailureKind::RateLimited,
            evidence,
        );
    }
    let forbidden = response.status() == StatusCode::FORBIDDEN;
    let status_only = direct == Some(SupplierAdmissionAuthority::CodexStatusOnly);
    let direct_429 =
        direct.is_some() && !status_only && response.status() == StatusCode::TOO_MANY_REQUESTS;
    let content_class = upstream_error::rejection_content_class(response.headers());
    let identity = response
        .headers()
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .all(|encoding| encoding.as_bytes().eq_ignore_ascii_case(b"identity"));
    if (forbidden || codex_capacity) && (content_class != "json" || !identity) {
        return SupplierInspection::health_only(
            response,
            UpstreamFailureKind::Authentication,
            SupplierQuotaEvidence {
                capacity_scope: crate::db::SupplierQuotaScope::Unknown,
                exhausted: false,
                reset_at: None,
                reset_source: "unknown",
            },
        );
    }
    let mut parts = response.into_parts();
    parts.stream = Box::pin(parts.stream.fuse());
    let max_body = if forbidden || codex_capacity {
        upstream_error::MAX_ERROR_BYTES
    } else {
        MAX_BODY
    };
    let (body, end, prefix) = upstream_error::read_preview(&mut parts, max_body, MAX_CHUNKS).await;
    let complete = matches!(end, InspectionEnd::Complete);
    // The delivery observer can still see EOF after a preview deadline or
    // chunk limit. It discards errored bodies and cannot exceed its byte cap.
    let observe_body = !codex_capacity
        && identity
        && body.len() <= upstream_error::MAX_ERROR_BYTES
        && parts
            .content_length
            .is_none_or(|length| length <= upstream_error::MAX_ERROR_BYTES as u64)
        && match end {
            InspectionEnd::TimedOut => true,
            InspectionEnd::Truncated => prefix.len() == MAX_CHUNKS,
            InspectionEnd::Complete | InspectionEnd::StreamError(_) => false,
        };
    let now = unix_millis();
    let value = complete
        .then(|| crate::api::sse::parse_unique_json(&body).ok())
        .flatten();
    let evidence = quota_evidence_from_value(&parts.headers, value.as_ref(), now);
    let intact = complete
        && identity
        && parts
            .content_length
            .is_none_or(|length| length == body.len() as u64);
    // Both destinations must pass the same execution-risk check, including
    // nested fields and empty/null output markers. Keep health evidence even
    // when the envelope is unsafe to replay.
    let preexecution = value
        .as_ref()
        .filter(|value| intact && value.is_object() && !contains_execution_evidence(value));
    // A supplier package can identify concurrency refusal, but definitive
    // exhaustion from the host must never enter the same-account retry.
    let concurrency_rejected = forbidden
        && !evidence.exhausted
        && preexecution
            .is_some_and(|value| concurrency_rejected_before_execution(value, concurrency));
    let quota_rejected =
        forbidden && evidence.exhausted && preexecution.is_some_and(quota_only_http_error);
    // Even after the local retry budget is spent, a 429 with output is not
    // permission to dispatch another POST. Preserve empty HTTP rate limits.
    // Native Codex also rejects at the HTTP boundary with an HTML diagnostic
    // or a reset before the first body byte. Never extend this to API keys.
    let native_rejection = (codex || status_only)
        && (matches!(
            prefix.as_slice(),
            [Err(upstream_response::UPSTREAM_HTTP2_RESET)]
        ) || (intact
            && content_class == "html"
            && !body.contains(&b'{')
            && !body.contains(&b'[')));
    let rate_limit_rejected = parts.status == StatusCode::TOO_MANY_REQUESTS
        && direct != Some(SupplierAdmissionAuthority::DirectDeepSeek)
        && (native_rejection || (intact && body.is_empty()) || preexecution.is_some());
    let direct_rejected = (direct_429 || codex_capacity)
        && !evidence.exhausted
        && content_class == "json"
        && preexecution.is_some_and(|value| {
            if queue {
                return direct_429 && queue_rejected(value);
            }
            (direct_429 && direct_temporary_rejection(value, codex.then_some(policy)))
                || (codex
                    && value.as_object().is_some_and(|root| root.len() == 1)
                    && value
                        .get("error")
                        .and_then(Value::as_object)
                        .is_some_and(|error| capacity_error(error, policy)))
        });
    let kind = if forbidden && !complete {
        None
    } else if forbidden && !evidence.exhausted && !concurrency_rejected {
        Some(UpstreamFailureKind::Authentication)
    } else {
        Some(quota_failure_kind(&evidence))
    };
    let response = UpstreamResponse::Prefetched {
        status: parts.status,
        headers: parts.headers,
        version: parts.version,
        content_length: parts.content_length,
        stream: Box::pin(stream::iter(prefix).chain(parts.stream)),
    };
    let failover =
        (concurrency_rejected || quota_rejected || rate_limit_rejected).then_some(QuotaRejection {
            exhausted: evidence.exhausted,
        });
    let diagnostic = upstream_error::inspected_rejection(body, value.as_ref(), end, &response);
    SupplierInspection {
        response,
        quota: SupplierRejection {
            kind,
            evidence,
            diagnostic: Some(diagnostic),
            observe_body,
            same_account: concurrency_rejected || direct_rejected,
            failover,
        },
    }
}

pub(in crate::api::proxy::routing) fn capacity_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR | StatusCode::SERVICE_UNAVAILABLE
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_700_000_000_000;

    #[tokio::test]
    async fn http429_execution_markers_block_both_destinations_even_inside_arrays() {
        for marker in [
            json!({"accepted":true}),
            json!({"id":"accepted"}),
            json!({"response_id":"started"}),
            json!({"status":"in_progress"}),
            json!({"function_call":{"name":"send"}}),
            json!({"total_tokens":1}),
            json!({"usage":null}),
            json!({"output":[]}),
        ] {
            let body = json!({"error":{"code":"rate_limit_exceeded","details":[marker]}});
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::TOO_MANY_REQUESTS,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter([Ok(Bytes::from(body.to_string()))])),
            };
            let quota = inspect_direct_admission(
                response,
                Some(SupplierAdmissionAuthority::ReplayableCodex),
                RetryPolicy::Legacy,
            )
            .await
            .quota;
            assert_eq!(quota.kind, Some(UpstreamFailureKind::RateLimited));
            assert!(!quota.needs_body_observation());
            assert!(!quota.can_retry_same_account(), "{body}");
            assert!(quota.failover_proof().is_none(), "{body}");
        }
    }

    #[tokio::test]
    async fn http_json_queue_requires_complete_preexecution_error_and_preserves_wire() {
        let busy = json!({"type":"error","error":{"type":"rate_limit_error","code":"sandmeta_pacing_busy"}});
        let mut started = busy.clone();
        started["usage"] = json!({"output_tokens":1});
        let mut exhausted = busy.clone();
        exhausted["error"]["code"] = json!("insufficient_quota");
        let mut conflicting = busy.clone();
        conflicting["error"]["message"] = json!("Insufficient Balance");
        for (body, expected) in [
            (busy.to_string(), true),
            (conflicting.to_string(), false),
            (started.to_string(), false),
            (exhausted.to_string(), false),
            (
                json!({"error":{"type":"rate_limit_error"}}).to_string(),
                false,
            ),
            (format!("{}\ndata: [DONE]", busy), false),
            (busy.to_string().trim_end_matches('}').to_owned(), false),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::TOO_MANY_REQUESTS,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter([Ok(Bytes::from(body.clone()))])),
            };
            let SupplierInspection { response, quota } = inspect_direct_admission(
                response,
                Some(SupplierAdmissionAuthority::HttpJsonQueue),
                RetryPolicy::Legacy,
            )
            .await;
            assert_eq!(quota.can_retry_same_account(), expected, "{body}");
            let mut stream = response.into_parts().stream;
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from(body));
            assert!(stream.next().await.is_none());
        }
    }

    const CONCURRENCY_MESSAGE: &str = "You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again.";

    #[tokio::test]
    async fn concurrency403_requires_complete_error_only_evidence_and_preserves_wire() {
        let rejection =
            json!({"error":{"type":"access_terminated_error","message":CONCURRENCY_MESSAGE}});
        let mut extra_root = rejection.clone();
        extra_root["usage"] = json!({"total_tokens":1});
        let mut output = rejection.clone();
        output["error"]["output"] = json!(["already executed"]);
        let mut revoked = rejection.clone();
        revoked["error"]["code"] = json!("invalid_api_key");
        let bodies = [
            (serde_json::to_vec(&rejection).unwrap(), true),
            (serde_json::to_vec(&extra_root).unwrap(), false),
            (serde_json::to_vec(&output).unwrap(), false),
            (serde_json::to_vec(&revoked).unwrap(), false),
            (serde_json::to_vec(&json!({"error":{"type":"access_terminated_error","message":"Your access has been revoked."}})).unwrap(), false),
            (format!(r#"{{"error":{{"type":"access_terminated_error","type":"authentication_error","message":{}}}}}"#, serde_json::to_string(CONCURRENCY_MESSAGE).unwrap()).into_bytes(), false),
        ];
        let plan: crate::plugin::provider_forward::ProviderForwardContribution =
            serde_json::from_value(json!({
                "api_version": "provider-forward-v1", "provider_id": "kimi-oauth",
                "method": "post", "decision": "forward", "path": "host", "headers": {},
                "concurrency_refusal": {
                    "type": "access_terminated_error", "message": CONCURRENCY_MESSAGE
                }
            }))
            .unwrap();
        let plan = plan.compile().unwrap();
        for policy in [
            ConcurrencyPolicy::Legacy,
            ConcurrencyPolicy::Signed(plan.concurrency_refusal()),
        ] {
            for (body, expected) in &bodies {
                let chunks = vec![
                    Ok(Bytes::copy_from_slice(&body[..body.len() / 2])),
                    Ok(Bytes::copy_from_slice(&body[body.len() / 2..])),
                ];
                for content_length in [Some(body.len() as u64), None, Some(body.len() as u64 + 1)] {
                    let mut headers = HeaderMap::new();
                    headers.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    headers.insert(header::RETRY_AFTER, HeaderValue::from_static("30"));
                    let response = UpstreamResponse::Prefetched {
                        status: StatusCode::FORBIDDEN,
                        headers,
                        version: http::Version::HTTP_2,
                        content_length,
                        stream: Box::pin(stream::iter(chunks.clone())),
                    };
                    let SupplierInspection { response, quota } =
                        inspect_supplier_quota(response, policy).await;
                    let matched = *expected
                        && content_length.is_none_or(|length| length == body.len() as u64);
                    assert!(!quota.evidence.exhausted);
                    assert_eq!(quota.can_retry_same_account(), matched);
                    assert_eq!(quota.failover_proof().is_some(), matched);
                    if matched {
                        assert!(matches!(
                            quota.kind,
                            Some(UpstreamFailureKind::RateLimitedUntil {
                                exhausted: false,
                                ..
                            })
                        ));
                    } else {
                        assert_eq!(quota.kind, Some(UpstreamFailureKind::Authentication));
                    }
                    assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, chunks);
                }
            }
        }

        let valid = Bytes::from(serde_json::to_vec(&rejection).unwrap());
        for (content_type, encoding, chunks, want_read) in [
            // Syntactically complete prefixes are not evidence until EOF.
            (
                "application/json",
                None,
                vec![Ok(valid.clone()), Err("body interrupted")],
                2,
            ),
            // On either limit the prefix and unread tail remain with the response.
            (
                "application/json",
                None,
                vec![
                    Ok(valid.clone()),
                    Ok(Bytes::from(vec![b' '; upstream_error::MAX_ERROR_BYTES])),
                    Err("late reset"),
                ],
                2,
            ),
            (
                "text/event-stream",
                None,
                vec![Ok(valid.clone()), Err("late reset")],
                0,
            ),
            (
                "application/json",
                Some("gzip"),
                vec![Ok(valid), Err("late reset")],
                0,
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            if let Some(encoding) = encoding {
                headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
            }
            let read = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed = read.clone();
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::FORBIDDEN,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter(chunks.clone()).inspect(move |_| {
                    observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                })),
            };
            let SupplierInspection { response, quota } = inspect_supplier_quota(
                response,
                ConcurrencyPolicy::Signed(plan.concurrency_refusal()),
            )
            .await;
            assert!(!quota.can_retry_same_account());
            assert!(quota.failover_proof().is_none());
            assert_eq!(quota.diagnostic.is_some(), want_read > 0);
            assert!(!quota.needs_body_observation());
            assert_eq!(
                quota.kind,
                (want_read == 0).then_some(UpstreamFailureKind::Authentication)
            );
            assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), want_read);
            assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, chunks);
        }
    }

    #[tokio::test]
    async fn signed_retry_codes_narrow_http_and_stream_without_replaying_output() {
        use crate::plugin::provider_forward::ProviderForwardContribution;
        let manifest = json!({
            "api_version":"provider-forward-v1", "provider_id":"openai-codex",
            "method":"post", "decision":"forward", "path":"host", "headers":{},
            "retry_refusal":{
                "bad_request_types":["temporarily_unavailable"],
                "capacity_codes":["server_is_overloaded"],
                "rate_limit_codes":["rate_limit_exceeded"]
            }
        });
        for (field, value) in [
            ("bad_request_types", json!(["invalid_api_key"])),
            ("bad_request_types", json!(["usage_limit_reached"])),
            ("bad_request_types", json!(["authentication_error"])),
            ("bad_request_types", json!(["permission_error"])),
            (
                "bad_request_types",
                json!(["server_error", "unknown_error"]),
            ),
            ("capacity_codes", json!(["insufficient_quota"])),
            ("rate_limit_codes", json!(["rate_limited", "rate_limited"])),
        ] {
            let mut invalid = manifest.clone();
            invalid["retry_refusal"][field] = value;
            assert!(
                serde_json::from_value::<ProviderForwardContribution>(invalid)
                    .unwrap()
                    .compile()
                    .is_err()
            );
        }
        let plan = serde_json::from_value::<ProviderForwardContribution>(manifest)
            .unwrap()
            .compile()
            .unwrap();
        let policy = RetryPolicy::Signed(plan.retry_refusal.as_ref());
        for (code, expected) in [
            ("rate_limit_exceeded", true),
            ("rate_limited", false),
            ("server_is_overloaded", true),
            ("slow_down", false),
            ("insufficient_quota", false),
        ] {
            let body = json!({"error":{"code":code}});
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::TOO_MANY_REQUESTS,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter([Ok(Bytes::from(body.to_string()))])),
            };
            assert_eq!(
                inspect_direct_admission(
                    response,
                    Some(SupplierAdmissionAuthority::ReplayableCodex),
                    policy
                )
                .await
                .quota
                .can_retry_same_account(),
                expected,
                "{code}"
            );
            for prefix in [
                "",
                "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n",
            ] {
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                let event = json!({"type":"error","error":body["error"]});
                let chunk = Bytes::from(format!("{prefix}data: {event}\n\n"));
                let response = UpstreamResponse::for_test(
                    headers,
                    http::Version::HTTP_2,
                    vec![Ok(chunk.clone())],
                );
                let (original, _, replay) = inspect_stream(
                    response,
                    crate::provider::SseFramingLimits::default(),
                    &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
                    None,
                    policy,
                )
                .await;
                assert_eq!(replay, expected && prefix.is_empty(), "{code}");
                assert_eq!(
                    original.bytes_stream().collect::<Vec<_>>().await,
                    [Ok(chunk)]
                );
            }
        }
    }

    #[tokio::test]
    async fn rejection_followed_by_tool_output_never_authorizes_replay() {
        for code in ["rate_limit_exceeded", "server_is_overloaded"] {
            let rejection = Bytes::from(format!(
                "data: {{\"type\":\"error\",\"error\":{{\"code\":\"{code}\"}}}}\n\n"
            ));
            let tool = Bytes::from_static(
                b"data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n",
            );
            let combined = Bytes::from([&rejection[..], &tool[..]].concat());
            for (chunks, length, delayed) in [
                (vec![rejection.clone()], None, false),
                (vec![rejection.clone()], Some(rejection.len() as u64), false),
                (vec![combined.clone()], None, false),
                (vec![rejection.clone(), tool.clone()], None, false),
                (
                    vec![rejection.clone(), tool.clone()],
                    Some(combined.len() as u64),
                    false,
                ),
                (vec![rejection.clone(), tool.clone()], None, true),
            ] {
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                let original = chunks.clone();
                let response = UpstreamResponse::Prefetched {
                    status: StatusCode::OK,
                    headers,
                    version: http::Version::HTTP_2,
                    content_length: length,
                    stream: Box::pin(stream::iter(chunks.into_iter().enumerate()).then(
                        move |(index, chunk)| async move {
                            if delayed && index > 0 {
                                tokio::task::yield_now().await;
                            }
                            Ok(chunk)
                        },
                    )),
                };
                let (response, quota, replay) = classify_stream_quota_with_replay(
                    response,
                    crate::provider::SseFramingLimits::default(),
                    &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
                )
                .await;
                let terminal = original.as_slice() == std::slice::from_ref(&rejection);
                if code == "rate_limit_exceeded" {
                    assert_eq!(
                        quota
                            .expect("retain health evidence")
                            .failover_proof()
                            .is_some(),
                        terminal
                    );
                } else {
                    assert!(quota.is_none());
                }
                assert_eq!(replay, terminal, "{code} {original:?}");
                assert_eq!(
                    response.bytes_stream().collect::<Vec<_>>().await,
                    original.into_iter().map(Ok).collect::<Vec<_>>()
                );
            }
        }
    }

    #[tokio::test]
    async fn stream_replay_proof_leaves_broader_quota_classification_intact() {
        for (body, replay) in [
            (
                "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n",
                true,
            ),
            (
                "data: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_exceeded\"}}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\"},\"accepted\":true}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"in_progress\",\"error\":{\"code\":\"rate_limit_exceeded\"}}}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\ndata: {\"type\":\"response.created\"}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\ndata:",
                false,
            ),
            (
                "data: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"retry after plan window\"}}\n\n",
                false,
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let exact = Bytes::from_static(body.as_bytes());
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::OK,
                headers,
                version: http::Version::HTTP_2,
                content_length: Some(exact.len() as u64),
                stream: Box::pin(stream::iter([Ok(exact.clone())])),
            };
            let (reconstructed, quota, can_replay) = classify_stream_quota_with_replay(
                response,
                crate::provider::SseFramingLimits::default(),
                &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
            )
            .await;
            assert!(quota.is_some(), "{body}");
            assert_eq!(can_replay, replay, "{body}");
            assert_eq!(
                reconstructed.bytes_stream().collect::<Vec<_>>().await,
                [Ok(exact)]
            );
        }
    }

    #[tokio::test]
    async fn capacity_replay_is_not_quota_and_stops_on_execution_or_conflicting_evidence() {
        let failure = json!({"type":"response.failed","response":{"id":"resp-1","object":"response","status":"failed","error":{"code":"server_is_overloaded","message":"at capacity"}}});
        let event = |value: &Value| format!("data: {value}\n\n");
        let created = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n";
        let ordered = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\n";
        let sequenced = "data: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.in_progress\",\"sequence_number\":1,\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\n";
        let sequence_gap = "data: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.in_progress\",\"sequence_number\":2,\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\n";
        let duplicate = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\n";
        let created_tool = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"output\":[]}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n";
        let invalid_usage = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"output\":[],\"usage\":{\"input_tokens\":1}}}\n\n";
        let invalid_field = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"output\":[],\"accepted\":true}}\n\n";
        let late = event(&json!({"type":"response.output_text.delta","delta":"late"}));
        for (prefix, field, value, replay) in [
            ("", "usage", Value::Null, true),
            ("", "usage", json!({"input_tokens": 1}), false),
            ("", "output", json!([{"type":"function_call"}]), false),
            ("", "tool_calls", json!([{}]), false),
            ("", "status", json!("in_progress"), false),
            (
                "",
                "error",
                json!({"code":"slow_down","message":"Quota exhausted"}),
                false,
            ),
            (
                "",
                "error",
                json!({"code":"slow_down","accepted":true}),
                false,
            ),
            ("", "error", json!({"type":"overloaded_error"}), false),
            (
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\"}}\n\n",
                "usage",
                Value::Null,
                false,
            ),
            (
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
                "usage",
                Value::Null,
                false,
            ),
            (
                "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n",
                "usage",
                Value::Null,
                false,
            ),
            (created, "output", json!([]), true),
            (ordered, "output", json!([]), true),
            (sequenced, "sequence_number", json!(2), true),
            (sequenced, "sequence_number", json!(3), false),
            (sequence_gap, "output", json!([]), false),
            (duplicate, "output", json!([]), false),
            (created_tool, "output", json!([]), false),
            (invalid_usage, "output", json!([]), false),
            (invalid_field, "output", json!([]), false),
            (created, "id", json!("resp-2"), false),
            (created, "output", json!([{"type":"function_call"}]), false),
            (created, "tail", json!(late), false),
            (created, "tail", json!("data:"), false),
        ] {
            let mut failure = failure.clone();
            if !prefix.is_empty() && field != "output" {
                failure["response"]["output"] = json!([]);
            }
            let suffix = if field == "tail" {
                value.as_str().unwrap_or_default()
            } else if field == "sequence_number" {
                failure["sequence_number"] = value;
                ""
            } else {
                failure["response"][field] = value;
                ""
            };
            let body = Bytes::from(format!("{prefix}{}{suffix}", event(&failure)));
            let split_at = if prefix.is_empty() { 3 } else { prefix.len() };
            let split_chunks = vec![body.slice(..split_at), body.slice(split_at..)];
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            for chunks in [vec![body.clone()], split_chunks] {
                let response = UpstreamResponse::for_test(
                    headers.clone(),
                    http::Version::HTTP_2,
                    chunks.iter().cloned().map(Ok).collect(),
                );
                let (original, quota, can_replay) = classify_stream_quota_with_replay(
                    response,
                    crate::provider::SseFramingLimits::default(),
                    &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
                )
                .await;
                assert!(quota.is_none());
                assert_eq!(can_replay, replay, "{body:?}");
                assert_eq!(
                    original.bytes_stream().collect::<Vec<_>>().await,
                    chunks.into_iter().map(Ok).collect::<Vec<_>>()
                );
            }
        }

        let mut failure = failure;
        failure["response"]["output"] = json!([]);
        for bytes in [
            Bytes::from(created),
            Bytes::from(format!("{created}{}", event(&failure))),
        ] {
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::OK,
                headers: HeaderMap::from_iter([(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                )]),
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter([Ok(bytes.clone())]).chain(stream::pending())),
            };
            let (original, quota, can_replay) = classify_stream_quota_with_replay(
                response,
                crate::provider::SseFramingLimits::default(),
                &crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024),
            )
            .now_or_never()
            .expect("metadata must not wait for another chunk or EOF");
            assert!(quota.is_none());
            assert!(!can_replay);
            let mut raw = original.bytes_stream();
            assert_eq!(raw.next().await, Some(Ok(bytes)));
            assert!(futures_util::poll!(raw.next()).is_pending());
        }
    }

    #[tokio::test]
    async fn stream_quota_requires_complete_preoutput_evidence_and_preserves_wire() {
        for (body, rejected) in [
            (
                "data: {\"error\":{\"code\":\"insufficient_quota\"}}\n\n",
                true,
            ),
            (
                "event: error\ndata: {\"type\":\"error\",\"code\":\"rate_limit_exceeded\"}\n\n",
                true,
            ),
            (
                "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"usage_limit_reached\"}}}\n\n",
                true,
            ),
            (
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-a\",\"output\":[],\"usage\":null}}\n\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-a\",\"error\":{\"code\":\"insufficient_quota\"}}}\n\n",
                false,
            ),
            (
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"retry after plan window\"}}\n\n",
                true,
            ),
            (
                "data: {\"error\":{\"code\":null,\"type\":\"usage_limit_reached\"}}\n\n",
                true,
            ),
            (
                "data: {\"error\":{\"code\":\"insufficient_quota\",\"type\":\"rate_limit_error\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":\"invalid_api_key\",\"type\":\"usage_limit_reached\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":123,\"type\":\"usage_limit_reached\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"type\":\"overloaded_error\"}}\n\n",
                false,
            ),
            (
                ": heartbeat\n\ndata: {\"error\":{\"type\":\"rate_limit_error\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":\"invalid_api_key\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"message\":\"Insufficient quota\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"Invalid API key\"}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":\"insufficient_quota\",\"code\":\"invalid_api_key\"}}\n\n",
                false,
            ),
            (
                "event: response.completed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"insufficient_quota\"}}}\n\n",
                false,
            ),
            (
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"call-a\"}]}}]}\n\ndata: {\"error\":{\"code\":\"insufficient_quota\"}}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"response.failed\",\"response\":{\"usage\":{\"input_tokens\":4},\"error\":{\"code\":\"insufficient_quota\"}}}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"response.failed\",\"response\":{\"output\":[{\"type\":\"function_call\"}],\"error\":{\"code\":\"insufficient_quota\"}}}\n\n",
                false,
            ),
            (
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-a\"}}\n\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-b\",\"error\":{\"code\":\"insufficient_quota\"}}}\n\n",
                false,
            ),
            (
                "data: {\"error\":{\"code\":\"insufficient_quota\"}}\n",
                false,
            ),
        ] {
            for split in [1, body.len() / 2, body.len()] {
                let chunks = body
                    .as_bytes()
                    .chunks(split)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect::<Vec<_>>();
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                let memory = crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024);
                let response = UpstreamResponse::Prefetched {
                    status: StatusCode::OK,
                    headers,
                    version: http::Version::HTTP_2,
                    content_length: None,
                    stream: Box::pin(stream::iter(chunks.clone())),
                };
                let (response, evidence) = classify_stream_quota(
                    response,
                    crate::provider::SseFramingLimits::default(),
                    &memory,
                )
                .await;
                assert_eq!(evidence.is_some(), rejected, "{body} split={split}");
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, chunks);
                assert_eq!(memory.snapshot().0, 0);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closed_delivery_releases_inspection_budget_before_archive_drain() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let memory = crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024);
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        let prefix = Bytes::from_static(b"data: {");
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers,
            version: http::Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::iter([Ok(prefix.clone())]).chain(stream::pending())),
        };
        let inspect = inspect_stream(
            response,
            crate::provider::SseFramingLimits::default(),
            &memory,
            Some(&sender),
            RetryPolicy::Legacy,
        );
        tokio::pin!(inspect);
        assert!(futures_util::poll!(&mut inspect).is_pending());
        assert!(memory.snapshot().0 > 0);
        drop(receiver);
        let (response, _, retry) = inspect.await;
        assert!(!retry);
        assert_eq!(memory.snapshot().0, 0);
        let mut raw = response.bytes_stream();
        assert_eq!(raw.next().await, Some(Ok(prefix)));
        assert!(futures_util::poll!(raw.next()).is_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn stream_quota_uses_transport_timeout_and_cancellation_without_private_deadline() {
        for interrupted in [false, true] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let memory = crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024);
            let body =
                Bytes::from_static(b"data: {\"error\":{\"code\":\"insufficient_quota\"}}\n\n");
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::OK,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::once(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    if interrupted {
                        Err(upstream_response::UPSTREAM_READ_TIMEOUT)
                    } else {
                        Ok(body)
                    }
                })),
            };
            let (response, evidence) = classify_stream_quota(
                response,
                crate::provider::SseFramingLimits::default(),
                &memory,
            )
            .await;
            assert_eq!(evidence.is_some(), !interrupted);
            let chunks = response.bytes_stream().collect::<Vec<_>>().await;
            if interrupted {
                assert_eq!(chunks, vec![Err(upstream_response::UPSTREAM_READ_TIMEOUT)]);
            }
            assert_eq!(memory.snapshot().0, 0);
        }
        let memory = crate::gateway_body::memory::ProxyMemoryBudget::new(4 * 1024 * 1024);
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers,
            version: http::Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::once(async move {
                let _sender = sender;
                std::future::pending::<Result<Bytes, &'static str>>().await
            })),
        };
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                classify_stream_quota(
                    response,
                    crate::provider::SseFramingLimits::default(),
                    &memory
                ),
            )
            .await
            .is_err()
        );
        assert!(receiver.await.is_err());
        assert_eq!(memory.snapshot().0, 0);
    }

    #[test]
    fn quota_capacity_scope_keeps_ordinary_review_and_named_limits_distinct() {
        use crate::db::SupplierQuotaScope;
        for (extra, expected) in [
            (serde_json::json!({}), SupplierQuotaScope::OrdinaryCode),
            (
                serde_json::json!({"metered_feature":"code_review"}),
                SupplierQuotaScope::CodeReview,
            ),
            (
                serde_json::json!({"limit_name":"model-specific"}),
                SupplierQuotaScope::ModelSpecific,
            ),
            (
                serde_json::json!({"metered_feature":null,"limit_name":"model-specific"}),
                SupplierQuotaScope::ModelSpecific,
            ),
            (
                serde_json::json!({"metered_feature":"codex","limit_name":"model-specific"}),
                SupplierQuotaScope::Unknown,
            ),
            (
                serde_json::json!({"metered_feature":{}}),
                SupplierQuotaScope::Unknown,
            ),
        ] {
            let mut error =
                serde_json::json!({"type":"usage_limit_reached","resets_in_seconds":300});
            error
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let body = serde_json::to_vec(&serde_json::json!({"error":error})).unwrap();
            let evidence = quota_evidence(&HeaderMap::new(), Some(&body), NOW);
            assert!(evidence.exhausted);
            assert_eq!(evidence.capacity_scope, expected);
        }
        let body = br#"{"error":{"code":"insufficient_quota"}}"#;
        assert_eq!(
            quota_evidence(&HeaderMap::new(), Some(body), NOW).capacity_scope,
            SupplierQuotaScope::Unknown
        );
    }

    #[test]
    fn structured_quota_codes_reuse_safe_supplier_classification_not_message_substrings() {
        for body in [
            r#"{"error":{"code":"insufficient_user_quota","type":"new_api_error","message":"用户额度不足, private-canary"}}"#,
            r#"{"error":{"code":"insufficient_quota"}}"#,
            r#"{"error":{"type":"insufficient_quota"}}"#,
        ] {
            assert!(quota_evidence(&HeaderMap::new(), Some(body.as_bytes()), NOW).exhausted);
        }
        for body in [
            r#"{"error":{"code":"invalid_api_key","message":"Invalid API key"}}"#,
            r#"{"error":{"code":"insufficient_user_quota","message":"Invalid API key"}}"#,
            r#"{"error":{"type":"usage_limit_reached","code":"invalid_api_key","message":"Insufficient quota"}}"#,
            r#"{"error":{"message":"The upstream account has insufficient quota"}}"#,
            r#"{"error":{"code":"insufficient_quota","code":"invalid_api_key"}}"#,
            r#"{"error":"permission denied","code":"insufficient_quota"}"#,
            r#"{"error":{"code":"insufficient_quota","message":"Insufficient quota","msg":"Invalid API key"}}"#,
        ] {
            assert!(
                !quota_evidence(&HeaderMap::new(), Some(body.as_bytes()), NOW).exhausted,
                "{body}"
            );
        }
    }

    #[tokio::test]
    async fn forbidden_capture_requires_complete_json_and_preserves_every_original_chunk() {
        for (body, content_type, exhausted) in [
            (
                r#"{"error":{"code":"insufficient_user_quota"}}"#,
                "application/json",
                true,
            ),
            (
                r#"{"error":{"code":"invalid_api_key"}}"#,
                "application/json",
                false,
            ),
            (
                r#"{"error":{"code":"insufficient_user_quota"}}"#,
                "text/html",
                false,
            ),
            (
                r#"{"error":{"code":"insufficient_user_quota"}}"#,
                "text/event-stream",
                false,
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            let chunks = vec![Ok(Bytes::from(body.to_owned()))];
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::FORBIDDEN,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter(chunks.clone())),
            };
            let SupplierInspection { response, quota } = classify_supplier_quota(response).await;
            assert_eq!(quota.evidence.exhausted, exhausted);
            assert!(!quota.needs_body_observation());
            assert!(!quota.can_retry_same_account());
            assert_eq!(quota.failover_proof().is_some(), exhausted);
            assert_eq!(
                quota.diagnostic.is_some(),
                content_type == "application/json"
            );
            assert_eq!(
                quota.kind.expect("complete 403 classification").as_str(),
                if exhausted {
                    "quota_exhausted"
                } else {
                    "authentication"
                }
            );
            assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, chunks);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_http_preview_keeps_one_diagnostic_and_the_unread_tail_without_replay() {
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("30"));
            let prefix = Bytes::from_static(br#"{"error":{"code":"insufficient_"#);
            let tail = Bytes::from_static(br#"quota","resets_in_seconds":60}}"#);
            let (release, released) = tokio::sync::oneshot::channel();
            let response = UpstreamResponse::Prefetched {
                status,
                headers,
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(
                    stream::iter([Ok(prefix.clone())])
                        .chain(stream::once(async move { Ok(released.await.unwrap()) })),
                ),
            };
            let started = tokio::time::Instant::now();
            let SupplierInspection { response, quota } = inspect_direct_admission(
                response,
                (status == StatusCode::SERVICE_UNAVAILABLE)
                    .then_some(SupplierAdmissionAuthority::ReplayableCodex),
                RetryPolicy::Legacy,
            )
            .await;
            assert_eq!(started.elapsed(), upstream_error::MAX_ERROR_WAIT);
            assert_eq!(
                quota.needs_body_observation(),
                status != StatusCode::SERVICE_UNAVAILABLE
            );
            if status == StatusCode::FORBIDDEN {
                assert_eq!(quota.kind, None);
            } else if status == StatusCode::TOO_MANY_REQUESTS {
                assert!(matches!(
                    quota.kind,
                    Some(UpstreamFailureKind::RateLimitedUntil {
                        exhausted: false,
                        ..
                    })
                ));
            }
            assert!(!quota.evidence.exhausted);
            assert!(!quota.can_retry_same_account());
            assert!(quota.failover_proof().is_none());
            assert!(String::from_utf8_lossy(&quota.diagnostic.unwrap().body).contains("timed out"));
            release.send(tail.clone()).unwrap();
            let headers = response.headers().clone();
            let chunks = response.bytes_stream().collect::<Vec<_>>().await;
            assert_eq!(chunks, [Ok(prefix), Ok(tail)]);
            let body: Vec<u8> = chunks.into_iter().flat_map(Result::unwrap).collect();
            let late = quota_evidence(&headers, Some(&body), NOW);
            assert!(late.exhausted);
            assert_eq!(late.reset_at, Some(NOW + 60_000));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_rejection_preserves_shared_transport_deadline_and_read_errors() {
        use crate::api::proxy::upstream_response::{
            UPSTREAM_READ_TIMEOUT, UPSTREAM_REQUEST_TIMEOUT,
        };
        for status in [StatusCode::FORBIDDEN, StatusCode::TOO_MANY_REQUESTS] {
            for (request_seconds, read_seconds, error) in [
                (5, 1, UPSTREAM_READ_TIMEOUT),
                (1, 5, UPSTREAM_REQUEST_TIMEOUT),
            ] {
                let prefix = Bytes::from_static(br#"{"error":{"code":"insufficient_quota""#);
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                let response = UpstreamResponse::Prefetched {
                    status,
                    headers,
                    version: http::Version::HTTP_2,
                    content_length: None,
                    stream: Box::pin(stream::iter([Ok(prefix.clone())]).chain(stream::once(
                        async {
                            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                            Ok(Bytes::from_static(b"}}"))
                        },
                    ))),
                }
                .with_body_timeouts(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(request_seconds),
                    std::time::Duration::from_secs(read_seconds),
                );
                let SupplierInspection { response, quota } =
                    classify_supplier_quota(response).await;
                assert!(!quota.needs_body_observation());
                assert!(!quota.evidence.exhausted);
                assert!(!quota.can_retry_same_account());
                assert!(quota.failover_proof().is_none());
                assert_eq!(
                    quota.diagnostic.unwrap().terminal_cause,
                    upstream_response::terminal_cause_from_stream_error(error)
                );
                assert_eq!(
                    quota.kind,
                    if status == StatusCode::FORBIDDEN {
                        None
                    } else {
                        Some(UpstreamFailureKind::RateLimited)
                    }
                );
                assert_eq!(
                    response.bytes_stream().collect::<Vec<_>>().await,
                    vec![Ok(prefix), Err(error)]
                );
            }
        }
    }

    #[tokio::test]
    async fn cancellation_drops_the_owned_rejection_body() {
        let (polled, body_polled) = tokio::sync::oneshot::channel();
        let (owned, body_dropped) = tokio::sync::oneshot::channel::<()>();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::FORBIDDEN,
            headers,
            version: http::Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::once(async move {
                let _owned = owned;
                polled.send(()).unwrap();
                std::future::pending::<Result<Bytes, &'static str>>().await
            })),
        };
        let task = tokio::spawn(classify_supplier_quota(response));
        body_polled.await.unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        assert!(body_dropped.await.is_err());
    }

    #[test]
    fn unknown_malformed_and_duplicate_resets_remain_unknown() {
        let mut headers = HeaderMap::new();
        let exhausted = br#"{"error":{"type":"usage_limit_reached","resets_at":"tomorrow","resets_in_seconds":-3}}"#;
        for value in ["", "-1", "garbage", "9999999999999999999999999999"] {
            headers.insert(header::RETRY_AFTER, HeaderValue::from_str(value).unwrap());
            let evidence = quota_evidence(&headers, Some(exhausted), NOW);
            assert!(evidence.exhausted);
            assert_eq!(evidence.reset_at, None);
            assert_eq!(evidence.reset_source, "unknown");
        }
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("120"));
        let evidence = quota_evidence(&headers, Some(exhausted), NOW);
        assert_eq!(evidence.reset_at, Some(NOW + 120_000));
        assert_eq!(evidence.reset_source, "retry_after");
        headers.append(header::RETRY_AFTER, HeaderValue::from_static("60"));
        assert_eq!(
            quota_evidence(&headers, Some(exhausted), NOW).reset_at,
            None
        );
        let evidence = quota_evidence(
            &HeaderMap::new(),
            Some(br#"{"error":{"type":"usage_limit_reached","resets_in_seconds":42}}"#),
            NOW,
        );
        assert_eq!(evidence.reset_at, Some(NOW + 42_000));
        assert_eq!(evidence.reset_source, "provider_reset");
        assert!(
            !quota_evidence(
                &HeaderMap::new(),
                Some(br#"{"error":{"type":"rate_limit_error"}}"#),
                NOW
            )
            .exhausted
        );
    }

    #[test]
    fn exact_exhaustion_reset_and_header_are_bounded_and_distinct_from_throttling() {
        let headers = HeaderMap::new();
        for (body, seconds) in [
            (
                r#"{"error":{"type":"usage_limit_reached","resets_at":1700003600,"resets_in_seconds":1}}"#,
                3600,
            ),
            (
                r#"{"type":"usage_limit_reached","resets_in_seconds":123}"#,
                123,
            ),
        ] {
            assert_eq!(
                quota_failure_kind(&quota_evidence(&headers, Some(body.as_bytes()), NOW)),
                UpstreamFailureKind::RateLimitedUntil {
                    exhausted: true,
                    until: NOW + seconds * 1000
                }
            );
        }
        for body in [
            r#"{"error":{"type":"rate_limit_error","resets_in_seconds":3600}}"#,
            r#"{"error":{"message":"usage_limit_reached"}}"#,
            r#"{"error":{"type":"usage_limit_reached","type":"rate_limit_error"}}"#,
            "not json",
        ] {
            assert_eq!(
                quota_failure_kind(&quota_evidence(&headers, Some(body.as_bytes()), NOW)),
                UpstreamFailureKind::RateLimited
            );
        }
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("999999999"));
        assert_eq!(
            quota_failure_kind(&quota_evidence(&headers, None, NOW)),
            UpstreamFailureKind::RateLimitedUntil {
                exhausted: false,
                until: NOW + 999999999000
            }
        );
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("-1"));
        assert_eq!(
            quota_failure_kind(&quota_evidence(&headers, None, NOW)),
            UpstreamFailureKind::RateLimited
        );
        headers.insert(
            header::RETRY_AFTER,
            HeaderValue::from_static("Tue, 14 Nov 2023 23:13:20 GMT"),
        );
        assert_eq!(
            quota_failure_kind(&quota_evidence(&headers, None, NOW)),
            UpstreamFailureKind::RateLimitedUntil {
                exhausted: false,
                until: NOW + 3_600_000
            }
        );
        headers.append(header::RETRY_AFTER, HeaderValue::from_static("1"));
        assert_eq!(
            quota_failure_kind(&quota_evidence(&headers, None, NOW)),
            UpstreamFailureKind::RateLimited
        );
    }

    #[tokio::test]
    async fn bounded_capture_preserves_original_chunks_and_transport_failure() {
        for chunks in [
            vec![Ok(Bytes::from_static(
                b"{\"error\":{\"type\":\"usage_limit_reached\"}}",
            ))],
            vec![
                Ok(Bytes::from(vec![b'x'; MAX_BODY + 1])),
                Ok(Bytes::from_static(b"tail")),
            ],
            vec![Ok(Bytes::from_static(b"partial")), Err("upstream_stream")],
        ] {
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::TOO_MANY_REQUESTS,
                headers: HeaderMap::new(),
                version: http::Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter(chunks.clone())),
            };
            let SupplierInspection { response, quota } = classify_supplier_quota(response).await;
            assert!(!quota.needs_body_observation());
            assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, chunks);
        }
    }

    #[tokio::test]
    async fn infinitely_ready_empty_chunks_stop_at_chunk_budget_and_preserve_suffix() {
        let polled = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = polled.clone();
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::TOO_MANY_REQUESTS,
            headers: HeaderMap::new(),
            version: http::Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::repeat_with(move || {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Bytes::new())
            })),
        };
        let SupplierInspection { response, quota } = classify_supplier_quota(response).await;
        let captured = polled.load(std::sync::atomic::Ordering::SeqCst);
        assert!(captured <= MAX_CHUNKS);
        assert_eq!(quota.kind, Some(UpstreamFailureKind::RateLimited));
        assert!(quota.needs_body_observation());
        assert!(quota.failover_proof().is_none());
        let chunks = response
            .bytes_stream()
            .take(captured + 2)
            .collect::<Vec<_>>()
            .await;
        assert_eq!(chunks, vec![Ok(Bytes::new()); captured + 2]);
        assert_eq!(
            polled.load(std::sync::atomic::Ordering::SeqCst),
            captured + 2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delayed429_body_uses_transport_policy_and_preserves_original_chunks() {
        let prefix = Bytes::from_static(b"{\"error\":");
        let suffix = Bytes::from_static(b"{\"type\":\"usage_limit_reached\"}}");
        let expected = vec![Ok(prefix.clone()), Ok(suffix.clone())];
        let delayed = stream::once(async move {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            Ok(suffix)
        });
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::TOO_MANY_REQUESTS,
            headers: HeaderMap::new(),
            version: http::Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::once(async move { Ok(prefix) }).chain(delayed)),
        };
        let (response, kind) = classify_rate_limit(response).await;
        assert!(matches!(
            kind,
            UpstreamFailureKind::RateLimitedUntil {
                exhausted: true,
                ..
            }
        ));
        assert_eq!(response.bytes_stream().collect::<Vec<_>>().await, expected);
    }
}

#[cfg(test)]
mod direct_deepseek_proof_tests {
    use super::*;
    #[test]
    fn documented429_still_requires_unambiguous_temporary_error_without_execution() {
        for error in [
            serde_json::json!({"message":"Rate limit exceeded"}),
            serde_json::json!({"message":"Too many requests","type":"rate_limit_error","param":null,"code":null}),
        ] {
            assert!(direct_temporary_rejection(
                &serde_json::json!({"error":error}),
                None
            ));
        }
        for value in [
            serde_json::json!({"error":{}}),
            serde_json::json!({"error":{"message":"unknown"}}),
            serde_json::json!({"error":{"code":"insufficient_quota","message":"Rate limit exceeded"}}),
            serde_json::json!({"error":{"code":"ModelAccountTpmRateLimitExceeded"}}),
            serde_json::json!({"error":{"code":"rate_limit_exceeded","usage":{"total_tokens":1}}}),
            serde_json::json!({"error":{"code":"rate_limit_exceeded"},"id":"accepted"}),
            serde_json::json!({"error":{"code":"rate_limit_exceeded"},"output":["partial"]}),
        ] {
            assert!(!direct_temporary_rejection(&value, None));
        }
        assert!(crate::api::sse::parse_unique_json(
            br#"{"error":{"code":"rate_limit_exceeded"},"error":{"code":"rate_limit_exceeded"}}"#
        ).is_err());
        for error in [
            serde_json::json!({"type":"ModelAccountTpmRateLimitExceeded"}),
            serde_json::json!({"type":"rate_limit_error","message":"Insufficient Balance"}),
            serde_json::json!({"type":"rate_limit_error","message":"request already accepted"}),
        ] {
            assert!(!direct_temporary_rejection(
                &serde_json::json!({"error":error}),
                None
            ));
        }
    }
}
