use super::conversation_hints::safe_conversation_hint;
use super::*;

mod diagnostics;
use diagnostics::UsageRejection;
pub(super) use diagnostics::observe_buffered_usage_rejection;

/// Result of bounded usage extraction from a buffered JSON or SSE body.
pub(super) enum ExtractedUsage {
    Missing,
    Valid(TokenUsage),
    Invalid,
}

/// Chat and Responses must pass JSON validation regardless of the media type.
/// Only protocols without that guarantee need the Content-Type hint.
pub(super) fn extract_buffered_usage_checked(
    body: &[u8],
    driver: &str,
    protocol: Protocol,
    capture_json_usage: bool,
) -> Result<ExtractedUsage, &'static str> {
    match protocol {
        Protocol::OpenAiChat if driver == crate::oauth::managed::kimi::PROVIDER_DRIVER => {
            let Ok(value) = crate::api::sse::parse_unique_json(body) else {
                // Preserve envelope errors ahead of Kimi's duplicate-key rejection.
                validate_buffered_chat_success(body)?;
                return Ok(ExtractedUsage::Invalid);
            };
            validate_buffered_chat_value(&value)?;
            Ok(kimi_chat_usage(value))
        }
        Protocol::OpenAiChat => validate_buffered_chat_usage(body),
        Protocol::OpenAiResponses | Protocol::OpenAiResponsesCompact => {
            validate_buffered_responses_success(body)?;
            Ok(extract_usage_checked(body))
        }
        _ if capture_json_usage => Ok(extract_usage_checked(body)),
        _ => Ok(ExtractedUsage::Missing),
    }
}

/// Only Kimi's native buffered Chat uses its top-level cache spelling.
fn kimi_chat_usage(mut value: Value) -> ExtractedUsage {
    let Some(usage) = value.get("usage").filter(|usage| !usage.is_null()) else {
        return ExtractedUsage::Missing;
    };
    let Ok(mut usage) = crate::api::kimi_transport::usage::normalize(usage) else {
        return ExtractedUsage::Invalid;
    };
    // The shared normalizer owns field, range and total validation for every
    // Kimi transport. This boundary only checks conservation after conversion.
    let input = usage["prompt_tokens"]
        .as_i64()
        .expect("validated prompt count");
    let output = usage["completion_tokens"]
        .as_i64()
        .expect("validated completion count");
    if usage.get("prompt_tokens_details") == Some(&Value::Null) {
        usage
            .as_object_mut()
            .expect("normalizer returns object")
            .remove("prompt_tokens_details");
    }
    if let Some(details) = usage
        .get_mut("prompt_tokens_details")
        .and_then(Value::as_object_mut)
        && details.get("cached_tokens") == Some(&Value::Null)
    {
        details.remove("cached_tokens");
    }
    let cached = usage
        .pointer("/prompt_tokens_details/cached_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    value["usage"] = usage;
    match usage_from_value_checked(&value) {
        Ok(Some(usage))
            if usage.output_tokens == output
                && usage.cached_input_tokens == cached
                && usage.input_tokens.checked_add(usage.cached_input_tokens) == Some(input) =>
        {
            ExtractedUsage::Valid(usage)
        }
        Ok(Some(_)) => ExtractedUsage::Invalid,
        Ok(None) => ExtractedUsage::Missing,
        Err(()) => ExtractedUsage::Invalid,
    }
}

pub(super) fn merge_streaming_usage(current: &mut TokenUsage, next: TokenUsage) -> Result<(), ()> {
    let coverage = next.cache_coverage.or(current.cache_coverage);
    current.input_tokens = current.input_tokens.max(next.input_tokens);
    current.cached_input_tokens = current.cached_input_tokens.max(next.cached_input_tokens);
    current.cache_write_tokens = current.cache_write_tokens.max(next.cache_write_tokens);
    current.output_tokens = current.output_tokens.max(next.output_tokens);
    current.cache_coverage = coverage.filter(|value| {
        value.read_tokens == current.cached_input_tokens
            && value
                .inclusive_input_tokens
                .is_none_or(|input| input == current.total_input_tokens())
    });
    if let Some(next_tier) = next.service_tier {
        match current.service_tier.as_deref() {
            None => current.service_tier = Some(next_tier),
            Some(current_tier) if current_tier == next_tier => {}
            Some(_) => return Err(()),
        }
    }
    Ok(())
}

pub(super) fn extract_usage_from_value_checked(value: &Value) -> ExtractedUsage {
    match usage_from_value_checked(value) {
        Ok(Some(usage)) => ExtractedUsage::Valid(usage),
        Ok(None) => ExtractedUsage::Missing,
        Err(()) => ExtractedUsage::Invalid,
    }
}

pub(super) fn extract_usage_checked(body: &[u8]) -> ExtractedUsage {
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        return extract_usage_from_value_checked(&value);
    }
    let mut result: Option<TokenUsage> = None;
    for line in body.split(|byte| *byte == b'\n') {
        let Some(line) = line
            .strip_prefix(b"data: ")
            .or_else(|| line.strip_prefix(b"data:"))
        else {
            continue;
        };
        let line = trim_ascii_whitespace(line);
        if line.is_empty() || line == b"[DONE]" {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(line) else {
            return ExtractedUsage::Invalid;
        };
        match usage_from_value_checked(&value) {
            Err(()) => return ExtractedUsage::Invalid,
            Ok(None) => continue,
            Ok(Some(next)) => {
                let current = result.get_or_insert_with(TokenUsage::default);
                if merge_streaming_usage(current, next).is_err() {
                    return ExtractedUsage::Invalid;
                }
            }
        }
    }
    match result {
        Some(usage) => ExtractedUsage::Valid(usage),
        None => ExtractedUsage::Missing,
    }
}

/// A completed Responses event sometimes carries the entire output and usage
/// instead of preceding output-delta events. It must durably start delivery
/// before forwarding in that shape; a pure terminal lifecycle marker does not.
pub(super) fn completed_response_has_billable_result(value: &Value) -> bool {
    let Some(response) = value.get("response").and_then(Value::as_object) else {
        return false;
    };
    response
        .get("output")
        .and_then(Value::as_array)
        .is_some_and(|output| !output.is_empty())
        || response
            .get("usage")
            .and_then(Value::as_object)
            .is_some_and(|usage| !usage.is_empty())
}

pub(super) fn trim_ascii_whitespace(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

pub(super) fn should_capture_buffered_usage(
    is_sse: bool,
    content_type: Option<&HeaderValue>,
) -> bool {
    if is_sse {
        return false;
    }
    let Some(media_type) = content_type
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
    else {
        // Some compatible upstreams omit Content-Type even though their body
        // is JSON. Preserve the existing usage parsing contract for them.
        return content_type.is_none();
    };
    media_type.eq_ignore_ascii_case("application/json")
        || media_type
            .get(media_type.len().saturating_sub("+json".len())..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case("+json"))
}

#[cfg(test)]
pub(super) fn completed_response_id(
    status: StatusCode,
    transport_complete: bool,
    responses_sse: bool,
    streamed_response_id: Option<String>,
    buffered_tail: &[u8],
) -> Option<String> {
    if !status.is_success() || !transport_complete {
        return None;
    }
    if responses_sse {
        streamed_response_id
    } else {
        extract_response_id(buffered_tail)
    }
}

pub(super) fn extract_response_id(body: &[u8]) -> Option<String> {
    const MAX_RESPONSE_ID_SCAN_BYTES: usize = 2 * 1024 * 1024;

    fn id_from_value(value: &Value) -> Option<String> {
        value
            .pointer("/response/id")
            .or_else(|| value.get("id"))
            .and_then(Value::as_str)
            .and_then(safe_conversation_hint)
    }

    let body = body.get(..body.len().min(MAX_RESPONSE_ID_SCAN_BYTES))?;
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        return id_from_value(&value);
    }

    let mut top_level_id = None;
    for line in body.split(|byte| *byte == b'\n') {
        let Some(data) = line.strip_prefix(b"data:") else {
            continue;
        };
        let data = data.strip_prefix(b" ").unwrap_or(data);
        let data = data.strip_suffix(b"\r").unwrap_or(data);
        if data == b"[DONE]" {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(data) else {
            continue;
        };
        if let Some(response_id) = value
            .pointer("/response/id")
            .and_then(Value::as_str)
            .and_then(safe_conversation_hint)
        {
            return Some(response_id);
        }
        if top_level_id.is_none() {
            top_level_id = value
                .get("id")
                .and_then(Value::as_str)
                .and_then(safe_conversation_hint);
        }
    }
    top_level_id
}

pub(super) fn usage_from_value_checked(value: &Value) -> Result<Option<TokenUsage>, ()> {
    usage_from_value_diagnosed(value).map_err(|_| ())
}

fn usage_from_value_diagnosed(value: &Value) -> Result<Option<TokenUsage>, UsageRejection> {
    let Some(usage) = value
        .get("usage")
        .or_else(|| value.pointer("/message/usage"))
        .or_else(|| value.pointer("/response/usage"))
    else {
        return Ok(None);
    };
    if usage.is_null() {
        return Ok(None);
    }
    let usage = usage
        .as_object()
        .ok_or(UsageRejection::InvalidType("usage"))?;
    let integer = |field: &'static str| -> Result<Option<i64>, UsageRejection> {
        usage
            .get(field)
            .map(|value| value.as_i64().ok_or(UsageRejection::InvalidType(field)))
            .transpose()
    };
    let input = match integer("input_tokens")? {
        Some(value) => Some(value),
        None => integer("prompt_tokens")?,
    };
    let output = match integer("output_tokens")? {
        Some(value) => Some(value),
        None => integer("completion_tokens")?,
    };
    let cache_hit = integer("prompt_cache_hit_tokens")?;
    let cache_miss = integer("prompt_cache_miss_tokens")?;
    for (field, count) in [
        ("reported_input_tokens", input),
        ("reported_output_tokens", output),
        ("prompt_cache_hit_tokens", cache_hit),
        ("prompt_cache_miss_tokens", cache_miss),
    ] {
        if count.is_some_and(|count| !(0..=MAX_REPORTED_TOKENS).contains(&count)) {
            return Err(UsageRejection::OutOfRange(field));
        }
    }
    let (reported_input, output) = match (input, output) {
        (Some(input), Some(output)) => (input, output),
        (Some(input), None) => (input, 0),
        (None, Some(output)) => (0, output),
        // Some OpenAI-compatible providers emit a metadata-only `usage`
        // object (for example only `total_tokens`). Treat that exactly like
        // omitted usage so the caller records usage as not observed. A present
        // input/output field with an invalid type still fails above.
        (None, None) => return Ok(None),
    };
    let details_integer = |details_field: &'static str| -> Result<Option<i64>, UsageRejection> {
        let Some(details) = usage
            .get(details_field)
            .filter(|details| details_field != "prompt_tokens_details" || !details.is_null())
        else {
            return Ok(None);
        };
        let details = details
            .as_object()
            .ok_or(UsageRejection::InvalidType(details_field))?;
        details
            .get("cached_tokens")
            .filter(|value| details_field != "prompt_tokens_details" || !value.is_null())
            .map(|value| {
                value
                    .as_i64()
                    .ok_or(UsageRejection::InvalidCachedType(details_field))
            })
            .transpose()
    };
    let mut cached_input = match details_integer("input_tokens_details")? {
        Some(value) => value,
        None => match details_integer("prompt_tokens_details")? {
            Some(value) => value,
            None => integer("cache_read_input_tokens")?.unwrap_or_default(),
        },
    };
    if cache_hit.is_some() || cache_miss.is_some() {
        let prompt = integer("prompt_tokens")?.ok_or(UsageRejection::MissingPromptTokens)?;
        if input != Some(prompt) || !(0..=MAX_REPORTED_TOKENS).contains(&prompt) {
            return Err(UsageRejection::InvalidPromptAlias);
        }
        if let Some(hit) = cache_hit {
            for reported in [
                details_integer("input_tokens_details")?,
                details_integer("prompt_tokens_details")?,
                integer("cache_read_input_tokens")?,
            ]
            .into_iter()
            .flatten()
            {
                if reported != hit {
                    return Err(UsageRejection::ConflictingCacheAliases);
                }
            }
            cached_input = hit;
        }
        if let Some(miss) = cache_miss
            && cached_input.checked_add(miss) != Some(prompt)
        {
            return Err(UsageRejection::CacheNonconservation);
        }
    }
    let cache_write = if let Some(value) = integer("cache_creation_input_tokens")? {
        value
    } else if let Some(details) = usage.get("cache_creation") {
        let details = details
            .as_object()
            .ok_or(UsageRejection::InvalidType("cache_creation"))?;
        let detail_integer = |field: &'static str| -> Result<i64, UsageRejection> {
            details
                .get(field)
                .map(|value| value.as_i64().ok_or(UsageRejection::InvalidType(field)))
                .transpose()
                .map(Option::unwrap_or_default)
        };
        detail_integer("ephemeral_5m_input_tokens")?
            .checked_add(detail_integer("ephemeral_1h_input_tokens")?)
            .ok_or(UsageRejection::CacheWriteOverflow)?
    } else {
        0
    };
    // OpenAI prompt/input counts include cached tokens; Anthropic input_tokens
    // excludes its separately reported cache read/write counters.
    let input_includes_cache = usage.contains_key("input_tokens_details")
        || usage.contains_key("prompt_tokens_details")
        || usage.contains_key("prompt_tokens");
    let uncached_input = if input_includes_cache {
        reported_input
            .checked_sub(cached_input)
            .and_then(|value| value.checked_sub(cache_write))
            .ok_or(UsageRejection::InputArithmeticOverflow)?
    } else {
        reported_input
    };
    let service_tier_value = value
        .get("service_tier")
        .or_else(|| value.pointer("/response/service_tier"));
    let service_tier = match service_tier_value {
        None | Some(Value::Null) => None,
        Some(value) => {
            let tier = value
                .as_str()
                .ok_or(UsageRejection::InvalidType("service_tier"))?;
            if !is_supported_service_tier(tier) {
                return Err(UsageRejection::UnsupportedServiceTier);
            }
            Some(tier.to_owned())
        }
    };
    let read_observed = usage.get("cache_read_observed") != Some(&Value::Bool(false))
        && (details_integer("input_tokens_details")?.is_some()
            || details_integer("prompt_tokens_details")?.is_some()
            || integer("cache_read_input_tokens")?.is_some()
            || cache_hit.is_some());
    let write_observed = integer("cache_creation_input_tokens")?.is_some()
        || usage.get("cache_creation").is_some_and(|value| {
            value
                .get("ephemeral_5m_input_tokens")
                .and_then(Value::as_i64)
                .is_some()
                && value
                    .get("ephemeral_1h_input_tokens")
                    .and_then(Value::as_i64)
                    .is_some()
        });
    let cache_coverage = if usage.get("cache_usage_complete") != Some(&Value::Bool(false))
        && input.is_some()
        && read_observed
        && (input_includes_cache || write_observed)
    {
        crate::model::CacheUsageCoverage::new(
            cached_input,
            if input_includes_cache {
                reported_input
            } else {
                reported_input
                    .checked_add(cached_input)
                    .and_then(|value| value.checked_add(cache_write))
                    .ok_or(UsageRejection::InputArithmeticOverflow)?
            },
        )
    } else if read_observed {
        crate::model::CacheUsageCoverage::read_only(cached_input)
    } else {
        None
    };
    let parsed = TokenUsage {
        input_tokens: uncached_input,
        cached_input_tokens: cached_input,
        cache_write_tokens: cache_write,
        output_tokens: output,
        service_tier,
        cache_coverage,
    };
    for (field, tokens) in [
        ("normalized_input_tokens", parsed.input_tokens),
        ("normalized_cached_input_tokens", parsed.cached_input_tokens),
        ("normalized_cache_write_tokens", parsed.cache_write_tokens),
        ("normalized_output_tokens", parsed.output_tokens),
    ] {
        if !(0..=MAX_REPORTED_TOKENS).contains(&tokens) {
            return Err(UsageRejection::OutOfRange(field));
        }
    }
    parsed
        .input_tokens
        .checked_add(parsed.cached_input_tokens)
        .and_then(|tokens| tokens.checked_add(parsed.cache_write_tokens))
        .ok_or(UsageRejection::InputArithmeticOverflow)?;
    Ok(Some(parsed))
}

#[cfg(test)]
pub(super) fn usage_from_value(value: &Value) -> Option<TokenUsage> {
    usage_from_value_checked(value).ok().flatten()
}

#[cfg(test)]
mod cache_coverage_tests {
    use super::*;

    #[test]
    fn reported_input_range_precedes_cache_subtraction() {
        for (input_field, output_field, details_field) in [
            (
                "prompt_tokens",
                "completion_tokens",
                "prompt_tokens_details",
            ),
            ("input_tokens", "output_tokens", "input_tokens_details"),
        ] {
            for input in [MAX_REPORTED_TOKENS, MAX_REPORTED_TOKENS + 1] {
                let mut usage = serde_json::json!({});
                usage[input_field] = serde_json::json!(input);
                usage[output_field] = serde_json::json!(1);
                usage[details_field] = serde_json::json!({"cached_tokens":11});
                let parsed = usage_from_value_checked(&serde_json::json!({"usage":usage}));
                if input == MAX_REPORTED_TOKENS {
                    let parsed = parsed.unwrap().unwrap();
                    assert_eq!(parsed.input_tokens, input - 11);
                    assert_eq!(parsed.cached_input_tokens, 11);
                    assert_eq!(parsed.output_tokens, 1);
                } else {
                    assert!(parsed.is_err());
                }
            }
        }
    }

    #[test]
    fn cache_presence_preserves_financial_counts_and_compatible_denominators() {
        for (value, coverage) in [
            (
                serde_json::json!({"prompt_tokens":100,"completion_tokens":20}),
                None,
            ),
            (
                serde_json::json!({"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":0}}),
                crate::model::CacheUsageCoverage::new(0, 100),
            ),
            (
                serde_json::json!({"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":40}}),
                crate::model::CacheUsageCoverage::new(40, 100),
            ),
            (
                serde_json::json!({"input_tokens":60,"output_tokens":20,"cache_read_input_tokens":30,"cache_creation_input_tokens":10}),
                crate::model::CacheUsageCoverage::new(30, 100),
            ),
            (
                serde_json::json!({"input_tokens":60,"output_tokens":20,"cache_read_input_tokens":30}),
                crate::model::CacheUsageCoverage::read_only(30),
            ),
            (
                serde_json::json!({"output_tokens":20,"input_tokens_details":{"cached_tokens":0}}),
                crate::model::CacheUsageCoverage::read_only(0),
            ),
            (
                serde_json::json!({"prompt_tokens":0,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":0}}),
                crate::model::CacheUsageCoverage::new(0, 0),
            ),
        ] {
            let parsed = usage_from_value_checked(&serde_json::json!({"usage":value}))
                .unwrap()
                .unwrap();
            assert_eq!(parsed.cache_coverage, coverage);
            assert_eq!(parsed.output_tokens, 20);
            if let Some(coverage) = coverage {
                if let Some(input) = coverage.inclusive_input_tokens {
                    assert_eq!(parsed.total_input_tokens(), input);
                }
                assert_eq!(parsed.cached_input_tokens, coverage.read_tokens);
            }
        }
        let absent = usage_from_value_checked(
            &serde_json::json!({"usage":{"prompt_tokens":100,"completion_tokens":20}}),
        )
        .unwrap()
        .unwrap();
        let zero = usage_from_value_checked(&serde_json::json!({"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":0}}})).unwrap().unwrap();
        assert_eq!(absent.total_tokens(), zero.total_tokens());
        assert_eq!(absent.cached_input_tokens, zero.cached_input_tokens);
        assert_ne!(absent.cache_coverage, zero.cache_coverage);
    }
}

pub(super) fn is_supported_service_tier(tier: &str) -> bool {
    matches!(
        tier,
        "default" | "auto" | "priority" | "flex" | "scale" | "batch" | "standard_only"
    )
}

pub(super) fn append_bounded(capture: &mut Vec<u8>, chunk: &[u8], maximum: usize) {
    if chunk.len() >= maximum {
        capture.clear();
        capture.extend_from_slice(&chunk[chunk.len() - maximum..]);
        return;
    }
    let overflow = capture
        .len()
        .saturating_add(chunk.len())
        .saturating_sub(maximum);
    if overflow > 0 {
        capture.drain(..overflow);
    }
    capture.extend_from_slice(chunk);
}

#[cfg(test)]
mod compatible_chat_usage_tests {
    use super::*;
    use serde_json::json;

    fn parse(usage: Value) -> ExtractedUsage {
        extract_buffered_usage_checked(
            &serde_json::to_vec(&json!({"usage": usage})).unwrap(),
            "http-json",
            Protocol::OpenAiChat,
            true,
        )
        .unwrap()
    }

    #[test]
    fn documented_deepseek_cache_aliases_preserve_token_dimensions() {
        for details in [
            Value::Null,
            json!({"cached_tokens": null}),
            json!({"cached_tokens": 6}),
        ] {
            let ExtractedUsage::Valid(usage) = parse(json!({
                "prompt_tokens": 10,
                "completion_tokens": 2,
                "total_tokens": 12,
                "prompt_cache_hit_tokens": 6,
                "prompt_cache_miss_tokens": 4,
                "prompt_tokens_details": details
            })) else {
                panic!("documented cache aliases must retain provider-reported usage")
            };
            assert_eq!(usage.input_tokens, 4);
            assert_eq!(usage.cached_input_tokens, 6);
            assert_eq!(usage.output_tokens, 2);
            assert_eq!(usage.cache_write_tokens, 0);
        }
        let ExtractedUsage::Valid(usage) = parse(json!({
            "prompt_tokens": 10, "completion_tokens": 2, "prompt_cache_hit_tokens": 6
        })) else {
            panic!("cache hit alias without optional breakdown")
        };
        assert_eq!((usage.input_tokens, usage.cached_input_tokens), (4, 6));
    }

    #[test]
    fn nullable_chat_breakdown_does_not_invent_missing_usage() {
        for details in [Value::Null, json!({"cached_tokens": null})] {
            let ExtractedUsage::Valid(usage) = parse(json!({
                "prompt_tokens": 10, "completion_tokens": 2, "prompt_tokens_details": details
            })) else {
                panic!("optional nullable Chat breakdown")
            };
            assert_eq!((usage.input_tokens, usage.cached_input_tokens), (10, 0));
        }
        for usage in [
            Value::Null,
            json!({"total_tokens": 12}),
            json!({"prompt_cache_hit_tokens": 6}),
        ] {
            assert!(matches!(parse(usage), ExtractedUsage::Missing));
        }
        assert!(matches!(
            parse(json!({"input_tokens": 10, "output_tokens": 2, "input_tokens_details": null})),
            ExtractedUsage::Invalid
        ));
    }

    #[test]
    fn cache_aliases_reject_invalid_numbers_conflicts_and_nonconservation() {
        let base = json!({
            "prompt_tokens": 10, "completion_tokens": 2,
            "prompt_cache_hit_tokens": 6, "prompt_cache_miss_tokens": 4
        });
        for field in ["prompt_cache_hit_tokens", "prompt_cache_miss_tokens"] {
            for invalid in [
                json!(-1),
                json!(1.5),
                json!("6"),
                Value::Null,
                json!(MAX_REPORTED_TOKENS + 1),
                json!(u64::MAX),
            ] {
                let mut usage = base.clone();
                usage[field] = invalid;
                assert!(matches!(parse(usage), ExtractedUsage::Invalid));
            }
        }
        for (field, invalid) in [
            ("prompt_tokens_details", json!({"cached_tokens": 5})),
            ("prompt_tokens_details", json!({"cached_tokens": "6"})),
            ("prompt_tokens_details", json!([])),
            ("input_tokens_details", json!({"cached_tokens": 5})),
            ("cache_read_input_tokens", json!(5)),
            ("prompt_cache_miss_tokens", json!(5)),
            ("prompt_cache_hit_tokens", json!(11)),
            ("input_tokens", json!(9)),
            ("prompt_tokens", Value::Null),
            ("completion_tokens", json!("2")),
        ] {
            let mut usage = base.clone();
            usage[field] = invalid;
            assert!(matches!(parse(usage), ExtractedUsage::Invalid));
        }
    }
}

#[cfg(test)]
mod kimi_buffered_tests {
    use super::*;

    #[test]
    fn kimi_chat_without_json_hint_keeps_cache_and_envelope_checks() {
        let extract = |body: &[u8]| {
            extract_buffered_usage_checked(
                body,
                crate::oauth::managed::kimi::PROVIDER_DRIVER,
                Protocol::OpenAiChat,
                false,
            )
        };
        let body = br#"{"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"cached_tokens":6}}"#;
        assert!(matches!(
            extract(body),
            Ok(ExtractedUsage::Valid(usage)) if (usage.input_tokens, usage.cached_input_tokens) == (4, 6)
        ));
        assert!(matches!(
            extract(br#"{"usage":null,"usage":null}"#),
            Ok(ExtractedUsage::Invalid)
        ));
        assert!(matches!(
            extract(br#"{"error":{},"usage":null,"usage":null}"#),
            Err("upstream_failed_response")
        ));
        assert!(matches!(extract(b"{"), Err("upstream_invalid_response")));
    }

    fn parse(usage: Value, driver: &str, protocol: Protocol) -> ExtractedUsage {
        extract_buffered_usage_checked(
            &serde_json::to_vec(&serde_json::json!({"usage":usage})).unwrap(),
            driver,
            protocol,
            true,
        )
        .unwrap()
    }

    #[test]
    fn kimi_cache_alias_is_driver_and_protocol_scoped_and_conflicts_fail() {
        let kimi = crate::oauth::managed::kimi::PROVIDER_DRIVER;
        let usage = serde_json::json!({"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"cached_tokens":6});
        for (driver, protocol, counts) in [
            (kimi, Protocol::OpenAiChat, (4, 6)),
            ("http-json", Protocol::OpenAiChat, (10, 0)),
            (kimi, Protocol::OpenAiResponses, (10, 0)),
        ] {
            let ExtractedUsage::Valid(result) = parse(usage.clone(), driver, protocol) else {
                panic!("valid usage")
            };
            assert_eq!((result.input_tokens, result.cached_input_tokens), counts);
            assert_eq!(result.output_tokens, 2);
        }
        for bad in [
            serde_json::json!({"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"cached_tokens":6,"prompt_tokens_details":{"cached_tokens":5}}),
            serde_json::json!({"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"cached_tokens":11}),
            serde_json::json!({"prompt_tokens":10,"completion_tokens":2,"total_tokens":13,"cached_tokens":6}),
            serde_json::json!({"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"cached_tokens":-1}),
            serde_json::json!({"cached_tokens":6}),
        ] {
            assert!(matches!(
                parse(bad, kimi, Protocol::OpenAiChat),
                ExtractedUsage::Invalid
            ));
        }
        assert!(matches!(
            parse(Value::Null, kimi, Protocol::OpenAiChat),
            ExtractedUsage::Missing
        ));
        for cached in [Value::Null, serde_json::json!(MAX_REPORTED_TOKENS)] {
            let boundary = serde_json::json!({"prompt_tokens":MAX_REPORTED_TOKENS,"completion_tokens":1,
                "total_tokens":MAX_REPORTED_TOKENS+1,"prompt_tokens_details":{"cached_tokens":cached}});
            assert!(
                matches!(
                    parse(boundary, kimi, Protocol::OpenAiChat),
                    ExtractedUsage::Valid(_)
                ),
                "valid per-dimension counts must not acquire a separate buffered total limit"
            );
        }
        let anthropic = serde_json::json!({"input_tokens":4,"output_tokens":2,"cache_read_input_tokens":6,"cache_creation_input_tokens":3});
        let ExtractedUsage::Valid(result) = parse(anthropic, kimi, Protocol::AnthropicMessages)
        else {
            panic!("native Anthropic usage")
        };
        assert_eq!(
            (
                result.input_tokens,
                result.cached_input_tokens,
                result.cache_write_tokens
            ),
            (4, 6, 3)
        );

        let translated = serde_json::json!({
            "input_tokens":13,
            "output_tokens":2,
            "total_tokens":15,
            "input_tokens_details":{"cached_tokens":6},
            "cache_creation_input_tokens":3
        });
        let ExtractedUsage::Valid(result) =
            parse(translated, "anthropic-claude", Protocol::OpenAiResponses)
        else {
            panic!("translated Anthropic usage")
        };
        assert_eq!(
            (
                result.input_tokens,
                result.cached_input_tokens,
                result.cache_write_tokens
            ),
            (4, 6, 3)
        );
    }
}
