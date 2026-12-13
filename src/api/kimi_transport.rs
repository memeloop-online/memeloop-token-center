//! Native Kimi Code transport. Aliases follow the coding dialect and the
//! built-in catalog contains only current provider models.
use super::{AppError, Protocol};
use serde_json::{Value, json};
mod messages;
pub(in crate::api) mod responses;
pub(in crate::api) mod responses_request;
pub(in crate::api) mod usage;

pub(super) fn supports(protocol: Protocol) -> bool {
    matches!(
        protocol,
        Protocol::OpenAiChat
            | Protocol::OpenAiResponses
            | Protocol::AnthropicMessages
            | Protocol::AnthropicCountTokens
    )
}

pub(super) use crate::plugin::provider_forward::model::wire_model;

#[cfg(test)]
pub(super) fn prepare(
    protocol: Protocol,
    model: &str,
    request: &mut Value,
) -> Result<(), AppError> {
    prepare_with_rules(protocol, model, request, None)
}

pub(super) fn prepare_with_rules(
    protocol: Protocol,
    model: &str,
    request: &mut Value,
    rules: Option<&crate::plugin::provider_forward::RequestRules>,
) -> Result<(), AppError> {
    if !supports(protocol) {
        return Err(AppError::BadRequest(
            "native Kimi OAuth supports Chat Completions and Anthropic Messages/count_tokens; this protocol is unavailable".into(),
        ));
    }
    if matches!(protocol, Protocol::OpenAiResponses) {
        let _ = prepare_kimi_responses(model, request, rules)?;
        return Ok(());
    }
    let object = request
        .as_object_mut()
        .ok_or_else(|| AppError::BadRequest("request body must be an object".into()))?;
    object.insert("model".into(), Value::String(wire_model(model, rules)?));
    if matches!(protocol, Protocol::OpenAiChat | Protocol::OpenAiResponses)
        && object.get("stream").and_then(Value::as_bool) == Some(true)
    {
        let options = object.entry("stream_options").or_insert_with(|| json!({}));
        let options = options
            .as_object_mut()
            .ok_or_else(|| AppError::BadRequest("stream_options must be an object".into()))?;
        // Billing must see the terminal usage chunk even when the client omitted
        // this option; retain every other client stream option.
        options.insert("include_usage".into(), Value::Bool(true));
    }
    if matches!(protocol, Protocol::OpenAiChat | Protocol::OpenAiResponses) {
        messages::repair_with_rules(request, rules);
    }
    Ok(())
}

pub(super) fn prepare_kimi_responses(
    model: &str,
    request: &mut Value,
    rules: Option<&crate::plugin::provider_forward::RequestRules>,
) -> Result<super::responses_via_chat::Context, AppError> {
    let (converted, context) = super::responses_via_chat::prepare_owned_with_dialect(
        model,
        request.take(),
        super::responses_via_chat::ResponsesViaChatDialect::KimiV1,
        // The native managed-Kimi path has no per-account opt-in surface;
        // compaction translation is configured on the routed upstream
        // account and applied by the routing bridge instead.
        false,
        rules,
    )?;
    *request = converted;
    messages::repair_with_rules(request, rules);
    Ok(context)
}

pub(super) fn repair_responses_messages(
    dialect: crate::provider::ResponsesViaChatDialect,
    request: &mut Value,
    rules: Option<&crate::plugin::provider_forward::RequestRules>,
) {
    if dialect == crate::provider::ResponsesViaChatDialect::KimiV1 {
        messages::repair_with_rules(request, rules);
    }
}

pub(super) fn catalog() -> Vec<crate::db::DiscoveredUpstreamModel> {
    [
        ("kimi-k2.7-code", 262_144, 65_536),
        ("kimi-k2.7-code-highspeed", 262_144, 65_536),
        ("kimi-k3", 1_048_576, 65_536),
        ("kimi-k3-256k", 262_144, 65_536),
        ("kimi-k3.1-pro", 262_144, 65_536),
        ("kimi-k3.1-pro-highspeed", 262_144, 65_536),
    ]
    .into_iter()
    .flat_map(|(id, context, output)| {
        ["openai", "anthropic"].map(|protocol| crate::db::DiscoveredUpstreamModel {
            model_id: id.into(),
            protocol: protocol.into(),
            context_window: Some(context),
            reservation_token_bound: Some(output),
            reservation_bound_source: Some("provider_max_output_tokens".into()),
        })
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_source_aliases_are_idempotent_and_preserve_thinking_suffix() {
        for (input, expected) in [
            ("kimi-k3[1m](1024)", "k3(1024)"),
            ("KIMI-K2.7-CODE", "kimi-for-coding"),
            ("kimi-for-coding", "kimi-for-coding"),
            ("k2.7-code-highspeed", "kimi-for-coding-highspeed"),
            ("kimi-k3-256k", "k3-256k"),
            ("kimi-k3.1-pro", "k3.1-pro"),
            ("kimi-k3.1-pro-highspeed", "k3.1-pro-highspeed"),
        ] {
            assert_eq!(wire_model(input, None).unwrap(), expected);
        }
    }

    #[test]
    fn native_chat_keeps_nonempty_assistant_history_even_without_text() {
        let mut body = json!({"messages":[
            {"role":"assistant","audio":{"id":"audio-previous","tag":true},"content":null},
            {"role":"assistant","refusal":"declined","content":null},
            {"role":"assistant","content":[{"type":"future","text":"","data":42}]},
            {"role":"assistant","content":[{"type":"text","text":"","annotation":1}]},
            {"role":"user","content":[{"type":"input_audio","input_audio":{"format":"wav","data":"QQ=="}}]}
        ]});
        let expected = body["messages"].clone();
        prepare(Protocol::OpenAiChat, "kimi-k3", &mut body).unwrap();
        assert_eq!(body["messages"], expected);
    }

    #[test]
    fn streaming_requires_usage_without_erasing_options_or_messages() {
        let mut body = json!({"stream":true,"stream_options":{"include_usage":false,"x":1},
            "messages":[{"role":"assistant","reasoning_content":"test","tool_calls":[]}]});
        let messages = body["messages"].clone();
        prepare(Protocol::OpenAiChat, "kimi-k3", &mut body).unwrap();
        assert_eq!(body["stream_options"], json!({"include_usage":true,"x":1}));
        assert_eq!(body["messages"], messages);
        assert_eq!(body["model"], "k3");
    }

    #[test]
    fn anthropic_is_native_and_responses_never_silently_translated() {
        let mut body = json!({"thinking":{"type":"enabled","budget_tokens":1024}});
        prepare(Protocol::AnthropicMessages, "kimi-k3", &mut body).unwrap();
        assert_eq!(body["thinking"]["budget_tokens"], 1024);
        let mut responses = json!({"input":"hello"});
        prepare(Protocol::OpenAiResponses, "kimi-k3", &mut responses).unwrap();
        assert_eq!(responses["messages"][0]["content"], "hello");
        assert!(prepare(Protocol::OpenAiEmbeddings, "kimi-k3", &mut body).is_err());
        assert!(supports(Protocol::AnthropicCountTokens));
        assert_eq!(catalog().len(), 12);
        let ids = catalog()
            .into_iter()
            .map(|model| model.model_id)
            .collect::<std::collections::BTreeSet<_>>();
        for current in [
            "kimi-k2.7-code",
            "kimi-k2.7-code-highspeed",
            "kimi-k3",
            "kimi-k3-256k",
            "kimi-k3.1-pro",
            "kimi-k3.1-pro-highspeed",
        ] {
            assert!(ids.contains(current));
        }
        for retired in ["kimi-k2", "kimi-k2-thinking", "kimi-k2.5", "kimi-k2.6"] {
            assert!(!ids.contains(retired));
        }
    }
}
