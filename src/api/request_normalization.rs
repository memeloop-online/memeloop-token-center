use http::{HeaderMap, header};
use serde_json::Value;

use crate::error::AppError;

const COLLABORATION_TOOL_NAMES: &[&str] = &["spawn_agent", "send_message", "followup_task"];

/// A declaration alone does not constitute use. Preserve required choices,
/// explicit selections (including allowed tools), and prior calls or results.
pub(super) fn request_references_host_tool(request: &Value, kind: &str) -> bool {
    fn references(choice: &Value, kind: &str) -> bool {
        match choice {
            Value::String(value) => value == kind || value == "required",
            Value::Array(values) => values.iter().any(|item| references(item, kind)),
            Value::Object(object) => {
                object.get("type").and_then(Value::as_str) == Some(kind)
                    || object
                        .get("tools")
                        .is_some_and(|tools| references(tools, kind))
            }
            _ => false,
        }
    }
    references(&request["tool_choice"], kind)
        || request["input"].as_array().is_some_and(|input| {
            input
                .iter()
                .filter_map(|item| item["type"].as_str())
                .any(|ty| {
                    matches!(ty.strip_prefix(kind), Some("" | "_call" | "_call_output"))
                        || (kind == "tool_search" && ty == "tool_search_output")
                })
        })
}

/// MultiAgent compatibility applies only to the official Codex client
/// envelope. Keep that boundary strict so a normal Responses caller cannot
/// accidentally trigger the agent-message downgrade on a third-party route.
pub(super) fn is_official_codex_user_agent(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::USER_AGENT).iter();
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return false;
    }
    let Ok(user_agent) = value.to_str() else {
        return false;
    };
    crate::api::proxy::codex_transport::is_first_party_codex_user_agent(user_agent)
}

/// Only collaboration-bearing request shapes need the declared third-party
/// MultiAgentV2 conversion. An official Codex user agent alone must not alter
/// routing or payload handling for an otherwise ordinary Responses request.
pub(super) fn has_codex_multi_agent_v2_shape(request: &Value) -> bool {
    request
        .get("tools")
        .is_some_and(contains_collaboration_tool)
        || request
            .get("input")
            .and_then(Value::as_array)
            .is_some_and(|input| {
                input.iter().any(|item| {
                    item.get("type").and_then(Value::as_str) == Some("agent_message")
                        || (item.get("type").and_then(Value::as_str) == Some("additional_tools")
                            && item.get("tools").is_some_and(contains_collaboration_tool))
                })
            })
}

fn contains_collaboration_tool(value: &Value) -> bool {
    value.as_array().is_some_and(|tools| {
        tools.iter().any(|tool| {
            (tool.get("type").and_then(Value::as_str) == Some("namespace")
                && tool.get("name").and_then(Value::as_str) == Some("collaboration"))
                || tool
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| COLLABORATION_TOOL_NAMES.contains(&name))
                || tool
                    .get("function")
                    .and_then(|definition| definition.get("name"))
                    .and_then(Value::as_str)
                    .is_some_and(|name| COLLABORATION_TOOL_NAMES.contains(&name))
                || tool.get("tools").is_some_and(contains_collaboration_tool)
        })
    })
}

/// Normalize the subset of Codex MultiAgentV2 request shapes that a declared
/// third-party upstream can read.  The native Codex route deliberately does
/// not call this function. Readable agent messages are lowered to an ordinary
/// user message; opaque or malformed content fails closed before an upstream
/// request can be dispatched.
pub(super) fn normalize_codex_multi_agent_v2(
    request: &mut Value,
    enabled: bool,
) -> Result<(), AppError> {
    if !enabled {
        return Ok(());
    }

    prepare_plaintext_collaboration_tools(request, true)?;
    if let Some(input) = request.get_mut("input").and_then(Value::as_array_mut) {
        let mut needs_readable_task = false;
        // Preserve agent messages on rejection. Ordinary history and tool
        // results stay in place while we prepare the replacement envelopes.
        let mut changes = Vec::new();
        let mut removed = 0;
        for item in input.iter() {
            if item.get("type").and_then(Value::as_str) == Some("agent_message") {
                if is_empty_agent_notification(item) {
                    changes.push(None);
                    removed += 1;
                    continue;
                }
                let mut message = serde_json::json!({"content": item.get("content")});
                needs_readable_task |= rewrite_agent_message(&mut message)?;
                if message["content"].as_array().is_none_or(Vec::is_empty) {
                    changes.push(None);
                    removed += 1;
                } else {
                    needs_readable_task &= !has_readable_user_message(&message);
                    changes.push(Some(message));
                }
            } else if needs_readable_task && has_readable_user_message(item) {
                needs_readable_task = false;
            }
        }
        if (removed > 0 && removed == input.len()) || needs_readable_task {
            return Err(malformed_agent_message());
        }
        if !changes.is_empty() {
            let mut changes = changes.into_iter();
            input.retain_mut(|item| {
                if item.get("type").and_then(Value::as_str) == Some("agent_message") {
                    let Some(Some(message)) = changes.next() else {
                        return false;
                    };
                    *item = message;
                }
                true
            });
        }
    }
    Ok(())
}

/// Ask the parent model to emit readable collaboration task arguments. The
/// rewrite is intentionally limited to message-bearing functions inside the
/// collaboration namespace. Other tool schemas and opaque child messages are
/// left intact.
pub(super) fn prepare_plaintext_collaboration_tools(
    request: &mut Value,
    enabled: bool,
) -> Result<(), AppError> {
    if !enabled {
        return Ok(());
    }

    if let Some(tools) = request.get_mut("tools") {
        rewrite_tool_list(tools, false);
    }
    if let Some(input) = request.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if let Some("additional_tools") = item.get("type").and_then(Value::as_str)
                && let Some(tools) = item.get_mut("tools")
            {
                rewrite_tool_list(tools, false);
            }
        }
    }
    Ok(())
}

fn rewrite_tool_list(value: &mut Value, in_collaboration_namespace: bool) {
    let Some(tools) = value.as_array_mut() else {
        return;
    };
    for tool in tools {
        if tool.get("type").and_then(Value::as_str) == Some("namespace") {
            let nested_is_collaboration =
                tool.get("name").and_then(Value::as_str) == Some("collaboration");
            if let Some(nested) = tool.get_mut("tools") {
                rewrite_tool_list(
                    nested,
                    in_collaboration_namespace || nested_is_collaboration,
                );
            }
            continue;
        }

        if !in_collaboration_namespace {
            continue;
        }

        if tool.get("function").is_some() {
            if let Some(definition) = tool.get_mut("function") {
                rewrite_tool_definition(definition);
            }
        } else if tool.get("type").and_then(Value::as_str) == Some("function") {
            rewrite_tool_definition(tool);
        }
    }
}

fn rewrite_tool_definition(definition: &mut Value) {
    let Some(name) = definition.get("name").and_then(Value::as_str) else {
        return;
    };
    if !COLLABORATION_TOOL_NAMES.contains(&name) {
        return;
    }
    let Some(message) = definition.pointer_mut("/parameters/properties/message") else {
        return;
    };
    if let Some(message) = message.as_object_mut() {
        // Keep the rest of the schema and all tool metadata intact.  The
        // upstream must not be told that this field carries an internal
        // encrypted representation it cannot consume.
        message.remove("encrypted");
    }
}

fn malformed_agent_message() -> AppError {
    AppError::BadRequest(
        "third-party Codex MultiAgentV2 agent_message must contain readable content".into(),
    )
}

fn has_readable_user_message(item: &Value) -> bool {
    if !matches!(
        item.get("type").and_then(Value::as_str),
        None | Some("message")
    ) || item.get("role").and_then(Value::as_str) != Some("user")
    {
        return false;
    }
    match item.get("content") {
        Some(Value::String(text)) => !text.trim().is_empty(),
        Some(Value::Array(parts)) => {
            parts
                .iter()
                .any(|part| match part.get("type").and_then(Value::as_str) {
                    Some("input_text" | "output_text" | "text") => part
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|text| !text.trim().is_empty()),
                    Some("input_image") => part
                        .get("image_url")
                        .and_then(Value::as_str)
                        .is_some_and(|url| !url.trim().is_empty()),
                    Some("input_audio") => super::openai_audio::is_readable(part),
                    _ => false,
                })
        }
        _ => false,
    }
}

fn agent_envelope_has_empty_payload(text: &str) -> bool {
    text.starts_with("Message Type:")
        && text
            .split_once("Payload:")
            .is_some_and(|(_, payload)| payload.trim().is_empty())
}

fn is_empty_agent_notification(item: &Value) -> bool {
    // Only provably empty text is disposable. Encrypted, image, unknown, and
    // malformed content still goes through the loss-preventing validation.
    item.get("content")
        .and_then(Value::as_array)
        .is_some_and(|parts| {
            parts.iter().all(|part| {
                matches!(
                    part.get("type").and_then(Value::as_str),
                    Some("input_text" | "output_text" | "text")
                ) && part
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|text| text.trim().is_empty())
            })
        })
}

pub(super) fn remove_host_part_fields(part: &mut Value) {
    match part {
        Value::Object(object) => {
            object.remove("encrypted_content");
            object.remove("internal_chat_message_metadata_passthrough");
            object.values_mut().for_each(remove_host_part_fields);
        }
        Value::Array(values) => values.iter_mut().for_each(remove_host_part_fields),
        _ => {}
    }
}

// Return whether the original envelope included opaque state. An unknown
// extension survives lowering but cannot prove that a task is readable.
fn rewrite_agent_message(item: &mut Value) -> Result<bool, AppError> {
    let Some(Value::Array(content)) = item.get_mut("content") else {
        return Err(malformed_agent_message());
    };
    if content.is_empty() {
        return Err(malformed_agent_message());
    }

    let carries_encrypted_content = content
        .iter()
        .any(|part| part.get("type").and_then(Value::as_str) == Some("encrypted_content"));
    let mut sanitized_content = Vec::with_capacity(content.len());
    for mut part in std::mem::take(content) {
        if part.get("type").and_then(Value::as_str) == Some("encrypted_content") {
            continue;
        }

        remove_host_part_fields(&mut part);
        match part.get("type").and_then(Value::as_str) {
            Some("input_text" | "output_text" | "text") => {
                let text = part
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(malformed_agent_message)?;
                if text.trim().is_empty() {
                    continue;
                }
                if carries_encrypted_content && agent_envelope_has_empty_payload(text) {
                    continue;
                }
                part["type"] = serde_json::json!("input_text");
            }
            Some("input_image") if part.get("file_id").is_none() => {
                part.get("image_url")
                    .and_then(Value::as_str)
                    .filter(|image_url| !image_url.trim().is_empty())
                    .ok_or_else(malformed_agent_message)?;
            }
            Some(kind)
                if !kind.is_empty() && part.as_object().is_some_and(|object| object.len() > 1) => {}
            _ => return Err(malformed_agent_message()),
        };
        sanitized_content.push(part);
    }

    if sanitized_content.is_empty() && !carries_encrypted_content {
        return Err(malformed_agent_message());
    }

    // An agent envelope is an internal transport shape.  Once it becomes a
    // normal user message, retain only the standard message fields and the
    // sanitized public content above; author/recipient and passthrough
    // metadata must never reach a strict third-party upstream.
    if let Some(item) = item.as_object_mut() {
        item.clear();
        item.insert("type".into(), Value::String("message".into()));
        item.insert("role".into(), Value::String("user".into()));
        item.insert("content".into(), Value::Array(sanitized_content));
    }
    Ok(carries_encrypted_content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;
    use serde_json::json;

    #[test]
    fn official_codex_user_agent_boundary_fails_closed() {
        for user_agent in [
            "Codex Desktop/1.2.3",
            "Codex Work/0.154.0 (Linux; x86_64)",
            "Codex Work/0.154.0-dev",
            "codex-tui/0.1.0",
            "codex_exec/0.154.0",
            "codex_vscode/0.154.0",
            "codex_atlas/0.154.0",
            "codex_chatgpt_desktop/0.154.0",
            "codex-chrome-extension-sidepanel/0.154.0",
            "codex-chrome-extension-sidepanel/0.154.0-dev",
            "codex_cli_rs",
            "codex_cli_rs/0.1.0",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::USER_AGENT, HeaderValue::from_static(user_agent));
            assert!(is_official_codex_user_agent(&headers), "{user_agent}");
        }
        for user_agent in [
            "Mozilla/5.0",
            "Codex",
            "Codex /0.154.0",
            "Codex Work",
            "Codex Work/not-a-version",
            "codex-chrome-extension-sidepanel",
            "codex-chrome-extension-sidepanel/not-a-version",
            "codex_vscode/1junk",
            "codex_exec",
            "codex_exec/not-a-version",
            "codex_cli_rs-other",
            "codex_vscode",
            "codex_vscode-not-versioned",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::USER_AGENT, HeaderValue::from_static(user_agent));
            assert!(!is_official_codex_user_agent(&headers), "{user_agent}");
        }
        let mut duplicate = HeaderMap::new();
        duplicate.append(
            header::USER_AGENT,
            HeaderValue::from_static("Codex Desktop/1.2.3"),
        );
        duplicate.append(
            header::USER_AGENT,
            HeaderValue::from_static("Codex Desktop/4.5.6"),
        );
        assert!(!is_official_codex_user_agent(&duplicate));
    }

    #[test]
    fn multi_agent_shape_requires_agent_message_or_collaboration_tool() {
        for request in [
            json!({"input":"ordinary request"}),
            json!({"tools":[{"type":"function","name":"ordinary"}]}),
            json!({"input":[{"type":"additional_tools","tools":[{"type":"function","name":"ordinary"}]}]}),
        ] {
            assert!(!has_codex_multi_agent_v2_shape(&request));
        }
        for request in [
            json!({"input":[{"type":"agent_message","content":[]}]}),
            json!({"tools":[{"type":"function","name":"spawn_agent"}]}),
            json!({"tools":[{"type":"namespace","name":"collaboration","tools":[]}]}),
            json!({"input":[{"type":"additional_tools","tools":[{"type":"namespace","name":"collaboration","tools":[]}]}]}),
        ] {
            assert!(has_codex_multi_agent_v2_shape(&request));
        }
    }

    #[test]
    fn disabled_normalization_leaves_native_shape_untouched() {
        let mut request = json!({
            "tools": [{"type":"namespace","name":"collaboration","tools":[{
                "type":"function","name":"spawn_agent","parameters":{
                    "type":"object","properties":{"message":{"type":"string","encrypted":{"type":"boolean"}}}
                }
            }]}],
            "input": [{"type":"agent_message","role":"system","content":[
                {"type":"encrypted_content","encrypted_content":"opaque"}
            ]}]
        });
        let original = request.clone();
        normalize_codex_multi_agent_v2(&mut request, false).unwrap();
        assert_eq!(request, original);
    }

    #[test]
    fn collaboration_schema_rewrite_covers_nested_and_additional_tools_only() {
        let mut request = json!({
            "tools": [
                {"type":"namespace","name":"collaboration","tools":[
                    {"type":"namespace","name":"nested","tools":[
                        {"type":"function","name":"spawn_agent","x-meta":"keep","parameters":{
                            "type":"object","properties":{"message":{"type":"string","encrypted":{"type":"boolean"},"description":"keep"},"other":{"type":"string"}}
                        }}
                    ]},
                    {"type":"function","name":"send_message","parameters":{
                        "type":"object","properties":{"message":{"type":"string","encrypted":true}}
                    }}
                ]},
                {"type":"function","name":"unrelated","parameters":{
                    "type":"object","properties":{"message":{"type":"string","encrypted":{"type":"boolean"}}}
                }},
                {"type":"namespace","name":"delegation","tools":[
                    {"type":"function","name":"send_message","parameters":{
                        "type":"object","properties":{"message":{"type":"string","encrypted":true}}
                    }}
                ]}
            ],
            "input": [{"type":"additional_tools","tools":[
                {"type":"namespace","name":"collaboration","tools":[
                    {"type":"namespace","name":"nested","tools":[
                        {"type":"function","name":"followup_task","parameters":{
                            "type":"object","properties":{"message":{"type":"string","encrypted":false}}
                        }}
                    ]}
                ]}
            ]}]
        });
        normalize_codex_multi_agent_v2(&mut request, true).unwrap();

        assert!(
            request["tools"][0]["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_none()
        );
        assert_eq!(request["tools"][0]["tools"][0]["name"], "nested");
        assert_eq!(
            request["tools"][0]["tools"][0]["tools"][0]["x-meta"],
            "keep"
        );
        assert_eq!(
            request["tools"][0]["tools"][0]["tools"][0]["parameters"]["properties"]["message"]["description"],
            "keep"
        );
        assert!(
            request["tools"][0]["tools"][1]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_none()
        );
        assert!(
            request["input"][0]["tools"][0]["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_none()
        );
        assert!(
            request["tools"][1]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );
        assert!(
            request["tools"][2]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );
    }

    #[test]
    fn parent_carrier_preparation_strips_schema_without_downgrading_agent_message() {
        let mut request = json!({
            "tools": [{"type":"namespace","name":"collaboration","x-namespace":"keep","tools":[
                {"type":"function","name":"spawn_agent","description":"keep","parameters":{
                    "type":"object","properties":{"message":{"type":"string","encrypted":{"type":"boolean"},"description":"task"}}
                }}
            ]}],
            "input": [{"type":"agent_message","role":"system",
                "internal_chat_message_metadata_passthrough":{"turn_id":"keep-for-native"},
                "content":[{"type":"encrypted_content","encrypted_content":"opaque-ciphertext"}]
            }]
        });
        let original_input = request["input"].clone();

        prepare_plaintext_collaboration_tools(&mut request, true).unwrap();

        let message = request
            .pointer("/tools/0/tools/0/parameters/properties/message")
            .expect("collaboration spawn_agent message schema exists");
        assert_eq!(message["type"], "string");
        assert_eq!(message["description"], "task");
        assert!(message.get("encrypted").is_none());
        assert_eq!(request["tools"][0]["name"], "collaboration");
        assert_eq!(request["tools"][0]["x-namespace"], "keep");
        assert_eq!(request["tools"][0]["tools"][0]["description"], "keep");
        assert_eq!(request["input"], original_input);
        assert_eq!(request["input"][0]["type"], "agent_message");
        assert_eq!(request["input"][0]["role"], "system");
        assert_eq!(
            request["input"][0]["internal_chat_message_metadata_passthrough"]["turn_id"],
            "keep-for-native"
        );
        assert_eq!(
            request["input"][0]["content"][0]["type"],
            "encrypted_content"
        );
    }

    #[test]
    fn readable_agent_message_lowers_to_user_without_promoting_role() {
        let mut request = json!({
            "input": [{"type":"agent_message","role":"system",
                "internal_chat_message_metadata_passthrough":{"turn_id":"turn"},
                "content":[
                    {"type":"input_text","text":"delegated task"},
                    {"type":"encrypted_content","encrypted_content":"opaque-ciphertext","trace":"keep"}
                ]
            }]
        });
        normalize_codex_multi_agent_v2(&mut request, true).unwrap();

        assert_eq!(request["input"][0]["type"], "message");
        assert_eq!(request["input"][0]["role"], "user");
        assert!(
            request["input"][0]
                .get("internal_chat_message_metadata_passthrough")
                .is_none()
        );
        assert!(request["input"][0].get("author").is_none());
        assert!(request["input"][0].get("recipient").is_none());
        assert_eq!(request["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(request["input"][0]["content"][0]["text"], "delegated task");
        assert!(
            request["input"][0]["content"][0]
                .get("encrypted_content")
                .is_none()
        );
        assert!(request["input"][0]["content"][0].get("trace").is_none());
        assert!(!request.to_string().contains("opaque-ciphertext"));
    }

    #[test]
    fn opaque_agent_part_is_omitted_when_readable_agent_content_remains() {
        let mut request = json!({
            "input": [{"type":"agent_message","role":"system", "content":[
                {"type":"input_text","text":"prefix"},
                {"type":"encrypted_content","encrypted_content":{"ciphertext":"opaque"}}
            ]}]
        });
        normalize_codex_multi_agent_v2(&mut request, true).unwrap();

        assert_eq!(request["input"][0]["type"], "message");
        assert_eq!(request["input"][0]["role"], "user");
        assert_eq!(
            request["input"][0]["content"],
            json!([{"type":"input_text","text":"prefix"}])
        );
    }

    #[test]
    fn opaque_task_needs_independent_readable_content_not_extension_metadata() {
        let opaque = json!({"type":"agent_message","content":[
            {"type":"encrypted_content","encrypted_content":"opaque"},
            {"type":"future_content","tag":true}
        ]});
        let mut request = json!({"input":[opaque]});
        assert!(normalize_codex_multi_agent_v2(&mut request, true).is_err());
        for kind in ["message", "agent_message"] {
            let mut request = json!({"input":[opaque,{"type":kind,"role":"user","content":[
                {"type":"input_audio","input_audio":{"data":"QQ==","format":"wav"}}
            ]}]});
            normalize_codex_multi_agent_v2(&mut request, true).unwrap();
            assert_eq!(
                request["input"][0]["content"],
                json!([{"type":"future_content","tag":true}])
            );
            assert_eq!(
                request["input"][1]["content"][0]["input_audio"]["data"],
                "QQ=="
            );
        }
    }

    #[test]
    fn audio_extensions_keep_public_fields_but_not_nested_host_state() {
        let mut request = json!({"input":[{"type":"agent_message","content":[
            {"type":"input_audio","input_audio":{"data":"QQ==","format":"wav","encrypted_content":"secret",
                "extensions":[{"tag":1,"internal_chat_message_metadata_passthrough":"secret"}]}}
        ]}]});
        normalize_codex_multi_agent_v2(&mut request, true).unwrap();
        assert_eq!(
            request["input"][0]["content"][0]["input_audio"],
            json!({"data":"QQ==","format":"wav","extensions":[{"tag":1}]})
        );
    }

    #[test]
    fn empty_or_malformed_agent_messages_fail_closed() {
        for item in [
            json!({"type":"agent_message","content":[]}),
            json!({"type":"agent_message"}),
            json!({"type":"agent_message","content":[{"type":"future_content"}]}),
            json!({"type":"agent_message","content":[{"type":"input_text","text":""}]}),
            json!({"type":"agent_message","content":[
                {"type":"encrypted_content","encrypted_content":{"ciphertext":"opaque"}}
            ]}),
        ] {
            let mut request = json!({"input":[item]});
            assert!(normalize_codex_multi_agent_v2(&mut request, true).is_err());
        }
        let mut request = json!({"input":[
            {"type":"message","role":"user","content":"review the change"},
            {"type":"agent_message","content":[]},
            {"type":"function_call","call_id":"call_1","name":"inspect","arguments":"{}"},
            {"type":"agent_message","content":[{"type":"input_text","text":" \n"}]},
            {"type":"function_call_output","call_id":"call_1","output":"actual result"}
        ]});
        let expected = json!({"input":[
            request["input"][0].clone(),
            request["input"][2].clone(),
            request["input"][4].clone()
        ]});
        let output = request["input"][4]["output"].as_str().unwrap().as_ptr();
        normalize_codex_multi_agent_v2(&mut request, true).unwrap();
        assert_eq!(request, expected);
        assert_eq!(
            request["input"][2]["output"].as_str().unwrap().as_ptr(),
            output
        );
    }

    #[test]
    fn opaque_agent_history_is_omitted_only_when_followed_by_readable_intent() {
        let opaque = json!({"type":"agent_message","role":"system","content":[
            {"type":"input_text","text":"Message Type: NEW_TASK\nPayload:\n"},
            {"type":"encrypted_content","encrypted_content":"opaque-ciphertext"}
        ]});

        let mut historical = json!({"input":[
            opaque.clone(),
            {"type":"message","role":"user","content":"continue with the visible task"}
        ]});
        normalize_codex_multi_agent_v2(&mut historical, true).unwrap();
        assert_eq!(historical["input"].as_array().unwrap().len(), 1);
        assert_eq!(
            historical["input"][0]["content"],
            "continue with the visible task"
        );
        assert!(!historical.to_string().contains("opaque-ciphertext"));

        let mut current = json!({"input":[
            {"type":"message","role":"user","content":"earlier visible request"},
            opaque
        ]});
        assert!(normalize_codex_multi_agent_v2(&mut current, true).is_err());

        let mut whitespace_history = json!({"input":[
            {"type":"agent_message","content":[
                {"type":"encrypted_content","encrypted_content":"opaque-ciphertext"}
            ]},
            {"type":"message","role":"user","content":"   \n"}
        ]});
        assert!(normalize_codex_multi_agent_v2(&mut whitespace_history, true).is_err());

        let mut whitespace_agent = json!({"input":[
            {"type":"agent_message","content":[
                {"type":"input_text","text":"\n"},
                {"type":"encrypted_content","encrypted_content":"opaque-ciphertext"}
            ]}
        ]});
        assert!(normalize_codex_multi_agent_v2(&mut whitespace_agent, true).is_err());
    }
}
