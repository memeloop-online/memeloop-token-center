use serde_json::{Value, json};

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or("").trim()
}

fn empty_content(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(value) => value.trim().is_empty(),
        Value::Array(parts) => parts.iter().all(empty_part),
        _ => false,
    }
}

fn empty_part(value: &Value) -> bool {
    match value {
        Value::Null | Value::String(_) => empty_content(value),
        Value::Object(fields) => {
            fields
                .keys()
                .all(|key| matches!(key.as_str(), "type" | "text"))
                && fields.get("type").is_none_or(|kind| kind == "text")
                && fields
                    .get("text")
                    .is_none_or(|value| value.as_str().is_some_and(|text| text.trim().is_empty()))
        }
        _ => false,
    }
}

/// Source-compatible repair within this request only. A missing tool result ID
/// is inferred only when there is exactly one pending call; ambiguity is never
/// resolved by selecting an arbitrary call.
#[cfg(test)]
fn repair(request: &mut Value) {
    repair_with_rules(request, None);
}

pub(super) fn repair_with_rules(
    request: &mut Value,
    rules: Option<&crate::plugin::provider_forward::RequestRules>,
) {
    let (infer, reuse) = match rules {
        Some(crate::plugin::provider_forward::RequestRules::RepairChatHistory {
            infer_unique_tool_id,
            reuse_previous_reasoning,
            ..
        }) => (*infer_unique_tool_id, *reuse_previous_reasoning),
        _ => (true, true),
    };
    let Some(messages) = request.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    let mut pending = Vec::<String>::new();
    let mut latest_reasoning = String::new();
    messages.retain_mut(|message| {
        match text(&message["role"]) {
            "assistant" => {
                let calls = message["tool_calls"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let has_calls = !calls.is_empty();
                if infer {
                    pending.extend(
                        calls
                            .iter()
                            .map(|call| text(&call["id"]))
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned),
                    );
                }
                let reasoning = text(&message["reasoning_content"]);
                let has_legacy_call =
                    !message["function_call"].is_null() && message["function_call"] != json!({});
                if !has_calls
                    && reasoning.is_empty()
                    && !has_legacy_call
                    && empty_content(&message["content"])
                    && message.as_object().is_some_and(|fields| {
                        fields.iter().all(|(key, value)| {
                            value.is_null()
                                || matches!(
                                    key.as_str(),
                                    "role"
                                        | "content"
                                        | "tool_calls"
                                        | "function_call"
                                        | "reasoning_content"
                                )
                        })
                    })
                {
                    return false;
                }
                if !reasoning.is_empty() {
                    if reuse {
                        reasoning.clone_into(&mut latest_reasoning);
                    }
                } else if has_calls {
                    let fallback = if !latest_reasoning.is_empty() {
                        latest_reasoning.clone()
                    } else {
                        let content = match &message["content"] {
                            Value::String(value) => value.trim().to_owned(),
                            Value::Array(parts) => parts
                                .iter()
                                .map(|part| text(&part["text"]))
                                .filter(|text| !text.is_empty())
                                .collect::<Vec<_>>()
                                .join("\n"),
                            _ => String::new(),
                        };
                        if !content.is_empty() {
                            content
                        } else {
                            "[reasoning unavailable]".into()
                        }
                    };
                    message["reasoning_content"] = Value::String(fallback);
                }
            }
            "tool" => {
                let mut id = text(&message["tool_call_id"]).to_owned();
                if id.is_empty() {
                    id = text(&message["call_id"]).to_owned();
                    if id.is_empty() && pending.len() == 1 {
                        id.clone_from(&pending[0]);
                    }
                    if !id.is_empty() {
                        message["tool_call_id"] = Value::String(id.clone());
                    }
                }
                if let Some(index) = pending.iter().position(|candidate| candidate == &id) {
                    pending.remove(index);
                }
            }
            _ => {}
        }
        true
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_history_policy_can_disable_inference_and_reasoning_reuse() {
        let mut request = json!({"messages":[
            {"role":"assistant","reasoning_content":"prior"},
            {"role":"assistant","content":"current","tool_calls":[{"id":"a","arguments":"payload"}]},
            {"role":"tool","content":"result"}
        ]});
        let rules = crate::plugin::provider_forward::RequestRules::RepairChatHistory {
            infer_unique_tool_id: false,
            reuse_previous_reasoning: false,
            model_aliases: Default::default(),
        };
        repair_with_rules(&mut request, Some(&rules));
        assert_eq!(request["messages"][1]["reasoning_content"], "current");
        assert_eq!(
            request["messages"][1]["tool_calls"][0]["arguments"],
            "payload"
        );
        assert!(request["messages"][2].get("tool_call_id").is_none());
    }

    #[test]
    fn repairs_unique_links_and_preserves_ambiguous_results() {
        let mut request = json!({"messages":[
            {"role":"assistant","content":""},
            {"role":"assistant","reasoning_content":"remember","content":""},
            {"role":"assistant","tool_calls":[{"id":"a"}]},
            {"role":"tool","content":"result"},
            {"role":"assistant","tool_calls":[{"id":"b"},{"id":"c"}]},
            {"role":"tool","content":"ambiguous"},
            {"role":"tool","call_id":"c","content":"explicit"}
        ]});
        repair(&mut request);
        assert_eq!(request["messages"].as_array().unwrap().len(), 6);
        assert_eq!(request["messages"][1]["reasoning_content"], "remember");
        assert_eq!(request["messages"][2]["tool_call_id"], "a");
        assert!(request["messages"][4]["tool_call_id"].is_null());
        assert_eq!(request["messages"][5]["tool_call_id"], "c");
    }
}
