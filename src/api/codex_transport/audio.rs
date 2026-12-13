use super::*;

// Match the Codex bundled models catalog. Unknown models are not advertised;
// the upstream remains authoritative for newly added models and snapshots.
pub(in crate::api) fn input_modalities(
    driver: &str,
    model: &str,
) -> Option<&'static [&'static str]> {
    (is_driver(driver) && model == "gpt-6.3-astra").then_some(&["text", "image", "audio"])
}

pub(super) fn normalize_responses_input(request: &mut Map<String, Value>) {
    let Some(Value::Array(items)) = request.get_mut("input") else {
        return;
    };
    for item in items {
        let field = match item.get("type").and_then(Value::as_str) {
            Some("function_call_output" | "custom_tool_call_output") => "output",
            None | Some("message") if item.get("role").and_then(Value::as_str) == Some("user") => {
                "content"
            }
            _ => continue,
        };
        let Some(Value::Array(parts)) = item.get_mut(field) else {
            continue;
        };
        for part in parts {
            if part["type"] == "input_audio" {
                crate::api::openai_audio::to_inline(part);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_and_responses_preserve_native_and_future_input_fields() {
        let parts = json!([
            {"type":"input_audio","file_id":"file-clip","extension":"keep"},
            {"type":"future_part","payload":{"extra":true}},
            {"type":"input_audio","input_audio":{"format":"wav","data":"QQ==","extra":1},"tag":"keep"}
        ]);
        let mut expected = parts.clone();
        expected[2] = json!({"type":"input_audio","input_audio":{"extra":1},"tag":"keep",
            "audio_url":"data:audio/wav;base64,QQ=="});
        for protocol in [Protocol::OpenAiChat, Protocol::OpenAiResponses] {
            let mut body = json!({"model":"alias","extension":{"keep":true}});
            let key = if matches!(protocol, Protocol::OpenAiChat) {
                "messages"
            } else {
                "input"
            };
            body[key] = json!([{"role":"user","content":parts}]);
            let config = json!({"base_url":BASE_URL,"network_scope":"public",
                "reservation_token_bounds":{"gpt-6.3-astra":64}});
            prepare_request_with_id(&mut body, "gpt-6.3-astra", &config, Uuid::nil(), protocol)
                .unwrap();
            assert_eq!(body["input"][0]["content"], expected);
            assert_eq!(body["extension"], json!({"keep":true}));
        }
    }

    #[test]
    fn audio_tool_outputs_keep_native_references_and_convert_sdk_parts_once() {
        let mut request = json!({"input":[
            {"type":"function_call_output","output":[
                {"type":"input_audio","file_id":"file-clip"},
                {"type":"input_audio","audio_url":"data:audio/ogg;base64,QQ=="},
                {"type":"input_audio","input_audio":{"format":"mp3","data":"QQ=="}}
            ]}
        ]});
        let mut expected = request.clone();
        expected["input"][0]["output"][2] =
            json!({"type":"input_audio","audio_url":"data:audio/mpeg;base64,QQ=="});
        for _ in 0..2 {
            normalize_responses_input(request.as_object_mut().unwrap());
            assert_eq!(request, expected);
        }
    }
}
