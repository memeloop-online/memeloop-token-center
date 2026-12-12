use super::*;

// Match the Codex bundled models catalog. Unknown models are not advertised;
// the upstream remains authoritative for newly added models and snapshots.
pub(in crate::api) fn input_modalities(
    driver: &str,
    model: &str,
) -> Option<&'static [&'static str]> {
    (is_driver(driver) && model == "gpt-6.3-astra").then_some(&["text", "image", "audio"])
}

// Both public SDKs use nested input_audio; Codex uses an inline audio_url.
fn inline_part(part: &mut Value) -> Result<(), AppError> {
    let invalid =
        || AppError::BadRequest("input_audio requires base64 data and wav or mp3 format".into());
    if part.get("audio_url").is_some() || part.get("file_id").is_some() {
        return Err(invalid());
    }
    let audio = &part["input_audio"];
    let mime = match audio["format"].as_str() {
        Some("wav") => "audio/wav",
        Some("mp3") => "audio/mpeg",
        _ => return Err(invalid()),
    };
    let data = audio["data"].as_str().ok_or_else(invalid)?;
    // The gateway has admitted the body. Validate encoding without a second
    // decoded recording or an image-specific size limit.
    if !crate::api::generation::is_valid_bounded_base64(data, data.len()) {
        return Err(invalid());
    }
    let url = format!("data:{mime};base64,{data}");
    let object = part.as_object_mut().ok_or_else(invalid)?;
    let audio = object
        .get_mut("input_audio")
        .and_then(Value::as_object_mut)
        .ok_or_else(invalid)?;
    audio.remove("format");
    audio.remove("data");
    if audio.is_empty() {
        object.remove("input_audio");
    }
    object.insert("audio_url".into(), Value::String(url));
    Ok(())
}

pub(super) fn normalize_responses_input(request: &mut Map<String, Value>) -> Result<(), AppError> {
    let Some(Value::Array(items)) = request.get_mut("input") else {
        return Ok(());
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
            // Leave native audio_url and file_id references untouched.
            if part["type"] == "input_audio"
                && part.get("input_audio").is_some_and(|audio| {
                    audio.get("data").is_some() || audio.get("format").is_some()
                })
            {
                inline_part(part)?;
            }
        }
    }
    Ok(())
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
            normalize_responses_input(request.as_object_mut().unwrap()).unwrap();
            assert_eq!(request, expected);
        }
    }

    #[test]
    fn audio_rejects_ambiguous_or_invalid_sdk_data() {
        for audio in [
            json!({"format":"flac","data":"QQ=="}),
            json!({"format":"wav","data":""}),
            json!({"format":"wav","data":"!!!!"}),
            json!({"format":"mp3","data":null}),
        ] {
            assert!(inline_part(&mut json!({"type":"input_audio","input_audio":audio})).is_err());
        }
        assert!(
            inline_part(&mut json!({"type":"input_audio","file_id":"file-clip",
            "input_audio":{"format":"wav","data":"QQ=="}}))
            .is_err()
        );
    }
}
