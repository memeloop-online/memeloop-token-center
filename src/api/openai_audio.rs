use serde_json::{Value, json};

use super::generation::is_valid_bounded_base64;
use crate::conversation::{INPUT_AUDIO_FORMATS, input_audio_mime};
use crate::error::AppError;

// Chat audio history denotes a previous assistant output. It cannot be
// reinterpreted as user input, or stand in for content without an identity.
pub(super) fn assistant_reference(role: &str, audio: Value) -> Result<Option<Value>, AppError> {
    if audio.is_null() {
        return Ok(None);
    }
    if role != "assistant" || audio["id"].as_str().is_none_or(|id| id.trim().is_empty()) {
        return Err(AppError::BadRequest(
            "Chat audio history requires an assistant message with an audio id".into(),
        ));
    }
    Ok(Some(audio))
}

// Translate only an unambiguous inline recording. Never fetch a reference,
// guess a new format, overwrite an extension, or emit two copies of the data.
fn sdk_mime(part: &Value) -> Option<&'static str> {
    if part.get("audio_url").is_some() || part.get("file_id").is_some() {
        return None;
    }
    let audio = &part["input_audio"];
    let mime = input_audio_mime(audio)?;
    let data = audio["data"].as_str()?;
    is_valid_bounded_base64(data, data.len()).then_some(mime)
}

pub(super) fn to_inline(part: &mut Value) {
    let Some(mime) = sdk_mime(part) else { return };
    let prefix = format!("data:{mime};base64,");
    let Some(object) = part.as_object_mut() else {
        return;
    };
    let Some(audio) = object.get_mut("input_audio").and_then(Value::as_object_mut) else {
        return;
    };
    let Some(Value::String(mut data)) = audio.remove("data") else {
        return;
    };
    data.insert_str(0, &prefix);
    audio.remove("format");
    if audio.is_empty() {
        object.remove("input_audio");
    }
    object.insert("audio_url".into(), Value::String(data));
}

fn inline_format(part: &Value) -> Option<(&'static str, usize)> {
    if part.get("file_id").is_some()
        || part.get("input_audio").is_some_and(|audio| {
            !audio.is_object() || audio.get("format").is_some() || audio.get("data").is_some()
        })
    {
        return None;
    }
    let url = part["audio_url"].as_str()?;
    let (mime, data) = url.strip_prefix("data:")?.split_once(";base64,")?;
    let (format, _) = INPUT_AUDIO_FORMATS
        .into_iter()
        .find(|(_, known)| *known == mime)?;
    is_valid_bounded_base64(data, data.len()).then_some((format, url.len() - data.len()))
}

pub(super) fn is_readable(part: &Value) -> bool {
    sdk_mime(part).is_some() || inline_format(part).is_some()
}

pub(super) fn to_sdk(part: &mut Value) {
    let Some((format, prefix)) = inline_format(part) else {
        return;
    };
    let Some(object) = part.as_object_mut() else {
        return;
    };
    let Some(Value::String(mut data)) = object.remove("audio_url") else {
        return;
    };
    data.drain(..prefix);
    let audio = object.entry("input_audio").or_insert_with(|| json!({}));
    audio["format"] = json!(format);
    audio["data"] = Value::String(data);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_audio_roundtrips_once_with_extensions() {
        for (format, mime) in INPUT_AUDIO_FORMATS {
            let sdk = json!({"type":"input_audio","input_audio":{"format":format,"data":"QQ==","extra":1},"tag":[1]});
            let mut part = sdk.clone();
            for _ in 0..2 {
                to_inline(&mut part);
                assert_eq!(
                    part,
                    json!({"type":"input_audio","audio_url":format!("data:{mime};base64,QQ=="),"input_audio":{"extra":1},"tag":[1]})
                );
            }
            for _ in 0..2 {
                to_sdk(&mut part);
                assert_eq!(part, sdk);
            }
        }
    }

    #[test]
    fn opaque_or_conflicting_audio_is_unchanged() {
        for original in [
            json!({"input_audio":{"format":"flac","data":"QQ=="}}),
            json!({"input_audio":{"format":"wav","data":"!!!!"}}),
            json!({"input_audio":{"format":"mp3","data":null}}),
            json!({"audio_url":"data:audio/wav;base64,QQ==","input_audio":{"format":"wav"}}),
            json!({"audio_url":"data:audio/wav;base64,QQ==","input_audio":null}),
            json!({"audio_url":"data:audio/ogg;base64,QQ=="}),
            json!({"audio_url":"https://example.org/clip.wav"}),
            json!({"file_id":"file-clip","input_audio":{"format":"wav","data":"QQ=="}}),
        ] {
            let mut part = original.clone();
            to_inline(&mut part);
            to_sdk(&mut part);
            assert_eq!(part, original);
        }
    }
}
