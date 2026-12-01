//! Declarative request and response mapping for synchronous image providers.
//! The package supplies the mapping; the host keeps credentials and media bytes.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{PluginManifest, PluginRuntime, validate_provider_path};
use crate::error::AppError;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImageWire {
    pub path: String,
    request: Value,
    #[serde(default)]
    accepted_options: BTreeMap<String, Value>,
    #[serde(default)]
    model_name_contains: Option<String>,
    account_field: String,
    request_id_prefix: String,
    request_id_suffix: String,
    size_pointer: String,
    sizes: BTreeMap<String, Value>,
    pub response: ImageProjection,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImageProjection {
    /// Object field names and `*` for array traversal, ending at a JSON object.
    pub path: Vec<String>,
    pub image_fields: Vec<String>,
    pub mime_fields: Vec<String>,
    pub data_field: String,
    pub mime_types: Vec<String>,
}

impl PluginRuntime {
    pub(crate) fn image_wire(&self, provider: &str) -> Option<&ImageWire> {
        self.plugins
            .iter()
            .find_map(|plugin| plugin.manifest.contributions.image_wire.get(provider))
    }
}

pub(super) fn validate_contributions(manifest: &PluginManifest) -> Result<(), AppError> {
    for (driver, wire) in &manifest.contributions.image_wire {
        let invalid = || AppError::BadRequest("invalid synchronous image mapping".into());
        let provider = manifest
            .contributions
            .providers
            .iter()
            .find(|provider| {
                &provider.id == driver
                    && provider.protocols.iter().any(|value| value == "generation")
                    && provider.modalities.iter().any(|value| value == "image")
            })
            .ok_or_else(invalid)?;
        let field = &provider.config_schema["properties"][&wire.account_field];
        if field.get("type").and_then(Value::as_str) != Some("string")
            || field.get("writeOnly").and_then(Value::as_bool) == Some(true)
            || wire.request.pointer(&wire.size_pointer) != Some(&Value::Null)
            || !wire
                .size_pointer
                .rsplit_once('/')
                .is_some_and(|(parent, _)| {
                    wire.request.pointer(parent).is_some_and(Value::is_object)
                })
            || !wire.request.is_object()
        {
            return Err(invalid());
        }
        validate_provider_path(&wire.path).map_err(|_| invalid())?;
        if wire
            .path
            .bytes()
            .any(|b| !b.is_ascii_alphanumeric() && !b"/_-.:".contains(&b))
            || wire
                .path
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(invalid());
        }
        let mut shape = wire.request.clone();
        render(&mut shape, "model", "prompt", "account", "request-id").map_err(|_| invalid())?;
    }
    Ok(())
}

impl ImageWire {
    pub(crate) fn prepare(
        &self,
        model: &str,
        config: &Value,
        request: &Value,
    ) -> Result<Value, AppError> {
        let object = request
            .as_object()
            .ok_or_else(|| AppError::BadRequest("image request must be an object".into()))?;
        let allowed = object.iter().all(|(key, value)| match key.as_str() {
            "model" => value.is_string(),
            "prompt" | "n" | "size" => true,
            _ => self.accepted_options.get(key) == Some(value),
        });
        if !allowed {
            return Err(AppError::BadRequest(
                "unsupported image parameter or value".into(),
            ));
        }
        if object
            .get("n")
            .is_some_and(|count| count.as_i64() != Some(1))
        {
            return Err(AppError::BadRequest(
                "this image route generates one image per request".into(),
            ));
        }
        let prompt = request
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|prompt| !prompt.trim().is_empty())
            .ok_or_else(|| AppError::BadRequest("image prompt is required".into()))?;
        let account = config
            .get(&self.account_field)
            .and_then(Value::as_str)
            .filter(|account| !account.trim().is_empty())
            .ok_or_else(|| {
                AppError::BadRequest("image provider account configuration is required".into())
            })?;
        if model.is_empty()
            || model.len() > 200
            || self
                .model_name_contains
                .as_ref()
                .is_some_and(|part| !model.contains(part))
        {
            return Err(AppError::BadRequest(
                "choose a compatible image model".into(),
            ));
        }
        let size = match request.get("size") {
            None => &Value::Null,
            Some(size) => size
                .as_str()
                .and_then(|size| self.sizes.get(size))
                .ok_or_else(|| AppError::BadRequest("unsupported image size".into()))?,
        };
        let request_id = format!(
            "{}{}/{}{}",
            self.request_id_prefix,
            crate::db::unix_millis(),
            uuid::Uuid::now_v7(),
            self.request_id_suffix
        );
        let mut body = self.request.clone();
        render(&mut body, model, prompt, account, &request_id)?;
        let (parent, field) = self
            .size_pointer
            .rsplit_once('/')
            .ok_or_else(|| AppError::internal("invalid_image_size_mapping"))?;
        let target = body
            .pointer_mut(parent)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| AppError::internal("invalid_image_size_mapping"))?;
        if size.is_null() {
            target.remove(field);
        } else {
            target.insert(field.to_owned(), size.clone());
        }
        Ok(body)
    }
}

fn render(
    value: &mut Value,
    model: &str,
    prompt: &str,
    account: &str,
    id: &str,
) -> Result<(), AppError> {
    match value {
        Value::Object(fields) => {
            if let Some(source) = fields.get("$image_input") {
                let source = match source.as_str().filter(|_| fields.len() == 1) {
                    Some("model") => model,
                    Some("prompt") => prompt,
                    Some("account") => account,
                    Some("request_id") => id,
                    _ => {
                        return Err(AppError::BadRequest(
                            "invalid image template binding".into(),
                        ));
                    }
                };
                *value = Value::String(source.to_owned());
            } else {
                for value in fields.values_mut() {
                    render(value, model, prompt, account, id)?;
                }
            }
        }
        Value::Array(items) => {
            for value in items {
                render(value, model, prompt, account, id)?;
            }
        }
        _ => {}
    }
    Ok(())
}
