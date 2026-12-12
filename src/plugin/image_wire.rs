//! Declarative request and response mapping for synchronous image providers.
//! The package supplies the mapping; the host keeps credentials and media bytes.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::LazyLock,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    PluginManifest, PluginRuntime, read_identity_bytes, safe_child, validate_provider_path,
};
use crate::error::AppError;

pub(super) fn asset_digest(provider: &crate::provider::ProviderType) -> Option<&Value> {
    provider
        .config_schema
        .pointer("/$defs/image-wire-asset/const")
}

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

    /// Only the original package predates signed image assets. A newer
    /// package must supply its own mapping; missing assets never downgrade.
    pub(crate) fn legacy_image_wire(&self, provider: &str) -> Option<&'static ImageWire> {
        if provider != crate::provider::antigravity::DRIVER
            || !self.plugins.iter().any(|plugin| {
                let manifest = &plugin.manifest;
                manifest.id == provider
                    && manifest.version == "0.1.0"
                    && manifest.contributions.providers.iter().any(|candidate| {
                        candidate.id == provider && asset_digest(candidate).is_none()
                    })
            })
        {
            return None;
        }
        Some(&LEGACY_IMAGE_WIRE)
    }
}

// Preserve the original provider's wire format through the same bounded
// request renderer and borrowed response parser as signed assets.
static LEGACY_IMAGE_WIRE: LazyLock<ImageWire> = LazyLock::new(|| {
    serde_json::from_value(serde_json::json!({
        "path": "/v1internal:generateContent",
        "request": {
            "model": {"$image_input": "model"}, "project": {"$image_input": "account"},
            "userAgent": "antigravity", "requestType": "image_gen",
            "requestId": {"$image_input": "request_id"},
            "request": {
                "contents": [{"role": "user", "parts": [{"text": {"$image_input": "prompt"}}]}],
                "generationConfig": {"responseModalities": ["TEXT", "IMAGE"], "imageConfig": null}
            }
        },
        "accepted_options": {
            "response_format": "b64_json", "quality": "auto", "background": "auto",
            "moderation": "auto", "stream": false, "partial_images": 0
        },
        "model_name_contains": "image", "account_field": "project_id",
        "request_id_prefix": "image_gen/", "request_id_suffix": "/12",
        "size_pointer": "/request/generationConfig/imageConfig",
        "sizes": {
            "auto": null, "1024x1024": {"aspectRatio": "1:1"},
            "1536x1024": {"aspectRatio": "3:2"}, "1024x1536": {"aspectRatio": "2:3"}
        },
        "response": {
            "path": ["response", "candidates", "*", "content", "parts", "*"],
            "image_fields": ["inlineData", "inline_data"], "mime_fields": ["mimeType", "mime_type"],
            "data_field": "data", "mime_types": ["image/png", "image/jpeg", "image/webp"]
        }
    }))
    .expect("valid legacy image mapping")
});

pub(super) const ASSET: &str = "image-wire.json";
pub(super) const MAX_BYTES: u64 = 64 * 1024;

pub(super) fn read_asset(directory: &Path) -> Result<Option<Vec<u8>>, AppError> {
    match fs::symlink_metadata(directory.join(ASSET)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(AppError::BadRequest(
            "image mapping asset is unavailable".into(),
        )),
        Ok(_) => read_identity_bytes(&safe_child(directory, ASSET)?, MAX_BYTES).map(Some),
    }
}

pub(super) fn load_contributions(
    bytes: Option<Vec<u8>>,
    manifest: &mut PluginManifest,
) -> Result<(), AppError> {
    static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../schemas/plugin-image-wire.schema.json"))
            .expect("valid built-in image mapping schema")
    });
    let providers: BTreeMap<_, _> = manifest
        .contributions
        .providers
        .iter()
        .filter_map(|provider| asset_digest(provider).map(|digest| (provider.id.as_str(), digest)))
        .collect();
    let Some(bytes) = bytes else {
        return if providers.is_empty() {
            Ok(())
        } else {
            Err(AppError::BadRequest(
                "image mapping asset is unavailable".into(),
            ))
        };
    };
    use sha2::{Digest as _, Sha256};
    let digest = format!("sha256:{:x}", Sha256::digest(&bytes));
    if providers.is_empty()
        || providers
            .values()
            .any(|value| value.as_str() != Some(&digest))
    {
        return Err(AppError::BadRequest(
            "image mapping asset digest does not match its provider".into(),
        ));
    }
    let value = serde_json::from_slice(&bytes)
        .map_err(|_| AppError::BadRequest("image mapping asset is invalid JSON".into()))?;
    crate::schema::validate_instance(&SCHEMA, &value)?;
    manifest.contributions.image_wire = serde_json::from_value(value)
        .map_err(|_| AppError::BadRequest("image mapping asset is invalid".into()))?;
    if !providers
        .keys()
        .copied()
        .eq(manifest.contributions.image_wire.keys().map(String::as_str))
    {
        return Err(AppError::BadRequest(
            "image mappings must match the declaring providers".into(),
        ));
    }
    validate_contributions(manifest)
}

fn validate_contributions(manifest: &PluginManifest) -> Result<(), AppError> {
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
        let headers = &provider.config_schema["properties"]["request_headers"];
        if field.get("type").and_then(Value::as_str) != Some("string")
            || field.get("writeOnly").and_then(Value::as_bool) == Some(true)
            || (!headers.is_null()
                && (headers.get("writeOnly").and_then(Value::as_bool) != Some(true)
                    || provider.oauth_adapter.as_ref().is_none_or(|oauth| {
                        oauth.flow_kind != crate::provider::OAuthFlowKind::AuthorizationCodePkce
                    })))
            || !wire.size_pointer.strip_prefix('/').is_some_and(|path| {
                path.split('/').count() <= 8
                    && path.split('/').all(|part| {
                        !part.is_empty()
                            && part.len() <= 64
                            && part
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
                    })
            })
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
        let mut bindings = BTreeSet::new();
        validate_bindings(&wire.request, &mut bindings)?;
        if !bindings.contains("model") || !bindings.contains("prompt") {
            return Err(invalid());
        }
    }
    Ok(())
}

fn validate_bindings<'a>(value: &'a Value, used: &mut BTreeSet<&'a str>) -> Result<(), AppError> {
    match value {
        Value::Object(fields) if fields.contains_key("$image_input") => {
            let input = fields["$image_input"].as_str().filter(|key| {
                fields.len() == 1 && matches!(*key, "model" | "prompt" | "account" | "request_id")
            });
            if input.is_none_or(|key| !used.insert(key)) {
                return Err(AppError::BadRequest(
                    "invalid or repeated image template binding".into(),
                ));
            }
        }
        Value::Object(fields) => {
            for value in fields.values() {
                validate_bindings(value, used)?;
            }
        }
        Value::Array(items) => {
            for value in items {
                validate_bindings(value, used)?;
            }
        }
        _ => {}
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_manifest_projection_stays_stable_and_detects_asset_changes() {
        let directory = tempfile::tempdir().unwrap();
        let manifest_bytes = include_bytes!("../../tests/fixtures/projected-image-plugin.json");
        let asset_bytes = include_bytes!("../../tests/fixtures/projected-image-wire.json");
        fs::write(directory.path().join("plugin.json"), manifest_bytes).unwrap();
        let asset = directory.path().join("image-wire.json");
        assert!(super::super::validate_plugin_package(directory.path()).is_err());
        fs::write(&asset, asset_bytes).unwrap();
        let legacy: PluginManifest = serde_json::from_slice(manifest_bytes).unwrap();
        let loaded = super::super::validate_plugin_package(directory.path()).unwrap();
        assert_eq!(loaded.contributions.image_wire.len(), 1);
        assert_eq!(
            serde_json::to_vec(&legacy).unwrap(),
            serde_json::to_vec(&loaded).unwrap()
        );
        let mut changed = asset_bytes.to_vec();
        changed.push(b' ');
        fs::write(&asset, changed).unwrap();
        assert!(super::super::validate_plugin_package(directory.path()).is_err());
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
