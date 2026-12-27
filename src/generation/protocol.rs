//! Shared generation protocol selection for the catalog, admission and replay.

use serde_json::Value;

use crate::{error::AppError, provider::ResolvedUpstream};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GenerationProtocolAdapter {
    SeedanceV3,
    ComfyUi,
    SiliconFlowVideoV1,
    WasuWanV1,
    TkmarketSeedanceV1,
}

impl GenerationProtocolAdapter {
    pub(crate) fn for_route(route: &ResolvedUpstream) -> Result<Self, AppError> {
        Self::detect(&route.driver, &route.config, &route.upstream_model)
            .ok_or_else(|| AppError::upstream("generation_driver_cannot_execute_asynchronous_jobs"))
    }

    /// These protocols are determined by the job's driver alone.
    pub(super) fn native(driver: &str) -> Option<Self> {
        match driver {
            "volcengine-seedance" => Some(Self::SeedanceV3),
            "comfyui" => Some(Self::ComfyUi),
            _ => None,
        }
    }

    /// Resolve saved input without reopening a live route. HTTP JSON video
    /// profiles validate on submission but leave the hashed input unchanged.
    pub(crate) fn normalize_replay(
        driver: &str,
        input: &mut Value,
        modality: Option<&str>,
    ) -> Result<(), AppError> {
        match Self::native(driver) {
            Some(adapter) if modality.is_none_or(|m| adapter.supports_modality(m)) => {
                if adapter == Self::SeedanceV3 {
                    normalize_seedance_duration(input)?;
                }
                Ok(())
            }
            None if driver == "http-json" && matches!(modality, None | Some("video")) => Ok(()),
            _ => Err(AppError::upstream(
                "generation_route_for_does_not_support_generation",
            )),
        }
    }

    pub(crate) fn detect(driver: &str, config: &Value, upstream_model: &str) -> Option<Self> {
        if driver != "http-json" {
            return Self::native(driver);
        }
        let models = config.get("video_models")?.as_array()?;
        if !models
            .iter()
            .any(|model| model.as_str() == Some(upstream_model))
        {
            return None;
        }
        match config.get("video_api")?.as_str()? {
            "wasu-wan-v1" if upstream_model == "wan3.0-video" => Some(Self::WasuWanV1),
            super::tkmarket_seedance::PROFILE
                if super::tkmarket_seedance::MODELS.contains(&upstream_model) =>
            {
                Some(Self::TkmarketSeedanceV1)
            }
            "siliconflow-v1" => Some(Self::SiliconFlowVideoV1),
            _ => None,
        }
    }

    pub(crate) fn supports_modality(self, modality: &str) -> bool {
        match self {
            Self::SeedanceV3
            | Self::SiliconFlowVideoV1
            | Self::WasuWanV1
            | Self::TkmarketSeedanceV1 => {
                matches!(modality, "video")
            }
            Self::ComfyUi => matches!(modality, "image" | "video"),
        }
    }

    /// Modalities advertised for a route in the public model catalog.  A
    /// SiliconFlow-profiled HTTP account retains the standard synchronous
    /// OpenAI Images contract alongside its asynchronous video adapter.
    pub(crate) const fn catalog_modalities(self) -> &'static [&'static str] {
        match self {
            Self::SeedanceV3 | Self::WasuWanV1 | Self::TkmarketSeedanceV1 => &["video"],
            Self::ComfyUi | Self::SiliconFlowVideoV1 => &["image", "video"],
        }
    }

    /// Reserve against the same input that will be hashed, archived and submitted.
    pub(crate) fn prepare_input(
        self,
        billing_unit: &str,
        input: &mut Value,
    ) -> Result<i64, AppError> {
        match (self, billing_unit) {
            // Zero means no supplier-guaranteed token ceiling. Admission requires
            // the existing metered-unlimited policy, never a guessed hard cap.
            (Self::TkmarketSeedanceV1, "million_tokens") => {
                super::tkmarket_seedance::validate_input(input)?;
                Ok(0)
            }
            (Self::TkmarketSeedanceV1, _) => Err(AppError::BadRequest(
                "tkmarket video requires million_tokens customer pricing".into(),
            )),
            (Self::WasuWanV1, "second") => {
                super::wasu_wan::validate_input(input)?;
                Ok(5)
            }
            (Self::WasuWanV1, _) => Err(AppError::BadRequest(
                "Wasu Wan generation price must use second billing".into(),
            )),
            (Self::SeedanceV3, "second") => normalize_seedance_duration(input),
            (Self::SiliconFlowVideoV1, "job") => {
                super::validate_siliconflow_video_parameters(input)?;
                Ok(1)
            }
            (Self::ComfyUi, "job") => Ok(1),
            (Self::ComfyUi, "megapixel") => super::comfyui_requested_pixels(input),
            (Self::SeedanceV3, _) => Err(AppError::BadRequest(
                "Seedance generation price must use second billing".into(),
            )),
            (Self::ComfyUi, _) => Err(AppError::BadRequest(
                "ComfyUI generation price must use job or megapixel billing".into(),
            )),
            (Self::SiliconFlowVideoV1, _) => Err(AppError::BadRequest(
                "SiliconFlow video generation price must use job billing".into(),
            )),
        }
    }

    pub(crate) fn parameter_schema(self, config: &Value) -> Option<Value> {
        match self {
            Self::WasuWanV1 => Some(super::wasu_wan::input_schema()),
            Self::TkmarketSeedanceV1 => Some(super::tkmarket_seedance::input_schema()),
            Self::ComfyUi => super::comfyui_parameter_schema(config).ok(),
            Self::SiliconFlowVideoV1 => Some(super::siliconflow_video_parameter_schema()),
            Self::SeedanceV3 => None,
        }
    }
}

pub(crate) fn normalize_seedance_duration(input: &mut Value) -> Result<i64, AppError> {
    let object = input
        .as_object_mut()
        .ok_or_else(|| AppError::BadRequest("generation input must be a JSON object".into()))?;
    let explicit = match object.get("duration") {
        None => None,
        Some(Value::Number(value)) => Some(value.as_i64().ok_or_else(|| {
            AppError::BadRequest("Seedance duration must be a JSON integer".into())
        })?),
        Some(_) => {
            return Err(AppError::BadRequest(
                "Seedance duration must be a JSON integer".into(),
            ));
        }
    };
    if explicit.is_some_and(|duration| !(1..=60).contains(&duration)) {
        return Err(AppError::BadRequest(
            "Seedance duration must be between 1 and 60 seconds".into(),
        ));
    }

    let mut content_duration = None;
    if let Some(content) = object.get_mut("content").and_then(Value::as_array_mut) {
        for item in content {
            let Some(text) = item.get_mut("text") else {
                continue;
            };
            let Some(original) = text.as_str() else {
                continue;
            };
            let tokens = original.split_whitespace().collect::<Vec<_>>();
            let mut normalized = Vec::with_capacity(tokens.len());
            let mut index = 0;
            let mut removed_duration = false;
            while index < tokens.len() {
                let token = tokens[index];
                if token == "--dur" {
                    if content_duration.is_some() {
                        return Err(AppError::BadRequest(
                            "Seedance content must contain at most one --dur option".into(),
                        ));
                    }
                    let raw = tokens.get(index + 1).ok_or_else(|| {
                        AppError::BadRequest(
                            "Seedance content --dur must be followed by an integer".into(),
                        )
                    })?;
                    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
                        return Err(AppError::BadRequest(
                            "Seedance content --dur must be followed by an integer".into(),
                        ));
                    }
                    let duration = raw.parse::<i64>().map_err(|_| {
                        AppError::BadRequest(
                            "Seedance content --dur must be followed by an integer".into(),
                        )
                    })?;
                    if !(1..=60).contains(&duration) {
                        return Err(AppError::BadRequest(
                            "Seedance duration must be between 1 and 60 seconds".into(),
                        ));
                    }
                    content_duration = Some(duration);
                    removed_duration = true;
                    index += 2;
                    continue;
                }
                if token.starts_with("--dur") {
                    return Err(AppError::BadRequest(
                        "Seedance content contains a malformed --dur option".into(),
                    ));
                }
                normalized.push(token);
                index += 1;
            }
            if removed_duration {
                *text = Value::String(normalized.join(" "));
            }
        }
    }
    if explicit.is_some() && content_duration.is_some() && explicit != content_duration {
        return Err(AppError::BadRequest(
            "Seedance duration conflicts with content --dur".into(),
        ));
    }
    let duration = explicit.or(content_duration).unwrap_or(5);
    object.insert("duration".to_owned(), Value::from(duration));
    Ok(duration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_explicitly_implemented_route_contracts_select_an_adapter() {
        assert_eq!(
            GenerationProtocolAdapter::detect("volcengine-seedance", &json!({}), "model"),
            Some(GenerationProtocolAdapter::SeedanceV3)
        );
        assert_eq!(
            GenerationProtocolAdapter::detect("comfyui", &json!({}), "workflow"),
            Some(GenerationProtocolAdapter::ComfyUi)
        );
        assert_eq!(
            GenerationProtocolAdapter::detect(
                "http-json",
                &json!({
                    "video_api": "siliconflow-v1",
                    "video_models": ["video-model"]
                }),
                "video-model"
            ),
            Some(GenerationProtocolAdapter::SiliconFlowVideoV1)
        );
        assert_eq!(
            GenerationProtocolAdapter::detect(
                "http-json",
                &json!({
                    "video_api": "siliconflow-v1",
                    "video_models": ["another-model"]
                }),
                "video-model"
            ),
            None
        );
        assert_eq!(
            GenerationProtocolAdapter::detect(
                "http-json",
                &json!({"video_api": "minimax-h3"}),
                "video-model"
            ),
            None
        );
    }

    #[test]
    fn adapter_owns_modality_normalization_and_billing_contracts() {
        let mut seedance = json!({"content": [{"type": "text", "text": "fox --dur 7"}]});
        assert!(GenerationProtocolAdapter::SeedanceV3.supports_modality("video"));
        assert!(!GenerationProtocolAdapter::SeedanceV3.supports_modality("image"));
        assert_eq!(
            GenerationProtocolAdapter::SeedanceV3
                .prepare_input("second", &mut seedance)
                .unwrap(),
            7
        );
        assert_eq!(seedance["duration"], 7);
        assert!(
            GenerationProtocolAdapter::SeedanceV3
                .prepare_input("job", &mut seedance)
                .is_err()
        );
    }
}
