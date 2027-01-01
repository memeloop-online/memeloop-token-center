//! Wire spelling is not permission to select a different priced model.
use super::{AppError, BTreeMap, RequestRules, invalid_contribution};

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatalogEntry {
    pub(crate) id: String,
    pub(crate) context_window: i64,
    pub(crate) max_output_tokens: i64,
}

pub(super) fn validate_catalog(entries: &[CatalogEntry]) -> Result<(), AppError> {
    let mut ids = std::collections::BTreeSet::new();
    if !(1..=5000).contains(&entries.len())
        || entries.iter().any(|entry| {
            !(1..=128).contains(&entry.id.len())
                || !entry.id.as_bytes()[0].is_ascii_lowercase()
                || !entry.id.bytes().all(|c| {
                    c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'_' | b'-')
                })
                || !ids.insert(&entry.id)
                || !(1..=10_000_000).contains(&entry.context_window)
                || !(1..=entry.context_window).contains(&entry.max_output_tokens)
        })
    {
        return Err(invalid_contribution());
    }
    Ok(())
}

/// The same equivalence classes size every authorized candidate before its
/// transport config is read and constrain what a signed package may express.
fn approved_alias(base: &str) -> Option<&'static str> {
    match base {
        "k2.7-code" | "for-coding" => Some("kimi-for-coding"),
        "k2.7-code-highspeed" | "for-coding-highspeed" => Some("kimi-for-coding-highspeed"),
        _ => None,
    }
}

pub(super) fn validate(aliases: &BTreeMap<String, String>) -> Result<(), AppError> {
    if aliases.is_empty()
        || aliases
            .iter()
            .any(|(source, target)| approved_alias(source) != Some(target.as_str()))
    {
        return Err(invalid_contribution());
    }
    Ok(())
}

/// Called only for the native coding dialect, never on a client-facing model
/// or a billing key. A partial signed table cannot fall back to a legacy alias.
pub(crate) fn wire_model(model: &str, rules: Option<&RequestRules>) -> Result<String, AppError> {
    let model = model.trim();
    let (base, suffix) = match model.rfind('(') {
        Some(index) if model.ends_with(')') => (&model[..index], &model[index..]),
        _ => (model, ""),
    };
    let base = base.trim().to_ascii_lowercase();
    let base = base.strip_suffix("[1m]").unwrap_or(&base);
    let base = base.strip_prefix("kimi-").unwrap_or(base);
    let normalized = match (approved_alias(base), rules) {
        (Some(_), Some(RequestRules::RepairChatHistory { model_aliases, .. })) => {
            model_aliases.get(base).map(String::as_str).ok_or_else(|| {
                AppError::Conflict("bound package does not declare this model alias".into())
            })?
        }
        (legacy, _) => legacy.unwrap_or(base),
    };
    Ok(format!("{normalized}{suffix}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_aliases_preserve_tier_and_reject_unlisted_or_redirected_models() {
        let mut aliases =
            BTreeMap::from([("k2.7-code".into(), "kimi-for-coding-highspeed".into())]);
        assert!(validate(&aliases).is_err());
        aliases.insert("k2.7-code".into(), "kimi-for-coding".into());
        validate(&aliases).unwrap();
        let rules = RequestRules::RepairChatHistory {
            infer_unique_tool_id: true,
            reuse_previous_reasoning: true,
            model_aliases: aliases,
        };
        assert_eq!(
            wire_model("KIMI-K2.7-CODE[1m](1024)", Some(&rules)).unwrap(),
            "kimi-for-coding(1024)"
        );
        assert!(wire_model("k2.7-code-highspeed", Some(&rules)).is_err());
        assert_eq!(wire_model("kimi-k3", Some(&rules)).unwrap(), "k3");
        assert_eq!(
            wire_model("k2.7-code-highspeed", None).unwrap(),
            "kimi-for-coding-highspeed"
        );
    }
}
