//! Offline declaration validation only. Callers must supply an independently
//! approved manifest and immutable asset digest; this module grants no network
//! authority and is not wired into production account operations.
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    format_version: u32,
    provider: String,
    operation: String,
    request: Value,
    response: Value,
}

/// A digest-bound read declaration, usable only with its original host inputs.
#[derive(Debug)]
pub struct CatalogDeclaration {
    provider: String,
    origin: String,
    project: String,
}

impl CatalogDeclaration {
    /// `approved_manifest` and `pinned_digest` must come from the same immutable
    /// authorized revision, never from an untrusted package's self-assertion.
    pub fn validate(
        asset: &[u8],
        approved_manifest: &Value,
        pinned_digest: &str,
        provider: &str,
        expected_origin: &str,
        expected_project: &str,
    ) -> Result<Self, String> {
        if asset.len() > 65536 {
            return Err("catalog declaration exceeds limit".into());
        }
        let actual = format!("sha256:{:x}", Sha256::digest(asset));
        let providers = approved_manifest
            .pointer("/contributions/providers")
            .and_then(Value::as_array)
            .ok_or("missing approved providers")?;
        let matches: Vec<_> = providers
            .iter()
            .filter(|p| p["id"].as_str() == Some(provider))
            .collect();
        if matches.len() != 1 {
            return Err("provider must have one approved declaration".into());
        }
        let projection = matches[0]
            .pointer("/config_schema/$defs/catalog-wire-asset/const")
            .and_then(Value::as_str)
            .ok_or("missing approved asset digest")?;
        if actual != pinned_digest || actual != projection {
            return Err("catalog asset differs from approved immutable pin".into());
        }
        let declaration: Declaration =
            serde_json::from_slice(asset).map_err(|_| "invalid catalog declaration")?;
        if declaration.format_version != 1
            || declaration.provider != provider
            || declaration.operation != "read_only_model_catalog"
        {
            return Err("unsupported catalog operation".into());
        }
        // The v1 template deliberately has no arbitrary URL, headers or body.
        if declaration.request
            != json!({"method":"POST","path":"/v1internal:fetchAvailableModels","origin":"host_validated_account_base_url","authentication":"host_account","body":{"project":{"$host_account":"project_id"}}})
        {
            return Err("unsupported catalog request template".into());
        }
        if declaration.response
            != json!({"max_bytes":1048576,"object_pointer":"/models","max_entries_before_filter":4096,"ids":"object_keys","nonempty":true,"max_id_utf8_bytes":200,"contains_case_sensitive":"image","protocol":"generation"})
        {
            return Err("unsupported catalog response projection".into());
        }
        let origin = url::Url::parse(expected_origin).map_err(|_| "invalid host origin")?;
        if origin.scheme() != "https"
            || origin.host_str().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
        {
            return Err("host must supply a validated HTTPS origin".into());
        }
        if expected_project.trim().is_empty() || expected_project.len() > 256 {
            return Err("host must supply an existing project".into());
        }
        Ok(Self {
            provider: provider.into(),
            origin: origin.origin().ascii_serialization(),
            project: expected_project.into(),
        })
    }

    /// Recheck host inputs before a caller considers dispatch. No HTTP occurs.
    pub fn request(&self, provider: &str, origin: &str, project: &str) -> Result<Value, String> {
        let origin = url::Url::parse(origin).map_err(|_| "invalid host origin")?;
        if provider != self.provider
            || origin.as_str() != format!("{}/", self.origin)
            || project != self.project
        {
            return Err("catalog host binding changed".into());
        }
        Ok(
            json!({"method":"POST","origin":self.origin,"path":"/v1internal:fetchAvailableModels","body":{"project":self.project}}),
        )
    }

    pub fn parse_models(&self, response: &[u8]) -> Result<Vec<String>, String> {
        if response.len() > 1048576 {
            return Err("catalog response exceeds byte limit".into());
        }
        let response: Value =
            serde_json::from_slice(response).map_err(|_| "invalid catalog JSON")?;
        let models = response
            .get("models")
            .and_then(Value::as_object)
            .ok_or("invalid catalog models object")?;
        if models.len() > 4096 {
            return Err("catalog exceeds prefilter entry limit".into());
        }
        let mut ids: Vec<_> = models
            .keys()
            .filter(|id| !id.is_empty() && id.len() <= 200 && id.contains("image"))
            .cloned()
            .collect();
        ids.sort();
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Exact immutable example commit 6a5dd24; offline data, not production trust.
    const ASSET: &[u8] =
        include_bytes!("../../tests/fixtures/catalog-declaration/catalog-wire.json");
    const MANIFEST: &[u8] = include_bytes!("../../tests/fixtures/catalog-declaration/plugin.json");
    fn load(asset: &[u8], origin: &str, project: &str) -> Result<CatalogDeclaration, String> {
        let manifest: Value = serde_json::from_slice(MANIFEST).unwrap();
        let digest = manifest
            .pointer("/contributions/providers/0/config_schema/$defs/catalog-wire-asset/const")
            .unwrap()
            .as_str()
            .unwrap();
        CatalogDeclaration::validate(
            asset,
            &manifest,
            digest,
            "google-antigravity",
            origin,
            project,
        )
    }
    #[test]
    fn immutable_declaration_and_host_bindings() {
        let catalog = load(ASSET, "https://catalog.example/", "project").unwrap();
        assert!(
            catalog
                .request("google-antigravity", "https://catalog.example/", "project")
                .is_ok()
        );
        assert!(
            catalog
                .request("google-antigravity", "https://other.example/", "project")
                .is_err()
        );
        assert!(
            catalog
                .request("google-antigravity", "https://catalog.example/", "changed")
                .is_err()
        );
        let mut changed = ASSET.to_vec();
        changed.push(b' ');
        assert!(load(&changed, "https://catalog.example/", "project").is_err());
        assert!(load(b"", "https://catalog.example/", "project").is_err());
        for origin in [
            "http://catalog.example/",
            "https://user@catalog.example/",
            "https://catalog.example/path",
            "https://catalog.example/?query",
        ] {
            assert!(load(ASSET, origin, "project").is_err());
        }
        assert!(load(ASSET, "https://catalog.example/", " ").is_err());
    }
    #[test]
    fn exact_response_boundaries_and_utf8_order() {
        let catalog = load(ASSET, "https://catalog.example/", "project").unwrap();
        let parse = |v: Value| catalog.parse_models(&serde_json::to_vec(&v).unwrap());
        assert_eq!(
            parse(json!({"models":{"image𐀀":{},"image\u{e000}":{},"IMAGE":{},"text":{}}})).unwrap(),
            vec!["image\u{e000}", "image𐀀"]
        );
        for value in [
            Value::Null,
            json!({}),
            json!({"models":[]}),
            json!({"models":null}),
        ] {
            assert!(parse(value).is_err());
        }
        assert!(catalog.parse_models(b"{").is_err());
        assert!(catalog.parse_models(&[255]).is_err());
        let mut models = serde_json::Map::new();
        for i in 0..4096 {
            models.insert(format!("text{i}"), Value::Null);
        }
        assert!(parse(json!({"models":models})).unwrap().is_empty());
        models.insert("another".into(), Value::Null);
        assert!(parse(json!({"models":models})).is_err());
        let mut models = serde_json::Map::new();
        models.insert(format!("image{}", "a".repeat(195)), Value::Null);
        models.insert(format!("image{}", "a".repeat(196)), Value::Null);
        models.insert(format!("image{}", "😀".repeat(49)), Value::Null);
        assert_eq!(parse(json!({"models":models})).unwrap().len(), 1);
        let prefix = "{\"models\":{\"image\":{}},\"padding\":\"";
        let mut exact =
            format!("{prefix}{}\"}}", "x".repeat(1048576 - prefix.len() - 2)).into_bytes();
        assert_eq!(catalog.parse_models(&exact).unwrap(), vec!["image"]);
        exact.push(b' ');
        assert!(catalog.parse_models(&exact).is_err());
    }
}
