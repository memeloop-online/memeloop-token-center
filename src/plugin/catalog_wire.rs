//! Test-only generic declaration parser. Digest equality is integrity, never
//! authentication or authorization. There is no HTTP executor in this slice.
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    format_version: u32,
    provider: String,
    operation: Operation,
    request: Request,
    response: Projection,
}
#[derive(Debug, Deserialize)]
enum Operation {
    #[serde(rename = "read_only_model_catalog")]
    ReadOnlyModelCatalog,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    method: Method,
    path: String,
    origin: Origin,
    authentication: Authentication,
    body: ProjectBody,
}
#[derive(Debug, Deserialize)]
enum Method {
    #[serde(rename = "POST")]
    Post,
}
#[derive(Debug, Deserialize)]
enum Origin {
    #[serde(rename = "host_validated_account_base_url")]
    Host,
}
#[derive(Debug, Deserialize)]
enum Authentication {
    #[serde(rename = "host_account")]
    Host,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectBody {
    project: ProjectBinding,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectBinding {
    #[serde(rename = "$host_account")]
    field: ProjectField,
}
#[derive(Debug, Deserialize)]
enum ProjectField {
    #[serde(rename = "project_id")]
    ProjectId,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
    max_bytes: usize,
    object_pointer: String,
    max_entries_before_filter: usize,
    ids: Ids,
    nonempty: bool,
    max_id_utf8_bytes: usize,
    contains_case_sensitive: String,
    protocol: Protocol,
}
#[derive(Debug, Deserialize)]
enum Ids {
    #[serde(rename = "object_keys")]
    Keys,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Protocol {
    Generation,
    ChatCompletions,
    Responses,
}

impl Declaration {
    fn parse(asset: &[u8], integrity_digest: &str) -> Result<Self, String> {
        if asset.len() > 65536 || format!("sha256:{:x}", Sha256::digest(asset)) != integrity_digest
        {
            return Err("asset integrity mismatch".into());
        }
        let declaration: Self =
            serde_json::from_slice(asset).map_err(|_| "invalid closed declaration schema")?;
        let path = &declaration.request.path;
        let projection = &declaration.response;
        if declaration.format_version != 1
            || declaration.provider.is_empty()
            || !path.starts_with('/')
            || path.starts_with("//")
            || path.contains(['?', '#', '\\', '%'])
            || path.split('/').any(|p| matches!(p, "." | ".."))
            || path.bytes().any(|b| b.is_ascii_control())
            || path.len() > 512
        {
            return Err("invalid relative catalog path".into());
        }
        if !projection.object_pointer.starts_with('/')
            || projection.object_pointer.len() > 256
            || projection
                .object_pointer
                .split('~')
                .skip(1)
                .any(|p| !p.starts_with(['0', '1']))
            || projection.max_bytes == 0
            || projection.max_bytes > 1048576
            || projection.max_entries_before_filter == 0
            || projection.max_entries_before_filter > 4096
            || projection.max_id_utf8_bytes == 0
            || projection.max_id_utf8_bytes > 200
            || projection.contains_case_sensitive.len() > 200
        {
            return Err("catalog projection exceeds generic ceilings".into());
        }
        Ok(declaration)
    }
    // Offline rendering only; host policy must separately authorize dispatch.
    fn render(&self, origin: &str, project: &str) -> Result<Value, String> {
        let url = url::Url::parse(origin).map_err(|_| "invalid host origin")?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || project.trim().is_empty()
            || project.len() > 256
        {
            return Err("invalid host inputs".into());
        }
        let Operation::ReadOnlyModelCatalog = self.operation;
        let Method::Post = self.request.method;
        let Origin::Host = self.request.origin;
        let Authentication::Host = self.request.authentication;
        let ProjectField::ProjectId = self.request.body.project.field;
        Ok(
            json!({"method":"POST","origin":url.origin().ascii_serialization(),"path":self.request.path,"body":{"project":project}}),
        )
    }
    fn project(&self, bytes: &[u8]) -> Result<Vec<Value>, String> {
        let p = &self.response;
        if bytes.len() > p.max_bytes {
            return Err("response byte limit".into());
        }
        let value: Value = serde_json::from_slice(bytes).map_err(|_| "invalid JSON")?;
        let models = value
            .pointer(&p.object_pointer)
            .and_then(Value::as_object)
            .ok_or("expected catalog object")?;
        if models.len() > p.max_entries_before_filter {
            return Err("prefilter entry limit".into());
        }
        let Ids::Keys = p.ids;
        let protocol = match p.protocol {
            Protocol::Generation => "generation",
            Protocol::ChatCompletions => "chat_completions",
            Protocol::Responses => "responses",
        };
        let mut ids: Vec<_> = models
            .keys()
            .filter(|id| {
                (!p.nonempty || !id.is_empty())
                    && id.len() <= p.max_id_utf8_bytes
                    && id.contains(&p.contains_case_sensitive)
            })
            .collect();
        ids.sort();
        Ok(ids
            .into_iter()
            .map(|id| json!({"id":id,"protocol":protocol}))
            .collect())
    }
}
fn fixture(path: &str, pointer: &str, filter: &str) -> Value {
    json!({"format_version":1,"provider":"synthetic-catalog","operation":"read_only_model_catalog","request":{"method":"POST","path":path,"origin":"host_validated_account_base_url","authentication":"host_account","body":{"project":{"$host_account":"project_id"}}},"response":{"max_bytes":1048576,"object_pointer":pointer,"max_entries_before_filter":4096,"ids":"object_keys","nonempty":true,"max_id_utf8_bytes":200,"contains_case_sensitive":filter,"protocol":"generation"}})
}
fn load(value: &Value) -> Result<Declaration, String> {
    let bytes = serde_json::to_vec(value).unwrap();
    Declaration::parse(&bytes, &format!("sha256:{:x}", Sha256::digest(&bytes)))
}
#[test]
fn synthetic_shapes_and_closed_schema() {
    for (path, pointer, filter, response) in [
        (
            "/catalog/list",
            "/models",
            "image",
            json!({"models":{"image𐀀":{},"image\u{e000}":{},"IMAGE":{}}}),
        ),
        (
            "/inventory:read",
            "/data/entries",
            "render",
            json!({"data":{"entries":{"render-small":{},"text":{}}}}),
        ),
    ] {
        let value = fixture(path, pointer, filter);
        let declaration = load(&value).unwrap();
        assert_eq!(
            declaration
                .render("https://catalog.example/", "project")
                .unwrap()["path"],
            path
        );
        assert!(
            !declaration
                .project(&serde_json::to_vec(&response).unwrap())
                .unwrap()
                .is_empty()
        );
        assert!(
            declaration
                .render("http://catalog.example/", "project")
                .is_err()
        );
        for bytes in [b"{".as_slice(), &[255], b"null", b"{\"models\":[]}"] {
            assert!(declaration.project(bytes).is_err());
        }
        let mut invalid = value.clone();
        invalid["request"]["headers"] = json!({});
        assert!(load(&invalid).is_err());
        let mut invalid = value.clone();
        invalid["response"]["max_bytes"] = json!(1048577);
        assert!(load(&invalid).is_err());
    }
    assert!(Declaration::parse(b"{}", "sha256:untrusted").is_err());
}
#[test]
fn external_package_same_parser() {
    let Some(directory) = std::env::var_os("MTC_CATALOG_PACKAGE") else {
        return;
    };
    let root = std::path::PathBuf::from(directory);
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(root.join("plugin.json")).unwrap()).unwrap();
    let digest = manifest
        .pointer("/contributions/providers/0/config_schema/$defs/catalog-wire-asset/const")
        .unwrap()
        .as_str()
        .unwrap();
    let asset = std::fs::read(root.join("catalog-wire.json")).unwrap();
    let declaration = Declaration::parse(&asset, digest).unwrap();
    assert_eq!(
        declaration
            .project(br#"{"models":{"fixture-image":{},"text":{}}}"#)
            .unwrap(),
        vec![json!({"id":"fixture-image","protocol":"generation"})]
    );
    let mut changed = asset;
    changed.push(b' ');
    assert!(Declaration::parse(&changed, digest).is_err());
}

#[test]
fn generic_boundaries_and_order() {
    let declaration = load(&fixture("/catalog", "/models", "image")).unwrap();
    let parse = |v: Value| declaration.project(&serde_json::to_vec(&v).unwrap());
    assert_eq!(
        parse(json!({"models":{"image𐀀":{},"image\u{e000}":{}}})).unwrap(),
        vec![
            json!({"id":"image\u{e000}","protocol":"generation"}),
            json!({"id":"image𐀀","protocol":"generation"})
        ]
    );
    let mut models = serde_json::Map::new();
    for i in 0..4096 {
        models.insert(format!("text{i}"), Value::Null);
    }
    assert!(parse(json!({"models":models})).unwrap().is_empty());
    models.insert("extra".into(), Value::Null);
    assert!(parse(json!({"models":models})).is_err());
    let mut models = serde_json::Map::new();
    models.insert(format!("image{}", "a".repeat(195)), Value::Null);
    models.insert(format!("image{}", "a".repeat(196)), Value::Null);
    models.insert(format!("image{}", "😀".repeat(49)), Value::Null);
    assert_eq!(parse(json!({"models":models})).unwrap().len(), 1);
    let prefix = "{\"models\":{\"image\":{}},\"padding\":\"";
    let mut bytes = format!("{prefix}{}\"}}", "x".repeat(1048576 - prefix.len() - 2)).into_bytes();
    assert_eq!(declaration.project(&bytes).unwrap().len(), 1);
    bytes.push(b' ');
    assert!(declaration.project(&bytes).is_err());
    let mut other = fixture("/other", "/entries", "render");
    other["response"]["max_bytes"] = json!(100);
    other["response"]["max_entries_before_filter"] = json!(1);
    other["response"]["max_id_utf8_bytes"] = json!(10);
    other["response"]["protocol"] = json!("responses");
    let other = load(&other).unwrap();
    assert_eq!(
        other.project(br#"{"entries":{"render":{}}}"#).unwrap(),
        vec![json!({"id":"render","protocol":"responses"})]
    );
    assert!(
        other
            .project(br#"{"entries":{"render":{},"text":{}}}"#)
            .is_err()
    );
    assert!(other.project(&vec![b' '; 101]).is_err());
}
