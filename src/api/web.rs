use super::*;

const OPERATOR_ROUTE_MANIFEST: &str = include_str!("../../web/src/app/operatorRouteKeys.ts");

fn builtin_operator_slug(slug: &str) -> bool {
    OPERATOR_ROUTE_MANIFEST
        .lines()
        .filter_map(|line| line.trim().strip_prefix('\'')?.strip_suffix("',"))
        .any(|known| slug == known)
}

pub(super) fn known_operator_slug(slug: &str) -> bool {
    if builtin_operator_slug(slug) {
        return true;
    }
    fn plugin_component(value: &str) -> bool {
        (1..=64).contains(&value.len())
            && value
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    }
    slug.strip_prefix("plugin--").is_some_and(|tail| {
        tail.match_indices("--")
            .any(|(at, _)| plugin_component(&tail[..at]) && plugin_component(&tail[at + 2..]))
    })
}

pub(super) async fn operator_page(headers: HeaderMap, uri: axum::http::Uri) -> Response {
    let slug = uri.path().trim_start_matches('/');
    if !operator_host(&headers) || !known_operator_slug(slug) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if slug == "overview" {
        return axum::response::Redirect::permanent("/").into_response();
    }
    operator_index().await
}

pub(super) async fn control_index(headers: HeaderMap) -> Response {
    if operator_host(&headers) {
        operator_index().await
    } else {
        portal_index().await
    }
}

pub(super) fn operator_host(headers: &HeaderMap) -> bool {
    let Some(origin) = super::operator_identity::operator_origin() else {
        return false;
    };
    let mut hosts = headers.get_all(header::HOST).iter();
    let Some(host) = hosts.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    hosts.next().is_none()
        && origin.scheme() == "https"
        && origin.path() == "/"
        && origin.username().is_empty()
        && origin.password().is_none()
        && origin.query().is_none()
        && origin.fragment().is_none()
        && url::Url::parse(&format!("https://{host}/"))
            .ok()
            .is_some_and(|request| {
                request.origin() == origin.origin()
                    && request.path() == "/"
                    && request.username().is_empty()
                    && request.password().is_none()
                    && request.query().is_none()
                    && request.fragment().is_none()
            })
}

mod asset_encoding;
mod branding;
mod disk_encoding_cache;
mod plugin_encoding_cache;

struct SharedEncoding<T>(std::sync::Arc<T>);
impl<T: AsRef<[u8]>> AsRef<[u8]> for SharedEncoding<T> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref().as_ref()
    }
}

fn representation_cache_control(headers: &HeaderMap, stable: bool) -> &'static str {
    if !stable && asset_encoding::negotiate(headers, true) == asset_encoding::Encoding::Gzip {
        "no-cache"
    } else {
        "public, max-age=31536000, immutable"
    }
}

pub(super) async fn operator_index() -> Response {
    operator_index_at(web_root()).await
}

pub(super) async fn portal_index() -> Response {
    web_index().await
}

pub(super) fn web_root() -> PathBuf {
    std::env::var_os("MTC_WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/usr/share/memeloop-token-center/web"))
}

async fn web_index() -> Response {
    index_at(web_root()).await
}

pub(super) async fn index_at(root: PathBuf) -> Response {
    document_response(tokio::fs::read(root.join("index.html")).await)
}

pub(super) async fn operator_index_at(root: PathBuf) -> Response {
    let document = match tokio::fs::read(root.join("operator.html")).await {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::read(root.join("index.html")).await
        }
        result => result,
    };
    document_response(document)
}

fn document_response(document: std::io::Result<Vec<u8>>) -> Response {
    let mut response = match document {
        Ok(body) => (
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            branding::apply(body),
        )
            .into_response(),
        Err(error) => {
            tracing::error!(%error, "built web application is unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "web assets are not installed",
            )
                .into_response()
        }
    };
    response.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'self' 'sha256-XON9Vo1xKu4g0Ro9kQujwC0clU/XLRu/4dTJ6h2ZH0c='; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; font-src 'self'; form-action 'self'; frame-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'",
        ),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub(super) async fn web_asset(
    State(state): State<AppState>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Some((plugin_id, version, sha256, entry)) = plugin_ui_asset_path(&path) {
        let state = match state.pin_application_plugins().await {
            Ok(state) => state,
            Err(error) => return error.into_response(),
        };
        return match state
            .plugins
            .operator_ui_module(plugin_id, version, sha256, entry)
        {
            Some(body) => {
                let gzip = plugin_encoding_cache::lookup_or_schedule(sha256, body.clone());
                let stable =
                    gzip.is_some() || plugin_encoding_cache::stable_identity(sha256, body.len());
                let selected = asset_encoding::negotiate(&headers, gzip.is_some());
                let mut response = match selected {
                    asset_encoding::Encoding::NotAcceptable => {
                        StatusCode::NOT_ACCEPTABLE.into_response()
                    }
                    _ => {
                        let encoded = selected == asset_encoding::Encoding::Gzip;
                        let bytes = if encoded {
                            Bytes::from_owner(SharedEncoding(gzip.unwrap()))
                        } else {
                            Bytes::from_owner(body)
                        };
                        let length = bytes.len();
                        let mut response = (
                            [
                                (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                                (
                                    header::CACHE_CONTROL,
                                    representation_cache_control(&headers, stable),
                                ),
                            ],
                            bytes,
                        )
                            .into_response();
                        response.headers_mut().insert(
                            header::CONTENT_LENGTH,
                            HeaderValue::from_str(&length.to_string()).unwrap(),
                        );
                        if encoded {
                            response
                                .headers_mut()
                                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
                        }
                        response
                    }
                };
                asset_encoding::merge_vary(response.headers_mut());
                response
            }
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    disk_asset_at_encoded(web_root(), path, headers).await
}

pub(super) async fn disk_asset_at_encoded(
    root: PathBuf,
    path: String,
    headers: HeaderMap,
) -> Response {
    if path
        .split('/')
        .any(|part| matches!(part, ".mtc-encodings" | "mtc-internal-encodings"))
    {
        return StatusCode::NOT_FOUND.into_response();
    }

    let relative = std::path::Path::new(&path);
    if relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let content_type = mime_guess::from_path(&path).first_or_octet_stream();
    let representation = if is_fingerprinted_vite_asset(&path)
        && asset_encoding::negotiate(&headers, true) == asset_encoding::Encoding::Gzip
    {
        asset_encoding::disk_gzip(&root, &path).await
    } else {
        Err(())
    };
    let stable_identity = matches!(&representation, Ok(None));
    if let Ok(Some(gzip)) = representation {
        let bytes = Bytes::from_owner(SharedEncoding(gzip));
        let length = bytes.len();
        let mut response = (
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_str(content_type.as_ref()).unwrap(),
            )],
            bytes,
        )
            .into_response();
        response
            .headers_mut()
            .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        response.headers_mut().insert(
            header::CONTENT_LENGTH,
            HeaderValue::from_str(&length.to_string()).unwrap(),
        );
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(representation_cache_control(&headers, true)),
        );
        asset_encoding::merge_vary(response.headers_mut());
        return response;
    }
    match tokio::fs::read(root.join(&path)).await {
        Ok(body) => {
            let body = Bytes::from(body);
            let mut response = (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_str(content_type.as_ref())
                        .unwrap_or(HeaderValue::from_static("application/octet-stream")),
                )],
                body.clone(),
            )
                .into_response();
            if path.ends_with(".js") || path.ends_with(".css") {
                if asset_encoding::negotiate(&headers, false)
                    == asset_encoding::Encoding::NotAcceptable
                {
                    response = StatusCode::NOT_ACCEPTABLE.into_response();
                }
                if response.status() == StatusCode::OK
                    && asset_encoding::negotiate(&headers, true) == asset_encoding::Encoding::Gzip
                {
                    response
                        .headers_mut()
                        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
                }
                asset_encoding::merge_vary(response.headers_mut());
            }
            if response.status() == StatusCode::OK && is_fingerprinted_vite_asset(&path) {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static(representation_cache_control(
                        &headers,
                        stable_identity,
                    )),
                );
            }
            response
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

pub(super) fn prewarm_plugin_encodings(
    runtime: &crate::plugin::PluginRuntime,
    manifests: &[crate::plugin::PluginManifest],
) {
    for manifest in manifests {
        for contribution in &manifest.contributions.operator_ui {
            let (Some(entry), Some(digest)) =
                (&contribution.module_entry, &contribution.module_sha256)
            else {
                continue;
            };
            if let Some(bytes) =
                runtime.operator_ui_module(&manifest.id, &manifest.version, digest, entry)
            {
                plugin_encoding_cache::lookup_or_schedule(digest, bytes);
            }
        }
    }
}

fn is_fingerprinted_vite_asset(path: &str) -> bool {
    let Some(file) = path.strip_prefix("assets/") else {
        return false;
    };
    if file.contains(['/', '\\']) {
        return false;
    }
    let Some(stem) = file
        .strip_suffix(".js")
        .or_else(|| file.strip_suffix(".css"))
    else {
        return false;
    };
    let bytes = stem.as_bytes();
    let Some((name_and_separator, hash)) = bytes.split_at_checked(bytes.len().saturating_sub(8))
    else {
        return false;
    };
    name_and_separator.len() > 1
        && name_and_separator.ends_with(b"-")
        && hash
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn plugin_ui_asset_path(path: &str) -> Option<(&str, &str, &str, &str)> {
    let mut parts = path.splitn(5, '/');
    if parts.next()? != "plugins" {
        return None;
    }
    let plugin_id = parts.next()?;
    let version = parts.next()?;
    let sha256 = parts.next()?;
    let entry = parts.next()?;
    if !crate::plugin::safe_plugin_token(plugin_id, 64)
        || version.is_empty()
        || version.len() > 128
        || semver::Version::parse(version).is_err()
        || !sha256.strip_prefix("sha256:").is_some_and(|value| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
        || !crate::plugin::safe_operator_ui_module_entry(entry)
    {
        return None;
    }
    Some((plugin_id, version, sha256, entry))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_successful_fingerprinted_vite_assets_get_immutable_cache() {
        let root = tempfile::tempdir().unwrap();
        for file in [
            "assets/chunk-Ab_0-cDE.js",
            "assets/site-1ab-C_d9.css",
            "assets/nested/chunk-Ab_0-cDE.js",
            "assets/-Ab_0-cDE.js",
            "assets/chunk-abcdefg.js",
            "assets/chunk-abcdefgh9.js",
            "assets/chunk-a!cdefgh.js",
            "assets/chunk-Ab_0-cDE.js.map",
            "assets/plain.js",
            "assets/chunk-Ab_0-cDE.svg",
            "index.html",
            "icon.png",
        ] {
            let file = root.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, b"fixture").unwrap();
        }
        for (path, immutable) in [
            ("assets/chunk-Ab_0-cDE.js", true),
            ("assets/site-1ab-C_d9.css", true),
            ("assets//chunk-Ab_0-cDE.js", false),
            ("assets/./chunk-Ab_0-cDE.js", false),
            ("assets/nested/chunk-Ab_0-cDE.js", false),
            ("assets/-Ab_0-cDE.js", false),
            ("assets/chunk-abcdefg.js", false),
            ("assets/chunk-abcdefgh9.js", false),
            ("assets/chunk-a!cdefgh.js", false),
            ("assets/chunk-Ab_0-cDE.js.map", false),
            ("assets/plain.js", false),
            ("assets/chunk-Ab_0-cDE.svg", false),
            ("index.html", false),
            ("icon.png", false),
        ] {
            let response =
                disk_asset_at_encoded(root.path().into(), path.into(), HeaderMap::new()).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(
                response.headers().get(header::CACHE_CONTROL),
                immutable.then_some(&HeaderValue::from_static(
                    "public, max-age=31536000, immutable"
                )),
                "{path}"
            );
        }
        let missing = disk_asset_at_encoded(
            root.path().into(),
            "assets/missing-Ab_0-cDE.js".into(),
            HeaderMap::new(),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(!missing.headers().contains_key(header::CACHE_CONTROL));
    }

    #[tokio::test]
    async fn valid_manifest_without_variant_is_stable_identity_for_gzip_clients() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("assets")).unwrap();
        std::fs::create_dir_all(root.path().join("mtc-internal-encodings")).unwrap();
        std::fs::write(root.path().join("assets/tiny-1234abcd.js"), b"export{};").unwrap();
        std::fs::write(
            root.path().join("mtc-internal-encodings/manifest.json"),
            br#"{"version":1,"entries":{}}"#,
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        let response = disk_asset_at_encoded(
            root.path().into(),
            "assets/tiny-1234abcd.js".into(),
            headers.clone(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert_eq!(response.headers()[header::VARY], "Accept-Encoding");
        assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "export{};"
        );
        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("gzip, identity;q=0"),
        );
        let rejected = disk_asset_at_encoded(
            root.path().into(),
            "assets/tiny-1234abcd.js".into(),
            headers,
        )
        .await;
        assert_eq!(rejected.status(), StatusCode::NOT_ACCEPTABLE);
        assert!(!rejected.headers().contains_key(header::CACHE_CONTROL));
    }

    #[tokio::test]
    async fn temporary_encoding_fallback_revalidates_and_failures_are_not_immutable() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("assets")).unwrap();
        let path = "assets/chunk-Ab_0-cDE.js";
        std::fs::write(root.path().join(path), b"export const fixture = true;").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        let fallback =
            disk_asset_at_encoded(root.path().into(), path.into(), headers.clone()).await;
        assert_eq!(fallback.status(), StatusCode::OK);
        assert_eq!(fallback.headers()[header::CACHE_CONTROL], "no-cache");
        assert_eq!(fallback.headers()[header::VARY], "Accept-Encoding");
        assert!(!fallback.headers().contains_key(header::CONTENT_ENCODING));

        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        let identity =
            disk_asset_at_encoded(root.path().into(), path.into(), headers.clone()).await;
        assert_eq!(identity.status(), StatusCode::OK);
        assert_eq!(
            identity.headers()[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert_eq!(identity.headers()[header::VARY], "Accept-Encoding");

        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("gzip;q=0, identity;q=0"),
        );
        let rejected =
            disk_asset_at_encoded(root.path().into(), path.into(), headers.clone()).await;
        assert_eq!(rejected.status(), StatusCode::NOT_ACCEPTABLE);
        assert!(!rejected.headers().contains_key(header::CACHE_CONTROL));
        let missing = disk_asset_at_encoded(
            root.path().into(),
            "assets/missing-Ab_0-cDE.js".into(),
            headers,
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(!missing.headers().contains_key(header::CACHE_CONTROL));
    }

    #[test]
    fn plugin_ui_asset_path_rejects_unbounded_or_normalized_identifiers() {
        let digest = "a".repeat(64);
        let valid = format!("plugins/health/1.2.3/sha256:{digest}/assets/operator-ui.mjs");
        assert_eq!(
            plugin_ui_asset_path(&valid),
            Some((
                "health",
                "1.2.3",
                valid.split('/').nth(3).unwrap(),
                "assets/operator-ui.mjs"
            ))
        );
        for path in [
            format!("plugins/INVALID/1.2.3/sha256:{digest}/assets/operator-ui.mjs"),
            format!("plugins/health/latest/sha256:{digest}/assets/operator-ui.mjs"),
            format!("plugins/health/1.2.3/sha256:{digest}/assets//operator-ui.mjs"),
            format!("plugins/health/1.2.3/sha256:{digest}/assets/../operator-ui.mjs"),
        ] {
            assert!(plugin_ui_asset_path(&path).is_none(), "accepted {path}");
        }
    }
}

#[cfg(test)]
mod operator_document_tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn operator_document_falls_back_for_legacy_assets_and_preserves_missing_asset_headers() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("index.html"), "legacy shell").unwrap();
        let response = operator_index_at(root.path().to_owned()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            response
                .headers()
                .contains_key(header::CONTENT_SECURITY_POLICY)
        );
        assert_eq!(
            to_bytes(response.into_body(), 4096).await.unwrap(),
            "legacy shell"
        );
        std::fs::remove_file(root.path().join("index.html")).unwrap();
        let response = operator_index_at(root.path().to_owned()).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            response
                .headers()
                .contains_key(header::CONTENT_SECURITY_POLICY)
        );
    }
}
