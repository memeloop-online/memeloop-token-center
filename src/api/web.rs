use super::*;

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
        Ok(body) => ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], body).into_response(),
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
            "default-src 'none'; script-src 'self' 'sha256-XON9Vo1xKu4g0Ro9kQujwC0clU/XLRu/4dTJ6h2ZH0c='; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; font-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'",
        ),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub(super) async fn web_asset(State(state): State<AppState>, Path(path): Path<String>) -> Response {
    if let Some((plugin_id, version, sha256, entry)) = plugin_ui_asset_path(&path) {
        let state = match state.pin_application_plugins().await {
            Ok(state) => state,
            Err(error) => return error.into_response(),
        };
        return match state
            .plugins
            .operator_ui_module(plugin_id, version, sha256, entry)
        {
            Some(body) => (
                [
                    (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                    (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
                ],
                Bytes::from_owner(body),
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    disk_asset(path).await
}

pub(super) async fn disk_asset(path: String) -> Response {
    disk_asset_at(web_root(), path).await
}

pub(super) async fn disk_asset_at(root: PathBuf, path: String) -> Response {
    let relative = std::path::Path::new(&path);
    if relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let content_type = mime_guess::from_path(&path).first_or_octet_stream();
    match tokio::fs::read(root.join(&path)).await {
        Ok(body) => {
            let mut response = (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_str(content_type.as_ref())
                        .unwrap_or(HeaderValue::from_static("application/octet-stream")),
                )],
                body,
            )
                .into_response();
            if is_fingerprinted_vite_asset(&path) {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=31536000, immutable"),
                );
            }
            response
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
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
            let response = disk_asset_at(root.path().into(), path.into()).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(
                response.headers().get(header::CACHE_CONTROL),
                immutable.then_some(&HeaderValue::from_static(
                    "public, max-age=31536000, immutable"
                )),
                "{path}"
            );
        }
        let missing = disk_asset_at(root.path().into(), "assets/missing-Ab_0-cDE.js".into()).await;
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
