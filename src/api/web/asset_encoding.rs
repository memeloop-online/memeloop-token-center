//! Negotiation for complete, already selected static representations only.
//! Range keeps the existing handler behavior: complete identity 200, no new
//! partial-content implementation and no gzip for any Range request.
use http::{HeaderMap, header};

#[derive(Debug, PartialEq)]
pub(super) enum Encoding {
    Identity,
    Gzip,
    NotAcceptable,
}

fn quality(value: &str) -> Option<u16> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match whole {
        "0" => Some(if fraction.is_empty() {
            0
        } else {
            fraction.parse::<u16>().ok()? * 10u16.pow(3 - fraction.len() as u32)
        }),
        "1" if fraction.bytes().all(|b| b == b'0') => Some(1000),
        _ => None,
    }
}

pub(super) fn negotiate(headers: &HeaderMap, gzip_available: bool) -> Encoding {
    let mut gzip = None;
    let mut identity = None;
    let mut wildcard = None;
    for value in headers.get_all(header::ACCEPT_ENCODING) {
        let Ok(value) = value.to_str() else { continue };
        for token in value.split(',') {
            let mut parts = token.trim().split(';');
            let name = parts.next().unwrap_or("").trim();
            let mut q = 1000;
            for parameter in parts {
                q = q.min(
                    parameter
                        .trim()
                        .split_once('=')
                        .filter(|(name, _)| name.trim().eq_ignore_ascii_case("q"))
                        .and_then(|(_, value)| quality(value.trim()))
                        .unwrap_or(0),
                );
            }
            let slot = if name.eq_ignore_ascii_case("gzip") {
                &mut gzip
            } else if name.eq_ignore_ascii_case("identity") {
                &mut identity
            } else if name == "*" {
                &mut wildcard
            } else {
                continue;
            };
            *slot = Some(slot.unwrap_or(1000).min(q));
        }
    }
    let identity = identity.unwrap_or(if wildcard == Some(0) { 0 } else { 1000 });
    let gzip = if gzip_available && !headers.contains_key(header::RANGE) {
        gzip.or(wildcard).unwrap_or(0)
    } else {
        0
    };
    if gzip > 0 && gzip >= identity {
        Encoding::Gzip
    } else if identity > 0 {
        Encoding::Identity
    } else {
        Encoding::NotAcceptable
    }
}

pub(super) async fn disk_gzip(
    root: &std::path::Path,
    path: &str,
) -> Result<Option<std::sync::Arc<super::disk_encoding_cache::Verified>>, ()> {
    super::disk_encoding_cache::get(root, path).await
}

pub(super) fn merge_vary(headers: &mut HeaderMap) {
    for dimension in ["Accept-Encoding", "Range"] {
        let present = headers
            .get_all(header::VARY)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .any(|value| {
                value
                    .split(',')
                    .any(|part| part.trim() == "*" || part.trim().eq_ignore_ascii_case(dimension))
            });
        if !present {
            headers.append(header::VARY, http::HeaderValue::from_static(dimension));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn old_assets_fall_back_and_internal_sidecars_are_not_addressable() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("app.js"), b"export const old = true;").unwrap();
        std::fs::create_dir(root.path().join("mtc-internal-encodings")).unwrap();
        std::fs::write(
            root.path().join("mtc-internal-encodings/secret.js"),
            b"private representation",
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
        let response = super::super::disk_asset_at_encoded(
            root.path().to_owned(),
            "app.js".into(),
            headers.clone(),
        )
        .await;
        assert_eq!(response.status(), http::StatusCode::OK);
        assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(
            response
                .headers()
                .get_all(header::VARY)
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["Accept-Encoding", "Range"]
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-cache");
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "export const old = true;"
        );
        let response = super::super::disk_asset_at_encoded(
            root.path().to_owned(),
            "mtc-internal-encodings/secret.js".into(),
            headers,
        )
        .await;
        assert_eq!(response.status(), http::StatusCode::NOT_FOUND);

        // Both representations belong to the same URL; Range is a cache dimension.
        use sha2::{Digest, Sha256};
        use std::io::Write;
        let source = b"export const encoded = true;".repeat(1000);
        let digest = format!("{:x}", Sha256::digest(&source));
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
        encoder.write_all(&source).unwrap();
        let gzip = encoder.finish().unwrap();
        std::fs::create_dir(root.path().join("assets")).unwrap();
        std::fs::write(root.path().join("assets/app-1234abcd.js"), &source).unwrap();
        std::fs::write(
            root.path()
                .join(format!("mtc-internal-encodings/{digest}.gz")),
            &gzip,
        )
        .unwrap();
        let manifest = serde_json::json!({"version":1,"entries":{"assets/app-1234abcd.js":{
            "source_sha256":digest,"source_length":source.len(),
            "gzip_sha256":format!("{:x}",Sha256::digest(&gzip)),"gzip_length":gzip.len(),
            "representation":format!("{digest}.gz")}}});
        std::fs::write(
            root.path().join("mtc-internal-encodings/manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        for range in [false, true] {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
            if range {
                headers.insert(header::RANGE, "bytes=0-9".parse().unwrap());
            }
            let response = super::super::disk_asset_at_encoded(
                root.path().to_owned(),
                "assets/app-1234abcd.js".into(),
                headers,
            )
            .await;
            assert_eq!(response.status(), http::StatusCode::OK);
            assert_eq!(
                response
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .map(|value| value.to_str().unwrap()),
                if range { None } else { Some("gzip") }
            );
            let vary = response
                .headers()
                .get_all(header::VARY)
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(vary, ["Accept-Encoding", "Range"]);
            let body = axum::body::to_bytes(response.into_body(), source.len())
                .await
                .unwrap();
            assert_eq!(
                body.as_ref(),
                if range {
                    source.as_slice()
                } else {
                    gzip.as_slice()
                }
            );
        }
    }

    #[test]
    fn vary_preserves_other_negotiated_dimensions() {
        for original in [
            vec!["Origin"],
            vec!["origin, accept-encoding", "rAnGe"],
            vec!["*"],
            vec!["Origin", "*"],
            vec!["Range"],
        ] {
            let mut headers = HeaderMap::new();
            for value in &original {
                headers.append(header::VARY, value.parse().unwrap());
            }
            merge_vary(&mut headers);
            let first = headers.clone();
            merge_vary(&mut headers);
            assert_eq!(headers, first, "merging must be idempotent");
            let values = headers
                .get_all(header::VARY)
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                &values[..original.len()],
                original.as_slice(),
                "existing values must remain unchanged"
            );
            for dimension in ["Accept-Encoding", "Range"] {
                assert!(values.iter().any(|value| {
                    value.split(',').any(|part| {
                        part.trim() == "*" || part.trim().eq_ignore_ascii_case(dimension)
                    })
                }));
            }
        }
    }

    #[test]
    fn accepts_q_wildcards_identity_and_full_responses_only() {
        for (value, expected) in [
            ("gzip", Encoding::Gzip),
            ("GZIP;Q=1", Encoding::Gzip),
            ("gzip;Q=0", Encoding::Identity),
            ("gzip;q=0", Encoding::Identity),
            ("gzip;q=0.5", Encoding::Identity),
            ("*", Encoding::Gzip),
            ("*;q=0", Encoding::NotAcceptable),
            ("gzip, identity;q=0", Encoding::Gzip),
            ("gzip;q=0, *;q=1", Encoding::Identity),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT_ENCODING, value.parse().unwrap());
            assert_eq!(negotiate(&headers, true), expected, "{value}");
        }
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
        headers.insert(header::RANGE, "bytes=0-9".parse().unwrap());
        assert_eq!(negotiate(&headers, true), Encoding::Identity);
        assert_eq!(negotiate(&HeaderMap::new(), true), Encoding::Identity);
    }
}
