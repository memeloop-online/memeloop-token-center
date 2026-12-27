use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use super::super::*;
use super::native_oauth_import::{canonical_json, valid_relative_path, validate_lower_hex_digest};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PollingSourceRequest {
    provider_driver: String,
    contract: String,
    tenant_external_id: String,
    account_name: String,
    source_identity_hash: String,
    source_document_sha256: String,
    source_layout: String,
    source_relative_path: String,
    expected_current_account_id: Option<Uuid>,
    expected_current_document_sha256: Option<String>,
    expected_current_credential_generation: Option<i64>,
    proxy_url: Option<String>,
    document: Value,
}

pub(in crate::api) async fn import_polling_oauth(
    State(state): State<AppState>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let service = require_service(&headers, &state, "upstreams:import:write").await?;
    require_global_service(&service)?;
    let body: PollingSourceRequest = serde_json::from_slice(&bytes)
        .map_err(|_| AppError::BadRequest("polling OAuth source request is invalid".into()))?;
    let state = state.pin_application_plugins().await?;
    let source = crate::oauth::PollingSource::resolve(&state.providers, &body.provider_driver)?;
    if body.contract != source.mapping.contract
        || body.tenant_external_id.trim().is_empty()
        || body.tenant_external_id.trim() != body.tenant_external_id
        || body.tenant_external_id.len() > 200
        || body.tenant_external_id.chars().any(char::is_control)
        || !valid_relative_path(&body.source_relative_path)
        || body.source_layout.is_empty()
        || body.source_layout.len() > 200
        || body.source_layout.chars().any(char::is_control)
    {
        return Err(AppError::BadRequest(
            "polling OAuth source contract is invalid".into(),
        ));
    }
    validate_lower_hex_digest(&body.source_identity_hash, "source identity")?;
    validate_lower_hex_digest(&body.source_document_sha256, "source document")?;
    match (
        body.expected_current_account_id,
        &body.expected_current_document_sha256,
        body.expected_current_credential_generation,
    ) {
        (None, None, None) => {}
        (Some(_), Some(digest), Some(generation)) if generation > 0 => {
            validate_lower_hex_digest(digest, "expected source document")?
        }
        _ => {
            return Err(AppError::BadRequest(
                "polling OAuth current-state CAS is incomplete".into(),
            ));
        }
    }
    let document = serde_json::to_vec(&canonical_json(&body.document))
        .map_err(|_| AppError::internal("polling_import_import_polling_oauth_1"))?;
    if document.len() > 1024 * 1024
        || format!("{:x}", Sha256::digest(&document)) != body.source_document_sha256
    {
        return Err(AppError::BadRequest(
            "polling OAuth source document digest does not match".into(),
        ));
    }
    // Reuse credential validation and the same proxy policy as polling OAuth
    // login. The source's bridge service URL is never used as a network proxy.
    let credential =
        crate::oauth::credential_from_auth_store(&source.mapping, &body.document, body.proxy_url)?;
    if let Some((proxy, _)) = credential.proxy() {
        crate::provider::validate_oauth_remote_dns_proxy_url(proxy, false)?;
    }
    let subject = crate::oauth::polling_account_id(&credential)?;
    let pepper = state.config.key_pepper.as_bytes();
    let provider_subject_hash = keyed_digest(
        pepper,
        format!("memeloop:native-{}-subject:v1\0", source.driver).as_bytes(),
        &json!({"tenant": body.tenant_external_id, "subject": subject}),
    )?;
    let payload_digest = keyed_digest(
        pepper,
        format!("memeloop:native-{}-source:v1\0", source.driver).as_bytes(),
        &json!({
            "tenant": body.tenant_external_id,
            "source_identity": body.source_identity_hash,
            "source_document": body.source_document_sha256,
            "source_layout": body.source_layout,
            "source_relative_path": body.source_relative_path,
            "credential": credential,
        }),
    )?;
    let result = state
        .db
        .import_polling_source(
            crate::db::PollingImportInput {
                tenant_external_id: body.tenant_external_id,
                source_identity_hash: body.source_identity_hash,
                provider_subject_hash,
                source_document_sha256: body.source_document_sha256,
                payload_digest,
                source_layout: body.source_layout,
                account_name: body.account_name,
                expected_account_id: body.expected_current_account_id,
                expected_document_sha256: body.expected_current_document_sha256,
                expected_credential_generation: body.expected_current_credential_generation,
                credential,
            },
            &source,
            pepper,
        )
        .await?;
    let status = if result.disposition == "created" {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(json!({
            "disposition": result.disposition,
            "account": super::config_secrets::public_account(&state, result.account)?,
        })),
    ))
}

fn keyed_digest(pepper: &[u8], domain: &[u8], value: &Value) -> Result<String, AppError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(pepper)
        .map_err(|_| AppError::internal("polling_import_keyed_digest_1"))?;
    mac.update(domain);
    mac.update(
        &serde_json::to_vec(&canonical_json(value))
            .map_err(|_| AppError::internal("polling_import_keyed_digest_2"))?,
    );
    Ok(format!("{:x}", mac.finalize().into_bytes()))
}

#[cfg(all(test, feature = "experimental-plugin-revisions"))]
pub(super) async fn verify_source_upgrade(uninstalled: &AppState, pinned: &AppState, store: Value) {
    use axum::{body::Body, http::Request};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use tower::ServiceExt;
    let tenant = "source-upgrade";
    pinned.db.create_tenant(tenant, None).await.unwrap();
    let token = pinned
        .db
        .create_service_token(
            crate::db::CreateServiceTokenInput {
                name: "source-upgrade".into(),
                scopes: vec!["upstreams:import:write".into()],
                tenant_external_id: None,
            },
            pinned.config.key_pepper.as_bytes(),
        )
        .await
        .unwrap()
        .token;
    let send = async |state: &AppState, body: &Value| {
        let response =
            crate::api::router_for_role(state.clone(), crate::config::RuntimeRole::Control)
                .oneshot(
                    Request::post("/internal/v1/native-oauth-imports/provider-adapter")
                        .header("authorization", format!("Bearer {token}"))
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(!text.contains("fixture-refresh-secret") && !text.contains(".fixture"));
        (status, serde_json::from_str::<Value>(&text).unwrap())
    };
    let digest = |value: &Value| {
        format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&canonical_json(value)).unwrap())
        )
    };
    let mut body = json!({
        "provider_driver":"cursor", "contract":"source-bound-native-cursor-v1",
        "tenant_external_id":tenant, "account_name":"Imported account",
        "source_identity_hash":"a".repeat(64), "source_document_sha256":"b".repeat(64),
        "source_layout":"legacy-auth-v1","source_relative_path":"account-home/legacy-auth.json",
        "document":store
    });
    assert_eq!(send(pinned, &body).await.0, StatusCode::BAD_REQUEST);
    body["source_document_sha256"] = json!(digest(&store));
    let (status, created) = send(pinned, &body).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["account"]["credential_expires_at"], 42_000);
    assert_eq!(
        created["account"]["import_source_document_sha256"],
        body["source_document_sha256"]
    );
    assert_eq!(send(uninstalled, &body).await.0, StatusCode::CONFLICT);
    let rows = uninstalled.db.list_upstream_accounts(tenant).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].credential_generation, 1);
    assert_eq!(json!(rows[0].id), created["account"]["id"]);
    let (status, replay) = send(pinned, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["disposition"], "replayed");
    assert_eq!(replay["account"]["id"], created["account"]["id"]);
    assert_eq!(replay["account"]["credential_generation"], 1);
    body["expected_current_account_id"] = created["account"]["id"].clone();
    body["expected_current_document_sha256"] = body["source_document_sha256"].clone();
    body["expected_current_credential_generation"] = json!(1);
    body["document"]["refreshToken"] = json!("fixture-refresh-secret-next");
    body["source_document_sha256"] = json!(digest(&body["document"]));
    let (status, rotated) = send(pinned, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rotated["disposition"], "rotated");
    assert_eq!(rotated["account"]["id"], created["account"]["id"]);
    assert_eq!(rotated["account"]["credential_generation"], 2);
    // A retry of the old CAS after rotation returns the current generation.
    let (status, retry) = send(pinned, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(retry["disposition"], "replayed");
    assert_eq!(retry["account"]["credential_generation"], 2);
    body["expected_current_document_sha256"] = body["source_document_sha256"].clone();
    body["expected_current_credential_generation"] = json!(2);
    body["document"]["accessToken"] = json!(format!(
        "{}.{}.fixture",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256"}"#),
        URL_SAFE_NO_PAD.encode(br#"{"sub":"changed","exp":123}"#)
    ));
    body["source_document_sha256"] = json!(digest(&body["document"]));
    assert_eq!(send(pinned, &body).await.0, StatusCode::CONFLICT);
    let rows = uninstalled.db.list_upstream_accounts(tenant).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(json!(rows[0].id), created["account"]["id"]);
    assert_eq!(rows[0].credential_generation, 2);
}
