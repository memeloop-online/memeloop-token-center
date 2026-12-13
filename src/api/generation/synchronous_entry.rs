use super::super::*;
use super::synchronous_image::{
    ImageResponseFormat, SyncImageRequest, SynchronousImageUpstreamRequest,
    execute_synchronous_image_request, fail_image_request, image_idempotency_replay_response,
    responses_tool_image_request, scoped_upstream_image_idempotency,
};

#[cfg(test)]
#[path = "synchronous_routing_tests.rs"]
mod routing_tests;

#[derive(Debug, Deserialize)]
pub(in crate::api) struct CreateGenerationRequest {
    pub(in crate::api) model: String,
    pub(in crate::api) input: Value,
}

pub(in crate::api) async fn create_image_generation(
    State(state): State<AppState>,
    axum::extract::Extension(resources): axum::extract::Extension<
        super::super::auth::ImageRequestResources,
    >,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    let context = super::super::proxy_diagnostics::Context::current();
    let operation = async move {
        let _resource_owners = (&resources.lifecycle, &resources.memory);
        let result = async move {
            let value: Value = serde_json::from_slice(&body)
                .map_err(|_| AppError::BadRequest("request body must be valid JSON".into()))?;
            drop(body);
            if value.get("input").is_some() {
                let request = serde_json::from_value(value).map_err(|_| {
                    AppError::BadRequest("model and generation input are required".into())
                })?;
                super::super::early_request::mark_admitted();
                return super::jobs::create_generation_for_modality(
                    state,
                    headers,
                    request,
                    Some("image"),
                )
                .await;
            }
            proxy_openai_image_generation(state, headers, value).await
        }
        .await;
        result.map(|response| super::super::auth::hold_response_body_permit(response, resources))
    };
    let operation = super::super::early_request::preserve_observation(operation);
    #[cfg(test)]
    let operation = crate::api::proxy::codex_transport::inherit_test_endpoint(operation);
    tokio::spawn(super::super::proxy_diagnostics::CONTEXT.scope(context, operation))
        .await
        .map_err(|_| AppError::internal("synchronous_image_owner_failed"))?
}

async fn proxy_openai_image_generation(
    state: AppState,
    headers: HeaderMap,
    request_json: Value,
) -> Result<Response, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    let mut state = state.pin_application_plugins().await?;
    let downstream_idempotency_key = image_idempotency_key(&headers)?;
    let existing_idempotency = match downstream_idempotency_key.as_deref() {
        Some(idempotency_key) => {
            state
                .db
                .has_synchronous_image_idempotency(key.key_id, idempotency_key)
                .await?
        }
        None => false,
    };
    let mut applied = if existing_idempotency {
        apply_traffic_plugin_for_existing_idempotency(&state, &key, "openai-image", request_json)
            .await?
    } else {
        apply_openai_image_traffic_policy(&state, &key, request_json).await?
    };
    let image_count = normalize_openai_image_request(&mut applied.request_json)?;
    let image_idempotency = downstream_idempotency_key.map(|key| GenerationJobIdempotency {
        key,
        request_hash: crate::generation::generation_request_hash(
            &applied.model,
            &applied.request_json,
        ),
    });
    if existing_idempotency {
        match state
            .db
            .lookup_synchronous_image_idempotency(
                key.key_id,
                image_idempotency.as_ref().ok_or(AppError::internal(
                    "synchronous_entry_proxy_openai_image_generation_1",
                ))?,
            )
            .await?
        {
            Some(SynchronousImageIdempotencyClaim::Claimed) | None => {
                // An expired owner needs takeover, or the row disappeared
                // between the two read-only probes. Both paths must regain
                // normal requested/effective route authorization before any
                // claim can be created or mutated.
                authorize_applied_traffic_policy(&state, &key, "generation", &applied).await?;
            }
            Some(replay) => {
                super::super::early_request::mark_admitted();
                return image_idempotency_replay_response(&state, replay).await;
            }
        }
    }
    let AppliedTraffic {
        request_json,
        model,
        upstream_account_hint,
        ..
    } = applied;
    let request_id = super::super::proxy_diagnostics::Context::current().request_id;
    if let Some(idempotency) = image_idempotency.as_ref() {
        match state
            .db
            .claim_synchronous_image_idempotency(key.key_id, idempotency, request_id)
            .await?
        {
            SynchronousImageIdempotencyClaim::Claimed => {}
            replay => {
                super::super::early_request::mark_admitted();
                return image_idempotency_replay_response(&state, replay).await;
            }
        }
    }
    let preparation = async {
        let route = crate::generation::group_routing::prepare_route(
            &mut state,
            &key,
            &model,
            upstream_account_hint,
            request_id,
            request_id,
        )
        .await?;
        let signed_wire = state.plugins.image_wire(&route.driver);
        let image_wire = signed_wire.or_else(|| state.plugins.legacy_image_wire(&route.driver));
        let legacy_config = (signed_wire.is_none() && image_wire.is_some())
            .then(|| crate::provider::antigravity::Config::from_account(&route.config))
            .transpose()?;
        let native_codex = route.driver == crate::api::proxy::codex_transport::DRIVER;
        if image_wire.is_none()
            && !native_codex
            && !crate::provider::is_openai_compatible_http_driver(&route.driver)
        {
            return Err(AppError::upstream(
                "generation_driver_does_not_implement_the_openai_images_api",
            ));
        }
        let price = state.db.generation_price(&model, &key.currency).await?;
        if !matches!(price.billing_unit.as_str(), "image" | "job") {
            return Err(AppError::BadRequest(
                "OpenAI image generation must be billed per image or job".into(),
            ));
        }
        let billed_units = if price.billing_unit == "job" {
            1
        } else {
            image_count
        };
        let responses_tool_mode = native_codex
            || route
                .config
                .get("image_api_mode")
                .and_then(Value::as_str)
                .is_some_and(|value| value == "responses-tool");
        if responses_tool_mode && image_count != 1 {
            return Err(AppError::BadRequest(
                "this image route generates one image per request".into(),
            ));
        }
        let response_format = if let Some(wire) = image_wire {
            ImageResponseFormat::Projected(wire.response.clone())
        } else if responses_tool_mode {
            ImageResponseFormat::ResponsesTool
        } else {
            ImageResponseFormat::OpenAi
        };
        let (upstream_path, forwarded) = if let Some(wire) = image_wire {
            (
                wire.path.as_str(),
                wire.prepare(&route.upstream_model, &route.config, &request_json)?,
            )
        } else if responses_tool_mode {
            (
                "/v1/responses",
                responses_tool_image_request(&route.config, &route.upstream_model, &request_json)?,
            )
        } else {
            let mut forwarded = request_json;
            forwarded["model"] = Value::String(route.upstream_model.clone());
            ("/v1/images/generations", forwarded)
        };
        let reservation_price = price
            .reservation_price()
            .ok_or_else(|| AppError::BadRequest("generation price is too large".into()))?;
        let request = if native_codex {
            SynchronousImageUpstreamRequest::Codex(
                crate::api::proxy::codex_transport::prepare_image_request(
                    &state, &route, &forwarded, request_id,
                )
                .await?,
            )
        } else {
            let upstream_idempotency = image_idempotency.as_ref().map(|idempotency| {
                scoped_upstream_image_idempotency(
                    state.config.key_pepper.as_bytes(),
                    key.tenant_id,
                    key.key_id,
                    route.route_id,
                    upstream_path,
                    &idempotency.key,
                )
            });
            let outbound_http = network::client_for_config_url_no_retry(
                &state.http,
                &route.base_url,
                &route.config,
                route.credential.proxy(),
                state.config.allow_oauth_loopback,
            )
            .await?;
            let target_url = if signed_wire.is_some() {
                format!("{}{upstream_path}", route.base_url.trim_end_matches('/'))
            } else {
                network::upstream_api_url(&route.base_url, upstream_path)
            };
            let mut request = outbound_http.post(target_url).json(&forwarded);
            if let Some(upstream_idempotency) = upstream_idempotency.as_deref() {
                request = request.header("idempotency-key", upstream_idempotency);
            }
            request = if let Some(config) = legacy_config {
                config.authorize_request(&route.credential, request)?
            } else {
                let request = route.credential.apply(request, unix_millis())?;
                if signed_wire.is_some() {
                    request.headers(crate::provider::configured_request_headers(&route.config)?)
                } else {
                    request
                }
            };
            SynchronousImageUpstreamRequest::Reqwest(request)
        };
        Ok::<_, AppError>((
            route,
            billed_units,
            reservation_price,
            request,
            response_format,
        ))
    }
    .await;
    let (route, billed_units, reservation_price, request, response_format) = match preparation {
        Ok(prepared) => prepared,
        Err(error) => {
            if let Some(idempotency) = image_idempotency.as_ref() {
                state
                    .db
                    .release_synchronous_image_idempotency_claim(
                        key.key_id,
                        &idempotency.key,
                        request_id,
                    )
                    .await?;
            }
            return Err(error);
        }
    };
    // Media bodies are intentionally not retained. Keep only bounded audit
    // metadata while preserving the normalized request hash for idempotency.
    let staged_request_object = super::synchronous_image::image_metadata_locator(json!({
        "kind": "synchronous_image",
        "media_archived": false,
        "model": &model,
        "expected_image_count": image_count
    }))?;
    let routing_snapshot = crate::generation::group_routing::snapshot(&state)?;
    let started = state
        .db
        .start_synchronous_image_request(StartSynchronousImageRequest {
            request_id,
            key: &key,
            price: &reservation_price,
            input_token_ceiling: 0,
            output_token_ceiling: billed_units,
            idempotency: image_idempotency.as_ref(),
            protocol: "openai-image",
            model: &model,
            request_object: &staged_request_object,
            upstream_account_id: Some(route.account_id),
            model_route_id: Some(route.route_id),
            routing_snapshot: routing_snapshot.as_ref(),
        })
        .await;
    let reservation = match started {
        Ok(StartSynchronousImageResult::Started(reservation)) => {
            super::super::early_request::mark_admitted();
            reservation
        }
        Ok(StartSynchronousImageResult::Replay(replay)) => {
            super::super::early_request::mark_admitted();
            return image_idempotency_replay_response(&state, replay).await;
        }
        Err(error) => {
            if let Some(idempotency) = image_idempotency.as_ref() {
                state
                    .db
                    .release_synchronous_image_idempotency_claim(
                        key.key_id,
                        &idempotency.key,
                        request_id,
                    )
                    .await?;
            }
            return Err(error);
        }
    };
    let started = Instant::now();
    let context = SyncImageRequest {
        state: &state,
        reservation: &reservation,
        request_id,
        started,
        billed_units,
        expected_image_count: image_count,
        key_id: key.key_id,
        idempotency_key: image_idempotency.as_ref().map(|value| value.key.as_str()),
        tenant_id: key.tenant_id,
        arm_state: std::sync::atomic::AtomicU8::new(super::synchronous_image::ARM_NOT_STARTED),
        invalid_response: std::sync::atomic::AtomicBool::new(false),
        confirmed_rejection: std::sync::atomic::AtomicBool::new(false),
    };
    match execute_synchronous_image_request(&context, &route, request, response_format).await {
        Err(_)
            if context.arm_state.load(std::sync::atomic::Ordering::Acquire)
                != super::synchronous_image::ARM_NOT_STARTED =>
        {
            fail_image_request(&context, "image_submission_failed").await
        }
        result => result,
    }
}

async fn apply_openai_image_traffic_policy(
    state: &AppState,
    key: &AuthenticatedKey,
    request_json: Value,
) -> Result<AppliedTraffic, AppError> {
    apply_traffic_policy(
        state,
        key,
        TrafficPolicyProtocols {
            client: "openai-image",
            routing: "generation",
        },
        request_json,
    )
    .await
}

fn image_idempotency_key(headers: &HeaderMap) -> Result<Option<String>, AppError> {
    headers
        .get("idempotency-key")
        .map(|value| {
            value
                .to_str()
                .map(str::to_owned)
                .map_err(|_| AppError::BadRequest("Idempotency-Key must be valid ASCII".into()))
        })
        .transpose()
}

fn normalize_openai_image_request(request_json: &mut Value) -> Result<i64, AppError> {
    let prompt = request_json
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty() && value.len() <= 32_000)
        .ok_or_else(|| AppError::BadRequest("prompt is required".into()))?;
    if prompt.contains('\0') {
        return Err(AppError::BadRequest("prompt contains invalid data".into()));
    }
    let image_count = match request_json.get("n") {
        None => 1,
        Some(Value::Number(value)) if value.is_i64() => value
            .as_i64()
            .ok_or_else(|| AppError::BadRequest("n must be an integer between 1 and 10".into()))?,
        Some(_) => {
            return Err(AppError::BadRequest(
                "n must be an integer between 1 and 10".into(),
            ));
        }
    };
    if !(1..=10).contains(&image_count) {
        return Err(AppError::BadRequest("n must be between 1 and 10".into()));
    }
    request_json["n"] = json!(image_count);
    Ok(image_count)
}

#[cfg(test)]
mod tests {
    mod antigravity_dual_host_contract {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/api/generation/antigravity_dual_host_contract.rs"
        ));
    }
    use super::*;
    use crate::{
        config::Config,
        db::{CreateGroupInput, GroupKind, ReplaceGroupMembersInput},
    };
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    async fn post_openai_image(
        state: &AppState,
        credential: &str,
        idempotency_key: &str,
        prompt: &str,
    ) -> Response {
        post_openai_image_json(
            state,
            credential,
            idempotency_key,
            json!({"model":"image-replay-model", "prompt":prompt, "n":1, "size":"1024x1024"}),
        )
        .await
    }

    async fn post_openai_image_json(
        state: &AppState,
        credential: &str,
        idempotency_key: &str,
        payload: Value,
    ) -> Response {
        router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(
                Request::post("/v1/images/generations")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {credential}"))
                    .header("idempotency-key", idempotency_key)
                    .body(Body::from(
                        serde_json::to_vec(&payload).expect("image request JSON"),
                    ))
                    .expect("image request"),
            )
            .await
            .expect("image response")
    }

    #[tokio::test]
    async fn plugin_image_uses_shared_submission_without_retained_replay() {
        verify_image_submission(false).await;
    }

    #[tokio::test]
    async fn antigravity_image_uses_shared_submission_without_retained_replay() {
        verify_image_submission(true).await;
    }

    async fn verify_image_submission(legacy: bool) {
        let (manifest, image_wire, driver, upstream_path, upstream_model, request_type) =
            match (legacy, std::env::var_os("MTC_IMAGE_WIRE_PACKAGE")) {
                (true, _) => (
                    std::fs::read(".plugin-examples/plugins/google-antigravity/plugin.json")
                        .unwrap(),
                    None,
                    "google-antigravity",
                    "/v1internal:generateContent",
                    "gemini-3-pro-image",
                    "image_gen",
                ),
                (false, Some(package)) => (
                    std::fs::read(std::path::Path::new(&package).join("plugin.json")).unwrap(),
                    Some(
                        std::fs::read(std::path::Path::new(&package).join("image-wire.json"))
                            .unwrap(),
                    ),
                    "google-antigravity",
                    "/v1internal:generateContent",
                    "fixture-google-image",
                    "image_gen",
                ),
                (false, None) => (
                    include_bytes!("../../../tests/fixtures/projected-image-plugin.json").to_vec(),
                    Some(
                        include_bytes!("../../../tests/fixtures/projected-image-wire.json")
                            .to_vec(),
                    ),
                    "fixture-image-wire",
                    "/v1/image",
                    "fixture-image-v1",
                    "generate",
                ),
            };
        let upstream = MockServer::start().await;
        Mock::given(method("POST")).and(path(upstream_path))
            .and(wiremock::matchers::header("authorization", "Bearer fixture-access"))
            .and(wiremock::matchers::header("x-custom-client", "fixture-client"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"response": {"candidates": [{"content": {"parts": [{"inlineData": {"mimeType": "image/png", "data": "bW9jay1wbmc="}}]}}]}})))
            .expect(1).mount(&upstream).await;
        let directory = tempfile::tempdir().unwrap();
        let plugin = directory.path().join("plugin.json");
        std::fs::write(plugin, manifest).unwrap();
        if let Some(bytes) = image_wire {
            std::fs::write(directory.path().join("image-wire.json"), bytes).unwrap();
        }
        crate::plugin::validate_plugin_package(directory.path()).expect("valid image package");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("native-image.db").display()
        );
        let mut config = Config::for_test(database_url.clone());
        config.plugin_dir = Some(directory.path().to_string_lossy().into_owned());
        let fixture_db = crate::db::Database::connect(&database_url).await.unwrap();
        let fixture_runtime =
            crate::plugin::PluginRuntime::load(config.plugin_dir.as_deref(), fixture_db)
                .expect("load exact image package");
        crate::provider::ProviderCatalog::builtins()
            .extend(fixture_runtime.provider_types())
            .expect("register image provider alongside built-ins");
        let state = AppState::initialize(config).await.unwrap();
        let tenant = "native-image-fixture";
        let mut request_headers = json!({"x-custom-client": "fixture-client"});
        if legacy {
            request_headers["cookie"] = json!("legacy=synthetic");
        }
        let upstream_account = state.db.create_upstream_account(CreateUpstreamAccountInput {
            tenant_external_id: tenant.into(), name: "fixture images".into(), driver: driver.into(),
            config: json!({"base_url": upstream.uri(), "network_scope": "public", "project_id": "fixture-project", "request_headers": request_headers}),
            credential: UpstreamCredential::OAuth { access_token: "fixture-access".into(), refresh_token: None, expires_at: None, header: "authorization".into(), prefix: "Bearer ".into(), adapter_state: None, proxy_url: None, proxy_network_scope: None },
            oauth_session_id: None, oauth_driver: None, oauth_refresh_url: None,
        }, state.config.key_pepper.as_bytes()).await.unwrap();
        let route = state
            .db
            .create_model_route(CreateModelRouteInput {
                tenant_external_id: tenant.into(),
                public_model: "image-replay-model".into(),
                upstream_account_id: upstream_account.id,
                upstream_model: upstream_model.into(),
                protocol: "generation".into(),
                priority: 0,
            })
            .await
            .unwrap();
        state
            .db
            .upsert_generation_price("image-replay-model", "USD", "image", Decimal::new(3, 1))
            .await
            .unwrap();
        let granted = state
            .db
            .create_key_with_routing(
                CreateKeyInput {
                    tenant_external_id: tenant.into(),
                    principal_external_id: "native-fixture".into(),
                    alias: "native-fixture".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: Decimal::ONE,
                    idempotency_key: None,
                },
                &[route.id],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        // Rejected parameters release the preliminary idempotency claim before
        // any monetary reservation or upstream dispatch. The valid request below
        // reuses the exact same key and must still succeed.
        for (field, value) in [
            ("background", json!("transparent")),
            ("response_format", json!("url")),
            ("size", json!(1024)),
            ("quality", json!("high")),
            ("output_format", json!("png")),
        ] {
            let mut payload = json!({"model":"image-replay-model","prompt":"draw a fox"});
            payload[field] = value;
            let rejected =
                post_openai_image_json(&state, &granted.key, "native-stable-replay", payload).await;
            assert_eq!(rejected.status(), StatusCode::BAD_REQUEST, "field {field}");
        }
        assert!(upstream.received_requests().await.unwrap().is_empty());
        let pool = sqlx::SqlitePool::connect(&database_url).await.unwrap();
        let reservations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_reservations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(reservations, 0);
        // Invalid authenticated requests now have early diagnostic records;
        // none may own a paid submission or a reservation.
        let submissions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_records q JOIN usage_reservations r ON r.id = q.reservation_id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(submissions, 0);
        pool.close().await;
        let first =
            post_openai_image(&state, &granted.key, "native-stable-replay", "draw a fox").await;
        assert_eq!(first.status(), StatusCode::OK);
        let first = axum::body::to_bytes(first.into_body(), 64 * 1024)
            .await
            .unwrap();
        let payload: Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(payload["data"][0]["b64_json"], "bW9jay1wbmc=");
        let replay =
            post_openai_image(&state, &granted.key, "native-stable-replay", "draw a fox").await;
        assert_eq!(replay.status(), StatusCode::CONFLICT);
        assert_eq!(
            serde_json::from_slice::<Value>(
                &axum::body::to_bytes(replay.into_body(), 64 * 1024)
                    .await
                    .unwrap()
            )
            .unwrap()["error"]["code"],
            "image_result_not_retained"
        );
        let requests = upstream.received_requests().await.unwrap();
        assert_eq!(
            requests[0].headers.get("cookie").map(|v| v.as_bytes()),
            legacy.then_some(b"legacy=synthetic".as_slice())
        );
        let request: Value = requests[0].body_json().unwrap();
        assert_eq!(request["project"], "fixture-project");
        assert_eq!(request["model"], upstream_model);
        assert_eq!(request["requestType"], request_type);
        assert_eq!(
            request["request"]["generationConfig"]["responseModalities"],
            json!(["TEXT", "IMAGE"])
        );
    }

    #[tokio::test]
    async fn openai_images_use_generation_grants_and_ignore_credential_groups() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("image-routing.db").display()
        );
        let state = AppState::initialize(Config::for_test(database_url))
            .await
            .expect("test state");
        let tenant = "image-routing-protocol";
        let model = "image-routing-model";
        let upstream = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.to_owned(),
                    name: "image upstream".to_owned(),
                    driver: "http-json".to_owned(),
                    config: json!({
                        "base_url": "https://images.example.invalid",
                        "network_scope": "public"
                    }),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("upstream account");
        let route = state
            .db
            .create_model_route(CreateModelRouteInput {
                tenant_external_id: tenant.to_owned(),
                public_model: model.to_owned(),
                upstream_account_id: upstream.id,
                upstream_model: model.to_owned(),
                protocol: "generation".to_owned(),
                priority: 0,
            })
            .await
            .expect("generation route");
        let key_input = |alias: &str| CreateKeyInput {
            tenant_external_id: tenant.to_owned(),
            principal_external_id: alias.to_owned(),
            alias: alias.to_owned(),
            currency: "USD".to_owned(),
            policy: KeyPolicy::default(),
            initial_balance: Decimal::ONE,
            idempotency_key: None,
        };
        let granted = state
            .db
            .create_key_with_routing(
                key_input("granted"),
                &[route.id],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("granted credential");
        let ungranted = state
            .db
            .create_key_with_routing(
                key_input("ungranted"),
                &[],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("ungranted credential");

        // Both credentials deliberately share the same presentation-only
        // group. Only the explicit generation-route grant may authorize one.
        let credential_group = state
            .db
            .create_group(
                GroupKind::Credential,
                CreateGroupInput {
                    tenant_external_id: tenant.to_owned(),
                    name: "Image testers".to_owned(),
                },
            )
            .await
            .expect("credential group");
        state
            .db
            .replace_group_members(
                GroupKind::Credential,
                credential_group.id,
                ReplaceGroupMembersInput {
                    tenant_external_id: tenant.to_owned(),
                    member_ids: vec![granted.key_id, ungranted.key_id],
                    expected_updated_at: credential_group.updated_at,
                },
            )
            .await
            .expect("credential group members");

        let granted_key = state
            .db
            .authenticate_key(&granted.key, state.config.key_pepper.as_bytes())
            .await
            .expect("authenticate granted credential");
        let applied = apply_openai_image_traffic_policy(
            &state,
            &granted_key,
            json!({"model": model, "prompt": "draw a fox"}),
        )
        .await
        .expect("generation grant authorizes OpenAI image admission");
        assert_eq!(applied.model, model);

        let ungranted_key = state
            .db
            .authenticate_key(&ungranted.key, state.config.key_pepper.as_bytes())
            .await
            .expect("authenticate ungranted credential");
        assert!(matches!(
            apply_openai_image_traffic_policy(
                &state,
                &ungranted_key,
                json!({"model": model, "prompt": "draw a fox"}),
            )
            .await,
            Err(AppError::Forbidden)
        ));
    }

    #[tokio::test]
    async fn completed_image_replay_is_unretained_before_route_lookup() {
        let upstream = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/images/generations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "created": 1,
                "data": [{"b64_json": "bW9jay1wbmc="}]
            })))
            .expect(1)
            .mount(&upstream)
            .await;
        let directory = tempfile::tempdir().expect("temporary directory");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("image-replay-order.db").display()
        );
        let state = AppState::initialize(Config::for_test(database_url))
            .await
            .expect("test state");
        let tenant = "image-replay-order";
        let upstream_account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.to_owned(),
                    name: "image replay upstream".to_owned(),
                    driver: "http-json".to_owned(),
                    config: json!({
                        "base_url": format!("{}/v1", upstream.uri()),
                        "network_scope": "private"
                    }),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("upstream account");
        let route = state
            .db
            .create_model_route(CreateModelRouteInput {
                tenant_external_id: tenant.to_owned(),
                public_model: "image-replay-model".to_owned(),
                upstream_account_id: upstream_account.id,
                upstream_model: "image-replay-upstream".to_owned(),
                protocol: "generation".to_owned(),
                priority: 0,
            })
            .await
            .expect("generation route");
        state
            .db
            .upsert_generation_price("image-replay-model", "USD", "image", Decimal::new(3, 1))
            .await
            .expect("generation price");
        let key_input = |alias: &str| CreateKeyInput {
            tenant_external_id: tenant.to_owned(),
            principal_external_id: alias.to_owned(),
            alias: alias.to_owned(),
            currency: "USD".to_owned(),
            policy: KeyPolicy::default(),
            initial_balance: Decimal::ONE,
            idempotency_key: None,
        };
        let granted = state
            .db
            .create_key_with_routing(
                key_input("replay-granted"),
                &[route.id],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("granted credential");
        let ungranted = state
            .db
            .create_key_with_routing(
                key_input("replay-ungranted"),
                &[],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .expect("ungranted credential");

        let first = post_openai_image(
            &state,
            &granted.key,
            "stable-image-replay",
            "draw a compact fox",
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);
        let _ = axum::body::to_bytes(first.into_body(), 64 * 1024)
            .await
            .expect("first image response");

        state
            .db
            .set_model_route_enabled(route.id, tenant, false, route.updated_at)
            .await
            .expect("disable completed route");
        let replay = post_openai_image(
            &state,
            &granted.key,
            "stable-image-replay",
            "draw a compact fox",
        )
        .await;
        assert_eq!(replay.status(), StatusCode::CONFLICT);
        assert_eq!(
            serde_json::from_slice::<Value>(
                &axum::body::to_bytes(replay.into_body(), 64 * 1024)
                    .await
                    .expect("unretained image replay response")
            )
            .expect("unretained image replay JSON")["error"]["code"],
            "image_result_not_retained"
        );

        let mismatch = post_openai_image(
            &state,
            &granted.key,
            "stable-image-replay",
            "draw a different fox",
        )
        .await;
        assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);

        let new_ungranted = post_openai_image(
            &state,
            &ungranted.key,
            "new-disabled-image",
            "draw a compact fox",
        )
        .await;
        assert_eq!(new_ungranted.status(), StatusCode::FORBIDDEN);

        state
            .db
            .set_key_status(granted.key_id, "suspended")
            .await
            .expect("suspend credential");
        let suspended = post_openai_image(
            &state,
            &granted.key,
            "stable-image-replay",
            "draw a compact fox",
        )
        .await;
        assert_eq!(suspended.status(), StatusCode::UNAUTHORIZED);
    }
}
