use super::super::*;

pub(in crate::api) async fn create_generation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateGenerationRequest>,
) -> Result<Response, AppError> {
    create_generation_for_modality(state, headers, body, None).await
}

pub(in crate::api) async fn create_video_generation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateGenerationRequest>,
) -> Result<Response, AppError> {
    create_generation_for_modality(state, headers, body, Some("video")).await
}

pub(in crate::api) async fn create_generation_for_modality(
    state: AppState,
    headers: HeaderMap,
    body: CreateGenerationRequest,
    requested_modality: Option<&'static str>,
) -> Result<Response, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    let mut state = state.pin_application_plugins().await?;
    let client_key = headers
        .get("idempotency-key")
        .map(|value| {
            value
                .to_str()
                .map_err(|_| AppError::BadRequest("Idempotency-Key must be valid ASCII".into()))
        })
        .transpose()?;
    let replay = match client_key {
        Some(client_key) => {
            state
                .db
                .generation_job_by_idempotency(key.key_id, client_key)
                .await?
        }
        None => None,
    };
    let request = json!({"model": body.model, "input": body.input});
    let applied = if replay.is_some() {
        apply_traffic_plugin_for_existing_idempotency(&state, &key, "generation", request).await?
    } else {
        apply_traffic_policy(
            &state,
            &key,
            TrafficPolicyProtocols::same("generation"),
            request,
        )
        .await?
    };
    let mut body: CreateGenerationRequest =
        serde_json::from_value(applied.request_json).map_err(|_| {
            AppError::BadRequest("plugin-rewritten generation request is invalid".into())
        })?;
    if !body.input.is_object() {
        return Err(AppError::BadRequest(
            "generation input must be a JSON object".into(),
        ));
    }
    if let Some(replay) = replay {
        // Only Seedance rewrites input. The HTTP JSON video profiles validate
        // without rewriting, so a replay needs no live account configuration.
        if replay.driver() == "volcengine-seedance" {
            crate::generation::GenerationProtocolAdapter::SeedanceV3
                .normalize_input(&mut body.input)?;
        }
        let hash = crate::generation::generation_request_hash(&body.model, &body.input);
        let job = replay.checked_job(&hash)?;
        if requested_modality == Some("image") && job.driver != "comfyui" {
            return Err(AppError::upstream(
                "generation_route_for_does_not_support_generation",
            ));
        }
        return Ok((StatusCode::OK, Json(job)).into_response());
    }
    let job_id = Uuid::now_v7();
    let route = crate::generation::group_routing::prepare_route(
        &mut state,
        &key,
        &body.model,
        applied.upstream_account_hint,
        job_id,
        job_id,
    )
    .await?;
    let adapter = crate::generation::GenerationProtocolAdapter::for_route(&route)?;
    if let Some(modality) = requested_modality {
        let provider_supports_modality = state
            .providers
            .get(&route.driver)
            .is_some_and(|provider| provider.modalities.iter().any(|value| value == modality));
        if !adapter.supports_modality(modality) || !provider_supports_modality {
            return Err(AppError::upstream(
                "generation_route_for_does_not_support_generation",
            ));
        }
    }
    adapter.normalize_input(&mut body.input)?;
    // Hash and archive exactly the normalized request that the worker will
    // submit. This prevents alternate `duration`/`--dur` spellings from
    // reserving one amount while asking a permissive provider for another.
    let request_hash = crate::generation::generation_request_hash(&body.model, &body.input);
    let idempotency = client_key.map(|key| GenerationJobIdempotency {
        key: key.to_owned(),
        request_hash: request_hash.clone(),
    });
    let generation_price = state
        .db
        .generation_price(&body.model, &key.currency)
        .await?;
    let estimated_units = adapter.estimated_units(&generation_price.billing_unit, &body.input)?;
    if adapter == crate::generation::GenerationProtocolAdapter::TkmarketSeedanceV1
        && key.policy.enforcement_mode != crate::model::EnforcementMode::MeteredUnlimited
    {
        return Err(AppError::BadRequest(
            "tkmarket video requires metered_unlimited: the supplier publishes no guaranteed token bound".into(),
        ));
    }
    let mut reservation_price = generation_price
        .reservation_price()
        .ok_or_else(|| AppError::BadRequest("generation price is too large".into()))?;
    if generation_price.billing_unit == "megapixel" {
        // A megapixel price is stored in micros per 1,000,000 pixels. Pixel
        // counts are the internal reservation unit so fractional megapixels
        // settle exactly instead of rounding every image up to a whole MP.
        reservation_price.output_micros_per_million = generation_price.micros_per_unit;
    }
    let routing_snapshot = crate::generation::group_routing::snapshot(&state)?;
    let archived = serde_json::to_vec(&json!({
        "model": body.model,
        "input": body.input
    }))
    .map_err(|_| AppError::internal("jobs_create_generation_for_modality_1"))?;
    let key_id = key.key_id;
    let started = state
        .db
        .start_generation_job(
            StartGenerationJobInput {
                job_id,
                key,
                model_route_id: route.route_id,
                upstream_account_id: route.account_id,
                reservation_price,
                public_model: body.model,
                upstream_model: route.upstream_model,
                driver: route.driver,
                request_hash: request_hash.clone(),
                estimated_units,
                billing_unit: generation_price.billing_unit,
                micros_per_unit: generation_price.micros_per_unit,
                routing_snapshot,
            },
            idempotency.as_ref(),
        )
        .await?;
    let preparing = match started {
        CreateGenerationJobResult::Replayed(job) => {
            return Ok((StatusCode::OK, Json(job)).into_response());
        }
        CreateGenerationJobResult::Created(job) => job,
    };
    // Admission and a durable intent precede the first object-store write. The
    // request stays in a unique, reaper-owned prefix instead of the shared CAS
    // namespace, whose reference count cannot be inferred from a prefix scan.
    let mut request_lease = match crate::generation::begin_generation_staging_attempt(
        &state,
        crate::archive_staging::ArchiveStagingOwner::GenerationJob(preparing.job_id),
        crate::archive_staging::ArchiveStagingPurpose::Request,
        Uuid::now_v7(),
    )
    .await
    {
        Ok(lease) => lease,
        Err(error) => {
            state
                .db
                .fail_generation_job_preparation(
                    key_id,
                    preparing.job_id,
                    "generation_archive_failed",
                )
                .await?;
            return Err(error);
        }
    };
    let request_object = match crate::generation::write_generation_staging_bytes(
        &state,
        &mut request_lease,
        "request.json",
        Bytes::from(archived),
    )
    .await
    {
        Ok(staged) => staged.object_locator,
        Err(error) => {
            state
                .db
                .abandon_archive_staging_attempt(&request_lease)
                .await?;
            state
                .db
                .fail_generation_job_preparation(
                    key_id,
                    preparing.job_id,
                    "generation_archive_failed",
                )
                .await?;
            return Err(error);
        }
    };
    match state
        .db
        .attach_generation_job_request_staged(
            key_id,
            preparing.job_id,
            &request_hash,
            &request_object,
            &request_lease,
        )
        .await
    {
        Ok(AttachGenerationJobResult::Attached(job)) => {
            Ok((StatusCode::ACCEPTED, Json(job)).into_response())
        }
        Ok(AttachGenerationJobResult::Indeterminate) => {
            // Admission and the request CAS are already durable. Returning the
            // known job identity as accepted prevents a no-idempotency retry
            // from duplicating a queued job after a lost database commit ACK.
            Ok((StatusCode::ACCEPTED, Json(preparing)).into_response())
        }
        Err(error) => {
            let _ = state
                .db
                .fail_generation_job_preparation(
                    key_id,
                    preparing.job_id,
                    "generation_archive_attach_failed",
                )
                .await;
            Err(error)
        }
    }
}

#[cfg(test)]
pub(in crate::api) fn normalize_seedance_duration(input: &mut Value) -> Result<i64, AppError> {
    crate::generation::normalize_seedance_duration(input)
}
