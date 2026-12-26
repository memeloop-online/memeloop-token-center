use futures_util::TryStreamExt;

use super::super::*;
use crate::api::proxy::upstream_response::UpstreamResponse;

pub(in crate::api) use super::super::media_body::MediaBodyReadError as ImageResponseReadError;
use super::super::media_body::collect_bounded_with_length;

pub(in crate::api) fn scoped_upstream_image_idempotency(
    pepper: &[u8],
    tenant_id: Uuid,
    key_id: Uuid,
    route_id: Uuid,
    upstream_path: &str,
    downstream_idempotency_key: &str,
) -> String {
    let secret = blake3::hash(pepper);
    let mut hasher = blake3::Hasher::new_keyed(secret.as_bytes());
    for value in [
        tenant_id.as_bytes().as_slice(),
        key_id.as_bytes().as_slice(),
        route_id.as_bytes().as_slice(),
        upstream_path.as_bytes(),
        downstream_idempotency_key.as_bytes(),
    ] {
        hasher.update(&(value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    format!("mtc-img-{}", hasher.finalize().to_hex())
}

fn replayed_image_failure(request_id: Uuid, error_code: &str) -> Response {
    let body = crate::error::explained_failure_body(
        "配置的上游不可用",
        "configured upstream is unavailable",
        error_code,
        crate::error::ErrorFacts::new(),
    );
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len())
        .header(REQUEST_ID_HEADER, request_id.to_string())
        .body(Body::from(body))
        .expect("static image failure response headers are valid")
}

fn unretained_image_replay(request_id: Uuid) -> Response {
    let body = serde_json::to_vec(&json!({
        "error": {
            "code": "image_result_not_retained",
            "message": "The original image result is no longer retained and cannot be replayed. The upstream request was not resubmitted.",
            "retryable": false
        }
    }))
    .expect("static image replay response is JSON");
    Response::builder()
        .status(StatusCode::CONFLICT)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len())
        .header(REQUEST_ID_HEADER, request_id.to_string())
        .body(Body::from(body))
        .expect("static image replay response headers are valid")
}

pub(super) fn image_metadata_locator(metadata: Value) -> Result<String, AppError> {
    Ok(format!(
        "metadata-only-json:{}",
        serde_json::to_string(&metadata)
            .map_err(|_| AppError::internal("synchronous_image_image_metadata_locator_1"))?
    ))
}

pub(super) async fn image_idempotency_replay_response(
    state: &AppState,
    replay: SynchronousImageIdempotencyClaim,
) -> Result<Response, AppError> {
    let mut response = image_idempotency_replay_response_inner(state, replay).await?;
    if let Some(request_id) = response
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
    {
        response
            .extensions_mut()
            .insert(super::super::proxy_diagnostics::ReplayRequestIdentity(
                request_id,
            ));
    }
    Ok(response)
}

async fn image_idempotency_replay_response_inner(
    state: &AppState,
    replay: SynchronousImageIdempotencyClaim,
) -> Result<Response, AppError> {
    match replay {
        SynchronousImageIdempotencyClaim::Completed {
            request_id,
            response_status,
            response_object,
        } => {
            if response_object.starts_with("metadata-only-json:")
                || response_object.starts_with("provider-reference-json:")
            {
                return Ok(unretained_image_replay(request_id));
            }
            let response = state
                .archive
                .get_bounded(&response_object, MAX_IMAGE_RESPONSE)
                .await?;
            let status = u16::try_from(response_status)
                .ok()
                .and_then(|status| StatusCode::from_u16(status).ok())
                .ok_or(AppError::internal(
                    "synchronous_image_image_idempotency_replay_response_1",
                ))?;
            Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, response.len())
                .header(REQUEST_ID_HEADER, request_id.to_string())
                .body(Body::from(response))
                .map_err(|_| {
                    AppError::internal("synchronous_image_image_idempotency_replay_response_1")
                })
        }
        SynchronousImageIdempotencyClaim::Failed {
            request_id,
            error_code,
        } => Ok(replayed_image_failure(request_id, &error_code)),
        SynchronousImageIdempotencyClaim::Pending { request_id } => Err(AppError::Conflict(
            format!("image request {request_id} with this Idempotency-Key is still in progress"),
        )),
        SynchronousImageIdempotencyClaim::Uncertain { request_id } => {
            Ok(uncertain_image_response(request_id, None))
        }
        SynchronousImageIdempotencyClaim::Claimed => Err(AppError::internal(
            "synchronous_image_image_idempotency_replay_response_2",
        )),
    }
}

pub(super) enum ImageResponseFormat {
    OpenAi,
    ResponsesTool,
    Projected(crate::plugin::image_wire::ImageFields),
}

pub(super) enum SynchronousImageUpstreamRequest {
    Reqwest(reqwest::RequestBuilder),
    Codex(reqwest::RequestBuilder),
}

enum ImageUpstreamTransport {
    Reqwest,
    Codex,
}

impl ImageUpstreamTransport {
    fn is_connect(&self, error: &reqwest::Error) -> bool {
        match self {
            Self::Reqwest => error.is_connect(),
            Self::Codex => crate::simple_http::classify_transport(error).pre_delivery(),
        }
    }

    fn rejection_response(self, response: reqwest::Response) -> UpstreamResponse {
        match self {
            Self::Reqwest => UpstreamResponse::Reqwest(response),
            Self::Codex => UpstreamResponse::Codex(response),
        }
    }
}

impl SynchronousImageUpstreamRequest {
    fn into_parts(self) -> (reqwest::RequestBuilder, ImageUpstreamTransport) {
        match self {
            Self::Reqwest(request) => (request, ImageUpstreamTransport::Reqwest),
            Self::Codex(request) => (request, ImageUpstreamTransport::Codex),
        }
    }
}

pub(super) struct SyncImageRequest<'a> {
    pub(super) state: &'a AppState,
    pub(super) reservation: &'a crate::model::UsageReservation,
    pub(super) request_id: Uuid,
    pub(super) started: Instant,
    pub(super) billed_units: i64,
    pub(super) expected_image_count: i64,
    pub(super) key_id: Uuid,
    pub(super) idempotency: Option<&'a GenerationJobIdempotency>,
    pub(super) tenant_id: Uuid,
}

impl SyncImageRequest<'_> {
    fn idempotency_key(&self) -> Option<&str> {
        self.idempotency.map(|value| value.key.as_str())
    }
}

fn uncertain_image_response(request_id: Uuid, reconciliation_available: Option<bool>) -> Response {
    let body = serde_json::to_vec(&json!({"error": {
        "code": "image_submission_uncertain",
        "message": if reconciliation_available == Some(true) {
            "Image submission may have executed; automatic retry is disabled. The request is recorded for reconciliation."
        } else {
            "Image submission may have executed; automatic retry is disabled. Check request status and reconcile once the request is listed."
        },
        "retryable": false,
        "reconciliation_available": reconciliation_available
    }})).expect("static uncertainty response");
    Response::builder()
        .status(StatusCode::CONFLICT)
        .header(header::CONTENT_TYPE, "application/json")
        .header(REQUEST_ID_HEADER, request_id.to_string())
        .body(Body::from(body))
        .expect("static uncertainty headers")
}

fn image_submission_state_unavailable(request_id: Uuid) -> Response {
    let body = serde_json::to_vec(&json!({"error": {
        "code": "image_submission_state_unavailable",
        "message": "Submission state could not be confirmed or published. Do not resubmit. No refund or resubmission was initiated by this recovery attempt. Check this request after storage recovers; reconciliation availability is not confirmed.",
        "retryable": false,
        "reconciliation_available": false
    }})).expect("static submission-state response");
    Response::builder()
        .status(StatusCode::CONFLICT)
        .header(header::CONTENT_TYPE, "application/json")
        .header(REQUEST_ID_HEADER, request_id.to_string())
        .body(Body::from(body))
        .expect("static submission-state headers")
}

pub(super) async fn recover_image_arm(
    context: &SyncImageRequest<'_>,
) -> Result<Response, AppError> {
    match context
        .state
        .db
        .confirm_synchronous_image_submission_started(
            context.key_id,
            context.request_id,
            context.reservation.id,
        )
        .await
    {
        Ok(false) => return settle_rejected_image(context, "image_submission_failed", Ok).await,
        Ok(true) => {}
        Err(error @ (AppError::NotFound | AppError::Conflict(_))) => return Err(error),
        Err(error) => {
            tracing::warn!(request_id=%context.request_id, error_category=error.diagnostic_category(),
                "image arm outcome could not be established; retaining uncertainty");
        }
    }
    quarantine_image_request(context, None).await
}

async fn image_claim_lost(context: &SyncImageRequest<'_>) -> Result<Response, AppError> {
    // Quarantine and renewal fence a changed owner without returning its row.
    // Re-read with the original hash; never claim, take over, or publish our body.
    if let Some(idempotency) = context.idempotency
        && let Some(replay) = context
            .state
            .db
            .lookup_synchronous_image_idempotency(context.key_id, idempotency)
            .await?
        && !matches!(replay, SynchronousImageIdempotencyClaim::Claimed)
    {
        return image_idempotency_replay_response(context.state, replay).await;
    }
    Ok(image_submission_state_unavailable(context.request_id))
}

async fn quarantine_image_request(
    context: &SyncImageRequest<'_>,
    upstream: Option<UpstreamResponse>,
) -> Result<Response, AppError> {
    if let Err(error) = context
        .state
        .db
        .quarantine_synchronous_image_submission(
            context.key_id,
            context.idempotency_key(),
            context.request_id,
            context.reservation.id,
        )
        .await
    {
        // A pending arm is not proof that a quarantine row exists. Preserve
        // the reservation and prohibit resubmission, but do not advertise a
        // reconciliation action whose durable publication was not confirmed.
        tracing::warn!(request_id=%context.request_id, error_category=error.diagnostic_category(),
            "image uncertainty publication unavailable; this recovery attempt will not release or resubmit without authoritative verification");
        if matches!(error, AppError::Conflict(_) | AppError::NotFound) {
            return image_claim_lost(context).await;
        }
        return Ok(image_submission_state_unavailable(context.request_id));
    }
    let terminal = uncertain_image_response(context.request_id, Some(true));
    Ok(match upstream {
        Some(response) => {
            crate::api::proxy::upstream_error::relay_http_error(response, terminal, false)
        }
        None => terminal,
    })
}

pub(super) async fn execute_synchronous_image_request(
    context: &SyncImageRequest<'_>,
    route: &crate::provider::ResolvedUpstream,
    request: SynchronousImageUpstreamRequest,
    response_format: ImageResponseFormat,
) -> Result<Response, AppError> {
    let state = context.state;
    let request_id = context.request_id;
    // The route lifecycle permit was acquired before the request body was read
    // and remains held by the authentication middleware through this handler.
    if !renew_image_request_claim(context).await? {
        return image_claim_lost(context).await;
    }
    let mut attempt = match crate::generation::group_routing::admit(
        state,
        context.tenant_id,
        request_id,
        route,
    ) {
        Ok(attempt) => attempt,
        Err(error) => {
            // No request has been sent: ordinary terminal cleanup is safe.
            return settle_rejected_image(context, "upstream_unavailable", |_| Err(error)).await;
        }
    };
    // Archival/admission may have waited since preparation. Recheck expiry
    // before arming, while a local credential failure is still non-dispatched.
    // Preparation already attached the credential. Revalidate its lifetime,
    // without appending a second Authorization (or custom API-key) header.
    if route.credential.validate(unix_millis()).is_err() {
        return settle_rejected_image(context, "upstream_credential_invalid", Ok).await;
    }
    // Pending is not proof of dispatch. After an error/cancelled wait, resolve
    // this state through the serialized authoritative DB query before deciding
    // whether zero-cost cleanup is safe. Only an acknowledged arm permits send.
    if let Err(error) = state
        .db
        .arm_synchronous_image_submission(
            context.key_id,
            context.idempotency_key(),
            request_id,
            context.reservation.id,
        )
        .await
    {
        tracing::warn!(%request_id, error_category=error.diagnostic_category(),
            "image send authorization not acknowledged");
        return recover_image_arm(context).await;
    }
    let (request, transport) = request.into_parts();
    let sent = crate::api::proxy::dispatch::HttpAttempt::new(
        state,
        route,
        "image",
        request,
        Some(context.started),
    )
    .execute_once()
    .await;
    let _upstream_activity = sent.activity;
    let upstream = match sent.result {
        Ok(response) => response.raw,
        Err(error) => {
            let is_connect = transport.is_connect(&error);
            tracing::warn!(
                request_id = %request_id,
                is_timeout = error.is_timeout(),
                is_connect,
                "synchronous image upstream request failed"
            );
            let terminal = if is_connect {
                crate::api::MediaAttemptTerminal::Failed {
                    kind: crate::db::UpstreamFailureKind::Connection,
                    reason: crate::metrics::UpstreamHealthReason::Connection,
                    failure_stage: "connect",
                }
            } else {
                crate::api::MediaAttemptTerminal::Inconclusive
            };
            attempt.complete(terminal).await;
            return quarantine_image_request(context, None).await;
        }
    };
    let upstream_status = upstream.status();
    if !upstream_status.is_success() {
        // This route retains metadata only. The quota classifier returns its
        // prefetched bytes ahead of the unread supplier stream.
        let mut response = transport.rejection_response(upstream);
        if upstream_status == StatusCode::TOO_MANY_REQUESTS {
            let (prefetched, kind) = crate::api::proxy::classify_image_rate_limit(response).await;
            response = prefetched;
            attempt
                .complete(crate::generation::group_routing::media_rate_limit_terminal(
                    kind,
                ))
                .await;
        } else if let Some(terminal) =
            crate::generation::group_routing::media_rejection_terminal(upstream_status)
        {
            attempt.complete(terminal).await;
        }
        // Only an explicit rejection proves non-execution. A quota decision
        // changes route health, not whether this image can be generated again.
        if !upstream_status.is_client_error() || matches!(upstream_status.as_u16(), 408 | 425 | 429)
        {
            return quarantine_image_request(context, Some(response)).await;
        }
        let error_code = format!("upstream_http_{}", upstream_status.as_u16());
        return settle_rejected_image(context, &error_code, |terminal| {
            Ok(crate::api::proxy::upstream_error::relay_http_error(
                response, terminal, true,
            ))
        })
        .await;
    }
    let response_bytes = match read_synchronous_image_response_bounded(upstream).await {
        Ok(bytes) => bytes,
        Err(ImageResponseReadError::Transport) => {
            attempt
                .complete(crate::api::MediaAttemptTerminal::invalid_response())
                .await;
            return quarantine_image_request(context, None).await;
        }
        Err(ImageResponseReadError::TooLarge) => {
            attempt
                .complete(crate::api::MediaAttemptTerminal::Inconclusive)
                .await;
            return quarantine_image_request(context, None).await;
        }
    };
    match renew_image_request_claim(context).await {
        Ok(true) => {}
        Ok(false) => return image_claim_lost(context).await,
        Err(_) => return quarantine_image_request(context, None).await,
    }
    let image = match prepare_image_response(
        context,
        route,
        upstream_status,
        response_bytes,
        response_format,
    )
    .await
    {
        Ok(image) => image,
        Err(error) => {
            tracing::warn!(%request_id, error_category=error.diagnostic_category(),
                "synchronous image response could not be delivered");
            if matches!(error, AppError::Upstream { .. }) {
                attempt
                    .complete(crate::api::MediaAttemptTerminal::invalid_response())
                    .await;
            }
            return quarantine_image_request(context, None).await;
        }
    };
    match commit_synchronous_image_terminal(context, image.status, None, &image.response_object)
        .await
    {
        Ok(None) => {
            attempt
                .complete_committed(crate::api::MediaAttemptTerminal::Succeeded)
                .await;
            image.deliver(request_id)
        }
        Ok(Some(winner)) => image_idempotency_replay_response(state, winner).await,
        Err(error) => {
            tracing::warn!(%request_id, error_category=error.diagnostic_category(),
                "synchronous image settlement not confirmed");
            quarantine_image_request(context, None).await
        }
    }
}

async fn renew_image_request_claim(context: &SyncImageRequest<'_>) -> Result<bool, AppError> {
    let Some(idempotency_key) = context.idempotency_key() else {
        return Ok(true);
    };
    match context
        .state
        .db
        .renew_synchronous_image_idempotency_claim(
            context.key_id,
            idempotency_key,
            context.request_id,
        )
        .await
    {
        Ok(()) => Ok(true),
        // The successful takeover transaction owns cleanup of the old
        // reservation and request. This worker must not independently settle
        // after losing its compare-and-swap ownership.
        Err(AppError::NotFound) => Ok(false),
        Err(error) => Err(error),
    }
}

pub(in crate::api) async fn read_synchronous_image_response_bounded(
    response: reqwest::Response,
) -> Result<Bytes, ImageResponseReadError> {
    let declared_length = response.content_length();
    let stream = response.bytes_stream().inspect_err(|error| {
        tracing::warn!(
            is_timeout = error.is_timeout(),
            is_connect = error.is_connect(),
            "synchronous image upstream response stream failed"
        );
    });
    collect_bounded_with_length(stream, MAX_IMAGE_RESPONSE, declared_length).await
}

// Only a different terminal supersedes this live delivery. A later, independent
// request has no in-memory image and always follows the normal replay contract.
async fn commit_synchronous_image_terminal(
    context: &SyncImageRequest<'_>,
    status: StatusCode,
    error_code: Option<&str>,
    response_object: &str,
) -> Result<Option<SynchronousImageIdempotencyClaim>, AppError> {
    let duration_ms = context.started.elapsed().as_millis() as i64;
    let status_code = i64::from(status.as_u16());
    let result = settle_image_once_or_recover(|| {
        context
            .state
            .db
            .finish_synchronous_image_request(FinishSynchronousImageRequest {
                key_id: context.key_id,
                idempotency_key: context.idempotency_key(),
                request_id: context.request_id,
                reservation: context.reservation,
                status_code,
                duration_ms,
                input_tokens: 0,
                output_tokens: if error_code.is_none() {
                    context.billed_units
                } else {
                    0
                },
                error_code,
                response_object,
                assets: &[],
            })
    })
    .await?;
    let FinishSynchronousImageResult::Replay(replay) = result else {
        return Ok(None);
    };
    // The commit may have succeeded before we lost its acknowledgement.
    let own_terminal = match &replay {
        SynchronousImageIdempotencyClaim::Completed {
            request_id,
            response_status,
            response_object: stored,
        } => {
            error_code.is_none()
                && *request_id == context.request_id
                && *response_status == status_code
                && stored == response_object
        }
        SynchronousImageIdempotencyClaim::Failed {
            request_id,
            error_code: stored,
        } => *request_id == context.request_id && Some(stored.as_str()) == error_code,
        _ => false,
    };
    Ok((!own_terminal).then_some(replay))
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static LOSE_IMAGE_COMMIT_ACK: std::cell::Cell<bool>;
}

// Repeat only the fenced terminal transaction, never the image POST.
async fn settle_image_once_or_recover<Fut>(
    mut settle: impl FnMut() -> Fut,
) -> Result<FinishSynchronousImageResult, AppError>
where
    Fut: Future<Output = Result<FinishSynchronousImageResult, AppError>>,
{
    let result = settle().await;
    #[cfg(test)]
    let result = if matches!(result, Ok(FinishSynchronousImageResult::Finished { .. }))
        && LOSE_IMAGE_COMMIT_ACK
            .try_with(|lost| !lost.replace(true))
            .unwrap_or(false)
    {
        Err(AppError::DatabaseUnavailable(
            crate::error::DatabaseFailure::Unavailable,
        ))
    } else {
        result
    };
    let transient = match &result {
        Err(
            AppError::DatabaseUnavailable(crate::error::DatabaseFailure::Unavailable)
            | AppError::Capacity {
                code: "database_pool_exhausted",
                ..
            },
        ) => true,
        Err(AppError::Internal {
            code: "database_operation_failed",
            facts,
        }) => matches!(
            facts.kind,
            Some(
                "database_busy"
                    | "lock_unavailable"
                    | "serialization_failure"
                    | "deadlock"
                    | "database_memory"
            )
        ),
        _ => false,
    };
    if !transient {
        return result;
    }
    tokio::task::yield_now().await;
    settle().await
}

async fn settle_rejected_image(
    context: &SyncImageRequest<'_>,
    error_code: &str,
    deliver: impl FnOnce(Response) -> Result<Response, AppError>,
) -> Result<Response, AppError> {
    let request_id = context.request_id;
    let response_object = format!("gap://{request_id}/response");
    match commit_synchronous_image_terminal(
        context,
        StatusCode::BAD_GATEWAY,
        Some(error_code),
        &response_object,
    )
    .await?
    {
        None => deliver(replayed_image_failure(request_id, error_code)),
        Some(winner) => image_idempotency_replay_response(context.state, winner).await,
    }
}

struct PreparedImage {
    status: StatusCode,
    response_object: String,
    segments: Vec<Bytes>,
    response_len: usize,
}

fn image_parse_error(error: super::image_payload::ImageParseError) -> AppError {
    AppError::upstream(match error {
        super::image_payload::ImageParseError::InvalidJson => "upstream_image_invalid_json",
        super::image_payload::ImageParseError::InvalidPayload => "upstream_image_invalid_payload",
    })
}

async fn prepare_image_response(
    context: &SyncImageRequest<'_>,
    route: &crate::provider::ResolvedUpstream,
    upstream_status: StatusCode,
    response_bytes: Bytes,
    response_format: ImageResponseFormat,
) -> Result<PreparedImage, AppError> {
    let state = context.state;
    let request_id = context.request_id;
    let single = match response_format {
        ImageResponseFormat::Projected(fields) => {
            Some(super::projected_image::parse(&response_bytes, &fields))
        }
        ImageResponseFormat::ResponsesTool => Some(
            super::responses_tool_image::parse_responses_tool_image(&response_bytes),
        ),
        ImageResponseFormat::OpenAi => None,
    };
    if let Some(parsed) = single {
        let (segments, response_len) = build_responses_tool_image_segments(
            response_bytes,
            parsed.map_err(image_parse_error)?,
            unix_millis() / 1_000,
        )?;
        return Ok(PreparedImage {
            status: StatusCode::OK,
            response_object: image_result_metadata(context, 1)?,
            segments: segments.into(),
            response_len,
        });
    }
    let parsed = super::openai_image_response::parse_openai_image_response(
        &response_bytes,
        context.expected_image_count,
    )
    .map_err(image_parse_error)?;
    let mut provider_assets = Vec::new();
    for (index, url) in parsed.url_assets() {
        crate::generation::ensure_asset_origin(route, url)?;
        provider_assets.push(crate::generation::provider_generation_asset(
            request_id,
            index,
            url,
            crate::generation::provider_expiry_millis(&Value::Null, url),
            None,
        )?);
    }
    for asset in &provider_assets {
        if !crate::generation::provider_asset_is_obtainable(state, route, asset).await? {
            return Err(AppError::upstream("upstream_image_asset_unavailable"));
        }
    }
    let (segments, response_len) =
        super::openai_image_response::build_provider_referenced_openai_image_segments(
            response_bytes,
            parsed,
            request_id,
            &provider_assets,
            unix_millis() / 1_000,
        )
        .map_err(|error| match error {
            super::openai_image_response::OpenAiImageBuildError::TooLarge => {
                AppError::upstream("upstream_image_response_too_large")
            }
            super::openai_image_response::OpenAiImageBuildError::InvalidAssets => {
                AppError::upstream("upstream_image_invalid_payload")
            }
            super::openai_image_response::OpenAiImageBuildError::Internal => {
                AppError::internal("synchronous_image_finish_openai_image_response_1")
            }
        })?;
    let response_object = if provider_assets.is_empty() {
        image_result_metadata(context, context.expected_image_count)?
    } else {
        crate::generation::seal_provider_asset_reference(&provider_assets)?
    };
    Ok(PreparedImage {
        status: upstream_status,
        response_object,
        segments,
        response_len,
    })
}

pub(super) fn responses_tool_image_request(
    config: &Value,
    image_model: &str,
    request: &Value,
) -> Result<Value, AppError> {
    let main_model = config
        .get("image_main_model")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty() && value.len() <= 200)
        .ok_or_else(|| {
            AppError::BadRequest(
                "responses-tool image routes require config.image_main_model".into(),
            )
        })?;
    let prompt = request
        .get("prompt")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::BadRequest("prompt is required".into()))?;
    let mut tool = json!({
        "type": "image_generation",
        "model": image_model,
        "action": "generate"
    });
    for field in [
        "size",
        "quality",
        "background",
        "output_format",
        "moderation",
    ] {
        if let Some(value) = request.get(field) {
            tool[field] = value.clone();
        }
    }
    for field in ["output_compression", "partial_images"] {
        if let Some(value) = request.get(field).filter(|value| value.is_number()) {
            tool[field] = value.clone();
        }
    }
    Ok(json!({
        "model": main_model,
        "input": [{
            "role": "user",
            "content": [{"type": "input_text", "text": prompt}]
        }],
        "tools": [tool],
        "tool_choice": {"type": "image_generation"},
        "stream": false,
        "store": false
    }))
}

fn image_result_metadata(context: &SyncImageRequest<'_>, count: i64) -> Result<String, AppError> {
    image_metadata_locator(json!({
        "kind": "synchronous_image",
        "media_archived": false,
        "replay_available": false,
        "result_count": count,
        "billed_units": context.billed_units
    }))
}

impl PreparedImage {
    fn deliver(self, request_id: Uuid) -> Result<Response, AppError> {
        Response::builder()
            .status(self.status)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, self.response_len)
            .header(REQUEST_ID_HEADER, request_id.to_string())
            .body(Body::from_stream(futures_util::stream::iter(
                self.segments
                    .into_iter()
                    .map(Ok::<_, std::convert::Infallible>),
            )))
            .map_err(|_| AppError::internal("synchronous_image_delivery_failed"))
    }
}

fn build_responses_tool_image_segments(
    bytes: Bytes,
    parsed: super::image_payload::ParsedSingleImage,
    created: i64,
) -> Result<([Bytes; 3], usize), AppError> {
    let prefix = Bytes::from(format!(
        "{{\"created\":{created},\"data\":[{{\"b64_json\":\""
    ));
    let image = bytes.slice(parsed.image_range);
    let mut suffix = Vec::with_capacity(256);
    suffix.extend_from_slice(b"\"}]");
    if let Some(usage) = parsed.usage {
        suffix.extend_from_slice(b",\"usage\":");
        serde_json::to_writer(&mut suffix, &usage).map_err(|_| {
            AppError::internal("synchronous_image_build_responses_tool_image_segments_1")
        })?;
    }
    suffix.push(b'}');
    let suffix = Bytes::from(suffix);
    let response_len = prefix
        .len()
        .checked_add(image.len())
        .and_then(|length| length.checked_add(suffix.len()))
        .ok_or(AppError::internal(
            "synchronous_image_build_responses_tool_image_segments_1",
        ))?;
    if response_len > MAX_IMAGE_RESPONSE {
        return Err(AppError::upstream_with(
            "upstream_unavailable",
            crate::error::ErrorFacts::new()
                .stage("synchronous_image_build_responses_tool_image_segments"),
        ));
    }
    Ok(([prefix, image, suffix], response_len))
}

pub(in crate::api) fn is_valid_bounded_base64(encoded: &str, max_decoded_len: usize) -> bool {
    let encoded = encoded.as_bytes();
    if encoded.is_empty() || !encoded.len().is_multiple_of(4) {
        return false;
    }

    // This bound rejects impossible inputs up front without allocating a
    // decoded image. The per-quantum decoder below performs strict alphabet
    // and padding validation using only three bytes of scratch space.
    let max_encoded_len = max_decoded_len.div_ceil(3).saturating_mul(4);
    if encoded.len() > max_encoded_len {
        return false;
    }

    let mut decoded_len = 0_usize;
    let mut decoded_quantum = [0_u8; 3];
    let quantum_count = encoded.len() / 4;
    for (index, quantum) in encoded.chunks_exact(4).enumerate() {
        if index + 1 != quantum_count && quantum.contains(&b'=') {
            return false;
        }
        let Ok(written) = STANDARD.decode_slice(quantum, &mut decoded_quantum) else {
            return false;
        };
        let Some(next_len) = decoded_len.checked_add(written) else {
            return false;
        };
        decoded_len = next_len;
        if decoded_len > max_decoded_len {
            return false;
        }
    }
    decoded_len != 0
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};

    use super::*;

    #[tokio::test]
    async fn image_settlement_recovers_only_transient_db_errors_and_honors_replay() {
        use std::future::ready;

        let winner = Uuid::now_v7();
        for transient in [
            AppError::from(sqlx::Error::PoolTimedOut),
            AppError::DatabaseUnavailable(crate::error::DatabaseFailure::Unavailable),
            AppError::internal_kind("database_operation_failed", "database_busy"),
            AppError::internal_kind("database_operation_failed", "serialization_failure"),
            AppError::internal_kind("database_operation_failed", "deadlock"),
            AppError::internal_kind("database_operation_failed", "lock_unavailable"),
        ] {
            let mut results = [
                Err(transient),
                Ok(FinishSynchronousImageResult::Replay(
                    SynchronousImageIdempotencyClaim::Failed {
                        request_id: winner,
                        error_code: "winner_rejected".into(),
                    },
                )),
            ]
            .into_iter();
            let result = settle_image_once_or_recover(|| ready(results.next().unwrap())).await;
            assert!(matches!(
                result,
                Ok(FinishSynchronousImageResult::Replay(
                    SynchronousImageIdempotencyClaim::Failed { request_id, .. }
                )) if request_id == winner
            ));
        }
        for permanent in [
            AppError::NotFound,
            AppError::Conflict("owner changed".into()),
            AppError::DatabaseUnavailable(crate::error::DatabaseFailure::StorageFull),
            AppError::internal_kind("database_operation_failed", "decode"),
            AppError::internal("invalid_metadata"),
        ] {
            let mut error = Some(permanent);
            assert!(
                settle_image_once_or_recover(|| ready(Err(error.take().unwrap())))
                    .await
                    .is_err()
            );
        }
        let mut calls = 0;
        let result = settle_image_once_or_recover(|| {
            calls += 1;
            ready(Err(AppError::from(sqlx::Error::PoolTimedOut)))
        })
        .await;
        assert!(matches!(result, Err(AppError::Capacity { .. })));
        assert_eq!(calls, 2);
    }

    #[test]
    fn benchmark_sized_response_is_exact_and_keeps_the_image_segment_shared() {
        let raw = vec![b'x'; 11 * 1024 * 1024];
        assert_eq!(
            format!("{:x}", Sha256::digest(&raw)),
            "d3cc623cd0df8c815806104a74383e616f7fc26c4c8710ae8d787809de886bea"
        );
        let encoded = STANDARD.encode(&raw);
        assert_eq!(encoded.len(), 15_379_116);
        let upstream = Bytes::from(
            serde_json::to_vec(&json!({
                "id": "resp_memory_image",
                "output": [{
                    "type": "image_generation_call",
                    "id": "ig_memory_image",
                    "result": encoded
                }],
                "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
            }))
            .expect("mock upstream response is JSON"),
        );
        let parsed = super::super::responses_tool_image::parse_responses_tool_image(&upstream)
            .expect("benchmark image is valid");
        let image_pointer = upstream.as_ptr() as usize + parsed.image_range.start;
        let (segments, content_length) =
            build_responses_tool_image_segments(upstream, parsed, 1_700_000_000)
                .expect("bounded response builds");
        assert_eq!(content_length, 15_379_225);
        assert_eq!(segments[1].as_ptr() as usize, image_pointer);
        assert_eq!(
            segments.iter().map(Bytes::len).sum::<usize>(),
            content_length
        );
        let response = segments.concat();
        let value: Value = serde_json::from_slice(&response).expect("response is valid JSON");
        let decoded = STANDARD
            .decode(value["data"][0]["b64_json"].as_str().expect("image string"))
            .expect("image is strict base64");
        assert_eq!(decoded.len(), 11 * 1024 * 1024);
        assert_eq!(
            format!("{:x}", Sha256::digest(decoded)),
            "d3cc623cd0df8c815806104a74383e616f7fc26c4c8710ae8d787809de886bea"
        );
        assert_eq!(
            value["usage"],
            json!({"input_tokens": 1, "output_tokens": 1, "total_tokens": 2})
        );
    }
}
