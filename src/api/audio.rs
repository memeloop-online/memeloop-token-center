use crate::proxy_lifecycle::pending_terminal::is_audio_rejection_status;
use axum::extract::{Extension, Multipart, multipart::MultipartRejection};
use reqwest::multipart::{Form, Part};

use super::{
    media_body::{MediaBodyReadError, collect_bounded},
    *,
};

const AUDIO_PROTOCOL: &str = "openai-audio";
const AUDIO_AUDIT_PROTOCOL: &str = "audio-transcription";
const AUDIO_CLIENT_PROTOCOL: &str = "openai-audio-transcription";
const MAX_HOTWORDS: usize = 256;
const MAX_HOTWORD_BYTES: usize = 200;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum AudioResponseFormat {
    #[default]
    Json,
    VerboseJson,
}

impl AudioResponseFormat {
    fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::VerboseJson => "verbose_json",
        }
    }
}

#[derive(Debug)]
struct AudioFile {
    bytes: Bytes,
}

#[derive(Debug)]
struct AudioTranscriptionForm {
    file: AudioFile,
    model: String,
    prompt: Option<String>,
    hotwords: Option<Vec<String>>,
    response_format: AudioResponseFormat,
    temperature: Option<f64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RewrittenAudioMetadata {
    model: String,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default)]
    hotwords: Option<Vec<String>>,
    #[serde(default)]
    response_format: AudioResponseFormat,
    #[serde(default)]
    temperature: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Pcm16WavDuration {
    channels: u16,
    sample_rate_hz: u32,
    frames: u64,
    duration_ms: i64,
    billed_seconds: i64,
}

impl Pcm16WavDuration {
    fn seconds(self) -> f64 {
        self.frames as f64 / f64::from(self.sample_rate_hz)
    }
}

pub(super) async fn create_audio_transcription(
    State(state): State<AppState>,
    Extension(resources): Extension<super::auth::AudioRequestResources>,
    headers: HeaderMap,
    multipart: Result<Multipart, MultipartRejection>,
) -> Result<Response, AppError> {
    let key = authenticate_downstream(&headers, &state).await?;
    let mut state = state.pin_body_backup().pin_application_plugins().await?;
    let form = parse_audio_transcription_form(
        multipart.map_err(|_| {
            AppError::BadRequest("request body must be multipart/form-data".to_owned())
        })?,
        state.config.audio_body_max_bytes as usize,
    )
    .await?;
    let audio = pcm16_wav_duration(&form.file.bytes)?;
    let applied = apply_traffic_policy(
        &state,
        &key,
        TrafficPolicyProtocols {
            client: AUDIO_CLIENT_PROTOCOL,
            routing: AUDIO_PROTOCOL,
        },
        json!({
            "model": form.model,
            "prompt": form.prompt,
            "hotwords": form.hotwords,
            "response_format": form.response_format.as_str(),
            "temperature": form.temperature,
        }),
    )
    .await?;
    let metadata: RewrittenAudioMetadata = serde_json::from_value(applied.request_json)
        .map_err(|_| AppError::BadRequest("plugin-rewritten audio request is invalid".into()))?;
    validate_audio_metadata(&metadata)?;

    let context = super::proxy_diagnostics::Context::current();
    let request_id = resources.request_id;
    let route = crate::generation::group_routing::prepare_route_for_protocol(
        &mut state,
        &key,
        &metadata.model,
        AUDIO_PROTOCOL,
        applied.upstream_account_hint,
        request_id,
        request_id,
    )
    .await?;
    let provider = state
        .providers
        .get(&route.driver)
        .ok_or(AppError::internal("audio_create_audio_transcription_1"))?;
    if !crate::provider::is_openai_compatible_http_driver(&route.driver)
        || !provider
            .protocols
            .iter()
            .any(|value| value == AUDIO_PROTOCOL)
        || !provider.modalities.iter().any(|value| value == "audio")
    {
        return Err(AppError::upstream_with(
            "upstream_unavailable",
            crate::error::ErrorFacts::new().stage("audio_create_audio_transcription"),
        ));
    }
    let generation_price = state
        .db
        .generation_price(&metadata.model, &key.currency)
        .await?;
    if generation_price.billing_unit != "second" {
        return Err(AppError::BadRequest(
            "audio transcription price must use second billing".into(),
        ));
    }
    let request_object = if state.body_backup_enabled() {
        format!("gap://{request_id}/request")
    } else {
        crate::BODY_BACKUP_DISABLED.to_owned()
    };
    let upstream_form = upstream_form(form.file, &metadata, &route.upstream_model)?;
    let outbound_http = network::client_for_config_url_no_retry(
        &state.http,
        &route.base_url,
        &route.config,
        route.credential.proxy(),
        state.config.allow_oauth_loopback,
    )
    .await?;
    let target_url = network::upstream_api_url(&route.base_url, "/v1/audio/transcriptions");
    let request = route.credential.apply(
        outbound_http.post(target_url).multipart(upstream_form),
        unix_millis(),
    )?;
    let reservation = state
        .db
        .start_metered_synchronous_request(StartMeteredSynchronousRequest {
            request_id,
            key: &key,
            price: &generation_price,
            unit_ceiling: audio.billed_seconds,
            protocol: AUDIO_AUDIT_PROTOCOL,
            model: &metadata.model,
            request_object: &request_object,
            upstream_account_id: Some(route.account_id),
            model_route_id: Some(route.route_id),
        })
        .await?;
    let identity = crate::db::ArchiveSpoolIdentity {
        request_id,
        tenant_id: key.tenant_id,
        reservation_id: reservation.reservation.id,
    };
    super::proxy::persistence::capture(
        &state,
        identity,
        crate::response_archive_spool::BufferedArchivePurpose::Request,
        resources.raw_request.clone(),
        resources.memory.clone(),
    );
    super::early_request::mark_admitted();
    let operation = async move {
        let _resource_owners = (&resources.lifecycle, &resources.memory);
        let result = async move {
            let started = Instant::now();
            let mut attempt = match crate::generation::group_routing::admit(
                &state,
                key.tenant_id,
                request_id,
                &route,
            ) {
                Ok(attempt) => attempt,
                Err(error) => {
                    super::proxy::persistence::record_capture_failure(&state, identity);
                    finish_audio_request(
                        &state,
                        &reservation,
                        request_id,
                        key.tenant_id,
                        audio,
                        started,
                        AudioOutcome::Failed("audio_upstream_unavailable"),
                    )
                    .await?;
                    return Err(error);
                }
            };
            let sent = super::proxy::dispatch::HttpAttempt::new(
                &state,
                &route,
                "audio",
                request,
                Some(started),
            )
            .execute_once()
            .await;
            let upstream = match sent.result {
                Ok(response) => response.raw,
                Err(_error) => {
                    super::proxy::persistence::record_capture_failure(&state, identity);
                    attempt.complete(audio_transport_failure());
                    finish_audio_request(
                        &state,
                        &reservation,
                        request_id,
                        key.tenant_id,
                        audio,
                        started,
                        AudioOutcome::Failed("audio_upstream_transport"),
                    )
                    .await?;
                    return Err(AppError::upstream("audio_upstream_transport_failed"));
                }
            };
            let upstream_status = upstream.status();
            // Capture before inspection so prefetched bytes are archived once.
            let upstream = super::proxy::upstream_response::UpstreamResponse::from(upstream)
                .with_original_archive_capture(&state, identity);
            if is_audio_rejection_status(i64::from(upstream_status.as_u16())) {
                let (upstream, _, terminal) =
                    super::proxy::inspect_http_rejection(upstream, &state, &route, request_id)
                        .await;
                attempt.complete(terminal);
                finish_audio_request(
                    &state,
                    &reservation,
                    request_id,
                    key.tenant_id,
                    audio,
                    started,
                    AudioOutcome::Rejected(upstream_status),
                )
                .await?;
                let response =
                    super::proxy::upstream_error::relay_http_error(upstream, request_id, true);
                return Ok(super::auth::hold_response_body_permit(
                    response,
                    sent.activity,
                ));
            }
            if !upstream_status.is_success() {
                attempt.complete(MediaAttemptTerminal::invalid_response());
                finish_audio_request(
                    &state,
                    &reservation,
                    request_id,
                    key.tenant_id,
                    audio,
                    started,
                    AudioOutcome::Failed("audio_upstream_invalid_status"),
                )
                .await?;
                return Err(AppError::upstream("audio_upstream_invalid_status"));
            }
            let upstream_body = match read_audio_response_bounded(upstream).await {
                Ok(body) => body,
                Err(error) => {
                    let (code, terminal) = match error {
                        MediaBodyReadError::Transport => {
                            ("audio_upstream_response_stream", audio_transport_failure())
                        }
                        MediaBodyReadError::TooLarge => (
                            "audio_upstream_response_too_large",
                            MediaAttemptTerminal::invalid_response(),
                        ),
                    };
                    attempt.complete(terminal);
                    finish_audio_request(
                        &state,
                        &reservation,
                        request_id,
                        key.tenant_id,
                        audio,
                        started,
                        AudioOutcome::Failed(code),
                    )
                    .await?;
                    return Err(AppError::upstream_with(
                        "upstream_unavailable",
                        crate::error::ErrorFacts::new().stage("audio_upstream"),
                    ));
                }
            };
            let normalized = match normalize_audio_response(
                &upstream_body,
                metadata.response_format,
                audio.seconds(),
            ) {
                Ok(value) => value,
                Err(error) => {
                    attempt.complete(MediaAttemptTerminal::invalid_response());
                    finish_audio_request(
                        &state,
                        &reservation,
                        request_id,
                        key.tenant_id,
                        audio,
                        started,
                        AudioOutcome::Failed("audio_upstream_invalid_response"),
                    )
                    .await?;
                    return Err(error);
                }
            };
            finish_audio_request(
                &state,
                &reservation,
                request_id,
                key.tenant_id,
                audio,
                started,
                AudioOutcome::Completed,
            )
            .await?;
            let body =
                serde_json::to_vec(&normalized).map_err(|_| AppError::internal("audio_site_1"))?;
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, body.len())
                .header(REQUEST_ID_HEADER, request_id.to_string())
                .body(Body::from(body))
                .map_err(|_| AppError::internal("audio_site_2"))
        }
        .await;
        result.map(|response| super::auth::hold_response_body_permit(response, resources))
    };
    let worker = tokio::spawn(super::proxy_diagnostics::CONTEXT.scope(context, operation));
    match worker.await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "audio lifecycle worker failed");
            Err(AppError::internal("audio_site_1"))
        }
    }
}

async fn parse_audio_transcription_form(
    mut multipart: Multipart,
    maximum_body_bytes: usize,
) -> Result<AudioTranscriptionForm, AppError> {
    let mut file = None;
    let mut model = None;
    let mut prompt = None;
    let mut hotwords = None;
    let mut response_format = None;
    let mut temperature = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| AppError::BadRequest("invalid multipart request".into()))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        match name.as_str() {
            "file" => {
                if file.is_some() {
                    return Err(AppError::BadRequest("file must be supplied once".into()));
                }
                let bytes = field
                    .bytes()
                    .await
                    .map_err(|_| AppError::BadRequest("invalid audio file field".into()))?;
                if bytes.is_empty() || bytes.len() > maximum_body_bytes {
                    return Err(AppError::BadRequest(
                        "file must contain a bounded PCM16 WAV payload".into(),
                    ));
                }
                file = Some(AudioFile { bytes });
            }
            "model" => set_once_text(&mut model, field, "model").await?,
            "prompt" => set_once_text(&mut prompt, field, "prompt").await?,
            "hotwords" => {
                if hotwords.is_some() {
                    return Err(AppError::BadRequest(
                        "hotwords must be supplied once".into(),
                    ));
                }
                let mut raw = None;
                set_once_text(&mut raw, field, "hotwords").await?;
                hotwords = Some(parse_hotwords(raw.as_deref().unwrap_or_default())?);
            }
            "response_format" => {
                set_once_text(&mut response_format, field, "response_format").await?
            }
            "temperature" => {
                if temperature.is_some() {
                    return Err(AppError::BadRequest(
                        "temperature must be supplied once".into(),
                    ));
                }
                let raw = field
                    .text()
                    .await
                    .map_err(|_| AppError::BadRequest("invalid temperature field".into()))?;
                temperature = Some(parse_temperature(&raw)?);
            }
            _ => {
                return Err(AppError::BadRequest(format!(
                    "unsupported audio transcription field: {name}"
                )));
            }
        }
    }
    let model = model
        .filter(|value| !value.trim().is_empty() && value.len() <= 200)
        .ok_or_else(|| AppError::BadRequest("model is required".into()))?;
    let response_format = match response_format.as_deref().unwrap_or("json") {
        "json" => AudioResponseFormat::Json,
        "verbose_json" => AudioResponseFormat::VerboseJson,
        _ => {
            return Err(AppError::BadRequest(
                "response_format must be json or verbose_json".into(),
            ));
        }
    };
    let form = AudioTranscriptionForm {
        file: file.ok_or_else(|| AppError::BadRequest("file is required".into()))?,
        model,
        prompt,
        hotwords,
        response_format,
        temperature,
    };
    validate_optional_prompt(form.prompt.as_deref())?;
    validate_hotwords(form.hotwords.as_deref())?;
    Ok(form)
}

async fn set_once_text(
    target: &mut Option<String>,
    field: axum::extract::multipart::Field<'_>,
    name: &str,
) -> Result<(), AppError> {
    if target.is_some() {
        return Err(AppError::BadRequest(format!(
            "{name} must be supplied once"
        )));
    }
    *target = Some(
        field
            .text()
            .await
            .map_err(|_| AppError::BadRequest(format!("invalid {name} field")))?,
    );
    Ok(())
}

fn parse_hotwords(value: &str) -> Result<Vec<String>, AppError> {
    let values: Vec<String> = serde_json::from_str(value)
        .map_err(|_| AppError::BadRequest("hotwords must be a JSON string array".into()))?;
    validate_hotwords(Some(&values))?;
    Ok(values)
}

fn validate_audio_metadata(metadata: &RewrittenAudioMetadata) -> Result<(), AppError> {
    if metadata.model.trim().is_empty() || metadata.model.len() > 200 {
        return Err(AppError::BadRequest("model is required".into()));
    }
    validate_optional_prompt(metadata.prompt.as_deref())?;
    validate_hotwords(metadata.hotwords.as_deref())?;
    validate_temperature(metadata.temperature)
}

fn parse_temperature(value: &str) -> Result<f64, AppError> {
    let temperature = value
        .trim()
        .parse::<f64>()
        .map_err(|_| AppError::BadRequest("temperature must be a number from 0 to 1".into()))?;
    validate_temperature(Some(temperature))?;
    Ok(temperature)
}

fn validate_temperature(temperature: Option<f64>) -> Result<(), AppError> {
    if temperature.is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value)) {
        return Err(AppError::BadRequest(
            "temperature must be a number from 0 to 1".into(),
        ));
    }
    Ok(())
}

fn validate_optional_prompt(prompt: Option<&str>) -> Result<(), AppError> {
    if prompt.is_some_and(|value| value.len() > 32_000 || value.contains('\0')) {
        return Err(AppError::BadRequest("prompt contains invalid data".into()));
    }
    Ok(())
}

fn validate_hotwords(hotwords: Option<&[String]>) -> Result<(), AppError> {
    if hotwords.is_some_and(|values| {
        values.len() > MAX_HOTWORDS
            || values.iter().any(|value| {
                value.is_empty() || value.len() > MAX_HOTWORD_BYTES || value.contains('\0')
            })
    }) {
        return Err(AppError::BadRequest(
            "hotwords contains invalid data".into(),
        ));
    }
    Ok(())
}

fn pcm16_wav_duration(bytes: &[u8]) -> Result<Pcm16WavDuration, AppError> {
    if bytes.len() < 12 || &bytes[..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err(AppError::BadRequest(
            "file must be a PCM16 WAV file in ASR phase one".into(),
        ));
    }
    let riff_size = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if riff_size.checked_add(8) != Some(bytes.len()) {
        return Err(AppError::BadRequest("WAV RIFF length is invalid".into()));
    }
    let mut offset = 12_usize;
    let mut format = None;
    let mut data_bytes = None;
    while offset.saturating_add(8) <= bytes.len() {
        let id = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(
            bytes[offset + 4..offset + 8]
                .try_into()
                .map_err(|_| AppError::BadRequest("invalid WAV chunk".into()))?,
        ) as usize;
        let start = offset + 8;
        let end = start
            .checked_add(size)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| AppError::BadRequest("invalid WAV chunk length".into()))?;
        if id == b"fmt " {
            if size < 16 || format.is_some() {
                return Err(AppError::BadRequest("invalid WAV format chunk".into()));
            }
            let audio_format = u16::from_le_bytes(bytes[start..start + 2].try_into().unwrap());
            let channels = u16::from_le_bytes(bytes[start + 2..start + 4].try_into().unwrap());
            let sample_rate_hz =
                u32::from_le_bytes(bytes[start + 4..start + 8].try_into().unwrap());
            let byte_rate = u32::from_le_bytes(bytes[start + 8..start + 12].try_into().unwrap());
            let block_align = u16::from_le_bytes(bytes[start + 12..start + 14].try_into().unwrap());
            let bits_per_sample =
                u16::from_le_bytes(bytes[start + 14..start + 16].try_into().unwrap());
            let expected_align = channels.checked_mul(2).unwrap_or_default();
            let expected_rate = sample_rate_hz.checked_mul(u32::from(expected_align));
            if audio_format != 1
                || !(1..=8).contains(&channels)
                || sample_rate_hz == 0
                || sample_rate_hz > 384_000
                || bits_per_sample != 16
                || block_align != expected_align
                || expected_rate != Some(byte_rate)
            {
                return Err(AppError::BadRequest(
                    "file must use uncompressed PCM16 WAV audio".into(),
                ));
            }
            format = Some((channels, sample_rate_hz, block_align));
        } else if id == b"data" && data_bytes.replace(size as u64).is_some() {
            return Err(AppError::BadRequest(
                "WAV must contain exactly one audio data chunk".into(),
            ));
        }
        offset = end
            .checked_add(size & 1)
            .filter(|next| *next <= bytes.len())
            .ok_or_else(|| AppError::BadRequest("invalid WAV chunk padding".into()))?;
    }
    if offset != bytes.len() {
        return Err(AppError::BadRequest("invalid WAV trailing data".into()));
    }
    let (channels, sample_rate_hz, block_align) =
        format.ok_or_else(|| AppError::BadRequest("WAV format chunk is required".into()))?;
    let data_bytes = data_bytes
        .ok_or_else(|| AppError::BadRequest("WAV audio data chunk is required".into()))?;
    if data_bytes == 0 || data_bytes % u64::from(block_align) != 0 {
        return Err(AppError::BadRequest("WAV audio data is invalid".into()));
    }
    let frames = data_bytes / u64::from(block_align);
    let rate = u64::from(sample_rate_hz);
    let duration_ms = frames
        .checked_mul(1_000)
        .and_then(|value| value.checked_add(rate / 2))
        .map(|value| value / rate)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| AppError::BadRequest("WAV duration is too large".into()))?;
    let billed_seconds = frames
        .checked_add(rate - 1)
        .map(|value| value / rate)
        .and_then(|value| i64::try_from(value).ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| AppError::BadRequest("WAV duration is invalid".into()))?;
    Ok(Pcm16WavDuration {
        channels,
        sample_rate_hz,
        frames,
        duration_ms,
        billed_seconds,
    })
}

fn upstream_form(
    file: AudioFile,
    metadata: &RewrittenAudioMetadata,
    upstream_model: &str,
) -> Result<Form, AppError> {
    let length = file.bytes.len() as u64;
    let part = Part::stream_with_length(file.bytes, length)
        .file_name("audio.wav")
        .mime_str("audio/wav")
        .map_err(|_| AppError::internal("audio_upstream_form_1"))?;
    let mut form = Form::new()
        .part("file", part)
        .text("model", upstream_model.to_owned())
        .text(
            "response_format",
            metadata.response_format.as_str().to_owned(),
        );
    if let Some(prompt) = metadata.prompt.as_ref() {
        form = form.text("prompt", prompt.clone());
    }
    if let Some(hotwords) = metadata.hotwords.as_ref() {
        form = form.text(
            "hotwords",
            serde_json::to_string(hotwords)
                .map_err(|_| AppError::internal("audio_upstream_form_2"))?,
        );
    }
    if let Some(temperature) = metadata.temperature {
        form = form.text("temperature", temperature.to_string());
    }
    Ok(form)
}

fn audio_transport_failure() -> MediaAttemptTerminal {
    MediaAttemptTerminal::Failed {
        kind: crate::db::UpstreamFailureKind::Connection,
        reason: crate::metrics::UpstreamHealthReason::Connection,
        failure_stage: "transport",
    }
}

async fn read_audio_response_bounded(
    response: super::proxy::upstream_response::UpstreamResponse,
) -> Result<Bytes, MediaBodyReadError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_AUDIO_RESPONSE_BODY as u64)
    {
        return Err(MediaBodyReadError::TooLarge);
    }
    collect_bounded(response.bytes_stream(), MAX_AUDIO_RESPONSE_BODY).await
}

fn normalize_audio_response(
    bytes: &[u8],
    response_format: AudioResponseFormat,
    measured_duration_seconds: f64,
) -> Result<Value, AppError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| AppError::upstream("audio_upstream_response_must_be_json"))?;
    let object = value
        .as_object()
        .ok_or_else(|| AppError::upstream("audio_upstream_response_must_be_an_object"))?;
    let text = object
        .get("text")
        .and_then(Value::as_str)
        .filter(|value| value.len() <= MAX_AUDIO_RESPONSE_BODY)
        .ok_or_else(|| AppError::upstream("audio_upstream_response_text_is_missing"))?;
    if response_format == AudioResponseFormat::Json {
        return Ok(json!({"text": text}));
    }
    let mut verbose = serde_json::Map::new();
    verbose.insert("text".to_owned(), Value::String(text.to_owned()));
    for field in ["task", "language"] {
        if let Some(value) = object.get(field) {
            let value = value
                .as_str()
                .ok_or_else(|| AppError::upstream("audio_upstream_must_be_a_string"))?;
            verbose.insert(field.to_owned(), Value::String(value.to_owned()));
        }
    }
    let duration = match object.get("duration") {
        Some(value) => finite_non_negative(Some(value))?,
        None => measured_duration_seconds,
    };
    verbose.insert("duration".to_owned(), json!(duration));
    let mut segments = Vec::new();
    if let Some(upstream_segments) = object.get("segments") {
        let upstream_segments = upstream_segments
            .as_array()
            .ok_or_else(|| AppError::upstream("audio_upstream_segments_must_be_an_array"))?;
        if upstream_segments.len() > 100_000 {
            return Err(AppError::upstream_with(
                "upstream_unavailable",
                crate::error::ErrorFacts::new().stage("audio_normalize_audio_response"),
            ));
        }
        for segment in upstream_segments {
            let start = finite_non_negative(segment.get("start"))?;
            let end = finite_non_negative(segment.get("end"))?;
            let text = segment
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::upstream("audio_segment_text_is_missing"))?;
            if end < start {
                return Err(AppError::upstream_with(
                    "upstream_unavailable",
                    crate::error::ErrorFacts::new().stage("audio_normalize_audio_response"),
                ));
            }
            let segment = segment
                .as_object()
                .ok_or_else(|| AppError::upstream("audio_upstream_segment_must_be_an_object"))?;
            let mut normalized = serde_json::Map::new();
            for field in ["id", "seek"] {
                if let Some(value) = segment.get(field) {
                    value
                        .as_i64()
                        .filter(|value| *value >= 0)
                        .ok_or_else(|| AppError::upstream("audio_segment_is_invalid"))?;
                    normalized.insert(field.to_owned(), value.clone());
                }
            }
            normalized.insert("start".to_owned(), json!(start));
            normalized.insert("end".to_owned(), json!(end));
            normalized.insert("text".to_owned(), Value::String(text.to_owned()));
            if let Some(tokens) = segment.get("tokens") {
                let tokens = tokens
                    .as_array()
                    .filter(|tokens| tokens.len() <= 1_000_000)
                    .ok_or_else(|| AppError::upstream("audio_segment_tokens_are_invalid"))?;
                if tokens
                    .iter()
                    .any(|token| token.as_i64().filter(|value| *value >= 0).is_none())
                {
                    return Err(AppError::upstream_with(
                        "upstream_unavailable",
                        crate::error::ErrorFacts::new().stage("audio_normalize_audio_response"),
                    ));
                }
                normalized.insert("tokens".to_owned(), Value::Array(tokens.clone()));
            }
            for field in [
                "temperature",
                "avg_logprob",
                "compression_ratio",
                "no_speech_prob",
            ] {
                if let Some(value) = segment.get(field) {
                    value
                        .as_f64()
                        .filter(|value| value.is_finite())
                        .ok_or_else(|| AppError::upstream("audio_segment_is_invalid"))?;
                    normalized.insert(field.to_owned(), value.clone());
                }
            }
            segments.push(Value::Object(normalized));
        }
    }
    verbose.insert("segments".to_owned(), Value::Array(segments));
    if let Some(words) = object.get("words") {
        let words = words
            .as_array()
            .filter(|words| words.len() <= 1_000_000)
            .ok_or_else(|| AppError::upstream("audio_upstream_words_are_invalid"))?;
        let mut normalized_words = Vec::with_capacity(words.len());
        for word in words {
            let word = word
                .as_object()
                .ok_or_else(|| AppError::upstream("audio_upstream_word_is_invalid"))?;
            let text = word
                .get("word")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::upstream("audio_upstream_word_text_is_missing"))?;
            let start = finite_non_negative(word.get("start"))?;
            let end = finite_non_negative(word.get("end"))?;
            if end < start {
                return Err(AppError::upstream_with(
                    "upstream_unavailable",
                    crate::error::ErrorFacts::new().stage("audio_normalize_audio_response"),
                ));
            }
            normalized_words.push(json!({"word": text, "start": start, "end": end}));
        }
        verbose.insert("words".to_owned(), Value::Array(normalized_words));
    }
    Ok(Value::Object(verbose))
}

fn finite_non_negative(value: Option<&Value>) -> Result<f64, AppError> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| AppError::upstream("audio_segment_is_invalid"))
}

#[derive(Clone, Copy)]
enum AudioOutcome {
    Completed,
    Failed(&'static str),
    Rejected(StatusCode),
}

async fn finish_audio_request(
    state: &AppState,
    reservation: &crate::model::MeteredUsageReservation,
    request_id: Uuid,
    tenant_id: Uuid,
    audio: Pcm16WavDuration,
    started: Instant,
    outcome: AudioOutcome,
) -> Result<(), AppError> {
    let rejection;
    let (status, billed_seconds, error_code) = match outcome {
        AudioOutcome::Completed => (StatusCode::OK, audio.billed_seconds, None),
        AudioOutcome::Failed(code) => (StatusCode::BAD_GATEWAY, 0, Some(code)),
        AudioOutcome::Rejected(status) => {
            rejection = format!("http_{}", status.as_u16());
            (status, 0, Some(rejection.as_str()))
        }
    };
    // Financial completion is independent of object-store availability. The
    // owned writer/root resolver binds a completed raw response separately.
    let response_object = state.response_body_locator(request_id);
    let input = FinishMeteredSynchronousRequest {
        generation_duration_ms: Some(audio.duration_ms),
        request_id,
        tenant_id,
        reservation,
        unit_ceiling: audio.billed_seconds,
        billed_units: billed_seconds,
        status_code: i64::from(status.as_u16()),
        duration_ms: started.elapsed().as_millis().min(i64::MAX as u128) as i64,
        error_code,
        response_object: &response_object,
    };
    let result = state.db.finish_metered_synchronous_request(input).await;
    if matches!(outcome, AudioOutcome::Rejected(_)) {
        if !matches!(
            result,
            Ok(crate::db::FinishProxyRequestResult::Finished {
                cost_micros: 0,
                usage_invalid: false
            })
        ) {
            let receipt_id = state.pending_terminals.submit_audio_rejection(input);
            let error_category = result
                .as_ref()
                .err()
                .map_or("unconfirmed", |e| e.diagnostic_category());
            tracing::error!(%request_id, %receipt_id, %status, error_category,
                "audio rejection handed to terminal journal for reconciliation");
        }
        // Never replace an observed HTTP rejection with a local SQL error.
        return Ok(());
    }
    result.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, extract::FromRequest, http::Request};
    use rust_decimal::Decimal;
    use tower::ServiceExt;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    fn wav(sample_rate: u32, channels: u16, frames: u32) -> Vec<u8> {
        let data_size = frames * u32::from(channels) * 2;
        let mut value = Vec::with_capacity(44 + data_size as usize);
        value.extend_from_slice(b"RIFF");
        value.extend_from_slice(&(36 + data_size).to_le_bytes());
        value.extend_from_slice(b"WAVEfmt ");
        value.extend_from_slice(&16_u32.to_le_bytes());
        value.extend_from_slice(&1_u16.to_le_bytes());
        value.extend_from_slice(&channels.to_le_bytes());
        value.extend_from_slice(&sample_rate.to_le_bytes());
        value.extend_from_slice(&(sample_rate * u32::from(channels) * 2).to_le_bytes());
        value.extend_from_slice(&(channels * 2).to_le_bytes());
        value.extend_from_slice(&16_u16.to_le_bytes());
        value.extend_from_slice(b"data");
        value.extend_from_slice(&data_size.to_le_bytes());
        value.resize(44 + data_size as usize, 0);
        value
    }

    fn multipart_body(model: &str, wav: &[u8]) -> (String, Vec<u8>) {
        let boundary = "mtc-audio-test-boundary";
        let mut body = Vec::new();
        for value in [
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{model}\r\n"
            ),
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"response_format\"\r\n\r\nverbose_json\r\n"
            ),
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nsensitive prompt\r\n"
            ),
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"hotwords\"\r\n\r\n[\"private-name\"]\r\n"
            ),
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"temperature\"\r\n\r\n0.3\r\n"
            ),
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"sample.wav\"\r\nContent-Type: audio/wav\r\n\r\n"
            ),
        ] {
            body.extend_from_slice(value.as_bytes());
        }
        body.extend_from_slice(wav);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        (boundary.to_owned(), body)
    }

    #[test]
    fn pcm16_wav_duration_preserves_milliseconds_and_bills_whole_seconds() {
        let duration = pcm16_wav_duration(&wav(16_000, 1, 24_001)).unwrap();
        assert_eq!(duration.duration_ms, 1_500);
        assert_eq!(duration.billed_seconds, 2);
        assert_eq!(duration.sample_rate_hz, 16_000);
    }

    #[test]
    fn response_formats_are_normalized_without_requiring_upstream_duration() {
        assert_eq!(
            normalize_audio_response(br#"{"text":"hello"}"#, AudioResponseFormat::Json, 1.5,)
                .unwrap(),
            json!({"text":"hello"})
        );
        assert_eq!(
            normalize_audio_response(
                br#"{"text":"hello","segments":[{"id":1,"start":0,"end":1.4,"text":"hello"}]}"#,
                AudioResponseFormat::VerboseJson,
                1.5,
            )
            .unwrap(),
            json!({"text":"hello","duration":1.5,"segments":[{"id":1,"start":0.0,"end":1.4,"text":"hello"}]})
        );
    }

    #[test]
    fn temperature_is_strictly_bounded_before_upstream_dispatch() {
        assert_eq!(parse_temperature("0.3").unwrap(), 0.3);
        for invalid in ["-0.1", "1.1", "NaN", "inf", "not-a-number"] {
            assert!(parse_temperature(invalid).is_err(), "accepted {invalid}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn upstream_body_reader_waits_for_audio_after_ten_minutes() {
        let stream = futures_util::stream::once(async {
            tokio::time::sleep(Duration::from_secs(11 * 60)).await;
            Ok::<_, std::io::Error>(Bytes::from_static(br#"{"text":"complete"}"#))
        });
        let body = collect_bounded(stream, MAX_AUDIO_RESPONSE_BODY)
            .await
            .unwrap();
        assert_eq!(body, br#"{"text":"complete"}"#[..]);
    }

    const TEST_TENANT: &str = "audio-transcription-test";
    const TEST_MODEL: &str = "local-asr-test";

    async fn transcription_fixture(
        endpoint: &str,
    ) -> (AppState, tempfile::TempDir, crate::model::IssuedKey) {
        let (state, directory) = crate::api::tests::test_state().await;
        let tenant = TEST_TENANT;
        let model = TEST_MODEL;
        let account = state
            .db
            .create_upstream_account(
                CreateUpstreamAccountInput {
                    tenant_external_id: tenant.to_owned(),
                    name: "local-asr".to_owned(),
                    driver: "http-json".to_owned(),
                    config: json!({"base_url":endpoint,"network_scope":"private"}),
                    credential: UpstreamCredential::None,
                    oauth_session_id: None,
                    oauth_driver: None,
                    oauth_refresh_url: None,
                },
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        let route = state
            .db
            .create_model_route(CreateModelRouteInput {
                tenant_external_id: tenant.to_owned(),
                public_model: model.to_owned(),
                upstream_account_id: account.id,
                upstream_model: "asr-upstream".to_owned(),
                protocol: AUDIO_PROTOCOL.to_owned(),
                priority: 0,
            })
            .await
            .unwrap();
        let issued = state
            .db
            .create_key_with_routing(
                CreateKeyInput {
                    tenant_external_id: tenant.to_owned(),
                    principal_external_id: "member".to_owned(),
                    alias: "audio".to_owned(),
                    currency: "USD".to_owned(),
                    policy: KeyPolicy {
                        tokens_per_minute: Some(1),
                        max_concurrency: Some(1),
                        ..KeyPolicy::default()
                    },
                    initial_balance: Decimal::TEN,
                    idempotency_key: None,
                },
                &[route.id],
                &[],
                state.config.key_pepper.as_bytes(),
            )
            .await
            .unwrap();
        state
            .db
            .upsert_generation_price(model, "USD", "second", Decimal::new(25, 2))
            .await
            .unwrap();
        (state, directory, issued)
    }

    fn transcription_request(credential: &str, audio: &[u8]) -> (Request<Body>, Bytes) {
        let (boundary, multipart) = multipart_body(TEST_MODEL, audio);
        let multipart = Bytes::from(multipart);
        let request = Request::post("/v1/audio/transcriptions")
            .header(header::AUTHORIZATION, format!("Bearer {credential}"))
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(multipart.clone()))
            .unwrap();
        (request, multipart)
    }

    async fn archived_transcription(
        state: &AppState,
        key_id: Uuid,
        request_id: Uuid,
    ) -> crate::model::RequestArchiveRefs {
        // Capture and financial recovery are independent. Neither drain alone
        // proves a terminal: the caller still checks this exact request.
        let ((), terminal) = tokio::join!(
            state.persistence.drain_for_test(),
            tokio::time::timeout(Duration::from_secs(15), state.pending_terminals.drain()),
        );
        terminal.expect("audio terminal recovery did not drain");
        let _writers = tokio::time::timeout(
            Duration::from_secs(5),
            state
                .proxy_archive_stream_permits
                .acquire_many(crate::PROXY_ARCHIVE_STREAM_CONCURRENCY as u32),
        )
        .await
        .unwrap()
        .unwrap();
        let refs = state
            .db
            .request_archive_refs(key_id, request_id)
            .await
            .unwrap();
        assert!(refs.view.completed_at.is_some());
        refs
    }

    #[tokio::test]
    async fn transcription_relays_and_archives_http_rejections_without_billing() {
        for (status, content_type, original) in [
            (
                429_u16,
                "application/json",
                br#"{ "error": {"type":"usage_limit_reached","message":"quota"} }"#.to_vec(),
            ),
            (
                403,
                "application/json",
                br#"{"error":{"code":"misalignment_policy_violation","message":"policy"}}"#
                    .to_vec(),
            ),
            (503, "application/octet-stream", vec![0xff; 32 * 1024]),
        ] {
            let upstream = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/audio/transcriptions"))
                .respond_with(
                    ResponseTemplate::new(status)
                        .set_body_raw(original.clone(), content_type)
                        .insert_header("retry-after", "7")
                        .insert_header("retry-after-ms", "7000")
                        .insert_header("x-should-retry", "true")
                        .insert_header("x-mtc-request-id", "supplier-id")
                        .insert_header("set-cookie", "private=fixture"),
                )
                .expect(1)
                .mount(&upstream)
                .await;
            let (state, _directory, issued) = transcription_fixture(&upstream.uri()).await;
            let (request, _) = transcription_request(&issued.key, &wav(16_000, 1, 24_001));
            let response = router_for_role(state.clone(), RuntimeRole::Gateway)
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), status);
            let headers = response.headers();
            let request_id = headers[REQUEST_ID_HEADER]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(headers[header::CONTENT_TYPE], content_type);
            assert_eq!(headers[header::RETRY_AFTER], "7");
            assert_eq!(headers["retry-after-ms"], "7000");
            assert_eq!(headers["x-should-retry"], "true");
            assert!(!headers.contains_key(header::SET_COOKIE));
            let delivered = axum::body::to_bytes(response.into_body(), original.len())
                .await
                .unwrap();
            assert_eq!(delivered.as_ref(), original.as_slice());

            let refs = archived_transcription(&state, issued.key_id, request_id).await;
            assert_eq!(refs.view.status_code, Some(i64::from(status)));
            assert_eq!(refs.view.error_code, Some(format!("http_{status}")));
            assert_eq!(refs.view.usage.generation.unwrap().billed_units, Some(0));
            assert_eq!(refs.view.cost, "0");
            let archived = state
                .archive
                .get(refs.response_object.as_deref().unwrap())
                .await
                .unwrap();
            assert_eq!(archived.as_ref(), original.as_slice());
            let key = state
                .db
                .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
                .await
                .unwrap();
            assert_eq!(
                state.db.key_view(&key).await.unwrap().available_balance,
                "10"
            );
            upstream.verify().await;
        }
    }

    #[tokio::test]
    async fn audio_rejection_recovers_rolled_back_zero_charge_and_reconciles_lost_ack() {
        check_audio_rejection_recovery(false).await;
    }

    #[test]
    fn audio_rejection_journal_only_accepts_final_non_success_statuses() {
        for code in [101, 199, 200, 299, 600, 999] {
            assert!(!is_audio_rejection_status(code));
        }
        for code in [300, 403, 504, 599] {
            assert!(is_audio_rejection_status(code));
        }
    }

    #[tokio::test]
    async fn audio_rejection_retains_conflict_when_orphan_expiry_wins() {
        check_audio_rejection_recovery(true).await;
    }

    async fn check_audio_rejection_recovery(expire: bool) {
        let upstream = MockServer::start().await;
        let original = br#"{"error":{"message":"policy"}}"#;
        Mock::given(method("POST"))
            .and(path("/v1/audio/transcriptions"))
            .respond_with(
                ResponseTemplate::new(403).set_body_raw(original.to_vec(), "application/json"),
            )
            .expect(1)
            .mount(&upstream)
            .await;
        let (state, _directory, issued) = transcription_fixture(&upstream.uri()).await;
        let pool = sqlx::AnyPool::connect(&state.config.database_url)
            .await
            .unwrap();
        // The reservation and ledger have been updated in this transaction.
        // Abort the terminal CAS, not the upstream call or archive writer.
        sqlx::query(
            "CREATE TRIGGER fail_audio_terminal BEFORE UPDATE OF completed_at ON request_records
             WHEN NEW.completed_at IS NOT NULL AND NEW.status_code=403
             BEGIN SELECT RAISE(ABORT, 'audio terminal unavailable'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        // The trigger blocks every 403 settlement until DROP. The journal's
        // writer permit must stay available to publish the durable receipt.
        let (request, _) = transcription_request(&issued.key, &wav(16_000, 1, 24_001));
        let response = router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let id: Uuid = response.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            axum::body::to_bytes(response.into_body(), original.len())
                .await
                .unwrap()
                .as_ref(),
            original
        );

        // Read the compact receipt actually published, not the in-memory entry.
        let receipt: serde_json::Value = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(entry) = state.pending_terminals.receipt_jsons_for_test().first()
                    && let Some(receipt_id) = entry["receipt_id"].as_str()
                {
                    let file = state
                        .pending_terminals
                        .directory_for_test()
                        .join(format!("{receipt_id}.json"));
                    if let Ok(bytes) = tokio::fs::read(file).await {
                        break serde_json::from_slice(&bytes).unwrap();
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("durable rejection receipt");
        assert_eq!(receipt["request_id"], id.to_string());
        assert_eq!(receipt["status_code"], 403);
        assert_eq!(receipt["audio_rejection"]["unit_ceiling"], 2);
        assert_eq!(receipt["audio_rejection"]["billed_units"], 0);
        let reservation = receipt["reservation"]["id"].as_str().unwrap();
        let pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM request_records r JOIN usage_reservations u ON u.id=r.reservation_id
             WHERE r.id=$1 AND u.id=$2 AND r.completed_at IS NULL AND u.status='reserved'
               AND NOT EXISTS (SELECT 1 FROM ledger_entries WHERE source=u.id)",
        )
        .bind(id.to_string())
        .bind(reservation)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(pending, 1);
        if expire {
            // Keep the 403 fault active so the real orphan writer wins.
            let aged = sqlx::query(
                "UPDATE usage_reservations SET created_at=created_at-31*60*1000
                 WHERE id=$1 AND status='reserved'",
            )
            .bind(reservation)
            .execute(&pool)
            .await
            .unwrap();
            assert_eq!(aged.rows_affected(), 1);
            assert_eq!(state.db.release_orphaned_reservations(1).await.unwrap(), 1);
        }
        sqlx::query("DROP TRIGGER fail_audio_terminal")
            .execute(&pool)
            .await
            .unwrap();
        let refs = archived_transcription(&state, issued.key_id, id).await;
        let (status, code) = if expire {
            (504, "request_expired")
        } else {
            (403, "http_403")
        };
        assert_eq!(refs.view.status_code, Some(status));
        assert_eq!(refs.view.error_code.as_deref(), Some(code));
        assert_eq!(refs.view.usage.generation.unwrap().billed_units, Some(0));
        assert_eq!(refs.view.cost, "0");
        assert_eq!(
            state
                .archive
                .get(refs.response_object.as_deref().unwrap())
                .await
                .unwrap()
                .as_ref(),
            original
        );

        // A crash after COMMIT can leave this exact pre-ACK receipt behind.
        let ledger = || {
            sqlx::query_as::<_, (String, i64, String, i64)>(
                "SELECT e.id, e.amount_micros, u.status, u.actual_micros
                 FROM ledger_entries e JOIN usage_reservations u ON u.id=e.source
                 WHERE u.id=$1 AND e.kind='usage'",
            )
            .bind(reservation)
            .fetch_all(&pool)
        };
        let before = ledger().await.unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(
            (before[0].1, before[0].2.as_str(), before[0].3),
            (0, "settled", 0)
        );
        if expire {
            let receipt_id = receipt["receipt_id"].as_str().unwrap().parse().unwrap();
            assert!(
                state
                    .pending_terminals
                    .requires_arbitration_for_test(receipt_id)
            );
            assert!(
                state
                    .pending_terminals
                    .contains_receipt_for_test(receipt_id)
            );
        }
        assert_eq!(
            state
                .pending_terminals
                .recover_snapshot_for_test(&state.db, receipt.clone())
                .await,
            !expire
        );
        let mut changed = receipt.clone();
        changed["audio_rejection"]["unit_ceiling"] = json!(3);
        assert!(
            !state
                .pending_terminals
                .recover_snapshot_for_test(&state.db, changed)
                .await
        );
        assert_eq!(ledger().await.unwrap(), before);
        let key = state
            .db
            .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(
            state.db.key_view(&key).await.unwrap().available_balance,
            "10"
        );
        upstream.verify().await;
    }

    #[tokio::test]
    async fn transcription_routes_bills_measured_wav_seconds_and_archives_full_original_bodies() {
        let upstream = MockServer::start().await;
        let original_response = serde_json::to_vec(&json!({
            "text":"sensitive transcript",
            "duration":999,
            "task":"transcribe",
            "language":"en",
            "segments":[{
                "id":9,"seek":12,"start":0,"end":1.4,"text":"sensitive transcript",
                "tokens":[1,2],"temperature":0.2,"avg_logprob":-0.3,
                "compression_ratio":1.1,"no_speech_prob":0.01
            }],
            "words":[{"word":"sensitive","start":0,"end":0.7}]
        }))
        .unwrap();
        Mock::given(method("POST"))
            .and(path("/v1/audio/transcriptions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(original_response.clone(), "application/json"),
            )
            .expect(1)
            .mount(&upstream)
            .await;
        let (state, _directory, issued) = transcription_fixture(&upstream.uri()).await;
        let tenant = TEST_TENANT;
        let model = TEST_MODEL;
        let audio = wav(16_000, 1, 24_001);
        let (request, multipart) = transcription_request(&issued.key, &audio);
        let response = router_for_role(state.clone(), RuntimeRole::Gateway)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let request_id: Uuid = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let response_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), MAX_AUDIO_RESPONSE_BODY)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(response_body["text"], "sensitive transcript");
        assert_eq!(response_body["duration"], 999.0);
        assert_eq!(response_body["task"], "transcribe");
        assert_eq!(response_body["language"], "en");
        assert_eq!(
            response_body["segments"][0],
            json!({
                "id":9,"seek":12,"start":0.0,"end":1.4,"text":"sensitive transcript",
                "tokens":[1,2],"temperature":0.2,"avg_logprob":-0.3,
                "compression_ratio":1.1,"no_speech_prob":0.01
            })
        );
        assert_eq!(
            response_body["words"][0],
            json!({"word":"sensitive","start":0.0,"end":0.7})
        );
        let requests = upstream.received_requests().await.unwrap();
        assert!(
            requests[0]
                .body
                .windows(b"asr-upstream".len())
                .any(|window| window == b"asr-upstream")
        );
        assert!(
            requests[0]
                .body
                .windows(b"name=\"temperature\"".len())
                .any(|window| window == b"name=\"temperature\"")
        );
        assert!(
            requests[0]
                .body
                .windows(b"0.3".len())
                .any(|window| window == b"0.3")
        );
        let sent = requests.into_iter().next().unwrap();
        assert_eq!(
            sent.headers[header::CONTENT_LENGTH],
            sent.body.len().to_string()
        );
        let request = Request::post("/v1/audio/transcriptions")
            .header(header::CONTENT_TYPE, &sent.headers[header::CONTENT_TYPE])
            .body(Body::from(sent.body))
            .unwrap();
        let mut fields = Multipart::from_request(request, &()).await.unwrap();
        let mut files = 0;
        while let Some(field) = fields.next_field().await.unwrap() {
            if field.name() == Some("file") {
                files += 1;
                assert_eq!(field.file_name(), Some("audio.wav"));
                assert_eq!(field.content_type(), Some("audio/wav"));
                assert_eq!(field.bytes().await.unwrap().as_ref(), audio.as_slice());
            }
        }
        assert_eq!(files, 1);

        let refs = archived_transcription(&state, issued.key_id, request_id).await;
        assert_eq!(refs.view.protocol, AUDIO_AUDIT_PROTOCOL);
        assert_eq!(refs.view.generation_duration_ms, Some(1_500));
        assert_eq!(refs.view.input_tokens, 0);
        assert_eq!(refs.view.output_tokens, 0);
        assert!(refs.view.usage.tokens.is_none());
        assert_eq!(
            refs.view.usage.generation.as_ref().unwrap().billed_units,
            Some(2)
        );
        assert_eq!(
            refs.view.archive_state,
            crate::model::RequestArchiveState::Bound
        );
        let authenticated = state
            .db
            .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        let session = state
            .db
            .logical_session_detail(
                authenticated.tenant_id,
                issued.key_id,
                &format!("unlinked:{}", issued.key_id),
                crate::db::ConversationDetailFilter {
                    limit: 10,
                    before_created_at: None,
                    before_request_id: None,
                },
            )
            .await
            .unwrap();
        let session_request = session
            .requests
            .iter()
            .find(|entry| entry.request.request_id == request_id)
            .unwrap();
        assert_eq!(session_request.request.input_tokens, 0);
        assert_eq!(session_request.request.output_tokens, 0);
        assert!(session_request.request.usage.tokens.is_none());
        assert_eq!(
            session_request
                .request
                .usage
                .generation
                .as_ref()
                .unwrap()
                .billed_units,
            Some(2)
        );
        assert_eq!(
            session_request
                .request
                .usage
                .generation
                .as_ref()
                .unwrap()
                .billing_unit
                .as_deref(),
            Some("second")
        );
        assert!(refs.request_object.starts_with("tenants/"));
        assert_eq!(
            state
                .archive
                .get(&refs.request_object)
                .await
                .unwrap()
                .as_ref(),
            multipart.as_ref()
        );
        assert_eq!(
            state
                .archive
                .get(refs.response_object.as_deref().unwrap())
                .await
                .unwrap()
                .as_ref(),
            original_response.as_slice()
        );
        assert!(!refs.request_object.contains("sensitive prompt"));
        assert!(!refs.request_object.contains("private-name"));
        assert!(
            !refs
                .response_object
                .unwrap()
                .contains("sensitive transcript")
        );
        assert_eq!(
            state
                .db
                .key_view(&authenticated)
                .await
                .unwrap()
                .available_balance,
            "9.5"
        );
        assert_eq!(
            state
                .db
                .key_limit_snapshot(issued.key_id)
                .await
                .unwrap()
                .tpm
                .used,
            0,
            "audio seconds must not enter the token rate window"
        );
        let from = unix_millis().saturating_sub(3_600_000);
        let to = unix_millis().saturating_add(3_600_000);
        let analysis = state
            .db
            .operator_usage_analysis(
                tenant,
                crate::db::UsageAnalysisFilter {
                    from_created_at: Some(from),
                    to_created_at: Some(to),
                    granularity: Some("hour".to_owned()),
                    protocol: Some(AUDIO_AUDIT_PROTOCOL.to_owned()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(analysis.summary.input_tokens, 0);
        assert_eq!(analysis.summary.output_tokens, 0);
        assert_eq!(analysis.summary.generation_units, 2);
        assert_eq!(analysis.by_session.len(), 1);
        assert_eq!(analysis.by_session[0].metrics.input_tokens, 0);
        assert_eq!(analysis.by_session[0].metrics.output_tokens, 0);
        assert_eq!(analysis.by_session[0].metrics.generation_units, 2);
        assert_eq!(analysis.generation_units_by_modality.len(), 1);
        assert_eq!(analysis.generation_units_by_modality[0].modality, "audio");
        assert_eq!(analysis.generation_units_by_modality[0].units, 2);
        assert_eq!(analysis.generation_units_by_billing_unit.len(), 1);
        assert_eq!(
            analysis.generation_units_by_billing_unit[0].billing_unit,
            "second"
        );
        assert_eq!(analysis.generation_units_by_billing_unit[0].units, 2);

        let stats_filter = crate::db::StatsFilter {
            from_created_at: Some(from),
            to_created_at: Some(to),
            protocol: Some(AUDIO_AUDIT_PROTOCOL.to_owned()),
            ..Default::default()
        };
        let stats = state
            .db
            .operator_stats_filtered(tenant, stats_filter.clone())
            .await
            .unwrap();
        assert_eq!(stats.summary.input_tokens, 0);
        assert_eq!(stats.summary.output_tokens, 0);
        let pricing = state
            .db
            .pricing_model_usage(Some(tenant), stats_filter)
            .await
            .unwrap();
        assert_eq!(pricing, vec![(model.to_owned(), 1, 0, 0)]);
    }

    #[tokio::test]
    async fn client_cancellation_does_not_abandon_the_admitted_audio_lifecycle() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (admitted, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/v1/audio/transcriptions",
            axum::routing::post(move |_: bytes::Bytes| async move {
                let (release, cancelled) = tokio::sync::oneshot::channel::<()>();
                admitted.send(release).unwrap();
                cancelled.await.unwrap();
                axum::Json(json!({"text":"completed after disconnect"}))
            }),
        );
        let upstream = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (state, _directory, issued) = transcription_fixture(&endpoint).await;
        let (request, _) = transcription_request(&issued.key, &wav(16_000, 1, 24_001));
        let mut task =
            tokio::spawn(router_for_role(state.clone(), RuntimeRole::Gateway).oneshot(request));

        let release = tokio::select! {
            signal = requests.recv() => signal.expect("audio upstream stopped before admission"),
            result = &mut task => panic!("audio request returned before release: {}", result.unwrap().unwrap().status()),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("audio request did not reach the gated upstream"),
        };
        assert_eq!(
            state
                .db
                .key_limit_snapshot(issued.key_id)
                .await
                .unwrap()
                .concurrency
                .active,
            1
        );
        assert_eq!(state.image_response_permits.available_permits(), 1);
        assert!(state.proxy_memory_budget.snapshot().0 > 0);

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();

        let permits = tokio::time::timeout(
            Duration::from_secs(15),
            state.image_response_permits.acquire_many(2),
        )
        .await
        .expect("detached audio lifecycle retained media permits")
        .unwrap();
        drop(permits);
        assert_eq!(state.image_response_permits.available_permits(), 2);
        // Request capture also owns the upload memory independently of media admission.
        state.persistence.drain_for_test().await;
        assert_eq!(state.proxy_memory_budget.snapshot().0, 0);
        assert!(requests.try_recv().is_err(), "duplicate audio request");
        upstream.abort();
        let snapshot = state.db.key_limit_snapshot(issued.key_id).await.unwrap();
        assert_eq!(snapshot.concurrency.active, 0);
        assert_eq!(snapshot.concurrency.remaining, Some(1));
        let authenticated = state
            .db
            .authenticate_key(&issued.key, state.config.key_pepper.as_bytes())
            .await
            .unwrap();
        assert_eq!(
            state
                .db
                .key_view(&authenticated)
                .await
                .unwrap()
                .available_balance,
            "9.5"
        );
    }
}
