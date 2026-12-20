use std::{
    error::Error as _,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::header,
};
use futures_util::StreamExt;

pub(crate) mod capture_json;
pub(crate) mod carrier;
pub(crate) mod memory;
pub(crate) mod normalized_encoding;
pub(crate) mod request_spool;
pub(crate) mod unique_json;

#[derive(Clone)]
pub(crate) struct RawAudioRequestBody(pub(crate) bytes::Bytes);

#[cfg(test)]
mod body_read_classification_tests;
#[cfg(test)]
mod metered_tests;

#[cfg(test)]
mod archive_source_tests;

pub(crate) struct GatewayBodyReadActivity {
    active: Arc<AtomicUsize>,
}

impl GatewayBodyReadActivity {
    pub(crate) fn start(active: Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::AcqRel);
        Self { active }
    }
}

impl Drop for GatewayBodyReadActivity {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

const MAX_DEFAULT_BODY: usize = 4 * 1024 * 1024;
const MAX_IMAGE_BODY: usize = 16 * 1024 * 1024;
pub(crate) const GATEWAY_BODY_ROUTE_CLASS_COUNT: usize = 4;
pub(crate) const GATEWAY_BODY_REJECTION_REASON_COUNT: usize = 4;

/// Fixed route classes prevent request paths from becoming metric labels.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GatewayBodyRouteClass {
    Default,
    Responses,
    Images,
    Other,
}

impl GatewayBodyRouteClass {
    pub(crate) const ALL: [Self; GATEWAY_BODY_ROUTE_CLASS_COUNT] =
        [Self::Default, Self::Responses, Self::Images, Self::Other];

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Default => 0,
            Self::Responses => 1,
            Self::Images => 2,
            Self::Other => 3,
        }
    }

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Responses => "responses",
            Self::Images => "images",
            Self::Other => "other",
        }
    }
}

/// Rejection causes are intentionally fixed and contain no request content.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GatewayBodyRejectionReason {
    DeclaredContentLengthExceedsLimit,
    BodyReadRejected,
    CapacityExhausted,
    BodyLimitExceeded,
}

impl GatewayBodyRejectionReason {
    pub(crate) const ALL: [Self; GATEWAY_BODY_REJECTION_REASON_COUNT] = [
        Self::DeclaredContentLengthExceedsLimit,
        Self::BodyReadRejected,
        Self::CapacityExhausted,
        Self::BodyLimitExceeded,
    ];

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::DeclaredContentLengthExceedsLimit => 0,
            Self::BodyReadRejected => 1,
            Self::CapacityExhausted => 2,
            Self::BodyLimitExceeded => 3,
        }
    }

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::DeclaredContentLengthExceedsLimit => "declared_content_length_exceeds_limit",
            Self::BodyReadRejected => "body_read_rejected",
            Self::CapacityExhausted => "capacity_exhausted",
            Self::BodyLimitExceeded => "body_limit_exceeded",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GatewayBodyRejection {
    pub(crate) route_class: GatewayBodyRouteClass,
    pub(crate) declared_content_length: Option<u64>,
    pub(crate) limit_bytes: usize,
    pub(crate) reason: GatewayBodyRejectionReason,
}

/// Process-local counters rendered through `/metrics` with only fixed labels.
pub(crate) struct GatewayBodyRejectionMetrics {
    values: [[AtomicU64; GATEWAY_BODY_REJECTION_REASON_COUNT]; GATEWAY_BODY_ROUTE_CLASS_COUNT],
}

impl Default for GatewayBodyRejectionMetrics {
    fn default() -> Self {
        Self {
            values: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
        }
    }
}

impl GatewayBodyRejectionMetrics {
    pub(crate) fn observe(&self, rejection: GatewayBodyRejection) {
        self.values[rejection.route_class.index()][rejection.reason.index()]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(
        &self,
    ) -> [[u64; GATEWAY_BODY_REJECTION_REASON_COUNT]; GATEWAY_BODY_ROUTE_CLASS_COUNT] {
        std::array::from_fn(|route| {
            std::array::from_fn(|reason| self.values[route][reason].load(Ordering::Relaxed))
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GatewayBodyAdmissionError {
    CapacityExhausted,
    RequestSpoolUnavailable,
    UnsupportedEncoding,
    Timeout,
    Rejected(GatewayBodyRejection),
}

#[cfg(test)]
pub(crate) async fn admit_gateway_request_body(
    request: Request,
    permits: Arc<tokio::sync::Semaphore>,
    responses_permits: Arc<tokio::sync::Semaphore>,
    responses_maximum: usize,
) -> Result<Request, GatewayBodyAdmissionError> {
    let request_spool = request_spool::RequestSpoolAdmission::new(std::env::temp_dir());
    admit_gateway_request_body_with_memory(
        request,
        permits,
        responses_permits,
        responses_maximum,
        crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
        None,
        &request_spool,
    )
    .await
}

// Keep the independent admission limits explicit at this middleware boundary;
// grouping them would obscure which process-wide budget each argument controls.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn admit_gateway_request_body_with_memory(
    request: Request,
    permits: Arc<tokio::sync::Semaphore>,
    _responses_permits: Arc<tokio::sync::Semaphore>,
    _legacy_responses_maximum: usize,
    audio_maximum: usize,
    memory_budget: Option<&memory::ProxyMemoryBudget>,
    request_spool: &request_spool::RequestSpoolAdmission,
) -> Result<Request, GatewayBodyAdmissionError> {
    // This guard is intentionally local to buffering. Downstream parsing,
    // routing, proxying and response streaming have their own limits, so a
    // slow lifecycle cannot turn this high-cardinality body-read admission
    // into a fixed low global request cap.
    let (maximum, route_class) = gateway_body_limit(request.uri().path(), audio_maximum);
    let reservation = memory_budget
        .filter(|_| uses_proxy_memory_budget(request.uri().path()))
        .map(memory::ProxyMemoryBudget::reservation);
    let byte_metered = matches!(
        route_class,
        GatewayBodyRouteClass::Default | GatewayBodyRouteClass::Responses
    ) && reservation.is_some();
    let _body_read_permit = if byte_metered {
        None
    } else {
        Some(
            permits
                .try_acquire_owned()
                .map_err(|_| GatewayBodyAdmissionError::CapacityExhausted)?,
        )
    };
    admit_request_body_for_route(
        request,
        None,
        maximum,
        route_class,
        reservation,
        Some(request_spool),
    )
    .await
}

fn uses_proxy_memory_budget(path: &str) -> bool {
    matches!(
        path,
        "/v1/responses"
            | "/v1/responses/compact"
            | "/v1/chat/completions"
            | "/v1/alpha/search"
            | "/v1/embeddings"
            | "/v1/messages"
            | "/v1/messages/count_tokens"
            | "/v1/audio/transcriptions"
    )
}

pub(crate) async fn admit_request_body(
    request: Request,
    deadline: Duration,
    maximum: usize,
    reservation: Option<Arc<memory::ProxyMemoryReservation>>,
) -> Result<Request, GatewayBodyAdmissionError> {
    admit_request_body_for_route(
        request,
        Some(deadline),
        maximum,
        GatewayBodyRouteClass::Other,
        reservation,
        None,
    )
    .await
}

// Inference uploads can contain an entire conversation. Wait for completion or
// cancellation regardless of elapsed time; only explicit control/webhook readers
// impose a deadline. Dropping this future still drops all body/spool guards.
// Construct only one copy of F. An async wrapper would also reserve its
// unpolled argument slot alongside the active timeout/capture state.
fn read_with_deadline<F: std::future::Future>(
    deadline: Option<Duration>,
    read: F,
) -> impl std::future::Future<Output = Result<F::Output, GatewayBodyAdmissionError>> {
    use futures_util::{FutureExt, future::Either};

    match deadline {
        Some(deadline) => Either::Left(
            tokio::time::timeout(deadline, read)
                .map(|result| result.map_err(|_| GatewayBodyAdmissionError::Timeout)),
        ),
        None => Either::Right(read.map(Ok)),
    }
}

async fn admit_request_body_for_route(
    request: Request,
    deadline: Option<Duration>,
    maximum: usize,
    route_class: GatewayBodyRouteClass,
    reservation: Option<Arc<memory::ProxyMemoryReservation>>,
    request_spool: Option<&request_spool::RequestSpoolAdmission>,
) -> Result<Request, GatewayBodyAdmissionError> {
    let source_backed = matches!(
        request.uri().path(),
        "/v1/chat/completions"
            | "/v1/messages"
            | "/v1/messages/count_tokens"
            | "/v1/alpha/search"
            | "/v1/embeddings"
    );
    // Request transport needs a correct replay, not a healthy archive service.
    // Missing shared admission falls back to an owned local carrier.
    let local_admission;
    let request_spool = match request_spool {
        Some(admission) => admission,
        None => {
            local_admission = request_spool::RequestSpoolAdmission::new(
                std::env::temp_dir().join("memeloop-token-center-request-spool"),
            );
            &local_admission
        }
    };
    let maximum = if source_backed { usize::MAX } else { maximum };
    let declared_content_length = declared_content_length(request.headers());
    if request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > u64::try_from(maximum).unwrap_or(u64::MAX))
    {
        return Err(rejected_body(
            route_class,
            declared_content_length,
            maximum,
            GatewayBodyRejectionReason::DeclaredContentLengthExceedsLimit,
        ));
    }
    let (mut parts, body) = request.into_parts();
    if parts
        .headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|value| !value.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(GatewayBodyAdmissionError::UnsupportedEncoding);
    }
    if route_class == GatewayBodyRouteClass::Responses || source_backed {
        let read_maximum = declared_content_length
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(maximum)
            .min(maximum);
        let declared_content_length_usize =
            declared_content_length.and_then(|length| usize::try_from(length).ok());
        let body_key = parts
            .extensions
            .get::<request_spool::RequestBodyObjectKey>()
            .map(|key| key.0.as_str());
        let spool = read_with_deadline(
            deadline,
            request_spool.capture_with_memory(
                body,
                read_maximum,
                declared_content_length_usize,
                reservation.as_ref(),
                std::mem::size_of_val(&parts)
                    .saturating_add(parts.uri.to_string().len())
                    .saturating_add(parts.headers.iter().fold(0usize, |bytes, (name, value)| {
                        bytes
                            .saturating_add(std::mem::size_of::<(
                                axum::http::HeaderName,
                                axum::http::HeaderValue,
                            )>())
                            .saturating_add(name.as_str().len())
                            .saturating_add(value.as_bytes().len())
                    })),
                body_key,
            ),
        )
        .await?
        .map_err(|error| match error {
            request_spool::RequestSpoolCaptureError::Unavailable => {
                GatewayBodyAdmissionError::RequestSpoolUnavailable
            }
            request_spool::RequestSpoolCaptureError::TooLarge => rejected_body(
                route_class,
                declared_content_length,
                maximum,
                GatewayBodyRejectionReason::BodyLimitExceeded,
            ),
            request_spool::RequestSpoolCaptureError::BodyReadRejected => rejected_body(
                route_class,
                declared_content_length,
                maximum,
                GatewayBodyRejectionReason::BodyReadRejected,
            ),
        })?;
        let spool = Arc::new(spool);
        if let Some(request_id) = body_key.and_then(|id| uuid::Uuid::parse_str(id).ok()) {
            request_spool.register_source(request_id, &spool);
        }
        if let Some(reservation) = reservation {
            parts.extensions.insert(reservation);
        }
        parts.extensions.insert(spool);
        return Ok(Request::from_parts(parts, Body::empty()));
    }
    if let Some(reservation) = reservation {
        let read_maximum = declared_content_length
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(maximum)
            .min(maximum);
        // Control requests pay for each accepted chunk before copying it.
        // Gateway routes keep their existing up-front reservation.
        let incremental = deadline.is_some() && route_class == GatewayBodyRouteClass::Other;
        if !incremental && !reservation.try_grow(maximum, memory::REQUEST_MEMORY_WEIGHT) {
            return Err(GatewayBodyAdmissionError::CapacityExhausted);
        }
        let read = async {
            let mut stream = body.into_data_stream();
            let mut retained = bytes::BytesMut::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| {
                    rejected_body(
                        route_class,
                        declared_content_length,
                        maximum,
                        GatewayBodyRejectionReason::BodyReadRejected,
                    )
                })?;
                if retained.len().saturating_add(chunk.len()) > read_maximum {
                    return Err(rejected_body(
                        route_class,
                        declared_content_length,
                        maximum,
                        GatewayBodyRejectionReason::BodyLimitExceeded,
                    ));
                }
                if incremental && !reservation.try_grow(chunk.len(), memory::REQUEST_MEMORY_WEIGHT)
                {
                    return Err(GatewayBodyAdmissionError::CapacityExhausted);
                }
                retained.extend_from_slice(&chunk);
            }
            Ok(retained.freeze())
        };
        let bytes = read_with_deadline(deadline, read).await??;
        if !incremental {
            reservation.release(
                maximum.saturating_sub(bytes.len()),
                memory::REQUEST_MEMORY_WEIGHT,
            );
        }
        parts.extensions.insert(reservation);
        if parts.uri.path() == "/v1/audio/transcriptions" {
            parts.extensions.insert(RawAudioRequestBody(bytes.clone()));
        }
        return Ok(Request::from_parts(parts, Body::from(bytes)));
    }
    let bytes = read_with_deadline(deadline, to_bytes(body, maximum))
        .await?
        .map_err(|error| {
            let reason = if error
                .source()
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
            {
                GatewayBodyRejectionReason::BodyLimitExceeded
            } else {
                GatewayBodyRejectionReason::BodyReadRejected
            };
            rejected_body(route_class, declared_content_length, maximum, reason)
        })?;
    if parts.uri.path() == "/v1/audio/transcriptions" {
        parts.extensions.insert(RawAudioRequestBody(bytes.clone()));
    }
    Ok(Request::from_parts(parts, Body::from(bytes)))
}

fn gateway_body_limit(path: &str, audio_maximum: usize) -> (usize, GatewayBodyRouteClass) {
    match path {
        "/v1/responses" | "/v1/responses/compact" => (usize::MAX, GatewayBodyRouteClass::Responses),
        "/v1/images/generations" => (MAX_IMAGE_BODY, GatewayBodyRouteClass::Images),
        "/v1/audio/transcriptions" => (audio_maximum, GatewayBodyRouteClass::Other),
        _ => (MAX_DEFAULT_BODY, GatewayBodyRouteClass::Default),
    }
}

fn declared_content_length(headers: &axum::http::HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
}

fn rejected_body(
    route_class: GatewayBodyRouteClass,
    declared_content_length: Option<u64>,
    limit_bytes: usize,
    reason: GatewayBodyRejectionReason,
) -> GatewayBodyAdmissionError {
    GatewayBodyAdmissionError::Rejected(GatewayBodyRejection {
        route_class,
        declared_content_length,
        limit_bytes,
        reason,
    })
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::Arc};

    use axum::http::Request;
    use bytes::Bytes;
    use futures_util::stream;

    use super::*;

    fn test_request_spool() -> request_spool::RequestSpoolAdmission {
        request_spool::RequestSpoolAdmission::new(std::env::temp_dir())
    }

    #[tokio::test]
    async fn deadline_wrapper_stores_only_one_capture_frame() {
        let spool = test_request_spool();
        let capture = || spool.capture_with_memory(Body::empty(), 1024, None, None, 0, None);
        let bytes = std::mem::size_of_val(&capture());
        let wrapped = read_with_deadline(None, capture());
        let total = std::mem::size_of_val(&wrapped);
        let read = capture();
        let nested = async move { tokio::time::timeout(Duration::from_secs(1), read).await };
        let previous = std::mem::size_of_val(&nested);
        eprintln!("capture={bytes} nested={previous} deadline_wrapper_total={total}");
        assert!(total < bytes + 1024, "capture={bytes} total={total}");
        assert!(previous >= total + 4096, "nested={previous} total={total}");
        wrapped.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn chunked_responses_body_tracks_written_bytes_and_cleans_up() {
        let budget = memory::ProxyMemoryBudget::new(256 * 1024);
        let spool = test_request_spool();
        let request = Request::post("/v1/responses")
            .body(Body::from_stream(stream::iter([
                Ok::<_, Infallible>(Bytes::from(vec![b'x'; 16 * 1024])),
                Ok::<_, Infallible>(Bytes::from(vec![b'x'; 16 * 1024])),
            ])))
            .unwrap();
        let admitted = admit_gateway_request_body_with_memory(
            request,
            Arc::new(tokio::sync::Semaphore::new(0)),
            Arc::new(tokio::sync::Semaphore::new(0)),
            16 * 1024 * 1024,
            crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
            Some(&budget),
            &spool,
        )
        .await
        .unwrap();
        assert_eq!(spool.snapshot().used_bytes, 32 * 1024);
        assert_eq!(spool.snapshot().active_files, 1);
        drop(admitted);
        assert_eq!(budget.snapshot().0, 0);
        assert_eq!(spool.snapshot().used_bytes, 0);
        assert_eq!(spool.snapshot().active_files, 0);
    }

    #[tokio::test]
    async fn admitted_responses_body_retains_spool_bytes_until_request_drop() {
        let budget = memory::ProxyMemoryBudget::new(48 * 1024 * 1024);
        let spool = test_request_spool();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::CONTENT_LENGTH, 16 * 1024)
            .body(Body::from(vec![b'x'; 16 * 1024]))
            .unwrap();
        let admitted = admit_gateway_request_body_with_memory(
            request,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            16 * 1024 * 1024,
            crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
            Some(&budget),
            &spool,
        )
        .await
        .unwrap();
        let owner = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap()
            .clone();
        assert_eq!(owner.len(), 16 * 1024);
        assert_eq!(spool.snapshot().used_bytes, 16 * 1024);
        assert_eq!(spool.snapshot().active_files, 1);
        drop(admitted);
        assert_eq!(spool.snapshot().used_bytes, 16 * 1024);
        drop(owner);
        assert_eq!(spool.snapshot().used_bytes, 0);
        assert_eq!(spool.snapshot().active_files, 0);
        assert_eq!(budget.snapshot().0, 0);
        assert!(budget.reservation().try_grow(48 * 1024 * 1024, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn gateway_uploads_wait_beyond_the_former_deadline() {
        for path in [
            "/v1/responses",
            "/v1/responses/compact",
            "/v1/chat/completions",
        ] {
            let started = tokio::time::Instant::now();
            let body = stream::once(async {
                tokio::time::sleep(Duration::from_secs(120)).await;
                Ok::<_, Infallible>(Bytes::from_static(b"{}"))
            });
            let request = Request::post(path).body(Body::from_stream(body)).unwrap();
            let admitted = admit_gateway_request_body(
                request,
                Arc::new(tokio::sync::Semaphore::new(1)),
                Arc::new(tokio::sync::Semaphore::new(1)),
                16 * 1024 * 1024,
            )
            .await
            .unwrap();
            assert!(started.elapsed() >= Duration::from_secs(120), "{path}");
            let captured = admitted
                .extensions()
                .get::<Arc<request_spool::RequestSpool>>()
                .unwrap();
            assert_eq!(captured.len(), 2, "{path}");
            assert_eq!(captured.read_all().await.unwrap(), "{}", "{path}");
            assert!(
                to_bytes(admitted.into_body(), 1024)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn inference_transport_is_independent_of_the_legacy_hot_body_limit() {
        for path in [
            "/v1/chat/completions",
            "/v1/responses",
            "/v1/responses/compact",
        ] {
            let bytes = Bytes::from(vec![b'x'; MAX_DEFAULT_BODY + 1]);
            let request = Request::post(path)
                .header(header::CONTENT_LENGTH, bytes.len())
                .body(Body::from(bytes.clone()))
                .unwrap();
            let admitted = admit_gateway_request_body(
                request,
                Arc::new(tokio::sync::Semaphore::new(1)),
                Arc::new(tokio::sync::Semaphore::new(1)),
                16,
            )
            .await
            .unwrap();
            let source = admitted
                .extensions()
                .get::<Arc<request_spool::RequestSpool>>()
                .unwrap();
            assert_eq!(
                source.read_all().await.unwrap(),
                bytes,
                "{path} preserves every byte without configured archive admission"
            );
            assert!(!source.upload_outcome().await);
        }
    }

    #[tokio::test]
    async fn image_declared_limit_rejection_has_only_safe_fixed_metadata() {
        let maximum = MAX_IMAGE_BODY;
        let request = Request::post("/v1/images/generations")
            .header(header::CONTENT_LENGTH, (maximum + 1).to_string())
            .body(Body::empty())
            .unwrap();
        assert!(matches!(admit_gateway_request_body(request,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::new(tokio::sync::Semaphore::new(1)), 16).await,
            Err(GatewayBodyAdmissionError::Rejected(GatewayBodyRejection {
                route_class: GatewayBodyRouteClass::Images,
                declared_content_length: Some(length), limit_bytes,
                reason: GatewayBodyRejectionReason::DeclaredContentLengthExceedsLimit,
            })) if length == u64::try_from(maximum + 1).unwrap() && limit_bytes == maximum));
    }

    #[tokio::test]
    async fn real_codex_25_8_mib_body_is_spooled_at_the_32_mib_boundary() {
        const BODY_BYTES: usize = 25_788_305;
        const MAXIMUM: usize = 32 * 1024 * 1024;
        let directory = tempfile::tempdir().unwrap();
        let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
        let prefix = br#"{"model":"gpt-5.6-sol","input":""#;
        let suffix = br#""}"#;
        let mut body = Vec::with_capacity(BODY_BYTES);
        body.extend_from_slice(prefix);
        body.resize(BODY_BYTES - suffix.len(), b'x');
        body.extend_from_slice(suffix);
        assert_eq!(body.len(), BODY_BYTES);
        let digest = *blake3::hash(&body).as_bytes();
        let request = Request::post("/v1/responses")
            .header(header::CONTENT_LENGTH, BODY_BYTES.to_string())
            .body(Body::from(body))
            .unwrap();
        let memory_budget = memory::ProxyMemoryBudget::new(512 * 1024 * 1024);
        let admitted = admit_gateway_request_body_with_memory(
            request,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            MAXIMUM,
            crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
            Some(&memory_budget),
            &spool,
        )
        .await
        .unwrap();
        let captured = admitted
            .extensions()
            .get::<Arc<request_spool::RequestSpool>>()
            .unwrap();
        assert_eq!(captured.len(), BODY_BYTES);
        assert_eq!(captured.digest(), digest);
        assert_eq!(spool.snapshot().used_bytes, BODY_BYTES);
        drop(admitted);
        assert_eq!(spool.snapshot().used_bytes, 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn responses_spool_cancellation_releases_file_bytes_and_read_permits() {
        let directory = tempfile::tempdir().unwrap();
        let spool = request_spool::RequestSpoolAdmission::new(directory.path().to_owned());
        let body_permits = Arc::new(tokio::sync::Semaphore::new(1));
        let responses_permits = Arc::new(tokio::sync::Semaphore::new(1));
        let (started, started_wait) = tokio::sync::oneshot::channel();
        let request = Request::post("/v1/responses")
            .body(Body::from_stream(stream::once(async move {
                let _ = started.send(());
                std::future::pending::<Result<Bytes, Infallible>>().await
            })))
            .unwrap();
        let active_body_permits = body_permits.clone();
        let active_responses_permits = responses_permits.clone();
        let active_spool = spool.clone();
        let memory_budget = Arc::new(memory::ProxyMemoryBudget::new(512 * 1024 * 1024));
        let active_memory_budget = memory_budget.clone();
        let capture = tokio::spawn(async move {
            admit_gateway_request_body_with_memory(
                request,
                active_body_permits,
                active_responses_permits,
                32 * 1024 * 1024,
                crate::config::DEFAULT_AUDIO_BODY_MAX_BYTES as usize,
                Some(&active_memory_budget),
                &active_spool,
            )
            .await
        });
        started_wait.await.unwrap();
        assert!(memory_budget.snapshot().0 > 0);
        assert_eq!(body_permits.available_permits(), 1);
        assert_eq!(responses_permits.available_permits(), 1);
        assert_eq!(spool.snapshot().active_files, 1);
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::task::yield_now().await;
        assert!(
            !capture.is_finished(),
            "elapsed upload time must not cancel a request"
        );
        capture.abort();
        assert!(capture.await.unwrap_err().is_cancelled());
        assert_eq!(memory_budget.snapshot().0, 0);
        assert_eq!(body_permits.available_permits(), 1);
        assert_eq!(responses_permits.available_permits(), 1);
        assert_eq!(spool.snapshot().used_bytes, 0);
        assert_eq!(spool.snapshot().active_files, 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn explicit_control_plane_limit_uses_the_same_bounded_reader() {
        let budget = memory::ProxyMemoryBudget::new(1024 * 1024);
        let mut owners = Vec::new();
        for _ in 0..16 {
            let memory = budget.reservation();
            admit_request_body(
                Request::post("/internal/v1/routes")
                    .body(Body::from("{}"))
                    .unwrap(),
                Duration::from_secs(1),
                MAX_DEFAULT_BODY,
                Some(memory.clone()),
            )
            .await
            .unwrap();
            owners.push(memory);
        }
        assert!(budget.snapshot().0 > 0);
        drop(owners);
        assert_eq!(budget.snapshot().0, 0);
        let audio = Request::post("/v1/audio/transcriptions")
            .body(Body::from_stream(stream::poll_fn(
                |_| -> std::task::Poll<Option<Result<Bytes, Infallible>>> {
                    panic!("audio must reserve its maximum before reading")
                },
            )))
            .unwrap();
        assert!(matches!(
            admit_request_body_for_route(
                audio,
                None,
                MAX_DEFAULT_BODY,
                GatewayBodyRouteClass::Other,
                Some(budget.reservation()),
                None,
            )
            .await,
            Err(GatewayBodyAdmissionError::CapacityExhausted)
        ));
        let exact = Request::post("/internal/v1/imports/example")
            .body(Body::from(vec![b'x'; 257]))
            .unwrap();
        assert!(
            admit_request_body(
                exact,
                Duration::from_secs(1),
                257,
                Some(budget.reservation())
            )
            .await
            .is_ok()
        );
        let over = Request::post("/internal/v1/imports/example")
            .body(Body::from(vec![b'x'; 258]))
            .unwrap();
        assert!(matches!(
            admit_request_body(
                over,
                Duration::from_secs(1),
                257,
                Some(budget.reservation())
            )
            .await,
            Err(GatewayBodyAdmissionError::Rejected(_))
        ));

        let declared_over = Request::post("/internal/v1/imports/example")
            .header(header::CONTENT_LENGTH, "258")
            .body(Body::empty())
            .unwrap();
        assert!(matches!(
            admit_request_body(
                declared_over,
                Duration::from_secs(1),
                257,
                Some(budget.reservation())
            )
            .await,
            Err(GatewayBodyAdmissionError::Rejected(_))
        ));
    }

    #[tokio::test]
    async fn gateway_body_permit_is_fail_fast_and_released_after_read_completion_or_error() {
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let (started, started_wait) = tokio::sync::oneshot::channel();
        let (continue_read, continue_wait) = tokio::sync::oneshot::channel();
        let blocking_body = Body::from_stream(stream::once(async move {
            let _ = started.send(());
            let _ = continue_wait.await;
            Ok::<_, Infallible>(Bytes::from_static(b"x"))
        }));
        let request = Request::post("/v1/chat/completions")
            .body(blocking_body)
            .expect("blocking request");
        let active_permits = permits.clone();
        let read = tokio::spawn(async move {
            admit_gateway_request_body(
                request,
                active_permits,
                Arc::new(tokio::sync::Semaphore::new(1)),
                16 * 1024 * 1024,
            )
            .await
        });

        started_wait.await.expect("reader started");
        assert_eq!(permits.available_permits(), 0);
        let rejected = Request::post("/v1/chat/completions")
            .body(Body::empty())
            .expect("second request");
        assert!(matches!(
            admit_gateway_request_body(
                rejected,
                permits.clone(),
                Arc::new(tokio::sync::Semaphore::new(1)),
                16 * 1024 * 1024,
            )
            .await,
            Err(GatewayBodyAdmissionError::CapacityExhausted)
        ));

        continue_read.send(()).expect("resume reader");
        assert!(read.await.expect("body read task").is_ok());
        assert_eq!(permits.available_permits(), 1);

        let failed = Request::post("/v1/chat/completions")
            .body(Body::from_stream(stream::once(async {
                Err::<Bytes, _>(std::io::Error::other("body stream failed"))
            })))
            .expect("failed request");
        assert!(matches!(
            admit_gateway_request_body(
                failed,
                permits.clone(),
                Arc::new(tokio::sync::Semaphore::new(1)),
                16 * 1024 * 1024,
            )
            .await,
            Err(GatewayBodyAdmissionError::Rejected(_))
        ));
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn responses_body_uses_shared_admission_despite_exhausted_legacy_permits() {
        let standard = Arc::new(tokio::sync::Semaphore::new(1));
        let responses = Arc::new(tokio::sync::Semaphore::new(1));
        let held = responses
            .clone()
            .try_acquire_owned()
            .expect("responses permit");
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = polls.clone();
        let admitted = Request::post("/v1/responses")
            .body(Body::from_stream(stream::poll_fn(move |_| {
                let previous = observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::task::Poll::Ready(
                    (previous == 0).then_some(Ok::<_, Infallible>(Bytes::from_static(b"x"))),
                )
            })))
            .expect("responses request");
        assert!(
            admit_gateway_request_body(
                admitted,
                standard.clone(),
                responses.clone(),
                16 * 1024 * 1024,
            )
            .await
            .is_ok()
        );
        assert_eq!(standard.available_permits(), 1);
        assert_eq!(responses.available_permits(), 0);
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 2);

        let shared_held = standard.clone().try_acquire_owned().unwrap();
        for path in ["/v1/responses", "/v1/responses/compact"] {
            let rejected = Request::post(path).body(Body::empty()).unwrap();
            assert!(matches!(
                admit_gateway_request_body(
                    rejected,
                    standard.clone(),
                    responses.clone(),
                    16 * 1024 * 1024,
                )
                .await,
                Err(GatewayBodyAdmissionError::CapacityExhausted)
            ));
        }
        drop(shared_held);

        let ordinary = Request::post("/v1/chat/completions")
            .body(Body::empty())
            .expect("ordinary request");
        assert!(
            admit_gateway_request_body(
                ordinary,
                standard.clone(),
                responses.clone(),
                16 * 1024 * 1024,
            )
            .await
            .is_ok()
        );
        drop(held);
    }

    #[test]
    fn rejection_metrics_have_fixed_labels_and_no_request_values() {
        let metrics = GatewayBodyRejectionMetrics::default();
        metrics.observe(GatewayBodyRejection {
            route_class: GatewayBodyRouteClass::Responses,
            declared_content_length: Some(16 * 1024 * 1024 + 1),
            limit_bytes: 16 * 1024 * 1024,
            reason: GatewayBodyRejectionReason::DeclaredContentLengthExceedsLimit,
        });
        let runtime = crate::metrics::RuntimeMetrics {
            gateway_body_rejections: metrics.snapshot(),
            ..Default::default()
        };
        let rendered = crate::metrics::Metrics::default().render(&runtime);
        assert!(rendered.contains(
            "memeloop_token_center_gateway_body_rejections_total{route_class=\"responses\",reason=\"declared_content_length_exceeds_limit\"} 1"
        ));
        assert!(!rendered.contains("16777217"));
    }
}
