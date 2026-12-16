use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use http::{HeaderMap, StatusCode, Version};

pub(in crate::api) type UpstreamByteStream =
    Pin<Box<dyn Stream<Item = Result<Bytes, &'static str>> + Send + 'static>>;

pub(super) const UPSTREAM_STREAM_ERROR: &str = "upstream_stream_read_error";
pub(super) const UPSTREAM_HTTP2_RESET: &str = "upstream_http2_reset";
pub(super) const UPSTREAM_HTTP2_GOAWAY: &str = "upstream_http2_goaway";
pub(super) const UPSTREAM_READ_TIMEOUT: &str = "upstream_read_timeout";
pub(super) const UPSTREAM_REQUEST_TIMEOUT: &str = "upstream_request_timeout";

pub(super) fn terminal_cause_from_stream_error(
    error: &'static str,
) -> Option<crate::model::RequestTerminalCause> {
    use crate::model::RequestTerminalCause;
    match error {
        UPSTREAM_HTTP2_RESET => Some(RequestTerminalCause::Http2Reset),
        UPSTREAM_HTTP2_GOAWAY => Some(RequestTerminalCause::Http2GoAway),
        UPSTREAM_READ_TIMEOUT => Some(RequestTerminalCause::ReadTimeout),
        UPSTREAM_REQUEST_TIMEOUT => Some(RequestTerminalCause::RequestTimeout),
        UPSTREAM_STREAM_ERROR => Some(RequestTerminalCause::StreamReadError),
        _ => None,
    }
}

// The delivery reader may reject an oversized/non-JSON error or stop after a
// terminal event. Keep ownership of its original, deadline-bearing stream so
// that dropping that reader cannot turn the retained original into a prefix.
type CaptureAppend = Pin<
    Box<
        dyn Future<
                Output = (
                    Option<crate::response_archive_spool::ResponseArchiveProducer>,
                    Option<Bytes>,
                ),
            > + Send,
    >,
>;
type CaptureAdmission = Pin<
    Box<dyn Future<Output = Option<crate::response_archive_spool::ResponseArchiveProducer>> + Send>,
>;

struct CapturedUpstream {
    upstream: Option<UpstreamByteStream>,
    capture: Option<crate::response_archive_spool::ResponseArchiveProducer>,
    admission: Option<CaptureAdmission>,
    pending: Option<CaptureAppend>,
}

impl Stream for CapturedUpstream {
    type Item = Result<Bytes, &'static str>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(pending) = this.pending.as_mut() {
            let (writer, bytes) = match pending.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(value) => value,
            };
            this.pending.take();
            this.capture = writer;
            return Poll::Ready(bytes.map(Ok));
        }
        let Some(upstream) = this.upstream.as_mut() else {
            return Poll::Ready(None);
        };
        match upstream.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                // Dropping pending admission invokes the existing failure fence.
                if this.capture.is_none()
                    && let Some(mut admission) = this.admission.take()
                    && let Poll::Ready(writer) = admission.as_mut().poll(cx)
                {
                    this.capture = writer;
                }
                if let Some(writer) = this.capture.as_mut()
                    && !writer.try_offer(bytes.clone())
                {
                    this.capture.take();
                }
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.upstream.take();
                this.capture.take();
                this.admission.take();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.upstream.take();
                if let Some(writer) = this.capture.take() {
                    drop(writer.seal());
                }
                if let Some(mut admission) = this.admission.take()
                    && let Poll::Ready(Some(writer)) = admission.as_mut().poll(cx)
                {
                    drop(writer.seal());
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for CapturedUpstream {
    fn drop(&mut self) {
        let upstream = self.upstream.take();
        let pending = self.pending.take();
        let capture = self.capture.take();
        let admission = self.admission.take();
        if pending.is_none() && capture.is_none() && admission.is_none() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let mut reader = CapturedUpstream {
                    upstream,
                    pending,
                    capture,
                    admission,
                };
                while let Some(chunk) = reader.next().await {
                    if chunk.is_err() {
                        break;
                    }
                }
            });
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CodexHttp2Failure {
    Reset,
    GoAway,
}

impl CodexHttp2Failure {
    pub(super) const fn error_code(self) -> &'static str {
        match self {
            Self::Reset => UPSTREAM_HTTP2_RESET,
            Self::GoAway => UPSTREAM_HTTP2_GOAWAY,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CodexHttp2Evidence {
    reset: bool,
    go_away: bool,
    remote: bool,
    library: bool,
    reason: Option<u32>,
}

impl CodexHttp2Evidence {
    pub(super) const fn is_reset(self) -> bool {
        self.reset
    }

    pub(super) const fn is_go_away(self) -> bool {
        self.go_away
    }

    pub(super) const fn is_remote(self) -> bool {
        self.remote
    }

    pub(super) const fn is_library(self) -> bool {
        self.library
    }

    pub(super) const fn reason(self) -> Option<u32> {
        self.reason
    }
}

pub(super) fn codex_http2_failure(
    error: &(dyn std::error::Error + 'static),
) -> Option<CodexHttp2Failure> {
    let error = codex_http2_error(error)?;
    if error.is_reset() {
        Some(CodexHttp2Failure::Reset)
    } else if error.is_go_away() {
        Some(CodexHttp2Failure::GoAway)
    } else {
        None
    }
}

pub(super) fn codex_http2_error(
    error: &(dyn std::error::Error + 'static),
) -> Option<CodexHttp2Evidence> {
    let mut source = Some(error);
    while let Some(current) = source {
        if let Some(evidence) = http2_frame_evidence(current) {
            return Some(evidence);
        }
        if let Some(inner) = current
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            source = Some(inner);
            continue;
        }
        source = current.source();
    }
    None
}

fn http2_frame_evidence(error: &(dyn std::error::Error + 'static)) -> Option<CodexHttp2Evidence> {
    if let Some(frame) = error.downcast_ref::<http2::Error>() {
        return frame_evidence(
            frame.is_reset(),
            frame.is_go_away(),
            frame.is_remote(),
            frame.is_library(),
            frame.reason().map(u32::from),
        );
    }
    if let Some(frame) = error.downcast_ref::<h2::Error>() {
        return frame_evidence(
            frame.is_reset(),
            frame.is_go_away(),
            frame.is_remote(),
            frame.is_library(),
            frame.reason().map(u32::from),
        );
    }
    None
}

fn frame_evidence(
    reset: bool,
    go_away: bool,
    remote: bool,
    library: bool,
    reason: Option<u32>,
) -> Option<CodexHttp2Evidence> {
    if reset || go_away {
        Some(CodexHttp2Evidence {
            reset,
            go_away,
            remote,
            library,
            reason,
        })
    } else {
        None
    }
}

pub(in crate::api) struct UpstreamResponseParts {
    pub(in crate::api) status: StatusCode,
    pub(in crate::api) headers: HeaderMap,
    pub(in crate::api) version: Version,
    pub(in crate::api) content_length: Option<u64>,
    pub(in crate::api) stream: UpstreamByteStream,
    pub(super) validated_compact: Option<super::routing::ValidatedCompact>,
}

pub(super) struct BufferedOriginalCapture {
    pub(super) source: std::sync::Arc<crate::gateway_body::carrier::BodyCarrier>,
    pub(super) length: usize,
    pub(super) nodes: usize,
}

// The response retains the original obligation until a consumer chooses the
// shared raw carrier. All other consumers activate the existing streaming tap.
pub(in crate::api) struct DeferredOriginalCapture {
    response: Option<UpstreamResponse>,
    intent: Option<OriginalCaptureIntent>,
}

struct OriginalCaptureIntent {
    state: crate::AppState,
    identity: crate::db::ArchiveSpoolIdentity,
    scope: Option<crate::archive::TrustedArchiveWriteScope>,
    _activity: super::persistence::ArchiveActivity,
    armed: bool,
}

impl Drop for OriginalCaptureIntent {
    fn drop(&mut self) {
        if self.armed {
            super::persistence::record_capture_failure_target(
                &self.state,
                self.identity,
                crate::response_archive_spool::CaptureTarget::Response,
            );
        }
    }
}

impl DeferredOriginalCapture {
    fn activate(&mut self) -> UpstreamResponse {
        let response = self.response.take().unwrap();
        let mut intent = self.intent.take().unwrap();
        let response = response.with_archive_target_scoped(
            &intent.state,
            intent.identity,
            crate::response_archive_spool::CaptureTarget::Response,
            intent.scope,
        );
        intent.armed = false;
        response
    }

    fn start_buffered(
        &mut self,
        maximum: usize,
    ) -> tokio::sync::oneshot::Receiver<
        Result<BufferedOriginalCapture, super::buffered_upstream::BoundedUpstreamError>,
    > {
        use super::buffered_upstream::BoundedUpstreamError;
        let response = self.response.take().unwrap();
        let mut intent = self.intent.take().unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        // This registered owner, rather than the waiting client, owns the
        // original stream through EOF. Dropping receive never cancels capture.
        tokio::spawn(async move {
            let mut send = Some(send);
            let staging = match intent
                .state
                .archive
                .new_response_staging_key(intent.identity.request_id, intent.scope)
            {
                Ok(staging) => staging,
                Err(_) => {
                    let _ = send
                        .take()
                        .unwrap()
                        .send(Err(BoundedUpstreamError::ObjectStore));
                    return;
                }
            };
            let mut scanner = crate::gateway_body::memory::JsonMemoryScanner::default();
            let mut length = 0usize;
            let mut failure = None;
            let stream = response.bytes_stream().map(|chunk| {
                let chunk = chunk.inspect_err(|code| {
                    failure = Some(BoundedUpstreamError::from_stream_error(code));
                })?;
                length = length.saturating_add(chunk.len());
                if length > maximum {
                    if let Some(send) = send.take() {
                        let _ = send.send(Err(BoundedUpstreamError::ResponseTooLarge));
                    }
                } else if send.as_ref().is_some_and(|send| !send.is_closed()) {
                    scanner.observe(&chunk);
                }
                Ok::<_, &'static str>(chunk)
            });
            let source = crate::gateway_body::carrier::BodyCarrier::capture(
                stream,
                crate::gateway_body::carrier::CarrierCapture::new(
                    intent.state.proxy_memory_budget.clone(),
                    Some(intent.state.archive.clone()),
                    staging,
                ),
            )
            .await;
            match source {
                Ok(source) => {
                    // EOF and the carrier digest precede both publication and
                    // conversion. Neither consumer duplicates the raw source.
                    crate::response_archive_spool::ResponseArchiveProducer::publish_captured_original(
                        &intent.state, intent.identity, source.clone(), staging,
                    );
                    intent.armed = false;
                    drop(intent);
                    if let Some(send) = send {
                        let _ = send.send(Ok(BufferedOriginalCapture {
                            source,
                            length,
                            nodes: scanner.observe(&[]),
                        }));
                    }
                }
                Err(_) => {
                    if let Some(send) = send {
                        let _ =
                            send.send(Err(failure.unwrap_or(BoundedUpstreamError::ObjectStore)));
                    }
                }
            }
        });
        receive
    }
}

impl Drop for DeferredOriginalCapture {
    fn drop(&mut self) {
        if self.response.is_some() {
            // Includes header rejection and cancellation before selection:
            // CapturedUpstream::drop retains the old drain-to-EOF policy.
            drop(self.activate());
        }
    }
}

/// A small response surface. Native Codex and every other upstream use reqwest.
pub(in crate::api) enum UpstreamResponse {
    DeferredOriginal(Box<DeferredOriginalCapture>),
    Reqwest(reqwest::Response),
    Codex(reqwest::Response),
    Prefetched {
        status: StatusCode,
        headers: HeaderMap,
        version: Version,
        content_length: Option<u64>,
        stream: UpstreamByteStream,
    },
    ValidatedCompact {
        status: StatusCode,
        headers: HeaderMap,
        version: Version,
        content_length: Option<u64>,
        stream: UpstreamByteStream,
        evidence: super::routing::ValidatedCompact,
    },
}

impl UpstreamResponse {
    // A deferred first-event decision must happen inside the archive tap:
    // a discarded attempt and the final wire response have distinct roots.
    pub(super) async fn before_original_capture<F: Future<Output = Self>>(
        self,
        wrap: impl FnOnce(Self) -> F,
    ) -> Self {
        match self {
            Self::DeferredOriginal(mut capture) => {
                let raw = capture
                    .response
                    .take()
                    .expect("unactivated original capture");
                capture.response = Some(wrap(raw).await);
                Self::DeferredOriginal(capture)
            }
            raw => wrap(raw).await,
        }
    }

    #[cfg(test)]
    pub(super) fn for_test(
        headers: HeaderMap,
        version: Version,
        chunks: Vec<Result<Bytes, ()>>,
    ) -> Self {
        Self::Prefetched {
            status: StatusCode::OK,
            headers,
            version,
            content_length: None,
            stream: Box::pin(stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| chunk.map_err(|_| UPSTREAM_STREAM_ERROR)),
            )),
        }
    }

    pub(super) fn status(&self) -> StatusCode {
        match self {
            Self::DeferredOriginal(capture) => capture.response.as_ref().unwrap().status(),
            Self::Reqwest(response) => response.status(),
            Self::Codex(response) => response.status(),
            Self::Prefetched { status, .. } | Self::ValidatedCompact { status, .. } => *status,
        }
    }

    pub(super) fn headers(&self) -> &HeaderMap {
        match self {
            Self::DeferredOriginal(capture) => capture.response.as_ref().unwrap().headers(),
            Self::Reqwest(response) => response.headers(),
            Self::Codex(response) => response.headers(),
            Self::Prefetched { headers, .. } | Self::ValidatedCompact { headers, .. } => headers,
        }
    }

    pub(super) fn version(&self) -> Version {
        match self {
            Self::DeferredOriginal(capture) => capture.response.as_ref().unwrap().version(),
            Self::Reqwest(response) => response.version(),
            Self::Codex(response) => response.version(),
            Self::Prefetched { version, .. } | Self::ValidatedCompact { version, .. } => *version,
        }
    }

    pub(in crate::api) fn content_length(&self) -> Option<u64> {
        match self {
            Self::DeferredOriginal(capture) => capture.response.as_ref().unwrap().content_length(),
            Self::Reqwest(response) => response.content_length(),
            Self::Codex(response) => response.content_length(),
            Self::Prefetched { content_length, .. }
            | Self::ValidatedCompact { content_length, .. } => *content_length,
        }
    }

    pub(super) fn validated_compact(&self) -> Option<&super::routing::ValidatedCompact> {
        match self {
            Self::DeferredOriginal(capture) => {
                capture.response.as_ref().unwrap().validated_compact()
            }
            Self::ValidatedCompact { evidence, .. } => Some(evidence),
            _ => None,
        }
    }

    pub(in crate::api) fn into_parts(self) -> UpstreamResponseParts {
        let status = self.status();
        let headers = self.headers().clone();
        let version = self.version();
        let content_length = self.content_length();
        let validated_compact = self.validated_compact().cloned();
        // Inspectors may consume EOF before replaying their retained prefix.
        // Never poll an exhausted upstream again when that prefix is drained.
        let stream = Box::pin(self.bytes_stream().fuse());
        UpstreamResponseParts {
            status,
            headers,
            version,
            content_length,
            stream,
            validated_compact,
        }
    }

    #[cfg(test)]
    pub(in crate::api) fn with_archive_capture(
        self,
        capture: Option<crate::response_archive_spool::ResponseArchiveProducer>,
    ) -> Self {
        let parts = self.into_parts();
        let captured = CapturedUpstream {
            upstream: Some(parts.stream),
            capture,
            admission: None,
            pending: None,
        };
        Self::from_parts_stream(
            parts.status,
            parts.headers,
            parts.version,
            parts.content_length,
            Box::pin(captured),
            parts.validated_compact,
        )
    }

    pub(in crate::api) fn with_original_archive_capture(
        self,
        state: &crate::AppState,
        identity: crate::db::ArchiveSpoolIdentity,
    ) -> Self {
        self.with_archive_target(
            state,
            identity,
            crate::response_archive_spool::CaptureTarget::Response,
        )
    }

    pub(super) fn with_discarded_attempt_capture(
        self,
        state: &crate::AppState,
        identity: crate::db::ArchiveSpoolIdentity,
        attempt: crate::archive::RawResponseAttempt,
    ) -> Self {
        self.with_archive_target(
            state,
            identity,
            crate::response_archive_spool::CaptureTarget::DiscardedAttempt(attempt),
        )
    }

    pub(super) fn with_scoped_original_archive_capture(
        self,
        state: &crate::AppState,
        identity: crate::db::ArchiveSpoolIdentity,
        scope: Option<crate::archive::TrustedArchiveWriteScope>,
    ) -> Self {
        if !state.body_backup_enabled() {
            return self;
        }
        Self::DeferredOriginal(Box::new(DeferredOriginalCapture {
            response: Some(self),
            intent: Some(OriginalCaptureIntent {
                state: state.clone(),
                identity,
                scope: scope.filter(|scope| scope.belongs_to(identity.tenant_id)),
                _activity: state.persistence.register_archive(),
                armed: true,
            }),
        }))
    }

    pub(super) fn activate_original_capture(self) -> Self {
        match self {
            Self::DeferredOriginal(mut capture) => capture.activate(),
            response => response,
        }
    }

    pub(super) fn start_buffered_original(
        &mut self,
        maximum: usize,
    ) -> Option<
        tokio::sync::oneshot::Receiver<
            Result<BufferedOriginalCapture, super::buffered_upstream::BoundedUpstreamError>,
        >,
    > {
        match self {
            Self::DeferredOriginal(capture) => Some(capture.start_buffered(maximum)),
            _ => None,
        }
    }

    fn with_archive_target(
        self,
        state: &crate::AppState,
        identity: crate::db::ArchiveSpoolIdentity,
        target: crate::response_archive_spool::CaptureTarget,
    ) -> Self {
        self.with_archive_target_scoped(state, identity, target, None)
    }

    fn with_archive_target_scoped(
        self,
        state: &crate::AppState,
        identity: crate::db::ArchiveSpoolIdentity,
        target: crate::response_archive_spool::CaptureTarget,
        scope: Option<crate::archive::TrustedArchiveWriteScope>,
    ) -> Self {
        if !state.body_backup_enabled() {
            return self;
        }
        let parts = self.into_parts();
        // Register before returning headers. The waiting capture must remain
        // owned during shutdown even before it needs an upload envelope.
        let activity = state.persistence.register_archive();
        let admission =
            crate::response_archive_spool::ResponseArchiveProducer::admit_target_with_scope(
                state, identity, target, scope,
            );
        Self::from_parts_stream(
            parts.status,
            parts.headers,
            parts.version,
            parts.content_length,
            Box::pin(CapturedUpstream {
                upstream: Some(parts.stream),
                capture: None,
                pending: None,
                admission: Some(Box::pin(async move {
                    let producer = admission.await;
                    drop(activity);
                    producer
                })),
            }),
            parts.validated_compact,
        )
    }

    pub(super) fn from_prefetched_parts(
        mut parts: UpstreamResponseParts,
        prefetched: Vec<Bytes>,
        content_type: http::HeaderValue,
    ) -> Self {
        parts
            .headers
            .insert(http::header::CONTENT_TYPE, content_type);
        let prefixed = stream::iter(prefetched.into_iter().map(Ok)).chain(parts.stream);
        Self::from_parts_stream(
            parts.status,
            parts.headers,
            parts.version,
            parts.content_length,
            Box::pin(prefixed),
            parts.validated_compact,
        )
    }

    fn from_parts_stream(
        status: StatusCode,
        headers: HeaderMap,
        version: Version,
        content_length: Option<u64>,
        stream: UpstreamByteStream,
        evidence: Option<super::routing::ValidatedCompact>,
    ) -> Self {
        if let Some(evidence) = evidence {
            return Self::ValidatedCompact {
                status,
                headers,
                version,
                content_length,
                stream,
                evidence,
            };
        }
        Self::Prefetched {
            status,
            headers,
            version,
            content_length,
            stream,
        }
    }

    /// Apply one request-wide absolute deadline plus an inactivity window that
    /// starts only after response headers have arrived. The absolute deadline
    /// is created before `send()` and is deliberately carried into the body;
    /// it is never restarted at the header/body boundary.
    pub(in crate::api) fn with_body_timeouts(
        self,
        request_deadline: tokio::time::Instant,
        read_timeout: std::time::Duration,
    ) -> Self {
        // Start the first inactivity window when headers arrive, not when a
        // downstream consumer eventually asks for the first body chunk.
        let first_read_deadline = tokio::time::Instant::now()
            .checked_add(read_timeout)
            .unwrap_or(request_deadline);
        let parts = self.into_parts();
        let timed = stream::unfold(
            (parts.stream, first_read_deadline, false),
            move |(mut upstream, mut read_deadline, finished)| async move {
                if finished {
                    return None;
                }
                let next = tokio::select! {
                    // The total request budget is absolute: once it expires,
                    // buffered or continuously-ready body data cannot extend it.
                    biased;
                    _ = tokio::time::sleep_until(request_deadline) => Err(UPSTREAM_REQUEST_TIMEOUT),
                    // Inactivity is different: data already buffered at the
                    // read boundary is progress and starts a fresh read window.
                    next = upstream.next() => Ok(next),
                    _ = tokio::time::sleep_until(read_deadline) => Err(UPSTREAM_READ_TIMEOUT),
                };
                match next {
                    Ok(Some(chunk)) => {
                        if chunk.is_err() {
                            // The caller reports this error before any
                            // settlement/archival await. Replace the state
                            // with an empty stream now so the reqwest body is
                            // not retained by the wrapper after failure.
                            drop(upstream);
                            let empty: UpstreamByteStream = Box::pin(stream::empty());
                            return Some((chunk, (empty, read_deadline, true)));
                        }
                        read_deadline = tokio::time::Instant::now()
                            .checked_add(read_timeout)
                            .unwrap_or(request_deadline);
                        Some((chunk, (upstream, read_deadline, false)))
                    }
                    Ok(None) => None,
                    Err(error_code) => {
                        // Do not keep the underlying response alive while the
                        // caller sends a terminal error or settles storage.
                        drop(upstream);
                        let empty: UpstreamByteStream = Box::pin(stream::empty());
                        Some((Err(error_code), (empty, read_deadline, true)))
                    }
                }
            },
        );
        Self::from_parts_stream(
            parts.status,
            parts.headers,
            parts.version,
            parts.content_length,
            Box::pin(timed),
            parts.validated_compact,
        )
    }

    pub(in crate::api) fn bytes_stream(self) -> UpstreamByteStream {
        match self {
            Self::DeferredOriginal(mut capture) => capture.activate().bytes_stream(),
            Self::Reqwest(response) => Box::pin(response.bytes_stream().map(|chunk| {
                chunk.map_err(|error| {
                    codex_http2_failure(&error)
                        .map_or(UPSTREAM_STREAM_ERROR, CodexHttp2Failure::error_code)
                })
            })),
            Self::Codex(response) => Box::pin(response.bytes_stream().map(|chunk| {
                chunk.map_err(|error| {
                    codex_http2_failure(&error)
                        .map_or(UPSTREAM_STREAM_ERROR, CodexHttp2Failure::error_code)
                })
            })),
            Self::Prefetched { stream, .. } | Self::ValidatedCompact { stream, .. } => stream,
        }
    }
}

impl From<reqwest::Response> for UpstreamResponse {
    fn from(response: reqwest::Response) -> Self {
        Self::Reqwest(response)
    }
}

#[cfg(test)]
mod tests {
    mod archive_tap;
    use super::*;

    #[tokio::test]
    async fn pending_archive_admission_never_blocks_original_chunks_or_empty_eof() {
        for chunks in [
            vec![],
            vec![
                Bytes::from_static(b"data: one\n\n"),
                Bytes::from_static(b"data: [DONE]\n\n"),
            ],
        ] {
            let expected = chunks.clone();
            let mut captured = CapturedUpstream {
                upstream: Some(Box::pin(stream::iter(chunks.into_iter().map(Ok)))),
                capture: None,
                admission: Some(Box::pin(std::future::pending())),
                pending: None,
            };
            let mut actual = Vec::new();
            while let Some(chunk) =
                tokio::time::timeout(std::time::Duration::from_secs(1), captured.next())
                    .await
                    .unwrap()
            {
                actual.push(chunk.unwrap());
            }
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn upstream_headers_cannot_assert_validated_compact_provenance() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-mtc-validated-compact",
            http::HeaderValue::from_static("true"),
        );
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/event-stream"),
        );
        let response = UpstreamResponse::for_test(
            headers,
            Version::HTTP_11,
            vec![Ok(Bytes::from_static(b"data: unvalidated\n\n"))],
        );
        assert!(response.validated_compact().is_none());
        assert!(response.into_parts().validated_compact.is_none());
    }

    #[test]
    fn diagnostic_labels_do_not_invent_terminal_causes() {
        assert_eq!(terminal_cause_from_stream_error("http_502"), None);
        assert_eq!(
            terminal_cause_from_stream_error("Bearer untrusted-diagnostic"),
            None
        );
        assert_eq!(terminal_cause_from_stream_error("keepalive_timeout"), None);
    }
    use futures_util::StreamExt;
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll},
    };

    struct DropProbe(Arc<AtomicBool>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct PendingBody {
        _probe: DropProbe,
    }

    #[tokio::test]
    async fn http2_reset_is_classified_from_a_real_in_memory_frame() {
        let (client_io, server_io) = tokio::io::duplex(16 * 1024);
        let server = tokio::spawn(async move {
            let mut connection = http2::server::handshake(server_io).await.unwrap();
            let (_, mut response) = connection.accept().await.unwrap().unwrap();
            response.send_reset(http2::Reason::CANCEL);
            let _ = connection.accept().await;
        });
        let (sender, connection) = http2::client::handshake(client_io).await.unwrap();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut sender = sender.ready().await.unwrap();
        let request = http::Request::post("https://example.test/v1/responses")
            .body(())
            .unwrap();
        let (response, _) = sender.send_request(request, true).unwrap();
        let error = match tokio::time::timeout(std::time::Duration::from_secs(3), response)
            .await
            .expect("RST_STREAM response must terminate")
        {
            Err(error) => error,
            Ok(_) => panic!("RST_STREAM must reject the response"),
        };
        assert!(error.is_reset());
        assert!(error.is_remote());
        assert!(!error.is_library());
        assert_eq!(
            codex_http2_error(&error).unwrap().reason(),
            Some(u32::from(http2::Reason::CANCEL))
        );
        assert_eq!(codex_http2_failure(&error), Some(CodexHttp2Failure::Reset));
        let wrapped = std::io::Error::other(error);
        assert!(codex_http2_error(&wrapped).unwrap().is_remote());
        assert_eq!(
            codex_http2_failure(&wrapped),
            Some(CodexHttp2Failure::Reset)
        );
        driver.abort();
        server.abort();
    }

    #[tokio::test]
    async fn http2_goaway_is_classified_from_a_real_in_memory_frame() {
        let (client_io, server_io) = tokio::io::duplex(16 * 1024);
        let server = tokio::spawn(async move {
            let mut connection = http2::server::handshake(server_io).await.unwrap();
            connection.abrupt_shutdown(http2::Reason::INTERNAL_ERROR);
            let _ = connection.accept().await;
        });
        let (sender, connection) = http2::client::handshake(client_io).await.unwrap();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut sender = sender.ready().await.unwrap();
        let request = http::Request::post("https://example.test/v1/responses")
            .body(())
            .unwrap();
        let (response, _) = sender.send_request(request, true).unwrap();
        let error = match tokio::time::timeout(std::time::Duration::from_secs(3), response)
            .await
            .expect("GOAWAY response must terminate")
        {
            Err(error) => error,
            Ok(_) => panic!("GOAWAY must reject the response"),
        };
        assert!(error.is_go_away());
        assert!(error.is_remote());
        assert_eq!(
            codex_http2_error(&error).unwrap().reason(),
            Some(u32::from(http2::Reason::INTERNAL_ERROR))
        );
        assert_eq!(codex_http2_failure(&error), Some(CodexHttp2Failure::GoAway));
        driver.abort();
        server.abort();
    }

    #[tokio::test]
    async fn simulated_http2_stream_error_keeps_one_static_terminal_code() {
        assert_eq!(CodexHttp2Failure::Reset.error_code(), UPSTREAM_HTTP2_RESET);
        assert_eq!(
            CodexHttp2Failure::GoAway.error_code(),
            UPSTREAM_HTTP2_GOAWAY
        );
        for error_code in [UPSTREAM_HTTP2_RESET, UPSTREAM_HTTP2_GOAWAY] {
            let response = UpstreamResponse::Prefetched {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                version: Version::HTTP_2,
                content_length: None,
                stream: Box::pin(stream::iter([
                    Ok(Bytes::from_static(
                        b"data: {\"type\":\"response.created\"}\n\n",
                    )),
                    Err(error_code),
                ])),
            }
            .with_body_timeouts(
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(1),
            );
            let mut stream = response.bytes_stream();
            assert!(stream.next().await.unwrap().is_ok());
            assert_eq!(stream.next().await, Some(Err(error_code)));
            assert!(stream.next().await.is_none());
        }
    }

    impl Stream for PendingBody {
        type Item = Result<Bytes, &'static str>;

        fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    fn delayed_body(delays: Vec<std::time::Duration>) -> UpstreamResponse {
        let stream = stream::iter(delays).then(|delay| async move {
            tokio::time::sleep(delay).await;
            Ok(Bytes::from_static(b"chunk"))
        });
        UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ten_minute_stream_progress_survives_and_reset_is_terminal_once() {
        let started = tokio::time::Instant::now();
        let parts = delayed_body(vec![std::time::Duration::from_secs(30); 20]).into_parts();
        let response = UpstreamResponse::Prefetched {
            status: parts.status,
            headers: parts.headers,
            version: parts.version,
            content_length: None,
            stream: Box::pin(
                parts
                    .stream
                    .chain(stream::iter([Err(UPSTREAM_HTTP2_RESET)])),
            ),
        }
        .with_body_timeouts(
            started + std::time::Duration::from_secs(900),
            std::time::Duration::from_secs(60),
        );
        let mut body = response.bytes_stream();
        for _ in 0..20 {
            assert_eq!(body.next().await, Some(Ok(Bytes::from_static(b"chunk"))));
        }
        assert_eq!(
            tokio::time::Instant::now() - started,
            std::time::Duration::from_secs(600)
        );
        assert_eq!(body.next().await, Some(Err(UPSTREAM_HTTP2_RESET)));
        assert!(body.next().await.is_none());
    }

    #[tokio::test]
    async fn locally_cancelled_http2_stream_is_not_remote_reset_evidence() {
        let (client_io, server_io) = tokio::io::duplex(16 * 1024);
        let server = tokio::spawn(async move {
            let mut connection = http2::server::handshake(server_io).await.unwrap();
            while connection.accept().await.is_some() {}
        });
        let (sender, connection) = http2::client::handshake(client_io).await.unwrap();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut sender = sender.ready().await.unwrap();
        let request = http::Request::post("https://example.test/v1/responses")
            .body(())
            .unwrap();
        let (response, mut request_body) = sender.send_request(request, false).unwrap();
        request_body.send_reset(http2::Reason::CANCEL);
        let error = tokio::time::timeout(std::time::Duration::from_secs(3), response)
            .await
            .expect("local cancellation must terminate")
            .unwrap_err();
        let evidence = codex_http2_error(&error).expect("local reset retains typed evidence");
        assert!(evidence.is_reset());
        assert!(!evidence.is_remote());
        assert!(!evidence.is_library());
        assert_eq!(evidence.reason(), Some(u32::from(http2::Reason::CANCEL)));
        assert_eq!(codex_http2_failure(&error), Some(CodexHttp2Failure::Reset));
        driver.abort();
        server.abort();
    }

    #[test]
    fn io_reset_and_bare_reason_do_not_claim_http2_frame_evidence() {
        let error = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert!(codex_http2_error(&error).is_none());
        assert!(codex_http2_error(&http2::Error::from(http2::Reason::CANCEL)).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn read_timeout_starts_after_headers_and_resets_after_body_progress() {
        let now = tokio::time::Instant::now();
        let response = delayed_body(vec![
            std::time::Duration::from_millis(900),
            std::time::Duration::from_millis(900),
            std::time::Duration::from_millis(1_001),
        ])
        .with_body_timeouts(
            now + std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(1),
        );
        let mut body = response.bytes_stream();
        assert!(body.next().await.unwrap().is_ok());
        assert!(body.next().await.unwrap().is_ok());
        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_READ_TIMEOUT));
        assert!(body.next().await.is_none());
        assert_eq!(
            tokio::time::Instant::now() - now,
            std::time::Duration::from_millis(2_800)
        );
    }

    fn largest_representable_read_timeout(now: tokio::time::Instant) -> std::time::Duration {
        let mut minimum = 0_u64;
        let mut maximum = u64::MAX;
        while minimum < maximum {
            let midpoint = minimum + (maximum - minimum) / 2 + 1;
            if now
                .checked_add(std::time::Duration::from_secs(midpoint))
                .is_some()
            {
                minimum = midpoint;
            } else {
                maximum = midpoint - 1;
            }
        }
        std::time::Duration::from_secs(minimum)
    }

    #[tokio::test(start_paused = true)]
    async fn first_read_overflow_after_send_uses_the_frozen_request_deadline() {
        let started = tokio::time::Instant::now();
        let read_timeout = largest_representable_read_timeout(started);
        assert!(started.checked_add(read_timeout).is_some());
        let request_deadline = started + std::time::Duration::from_secs(10);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(
            tokio::time::Instant::now()
                .checked_add(read_timeout)
                .is_none()
        );
        let response = delayed_body(vec![std::time::Duration::from_secs(20)])
            .with_body_timeouts(request_deadline, read_timeout);
        let mut body = response.bytes_stream();
        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_REQUEST_TIMEOUT));
        assert!(body.next().await.is_none());
        assert_eq!(tokio::time::Instant::now(), request_deadline);
    }

    #[tokio::test(start_paused = true)]
    async fn progress_read_overflow_uses_the_frozen_request_deadline() {
        let started = tokio::time::Instant::now();
        let read_timeout = largest_representable_read_timeout(started);
        assert!(started.checked_add(read_timeout).is_some());
        let request_deadline = started + std::time::Duration::from_secs(10);
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: Version::HTTP_11,
            content_length: None,
            stream: Box::pin(
                stream::iter(vec![
                    Ok(Bytes::from_static(b"first")),
                    Ok(Bytes::from_static(b"second")),
                ])
                .chain(stream::pending()),
            ),
        }
        .with_body_timeouts(request_deadline, read_timeout);
        let mut body = response.bytes_stream();
        assert!(body.next().await.unwrap().is_ok());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(body.next().await.unwrap().is_ok());
        assert!(
            tokio::time::Instant::now()
                .checked_add(read_timeout)
                .is_none()
        );
        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_REQUEST_TIMEOUT));
        assert!(body.next().await.is_none());
        assert_eq!(tokio::time::Instant::now(), request_deadline);
    }

    #[tokio::test(start_paused = true)]
    async fn first_read_timeout_starts_when_headers_arrive() {
        let headers_arrived = tokio::time::Instant::now();
        let response = delayed_body(vec![std::time::Duration::from_secs(2)]).with_body_timeouts(
            headers_arrived + std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(1),
        );
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;

        let mut body = response.bytes_stream();
        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_READ_TIMEOUT));
        assert_eq!(
            tokio::time::Instant::now() - headers_arrived,
            std::time::Duration::from_secs(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn request_deadline_is_not_restarted_when_headers_become_a_body() {
        let send_started = tokio::time::Instant::now();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let response = delayed_body(vec![std::time::Duration::from_secs(2)]).with_body_timeouts(
            send_started + std::time::Duration::from_secs(3),
            std::time::Duration::from_secs(5),
        );
        let mut body = response.bytes_stream();
        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_REQUEST_TIMEOUT));
        assert_eq!(
            tokio::time::Instant::now() - send_started,
            std::time::Duration::from_secs(3)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn continuously_ready_body_cannot_cross_the_absolute_request_deadline() {
        let started = tokio::time::Instant::now();
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::repeat(Ok(Bytes::from_static(b"chunk")))),
        }
        .with_body_timeouts(
            started + std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(10),
        );
        let mut body = response.bytes_stream();
        assert!(body.next().await.unwrap().is_ok());

        tokio::time::advance(std::time::Duration::from_secs(1)).await;

        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_REQUEST_TIMEOUT));
        assert!(body.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn request_timeout_drops_the_underlying_body_before_returning_error() {
        let dropped = Arc::new(AtomicBool::new(false));
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: Version::HTTP_11,
            content_length: None,
            stream: Box::pin(PendingBody {
                _probe: DropProbe(dropped.clone()),
            }),
        }
        .with_body_timeouts(
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(10),
        );
        let mut body = response.bytes_stream();

        tokio::time::advance(std::time::Duration::from_secs(1)).await;

        assert_eq!(body.next().await.unwrap(), Err(UPSTREAM_REQUEST_TIMEOUT));
        assert!(
            dropped.load(Ordering::SeqCst),
            "timeout must release the underlying upstream body before the caller settles"
        );
        drop(body);
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_progress_wins_at_the_read_inactivity_boundary() {
        let started = tokio::time::Instant::now();
        let response = UpstreamResponse::Prefetched {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            version: Version::HTTP_2,
            content_length: None,
            stream: Box::pin(stream::iter([Ok(Bytes::from_static(b"buffered"))])),
        }
        .with_body_timeouts(
            started + std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(1),
        );
        let mut body = response.bytes_stream();

        tokio::time::advance(std::time::Duration::from_secs(1)).await;

        assert_eq!(
            body.next().await.unwrap(),
            Ok(Bytes::from_static(b"buffered"))
        );
        assert!(body.next().await.is_none());
    }
}
