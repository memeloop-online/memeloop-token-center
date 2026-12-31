use std::{
    collections::HashMap,
    env,
    future::Future,
    io,
    net::IpAddr,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::Router;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto,
    service::TowerToHyperService,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};

const MAX_CONNECTIONS: usize = 2_048;
const MAX_HTTP1_HEADERS: usize = 64;
const MAX_HTTP1_BUFFER_BYTES: usize = 64 * 1024;
const MAX_HTTP2_CONCURRENT_STREAMS: u32 = 256;
const MAX_HTTP2_HEADER_LIST_BYTES: u32 = 64 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_DRAIN_LOG_INTERVAL: Duration = Duration::from_secs(30);

mod rejected_upload;

/// Only admission failures that can leave unread upload bytes need lingering.
#[derive(Clone, Copy)]
pub(crate) struct RejectedUpload;

#[derive(Clone, Copy)]
pub struct ServerLimits {
    max_connections: usize,
    max_connections_per_ip: Option<NonZeroUsize>,
    max_http1_headers: usize,
    max_http1_buffer_bytes: usize,
    max_http2_concurrent_streams: u32,
    max_http2_header_list_bytes: u32,
    header_read_timeout: Duration,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            max_connections: MAX_CONNECTIONS,
            max_connections_per_ip: None,
            max_http1_headers: MAX_HTTP1_HEADERS,
            max_http1_buffer_bytes: MAX_HTTP1_BUFFER_BYTES,
            max_http2_concurrent_streams: MAX_HTTP2_CONCURRENT_STREAMS,
            max_http2_header_list_bytes: MAX_HTTP2_HEADER_LIST_BYTES,
            header_read_timeout: HEADER_READ_TIMEOUT,
        }
    }
}

impl ServerLimits {
    pub fn from_env() -> io::Result<Self> {
        let defaults = Self::default();
        Ok(Self {
            max_connections: connection_limit_from_env(
                "MTC_MAX_TCP_CONNECTIONS",
                Semaphore::MAX_PERMITS,
            )?
            .unwrap_or(defaults.max_connections),
            max_connections_per_ip: connection_limit_from_env(
                "MTC_MAX_TCP_CONNECTIONS_PER_IP",
                Semaphore::MAX_PERMITS,
            )?
            .and_then(NonZeroUsize::new),
            max_http2_concurrent_streams: connection_limit_from_env(
                "MTC_MAX_HTTP2_CONCURRENT_STREAMS",
                u32::MAX,
            )?
            .unwrap_or(defaults.max_http2_concurrent_streams),
            ..defaults
        })
    }
}

fn connection_limit_from_env<T>(name: &'static str, max: T) -> io::Result<Option<T>>
where
    T: std::str::FromStr + From<u8> + PartialOrd + std::fmt::Display,
{
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(None),
        value => parse_connection_limit(name, value.as_deref().ok(), max).map(Some),
    }
}

fn parse_connection_limit<T>(name: &str, value: Option<&str>, max: T) -> io::Result<T>
where
    T: std::str::FromStr + From<u8> + PartialOrd + std::fmt::Display,
{
    value
        .and_then(|value| value.parse::<T>().ok())
        .filter(|value| *value >= T::from(1) && *value <= max)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be an integer from 1 to {max}"),
            )
        })
}

struct PeerConnectionGuard {
    peer: IpAddr,
    peers: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl PeerConnectionGuard {
    fn try_new(
        peer: IpAddr,
        peers: Arc<Mutex<HashMap<IpAddr, usize>>>,
        per_ip_limit: usize,
    ) -> Option<Self> {
        {
            let mut counts = peers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let count = counts.entry(peer).or_default();
            if *count >= per_ip_limit {
                return None;
            }
            *count += 1;
        }
        Some(Self { peer, peers })
    }
}

impl Drop for PeerConnectionGuard {
    fn drop(&mut self) {
        let mut counts = self
            .peers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(count) = counts.get_mut(&self.peer) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.peer);
            }
        }
    }
}

fn connection_builder(limits: ServerLimits) -> auto::Builder<TokioExecutor> {
    let mut builder = auto::Builder::new(TokioExecutor::new());
    builder
        .http1()
        // A completed upload may send FIN while authentication/admission is
        // still producing the response. Preserve the response side of TCP.
        .half_close(true)
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_read_timeout)
        .max_headers(limits.max_http1_headers)
        .max_buf_size(limits.max_http1_buffer_bytes);
    builder
        .http2()
        .max_concurrent_streams(limits.max_http2_concurrent_streams)
        .max_header_list_size(limits.max_http2_header_list_bytes);
    builder
}

fn cancel_read_on_close<B>(request: &hyper::Request<B>) -> bool {
    // FIN alone is ambiguous. Only a caller explicitly giving up its right
    // to a half-closed response may cancel one of these read operations.
    if !matches!(
        (request.method().as_str(), request.uri().path()),
        ("POST", "/internal/v1/requests/query")
            | ("GET", "/internal/v1/upstreams" | "/self/v1/stats")
    ) {
        return false;
    }
    let values = request.headers().get_all("x-mtc-cancel-on-close");
    let mut values = values.iter();
    values.next().is_some_and(|v| v == "1") && values.next().is_none()
}

pub async fn serve<F>(listener: TcpListener, app: Router, shutdown: F) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    serve_with_limits(listener, app, shutdown, ServerLimits::default()).await
}

pub async fn serve_with_limits<F>(
    listener: TcpListener,
    app: Router,
    shutdown: F,
    limits: ServerLimits,
) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    let permits = Arc::new(Semaphore::new(limits.max_connections));
    // An ingress can present many clients as a single TCP peer. Track peers
    // only when an explicit cap is stricter than the global connection cap.
    let peer_limit = limits
        .max_connections_per_ip
        .map(NonZeroUsize::get)
        .filter(|&limit| limit < limits.max_connections)
        .map(|limit| (limit, Arc::new(Mutex::new(HashMap::new()))));
    let (shutdown_sender, _) = watch::channel(false);
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if result.is_err() {
                    tracing::warn!(error_code = "connection_task_failed", "HTTP connection task stopped unexpectedly");
                }
            }
            permit = permits.clone().acquire_owned() => {
                let permit = permit.map_err(|_| io::Error::other("connection limiter closed"))?;
                let accepted = tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        drop(permit);
                        break;
                    }
                    accepted = listener.accept() => accepted,
                };
                let (stream, peer) = accepted?;
                let guard = if let Some((limit, peers)) = &peer_limit {
                    let Some(guard) = PeerConnectionGuard::try_new(peer.ip(), peers.clone(), *limit)
                    else {
                        continue;
                    };
                    Some(guard)
                } else {
                    None
                };
                let (stream, peer) = rejected_upload::RejectionIo::new(stream);
                let service = TowerToHyperService::new(app.clone());
                let service = hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let service = service.clone();
                    let peer = peer.clone();
                    async move {
                        let http1 = matches!(
                            request.version(),
                            hyper::Version::HTTP_10 | hyper::Version::HTTP_11
                        );
                        // Only one HTTP/1 service future runs at once. Disarm
                        // before returning its headers or reusing the socket.
                        let watch = http1 && cancel_read_on_close(&request);
                        if watch {
                            peer.watch();
                        }
                        let mut response = hyper::service::Service::call(&service, request).await?;
                        let rejected = http1 && response.extensions_mut().remove::<RejectedUpload>().is_some();
                        if watch || rejected {
                            peer.finish(rejected);
                        }
                        if rejected {
                            response.headers_mut().insert(
                                hyper::header::CONNECTION,
                                hyper::header::HeaderValue::from_static("close"),
                            );
                        }
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                let builder = connection_builder(limits);
                let mut connection_shutdown = shutdown_sender.subscribe();
                connections.spawn(async move {
                    let connection = builder.serve_connection_with_upgrades(
                        TokioIo::new(stream),
                        service,
                    );
                    tokio::pin!(connection);
                    let result = tokio::select! {
                        result = &mut connection => result,
                        changed = connection_shutdown.changed() => {
                            if changed.is_ok() {
                                connection.as_mut().graceful_shutdown();
                            }
                            connection.await
                        }
                    };
                    drop(guard);
                    drop(permit);
                    if result.is_err() {
                        tracing::debug!(error_code = "connection_protocol_error", "HTTP connection closed");
                    }
                });
            }
        }
    }

    drain_connections(&mut connections, &shutdown_sender).await;
    Ok(())
}

async fn drain_connections(connections: &mut JoinSet<()>, shutdown: &watch::Sender<bool>) {
    let started = Instant::now();
    log_shutdown_drain("started", started, connections.len());
    let _ = shutdown.send(true);
    let mut progress = tokio::time::interval_at(
        started + SHUTDOWN_DRAIN_LOG_INTERVAL,
        SHUTDOWN_DRAIN_LOG_INTERVAL,
    );
    progress.set_missed_tick_behavior(MissedTickBehavior::Skip);
    while !connections.is_empty() {
        tokio::select! {
            biased;
            Some(result) = connections.join_next() => {
                if result.is_err() {
                    tracing::warn!(
                        error_code = "connection_task_failed",
                        "HTTP connection task stopped unexpectedly"
                    );
                }
            }
            _ = progress.tick() => {
                log_shutdown_drain("progress", started, connections.len());
            }
        }
    }
    log_shutdown_drain("completed", started, connections.len());
}

fn log_shutdown_drain(phase: &'static str, started: Instant, active_connections: usize) {
    // JoinSet counts remaining connection tasks, including completed tasks not
    // yet joined. It is not a count of model requests, HTTP/2 streams or database
    // sessions. No peer, request, credential or payload identifiers are logged.
    tracing::info!(
        event = "http_shutdown_drain",
        phase,
        active_connections,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "HTTP graceful shutdown drain"
    );
}

#[cfg(test)]
mod tests {
    use std::{io::Write, net::Ipv4Addr, sync::Arc};

    use axum::{Router, routing::get};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::{Semaphore, oneshot},
    };

    use super::*;

    #[derive(Clone, Default)]
    struct LogCapture(Arc<Mutex<Vec<u8>>>);

    impl Write for LogCapture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCapture {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl LogCapture {
        fn fields(&self) -> Vec<serde_json::Value> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].clone()
                })
                .collect()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drain_reports_safe_counts_without_interrupting_connections() {
        let capture = LogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(capture.clone())
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let (shutdown, shutdown_received) = watch::channel(false);
        let (release, held_connection) = oneshot::channel();
        let mut connections = JoinSet::new();
        connections.spawn(async move {
            held_connection.await.unwrap();
        });
        let mut draining = Box::pin(drain_connections(&mut connections, &shutdown));
        assert!(futures_util::poll!(&mut draining).is_pending());
        assert!(*shutdown_received.borrow());
        assert_eq!(capture.fields().len(), 1);

        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(futures_util::poll!(&mut draining).is_pending());
        assert_eq!(
            capture.fields().len(),
            1,
            "no immediate or early progress tick"
        );
        for advance in [1, 30, 120] {
            tokio::time::advance(Duration::from_secs(advance)).await;
            assert!(futures_util::poll!(&mut draining).is_pending());
        }
        assert_eq!(
            capture.fields().len(),
            4,
            "missed ticks must not create a log burst"
        );
        release.send(()).unwrap();
        draining.await;
        let expected = [
            ("started", 1, 0),
            ("progress", 1, 30_000),
            ("progress", 1, 60_000),
            ("progress", 1, 180_000),
            ("completed", 0, 180_000),
        ]
        .map(|(phase, active_connections, elapsed_ms)| {
            serde_json::json!({
                "message": "HTTP graceful shutdown drain",
                "event": "http_shutdown_drain",
                "phase": phase,
                "active_connections": active_connections,
                "elapsed_ms": elapsed_ms,
            })
        });
        assert_eq!(
            capture.fields(),
            expected,
            "only fixed safe fields may be emitted"
        );
    }

    fn test_limits() -> ServerLimits {
        ServerLimits {
            header_read_timeout: Duration::from_millis(100),
            ..ServerLimits::default()
        }
    }

    async fn start_server(
        limits: ServerLimits,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            serve_with_limits(
                listener,
                Router::new().route("/", get(|| async { "ok" })),
                async {
                    let _ = shutdown_receiver.await;
                },
                limits,
            )
            .await
            .unwrap();
        });
        (address, shutdown_sender, task)
    }

    #[tokio::test]
    async fn http1_browser_leave_drops_list_read_but_preserves_upload_response() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (entered, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
        let handler = axum::routing::post(move |body: String| {
            let entered = entered.clone();
            async move {
                assert_eq!(body, "body");
                let (release, waiting) = oneshot::channel::<()>();
                entered.send(release).unwrap();
                waiting.await.unwrap();
                "ok"
            }
        });
        let app = Router::new()
            .route("/internal/v1/requests/query", handler.clone())
            .route("/internal/v1/upstreams", handler);
        let server = tokio::spawn(serve(listener, app, std::future::pending()));
        tokio::time::timeout(Duration::from_secs(5), async {
            const READ: &str = "/internal/v1/requests/query";
            const WRITE: &str = "/internal/v1/upstreams";
            const OPT_IN: &str = "X-MTC-Cancel-On-Close: 1\r\n";
            async fn send(socket: &mut TcpStream, path: &str, opt_in: &str) {
                socket.write_all(format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nSec-Fetch-Site: same-origin\r\n{opt_in}Content-Length: 4\r\n\r\nbo"
                ).as_bytes()).await.unwrap();
                socket.write_all(b"dy").await.unwrap();
            }
            async fn response(socket: &mut TcpStream) {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(socket.read_u8().await.unwrap());
                }
                assert!(head.starts_with(b"HTTP/1.1 200 "));
                let mut body = [0; 2];
                socket.read_exact(&mut body).await.unwrap();
                assert_eq!(&body, b"ok");
            }
            for reset in [false, true] {
                let mut socket = TcpStream::connect(address).await.unwrap();
                send(&mut socket, READ, OPT_IN).await;
                let mut release = arrivals.recv().await.unwrap();
                if reset {
                    // Leave bytes in the kernel after Hyper consumed the
                    // complete first body. Readable is not a disconnect.
                    socket.write_all(b"GET /next HTTP/1.1\r\n").await.unwrap();
                    assert!(tokio::time::timeout(Duration::from_millis(100), release.closed()).await.is_err());
                    socket.set_zero_linger().unwrap();
                }
                drop(socket);
                release.closed().await;
            }
            // The first read cannot opt in a subsequent half-closed read,
            // a duplicate header or a write to the directory on the same socket.
            for (path, metadata) in [(READ, ""), (READ, "X-MTC-Cancel-On-Close: 1\r\nX-MTC-Cancel-On-Close: 1\r\n"), (WRITE, OPT_IN)] {
                let mut socket = TcpStream::connect(address).await.unwrap();
                send(&mut socket, READ, OPT_IN).await;
                let release = arrivals.recv().await.unwrap();
                send(&mut socket, path, metadata).await;
                release.send(()).unwrap();
                response(&mut socket).await;
                let mut release = arrivals.recv().await.unwrap();
                socket.shutdown().await.unwrap();
                assert!(tokio::time::timeout(Duration::from_millis(100), release.closed()).await.is_err());
                release.send(()).unwrap();
                response(&mut socket).await;
            }
        })
        .await
        .expect("EOF should drop only the pending read");
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn incomplete_headers_are_closed_at_the_read_deadline() {
        let (address, shutdown, task) = start_server(test_limits()).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Slow:")
            .await
            .unwrap();

        let mut byte = [0_u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut byte))
            .await
            .expect("slow header connection must be closed");
        assert_eq!(read.unwrap(), 0);
        let _ = shutdown.send(());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn excessive_http1_header_count_is_rejected() {
        let (address, shutdown, task) = start_server(test_limits()).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        let mut request = b"GET / HTTP/1.1\r\nHost: localhost\r\n".to_vec();
        for index in 0..MAX_HTTP1_HEADERS {
            request.extend_from_slice(format!("X-{index}: value\r\n").as_bytes());
        }
        request.extend_from_slice(b"\r\n");
        client.write_all(&request).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(
            response.starts_with(b"HTTP/1.1 431"),
            "unexpected response: {}",
            String::from_utf8_lossy(&response)
        );
        let _ = shutdown.send(());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn shared_tcp_peer_serves_http1_connections_and_http2_streams() {
        const HTTP1_CONNECTIONS: usize = 1_024;
        const HTTP2_CONNECTIONS: usize = 4;
        const STREAMS_PER_CONNECTION: usize = 192;

        tokio::time::timeout(Duration::from_secs(60), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            let (entered, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
            let release = Arc::new(Semaphore::new(0));
            let handler_release = release.clone();
            let app = Router::new().route(
                "/{id}",
                get(move |axum::extract::Path(id): axum::extract::Path<usize>| {
                    let entered = entered.clone();
                    let release = handler_release.clone();
                    async move {
                        entered.send(id).unwrap();
                        release.acquire().await.unwrap().forget();
                        ([("x-request-id", id.to_string())], shared_peer_response(id))
                    }
                }),
            );
            let (shutdown, shutdown_received) = oneshot::channel();
            let server = tokio::spawn(serve(listener, app, async move {
                shutdown_received.await.unwrap();
            }));

            let mut clients = JoinSet::new();
            for id in 0..HTTP1_CONNECTIONS {
                let mut socket = TcpStream::connect(address).await.unwrap();
                let request =
                    format!("GET /{id} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                socket.write_all(request.as_bytes()).await.unwrap();
                clients.spawn(async move {
                    let mut response = Vec::new();
                    socket.read_to_end(&mut response).await.unwrap();
                    let response = std::str::from_utf8(&response).unwrap();
                    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
                    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
                    let id_header = format!("x-request-id: {id}");
                    assert!(
                        headers
                            .lines()
                            .any(|line| line.eq_ignore_ascii_case(&id_header))
                    );
                    assert_eq!(body, shared_peer_response(id));
                });
            }
            release_arrived_requests(&mut arrivals, &release, 0..HTTP1_CONNECTIONS).await;
            while let Some(result) = clients.join_next().await {
                result.unwrap();
            }

            for index in 0..HTTP2_CONNECTIONS {
                let socket = TcpStream::connect(address).await.unwrap();
                clients.spawn(async move {
                    let (mut sender, connection) = h2::client::Builder::new()
                        .handshake::<_, axum::body::Bytes>(socket)
                        .await
                        .unwrap();
                    let driver = tokio::spawn(connection);
                    let first = HTTP1_CONNECTIONS + index * STREAMS_PER_CONNECTION;
                    let mut responses = Vec::with_capacity(STREAMS_PER_CONNECTION);
                    for id in first..first + STREAMS_PER_CONNECTION {
                        sender = sender.ready().await.unwrap();
                        let request = http::Request::builder()
                            .uri(format!("http://{address}/{id}"))
                            .body(())
                            .unwrap();
                        let (response, _) = sender.send_request(request, true).unwrap();
                        responses.push(async move {
                            let mut response = response.await.unwrap();
                            assert_eq!(response.status(), http::StatusCode::OK);
                            assert_eq!(
                                response.headers()["x-request-id"].to_str().unwrap(),
                                id.to_string()
                            );
                            let mut body = Vec::new();
                            while let Some(chunk) = response.body_mut().data().await {
                                let chunk = chunk.unwrap();
                                response
                                    .body_mut()
                                    .flow_control()
                                    .release_capacity(chunk.len())
                                    .unwrap();
                                body.extend_from_slice(&chunk);
                            }
                            assert_eq!(body, shared_peer_response(id).into_bytes());
                        });
                    }
                    futures_util::future::join_all(responses).await;
                    driver.abort();
                });
            }
            release_arrived_requests(
                &mut arrivals,
                &release,
                HTTP1_CONNECTIONS..HTTP1_CONNECTIONS + HTTP2_CONNECTIONS * STREAMS_PER_CONNECTION,
            )
            .await;
            while let Some(result) = clients.join_next().await {
                result.unwrap();
            }
            assert!(
                arrivals.try_recv().is_err(),
                "unexpected extra handler call"
            );
            shutdown.send(()).unwrap();
            server.await.unwrap().unwrap();
        })
        .await
        .expect("all requests must enter the handler before their batch is released");
    }

    fn shared_peer_response(id: usize) -> String {
        // A single burst of tiny DATA frames can exhaust the h2 client's budget
        // for unread frames before the client tasks are polled.
        format!("request-{id} {:0>512}", "")
    }

    async fn release_arrived_requests(
        arrivals: &mut tokio::sync::mpsc::UnboundedReceiver<usize>,
        release: &Semaphore,
        ids: std::ops::Range<usize>,
    ) {
        let mut seen = vec![false; ids.len()];
        for _ in ids.clone() {
            let id = arrivals.recv().await.unwrap();
            assert!(ids.contains(&id), "unexpected request {id}");
            assert!(
                !std::mem::replace(&mut seen[id - ids.start], true),
                "duplicate request {id}"
            );
        }
        release.add_permits(seen.len());
    }

    #[test]
    fn connection_limits_reject_invalid_values() {
        let name = "MTC_MAX_HTTP2_CONCURRENT_STREAMS";
        for value in [None, Some(""), Some("0"), Some("-1"), Some("4294967296")] {
            let error = parse_connection_limit(name, value, u32::MAX).unwrap_err();
            assert!(error.to_string().contains(name));
        }
        assert_eq!(
            parse_connection_limit(name, Some("1"), u32::MAX).unwrap(),
            1
        );
        assert_eq!(
            parse_connection_limit(name, Some("4294967295"), u32::MAX).unwrap(),
            u32::MAX
        );
        let above_permits = (Semaphore::MAX_PERMITS + 1).to_string();
        assert!(
            parse_connection_limit(
                "MTC_MAX_TCP_CONNECTIONS",
                Some(&above_permits),
                Semaphore::MAX_PERMITS,
            )
            .is_err()
        );
    }

    #[test]
    fn per_ip_connection_limit_releases_on_drop() {
        let peers = Arc::new(Mutex::new(HashMap::new()));
        let peer = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let first = PeerConnectionGuard::try_new(peer, peers.clone(), 1).unwrap();
        assert!(PeerConnectionGuard::try_new(peer, peers.clone(), 1).is_none());
        assert_eq!(peers.lock().unwrap().get(&peer), Some(&1));
        drop(first);
        assert!(peers.lock().unwrap().is_empty());
        assert!(PeerConnectionGuard::try_new(peer, peers, 1).is_some());
    }
}
