//! RFC 6455 over the account's existing HTTP/1 TLS and proxy transport.
use futures_util::{FutureExt, SinkExt, StreamExt};
use http::{StatusCode, header};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

mod observed;
use observed::Observed;

pub(in crate::api) type Socket<S = reqwest::Upgraded> = WebSocketStream<Observed<S>>;
pub(in crate::api) enum Handshake {
    Connected(Box<Socket>),
    Rejected(reqwest::Response),
}

pub(in crate::api) struct Connect<'a> {
    pub(in crate::api) client: &'a reqwest::Client,
    pub(in crate::api) request_id: uuid::Uuid,
    pub(in crate::api) attempts: usize,
    pub(in crate::api) delay: std::time::Duration,
}

pub(in crate::api) async fn connect(
    plan: Connect<'_>,
    mut request: reqwest::Request,
) -> Result<Handshake, &'static str> {
    *request.method_mut() = http::Method::GET;
    *request.body_mut() = None;
    *request.version_mut() = http::Version::HTTP_11;
    let headers = request.headers_mut();
    headers.remove(header::CONTENT_TYPE);
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::ACCEPT);
    headers.insert(
        header::CONNECTION,
        http::HeaderValue::from_static("Upgrade"),
    );
    headers.insert(header::UPGRADE, http::HeaderValue::from_static("websocket"));
    headers.insert(
        header::SEC_WEBSOCKET_VERSION,
        http::HeaderValue::from_static("13"),
    );
    // Only the empty GET is repeatable. The enclosing send deadline covers
    // every attempt and delay; the caller sends create only after we return.
    let mut attempt = 1;
    let upgraded = loop {
        let key = generate_key();
        request.headers_mut().insert(
            header::SEC_WEBSOCKET_KEY,
            key.parse().map_err(|_| "websocket_key")?,
        );
        let get = request.try_clone().ok_or("websocket_connect")?;
        let (stage, error) = match plan.client.execute(get).await {
            Ok(response)
                if response.status().is_client_error() || response.status().is_server_error() =>
            {
                return Ok(Handshake::Rejected(response));
            }
            Ok(response) => {
                validate_upgrade(&response, &derive_accept_key(key.as_bytes()))?;
                match response.upgrade().await {
                    Ok(upgraded) => break upgraded,
                    Err(error) => ("websocket_upgrade_failed", error),
                }
            }
            Err(error) => ("websocket_connect", error),
        };
        let class = crate::simple_http::classify_transport(&error);
        let retry =
            attempt < plan.attempts && (class.timeout || class.unreachable || class.interrupted);
        tracing::warn!(
            request_id = %plan.request_id, connect_attempt = attempt,
            stage, cause = class.stage(), retry, "upstream websocket handshake failed"
        );
        if !retry {
            return Err(stage);
        }
        attempt += 1;
        tokio::time::sleep(plan.delay).await;
    };
    Ok(Handshake::Connected(Box::new(
        WebSocketStream::from_raw_socket(
            Observed::new(upgraded),
            Role::Client,
            Some(
                WebSocketConfig::default()
                    .max_message_size(Some(crate::provider::SseFramingLimits::DEFAULT_EVENT_BYTES)),
            ),
        )
        .await,
    )))
}

fn validate_upgrade(response: &reqwest::Response, expected: &str) -> Result<(), &'static str> {
    let headers = response.headers();
    if response.status() != StatusCode::SWITCHING_PROTOCOLS
        || !headers
            .get(header::UPGRADE)
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        || !headers.get(header::CONNECTION).is_some_and(|v| {
            v.as_bytes()
                .split(|c| *c == b',')
                .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
        })
        || headers
            .get(header::SEC_WEBSOCKET_ACCEPT)
            .is_none_or(|v| v.as_bytes() != expected.as_bytes())
        || headers.contains_key(header::SEC_WEBSOCKET_EXTENSIONS)
        || headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL)
    {
        return Err("websocket_upgrade_failed");
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::api) enum IdleFailure {
    Closed,
    ResidualFrame,
    PartialMessage,
    ReadError,
    FlushError,
    TaskStopped,
    Expired,
}

// The task owns both halves. Cancellation must also stop a blocked Pong flush.
pub(in crate::api) struct Idle<S = reqwest::Upgraded> {
    pub(in crate::api) disconnected: std::sync::Arc<tokio::sync::Notify>,
    claim: Option<tokio::sync::oneshot::Sender<()>>,
    owner: tokio::task::JoinHandle<Result<Socket<S>, IdleFailure>>,
}

impl<S> Drop for Idle<S> {
    fn drop(&mut self) {
        self.owner.abort();
    }
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static> Idle<S> {
    pub(in crate::api) fn start(mut socket: Socket<S>) -> Self {
        let (claim, mut claimed) = tokio::sync::oneshot::channel();
        let disconnected = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = disconnected.clone();
        let owner = tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    biased;
                    result = &mut claimed => {
                        result.map_err(|_| IdleFailure::TaskStopped)?;
                        return Ok(socket);
                    }
                    frame = socket.next() => frame,
                };
                if let Err(reason) = handle_idle(&mut socket, frame).await {
                    if matches!(
                        reason,
                        IdleFailure::Closed | IdleFailure::ReadError | IdleFailure::FlushError
                    ) {
                        // Retain the wakeup even if the owner exits before commit returns.
                        signal.notify_one();
                    }
                    return Err(reason);
                }
                tokio::task::yield_now().await;
            }
        });
        Self {
            disconnected,
            claim: Some(claim),
            owner,
        }
    }

    pub(in crate::api) async fn resume(mut self) -> Result<Socket<S>, IdleFailure> {
        // The owner may already have exited with the actual failure reason.
        if let Some(claim) = self.claim.take() {
            let _ = claim.send(());
        }
        let mut socket = (&mut self.owner)
            .await
            .map_err(|_| IdleFailure::TaskStopped)??;
        reusable(&mut socket).await?;
        Ok(socket)
    }
}

async fn handle_idle<S>(
    socket: &mut WebSocketStream<S>,
    frame: Option<tokio_tungstenite::tungstenite::Result<Message>>,
) -> Result<(), IdleFailure>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    match frame {
        // Tungstenite queued the matching Pong during read.
        Some(Ok(Message::Ping(_))) => socket.flush().await.map_err(|_| IdleFailure::FlushError),
        Some(Ok(Message::Pong(_))) => Ok(()),
        None | Some(Ok(Message::Close(_))) => Err(IdleFailure::Closed),
        Some(Ok(_)) => Err(IdleFailure::ResidualFrame),
        Some(Err(_)) => Err(IdleFailure::ReadError),
    }
}

// Drain frames queued across handoff. A quiet socket is not proof of liveness:
// once send starts, even a write error must remain delivery-unknown.
async fn reusable<S>(socket: &mut Socket<S>) -> Result<(), IdleFailure>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    while let Some(frame) = socket.next().now_or_never() {
        handle_idle(socket, frame).await?;
        tokio::task::yield_now().await;
    }
    if !socket.get_ref().between_messages() {
        return Err(IdleFailure::PartialMessage);
    }
    socket.flush().await.map_err(|_| IdleFailure::FlushError)
}

pub(in crate::api) async fn send(
    socket: &mut (impl futures_util::Sink<Message> + Unpin),
    frame: bytes::Bytes,
) -> Result<(), &'static str> {
    socket
        .send(Message::Text(
            frame.try_into().map_err(|_| "invalid_websocket_message")?,
        ))
        .await
        .map_err(|_| "websocket_delivery_unknown")
}

pub(in crate::api) async fn read(
    socket: &mut (
             impl futures_util::Stream<Item = tokio_tungstenite::tungstenite::Result<Message>> + Unpin
         ),
) -> Result<serde_json::Value, &'static str> {
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(frame))) => {
                return super::parse_unique_json(frame.as_bytes()).map_err(|_| "invalid_json");
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            None => return Err("eof"),
            Some(Ok(Message::Close(_))) => return Err("close_frame"),
            Some(Ok(_)) => return Err("unexpected_frame"),
            Some(Err(error)) => {
                return Err(match error {
                    Error::Io(error) => match error.kind() {
                        std::io::ErrorKind::ConnectionReset => "connection_reset",
                        std::io::ErrorKind::UnexpectedEof => "unexpected_eof",
                        std::io::ErrorKind::TimedOut => "timeout",
                        _ => "io",
                    },
                    Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => "missing_close",
                    Error::Protocol(_) => "protocol",
                    Error::Capacity(_) => "capacity",
                    Error::ConnectionClosed | Error::AlreadyClosed => "closed",
                    _ => "other",
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, DuplexStream, duplex};

    #[tokio::test]
    async fn read_failure_classes_do_not_include_frame_or_error_text() {
        use futures_util::stream;
        use tokio_tungstenite::tungstenite::Error;
        for (frame, class) in [
            (Ok(Message::Close(None)), "close_frame"),
            (Ok(Message::Binary("private".into())), "unexpected_frame"),
            (Ok(Message::Text("private".into())), "invalid_json"),
            (Err(Error::Io(std::io::Error::other("private"))), "io"),
        ] {
            let mut frames = stream::iter([Ok(Message::Ping(Default::default())), frame]);
            assert_eq!(read(&mut frames).await.unwrap_err(), class);
            assert_eq!(read(&mut frames).await.unwrap_err(), "eof");
        }
    }

    async fn pair() -> (Socket<DuplexStream>, WebSocketStream<DuplexStream>) {
        let (client, server) = duplex(1024);
        (
            WebSocketStream::from_raw_socket(Observed::new(client), Role::Client, None).await,
            WebSocketStream::from_raw_socket(server, Role::Server, None).await,
        )
    }

    #[tokio::test]
    async fn websocket_idle_eof_wakes_only_its_owner_and_preserves_resume_failure() {
        let (client, server) = pair().await;
        let (other, _other_server) = pair().await;
        let idle = Idle::start(client);
        let other = Idle::start(other);
        drop(server);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            idle.disconnected.notified(),
        )
        .await
        .unwrap();
        assert!(other.disconnected.notified().now_or_never().is_none());
        assert!(matches!(
            idle.resume().await,
            Err(IdleFailure::Closed | IdleFailure::ReadError)
        ));
        other.resume().await.unwrap();
    }

    #[tokio::test]
    async fn websocket_idle_answers_before_resume_then_hands_back_same_socket() {
        let (client, mut server) = pair().await;
        let idle = Idle::start(client);
        for payload in ["one", "two"] {
            server.send(Message::Ping(payload.into())).await.unwrap();
            let pong = tokio::time::timeout(std::time::Duration::from_secs(2), server.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(pong, Message::Pong(payload.into()));
        }
        let mut client = idle.resume().await.unwrap();
        send(&mut client, "{}".into()).await.unwrap();
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            Message::Text("{}".into())
        );
        assert!(server.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn websocket_idle_rejects_partial_text_read_ahead_with_terminal() {
        for prefix in [
            &b"\x81"[..],
            b"\x81\x04la",
            b"\x81\x7e\x01",
            b"\x81\x7f\x00\x00",
        ] {
            let (mut client, mut server) = pair().await;
            let bytes = [&b"\x81\x02{}"[..], prefix].concat();
            server.get_mut().write_all(&bytes).await.unwrap();
            assert_eq!(
                client.next().await.unwrap().unwrap(),
                Message::Text("{}".into())
            );
            assert!(client.next().now_or_never().is_none());
            assert!(matches!(
                Idle::start(client).resume().await,
                Err(IdleFailure::PartialMessage)
            ));
        }
    }

    #[tokio::test]
    async fn websocket_idle_ping_does_not_clear_unfinished_text_fragment() {
        let (client, mut server) = pair().await;
        let idle = Idle::start(client);
        server
            .get_mut()
            .write_all(b"\x01\x02la\x89\x01p")
            .await
            .unwrap();
        let pong = tokio::time::timeout(std::time::Duration::from_secs(2), server.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(pong, Message::Pong("p".into()));
        assert!(matches!(
            idle.resume().await,
            Err(IdleFailure::PartialMessage)
        ));
    }

    #[tokio::test]
    async fn websocket_idle_accepts_completed_fragmented_turn_with_ping() {
        let (mut client, mut server) = pair().await;
        server
            .get_mut()
            .write_all(b"\x01\x01{\x89\x01p\x80\x01}")
            .await
            .unwrap();
        assert_eq!(read(&mut client).await.unwrap(), serde_json::json!({}));
        let _client = Idle::start(client).resume().await.unwrap();
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            Message::Pong("p".into())
        );
    }

    #[tokio::test]
    async fn websocket_idle_rejects_unclaimed_frames_across_handoff() {
        for frame in [Message::Text("late".into()), Message::Binary("late".into())] {
            let (client, mut server) = pair().await;
            let idle = Idle::start(client);
            server.send(frame).await.unwrap();
            assert!(matches!(
                idle.resume().await,
                Err(IdleFailure::ResidualFrame)
            ));
        }
    }

    #[tokio::test]
    async fn websocket_idle_drop_releases_reader() {
        let (client, mut server) = pair().await;
        let idle = Idle::start(client);
        tokio::task::yield_now().await;
        drop(idle);
        let end = tokio::time::timeout(std::time::Duration::from_secs(2), server.next())
            .await
            .unwrap();
        assert!(matches!(end, None | Some(Err(_))));
    }

    #[tokio::test]
    async fn websocket_idle_probe_drains_controls_and_detects_queued_close() {
        let (mut client, mut server) = pair().await;
        server.send(Message::Ping("probe".into())).await.unwrap();
        reusable(&mut client).await.unwrap();
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            Message::Pong("probe".into())
        );
        server
            .send(Message::Pong(Default::default()))
            .await
            .unwrap();
        server.close(None).await.unwrap();
        assert_eq!(reusable(&mut client).await, Err(IdleFailure::Closed));
    }

    #[tokio::test]
    async fn websocket_idle_failure_is_distinct_from_send_race() {
        let (mut client, server) = pair().await;
        drop(server);
        assert_eq!(reusable(&mut client).await, Err(IdleFailure::ReadError));

        let (mut client, server) = pair().await;
        reusable(&mut client).await.unwrap();
        drop(server);
        assert_eq!(
            send(&mut client, "{}".into()).await,
            Err("websocket_delivery_unknown")
        );
    }
}
