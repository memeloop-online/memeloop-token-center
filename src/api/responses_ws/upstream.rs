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

pub(in crate::api) type Socket = WebSocketStream<reqwest::Upgraded>;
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
            upgraded,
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

// Inspect only already available input. A quiet socket is not proof of liveness:
// once send starts, even a write error must remain delivery-unknown.
pub(in crate::api) async fn reusable<S>(socket: &mut WebSocketStream<S>) -> bool
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        match socket.next().now_or_never() {
            None => return socket.flush().await.is_ok(),
            Some(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {
                tokio::task::yield_now().await;
            }
            // Unclaimed data must not be attributed to the next turn either.
            Some(_) => return false,
        }
    }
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

pub(in crate::api) async fn read<E>(
    socket: &mut (impl futures_util::Stream<Item = Result<Message, E>> + Unpin),
) -> std::io::Result<serde_json::Value> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(frame))) => {
                return super::parse_unique_json(frame.as_bytes()).map_err(std::io::Error::other);
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            _ => return Err(std::io::Error::other("websocket_stream_interrupted")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{DuplexStream, duplex};

    async fn pair() -> (WebSocketStream<DuplexStream>, WebSocketStream<DuplexStream>) {
        let (client, server) = duplex(1024);
        (
            WebSocketStream::from_raw_socket(client, Role::Client, None).await,
            WebSocketStream::from_raw_socket(server, Role::Server, None).await,
        )
    }

    #[tokio::test]
    async fn websocket_idle_probe_drains_controls_and_detects_queued_close() {
        let (mut client, mut server) = pair().await;
        server.send(Message::Ping("probe".into())).await.unwrap();
        assert!(reusable(&mut client).await);
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            Message::Pong("probe".into())
        );
        server
            .send(Message::Pong(Default::default()))
            .await
            .unwrap();
        server.close(None).await.unwrap();
        assert!(!reusable(&mut client).await);
    }

    #[tokio::test]
    async fn websocket_idle_failure_is_distinct_from_send_race() {
        let (mut client, server) = pair().await;
        drop(server);
        assert!(!reusable(&mut client).await);

        let (mut client, server) = pair().await;
        assert!(reusable(&mut client).await);
        drop(server);
        assert_eq!(
            send(&mut client, "{}".into()).await,
            Err("websocket_delivery_unknown")
        );
    }
}
