//! RFC 6455 over the account's existing HTTP/1 TLS and proxy transport.
use futures_util::{SinkExt, StreamExt};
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

pub(in crate::api) async fn connect(
    client: &reqwest::Client,
    mut request: reqwest::Request,
) -> Result<Handshake, &'static str> {
    let key = generate_key();
    let expected = derive_accept_key(key.as_bytes());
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
    headers.insert(
        header::SEC_WEBSOCKET_KEY,
        key.parse().map_err(|_| "websocket_key")?,
    );
    let response = client
        .execute(request)
        .await
        .map_err(|_| "websocket_connect")?;
    if response.status().is_client_error() || response.status().is_server_error() {
        return Ok(Handshake::Rejected(response));
    }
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
    let upgraded = response
        .upgrade()
        .await
        .map_err(|_| "websocket_upgrade_failed")?;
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
