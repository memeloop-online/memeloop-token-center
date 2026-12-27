use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

// Track the wire boundary from upgrade onwards, including read-ahead past a
// terminal event. Tungstenite still owns validation and message assembly.
pub(in crate::api) struct Observed<S> {
    inner: S,
    boundary: Boundary,
}

impl<S> Observed<S> {
    pub(super) fn new(inner: S) -> Self {
        Self {
            inner,
            boundary: Boundary::default(),
        }
    }

    pub(super) fn between_messages(&self) -> bool {
        let b = &self.boundary;
        b.used == 0 && b.remaining == 0 && !b.fragmented
    }
}

#[derive(Default)]
struct Boundary {
    header: [u8; 10],
    used: usize,
    remaining: u64,
    fragmented: bool,
}

impl Boundary {
    fn observe(&mut self, mut input: &[u8]) {
        while !input.is_empty() {
            if self.remaining != 0 {
                let skip = self.remaining.min(input.len() as u64);
                self.remaining -= skip;
                input = &input[skip as usize..];
                continue;
            }
            self.header[self.used] = input[0];
            self.used += 1;
            input = &input[1..];
            if self.used < 2 {
                continue;
            }
            let length = self.header[1] & 0x7f;
            let extended = match length {
                126 => 2,
                127 => 8,
                _ => 0,
            };
            if self.used < 2 + extended {
                continue;
            }
            self.remaining = if extended == 0 {
                u64::from(length)
            } else {
                self.header[2..self.used]
                    .iter()
                    .fold(0u64, |n, &byte| (n << 8) | u64::from(byte))
            };
            // Masked server frames are invalid; leave rejection to tungstenite.
            if self.header[1] & 0x80 != 0 {
                self.remaining = self.remaining.saturating_add(4);
            }
            // Only data/continuation FIN ends a fragmented message, never
            // an interleaved Ping/Pong (RFC 6455 §5.4).
            if self.header[0] & 0x08 == 0 {
                self.fragmented = self.header[0] & 0x80 == 0;
            }
            self.used = 0;
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Observed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.inner).poll_read(cx, buf))?;
        self.boundary.observe(&buf.filled()[before..]);
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Observed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
