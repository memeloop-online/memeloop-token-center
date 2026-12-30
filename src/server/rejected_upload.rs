//! Deliver an HTTP/1 rejection before disposing of an unread upload.
//!
//! Hyper 1.11's h1 `poll_drain_or_close_read` tries only one body read after
//! the receiver is dropped. Closing the socket with unread TCP data can then
//! reset the peer's connection, hiding an already-written 413 from an ingress.
//! On this path, send the write FIN first, then briefly discard incoming bytes.
//! This is transport cleanup, never request admission or application buffering.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::Sleep,
};

const REJECTED_UPLOAD_LINGER: Duration = Duration::from_secs(1);
const DISCARD_BUFFER_BYTES: usize = 8 * 1024;
const MAX_READS_PER_POLL: usize = 8;

pub(super) struct RejectionIo {
    stream: OwnedWriteHalf,
    peer: Arc<Http1Peer>,
    deadline: Option<Pin<Box<Sleep>>>,
}

pub(super) struct Http1Peer {
    pub(super) rejected: AtomicBool,
    // Hyper and its HTTP/1 service are polled by the same connection task.
    // Share only the read half; no lock spans a suspension or a write.
    read: Mutex<OwnedReadHalf>,
}

impl Http1Peer {
    fn poll_read(&self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let mut read = self.read.lock().unwrap_or_else(|e| e.into_inner());
        Pin::new(&mut *read).poll_read(cx, buf)
    }

    pub(super) async fn disconnected(&self) {
        std::future::poll_fn(|cx| {
            let read = self.read.lock().unwrap_or_else(|e| e.into_inner());
            let mut byte = [0];
            match read.as_ref().poll_peek(cx, &mut ReadBuf::new(&mut byte)) {
                Poll::Ready(Ok(0) | Err(_)) => Poll::Ready(()),
                // The body or a pipelined request belongs to Hyper. Never
                // consume it or self-wake on a socket with bytes remaining.
                _ => Poll::Pending,
            }
        })
        .await
    }
}

impl RejectionIo {
    pub(super) fn new(stream: TcpStream) -> (Self, Arc<Http1Peer>) {
        let (read, stream) = stream.into_split();
        let peer = Arc::new(Http1Peer {
            rejected: AtomicBool::new(false),
            read: Mutex::new(read),
        });
        (
            Self {
                stream,
                peer: peer.clone(),
                deadline: None,
            },
            peer,
        )
    }
}

impl AsyncRead for RejectionIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.peer.poll_read(cx, buffer)
    }
}

impl AsyncWrite for RejectionIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Hyper flushes the response before shutdown. Do not wait for a body
        // byte (or send 100 Continue) before making its final response visible.
        std::task::ready!(Pin::new(&mut self.stream).poll_shutdown(cx))?;
        if !self.peer.rejected.load(Ordering::Relaxed) {
            return Poll::Ready(Ok(()));
        }
        let deadline = self
            .deadline
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(REJECTED_UPLOAD_LINGER)));
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        let mut discard = [0_u8; DISCARD_BUFFER_BYTES];
        for _ in 0..MAX_READS_PER_POLL {
            let mut buffer = ReadBuf::new(&mut discard);
            match self.peer.poll_read(cx, &mut buffer) {
                Poll::Ready(Ok(())) if !buffer.filled().is_empty() => {}
                Poll::Ready(_) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
        // A continuously writable sender must not monopolize an executor or
        // prevent the absolute deadline from being polled.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
