//! Preserve HTTP/1 half-close except on opted-in reads, and deliver a
//! rejection before disposing of an unread upload.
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
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::Sleep,
};

const REJECTED_UPLOAD_LINGER: Duration = Duration::from_secs(1);
const DISCARD_BUFFER_BYTES: usize = 8 * 1024;
const MAX_READS_PER_POLL: usize = 8;

pub(super) struct RejectionIo {
    stream: TcpStream,
    peer: Arc<Http1Peer>,
    deadline: Option<Pin<Box<Sleep>>>,
}

// One serial HTTP/1 service and its transport share the original single-byte
// rejection flag. A watch ends before the response or a fresh drain deadline.
const IDLE: u8 = 0;
const WATCH: u8 = 1;
const REJECT: u8 = 2;
const DRAIN: u8 = 3;

#[derive(Default)]
pub(super) struct Http1Peer(AtomicU8);

impl Http1Peer {
    pub(super) fn watch(&self) {
        self.0.store(WATCH, Ordering::Relaxed);
    }

    pub(super) fn finish(&self, rejected: bool) {
        self.0
            .store(if rejected { REJECT } else { IDLE }, Ordering::Relaxed);
    }
}

impl RejectionIo {
    pub(super) fn new(stream: TcpStream) -> (Self, Arc<Http1Peer>) {
        let peer = Arc::new(Http1Peer::default());
        (
            Self {
                stream,
                peer: peer.clone(),
                deadline: None,
            },
            peer,
        )
    }

    fn check_abandoned_read(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        let mut byte = [0];
        match self.stream.poll_peek(cx, &mut ReadBuf::new(&mut byte)) {
            Poll::Ready(Err(error)) => return Err(error),
            Poll::Ready(Ok(0)) => return Err(io::ErrorKind::ConnectionAborted.into()),
            Poll::Pending => self.deadline = None,
            Poll::Ready(Ok(_)) => {
                // Never consume a pipelined request. A successful peek does
                // not register a wake and queued bytes can mask a later RST.
                if let Some(error) = self.stream.take_error()? {
                    return Err(error);
                }
                let delay = Duration::from_millis(250);
                let timer = self
                    .deadline
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
                if timer.as_mut().poll(cx).is_ready() {
                    timer.as_mut().reset(tokio::time::Instant::now() + delay);
                    let _ = timer.as_mut().poll(cx);
                }
            }
        }
        Ok(())
    }
}

impl AsyncRead for RejectionIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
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
        // Hyper 1.11 h1::dispatch polls flush even while awaiting response
        // headers. half_close(true) otherwise suppresses its mid-message read.
        match self.peer.0.load(Ordering::Relaxed) {
            WATCH => self.check_abandoned_read(cx)?,
            IDLE | REJECT if self.deadline.is_some() => self.deadline = None,
            _ => {}
        }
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
        match self.peer.0.load(Ordering::Relaxed) {
            REJECT => {
                self.deadline = Some(Box::pin(tokio::time::sleep(REJECTED_UPLOAD_LINGER)));
                self.peer.0.store(DRAIN, Ordering::Relaxed);
            }
            DRAIN => {}
            _ => return Poll::Ready(Ok(())),
        }
        let deadline = self.deadline.as_mut().expect("drain has its own deadline");
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        let mut discard = [0_u8; DISCARD_BUFFER_BYTES];
        for _ in 0..MAX_READS_PER_POLL {
            let mut buffer = ReadBuf::new(&mut discard);
            match Pin::new(&mut self.stream).poll_read(cx, &mut buffer) {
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
