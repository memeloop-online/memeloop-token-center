use axum::body::Bytes;
use futures_util::{Stream, StreamExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MediaBodyReadError {
    Transport,
    TooLarge,
}

/// Collect the exact bytes from the existing response reader. The caller owns
/// content-length checks, archive capture, and protocol-specific settlement.
pub(super) async fn collect_bounded<S, E>(
    stream: S,
    limit: usize,
) -> Result<Bytes, MediaBodyReadError>
where
    S: Stream<Item = Result<Bytes, E>>,
{
    collect_bounded_with_length(stream, limit, None).await
}

/// A bounded declared length is an allocation hint, never permission to skip
/// the cumulative limit or EOF validation. Defer allocation until real bytes
/// arrive so headers alone do not allocate a response-sized buffer.
pub(super) async fn collect_bounded_with_length<S, E>(
    stream: S,
    limit: usize,
    declared_length: Option<u64>,
) -> Result<Bytes, MediaBodyReadError>
where
    S: Stream<Item = Result<Bytes, E>>,
{
    let declared_length = declared_length
        .map(|length| {
            usize::try_from(length)
                .ok()
                .filter(|length| *length <= limit)
                .ok_or(MediaBodyReadError::TooLarge)
        })
        .transpose()?;
    futures_util::pin_mut!(stream);
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| MediaBodyReadError::Transport)?;
        let required = body.len().saturating_add(chunk.len());
        if required > limit {
            return Err(MediaBodyReadError::TooLarge);
        }
        if declared_length.is_some_and(|length| required > length) {
            return Err(MediaBodyReadError::Transport);
        }
        if body.capacity() == 0
            && !chunk.is_empty()
            && let Some(length) = declared_length
        {
            // Allocate once instead of retaining successive growth buffers in
            // the allocator while the borrowed parser/output owns this body.
            body.reserve_exact(length);
        }
        body.extend_from_slice(&chunk);
    }
    if declared_length.is_some_and(|length| body.len() != length) {
        return Err(MediaBodyReadError::Transport);
    }
    Ok(Bytes::from(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn collect_bounded_distinguishes_limit_and_transport() {
        use MediaBodyReadError::{TooLarge, Transport};

        for (chunks, expected) in [
            (vec![], Ok(Bytes::new())),
            (
                vec![Ok(b"ab".as_slice()), Ok(b"cd".as_slice())],
                Ok(Bytes::from_static(b"abcd")),
            ),
            (
                vec![Ok(b"ab".as_slice()), Ok(b"cde".as_slice())],
                Err(TooLarge),
            ),
            (
                vec![Ok(b"ab".as_slice()), Err(()), Ok(b"cd".as_slice())],
                Err(Transport),
            ),
        ] {
            let stream = futures_util::stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| chunk.map(Bytes::from_static)),
            );
            assert_eq!(collect_bounded(stream, 4).await, expected);
        }
    }

    #[tokio::test]
    async fn declared_length_preserves_bytes_and_rejects_incomplete_or_excess_body() {
        use MediaBodyReadError::{TooLarge, Transport};
        for (declared, chunks, expected) in [
            (
                Some(4),
                vec![Ok(b"ab".as_slice()), Ok(b"cd".as_slice())],
                Ok(Bytes::from_static(b"abcd")),
            ),
            (Some(0), vec![], Ok(Bytes::new())),
            (Some(4), vec![Ok(b"ab".as_slice())], Err(Transport)),
            (Some(2), vec![Ok(b"abc".as_slice())], Err(Transport)),
            (Some(4), vec![Ok(b"ab".as_slice()), Err(())], Err(Transport)),
            (None, vec![Ok(b"abcde".as_slice())], Err(TooLarge)),
        ] {
            let stream = futures_util::stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| chunk.map(Bytes::from_static)),
            );
            assert_eq!(
                collect_bounded_with_length(stream, 4, declared).await,
                expected
            );
        }
        let never_read =
            futures_util::stream::poll_fn(|_| -> std::task::Poll<Option<Result<Bytes, ()>>> {
                panic!("oversized declared response must be rejected before polling");
            });
        assert_eq!(
            collect_bounded_with_length(never_read, 4, Some(5)).await,
            Err(TooLarge)
        );
    }
}
