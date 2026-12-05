//! A request body that comes chunk by chunk, from a stream the caller hands in (feature
//! `stream`).
//!
//! The caller's stream has an error type of its own, which cannot be kept: the body is held
//! as one type, whatever the caller wrote. So the chunks are boxed with the error widened to
//! a boxed one ([`ByteStream`]), which is what [`reqwest::Body::wrap_stream`] takes.

use bytes::Bytes;
use futures_core::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};

/// The error a chunk of a caller's stream can fail with, as the body holds it: whatever it
/// was, boxed.
pub(crate) type ChunkError = Box<dyn std::error::Error + Send + Sync>;

/// The body of a request that is handed to the transport as it arrives: a stream of chunks,
/// boxed, with the caller's error type widened.
pub(crate) type ByteStream =
    Pin<Box<dyn Stream<Item = Result<Bytes, ChunkError>> + Send + 'static>>;

/// Widens the error of a stream of body chunks, so a caller's own error type fits the one
/// [`ByteStream`] is written in.
///
/// The stream is boxed before it is held: `Pin<Box<S>>` is `Unpin` whichever `S` is, so the
/// inner stream can be polled through a plain `&mut` and nothing here needs `unsafe`.
struct Widen<S>(Pin<Box<S>>);

impl<S, E> Stream for Widen<S>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    type Item = Result<Bytes, ChunkError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .0
            .as_mut()
            .poll_next(cx)
            .map(|item| item.map(|chunk| chunk.map_err(|e| Box::new(e) as ChunkError)))
    }
}

/// Boxes `stream` as the body of a request: the chunks and their errors as [`ByteStream`]
/// holds them.
pub(crate) fn widen<S, E>(stream: S) -> ByteStream
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    Box::pin(Widen(Box::pin(stream)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::io;

    /// A stream of chunks, kept in memory: what a caller hands in.
    struct Chunks(VecDeque<Result<&'static [u8], io::Error>>);

    impl Stream for Chunks {
        type Item = Result<Bytes, io::Error>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(
                self.0
                    .pop_front()
                    .map(|chunk| chunk.map(Bytes::from_static)),
            )
        }
    }

    #[tokio::test]
    async fn the_chunks_come_through_in_order() {
        let chunks = Chunks(VecDeque::from([
            Ok(&b"one "[..]),
            Err(io::Error::other("a broken source")),
            Ok(&b"two"[..]),
        ]));
        let mut body = widen(chunks);
        let mut seen: Vec<Result<Vec<u8>, ChunkError>> = Vec::new();
        while let Some(item) = std::future::poll_fn(|cx| body.as_mut().poll_next(cx)).await {
            seen.push(item.map(|chunk| chunk.to_vec()));
        }
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0].as_ref().unwrap(), b"one ");
        assert_eq!(seen[1].as_ref().unwrap_err().to_string(), "a broken source");
        assert_eq!(seen[2].as_ref().unwrap(), b"two");
    }
}
