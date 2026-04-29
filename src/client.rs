//! Client-side streaming dispatcher.
//!
//! [`StreamClient`] is a synchronous state machine that:
//!
//! - Allocates stream IDs (monotonic counter, shared with tarpc's request_id
//!   space so the two namespaces never collide).
//! - Tracks active server-streaming and bidi streams: `stream_id →
//!   mpsc::Sender<Result<T, StreamError>>`.
//! - Routes incoming [`StreamServerMessage`] frames to the correct caller
//!   channel via [`StreamClient::route`].
//!
//! ## Client-streaming (client sends many, server replies once)
//!
//! For client-only streaming the server sends a single unary tarpc
//! `Response<T>` (not a `StreamServerMessage`), so tarpc's existing response
//! dispatch handles it.  [`StreamClient`] only allocates a stream ID via
//! [`StreamClient::alloc_id`]; no response channel is registered.
//!
//! ## Lifecycle
//!
//! ```text
//! open_server_stream / open_bidi_stream
//!   → allocate mpsc channel
//!   → store Sender in active map
//!   → return ServerStreamHandle (Receiver) to caller
//!
//! route(StreamServerMessage::Data { stream_id, message })
//!   → send Ok(message) into channel
//!
//! route(StreamServerMessage::End { stream_id })
//!   → remove from active map (Sender dropped → Receiver drains then yields None)
//!   → return RouteResult::StreamEnded
//!
//! route(StreamServerMessage::Error { stream_id, error })
//!   → send Err(error) then remove from active map
//!   → return RouteResult::StreamErrored
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc;

use crate::protocol::{StreamError, StreamServerMessage};

// ---------------------------------------------------------------------------
// Internal sender variant
// ---------------------------------------------------------------------------

enum StreamResponseSender<T> {
    /// Server-streaming or bidi: multiple items expected.
    Multi(mpsc::Sender<Result<T, StreamError>>),
}

// ---------------------------------------------------------------------------
// Public handle types
// ---------------------------------------------------------------------------

/// Handle returned to the caller when opening a server-streaming or bidi call.
///
/// The caller receives server items by polling `responses`.  The channel closes
/// naturally after the server sends [`StreamServerMessage::End`] or
/// [`StreamServerMessage::Error`].
pub struct ServerStreamHandle<T> {
    /// The stream ID allocated for this call.
    pub stream_id: u64,
    /// Caller reads server items here.  Yields `Ok(item)` for each data frame,
    /// `Err(e)` on a server error, then `None` when the stream ends.
    pub responses: mpsc::Receiver<Result<T, StreamError>>,
}

// ---------------------------------------------------------------------------
// RouteResult
// ---------------------------------------------------------------------------

/// Outcome of a single [`StreamClient::route`] call.
///
/// When routing fails without consuming the message (see `BufferFull` and
/// `UnknownStream`), the original message is returned so the caller can retry
/// or discard it without silent data loss.
#[derive(Debug, PartialEq, Eq)]
pub enum RouteResult<T> {
    /// Message was successfully delivered to the caller's channel.
    Routed,
    /// [`StreamServerMessage::End`] received — stream removed from active map.
    StreamEnded(u64),
    /// [`StreamServerMessage::Error`] received — error sent and stream removed.
    StreamErrored(u64),
    /// Message arrived for an unknown `stream_id`.  The original message is
    /// returned so the caller can log or retry.
    UnknownStream(u64, StreamServerMessage<T>),
    /// The caller's receiver was already dropped — stream cleaned up.
    ChannelClosed(u64),
    /// The caller's mpsc channel is full.  The unconsumed message is returned
    /// so the caller can apply backpressure and retry later without data loss.
    BufferFull(u64, StreamServerMessage<T>),
}

// ---------------------------------------------------------------------------
// StreamClient
// ---------------------------------------------------------------------------

/// Client-side streaming state tracker.
///
/// Generic over `T` — the server's output item type.
///
/// **Not `Send`** — holds a non-atomic `HashMap`.  Wrap in a `Mutex` or
/// restrict to a single task if you need to share across threads.
pub struct StreamClient<T> {
    /// Monotonic counter.  Starts at `start_id` and increments by 1 per call
    /// to [`Self::alloc_id`].  Shared namespace with tarpc request IDs —
    /// the caller is responsible for choosing a `start_id` that avoids overlap
    /// (e.g. use the high half of the u64 space for streams).
    next_id: AtomicU64,
    /// Active server-streaming / bidi streams.
    active: HashMap<u64, StreamResponseSender<T>>,
}

impl<T: Send + 'static> StreamClient<T> {
    /// Create a new [`StreamClient`].
    ///
    /// `start_id` is the first stream ID that will be returned by
    /// [`Self::alloc_id`].  Subsequent IDs increment monotonically.
    pub fn new(start_id: u64) -> Self {
        Self {
            next_id: AtomicU64::new(start_id),
            active: HashMap::new(),
        }
    }

    /// Allocate the next stream ID without registering any response channel.
    ///
    /// Use this for client-streaming calls where the server replies with a
    /// single unary tarpc `Response<T>` (handled by tarpc's existing dispatch).
    pub fn alloc_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Open a **server-streaming** call.
    ///
    /// Allocates a stream ID and a bounded mpsc channel of capacity `buffer`.
    /// Returns the stream ID (send it in the `StreamOpen` frame) and a
    /// [`ServerStreamHandle`] whose `responses` receiver yields server items.
    pub fn open_server_stream(&mut self, buffer: usize) -> (u64, ServerStreamHandle<T>) {
        let stream_id = self.alloc_id();
        let (tx, rx) = mpsc::channel(buffer);
        self.active
            .insert(stream_id, StreamResponseSender::Multi(tx));
        let handle = ServerStreamHandle {
            stream_id,
            responses: rx,
        };
        (stream_id, handle)
    }

    /// Open a **bidi** (bidirectional) call.
    ///
    /// Identical to [`Self::open_server_stream`] from the routing perspective —
    /// both use a multi-item mpsc channel for server → client data.  The caller
    /// is responsible for sending client → server frames via the transport.
    pub fn open_bidi_stream(&mut self, buffer: usize) -> (u64, ServerStreamHandle<T>) {
        // Bidi uses the same channel shape as server-streaming on the receive side.
        self.open_server_stream(buffer)
    }

    /// Route an incoming [`StreamServerMessage`] to the correct caller channel.
    ///
    /// This method is **synchronous** — it uses `try_send` internally and never
    /// blocks.  If the caller's mpsc receiver is full, [`RouteResult::BufferFull`]
    /// is returned with the **unconsumed message** so the caller can retry later
    /// without data loss.  The caller (transport reader) should stop polling the
    /// transport until the channel drains (TCP backpressure, Phase S5).
    ///
    /// If the receiver has been dropped, [`RouteResult::ChannelClosed`] is
    /// returned and the stream is removed from the active map.
    pub fn route(&mut self, msg: StreamServerMessage<T>) -> RouteResult<T> {
        match msg {
            StreamServerMessage::Data { stream_id, message } => {
                match self.active.get(&stream_id) {
                    None => RouteResult::UnknownStream(
                        stream_id,
                        StreamServerMessage::Data { stream_id, message },
                    ),
                    Some(StreamResponseSender::Multi(tx)) => {
                        match tx.try_send(Ok(message)) {
                            Ok(()) => RouteResult::Routed,
                            Err(mpsc::error::TrySendError::Closed(item)) => {
                                self.active.remove(&stream_id);
                                // item is Ok(message) — reconstruct for symmetry, but
                                // since the channel is closed we just report closed.
                                drop(item);
                                RouteResult::ChannelClosed(stream_id)
                            }
                            Err(mpsc::error::TrySendError::Full(item)) => {
                                // Channel is full but still open.  Return the
                                // unconsumed message so the caller can retry later.
                                // item is the Ok(message) we tried to send — unwrap it.
                                let message = item.unwrap();
                                RouteResult::BufferFull(
                                    stream_id,
                                    StreamServerMessage::Data { stream_id, message },
                                )
                            }
                        }
                    }
                }
            }

            StreamServerMessage::End { stream_id } => {
                if self.active.remove(&stream_id).is_some() {
                    // Dropping the Sender causes the Receiver to yield None
                    // after draining buffered items — no explicit signal needed.
                    RouteResult::StreamEnded(stream_id)
                } else {
                    RouteResult::UnknownStream(
                        stream_id,
                        StreamServerMessage::End { stream_id },
                    )
                }
            }

            StreamServerMessage::Error { stream_id, error } => {
                match self.active.remove(&stream_id) {
                    None => RouteResult::UnknownStream(
                        stream_id,
                        StreamServerMessage::Error { stream_id, error },
                    ),
                    Some(StreamResponseSender::Multi(tx)) => {
                        // Best-effort: send the error into the channel.  If the
                        // receiver is already gone we silently discard it.
                        let _ = tx.try_send(Err(error));
                        RouteResult::StreamErrored(stream_id)
                    }
                }
            }
        }
    }

    /// Returns the number of currently active streams.
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Returns `true` if the given `stream_id` is currently tracked.
    pub fn is_active(&self, stream_id: u64) -> bool {
        self.active.contains_key(&stream_id)
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::StreamError;

    // ------------------------------------------------------------------
    // ID counter
    // ------------------------------------------------------------------

    #[test]
    fn id_counter_increments() {
        let client = StreamClient::<String>::new(100);
        assert_eq!(client.alloc_id(), 100);
        assert_eq!(client.alloc_id(), 101);
        assert_eq!(client.alloc_id(), 102);
    }

    #[test]
    fn id_counter_starts_at_zero() {
        let client = StreamClient::<String>::new(0);
        assert_eq!(client.alloc_id(), 0);
        assert_eq!(client.alloc_id(), 1);
    }

    // ------------------------------------------------------------------
    // open_server_stream / open_bidi_stream
    // ------------------------------------------------------------------

    #[test]
    fn open_server_stream_registers_active() {
        let mut client = StreamClient::<String>::new(10);
        let (stream_id, _handle) = client.open_server_stream(64);
        assert_eq!(stream_id, 10);
        assert!(client.is_active(stream_id));
        assert_eq!(client.active_count(), 1);
    }

    #[test]
    fn open_bidi_stream_registers_active() {
        let mut client = StreamClient::<String>::new(20);
        let (stream_id, _handle) = client.open_bidi_stream(64);
        assert_eq!(stream_id, 20);
        assert!(client.is_active(stream_id));
        assert_eq!(client.active_count(), 1);
    }

    #[test]
    fn alloc_id_does_not_register() {
        let client = StreamClient::<String>::new(50);
        let id = client.alloc_id();
        assert_eq!(id, 50);
        assert!(!client.is_active(id));
        assert_eq!(client.active_count(), 0);
    }

    // ------------------------------------------------------------------
    // route — Data
    // ------------------------------------------------------------------

    #[test]
    fn server_stream_receives_items() {
        let mut client = StreamClient::<String>::new(100);
        let (stream_id, mut handle) = client.open_server_stream(64);

        assert_eq!(
            client.route(StreamServerMessage::Data {
                stream_id,
                message: "item1".to_string()
            }),
            RouteResult::Routed
        );
        assert_eq!(
            client.route(StreamServerMessage::Data {
                stream_id,
                message: "item2".to_string()
            }),
            RouteResult::Routed
        );
        assert_eq!(
            client.route(StreamServerMessage::End { stream_id }),
            RouteResult::StreamEnded(stream_id)
        );

        // Stream should now be gone from active map.
        assert!(!client.is_active(stream_id));

        // Drain the channel synchronously.
        assert_eq!(handle.responses.try_recv().unwrap(), Ok("item1".to_string()));
        assert_eq!(handle.responses.try_recv().unwrap(), Ok("item2".to_string()));
        // Channel closed after End — yields None.
        assert!(handle.responses.try_recv().is_err()); // TryRecvError::Disconnected
    }

    // ------------------------------------------------------------------
    // route — Error
    // ------------------------------------------------------------------

    #[test]
    fn server_stream_error_terminates() {
        let mut client = StreamClient::<String>::new(200);
        let (stream_id, mut handle) = client.open_server_stream(64);

        let err = StreamError::new(std::io::ErrorKind::Other, "handler panicked");
        assert_eq!(
            client.route(StreamServerMessage::Error {
                stream_id,
                error: err.clone()
            }),
            RouteResult::StreamErrored(stream_id)
        );

        // Stream removed from active map immediately.
        assert!(!client.is_active(stream_id));

        // Receiver gets the Err.
        let got = handle.responses.try_recv().unwrap();
        assert!(got.is_err());
        let e = got.unwrap_err();
        assert_eq!(e.detail, "handler panicked");

        // Channel is now closed.
        assert!(handle.responses.try_recv().is_err());
    }

    // ------------------------------------------------------------------
    // route — End on unknown stream
    // ------------------------------------------------------------------

    #[test]
    fn unknown_stream_returns_error_on_data() {
        let mut client = StreamClient::<String>::new(300);
        let msg = StreamServerMessage::Data {
            stream_id: 999,
            message: "x".to_string(),
        };
        assert_eq!(
            client.route(msg.clone()),
            RouteResult::UnknownStream(999, msg),
        );
    }

    #[test]
    fn unknown_stream_returns_error_on_end() {
        let mut client = StreamClient::<String>::new(300);
        let msg = StreamServerMessage::End { stream_id: 999 };
        assert_eq!(
            client.route(msg.clone()),
            RouteResult::UnknownStream(999, msg),
        );
    }

    #[test]
    fn unknown_stream_returns_error_on_error() {
        let mut client = StreamClient::<String>::new(300);
        let err = StreamError::new(std::io::ErrorKind::Other, "oops");
        let msg = StreamServerMessage::Error {
            stream_id: 999,
            error: err,
        };
        assert_eq!(
            client.route(msg.clone()),
            RouteResult::UnknownStream(999, msg),
        );
    }

    // ------------------------------------------------------------------
    // route — channel closed (receiver dropped)
    // ------------------------------------------------------------------

    #[test]
    fn channel_closed_when_receiver_dropped() {
        let mut client = StreamClient::<String>::new(400);
        let (stream_id, handle) = client.open_server_stream(64);
        // Drop the receiver immediately.
        drop(handle);

        assert_eq!(
            client.route(StreamServerMessage::Data {
                stream_id,
                message: "x".to_string()
            }),
            RouteResult::ChannelClosed(stream_id)
        );
        // Stream removed from active map.
        assert!(!client.is_active(stream_id));
    }

    // ------------------------------------------------------------------
    // bidi — same routing as server-streaming
    // ------------------------------------------------------------------

    #[test]
    fn bidi_stream_receives_items() {
        let mut client = StreamClient::<u32>::new(500);
        let (stream_id, mut handle) = client.open_bidi_stream(16);

        client.route(StreamServerMessage::Data {
            stream_id,
            message: 1u32,
        });
        client.route(StreamServerMessage::Data {
            stream_id,
            message: 2u32,
        });
        client.route(StreamServerMessage::End { stream_id });

        assert_eq!(handle.responses.try_recv().unwrap(), Ok(1u32));
        assert_eq!(handle.responses.try_recv().unwrap(), Ok(2u32));
        assert!(handle.responses.try_recv().is_err());
    }

    // ------------------------------------------------------------------
    // Concurrent streams
    // ------------------------------------------------------------------

    #[test]
    fn concurrent_server_streams() {
        let mut client = StreamClient::<String>::new(1000);
        let mut handles: Vec<ServerStreamHandle<String>> = Vec::new();
        let mut ids: Vec<u64> = Vec::new();

        // Open 5 streams.
        for _ in 0..5 {
            let (id, handle) = client.open_server_stream(64);
            ids.push(id);
            handles.push(handle);
        }
        assert_eq!(client.active_count(), 5);

        // Route one data item to each stream.
        for &id in &ids {
            assert_eq!(
                client.route(StreamServerMessage::Data {
                    stream_id: id,
                    message: format!("data-{}", id)
                }),
                RouteResult::Routed
            );
        }

        // End each stream.
        for &id in &ids {
            assert_eq!(
                client.route(StreamServerMessage::End { stream_id: id }),
                RouteResult::StreamEnded(id)
            );
        }
        assert_eq!(client.active_count(), 0);

        // Verify each handle received exactly its own item.
        for (i, handle) in handles.iter_mut().enumerate() {
            let expected = format!("data-{}", ids[i]);
            assert_eq!(handle.responses.try_recv().unwrap(), Ok(expected));
            // Channel closed after End.
            assert!(handle.responses.try_recv().is_err());
        }
    }

    // ------------------------------------------------------------------
    // route — BufferFull returns unconsumed message
    // ------------------------------------------------------------------

    #[test]
    fn buffer_full_returns_unconsumed_message() {
        // Open a stream with capacity 2 so we can fill it without async.
        let mut client = StreamClient::<String>::new(700);
        let (stream_id, _handle) = client.open_server_stream(2);

        // Fill the channel to capacity.
        assert_eq!(
            client.route(StreamServerMessage::Data {
                stream_id,
                message: "a".to_string()
            }),
            RouteResult::Routed
        );
        assert_eq!(
            client.route(StreamServerMessage::Data {
                stream_id,
                message: "b".to_string()
            }),
            RouteResult::Routed
        );

        // Third item: channel is full — message must be returned, NOT dropped.
        let overflow_msg = StreamServerMessage::Data {
            stream_id,
            message: "c".to_string(),
        };
        assert_eq!(
            client.route(overflow_msg.clone()),
            RouteResult::BufferFull(stream_id, overflow_msg),
        );

        // Stream must still be active (BufferFull does not remove the stream).
        assert!(client.is_active(stream_id));
    }

    // ------------------------------------------------------------------
    // ID space isolation
    // ------------------------------------------------------------------

    #[test]
    fn open_server_stream_ids_are_unique() {
        let mut client = StreamClient::<String>::new(0);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..100 {
            let (id, _) = client.open_server_stream(4);
            assert!(seen.insert(id), "duplicate stream id {}", id);
        }
    }
}
