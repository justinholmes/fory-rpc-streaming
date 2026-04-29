//! Server-side streaming dispatcher.
//!
//! [`StreamDispatcher`] is a synchronous state machine that routes incoming
//! [`StreamClientMessage`] frames to per-stream handler channels.  It is
//! intentionally **not async** — the caller drives it from an async context
//! (the transport reader loop, Phase S5) and handles backpressure decisions
//! based on the returned [`DispatchResult`].
//!
//! ## Lifecycle
//!
//! ```text
//! StreamOpen   → allocates mpsc channel, returns StreamHandle to caller
//! StreamData   → try_send into channel; returns BufferFull on overflow
//! StreamEnd    → drops the Sender, causing the Receiver to drain then yield None
//! StreamCancel → drops the Sender immediately (handler drops too if it polls)
//! ```
//!
//! ## Backpressure
//!
//! Channels are bounded at `max_buffered_items` (default 64).  When a
//! `StreamData` message arrives for a full channel, [`DispatchResult::BufferFull`]
//! is returned.  The caller should stop polling the transport (TCP backpressure)
//! until the handler drains some items.

use std::collections::HashMap;

use tokio::sync::mpsc;

use crate::protocol::StreamClientMessage;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Default per-stream channel capacity (items buffered before backpressure).
pub const DEFAULT_BUFFER: usize = 64;

/// Metadata extracted from a [`StreamClientMessage::Open`] frame.
#[derive(Debug, Clone)]
pub struct StreamOpenInfo {
    /// Echoes the stream_id from the Open frame.
    pub stream_id: u64,
    /// FNV-1a hash of the method name — for server-side dispatch.
    pub method_id: u32,
    /// Deadline as nanoseconds remaining (same encoding as ForyRequest).
    pub deadline_ns: u64,
    /// Raw trace ID bits.
    pub trace_id: u128,
    /// Raw span ID bits.
    pub span_id: u64,
    /// Sampling decision: 0 = Unsampled, 1 = Sampled.
    pub sampling: u8,
}

/// Handle given to the handler task on stream open.
///
/// The handler reads client data (or the initial request message) from
/// `input`.  When the channel is drained and the sender has been dropped
/// (i.e. after [`StreamClientMessage::End`] or [`StreamClientMessage::Cancel`]
/// is processed), `input.recv().await` returns `None`.
#[derive(Debug)]
pub struct StreamHandle<T> {
    /// Client data arrives here.
    pub input: mpsc::Receiver<T>,
    /// Stream ID — for correlation when sending responses.
    pub stream_id: u64,
}

/// Outcome of a single [`StreamDispatcher::dispatch`] call.
#[derive(Debug)]
pub enum DispatchResult<T> {
    /// A new stream was opened.  Caller must spawn a handler for this stream.
    StreamOpened(StreamHandle<T>, StreamOpenInfo),
    /// Data was successfully routed to the stream's handler channel.
    DataRouted,
    /// [`StreamClientMessage::End`] received — handler's input channel is now
    /// closed; handler will see `None` after draining buffered items.
    StreamEnded,
    /// [`StreamClientMessage::Cancel`] received — stream dropped immediately.
    StreamCancelled,
    /// Data / End / Cancel arrived for an unknown `stream_id`.
    UnknownStream(u64),
    /// A second `Open` was received for an already-active `stream_id`.
    DuplicateStream(u64),
    /// The handler's input channel is full.  The `u64` is the `stream_id`.
    /// Caller should apply backpressure (stop polling transport) until the
    /// handler drains some items.
    BufferFull(u64),
}

/// Server-side streaming dispatcher.
///
/// Maintains a map of `stream_id → mpsc::Sender<T>` for all active streams.
/// All methods are **synchronous** — no `.await` inside.
pub struct StreamDispatcher<T> {
    /// Active streams: stream_id → sender end of the handler's input channel.
    active: HashMap<u64, mpsc::Sender<T>>,
    /// Per-stream channel capacity.
    buffer: usize,
}

// ---------------------------------------------------------------------------
// Implementation
// ---------------------------------------------------------------------------

impl<T: Send + 'static> StreamDispatcher<T> {
    /// Create a dispatcher with the default buffer size ([`DEFAULT_BUFFER`]).
    pub fn new() -> Self {
        Self {
            active: HashMap::new(),
            buffer: DEFAULT_BUFFER,
        }
    }

    /// Create a dispatcher with a custom per-stream buffer size.
    pub fn with_buffer_size(buffer: usize) -> Self {
        assert!(buffer > 0, "buffer size must be at least 1");
        Self {
            active: HashMap::new(),
            buffer,
        }
    }

    /// Route an incoming [`StreamClientMessage`] to the appropriate handler.
    ///
    /// Returns a [`DispatchResult`] describing what happened.  The caller is
    /// responsible for spawning handler tasks on [`DispatchResult::StreamOpened`].
    pub fn dispatch(&mut self, msg: StreamClientMessage<T>) -> DispatchResult<T> {
        match msg {
            // ------------------------------------------------------------------
            // Open — allocate a new channel and return the handle to the caller.
            // ------------------------------------------------------------------
            StreamClientMessage::Open {
                stream_id,
                method_id,
                deadline_ns,
                trace_id,
                span_id,
                sampling,
                message,
            } => {
                if self.active.contains_key(&stream_id) {
                    return DispatchResult::DuplicateStream(stream_id);
                }

                let (tx, rx) = mpsc::channel(self.buffer);

                // Queue the initial message into the channel.  The channel was
                // just created and is empty, so this cannot fail unless buffer
                // is 0 (guarded by the constructor assert).
                if tx.try_send(message).is_err() {
                    // This should never happen with buffer >= 1 and an empty
                    // channel, but handle it defensively.
                    return DispatchResult::BufferFull(stream_id);
                }

                self.active.insert(stream_id, tx);

                let handle = StreamHandle {
                    input: rx,
                    stream_id,
                };
                let info = StreamOpenInfo {
                    stream_id,
                    method_id,
                    deadline_ns,
                    trace_id,
                    span_id,
                    sampling,
                };
                DispatchResult::StreamOpened(handle, info)
            }

            // ------------------------------------------------------------------
            // Data — route to the handler's channel.
            // ------------------------------------------------------------------
            StreamClientMessage::Data { stream_id, message } => {
                match self.active.get(&stream_id) {
                    None => DispatchResult::UnknownStream(stream_id),
                    Some(tx) => match tx.try_send(message) {
                        Ok(()) => DispatchResult::DataRouted,
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            DispatchResult::BufferFull(stream_id)
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            // Handler dropped the receiver — treat as unknown.
                            self.active.remove(&stream_id);
                            DispatchResult::UnknownStream(stream_id)
                        }
                    },
                }
            }

            // ------------------------------------------------------------------
            // End — drop the sender so the handler's Receiver drains then closes.
            // ------------------------------------------------------------------
            StreamClientMessage::End { stream_id } => {
                if self.active.remove(&stream_id).is_some() {
                    DispatchResult::StreamEnded
                } else {
                    DispatchResult::UnknownStream(stream_id)
                }
            }

            // ------------------------------------------------------------------
            // Cancel — drop the sender immediately.
            // ------------------------------------------------------------------
            StreamClientMessage::Cancel { stream_id } => {
                if self.active.remove(&stream_id).is_some() {
                    DispatchResult::StreamCancelled
                } else {
                    DispatchResult::UnknownStream(stream_id)
                }
            }
        }
    }

    /// Returns `true` if the given `stream_id` is currently active.
    pub fn is_active(&self, stream_id: u64) -> bool {
        self.active.contains_key(&stream_id)
    }

    /// Returns the number of currently active streams.
    pub fn active_count(&self) -> usize {
        self.active.len()
    }
}

impl<T: Send + 'static> Default for StreamDispatcher<T> {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::StreamClientMessage;

    fn open_msg(stream_id: u64, method_id: u32) -> StreamClientMessage<String> {
        StreamClientMessage::Open {
            stream_id,
            method_id,
            deadline_ns: 0,
            trace_id: 0,
            span_id: 0,
            sampling: 0,
            message: "init".to_string(),
        }
    }

    #[test]
    fn open_creates_handle() {
        let mut d = StreamDispatcher::<String>::new();
        match d.dispatch(open_msg(1, 0xCAFE)) {
            DispatchResult::StreamOpened(handle, info) => {
                assert_eq!(handle.stream_id, 1);
                assert_eq!(info.stream_id, 1);
                assert_eq!(info.method_id, 0xCAFE);
                assert!(d.is_active(1));
                assert_eq!(d.active_count(), 1);
            }
            other => panic!("expected StreamOpened, got {:?}", other),
        }
    }

    #[test]
    fn duplicate_stream_id_rejected() {
        let mut d = StreamDispatcher::<String>::new();
        d.dispatch(open_msg(1, 1));
        match d.dispatch(open_msg(1, 2)) {
            DispatchResult::DuplicateStream(1) => {}
            other => panic!("expected DuplicateStream(1), got {:?}", other),
        }
    }

    #[test]
    fn unknown_stream_id_data_returns_error() {
        let mut d = StreamDispatcher::<String>::new();
        match d.dispatch(StreamClientMessage::Data {
            stream_id: 99,
            message: "x".to_string(),
        }) {
            DispatchResult::UnknownStream(99) => {}
            other => panic!("expected UnknownStream(99), got {:?}", other),
        }
    }

    #[test]
    fn unknown_stream_id_end_returns_error() {
        let mut d = StreamDispatcher::<String>::new();
        match d.dispatch(StreamClientMessage::End { stream_id: 99 }) {
            DispatchResult::UnknownStream(99) => {}
            other => panic!("expected UnknownStream(99), got {:?}", other),
        }
    }

    #[test]
    fn unknown_stream_id_cancel_returns_error() {
        let mut d = StreamDispatcher::<String>::new();
        match d.dispatch(StreamClientMessage::Cancel { stream_id: 99 }) {
            DispatchResult::UnknownStream(99) => {}
            other => panic!("expected UnknownStream(99), got {:?}", other),
        }
    }

    #[test]
    fn data_routes_returns_data_routed() {
        let mut d = StreamDispatcher::<String>::new();
        let _handle = match d.dispatch(open_msg(1, 1)) {
            DispatchResult::StreamOpened(h, _) => h,
            other => panic!("expected StreamOpened, got {:?}", other),
        };
        match d.dispatch(StreamClientMessage::Data {
            stream_id: 1,
            message: "hello".to_string(),
        }) {
            DispatchResult::DataRouted => {}
            other => panic!("expected DataRouted, got {:?}", other),
        }
    }

    #[test]
    fn cancel_drops_stream() {
        let mut d = StreamDispatcher::<String>::new();
        d.dispatch(open_msg(1, 1));
        assert!(d.is_active(1));
        match d.dispatch(StreamClientMessage::Cancel { stream_id: 1 }) {
            DispatchResult::StreamCancelled => {}
            other => panic!("expected StreamCancelled, got {:?}", other),
        }
        assert!(!d.is_active(1));
        assert_eq!(d.active_count(), 0);
    }

    #[test]
    fn buffer_full_returns_backpressure() {
        let mut d = StreamDispatcher::<String>::with_buffer_size(2);
        // Open uses slot 0 for the initial message.
        let _handle = match d.dispatch(open_msg(1, 1)) {
            DispatchResult::StreamOpened(h, _) => h,
            other => panic!("{:?}", other),
        };
        // Second item fills the channel (capacity = 2, one slot taken by init).
        match d.dispatch(StreamClientMessage::Data {
            stream_id: 1,
            message: "a".to_string(),
        }) {
            DispatchResult::DataRouted => {}
            other => panic!("expected DataRouted, got {:?}", other),
        }
        // Third item should overflow.
        match d.dispatch(StreamClientMessage::Data {
            stream_id: 1,
            message: "b".to_string(),
        }) {
            DispatchResult::BufferFull(1) => {}
            other => panic!("expected BufferFull(1), got {:?}", other),
        }
    }

    #[test]
    fn concurrent_streams_independent() {
        let mut d = StreamDispatcher::<String>::new();
        let mut handles = Vec::new();

        // Open 10 streams — hold the handles so receivers stay alive.
        for id in 1u64..=10 {
            match d.dispatch(open_msg(id, id as u32)) {
                DispatchResult::StreamOpened(h, info) => {
                    assert_eq!(h.stream_id, id);
                    assert_eq!(info.method_id, id as u32);
                    handles.push(h);
                }
                other => panic!("stream {}: expected StreamOpened, got {:?}", id, other),
            }
        }
        assert_eq!(d.active_count(), 10);

        // Send data to each stream.
        for id in 1u64..=10 {
            match d.dispatch(StreamClientMessage::Data {
                stream_id: id,
                message: format!("chunk-{}", id),
            }) {
                DispatchResult::DataRouted => {}
                other => panic!("stream {}: expected DataRouted, got {:?}", id, other),
            }
        }

        // End each stream.
        for id in 1u64..=10 {
            match d.dispatch(StreamClientMessage::End { stream_id: id }) {
                DispatchResult::StreamEnded => {}
                other => panic!("stream {}: expected StreamEnded, got {:?}", id, other),
            }
        }
        assert_eq!(d.active_count(), 0);
        // handles (receivers) drop here — no crash.
        drop(handles);
    }

    #[test]
    fn open_info_fields_preserved() {
        let mut d = StreamDispatcher::<String>::new();
        let msg = StreamClientMessage::Open {
            stream_id: 42,
            method_id: 0xDEAD,
            deadline_ns: 5_000_000_000,
            trace_id: 0xABCD_1234_5678_ABCD_1234_5678_ABCD_1234,
            span_id: 0xBEEF,
            sampling: 1,
            message: "hello".to_string(),
        };
        match d.dispatch(msg) {
            DispatchResult::StreamOpened(_, info) => {
                assert_eq!(info.stream_id, 42);
                assert_eq!(info.method_id, 0xDEAD);
                assert_eq!(info.deadline_ns, 5_000_000_000);
                assert_eq!(info.trace_id, 0xABCD_1234_5678_ABCD_1234_5678_ABCD_1234);
                assert_eq!(info.span_id, 0xBEEF);
                assert_eq!(info.sampling, 1);
            }
            other => panic!("{:?}", other),
        }
    }
}
