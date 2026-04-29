//! Integration tests for [`fory_rpc_streaming::server::StreamDispatcher`].
//!
//! These tests exercise the async receive paths that require a tokio runtime.
//! Synchronous dispatch logic is also covered by inline unit tests in
//! `src/server.rs`.

use fory_rpc_streaming::{
    server::{DispatchResult, StreamDispatcher},
    StreamClientMessage,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn open_creates_handle() {
    let mut d = StreamDispatcher::<String>::new();
    match d.dispatch(open_msg(1, 0xCAFE)) {
        DispatchResult::StreamOpened(handle, info) => {
            assert_eq!(handle.stream_id, 1);
            assert_eq!(info.method_id, 0xCAFE);
            assert!(d.is_active(1));
        }
        other => panic!("expected StreamOpened, got {:?}", other),
    }
}

#[tokio::test]
async fn data_received_by_handler() {
    let mut d = StreamDispatcher::<String>::new();
    let mut handle = match d.dispatch(open_msg(1, 1)) {
        DispatchResult::StreamOpened(h, _) => h,
        other => panic!("{:?}", other),
    };
    // Drain the initial "init" message that Open sends.
    let init = handle.input.recv().await.expect("init message");
    assert_eq!(init, "init");

    // Send a data frame.
    let data = StreamClientMessage::Data {
        stream_id: 1,
        message: "chunk".to_string(),
    };
    match d.dispatch(data) {
        DispatchResult::DataRouted => {}
        other => panic!("{:?}", other),
    }

    // Handler receives the data.
    let received = handle.input.recv().await.expect("chunk");
    assert_eq!(received, "chunk");
}

#[tokio::test]
async fn end_closes_handler_input() {
    let mut d = StreamDispatcher::<String>::new();
    let mut handle = match d.dispatch(open_msg(1, 1)) {
        DispatchResult::StreamOpened(h, _) => h,
        other => panic!("{:?}", other),
    };
    // Drain init.
    handle.input.recv().await.expect("init");

    // End the stream — drops the Sender.
    match d.dispatch(StreamClientMessage::End { stream_id: 1 }) {
        DispatchResult::StreamEnded => {}
        other => panic!("expected StreamEnded, got {:?}", other),
    }
    assert!(!d.is_active(1));

    // Receiver should yield None once the channel is drained + closed.
    assert_eq!(handle.input.recv().await, None);
}

#[tokio::test]
async fn cancel_closes_handler_input() {
    let mut d = StreamDispatcher::<String>::new();
    let mut handle = match d.dispatch(open_msg(1, 1)) {
        DispatchResult::StreamOpened(h, _) => h,
        other => panic!("{:?}", other),
    };
    // Drain init.
    handle.input.recv().await.expect("init");

    match d.dispatch(StreamClientMessage::Cancel { stream_id: 1 }) {
        DispatchResult::StreamCancelled => {}
        other => panic!("expected StreamCancelled, got {:?}", other),
    }
    assert!(!d.is_active(1));

    // Receiver drains and then closes.
    assert_eq!(handle.input.recv().await, None);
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
fn unknown_stream_id_returns_error() {
    let mut d = StreamDispatcher::<String>::new();
    match d.dispatch(StreamClientMessage::Data {
        stream_id: 404,
        message: "x".to_string(),
    }) {
        DispatchResult::UnknownStream(404) => {}
        other => panic!("expected UnknownStream(404), got {:?}", other),
    }
}

#[test]
fn cancel_drops_stream() {
    let mut d = StreamDispatcher::<String>::new();
    d.dispatch(open_msg(1, 1));
    assert!(d.is_active(1));
    match d.dispatch(StreamClientMessage::Cancel { stream_id: 1 }) {
        DispatchResult::StreamCancelled => {}
        other => panic!("{:?}", other),
    }
    assert!(!d.is_active(1));
}

#[test]
fn buffer_full_returns_backpressure() {
    // capacity = 2: one slot consumed by the initial Open message.
    let mut d = StreamDispatcher::<String>::with_buffer_size(2);
    let _handle = match d.dispatch(open_msg(1, 1)) {
        DispatchResult::StreamOpened(h, _) => h,
        other => panic!("{:?}", other),
    };
    // One more item fills the channel.
    match d.dispatch(StreamClientMessage::Data {
        stream_id: 1,
        message: "a".to_string(),
    }) {
        DispatchResult::DataRouted => {}
        other => panic!("expected DataRouted, got {:?}", other),
    }
    // Third item overflows.
    match d.dispatch(StreamClientMessage::Data {
        stream_id: 1,
        message: "b".to_string(),
    }) {
        DispatchResult::BufferFull(1) => {}
        other => panic!("expected BufferFull(1), got {:?}", other),
    }
}

#[tokio::test]
async fn concurrent_streams() {
    let mut d = StreamDispatcher::<String>::new();
    let mut handles = Vec::new();

    // Open 10 streams.
    for id in 1u64..=10 {
        let handle = match d.dispatch(open_msg(id, id as u32)) {
            DispatchResult::StreamOpened(h, _) => h,
            other => panic!("stream {id}: {:?}", other),
        };
        handles.push(handle);
    }
    assert_eq!(d.active_count(), 10);

    // Send one data frame per stream.
    for id in 1u64..=10 {
        match d.dispatch(StreamClientMessage::Data {
            stream_id: id,
            message: format!("data-{}", id),
        }) {
            DispatchResult::DataRouted => {}
            other => panic!("stream {id}: {:?}", other),
        }
    }

    // End each stream.
    for id in 1u64..=10 {
        match d.dispatch(StreamClientMessage::End { stream_id: id }) {
            DispatchResult::StreamEnded => {}
            other => panic!("stream {id}: {:?}", other),
        }
    }
    assert_eq!(d.active_count(), 0);

    // Each handler should receive: init + data-N, then None.
    for (idx, mut handle) in handles.into_iter().enumerate() {
        let id = (idx + 1) as u64;
        let init = handle.input.recv().await.expect("init");
        assert_eq!(init, "init");
        let data = handle.input.recv().await.expect("data");
        assert_eq!(data, format!("data-{}", id));
        assert_eq!(handle.input.recv().await, None);
    }
}
