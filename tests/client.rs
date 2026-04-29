//! Integration tests for the client-side StreamClient dispatcher.

use fory_rpc_streaming::{RouteResult, ServerStreamHandle, StreamClient, StreamError, StreamServerMessage};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn data_msg(stream_id: u64, message: impl Into<String>) -> StreamServerMessage<String> {
    StreamServerMessage::Data {
        stream_id,
        message: message.into(),
    }
}

fn end_msg(stream_id: u64) -> StreamServerMessage<String> {
    StreamServerMessage::End { stream_id }
}

fn error_msg(stream_id: u64, detail: &str) -> StreamServerMessage<String> {
    StreamServerMessage::Error {
        stream_id,
        error: StreamError::new(std::io::ErrorKind::Other, detail),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn id_counter_increments() {
    let client = StreamClient::<String>::new(100);
    assert_eq!(client.alloc_id(), 100);
    assert_eq!(client.alloc_id(), 101);
    assert_eq!(client.alloc_id(), 102);
}

#[test]
fn server_stream_receives_items() {
    let mut client = StreamClient::<String>::new(100);
    let (stream_id, mut handle) = client.open_server_stream(64);

    assert_eq!(client.route(data_msg(stream_id, "item1")), RouteResult::Routed);
    assert_eq!(client.route(data_msg(stream_id, "item2")), RouteResult::Routed);
    assert_eq!(client.route(end_msg(stream_id)), RouteResult::StreamEnded(stream_id));

    // Stream removed from active map.
    assert!(!client.is_active(stream_id));

    // Channel should hold item1 and item2, then be closed.
    assert_eq!(handle.responses.try_recv().unwrap(), Ok("item1".to_string()));
    assert_eq!(handle.responses.try_recv().unwrap(), Ok("item2".to_string()));
    assert!(handle.responses.try_recv().is_err());
}

#[test]
fn server_stream_error_terminates() {
    let mut client = StreamClient::<String>::new(200);
    let (stream_id, mut handle) = client.open_server_stream(64);

    assert_eq!(
        client.route(error_msg(stream_id, "handler panicked")),
        RouteResult::StreamErrored(stream_id)
    );

    // Immediately removed.
    assert!(!client.is_active(stream_id));

    let got = handle.responses.try_recv().unwrap();
    assert!(got.is_err());
    assert_eq!(got.unwrap_err().detail, "handler panicked");

    // Channel is closed.
    assert!(handle.responses.try_recv().is_err());
}

#[test]
fn bidi_stream_receives_items() {
    let mut client = StreamClient::<String>::new(300);
    let (stream_id, mut handle) = client.open_bidi_stream(64);

    assert_eq!(client.route(data_msg(stream_id, "a")), RouteResult::Routed);
    assert_eq!(client.route(data_msg(stream_id, "b")), RouteResult::Routed);
    assert_eq!(client.route(end_msg(stream_id)), RouteResult::StreamEnded(stream_id));

    assert_eq!(handle.responses.try_recv().unwrap(), Ok("a".to_string()));
    assert_eq!(handle.responses.try_recv().unwrap(), Ok("b".to_string()));
    assert!(handle.responses.try_recv().is_err());
}

#[test]
fn unknown_stream_returns_error() {
    let mut client = StreamClient::<String>::new(400);
    // UnknownStream now returns the unconsumed message — match by pattern.
    let msg_data = data_msg(999, "x");
    assert_eq!(
        client.route(msg_data.clone()),
        RouteResult::UnknownStream(999, msg_data),
    );
    let msg_end = end_msg(999);
    assert_eq!(
        client.route(msg_end.clone()),
        RouteResult::UnknownStream(999, msg_end),
    );
    let msg_err = error_msg(999, "oops");
    assert_eq!(
        client.route(msg_err.clone()),
        RouteResult::UnknownStream(999, msg_err),
    );
}

#[test]
fn channel_closed_cleans_up_stream() {
    let mut client = StreamClient::<String>::new(500);
    let (stream_id, handle) = client.open_server_stream(64);
    drop(handle); // drop the receiver

    assert_eq!(
        client.route(data_msg(stream_id, "x")),
        RouteResult::ChannelClosed(stream_id)
    );
    assert!(!client.is_active(stream_id));
}

#[test]
fn concurrent_server_streams() {
    let mut client = StreamClient::<String>::new(1000);
    let mut handles: Vec<ServerStreamHandle<String>> = Vec::new();
    let mut ids: Vec<u64> = Vec::new();

    for _ in 0..5 {
        let (id, handle) = client.open_server_stream(64);
        ids.push(id);
        handles.push(handle);
    }
    assert_eq!(client.active_count(), 5);

    // Route one item to each.
    for &id in &ids {
        assert_eq!(
            client.route(data_msg(id, format!("data-{}", id))),
            RouteResult::Routed
        );
    }

    // End each stream.
    for &id in &ids {
        assert_eq!(
            client.route(end_msg(id)),
            RouteResult::StreamEnded(id)
        );
    }
    assert_eq!(client.active_count(), 0);

    // Each handle received exactly its own item.
    for (i, handle) in handles.iter_mut().enumerate() {
        let expected = format!("data-{}", ids[i]);
        assert_eq!(handle.responses.try_recv().unwrap(), Ok(expected));
        assert!(handle.responses.try_recv().is_err());
    }
}

#[test]
fn alloc_id_does_not_register_stream() {
    let mut client = StreamClient::<String>::new(2000);
    let id = client.alloc_id();
    assert!(!client.is_active(id));
    assert_eq!(client.active_count(), 0);
    // Routing to that id is unknown — message is returned unconsumed.
    let msg = data_msg(id, "x");
    assert_eq!(
        client.route(msg.clone()),
        RouteResult::UnknownStream(id, msg),
    );
}

#[test]
fn stream_ids_are_unique_across_opens() {
    let mut client = StreamClient::<String>::new(0);
    let mut seen = std::collections::HashSet::new();
    // We hold the handles so receivers stay alive and active map stays populated.
    let mut _handles = Vec::new();
    for _ in 0..50 {
        let (id, handle) = client.open_server_stream(4);
        assert!(seen.insert(id), "duplicate stream id {}", id);
        _handles.push(handle);
    }
}
