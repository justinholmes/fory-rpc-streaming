//! Tests for the streaming-aware zero-copy codec (`msg_class` discriminator).
//!
//! # Coverage
//!
//! - Encode unary `ClientMessage` → decode → verify msg_class byte `0x00`
//! - Encode stream `StreamClientMessage` → decode → verify msg_class byte `0x10`
//! - Encode unary `Response` (server→client) → decode → verify msg_class byte `0x01`
//! - Encode stream `StreamServerMessage` (server→client) → decode → verify msg_class `0x11`
//! - Mixed sequence: unary + stream + unary → decode all 3 in order
//! - Unknown msg_class → `InvalidData` error
//! - Body round-trip: body bytes survive encode/decode unchanged

use std::sync::Arc;

use bytes::Bytes;
use fory::Fory;
use tarpc::{ClientMessage, Request, Response, context};
use tokio_util::{
    bytes::BytesMut,
    codec::{Decoder, Encoder},
};

use fory_rpc_streaming::{
    register_stream_types, StreamClientMessage, StreamServerMessage,
    InboundClientMessage, InboundServerMessage,
    OutboundClientMessage, OutboundServerMessage,
    StreamingClientCodec, StreamingServerCodec,
    MSG_CLASS_STREAM_CLIENT, MSG_CLASS_STREAM_SERVER,
    MSG_CLASS_UNARY_CLIENT, MSG_CLASS_UNARY_SERVER,
};
use tarpc_fory::envelope::register_envelope_types;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Build a Fory instance with all types registered for `String` messages.
fn make_fory() -> Arc<Fory> {
    let mut fory = Fory::default();
    register_envelope_types::<String>(&mut fory).unwrap();
    register_stream_types::<String>(&mut fory).unwrap();
    Arc::new(fory)
}

fn make_client_request(id: u64, msg: &str) -> ClientMessage<String> {
    ClientMessage::Request(Request {
        context: context::current(),
        id,
        message: msg.to_string(),
    })
}

fn make_response_ok(request_id: u64, value: &str) -> Response<String> {
    Response {
        request_id,
        message: Ok(value.to_string()),
    }
}

fn make_stream_open(stream_id: u64) -> StreamClientMessage<String> {
    StreamClientMessage::Open {
        stream_id,
        method_id: 0xCAFE,
        deadline_ns: 1_000_000_000,
        trace_id: 0x1234_5678,
        span_id: 0xDEAD,
        sampling: 0,
        message: "open-payload".to_string(),
    }
}

fn make_stream_data(stream_id: u64, msg: &str) -> StreamClientMessage<String> {
    StreamClientMessage::Data {
        stream_id,
        message: msg.to_string(),
    }
}

fn make_stream_server_data(stream_id: u64, msg: &str) -> StreamServerMessage<String> {
    StreamServerMessage::Data {
        stream_id,
        message: msg.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Test: unary ClientMessage encode/decode (client → server)
// ---------------------------------------------------------------------------

#[test]
fn unary_client_message_round_trip() {
    let fory = make_fory();
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    let req = make_client_request(1, "hello");
    let mut buf = BytesMut::new();
    client_codec
        .encode(OutboundClientMessage::Unary(req, None), &mut buf)
        .expect("encode failed");

    // Verify msg_class is the 5th byte (after 4-byte length prefix).
    assert_eq!(
        buf[4],
        MSG_CLASS_UNARY_CLIENT,
        "msg_class byte should be 0x{:02x} (MSG_CLASS_UNARY_CLIENT), got 0x{:02x}",
        MSG_CLASS_UNARY_CLIENT,
        buf[4]
    );

    let decoded = server_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundServerMessage::Unary(msg, body) => {
            assert!(body.is_none());
            match msg {
                ClientMessage::Request(req) => {
                    assert_eq!(req.id, 1);
                    assert_eq!(req.message, "hello");
                }
                _ => panic!("expected Request variant"),
            }
        }
        InboundServerMessage::Stream(_, _) => panic!("expected Unary, got Stream"),
    }
}

// ---------------------------------------------------------------------------
// Test: stream ClientMessage encode/decode (client → server)
// ---------------------------------------------------------------------------

#[test]
fn stream_client_message_round_trip() {
    let fory = make_fory();
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    let open = make_stream_open(42);
    let mut buf = BytesMut::new();
    client_codec
        .encode(OutboundClientMessage::Stream(open, None), &mut buf)
        .expect("encode failed");

    // Verify msg_class byte.
    assert_eq!(
        buf[4],
        MSG_CLASS_STREAM_CLIENT,
        "msg_class byte should be 0x{:02x} (MSG_CLASS_STREAM_CLIENT), got 0x{:02x}",
        MSG_CLASS_STREAM_CLIENT,
        buf[4]
    );

    let decoded = server_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundServerMessage::Stream(msg, body) => {
            assert!(body.is_none());
            match msg {
                StreamClientMessage::Open {
                    stream_id,
                    method_id,
                    message,
                    ..
                } => {
                    assert_eq!(stream_id, 42);
                    assert_eq!(method_id, 0xCAFE);
                    assert_eq!(message, "open-payload");
                }
                _ => panic!("expected Open variant"),
            }
        }
        InboundServerMessage::Unary(_, _) => panic!("expected Stream, got Unary"),
    }
}

// ---------------------------------------------------------------------------
// Test: unary Response encode/decode (server → client)
// ---------------------------------------------------------------------------

#[test]
fn unary_response_round_trip() {
    let fory = make_fory();
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());

    let resp = make_response_ok(5, "world");
    let mut buf = BytesMut::new();
    server_codec
        .encode(OutboundServerMessage::Unary(resp, None), &mut buf)
        .expect("encode failed");

    // Verify msg_class byte.
    assert_eq!(
        buf[4],
        MSG_CLASS_UNARY_SERVER,
        "msg_class byte should be 0x{:02x} (MSG_CLASS_UNARY_SERVER), got 0x{:02x}",
        MSG_CLASS_UNARY_SERVER,
        buf[4]
    );

    let decoded = client_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundClientMessage::Unary(resp, body) => {
            assert!(body.is_none());
            assert_eq!(resp.request_id, 5);
            assert_eq!(resp.message.unwrap(), "world");
        }
        InboundClientMessage::Stream(_, _) => panic!("expected Unary, got Stream"),
    }
}

// ---------------------------------------------------------------------------
// Test: stream ServerMessage encode/decode (server → client)
// ---------------------------------------------------------------------------

#[test]
fn stream_server_message_round_trip() {
    let fory = make_fory();
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());

    let data = make_stream_server_data(7, "chunk-0");
    let mut buf = BytesMut::new();
    server_codec
        .encode(OutboundServerMessage::Stream(data, None), &mut buf)
        .expect("encode failed");

    // Verify msg_class byte.
    assert_eq!(
        buf[4],
        MSG_CLASS_STREAM_SERVER,
        "msg_class byte should be 0x{:02x} (MSG_CLASS_STREAM_SERVER), got 0x{:02x}",
        MSG_CLASS_STREAM_SERVER,
        buf[4]
    );

    let decoded = client_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundClientMessage::Stream(msg, body) => {
            assert!(body.is_none());
            match msg {
                StreamServerMessage::Data { stream_id, message } => {
                    assert_eq!(stream_id, 7);
                    assert_eq!(message, "chunk-0");
                }
                _ => panic!("expected Data variant"),
            }
        }
        InboundClientMessage::Unary(_, _) => panic!("expected Stream, got Unary"),
    }
}

// ---------------------------------------------------------------------------
// Test: mixed sequence unary + stream + unary (client → server)
// ---------------------------------------------------------------------------

#[test]
fn mixed_sequence_unary_stream_unary() {
    let fory = make_fory();
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    // Encode 3 messages into the same buffer.
    let mut buf = BytesMut::new();

    client_codec
        .encode(
            OutboundClientMessage::Unary(make_client_request(10, "first"), None),
            &mut buf,
        )
        .expect("encode 1 failed");

    client_codec
        .encode(
            OutboundClientMessage::Stream(make_stream_data(99, "stream-item"), None),
            &mut buf,
        )
        .expect("encode 2 failed");

    client_codec
        .encode(
            OutboundClientMessage::Unary(make_client_request(20, "third"), None),
            &mut buf,
        )
        .expect("encode 3 failed");

    // Decode all 3 in order.
    let msg1 = server_codec
        .decode(&mut buf)
        .expect("decode 1 error")
        .expect("decode 1 returned None");

    let msg2 = server_codec
        .decode(&mut buf)
        .expect("decode 2 error")
        .expect("decode 2 returned None");

    let msg3 = server_codec
        .decode(&mut buf)
        .expect("decode 3 error")
        .expect("decode 3 returned None");

    // msg1: Unary, id=10, "first"
    match msg1 {
        InboundServerMessage::Unary(m, _) => match m {
            ClientMessage::Request(r) => {
                assert_eq!(r.id, 10);
                assert_eq!(r.message, "first");
            }
            _ => panic!("msg1: expected Request"),
        },
        _ => panic!("msg1: expected Unary"),
    }

    // msg2: Stream Data, stream_id=99, "stream-item"
    match msg2 {
        InboundServerMessage::Stream(m, _) => match m {
            StreamClientMessage::Data { stream_id, message } => {
                assert_eq!(stream_id, 99);
                assert_eq!(message, "stream-item");
            }
            _ => panic!("msg2: expected Data"),
        },
        _ => panic!("msg2: expected Stream"),
    }

    // msg3: Unary, id=20, "third"
    match msg3 {
        InboundServerMessage::Unary(m, _) => match m {
            ClientMessage::Request(r) => {
                assert_eq!(r.id, 20);
                assert_eq!(r.message, "third");
            }
            _ => panic!("msg3: expected Request"),
        },
        _ => panic!("msg3: expected Unary"),
    }

    // Buffer fully drained.
    let remaining = server_codec.decode(&mut buf).expect("extra decode error");
    assert!(remaining.is_none(), "expected buffer empty after 3 messages");
}

// ---------------------------------------------------------------------------
// Test: unknown msg_class → InvalidData error
// ---------------------------------------------------------------------------

#[test]
fn unknown_msg_class_returns_error() {
    use tokio_util::codec::LengthDelimitedCodec;

    let fory = make_fory();
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    // Build a frame manually with an unknown msg_class (0xFF).
    // Use LengthDelimitedCodec to produce the outer framing.
    let mut inner = LengthDelimitedCodec::new();
    let payload = Bytes::from_static(b"\xFF\x00\x00\x00\x00"); // msg_class=0xFF + body_len=0 suffix
    let mut buf = BytesMut::new();
    inner
        .encode(payload, &mut buf)
        .expect("inner encode failed");

    let err = server_codec
        .decode(&mut buf)
        .expect_err("expected InvalidData error");

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("unknown msg_class"),
        "error message should mention 'unknown msg_class', got: {}",
        err
    );
}

// ---------------------------------------------------------------------------
// Test: body bytes survive round-trip
// ---------------------------------------------------------------------------

#[test]
fn body_survives_round_trip() {
    let fory = make_fory();
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    let body = Bytes::from(vec![0xBEu8; 1024]);
    let req = make_client_request(99, "with-body");
    let mut buf = BytesMut::new();
    client_codec
        .encode(
            OutboundClientMessage::Unary(req, Some(body.clone())),
            &mut buf,
        )
        .expect("encode failed");

    let decoded = server_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundServerMessage::Unary(msg, Some(received_body)) => {
            assert_eq!(received_body.len(), 1024);
            assert!(
                received_body.iter().all(|&b| b == 0xBE),
                "body bytes corrupted"
            );
            match msg {
                ClientMessage::Request(r) => assert_eq!(r.message, "with-body"),
                _ => panic!("expected Request"),
            }
        }
        InboundServerMessage::Unary(_, None) => panic!("expected body, got None"),
        _ => panic!("expected Unary"),
    }
}

// ---------------------------------------------------------------------------
// Test: stream message with body bytes
// ---------------------------------------------------------------------------

#[test]
fn stream_body_survives_round_trip() {
    let fory = make_fory();
    let mut client_codec = StreamingClientCodec::<String, String>::new(fory.clone());
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory.clone());

    let body = Bytes::from(vec![0xAAu8; 512]);
    let open = make_stream_open(11);
    let mut buf = BytesMut::new();
    client_codec
        .encode(
            OutboundClientMessage::Stream(open, Some(body.clone())),
            &mut buf,
        )
        .expect("encode failed");

    let decoded = server_codec
        .decode(&mut buf)
        .expect("decode error")
        .expect("no frame");

    match decoded {
        InboundServerMessage::Stream(msg, Some(received_body)) => {
            assert_eq!(received_body.len(), 512);
            assert!(
                received_body.iter().all(|&b| b == 0xAA),
                "stream body bytes corrupted"
            );
            match msg {
                StreamClientMessage::Open { stream_id, .. } => {
                    assert_eq!(stream_id, 11);
                }
                _ => panic!("expected Open"),
            }
        }
        InboundServerMessage::Stream(_, None) => panic!("expected body, got None"),
        _ => panic!("expected Stream"),
    }
}

// ---------------------------------------------------------------------------
// Test: incomplete frame returns None (framing boundary)
// ---------------------------------------------------------------------------

#[test]
fn incomplete_frame_returns_none() {
    let fory = make_fory();
    let mut server_codec = StreamingServerCodec::<String, String>::new(fory);

    // A partial buffer (not a complete frame) — should return None, not an error.
    let mut buf = BytesMut::from(&b"\x00\x00\x00"[..]);
    let result = server_codec.decode(&mut buf).expect("unexpected error");
    assert!(result.is_none(), "expected None for incomplete frame");
}
