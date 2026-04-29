use fory::Fory;
use fory_rpc_streaming::*;

fn make_fory() -> Fory {
    let mut fory = Fory::default();
    register_stream_types::<String>(&mut fory).unwrap();
    fory
}

#[test]
fn stream_open_round_trip() {
    let fory = make_fory();
    let msg = StreamClientMessage::Open {
        stream_id: 42,
        method_id: 0xCAFE,
        deadline_ns: 1_000_000_000,
        trace_id: 0x1234_5678_9abc_def0,
        span_id: 0xdead_beef,
        sampling: 1,
        message: "hello".to_string(),
    };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamClientMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamClientMessage::Open {
            stream_id,
            method_id,
            message,
            ..
        } => {
            assert_eq!(stream_id, 42);
            assert_eq!(method_id, 0xCAFE);
            assert_eq!(message, "hello");
        }
        _ => panic!("expected Open"),
    }
}

#[test]
fn stream_data_round_trip() {
    let fory = make_fory();
    let msg = StreamClientMessage::<String>::Data {
        stream_id: 7,
        message: "chunk".to_string(),
    };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamClientMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamClientMessage::Data { stream_id, message } => {
            assert_eq!(stream_id, 7);
            assert_eq!(message, "chunk");
        }
        _ => panic!("expected Data"),
    }
}

#[test]
fn stream_end_round_trip() {
    let fory = make_fory();
    let msg = StreamClientMessage::<String>::End { stream_id: 99 };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamClientMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamClientMessage::End { stream_id } => assert_eq!(stream_id, 99),
        _ => panic!("expected End"),
    }
}

#[test]
fn stream_cancel_round_trip() {
    let fory = make_fory();
    let msg = StreamClientMessage::<String>::Cancel { stream_id: 50 };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamClientMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamClientMessage::Cancel { stream_id } => assert_eq!(stream_id, 50),
        _ => panic!("expected Cancel"),
    }
}

#[test]
fn server_data_round_trip() {
    let fory = make_fory();
    let msg = StreamServerMessage::<String>::Data {
        stream_id: 1,
        message: "response".to_string(),
    };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamServerMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamServerMessage::Data { stream_id, message } => {
            assert_eq!(stream_id, 1);
            assert_eq!(message, "response");
        }
        _ => panic!("expected Data"),
    }
}

#[test]
fn server_end_round_trip() {
    let fory = make_fory();
    let msg = StreamServerMessage::<String>::End { stream_id: 2 };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamServerMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamServerMessage::End { stream_id } => assert_eq!(stream_id, 2),
        _ => panic!("expected End"),
    }
}

#[test]
fn server_error_round_trip() {
    let fory = make_fory();
    let msg = StreamServerMessage::<String>::Error {
        stream_id: 3,
        error: StreamError {
            kind: 1,
            detail: "not found".into(),
        },
    };
    let bytes = fory.serialize(&msg).unwrap();
    let decoded: StreamServerMessage<String> = fory.deserialize(&bytes).unwrap();
    match decoded {
        StreamServerMessage::Error { stream_id, error } => {
            assert_eq!(stream_id, 3);
            assert_eq!(error.kind, 1);
            assert_eq!(error.detail, "not found");
        }
        _ => panic!("expected Error"),
    }
}

#[test]
fn stream_error_display() {
    let err = StreamError {
        kind: 0,
        detail: "gone".into(),
    };
    assert_eq!(format!("{}", err), "gone");
}
