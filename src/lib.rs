//! Streaming RPC protocol for tarpc-fory.
//!
//! Provides server streaming, client streaming, and bidirectional streaming
//! on top of tarpc-fory's zero-copy transport.
//!
//! # Quick start
//!
//! ```rust,ignore
//! use fory::Fory;
//! use fory_rpc_streaming::{register_stream_types, StreamClientMessage, StreamServerMessage};
//!
//! let mut fory = Fory::default();
//! register_stream_types::<MyMessageType>(&mut fory).unwrap();
//!
//! let msg = StreamClientMessage::Open {
//!     stream_id: 1,
//!     method_id: 0xCAFE,
//!     deadline_ns: 5_000_000_000,
//!     trace_id: 0,
//!     span_id: 0,
//!     sampling: 0,
//!     message: MyMessageType::default(),
//! };
//! let bytes = fory.serialize(&msg).unwrap();
//! let decoded: StreamClientMessage<MyMessageType> = fory.deserialize(&bytes).unwrap();
//! ```

pub mod client;
pub mod codec;
pub mod protocol;
pub mod server;

pub use client::{RouteResult, ServerStreamHandle, StreamClient};
pub use codec::{
    InboundClientMessage, InboundServerMessage, OutboundClientMessage, OutboundServerMessage,
    StreamingClientCodec, StreamingServerCodec,
    MSG_CLASS_STREAM_CLIENT, MSG_CLASS_STREAM_SERVER,
    MSG_CLASS_UNARY_CLIENT, MSG_CLASS_UNARY_SERVER,
};
pub use protocol::{register_stream_types, StreamClientMessage, StreamError, StreamServerMessage};
pub use server::{
    DispatchResult, StreamDispatcher, StreamHandle, StreamOpenInfo, DEFAULT_BUFFER,
};
