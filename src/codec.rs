//! Streaming-aware zero-copy codec with `msg_class` discriminator.
//!
//! Adds a single-byte `msg_class` prefix to every frame so that unary
//! (tarpc) and streaming (fory-rpc-streaming) messages can coexist on the
//! same TCP connection without ambiguity.
//!
//! # Wire format
//!
//! ```text
//! [ outer_length: 4 B BE ][ msg_class: 1 B ][ fory envelope ][ body bytes ][ body_len: 4 B LE ]
//! ```
//!
//! The `outer_length` and `body_len` suffix follow the same convention as
//! `tarpc-fory`'s `encode_frame` / `split_frame_body`.  The `msg_class` byte
//! sits at the front of the inner payload (inside the length-delimited frame).
//!
//! ## `msg_class` values
//!
//! | Value  | Meaning                                   |
//! |--------|-------------------------------------------|
//! | `0x00` | Unary `ClientMessage<Req>` (server reads)  |
//! | `0x01` | Unary `Response<Resp>` (client reads)      |
//! | `0x10` | `StreamClientMessage<Req>` (server reads)  |
//! | `0x11` | `StreamServerMessage<Resp>` (client reads) |
//!
//! # Codecs
//!
//! | Codec                  | Decoder item               | Encoder item               |
//! |------------------------|----------------------------|----------------------------|
//! | [`StreamingServerCodec`] | [`InboundServerMessage`]  | [`OutboundServerMessage`]  |
//! | [`StreamingClientCodec`] | [`InboundClientMessage`]  | [`OutboundClientMessage`]  |
//!
//! **Wire compatibility:** `StreamingServerCodec`/`StreamingClientCodec` are NOT
//! wire-compatible with `tarpc_fory::zerocopy::ServerZeroCopyCodec`/`ClientZeroCopyCodec`.
//! Both sides of a connection must use the same codec family. The `msg_class` prefix byte
//! (position 0 of the inner frame) is not present in the non-streaming codec.

use std::{io, marker::PhantomData, sync::Arc};

use fory::Fory;
use tarpc::{ClientMessage, Response};
use tokio_util::{
    bytes::{Bytes, BytesMut},
    codec::LengthDelimitedCodec,
};

use tarpc_fory::{
    encode_frame, split_frame_body, ForyClientMessage, ForyResponse, MAX_FRAME_LEN,
};

use crate::protocol::{StreamClientMessage, StreamServerMessage};

// ---------------------------------------------------------------------------
// msg_class constants
// ---------------------------------------------------------------------------

/// `msg_class` byte: unary `ClientMessage<Req>` sent by the client.
pub const MSG_CLASS_UNARY_CLIENT: u8 = 0x00;
/// `msg_class` byte: unary `Response<Resp>` sent by the server.
pub const MSG_CLASS_UNARY_SERVER: u8 = 0x01;
/// `msg_class` byte: `StreamClientMessage<Req>` sent by the client.
pub const MSG_CLASS_STREAM_CLIENT: u8 = 0x10;
/// `msg_class` byte: `StreamServerMessage<Resp>` sent by the server.
pub const MSG_CLASS_STREAM_SERVER: u8 = 0x11;

// ---------------------------------------------------------------------------
// Unified message enums
// ---------------------------------------------------------------------------

/// Unified inbound message for the **server** side.
///
/// The server receives either a tarpc unary request or a streaming client message.
#[derive(Debug)]
pub enum InboundServerMessage<Req> {
    /// Unary tarpc `ClientMessage` (msg_class `0x00`).
    Unary(ClientMessage<Req>, Option<Bytes>),
    /// Streaming `StreamClientMessage` (msg_class `0x10`).
    Stream(StreamClientMessage<Req>, Option<Bytes>),
}

/// Unified inbound message for the **client** side.
///
/// The client receives either a tarpc unary response or a streaming server message.
#[derive(Debug)]
pub enum InboundClientMessage<Resp> {
    /// Unary tarpc `Response` (msg_class `0x01`).
    Unary(Response<Resp>, Option<Bytes>),
    /// Streaming `StreamServerMessage` (msg_class `0x11`).
    Stream(StreamServerMessage<Resp>, Option<Bytes>),
}

/// Unified outbound message for the **server** side.
///
/// The server sends either a tarpc unary response or a streaming server message.
#[derive(Debug)]
pub enum OutboundServerMessage<Resp> {
    /// Unary tarpc `Response` (msg_class `0x01`).
    Unary(Response<Resp>, Option<Bytes>),
    /// Streaming `StreamServerMessage` (msg_class `0x11`).
    Stream(StreamServerMessage<Resp>, Option<Bytes>),
}

/// Unified outbound message for the **client** side.
///
/// The client sends either a tarpc unary request or a streaming client message.
#[derive(Debug)]
pub enum OutboundClientMessage<Req> {
    /// Unary tarpc `ClientMessage` (msg_class `0x00`).
    Unary(ClientMessage<Req>, Option<Bytes>),
    /// Streaming `StreamClientMessage` (msg_class `0x10`).
    Stream(StreamClientMessage<Req>, Option<Bytes>),
}

// ---------------------------------------------------------------------------
// StreamingServerCodec
// ---------------------------------------------------------------------------

/// Streaming-aware codec for the **server** side.
///
/// - `Decoder::Item` = [`InboundServerMessage<Req>`]
/// - `Encoder::Item` = [`OutboundServerMessage<Resp>`]
pub struct StreamingServerCodec<Req, Resp> {
    fory: Arc<Fory>,
    inner: LengthDelimitedCodec,
    _marker: PhantomData<(Req, Resp)>,
}

impl<Req, Resp> StreamingServerCodec<Req, Resp> {
    /// Create a new server-side streaming codec.
    pub fn new(fory: Arc<Fory>) -> Self {
        let mut inner = LengthDelimitedCodec::new();
        inner.set_max_frame_length(MAX_FRAME_LEN);
        Self {
            fory,
            inner,
            _marker: PhantomData,
        }
    }
}

impl<Req, Resp> tokio_util::codec::Decoder for StreamingServerCodec<Req, Resp>
where
    Req: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
    Resp: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
{
    type Item = InboundServerMessage<Req>;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let mut frame = match self.inner.decode(src)? {
            Some(f) => f,
            None => return Ok(None),
        };

        if frame.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty frame"));
        }

        // Extract msg_class from the first byte, leaving the rest as the payload.
        let msg_class = frame[0];
        // Advance past the msg_class byte.
        let mut payload = frame.split_off(1);

        let (envelope, body) = split_frame_body(&mut payload)?;

        match msg_class {
            MSG_CLASS_UNARY_CLIENT => {
                let wrapper: ForyClientMessage<Req> = self
                    .fory
                    .deserialize(&envelope[..])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                Ok(Some(InboundServerMessage::Unary(
                    ClientMessage::from(wrapper),
                    body,
                )))
            }
            MSG_CLASS_STREAM_CLIENT => {
                let msg: StreamClientMessage<Req> = self
                    .fory
                    .deserialize(&envelope[..])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                Ok(Some(InboundServerMessage::Stream(msg, body)))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown msg_class 0x{:02x}", msg_class),
            )),
        }
    }
}

impl<Req, Resp> tokio_util::codec::Encoder<OutboundServerMessage<Resp>>
    for StreamingServerCodec<Req, Resp>
where
    Req: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
    Resp: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
{
    type Error = io::Error;

    fn encode(
        &mut self,
        item: OutboundServerMessage<Resp>,
        dst: &mut BytesMut,
    ) -> Result<(), Self::Error> {
        match item {
            OutboundServerMessage::Unary(resp, body) => {
                let wrapper = ForyResponse::<Resp>::from(&resp);
                let envelope_bytes = self
                    .fory
                    .serialize(&wrapper)
                    .map(Bytes::from)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                encode_with_class(&mut self.inner, MSG_CLASS_UNARY_SERVER, envelope_bytes, body, dst)
            }
            OutboundServerMessage::Stream(msg, body) => {
                let envelope_bytes = self
                    .fory
                    .serialize(&msg)
                    .map(Bytes::from)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                encode_with_class(&mut self.inner, MSG_CLASS_STREAM_SERVER, envelope_bytes, body, dst)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// StreamingClientCodec
// ---------------------------------------------------------------------------

/// Streaming-aware codec for the **client** side.
///
/// - `Decoder::Item` = [`InboundClientMessage<Resp>`]
/// - `Encoder::Item` = [`OutboundClientMessage<Req>`]
pub struct StreamingClientCodec<Req, Resp> {
    fory: Arc<Fory>,
    inner: LengthDelimitedCodec,
    _marker: PhantomData<(Req, Resp)>,
}

impl<Req, Resp> StreamingClientCodec<Req, Resp> {
    /// Create a new client-side streaming codec.
    pub fn new(fory: Arc<Fory>) -> Self {
        let mut inner = LengthDelimitedCodec::new();
        inner.set_max_frame_length(MAX_FRAME_LEN);
        Self {
            fory,
            inner,
            _marker: PhantomData,
        }
    }
}

impl<Req, Resp> tokio_util::codec::Decoder for StreamingClientCodec<Req, Resp>
where
    Req: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
    Resp: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
{
    type Item = InboundClientMessage<Resp>;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let mut frame = match self.inner.decode(src)? {
            Some(f) => f,
            None => return Ok(None),
        };

        if frame.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty frame"));
        }

        let msg_class = frame[0];
        let mut payload = frame.split_off(1);

        let (envelope, body) = split_frame_body(&mut payload)?;

        match msg_class {
            MSG_CLASS_UNARY_SERVER => {
                let wrapper: ForyResponse<Resp> = self
                    .fory
                    .deserialize(&envelope[..])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                Ok(Some(InboundClientMessage::Unary(
                    Response::from(wrapper),
                    body,
                )))
            }
            MSG_CLASS_STREAM_SERVER => {
                let msg: StreamServerMessage<Resp> = self
                    .fory
                    .deserialize(&envelope[..])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                Ok(Some(InboundClientMessage::Stream(msg, body)))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown msg_class 0x{:02x}", msg_class),
            )),
        }
    }
}

impl<Req, Resp> tokio_util::codec::Encoder<OutboundClientMessage<Req>>
    for StreamingClientCodec<Req, Resp>
where
    Req: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
    Resp: fory::Serializer + fory::ForyDefault + Clone + Send + 'static,
{
    type Error = io::Error;

    fn encode(
        &mut self,
        item: OutboundClientMessage<Req>,
        dst: &mut BytesMut,
    ) -> Result<(), Self::Error> {
        match item {
            OutboundClientMessage::Unary(msg, body) => {
                let wrapper = ForyClientMessage::<Req>::from(&msg);
                let envelope_bytes = self
                    .fory
                    .serialize(&wrapper)
                    .map(Bytes::from)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                encode_with_class(&mut self.inner, MSG_CLASS_UNARY_CLIENT, envelope_bytes, body, dst)
            }
            OutboundClientMessage::Stream(msg, body) => {
                let envelope_bytes = self
                    .fory
                    .serialize(&msg)
                    .map(Bytes::from)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                encode_with_class(&mut self.inner, MSG_CLASS_STREAM_CLIENT, envelope_bytes, body, dst)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Internal encoding helper
// ---------------------------------------------------------------------------

/// Encode `[ msg_class ][ envelope ][ body ][ body_len: u32 LE ]` as a
/// length-delimited frame.
///
/// The `msg_class` byte is prepended to the envelope before calling the
/// shared `encode_frame` helper from `tarpc-fory`.  The resulting wire layout
/// matches the spec:
///
/// ```text
/// [ outer_length: 4 B BE ][ msg_class: 1 B ][ fory envelope ][ body bytes ][ body_len: 4 B LE ]
/// ```
fn encode_with_class(
    inner: &mut LengthDelimitedCodec,
    msg_class: u8,
    envelope: Bytes,
    body: Option<Bytes>,
    dst: &mut BytesMut,
) -> Result<(), io::Error> {
    // Prepend msg_class to the envelope so encode_frame sees a single blob.
    let mut prefixed = BytesMut::with_capacity(1 + envelope.len());
    prefixed.extend_from_slice(&[msg_class]);
    prefixed.extend_from_slice(&envelope);
    encode_frame(inner, prefixed.freeze(), body, dst)
}
