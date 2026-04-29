//! Streaming RPC wire types.
//!
//! These are independent from tarpc's `ClientMessage<T>` / `Response<T>`.
//! Streaming and unary messages coexist on the same connection via a
//! `msg_class` byte discriminator at the frame level (Phase S5).
//!
//! ## Type IDs
//!
//! All types are registered via `register_serializer` (EXT path) to avoid
//! `TYPE_ID_COUNTER` collisions between independently compiled crates.
//! The IDs are computed from fully-qualified type names using the
//! [`tarpc_fory::envelope::fory_wire_id`] FNV-1a hash with the high bit set.
//!
//! ## Wire layout
//!
//! `StreamClientMessage<T>` — u8 discriminant then variant fields:
//! - `0x00` = Open: stream_id(u64), method_id(u32), deadline_ns(u64), trace_id(u128), span_id(u64), sampling(u8), message(T)
//! - `0x01` = Data: stream_id(u64), message(T)
//! - `0x02` = End: stream_id(u64)
//! - `0x03` = Cancel: stream_id(u64)
//!
//! `StreamServerMessage<T>` — u8 discriminant then variant fields:
//! - `0x00` = Data: stream_id(u64), message(T)
//! - `0x01` = End: stream_id(u64)
//! - `0x02` = Error: stream_id(u64), error(StreamError)
//!
//! `StreamError` — kind(u32), detail(String)

use std::any::Any;
use std::io;

use fory::{Error, ForyDefault, ReadContext, Serializer, TypeResolver, WriteContext};
use fory_core::types::RefMode;

use tarpc_fory::envelope::{error_kind_to_u32, u32_to_error_kind};

// ---------------------------------------------------------------------------
// StreamError
// ---------------------------------------------------------------------------

/// Stream-level error sent by the server on handler panic or Err.
///
/// The `kind` field mirrors tarpc's `ServerError` encoding — see
/// [`tarpc_fory::envelope`] module docs for the full `io::ErrorKind` ↔ u32 table.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[error("{detail}")]
pub struct StreamError {
    /// Error kind discriminant (mirrors tarpc::ServerError encoding).
    pub kind: u32,
    /// Human-readable detail.
    pub detail: String,
}

impl StreamError {
    /// Create a `StreamError` from an `io::ErrorKind` and detail message.
    pub fn new(kind: io::ErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind: error_kind_to_u32(kind),
            detail: detail.into(),
        }
    }

    /// Decode the `kind` field back to `io::ErrorKind`.
    pub fn io_kind(&self) -> io::ErrorKind {
        u32_to_error_kind(self.kind)
    }
}

impl ForyDefault for StreamError {
    fn fory_default() -> Self {
        StreamError {
            kind: 0,
            detail: String::new(),
        }
    }
}

impl Serializer for StreamError {
    fn fory_write_data(&self, context: &mut WriteContext) -> Result<(), Error> {
        self.kind.fory_write(context, RefMode::None, false, false)?;
        self.detail
            .fory_write(context, RefMode::None, false, false)?;
        Ok(())
    }

    fn fory_read_data(context: &mut ReadContext) -> Result<Self, Error>
    where
        Self: Sized + ForyDefault,
    {
        let kind = u32::fory_read(context, RefMode::None, false)?;
        let detail = String::fory_read(context, RefMode::None, false)?;
        Ok(StreamError { kind, detail })
    }

    fn fory_type_id_dyn(&self, type_resolver: &TypeResolver) -> Result<fory::TypeId, Error> {
        Self::fory_get_type_id(type_resolver)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// StreamClientMessage<T>
// ---------------------------------------------------------------------------

/// Client → Server streaming messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamClientMessage<T> {
    /// Opens a new stream. Carries the initial request payload + context.
    Open {
        stream_id: u64,
        /// Method identifier — FNV-1a hash of method name for server-side dispatch.
        method_id: u32,
        /// Deadline as nanoseconds remaining (same encoding as ForyRequest).
        deadline_ns: u64,
        /// Trace context — raw trace ID bits.
        trace_id: u128,
        /// Trace context — raw span ID bits.
        span_id: u64,
        /// Sampling decision: 0 = Unsampled, 1 = Sampled.
        sampling: u8,
        /// Initial message (first item in the stream, or the request for server-streaming).
        message: T,
    },
    /// Continuation data frame.
    Data {
        stream_id: u64,
        message: T,
    },
    /// Client finished sending. Server's input stream yields `None`.
    End {
        stream_id: u64,
    },
    /// Client cancels the stream.
    Cancel {
        stream_id: u64,
    },
}

impl<T: Serializer + ForyDefault + 'static> ForyDefault for StreamClientMessage<T> {
    fn fory_default() -> Self {
        StreamClientMessage::End { stream_id: 0 }
    }
}

impl<T: Serializer + ForyDefault + 'static> Serializer for StreamClientMessage<T> {
    fn fory_write_data(&self, context: &mut WriteContext) -> Result<(), Error> {
        match self {
            StreamClientMessage::Open {
                stream_id,
                method_id,
                deadline_ns,
                trace_id,
                span_id,
                sampling,
                message,
            } => {
                context.writer.write_u8(0);
                stream_id.fory_write(context, RefMode::None, false, false)?;
                method_id.fory_write(context, RefMode::None, false, false)?;
                deadline_ns.fory_write(context, RefMode::None, false, false)?;
                trace_id.fory_write(context, RefMode::None, false, false)?;
                span_id.fory_write(context, RefMode::None, false, false)?;
                sampling.fory_write(context, RefMode::None, false, false)?;
                message.fory_write(context, RefMode::None, false, false)?;
            }
            StreamClientMessage::Data { stream_id, message } => {
                context.writer.write_u8(1);
                stream_id.fory_write(context, RefMode::None, false, false)?;
                message.fory_write(context, RefMode::None, false, false)?;
            }
            StreamClientMessage::End { stream_id } => {
                context.writer.write_u8(2);
                stream_id.fory_write(context, RefMode::None, false, false)?;
            }
            StreamClientMessage::Cancel { stream_id } => {
                context.writer.write_u8(3);
                stream_id.fory_write(context, RefMode::None, false, false)?;
            }
        }
        Ok(())
    }

    fn fory_read_data(context: &mut ReadContext) -> Result<Self, Error>
    where
        Self: Sized + ForyDefault,
    {
        let discriminant = context.reader.read_u8()?;
        match discriminant {
            0 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                let method_id = u32::fory_read(context, RefMode::None, false)?;
                let deadline_ns = u64::fory_read(context, RefMode::None, false)?;
                let trace_id = u128::fory_read(context, RefMode::None, false)?;
                let span_id = u64::fory_read(context, RefMode::None, false)?;
                let sampling = u8::fory_read(context, RefMode::None, false)?;
                let message = T::fory_read(context, RefMode::None, false)?;
                Ok(StreamClientMessage::Open {
                    stream_id,
                    method_id,
                    deadline_ns,
                    trace_id,
                    span_id,
                    sampling,
                    message,
                })
            }
            1 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                let message = T::fory_read(context, RefMode::None, false)?;
                Ok(StreamClientMessage::Data { stream_id, message })
            }
            2 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                Ok(StreamClientMessage::End { stream_id })
            }
            3 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                Ok(StreamClientMessage::Cancel { stream_id })
            }
            _ => Err(Error::invalid_data(format!(
                "StreamClientMessage: unknown discriminant {}",
                discriminant
            ))),
        }
    }

    fn fory_type_id_dyn(&self, type_resolver: &TypeResolver) -> Result<fory::TypeId, Error> {
        Self::fory_get_type_id(type_resolver)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// StreamServerMessage<T>
// ---------------------------------------------------------------------------

/// Server → Client streaming messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamServerMessage<T> {
    /// Server sends a data frame (one item in the output stream).
    Data {
        stream_id: u64,
        message: T,
    },
    /// Server finished sending. Client's stream yields `None`.
    End {
        stream_id: u64,
    },
    /// Server error — immediate abort. Client's stream yields `Err` then `None`.
    Error {
        stream_id: u64,
        error: StreamError,
    },
}

impl<T: Serializer + ForyDefault + 'static> ForyDefault for StreamServerMessage<T> {
    fn fory_default() -> Self {
        StreamServerMessage::End { stream_id: 0 }
    }
}

impl<T: Serializer + ForyDefault + 'static> Serializer for StreamServerMessage<T> {
    fn fory_write_data(&self, context: &mut WriteContext) -> Result<(), Error> {
        match self {
            StreamServerMessage::Data { stream_id, message } => {
                context.writer.write_u8(0);
                stream_id.fory_write(context, RefMode::None, false, false)?;
                message.fory_write(context, RefMode::None, false, false)?;
            }
            StreamServerMessage::End { stream_id } => {
                context.writer.write_u8(1);
                stream_id.fory_write(context, RefMode::None, false, false)?;
            }
            StreamServerMessage::Error { stream_id, error } => {
                context.writer.write_u8(2);
                stream_id.fory_write(context, RefMode::None, false, false)?;
                error.fory_write(context, RefMode::None, false, false)?;
            }
        }
        Ok(())
    }

    fn fory_read_data(context: &mut ReadContext) -> Result<Self, Error>
    where
        Self: Sized + ForyDefault,
    {
        let discriminant = context.reader.read_u8()?;
        match discriminant {
            0 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                let message = T::fory_read(context, RefMode::None, false)?;
                Ok(StreamServerMessage::Data { stream_id, message })
            }
            1 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                Ok(StreamServerMessage::End { stream_id })
            }
            2 => {
                let stream_id = u64::fory_read(context, RefMode::None, false)?;
                let error = StreamError::fory_read(context, RefMode::None, false)?;
                Ok(StreamServerMessage::Error { stream_id, error })
            }
            _ => Err(Error::invalid_data(format!(
                "StreamServerMessage: unknown discriminant {}",
                discriminant
            ))),
        }
    }

    fn fory_type_id_dyn(&self, type_resolver: &TypeResolver) -> Result<fory::TypeId, Error> {
        Self::fory_get_type_id(type_resolver)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// Registration helper
// ---------------------------------------------------------------------------

/// Register all streaming wire types for a given message type `T`.
///
/// Uses `register_serializer` (EXT type path) to avoid `TYPE_ID_COUNTER`
/// collisions between crates. IDs are derived from fully-qualified type names
/// via [`runtime_wire_id`] (FNV-1a hash with high bit set).
///
/// Unlike the compile-time [`fory_wire_id`] const fn, the generic types include
/// `std::any::type_name::<T>()` in their hash so that
/// `StreamClientMessage<String>` and `StreamClientMessage<Vec<u8>>` receive
/// **distinct** wire IDs — preventing registration collisions when multiple
/// `T` types share the same `Fory` instance.
///
/// Call once per `T` before serializing or deserializing stream messages:
///
/// ```rust,ignore
/// let mut fory = Fory::default();
/// register_stream_types::<String>(&mut fory).unwrap();
/// ```
///
/// `StreamError` is non-generic and gets a fixed ID.  If `register_stream_types`
/// is called for multiple `T`s in the same `Fory` instance, the `StreamError`
/// registration is attempted each time; duplicate registrations of the same
/// type at the same ID are a no-op.
pub fn register_stream_types<T>(fory: &mut fory::Fory) -> Result<(), fory::Error>
where
    T: Serializer + ForyDefault + Send + 'static,
{
    let t_name = std::any::type_name::<T>();

    // StreamError is non-generic — fixed ID, safe to register multiple times.
    let error_id = runtime_wire_id("fory_rpc_streaming::StreamError");
    // Generic types include T's name so each monomorphisation gets a unique ID.
    let client_id = runtime_wire_id(&format!(
        "fory_rpc_streaming::StreamClientMessage<{}>",
        t_name
    ));
    let server_id = runtime_wire_id(&format!(
        "fory_rpc_streaming::StreamServerMessage<{}>",
        t_name
    ));

    // Ignore duplicate-registration errors for StreamError (same type, same ID).
    let _ = fory.register_serializer::<StreamError>(error_id);
    fory.register_serializer::<StreamClientMessage<T>>(client_id)?;
    fory.register_serializer::<StreamServerMessage<T>>(server_id)?;
    Ok(())
}

/// Compute a wire type ID from a fully-qualified type name at **runtime**.
///
/// Uses FNV-1a (32-bit) with the high bit forced to 1, matching the algorithm
/// used by [`tarpc_fory::envelope::fory_wire_id`] for compile-time IDs.
/// Generic types must include the type argument in `name` (e.g.
/// `"fory_rpc_streaming::StreamClientMessage<String>"`) to avoid collisions
/// across monomorphisations.
pub fn runtime_wire_id(name: &str) -> u32 {
    const FNV_PRIME: u32 = 16_777_619;
    const FNV_OFFSET: u32 = 2_166_136_261;
    let mut hash = FNV_OFFSET;
    for b in name.bytes() {
        hash ^= b as u32;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash | 0x8000_0000
}
