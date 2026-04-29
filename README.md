# fory-rpc-streaming

[![Crates.io](https://img.shields.io/crates/v/fory-rpc-streaming.svg)](https://crates.io/crates/fory-rpc-streaming)
[![License: MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

Streaming RPC protocol for [`tarpc-fory`](https://crates.io/crates/tarpc-fory) — server, client, and bidirectional streaming over Apache Fory binary codec.

## Features

- **Server streaming**: server yields a stream of responses to a single request
- **Client streaming**: client sends a stream of items, server returns one response
- **Bidirectional streaming**: both sides stream concurrently
- **Zero-copy bulk payloads**: `StreamData` frames use the same body-out-of-band wire format as tarpc-fory
- **Backpressure**: per-stream `max_buffered_items` (default 64) via bounded mpsc channels
- **Error handling**: immediate abort — `StreamError` terminates the stream, client sees `Err` then `None`
- **Multiplexing**: streams + unary RPCs coexist on one TCP connection via `msg_class` byte discriminator

## Quick start

```rust
use tarpc_fory::fory_service;

#[tarpc::service]
#[fory_service]
trait Storage {
    async fn get(key: String) -> Vec<u8>;

    #[streaming(server)]
    async fn list(prefix: String) -> Entry;

    #[streaming(client)]
    async fn upload(chunk: Vec<u8>) -> UploadResult;

    #[streaming(bidirectional)]
    async fn replicate(shard: ShardData) -> ReplicateAck;
}
```

## Architecture

```
fory-rpc-streaming (this crate)
  ├── protocol.rs     — StreamClientMessage, StreamServerMessage, StreamError
  ├── codec.rs        — msg_class discriminator + zero-copy codec
  ├── server.rs       — StreamDispatcher (routes messages to handler channels)
  └── client.rs       — StreamClient (routes responses to caller streams)

Depends on:
  └── tarpc-fory      — envelope types, fory Serializer impls, zero-copy transport
      └── tarpc 0.37  — upstream, unmodified
```

## Wire format

Each frame carries a `msg_class` byte prefix:

```
[ msg_class: u8 ][ fory-encoded envelope ][ body bytes ][ body_len: u32 LE ]

msg_class:
  0x00 = tarpc unary ClientMessage
  0x01 = tarpc unary Response
  0x10 = StreamClientMessage
  0x11 = StreamServerMessage
```

Unary and streaming coexist on the same connection.

## Stream lifecycle

```
Client                              Server
  ├──StreamOpen{id, ctx, msg}──────>│  handler starts
  ├──StreamData{id, msg}───────────>│  handler receives via Stream
  ├──StreamEnd{id}─────────────────>│  handler's input yields None
  │<────────StreamData{id, resp}────┤  handler yields via Stream
  │<────────StreamEnd{id}───────────┤  handler done

  (or at any point:)
  │<────────StreamError{id, err}────┤  handler panicked / returned Err
```

## Status

68 tests including 8 end-to-end TCP integration tests covering all streaming modes, error paths, concurrent streams, mixed unary+streaming, backpressure, and 4 MiB zero-copy payloads.

## License

Dual-licensed under either of:

- [MIT license](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option.
