# Library API

The `ethereum-protocol` package is imported in Rust as `ethereum_protocol`. It
exposes `ConnectionConfig`, `EthereumConnection`, `PeerInfo`, `ProtocolError`,
`ProtocolErrorKind`, `EthStatus`, `ForkId`, `EthMessage`, and `Transaction`.
The RLPx cryptographic state machine remains private.

The compiling monitor example at
[`monitor.rs`](../crates/ethereum-protocol/examples/monitor.rs)
shows connection setup, peer metadata, handling transaction announcements and
full transactions, and graceful shutdown. Run it with:

```powershell
cargo run -p ethereum-protocol --example monitor -- `
  --endpoint 127.0.0.1:30303 `
  --remote-id <64-byte-node-id-hex> `
  --network-id 1337 `
  --genesis-hash 1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9
```

Equivalent shell invocation from the repository root:

```sh
cargo run -p ethereum-protocol --example monitor -- \
  --endpoint 127.0.0.1:30303 \
  --remote-id "$GETH_REMOTE_ID" \
  --network-id 1337 \
  --genesis-hash 1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9
```

The example uses `EthStatus::for_local_genesis` only for the checked-in
genesis-only test chain. Applications on chains with scheduled forks must
construct `EthStatus` with the fork ID and block range derived from their chain
configuration. See [protocol support](protocol-support.md) for current
validation limits.

`EthereumConnection::send` accepts the four transaction-related `EthMessage`
variants. `receive` returns those variants and returns other eth/69 messages as
`Other`. Transaction values preserve canonical bytes and are not decoded into
business-level transaction fields. The library does not automatically request
announced transactions or choose transactions to relay.

`ConnectionConfig::validate` exposes configuration errors before connecting.
The connection methods return `ProtocolError`, whose `kind()` identifies
configuration, transport, handshake, incompatible-peer, message, or peer-close
failures; its underlying cause is available through `std::error::Error::source`.
