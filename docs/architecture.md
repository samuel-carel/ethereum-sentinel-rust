# Architecture and workspace boundaries

This repository is a virtual Cargo workspace with these members:

- `crates/ethereum-protocol` is the reusable library package
  `ethereum-protocol`, imported in Rust as `ethereum_protocol`.
- `crates/tx-pipeline` depends on `ethereum-protocol` and holds the
  transaction policy the protocol library deliberately leaves out: reception
  records, deduplication, fetching announced transactions, relay planning and
  serving pooled transactions. It performs no I/O; see
  [`tx-pipeline.md`](tx-pipeline.md).
- `apps/sentinel` is the `sentinel` executable and depends on both libraries.
  It adapts CLI arguments and output; it contains no protocol implementation.
- `crates/peer-discovery` finds candidate peers with discv4 (`reth-discv4`).
- `apps/tx-testkit` is a test tool, not part of the sentinel: it signs test
  transactions, submits them to a local node over loopback JSON-RPC and
  compares them with the sentinel's reception log; see
  [`local-tx-test.md`](local-tx-test.md).

The dependency direction is one-way: applications may depend on the protocol
library, while the protocol library must not depend on an application. Do not
add placeholder crates for planned team components. When a component is
approved, add its real package path to the root workspace manifest, inherit
workspace package metadata and shared dependency versions where appropriate,
and keep application-specific dependencies out of the protocol library.

Within the protocol library:

- `ConnectionConfig`, `EthereumConnection`, `PeerInfo`, `ProtocolError`, and
  `ProtocolErrorKind` form the public API.
- `rlpx` owns the outbound TCP stream, EIP-8 ECIES AUTH/ACK, AES-CTR frame
  encryption, incremental Keccak MAC state, frame limits, and shutdown.
- `devp2p` encodes/decodes Hello, applies the reserved message-code offset,
  verifies the configured peer identity, and negotiates the common capability.
- `eth_status` owns the eth/69 seven-field Status and chain-identity checks.
- `snappy` bounds compressed/decompressed payloads.
- `eth_message` implements the four eth/69 transaction messages and preserves
  unsupported eth messages as opaque RLP payloads.
- `apps/sentinel/src/main.rs` is the CLI adapter;
  [`monitor.rs`](../crates/ethereum-protocol/examples/monitor.rs) demonstrates
  the public library interface.

Protocol stages emit structured fields for TCP, RLPx ACK/frame validation,
capability negotiation, and Status send/receive/validation/rejection. No
private key or derived secret is logged.

The connection validates peer identity/status before returning an active
`EthereumConnection`. Transaction bytes remain opaque to applications after
basic envelope and RLP validation. It does not store, sign, select, or
automatically propagate transactions. See
[`protocol-support.md`](protocol-support.md) for message limits and fork-ID
compatibility limitations.

The public connection API returns `ProtocolError`, whose kind distinguishes
configuration, transport, handshake, incompatible-peer, message, and
peer-closed failures. The underlying error remains available through the
standard error source chain.
