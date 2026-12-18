# Ethereum Sentinel

An experimental Rust workspace for outbound Ethereum DevP2P connections.
`ethereum-protocol` is the reusable RLPx/DevP2P/eth/69 library; `sentinel` is
a minimal CLI adapter. The client completes RLPx, exchanges DevP2P Hello and
eth/69 Status, and exposes bounded eth/69 transaction-message codecs.
It also provides Ping/Pong keepalive, passive peer-request responses, and
bounded automatic reconnection.

## Workspace members

- [`crates/ethereum-protocol/`](crates/ethereum-protocol/) — reusable protocol
  implementation and public Rust API (`ethereum_protocol`).
- [`crates/tx-pipeline/`](crates/tx-pipeline/) — transaction reception,
  deduplication, fetching, relay planning and reception log (`tx_pipeline`).
- [`apps/sentinel/`](apps/sentinel/) — CLI binary (`sentinel`), which depends
  on the protocol library and contains no protocol implementation.
- [`apps/tx-testkit/`](apps/tx-testkit/) — local test tool (`tx-testkit`):
  sends signed test transactions to a local node and verifies that the
  sentinel received them.

Start with:

- [Library API, monitor example, and control plane](docs/api.md)
- [Protocol support and limitations](docs/protocol-support.md)
- [Architecture and workspace boundaries](docs/architecture.md)
- [Development and local Geth testing](docs/development.md)
- [eth/69 Status implementation notes](docs/eth69-status.md)
- [RLPx handshake debugging report](docs/handshake-debugging.md)
- [Transaction pipeline: reception, deduplication and relay](docs/tx-pipeline.md)
- [End-to-end test with real transactions on a local Geth](docs/local-tx-test.md)

Run checks from the workspace root:

```sh
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --workspace --all-targets
```

The project is a protocol library and a demonstration executable, not a
transaction pool, wallet, full node, or relay strategy. See the protocol
support document before using it with chains other than the genesis-only local
test chain.
