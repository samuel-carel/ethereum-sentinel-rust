# Testing

## Automated tests

Run the workspace checks from the repository root. The current migration
verification completed with the following results:

- `cargo test --workspace --all-targets`: 30 unit tests passed; the opt-in
  Geth integration test was ignored in this default run; the binary and example
  targets compiled.
- `cargo fmt --all -- --check`: passed.
- `cargo check --workspace --all-targets`: passed.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`:
  passed.
- `cargo build --workspace --all-targets`: passed.

The commands are:

```text
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --workspace --all-targets
```

The normal test run skips the local Geth integration test. The protocol
library tests cover Geth reference vectors for ECIES KDF/ECDH and ECIES
authentication, incremental frame-MAC behavior, DevP2P Hello/message codes,
eth/69 Status, Snappy bounds, legacy and typed transaction envelopes, all four
transaction message formats, the three-field eth/69 announcement, malformed
fields, size/count limits, and public error behavior. The sentinel and monitor
example targets are included by `--all-targets`.

The GitHub Actions workflow runs formatting, workspace tests, Clippy, and
builds on Windows and Linux. A separate Ubuntu job downloads the pinned
official Geth v1.17.10 binary, verifies its SHA-256 checksum, initializes the
checked-in test genesis, starts Geth with loopback restrictions, and
explicitly runs the otherwise-ignored integration test. The job stops Geth
even when the test fails.

## Local Geth integration

Geth v1.17.10 initialized the checked-in custom genesis and started with
network ID `1337`. The integration runner obtains the Geth public key from its
enode URL and connects to `127.0.0.1:30303`.

The live integration test checks the RLPx ACK and encrypted-frame MAC,
exchanges DevP2P Hello, negotiates `eth/69`, validates Geth's Snappy-compressed
seven-field Status, and checks that `admin_peers` reports an active eth/69
peer. It also sends a `GetPooledTransactions` request for an unknown hash and
expects the matching empty `PooledTransactions` response. No signed
transaction is sent.

The local Geth test is intentionally ignored by default. After migration,
`scripts\test-geth-status.ps1` passed 1/1 against local Geth
v1.17.10-stable-1df30b18 on Windows. The explicit test kept the peer active,
verified Geth reported eth/69 through `admin_peers`, and received the
correlated empty `PooledTransactions` response to an unknown-hash request.
The test Geth process was stopped afterward and its listener ports were
confirmed closed. This remains evidence for this local Geth version and
genesis only, not for general fork-schedule compatibility or mainnet
interoperability.

Geth's P2P socket is wildcard-bound by this version even though the enode
advertises loopback. The startup script disables discovery and NAT and applies
`--netrestrict 127.0.0.0/8`; the HTTP API is bound to `127.0.0.1`.
