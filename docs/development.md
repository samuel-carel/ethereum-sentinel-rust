# Development and workspace guide

The repository root is a virtual Cargo workspace. The reusable
`ethereum-protocol` library lives in `crates/ethereum-protocol`; the minimal
`sentinel` executable lives in `apps/sentinel`. Rust code imports the library
as `ethereum_protocol`. RLPx internals and wire codecs remain private.

## Build and validate

Run from the repository root on Windows PowerShell or a Unix-compatible shell:

```text
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --workspace --all-targets
```

The default test run skips the local Geth integration test. The CI workflow
runs formatting, tests, Clippy, and builds on Windows and Linux.

## Adding a workspace member

Add a new, implemented package directory under `apps/` or `crates/` and list
its relative path in the root `Cargo.toml` `[workspace].members` array. Use
`version.workspace`, `edition.workspace`, and `publish.workspace` in the
package manifest; declare genuinely shared dependency versions once under
`[workspace.dependencies]` and inherit them in member manifests. Keep the
dependency direction acyclic: applications may depend on libraries, but
libraries must not depend on applications. Put a dependency in the protocol
crate only when its library implementation needs it; keep CLI, UI, and other
application-only dependencies in the corresponding app. Update root
documentation, CI, and focused tests with the member. Do not add empty
placeholder packages for future components.

## Local Geth integration

### Windows

Install Geth v1.17.10, then set `GETH_PATH` to the executable if it is not at
`C:\Program Files\Geth\geth.exe`. `GETH_DATADIR` can select an alternate local
data directory; the default reuses `ethereum-sentinel/.geth-local`, which is
ignored by Git. The genesis fixture is tracked at
`crates/ethereum-protocol/tests/fixtures/genesis.json`.

```powershell
.\scripts\start-geth.ps1
.\scripts\test-geth-status.ps1
```

The Geth script disables discovery/NAT, restricts peers to loopback, and binds
the HTTP RPC API only to `127.0.0.1`. Do not change those settings to expose
the local administrative API to an untrusted network.

### Linux

Install Geth v1.17.10 and Rust stable. From the repository root, initialize
the same custom genesis into a private directory and run Geth with loopback
restriction:

```sh
GETH_PATH="${GETH_PATH:-geth}"
GETH_DATADIR="${GETH_DATADIR:-$PWD/ethereum-sentinel/.geth-local}"
"$GETH_PATH" --datadir "$GETH_DATADIR" init crates/ethereum-protocol/tests/fixtures/genesis.json
"$GETH_PATH" --datadir "$GETH_DATADIR" --networkid 1337 --nodiscover \
  --port 30303 --netrestrict 127.0.0.0/8 --nat none \
  --http --http.addr 127.0.0.1 --http.port 8545 \
  --http.api eth,net,web3,admin --ipcdisable
```

In another terminal, extract the 64-byte node public key from
`admin_nodeInfo.result.enode`, then run:

```sh
GETH_REMOTE_ID=<64-byte-node-id-hex> \
GETH_ENDPOINT=127.0.0.1:30303 \
cargo test -p ethereum-protocol --test geth_status -- --ignored --nocapture
```

The integration test also calls `admin_peers` over loopback HTTP; ensure RPC
is enabled on `127.0.0.1:8545` only. It tests a `GetPooledTransactions`
request for a deliberately unknown hash and expects Geth's empty
`PooledTransactions` response. No signed transaction is broadcast or imported.

The ignored test is intentionally opt-in and does not start Geth itself. It
must not be treated as passed unless run against a live local node.

## Session keepalive and reconnection

`SessionManager` keeps the established eth/69 connection active:

- every `--ping-interval` seconds it sends a DevP2P Ping;
- `--inactivity-timeout` closes and reconnects a peer that has not produced
  any Ping, Pong, or eth/69 activity;
- `--initial-backoff` and `--max-backoff` cap exponential reconnection delays;
- `--max-retries` limits reconnection failures; omit it for unlimited retries;
- Ctrl+C sets the shutdown flag and stops the session promptly.

The session also answers passive peer requests with valid empty responses:
PooledTransactions for unknown transaction hashes, and empty BlockHeaders,
BlockBodies, or Receipts lists for corresponding eth/69 requests. Incoming
request shapes are validated before a response is generated.
