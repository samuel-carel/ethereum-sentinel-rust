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

## Sentinel control plane

The dashboard listens on `127.0.0.1:8765` by default. Change its address with
`--control-plane-bind` or disable it with `--no-control-plane`. Only loopback
addresses are accepted. Host and Origin are restricted to localhost addresses
on the listener's port. Direct public binding and TLS termination are not
supported.

Read-only local access is anonymous unless `--control-viewer-token-file` or
`--control-operator-token-file` is configured. The viewer file contains one
token. The operator file contains either one token or up to 64 lines of
`name:token`, with unique names and tokens. Names contain only letters,
digits, `_` and `-`. A single unnamed token is identified as `operator`.
Each token must contain 32–1024 printable, non-whitespace ASCII characters
and differ from the viewer token. Operator tokens also grant read access. Generate strong random tokens,
store them outside the repository, and restrict file and directory permissions
to the Sentinel service account. Tokens are read at startup; changing a file
requires restarting Sentinel. Do not put tokens in command-line arguments,
URLs, or logs. The dashboard keeps the entered token only in page memory.

For example, on a Unix server with OpenSSL:

```sh
umask 077
mkdir -p "$HOME/.config/sentinel"
openssl rand -hex 32 > "$HOME/.config/sentinel/viewer-token"
printf 'alice:%s\n' "$(openssl rand -hex 32)" > "$HOME/.config/sentinel/operators"
sentinel <normal-peer-options> \
  --control-viewer-token-file "$HOME/.config/sentinel/viewer-token" \
  --control-operator-token-file "$HOME/.config/sentinel/operators" \
  --control-audit-log "$HOME/.config/sentinel/audit.jsonl"
```

Add a uniquely named line for each additional operator, with a different token.
Provision an equivalent restricted directory and ACL on Windows. New Unix audit
files are created with mode `0600`; permissions of existing files are not changed.

Outside the explicit local development mode described below, writes are disabled
unless an operator token and `--control-audit-log` are configured. The JSONL
audit log records the operator name, role, action, time and result. Assign each
developer a separate named token; the name is not proof of identity if a token
is shared. Restrict
access to this file and arrange rotation. Actions are not persisted across
restarts. The process refuses to perform an action if its initial audit write
fails; a failure writing the result means the action outcome can be uncertain.
The global limit is 20 failed authentication attempts per minute and 20
write requests per minute, shared by all clients; reaching the
failure limit temporarily blocks even legitimate clients.

### Local development mode

For a trusted development computer only, pass `--local-dev` alongside the
normal network options. For example, from the workspace root:

```powershell
cargo run -p sentinel -- --mainnet --discover --local-dev
```

This example starts public Ethereum discovery. Open `http://127.0.0.1:8765`;
no token is needed for reads or operator actions. The listener remains
loopback-only and Host, Origin, action-header, JSON and rate-limit checks still
apply. The application cannot determine whether it is running on a developer's
computer: **do not enable this mode on a server or shared machine**. Any local
process or user, including anyone with access through an SSH tunnel, can
perform operator actions. A warning appears in the terminal and dashboard.

`--local-dev` cannot be combined with token files or `--no-control-plane`.
Optionally pass `--control-audit-log` for a persistent JSONL audit attributed to
`local-dev`. Without it, actions are logged at warning level only and may be
suppressed by the log filter; there is no persistent audit trail.

### Remote access

Keep Sentinel bound to loopback on the server. Give each developer a separate,
restricted SSH account and key, and forward the **same local port** as the
server's control-plane port, for example:

```sh
ssh -N -L 127.0.0.1:8765:127.0.0.1:8765 developer@server
```

Open `http://127.0.0.1:8765` on the developer's computer and enter the
appropriate token. SSH encrypts the connection between machines; the HTTP
connections remain on each machine's loopback interface. Secure both hosts,
limit SSH forwarding to the required service, retain SSH access logs, and do
not expose the HTTP listener or an unauthenticated forwarding proxy. Anyone
with local access to either end of the forwarded port can reach the listener,
so configure tokens even with SSH. Assign distinct operator names and tokens,
correlate audit entries with SSH logs, and use separate OS accounts.

### Endpoints and semantics

With authentication configured, send `Authorization: Bearer <token>` to all
endpoints except `/`, `/dashboard.css` and `/dashboard.js`. `GET /api/v1/status` returns the latest snapshot;
`GET /api/v1/events` streams snapshots at most once per second and emits
`resync` on lag; `GET /api/v1/history` returns up to 600 one-second samples;
`GET /api/v1/activity-events` returns up to 200 recent application events;
`GET /api/v1/activity` remains available for compatibility. History
and activity are in memory and disappear at restart. `GET /metrics` returns
Prometheus text. `GET /healthz` returns 200 only while at least one peer is
known connected, discovery is not starting, failed or stopped, and a configured
execution RPC is fresh; otherwise it returns 503. In single-peer mode a peer
is only marked connected after its first eth message, so a connected but
silent peer may be reported as degraded.

The history chart offers one-, five- and ten-minute windows with UTC time and
metric axes. Hover, tap, or focus the chart and use the arrow keys to inspect a
sample. The activity panel retries failed requests and keeps the last received
events visible, marking when the last successful refresh occurred.
The peer table scrolls horizontally when needed. Peer values update in place;
changes to the displayed rows are deferred while interacting with the table
and applied when the pointer or focus leaves it.

`--execution-rpc` points to a trusted HTTP(S) execution JSON-RPC endpoint
without embedded credentials. Every 15 seconds Sentinel checks `net_version`
and the genesis hash before reading the latest block. A failed or older than
60-second RPC observation degrades health; on network ID 1 a head block older
than five minutes also degrades it. This monitoring does not change the ETH
Status sent to peers. Without an RPC, the displayed peer-reported head is not
a verified execution head. Candidate counts are discovery events, not unique
nodes; unavailable values are `null`, not zero. Relay counts represent
scheduled messages, not guaranteed deliveries.

With `--discover --mainnet`, discovery normally forwards only ENR records
whose advertised fork hash matches the configured hash. The dashboard's ENR
fork-mismatch counter counts mismatching events since discovery last started,
not unique nodes or all rejected records. A peer is not accepted as an
Ethereum session until its ETH Status passes the existing network, genesis
and fork validation.

Outside local development mode, all writes require an operator bearer token.
In both modes writes require `Content-Type: application/json` and
`X-Sentinel-Action: 1`; cross-origin requests are rejected. The following
JSON requests are supported:

* `POST /api/v1/actions/shutdown`, body `{}`: request graceful shutdown.
* `POST /api/v1/actions/peer`, body `{"action":"add","enode":"enode://..."}`:
  queue a static candidate in multi-peer mode.
* The same peer endpoint accepts `disconnect`, `reconnect`, `ban` and `unban`
  with `node_id`; `ban` also requires `ttl_seconds` from 1 to 2,592,000.
  Disconnect blocks rediscovery of that peer until reconnected or unbanned.
  The ban and block lists are in memory only. An accepted operation means it
  was scheduled, not that a remote session has already closed or reconnected.
  A connection currently handshaking can take up to the configured connection
  timeout to stop. Peer actions require multi-peer mode (`--multi-peer`).
* The peer endpoint also accepts `{"action":"discovery","pause":true}` or
  `false`; discovery is terminated and restarted, not merely hidden from the
  UI. An accepted response acknowledges the request; monitor discovery state
  for completion. Already queued candidates and existing peer sessions are not
  stopped by pausing discovery.
* `POST /api/v1/actions/log-level` accepts `{"level":"info"}` (also `off`,
  `error`, `warn`, `debug`, or `trace`). This replaces the current filter for
  the process and is not persistent.

The dashboard can export the current snapshot locally as JSON. It does not
reset the pipeline's counters or caches. An HTTP timeout or failed completion
audit can leave the outcome unknown; inspect the current state before retrying.
