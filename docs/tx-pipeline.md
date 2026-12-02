# Transaction pipeline: reception, deduplication and relay

The `tx-pipeline` crate (`crates/tx-pipeline`) decides what the sentinel does
with transaction messages. It owns no socket: the session layer feeds it every
eth/69 message and sends back what it returns ("sans-IO" design). Every rule
below is covered by unit tests in `src/pipeline.rs`.

## Reception

A transaction reaches the sentinel in one of three ways, each recorded with its
own `kind`:

| `kind` | eth/69 message | Content |
|---|---|---|
| `announcement` | `NewPooledTransactionHashes` (0x08) | hash, type, size |
| `broadcast` | `Transactions` (0x02) | full body, pushed unsolicited |
| `pooled` | `PooledTransactions` (0x0a) | full body, answer to our request |

The transaction hash is Keccak-256 of the canonical envelope bytes (legacy RLP
list, or `type || payload` for EIP-2718 typed transactions).

## Deduplication

`SeenCache` remembers each hash with the first peer and time it was seen, the
number of announcements and deliveries, and the body once received. It is
bounded twice:

- capacity (`--dedup-capacity`, default 200,000 hashes), oldest evicted first;
- time-to-live (`--dedup-ttl`, default 3,600 s).

Each peer also has a `KnownSet` (32,768 hashes, as in Geth) of transactions it
already has, because it sent or announced them or because we relayed them.

Duplicates are **not** dropped from the measurements: every reception is
written to the log with `first_seen = false`, because the number of peers
delivering the same transaction and their order matter for the propagation
study.

## Fetching announced transactions

For each announced hash that has no body yet and is not already requested, the
pipeline sends `GetPooledTransactions` to the announcing peer:

- at most 256 hashes and 128 KiB of announced size per request (Geth limits);
- a hash requested from one peer is not requested again from another peer
  while the request is pending;
- hashes missing from the answer, or not answered within 5 s, are released and
  can be requested from the next peer that announces them;
- **blob transactions (type 3) are not fetched.** Their network form carries
  the blob sidecar (≈128 KiB per blob), which the sentinel does not need. Note
  that the current `eth_message` codec rejects that network form (it expects
  the 14-field canonical payload), so fetching blobs would also fail to decode.

`--no-fetch` disables fetching; the sentinel then only records announcements
and broadcast bodies.

## Relay

A transaction is relayed once, when its body first becomes available, to every
connected peer except the sender and the peers that already know it, using the
Geth strategy:

- the full body goes to ⌈√n⌉ of the n targets;
- the remaining targets receive only an announcement (type, size, hash);
- blob transactions and transactions larger than 4 KiB are only announced.

Targets are then marked as knowing the hash, so it is never sent twice to the
same peer. `--no-relay` disables relay.

The current `SessionManager` drives a single peer, so relay targets appear only
once multi-peer management is added: the pipeline already returns per-peer
`relay` messages for it to send.

## Serving requests

`GetPooledTransactions` from a peer is answered with the bodies held in the
cache, in request order, skipping unknown hashes, up to 2 MiB. This replaces the
empty answer of `build_peer_response`, through
`SessionManager::run_with_replies`.

## Reception log (for the benchmark)

`--tx-log receptions.jsonl` appends one JSON object per reception:

```json
{"ts_us":1764673402417123,"sentinel":"s1","region":"eu-west",
 "peer":"<128 hex chars>","client":"Geth/v1.17.10-stable/linux-amd64/go1.24",
 "hash":"0x…","kind":"announcement","tx_type":2,"size":120,"first_seen":true}
```

`ts_us` is wall-clock time in microseconds since the Unix epoch: sentinel clocks
must be synchronised (NTP/chrony) for cross-region comparison. The file loads
directly with `pandas.read_json(path, lines=True)`.

Statistics are logged every `--stats-interval` seconds (default 30) and at
shutdown: unique transactions, duplicate ratio, fetches, relays, cache size.

## Example

```powershell
cargo run -p sentinel -- `
  --endpoint 127.0.0.1:30303 `
  --remote-id <64-byte-node-id-hex> `
  --tx-log receptions.jsonl `
  --sentinel-id s1 `
  --region eu-west
```
