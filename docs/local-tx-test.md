# End-to-end test with real transactions (local Geth)

The genesis-only local chain has no funded account, so no transaction can be
sent on it. This test uses a second genesis,
`apps/tx-testkit/fixtures/genesis-funded.json`, which gives 1,000 test ETH to a
test account, and the `tx-testkit` tool to send real signed transactions to
Geth. The sentinel receives them over eth/69 exactly as it would from any peer.

```
tx-testkit send ──RPC──► Geth (local) ──eth/69──► sentinel ──► receptions.jsonl
       │                                                              │
       └──────────── sent.jsonl ─────► tx-testkit verify ◄────────────┘
```

No block is produced (there is no consensus client), which does not matter:
transactions stay in Geth's pool and are propagated to peers, which is what the
sentinel observes.

## Test account

The private key is `keccak256("ethereum-sentinel local test account")`: it is
derived from a **public** seed, so there is no secret file. Its address is
`0x8a5ea082024575ace6d0a7a9d644fb755bbbb97c`
(`cargo run -p tx-testkit -- address`). Never fund it on a public network.

## Steps (three PowerShell terminals, from the repository root)

1. Start Geth with the funded genesis. It uses its own data directory,
   `ethereum-sentinel/.geth-local/funded`, so the CI chain is untouched:

   ```powershell
   .\scripts\start-geth-funded.ps1
   ```

2. Start the sentinel. The script reads the node ID and genesis hash from Geth:

   ```powershell
   .\scripts\run-sentinel-local.ps1 -TxLog receptions.jsonl
   ```

   Wait for `peer session established`.

3. Send transactions, then compare:

   ```powershell
   cargo run -p tx-testkit -- send --count 20 --out sent.jsonl
   cargo run -p tx-testkit -- verify --sent sent.jsonl --receptions receptions.jsonl
   ```

   Add `--data-bytes 5000` to send transactions larger than Geth's 4 KiB
   broadcast limit: Geth then only announces them, and the sentinel has to
   fetch them with `GetPooledTransactions`.

`verify` prints the share of sent transactions received, the latency to first
reception (min, median, p95, max) and the reception kinds; it exits with code 1
if any transaction is missing. The sentinel flushes its log every
`-StatsInterval` seconds and on Ctrl+C, so wait one interval before verifying.

To restart from an empty pool, stop Geth and delete
`ethereum-sentinel/.geth-local/funded`.

## Results (Windows, Geth v1.17.10, single local peer)

| Date / code | Run | Sent | Received | Path observed | Latency median (p95) |
|---|---|---|---|---|---|
| 2026-12-16, before multi-peer | `--count 20` | 20 | 20 (100 %) | 20 `broadcast` | 3.5 ms (5.2 ms) |
| 2026-12-16, before multi-peer | `--count 10 --data-bytes 5000` | 10 | 10 (100 %) | 10 `announcement` → 10 fetches → 10 `pooled` | 5.8 ms (7.5 ms) |
| 2026-12-18, `main` 7d9885d | `--count 20` | 20 | 20 (100 %) | 20 `broadcast` | 3.9 ms (6.6 ms) |
| 2026-12-18, `main` 7d9885d | `--count 10 --data-bytes 5000` | 10 | 10 (100 %) | 10 `announcement` → 10 fetches → 10 `pooled` | 5.2 ms (6.4 ms) |

`run-sentinel-local.ps1 -SessionLog sessions.jsonl` also writes the
connection diagnostics log.

With a single peer, Geth pushes small transactions in full (⌈√1⌉ = 1 peer) and
only announces large ones, as expected. Both reception paths of the pipeline
(full broadcast, announcement plus `GetPooledTransactions`) work against a real
node, with no undelivered hash.

Limits: one peer, one client (Geth), loopback latency only. Multi-client and
multi-peer behaviour still needs a multi-client network.
