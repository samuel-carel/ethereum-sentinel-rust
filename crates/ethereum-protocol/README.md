# ethereum-protocol

Reusable Rust library for outbound Ethereum RLPx/DevP2P connections and
bounded eth/69 transaction-message codecs. The Rust import name is
`ethereum_protocol`. See the repository-root [API guide](../../docs/api.md),
[protocol support](../../docs/protocol-support.md), and
[development guide](../../docs/development.md).

## Local Geth

From the repository root:

```powershell
.\scripts\start-geth.ps1
.\scripts\run-client.ps1
.\scripts\test-geth-status.ps1
```

The optional Geth integration test is ignored in the default suite and
requires a running local Geth v1.17.10 node.

## Tests

```sh
cargo test -p ethereum-protocol --all-targets
```

The library has a reusable public connection API and codecs for the eth/69
transaction-message family. Its RLPx and Status milestones were validated
against local Geth, and the opt-in integration checks the
`GetPooledTransactions` / empty `PooledTransactions` exchange. This does not
validate general fork-schedule compatibility, block synchronization, or
mainnet interoperability.
