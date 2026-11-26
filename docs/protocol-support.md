# Protocol support

This crate provides an outbound RLPx/DevP2P connection and a small eth/69
transaction-message API. It is not a full Ethereum execution client.

| Layer | Supported |
|---|---|
| TCP / RLPx | Outbound TCP, EIP-8 ECIES AUTH/ACK, encrypted frame headers/bodies and MAC verification |
| DevP2P | Hello exchange, configured peer identity check, capability intersection, Disconnect on graceful close |
| eth capability | eth/69 only; seven-field Status; Snappy-compressed post-Hello messages |
| Transaction messages | `Transactions`, `NewPooledTransactionHashes`, `GetPooledTransactions`, `PooledTransactions` |
| Other eth/69 messages | Delivered as `EthMessage::Other` with the uncompressed RLP payload; not decoded |

ETH message codes use the sixteen-code DevP2P offset. The transaction-related
wire IDs are `0x12`, `0x18`, `0x19`, and `0x1a`, respectively. `eth/69`
`NewPooledTransactionHashes` is the three-field `types`, `sizes`, `hashes`
structure used by eth/68 through eth/71. The four-field `cells` structure is an
eth/72 addition and is not accepted as an eth/69 announcement.

Transaction envelopes are preserved as bytes: legacy transactions are RLP
lists, and typed EIP-2718 transactions (types 1 through 4, matching Geth
v1.17.10) are carried as RLP byte strings in transaction lists. The codec
validates RLP shape, legacy field count/basic widths, typed field kinds and
widths, access-list and authorization shapes, blob-hash widths, parallel
announcement-array lengths, item counts, and message-size limits. It does
**not** validate signatures, chain IDs, transaction semantics, blob sidecars,
or pool eligibility.

Message limits are bounded to 10 MiB uncompressed, 5,000 transactions per
`Transactions` / `PooledTransactions` list, and 4,096 transaction hashes in
announcements and requests. These are local defensive limits; applications
should still impose tighter policies appropriate to their use.

The connection API handles transport and protocol exchange, not transaction
storage, deduplication, selection, monitoring policy, transaction signing,
relay strategy, block synchronization, or the remaining eth/69 message
families. It does not negotiate versions newer than eth/69.

## Wire-format references

- [ETH wire protocol](https://github.com/ethereum/devp2p/blob/master/caps/eth.md)
  documents the protocol family and message-size guidance. The current master
  specification describes eth/72; its additional `cells` field is not used
  here.
- [EIP-2464](https://eips.ethereum.org/EIPS/eip-2464) defines transaction
  announcement/retrieval message codes and the pooled-transaction list.
- [EIP-2481](https://eips.ethereum.org/EIPS/eip-2481) adds request IDs to the
  `GetPooledTransactions` / `PooledTransactions` packet shapes.
- [EIP-5793](https://eips.ethereum.org/EIPS/eip-5793) defines the three-field
  `NewPooledTransactionHashes` layout used by eth/68 and later before eth/72.
- [EIP-2718](https://eips.ethereum.org/EIPS/eip-2718) defines typed transaction
  envelopes.
- Geth v1.17.10 [`eth/protocols/eth/protocol.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/eth/protocols/eth/protocol.go)
  maps eth/69 to 18 message codes and uses the three-field
  `NewPooledTransactionHashesPacket71` for versions through eth/71; the
  four-field variant is eth/72.
- Geth v1.17.10 [`core/types/transaction.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/core/types/transaction.go)
  shows typed transactions are RLP-encoded as byte strings in transaction
  lists, while legacy transactions are RLP lists.

## Fork compatibility limitation

Callers supply the complete local `EthStatus`, including the fork ID derived
from their chain configuration. `EthStatus::for_local_genesis` is a convenience
only for genesis-only fork schedules. The current validator conservatively
requires the remote fork checksum to match the supplied local checksum; it
does not implement a general fork-schedule-aware EIP-2124 filter or derive
fork IDs from arbitrary chain specs. Use the complete chain-specific fork ID
and treat this implementation as unsuitable for permissive cross-fork
compatibility decisions until that filter is implemented.
