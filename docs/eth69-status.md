# eth/69 Status handshake

## Result

The Rust client exchanged Status with local Geth v1.17.10 on the project's
custom chain. The integration test passed after both peers exchanged DevP2P
Hello. Geth's eth/69 Status decoded to:

```text
protocol_version = 69
network_id       = 1337
genesis          = 1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9
fork_id          = [6fa9bd65, 0]
earliest          = 0
latest            = 0
latest_hash       = 1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9
```

The client validated protocol version, network ID, genesis hash, EIP-2124 fork
compatibility, and Geth's initial block range. It logs
`ETH_STATUS_VALIDATED` only after all of these checks succeed.

This confirms Status compatibility with this local Geth test chain. It is not
evidence of block synchronization or mainnet compatibility.

## eth/69 wire format

The capability selected during Hello is `eth/69`. Its Status differs from
earlier eth versions. Geth v1.17.10's `StatusPacket` and the eth specification
define this exact RLP list:

```text
[
  protocol_version: P,
  network_id: P,
  genesis: B_32,
  fork_id: [fork_hash: B_4, fork_next: P],
  earliest: P,
  latest: P,
  latest_hash: B_32
]
```

The eth Status message code `0x00` is offset by the 16 reserved DevP2P message
codes, giving wire message ID `0x10`. Because DevP2P protocol version 5 enables
Snappy after Hello, the frame payload is the RLP-encoded message ID followed by
Snappy-compressed RLP Status data. The implementation uses raw Snappy block
encoding compatible with Geth's post-Hello framing.

The local Status advertises network ID `1337`, the checked-in test chain's
genesis hash, and a zero-height block range. All block-based forks in the
checked-in genesis are active at block zero; Geth's fork-ID calculation omits
genesis forks and therefore yields `CRC32(genesis_hash) = 6fa9bd65` and
`fork_next = 0`.

## Validation and error handling

Decoding requires exactly seven Status fields, a two-field fork ID, fixed-width
32-byte genesis/head hashes and a 4-byte fork checksum. It rejects trailing RLP
data, incorrect message IDs, malformed Snappy, and compressed or decompressed
Status larger than 1 KiB.

Validation rejects:

- an eth protocol version other than 69;
- a different network ID or genesis hash;
- a fork checksum that does not match the configured local chain;
- a remote `fork_next` already reached by the local head;
- an invalid block range (`earliest > latest`) or zero latest block hash.

On incompatibility, the client emits a structured `ETH_STATUS_REJECTED` log
with the reason and exits unsuccessfully; `ETH_STATUS_VALIDATED` is only emitted
after all checks pass.

The fork check follows the Geth/EIP-2124 rule relevant to this test chain: a
matching checksum is compatible when the announced next fork is not already
passed locally. This chain has no post-genesis scheduled forks and the local
head is block zero. The implementation does not claim to model arbitrary
external fork schedules.

## Tests

The unit tests cover:

- the eth/69 RLP field order and round-trip decoding;
- Snappy message framing and message-code validation;
- malformed field counts and trailing RLP;
- network, genesis, fork, block-range, and fork-next validation;
- oversized compressed-input rejection;
- the local fork checksum reference value.

The real-Geth integration test is intentionally ignored by default. It now
uses the public connection API and, after Status validation, exercises a
well-formed `GetPooledTransactions` request with local Geth. With Geth
running from `scripts\start-geth.ps1`, run:

```powershell
.\scripts\test-geth-status.ps1
```

This script obtains the 64-byte public key from Geth's enode URL and runs
`tests/geth_status.rs` through the public library API. The test queries Geth's
`admin_peers` while the connection is active and requires an `eth/69` peer,
then verifies a correlated empty pooled-transaction response to an unknown
hash request. It passed against local Geth v1.17.10.

## References

- [Ethereum devp2p ETH specification](https://github.com/ethereum/devp2p/blob/master/caps/eth.md#status-0x00)
  defines the eth/69 seven-field Status and block-range fields.
- [EIP-7642](https://eips.ethereum.org/EIPS/eip-7642) describes the eth/69
  protocol update that added the Status block range.
- [EIP-2124](https://eips.ethereum.org/EIPS/eip-2124) defines fork ID encoding
  and compatibility behavior.
- [Geth v1.17.10 `eth/protocols/eth/protocol.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/eth/protocols/eth/protocol.go)
  defines ETH69 and the exact `StatusPacket` fields.
- [Geth v1.17.10 `eth/protocols/eth/handshake.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/eth/protocols/eth/handshake.go)
  sends and validates protocol version, network ID, genesis, fork ID, and block
  range.
- [Geth v1.17.10 `core/forkid/forkid.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/core/forkid/forkid.go)
  computes the CRC32 fork checksum and implements EIP-2124 filtering.
- [Geth v1.17.10 `p2p/peer.go`](https://github.com/ethereum/go-ethereum/blob/v1.17.10/p2p/peer.go)
  defines the base protocol's 16 reserved codes and Snappy activation for
  protocol version 5.
