# RLPx handshake debugging

## Result

Validated on Windows against Geth v1.17.10 (`1df30b18`), using the project's
local chain and TCP endpoint `127.0.0.1:30303`.

The client:

1. Sent an EIP-8 AUTH packet.
2. Decrypted and authenticated Geth's ECIES ACK.
3. Sent its encrypted DevP2P Hello.
4. Verified the MAC on Geth's first encrypted frame and decoded Geth's Hello.
5. Found `eth/69` in both peers' advertised capability sets.
6. Exchanged and validated the eth/69 Status message, including network ID,
   genesis hash, fork compatibility, and block range.

The run ended successfully. This confirms the handshake, first encrypted frames
in both directions, and eth/69 Status compatibility for the local custom chain.
It does **not** validate block exchange or synchronization.

## Previous failure and root cause

Geth had reported `ecies: invalid message`. In Geth v1.17.10,
`crypto/ecies.Decrypt` reports this when the ECIES packet is structurally too
short or the authentication tag does not match. The earlier Rust implementation
had several independent wire-incompatible defects:

- It allocated the AUTH encryption buffer without copying the AUTH plaintext
  into the encrypted region.
- It used AES-256-CTR instead of RLPx ECIES' AES-128-CTR.
- It used the library's SHA-256-derived ECDH output instead of the raw
  secp256k1 shared-point x-coordinate used by Geth's ECIES.
- It omitted EIP-8's two-byte packet-size prefix and did not authenticate that
  prefix as ECIES shared data.

Each defect is independently sufficient to prevent interoperability; together
they explain the invalid ECIES message. The prior packet was not instrumented to
identify which check failed first, so attributing the original error to only one
of these defects would go beyond the available evidence. The corrected
implementation passed the complete local Geth exchange described above.

Two launcher issues also blocked the first integration attempt, independently
of the cryptography:

- The Geth script passed the unsupported `--bind` option. The installed Geth
  instead uses `--netrestrict`; the script now restricts peer IPs to
  `127.0.0.0/8`, disables discovery, and disables NAT mapping. Its P2P listener
  itself is wildcard-bound (`admin_nodeInfo.listenAddr` reported `[::]:30303`),
  so the peer restriction—not a socket bind flag—is what limits eligible peers.
- `admin_nodeInfo.result.id` is a 32-byte node identifier, not the 64-byte
  secp256k1 public key required by this client. The runner now extracts that
  public key from the enode URL.

## Implemented handshake

### AUTH and ACK

The initiator sends a two-byte big-endian size followed by an ECIES packet:

```text
size || uncompressed_ephemeral_public_key(65)
     || iv(16) || ciphertext || hmac_sha256(32)
```

The encrypted AUTH RLP list contains the 65-byte recoverable signature, the
initiator's 64-byte public key without the `0x04` SEC1 prefix, a 32-byte nonce,
version `4`, and 100–199 bytes of random padding. The size prefix is passed as
ECIES authenticated shared data and included in the tag calculation.

ECIES uses secp256k1 ECDH's raw x-coordinate, the NIST SHA-256 concatenation
KDF, AES-128-CTR, and HMAC-SHA256 with `SHA256(Km)` as the MAC key. The ACK is
read using its size prefix, authenticated/decrypted with the initiator's
ephemeral private key, and decoded as an RLP list. EIP-8 permits extra fields
and trailing padding; the client reads the expected initial ACK fields.

### Session keys and encrypted frames

After validating the ACK, the client derives the RLPx shared, AES, and MAC
secrets using Keccak-256 and the two handshake nonces. It initializes direction
specific streaming Keccak MAC states with the AUTH/ACK transcripts. Those MAC
states are incremental, so the client does not retain or repeatedly hash an
ever-growing transcript. ECIES and frame-MAC comparisons use constant-time
equality. Frame headers and bodies use AES-256-CTR with a zero IV and the RLPx
header/body MAC construction; frame sizes are capped at the 24-bit wire limit.
The first Geth frame's MAC is checked before decryption.

The client sends a DevP2P Hello (message code `0x80`) with protocol version 5,
its 64-byte public key, and the `eth/69` capability. It decodes Geth's Hello,
which advertised `eth/69` through `eth/72` and `snap/1`. The common capability
selected here is `eth/69`.

## Specification and implementation references

- [EIP-8](https://eips.ethereum.org/EIPS/eip-8) specifies the size-prefixed
  handshake messages, RLP body, version field, padding, and prefix as ECIES
  authenticated data.
- [RLPx transport specification](https://github.com/ethereum/devp2p/blob/master/rlpx.md)
  specifies ECIES, session-key derivation, frame format/MAC, Hello, and
  capability selection.
- [Geth v1.17.10 RLPx implementation](https://github.com/ethereum/go-ethereum/blob/v1.17.10/p2p/rlpx/rlpx.go)
  is the maintained-client reference checked for AUTH construction, EIP-8
  prefix handling, handshake secret derivation, initial MAC states, and frame
  verification.
- [Geth v1.17.10 ECIES implementation](https://github.com/ethereum/go-ethereum/blob/v1.17.10/crypto/ecies/ecies.go)
  is the reference for raw ECDH output, KDF, AES-CTR, and ECIES tag generation.
- [Geth v1.17.10 eth handshake](https://github.com/ethereum/go-ethereum/blob/v1.17.10/eth/protocols/eth/handshake.go)
  shows that capability selection is followed by a separate `eth` Status
  exchange validating protocol version, network ID, genesis hash, fork ID, and
  block-range fields.

The size-prefix format and padding behavior are EIP-8 requirements.
Geth-specific field parsing and its ECIES error behavior are implementation
details confirmed against the pinned Geth source above.

## Tests and integration evidence

The initial RLPx milestone passed its then-current 8 tests:

- AUTH is an RLP list with the expected version and padding.
- The NIST concat-KDF and raw ECDH operations match the included Geth reference
  vectors.
- ECIES ciphertext decrypts and rejects changed authenticated data.
- Outbound Hello structure includes the expected message code, `eth/69`
  capability, zero listen port, and 64-byte node public key.
- Invalid-Hello handling was covered. The current expanded test inventory is
  recorded in [`testing.md`](testing.md).

The local integration command was `scripts\run-client.ps1`. Its successful
output included:

```text
stage="RLPX_ACK_VALIDATED"
stage="HELLO_SEND"
stage="HELLO_WAIT"
stage="RLPX_HANDSHAKE_VALIDATED"  # first encrypted frame MAC verified
stage="HELLO_EXCHANGED" ... capabilities=[("eth", 69), ("eth", 70), ("eth", 71), ("eth", 72), ("snap", 1)]
stage="ETH_NEGOTIATED" eth_version=69
```

These are live Geth-run results, not inferences from a successful TCP connect.
No private keys or derived secrets are logged.

## Library-handoff hardening

The reusable connection checks that the remote Hello node ID equals the
configured 64-byte peer identity before capability negotiation. Frame reads
and writes reject empty or oversized payloads, and decoded Hello/Status/eth
messages have independent bounded sizes. These checks complement the earlier
cryptographic interoperability tests; they do not establish interoperability
with clients other than the tested Geth version.

## Remaining limitations

- The Status implementation is configured for the checked-in custom chain by
  default. Other chains require the correct network ID and genesis hash, plus
  their fork schedule when it differs from this genesis-only test chain.
- There is no full RLPx frame test suite or cross-client integration matrix.
- The local Geth test uses a custom chain and is not evidence of mainnet peer
  interoperability.

The eth/69 Status implementation and its Geth integration evidence are described
in [`eth69-status.md`](eth69-status.md).
