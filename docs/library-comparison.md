# Library comparison

| Candidate | Result |
|---|---|
| ethrex-p2p 24.0.0 | Rejected: it pulled in `ethrex-crypto`, whose GNU Keccak assembly does not compile under the Windows MSVC toolchain used here. |
| rlpx 0.4.1 | Rejected for the prototype: Tokio 0.1 APIs, 2017-era dependencies and no maintained Windows update path. Useful as protocol reference only. |
| devp2p 0.4.1 | Rejected: it wraps the same legacy Tokio stack and does not provide an independent maintained modern API. |
| Reth 2.11 | Maintained and protocol-complete, but reusable crates are workspace-internal/placeholders; extracting a standalone Windows build was not practical for this milestone. |

The implementation therefore uses maintained primitives
(`secp256k1`, `aes`, `ctr`, `hmac`, `sha2`, `tiny-keccak`, `rlp`) with an explicit
RLPx state machine. Cryptographic primitives are not reimplemented.
