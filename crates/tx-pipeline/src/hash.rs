use ethereum_protocol::Transaction;
use tiny_keccak::{Hasher, Keccak};

/// EIP-4844 blob transaction type. Blob transactions are only ever announced,
/// never broadcast in full.
pub const BLOB_TX_TYPE: u8 = 3;

/// Legacy transactions are reported with type 0, as in `NewPooledTransactionHashes`.
const LEGACY_TX_TYPE: u8 = 0;

/// Returns the transaction hash: Keccak-256 of the canonical envelope bytes.
///
/// For legacy transactions this is the RLP list; for typed (EIP-2718)
/// transactions it is `type || payload`. Both are exactly what
/// [`Transaction::encoded`] stores.
pub fn transaction_hash(transaction: &Transaction) -> [u8; 32] {
    let mut hasher = Keccak::v256();
    hasher.update(&transaction.encoded);
    let mut output = [0u8; 32];
    hasher.finalize(&mut output);
    output
}

/// Returns the EIP-2718 type of a transaction (0 for legacy).
pub fn transaction_type(transaction: &Transaction) -> u8 {
    match transaction.encoded.first() {
        Some(&byte) if byte < 0x80 => byte,
        _ => LEGACY_TX_TYPE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_empty_input_like_keccak256() {
        let transaction = Transaction {
            encoded: Vec::new(),
        };
        assert_eq!(
            hex::encode(transaction_hash(&transaction)),
            "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
        );
    }

    #[test]
    fn hashes_known_legacy_transaction() {
        // EIP-155 example transaction (chain id 1), signed.
        let encoded = hex::decode(
            "f86c098504a817c800825208943535353535353535353535353535353535353535880de0b6b3a76400008025a028ef61340bd939bc2195fe537567866003e1a15d3c71ff63e1590620aa636276a067cbe9d8997f761aecb703304b3800ccf555c9f3dc64214b297fb1966a3b6d83",
        )
        .unwrap();
        let transaction = Transaction { encoded };
        assert_eq!(
            hex::encode(transaction_hash(&transaction)),
            "33469b22e9f636356c4160a87eb19df52b7412e8eac32a4a55ffe88ea8350788"
        );
        assert_eq!(transaction_type(&transaction), 0);
    }

    #[test]
    fn reads_typed_transaction_type_byte() {
        for kind in 1..=4u8 {
            let transaction = Transaction {
                encoded: vec![kind, 0xc0],
            };
            assert_eq!(transaction_type(&transaction), kind);
        }
    }
}
