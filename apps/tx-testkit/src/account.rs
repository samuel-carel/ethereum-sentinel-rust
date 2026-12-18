//! Test account and EIP-1559 transaction signing.
//!
//! The test private key is derived from a **public** seed string, so there is
//! no secret file to manage: anyone can rebuild the same key. It must only be
//! funded on local test chains, never on a public network.

use secp256k1::{Message, PublicKey, SECP256K1, SecretKey};
use tiny_keccak::{Hasher, Keccak};

/// Public seed of the default test account. Changing it changes the address,
/// which must then be updated in the funded genesis file.
pub const DEFAULT_SEED: &str = "ethereum-sentinel local test account";

/// EIP-2718 type byte of EIP-1559 transactions.
const EIP1559_TX_TYPE: u8 = 2;

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak::v256();
    hasher.update(data);
    let mut output = [0u8; 32];
    hasher.finalize(&mut output);
    output
}

pub struct TestAccount {
    secret_key: SecretKey,
    pub address: [u8; 20],
}

impl TestAccount {
    /// Derives the account from a public seed: private key = keccak256(seed).
    pub fn from_seed(seed: &str) -> anyhow::Result<Self> {
        let secret_key = SecretKey::from_byte_array(&keccak256(seed.as_bytes()))?;
        let public_key = PublicKey::from_secret_key(SECP256K1, &secret_key);
        // Ethereum address: last 20 bytes of keccak256(uncompressed key without 0x04).
        let hash = keccak256(&public_key.serialize_uncompressed()[1..]);
        let mut address = [0u8; 20];
        address.copy_from_slice(&hash[12..]);
        Ok(Self {
            secret_key,
            address,
        })
    }

    pub fn address_hex(&self) -> String {
        format!("0x{}", hex::encode(self.address))
    }

    /// Signs a plain value transfer as an EIP-1559 (type 2) transaction and
    /// returns its canonical envelope bytes (`0x02 || rlp(fields)`).
    pub fn sign_transfer(&self, transfer: &Transfer) -> Vec<u8> {
        let mut unsigned = rlp::RlpStream::new_list(9);
        transfer.append_fields(&mut unsigned);
        let mut signing_payload = vec![EIP1559_TX_TYPE];
        signing_payload.extend_from_slice(&unsigned.out());

        let digest = Message::from_digest(keccak256(&signing_payload));
        let signature = SECP256K1.sign_ecdsa_recoverable(&digest, &self.secret_key);
        let (recovery_id, compact) = signature.serialize_compact();
        let y_parity = i32::from(recovery_id) as u8;

        let mut signed = rlp::RlpStream::new_list(12);
        transfer.append_fields(&mut signed);
        signed.append(&y_parity);
        signed.append(&strip_leading_zeros(&compact[..32]));
        signed.append(&strip_leading_zeros(&compact[32..]));

        let mut envelope = vec![EIP1559_TX_TYPE];
        envelope.extend_from_slice(&signed.out());
        envelope
    }
}

/// The fields of a simple EIP-1559 value transfer.
pub struct Transfer {
    pub chain_id: u64,
    pub nonce: u64,
    pub max_priority_fee_per_gas: u64,
    pub max_fee_per_gas: u64,
    pub gas_limit: u64,
    pub to: [u8; 20],
    pub value: u64,
    /// Calldata. Padding a transfer with data makes it larger than Geth's
    /// 4 KiB broadcast limit, so it is announced instead of pushed in full.
    pub data: Vec<u8>,
}

impl Transfer {
    /// Gas for a transfer with `data_len` bytes of calldata, enough under both
    /// the pre-Prague (16 gas per non-zero byte) and EIP-7623 floor pricing.
    pub fn gas_for_data(data_len: usize) -> u64 {
        21_000 + 40 * data_len as u64
    }

    fn append_fields(&self, stream: &mut rlp::RlpStream) {
        stream.append(&self.chain_id);
        stream.append(&self.nonce);
        stream.append(&self.max_priority_fee_per_gas);
        stream.append(&self.max_fee_per_gas);
        stream.append(&self.gas_limit);
        stream.append(&self.to.as_slice());
        stream.append(&self.value);
        stream.append(&self.data);
        stream.begin_list(0); // empty access list
    }
}

/// RLP integers are big-endian without leading zero bytes.
fn strip_leading_zeros(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|&byte| byte != 0)
        .unwrap_or(bytes.len());
    &bytes[start..]
}

#[cfg(test)]
mod tests {
    use super::*;
    use secp256k1::ecdsa::{RecoverableSignature, RecoveryId};

    #[test]
    fn derives_address_of_known_private_key() {
        // Private key 0x...01 has a well-known address.
        let secret_key = SecretKey::from_byte_array(&{
            let mut key = [0u8; 32];
            key[31] = 1;
            key
        })
        .unwrap();
        let public_key = PublicKey::from_secret_key(SECP256K1, &secret_key);
        let hash = keccak256(&public_key.serialize_uncompressed()[1..]);
        assert_eq!(
            hex::encode(&hash[12..]),
            "7e5f4552091a69125d5dfcb7b8c2659029395bdf"
        );
    }

    #[test]
    fn signed_transfer_is_valid_and_recovers_sender() {
        let account = TestAccount::from_seed(DEFAULT_SEED).unwrap();
        let transfer = Transfer {
            chain_id: 1337,
            nonce: 3,
            max_priority_fee_per_gas: 1_000_000_000,
            max_fee_per_gas: 20_000_000_000,
            gas_limit: 21_000,
            to: [0x11; 20],
            value: 1,
            data: vec![0xab; 3],
        };
        let envelope = account.sign_transfer(&transfer);
        assert_eq!(envelope[0], EIP1559_TX_TYPE);

        let fields = rlp::Rlp::new(&envelope[1..]);
        assert_eq!(fields.item_count().unwrap(), 12);
        assert_eq!(fields.val_at::<u64>(0).unwrap(), 1337);
        assert_eq!(fields.val_at::<u64>(1).unwrap(), 3);

        // Rebuild the signing payload and recover the signer's address.
        let mut unsigned = rlp::RlpStream::new_list(9);
        transfer.append_fields(&mut unsigned);
        let mut payload = vec![EIP1559_TX_TYPE];
        payload.extend_from_slice(&unsigned.out());
        let y_parity: u8 = fields.val_at(9).unwrap();
        let r: Vec<u8> = fields.val_at(10).unwrap();
        let s: Vec<u8> = fields.val_at(11).unwrap();
        let mut compact = [0u8; 64];
        compact[32 - r.len()..32].copy_from_slice(&r);
        compact[64 - s.len()..].copy_from_slice(&s);
        let signature = RecoverableSignature::from_compact(
            &compact,
            RecoveryId::try_from(i32::from(y_parity)).unwrap(),
        )
        .unwrap();
        let recovered = SECP256K1
            .recover_ecdsa(&Message::from_digest(keccak256(&payload)), &signature)
            .unwrap();
        let hash = keccak256(&recovered.serialize_uncompressed()[1..]);
        assert_eq!(&hash[12..], &account.address);
    }
}
