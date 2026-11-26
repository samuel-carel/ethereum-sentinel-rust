use anyhow::{Context, Result};

pub const ETH_STATUS_MESSAGE_CODE: u8 = 0x10;
pub const ETH_PROTOCOL_VERSION: u32 = 69;
const MAX_STATUS_MESSAGE_SIZE: usize = 1024;
use crate::snappy;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkId {
    pub hash: [u8; 4],
    pub next: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EthStatus {
    pub protocol_version: u32,
    pub network_id: u64,
    pub genesis_hash: [u8; 32],
    pub fork_id: ForkId,
    pub earliest_block: u64,
    pub latest_block: u64,
    pub latest_block_hash: [u8; 32],
}

impl EthStatus {
    /// Builds the genesis-only fork ID used by chains with no later scheduled forks.
    pub fn for_local_genesis(network_id: u64, genesis_hash: [u8; 32]) -> Self {
        Self {
            protocol_version: ETH_PROTOCOL_VERSION,
            network_id,
            genesis_hash,
            fork_id: ForkId {
                hash: crc32fast::hash(&genesis_hash).to_be_bytes(),
                next: 0,
            },
            earliest_block: 0,
            latest_block: 0,
            latest_block_hash: genesis_hash,
        }
    }

    pub fn encode_rlp(&self) -> Vec<u8> {
        let mut stream = rlp::RlpStream::new_list(7);
        stream.append(&self.protocol_version);
        stream.append(&self.network_id);
        stream.append(&self.genesis_hash.as_slice());
        stream.begin_list(2);
        stream.append(&self.fork_id.hash.as_slice());
        stream.append(&self.fork_id.next);
        stream.append(&self.earliest_block);
        stream.append(&self.latest_block);
        stream.append(&self.latest_block_hash.as_slice());
        stream.out().to_vec()
    }

    pub fn decode_rlp(encoded: &[u8]) -> Result<Self> {
        let status = rlp::Rlp::new(encoded);
        anyhow::ensure!(status.is_list(), "eth/69 Status is not an RLP list");
        anyhow::ensure!(
            status.item_count()? == 7,
            "eth/69 Status must contain exactly 7 fields"
        );
        anyhow::ensure!(
            status.payload_info()?.total() == encoded.len(),
            "trailing bytes after eth/69 Status RLP"
        );

        let genesis_hash = decode_fixed::<32>(&status, 2, "genesis hash")?;
        let fork = status.at(3)?;
        anyhow::ensure!(
            fork.is_list() && fork.item_count()? == 2,
            "eth/69 fork ID must contain exactly 2 fields"
        );
        let fork_id = ForkId {
            hash: decode_fixed::<4>(&fork, 0, "fork hash")?,
            next: fork.val_at(1)?,
        };

        Ok(Self {
            protocol_version: status.val_at(0)?,
            network_id: status.val_at(1)?,
            genesis_hash,
            fork_id,
            earliest_block: status.val_at(4)?,
            latest_block: status.val_at(5)?,
            latest_block_hash: decode_fixed::<32>(&status, 6, "latest block hash")?,
        })
    }

    pub fn validate_against(&self, expected: &Self, local_head: u64) -> Result<()> {
        anyhow::ensure!(
            self.protocol_version == expected.protocol_version,
            "eth protocol version mismatch: remote {}, expected {}",
            self.protocol_version,
            expected.protocol_version
        );
        anyhow::ensure!(
            self.network_id == expected.network_id,
            "network ID mismatch: remote {}, expected {}",
            self.network_id,
            expected.network_id
        );
        anyhow::ensure!(
            self.genesis_hash == expected.genesis_hash,
            "genesis hash mismatch: remote {}, expected {}",
            hex::encode(self.genesis_hash),
            hex::encode(expected.genesis_hash)
        );
        anyhow::ensure!(
            self.fork_id.hash == expected.fork_id.hash,
            "fork ID checksum mismatch: remote {}, expected {}",
            hex::encode(self.fork_id.hash),
            hex::encode(expected.fork_id.hash)
        );
        anyhow::ensure!(
            self.fork_id.next == 0 || self.fork_id.next > local_head,
            "remote fork is already passed locally: next={}, local head={local_head}",
            self.fork_id.next
        );
        anyhow::ensure!(
            self.earliest_block <= self.latest_block,
            "invalid remote block range: earliest {} exceeds latest {}",
            self.earliest_block,
            self.latest_block
        );
        anyhow::ensure!(
            self.latest_block_hash != [0; 32],
            "remote latest block hash is zero"
        );
        Ok(())
    }
}

pub fn encode_status_message(status: &EthStatus) -> Result<Vec<u8>> {
    let compressed = snappy::compress(&status.encode_rlp(), MAX_STATUS_MESSAGE_SIZE)
        .context("Snappy-compressing eth/69 Status")?;
    let mut message = Vec::with_capacity(1 + compressed.len());
    message.push(ETH_STATUS_MESSAGE_CODE);
    message.extend_from_slice(&compressed);
    Ok(message)
}

pub fn decode_status_message(message: &[u8]) -> Result<EthStatus> {
    anyhow::ensure!(
        message.first() == Some(&ETH_STATUS_MESSAGE_CODE),
        "expected eth/69 Status message code 0x10"
    );
    anyhow::ensure!(
        message.len() <= MAX_STATUS_MESSAGE_SIZE,
        "compressed eth/69 Status exceeds {MAX_STATUS_MESSAGE_SIZE} bytes"
    );
    let compressed_status = &message[1..];
    let decoded = snappy::decompress(compressed_status, MAX_STATUS_MESSAGE_SIZE)
        .context("Snappy-decompressing eth/69 Status")?;
    EthStatus::decode_rlp(&decoded)
}

fn decode_fixed<const N: usize>(list: &rlp::Rlp<'_>, index: usize, field: &str) -> Result<[u8; N]> {
    let bytes: Vec<u8> = list
        .val_at(index)
        .with_context(|| format!("decoding eth/69 {field}"))?;
    bytes
        .try_into()
        .map_err(|bytes: Vec<u8>| anyhow::anyhow!("invalid eth/69 {field} length: {}", bytes.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use snap::raw::Encoder;

    const LOCAL_GENESIS: [u8; 32] = [
        0x1a, 0x33, 0x39, 0x2c, 0x3b, 0x77, 0xb0, 0x1d, 0x60, 0x46, 0xd9, 0xbc, 0xb4, 0x26, 0x38,
        0xcf, 0x69, 0xcc, 0xed, 0x47, 0x82, 0x54, 0xe6, 0xb8, 0x01, 0x07, 0x86, 0x0b, 0x6f, 0x8f,
        0xe1, 0xd9,
    ];

    fn example_status() -> EthStatus {
        EthStatus::for_local_genesis(1337, LOCAL_GENESIS)
    }

    #[test]
    fn status_rlp_has_eth69_field_order_and_round_trips() {
        let status = example_status();
        let encoded = status.encode_rlp();
        let rlp = rlp::Rlp::new(&encoded);

        assert!(rlp.is_list());
        assert_eq!(rlp.item_count().unwrap(), 7);
        assert_eq!(rlp.val_at::<u32>(0).unwrap(), 69);
        assert_eq!(rlp.val_at::<u64>(1).unwrap(), 1337);
        assert_eq!(rlp.val_at::<Vec<u8>>(2).unwrap(), LOCAL_GENESIS);
        assert_eq!(
            rlp.at(3).unwrap().val_at::<Vec<u8>>(0).unwrap(),
            [0x6f, 0xa9, 0xbd, 0x65]
        );
        assert_eq!(rlp.val_at::<u64>(4).unwrap(), 0);
        assert_eq!(rlp.val_at::<u64>(5).unwrap(), 0);
        assert_eq!(rlp.val_at::<Vec<u8>>(6).unwrap(), LOCAL_GENESIS);
        assert_eq!(EthStatus::decode_rlp(&encoded).unwrap(), status);
    }

    #[test]
    fn compressed_status_message_round_trips_and_checks_code() {
        let status = example_status();
        let message = encode_status_message(&status).unwrap();
        assert_eq!(message[0], ETH_STATUS_MESSAGE_CODE);
        assert_eq!(decode_status_message(&message).unwrap(), status);

        let mut wrong_code = message;
        wrong_code[0] = 0x11;
        assert!(decode_status_message(&wrong_code).is_err());
    }

    #[test]
    fn rejects_oversized_decompressed_status() {
        let oversized = Encoder::new()
            .compress_vec(&vec![0u8; MAX_STATUS_MESSAGE_SIZE + 1])
            .unwrap();
        let mut message = vec![ETH_STATUS_MESSAGE_CODE];
        message.extend_from_slice(&oversized);
        assert!(decode_status_message(&message).is_err());
    }

    #[test]
    fn rejects_trailing_rlp_data() {
        let status = example_status();
        let mut encoded = status.encode_rlp();
        encoded.push(0x80);
        assert!(EthStatus::decode_rlp(&encoded).is_err());
    }

    #[test]
    fn rejects_non_eth69_status_shapes() {
        let status = example_status();
        let mut stream = rlp::RlpStream::new_list(6);
        stream.append(&status.protocol_version);
        stream.append(&status.network_id);
        stream.append(&status.genesis_hash.as_slice());
        stream.begin_list(2);
        stream.append(&status.fork_id.hash.as_slice());
        stream.append(&status.fork_id.next);
        stream.append(&status.earliest_block);
        stream.append(&status.latest_block);
        assert!(EthStatus::decode_rlp(&stream.out()).is_err());
    }

    #[test]
    fn validates_network_genesis_fork_and_block_range() {
        let expected = example_status();
        let mut remote = expected.clone();
        remote.validate_against(&expected, 0).unwrap();

        remote.protocol_version += 1;
        assert!(remote.validate_against(&expected, 0).is_err());
        remote.protocol_version = expected.protocol_version;

        remote.network_id += 1;
        assert!(remote.validate_against(&expected, 0).is_err());
        remote.network_id = expected.network_id;

        remote.genesis_hash[0] ^= 1;
        assert!(remote.validate_against(&expected, 0).is_err());
        remote.genesis_hash = expected.genesis_hash;

        remote.fork_id.hash[0] ^= 1;
        assert!(remote.validate_against(&expected, 0).is_err());
        remote.fork_id = expected.fork_id.clone();

        remote.fork_id.next = 1;
        remote.validate_against(&expected, 0).unwrap();
        assert!(remote.validate_against(&expected, 1).is_err());
        remote.fork_id.next = 0;

        remote.earliest_block = 1;
        remote.latest_block = 0;
        assert!(remote.validate_against(&expected, 0).is_err());
        remote.earliest_block = 0;
        remote.latest_block = 0;

        remote.latest_block_hash = [0; 32];
        assert!(remote.validate_against(&expected, 0).is_err());
    }

    #[test]
    fn local_genesis_fork_id_matches_ieee_crc32_reference() {
        let status = example_status();
        assert_eq!(status.fork_id.hash, [0x6f, 0xa9, 0xbd, 0x65]);
        assert_eq!(status.fork_id.next, 0);
    }
}
