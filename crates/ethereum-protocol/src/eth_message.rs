use crate::devp2p::{ETH_MESSAGE_OFFSET, parse_message};
use crate::snappy;
use anyhow::{Context, Result};

pub const ETH69_MAX_MESSAGE_SIZE: usize = 10 * 1024 * 1024;
pub const ETH69_MAX_TRANSACTIONS: usize = 5000;
pub const ETH69_MAX_TRANSACTION_HASHES: usize = 4096;
const ETH69_MESSAGE_COUNT: u8 = 18;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Transaction {
    /// Canonical transaction envelope bytes: legacy RLP or EIP-2718 type-prefixed bytes.
    pub encoded: Vec<u8>,
}

/// EIP-4844 blob sidecar that accompanies a blob transaction in `PooledTransactions`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlobSidecar {
    pub blobs: Vec<Vec<u8>>,
    pub commitments: Vec<[u8; 48]>,
    pub proofs: Vec<[u8; 48]>,
}

impl Transaction {
    /// Returns the blob sidecar if this is a network-wrapped blob transaction.
    ///
    /// KZG proof verification is not performed here; only structure, sizes and
    /// commitment-to-versioned-hash consistency are checked.
    pub fn blob_sidecar(&self) -> Result<Option<BlobSidecar>> {
        if !is_wrapped_blob_transaction(&self.encoded) {
            return Ok(None);
        }
        parse_wrapped_blob_transaction(&self.encoded).map(Some)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EthMessage {
    NewPooledTransactionHashes {
        types: Vec<u8>,
        sizes: Vec<u32>,
        hashes: Vec<[u8; 32]>,
    },
    Transactions(Vec<Transaction>),
    GetPooledTransactions {
        request_id: u64,
        hashes: Vec<[u8; 32]>,
    },
    PooledTransactions {
        request_id: u64,
        transactions: Vec<Transaction>,
    },
    /// An eth/69 message not decoded by this library, preserving its uncompressed RLP payload.
    Other {
        code: u8,
        payload: Vec<u8>,
    },
}

pub(crate) fn encode_message(message: &EthMessage) -> Result<Vec<u8>> {
    let (code, payload) = match message {
        EthMessage::NewPooledTransactionHashes {
            types,
            sizes,
            hashes,
        } => {
            validate_announcement(types, sizes, hashes)?;
            let mut stream = rlp::RlpStream::new_list(3);
            stream.append(&types.as_slice());
            append_list(&mut stream, sizes);
            append_hashes(&mut stream, hashes);
            (8, stream.out().to_vec())
        }
        EthMessage::Transactions(transactions) => {
            let payload = encode_transactions(transactions, validate_transaction)?;
            (2, payload)
        }
        EthMessage::GetPooledTransactions { request_id, hashes } => {
            validate_hashes(hashes)?;
            let mut stream = rlp::RlpStream::new_list(2);
            stream.append(request_id);
            append_hashes(&mut stream, hashes);
            (9, stream.out().to_vec())
        }
        EthMessage::PooledTransactions {
            request_id,
            transactions,
        } => {
            let encoded = encode_transactions(transactions, validate_pooled_transaction)?;
            let mut stream = rlp::RlpStream::new_list(2);
            stream.append(request_id);
            stream.append_raw(&encoded, 1);
            (10, stream.out().to_vec())
        }
        EthMessage::Other { code, payload } => {
            anyhow::ensure!(
                *code < ETH69_MESSAGE_COUNT,
                "eth/69 message code {code} is out of range"
            );
            anyhow::ensure!(
                *code != 0,
                "eth/69 Status may only be sent during handshake"
            );
            anyhow::ensure!(
                !matches!(*code, 2 | 8 | 9 | 10),
                "transaction message code {code} requires its typed EthMessage variant"
            );
            validate_single_rlp_value(payload)?;
            (*code, payload.clone())
        }
    };

    anyhow::ensure!(
        payload.len() <= ETH69_MAX_MESSAGE_SIZE,
        "eth/69 payload exceeds {} bytes",
        ETH69_MAX_MESSAGE_SIZE
    );
    let compressed = snappy::compress(&payload, ETH69_MAX_MESSAGE_SIZE)?;
    let global_code = ETH_MESSAGE_OFFSET + code;
    let mut frame = rlp::encode(&global_code).to_vec();
    frame.extend_from_slice(&compressed);
    Ok(frame)
}

pub(crate) fn decode_message(frame: &[u8]) -> Result<EthMessage> {
    let (global_code, compressed) = parse_message(frame)?;
    anyhow::ensure!(
        global_code >= ETH_MESSAGE_OFFSET,
        "message code {global_code} is not in the eth protocol range"
    );
    let code = global_code - ETH_MESSAGE_OFFSET;
    anyhow::ensure!(
        code < ETH69_MESSAGE_COUNT,
        "message code {code} is unsupported by eth/69"
    );
    anyhow::ensure!(code != 0, "unexpected eth/69 Status after handshake");
    let payload = snappy::decompress(compressed, ETH69_MAX_MESSAGE_SIZE)
        .context("decompressing eth/69 message")?;
    let root = rlp::Rlp::new(&payload);
    anyhow::ensure!(
        root.payload_info()?.total() == payload.len(),
        "trailing bytes in eth/69 RLP payload"
    );

    match code {
        2 => Ok(EthMessage::Transactions(decode_transactions(
            &root,
            validate_transaction,
        )?)),
        8 => decode_announcement(&root),
        9 => decode_get_pooled_transactions(&root),
        10 => decode_pooled_transactions(&root),
        _ => Ok(EthMessage::Other { code, payload }),
    }
}

fn decode_announcement(root: &rlp::Rlp<'_>) -> Result<EthMessage> {
    ensure_list_len(root, 3, "NewPooledTransactionHashes")?;
    let types: Vec<u8> = root.val_at(0)?;
    let encoded_sizes = root.at(1)?;
    anyhow::ensure!(
        encoded_sizes.is_list(),
        "transaction sizes are not an RLP list"
    );
    let size_count = encoded_sizes.item_count()?;
    anyhow::ensure!(
        size_count <= ETH69_MAX_TRANSACTION_HASHES,
        "transaction size list exceeds {ETH69_MAX_TRANSACTION_HASHES} entries"
    );
    let mut sizes = Vec::with_capacity(size_count);
    for index in 0..size_count {
        sizes.push(encoded_sizes.val_at(index)?);
    }
    let hashes = decode_hashes(&root.at(2)?)?;
    validate_announcement(&types, &sizes, &hashes)?;
    Ok(EthMessage::NewPooledTransactionHashes {
        types,
        sizes,
        hashes,
    })
}

fn decode_get_pooled_transactions(root: &rlp::Rlp<'_>) -> Result<EthMessage> {
    ensure_list_len(root, 2, "GetPooledTransactions")?;
    let request_id: u64 = root.val_at(0)?;
    let hashes = decode_hashes(&root.at(1)?)?;
    validate_hashes(&hashes)?;
    Ok(EthMessage::GetPooledTransactions { request_id, hashes })
}

fn decode_pooled_transactions(root: &rlp::Rlp<'_>) -> Result<EthMessage> {
    ensure_list_len(root, 2, "PooledTransactions")?;
    let request_id: u64 = root.val_at(0)?;
    let transactions = decode_transactions(&root.at(1)?, validate_pooled_transaction)?;
    Ok(EthMessage::PooledTransactions {
        request_id,
        transactions,
    })
}

fn encode_transactions(
    transactions: &[Transaction],
    validate: fn(&[u8]) -> Result<()>,
) -> Result<Vec<u8>> {
    anyhow::ensure!(
        transactions.len() <= ETH69_MAX_TRANSACTIONS,
        "transaction count exceeds {ETH69_MAX_TRANSACTIONS}"
    );
    let mut stream = rlp::RlpStream::new_list(transactions.len());
    for transaction in transactions {
        validate(&transaction.encoded)?;
        if transaction.encoded[0] >= 0xc0 {
            stream.append_raw(&transaction.encoded, 1);
        } else {
            stream.append(&transaction.encoded.as_slice());
        }
    }
    let encoded = stream.out().to_vec();
    anyhow::ensure!(
        encoded.len() <= ETH69_MAX_MESSAGE_SIZE,
        "encoded transactions exceed {} bytes",
        ETH69_MAX_MESSAGE_SIZE
    );
    Ok(encoded)
}

fn decode_transactions(
    root: &rlp::Rlp<'_>,
    validate: fn(&[u8]) -> Result<()>,
) -> Result<Vec<Transaction>> {
    anyhow::ensure!(root.is_list(), "transaction payload is not an RLP list");
    let count = root.item_count()?;
    anyhow::ensure!(
        count <= ETH69_MAX_TRANSACTIONS,
        "transaction count exceeds {ETH69_MAX_TRANSACTIONS}"
    );
    let mut transactions = Vec::with_capacity(count);
    let mut total_size = 0usize;
    for index in 0..count {
        let item = root.at(index)?;
        let encoded = if item.is_list() {
            item.as_raw().to_vec()
        } else {
            item.as_val::<Vec<u8>>()
                .with_context(|| format!("decoding typed transaction at index {index}"))?
        };
        validate(&encoded).with_context(|| format!("validating transaction at index {index}"))?;
        total_size = total_size.saturating_add(encoded.len());
        anyhow::ensure!(
            total_size <= ETH69_MAX_MESSAGE_SIZE,
            "transaction payload exceeds {} bytes",
            ETH69_MAX_MESSAGE_SIZE
        );
        transactions.push(Transaction { encoded });
    }
    Ok(transactions)
}

const BLOB_TX_TYPE: u8 = 3;
/// 4096 field elements of 32 bytes each (EIP-4844).
const BLOB_BYTES: usize = 131_072;
const KZG_BYTES: usize = 48;

/// Inside `PooledTransactions`, blob transactions are sent as
/// `0x03 || rlp([tx_payload_body, blobs, commitments, proofs])` (EIP-4844 networking).
/// The canonical 14-field form is only valid in `Transactions` announcements.
fn validate_pooled_transaction(encoded: &[u8]) -> Result<()> {
    if encoded.first() == Some(&BLOB_TX_TYPE) {
        return parse_wrapped_blob_transaction(encoded).map(|_| ());
    }
    validate_transaction(encoded)
}

fn is_wrapped_blob_transaction(encoded: &[u8]) -> bool {
    encoded.first() == Some(&BLOB_TX_TYPE)
        && rlp::Rlp::new(&encoded[1..])
            .item_count()
            .is_ok_and(|count| count == 4)
}

fn parse_wrapped_blob_transaction(encoded: &[u8]) -> Result<BlobSidecar> {
    let wrapper = rlp::Rlp::new(&encoded[1..]);
    anyhow::ensure!(
        wrapper.is_list() && wrapper.item_count()? == 4,
        "pooled blob transaction must be [body, blobs, commitments, proofs]"
    );
    anyhow::ensure!(
        wrapper.payload_info()?.total() == encoded.len() - 1,
        "trailing bytes after pooled blob transaction"
    );
    let body = wrapper.at(0)?;
    anyhow::ensure!(body.is_list(), "blob transaction body is not an RLP list");
    validate_typed_fields(BLOB_TX_TYPE, &body)?;

    let versioned_hashes = body.at(10)?;
    let count = versioned_hashes.item_count()?;
    let blobs = wrapper.at(1)?;
    let commitments = wrapper.at(2)?;
    let proofs = wrapper.at(3)?;
    for (name, list) in [
        ("blobs", &blobs),
        ("commitments", &commitments),
        ("proofs", &proofs),
    ] {
        anyhow::ensure!(list.is_list(), "pooled blob {name} is not an RLP list");
        anyhow::ensure!(
            list.item_count()? == count,
            "pooled blob {name} count must match the versioned hashes"
        );
    }

    let mut sidecar = BlobSidecar {
        blobs: Vec::with_capacity(count),
        commitments: Vec::with_capacity(count),
        proofs: Vec::with_capacity(count),
    };
    for index in 0..count {
        let blob = blobs.at(index)?.data()?;
        anyhow::ensure!(
            blob.len() == BLOB_BYTES,
            "blob {index} must be {BLOB_BYTES} bytes"
        );
        let commitment = <[u8; KZG_BYTES]>::try_from(commitments.at(index)?.data()?)
            .map_err(|_| anyhow::anyhow!("commitment {index} must be {KZG_BYTES} bytes"))?;
        let proof = <[u8; KZG_BYTES]>::try_from(proofs.at(index)?.data()?)
            .map_err(|_| anyhow::anyhow!("proof {index} must be {KZG_BYTES} bytes"))?;
        let expected_hash = kzg_versioned_hash(&commitment);
        anyhow::ensure!(
            versioned_hashes.at(index)?.data()? == expected_hash.as_slice(),
            "commitment {index} does not match its versioned hash"
        );
        sidecar.blobs.push(blob.to_vec());
        sidecar.commitments.push(commitment);
        sidecar.proofs.push(proof);
    }
    Ok(sidecar)
}

fn kzg_versioned_hash(commitment: &[u8; KZG_BYTES]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash: [u8; 32] = Sha256::digest(commitment).into();
    hash[0] = 0x01;
    hash
}

fn validate_transaction(encoded: &[u8]) -> Result<()> {
    anyhow::ensure!(
        !encoded.is_empty(),
        "transaction envelope must not be empty"
    );
    match encoded[0] {
        0xc0..=0xff => {
            let transaction = rlp::Rlp::new(encoded);
            anyhow::ensure!(
                transaction.is_list(),
                "legacy transaction is not an RLP list"
            );
            anyhow::ensure!(
                transaction.item_count()? == 9,
                "legacy transaction must contain exactly 9 fields"
            );
            anyhow::ensure!(
                transaction.payload_info()?.total() == encoded.len(),
                "trailing bytes after legacy transaction"
            );
            for (index, max_bytes) in [(0, 8), (1, 32), (2, 8), (4, 32), (6, 32), (7, 32), (8, 32)]
            {
                validate_integer_field(&transaction, index, max_bytes)?;
            }
            validate_recipient(&transaction, 3, false)?;
            validate_data_field(&transaction, 5)?;
        }
        1..=4 => {
            anyhow::ensure!(encoded.len() > 1, "typed transaction envelope is truncated");
            let payload = &encoded[1..];
            let transaction = rlp::Rlp::new(payload);
            anyhow::ensure!(
                transaction.is_list(),
                "typed transaction payload is not an RLP list"
            );
            validate_typed_fields(encoded[0], &transaction)?;
            anyhow::ensure!(
                transaction.payload_info()?.total() == payload.len(),
                "trailing bytes after typed transaction"
            );
        }
        other => anyhow::bail!("unsupported transaction envelope type byte 0x{other:02x}"),
    }
    Ok(())
}

fn validate_typed_fields(kind: u8, transaction: &rlp::Rlp<'_>) -> Result<()> {
    let expected_fields = match kind {
        1 => 11,
        2 => 12,
        3 => 14,
        4 => 13,
        _ => anyhow::bail!("unsupported typed transaction type {kind}"),
    };
    anyhow::ensure!(
        transaction.item_count()? == expected_fields,
        "typed transaction type {kind} must contain exactly {expected_fields} fields"
    );

    match kind {
        1 => {
            validate_integer_field(transaction, 0, 32)?;
            validate_integer_field(transaction, 1, 8)?;
            validate_integer_field(transaction, 2, 32)?;
            validate_integer_field(transaction, 3, 8)?;
            validate_recipient(transaction, 4, false)?;
            validate_integer_field(transaction, 5, 32)?;
            validate_data_field(transaction, 6)?;
            validate_access_list(&transaction.at(7)?)?;
            validate_parity(transaction, 8)?;
            validate_integer_field(transaction, 9, 32)?;
            validate_integer_field(transaction, 10, 32)?;
        }
        2 => {
            validate_integer_field(transaction, 0, 32)?;
            validate_integer_field(transaction, 1, 8)?;
            validate_integer_field(transaction, 2, 32)?;
            validate_integer_field(transaction, 3, 32)?;
            validate_integer_field(transaction, 4, 8)?;
            validate_recipient(transaction, 5, false)?;
            validate_integer_field(transaction, 6, 32)?;
            validate_data_field(transaction, 7)?;
            validate_access_list(&transaction.at(8)?)?;
            validate_parity(transaction, 9)?;
            validate_integer_field(transaction, 10, 32)?;
            validate_integer_field(transaction, 11, 32)?;
        }
        3 => {
            validate_integer_field(transaction, 0, 32)?;
            validate_integer_field(transaction, 1, 8)?;
            validate_integer_field(transaction, 2, 32)?;
            validate_integer_field(transaction, 3, 32)?;
            validate_integer_field(transaction, 4, 8)?;
            validate_recipient(transaction, 5, true)?;
            validate_integer_field(transaction, 6, 32)?;
            validate_data_field(transaction, 7)?;
            validate_access_list(&transaction.at(8)?)?;
            validate_integer_field(transaction, 9, 32)?;
            validate_blob_hashes(&transaction.at(10)?)?;
            validate_parity(transaction, 11)?;
            validate_integer_field(transaction, 12, 32)?;
            validate_integer_field(transaction, 13, 32)?;
        }
        4 => {
            validate_integer_field(transaction, 0, 32)?;
            validate_integer_field(transaction, 1, 8)?;
            validate_integer_field(transaction, 2, 32)?;
            validate_integer_field(transaction, 3, 32)?;
            validate_integer_field(transaction, 4, 8)?;
            validate_recipient(transaction, 5, true)?;
            validate_integer_field(transaction, 6, 32)?;
            validate_data_field(transaction, 7)?;
            validate_access_list(&transaction.at(8)?)?;
            validate_authorization_list(&transaction.at(9)?)?;
            validate_parity(transaction, 10)?;
            validate_integer_field(transaction, 11, 32)?;
            validate_integer_field(transaction, 12, 32)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn validate_integer_field(list: &rlp::Rlp<'_>, index: usize, max_bytes: usize) -> Result<()> {
    let field = list.at(index)?;
    anyhow::ensure!(
        field.is_data(),
        "transaction integer field {index} is not bytes"
    );
    let bytes = field.data()?;
    anyhow::ensure!(
        bytes.len() <= max_bytes,
        "transaction integer field {index} exceeds {max_bytes} bytes"
    );
    anyhow::ensure!(
        bytes.is_empty() || bytes[0] != 0,
        "transaction integer field {index} has a leading zero"
    );
    Ok(())
}

fn validate_parity(list: &rlp::Rlp<'_>, index: usize) -> Result<()> {
    validate_integer_field(list, index, 1)?;
    let parity: u8 = list.val_at(index)?;
    anyhow::ensure!(parity <= 1, "transaction y-parity must be 0 or 1");
    Ok(())
}

fn validate_data_field(list: &rlp::Rlp<'_>, index: usize) -> Result<()> {
    anyhow::ensure!(
        list.at(index)?.is_data(),
        "transaction data field {index} is not bytes"
    );
    Ok(())
}

fn validate_recipient(list: &rlp::Rlp<'_>, index: usize, required: bool) -> Result<()> {
    let recipient = list.at(index)?;
    anyhow::ensure!(
        recipient.is_data(),
        "transaction recipient field {index} is not bytes"
    );
    let size = recipient.data()?.len();
    anyhow::ensure!(
        (required && size == 20) || (!required && matches!(size, 0 | 20)),
        "transaction recipient field {index} has invalid length {size}"
    );
    Ok(())
}

fn validate_access_list(access_list: &rlp::Rlp<'_>) -> Result<()> {
    anyhow::ensure!(
        access_list.is_list(),
        "transaction access list is not an RLP list"
    );
    for index in 0..access_list.item_count()? {
        let entry = access_list.at(index)?;
        anyhow::ensure!(
            entry.is_list() && entry.item_count()? == 2,
            "access-list entry {index} must contain an address and storage-key list"
        );
        anyhow::ensure!(
            entry.at(0)?.data()?.len() == 20,
            "access-list address {index} must be 20 bytes"
        );
        let storage_keys = entry.at(1)?;
        anyhow::ensure!(
            storage_keys.is_list(),
            "access-list storage keys {index} are not an RLP list"
        );
        for key_index in 0..storage_keys.item_count()? {
            anyhow::ensure!(
                storage_keys.at(key_index)?.data()?.len() == 32,
                "access-list storage key {index}:{key_index} must be 32 bytes"
            );
        }
    }
    Ok(())
}

fn validate_blob_hashes(hashes: &rlp::Rlp<'_>) -> Result<()> {
    anyhow::ensure!(
        hashes.is_list(),
        "blob transaction hashes are not an RLP list"
    );
    anyhow::ensure!(
        hashes.item_count()? > 0,
        "blob transaction has no versioned hashes"
    );
    for index in 0..hashes.item_count()? {
        anyhow::ensure!(
            hashes.at(index)?.data()?.len() == 32,
            "blob transaction versioned hash {index} must be 32 bytes"
        );
    }
    Ok(())
}

fn validate_authorization_list(authorizations: &rlp::Rlp<'_>) -> Result<()> {
    anyhow::ensure!(
        authorizations.is_list(),
        "set-code authorization list is not an RLP list"
    );
    anyhow::ensure!(
        authorizations.item_count()? > 0,
        "set-code transaction has no authorizations"
    );
    for index in 0..authorizations.item_count()? {
        let authorization = authorizations.at(index)?;
        anyhow::ensure!(
            authorization.is_list() && authorization.item_count()? == 6,
            "authorization {index} must contain exactly 6 fields"
        );
        validate_integer_field(&authorization, 0, 32)?;
        anyhow::ensure!(
            authorization.at(1)?.data()?.len() == 20,
            "authorization {index} address must be 20 bytes"
        );
        validate_integer_field(&authorization, 2, 8)?;
        validate_parity(&authorization, 3)?;
        validate_integer_field(&authorization, 4, 32)?;
        validate_integer_field(&authorization, 5, 32)?;
    }
    Ok(())
}

fn validate_announcement(types: &[u8], sizes: &[u32], hashes: &[[u8; 32]]) -> Result<()> {
    anyhow::ensure!(
        !hashes.is_empty(),
        "NewPooledTransactionHashes must contain at least one hash"
    );
    anyhow::ensure!(
        hashes.len() <= ETH69_MAX_TRANSACTION_HASHES,
        "transaction announcement exceeds {ETH69_MAX_TRANSACTION_HASHES} hashes"
    );
    anyhow::ensure!(
        types.len() == hashes.len() && sizes.len() == hashes.len(),
        "transaction announcement types, sizes, and hashes must have equal lengths"
    );
    anyhow::ensure!(
        sizes
            .iter()
            .all(|size| *size > 0 && *size as usize <= ETH69_MAX_MESSAGE_SIZE),
        "transaction announcement contains an invalid transaction size"
    );
    Ok(())
}

fn validate_hashes(hashes: &[[u8; 32]]) -> Result<()> {
    anyhow::ensure!(
        !hashes.is_empty(),
        "GetPooledTransactions must contain at least one hash"
    );
    anyhow::ensure!(
        hashes.len() <= ETH69_MAX_TRANSACTION_HASHES,
        "transaction request exceeds {ETH69_MAX_TRANSACTION_HASHES} hashes"
    );
    Ok(())
}

fn decode_hashes(list: &rlp::Rlp<'_>) -> Result<Vec<[u8; 32]>> {
    anyhow::ensure!(list.is_list(), "transaction hashes are not an RLP list");
    let count = list.item_count()?;
    anyhow::ensure!(
        count <= ETH69_MAX_TRANSACTION_HASHES,
        "transaction hash list exceeds {ETH69_MAX_TRANSACTION_HASHES} entries"
    );
    let mut hashes = Vec::with_capacity(count);
    for index in 0..count {
        let bytes: Vec<u8> = list.val_at(index)?;
        let hash = bytes.try_into().map_err(|bytes: Vec<u8>| {
            anyhow::anyhow!(
                "transaction hash at index {index} must be 32 bytes, got {}",
                bytes.len()
            )
        })?;
        hashes.push(hash);
    }
    Ok(hashes)
}

fn append_hashes(stream: &mut rlp::RlpStream, hashes: &[[u8; 32]]) {
    stream.begin_list(hashes.len());
    for hash in hashes {
        stream.append(&hash.as_slice());
    }
}

fn append_list<T: rlp::Encodable>(stream: &mut rlp::RlpStream, values: &[T]) {
    stream.begin_list(values.len());
    for value in values {
        stream.append(value);
    }
}

fn ensure_list_len(root: &rlp::Rlp<'_>, expected: usize, name: &str) -> Result<()> {
    anyhow::ensure!(root.is_list(), "{name} payload is not an RLP list");
    anyhow::ensure!(
        root.item_count()? == expected,
        "{name} must contain exactly {expected} fields"
    );
    Ok(())
}

fn validate_single_rlp_value(payload: &[u8]) -> Result<()> {
    anyhow::ensure!(!payload.is_empty(), "eth payload must not be empty");
    anyhow::ensure!(
        rlp::Rlp::new(payload).payload_info()?.total() == payload.len(),
        "eth payload must contain exactly one RLP value"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn legacy_transaction() -> Transaction {
        let mut stream = rlp::RlpStream::new_list(9);
        stream.append(&1u64);
        stream.append(&2u64);
        stream.append(&21_000u64);
        stream.append(&[0x11u8; 20].as_slice());
        stream.append(&3u64);
        stream.append(&[0x12u8; 2].as_slice());
        stream.append(&37u64);
        stream.append(&4u64);
        stream.append(&5u64);
        Transaction {
            encoded: stream.out().to_vec(),
        }
    }

    fn typed_transaction(kind: u8, fields: usize) -> Transaction {
        let mut payload = rlp::RlpStream::new_list(fields);
        let (to_index, data_index, access_list_index) = match kind {
            1 => (4, 6, 7),
            2..=4 => (5, 7, 8),
            _ => unreachable!(),
        };
        for index in 0..fields {
            if index == to_index && kind >= 3 {
                payload.append(&[0x11u8; 20].as_slice());
            } else if index == to_index {
                payload.append(&Vec::<u8>::new());
            } else if index == data_index {
                payload.append(&[0x12u8; 2].as_slice());
            } else if index == access_list_index {
                payload.begin_list(0);
            } else if kind == 3 && index == 10 {
                payload.begin_list(1);
                payload.append(&[0x22u8; 32].as_slice());
            } else if kind == 4 && index == 9 {
                payload.begin_list(1);
                payload.begin_list(6);
                payload.append(&0u8);
                payload.append(&[0x33u8; 20].as_slice());
                payload.append(&0u8);
                payload.append(&0u8);
                payload.append(&0u8);
                payload.append(&0u8);
            } else {
                payload.append(&0u8);
            }
        }
        let mut encoded = vec![kind];
        encoded.extend_from_slice(&payload.out());
        Transaction { encoded }
    }

    #[test]
    fn transaction_message_round_trips_legacy_and_typed_envelopes() {
        let message = EthMessage::Transactions(vec![
            legacy_transaction(),
            typed_transaction(1, 11),
            typed_transaction(2, 12),
            typed_transaction(3, 14),
            typed_transaction(4, 13),
        ]);
        let frame = encode_message(&message).unwrap();
        assert_eq!(decode_message(&frame).unwrap(), message);
    }

    fn blob_body(versioned_hash: [u8; 32]) -> Vec<u8> {
        let mut payload = rlp::RlpStream::new_list(14);
        for index in 0..14 {
            match index {
                5 => {
                    payload.append(&[0x11u8; 20].as_slice());
                }
                7 => {
                    payload.append(&[0x12u8; 2].as_slice());
                }
                8 => {
                    payload.begin_list(0);
                }
                10 => {
                    payload.begin_list(1);
                    payload.append(&versioned_hash.as_slice());
                }
                _ => {
                    payload.append(&0u8);
                }
            }
        }
        payload.out().to_vec()
    }

    fn wrapped_blob_transaction(
        versioned_hash: [u8; 32],
        blob: Vec<u8>,
        commitment: [u8; 48],
    ) -> Transaction {
        let mut wrapper = rlp::RlpStream::new_list(4);
        wrapper.append_raw(&blob_body(versioned_hash), 1);
        wrapper.begin_list(1).append(&blob.as_slice());
        wrapper.begin_list(1).append(&commitment.as_slice());
        wrapper.begin_list(1).append(&[0x55u8; 48].as_slice());
        let mut encoded = vec![3];
        encoded.extend_from_slice(&wrapper.out());
        Transaction { encoded }
    }

    fn valid_blob_transaction() -> (Transaction, BlobSidecar) {
        let commitment = [0x33u8; 48];
        let blob = vec![0x44u8; BLOB_BYTES];
        let transaction =
            wrapped_blob_transaction(kzg_versioned_hash(&commitment), blob.clone(), commitment);
        let sidecar = BlobSidecar {
            blobs: vec![blob],
            commitments: vec![commitment],
            proofs: vec![[0x55u8; 48]],
        };
        (transaction, sidecar)
    }

    #[test]
    fn pooled_blob_transaction_round_trips_with_its_sidecar() {
        let (transaction, sidecar) = valid_blob_transaction();
        let message = EthMessage::PooledTransactions {
            request_id: 7,
            transactions: vec![transaction.clone()],
        };
        let frame = encode_message(&message).unwrap();
        assert_eq!(decode_message(&frame).unwrap(), message);
        assert_eq!(transaction.blob_sidecar().unwrap(), Some(sidecar));
    }

    #[test]
    fn wrapped_blob_transaction_is_rejected_in_transaction_broadcast() {
        let (transaction, _) = valid_blob_transaction();
        assert!(encode_message(&EthMessage::Transactions(vec![transaction])).is_err());
    }

    #[test]
    fn canonical_blob_transaction_without_sidecar_is_rejected_in_pooled_response() {
        let message = EthMessage::PooledTransactions {
            request_id: 1,
            transactions: vec![typed_transaction(3, 14)],
        };
        assert!(encode_message(&message).is_err());
    }

    #[test]
    fn pooled_blob_rejects_commitment_that_does_not_match_versioned_hash() {
        let transaction =
            wrapped_blob_transaction([0x22; 32], vec![0x44u8; BLOB_BYTES], [0x33u8; 48]);
        assert!(transaction.blob_sidecar().is_err());
    }

    #[test]
    fn pooled_blob_rejects_blob_with_wrong_size() {
        let commitment = [0x33u8; 48];
        let transaction = wrapped_blob_transaction(
            kzg_versioned_hash(&commitment),
            vec![0x44u8; BLOB_BYTES - 1],
            commitment,
        );
        assert!(transaction.blob_sidecar().is_err());
    }

    #[test]
    fn eth69_announcement_uses_exactly_three_fields() {
        let message = EthMessage::NewPooledTransactionHashes {
            types: vec![0, 2],
            sizes: vec![100, 200],
            hashes: vec![[0x11; 32], [0x22; 32]],
        };
        let frame = encode_message(&message).unwrap();
        let decoded =
            snappy::decompress(parse_message(&frame).unwrap().1, ETH69_MAX_MESSAGE_SIZE).unwrap();
        let root = rlp::Rlp::new(&decoded);
        assert_eq!(root.item_count().unwrap(), 3);
        assert_eq!(decode_message(&frame).unwrap(), message);
    }

    #[test]
    fn transaction_message_ids_include_the_devp2p_offset() {
        let messages = [
            (0x12, EthMessage::Transactions(vec![legacy_transaction()])),
            (
                0x18,
                EthMessage::NewPooledTransactionHashes {
                    types: vec![0],
                    sizes: vec![1],
                    hashes: vec![[0x11; 32]],
                },
            ),
            (
                0x19,
                EthMessage::GetPooledTransactions {
                    request_id: 1,
                    hashes: vec![[0x22; 32]],
                },
            ),
            (
                0x1a,
                EthMessage::PooledTransactions {
                    request_id: 1,
                    transactions: Vec::new(),
                },
            ),
        ];
        for (expected_code, message) in messages {
            assert_eq!(
                parse_message(&encode_message(&message).unwrap()).unwrap().0,
                expected_code
            );
        }
    }

    #[test]
    fn request_and_empty_pooled_response_round_trip() {
        let request = EthMessage::GetPooledTransactions {
            request_id: 0x1234,
            hashes: vec![[0x55; 32]],
        };
        let response = EthMessage::PooledTransactions {
            request_id: 0x1234,
            transactions: Vec::new(),
        };
        assert_eq!(
            decode_message(&encode_message(&request).unwrap()).unwrap(),
            request
        );
        assert_eq!(
            decode_message(&encode_message(&response).unwrap()).unwrap(),
            response
        );
        let response = EthMessage::PooledTransactions {
            request_id: 0x1234,
            transactions: vec![legacy_transaction()],
        };
        assert_eq!(
            decode_message(&encode_message(&response).unwrap()).unwrap(),
            response
        );
    }

    #[test]
    fn rejects_mismatched_announcement_fields_and_bad_transaction() {
        let announcement = EthMessage::NewPooledTransactionHashes {
            types: vec![2],
            sizes: vec![],
            hashes: vec![[0; 32]],
        };
        assert!(encode_message(&announcement).is_err());
        assert!(
            encode_message(&EthMessage::Transactions(vec![Transaction {
                encoded: vec![2, 0xc0],
            }]))
            .is_err()
        );
        assert!(encode_message(&EthMessage::Transactions(vec![typed_transaction(3, 14)])).is_ok());
        let malformed = typed_transaction(3, 14);
        let mut malformed_encoding = malformed.encoded;
        malformed_encoding[1] = 0xc0;
        assert!(
            encode_message(&EthMessage::Transactions(vec![Transaction {
                encoded: malformed_encoding
            }]))
            .is_err()
        );
        let mut malformed_fields = rlp::RlpStream::new_list(12);
        let empty_bytes = Vec::<u8>::new();
        for index in 0..12 {
            if index == 2 {
                malformed_fields.begin_list(0);
            } else if index == 5 {
                malformed_fields.append(&empty_bytes);
            } else if index == 8 {
                malformed_fields.begin_list(0);
            } else {
                malformed_fields.append(&0u8);
            }
        }
        let mut malformed_encoding = vec![2];
        malformed_encoding.extend_from_slice(&malformed_fields.out());
        assert!(
            encode_message(&EthMessage::Transactions(vec![Transaction {
                encoded: malformed_encoding
            }]))
            .is_err()
        );
    }

    #[test]
    fn rejects_wrong_hash_width_and_oversized_hash_count() {
        let mut stream = rlp::RlpStream::new_list(2);
        stream.append(&1u64);
        stream.begin_list(1);
        stream.append(&[0x11u8; 31].as_slice());
        assert!(decode_get_pooled_transactions(&rlp::Rlp::new(&stream.out())).is_err());

        assert!(validate_hashes(&vec![[0; 32]; ETH69_MAX_TRANSACTION_HASHES + 1]).is_err());
    }

    #[test]
    fn preserves_opaque_non_transaction_eth_messages() {
        let mut payload = rlp::RlpStream::new_list(1);
        payload.begin_list(2);
        payload.append(&[0x33u8; 32].as_slice());
        payload.append(&7u64);
        let message = EthMessage::Other {
            code: 1,
            payload: payload.out().to_vec(),
        };
        assert_eq!(
            decode_message(&encode_message(&message).unwrap()).unwrap(),
            message
        );
    }

    #[test]
    fn rejects_status_after_handshake() {
        let payload = snappy::compress(&rlp::encode(&0u8), ETH69_MAX_MESSAGE_SIZE).unwrap();
        let mut frame = rlp::encode(&ETH_MESSAGE_OFFSET).to_vec();
        frame.extend_from_slice(&payload);
        assert!(decode_message(&frame).is_err());
        assert!(
            encode_message(&EthMessage::Other {
                code: 0,
                payload: rlp::encode(&0u8).to_vec(),
            })
            .is_err()
        );
    }

    #[test]
    fn rejects_oversized_decompressed_eth_payload() {
        let payload = snappy::compress(
            &vec![0; ETH69_MAX_MESSAGE_SIZE + 1],
            ETH69_MAX_MESSAGE_SIZE + 1,
        )
        .unwrap();
        let mut frame = rlp::encode(&(ETH_MESSAGE_OFFSET + 2)).to_vec();
        frame.extend_from_slice(&payload);
        assert!(decode_message(&frame).is_err());
    }
}
