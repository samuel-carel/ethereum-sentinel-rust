use anyhow::{Context, Result};
use std::fmt;

pub(crate) const HELLO_MESSAGE_CODE: u8 = 0;
pub(crate) const DISCONNECT_MESSAGE_CODE: u8 = 1;
pub(crate) const PING_MESSAGE_CODE: u8 = 2;
pub(crate) const PONG_MESSAGE_CODE: u8 = 3;
pub(crate) const ETH_MESSAGE_OFFSET: u8 = 16;
const DEVP2P_VERSION: u8 = 5;
const MAX_HELLO_CAPABILITIES: usize = 64;
const MAX_HELLO_SIZE: usize = 2048;
const EMPTY_RLP_LIST: &[u8] = &[0xc0];
const MAX_PING_PONG_PAYLOAD_SIZE: usize = 16;
const MAX_DISCONNECT_PAYLOAD_SIZE: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisconnectReason {
    Requested,
    TcpError,
    BreachOfProtocol,
    UselessPeer,
    TooManyPeers,
    AlreadyConnected,
    IncompatibleP2pVersion,
    NullNodeIdentity,
    ClientQuitting,
    UnexpectedIdentity,
    ConnectedToSelf,
    ReadTimeout,
    SubprotocolError,
    Unknown(u8),
}

impl DisconnectReason {
    pub fn from_code(code: u8) -> Self {
        match code {
            0x00 => Self::Requested,
            0x01 => Self::TcpError,
            0x02 => Self::BreachOfProtocol,
            0x03 => Self::UselessPeer,
            0x04 => Self::TooManyPeers,
            0x05 => Self::AlreadyConnected,
            0x06 => Self::IncompatibleP2pVersion,
            0x07 => Self::NullNodeIdentity,
            0x08 => Self::ClientQuitting,
            0x09 => Self::UnexpectedIdentity,
            0x0a => Self::ConnectedToSelf,
            0x0b => Self::ReadTimeout,
            0x10 => Self::SubprotocolError,
            other => Self::Unknown(other),
        }
    }

    pub fn code(self) -> u8 {
        match self {
            Self::Requested => 0x00,
            Self::TcpError => 0x01,
            Self::BreachOfProtocol => 0x02,
            Self::UselessPeer => 0x03,
            Self::TooManyPeers => 0x04,
            Self::AlreadyConnected => 0x05,
            Self::IncompatibleP2pVersion => 0x06,
            Self::NullNodeIdentity => 0x07,
            Self::ClientQuitting => 0x08,
            Self::UnexpectedIdentity => 0x09,
            Self::ConnectedToSelf => 0x0a,
            Self::ReadTimeout => 0x0b,
            Self::SubprotocolError => 0x10,
            Self::Unknown(code) => code,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::TcpError => "tcp_error",
            Self::BreachOfProtocol => "breach_of_protocol",
            Self::UselessPeer => "useless_peer",
            Self::TooManyPeers => "too_many_peers",
            Self::AlreadyConnected => "already_connected",
            Self::IncompatibleP2pVersion => "incompatible_p2p_version",
            Self::NullNodeIdentity => "null_node_identity",
            Self::ClientQuitting => "client_quitting",
            Self::UnexpectedIdentity => "unexpected_identity",
            Self::ConnectedToSelf => "connected_to_self",
            Self::ReadTimeout => "read_timeout",
            Self::SubprotocolError => "subprotocol_error",
            Self::Unknown(_) => "unknown",
        }
    }
}

impl fmt::Display for DisconnectReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(code) => write!(formatter, "unknown (0x{code:02x})"),
            other => write!(formatter, "{} (0x{:02x})", other.as_str(), other.code()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Capability {
    pub name: String,
    pub version: u16,
}

#[derive(Clone, Debug)]
pub(crate) struct Hello {
    pub client_id: String,
    pub capabilities: Vec<Capability>,
    pub node_id: [u8; 64],
}

pub(crate) fn encode_message_code(code: u8) -> Vec<u8> {
    rlp::encode(&code).to_vec()
}

pub(crate) fn parse_message(frame: &[u8]) -> Result<(u8, &[u8])> {
    anyhow::ensure!(!frame.is_empty(), "empty DevP2P frame");
    let encoded_code = rlp::Rlp::new(frame);
    anyhow::ensure!(
        encoded_code.is_data(),
        "DevP2P message code is not an RLP integer"
    );
    let code_value: u64 = encoded_code
        .as_val()
        .context("decoding DevP2P message code")?;
    let code_len = encoded_code.payload_info()?.total();
    let code = u8::try_from(code_value).context("DevP2P message code exceeds one byte")?;
    anyhow::ensure!(code_len <= frame.len(), "truncated DevP2P message code");
    Ok((code, &frame[code_len..]))
}

pub(crate) fn encode_hello(
    node_id: &[u8; 64],
    client_id: &str,
    capabilities: &[Capability],
) -> Vec<u8> {
    let mut hello = rlp::RlpStream::new_list(5);
    hello.append(&DEVP2P_VERSION);
    hello.append(&client_id);
    hello.begin_list(capabilities.len());
    for capability in capabilities {
        hello.begin_list(2);
        hello.append(&capability.name);
        hello.append(&capability.version);
    }
    hello.append(&0u16);
    hello.append(&node_id.as_slice());

    let mut frame = encode_message_code(HELLO_MESSAGE_CODE);
    frame.extend_from_slice(&hello.out());
    frame
}

pub(crate) fn decode_hello(frame: &[u8]) -> Result<Hello> {
    anyhow::ensure!(
        frame.len() <= MAX_HELLO_SIZE,
        "DevP2P Hello exceeds {MAX_HELLO_SIZE} bytes"
    );
    let (code, payload) = parse_message(frame)?;
    anyhow::ensure!(code == HELLO_MESSAGE_CODE, "expected DevP2P Hello message");
    let hello = rlp::Rlp::new(payload);
    anyhow::ensure!(hello.is_list(), "DevP2P Hello is not an RLP list");
    anyhow::ensure!(
        hello.item_count()? == 5,
        "DevP2P Hello must contain exactly 5 fields"
    );
    anyhow::ensure!(
        hello.payload_info()?.total() == payload.len(),
        "trailing bytes after DevP2P Hello"
    );
    let version: u8 = hello.val_at(0)?;
    anyhow::ensure!(
        version == DEVP2P_VERSION,
        "unsupported DevP2P version {version}"
    );
    let client_id: String = hello.val_at(1)?;
    let encoded_capabilities = hello.at(2)?;
    anyhow::ensure!(
        encoded_capabilities.is_list(),
        "DevP2P Hello capabilities are not a list"
    );
    let capability_count = encoded_capabilities.item_count()?;
    anyhow::ensure!(
        capability_count <= MAX_HELLO_CAPABILITIES,
        "DevP2P Hello has too many capabilities"
    );

    let mut capabilities = Vec::with_capacity(capability_count);
    for index in 0..capability_count {
        let capability = encoded_capabilities.at(index)?;
        anyhow::ensure!(
            capability.is_list() && capability.item_count()? == 2,
            "invalid DevP2P capability at index {index}"
        );
        capabilities.push(Capability {
            name: capability.val_at(0)?,
            version: capability.val_at(1)?,
        });
    }

    let _: u16 = hello.val_at(3)?;
    let node_id: Vec<u8> = hello.val_at(4)?;
    let node_id = node_id
        .try_into()
        .map_err(|id: Vec<u8>| anyhow::anyhow!("invalid DevP2P node ID length: {}", id.len()))?;
    Ok(Hello {
        client_id,
        capabilities,
        node_id,
    })
}

pub(crate) fn encode_disconnect() -> Vec<u8> {
    let mut list = rlp::RlpStream::new_list(1);
    list.append(&DisconnectReason::Requested.code());
    let encoded_list = list.out();
    let payload = snap::raw::Encoder::new()
        .compress_vec(&encoded_list)
        .unwrap_or_else(|_| encoded_list.to_vec());
    let mut frame = encode_message_code(DISCONNECT_MESSAGE_CODE);
    frame.extend_from_slice(&payload);
    frame
}

fn parse_disconnect_rlp(bytes: &[u8]) -> Result<DisconnectReason> {
    anyhow::ensure!(!bytes.is_empty(), "empty DevP2P Disconnect payload");
    let item = rlp::Rlp::new(bytes);
    anyhow::ensure!(
        item.payload_info()?.total() == bytes.len(),
        "trailing bytes after DevP2P Disconnect payload"
    );
    let code: u8 = if item.is_list() {
        anyhow::ensure!(
            item.item_count()? == 1,
            "DevP2P Disconnect list must contain exactly 1 reason code"
        );
        item.val_at(0)?
    } else {
        item.as_val()?
    };
    Ok(DisconnectReason::from_code(code))
}

fn try_decompress_disconnect(payload: &[u8]) -> Result<Vec<u8>> {
    let decompressed_len = snap::raw::decompress_len(payload)
        .context("reading Snappy length for DevP2P Disconnect")?;
    anyhow::ensure!(
        decompressed_len <= MAX_DISCONNECT_PAYLOAD_SIZE,
        "DevP2P Disconnect payload exceeds {MAX_DISCONNECT_PAYLOAD_SIZE} bytes"
    );
    snap::raw::Decoder::new()
        .decompress_vec(payload)
        .context("decompressing DevP2P Disconnect payload")
}

pub(crate) fn decode_disconnect_reason(
    payload: &[u8],
    prefer_snappy: bool,
) -> Result<DisconnectReason> {
    if prefer_snappy {
        if let Ok(decompressed) = try_decompress_disconnect(payload)
            && let Ok(reason) = parse_disconnect_rlp(&decompressed)
        {
            return Ok(reason);
        }
        parse_disconnect_rlp(payload)
    } else {
        if let Ok(reason) = parse_disconnect_rlp(payload) {
            return Ok(reason);
        }
        let decompressed = try_decompress_disconnect(payload)?;
        parse_disconnect_rlp(&decompressed)
    }
}

fn encode_empty_compressed_message(code: u8) -> Result<Vec<u8>> {
    let compressed = snap::raw::Encoder::new()
        .compress_vec(EMPTY_RLP_LIST)
        .context("compressing DevP2P Ping/Pong payload")?;
    let mut frame = encode_message_code(code);
    frame.extend_from_slice(&compressed);
    Ok(frame)
}

pub(crate) fn encode_ping() -> Result<Vec<u8>> {
    encode_empty_compressed_message(PING_MESSAGE_CODE)
}

pub(crate) fn encode_pong() -> Result<Vec<u8>> {
    encode_empty_compressed_message(PONG_MESSAGE_CODE)
}

pub(crate) fn decode_ping_or_pong_payload(payload: &[u8]) -> Result<()> {
    let decompressed_len =
        snap::raw::decompress_len(payload).context("reading Snappy length for DevP2P Ping/Pong")?;
    anyhow::ensure!(
        decompressed_len <= MAX_PING_PONG_PAYLOAD_SIZE,
        "DevP2P Ping/Pong payload exceeds {MAX_PING_PONG_PAYLOAD_SIZE} bytes"
    );
    let decompressed = snap::raw::Decoder::new()
        .decompress_vec(payload)
        .context("decompressing DevP2P Ping/Pong payload")?;
    let list = rlp::Rlp::new(&decompressed);
    anyhow::ensure!(
        list.is_list()
            && list.item_count()? == 0
            && list.payload_info()?.total() == decompressed.len(),
        "DevP2P Ping/Pong payload must be an empty RLP list"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capabilities() -> Vec<Capability> {
        vec![Capability {
            name: "eth".to_owned(),
            version: 69,
        }]
    }

    #[test]
    fn hello_round_trips_with_capability_and_node_id() {
        let node_id = [0x42; 64];
        let encoded = encode_hello(&node_id, "unit-test", &capabilities());
        let decoded = decode_hello(&encoded).unwrap();
        assert_eq!(decoded.client_id, "unit-test");
        assert_eq!(decoded.capabilities, capabilities());
        assert_eq!(decoded.node_id, node_id);
    }

    #[test]
    fn rejects_bad_hello_code_and_trailing_data() {
        assert!(decode_hello(&encode_message_code(1)).is_err());
        let mut encoded = encode_hello(&[0; 64], "unit-test", &capabilities());
        encoded.push(0x80);
        assert!(decode_hello(&encoded).is_err());
    }

    #[test]
    fn message_code_is_parsed_as_rlp_not_a_fixed_byte() {
        assert_eq!(
            parse_message(&[0x81, 0x80, 0x80]).unwrap(),
            (128, &[0x80][..])
        );
        assert!(parse_message(&[0xc0]).is_err());
    }

    #[test]
    fn ping_and_pong_round_trip_with_snappy_compression() {
        let ping = encode_ping().unwrap();
        let (ping_code, ping_payload) = parse_message(&ping).unwrap();
        assert_eq!(ping_code, PING_MESSAGE_CODE);
        assert!(decode_ping_or_pong_payload(ping_payload).is_ok());

        let pong = encode_pong().unwrap();
        let (pong_code, pong_payload) = parse_message(&pong).unwrap();
        assert_eq!(pong_code, PONG_MESSAGE_CODE);
        assert!(decode_ping_or_pong_payload(pong_payload).is_ok());
    }

    #[test]
    fn rejects_invalid_ping_or_pong_payload() {
        assert!(decode_ping_or_pong_payload(&[0xc0]).is_err());

        let mut stream = rlp::RlpStream::new_list(1);
        stream.append(&1u8);
        let non_empty = snap::raw::Encoder::new()
            .compress_vec(&stream.out())
            .unwrap();
        assert!(decode_ping_or_pong_payload(&non_empty).is_err());
    }

    #[test]
    fn decodes_disconnect_reasons_compressed_and_uncompressed() {
        let encoded = encode_disconnect();
        let (code, payload) = parse_message(&encoded).unwrap();
        assert_eq!(code, DISCONNECT_MESSAGE_CODE);
        assert_eq!(
            decode_disconnect_reason(payload, true).unwrap(),
            DisconnectReason::Requested
        );

        let mut list = rlp::RlpStream::new_list(1);
        list.append(&0x04u8);
        let raw_too_many = list.out();
        let compressed_too_many = snap::raw::Encoder::new()
            .compress_vec(&raw_too_many)
            .unwrap();
        assert_eq!(
            decode_disconnect_reason(&compressed_too_many, true).unwrap(),
            DisconnectReason::TooManyPeers
        );
        assert_eq!(
            decode_disconnect_reason(&compressed_too_many, false).unwrap(),
            DisconnectReason::TooManyPeers
        );
        assert_eq!(
            decode_disconnect_reason(&raw_too_many, false).unwrap(),
            DisconnectReason::TooManyPeers
        );
        assert_eq!(
            decode_disconnect_reason(&rlp::encode(&0x10u8), false).unwrap(),
            DisconnectReason::SubprotocolError
        );
        assert_eq!(
            decode_disconnect_reason(&rlp::encode(&0x42u8), false).unwrap(),
            DisconnectReason::Unknown(0x42)
        );
    }
}
