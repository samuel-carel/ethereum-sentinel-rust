use anyhow::{Context, Result};

pub(crate) const HELLO_MESSAGE_CODE: u8 = 0;
pub(crate) const DISCONNECT_MESSAGE_CODE: u8 = 1;
pub(crate) const ETH_MESSAGE_OFFSET: u8 = 16;
const DEVP2P_VERSION: u8 = 5;
const MAX_HELLO_CAPABILITIES: usize = 64;
const MAX_HELLO_SIZE: usize = 2048;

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
    let mut frame = encode_message_code(DISCONNECT_MESSAGE_CODE);
    frame.extend_from_slice(&rlp::encode(&0u8));
    frame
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
}
