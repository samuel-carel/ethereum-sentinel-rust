use ethereum_protocol::{ConnectionConfig, EthMessage, EthStatus, EthereumConnection};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

const EXPECTED_GENESIS: &str = "1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9";

#[tokio::test]
#[ignore = "requires local Geth and GETH_REMOTE_ID; run scripts/test-geth-status.ps1"]
async fn exchanges_eth69_status_and_pooled_transaction_request_with_local_geth() {
    let remote_id: [u8; 64] = hex::decode(
        std::env::var("GETH_REMOTE_ID")
            .expect("test-geth-status.ps1 must set GETH_REMOTE_ID from admin_nodeInfo"),
    )
    .expect("valid GETH_REMOTE_ID hex")
    .try_into()
    .expect("Geth node ID must be exactly 64 bytes");
    let endpoint = std::env::var("GETH_ENDPOINT").unwrap_or_else(|_| "127.0.0.1:30303".to_owned());
    let endpoint = endpoint
        .parse()
        .expect("valid GETH_ENDPOINT socket address");
    let genesis: [u8; 32] = hex::decode(EXPECTED_GENESIS).unwrap().try_into().unwrap();
    let config = ConnectionConfig::new(
        endpoint,
        remote_id,
        EthStatus::for_local_genesis(1337, genesis),
    )
    .with_timeout(Duration::from_secs(10));

    let mut connection = EthereumConnection::connect(config)
        .await
        .expect("RLPx and eth/69 Status handshake with Geth");
    assert_eq!(connection.peer_info().eth_version, 69);
    assert_eq!(connection.peer_info().status.genesis_hash, genesis);
    assert_eq!(connection.peer_info().status.network_id, 1337);
    assert_eq!(
        connection.peer_info().status.fork_id,
        EthStatus::for_local_genesis(1337, genesis).fork_id
    );

    let request_id = 0x5e17_1e69;
    connection
        .send(&EthMessage::GetPooledTransactions {
            request_id,
            hashes: vec![[0xff; 32]],
        })
        .await
        .expect("send eth/69 GetPooledTransactions");

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for Geth's pooled-transaction response"
        );
        let message = tokio::time::timeout(remaining, connection.receive())
            .await
            .expect("Geth response timed out")
            .expect("decode Geth eth/69 message");
        match message {
            EthMessage::PooledTransactions {
                request_id: response_id,
                transactions,
            } if response_id == request_id => {
                assert!(
                    transactions.is_empty(),
                    "the deliberately unknown hash should not produce a transaction"
                );
                break;
            }
            EthMessage::Other { code, .. } => {
                tracing::debug!(
                    code,
                    "ignoring unrelated eth/69 message during integration test"
                );
            }
            EthMessage::PooledTransactions {
                request_id: response_id,
                ..
            } => {
                panic!("unexpected pooled-transaction response ID {response_id}");
            }
            _ => {}
        }
    }

    let active_peer = tokio::task::spawn_blocking(geth_has_eth69_peer)
        .await
        .expect("Geth admin_peers probe task")
        .expect("Geth admin_peers HTTP request");
    assert!(
        active_peer,
        "Geth did not report an active eth/69 peer after Status exchange"
    );
    connection
        .close()
        .await
        .expect("gracefully close RLPx connection");
}

fn geth_has_eth69_peer() -> std::io::Result<bool> {
    let body = r#"{"jsonrpc":"2.0","method":"admin_peers","params":[],"id":1}"#;
    let address = std::env::var("GETH_RPC_ADDR").unwrap_or_else(|_| "127.0.0.1:8545".to_owned());
    let address = address.parse().expect("valid loopback RPC address");
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
    stream.set_read_timeout(Some(Duration::from_millis(250)))?;
    write!(
        stream,
        "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response)?;
    let response = String::from_utf8_lossy(&response);
    let Some((_, body)) = response.split_once("\r\n\r\n") else {
        return Ok(false);
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(body) else {
        return Ok(false);
    };
    Ok(json
        .get("result")
        .and_then(serde_json::Value::as_array)
        .map(|peers| {
            peers.iter().any(|peer| {
                peer.get("protocols")
                    .and_then(|protocols| protocols.get("eth"))
                    .and_then(|eth| eth.get("version"))
                    .and_then(serde_json::Value::as_u64)
                    == Some(69)
            })
        })
        .unwrap_or(false))
}
