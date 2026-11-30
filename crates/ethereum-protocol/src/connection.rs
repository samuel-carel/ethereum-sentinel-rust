use crate::config::ConnectionConfig;
use crate::devp2p::{
    self, Capability, DISCONNECT_MESSAGE_CODE, ETH_MESSAGE_OFFSET, Hello, PING_MESSAGE_CODE,
    PONG_MESSAGE_CODE,
};
use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_message::{self, EthMessage};
use crate::eth_status::{ETH_PROTOCOL_VERSION, EthStatus};
use crate::rlpx::RlpxClient;
use anyhow::Context;
use std::time::{Duration, Instant};
use tokio::time::timeout;

#[derive(Clone, Debug)]
pub struct PeerInfo {
    pub node_id: [u8; 64],
    pub client_id: String,
    pub capabilities: Vec<Capability>,
    pub eth_version: u16,
    pub status: EthStatus,
}

pub struct EthereumConnection {
    rlpx: RlpxClient,
    peer: PeerInfo,
    timeout: Duration,
    last_activity: Instant,
}

impl EthereumConnection {
    pub async fn connect(config: ConnectionConfig) -> Result<Self> {
        config.validate()?;

        tracing::info!(stage = "TCP", endpoint = %config.endpoint, "connecting");
        let mut rlpx = timeout(
            config.timeout,
            RlpxClient::connect(config.endpoint, &config.remote_id),
        )
        .await
        .map_err(|_| {
            ProtocolError::new(
                ProtocolErrorKind::Handshake,
                anyhow::anyhow!("RLPx handshake timed out after {:?}", config.timeout),
            )
        })?
        .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        tracing::info!(
            stage = "RLPX_ACK_VALIDATED",
            "remote ECIES ACK authenticated and decoded"
        );

        let capabilities = vec![Capability {
            name: "eth".to_owned(),
            version: ETH_PROTOCOL_VERSION as u16,
        }];
        let hello = devp2p::encode_hello(rlpx.local_id(), &config.client_id, &capabilities);
        timeout(config.timeout, rlpx.send(&hello))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("DevP2P Hello send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;

        let remote_hello = timeout(config.timeout, rlpx.receive())
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("DevP2P Hello receive timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        tracing::info!(
            stage = "RLPX_HANDSHAKE_VALIDATED",
            "first encrypted frame MAC verified"
        );
        let remote_hello = devp2p::decode_hello(&remote_hello)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        tracing::info!(
            stage = "HELLO_EXCHANGED",
            client_id = %remote_hello.client_id,
            capabilities = ?remote_hello.capabilities,
            "remote DevP2P Hello received"
        );
        if let Err(error) = verify_peer_identity(&remote_hello, &config.remote_id) {
            tracing::error!(
                stage = "HELLO_REJECTED",
                error = %error,
                "remote Hello identity did not match the configured peer"
            );
            return Err(ProtocolError::new(
                ProtocolErrorKind::IncompatiblePeer,
                error,
            ));
        }
        let eth_version = negotiate_eth(&remote_hello)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::IncompatiblePeer, error))?;
        tracing::info!(
            stage = "ETH_NEGOTIATED",
            eth_version,
            "common eth capability negotiated"
        );

        let local_status = crate::eth_status::encode_status_message(&config.local_status)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
        timeout(config.timeout, rlpx.send(&local_status))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("eth/69 Status send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        tracing::info!(stage = "ETH_STATUS_SEND", "sent compressed eth/69 Status");

        let status_frame = timeout(config.timeout, rlpx.receive())
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("eth/69 Status receive timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        let remote_status = crate::eth_status::decode_status_message(&status_frame)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Handshake, error))?;
        tracing::info!(
            stage = "ETH_STATUS_RECEIVED",
            protocol_version = remote_status.protocol_version,
            network_id = remote_status.network_id,
            genesis_hash = %hex::encode(remote_status.genesis_hash),
            fork_hash = %hex::encode(remote_status.fork_id.hash),
            fork_next = remote_status.fork_id.next,
            earliest_block = remote_status.earliest_block,
            latest_block = remote_status.latest_block,
            "decoded remote eth/69 Status"
        );
        if let Err(error) =
            remote_status.validate_against(&config.local_status, config.local_status.latest_block)
        {
            tracing::error!(
                stage = "ETH_STATUS_REJECTED",
                error = %error,
                "remote eth/69 Status is incompatible"
            );
            return Err(ProtocolError::new(
                ProtocolErrorKind::IncompatiblePeer,
                error,
            ));
        }
        tracing::info!(
            stage = "ETH_STATUS_VALIDATED",
            network_id = remote_status.network_id,
            genesis_hash = %hex::encode(remote_status.genesis_hash),
            fork_hash = %hex::encode(remote_status.fork_id.hash),
            "eth/69 Status chain identity and fork compatibility validated"
        );

        Ok(Self {
            rlpx,
            peer: PeerInfo {
                node_id: remote_hello.node_id,
                client_id: remote_hello.client_id,
                capabilities: remote_hello.capabilities,
                eth_version,
                status: remote_status,
            },
            timeout: config.timeout,
            last_activity: Instant::now(),
        })
    }

    pub fn peer_info(&self) -> &PeerInfo {
        &self.peer
    }

    pub fn last_activity(&self) -> Instant {
        self.last_activity
    }

    pub async fn send(&mut self, message: &EthMessage) -> Result<()> {
        let frame = eth_message::encode_message(message)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("eth/69 message send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error))
    }

    pub async fn send_ping(&mut self) -> Result<()> {
        let frame = devp2p::encode_ping()
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("DevP2P Ping send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error))?;
        tracing::debug!(stage = "DEVP2P_PING_SENT", "sent DevP2P Ping");
        Ok(())
    }

    pub async fn send_pong(&mut self) -> Result<()> {
        let frame = devp2p::encode_pong()
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("DevP2P Pong send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error))?;
        tracing::debug!(stage = "DEVP2P_PONG_SENT", "sent DevP2P Pong");
        Ok(())
    }

    pub async fn receive(&mut self) -> Result<EthMessage> {
        match self.receive_for(self.timeout).await? {
            Some(message) => Ok(message),
            None => Err(ProtocolError::new(
                ProtocolErrorKind::Transport,
                anyhow::anyhow!("eth/69 message receive timed out"),
            )),
        }
    }

    pub async fn receive_for(&mut self, wait: Duration) -> Result<Option<EthMessage>> {
        let deadline = Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let frame = match timeout(remaining, self.rlpx.receive()).await {
                Ok(result) => result
                    .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error))?,
                Err(_) => return Ok(None),
            };
            let (code, payload) = devp2p::parse_message(&frame)
                .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
            if code == DISCONNECT_MESSAGE_CODE {
                let reason = rlp::Rlp::new(payload)
                    .as_val::<u8>()
                    .context("decoding DevP2P Disconnect reason")
                    .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
                return Err(ProtocolError::new(
                    ProtocolErrorKind::PeerClosed,
                    anyhow::anyhow!("remote peer disconnected with reason {reason}"),
                ));
            }
            if code == PING_MESSAGE_CODE {
                devp2p::decode_ping_or_pong_payload(payload)
                    .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
                self.last_activity = Instant::now();
                tracing::debug!(stage = "DEVP2P_PING_RECEIVED", "received DevP2P Ping");
                self.send_pong().await?;
                continue;
            }
            if code == PONG_MESSAGE_CODE {
                devp2p::decode_ping_or_pong_payload(payload)
                    .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
                self.last_activity = Instant::now();
                tracing::debug!(stage = "DEVP2P_PONG_RECEIVED", "received DevP2P Pong");
                continue;
            }
            if code < ETH_MESSAGE_OFFSET {
                return Err(ProtocolError::new(
                    ProtocolErrorKind::Message,
                    anyhow::anyhow!("unexpected DevP2P message code {code} after eth/69 Status"),
                ));
            }
            self.last_activity = Instant::now();
            let message = eth_message::decode_message(&frame)
                .map_err(|error| ProtocolError::new(ProtocolErrorKind::Message, error))?;
            return Ok(Some(message));
        }
    }

    pub async fn close(mut self) -> Result<()> {
        let result = timeout(self.timeout, self.rlpx.send(&devp2p::encode_disconnect()))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("DevP2P Disconnect send timed out"),
                )
            })?
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error));
        self.rlpx
            .shutdown()
            .await
            .context("closing RLPx TCP stream")
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Transport, error))?;
        result
    }
}

fn negotiate_eth(hello: &Hello) -> anyhow::Result<u16> {
    let remote_version = hello
        .capabilities
        .iter()
        .filter(|capability| capability.name == "eth")
        .map(|capability| capability.version)
        .filter(|version| *version == ETH_PROTOCOL_VERSION as u16)
        .max();
    remote_version
        .ok_or_else(|| anyhow::anyhow!("no common eth capability version; client supports eth/69"))
}

fn verify_peer_identity(hello: &Hello, expected: &[u8; 64]) -> anyhow::Result<()> {
    anyhow::ensure!(
        &hello.node_id == expected,
        "remote Hello node ID does not match the configured peer identity"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_a_hello_from_a_different_peer_identity() {
        let hello = Hello {
            client_id: "peer".to_owned(),
            capabilities: Vec::new(),
            node_id: [0x11; 64],
        };
        assert_eq!(
            verify_peer_identity(&hello, &[0x22; 64])
                .unwrap_err()
                .to_string(),
            "remote Hello node ID does not match the configured peer identity"
        );
        assert!(verify_peer_identity(&hello, &[0x11; 64]).is_ok());
    }
}
