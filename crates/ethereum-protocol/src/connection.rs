use crate::config::ConnectionConfig;
use crate::devp2p::{
    self, Capability, DISCONNECT_MESSAGE_CODE, DisconnectReason, ETH_MESSAGE_OFFSET, Hello,
    PING_MESSAGE_CODE, PONG_MESSAGE_CODE,
};
use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_message::{self, EthMessage};
use crate::eth_status::{
    ETH_PROTOCOL_VERSION, ETH68_PROTOCOL_VERSION, EthStatus, decode_eth68_status_message,
    decode_status_message, encode_eth68_status_message, encode_status_message,
};
use crate::rlpx::{RlpxClient, RlpxReader, RlpxWriter};
use anyhow::Context;
use std::time::{Duration, Instant};
use tokio::time::timeout;

const SUPPORTED_ETH_VERSIONS: [u16; 2] =
    [ETH68_PROTOCOL_VERSION as u16, ETH_PROTOCOL_VERSION as u16];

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
            .with_stage("TCP_RLPX")
        })?
        .map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Handshake, error).with_stage("TCP_RLPX")
        })?;
        tracing::info!(
            stage = "RLPX_ACK_VALIDATED",
            "remote ECIES ACK authenticated and decoded"
        );

        let capabilities: Vec<Capability> = SUPPORTED_ETH_VERSIONS
            .iter()
            .map(|&version| Capability {
                name: "eth".to_owned(),
                version,
            })
            .collect();
        let hello = devp2p::encode_hello(rlpx.local_id(), &config.client_id, &capabilities);
        timeout(config.timeout, rlpx.send(&hello))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("DevP2P Hello send timed out"),
                )
                .with_stage("HELLO_SEND")
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Handshake, error).with_stage("HELLO_SEND")
            })?;

        let remote_hello = timeout(config.timeout, rlpx.receive())
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("DevP2P Hello receive timed out"),
                )
                .with_stage("HELLO_RECV")
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Handshake, error).with_stage("HELLO_RECV")
            })?;
        tracing::info!(
            stage = "RLPX_HANDSHAKE_VALIDATED",
            "first encrypted frame MAC verified"
        );
        if let Ok((code, payload)) = devp2p::parse_message(&remote_hello)
            && code == DISCONNECT_MESSAGE_CODE
        {
            let reason = devp2p::decode_disconnect_reason(payload, false)
                .unwrap_or(DisconnectReason::Unknown(0xff));
            tracing::warn!(
                stage = "HELLO_DISCONNECTED",
                reason = %reason,
                code = reason.code(),
                "remote peer disconnected before DevP2P Hello"
            );
            return Err(ProtocolError::new(
                ProtocolErrorKind::PeerClosed,
                anyhow::anyhow!("remote peer disconnected during Hello: {reason}"),
            )
            .with_stage("HELLO")
            .with_disconnect_reason(reason));
        }

        let remote_hello = devp2p::decode_hello(&remote_hello).map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Handshake, error).with_stage("HELLO_DECODE")
        })?;
        let peer_client_id = remote_hello.client_id.clone();
        tracing::info!(
            stage = "HELLO_EXCHANGED",
            client_id = %peer_client_id,
            capabilities = ?remote_hello.capabilities,
            "remote DevP2P Hello received"
        );
        if let Err(error) = verify_peer_identity(&remote_hello, &config.remote_id) {
            tracing::error!(
                stage = "HELLO_REJECTED",
                client_id = %peer_client_id,
                error = %error,
                "remote Hello identity did not match the configured peer"
            );
            return Err(
                ProtocolError::new(ProtocolErrorKind::IncompatiblePeer, error)
                    .with_stage("HELLO_IDENTITY")
                    .with_peer_client_id(peer_client_id),
            );
        }
        let eth_version = negotiate_eth(&remote_hello).map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::IncompatiblePeer, error)
                .with_stage("NEGOTIATE_ETH")
                .with_peer_client_id(peer_client_id.clone())
        })?;
        tracing::info!(
            stage = "ETH_NEGOTIATED",
            client_id = %peer_client_id,
            eth_version,
            "common eth capability negotiated"
        );

        let local_status =
            encode_local_status(&config.local_status, eth_version, &config.total_difficulty)
                .map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ETH_STATUS_ENCODE")
                        .with_peer_client_id(peer_client_id.clone())
                })?;
        timeout(config.timeout, rlpx.send(&local_status))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("eth/{eth_version} Status send timed out"),
                )
                .with_stage("ETH_STATUS_SEND")
                .with_peer_client_id(peer_client_id.clone())
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Handshake, error)
                    .with_stage("ETH_STATUS_SEND")
                    .with_peer_client_id(peer_client_id.clone())
            })?;
        tracing::info!(
            stage = "ETH_STATUS_SEND",
            eth_version,
            "sent compressed eth Status"
        );

        let status_frame = timeout(config.timeout, rlpx.receive())
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Handshake,
                    anyhow::anyhow!("eth/{eth_version} Status receive timed out"),
                )
                .with_stage("ETH_STATUS_RECV")
                .with_peer_client_id(peer_client_id.clone())
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Handshake, error)
                    .with_stage("ETH_STATUS_RECV")
                    .with_peer_client_id(peer_client_id.clone())
            })?;
        if let Ok((code, payload)) = devp2p::parse_message(&status_frame)
            && code == DISCONNECT_MESSAGE_CODE
        {
            let reason = devp2p::decode_disconnect_reason(payload, true)
                .unwrap_or(DisconnectReason::Unknown(0xff));
            tracing::warn!(
                stage = "ETH_STATUS_DISCONNECTED",
                client_id = %peer_client_id,
                eth_version,
                reason = %reason,
                code = reason.code(),
                "remote peer disconnected during eth Status exchange"
            );
            return Err(ProtocolError::new(
                ProtocolErrorKind::PeerClosed,
                anyhow::anyhow!(
                    "remote peer disconnected during eth/{eth_version} Status: {reason}"
                ),
            )
            .with_stage("ETH_STATUS")
            .with_peer_client_id(peer_client_id)
            .with_disconnect_reason(reason));
        }
        let remote_status = decode_remote_status(&status_frame, eth_version).map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Handshake, error)
                .with_stage("ETH_STATUS_DECODE")
                .with_peer_client_id(peer_client_id.clone())
        })?;
        tracing::info!(
            stage = "ETH_STATUS_RECEIVED",
            client_id = %peer_client_id,
            protocol_version = remote_status.protocol_version,
            network_id = remote_status.network_id,
            genesis_hash = %hex::encode(remote_status.genesis_hash),
            fork_hash = %hex::encode(remote_status.fork_id.hash),
            fork_next = remote_status.fork_id.next,
            earliest_block = remote_status.earliest_block,
            latest_block = remote_status.latest_block,
            "decoded remote eth Status"
        );
        let mut expected_status = config.local_status.clone();
        expected_status.protocol_version = u32::from(eth_version);
        if let Err(error) =
            remote_status.validate_against(&expected_status, config.local_status.latest_block)
        {
            tracing::error!(
                stage = "ETH_STATUS_REJECTED",
                client_id = %peer_client_id,
                eth_version,
                error = %error,
                "remote eth Status is incompatible"
            );
            return Err(
                ProtocolError::new(ProtocolErrorKind::IncompatiblePeer, error)
                    .with_stage("ETH_STATUS_VALIDATE")
                    .with_peer_client_id(peer_client_id),
            );
        }
        tracing::info!(
            stage = "ETH_STATUS_VALIDATED",
            client_id = %peer_client_id,
            eth_version,
            network_id = remote_status.network_id,
            genesis_hash = %hex::encode(remote_status.genesis_hash),
            fork_hash = %hex::encode(remote_status.fork_id.hash),
            "eth Status chain identity and fork compatibility validated"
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

    pub(crate) fn into_parts(self) -> (PeerInfo, Duration, RlpxReader, RlpxWriter) {
        let (reader, writer) = self.rlpx.into_split();
        (self.peer, self.timeout, reader, writer)
    }

    pub fn peer_info(&self) -> &PeerInfo {
        &self.peer
    }

    pub fn last_activity(&self) -> Instant {
        self.last_activity
    }

    pub async fn send(&mut self, message: &EthMessage) -> Result<()> {
        let frame = eth_message::encode_message(message).map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Message, error)
                .with_stage("ACTIVE_SESSION_SEND")
                .with_peer_client_id(self.peer.client_id.clone())
        })?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("eth message send timed out"),
                )
                .with_stage("ACTIVE_SESSION_SEND")
                .with_peer_client_id(self.peer.client_id.clone())
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Transport, error)
                    .with_stage("ACTIVE_SESSION_SEND")
                    .with_peer_client_id(self.peer.client_id.clone())
            })
    }

    pub async fn send_ping(&mut self) -> Result<()> {
        let frame = devp2p::encode_ping().map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Message, error)
                .with_stage("ACTIVE_SESSION_PING")
                .with_peer_client_id(self.peer.client_id.clone())
        })?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("DevP2P Ping send timed out"),
                )
                .with_stage("ACTIVE_SESSION_PING")
                .with_peer_client_id(self.peer.client_id.clone())
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Transport, error)
                    .with_stage("ACTIVE_SESSION_PING")
                    .with_peer_client_id(self.peer.client_id.clone())
            })?;
        tracing::debug!(stage = "DEVP2P_PING_SENT", "sent DevP2P Ping");
        Ok(())
    }

    pub async fn send_pong(&mut self) -> Result<()> {
        let frame = devp2p::encode_pong().map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Message, error)
                .with_stage("ACTIVE_SESSION_PONG")
                .with_peer_client_id(self.peer.client_id.clone())
        })?;
        timeout(self.timeout, self.rlpx.send(&frame))
            .await
            .map_err(|_| {
                ProtocolError::new(
                    ProtocolErrorKind::Transport,
                    anyhow::anyhow!("DevP2P Pong send timed out"),
                )
                .with_stage("ACTIVE_SESSION_PONG")
                .with_peer_client_id(self.peer.client_id.clone())
            })?
            .map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Transport, error)
                    .with_stage("ACTIVE_SESSION_PONG")
                    .with_peer_client_id(self.peer.client_id.clone())
            })?;
        tracing::debug!(stage = "DEVP2P_PONG_SENT", "sent DevP2P Pong");
        Ok(())
    }

    pub async fn receive(&mut self) -> Result<EthMessage> {
        match self.receive_for(self.timeout).await? {
            Some(message) => Ok(message),
            None => Err(ProtocolError::new(
                ProtocolErrorKind::Transport,
                anyhow::anyhow!("eth message receive timed out"),
            )
            .with_stage("ACTIVE_SESSION_RECV")
            .with_peer_client_id(self.peer.client_id.clone())),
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
                Ok(result) => result.map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Transport, error)
                        .with_stage("ACTIVE_SESSION_RECV")
                        .with_peer_client_id(self.peer.client_id.clone())
                })?,
                Err(_) => return Ok(None),
            };
            let (code, payload) = devp2p::parse_message(&frame).map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_DECODE")
                    .with_peer_client_id(self.peer.client_id.clone())
            })?;
            if code == DISCONNECT_MESSAGE_CODE {
                let reason = devp2p::decode_disconnect_reason(payload, true)
                    .context("decoding DevP2P Disconnect reason")
                    .map_err(|error| {
                        ProtocolError::new(ProtocolErrorKind::Message, error)
                            .with_stage("ACTIVE_SESSION_DISCONNECT")
                            .with_peer_client_id(self.peer.client_id.clone())
                    })?;
                return Err(ProtocolError::new(
                    ProtocolErrorKind::PeerClosed,
                    anyhow::anyhow!("remote peer disconnected: {reason}"),
                )
                .with_stage("ACTIVE_SESSION")
                .with_peer_client_id(self.peer.client_id.clone())
                .with_disconnect_reason(reason));
            }
            if code == PING_MESSAGE_CODE {
                devp2p::decode_ping_or_pong_payload(payload).map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ACTIVE_SESSION_PING")
                        .with_peer_client_id(self.peer.client_id.clone())
                })?;
                self.last_activity = Instant::now();
                tracing::debug!(stage = "DEVP2P_PING_RECEIVED", "received DevP2P Ping");
                self.send_pong().await?;
                continue;
            }
            if code == PONG_MESSAGE_CODE {
                devp2p::decode_ping_or_pong_payload(payload).map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ACTIVE_SESSION_PONG")
                        .with_peer_client_id(self.peer.client_id.clone())
                })?;
                self.last_activity = Instant::now();
                tracing::debug!(stage = "DEVP2P_PONG_RECEIVED", "received DevP2P Pong");
                continue;
            }
            if code < ETH_MESSAGE_OFFSET {
                return Err(ProtocolError::new(
                    ProtocolErrorKind::Message,
                    anyhow::anyhow!("unexpected DevP2P message code {code} after eth Status"),
                )
                .with_stage("ACTIVE_SESSION_DECODE")
                .with_peer_client_id(self.peer.client_id.clone()));
            }
            self.last_activity = Instant::now();
            let message = eth_message::decode_message(&frame).map_err(|error| {
                ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_DECODE")
                    .with_peer_client_id(self.peer.client_id.clone())
            })?;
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

fn encode_local_status(
    status: &EthStatus,
    eth_version: u16,
    total_difficulty: &[u8],
) -> anyhow::Result<Vec<u8>> {
    match u32::from(eth_version) {
        ETH68_PROTOCOL_VERSION => encode_eth68_status_message(status, total_difficulty),
        ETH_PROTOCOL_VERSION => encode_status_message(status),
        other => anyhow::bail!("unsupported eth Status protocol version {other}"),
    }
}

fn decode_remote_status(message: &[u8], eth_version: u16) -> anyhow::Result<EthStatus> {
    match u32::from(eth_version) {
        ETH68_PROTOCOL_VERSION => decode_eth68_status_message(message).map(|(status, _)| status),
        ETH_PROTOCOL_VERSION => decode_status_message(message),
        other => anyhow::bail!("unsupported eth Status protocol version {other}"),
    }
}

fn negotiate_eth(hello: &Hello) -> anyhow::Result<u16> {
    let remote_version = hello
        .capabilities
        .iter()
        .filter(|capability| capability.name == "eth")
        .map(|capability| capability.version)
        .filter(|version| SUPPORTED_ETH_VERSIONS.contains(version))
        .max();
    remote_version.ok_or_else(|| {
        anyhow::anyhow!("no common eth capability version; client supports eth/68 and eth/69")
    })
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

    #[test]
    fn negotiates_highest_supported_eth_version() {
        let both = Hello {
            client_id: "geth".to_owned(),
            capabilities: vec![
                Capability {
                    name: "eth".to_owned(),
                    version: 68,
                },
                Capability {
                    name: "eth".to_owned(),
                    version: 69,
                },
            ],
            node_id: [0x11; 64],
        };
        assert_eq!(negotiate_eth(&both).unwrap(), 69);

        let eth68_only = Hello {
            client_id: "erigon".to_owned(),
            capabilities: vec![Capability {
                name: "eth".to_owned(),
                version: 68,
            }],
            node_id: [0x11; 64],
        };
        assert_eq!(negotiate_eth(&eth68_only).unwrap(), 68);

        let old_only = Hello {
            client_id: "old".to_owned(),
            capabilities: vec![Capability {
                name: "eth".to_owned(),
                version: 67,
            }],
            node_id: [0x11; 64],
        };
        assert!(negotiate_eth(&old_only).is_err());
    }
}
