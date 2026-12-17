use crate::peer::Peer;
use crate::registry::PeerRegistry;
use crate::selection::select_candidates;
use reth_discv4::DiscoveryUpdate;
use reth_discv4::{Discv4, Discv4Config, NodeRecord};
use reth_network_peers::PeerId;
use secp256k1::{SecretKey, rand};
use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::timeout;
use tokio_stream::StreamExt;

pub async fn start_discovery(peers: &[Peer]) -> io::Result<Discv4> {
    let secret_key = SecretKey::new(&mut rand::thread_rng());

    let local_address = SocketAddr::from(([0, 0, 0, 0], 0));

    let local_record = NodeRecord::from_secret_key(local_address, &secret_key).with_tcp_port(0);

    let mut config = Discv4Config::default();

    for peer in peers {
        let id = peer.id.parse().map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Invalid peer ID: {error}"),
            )
        })?;

        let record = NodeRecord {
            id,
            address: peer.ip,
            tcp_port: peer.tcp_port,
            udp_port: peer.udp_port,
        };

        config.bootstrap_nodes.insert(record);
    }

    tracing::debug!(
        bootnodes = config.bootstrap_nodes.len(),
        "configured discv4 bootnodes"
    );

    let discovery = Discv4::spawn(local_address, local_record, secret_key, config).await?;

    Ok(discovery)
}
pub async fn observe_peers(
    discovery: &Discv4,
    bootnodes: &[Peer],
    registry: &mut PeerRegistry,
) -> io::Result<()> {
    let mut updates = discovery
        .update_stream()
        .await
        .map_err(|error| io::Error::other(error.to_string()))?;

    let bootnode_ids = bootnode_node_ids(bootnodes);

    tracing::debug!("listening for discovered peers");

    while let Some(update) = updates.next().await {
        handle_update(update, &bootnode_ids, registry);
    }

    Ok(())
}

/// Returns the TCP endpoint and node ID to dial for a discovered record, or `None`
/// when the record is a bootnode or advertises an unusable address or port.
pub fn dialable_endpoint(
    record: &NodeRecord,
    bootnode_ids: &HashSet<[u8; 64]>,
) -> Option<(SocketAddr, [u8; 64])> {
    if record.tcp_port == 0
        || record.address.is_unspecified()
        || record.address.is_loopback()
        || record.address.is_multicast()
        || bootnode_ids.contains(&record.id.0)
    {
        return None;
    }

    Some((
        SocketAddr::new(record.address, record.tcp_port),
        record.id.0,
    ))
}

fn bootnode_node_ids(bootnodes: &[Peer]) -> HashSet<[u8; 64]> {
    bootnodes
        .iter()
        .filter_map(|peer| peer.id.parse::<PeerId>().ok())
        .map(|id| id.0)
        .collect()
}

fn handle_update(
    update: DiscoveryUpdate,
    bootnode_ids: &HashSet<[u8; 64]>,
    registry: &mut PeerRegistry,
) {
    match update {
        DiscoveryUpdate::Added(record) | DiscoveryUpdate::DiscoveredAtCapacity(record) => {
            if dialable_endpoint(&record, bootnode_ids).is_none() {
                return;
            }

            let peer = Peer {
                id: format!("{:x}", record.id),
                ip: record.address,
                tcp_port: record.tcp_port,
                udp_port: record.udp_port,
            };

            if registry.insert(peer) {
                tracing::debug!(
                    node_id = %format!("{:x}", record.id),
                    ip = %record.address,
                    tcp_port = record.tcp_port,
                    total_unique = registry.len(),
                    "discovered new unique peer"
                );
            }
        }

        DiscoveryUpdate::Batch(updates) => {
            for update in updates {
                handle_update(update, bootnode_ids, registry);
            }
        }

        _ => {}
    }
}

/// Discovers peers for a limited duration and returns selected candidates.
pub async fn discover_candidates(
    bootnodes: &[Peer],
    duration: Duration,
    limit: usize,
) -> io::Result<Vec<Peer>> {
    let discovery = start_discovery(bootnodes).await?;
    let mut registry = PeerRegistry::new();

    let result = timeout(
        duration,
        observe_peers(&discovery, bootnodes, &mut registry),
    )
    .await;

    discovery.terminate();

    if let Ok(result) = result {
        result?;
    }

    let candidates = select_candidates(&registry, limit)
        .into_iter()
        .cloned()
        .collect();

    Ok(candidates)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    const PUBLIC_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8));

    fn record(id_byte: u8, address: IpAddr, tcp_port: u16) -> NodeRecord {
        NodeRecord {
            id: PeerId::repeat_byte(id_byte),
            address,
            tcp_port,
            udp_port: tcp_port,
        }
    }

    #[test]
    fn dialable_endpoint_accepts_public_record() {
        let endpoint = dialable_endpoint(&record(7, PUBLIC_IP, 30303), &HashSet::new());

        assert_eq!(
            endpoint,
            Some((SocketAddr::new(PUBLIC_IP, 30303), [7u8; 64]))
        );
    }

    #[test]
    fn dialable_endpoint_rejects_unusable_records() {
        let unusable = [
            record(7, PUBLIC_IP, 0),
            record(7, IpAddr::V4(Ipv4Addr::UNSPECIFIED), 30303),
            record(7, IpAddr::V4(Ipv4Addr::LOCALHOST), 30303),
            record(7, IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 30303),
        ];

        for record in unusable {
            assert_eq!(dialable_endpoint(&record, &HashSet::new()), None);
        }
    }

    #[test]
    fn dialable_endpoint_rejects_bootnodes() {
        let bootnode_ids = HashSet::from([[7u8; 64]]);

        assert_eq!(
            dialable_endpoint(&record(7, PUBLIC_IP, 30303), &bootnode_ids),
            None
        );
        assert!(dialable_endpoint(&record(8, PUBLIC_IP, 30303), &bootnode_ids).is_some());
    }

    #[test]
    fn bootnode_node_ids_parses_hex_identities() {
        let bootnode = Peer {
            id: "07".repeat(64),
            ip: PUBLIC_IP,
            tcp_port: 30303,
            udp_port: 30303,
        };

        assert_eq!(bootnode_node_ids(&[bootnode]), HashSet::from([[7u8; 64]]));
    }

    #[test]
    fn handle_update_skips_unusable_and_bootnode_records() {
        let bootnode_ids = HashSet::from([[7u8; 64]]);
        let mut registry = PeerRegistry::new();

        handle_update(
            DiscoveryUpdate::Added(record(7, PUBLIC_IP, 30303)),
            &bootnode_ids,
            &mut registry,
        );
        handle_update(
            DiscoveryUpdate::Added(record(8, PUBLIC_IP, 0)),
            &bootnode_ids,
            &mut registry,
        );
        handle_update(
            DiscoveryUpdate::Added(record(9, PUBLIC_IP, 30303)),
            &bootnode_ids,
            &mut registry,
        );

        assert_eq!(registry.len(), 1);
    }
}
