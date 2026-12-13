use crate::peer::Peer;
use crate::registry::PeerRegistry;
use crate::selection::select_candidates;
use reth_discv4::DiscoveryUpdate;
use reth_discv4::{Discv4, Discv4Config, NodeRecord};
use secp256k1::{SecretKey, rand};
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

    println!("Configured {} bootnodes", config.bootstrap_nodes.len());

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

    println!("Listening for discovered peers...");

    while let Some(update) = updates.next().await {
        handle_update(update, bootnodes, registry);
    }

    Ok(())
}
fn handle_update(update: DiscoveryUpdate, bootnodes: &[Peer], registry: &mut PeerRegistry) {
    match update {
        DiscoveryUpdate::Added(record) | DiscoveryUpdate::DiscoveredAtCapacity(record) => {
            let is_bootnode = bootnodes
                .iter()
                .any(|peer| peer.id.parse().ok() == Some(record.id));

            if is_bootnode {
                return;
            }

            let peer = Peer {
                id: format!("{:x}", record.id),
                ip: record.address,
                tcp_port: record.tcp_port,
                udp_port: record.udp_port,
            };

            if registry.insert(peer) {
                println!("\n[NEW UNIQUE PEER]");
                println!("Node ID: {:?}", record.id);
                println!("IP: {}", record.address);
                println!("TCP port: {}", record.tcp_port);
                println!("UDP port: {}", record.udp_port);
                println!("Total unique peers: {}", registry.len());
            }
        }

        DiscoveryUpdate::Batch(updates) => {
            for update in updates {
                handle_update(update, bootnodes, registry);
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
