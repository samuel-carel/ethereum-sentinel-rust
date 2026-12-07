use peer_discovery::bootnodes::load_bootnodes;
use peer_discovery::discovery::{observe_peers, start_discovery};
use peer_discovery::registry::PeerRegistry;
use peer_discovery::selection::select_candidates;
use std::io;

#[tokio::main]
async fn main() -> io::Result<()> {
    let peers = load_bootnodes(concat!(env!("CARGO_MANIFEST_DIR"), "/config/bootnodes.txt"))?;
    let mut registry = PeerRegistry::new();

    println!("Loaded {} bootnodes", peers.len());

    let discovery = start_discovery(&peers).await?;

    println!("Discovery service started");
    println!("UDP socket: {}", discovery.local_addr());
    println!("Press Ctrl+C to stop");

    let result = tokio::select! {
        result = observe_peers(
            &discovery,
            &peers,
            &mut registry
        ) => result,
        result = tokio::signal::ctrl_c() => result,
    };

    discovery.terminate();

    println!("\nTotal unique peers: {}", registry.len());

    let candidates = select_candidates(&registry, 5);

    println!("\nSelected {} candidates:", candidates.len());

    for peer in candidates {
        println!("{} - {}:{}", peer.id, peer.ip, peer.tcp_port);
    }

    result
}
