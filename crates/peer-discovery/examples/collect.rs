use peer_discovery::bootnodes::load_bootnodes;
use peer_discovery::discovery::discover_candidates;
use std::io;
use std::time::Duration;

#[tokio::main]
async fn main() -> io::Result<()> {
    let bootnodes = load_bootnodes(concat!(env!("CARGO_MANIFEST_DIR"), "/config/bootnodes.txt"))?;

    let candidates = discover_candidates(&bootnodes, Duration::from_secs(30), 5).await?;

    println!("\nSelected {} candidates:", candidates.len());

    for peer in candidates {
        match peer.connection_target() {
            Ok((endpoint, _)) => {
                println!("{} - {}", peer.id, endpoint);
            }
            Err(error) => {
                eprintln!("Invalid candidate: {error}");
            }
        }
    }

    Ok(())
}
