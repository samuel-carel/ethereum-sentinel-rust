use peer_discovery::peer::Peer;
use peer_discovery::probe::measure_candidates;
use peer_discovery::selection::rank_reachable;
use std::io;
use std::time::Duration;

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut candidates = Vec::new();

    for enode in std::env::args().skip(1) {
        let peer = Peer::from_enode(&enode)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        candidates.push(peer);
    }

    if candidates.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Provide authorized peer enodes",
        ));
    }

    let measurements = measure_candidates(&candidates, Duration::from_secs(2)).await;

    println!("\n--- MEASUREMENT RESULTS ---");

    for measurement in &measurements {
        let peer = &measurement.peer;

        match &measurement.result {
            Ok(duration) => println!(
                "[REACHABLE] {}:{} - {:.2} ms",
                peer.ip,
                peer.tcp_port,
                duration.as_secs_f64() * 1000.0
            ),
            Err(error) => println!("[REJECTED] {}:{} - {}", peer.ip, peer.tcp_port, error),
        }
    }

    let ranked = rank_reachable(&measurements, candidates.len());

    println!("\n--- FINAL RANKING ---");

    for (index, (peer, duration)) in ranked.iter().enumerate() {
        println!(
            "{}. {}:{} - {:.2} ms",
            index + 1,
            peer.ip,
            peer.tcp_port,
            duration.as_secs_f64() * 1000.0
        );
    }

    println!("\nCandidates tested: {}", candidates.len());
    println!("Reachable: {}", ranked.len());
    println!("Rejected: {}", candidates.len() - ranked.len());

    Ok(())
}
