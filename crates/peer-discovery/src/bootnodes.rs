use crate::peer::Peer;
use std::fs;
use std::io;

pub fn load_bootnodes(path: &str) -> io::Result<Vec<Peer>> {
    let content = fs::read_to_string(path)?;
    let mut peers = Vec::new();

    for (index, line) in content.lines().enumerate() {
        let line = line.trim();

        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        match Peer::from_enode(line) {
            Ok(peer) => peers.push(peer),
            Err(error) => {
                eprintln!("Invalid bootnode at line {}: {}", index + 1, error);
            }
        }
    }

    Ok(peers)
}
