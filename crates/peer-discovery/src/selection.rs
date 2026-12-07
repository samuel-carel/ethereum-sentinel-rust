use crate::peer::Peer;
use crate::registry::PeerRegistry;

fn is_candidate(peer: &Peer) -> bool {
    peer.tcp_port != 0
        && !peer.ip.is_unspecified()
        && !peer.ip.is_loopback()
        && !peer.ip.is_multicast()
}

pub fn select_candidates(registry: &PeerRegistry, limit: usize) -> Vec<&Peer> {
    let mut candidates: Vec<&Peer> = registry.iter().filter(|peer| is_candidate(peer)).collect();

    candidates.sort_by(|a, b| a.id.cmp(&b.id));
    candidates.truncate(limit);

    candidates
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    #[test]
    fn invalid_candidates_are_filtered() {
        let mut registry = PeerRegistry::new();

        let entries = [
            ("a", "192.0.2.10", 30303),
            ("b", "127.0.0.1", 30303),
            ("c", "192.0.2.20", 0),
            ("d", "192.0.2.30", 30303),
        ];

        for (id, ip, port) in entries {
            registry.insert(Peer {
                id: id.repeat(128),
                ip: ip.parse::<IpAddr>().expect("Valid test IP"),
                tcp_port: port,
                udp_port: 30303,
            });
        }

        let candidates = select_candidates(&registry, 10);

        assert_eq!(candidates.len(), 2);

        let limited = select_candidates(&registry, 1);

        assert_eq!(limited.len(), 1);
    }
}
