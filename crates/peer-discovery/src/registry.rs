use crate::peer::Peer;
use std::collections::HashMap;
use std::collections::hash_map::Entry;

#[derive(Debug, Default)]
pub struct PeerRegistry {
    peers: HashMap<String, Peer>,
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, peer: Peer) -> bool {
        match self.peers.entry(peer.id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(peer);
                true
            }
            Entry::Occupied(_) => false,
        }
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Peer> {
        self.peers.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn duplicate_peer_is_ignored() {
        let mut registry = PeerRegistry::new();

        let make_peer = || Peer {
            id: "ab".repeat(64),
            ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10)),
            tcp_port: 30303,
            udp_port: 30303,
        };

        assert!(registry.insert(make_peer()));
        assert!(!registry.insert(make_peer()));
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn new_registry_is_empty() {
        let registry = PeerRegistry::new();

        assert!(registry.is_empty());
        assert_eq!(registry.len(), 0);
    }
}
