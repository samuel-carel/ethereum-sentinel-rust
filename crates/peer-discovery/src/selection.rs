use crate::peer::Peer;
use crate::probe::PeerMeasurement;
use crate::registry::PeerRegistry;
use secp256k1::PublicKey;
use std::net::IpAddr;
use std::time::Duration;

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();

            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || matches!(
                    (a, b, c),
                    (0 | 224..=255, _, _)
                        | (100, 64..=127, _)
                        | (192, 0, 0)
                        | (192, 88, 99)
                        | (198, 18..=19, _)
                ))
        }
        IpAddr::V6(ip) => {
            let [a, b, ..] = ip.segments();

            (0x2000..=0x3fff).contains(&a)
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, 0..=0x0fff)
                )
        }
    }
}

fn is_candidate(peer: &Peer) -> bool {
    if !is_public_ip(peer.ip) {
        return false;
    }

    let Ok((_, node_id)) = peer.connection_target() else {
        return false;
    };

    let mut public_key = [0u8; 65];
    public_key[0] = 0x04;
    public_key[1..].copy_from_slice(&node_id);

    PublicKey::from_slice(&public_key).is_ok()
}

pub fn select_candidates(registry: &PeerRegistry, limit: usize) -> Vec<&Peer> {
    let mut candidates: Vec<&Peer> = registry.iter().filter(|peer| is_candidate(peer)).collect();

    candidates.sort_by(|a, b| a.id.cmp(&b.id));
    candidates.truncate(limit);

    candidates
}

/// Ranks reachable peers by TCP connection time.
pub fn rank_reachable(measurements: &[PeerMeasurement], limit: usize) -> Vec<(&Peer, Duration)> {
    let mut ranked: Vec<(&Peer, Duration)> = measurements
        .iter()
        .filter_map(|measurement| {
            measurement
                .result
                .as_ref()
                .ok()
                .map(|duration| (&measurement.peer, *duration))
        })
        .collect();

    ranked.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.id.cmp(&b.0.id)));

    ranked.truncate(limit);

    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_ID: &str = concat!(
        "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
        "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
    );

    fn make_peer(id: &str, ip: &str, tcp_port: u16) -> Peer {
        Peer {
            id: id.to_string(),
            ip: ip.parse().expect("Valid test IP"),
            tcp_port,
            udp_port: 30303,
        }
    }

    #[test]
    fn rejects_non_public_addresses() {
        let invalid_ips = [
            "0.0.0.0",
            "127.0.0.1",
            "192.168.1.10",
            "10.0.0.1",
            "172.16.0.1",
            "169.254.1.1",
            "100.64.0.1",
            "192.0.2.10",
            "224.0.0.1",
            "255.255.255.255",
            "::1",
            "fc00::1",
            "fe80::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
        ];

        for ip in invalid_ips {
            let peer = make_peer(VALID_ID, ip, 30303);
            assert!(!is_candidate(&peer), "Accepted invalid IP: {ip}");
        }
    }

    #[test]
    fn accepts_public_addresses() {
        let addresses = ["8.8.8.8", "2606:4700::1111"];

        for ip in addresses {
            let peer = make_peer(VALID_ID, ip, 30303);
            assert!(is_candidate(&peer));
        }
    }

    #[test]
    fn rejects_invalid_identity_and_port() {
        let invalid_id = make_peer(&"00".repeat(64), "8.8.8.8", 30303);

        let invalid_port = make_peer(VALID_ID, "8.8.8.8", 0);

        assert!(!is_candidate(&invalid_id));
        assert!(!is_candidate(&invalid_port));
    }

    #[test]
    fn selection_filters_and_respects_limit() {
        let mut registry = PeerRegistry::new();

        registry.insert(make_peer(VALID_ID, "8.8.8.8", 30303));

        registry.insert(make_peer(&"00".repeat(64), "8.8.4.4", 30303));

        assert_eq!(select_candidates(&registry, 10).len(), 1);
        assert_eq!(select_candidates(&registry, 1).len(), 1);
        assert!(select_candidates(&registry, 0).is_empty());
    }

    #[test]
    fn ranks_reachable_peers_by_connection_time() {
        let measurements = vec![
            PeerMeasurement {
                peer: make_peer("a", "8.8.8.8", 30303),
                result: Ok(Duration::from_millis(150)),
            },
            PeerMeasurement {
                peer: make_peer("b", "8.8.8.8", 30303),
                result: Ok(Duration::from_millis(20)),
            },
            PeerMeasurement {
                peer: make_peer("c", "8.8.8.8", 30303),
                result: Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Connection timed out",
                )),
            },
            PeerMeasurement {
                peer: make_peer("d", "8.8.8.8", 30303),
                result: Ok(Duration::from_millis(50)),
            },
        ];

        let ranked = rank_reachable(&measurements, 10);

        assert_eq!(ranked.len(), 3);
        assert_eq!(ranked[0].0.id, "b");
        assert_eq!(ranked[1].0.id, "d");
        assert_eq!(ranked[2].0.id, "a");

        assert_eq!(rank_reachable(&measurements, 2).len(), 2);

        assert!(rank_reachable(&measurements, 0).is_empty());
    }
}
