use std::net::{IpAddr, SocketAddr};

#[derive(Debug, Clone)]
pub struct Peer {
    pub id: String,
    pub ip: IpAddr,
    pub tcp_port: u16,
    pub udp_port: u16,
}

impl Peer {
    pub fn from_enode(enode: &str) -> Result<Self, String> {
        let address = enode
            .strip_prefix("enode://")
            .ok_or("Invalid enode prefix")?;

        let (id, address) = address
            .split_once('@')
            .ok_or("Missing node ID or address")?;

        if id.len() != 128 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("Invalid node ID".to_string());
        }

        let (endpoint, query) = match address.split_once('?') {
            Some((endpoint, query)) => (endpoint, Some(query)),
            None => (address, None),
        };

        let socket: SocketAddr = endpoint.parse().map_err(|_| "Invalid socket address")?;

        let tcp_port = socket.port();

        let udp_port = match query {
            Some(query) => query
                .strip_prefix("discport=")
                .ok_or("Invalid discovery parameter")?
                .parse::<u16>()
                .map_err(|_| "Invalid UDP port")?,
            None => tcp_port,
        };

        Ok(Self {
            id: id.to_ascii_lowercase(),
            ip: socket.ip(),
            tcp_port,
            udp_port,
        })
    }

    pub fn connection_target(&self) -> Result<(SocketAddr, [u8; 64]), String> {
        if self.tcp_port == 0 {
            return Err("Invalid TCP port".to_string());
        }

        let endpoint = SocketAddr::new(self.ip, self.tcp_port);

        let node_id: [u8; 64] = hex::decode(&self.id)
            .map_err(|error| format!("Invalid node ID: {error}"))?
            .try_into()
            .map_err(|id: Vec<u8>| format!("Expected 64 bytes, got {}", id.len()))?;

        Ok((endpoint, node_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_peer_to_connection_target() {
        let peer = Peer {
            id: "ab".repeat(64),
            ip: "192.0.2.10".parse().unwrap(),
            tcp_port: 30303,
            udp_port: 30304,
        };

        let (endpoint, node_id) = peer.connection_target().unwrap();

        assert_eq!(endpoint.to_string(), "192.0.2.10:30303");
        assert_eq!(node_id, [0xab; 64]);
    }

    #[test]
    fn rejects_invalid_node_id() {
        let peer = Peer {
            id: "invalid".to_string(),
            ip: "192.0.2.10".parse().unwrap(),
            tcp_port: 30303,
            udp_port: 30303,
        };

        assert!(peer.connection_target().is_err());
    }

    #[test]
    fn rejects_zero_tcp_port() {
        let peer = Peer {
            id: "ab".repeat(64),
            ip: "192.0.2.10".parse().unwrap(),
            tcp_port: 0,
            udp_port: 30303,
        };

        assert!(peer.connection_target().is_err());
    }
}
