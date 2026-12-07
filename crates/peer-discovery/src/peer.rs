use std::net::{IpAddr, SocketAddr};

#[derive(Debug)]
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
}
