use crate::peer::Peer;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::timeout;

#[derive(Debug)]
pub struct PeerMeasurement {
    pub peer: Peer,
    pub result: io::Result<Duration>,
}

/// Measures the time needed to establish a TCP connection.
pub async fn probe_tcp(endpoint: SocketAddr, max_wait: Duration) -> io::Result<Duration> {
    if endpoint.port() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Invalid TCP port",
        ));
    }

    let start = Instant::now();

    match timeout(max_wait, TcpStream::connect(endpoint)).await {
        Ok(Ok(stream)) => {
            let elapsed = start.elapsed();
            drop(stream);
            Ok(elapsed)
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "TCP connection timed out",
        )),
    }
}

/// Measures TCP connection times for previously approved peers.
///
/// The caller must ensure that the endpoints are appropriate
/// and authorized for connection testing.
pub async fn measure_candidates(candidates: &[Peer], max_wait: Duration) -> Vec<PeerMeasurement> {
    let mut measurements = Vec::with_capacity(candidates.len());

    for peer in candidates {
        let result = match peer.connection_target() {
            Ok((endpoint, _)) => probe_tcp(endpoint, max_wait).await,
            Err(error) => Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
        };

        measurements.push(PeerMeasurement {
            peer: peer.clone(),
            result,
        });
    }

    measurements
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn connects_to_local_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

        let endpoint = listener.local_addr().unwrap();

        let result = probe_tcp(endpoint, Duration::from_secs(2)).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn rejects_zero_port() {
        let endpoint = "127.0.0.1:0".parse().unwrap();

        let error = probe_tcp(endpoint, Duration::from_secs(2))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn measures_and_ranks_candidates() {
        use crate::selection::rank_reachable;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

        let endpoint = listener.local_addr().unwrap();

        let reachable = Peer {
            id: concat!(
                "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
                "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
            )
            .to_string(),
            ip: endpoint.ip(),
            tcp_port: endpoint.port(),
            udp_port: 30303,
        };

        let mut invalid = reachable.clone();
        invalid.tcp_port = 0;

        let candidates = vec![invalid, reachable];

        let measurements = measure_candidates(&candidates, Duration::from_secs(2)).await;

        assert_eq!(measurements.len(), 2);
        assert!(measurements[0].result.is_err());
        assert!(measurements[1].result.is_ok());

        let ranked = rank_reachable(&measurements, 5);

        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].0.tcp_port, endpoint.port());
    }
}
