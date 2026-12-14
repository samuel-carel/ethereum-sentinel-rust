use peer_discovery::peer::Peer;
use peer_discovery::probe::measure_candidates;
use peer_discovery::renewal::RenewalManager;
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

fn make_peer(id: &str, listener: &TcpListener) -> Peer {
    let endpoint = listener.local_addr().unwrap();

    Peer {
        id: id.repeat(64),
        ip: endpoint.ip(),
        tcp_port: endpoint.port(),
        udp_port: endpoint.port(),
    }
}

#[tokio::test]
async fn complete_renewal_cycle() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let listener_c = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let a = make_peer("01", &listener_a);
    let b = make_peer("02", &listener_b);
    let c = make_peer("03", &listener_c);

    let now = Instant::now();
    let max_wait = Duration::from_secs(2);

    let mut manager = RenewalManager::new(Duration::from_secs(60));

    // Initial measurements.
    let measurements = measure_candidates(&[a.clone(), b.clone()], max_wait).await;

    for measurement in measurements {
        assert!(measurement.result.is_ok());
        manager.update_measurement(measurement);
    }

    let mut connected = HashSet::from([a.id.clone()]);

    // B is selected because A is already connected.
    let (peer, _) = manager.replacement(&connected, now).unwrap();

    assert_eq!(peer.id, b.id);
    println!("[OK] Peer B selected");

    // Simulate a reported session failure.
    manager.report_failure(&b.id, now);

    assert!(manager.replacement(&connected, now).is_none());
    println!("[OK] No replacement available");

    // Measure B again during its cooldown.
    for measurement in measure_candidates(std::slice::from_ref(&b), max_wait).await {
        assert!(measurement.result.is_ok());
        manager.update_measurement(measurement);
    }

    let during_cooldown = now + Duration::from_secs(30);

    assert!(manager.replacement(&connected, during_cooldown).is_none());
    println!("[OK] Peer B remains excluded");

    // Refill the pool with candidate C.
    for measurement in measure_candidates(std::slice::from_ref(&c), max_wait).await {
        assert!(measurement.result.is_ok());
        manager.update_measurement(measurement);
    }

    let (peer, _) = manager.replacement(&connected, during_cooldown).unwrap();

    assert_eq!(peer.id, c.id);
    println!("[OK] Peer C selected");

    // Simulate a successful session with C.
    connected.insert(c.id.clone());

    // B becomes eligible again after its cooldown.
    let after_cooldown = now + Duration::from_secs(60);

    let (peer, _) = manager.replacement(&connected, after_cooldown).unwrap();

    assert_eq!(peer.id, b.id);
    println!("[OK] Peer B eligible again");
}
