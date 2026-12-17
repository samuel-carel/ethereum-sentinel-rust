use crate::peer::Peer;
use crate::probe::PeerMeasurement;
use crate::selection::rank_reachable;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// Temporarily excludes peers after a reported failure.
#[derive(Debug)]
pub struct FailureCooldown {
    failed_at: HashMap<String, Instant>,
    retry_after: Duration,
}

impl FailureCooldown {
    pub fn new(retry_after: Duration) -> Self {
        Self {
            failed_at: HashMap::new(),
            retry_after,
        }
    }

    pub fn mark_failed(&mut self, peer_id: &str, now: Instant) {
        self.failed_at.insert(peer_id.to_string(), now);
    }

    pub fn active_exclusions(&mut self, now: Instant) -> HashSet<String> {
        self.failed_at
            .retain(|_, failed_at| now.saturating_duration_since(*failed_at) < self.retry_after);

        self.failed_at.keys().cloned().collect()
    }
}

/// Selects a replacement among reachable candidates.
pub fn select_replacement<'a>(
    measurements: &'a [PeerMeasurement],
    connected: &HashSet<String>,
    excluded: &HashSet<String>,
) -> Option<(&'a Peer, Duration)> {
    rank_reachable(measurements, measurements.len())
        .into_iter()
        .find(|(peer, _)| !connected.contains(&peer.id) && !excluded.contains(&peer.id))
}

/// Stores the latest measurements of replacement candidates.
#[derive(Debug, Default)]
pub struct CandidatePool {
    measurements: Vec<PeerMeasurement>,
}

impl CandidatePool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, measurement: PeerMeasurement) {
        if let Some(existing) = self
            .measurements
            .iter_mut()
            .find(|existing| existing.peer.id == measurement.peer.id)
        {
            *existing = measurement;
        } else {
            self.measurements.push(measurement);
        }
    }

    pub fn replacement(
        &self,
        connected: &HashSet<String>,
        excluded: &HashSet<String>,
    ) -> Option<(&Peer, Duration)> {
        select_replacement(&self.measurements, connected, excluded)
    }

    pub fn len(&self) -> usize {
        self.measurements.len()
    }

    pub fn is_empty(&self) -> bool {
        self.measurements.is_empty()
    }

    pub fn remove(&mut self, peer_id: &str) {
        self.measurements
            .retain(|measurement| measurement.peer.id != peer_id);
    }
}

/// Coordinates replacement candidates and temporary exclusions.
#[derive(Debug)]
pub struct RenewalManager {
    pool: CandidatePool,
    cooldown: FailureCooldown,
}

impl RenewalManager {
    pub fn new(retry_after: Duration) -> Self {
        Self {
            pool: CandidatePool::new(),
            cooldown: FailureCooldown::new(retry_after),
        }
    }

    pub fn update_measurement(&mut self, measurement: PeerMeasurement) {
        self.pool.update(measurement);
    }

    pub fn report_failure(&mut self, peer_id: &str, now: Instant) {
        self.cooldown.mark_failed(peer_id, now);
        self.pool.remove(peer_id);
    }

    pub fn replacement(
        &mut self,
        connected: &HashSet<String>,
        now: Instant,
    ) -> Option<(Peer, Duration)> {
        let excluded = self.cooldown.active_exclusions(now);

        self.pool
            .replacement(connected, &excluded)
            .map(|(peer, duration)| (peer.clone(), duration))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measurement(id: &str, millis: u64) -> PeerMeasurement {
        PeerMeasurement {
            peer: Peer {
                id: id.to_string(),
                ip: "192.0.2.10".parse().unwrap(),
                tcp_port: 30303,
                udp_port: 30303,
            },
            result: Ok(Duration::from_millis(millis)),
        }
    }

    #[test]
    fn selects_best_available_replacement() {
        let measurements = vec![
            measurement("a", 10),
            measurement("b", 20),
            measurement("c", 30),
            measurement("d", 40),
        ];

        let connected = HashSet::from(["a".to_string()]);
        let excluded = HashSet::from(["b".to_string()]);

        let (peer, duration) = select_replacement(&measurements, &connected, &excluded).unwrap();

        assert_eq!(peer.id, "c");
        assert_eq!(duration, Duration::from_millis(30));
    }

    #[test]
    fn returns_none_when_no_replacement_exists() {
        let measurements = vec![measurement("a", 10), measurement("b", 20)];

        let connected = HashSet::from(["a".to_string()]);
        let excluded = HashSet::from(["b".to_string()]);

        assert!(select_replacement(&measurements, &connected, &excluded,).is_none());
    }

    #[test]
    fn new_failure_restarts_cooldown() {
        let now = Instant::now();

        let mut cooldown = FailureCooldown::new(Duration::from_secs(60));

        cooldown.mark_failed("a", now);

        cooldown.mark_failed("a", now + Duration::from_secs(40));

        let excluded = cooldown.active_exclusions(now + Duration::from_secs(70));

        assert!(excluded.contains("a"));
    }

    #[test]
    fn excludes_recently_failed_peer() {
        let now = Instant::now();

        let mut cooldown = FailureCooldown::new(Duration::from_secs(60));

        cooldown.mark_failed("a", now);

        let excluded = cooldown.active_exclusions(now + Duration::from_secs(30));

        assert!(excluded.contains("a"));
    }

    #[test]
    fn restores_peer_eligibility_after_cooldown() {
        let now = Instant::now();

        let mut cooldown = FailureCooldown::new(Duration::from_secs(60));

        cooldown.mark_failed("a", now);

        let excluded = cooldown.active_exclusions(now + Duration::from_secs(60));

        assert!(!excluded.contains("a"));
    }

    #[test]
    fn pool_updates_existing_candidate() {
        let mut pool = CandidatePool::new();

        pool.update(measurement("a", 20));
        pool.update(measurement("a", 80));

        assert_eq!(pool.len(), 1);

        let (_, duration) = pool.replacement(&HashSet::new(), &HashSet::new()).unwrap();

        assert_eq!(duration, Duration::from_millis(80));
    }

    #[test]
    fn pool_replaces_success_with_failure() {
        let mut pool = CandidatePool::new();

        pool.update(measurement("a", 20));

        let mut failed = measurement("a", 20);

        failed.result = Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "Connection timed out",
        ));

        pool.update(failed);

        assert_eq!(pool.len(), 1);

        assert!(pool.replacement(&HashSet::new(), &HashSet::new()).is_none());
    }

    #[test]
    fn pool_respects_connected_and_excluded_peers() {
        let mut pool = CandidatePool::new();

        assert!(pool.is_empty());

        pool.update(measurement("a", 10));
        pool.update(measurement("b", 20));
        pool.update(measurement("c", 30));

        let connected = HashSet::from(["a".to_string()]);
        let excluded = HashSet::from(["b".to_string()]);

        let (peer, _) = pool.replacement(&connected, &excluded).unwrap();

        assert_eq!(peer.id, "c");
    }

    #[test]
    fn manager_replaces_failed_peer() {
        let now = Instant::now();

        let mut manager = RenewalManager::new(Duration::from_secs(60));

        manager.update_measurement(measurement("a", 10));
        manager.update_measurement(measurement("b", 20));
        manager.update_measurement(measurement("c", 30));

        let connected = HashSet::from(["a".to_string()]);

        let (peer, _) = manager.replacement(&connected, now).unwrap();

        assert_eq!(peer.id, "b");

        manager.report_failure("b", now);

        let (peer, _) = manager.replacement(&connected, now).unwrap();

        assert_eq!(peer.id, "c");
    }

    #[test]
    fn manager_requires_fresh_measurement_after_failure() {
        let now = Instant::now();

        let mut manager = RenewalManager::new(Duration::from_secs(60));

        let connected = HashSet::new();

        manager.update_measurement(measurement("a", 10));
        manager.report_failure("a", now);

        assert!(
            manager
                .replacement(&connected, now + Duration::from_secs(60),)
                .is_none()
        );

        manager.update_measurement(measurement("a", 25));

        let (peer, duration) = manager
            .replacement(&connected, now + Duration::from_secs(60))
            .unwrap();

        assert_eq!(peer.id, "a");
        assert_eq!(duration, Duration::from_millis(25));
    }
}
