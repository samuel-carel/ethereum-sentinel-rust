use crate::hash::{BLOB_TX_TYPE, transaction_hash, transaction_type};
use crate::known::KnownSet;
use crate::record::{ReceptionKind, ReceptionRecord};
use crate::seen::{SeenCache, SeenEntry};
use ethereum_protocol::{
    ETH69_MAX_TRANSACTION_HASHES, ETH69_MAX_TRANSACTIONS, EthMessage, Transaction,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A peer is identified by its 64-byte secp256k1 node ID.
pub type PeerId = [u8; 64];

/// Minimum interval between two sweeps of timed-out fetch requests.
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// Tuning knobs for the pipeline. Defaults follow Geth v1.17 where Geth has an
/// equivalent constant.
#[derive(Clone, Debug)]
pub struct PipelineConfig {
    /// Maximum number of hashes remembered for deduplication.
    pub seen_capacity: usize,
    /// How long a hash is remembered after it was first seen.
    pub seen_ttl: Duration,
    /// Per-peer memory of hashes the peer already knows (Geth: 32,768).
    pub known_per_peer: usize,
    /// Request bodies of announced transactions with `GetPooledTransactions`.
    pub fetch_enabled: bool,
    /// Hashes per `GetPooledTransactions` request (Geth: 256).
    pub max_hashes_per_request: usize,
    /// Announced bytes per `GetPooledTransactions` request (Geth: 128 KiB).
    pub max_bytes_per_request: u64,
    /// After this delay without answer, a hash may be requested from another peer.
    pub fetch_timeout: Duration,
    /// Schedule new transactions for relay to other peers.
    pub relay_enabled: bool,
    /// Larger transactions are only announced, never pushed in full (Geth: 4 KiB).
    pub max_broadcast_size: usize,
    /// Soft byte limit of a `PooledTransactions` answer (Geth: 2 MiB).
    pub max_response_bytes: usize,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            seen_capacity: 200_000,
            seen_ttl: Duration::from_secs(3600),
            known_per_peer: 32_768,
            fetch_enabled: true,
            max_hashes_per_request: 256,
            max_bytes_per_request: 128 * 1024,
            fetch_timeout: Duration::from_secs(5),
            relay_enabled: true,
            max_broadcast_size: 4096,
            max_response_bytes: 2 * 1024 * 1024,
        }
    }
}

/// Counters describing everything the pipeline did since it was created.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TxStats {
    /// `NewPooledTransactionHashes` messages received.
    pub announcement_messages: u64,
    /// Hashes contained in those announcements, duplicates included.
    pub hashes_announced: u64,
    /// Announced hashes that were already known.
    pub duplicate_announcements: u64,
    /// Distinct transaction hashes observed for the first time (any path).
    pub unique_transactions: u64,
    /// `Transactions` and `PooledTransactions` messages received.
    pub body_messages: u64,
    /// Full transaction bodies received, duplicates included.
    pub bodies_received: u64,
    /// Bodies received for a hash whose body we already had.
    pub duplicate_bodies: u64,
    /// `GetPooledTransactions` requests sent.
    pub fetch_requests: u64,
    /// Hashes requested in those requests.
    pub hashes_requested: u64,
    /// Requested hashes the peer did not deliver (missing from answer or timed out).
    pub hashes_not_delivered: u64,
    /// `PooledTransactions` answers that matched no request of ours.
    pub unsolicited_responses: u64,
    /// `GetPooledTransactions` requests from peers that we answered.
    pub requests_served: u64,
    /// Transaction bodies sent in those answers.
    pub bodies_served: u64,
    /// Full bodies scheduled for relay (one per transaction per target peer).
    pub relayed_bodies: u64,
    /// Hashes scheduled for announcement relay (one per hash per target peer).
    pub relayed_announcements: u64,
    /// Entries dropped from the deduplication cache.
    pub evicted: u64,
    /// Entries currently in the deduplication cache.
    pub cached: u64,
}

impl TxStats {
    /// Share of announced hashes we already knew, between 0 and 1.
    pub fn announcement_duplicate_ratio(&self) -> f64 {
        if self.hashes_announced == 0 {
            0.0
        } else {
            self.duplicate_announcements as f64 / self.hashes_announced as f64
        }
    }
}

/// What the caller must do after feeding a message to the pipeline.
#[derive(Debug, Default)]
pub struct Actions {
    /// Messages to send back to the peer that sent the message (fetch requests,
    /// answers to its requests).
    pub to_sender: Vec<EthMessage>,
    /// Messages to send to other connected peers (relay).
    pub relay: Vec<(PeerId, EthMessage)>,
    /// Observations to write to the measurement log.
    pub records: Vec<ReceptionRecord>,
}

struct PeerState {
    known: KnownSet,
}

struct PendingRequest {
    peer: PeerId,
    hashes: Vec<[u8; 32]>,
    sent_at: Instant,
}

/// Per-target relay work accumulated while processing one incoming message.
#[derive(Default)]
struct RelayBatch {
    bodies: Vec<Transaction>,
    types: Vec<u8>,
    sizes: Vec<u32>,
    hashes: Vec<[u8; 32]>,
}

/// The transaction reception, deduplication and relay state machine.
pub struct TxPipeline {
    config: PipelineConfig,
    seen: SeenCache,
    peers: BTreeMap<PeerId, PeerState>,
    requests: HashMap<u64, PendingRequest>,
    in_flight: HashMap<[u8; 32], u64>,
    next_request_id: u64,
    last_sweep: Option<Instant>,
    stats: TxStats,
}

impl TxPipeline {
    pub fn new(config: PipelineConfig) -> Self {
        Self {
            seen: SeenCache::new(config.seen_capacity, config.seen_ttl),
            config,
            peers: BTreeMap::new(),
            requests: HashMap::new(),
            in_flight: HashMap::new(),
            next_request_id: 1,
            last_sweep: None,
            stats: TxStats::default(),
        }
    }

    pub fn config(&self) -> &PipelineConfig {
        &self.config
    }

    /// Registers a connected peer as a relay target. Idempotent.
    pub fn add_peer(&mut self, peer: PeerId) {
        let capacity = self.config.known_per_peer;
        self.peers.entry(peer).or_insert_with(|| PeerState {
            known: KnownSet::new(capacity),
        });
    }

    /// Forgets a disconnected peer and cancels the requests sent to it, so the
    /// hashes can be fetched from another peer.
    pub fn remove_peer(&mut self, peer: &PeerId) {
        self.peers.remove(peer);
        let cancelled: Vec<u64> = self
            .requests
            .iter()
            .filter(|(_, request)| &request.peer == peer)
            .map(|(id, _)| *id)
            .collect();
        for id in cancelled {
            self.cancel_request(id);
        }
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Returns `true` if this peer is known to have the transaction.
    pub fn peer_knows(&self, peer: &PeerId, hash: &[u8; 32]) -> bool {
        self.peers
            .get(peer)
            .is_some_and(|state| state.known.contains(hash))
    }

    pub fn seen(&self) -> &SeenCache {
        &self.seen
    }

    pub fn stats(&self) -> TxStats {
        let mut stats = self.stats.clone();
        stats.evicted = self.seen.evicted();
        stats.cached = self.seen.len() as u64;
        stats
    }

    /// Drops expired cache entries and timed-out fetch requests. Called
    /// automatically by [`on_message`](Self::on_message); call it from a timer
    /// as well when traffic is low.
    pub fn expire(&mut self, now: Instant) {
        self.seen.expire(now);
        let timeout = self.config.fetch_timeout;
        let timed_out: Vec<u64> = self
            .requests
            .iter()
            .filter(|(_, request)| now.saturating_duration_since(request.sent_at) >= timeout)
            .map(|(id, _)| *id)
            .collect();
        for id in timed_out {
            self.cancel_request(id);
        }
        self.last_sweep = Some(now);
    }

    /// Processes one eth/69 message received from `peer`.
    ///
    /// `now` drives the internal timers; `wall_time_us` is the reception
    /// timestamp written to the records (see [`crate::unix_time_micros`]).
    pub fn on_message(
        &mut self,
        peer: PeerId,
        message: &EthMessage,
        now: Instant,
        wall_time_us: u64,
    ) -> Actions {
        if self
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= SWEEP_INTERVAL)
        {
            self.expire(now);
        }
        self.add_peer(peer);

        let mut actions = Actions::default();
        match message {
            EthMessage::NewPooledTransactionHashes {
                types,
                sizes,
                hashes,
            } => self.on_announcement(peer, types, sizes, hashes, now, wall_time_us, &mut actions),
            EthMessage::Transactions(transactions) => self.on_bodies(
                peer,
                transactions,
                ReceptionKind::Broadcast,
                now,
                wall_time_us,
                &mut actions,
            ),
            EthMessage::PooledTransactions {
                request_id,
                transactions,
            } => {
                let solicited = self.complete_request(peer, *request_id, transactions);
                if !solicited {
                    self.stats.unsolicited_responses += 1;
                }
                self.on_bodies(
                    peer,
                    transactions,
                    ReceptionKind::Pooled,
                    now,
                    wall_time_us,
                    &mut actions,
                );
            }
            EthMessage::GetPooledTransactions { request_id, hashes } => {
                actions
                    .to_sender
                    .push(self.answer_request(*request_id, hashes));
            }
            EthMessage::Other { .. } => {}
        }
        actions
    }

    #[allow(clippy::too_many_arguments)]
    fn on_announcement(
        &mut self,
        peer: PeerId,
        types: &[u8],
        sizes: &[u32],
        hashes: &[[u8; 32]],
        now: Instant,
        wall_time_us: u64,
        actions: &mut Actions,
    ) {
        self.stats.announcement_messages += 1;
        let mut to_fetch: Vec<([u8; 32], u32)> = Vec::new();

        for ((&hash, &tx_type), &size) in hashes.iter().zip(types).zip(sizes) {
            self.stats.hashes_announced += 1;
            if let Some(state) = self.peers.get_mut(&peer) {
                state.known.insert(hash);
            }

            let first_seen = match self.seen.get_mut(&hash) {
                Some(entry) => {
                    entry.announcements = entry.announcements.saturating_add(1);
                    self.stats.duplicate_announcements += 1;
                    false
                }
                None => {
                    self.seen.insert(
                        hash,
                        SeenEntry {
                            first_seen: now,
                            first_peer: peer,
                            tx_type: Some(tx_type),
                            size: Some(size),
                            announcements: 1,
                            deliveries: 0,
                            body: None,
                        },
                    );
                    self.stats.unique_transactions += 1;
                    true
                }
            };

            actions.records.push(ReceptionRecord {
                timestamp_us: wall_time_us,
                hash,
                peer,
                kind: ReceptionKind::Announcement,
                tx_type: Some(tx_type),
                size: Some(size),
                first_seen,
            });

            let has_body = self.seen.get(&hash).is_some_and(|e| e.body.is_some());
            if self.config.fetch_enabled
                && tx_type != BLOB_TX_TYPE
                && !has_body
                && !self.in_flight.contains_key(&hash)
                && !to_fetch.iter().any(|(queued, _)| *queued == hash)
            {
                to_fetch.push((hash, size));
            }
        }

        self.request_bodies(peer, &to_fetch, now, actions);
    }

    /// Splits hashes into `GetPooledTransactions` requests within the count and
    /// byte limits, and remembers them as in flight.
    fn request_bodies(
        &mut self,
        peer: PeerId,
        to_fetch: &[([u8; 32], u32)],
        now: Instant,
        actions: &mut Actions,
    ) {
        let max_hashes = self.config.max_hashes_per_request.max(1);
        let mut batch: Vec<[u8; 32]> = Vec::new();
        let mut batch_bytes = 0u64;

        for &(hash, size) in to_fetch {
            let would_exceed_bytes = !batch.is_empty()
                && batch_bytes + u64::from(size) > self.config.max_bytes_per_request;
            if batch.len() >= max_hashes || would_exceed_bytes {
                let full = std::mem::take(&mut batch);
                self.send_request(peer, full, now, actions);
                batch_bytes = 0;
            }
            batch.push(hash);
            batch_bytes += u64::from(size);
        }
        if !batch.is_empty() {
            self.send_request(peer, batch, now, actions);
        }
    }

    fn send_request(
        &mut self,
        peer: PeerId,
        hashes: Vec<[u8; 32]>,
        now: Instant,
        actions: &mut Actions,
    ) {
        let request_id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        for hash in &hashes {
            self.in_flight.insert(*hash, request_id);
        }
        self.stats.fetch_requests += 1;
        self.stats.hashes_requested += hashes.len() as u64;
        actions.to_sender.push(EthMessage::GetPooledTransactions {
            request_id,
            hashes: hashes.clone(),
        });
        self.requests.insert(
            request_id,
            PendingRequest {
                peer,
                hashes,
                sent_at: now,
            },
        );
    }

    /// Closes the request answered by `PooledTransactions`. Hashes the peer did
    /// not deliver are released so another announcer can be asked. Returns
    /// `false` if the answer matches no request sent to this peer.
    fn complete_request(
        &mut self,
        peer: PeerId,
        request_id: u64,
        transactions: &[Transaction],
    ) -> bool {
        let Some(request) = self.requests.get(&request_id) else {
            return false;
        };
        if request.peer != peer {
            return false;
        }
        let request = self
            .requests
            .remove(&request_id)
            .expect("request exists: checked above");
        let delivered: Vec<[u8; 32]> = transactions.iter().map(transaction_hash).collect();
        for hash in request.hashes {
            if self.in_flight.get(&hash) == Some(&request_id) {
                self.in_flight.remove(&hash);
            }
            if !delivered.contains(&hash) {
                self.stats.hashes_not_delivered += 1;
            }
        }
        true
    }

    fn cancel_request(&mut self, request_id: u64) {
        if let Some(request) = self.requests.remove(&request_id) {
            for hash in request.hashes {
                if self.in_flight.get(&hash) == Some(&request_id) {
                    self.in_flight.remove(&hash);
                    self.stats.hashes_not_delivered += 1;
                }
            }
        }
    }

    fn on_bodies(
        &mut self,
        peer: PeerId,
        transactions: &[Transaction],
        kind: ReceptionKind,
        now: Instant,
        wall_time_us: u64,
        actions: &mut Actions,
    ) {
        self.stats.body_messages += 1;
        let mut relay: BTreeMap<PeerId, RelayBatch> = BTreeMap::new();

        for transaction in transactions {
            self.stats.bodies_received += 1;
            let hash = transaction_hash(transaction);
            let tx_type = transaction_type(transaction);
            let size = u32::try_from(transaction.encoded.len()).unwrap_or(u32::MAX);
            if let Some(state) = self.peers.get_mut(&peer) {
                state.known.insert(hash);
            }

            let (first_seen, first_body) = match self.seen.get_mut(&hash) {
                Some(entry) => {
                    entry.deliveries = entry.deliveries.saturating_add(1);
                    entry.tx_type = Some(tx_type);
                    entry.size = Some(size);
                    if entry.body.is_some() {
                        self.stats.duplicate_bodies += 1;
                        (false, false)
                    } else {
                        entry.body = Some(Arc::new(transaction.clone()));
                        (false, true)
                    }
                }
                None => {
                    self.seen.insert(
                        hash,
                        SeenEntry {
                            first_seen: now,
                            first_peer: peer,
                            tx_type: Some(tx_type),
                            size: Some(size),
                            announcements: 0,
                            deliveries: 1,
                            body: Some(Arc::new(transaction.clone())),
                        },
                    );
                    self.stats.unique_transactions += 1;
                    (true, true)
                }
            };

            actions.records.push(ReceptionRecord {
                timestamp_us: wall_time_us,
                hash,
                peer,
                kind,
                tx_type: Some(tx_type),
                size: Some(size),
                first_seen,
            });

            // Relay once, when the body becomes available: like Geth, we only
            // advertise transactions we can serve.
            if first_body && self.config.relay_enabled {
                self.plan_relay(peer, hash, transaction, tx_type, size, &mut relay);
            }
        }

        for (target, batch) in relay {
            for chunk in batch.bodies.chunks(ETH69_MAX_TRANSACTIONS) {
                actions
                    .relay
                    .push((target, EthMessage::Transactions(chunk.to_vec())));
            }
            for start in (0..batch.hashes.len()).step_by(ETH69_MAX_TRANSACTION_HASHES) {
                let end = (start + ETH69_MAX_TRANSACTION_HASHES).min(batch.hashes.len());
                actions.relay.push((
                    target,
                    EthMessage::NewPooledTransactionHashes {
                        types: batch.types[start..end].to_vec(),
                        sizes: batch.sizes[start..end].to_vec(),
                        hashes: batch.hashes[start..end].to_vec(),
                    },
                ));
            }
        }
    }

    /// Chooses who receives a new transaction: the full body goes to √n of the
    /// peers that do not know it yet, the others get the hash only. Blob and
    /// large transactions are announced to everyone.
    fn plan_relay(
        &mut self,
        source: PeerId,
        hash: [u8; 32],
        transaction: &Transaction,
        tx_type: u8,
        size: u32,
        relay: &mut BTreeMap<PeerId, RelayBatch>,
    ) {
        let targets: Vec<PeerId> = self
            .peers
            .iter()
            .filter(|(id, state)| **id != source && !state.known.contains(&hash))
            .map(|(id, _)| *id)
            .collect();
        if targets.is_empty() {
            return;
        }

        let broadcastable =
            tx_type != BLOB_TX_TYPE && transaction.encoded.len() <= self.config.max_broadcast_size;
        let full_count = if broadcastable {
            (targets.len() as f64).sqrt().ceil() as usize
        } else {
            0
        };

        for (index, target) in targets.into_iter().enumerate() {
            let batch = relay.entry(target).or_default();
            if index < full_count {
                batch.bodies.push(transaction.clone());
                self.stats.relayed_bodies += 1;
            } else {
                batch.types.push(tx_type);
                batch.sizes.push(size);
                batch.hashes.push(hash);
                self.stats.relayed_announcements += 1;
            }
            if let Some(state) = self.peers.get_mut(&target) {
                state.known.insert(hash);
            }
        }
    }

    /// Answers `GetPooledTransactions` with the bodies we hold, in request
    /// order, skipping unknown hashes, within the soft byte limit.
    fn answer_request(&mut self, request_id: u64, hashes: &[[u8; 32]]) -> EthMessage {
        let mut transactions = Vec::new();
        let mut bytes = 0usize;
        for hash in hashes {
            if transactions.len() >= ETH69_MAX_TRANSACTIONS
                || bytes >= self.config.max_response_bytes
            {
                break;
            }
            if let Some(body) = self.seen.get(hash).and_then(|entry| entry.body.as_ref()) {
                bytes += body.encoded.len();
                transactions.push(Transaction::clone(body));
            }
        }
        self.stats.requests_served += 1;
        self.stats.bodies_served += transactions.len() as u64;
        EthMessage::PooledTransactions {
            request_id,
            transactions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEER_A: PeerId = [0xa; 64];
    const PEER_B: PeerId = [0xb; 64];

    /// A minimal well-formed-looking typed transaction; the pipeline does not
    /// validate contents, only hashes them.
    fn tx(seed: u8, kind: u8, len: usize) -> Transaction {
        let mut encoded = vec![kind];
        encoded.resize(len.max(2), seed);
        Transaction { encoded }
    }

    fn announce(txs: &[&Transaction]) -> EthMessage {
        EthMessage::NewPooledTransactionHashes {
            types: txs.iter().map(|t| transaction_type(t)).collect(),
            sizes: txs.iter().map(|t| t.encoded.len() as u32).collect(),
            hashes: txs.iter().map(|t| transaction_hash(t)).collect(),
        }
    }

    fn peer(n: u8) -> PeerId {
        [n; 64]
    }

    #[test]
    fn announcement_of_unknown_hash_triggers_one_fetch() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let now = Instant::now();
        let t1 = tx(1, 2, 100);

        let actions = pipeline.on_message(PEER_A, &announce(&[&t1]), now, 10);
        assert_eq!(actions.records.len(), 1);
        assert!(actions.records[0].first_seen);
        assert_eq!(actions.records[0].kind, ReceptionKind::Announcement);
        match &actions.to_sender[..] {
            [EthMessage::GetPooledTransactions { hashes, .. }] => {
                assert_eq!(hashes, &vec![transaction_hash(&t1)]);
            }
            other => panic!("expected one fetch request, got {other:?}"),
        }

        // Same hash announced by another peer while in flight: recorded, not refetched.
        let actions = pipeline.on_message(PEER_B, &announce(&[&t1]), now, 11);
        assert_eq!(actions.records.len(), 1);
        assert!(!actions.records[0].first_seen);
        assert!(actions.to_sender.is_empty());

        let stats = pipeline.stats();
        assert_eq!(stats.unique_transactions, 1);
        assert_eq!(stats.duplicate_announcements, 1);
        assert_eq!(stats.fetch_requests, 1);
    }

    #[test]
    fn same_transaction_ten_times_is_new_only_once() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let now = Instant::now();
        let t1 = tx(1, 2, 100);
        let mut first_seen = 0;
        for _ in 0..10 {
            let actions =
                pipeline.on_message(PEER_A, &EthMessage::Transactions(vec![t1.clone()]), now, 1);
            first_seen += actions.records.iter().filter(|r| r.first_seen).count();
        }
        assert_eq!(first_seen, 1);
        let stats = pipeline.stats();
        assert_eq!(stats.bodies_received, 10);
        assert_eq!(stats.duplicate_bodies, 9);
        assert_eq!(stats.unique_transactions, 1);
        assert_eq!(stats.cached, 1);
    }

    #[test]
    fn blob_transactions_are_not_fetched() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let blob = tx(1, BLOB_TX_TYPE, 200);
        let actions = pipeline.on_message(PEER_A, &announce(&[&blob]), Instant::now(), 1);
        assert_eq!(actions.records.len(), 1);
        assert!(actions.to_sender.is_empty());
    }

    #[test]
    fn fetch_requests_respect_hash_and_byte_limits() {
        let config = PipelineConfig {
            max_hashes_per_request: 2,
            max_bytes_per_request: 250,
            ..PipelineConfig::default()
        };
        let mut pipeline = TxPipeline::new(config);
        let txs: Vec<Transaction> = (0..5).map(|i| tx(i, 2, 100)).collect();
        let refs: Vec<&Transaction> = txs.iter().collect();
        let actions = pipeline.on_message(PEER_A, &announce(&refs), Instant::now(), 1);
        let sizes: Vec<usize> = actions
            .to_sender
            .iter()
            .map(|message| match message {
                EthMessage::GetPooledTransactions { hashes, .. } => hashes.len(),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(sizes, vec![2, 2, 1]);
    }

    #[test]
    fn missing_or_timed_out_hashes_can_be_fetched_from_another_peer() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let start = Instant::now();
        let t1 = tx(1, 2, 100);
        let t2 = tx(2, 2, 100);

        let actions = pipeline.on_message(PEER_A, &announce(&[&t1, &t2]), start, 1);
        let request_id = match &actions.to_sender[0] {
            EthMessage::GetPooledTransactions { request_id, .. } => *request_id,
            other => panic!("unexpected {other:?}"),
        };

        // Peer A only delivers t1: t2 is released.
        let answer = EthMessage::PooledTransactions {
            request_id,
            transactions: vec![t1.clone()],
        };
        let actions = pipeline.on_message(PEER_A, &answer, start, 2);
        assert_eq!(actions.records[0].kind, ReceptionKind::Pooled);
        assert_eq!(pipeline.stats().hashes_not_delivered, 1);

        // Peer B announces both: only t2 is requested.
        let actions = pipeline.on_message(PEER_B, &announce(&[&t1, &t2]), start, 3);
        match &actions.to_sender[..] {
            [EthMessage::GetPooledTransactions { hashes, .. }] => {
                assert_eq!(hashes, &vec![transaction_hash(&t2)]);
            }
            other => panic!("unexpected {other:?}"),
        }

        // Nobody answers; after the timeout a third peer may be asked.
        let later = start + Duration::from_secs(6);
        let actions = pipeline.on_message(peer(0xc), &announce(&[&t2]), later, 4);
        assert_eq!(actions.to_sender.len(), 1);
    }

    #[test]
    fn unsolicited_pooled_transactions_are_counted_and_recorded() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let answer = EthMessage::PooledTransactions {
            request_id: 999,
            transactions: vec![tx(1, 2, 50)],
        };
        let actions = pipeline.on_message(PEER_A, &answer, Instant::now(), 1);
        assert_eq!(actions.records.len(), 1);
        assert_eq!(pipeline.stats().unsolicited_responses, 1);
    }

    #[test]
    fn relays_to_others_never_back_to_sender() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        for n in 1..=9 {
            pipeline.add_peer(peer(n));
        }
        let t1 = tx(1, 2, 100);
        let actions = pipeline.on_message(
            peer(1),
            &EthMessage::Transactions(vec![t1.clone()]),
            Instant::now(),
            1,
        );

        assert!(actions.relay.iter().all(|(target, _)| *target != peer(1)));
        let full = actions
            .relay
            .iter()
            .filter(|(_, m)| matches!(m, EthMessage::Transactions(_)))
            .count();
        let announced = actions
            .relay
            .iter()
            .filter(|(_, m)| matches!(m, EthMessage::NewPooledTransactionHashes { .. }))
            .count();
        // 8 targets: ceil(sqrt(8)) = 3 full bodies, 5 announcements.
        assert_eq!(full, 3);
        assert_eq!(announced, 5);

        // Every target now knows it: a duplicate is not relayed again.
        let hash = transaction_hash(&t1);
        assert!((2..=9).all(|n| pipeline.peer_knows(&peer(n), &hash)));
        let actions = pipeline.on_message(
            peer(2),
            &EthMessage::Transactions(vec![t1]),
            Instant::now(),
            2,
        );
        assert!(actions.relay.is_empty());
    }

    #[test]
    fn peers_that_announced_a_hash_do_not_receive_it() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        pipeline.add_peer(PEER_B);
        let t1 = tx(1, 2, 100);
        let now = Instant::now();
        pipeline.on_message(PEER_B, &announce(&[&t1]), now, 1);
        let actions = pipeline.on_message(PEER_A, &EthMessage::Transactions(vec![t1]), now, 2);
        assert!(actions.relay.is_empty());
    }

    #[test]
    fn blob_and_large_transactions_are_only_announced() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        pipeline.add_peer(PEER_B);
        let blob = tx(1, BLOB_TX_TYPE, 100);
        let large = tx(2, 2, 5000);
        let actions = pipeline.on_message(
            PEER_A,
            &EthMessage::Transactions(vec![blob, large]),
            Instant::now(),
            1,
        );
        match &actions.relay[..] {
            [(target, EthMessage::NewPooledTransactionHashes { types, .. })] => {
                assert_eq!(*target, PEER_B);
                assert_eq!(types, &vec![BLOB_TX_TYPE, 2]);
            }
            other => panic!("expected a single announcement, got {other:?}"),
        }
    }

    #[test]
    fn relay_can_be_disabled() {
        let config = PipelineConfig {
            relay_enabled: false,
            ..PipelineConfig::default()
        };
        let mut pipeline = TxPipeline::new(config);
        pipeline.add_peer(PEER_B);
        let actions = pipeline.on_message(
            PEER_A,
            &EthMessage::Transactions(vec![tx(1, 2, 100)]),
            Instant::now(),
            1,
        );
        assert!(actions.relay.is_empty());
    }

    #[test]
    fn serves_cached_bodies_in_request_order() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let now = Instant::now();
        let t1 = tx(1, 2, 100);
        let t2 = tx(2, 2, 100);
        pipeline.on_message(
            PEER_A,
            &EthMessage::Transactions(vec![t1.clone(), t2.clone()]),
            now,
            1,
        );
        let request = EthMessage::GetPooledTransactions {
            request_id: 7,
            hashes: vec![transaction_hash(&t2), [0xff; 32], transaction_hash(&t1)],
        };
        let actions = pipeline.on_message(PEER_B, &request, now, 2);
        assert_eq!(
            actions.to_sender,
            vec![EthMessage::PooledTransactions {
                request_id: 7,
                transactions: vec![t2, t1],
            }]
        );
        assert_eq!(pipeline.stats().bodies_served, 2);
    }

    #[test]
    fn removing_a_peer_releases_its_requests() {
        let mut pipeline = TxPipeline::new(PipelineConfig::default());
        let now = Instant::now();
        let t1 = tx(1, 2, 100);
        pipeline.on_message(PEER_A, &announce(&[&t1]), now, 1);
        pipeline.remove_peer(&PEER_A);
        assert_eq!(pipeline.peer_count(), 0);
        let actions = pipeline.on_message(PEER_B, &announce(&[&t1]), now, 2);
        assert_eq!(actions.to_sender.len(), 1);
    }

    #[test]
    fn expired_hashes_are_new_again() {
        let config = PipelineConfig {
            seen_ttl: Duration::from_secs(10),
            ..PipelineConfig::default()
        };
        let mut pipeline = TxPipeline::new(config);
        let start = Instant::now();
        let t1 = tx(1, 2, 100);
        let message = EthMessage::Transactions(vec![t1]);
        pipeline.on_message(PEER_A, &message, start, 1);
        let actions = pipeline.on_message(PEER_A, &message, start + Duration::from_secs(11), 2);
        assert!(actions.records[0].first_seen);
        assert_eq!(pipeline.stats().evicted, 1);
    }
}
