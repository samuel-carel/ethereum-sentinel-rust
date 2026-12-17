use clap::Parser;
use ethereum_protocol::{
    ConnectionConfig, EthMessage, EthStatus, MultiPeerConfig, PeerEvent, PeerInfo, PeerPool,
    PeerTarget, PoolSnapshot, SessionAttemptRecord, SessionConfig, SessionManager, SharedStatus,
    run_peer_task,
};
use peer_discovery::bootnodes::load_bootnodes;
use peer_discovery::discovery::start_discovery;
use peer_discovery::peer::Peer as DiscoveredPeer;
use reth_discv4::DiscoveryUpdate;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_stream::StreamExt;
use tracing_subscriber::EnvFilter;
use tx_pipeline::{JsonlRecorder, PipelineConfig, TxPipeline, TxStats, unix_time_micros};

struct PipelineState {
    pipeline: TxPipeline,
    recorder: Option<JsonlRecorder>,
}

struct SessionJsonlLogger {
    writer: BufWriter<File>,
    sentinel_id: String,
    region: String,
    written: u64,
}

impl SessionJsonlLogger {
    fn create(path: &Path, sentinel_id: String, region: String) -> anyhow::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            sentinel_id,
            region,
            written: 0,
        })
    }

    fn write(&mut self, record: &SessionAttemptRecord) -> anyhow::Result<()> {
        let payload = serde_json::json!({
            "sentinel_id": self.sentinel_id,
            "region": self.region,
            "attempt": record.attempt,
            "started_at_unix_ms": record.started_at_unix_ms,
            "ended_at_unix_ms": record.ended_at_unix_ms,
            "duration_ms": record.duration_ms,
            "endpoint": record.endpoint,
            "remote_id": record.remote_id,
            "outcome": record.outcome.as_str(),
            "client_id": record.client_id,
            "client_family": record.client_family,
            "eth_version": record.eth_version,
            "peer_network_id": record.peer_network_id,
            "peer_latest_block": record.peer_latest_block,
            "messages_received": record.messages_received,
            "pings_sent": record.pings_sent,
            "requests_answered": record.requests_answered,
            "failure_stage": record.failure_stage,
            "error_kind": record.error_kind,
            "disconnect_reason": record.disconnect_reason,
            "disconnect_code": record.disconnect_code,
            "error_message": record.error_message,
        });
        serde_json::to_writer(&mut self.writer, &payload)?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        self.written += 1;
        Ok(())
    }

    fn written(&self) -> u64 {
        self.written
    }
}

/// Locks the shared state, recovering it if a previous holder panicked.
fn lock_state(state: &Mutex<PipelineState>) -> MutexGuard<'_, PipelineState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

const LOCAL_NETWORK_ID: u64 = 1337;
const LOCAL_GENESIS_HASH: &str = "1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9";
const MAINNET_NETWORK_ID: u64 = 1;
const MAINNET_GENESIS_HASH: &str =
    "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3";
const MAINNET_FORK_HASH: &str = "07c9462e";
const DEFAULT_BOOTNODES_PATH: &str = "crates/peer-discovery/config/bootnodes.txt";
const DEFAULT_MAINNET_BOOTNODES: [&str; 3] = [
    "enode://d860a01f9722d78051619d1e2351aba3f43f943f6f00718d1b9baa4101932a1f5011f16bb2b1bb35db20d6fe28fa0bf09636d26a87d31de9ec6203eeedb1f666@18.138.108.67:30303",
    "enode://22a8232c3abc76a16ae9d6c3b164f98775fe226f0917b0ca871128a74a8e9630b458460865bab457221f1d448dd9791d24c4e5d88786180ac185df813a68d4de@3.209.45.79:30303",
    "enode://2b252ab6a1d0f971d9722cb839a42cb81db019ba44c08754628ab4a823487071b5695317c8ccd085219c3a03af063495b2f1da8d18218da2d6a82981b45e6ffc@65.108.70.101:30303",
];

#[derive(Parser, Debug)]
#[command(name = "sentinel")]
struct Args {
    /// Target peer enode URL (repeatable for multi-peer mode).
    #[arg(long)]
    enode: Vec<String>,
    /// File containing one enode:// URL per line (enables multi-peer mode).
    #[arg(long)]
    enodes_file: Option<PathBuf>,
    /// Continuously discover peers over discv4 and feed them into the multi-peer pool.
    #[arg(long)]
    discover: bool,
    /// Bootnodes file used by --discover (defaults to crates/peer-discovery/config/bootnodes.txt).
    #[arg(long)]
    bootnodes: Option<PathBuf>,
    /// Force multi-peer orchestrator mode even with a single enode.
    #[arg(long)]
    multi_peer: bool,
    /// Target number of concurrent active peer sessions in multi-peer mode.
    #[arg(long, default_value_t = 10)]
    target_peers: usize,
    /// Maximum concurrent outbound handshakes in multi-peer mode.
    #[arg(long, default_value_t = 8)]
    max_concurrent_dials: usize,
    /// Cooldown in seconds before redialing a failed peer in multi-peer mode.
    #[arg(long, default_value_t = 30)]
    dial_cooldown: u64,
    /// Cooldown in seconds before redialing a peer that returned too_many_peers.
    #[arg(long, default_value_t = 120)]
    too_many_peers_cooldown: u64,
    #[arg(long, default_value = "127.0.0.1:30303")]
    endpoint: SocketAddr,
    #[arg(long, required_unless_present_any = ["enode", "enodes_file", "discover"])]
    remote_id: Option<String>,
    #[arg(long, default_value_t = 15)]
    timeout: u64,
    /// Use Ethereum Mainnet network_id, genesis hash, and current fork hash unless overridden.
    #[arg(long)]
    mainnet: bool,
    #[arg(long)]
    network_id: Option<u64>,
    #[arg(long)]
    genesis_hash: Option<String>,
    /// Override the 4-byte EIP-2124 fork hash (8 hex chars, optional 0x prefix).
    #[arg(long)]
    fork_hash: Option<String>,
    /// Override the EIP-2124 next fork block/timestamp (defaults to 0).
    #[arg(long, default_value_t = 0)]
    fork_next: u64,
    /// Initial latest block number advertised in ETH Status.
    #[arg(long)]
    latest_block: Option<u64>,
    /// Initial latest block hash (32-byte hex) advertised in ETH Status.
    #[arg(long)]
    latest_block_hash: Option<String>,
    #[arg(long, default_value_t = 10)]
    ping_interval: u64,
    #[arg(long, default_value_t = 30)]
    inactivity_timeout: u64,
    #[arg(long, default_value_t = 1)]
    initial_backoff: u64,
    #[arg(long, default_value_t = 30)]
    max_backoff: u64,
    #[arg(long)]
    max_retries: Option<u32>,
    /// Automatically stop the sentinel gracefully after this many seconds.
    #[arg(long)]
    max_duration: Option<u64>,
    /// Append one JSON line per session attempt/disconnection to this file.
    #[arg(long)]
    session_log: Option<PathBuf>,
    /// Append one JSON line per transaction reception to this file.
    #[arg(long)]
    tx_log: Option<PathBuf>,
    /// Name of this sentinel, written in every reception record.
    #[arg(long, default_value = "sentinel")]
    sentinel_id: String,
    /// Region of this sentinel (e.g. eu-west), written in every reception record.
    #[arg(long, default_value = "local")]
    region: String,
    /// Maximum number of transaction hashes remembered for deduplication.
    #[arg(long, default_value_t = 200_000)]
    dedup_capacity: usize,
    /// Seconds a transaction hash is remembered for deduplication.
    #[arg(long, default_value_t = 3600)]
    dedup_ttl: u64,
    /// Do not request the bodies of announced transactions.
    #[arg(long)]
    no_fetch: bool,
    /// Do not relay new transactions to other peers.
    #[arg(long)]
    no_relay: bool,
    /// Seconds between two transaction statistics log lines (0 disables them).
    #[arg(long, default_value_t = 30)]
    stats_interval: u64,
}

impl Args {
    fn pipeline_config(&self) -> PipelineConfig {
        PipelineConfig {
            seen_capacity: self.dedup_capacity,
            seen_ttl: Duration::from_secs(self.dedup_ttl),
            fetch_enabled: !self.no_fetch,
            relay_enabled: !self.no_relay,
            ..PipelineConfig::default()
        }
    }

    fn is_multi_peer(&self) -> bool {
        self.multi_peer || self.discover || self.enodes_file.is_some() || self.enode.len() > 1
    }

    fn resolve_targets(&self) -> anyhow::Result<Vec<PeerTarget>> {
        let mut targets = Vec::new();
        for raw in &self.enode {
            targets.push(PeerTarget::parse_enode(raw)?);
        }
        if let Some(path) = &self.enodes_file {
            targets.extend(load_enodes_file(path)?);
        }
        if targets.is_empty() && !self.discover {
            let remote_id_hex = self.remote_id.as_deref().ok_or_else(|| {
                anyhow::anyhow!("provide --enode, --enodes-file, --discover, or --remote-id")
            })?;
            let remote_id = parse_node_id(remote_id_hex)?;
            targets.push(PeerTarget {
                endpoint: self.endpoint,
                remote_id,
            });
        }
        Ok(targets)
    }

    fn resolve_status(&self) -> anyhow::Result<EthStatus> {
        let network_id = self.network_id.unwrap_or(if self.mainnet {
            MAINNET_NETWORK_ID
        } else {
            LOCAL_NETWORK_ID
        });
        let genesis_hex = self.genesis_hash.as_deref().unwrap_or(if self.mainnet {
            MAINNET_GENESIS_HASH
        } else {
            LOCAL_GENESIS_HASH
        });
        let genesis_hash = parse_fixed_hex::<32>(genesis_hex, "genesis hash")?;
        let mut status = EthStatus::for_local_genesis(network_id, genesis_hash);
        if let Some(fork_hex) = self
            .fork_hash
            .as_deref()
            .or(self.mainnet.then_some(MAINNET_FORK_HASH))
        {
            status.fork_id.hash = parse_fixed_hex::<4>(fork_hex, "fork hash")?;
            status.fork_id.next = self.fork_next;
        }
        if let Some(latest_block) = self.latest_block {
            status.latest_block = latest_block;
        }
        if let Some(hash_hex) = &self.latest_block_hash {
            status.latest_block_hash = parse_fixed_hex::<32>(hash_hex, "latest block hash")?;
        }
        Ok(status)
    }

    fn session_config(&self) -> SessionConfig {
        SessionConfig::default()
            .with_ping_interval(Duration::from_secs(self.ping_interval))
            .with_inactivity_timeout(Duration::from_secs(self.inactivity_timeout))
            .with_backoff(
                Duration::from_secs(self.initial_backoff),
                Duration::from_secs(self.max_backoff),
            )
            .with_max_retries(self.max_retries)
    }

    fn multi_peer_config(&self) -> MultiPeerConfig {
        MultiPeerConfig {
            target_peers: self.target_peers,
            max_concurrent_dials: self.max_concurrent_dials,
            dial_cooldown: Duration::from_secs(self.dial_cooldown),
            too_many_peers_cooldown: Duration::from_secs(self.too_many_peers_cooldown),
            connect_timeout: Duration::from_secs(self.timeout),
            session_config: self.session_config(),
            ..MultiPeerConfig::default()
        }
    }
}

fn parse_fixed_hex<const N: usize>(raw: &str, label: &str) -> anyhow::Result<[u8; N]> {
    hex::decode(raw.trim().trim_start_matches("0x"))?
        .try_into()
        .map_err(|bytes: Vec<u8>| {
            anyhow::anyhow!("{label} must be exactly {N} bytes, got {}", bytes.len())
        })
}

fn parse_node_id(raw: &str) -> anyhow::Result<[u8; 64]> {
    parse_fixed_hex::<64>(raw, "remote node ID")
}

fn load_enodes_file(path: &Path) -> anyhow::Result<Vec<PeerTarget>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut targets = Vec::new();
    for (index, line) in reader.lines().enumerate() {
        let line = line?;
        let trimmed = line.trim().trim_start_matches('\u{feff}');
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let target = PeerTarget::parse_enode(trimmed)
            .map_err(|error| anyhow::anyhow!("{}:{}: {error}", path.display(), index + 1))?;
        targets.push(target);
    }
    anyhow::ensure!(
        !targets.is_empty(),
        "no enode entries found in {}",
        path.display()
    );
    Ok(targets)
}

fn load_discovery_bootnodes(custom_path: Option<&Path>) -> anyhow::Result<Vec<DiscoveredPeer>> {
    if let Some(path) = custom_path {
        let path_str = path.to_string_lossy();
        return Ok(load_bootnodes(&path_str)?);
    }
    if Path::new(DEFAULT_BOOTNODES_PATH).exists() {
        return Ok(load_bootnodes(DEFAULT_BOOTNODES_PATH)?);
    }
    DEFAULT_MAINNET_BOOTNODES
        .iter()
        .map(|enode| {
            DiscoveredPeer::from_enode(enode)
                .map_err(|error| anyhow::anyhow!("invalid default bootnode '{enode}': {error}"))
        })
        .collect()
}

fn push_valid_record(
    record: reth_discv4::NodeRecord,
    bootnode_ids: &HashSet<[u8; 64]>,
    out: &mut Vec<PeerTarget>,
) {
    if record.tcp_port == 0
        || record.address.is_unspecified()
        || record.address.is_loopback()
        || record.address.is_multicast()
    {
        return;
    }
    let hex_id = format!("{:x}", record.id);
    let Ok(remote_id) = parse_node_id(&hex_id) else {
        return;
    };
    if bootnode_ids.contains(&remote_id) {
        return;
    }
    out.push(PeerTarget {
        endpoint: SocketAddr::new(record.address, record.tcp_port),
        remote_id,
    });
}

fn collect_discovered_targets(
    update: DiscoveryUpdate,
    bootnode_ids: &HashSet<[u8; 64]>,
    expected_fork_hash: Option<[u8; 4]>,
    out: &mut Vec<PeerTarget>,
    enr_filtered: &mut u64,
    seen_forks: &mut HashMap<[u8; 4], u64>,
) {
    match update {
        DiscoveryUpdate::EnrForkId(record, fork_id) => {
            *seen_forks.entry(fork_id.hash.0).or_insert(0) += 1;
            if let Some(expected) = expected_fork_hash
                && fork_id.hash.0 != expected
            {
                *enr_filtered += 1;
                return;
            }
            push_valid_record(record, bootnode_ids, out);
        }
        DiscoveryUpdate::Added(record) | DiscoveryUpdate::DiscoveredAtCapacity(record) => {
            if expected_fork_hash.is_none() {
                push_valid_record(record, bootnode_ids, out);
            }
        }
        DiscoveryUpdate::Batch(batch) => {
            for item in batch {
                collect_discovered_targets(
                    item,
                    bootnode_ids,
                    expected_fork_hash,
                    out,
                    enr_filtered,
                    seen_forks,
                );
            }
        }
        _ => {}
    }
}

async fn run_discovery_stream(
    bootnodes_path: Option<PathBuf>,
    expected_fork_hash: Option<[u8; 4]>,
    discovered_tx: mpsc::Sender<PeerTarget>,
    shutdown: Arc<AtomicBool>,
) -> anyhow::Result<()> {
    let bootnodes = load_discovery_bootnodes(bootnodes_path.as_deref())?;
    let bootnode_ids = Arc::new(
        bootnodes
            .iter()
            .filter_map(|peer| parse_node_id(&peer.id).ok())
            .collect::<HashSet<[u8; 64]>>(),
    );
    let discovery = start_discovery(&bootnodes).await?;
    tracing::info!(
        stage = "DISCOVERY_STARTED",
        local_addr = %discovery.local_addr(),
        bootnodes = bootnodes.len(),
        enr_fork_filter = ?expected_fork_hash.map(hex::encode),
        "discv4 live discovery started"
    );
    let mut updates = discovery
        .update_stream()
        .await
        .map_err(|error| anyhow::anyhow!("failed to open discv4 update stream: {error}"))?;

    let lookup_disc = discovery.clone();
    let lookup_tx = discovered_tx.clone();
    let lookup_bootnodes = Arc::clone(&bootnode_ids);
    let lookup_shutdown = Arc::clone(&shutdown);
    let lookup_handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(1500));
        while !lookup_shutdown.load(Ordering::Relaxed) {
            ticker.tick().await;
            if let Ok(Ok(records)) =
                tokio::time::timeout(Duration::from_secs(3), lookup_disc.lookup_random()).await
                && expected_fork_hash.is_none()
            {
                let mut batch = Vec::with_capacity(records.len());
                let mut ignored = 0u64;
                let mut ignored_forks = HashMap::new();
                for record in records {
                    collect_discovered_targets(
                        DiscoveryUpdate::Added(record),
                        &lookup_bootnodes,
                        None,
                        &mut batch,
                        &mut ignored,
                        &mut ignored_forks,
                    );
                }
                for target in batch {
                    if lookup_tx.send(target).await.is_err() {
                        return;
                    }
                }
            }
        }
    });

    let mut buffer = Vec::new();
    let mut enr_accepted = 0u64;
    let mut enr_filtered = 0u64;
    let mut seen_forks: HashMap<[u8; 4], u64> = HashMap::new();
    while !shutdown.load(Ordering::Relaxed) {
        match tokio::time::timeout(Duration::from_millis(500), updates.next()).await {
            Ok(Some(update)) => {
                buffer.clear();
                collect_discovered_targets(
                    update,
                    &bootnode_ids,
                    expected_fork_hash,
                    &mut buffer,
                    &mut enr_filtered,
                    &mut seen_forks,
                );
                for target in buffer.drain(..) {
                    enr_accepted += 1;
                    if discovered_tx.send(target).await.is_err() {
                        lookup_handle.abort();
                        discovery.terminate();
                        return Ok(());
                    }
                }
            }
            Ok(None) => break,
            Err(_) => continue,
        }
    }
    lookup_handle.abort();
    discovery.terminate();
    let mut forks: Vec<(String, u64)> = seen_forks
        .into_iter()
        .map(|(h, c)| (hex::encode(h), c))
        .collect();
    forks.sort_by_key(|a| std::cmp::Reverse(a.1));
    tracing::info!(
        stage = "DISCOVERY_STOPPED",
        enr_accepted,
        enr_filtered,
        top_forks = ?forks.into_iter().take(10).collect::<Vec<_>>(),
        "discv4 live discovery stopped cleanly"
    );
    Ok(())
}

async fn recv_discovered(rx: &mut Option<mpsc::Receiver<PeerTarget>>) -> Option<PeerTarget> {
    match rx.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

fn log_incoming_message(peer: &PeerInfo, message: &EthMessage) {
    match message {
        EthMessage::NewPooledTransactionHashes { hashes, .. } => {
            tracing::info!(
                peer = %peer.client_id,
                count = hashes.len(),
                "received NewPooledTransactionHashes"
            );
        }
        EthMessage::Transactions(transactions) => {
            tracing::info!(
                peer = %peer.client_id,
                count = transactions.len(),
                "received Transactions"
            );
        }
        EthMessage::GetPooledTransactions { request_id, hashes } => {
            tracing::info!(
                peer = %peer.client_id,
                request_id,
                count = hashes.len(),
                "received GetPooledTransactions request"
            );
        }
        EthMessage::PooledTransactions {
            request_id,
            transactions,
        } => {
            tracing::info!(
                peer = %peer.client_id,
                request_id,
                count = transactions.len(),
                "received PooledTransactions"
            );
        }
        EthMessage::Other { code, payload } => {
            tracing::debug!(
                peer = %peer.client_id,
                code,
                bytes = payload.len(),
                "received eth message"
            );
        }
    }
}

fn log_tx_stats(stage: &str, stats: &TxStats) {
    tracing::info!(
        stage,
        unique_transactions = stats.unique_transactions,
        hashes_announced = stats.hashes_announced,
        duplicate_ratio = format!("{:.2}", stats.announcement_duplicate_ratio()),
        bodies_received = stats.bodies_received,
        duplicate_bodies = stats.duplicate_bodies,
        fetch_requests = stats.fetch_requests,
        hashes_not_delivered = stats.hashes_not_delivered,
        requests_served = stats.requests_served,
        relayed_bodies = stats.relayed_bodies,
        relayed_announcements = stats.relayed_announcements,
        cached = stats.cached,
        evicted = stats.evicted,
        "transaction pipeline statistics"
    );
}

fn log_pool_stats(stage: &str, snapshot: PoolSnapshot, head_block: u64) {
    tracing::info!(
        stage,
        active_peers = snapshot.active_peers,
        dialing_peers = snapshot.dialing_peers,
        queued_candidates = snapshot.queued_candidates,
        rejected_peers = snapshot.rejected_peers,
        total_connected = snapshot.total_connected,
        total_attempts = snapshot.total_attempts,
        local_head_block = head_block,
        "multi-peer pool statistics"
    );
}

async fn run_multi_peer(
    targets: Vec<PeerTarget>,
    mut discovered_rx: Option<mpsc::Receiver<PeerTarget>>,
    local_status: EthStatus,
    config: MultiPeerConfig,
    shutdown: Arc<AtomicBool>,
    state: Arc<Mutex<PipelineState>>,
    mut session_logger: Option<SessionJsonlLogger>,
) -> anyhow::Result<PoolSnapshot> {
    config.session_config.validate()?;
    let shared_status = SharedStatus::new(local_status);
    let mut pool = PeerPool::new(config.clone());
    let mut added = 0usize;
    for target in targets {
        if pool.add_candidate(target) {
            added += 1;
        }
    }
    tracing::info!(
        stage = "MULTI_PEER_START",
        static_candidates = added,
        live_discovery = discovered_rx.is_some(),
        target_peers = config.target_peers,
        max_concurrent_dials = config.max_concurrent_dials,
        "starting multi-peer sentinel orchestrator"
    );

    let (events_tx, mut events_rx) = mpsc::channel::<PeerEvent>(512);
    let mut tasks = JoinSet::new();
    let mut next_attempt = 0u64;
    let mut schedule_tick = tokio::time::interval(Duration::from_secs(1));
    let mut pool_log_tick = tokio::time::interval(Duration::from_secs(15));
    pool_log_tick.tick().await;

    loop {
        if !shutdown.load(Ordering::Relaxed) {
            for target in pool.next_dials(Instant::now()) {
                next_attempt += 1;
                tasks.spawn(run_peer_task(
                    target,
                    next_attempt,
                    shared_status.clone(),
                    config.clone(),
                    Arc::clone(&shutdown),
                    events_tx.clone(),
                ));
            }
        } else if tasks.is_empty() {
            break;
        }

        tokio::select! {
            discovered = recv_discovered(&mut discovered_rx), if !shutdown.load(Ordering::Relaxed) => {
                match discovered {
                    Some(target) => {
                        pool.add_candidate(target);
                    }
                    None => {
                        discovered_rx = None;
                    }
                }
            }
            Some(event) = events_rx.recv() => {
                match event {
                    PeerEvent::Connected { peer, outbound_tx } => {
                        let node_id = peer.node_id;
                        tracing::info!(
                            stage = "PEER_CONNECTED",
                            client_id = %peer.client_id,
                            eth_version = peer.eth_version,
                            peer_latest_block = peer.status.latest_block,
                            active_peers = pool.snapshot().active_peers + 1,
                            "peer session established"
                        );
                        pool.on_connected(peer, outbound_tx);
                        let mut pipeline_state = lock_state(&state);
                        pipeline_state.pipeline.add_peer(node_id);
                    }
                    PeerEvent::Message { peer, message } => {
                        let wall_time_us = unix_time_micros();
                        let now = Instant::now();
                        log_incoming_message(&peer, &message);

                        let actions = {
                            let mut pipeline_state = lock_state(&state);
                            let PipelineState { pipeline, recorder } = &mut *pipeline_state;
                            let actions = pipeline.on_message(peer.node_id, &message, now, wall_time_us);
                            if let Some(recorder) = recorder.as_mut() {
                                for record in &actions.records {
                                    if let Err(error) = recorder.write(record, &peer.client_id) {
                                        tracing::warn!(%error, "failed to write reception record");
                                    }
                                }
                            }
                            actions
                        };

                        for reply in actions.to_sender {
                            if !pool.try_send(&peer.node_id, reply) {
                                tracing::debug!(
                                    peer = %peer.client_id,
                                    "dropped reply because peer outbound queue is full or closed"
                                );
                            }
                        }

                        for (target_id, relay_msg) in actions.relay {
                            if !pool.try_send(&target_id, relay_msg) {
                                tracing::debug!(
                                    target = %hex::encode(&target_id[..4]),
                                    "dropped relay message because target peer queue is full or closed"
                                );
                            }
                        }
                    }
                    PeerEvent::Ended { remote_id, record, disconnect_reason } => {
                        {
                            let mut pipeline_state = lock_state(&state);
                            pipeline_state.pipeline.remove_peer(&remote_id);
                        }
                        pool.on_session_ended(
                            remote_id,
                            record.outcome,
                            disconnect_reason,
                            Instant::now(),
                        );
                        tracing::info!(
                            stage = "PEER_SESSION_ENDED",
                            endpoint = %record.endpoint,
                            outcome = record.outcome.as_str(),
                            client_family = %record.client_family,
                            eth_version = ?record.eth_version,
                            duration_ms = record.duration_ms,
                            messages_received = record.messages_received,
                            failure_stage = record.failure_stage.as_deref().unwrap_or("none"),
                            disconnect_reason = record.disconnect_reason.as_deref().unwrap_or("none"),
                            active_peers = pool.snapshot().active_peers,
                            "peer session ended"
                        );
                        if let Some(logger) = session_logger.as_mut()
                            && let Err(error) = logger.write(&record)
                        {
                            tracing::warn!(%error, "failed to write session diagnostic record");
                        }
                    }
                }
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            _ = schedule_tick.tick() => {
                if shutdown.load(Ordering::Relaxed) && tasks.is_empty() {
                    break;
                }
            }
            _ = pool_log_tick.tick() => {
                log_pool_stats(
                    "POOL_STATS",
                    pool.snapshot(),
                    shared_status.snapshot().latest_block,
                );
            }
        }
    }

    drop(events_tx);
    while let Ok(event) = events_rx.try_recv() {
        if let PeerEvent::Ended { record, .. } = event
            && let Some(logger) = session_logger.as_mut()
        {
            let _ = logger.write(&record);
        }
    }

    if let Some(logger) = session_logger.as_ref() {
        tracing::info!(records = logger.written(), "session diagnostic log flushed");
    }

    let final_snapshot = pool.snapshot();
    log_pool_stats(
        "POOL_STATS_FINAL",
        final_snapshot,
        shared_status.snapshot().latest_block,
    );
    Ok(final_snapshot)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let targets = args.resolve_targets()?;
    let local_status = args.resolve_status()?;

    let mut session_logger = match &args.session_log {
        Some(path) => {
            tracing::info!(path = %path.display(), "writing session diagnostic records");
            Some(SessionJsonlLogger::create(
                path,
                args.sentinel_id.clone(),
                args.region.clone(),
            )?)
        }
        None => None,
    };

    let pipeline = TxPipeline::new(args.pipeline_config());
    let recorder = match &args.tx_log {
        Some(path) => {
            tracing::info!(path = %path.display(), "writing transaction receptions");
            Some(JsonlRecorder::create(
                path,
                args.sentinel_id.clone(),
                args.region.clone(),
            )?)
        }
        None => None,
    };
    let state = Arc::new(Mutex::new(PipelineState { pipeline, recorder }));

    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_signal = Arc::clone(&shutdown);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!(
                stage = "SIGNAL",
                "Ctrl+C received, initiating graceful shutdown"
            );
            shutdown_signal.store(true, Ordering::Relaxed);
        }
    });

    if let Some(max_seconds) = args.max_duration {
        let shutdown_timer = Arc::clone(&shutdown);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(max_seconds)).await;
            tracing::info!(
                stage = "MAX_DURATION",
                seconds = max_seconds,
                "maximum run duration reached, initiating graceful shutdown"
            );
            shutdown_timer.store(true, Ordering::Relaxed);
        });
    }

    if args.stats_interval > 0 {
        let state = Arc::clone(&state);
        let shutdown = Arc::clone(&shutdown);
        let period = Duration::from_secs(args.stats_interval);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.tick().await;
            while !shutdown.load(Ordering::Relaxed) {
                ticker.tick().await;
                let mut state = lock_state(&state);
                state.pipeline.expire(Instant::now());
                log_tx_stats("TX_STATS", &state.pipeline.stats());
                if let Some(recorder) = state.recorder.as_mut()
                    && let Err(error) = recorder.flush()
                {
                    tracing::warn!(%error, "failed to flush reception records");
                }
            }
        });
    }

    if args.is_multi_peer() {
        let (discovered_rx, discovery_handle) = if args.discover {
            let (tx, rx) = mpsc::channel::<PeerTarget>(1024);
            let bootnodes_path = args.bootnodes.clone();
            let expected_fork_hash =
                (args.mainnet || args.fork_hash.is_some()).then_some(local_status.fork_id.hash);
            let discovery_shutdown = Arc::clone(&shutdown);
            let handle = tokio::spawn(async move {
                if let Err(error) =
                    run_discovery_stream(bootnodes_path, expected_fork_hash, tx, discovery_shutdown)
                        .await
                {
                    tracing::error!(stage = "DISCOVERY_ERROR", %error, "discv4 discovery stopped with error");
                }
            });
            (Some(rx), Some(handle))
        } else {
            (None, None)
        };

        let pool_snapshot = run_multi_peer(
            targets,
            discovered_rx,
            local_status,
            args.multi_peer_config(),
            shutdown,
            Arc::clone(&state),
            session_logger,
        )
        .await?;

        if let Some(handle) = discovery_handle {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }

        let mut state = lock_state(&state);
        if let Some(recorder) = state.recorder.as_mut() {
            recorder.flush()?;
            tracing::info!(records = recorder.written(), "reception log flushed");
        }
        log_tx_stats("TX_STATS_FINAL", &state.pipeline.stats());
        tracing::info!(
            stage = "SENTINEL_STOPPED",
            total_connected = pool_snapshot.total_connected,
            total_attempts = pool_snapshot.total_attempts,
            rejected_peers = pool_snapshot.rejected_peers,
            "multi-peer sentinel stopped cleanly"
        );
        return Ok(());
    }

    let target = &targets[0];
    let connection_config = ConnectionConfig::new(target.endpoint, target.remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout));
    let session_config = args.session_config();

    let manager = SessionManager::new(connection_config, session_config);
    let callback_state = Arc::clone(&state);
    let stats = manager
        .run_with_callbacks(
            shutdown,
            move |peer, message| {
                let wall_time_us = unix_time_micros();
                let now = Instant::now();
                log_incoming_message(peer, message);

                let mut state = lock_state(&callback_state);
                let PipelineState { pipeline, recorder } = &mut *state;
                let actions = pipeline.on_message(peer.node_id, message, now, wall_time_us);
                if let Some(recorder) = recorder.as_mut() {
                    for record in &actions.records {
                        if let Err(error) = recorder.write(record, &peer.client_id) {
                            tracing::warn!(%error, "failed to write reception record");
                        }
                    }
                }
                if !actions.relay.is_empty() {
                    tracing::debug!(
                        messages = actions.relay.len(),
                        "relay planned for other peers (single-peer mode)"
                    );
                }

                actions.to_sender
            },
            |record| {
                if let Some(logger) = session_logger.as_mut()
                    && let Err(error) = logger.write(record)
                {
                    tracing::warn!(%error, "failed to write session diagnostic record");
                }
            },
        )
        .await?;

    if let Some(logger) = session_logger.as_ref() {
        tracing::info!(records = logger.written(), "session diagnostic log flushed");
    }
    let mut state = lock_state(&state);
    if let Some(recorder) = state.recorder.as_mut() {
        recorder.flush()?;
        tracing::info!(records = recorder.written(), "reception log flushed");
    }
    log_tx_stats("TX_STATS_FINAL", &state.pipeline.stats());
    tracing::info!(
        stage = "SENTINEL_STOPPED",
        connections_established = stats.connections_established,
        reconnect_attempts = stats.reconnect_attempts,
        pings_sent = stats.pings_sent,
        messages_received = stats.messages_received,
        requests_answered = stats.requests_answered,
        "sentinel stopped cleanly"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_session_cli_flags() {
        let args = Args::parse_from(["sentinel", "--remote-id", &"aa".repeat(64)]);
        assert!(!args.is_multi_peer());
        assert_eq!(args.ping_interval, 10);
        assert_eq!(args.inactivity_timeout, 30);
        assert_eq!(args.initial_backoff, 1);
        assert_eq!(args.max_backoff, 30);
        assert_eq!(args.max_retries, None);
        assert_eq!(args.session_log, None);
        assert_eq!(args.max_duration, None);
        let status = args.resolve_status().unwrap();
        assert_eq!(status.network_id, LOCAL_NETWORK_ID);
    }

    #[test]
    fn parses_transaction_pipeline_flags() {
        let args = Args::parse_from([
            "sentinel",
            "--remote-id",
            &"aa".repeat(64),
            "--tx-log",
            "receptions.jsonl",
            "--region",
            "eu-west",
            "--dedup-ttl",
            "600",
            "--no-relay",
        ]);
        assert_eq!(args.tx_log, Some(PathBuf::from("receptions.jsonl")));
        assert_eq!(args.region, "eu-west");
        let config = args.pipeline_config();
        assert_eq!(config.seen_ttl, Duration::from_secs(600));
        assert!(config.fetch_enabled);
        assert!(!config.relay_enabled);
    }

    #[test]
    fn parses_enode_mainnet_and_session_log_flags() {
        let node_hex = "bb".repeat(64);
        let enode = format!("enode://{node_hex}@127.0.0.1:30303?discport=30301");
        let args = Args::parse_from([
            "sentinel",
            "--enode",
            &enode,
            "--mainnet",
            "--max-duration",
            "30",
            "--session-log",
            "sessions.jsonl",
        ]);
        assert!(!args.is_multi_peer());
        assert_eq!(args.session_log, Some(PathBuf::from("sessions.jsonl")));
        assert_eq!(args.max_duration, Some(30));
        let targets = args.resolve_targets().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(
            targets[0].endpoint,
            "127.0.0.1:30303".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(targets[0].remote_id, [0xbb; 64]);
        let status = args.resolve_status().unwrap();
        assert_eq!(status.network_id, MAINNET_NETWORK_ID);
        assert_eq!(status.fork_id.hash, [0x07, 0xc9, 0x46, 0x2e]);
    }

    #[test]
    fn parses_multi_peer_and_head_flags() {
        let node_a = format!("enode://{}@10.0.0.1:30303", "aa".repeat(64));
        let node_b = format!("enode://{}@10.0.0.2:30303", "bb".repeat(64));
        let head_hash = "cc".repeat(32);
        let args = Args::parse_from([
            "sentinel",
            "--enode",
            &node_a,
            "--enode",
            &node_b,
            "--mainnet",
            "--target-peers",
            "15",
            "--max-concurrent-dials",
            "6",
            "--latest-block",
            "22000000",
            "--latest-block-hash",
            &head_hash,
        ]);
        assert!(args.is_multi_peer());
        assert_eq!(args.resolve_targets().unwrap().len(), 2);
        let mp = args.multi_peer_config();
        assert_eq!(mp.target_peers, 15);
        assert_eq!(mp.max_concurrent_dials, 6);
        let status = args.resolve_status().unwrap();
        assert_eq!(status.latest_block, 22_000_000);
        assert_eq!(status.latest_block_hash, [0xcc; 32]);
    }

    #[test]
    fn parses_live_discovery_flag_without_static_enodes() {
        let args = Args::parse_from([
            "sentinel",
            "--discover",
            "--mainnet",
            "--target-peers",
            "12",
        ]);
        assert!(args.discover);
        assert!(args.is_multi_peer());
        assert!(args.resolve_targets().unwrap().is_empty());
        assert_eq!(args.multi_peer_config().target_peers, 12);
    }
}
