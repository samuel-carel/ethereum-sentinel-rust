mod control_plane;
mod execution_head;

use clap::Parser;
use control_plane::{
    ControlPlane, DashboardSnapshot, PeerAction, PeerCommand, PeerSnapshot, ServerSnapshot,
};
use ethereum_protocol::{
    ConnectionConfig, EthMessage, EthStatus, MultiPeerConfig, PeerEvent, PeerInfo, PeerPool,
    PeerTarget, PoolSnapshot, SessionAttemptRecord, SessionConfig, SessionManager, SessionOutcome,
    SharedStatus, run_peer_task,
};
use peer_discovery::bootnodes::load_bootnodes;
use peer_discovery::discovery::{dialable_endpoint, start_discovery};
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
use tracing_subscriber::prelude::*;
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
    /// Local address of the read-only control plane.
    #[arg(long, default_value_t = control_plane::default_bind_address())]
    control_plane_bind: SocketAddr,
    /// Disable the local control plane.
    #[arg(long)]
    no_control_plane: bool,
    /// Allow unauthenticated control-plane actions on a trusted development machine.
    #[arg(long, conflicts_with_all = ["no_control_plane", "control_viewer_token_file", "control_operator_token_file"])]
    local_dev: bool,
    /// File containing the control-plane read-only bearer token.
    #[arg(long)]
    control_viewer_token_file: Option<PathBuf>,
    /// File containing the control-plane operator bearer token.
    #[arg(long)]
    control_operator_token_file: Option<PathBuf>,
    /// Append control-plane actions to this JSONL file.
    #[arg(long)]
    control_audit_log: Option<PathBuf>,
    /// Trusted execution JSON-RPC endpoint used only for control-plane head monitoring.
    #[arg(long)]
    execution_rpc: Option<String>,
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
    if let Some((endpoint, remote_id)) = dialable_endpoint(&record, bootnode_ids) {
        out.push(PeerTarget {
            endpoint,
            remote_id,
        });
    }
}

#[derive(Clone, Copy)]
struct DiscoveryFilter {
    expected_fork_hash: Option<[u8; 4]>,
}

fn collect_discovered_targets(
    update: DiscoveryUpdate,
    bootnode_ids: &HashSet<[u8; 64]>,
    filter: DiscoveryFilter,
    out: &mut Vec<PeerTarget>,
    enr_filtered: &mut u64,
    seen_forks: &mut HashMap<[u8; 4], u64>,
) {
    match update {
        DiscoveryUpdate::EnrForkId(record, fork_id) => {
            *seen_forks.entry(fork_id.hash.0).or_insert(0) += 1;
            if let Some(expected) = filter.expected_fork_hash
                && fork_id.hash.0 != expected
            {
                *enr_filtered += 1;
                return;
            }
            push_valid_record(record, bootnode_ids, out);
        }
        DiscoveryUpdate::Added(record) | DiscoveryUpdate::DiscoveredAtCapacity(record) => {
            if filter.expected_fork_hash.is_none() {
                push_valid_record(record, bootnode_ids, out);
            }
        }
        DiscoveryUpdate::Batch(batch) => {
            for item in batch {
                collect_discovered_targets(
                    item,
                    bootnode_ids,
                    filter,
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
    filter: DiscoveryFilter,
    discovered_tx: mpsc::Sender<PeerTarget>,
    shutdown: Arc<AtomicBool>,
    control_plane: Option<ControlPlane>,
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
        enr_fork_filter = ?filter.expected_fork_hash.map(hex::encode),
        "discv4 live discovery started"
    );
    let mut updates = match discovery.update_stream().await {
        Ok(updates) => updates,
        Err(error) => {
            discovery.terminate();
            return Err(anyhow::anyhow!(
                "failed to open discv4 update stream: {error}"
            ));
        }
    };
    if let Some(panel) = &control_plane {
        panel.update(|snapshot| {
            snapshot.discovery.state = "running".to_owned();
            snapshot.discovery.rejected_candidates = filter.expected_fork_hash.map(|_| 0);
        });
        panel.record_event("discovery", "discovery started");
    }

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
                && filter.expected_fork_hash.is_none()
            {
                let mut batch = Vec::with_capacity(records.len());
                let mut ignored = 0u64;
                let mut ignored_forks = HashMap::new();
                for record in records {
                    collect_discovered_targets(
                        DiscoveryUpdate::Added(record),
                        &lookup_bootnodes,
                        filter,
                        &mut batch,
                        &mut ignored,
                        &mut ignored_forks,
                    );
                }
                for target in batch {
                    if !send_discovered(&lookup_tx, target, &lookup_shutdown).await {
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
                    filter,
                    &mut buffer,
                    &mut enr_filtered,
                    &mut seen_forks,
                );
                if let Some(panel) = &control_plane {
                    panel.update(|snapshot| {
                        snapshot.discovery.rejected_candidates =
                            filter.expected_fork_hash.map(|_| enr_filtered);
                    });
                }
                for target in buffer.drain(..) {
                    enr_accepted += 1;
                    if !send_discovered(&discovered_tx, target, &shutdown).await {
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

async fn send_discovered(
    sender: &mpsc::Sender<PeerTarget>,
    target: PeerTarget,
    shutdown: &AtomicBool,
) -> bool {
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return false;
        }
        match tokio::time::timeout(Duration::from_millis(200), sender.reserve()).await {
            Ok(Ok(permit)) => {
                if shutdown.load(Ordering::Relaxed) {
                    return false;
                }
                permit.send(target);
                return true;
            }
            Ok(Err(_)) => return false,
            Err(_) => {}
        }
    }
}

async fn supervise_discovery(
    bootnodes_path: Option<PathBuf>,
    filter: DiscoveryFilter,
    tx: mpsc::Sender<PeerTarget>,
    shutdown: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    panel: Option<ControlPlane>,
) {
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    while !shutdown.load(Ordering::Relaxed) {
        if paused.load(Ordering::Relaxed) {
            if let Some(panel) = &panel
                && panel.snapshot().discovery.state != "paused"
            {
                panel.update(|snapshot| snapshot.discovery.state = "paused".to_owned());
                panel.record_event("discovery", "discovery paused");
            }
            ticker.tick().await;
            continue;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let mut task = tokio::spawn(run_discovery_stream(
            bootnodes_path.clone(),
            filter,
            tx.clone(),
            Arc::clone(&stop),
            panel.clone(),
        ));
        let mut requested_stop = false;
        let result = loop {
            tokio::select! {
                result = &mut task => break result,
                _ = ticker.tick() => {
                    if shutdown.load(Ordering::Relaxed) || paused.load(Ordering::Relaxed) {
                        requested_stop = true;
                        stop.store(true, Ordering::Relaxed);
                        if let Some(panel) = &panel {
                            panel.update(|snapshot| snapshot.discovery.state = "pausing".to_owned());
                        }
                        match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
                            Ok(result) => break result,
                            Err(_) => {
                                task.abort();
                                tracing::error!("discovery did not stop in time");
                                if let Some(panel) = &panel {
                                    panel.update(|snapshot| snapshot.discovery.state = "failed".to_owned());
                                    panel.record_event("error", "discovery did not stop in time");
                                }
                                alive.store(false, Ordering::Relaxed);
                                return;
                            }
                        }
                    }
                }
            }
        };
        match result {
            Ok(Ok(())) if requested_stop => {}
            Ok(Ok(())) => {
                tracing::error!("discovery stopped unexpectedly");
                if let Some(panel) = &panel {
                    panel.update(|snapshot| snapshot.discovery.state = "failed".to_owned());
                    panel.record_event("error", "discovery stopped unexpectedly");
                }
                break;
            }
            Ok(Err(error)) => {
                tracing::error!(%error, "discovery stopped with error");
                if let Some(panel) = &panel {
                    panel.update(|snapshot| snapshot.discovery.state = "failed".to_owned());
                    panel.record_event("error", format!("discovery stopped: {error}"));
                }
                break;
            }
            Err(error) => {
                tracing::error!(%error, "discovery task failed");
                if let Some(panel) = &panel {
                    panel.update(|snapshot| snapshot.discovery.state = "failed".to_owned());
                    panel.record_event("error", format!("discovery task failed: {error}"));
                }
                break;
            }
        }
    }
    alive.store(false, Ordering::Relaxed);
    if shutdown.load(Ordering::Relaxed)
        && let Some(panel) = &panel
    {
        panel.update(|snapshot| snapshot.discovery.state = "stopped".to_owned());
    }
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

struct OrchestratorRuntime {
    state: Arc<Mutex<PipelineState>>,
    session_logger: Option<SessionJsonlLogger>,
    control_plane: Option<ControlPlane>,
    commands: mpsc::Receiver<PeerCommand>,
    discovery_control: Option<(Arc<AtomicBool>, Arc<AtomicBool>)>,
}

async fn run_multi_peer(
    targets: Vec<PeerTarget>,
    mut discovered_rx: Option<mpsc::Receiver<PeerTarget>>,
    local_status: EthStatus,
    config: MultiPeerConfig,
    shutdown: Arc<AtomicBool>,
    runtime: OrchestratorRuntime,
) -> anyhow::Result<PoolSnapshot> {
    let OrchestratorRuntime {
        state,
        mut session_logger,
        control_plane,
        mut commands,
        discovery_control,
    } = runtime;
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
    let started = Instant::now();
    let mut peer_snapshots: HashMap<[u8; 64], PeerSnapshot> = HashMap::new();
    let mut dialing_endpoints = HashMap::new();
    let mut running_targets: HashMap<[u8; 64], (PeerTarget, Arc<AtomicBool>)> = HashMap::new();
    let mut blocked: HashMap<[u8; 64], (PeerTarget, Option<Instant>)> = HashMap::new();
    let mut reconnecting = HashSet::new();
    let mut candidate_events = 0usize;
    let mut message_events = 0u64;
    let mut relay_drops = 0u64;

    loop {
        if !shutdown.load(Ordering::Relaxed) {
            for target in pool.next_dials(Instant::now()) {
                dialing_endpoints.insert(target.remote_id, target.endpoint);
                let peer_shutdown = Arc::new(AtomicBool::new(false));
                running_targets.insert(
                    target.remote_id,
                    (target.clone(), Arc::clone(&peer_shutdown)),
                );
                next_attempt += 1;
                tasks.spawn(run_peer_task(
                    target,
                    next_attempt,
                    shared_status.clone(),
                    config.clone(),
                    peer_shutdown,
                    events_tx.clone(),
                ));
            }
        } else {
            for (_, flag) in running_targets.values() {
                flag.store(true, Ordering::Relaxed);
            }
            if tasks.is_empty() {
                break;
            }
        }

        tokio::select! {
            discovered = recv_discovered(&mut discovered_rx), if !shutdown.load(Ordering::Relaxed) => {
                match discovered {
                    Some(target) => {
                        candidate_events += 1;
                        if !blocked.contains_key(&target.remote_id) {
                            pool.add_candidate(target);
                        }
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
                        if let Some(panel) = &control_plane {
                            panel.record_event("peer", format!("connected {} ({})", hex::encode(&node_id[..4]), peer.client_id));
                        }
                        peer_snapshots.insert(node_id, PeerSnapshot {
                            node_id: hex::encode(node_id),
                            endpoint: dialing_endpoints.remove(&node_id).map(|endpoint| endpoint.to_string()).unwrap_or_default(),
                            state: "connected".to_owned(),
                            client_id: Some(peer.client_id.clone()),
                            eth_version: Some(peer.eth_version),
                            ..PeerSnapshot::default()
                        });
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
                        message_events += 1;
                        if let Some(snapshot) = peer_snapshots.get_mut(&peer.node_id) {
                            snapshot.messages_received += 1;
                        }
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
                                relay_drops += 1;
                                tracing::debug!(
                                    target = %hex::encode(&target_id[..4]),
                                    "dropped relay message because target peer queue is full or closed"
                                );
                            }
                        }
                    }
                    PeerEvent::Ended { remote_id, record, disconnect_reason } => {
                        if let Some(panel) = &control_plane {
                            panel.record_event("peer", format!("{} ended: {}", record.endpoint, record.outcome.as_str()));
                        }
                        peer_snapshots.remove(&remote_id);
                        dialing_endpoints.remove(&remote_id);
                        {
                            let mut pipeline_state = lock_state(&state);
                            pipeline_state.pipeline.remove_peer(&remote_id);
                        }
                        let manually_stopped = running_targets.get(&remote_id).is_some_and(|(_, flag)| flag.load(Ordering::Relaxed));
                        pool.on_session_ended(
                            remote_id,
                            if manually_stopped { SessionOutcome::Shutdown } else { record.outcome },
                            disconnect_reason,
                            Instant::now(),
                        );
                        let running = running_targets.remove(&remote_id);
                        if blocked.contains_key(&remote_id) {
                            pool.remove_candidate(&remote_id);
                            if let Some((target, _)) = blocked.get(&remote_id) {
                                peer_snapshots.insert(remote_id, PeerSnapshot {
                                    node_id: hex::encode(remote_id),
                                    endpoint: target.endpoint.to_string(),
                                    state: "blocked".to_owned(),
                                    ..PeerSnapshot::default()
                                });
                            }
                        } else if reconnecting.remove(&remote_id)
                            && let Some((target, _)) = running
                        {
                            pool.remove_candidate(&remote_id);
                            pool.add_candidate(target);
                        }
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
            Some(command) = commands.recv(), if !shutdown.load(Ordering::Relaxed) => {
                if command.reply.is_closed() { continue; }
                let result = match command.action {
                    PeerAction::Add { enode } => match PeerTarget::parse_enode(&enode) {
                        Ok(target) if blocked.contains_key(&target.remote_id) => Err("peer is blocked".to_owned()),
                        Ok(target) => if pool.add_candidate(target) { Ok("peer queued".to_owned()) } else { Err("peer is already known or rejected".to_owned()) },
                        Err(error) => Err(format!("invalid enode: {error}")),
                    },
                    PeerAction::Disconnect { node_id } => {
                        match parse_node_id(&node_id) {
                            Ok(id) => match running_targets.get(&id) {
                                Some((target, flag)) => {
                                    blocked.insert(id, (target.clone(), None));
                                    reconnecting.remove(&id);
                                    pool.remove_candidate(&id);
                                    flag.store(true, Ordering::Relaxed);
                                    Ok("disconnect requested; peer remains blocked until reconnected".to_owned())
                                }
                                None => Err("peer has no running session".to_owned()),
                            },
                            Err(error) => Err(error.to_string()),
                        }
                    }
                    PeerAction::Ban { node_id, ttl_seconds } => {
                        if ttl_seconds == 0 || ttl_seconds > 30 * 24 * 3600 {
                            Err("ban TTL must be between 1 second and 30 days".to_owned())
                        } else {
                            match parse_node_id(&node_id) {
                                Ok(id) => match running_targets.get(&id).map(|(target, flag)| (target.clone(), Some(Arc::clone(flag)))).or_else(|| blocked.get(&id).map(|(target, _)| (target.clone(), None))) {
                                    Some((target, flag)) => {
                                        blocked.insert(id, (target, Some(Instant::now() + Duration::from_secs(ttl_seconds))));
                                        reconnecting.remove(&id);
                                        pool.remove_candidate(&id);
                                        if let Some(flag) = flag { flag.store(true, Ordering::Relaxed); }
                                        Ok("ban applied".to_owned())
                                    }
                                    None => Err("peer has no running or blocked session".to_owned()),
                                },
                                Err(error) => Err(error.to_string()),
                            }
                        }
                    }
                    PeerAction::Reconnect { node_id } => {
                        match parse_node_id(&node_id) {
                            Ok(id) => {
                                if let Some((target, _)) = blocked.remove(&id) {
                                    peer_snapshots.remove(&id);
                                    if running_targets.contains_key(&id) {
                                        reconnecting.insert(id);
                                    } else {
                                        pool.add_candidate(target);
                                    }
                                    Ok("peer unblocked and reconnect requested".to_owned())
                                } else if let Some((_, flag)) = running_targets.get(&id) {
                                    reconnecting.insert(id);
                                    flag.store(true, Ordering::Relaxed);
                                    Ok("reconnect requested".to_owned())
                                } else {
                                    Err("peer has no running or blocked session".to_owned())
                                }
                            }
                            Err(error) => Err(error.to_string()),
                        }
                    }
                    PeerAction::Unban { node_id } => {
                        match parse_node_id(&node_id) {
                            Ok(id) => {
                                if let Some((target, _)) = blocked.remove(&id) {
                                    peer_snapshots.remove(&id);
                                    if running_targets.contains_key(&id) {
                                        reconnecting.insert(id);
                                    } else {
                                        pool.add_candidate(target);
                                    }
                                    Ok("peer unblocked and reconnect requested".to_owned())
                                } else {
                                    Err("peer is not blocked".to_owned())
                                }
                            }
                            Err(error) => Err(error.to_string()),
                        }
                    }
                    PeerAction::Discovery { pause } => {
                        match &discovery_control {
                            Some((paused, alive)) if alive.load(Ordering::Relaxed) => {
                                paused.store(pause, Ordering::Relaxed);
                                Ok(if pause { "discovery pause requested" } else { "discovery resume requested" }.to_owned())
                            }
                            _ => Err("discovery is disabled or its supervisor has stopped".to_owned()),
                        }
                    }
                };
                let _ = command.reply.send(result);
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            _ = schedule_tick.tick() => {
                let expired: Vec<_> = blocked.iter().filter_map(|(id, (_, deadline))| deadline.filter(|deadline| *deadline <= Instant::now()).map(|_| *id)).collect();
                for id in expired {
                    if let Some((target, _)) = blocked.remove(&id) {
                        peer_snapshots.remove(&id);
                        if running_targets.contains_key(&id) { reconnecting.insert(id); }
                        else { pool.add_candidate(target); }
                    }
                }
                if let Some(control_plane) = &control_plane {
                    let stats = lock_state(&state).pipeline.stats();
                    let pool_state = pool.snapshot();
                    let head = shared_status.snapshot().latest_block;
                    control_plane.update(|snapshot| {
                        snapshot.server.uptime_seconds = started.elapsed().as_secs();
                        snapshot.server.head_block = head;
                        snapshot.pool = Some(control_plane::PoolSummary {
                            active: pool_state.active_peers,
                            dialing: pool_state.dialing_peers,
                            queued: pool_state.queued_candidates,
                            rejected: pool_state.rejected_peers,
                            total_attempts: pool_state.total_attempts,
                            total_connections: pool_state.total_connected,
                        });
                        snapshot.discovery.verified_candidates = candidate_events;
                        snapshot.peers = peer_snapshots.values().cloned().collect();
                        control_plane::update_health(snapshot, shutdown.load(Ordering::Relaxed));
                        snapshot.transactions.announcement_messages = stats.announcement_messages;
                        snapshot.transactions.eth_messages_received = message_events;
                        snapshot.transactions.relay_queue_drops = Some(relay_drops);
                        snapshot.transactions.hashes_announced = stats.hashes_announced;
                        snapshot.transactions.unique_transactions = stats.unique_transactions;
                        snapshot.transactions.duplicate_announcements = stats.duplicate_announcements;
                        snapshot.transactions.bodies_received = stats.bodies_received;
                        snapshot.transactions.fetch_requests = stats.fetch_requests;
                        snapshot.transactions.requests_served = stats.requests_served;
                        snapshot.transactions.relayed_bodies = stats.relayed_bodies;
                        snapshot.transactions.relayed_announcements = stats.relayed_announcements;
                        snapshot.transactions.cached_transactions = stats.cached;
                    });
                }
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
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (filter_layer, filter_handle) = tracing_subscriber::reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();
    anyhow::ensure!(
        !args.no_control_plane
            || (args.execution_rpc.is_none()
                && args.control_viewer_token_file.is_none()
                && args.control_operator_token_file.is_none()
                && args.control_audit_log.is_none()),
        "control-plane options cannot be used with --no-control-plane"
    );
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
    let (control_commands, control_command_rx) = mpsc::channel(32);
    let control_plane = if args.no_control_plane {
        None
    } else {
        let listener = ControlPlane::bind(args.control_plane_bind).await?;
        let mut panel = ControlPlane::new(
            DashboardSnapshot {
                server: ServerSnapshot {
                    state: "starting".to_owned(),
                    version: env!("CARGO_PKG_VERSION").to_owned(),
                    network_id: local_status.network_id,
                    genesis_hash: hex::encode(local_status.genesis_hash),
                    head_block: local_status.latest_block,
                    execution_rpc_configured: args.execution_rpc.is_some(),
                    ..ServerSnapshot::default()
                },
                discovery: control_plane::DiscoverySnapshot {
                    state: if args.discover {
                        "starting"
                    } else {
                        "disabled"
                    }
                    .to_owned(),
                    ..control_plane::DiscoverySnapshot::default()
                },
                ..DashboardSnapshot::default()
            },
            Arc::clone(&shutdown),
        );
        panel.configure_auth(
            args.control_viewer_token_file.as_deref(),
            args.control_operator_token_file.as_deref(),
            args.control_audit_log.as_deref(),
            args.local_dev,
        )?;
        if args.local_dev {
            eprintln!(
                "WARNING: --local-dev enables unauthenticated operator actions on loopback. Any local user or SSH tunnel can control Sentinel; never use this mode on a server."
            );
            if args.control_audit_log.is_none() {
                eprintln!("WARNING: no persistent control-plane audit log is configured.");
            }
        }
        panel.set_log_filter(filter_handle);
        if let Some(endpoint) = &args.execution_rpc {
            let url = reqwest::Url::parse(endpoint)?;
            anyhow::ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none(),
                "execution RPC must be an HTTP(S) URL without embedded credentials"
            );
            let client = execution_head::client()?;
            let endpoint = endpoint.clone();
            let network_id = local_status.network_id;
            let genesis_hash = local_status.genesis_hash;
            let rpc_panel = panel.clone();
            let rpc_shutdown = Arc::clone(&shutdown);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(15));
                while !rpc_shutdown.load(Ordering::Relaxed) {
                    interval.tick().await;
                    match execution_head::fetch(&client, &endpoint, network_id, genesis_hash).await
                    {
                        Ok(head) => rpc_panel.update(|snapshot| {
                            snapshot.server.execution_head = Some(head);
                            snapshot.server.execution_rpc_error = None;
                        }),
                        Err(error) => {
                            tracing::warn!(%error, "execution RPC head refresh failed");
                            let message = error.to_string();
                            if rpc_panel.snapshot().server.execution_rpc_error.as_deref()
                                != Some(&message)
                            {
                                rpc_panel.record_event(
                                    "error",
                                    format!("execution RPC head refresh failed: {message}"),
                                );
                            }
                            rpc_panel.update(|snapshot| {
                                snapshot.server.execution_rpc_error = Some(message)
                            });
                        }
                    }
                }
            });
        }
        if args.is_multi_peer() {
            panel.set_commands(control_commands);
        }
        let server = panel.clone();
        tokio::spawn(async move {
            if let Err(error) = server.serve(listener).await {
                tracing::error!(%error, "control plane stopped");
            }
        });
        let resource_panel = panel.clone();
        let resource_shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            let mut system = sysinfo::System::new();
            let pid = sysinfo::Pid::from_u32(std::process::id());
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            let mut sampled = false;
            loop {
                interval.tick().await;
                system.refresh_processes(sysinfo::ProcessesToUpdate::Some(&[pid]), true);
                let process = system.process(pid);
                resource_panel.update(|snapshot| {
                    snapshot.resources.process_cpu_percent = if sampled {
                        process.map(|p| p.cpu_usage())
                    } else {
                        None
                    };
                    snapshot.resources.resident_memory_bytes = process.map(|p| p.memory());
                });
                sampled = true;
                if resource_shutdown.load(Ordering::Relaxed) {
                    break;
                }
            }
        });
        Some(panel)
    };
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
        let (discovered_rx, discovery_handle, discovery_control) = if args.discover {
            let (tx, rx) = mpsc::channel::<PeerTarget>(1024);
            let bootnodes_path = args.bootnodes.clone();
            let expected_fork_hash =
                (args.mainnet || args.fork_hash.is_some()).then_some(local_status.fork_id.hash);
            let discovery_shutdown = Arc::clone(&shutdown);
            let panel = control_plane.clone();
            let paused = Arc::new(AtomicBool::new(false));
            let alive = Arc::new(AtomicBool::new(true));
            let handle = tokio::spawn(supervise_discovery(
                bootnodes_path,
                DiscoveryFilter { expected_fork_hash },
                tx,
                discovery_shutdown,
                Arc::clone(&paused),
                Arc::clone(&alive),
                panel,
            ));
            (Some(rx), Some(handle), Some((paused, alive)))
        } else {
            (None, None, None)
        };

        let pool_snapshot = run_multi_peer(
            targets,
            discovered_rx,
            local_status,
            args.multi_peer_config(),
            shutdown,
            OrchestratorRuntime {
                state: Arc::clone(&state),
                session_logger,
                control_plane,
                commands: control_command_rx,
                discovery_control,
            },
        )
        .await?;

        if let Some(handle) = discovery_handle
            && let Err(error) = tokio::time::timeout(Duration::from_secs(7), handle).await
        {
            tracing::error!(%error, "discovery supervisor did not stop in time");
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
    if let Some(panel) = control_plane.clone() {
        let state = Arc::clone(&state);
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            let started = Instant::now();
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticker.tick().await;
                let stats = lock_state(&state).pipeline.stats();
                panel.update(|snapshot| {
                    snapshot.server.uptime_seconds = started.elapsed().as_secs();
                    control_plane::update_health(snapshot, shutdown.load(Ordering::Relaxed));
                    snapshot.transactions.announcement_messages = stats.announcement_messages;
                    snapshot.transactions.hashes_announced = stats.hashes_announced;
                    snapshot.transactions.unique_transactions = stats.unique_transactions;
                    snapshot.transactions.duplicate_announcements = stats.duplicate_announcements;
                    snapshot.transactions.bodies_received = stats.bodies_received;
                    snapshot.transactions.fetch_requests = stats.fetch_requests;
                    snapshot.transactions.requests_served = stats.requests_served;
                    snapshot.transactions.relayed_bodies = stats.relayed_bodies;
                    snapshot.transactions.relayed_announcements = stats.relayed_announcements;
                    snapshot.transactions.cached_transactions = stats.cached;
                });
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
            }
        });
    }
    let connection_config = ConnectionConfig::new(target.endpoint, target.remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout));
    let session_config = args.session_config();

    let manager = SessionManager::new(connection_config, session_config);
    let callback_state = Arc::clone(&state);
    let message_panel = control_plane.clone();
    let attempt_panel = control_plane.clone();
    let endpoint = target.endpoint.to_string();
    let stats = manager
        .run_with_callbacks(
            shutdown,
            move |peer, message| {
                if let Some(panel) = &message_panel {
                    panel.update(|snapshot| {
                        if snapshot.peers.is_empty() {
                            snapshot.peers.push(PeerSnapshot {
                                node_id: hex::encode(peer.node_id),
                                endpoint: endpoint.clone(),
                                state: "connected".to_owned(),
                                client_id: Some(peer.client_id.clone()),
                                eth_version: Some(peer.eth_version),
                                ..PeerSnapshot::default()
                            });
                        }
                        snapshot.peers[0].messages_received += 1;
                        snapshot.transactions.eth_messages_received += 1;
                    });
                }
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
                if let Some(panel) = &attempt_panel {
                    panel.update(|snapshot| snapshot.peers.clear());
                }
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
    fn discovery_fork_filter_rejects_unverified_and_mismatched_candidates() {
        let record = reth_discv4::NodeRecord {
            id: concat!(
                "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
                "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
            )
            .parse()
            .unwrap(),
            address: "8.8.8.8".parse().unwrap(),
            tcp_port: 30303,
            udp_port: 30303,
        };
        let bootnodes = HashSet::new();
        let mut output = Vec::new();
        let mut filtered = 0;
        let mut forks = HashMap::new();
        collect_discovered_targets(
            DiscoveryUpdate::Batch(vec![
                DiscoveryUpdate::Added(record),
                DiscoveryUpdate::DiscoveredAtCapacity(record),
            ]),
            &bootnodes,
            DiscoveryFilter {
                expected_fork_hash: Some([1; 4]),
            },
            &mut output,
            &mut filtered,
            &mut forks,
        );
        assert!(output.is_empty());
        collect_discovered_targets(
            DiscoveryUpdate::Added(record),
            &bootnodes,
            DiscoveryFilter {
                expected_fork_hash: None,
            },
            &mut output,
            &mut filtered,
            &mut forks,
        );
        assert_eq!(output.len(), 1);
        assert_eq!(filtered, 0);

        output.clear();
        let bootnodes = HashSet::from([record.id.0]);
        collect_discovered_targets(
            DiscoveryUpdate::Added(record),
            &bootnodes,
            DiscoveryFilter {
                expected_fork_hash: None,
            },
            &mut output,
            &mut filtered,
            &mut forks,
        );
        assert!(output.is_empty());

        let fork_id = serde_json::from_value(serde_json::json!({
            "hash": [0, 0, 0, 0],
            "next": 0
        }))
        .unwrap();
        collect_discovered_targets(
            DiscoveryUpdate::EnrForkId(record, fork_id),
            &HashSet::new(),
            DiscoveryFilter {
                expected_fork_hash: Some([1; 4]),
            },
            &mut output,
            &mut filtered,
            &mut forks,
        );
        assert!(output.is_empty());
        assert_eq!(filtered, 1);
        collect_discovered_targets(
            DiscoveryUpdate::EnrForkId(record, fork_id),
            &HashSet::new(),
            DiscoveryFilter {
                expected_fork_hash: Some([0; 4]),
            },
            &mut output,
            &mut filtered,
            &mut forks,
        );
        assert_eq!(output.len(), 1);
    }

    #[test]
    fn removed_unverified_discovery_option_is_rejected() {
        assert!(
            Args::try_parse_from(["sentinel", "--discover", "--discovery-allow-unverified"])
                .is_err()
        );
    }

    #[tokio::test]
    async fn discovery_send_stops_when_queue_is_full() {
        let (sender, _receiver) = mpsc::channel(1);
        let target = PeerTarget {
            endpoint: "127.0.0.1:30303".parse().unwrap(),
            remote_id: [1; 64],
        };
        sender.send(target.clone()).await.unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let send_stop = Arc::clone(&stop);
        let send = tokio::spawn(async move { send_discovered(&sender, target, &send_stop).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.store(true, Ordering::Relaxed);
        assert!(
            !tokio::time::timeout(Duration::from_secs(2), send)
                .await
                .unwrap()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn discovery_supervisor_stops_and_restarts_on_pause() {
        let directory = tempfile::tempdir().unwrap();
        let bootnodes = directory.path().join("bootnodes.txt");
        let dummy = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        std::fs::write(
            &bootnodes,
            format!(
                "enode://{}@127.0.0.1:{}\n",
                concat!(
                    "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
                    "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
                ),
                dummy.local_addr().unwrap().port()
            ),
        )
        .unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let paused = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(true));
        let panel = ControlPlane::new(DashboardSnapshot::default(), Arc::clone(&shutdown));
        let (sender, _receiver) = mpsc::channel(16);
        let task = tokio::spawn(supervise_discovery(
            Some(bootnodes),
            DiscoveryFilter {
                expected_fork_hash: Some([1; 4]),
            },
            sender,
            Arc::clone(&shutdown),
            Arc::clone(&paused),
            Arc::clone(&alive),
            Some(panel.clone()),
        ));
        let wait_for = |state: &'static str| {
            let panel = panel.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(8), async {
                    while panel.snapshot().discovery.state != state {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .unwrap();
            }
        };
        wait_for("running").await;
        assert_eq!(panel.snapshot().discovery.rejected_candidates, Some(0));
        paused.store(true, Ordering::Relaxed);
        wait_for("paused").await;
        paused.store(false, Ordering::Relaxed);
        wait_for("running").await;
        shutdown.store(true, Ordering::Relaxed);
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .unwrap()
            .unwrap();
        assert!(!alive.load(Ordering::Relaxed));
        assert_eq!(panel.snapshot().discovery.state, "stopped");
    }

    #[tokio::test]
    async fn ban_prevents_redial_until_unbanned() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let id = parse_node_id(concat!(
            "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
            "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
        ))
        .unwrap();
        let target = PeerTarget {
            endpoint: listener.local_addr().unwrap(),
            remote_id: id,
        };
        let config = MultiPeerConfig {
            target_peers: 1,
            connect_timeout: Duration::from_secs(2),
            dial_cooldown: Duration::from_millis(10),
            ..MultiPeerConfig::default()
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let state = Arc::new(Mutex::new(PipelineState {
            pipeline: TxPipeline::new(PipelineConfig::default()),
            recorder: None,
        }));
        let (sender, receiver) = mpsc::channel(8);
        let pool_shutdown = Arc::clone(&shutdown);
        let task = tokio::spawn(run_multi_peer(
            vec![],
            None,
            EthStatus::for_local_genesis(1, [1; 32]),
            config,
            pool_shutdown,
            OrchestratorRuntime {
                state,
                session_logger: None,
                control_plane: None,
                commands: receiver,
                discovery_control: None,
            },
        ));
        let send = |action| {
            let sender = sender.clone();
            async move {
                let (reply, result) = tokio::sync::oneshot::channel();
                sender.send(PeerCommand { action, reply }).await.unwrap();
                tokio::time::timeout(Duration::from_secs(2), result)
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        let node_id = hex::encode(id);
        assert!(
            send(PeerAction::Add {
                enode: "invalid".to_owned()
            })
            .await
            .is_err()
        );
        assert!(
            send(PeerAction::Add {
                enode: format!("enode://{node_id}@{}", target.endpoint)
            })
            .await
            .is_ok()
        );
        let (first_connection, _) = tokio::time::timeout(Duration::from_secs(4), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(
            send(PeerAction::Ban {
                node_id: node_id.clone(),
                ttl_seconds: 30
            })
            .await
            .is_ok()
        );
        drop(first_connection);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .is_err()
        );
        assert!(
            send(PeerAction::Unban {
                node_id: node_id.clone()
            })
            .await
            .is_ok()
        );
        let (second_connection, _) =
            tokio::time::timeout(Duration::from_secs(4), listener.accept())
                .await
                .unwrap()
                .unwrap();
        assert!(
            send(PeerAction::Reconnect {
                node_id: node_id.clone()
            })
            .await
            .is_ok()
        );
        drop(second_connection);
        let (third_connection, _) = tokio::time::timeout(Duration::from_secs(4), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(
            send(PeerAction::Disconnect {
                node_id: node_id.clone()
            })
            .await
            .is_ok()
        );
        drop(third_connection);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .is_err()
        );
        assert!(
            send(PeerAction::Ban {
                node_id,
                ttl_seconds: 1
            })
            .await
            .is_ok()
        );
        let (fourth_connection, _) =
            tokio::time::timeout(Duration::from_secs(4), listener.accept())
                .await
                .unwrap()
                .unwrap();
        shutdown.store(true, Ordering::Relaxed);
        drop(fourth_connection);
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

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
    fn local_dev_requires_explicit_flag_and_rejects_incompatible_options() {
        let node = "aa".repeat(64);
        let args = Args::try_parse_from(["sentinel", "--remote-id", &node]).unwrap();
        assert!(!args.local_dev);
        let args = Args::try_parse_from(["sentinel", "--remote-id", &node, "--local-dev"]).unwrap();
        assert!(args.local_dev);
        for option in [
            "--control-viewer-token-file",
            "--control-operator-token-file",
        ] {
            assert!(
                Args::try_parse_from([
                    "sentinel",
                    "--remote-id",
                    &node,
                    "--local-dev",
                    option,
                    "token"
                ])
                .is_err()
            );
        }
        assert!(
            Args::try_parse_from([
                "sentinel",
                "--remote-id",
                &node,
                "--local-dev",
                "--no-control-plane"
            ])
            .is_err()
        );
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
