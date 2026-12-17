use clap::Parser;
use ethereum_protocol::{
    ConnectionConfig, EthMessage, EthStatus, PeerInfo, SessionAttemptRecord, SessionConfig,
    SessionManager,
};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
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

#[derive(Parser, Debug)]
#[command(name = "sentinel")]
struct Args {
    /// Target peer enode URL (enode://<128-hex-id>@<ip>:<port>), overrides --endpoint and --remote-id.
    #[arg(long)]
    enode: Option<String>,
    #[arg(long, default_value = "127.0.0.1:30303")]
    endpoint: SocketAddr,
    #[arg(long, required_unless_present = "enode")]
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

    fn resolve_target(&self) -> anyhow::Result<(SocketAddr, [u8; 64])> {
        if let Some(enode) = &self.enode {
            return parse_enode(enode);
        }
        let remote_id_hex = self
            .remote_id
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("either --enode or --remote-id must be provided"))?;
        let remote_id = parse_node_id(remote_id_hex)?;
        Ok((self.endpoint, remote_id))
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
        Ok(status)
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

fn parse_enode(raw: &str) -> anyhow::Result<(SocketAddr, [u8; 64])> {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("enode://")
        .ok_or_else(|| anyhow::anyhow!("enode URL must start with enode://"))?;
    let (id_part, addr_and_query) = without_scheme
        .split_once('@')
        .ok_or_else(|| anyhow::anyhow!("enode URL must contain '@' between node ID and host"))?;
    let addr_part = addr_and_query.split('?').next().unwrap_or(addr_and_query);
    let remote_id = parse_node_id(id_part)?;
    let endpoint: SocketAddr = addr_part
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid enode socket address '{addr_part}': {error}"))?;
    Ok((endpoint, remote_id))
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
                "received eth/69 message"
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let (endpoint, remote_id) = args.resolve_target()?;
    let local_status = args.resolve_status()?;
    let connection_config = ConnectionConfig::new(endpoint, remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout));
    let session_config = SessionConfig::default()
        .with_ping_interval(Duration::from_secs(args.ping_interval))
        .with_inactivity_timeout(Duration::from_secs(args.inactivity_timeout))
        .with_backoff(
            Duration::from_secs(args.initial_backoff),
            Duration::from_secs(args.max_backoff),
        )
        .with_max_retries(args.max_retries);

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
    // Shared between the session callback and the statistics timer, which must
    // keep reporting even when no transaction message arrives.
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
            ticker.tick().await; // the first tick completes immediately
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
                    // The session manager drives a single peer for now; relay
                    // messages are sent once multi-peer management lands.
                    tracing::debug!(
                        messages = actions.relay.len(),
                        "relay planned for other peers"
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
        assert_eq!(args.session_log, Some(PathBuf::from("sessions.jsonl")));
        assert_eq!(args.max_duration, Some(30));
        let (endpoint, node_id) = args.resolve_target().unwrap();
        assert_eq!(endpoint, "127.0.0.1:30303".parse::<SocketAddr>().unwrap());
        assert_eq!(node_id, [0xbb; 64]);
        let status = args.resolve_status().unwrap();
        assert_eq!(status.network_id, MAINNET_NETWORK_ID);
        assert_eq!(status.fork_id.hash, [0x07, 0xc9, 0x46, 0x2e]);
    }
}
