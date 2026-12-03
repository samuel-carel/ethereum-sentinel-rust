use clap::Parser;
use ethereum_protocol::{
    ConnectionConfig, EthMessage, EthStatus, PeerInfo, SessionConfig, SessionManager,
};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tracing_subscriber::EnvFilter;
use tx_pipeline::{JsonlRecorder, PipelineConfig, TxPipeline, TxStats, unix_time_micros};

struct PipelineState {
    pipeline: TxPipeline,
    recorder: Option<JsonlRecorder>,
}

/// Locks the shared state, recovering it if a previous holder panicked.
fn lock_state(state: &Mutex<PipelineState>) -> MutexGuard<'_, PipelineState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

const LOCAL_NETWORK_ID: u64 = 1337;
const LOCAL_GENESIS_HASH: &str = "1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9";

#[derive(Parser, Debug)]
#[command(name = "sentinel")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:30303")]
    endpoint: SocketAddr,
    #[arg(long, required = true)]
    remote_id: String,
    #[arg(long, default_value_t = 15)]
    timeout: u64,
    #[arg(long, default_value_t = LOCAL_NETWORK_ID)]
    network_id: u64,
    #[arg(long, default_value = LOCAL_GENESIS_HASH)]
    genesis_hash: String,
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
    let remote_id: [u8; 64] = hex::decode(args.remote_id.trim_start_matches("0x"))?
        .try_into()
        .map_err(|id: Vec<u8>| {
            anyhow::anyhow!("remote node ID must be exactly 64 bytes, got {}", id.len())
        })?;
    let genesis_hash: [u8; 32] = hex::decode(args.genesis_hash.trim_start_matches("0x"))?
        .try_into()
        .map_err(|hash: Vec<u8>| {
            anyhow::anyhow!("genesis hash must be exactly 32 bytes, got {}", hash.len())
        })?;

    let local_status = EthStatus::for_local_genesis(args.network_id, genesis_hash);
    let connection_config = ConnectionConfig::new(args.endpoint, remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout));
    let session_config = SessionConfig::default()
        .with_ping_interval(Duration::from_secs(args.ping_interval))
        .with_inactivity_timeout(Duration::from_secs(args.inactivity_timeout))
        .with_backoff(
            Duration::from_secs(args.initial_backoff),
            Duration::from_secs(args.max_backoff),
        )
        .with_max_retries(args.max_retries);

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
        .run_with_replies(shutdown, move |peer, message| {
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
        })
        .await?;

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
}
