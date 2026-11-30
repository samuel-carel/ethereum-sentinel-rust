use clap::Parser;
use ethereum_protocol::{
    ConnectionConfig, EthMessage, EthStatus, PeerInfo, SessionConfig, SessionManager,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing_subscriber::EnvFilter;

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

    let manager = SessionManager::new(connection_config, session_config);
    let stats = manager.run(shutdown, log_incoming_message).await?;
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
}
