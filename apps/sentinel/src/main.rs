use clap::Parser;
use ethereum_protocol::{ConnectionConfig, EthStatus, EthereumConnection};
use std::net::SocketAddr;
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
    let config = ConnectionConfig::new(args.endpoint, remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout));

    let connection = EthereumConnection::connect(config).await?;
    connection.close().await?;
    Ok(())
}
