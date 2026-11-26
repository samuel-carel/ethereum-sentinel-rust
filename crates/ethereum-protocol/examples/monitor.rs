use clap::Parser;
use ethereum_protocol::{ConnectionConfig, EthMessage, EthStatus, EthereumConnection};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    endpoint: SocketAddr,
    #[arg(long)]
    remote_id: String,
    #[arg(long)]
    network_id: u64,
    #[arg(long)]
    genesis_hash: String,
    #[arg(long, default_value_t = 15)]
    timeout_secs: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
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

    // Replace this helper with a fork ID derived from the actual chain schedule when needed.
    let local_status = EthStatus::for_local_genesis(args.network_id, genesis_hash);
    let config = ConnectionConfig::new(args.endpoint, remote_id, local_status)
        .with_timeout(Duration::from_secs(args.timeout_secs));
    let mut connection = EthereumConnection::connect(config).await?;
    let peer = connection.peer_info();
    println!(
        "connected to eth/{} peer {} ({})",
        peer.eth_version,
        hex::encode(peer.node_id),
        peer.client_id
    );

    loop {
        tokio::select! {
            interrupt = tokio::signal::ctrl_c() => {
                interrupt?;
                break;
            }
            message = connection.receive() => match message? {
                EthMessage::NewPooledTransactionHashes { types, sizes, hashes } => {
                    println!("announced {} transactions", hashes.len());
                    for ((tx_type, size), hash) in types.iter().zip(sizes).zip(hashes) {
                        println!("  type={tx_type} size={size} hash=0x{}", hex::encode(hash));
                    }
                }
                EthMessage::Transactions(transactions) => {
                    println!("received {} full transactions", transactions.len());
                }
                EthMessage::GetPooledTransactions { request_id, hashes } => {
                    println!("peer requested {} transactions (request {request_id})", hashes.len());
                }
                EthMessage::PooledTransactions { request_id, transactions } => {
                    println!("received {} transactions for request {request_id}", transactions.len());
                }
                EthMessage::Other { code, payload } => {
                    println!("received untyped eth/69 message code={code}, {} RLP bytes", payload.len());
                }
            }
        }
    }
    connection.close().await?;
    Ok(())
}
