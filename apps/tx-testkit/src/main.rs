//! Local test tools for the transaction pipeline.
//!
//! - `address`: prints the test account address (to fund it in a genesis file).
//! - `send`: signs EIP-1559 test transfers and submits them to a local node.
//! - `verify`: checks that the sentinel received every sent transaction.

mod account;
mod rpc;
mod verify;

use account::{DEFAULT_SEED, TestAccount, Transfer};
use anyhow::{Context, ensure};
use clap::{Parser, Subcommand};
use ethereum_protocol::Transaction;
use rpc::{RpcClient, parse_quantity};
use serde_json::json;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tx_pipeline::{transaction_hash, unix_time_micros};

const GWEI: u64 = 1_000_000_000;

#[derive(Parser, Debug)]
#[command(name = "tx-testkit")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Print the address of the test account.
    Address {
        #[arg(long, default_value = DEFAULT_SEED)]
        seed: String,
    },
    /// Sign test transfers and submit them with eth_sendRawTransaction.
    Send {
        /// JSON-RPC endpoint of the local node (loopback only).
        #[arg(long, default_value = "127.0.0.1:8545")]
        rpc: SocketAddr,
        #[arg(long, default_value = DEFAULT_SEED)]
        seed: String,
        #[arg(long, default_value_t = 1337)]
        chain_id: u64,
        /// Number of transactions to send.
        #[arg(long, default_value_t = 20)]
        count: u64,
        /// Delay between two transactions, in milliseconds.
        #[arg(long, default_value_t = 500)]
        interval_ms: u64,
        #[arg(long, default_value_t = 20)]
        max_fee_gwei: u64,
        #[arg(long, default_value_t = 1)]
        priority_fee_gwei: u64,
        /// Bytes of calldata per transaction. Above ~4,000 the node only
        /// announces the transaction, which exercises the fetch path.
        #[arg(long, default_value_t = 0)]
        data_bytes: usize,
        /// One JSON line per sent transaction (ts_us, hash, nonce).
        #[arg(long, default_value = "sent.jsonl")]
        out: PathBuf,
    },
    /// Compare sent transactions with sentinel receptions.
    Verify {
        #[arg(long, default_value = "sent.jsonl")]
        sent: PathBuf,
        #[arg(long, default_value = "receptions.jsonl")]
        receptions: PathBuf,
    },
}

/// Recipient of the test transfers: an address nobody controls.
const BURN_ADDRESS: [u8; 20] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xde, 0xad,
];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Address { seed } => {
            println!("{}", TestAccount::from_seed(&seed)?.address_hex());
        }
        Command::Send {
            rpc,
            seed,
            chain_id,
            count,
            interval_ms,
            max_fee_gwei,
            priority_fee_gwei,
            data_bytes,
            out,
        } => {
            let account = TestAccount::from_seed(&seed)?;
            let mut client = RpcClient::new(rpc)?;
            let network_chain_id = parse_quantity(&client.call("eth_chainId", json!([])).await?)?;
            ensure!(
                network_chain_id == chain_id,
                "node chain ID is {network_chain_id}, expected {chain_id}: refusing to send"
            );
            let balance = client
                .call("eth_getBalance", json!([account.address_hex(), "latest"]))
                .await?;
            ensure!(
                balance.as_str() != Some("0x0"),
                "test account {} has no balance: start Geth with the funded genesis",
                account.address_hex()
            );
            let mut nonce = parse_quantity(
                &client
                    .call(
                        "eth_getTransactionCount",
                        json!([account.address_hex(), "pending"]),
                    )
                    .await?,
            )?;

            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&out)
                .with_context(|| format!("opening {}", out.display()))?;
            let mut writer = BufWriter::new(file);
            println!(
                "Sending {count} transactions from {} (starting nonce {nonce})",
                account.address_hex()
            );

            for index in 0..count {
                let envelope = account.sign_transfer(&Transfer {
                    chain_id,
                    nonce,
                    max_priority_fee_per_gas: priority_fee_gwei * GWEI,
                    max_fee_per_gas: max_fee_gwei * GWEI,
                    gas_limit: Transfer::gas_for_data(data_bytes),
                    to: BURN_ADDRESS,
                    value: 1,
                    // Non-zero bytes, varied per transaction.
                    data: (0..data_bytes)
                        .map(|byte| (byte as u64 + nonce) as u8 | 1)
                        .collect(),
                });
                let hash = format!(
                    "0x{}",
                    hex::encode(transaction_hash(&Transaction {
                        encoded: envelope.clone()
                    }))
                );
                let ts_us = unix_time_micros();
                let returned = client
                    .call(
                        "eth_sendRawTransaction",
                        json!([format!("0x{}", hex::encode(&envelope))]),
                    )
                    .await?;
                ensure!(
                    returned.as_str() == Some(hash.as_str()),
                    "node returned hash {returned}, computed {hash}"
                );
                serde_json::to_writer(
                    &mut writer,
                    &json!({"ts_us": ts_us, "hash": hash, "nonce": nonce}),
                )?;
                writer.write_all(b"\n")?;
                writer.flush()?;
                println!("[{}/{count}] nonce {nonce} {hash}", index + 1);
                nonce += 1;
                if index + 1 < count {
                    tokio::time::sleep(Duration::from_millis(interval_ms)).await;
                }
            }
            println!("Sent transactions written to {}", out.display());
        }
        Command::Verify { sent, receptions } => {
            let report = verify::compare_files(&sent, &receptions)?;
            report.print();
            if !report.missing.is_empty() {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}
