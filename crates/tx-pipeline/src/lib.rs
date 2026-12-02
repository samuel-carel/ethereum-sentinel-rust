//! Transaction pipeline for the Ethereum sentinel.
//!
//! This crate sits between the network sessions and the measurement output. It
//! receives eth/69 transaction messages from peers and decides what to do with
//! them, without performing any I/O itself:
//!
//! - **Reception**: full transactions (`Transactions`, `PooledTransactions`) and
//!   hash announcements (`NewPooledTransactionHashes`) are turned into
//!   [`ReceptionRecord`]s, one per transaction per peer, with a wall-clock
//!   timestamp suitable for cross-region comparison.
//! - **Deduplication**: a bounded [`SeenCache`] remembers which hashes were
//!   already observed, so each transaction is fetched and relayed once.
//! - **Fetching**: unknown announced hashes are requested with
//!   `GetPooledTransactions`.
//! - **Relay planning**: new transactions are scheduled for the other peers
//!   following the Geth strategy (full body to √n peers, announcement to the
//!   rest, blob and large transactions announced only).
//! - **Serving**: `GetPooledTransactions` requests are answered from the cache.
//!
//! The pipeline is "sans-IO": callers feed it messages and receive
//! [`Actions`] describing what to send to whom. This keeps every rule unit
//! testable and lets the session/peer-management code own the sockets.

mod hash;
mod known;
mod pipeline;
mod record;
mod seen;

pub use hash::{BLOB_TX_TYPE, transaction_hash, transaction_type};
pub use known::KnownSet;
pub use pipeline::{Actions, PeerId, PipelineConfig, TxPipeline, TxStats};
pub use record::{JsonlRecorder, ReceptionKind, ReceptionRecord, unix_time_micros};
pub use seen::{SeenCache, SeenEntry};
