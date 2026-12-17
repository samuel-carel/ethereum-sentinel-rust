use crate::config::ConnectionConfig;
use crate::connection::{EthereumConnection, PeerInfo};
use crate::devp2p::{
    self, DISCONNECT_MESSAGE_CODE, DisconnectReason, ETH_MESSAGE_OFFSET, PING_MESSAGE_CODE,
    PONG_MESSAGE_CODE,
};
use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_message::{self, EthMessage};
use crate::eth_status::EthStatus;
use crate::rlpx::{RlpxReader, RlpxWriter};
use crate::session::{
    SessionAttemptRecord, SessionConfig, SessionOutcome, build_peer_response,
    classify_client_family,
};
use anyhow::Context;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{interval, timeout};

const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// A peer endpoint and 64-byte secp256k1 node ID ready to dial.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerTarget {
    pub endpoint: SocketAddr,
    pub remote_id: [u8; 64],
}

impl PeerTarget {
    pub fn parse_enode(raw: &str) -> anyhow::Result<Self> {
        let trimmed = raw.trim();
        let without_scheme = trimmed
            .strip_prefix("enode://")
            .ok_or_else(|| anyhow::anyhow!("enode URL must start with enode://"))?;
        let (id_part, addr_and_query) = without_scheme.split_once('@').ok_or_else(|| {
            anyhow::anyhow!("enode URL must contain '@' between node ID and host")
        })?;
        let addr_part = addr_and_query.split('?').next().unwrap_or(addr_and_query);
        let remote_id: [u8; 64] = hex::decode(id_part.trim().trim_start_matches("0x"))
            .context("decoding enode node ID")?
            .try_into()
            .map_err(|bytes: Vec<u8>| {
                anyhow::anyhow!("enode node ID must be 64 bytes, got {}", bytes.len())
            })?;
        let endpoint: SocketAddr = addr_part.parse().map_err(|error| {
            anyhow::anyhow!("invalid enode socket address '{addr_part}': {error}")
        })?;
        Ok(Self {
            endpoint,
            remote_id,
        })
    }
}

/// Configuration for concurrent multi-peer session management.
#[derive(Clone, Debug)]
pub struct MultiPeerConfig {
    pub target_peers: usize,
    pub max_concurrent_dials: usize,
    pub dial_cooldown: Duration,
    pub too_many_peers_cooldown: Duration,
    pub outbound_queue_capacity: usize,
    pub connect_timeout: Duration,
    pub client_id: String,
    pub session_config: SessionConfig,
}

impl Default for MultiPeerConfig {
    fn default() -> Self {
        Self {
            target_peers: 10,
            max_concurrent_dials: 8,
            dial_cooldown: Duration::from_secs(30),
            too_many_peers_cooldown: Duration::from_secs(120),
            outbound_queue_capacity: 128,
            connect_timeout: Duration::from_secs(10),
            client_id: "ethereum-sentinel/0.1.0".to_owned(),
            session_config: SessionConfig::default(),
        }
    }
}

/// Snapshot of the multi-peer pool state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PoolSnapshot {
    pub active_peers: usize,
    pub dialing_peers: usize,
    pub queued_candidates: usize,
    pub rejected_peers: usize,
    pub total_connected: u64,
    pub total_attempts: u64,
}

/// Shared local `EthStatus` that updates its head monotonically as valid peers report newer blocks.
#[derive(Clone, Debug)]
pub struct SharedStatus {
    inner: Arc<RwLock<EthStatus>>,
}

impl SharedStatus {
    pub fn new(initial: EthStatus) -> Self {
        Self {
            inner: Arc::new(RwLock::new(initial)),
        }
    }

    pub fn snapshot(&self) -> EthStatus {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Updates `latest_block` and `latest_block_hash` when a validated peer reports a newer head.
    /// Returns `true` if the local head advanced.
    pub fn observe_peer_status(&self, remote: &EthStatus) -> bool {
        if remote.latest_block == 0 || remote.latest_block_hash == [0; 32] {
            return false;
        }
        let mut status = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if remote.network_id != status.network_id || remote.genesis_hash != status.genesis_hash {
            return false;
        }
        if remote.latest_block > status.latest_block {
            status.latest_block = remote.latest_block;
            status.latest_block_hash = remote.latest_block_hash;
            return true;
        }
        false
    }
}

/// Sans-IO peer scheduling, rotation, cooldown, and rejection state machine.
pub struct PeerPool {
    config: MultiPeerConfig,
    fresh_candidates: VecDeque<PeerTarget>,
    retry_candidates: VecDeque<PeerTarget>,
    queued_ids: HashSet<[u8; 64]>,
    dialing: HashMap<[u8; 64], PeerTarget>,
    active: HashMap<[u8; 64], ActivePeer>,
    cooldowns: HashMap<[u8; 64], Instant>,
    rejected: HashSet<[u8; 64]>,
    total_connected: u64,
    total_attempts: u64,
}

struct ActivePeer {
    target: PeerTarget,
    info: PeerInfo,
    outbound_tx: mpsc::Sender<EthMessage>,
}

impl PeerPool {
    pub fn new(config: MultiPeerConfig) -> Self {
        Self {
            config,
            fresh_candidates: VecDeque::new(),
            retry_candidates: VecDeque::new(),
            queued_ids: HashSet::new(),
            dialing: HashMap::new(),
            active: HashMap::new(),
            cooldowns: HashMap::new(),
            rejected: HashSet::new(),
            total_connected: 0,
            total_attempts: 0,
        }
    }

    /// Enqueues a fresh candidate peer if it is not already queued, dialing, active, or rejected.
    pub fn add_candidate(&mut self, target: PeerTarget) -> bool {
        let id = target.remote_id;
        if self.rejected.contains(&id)
            || self.active.contains_key(&id)
            || self.dialing.contains_key(&id)
            || self.queued_ids.contains(&id)
        {
            return false;
        }
        self.queued_ids.insert(id);
        self.fresh_candidates.push_back(target);
        true
    }

    /// Remove a queued candidate and its cooldown without affecting active sessions.
    pub fn remove_candidate(&mut self, id: &[u8; 64]) -> bool {
        let removed = self.queued_ids.remove(id);
        self.fresh_candidates
            .retain(|candidate| &candidate.remote_id != id);
        self.retry_candidates
            .retain(|candidate| &candidate.remote_id != id);
        self.cooldowns.remove(id);
        removed
    }

    /// Selects the next batch of peers to dial while `active < target_peers`,
    /// always prioritizing fresh candidates over retries.
    pub fn next_dials(&mut self, now: Instant) -> Vec<PeerTarget> {
        if self.active.len() >= self.config.target_peers {
            return Vec::new();
        }
        let limit = self
            .config
            .max_concurrent_dials
            .saturating_sub(self.dialing.len());
        if limit == 0 {
            return Vec::new();
        }

        let mut selected = Vec::with_capacity(limit);
        while selected.len() < limit {
            let Some(candidate) = self.fresh_candidates.pop_front() else {
                break;
            };
            let id = candidate.remote_id;
            self.queued_ids.remove(&id);
            if self.rejected.contains(&id)
                || self.active.contains_key(&id)
                || self.dialing.contains_key(&id)
            {
                continue;
            }
            self.cooldowns.remove(&id);
            self.dialing.insert(id, candidate.clone());
            self.total_attempts += 1;
            selected.push(candidate);
        }

        let retries_len = self.retry_candidates.len();
        for _ in 0..retries_len {
            if selected.len() >= limit {
                break;
            }
            let Some(candidate) = self.retry_candidates.pop_front() else {
                break;
            };
            let id = candidate.remote_id;
            if self.rejected.contains(&id)
                || self.active.contains_key(&id)
                || self.dialing.contains_key(&id)
            {
                self.queued_ids.remove(&id);
                continue;
            }
            if let Some(&ready_at) = self.cooldowns.get(&id)
                && now < ready_at
            {
                self.retry_candidates.push_back(candidate);
                continue;
            }
            self.queued_ids.remove(&id);
            self.cooldowns.remove(&id);
            self.dialing.insert(id, candidate.clone());
            self.total_attempts += 1;
            selected.push(candidate);
        }

        selected
    }

    pub fn on_connected(&mut self, info: PeerInfo, outbound_tx: mpsc::Sender<EthMessage>) {
        let id = info.node_id;
        let target = self.dialing.remove(&id).unwrap_or(PeerTarget {
            endpoint: SocketAddr::from(([0, 0, 0, 0], 0)),
            remote_id: id,
        });
        self.total_connected += 1;
        self.active.insert(
            id,
            ActivePeer {
                target,
                info,
                outbound_tx,
            },
        );
    }

    pub fn on_session_ended(
        &mut self,
        remote_id: [u8; 64],
        outcome: SessionOutcome,
        disconnect_reason: Option<DisconnectReason>,
        now: Instant,
    ) {
        let target = self
            .active
            .remove(&remote_id)
            .map(|peer| peer.target)
            .or_else(|| self.dialing.remove(&remote_id));

        if matches!(
            outcome,
            SessionOutcome::Incompatible | SessionOutcome::FatalError
        ) {
            self.rejected.insert(remote_id);
            self.cooldowns.remove(&remote_id);
            return;
        }

        if outcome == SessionOutcome::Shutdown {
            return;
        }

        let cooldown = if disconnect_reason == Some(DisconnectReason::TooManyPeers) {
            self.config.too_many_peers_cooldown
        } else {
            self.config.dial_cooldown
        };
        self.cooldowns.insert(remote_id, now + cooldown);

        if let Some(target) = target
            && !self.rejected.contains(&remote_id)
            && !self.queued_ids.contains(&remote_id)
        {
            self.queued_ids.insert(remote_id);
            self.retry_candidates.push_back(target);
        }
    }

    pub fn try_send(&self, peer_id: &[u8; 64], message: EthMessage) -> bool {
        let Some(active) = self.active.get(peer_id) else {
            return false;
        };
        active.outbound_tx.try_send(message).is_ok()
    }

    pub fn active_peer_info(&self, peer_id: &[u8; 64]) -> Option<&PeerInfo> {
        self.active.get(peer_id).map(|peer| &peer.info)
    }

    pub fn snapshot(&self) -> PoolSnapshot {
        PoolSnapshot {
            active_peers: self.active.len(),
            dialing_peers: self.dialing.len(),
            queued_candidates: self.fresh_candidates.len() + self.retry_candidates.len(),
            rejected_peers: self.rejected.len(),
            total_connected: self.total_connected,
            total_attempts: self.total_attempts,
        }
    }
}

/// Events emitted by concurrent peer session tasks to the orchestrator.
pub enum PeerEvent {
    Connected {
        peer: PeerInfo,
        outbound_tx: mpsc::Sender<EthMessage>,
    },
    Message {
        peer: PeerInfo,
        message: EthMessage,
    },
    Ended {
        remote_id: [u8; 64],
        record: SessionAttemptRecord,
        disconnect_reason: Option<DisconnectReason>,
    },
}

enum WriterCommand {
    SendEth(EthMessage),
    SendPing,
    SendPong,
    Close,
}

enum InboundEvent {
    Activity,
    Message(EthMessage),
    Closed(Result<()>),
}

/// Runs a single peer connection attempt and, if established, maintains a full-duplex
/// keepalive session until disconnect or graceful shutdown.
pub async fn run_peer_task(
    target: PeerTarget,
    attempt: u64,
    shared_status: SharedStatus,
    config: MultiPeerConfig,
    shutdown: Arc<AtomicBool>,
    events_tx: mpsc::Sender<PeerEvent>,
) {
    let started_at_unix_ms = unix_time_millis();
    let started_instant = Instant::now();
    let endpoint_str = target.endpoint.to_string();
    let remote_id_hex = hex::encode(target.remote_id);
    let connection_config =
        ConnectionConfig::new(target.endpoint, target.remote_id, shared_status.snapshot())
            .with_timeout(config.connect_timeout)
            .with_client_id(config.client_id.clone());

    let connection = match EthereumConnection::connect(connection_config).await {
        Ok(connection) => connection,
        Err(error) => {
            let outcome = classify_handshake_outcome(&error);
            let disconnect_reason = error.disconnect_reason();
            let record = build_record(
                attempt,
                started_at_unix_ms,
                started_instant.elapsed(),
                &endpoint_str,
                &remote_id_hex,
                outcome,
                None,
                0,
                0,
                0,
                Some(&error),
            );
            let _ = events_tx
                .send(PeerEvent::Ended {
                    remote_id: target.remote_id,
                    record,
                    disconnect_reason,
                })
                .await;
            return;
        }
    };

    let peer_snapshot = connection.peer_info().clone();
    if shared_status.observe_peer_status(&peer_snapshot.status) {
        tracing::info!(
            stage = "MAINNET_HEAD_UPDATED",
            latest_block = peer_snapshot.status.latest_block,
            latest_block_hash = %hex::encode(peer_snapshot.status.latest_block_hash),
            source_client = %peer_snapshot.client_id,
            "updated local ETH_STATUS head from validated peer"
        );
    }

    let (outbound_tx, outbound_rx) = mpsc::channel(config.outbound_queue_capacity);
    if events_tx
        .send(PeerEvent::Connected {
            peer: peer_snapshot.clone(),
            outbound_tx,
        })
        .await
        .is_err()
    {
        let _ = connection.close().await;
        return;
    }

    let (messages_received, pings_sent, requests_answered, loop_result) = run_duplex_session(
        connection,
        &config.session_config,
        &shutdown,
        outbound_rx,
        &events_tx,
    )
    .await;

    let (outcome, error_ref, disconnect_reason) = if shutdown.load(Ordering::Relaxed) {
        (SessionOutcome::Shutdown, None, None)
    } else {
        match &loop_result {
            Ok(()) => (SessionOutcome::Shutdown, None, None),
            Err(error) => (
                SessionOutcome::Disconnected,
                Some(error),
                error.disconnect_reason(),
            ),
        }
    };

    let record = build_record(
        attempt,
        started_at_unix_ms,
        started_instant.elapsed(),
        &endpoint_str,
        &remote_id_hex,
        outcome,
        Some(&peer_snapshot),
        messages_received,
        pings_sent,
        requests_answered,
        error_ref,
    );
    let _ = events_tx
        .send(PeerEvent::Ended {
            remote_id: target.remote_id,
            record,
            disconnect_reason,
        })
        .await;
}

async fn run_duplex_session(
    connection: EthereumConnection,
    session_config: &SessionConfig,
    shutdown: &AtomicBool,
    mut outbound_rx: mpsc::Receiver<EthMessage>,
    events_tx: &mpsc::Sender<PeerEvent>,
) -> (u64, u64, u64, Result<()>) {
    let (peer, io_timeout, reader, writer) = connection.into_parts();
    let (writer_tx, writer_rx) = mpsc::channel::<WriterCommand>(128);
    let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundEvent>(128);

    let writer_client = peer.client_id.clone();
    let writer_handle = tokio::spawn(run_writer_task(
        writer,
        writer_rx,
        io_timeout,
        writer_client,
    ));

    let reader_client = peer.client_id.clone();
    let reader_writer_tx = writer_tx.clone();
    let reader_handle = tokio::spawn(run_reader_task(
        reader,
        reader_writer_tx,
        inbound_tx,
        reader_client,
    ));

    let mut last_activity = Instant::now();
    let mut ping_ticker = interval(session_config.ping_interval);
    ping_ticker.tick().await;
    let mut shutdown_ticker = interval(SHUTDOWN_POLL_INTERVAL);
    shutdown_ticker.tick().await;

    let mut messages_received = 0u64;
    let mut pings_sent = 0u64;
    let mut requests_answered = 0u64;
    let mut result: Result<()> = Ok(());

    loop {
        tokio::select! {
            outbound = outbound_rx.recv() => {
                match outbound {
                    Some(message) => {
                        if matches!(message, EthMessage::PooledTransactions { .. }) {
                            requests_answered += 1;
                        }
                        if writer_tx.send(WriterCommand::SendEth(message)).await.is_err() {
                            result = Err(ProtocolError::new(
                                ProtocolErrorKind::Transport,
                                anyhow::anyhow!("peer writer channel closed"),
                            )
                            .with_stage("ACTIVE_SESSION_SEND")
                            .with_peer_client_id(peer.client_id.clone()));
                            break;
                        }
                    }
                    None => {
                        let _ = writer_tx.send(WriterCommand::Close).await;
                        break;
                    }
                }
            }
            inbound = inbound_rx.recv() => {
                match inbound {
                    Some(InboundEvent::Activity) => {
                        last_activity = Instant::now();
                    }
                    Some(InboundEvent::Message(message)) => {
                        last_activity = Instant::now();
                        messages_received += 1;
                        if matches!(message, EthMessage::Other { .. })
                            && let Some(response) = build_peer_response(&message)
                        {
                            if writer_tx.send(WriterCommand::SendEth(response)).await.is_err() {
                                result = Err(ProtocolError::new(
                                    ProtocolErrorKind::Transport,
                                    anyhow::anyhow!("peer writer channel closed while answering request"),
                                )
                                .with_stage("ACTIVE_SESSION_SEND")
                                .with_peer_client_id(peer.client_id.clone()));
                                break;
                            }
                            requests_answered += 1;
                        }
                        if events_tx
                            .send(PeerEvent::Message {
                                peer: peer.clone(),
                                message,
                            })
                            .await
                            .is_err()
                        {
                            let _ = writer_tx.send(WriterCommand::Close).await;
                            break;
                        }
                    }
                    Some(InboundEvent::Closed(closed_result)) => {
                        result = closed_result;
                        break;
                    }
                    None => {
                        result = Err(ProtocolError::new(
                            ProtocolErrorKind::Transport,
                            anyhow::anyhow!("peer reader channel closed"),
                        )
                        .with_stage("ACTIVE_SESSION_RECV")
                        .with_peer_client_id(peer.client_id.clone()));
                        break;
                    }
                }
            }
            _ = ping_ticker.tick() => {
                let idle = last_activity.elapsed();
                if idle >= session_config.inactivity_timeout {
                    result = Err(ProtocolError::new(
                        ProtocolErrorKind::Transport,
                        anyhow::anyhow!(
                            "peer inactive for {:?} (limit {:?})",
                            idle,
                            session_config.inactivity_timeout
                        ),
                    )
                    .with_stage("INACTIVITY_TIMEOUT")
                    .with_peer_client_id(peer.client_id.clone()));
                    break;
                }
                if writer_tx.send(WriterCommand::SendPing).await.is_err() {
                    result = Err(ProtocolError::new(
                        ProtocolErrorKind::Transport,
                        anyhow::anyhow!("peer writer channel closed while sending ping"),
                    )
                    .with_stage("ACTIVE_SESSION_PING")
                    .with_peer_client_id(peer.client_id.clone()));
                    break;
                }
                pings_sent += 1;
            }
            _ = shutdown_ticker.tick() => {
                if shutdown.load(Ordering::Relaxed) {
                    let _ = writer_tx.send(WriterCommand::Close).await;
                    break;
                }
            }
        }
    }

    reader_handle.abort();
    if result.is_ok() {
        let _ = timeout(Duration::from_secs(2), writer_handle).await;
    } else {
        writer_handle.abort();
    }

    (messages_received, pings_sent, requests_answered, result)
}

async fn run_writer_task(
    mut writer: RlpxWriter,
    mut rx: mpsc::Receiver<WriterCommand>,
    io_timeout: Duration,
    client_id: String,
) -> Result<()> {
    while let Some(command) = rx.recv().await {
        match command {
            WriterCommand::SendEth(message) => {
                let frame = eth_message::encode_message(&message).map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ACTIVE_SESSION_SEND")
                        .with_peer_client_id(client_id.clone())
                })?;
                send_frame(
                    &mut writer,
                    &frame,
                    io_timeout,
                    "ACTIVE_SESSION_SEND",
                    &client_id,
                )
                .await?;
            }
            WriterCommand::SendPing => {
                let frame = devp2p::encode_ping().map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ACTIVE_SESSION_PING")
                        .with_peer_client_id(client_id.clone())
                })?;
                send_frame(
                    &mut writer,
                    &frame,
                    io_timeout,
                    "ACTIVE_SESSION_PING",
                    &client_id,
                )
                .await?;
            }
            WriterCommand::SendPong => {
                let frame = devp2p::encode_pong().map_err(|error| {
                    ProtocolError::new(ProtocolErrorKind::Message, error)
                        .with_stage("ACTIVE_SESSION_PONG")
                        .with_peer_client_id(client_id.clone())
                })?;
                send_frame(
                    &mut writer,
                    &frame,
                    io_timeout,
                    "ACTIVE_SESSION_PONG",
                    &client_id,
                )
                .await?;
            }
            WriterCommand::Close => {
                let _ = timeout(io_timeout, writer.send(&devp2p::encode_disconnect())).await;
                let _ = writer.shutdown().await;
                return Ok(());
            }
        }
    }
    Ok(())
}

async fn send_frame(
    writer: &mut RlpxWriter,
    frame: &[u8],
    io_timeout: Duration,
    stage: &'static str,
    client_id: &str,
) -> Result<()> {
    timeout(io_timeout, writer.send(frame))
        .await
        .map_err(|_| {
            ProtocolError::new(
                ProtocolErrorKind::Transport,
                anyhow::anyhow!("RLPx frame send timed out"),
            )
            .with_stage(stage)
            .with_peer_client_id(client_id.to_owned())
        })?
        .map_err(|error| {
            ProtocolError::new(ProtocolErrorKind::Transport, error)
                .with_stage(stage)
                .with_peer_client_id(client_id.to_owned())
        })
}

async fn run_reader_task(
    mut reader: RlpxReader,
    writer_tx: mpsc::Sender<WriterCommand>,
    inbound_tx: mpsc::Sender<InboundEvent>,
    client_id: String,
) {
    loop {
        let frame = match reader.receive().await {
            Ok(frame) => frame,
            Err(error) => {
                let err = ProtocolError::new(ProtocolErrorKind::Transport, error)
                    .with_stage("ACTIVE_SESSION_RECV")
                    .with_peer_client_id(client_id);
                let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
                return;
            }
        };

        let (code, payload) = match devp2p::parse_message(&frame) {
            Ok(parsed) => parsed,
            Err(error) => {
                let err = ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_DECODE")
                    .with_peer_client_id(client_id);
                let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
                return;
            }
        };

        if code == DISCONNECT_MESSAGE_CODE {
            let reason = devp2p::decode_disconnect_reason(payload, true)
                .unwrap_or(DisconnectReason::Unknown(0xff));
            let err = ProtocolError::new(
                ProtocolErrorKind::PeerClosed,
                anyhow::anyhow!("remote peer disconnected: {reason}"),
            )
            .with_stage("ACTIVE_SESSION")
            .with_peer_client_id(client_id)
            .with_disconnect_reason(reason);
            let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
            return;
        }

        if code == PING_MESSAGE_CODE {
            if let Err(error) = devp2p::decode_ping_or_pong_payload(payload) {
                let err = ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_PING")
                    .with_peer_client_id(client_id);
                let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
                return;
            }
            if writer_tx.send(WriterCommand::SendPong).await.is_err()
                || inbound_tx.send(InboundEvent::Activity).await.is_err()
            {
                return;
            }
            continue;
        }

        if code == PONG_MESSAGE_CODE {
            if let Err(error) = devp2p::decode_ping_or_pong_payload(payload) {
                let err = ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_PONG")
                    .with_peer_client_id(client_id);
                let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
                return;
            }
            if inbound_tx.send(InboundEvent::Activity).await.is_err() {
                return;
            }
            continue;
        }

        if code < ETH_MESSAGE_OFFSET {
            let err = ProtocolError::new(
                ProtocolErrorKind::Message,
                anyhow::anyhow!("unexpected DevP2P message code {code} after eth Status"),
            )
            .with_stage("ACTIVE_SESSION_DECODE")
            .with_peer_client_id(client_id);
            let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
            return;
        }

        match eth_message::decode_message(&frame) {
            Ok(message) => {
                if inbound_tx
                    .send(InboundEvent::Message(message))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) => {
                let err = ProtocolError::new(ProtocolErrorKind::Message, error)
                    .with_stage("ACTIVE_SESSION_DECODE")
                    .with_peer_client_id(client_id);
                let _ = inbound_tx.send(InboundEvent::Closed(Err(err))).await;
                return;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_record(
    attempt: u64,
    started_at_unix_ms: u64,
    elapsed: Duration,
    endpoint: &str,
    remote_id: &str,
    outcome: SessionOutcome,
    peer: Option<&PeerInfo>,
    messages_received: u64,
    pings_sent: u64,
    requests_answered: u64,
    error: Option<&ProtocolError>,
) -> SessionAttemptRecord {
    let client_id = peer
        .map(|info| info.client_id.clone())
        .or_else(|| error.and_then(|err| err.peer_client_id().map(str::to_owned)));
    let client_family = client_id
        .as_deref()
        .map(classify_client_family)
        .unwrap_or("unknown")
        .to_owned();

    SessionAttemptRecord {
        attempt,
        started_at_unix_ms,
        ended_at_unix_ms: unix_time_millis(),
        duration_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        endpoint: endpoint.to_owned(),
        remote_id: remote_id.to_owned(),
        outcome,
        client_id,
        client_family,
        eth_version: peer.map(|info| info.eth_version),
        peer_network_id: peer.map(|info| info.status.network_id),
        peer_latest_block: peer.map(|info| info.status.latest_block),
        messages_received,
        pings_sent,
        requests_answered,
        failure_stage: error.and_then(|err| err.stage().map(str::to_owned)),
        error_kind: error.map(|err| err.kind().to_string()),
        disconnect_reason: error
            .and_then(|err| err.disconnect_reason())
            .map(|reason| reason.as_str().to_owned()),
        disconnect_code: error
            .and_then(|err| err.disconnect_reason())
            .map(|reason| reason.code()),
        error_message: error.map(ToString::to_string),
    }
}

fn classify_handshake_outcome(error: &ProtocolError) -> SessionOutcome {
    match error.kind() {
        ProtocolErrorKind::IncompatiblePeer => SessionOutcome::Incompatible,
        ProtocolErrorKind::Configuration => SessionOutcome::FatalError,
        ProtocolErrorKind::PeerClosed
            if error.stage() == Some("ETH_STATUS")
                && error.disconnect_reason() == Some(DisconnectReason::SubprotocolError) =>
        {
            SessionOutcome::Incompatible
        }
        ProtocolErrorKind::Handshake
            if matches!(error.stage(), Some("ETH_STATUS_RECV" | "ETH_STATUS_DECODE"))
                && !error.to_string().contains("timed out") =>
        {
            SessionOutcome::Incompatible
        }
        _ => SessionOutcome::HandshakeFailed,
    }
}

fn unix_time_millis() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_target(byte: u8) -> PeerTarget {
        PeerTarget {
            endpoint: SocketAddr::from(([198, 51, 100, byte], 30303)),
            remote_id: [byte; 64],
        }
    }

    fn peer_info(byte: u8) -> PeerInfo {
        PeerInfo {
            node_id: [byte; 64],
            client_id: format!("Geth/v1.17.{byte}"),
            capabilities: Vec::new(),
            eth_version: 69,
            status: EthStatus::for_local_genesis(1, [0xaa; 32]),
        }
    }

    #[test]
    fn parses_enode_with_and_without_discport() {
        let hex_id = "ab".repeat(64);
        let parsed =
            PeerTarget::parse_enode(&format!("enode://{hex_id}@1.2.3.4:30303?discport=30301"))
                .unwrap();
        assert_eq!(parsed.remote_id, [0xab; 64]);
        assert_eq!(parsed.endpoint, "1.2.3.4:30303".parse().unwrap());
        assert!(PeerTarget::parse_enode("http://bad").is_err());
    }

    #[test]
    fn peer_pool_respects_target_and_rotates_on_too_many_peers() {
        let config = MultiPeerConfig {
            target_peers: 2,
            max_concurrent_dials: 2,
            dial_cooldown: Duration::from_secs(10),
            too_many_peers_cooldown: Duration::from_secs(60),
            ..MultiPeerConfig::default()
        };
        let mut pool = PeerPool::new(config);
        assert!(pool.add_candidate(peer_target(1)));
        assert!(!pool.add_candidate(peer_target(1))); // dedup
        assert!(pool.add_candidate(peer_target(2)));
        assert!(pool.add_candidate(peer_target(3)));

        let t0 = Instant::now();
        let batch = pool.next_dials(t0);
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].remote_id, [1; 64]);
        assert_eq!(batch[1].remote_id, [2; 64]);
        assert!(pool.next_dials(t0).is_empty());

        // Peer 1 rejected with too_many_peers -> goes on cooldown, peer 3 dialed immediately.
        pool.on_session_ended(
            [1; 64],
            SessionOutcome::HandshakeFailed,
            Some(DisconnectReason::TooManyPeers),
            t0,
        );
        let batch2 = pool.next_dials(t0 + Duration::from_secs(1));
        assert_eq!(batch2.len(), 1);
        assert_eq!(batch2[0].remote_id, [3; 64]);

        // Peer 2 incompatible -> permanently blacklisted.
        pool.on_session_ended([2; 64], SessionOutcome::Incompatible, None, t0);
        assert!(!pool.add_candidate(peer_target(2)));
        assert_eq!(pool.snapshot().rejected_peers, 1);

        // Peer 1 still in cooldown at +30s, eligible again at +61s.
        assert!(pool.next_dials(t0 + Duration::from_secs(30)).is_empty());
        let retry = pool.next_dials(t0 + Duration::from_secs(61));
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].remote_id, [1; 64]);
    }

    #[test]
    fn removing_candidates_clears_fresh_and_retry_queues() {
        let mut pool = PeerPool::new(MultiPeerConfig::default());
        let target = peer_target(9);
        assert!(pool.add_candidate(target.clone()));
        assert!(pool.remove_candidate(&target.remote_id));
        assert!(pool.next_dials(Instant::now()).is_empty());
        assert!(pool.add_candidate(target.clone()));
        let now = Instant::now();
        assert_eq!(pool.next_dials(now), vec![target.clone()]);
        pool.on_session_ended(target.remote_id, SessionOutcome::HandshakeFailed, None, now);
        assert!(pool.remove_candidate(&target.remote_id));
        assert!(pool.next_dials(now + Duration::from_secs(60)).is_empty());
        assert!(pool.add_candidate(target));
    }

    #[test]
    fn peer_pool_delivers_outbound_messages_to_active_peers() {
        let mut pool = PeerPool::new(MultiPeerConfig::default());
        pool.add_candidate(peer_target(7));
        let _ = pool.next_dials(Instant::now());
        let (tx, mut rx) = mpsc::channel(4);
        pool.on_connected(peer_info(7), tx);

        assert!(pool.try_send(&[7; 64], EthMessage::Transactions(Vec::new())));
        assert!(!pool.try_send(&[8; 64], EthMessage::Transactions(Vec::new())));
        assert!(matches!(
            rx.try_recv().unwrap(),
            EthMessage::Transactions(txs) if txs.is_empty()
        ));
    }

    #[test]
    fn shared_status_advances_head_monotonically_for_same_chain() {
        let genesis = [0x11; 32];
        let shared = SharedStatus::new(EthStatus::for_local_genesis(1, genesis));

        let newer = EthStatus::for_local_genesis(1, genesis).with_head(22_000_000, [0x22; 32]);
        assert!(shared.observe_peer_status(&newer));
        assert_eq!(shared.snapshot().latest_block, 22_000_000);
        assert_eq!(shared.snapshot().latest_block_hash, [0x22; 32]);

        let older = EthStatus::for_local_genesis(1, genesis).with_head(21_000_000, [0x33; 32]);
        assert!(!shared.observe_peer_status(&older));
        assert_eq!(shared.snapshot().latest_block, 22_000_000);

        let other_chain =
            EthStatus::for_local_genesis(11155111, genesis).with_head(99_000_000, [0x44; 32]);
        assert!(!shared.observe_peer_status(&other_chain));
        assert_eq!(shared.snapshot().latest_block, 22_000_000);
    }
}
