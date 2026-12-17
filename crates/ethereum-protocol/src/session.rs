use crate::config::ConnectionConfig;
use crate::connection::{EthereumConnection, PeerInfo};
use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_message::EthMessage;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

const GET_BLOCK_HEADERS_CODE: u8 = 3;
const BLOCK_HEADERS_CODE: u8 = 4;
const GET_BLOCK_BODIES_CODE: u8 = 5;
const BLOCK_BODIES_CODE: u8 = 6;
const GET_RECEIPTS_CODE: u8 = 15;
const RECEIPTS_CODE: u8 = 16;
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub ping_interval: Duration,
    pub inactivity_timeout: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub max_retries: Option<u32>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            ping_interval: Duration::from_secs(10),
            inactivity_timeout: Duration::from_secs(30),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            max_retries: None,
        }
    }
}

impl SessionConfig {
    pub fn with_ping_interval(mut self, ping_interval: Duration) -> Self {
        self.ping_interval = ping_interval;
        self
    }

    pub fn with_inactivity_timeout(mut self, inactivity_timeout: Duration) -> Self {
        self.inactivity_timeout = inactivity_timeout;
        self
    }

    pub fn with_backoff(mut self, initial_backoff: Duration, max_backoff: Duration) -> Self {
        self.initial_backoff = initial_backoff;
        self.max_backoff = max_backoff;
        self
    }

    pub fn with_max_retries(mut self, max_retries: Option<u32>) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if self.ping_interval.is_zero() {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("ping_interval must be greater than zero"),
            ));
        }
        if self.inactivity_timeout <= self.ping_interval {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("inactivity_timeout must be strictly greater than ping_interval"),
            ));
        }
        if self.initial_backoff.is_zero() {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("initial_backoff must be greater than zero"),
            ));
        }
        if self.max_backoff < self.initial_backoff {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("max_backoff must be greater than or equal to initial_backoff"),
            ));
        }
        Ok(())
    }

    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(30);
        let multiplier = 1u32 << shift;
        self.initial_backoff
            .saturating_mul(multiplier)
            .min(self.max_backoff)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SessionStats {
    pub connections_established: u64,
    pub reconnect_attempts: u64,
    pub pings_sent: u64,
    pub messages_received: u64,
    pub requests_answered: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionOutcome {
    Shutdown,
    Disconnected,
    HandshakeFailed,
    Incompatible,
    FatalError,
}

impl SessionOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shutdown => "shutdown",
            Self::Disconnected => "disconnected",
            Self::HandshakeFailed => "handshake_failed",
            Self::Incompatible => "incompatible",
            Self::FatalError => "fatal_error",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionAttemptRecord {
    pub attempt: u64,
    pub started_at_unix_ms: u64,
    pub ended_at_unix_ms: u64,
    pub duration_ms: u64,
    pub endpoint: String,
    pub remote_id: String,
    pub outcome: SessionOutcome,
    pub client_id: Option<String>,
    pub client_family: String,
    pub eth_version: Option<u16>,
    pub peer_network_id: Option<u64>,
    pub peer_latest_block: Option<u64>,
    pub messages_received: u64,
    pub pings_sent: u64,
    pub requests_answered: u64,
    pub failure_stage: Option<String>,
    pub error_kind: Option<String>,
    pub disconnect_reason: Option<String>,
    pub disconnect_code: Option<u8>,
    pub error_message: Option<String>,
}

#[derive(Default)]
struct AttemptCounters {
    messages_received: u64,
    pings_sent: u64,
    requests_answered: u64,
}

pub fn classify_client_family(client_id: &str) -> &'static str {
    let normalized = client_id.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return "unknown";
    }
    if normalized.contains("geth") {
        "geth"
    } else if normalized.contains("reth") {
        "reth"
    } else if normalized.contains("erigon") {
        "erigon"
    } else if normalized.contains("nethermind") {
        "nethermind"
    } else if normalized.contains("besu") {
        "besu"
    } else if normalized.contains("nimbus") {
        "nimbus"
    } else {
        "other"
    }
}

fn unix_time_millis() -> u64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX)
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub fn is_retryable_error(error: &ProtocolError) -> bool {
    !matches!(
        error.kind(),
        ProtocolErrorKind::Configuration | ProtocolErrorKind::IncompatiblePeer
    )
}

/// Builds a valid empty `eth/69` response for incoming peer requests so the remote peer
/// does not penalize or disconnect our passive sentinel node.
pub fn build_peer_response(message: &EthMessage) -> Option<EthMessage> {
    match message {
        EthMessage::GetPooledTransactions { request_id, .. } => {
            Some(EthMessage::PooledTransactions {
                request_id: *request_id,
                transactions: Vec::new(),
            })
        }
        EthMessage::Other { code, payload } => {
            let response_code = match *code {
                GET_BLOCK_HEADERS_CODE => BLOCK_HEADERS_CODE,
                GET_BLOCK_BODIES_CODE => BLOCK_BODIES_CODE,
                GET_RECEIPTS_CODE => RECEIPTS_CODE,
                _ => return None,
            };
            let request_id = match *code {
                GET_BLOCK_HEADERS_CODE => extract_block_headers_request_id(payload)?,
                GET_BLOCK_BODIES_CODE | GET_RECEIPTS_CODE => extract_hash_list_request_id(payload)?,
                _ => return None,
            };
            let mut stream = rlp::RlpStream::new_list(2);
            stream.append(&request_id);
            stream.begin_list(0);
            Some(EthMessage::Other {
                code: response_code,
                payload: stream.out().to_vec(),
            })
        }
        _ => None,
    }
}

fn validate_exact_root(payload: &[u8], field_count: usize) -> Option<(u64, rlp::Rlp<'_>)> {
    let root = rlp::Rlp::new(payload);
    if !root.is_list()
        || root.item_count().ok()? != field_count
        || root.payload_info().ok()?.total() != payload.len()
    {
        return None;
    }
    let request_id = root.val_at::<u64>(0).ok()?;
    Some((request_id, root))
}

fn extract_block_headers_request_id(payload: &[u8]) -> Option<u64> {
    let (request_id, root) = validate_exact_root(payload, 2)?;
    let query = root.at(1).ok()?;
    if !query.is_list() || query.item_count().ok()? != 4 {
        return None;
    }

    let origin = query.at(0).ok()?;
    if !origin.is_data() {
        return None;
    }
    let origin_size = origin.data().ok()?.len();
    if !(matches!(origin_size, 0..=8) || origin_size == 32) {
        return None;
    }

    query.val_at::<u64>(1).ok()?;
    query.val_at::<u64>(2).ok()?;
    let reverse = query.val_at::<u8>(3).ok()?;
    if reverse > 1 {
        return None;
    }
    Some(request_id)
}

fn extract_hash_list_request_id(payload: &[u8]) -> Option<u64> {
    let (request_id, root) = validate_exact_root(payload, 2)?;
    let hashes = root.at(1).ok()?;
    if !hashes.is_list() {
        return None;
    }
    for index in 0..hashes.item_count().ok()? {
        if hashes.at(index).ok()?.data().ok()?.len() != 32 {
            return None;
        }
    }
    Some(request_id)
}

pub struct SessionManager {
    connection_config: ConnectionConfig,
    session_config: SessionConfig,
}

impl SessionManager {
    pub fn new(connection_config: ConnectionConfig, session_config: SessionConfig) -> Self {
        Self {
            connection_config,
            session_config,
        }
    }

    pub async fn run<F>(&self, shutdown: Arc<AtomicBool>, mut on_message: F) -> Result<SessionStats>
    where
        F: FnMut(&PeerInfo, &EthMessage),
    {
        self.run_with_replies(shutdown, move |peer, message| {
            on_message(peer, message);
            Vec::new()
        })
        .await
    }

    /// Like [`run`](Self::run), but the callback returns messages to send back
    /// to the peer (for example `GetPooledTransactions` after an announcement,
    /// or a `PooledTransactions` answer). When a returned message answers the
    /// same request as the built-in empty response of [`build_peer_response`],
    /// the built-in response is not sent.
    pub async fn run_with_replies<F>(
        &self,
        shutdown: Arc<AtomicBool>,
        on_message: F,
    ) -> Result<SessionStats>
    where
        F: FnMut(&PeerInfo, &EthMessage) -> Vec<EthMessage>,
    {
        self.run_with_callbacks(shutdown, on_message, |_| {}).await
    }

    /// Like [`run_with_replies`](Self::run_with_replies), and emits a
    /// [`SessionAttemptRecord`] after every connection attempt or ended session
    /// for multi-client diagnostics and failure analysis.
    pub async fn run_with_callbacks<F, O>(
        &self,
        shutdown: Arc<AtomicBool>,
        mut on_message: F,
        mut on_attempt: O,
    ) -> Result<SessionStats>
    where
        F: FnMut(&PeerInfo, &EthMessage) -> Vec<EthMessage>,
        O: FnMut(&SessionAttemptRecord),
    {
        self.connection_config.validate()?;
        self.session_config.validate()?;

        let endpoint_str = self.connection_config.endpoint.to_string();
        let remote_id_hex = hex::encode(self.connection_config.remote_id);
        let mut stats = SessionStats::default();
        let mut attempt_number: u64 = 0;
        let mut consecutive_failures: u32 = 0;

        while !shutdown.load(Ordering::Relaxed) {
            attempt_number += 1;
            let started_at_unix_ms = unix_time_millis();
            let started_instant = Instant::now();
            let mut attempt_counters = AttemptCounters::default();

            let session_result = match EthereumConnection::connect(self.connection_config.clone())
                .await
            {
                Ok(mut connection) => {
                    consecutive_failures = 0;
                    stats.connections_established += 1;
                    let peer_snapshot = connection.peer_info().clone();
                    tracing::info!(
                        stage = "SESSION_ACTIVE",
                        attempt = attempt_number,
                        client_id = %peer_snapshot.client_id,
                        client_family = classify_client_family(&peer_snapshot.client_id),
                        connections_established = stats.connections_established,
                        "peer session established"
                    );
                    let loop_result = run_active_session(
                        &mut connection,
                        &self.session_config,
                        &shutdown,
                        &mut stats,
                        &mut attempt_counters,
                        &mut on_message,
                    )
                    .await;
                    if shutdown.load(Ordering::Relaxed) {
                        tracing::info!(stage = "SESSION_SHUTDOWN", "closing peer session cleanly");
                        let _ = connection.close().await;
                        let record = build_attempt_record(
                            attempt_number,
                            started_at_unix_ms,
                            started_instant.elapsed(),
                            &endpoint_str,
                            &remote_id_hex,
                            SessionOutcome::Shutdown,
                            Some(&peer_snapshot),
                            &attempt_counters,
                            None,
                        );
                        log_attempt_record(&record);
                        on_attempt(&record);
                        return Ok(stats);
                    }
                    if let Err(error) = &loop_result {
                        let record = build_attempt_record(
                            attempt_number,
                            started_at_unix_ms,
                            started_instant.elapsed(),
                            &endpoint_str,
                            &remote_id_hex,
                            SessionOutcome::Disconnected,
                            Some(&peer_snapshot),
                            &attempt_counters,
                            Some(error),
                        );
                        log_attempt_record(&record);
                        on_attempt(&record);
                    }
                    loop_result
                }
                Err(error) => {
                    let outcome = match error.kind() {
                        ProtocolErrorKind::IncompatiblePeer => SessionOutcome::Incompatible,
                        ProtocolErrorKind::Configuration => SessionOutcome::FatalError,
                        _ => SessionOutcome::HandshakeFailed,
                    };
                    let record = build_attempt_record(
                        attempt_number,
                        started_at_unix_ms,
                        started_instant.elapsed(),
                        &endpoint_str,
                        &remote_id_hex,
                        outcome,
                        None,
                        &attempt_counters,
                        Some(&error),
                    );
                    log_attempt_record(&record);
                    on_attempt(&record);
                    Err(error)
                }
            };

            if let Err(error) = session_result {
                if !is_retryable_error(&error) {
                    tracing::error!(
                        stage = "SESSION_FATAL",
                        kind = %error.kind(),
                        error = %error,
                        "non-retryable session error, stopping"
                    );
                    return Err(error);
                }

                consecutive_failures = consecutive_failures.saturating_add(1);
                if let Some(max_retries) = self.session_config.max_retries
                    && consecutive_failures > max_retries
                {
                    tracing::error!(
                        stage = "SESSION_RETRIES_EXHAUSTED",
                        attempts = consecutive_failures,
                        error = %error,
                        "maximum reconnection attempts reached"
                    );
                    return Err(error);
                }

                stats.reconnect_attempts += 1;
                let delay = self
                    .session_config
                    .backoff_for_attempt(consecutive_failures);
                tracing::warn!(
                    stage = "SESSION_RECONNECT_SCHEDULED",
                    attempt = consecutive_failures,
                    delay_ms = delay.as_millis(),
                    kind = %error.kind(),
                    error = %error,
                    "session lost, scheduling reconnection"
                );
                sleep_or_shutdown(delay, &shutdown).await;
            }
        }

        Ok(stats)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_attempt_record(
    attempt: u64,
    started_at_unix_ms: u64,
    elapsed: Duration,
    endpoint: &str,
    remote_id: &str,
    outcome: SessionOutcome,
    peer: Option<&PeerInfo>,
    counters: &AttemptCounters,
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
        duration_ms: duration_millis(elapsed),
        endpoint: endpoint.to_owned(),
        remote_id: remote_id.to_owned(),
        outcome,
        client_id,
        client_family,
        eth_version: peer.map(|info| info.eth_version),
        peer_network_id: peer.map(|info| info.status.network_id),
        peer_latest_block: peer.map(|info| info.status.latest_block),
        messages_received: counters.messages_received,
        pings_sent: counters.pings_sent,
        requests_answered: counters.requests_answered,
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

fn log_attempt_record(record: &SessionAttemptRecord) {
    tracing::info!(
        stage = "SESSION_ATTEMPT_REPORT",
        attempt = record.attempt,
        outcome = record.outcome.as_str(),
        client_family = %record.client_family,
        client_id = record.client_id.as_deref().unwrap_or("unknown"),
        duration_ms = record.duration_ms,
        messages_received = record.messages_received,
        pings_sent = record.pings_sent,
        requests_answered = record.requests_answered,
        failure_stage = record.failure_stage.as_deref().unwrap_or("none"),
        disconnect_reason = record.disconnect_reason.as_deref().unwrap_or("none"),
        "recorded peer session attempt"
    );
}

async fn run_active_session<F>(
    connection: &mut EthereumConnection,
    session_config: &SessionConfig,
    shutdown: &AtomicBool,
    stats: &mut SessionStats,
    attempt_counters: &mut AttemptCounters,
    on_message: &mut F,
) -> Result<()>
where
    F: FnMut(&PeerInfo, &EthMessage) -> Vec<EthMessage>,
{
    while !shutdown.load(Ordering::Relaxed) {
        match connection.receive_for(session_config.ping_interval).await? {
            Some(message) => {
                stats.messages_received += 1;
                attempt_counters.messages_received += 1;
                let replies = on_message(connection.peer_info(), &message);
                if let Some(response) = build_peer_response(&message) {
                    tracing::debug!(
                        stage = "PEER_REQUEST_RECEIVED",
                        "answering incoming eth/69 peer request"
                    );
                    if !replies_answer_request(&response, &replies) {
                        connection.send(&response).await?;
                    }
                    stats.requests_answered += 1;
                    attempt_counters.requests_answered += 1;
                }
                for reply in &replies {
                    connection.send(reply).await?;
                }
            }
            None => {
                let idle = connection.last_activity().elapsed();
                if idle >= session_config.inactivity_timeout {
                    return Err(ProtocolError::new(
                        ProtocolErrorKind::Transport,
                        anyhow::anyhow!(
                            "peer inactive for {:?} (limit {:?})",
                            idle,
                            session_config.inactivity_timeout
                        ),
                    )
                    .with_stage("INACTIVITY_TIMEOUT")
                    .with_peer_client_id(connection.peer_info().client_id.clone()));
                }
                connection.send_ping().await?;
                stats.pings_sent += 1;
                attempt_counters.pings_sent += 1;
            }
        }
    }
    Ok(())
}

/// Returns `true` if one of `replies` answers the same request as `default_response`.
fn replies_answer_request(default_response: &EthMessage, replies: &[EthMessage]) -> bool {
    match default_response {
        EthMessage::PooledTransactions { request_id, .. } => replies.iter().any(|reply| {
            matches!(reply, EthMessage::PooledTransactions { request_id: id, .. } if id == request_id)
        }),
        EthMessage::Other { code, .. } => replies
            .iter()
            .any(|reply| matches!(reply, EthMessage::Other { code: c, .. } if c == code)),
        _ => false,
    }
}

async fn sleep_or_shutdown(mut remaining: Duration, shutdown: &AtomicBool) {
    while !remaining.is_zero() && !shutdown.load(Ordering::Relaxed) {
        let step = remaining.min(SHUTDOWN_POLL_INTERVAL);
        sleep(step).await;
        remaining = remaining.saturating_sub(step);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::devp2p::DisconnectReason;
    use crate::eth_message::{decode_message, encode_message};

    #[test]
    fn session_config_rejects_invalid_durations() {
        assert!(
            SessionConfig::default()
                .with_ping_interval(Duration::ZERO)
                .validate()
                .is_err()
        );
        assert!(
            SessionConfig::default()
                .with_ping_interval(Duration::from_secs(20))
                .with_inactivity_timeout(Duration::from_secs(20))
                .validate()
                .is_err()
        );
        assert!(
            SessionConfig::default()
                .with_backoff(Duration::ZERO, Duration::from_secs(30))
                .validate()
                .is_err()
        );
        assert!(
            SessionConfig::default()
                .with_ping_interval(Duration::from_secs(10))
                .with_inactivity_timeout(Duration::from_secs(10))
                .validate()
                .is_err()
        );
        assert!(
            SessionConfig::default()
                .with_backoff(Duration::from_secs(10), Duration::from_secs(5))
                .validate()
                .is_err()
        );
        assert!(SessionConfig::default().validate().is_ok());
        assert!(
            SessionConfig::default()
                .with_max_retries(Some(0))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn exponential_backoff_doubles_and_caps_at_max() {
        let config =
            SessionConfig::default().with_backoff(Duration::from_secs(1), Duration::from_secs(10));
        assert_eq!(config.backoff_for_attempt(1), Duration::from_secs(1));
        assert_eq!(config.backoff_for_attempt(2), Duration::from_secs(2));
        assert_eq!(config.backoff_for_attempt(3), Duration::from_secs(4));
        assert_eq!(config.backoff_for_attempt(4), Duration::from_secs(8));
        assert_eq!(config.backoff_for_attempt(5), Duration::from_secs(10));
        assert_eq!(config.backoff_for_attempt(0), Duration::from_secs(1));
        assert_eq!(config.backoff_for_attempt(50), Duration::from_secs(10));
    }

    #[test]
    fn retryable_error_classification_matches_protocol_semantics() {
        assert!(!is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::Configuration,
            anyhow::anyhow!("bad config"),
        )));
        assert!(!is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::IncompatiblePeer,
            anyhow::anyhow!("wrong genesis"),
        )));
        assert!(is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::Transport,
            anyhow::anyhow!("tcp reset"),
        )));
        assert!(is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::PeerClosed,
            anyhow::anyhow!("disconnect"),
        )));
        assert!(is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::Handshake,
            anyhow::anyhow!("timeout"),
        )));
        assert!(is_retryable_error(&ProtocolError::new(
            ProtocolErrorKind::Message,
            anyhow::anyhow!("malformed peer message"),
        )));
    }

    #[test]
    fn classifies_major_ethereum_execution_clients() {
        assert_eq!(
            classify_client_family("Geth/v1.15.2-stable/linux-amd64/go1.23"),
            "geth"
        );
        assert_eq!(
            classify_client_family("reth/v1.1.5-abcdef/x86_64-unknown-linux-gnu"),
            "reth"
        );
        assert_eq!(
            classify_client_family("erigon/v3.0.0-alpha/linux-amd64"),
            "erigon"
        );
        assert_eq!(
            classify_client_family("Nethermind/v1.29.0+1234/linux-x64/dotnet8.0"),
            "nethermind"
        );
        assert_eq!(
            classify_client_family("besu/v24.10.0/linux-x86_64/openjdk-java-21"),
            "besu"
        );
        assert_eq!(classify_client_family("custom-node/0.1"), "other");
        assert_eq!(classify_client_family("   "), "unknown");
    }

    #[test]
    fn builds_attempt_record_with_error_diagnostic_fields() {
        let error = ProtocolError::new(
            ProtocolErrorKind::PeerClosed,
            anyhow::anyhow!("remote peer disconnected during eth/69 Status: too_many_peers (0x04)"),
        )
        .with_stage("ETH_STATUS")
        .with_peer_client_id("reth/v1.1.5/x86_64".to_owned())
        .with_disconnect_reason(DisconnectReason::TooManyPeers);

        let record = build_attempt_record(
            1,
            1000,
            Duration::from_millis(250),
            "127.0.0.1:30303",
            "aa",
            SessionOutcome::HandshakeFailed,
            None,
            &AttemptCounters::default(),
            Some(&error),
        );

        assert_eq!(record.client_family, "reth");
        assert_eq!(record.client_id.as_deref(), Some("reth/v1.1.5/x86_64"));
        assert_eq!(record.failure_stage.as_deref(), Some("ETH_STATUS"));
        assert_eq!(record.disconnect_reason.as_deref(), Some("too_many_peers"));
        assert_eq!(record.disconnect_code, Some(0x04));
        assert_eq!(record.duration_ms, 250);
    }

    #[test]
    fn builds_empty_pooled_transactions_response_for_peer_request() {
        let request = EthMessage::GetPooledTransactions {
            request_id: 42,
            hashes: vec![[0xaa; 32]],
        };
        let response = build_peer_response(&request).unwrap();
        assert_eq!(
            response,
            EthMessage::PooledTransactions {
                request_id: 42,
                transactions: Vec::new(),
            }
        );
        let wire = encode_message(&response).unwrap();
        assert_eq!(decode_message(&wire).unwrap(), response);
    }

    #[test]
    fn builds_valid_eth69_empty_responses_for_block_and_receipt_requests() {
        for (req_code, expected_resp_code) in [
            (GET_BLOCK_HEADERS_CODE, BLOCK_HEADERS_CODE),
            (GET_BLOCK_BODIES_CODE, BLOCK_BODIES_CODE),
            (GET_RECEIPTS_CODE, RECEIPTS_CODE),
        ] {
            let mut req_payload = rlp::RlpStream::new_list(2);
            req_payload.append(&99u64);
            if req_code == GET_BLOCK_HEADERS_CODE {
                req_payload.begin_list(4);
                req_payload.append(&0u64);
                req_payload.append(&1u64);
                req_payload.append(&0u64);
                req_payload.append(&0u8);
            } else {
                req_payload.begin_list(1);
                req_payload.append(&[0x11; 32].as_slice());
            }
            let request = EthMessage::Other {
                code: req_code,
                payload: req_payload.out().to_vec(),
            };

            let response = build_peer_response(&request).unwrap();
            let wire = encode_message(&response).unwrap();
            let decoded = decode_message(&wire).unwrap();

            match decoded {
                EthMessage::Other { code, payload } => {
                    assert_eq!(code, expected_resp_code);
                    let list = rlp::Rlp::new(&payload);
                    assert_eq!(list.item_count().unwrap(), 2);
                    assert_eq!(list.val_at::<u64>(0).unwrap(), 99);
                    assert_eq!(list.at(1).unwrap().item_count().unwrap(), 0);
                }
                other => panic!("expected EthMessage::Other response, got {other:?}"),
            }
        }
    }

    #[test]
    fn ignores_non_request_messages_and_malformed_requests() {
        let announcement = EthMessage::NewPooledTransactionHashes {
            types: vec![2],
            sizes: vec![120],
            hashes: vec![[0x11; 32]],
        };
        assert!(build_peer_response(&announcement).is_none());

        let block_range_update = EthMessage::Other {
            code: 17,
            payload: vec![0xc0],
        };
        assert!(build_peer_response(&block_range_update).is_none());

        let malformed_request = EthMessage::Other {
            code: GET_BLOCK_HEADERS_CODE,
            payload: vec![0xc0],
        };
        assert!(build_peer_response(&malformed_request).is_none());
    }

    #[test]
    fn rejects_malformed_block_headers_request_shapes() {
        let invalid_origins = [vec![0x11; 9], vec![0x11; 31], vec![0x11; 33]];
        for origin in invalid_origins {
            let mut stream = rlp::RlpStream::new_list(2);
            stream.append(&7u64);
            stream.begin_list(4);
            stream.append(&origin.as_slice());
            stream.append(&1u64);
            stream.append(&0u64);
            stream.append(&0u8);
            let request = EthMessage::Other {
                code: GET_BLOCK_HEADERS_CODE,
                payload: stream.out().to_vec(),
            };
            assert!(
                build_peer_response(&request).is_none(),
                "invalid origin width {} was accepted",
                origin.len()
            );
        }

        let mut reverse_stream = rlp::RlpStream::new_list(2);
        reverse_stream.append(&8u64);
        reverse_stream.begin_list(4);
        reverse_stream.append(&0u64);
        reverse_stream.append(&1u64);
        reverse_stream.append(&0u64);
        reverse_stream.append(&2u8);
        assert!(
            build_peer_response(&EthMessage::Other {
                code: GET_BLOCK_HEADERS_CODE,
                payload: reverse_stream.out().to_vec(),
            })
            .is_none()
        );

        let mut wrong_field_count = rlp::RlpStream::new_list(2);
        wrong_field_count.append(&9u64);
        wrong_field_count.begin_list(3);
        wrong_field_count.append(&0u64);
        wrong_field_count.append(&1u64);
        wrong_field_count.append(&0u64);
        assert!(
            build_peer_response(&EthMessage::Other {
                code: GET_BLOCK_HEADERS_CODE,
                payload: wrong_field_count.out().to_vec(),
            })
            .is_none()
        );
    }

    #[test]
    fn rejects_malformed_hash_list_requests_and_trailing_root_data() {
        for code in [GET_BLOCK_BODIES_CODE, GET_RECEIPTS_CODE] {
            let mut invalid_hash = rlp::RlpStream::new_list(2);
            invalid_hash.append(&10u64);
            invalid_hash.begin_list(1);
            invalid_hash.append(&[0x22; 31].as_slice());
            assert!(
                build_peer_response(&EthMessage::Other {
                    code,
                    payload: invalid_hash.out().to_vec(),
                })
                .is_none()
            );

            let mut trailing = rlp::RlpStream::new_list(2);
            trailing.append(&11u64);
            trailing.begin_list(1);
            trailing.append(&[0x33; 32].as_slice());
            let mut payload = trailing.out().to_vec();
            payload.push(0x80);
            assert!(build_peer_response(&EthMessage::Other { code, payload }).is_none());
        }

        let mut second_field_is_not_list = rlp::RlpStream::new_list(2);
        second_field_is_not_list.append(&12u64);
        second_field_is_not_list.append(&[0x44; 32].as_slice());
        assert!(
            build_peer_response(&EthMessage::Other {
                code: GET_BLOCK_BODIES_CODE,
                payload: second_field_is_not_list.out().to_vec(),
            })
            .is_none()
        );
    }

    #[test]
    fn callback_answer_replaces_default_empty_response() {
        let default = EthMessage::PooledTransactions {
            request_id: 5,
            transactions: Vec::new(),
        };
        let same_request = vec![EthMessage::PooledTransactions {
            request_id: 5,
            transactions: Vec::new(),
        }];
        let other_request = vec![EthMessage::PooledTransactions {
            request_id: 6,
            transactions: Vec::new(),
        }];
        let unrelated = vec![EthMessage::GetPooledTransactions {
            request_id: 5,
            hashes: vec![[0x11; 32]],
        }];
        assert!(replies_answer_request(&default, &same_request));
        assert!(!replies_answer_request(&default, &other_request));
        assert!(!replies_answer_request(&default, &unrelated));
        assert!(!replies_answer_request(&default, &[]));
    }

    #[tokio::test]
    async fn shutdown_interrupts_backoff_wait_immediately() {
        let shutdown = Arc::new(AtomicBool::new(false));
        shutdown.store(true, Ordering::Relaxed);
        let started = std::time::Instant::now();
        sleep_or_shutdown(Duration::from_secs(30), &shutdown).await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
