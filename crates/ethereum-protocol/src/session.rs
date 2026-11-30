use crate::config::ConnectionConfig;
use crate::connection::{EthereumConnection, PeerInfo};
use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_message::EthMessage;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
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
            let request_id = extract_request_id(payload)?;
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

fn extract_request_id(payload: &[u8]) -> Option<u64> {
    let root = rlp::Rlp::new(payload);
    if !root.is_list() || root.item_count().ok()? < 1 {
        return None;
    }
    root.val_at::<u64>(0).ok()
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
        self.connection_config.validate()?;
        self.session_config.validate()?;

        let mut stats = SessionStats::default();
        let mut consecutive_failures: u32 = 0;

        while !shutdown.load(Ordering::Relaxed) {
            let session_result = match EthereumConnection::connect(self.connection_config.clone())
                .await
            {
                Ok(mut connection) => {
                    consecutive_failures = 0;
                    stats.connections_established += 1;
                    tracing::info!(
                        stage = "SESSION_ACTIVE",
                        client_id = %connection.peer_info().client_id,
                        connections_established = stats.connections_established,
                        "peer session established"
                    );
                    let loop_result = run_active_session(
                        &mut connection,
                        &self.session_config,
                        &shutdown,
                        &mut stats,
                        &mut on_message,
                    )
                    .await;
                    if shutdown.load(Ordering::Relaxed) {
                        tracing::info!(stage = "SESSION_SHUTDOWN", "closing peer session cleanly");
                        let _ = connection.close().await;
                        return Ok(stats);
                    }
                    loop_result
                }
                Err(error) => Err(error),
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

async fn run_active_session<F>(
    connection: &mut EthereumConnection,
    session_config: &SessionConfig,
    shutdown: &AtomicBool,
    stats: &mut SessionStats,
    on_message: &mut F,
) -> Result<()>
where
    F: FnMut(&PeerInfo, &EthMessage),
{
    while !shutdown.load(Ordering::Relaxed) {
        match connection.receive_for(session_config.ping_interval).await? {
            Some(message) => {
                stats.messages_received += 1;
                if let Some(response) = build_peer_response(&message) {
                    tracing::debug!(
                        stage = "PEER_REQUEST_RECEIVED",
                        "answering incoming eth/69 peer request"
                    );
                    connection.send(&response).await?;
                    stats.requests_answered += 1;
                }
                on_message(connection.peer_info(), &message);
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
                    ));
                }
                connection.send_ping().await?;
                stats.pings_sent += 1;
            }
        }
    }
    Ok(())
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
                .with_backoff(Duration::from_secs(10), Duration::from_secs(5))
                .validate()
                .is_err()
        );
        assert!(SessionConfig::default().validate().is_ok());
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
            req_payload.begin_list(0);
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
}
