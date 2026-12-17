use crate::error::{ProtocolError, ProtocolErrorKind, Result};
use crate::eth_status::{ETH_PROTOCOL_VERSION, ETH68_PROTOCOL_VERSION, EthStatus};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub endpoint: SocketAddr,
    pub remote_id: [u8; 64],
    pub local_status: EthStatus,
    pub timeout: Duration,
    pub client_id: String,
    /// Canonical big-endian total difficulty sent in eth/68 Status. Ignored for eth/69.
    pub total_difficulty: Vec<u8>,
}

impl ConnectionConfig {
    pub fn new(endpoint: SocketAddr, remote_id: [u8; 64], local_status: EthStatus) -> Self {
        Self {
            endpoint,
            remote_id,
            local_status,
            timeout: Duration::from_secs(15),
            client_id: "ethereum-protocol/0.1.0".to_owned(),
            total_difficulty: Vec::new(),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_total_difficulty(mut self, total_difficulty: impl Into<Vec<u8>>) -> Self {
        self.total_difficulty = total_difficulty.into();
        self
    }

    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    pub fn validate(&self) -> Result<()> {
        if self.timeout.is_zero() {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("timeout must be greater than zero"),
            ));
        }
        if self.client_id.is_empty() {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("client ID must not be empty"),
            ));
        }
        if self.client_id.len() > 256 {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("client ID must not exceed 256 bytes"),
            ));
        }
        if !matches!(
            self.local_status.protocol_version,
            ETH68_PROTOCOL_VERSION | ETH_PROTOCOL_VERSION
        ) {
            return Err(ProtocolError::new(
                ProtocolErrorKind::Configuration,
                anyhow::anyhow!("only eth/68 and eth/69 Status are supported"),
            ));
        }
        self.local_status
            .validate_against(&self.local_status, self.local_status.latest_block)
            .map_err(|error| ProtocolError::new(ProtocolErrorKind::Configuration, error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_timeout_returns_typed_configuration_error() {
        let config = ConnectionConfig::new(
            "127.0.0.1:30303".parse().unwrap(),
            [0; 64],
            EthStatus::for_local_genesis(1, [1; 32]),
        )
        .with_timeout(Duration::ZERO);

        let error = config.validate().unwrap_err();
        assert_eq!(error.kind(), ProtocolErrorKind::Configuration);
        assert!(
            error
                .to_string()
                .contains("timeout must be greater than zero")
        );
    }
}
