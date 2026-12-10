use crate::devp2p::DisconnectReason;
use std::error::Error;
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtocolErrorKind {
    Configuration,
    Transport,
    Handshake,
    IncompatiblePeer,
    Message,
    PeerClosed,
}

impl fmt::Display for ProtocolErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Configuration => "configuration",
            Self::Transport => "transport",
            Self::Handshake => "handshake",
            Self::IncompatiblePeer => "incompatible peer",
            Self::Message => "protocol message",
            Self::PeerClosed => "peer closed",
        };
        formatter.write_str(label)
    }
}

#[derive(Debug)]
pub struct ProtocolError {
    kind: ProtocolErrorKind,
    source: anyhow::Error,
    stage: Option<&'static str>,
    peer_client_id: Option<String>,
    disconnect_reason: Option<DisconnectReason>,
}

impl ProtocolError {
    pub(crate) fn new(kind: ProtocolErrorKind, source: anyhow::Error) -> Self {
        Self {
            kind,
            source,
            stage: None,
            peer_client_id: None,
            disconnect_reason: None,
        }
    }

    pub(crate) fn with_stage(mut self, stage: &'static str) -> Self {
        self.stage = Some(stage);
        self
    }

    pub(crate) fn with_peer_client_id(mut self, client_id: String) -> Self {
        self.peer_client_id = Some(client_id);
        self
    }

    pub(crate) fn with_disconnect_reason(mut self, reason: DisconnectReason) -> Self {
        self.disconnect_reason = Some(reason);
        self
    }

    pub fn kind(&self) -> ProtocolErrorKind {
        self.kind
    }

    pub fn stage(&self) -> Option<&'static str> {
        self.stage
    }

    pub fn peer_client_id(&self) -> Option<&str> {
        self.peer_client_id.as_deref()
    }

    pub fn disconnect_reason(&self) -> Option<DisconnectReason> {
        self.disconnect_reason
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} error: {}", self.kind, self.source)
    }
}

impl Error for ProtocolError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub type Result<T> = std::result::Result<T, ProtocolError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_error_exposes_kind_and_source() {
        let error = ProtocolError::new(
            ProtocolErrorKind::Configuration,
            anyhow::anyhow!("timeout must be positive"),
        );
        assert_eq!(error.kind(), ProtocolErrorKind::Configuration);
        assert!(error.to_string().contains("timeout must be positive"));
        assert!(Error::source(&error).is_some());
    }

    #[test]
    fn error_preserves_diagnostic_metadata() {
        let error = ProtocolError::new(
            ProtocolErrorKind::PeerClosed,
            anyhow::anyhow!("too many peers"),
        )
        .with_stage("ETH_STATUS")
        .with_peer_client_id("Geth/v1.15.0/linux-amd64".to_owned())
        .with_disconnect_reason(DisconnectReason::TooManyPeers);

        assert_eq!(error.stage(), Some("ETH_STATUS"));
        assert_eq!(error.peer_client_id(), Some("Geth/v1.15.0/linux-amd64"));
        assert_eq!(
            error.disconnect_reason(),
            Some(DisconnectReason::TooManyPeers)
        );
    }
}
