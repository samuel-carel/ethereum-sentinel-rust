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
}

impl ProtocolError {
    pub(crate) fn new(kind: ProtocolErrorKind, source: anyhow::Error) -> Self {
        Self { kind, source }
    }

    pub fn kind(&self) -> ProtocolErrorKind {
        self.kind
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
}
