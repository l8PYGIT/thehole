use std::time::Duration;

use thiserror::Error;

pub type Result<T> = std::result::Result<T, ZurvanError>;

#[derive(Debug, Error)]
pub enum ZurvanError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{operation} timed out after {duration:?}")]
    Timeout {
        operation: &'static str,
        duration: Duration,
    },

    #[error("operation cancelled")]
    Cancelled,

    #[error("connection limit exceeded: {0}")]
    LimitExceeded(String),

    #[error("invalid address '{0}'")]
    InvalidAddress(String),

    #[error("SOCKS5 destination rejected with reply code 0x{0:02x}")]
    DestinationRejected(u8),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("closed: {0}")]
    Closed(&'static str),

    #[error("{0}")]
    Other(String),
}
