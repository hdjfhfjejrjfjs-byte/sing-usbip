use std::io;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum UsbIpError {
    #[error("USB/IP peer closed")]
    PeerClosed,
    #[error("USB/IP URB canceled")]
    Canceled,
    #[error("USB/IP protocol error: {0}")]
    Protocol(String),
    #[error("USB/IP control error: {0}")]
    Control(String),
    #[error("USB/IP configuration error: {0}")]
    Config(String),
    #[error("USB/IP import rejected (status={0})")]
    ImportRejected(u32),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

impl From<UsbIpError> for io::Error {
    fn from(err: UsbIpError) -> Self {
        match err {
            UsbIpError::Io(e) => e,
            UsbIpError::PeerClosed => io::Error::new(io::ErrorKind::BrokenPipe, err.to_string()),
            UsbIpError::Canceled => io::Error::new(io::ErrorKind::Interrupted, err.to_string()),
            other => io::Error::other(other.to_string()),
        }
    }
}
