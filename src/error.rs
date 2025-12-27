use thiserror::Error;

#[derive(Error, Debug)]
pub enum RtmpError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Handshake failed: {0}")]
    HandshakeFailed(String),

    #[error("Invalid chunk: {0}")]
    InvalidChunk(String),

    #[error("Invalid message: {0}")]
    InvalidMessage(String),

    #[error("AMF parse error: {0}")]
    AmfError(String),

    #[error("Stream not found: {0}")]
    StreamNotFound(String),

    #[error("Connection closed")]
    ConnectionClosed,

    #[error("Protocol error: {0}")]
    Protocol(String),
}

pub type Result<T> = std::result::Result<T, RtmpError>;
