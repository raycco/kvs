use std::io;
use serde_json;
use thiserror::Error;

/// Error type for kvs.
#[derive(Debug, Error)]
pub enum KvsError {
    /// IO error.
    #[error("{0}")]
    Io(#[from] io::Error),
    /// Serialization or deserialization error.
    #[error("{0}")]
    Serde(#[from] serde_json::Error),
    /// Serialization or deserialization error.
    #[error("{0}")]
    SerdeCbor(#[from] serde_cbor::Error),
    /// Serialization or deserialization error.
    #[error("{0}")]
    Bincode(#[from] Box<bincode::ErrorKind>),
    /// Serialization or deserialization error.
    #[error("postcard error: {0}")]
    Postcard(#[from] postcard::Error),
    /// Serialization or deserialization error.
    #[error("Key not found")]
    KeyNotFound,
    /// Unexpected command type error.
    /// It indicated a corrupted log or a program bug.
    #[error("Unexpected command type")]
    UnexpectedCommandType,
}

/// Result type for kvs.
pub type Result<T> = std::result::Result<T, KvsError>;