use std::{io, net::AddrParseError};
use serde_json;
use thiserror::Error;

/// Error type for kvs.
#[derive(Debug, Error)]
pub enum KvsError {
    /// IO error.
    #[error("{0}")]
    Io(#[from] io::Error),
    /// IO error.
    #[error("{0}")]
    AddrParseError(#[from] AddrParseError),
    /// sled error.
    #[error("{0}")]
    SledError(#[from] sled::Error),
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
    /// Server error
    #[error("server error: {0}")]
    ServerError(String),
    /// Unexpected Response
    #[error("unexpected response from server")]
    UnexpectedResponse,
    ///
    #[error("invalid engine mark in data directory")]
    InvalidEngineMark,
    ///
    #[error("invalid engine name: {0}")]
    InvalidEngineName(String),
    /// existing requested
    #[error("engine mismatch: data uses {0}, requested {1}")]
    EngineMismatch(String, String),
    /// SegmentFrozen
    #[error("segment frozen")]
    SegmentFrozen,
}

/// Result type for kvs.
pub type Result<T> = std::result::Result<T, KvsError>;