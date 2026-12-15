use serde::{Deserialize, Serialize};

/// Request
#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Set { key: String, value: String },
    Get { key: String },
    Rm { key: String },
}

/// Response
#[derive(Debug, Serialize, Deserialize)]
pub enum Response {
    Ok,
    Value(String),
    KeyNotFound,
    Error(String),
}