use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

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



///
#[derive(Clone)]
pub struct StopHandle {
    pub(crate) should_stop: Arc<AtomicBool>
}

impl StopHandle {
    ///
    pub fn stop(&self) {
        self.should_stop.store(true, Ordering::Relaxed);
    }
}