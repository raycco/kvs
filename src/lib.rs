#![deny(missing_docs)]
//! A simple key/value store.

pub use engines::{KvsEngine, KvsStore, SledStore, KvStore};
pub use error::{KvsError, Result};
pub use server::KvsServer;
pub use client::KvsClient;
pub use common::StopHandle;
pub use clientpool::{ClientPool, ClientGuard};

mod engines;
mod error;
mod common;
mod client;
mod server;
mod clientpool;
pub mod threadpool;
