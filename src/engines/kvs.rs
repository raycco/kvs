use crate::KvsEngine;
use crate::error::Result;
use crate::engines::kv::KvStore;
use std::path::PathBuf;

/// The `KvsStore` stores string key/value pairs.
#[derive(Debug, Clone)]
pub struct KvsStore {
    db: KvStore,
}

impl KvsStore {
    /// Creates a `KvsStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let db = KvStore::open(path)?;
        Ok(Self { db: db })
    }
}

impl KvsEngine for KvsStore {
    fn set(&self, key: String, value: String) -> Result<()> {
        self.db.set(key, value)?;
        Ok(())
    }

    fn get(&self, key: String) -> Result<Option<String>> {
        return self.db.get(key);
    }

    fn remove(&self, key: String) -> Result<()> {
        self.db.remove(key)?;
        Ok(())
    }
}
