use crate::KvsEngine;
use crate::error::{Result, KvsError};
use sled::Db;
use std::path::PathBuf;

/// The `SledStore` stores string key/value pairs.
#[derive(Debug)]
pub struct SledStore {
    db: Db,
}

impl SledStore {
    /// Creates a `SeldStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let dir = path.into();
        let db = sled::open(dir.as_path())?;
        Ok(Self { db })
    }
}

impl KvsEngine for SledStore {
    fn set(&mut self, key: String, value: String) -> Result<()> {
        self.db.insert(key.as_bytes(), value.as_bytes())?;
        self.db.flush()?;
        Ok(())
    }

    fn get(&mut self, key: String) -> Result<Option<String>> {
        let maybe_ivec = self.db.get(key.as_bytes())?;
        match maybe_ivec {
            Some(ivec) => {
                let s = String::from_utf8(ivec.to_vec())
                    .map_err(|e| KvsError::ServerError(format!("invalid utf8 value: {e}")))?;
                Ok(Some(s))
            }
            None => Ok(None),
        }
    }

    fn remove(&mut self, key: String) -> Result<()> {
        let existed = self.db.remove(key.as_bytes())?;
        self.db.flush()?;
        if existed.is_none() {
            return Err(KvsError::KeyNotFound);
        }
        Ok(())
    }
}
