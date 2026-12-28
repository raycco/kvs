use crate::KvsEngine;
use crate::error::{Result, KvsError};
use crate::threadpool::ThreadPool;
use sled::Db;
use std::path::PathBuf;

/// The `SledStore` stores string key/value pairs.
#[derive(Debug, Clone)]
pub struct SledStore<P: ThreadPool> {
    db: Db,
    pool: P,
}

impl <P: ThreadPool> SledStore<P> {
    /// Creates a `SeldStore`.
    pub fn open(path: impl Into<PathBuf>, threads: usize) -> Result<Self> {
        let dir = path.into();
        let db = sled::open(dir.as_path())?;
        let pool = P::new(threads)?;
        Ok(Self { db, pool })
    }
}

impl <P: ThreadPool> KvsEngine for SledStore<P> {
    fn set(&self, key: String, value: String) -> impl Future<Output = Result<()>> + Send {
        let db = self.db.clone();
        let pool = self.pool.clone();
        async move {
            super::run_blocking(pool, move || -> Result<()> {
                db.insert(key.as_bytes(), value.as_bytes())?;
                db.flush()?;
                Ok(())
            })
            .await?
        }
    }

    fn get(&self, key: String) -> impl Future<Output = Result<Option<String>>> + Send {
        let db = self.db.clone();
        let pool = self.pool.clone();
        async move {
            super::run_blocking(pool, move || -> Result<Option<String>> {
                let maybe_ivec = db.get(key.as_bytes())?;
                match maybe_ivec {
                    Some(ivec) => {
                        let s = String::from_utf8(ivec.to_vec())
                            .map_err(|e| KvsError::ServerError(format!("invalid utf8 value: {e}")))?;
                        Ok(Some(s))
                    }
                    None => Ok(None),
                }
            })
            .await?
        }
    }

    fn remove(&self, key: String) -> impl Future<Output = Result<()>> + Send {
        let db = self.db.clone();
        let pool = self.pool.clone();
        async move {
            super::run_blocking(pool, move || -> Result<()> {
                let existed = db.remove(key.as_bytes())?;
                db.flush()?;
                if existed.is_none() {
                    return Err(KvsError::KeyNotFound);
                }
                Ok(())
            })
            .await?
        }
    }
}
