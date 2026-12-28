use log::error;

use crate::KvsEngine;
use crate::error::Result;
use crate::engines::kv::KvStore;
use crate::threadpool::ThreadPool;
use std::path::PathBuf;

/// The `KvsStore` stores string key/value pairs.
#[derive(Debug, Clone)]
pub struct KvsStore<P: ThreadPool> {
    db: KvStore,
    pool: P,
}

impl <P: ThreadPool> KvsStore<P> {
    /// Creates a `KvsStore`.
    pub fn open(path: impl Into<PathBuf>, threads: usize) -> Result<Self> {
        let pool = P::new(threads)?;
        let db = KvStore::open(path)?;
        Ok(Self { db, pool })
    }
}

impl <P: ThreadPool> KvsEngine for KvsStore<P> {
    fn set(&self, key: String, value: String) -> impl Future<Output = Result<()>> + Send {
        let db = self.db.clone();
        let pool = self.pool.clone();
        async move {
            super::run_blocking(pool, move || -> Result<()> {
                db.set(key, value)?;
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
                return db.get(key);
            })
            .await?
        }
    }

    fn remove(&self, key: String) -> impl Future<Output = Result<()>> + Send {
        let db = self.db.clone();
        let pool = self.pool.clone();
        async move {
            super::run_blocking(pool, move || -> Result<()> {
                db.remove(key)?;
                Ok(())
            })
            .await?
        }
    }
}
