use super::error::{Result, KvsError};
use crate::threadpool::ThreadPool;
use std::pin::Pin;
use std::task::{Context, Poll};
use futures::channel::oneshot;

/// 包装阻塞函数，提交到自定义线程池，返回 Future
pub struct BlockingFuture<T> {
    rx: oneshot::Receiver<T>,
}

impl<T> Future for BlockingFuture<T> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match Pin::new(&mut this.rx).poll(cx) {
            Poll::Ready(Ok(v)) => Poll::Ready(Ok(v)),
            Poll::Ready(Err(_)) => Poll::Ready(Err(KvsError::ServerError(
                "blocking task dropped in thread pool".to_string(),
            ))),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub fn run_blocking<F, T>(pool: impl ThreadPool, f: F) -> BlockingFuture<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    pool.spawn(move || {
        let _ = tx.send(f());
    });
    BlockingFuture { rx }
}

/// Trait for a key value storage engine.
pub trait KvsEngine: Clone + Send + Sync + 'static{
    /// Sets the value of a string key to a string.
    ///
    /// If the key already exists, the previous value will be overwritten.
    fn set(&self, key: String, value: String) -> impl Future<Output = Result<()>> + Send;

    /// Gets the string value of a given string key.
    ///
    /// Returns `None` if the given key does not exist.
    fn get(&self, key: String) -> impl Future<Output = Result<Option<String>>> + Send;

    /// Removes a given key.
    ///
    /// # Errors
    ///
    /// It returns `KvsError::KeyNotFound` if the given key is not found.
    fn remove(&self, key: String) -> impl Future<Output = Result<()>> + Send;
}

mod kv;
mod sled;
mod kvs;

pub use self::kv::KvStore;
pub use self::kvs::KvsStore;
pub use self::sled::SledStore;
