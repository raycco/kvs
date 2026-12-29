use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use log::{error, warn};
use tokio::sync::Mutex;

use crate::client::KvsClient;
use crate::error::{Result, KvsError};

#[derive(Debug)]
struct InnerPool {
    free: Vec<KvsClient>,
    addr: SocketAddr,
}

///
#[derive(Debug, Clone)]
pub struct ClientPool {
    inner: Arc<Mutex<InnerPool>>,
    destroyed: Arc<AtomicBool>,
}

impl ClientPool {
    /// 异步构造，预创建 size 个连接
    pub async fn new(addr: SocketAddr, size: usize) -> Result<Self> {
        let mut free = Vec::with_capacity(size);
        for _ in 0..size {
            let client = KvsClient::connect(addr).await?;
            free.push(client);
        }
        let inner = InnerPool { free, addr };
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            destroyed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// 取出连接：空闲有则复用，没有则新建；销毁后返回错误
    pub async fn take(&self) -> Result<KvsClient> {
        if self.destroyed.load(Ordering::Relaxed) {
            return Err(KvsError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "pool destroyed",
            )));
        }

        let mut guard = self.inner.lock().await;
        if let Some(c) = guard.free.pop() {
            warn!("get {}", guard.addr);
            return Ok(c);
        }
        // 池子里没有空闲，新建
        KvsClient::connect(guard.addr).await
    }

    /// 归还连接；已销毁则直接丢弃
    pub async fn put(&self, client: KvsClient) {
        if self.destroyed.load(Ordering::Relaxed) {
            return;
        }
        let mut guard = self.inner.lock().await;
        warn!("put {}", guard.addr);
        guard.free.push(client);
    }

    /// 标记销毁 + 清空空闲连接
    pub async fn destroy(&self) {
        self.destroyed.store(true, Ordering::Relaxed);
        let mut guard = self.inner.lock().await;
        guard.free.clear();
    }

    /// 
    pub fn is_destroyed(&self) -> bool {
        self.destroyed.load(Ordering::Relaxed)
    }
}
