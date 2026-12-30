use std::{
    net::SocketAddr,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

use log::{info, warn};

use crate::KvsClient;
use crate::Result;

struct IdleConn {
    client: KvsClient,
    created_at: Instant,
}

///
#[derive(Clone)]
pub struct ClientPool {
    addr: SocketAddr,
    max_conns: usize,
    idle_timeout: Duration,
    inner: Arc<(Mutex<PoolState>, Condvar)>,
}

struct PoolState {
    idle: Vec<IdleConn>,
    total: usize,
}

impl ClientPool {
    ///
    pub fn new(addr: SocketAddr, max_conns: usize, idle_timeout: Duration) -> Self {
        Self {
            addr,
            max_conns,
            idle_timeout,
            inner: Arc::new((
                Mutex::new(PoolState {
                    idle: Vec::new(),
                    total: 0,
                }),
                Condvar::new(),
            )),
        }
    }

    ///
    pub fn get(&self) -> Result<KvsClient> {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap();

        loop {
            // 清理过期空闲
            state
                .idle
                .retain(|entry| entry.created_at.elapsed() < self.idle_timeout);

            if let Some(entry) = state.idle.pop() {
                info!("reuse idle kvs client");
                return Ok(entry.client);
            }

            if state.total < self.max_conns {
                state.total += 1;
                drop(state);
                info!("create new client connection");
                return KvsClient::connect(self.addr);
            }

            info!("wait client");
            state = cvar.wait(state).unwrap();
        }
    }

    ///
    pub fn put(&self, client: KvsClient) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap();
        state.idle.push(IdleConn {
            client,
            created_at: Instant::now(),
        });
        cvar.notify_one();
    }

    ///
    pub fn dec_and_notify(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap();
        state.total = state.total.saturating_sub(1);
        cvar.notify_one();
    }

    ///
    pub fn clear_idle(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap();
        while let Some(_) = state.idle.pop() {
            state.total = state.total.saturating_sub(1);
        }
        cvar.notify_all();
    }
}

///
pub struct ClientGuard {
    pool: ClientPool,
    client: Option<KvsClient>,
}

impl ClientGuard {
    ///
    pub fn new(pool: ClientPool, client: KvsClient) -> Self {
        Self { pool, client: Some(client) }
    }

    ///
    pub fn client(&mut self) -> &mut KvsClient {
        self.client.as_mut().unwrap()
    }

    ///
    pub fn discard(&mut self) {
        if self.client.take().is_some() {
            self.pool.dec_and_notify();
        }
    }
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            self.pool.put(c);
        }
    }
}
