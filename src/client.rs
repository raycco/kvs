use std::net::SocketAddr;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::common::{Request, Response};
use crate::error::{Result, KvsError};
use futures::lock::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Key value store client (async version with tokio)
#[derive(Debug)]
pub struct KvsClientInner {
    stream: TcpStream,
}

/// Key value store client (async version with tokio)
#[derive(Debug, Clone)]
pub struct KvsClient {
    inner: Arc<Mutex<KvsClientInner>>,
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

impl KvsClient {
    /// Connect to `addr` to access `KvsServer`.
    pub fn connect(addr: SocketAddr) -> BoxFuture<Result<Self>> {
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            Ok(Self {
                inner: Arc::new(Mutex::new(KvsClientInner { stream })),
            })
        })
    }

    fn send_command(&self, cmd: Request) -> BoxFuture<Result<Response>> {
        let inner = self.inner.clone();
        Box::pin(async move {
            let mut guard = inner.lock().await;
            let payload = postcard::to_allocvec(&cmd)?;

            guard.stream.write_all(&(payload.len() as u32).to_le_bytes()).await?;
            guard.stream.write_all(&payload).await?;
            // tokio AsyncWrite::flush flushes the write buffer
            guard.stream.flush().await?;

            let mut len_buf = [0u8; 4];
            guard.stream.read_exact(&mut len_buf).await?;
            let len = u32::from_le_bytes(len_buf) as usize;

            let mut resp_buf = vec![0u8; len];
            guard.stream.read_exact(&mut resp_buf).await?;

            let resp: Response = postcard::from_bytes(&resp_buf)?;
            Ok(resp)
        })
    }

    fn proc_set_rm(&self, req: Request) -> BoxFuture<Result<()>> {
        let fut = self.send_command(req);
        Box::pin(async move {
            match fut.await? {
                Response::Ok => Ok(()),
                Response::KeyNotFound => Err(KvsError::KeyNotFound),
                Response::Error(msg) => Err(KvsError::ServerError(msg)),
                _ => Err(KvsError::UnexpectedResponse),
            }
        })
    }

    /// Set the value of a string key in the server.
    pub fn set(&self, key: String, value: String) -> BoxFuture<Result<()>> {
        let req = Request::Set { key, value };
        self.proc_set_rm(req)
    }

    /// Remove a string key in the server.
    pub fn remove(&self, key: String) -> BoxFuture<Result<()>> {
        let req = Request::Rm { key };
        self.proc_set_rm(req)
    }

    /// Get the value of a given key from the server.
    pub fn get(&self, key: String) -> BoxFuture<Result<Option<String>>> {
        let fut = self.send_command(Request::Get { key });
        Box::pin(async move {
            match fut.await? {
                Response::Value(v) => Ok(Some(v)),
                Response::KeyNotFound => Ok(None),
                Response::Error(msg) => Err(KvsError::ServerError(msg)),
                _ => Err(KvsError::UnexpectedResponse),
            }
        })
    }
}