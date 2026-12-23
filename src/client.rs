use std::net::SocketAddr;
use crate::common::{Request, Response};
use crate::error::{Result, KvsError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Key value store client (async version with tokio)
#[derive(Debug)]
pub struct KvsClient {
    stream: TcpStream,
}

impl KvsClient {
    /// Connect to `addr` to access `KvsServer`.
    pub async fn connect(addr: SocketAddr) -> Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self { stream })
    }

    async fn send_command(&mut self, cmd: &Request) -> Result<Response> {
        let payload = postcard::to_allocvec(cmd)?;

        self.stream.write_all(&(payload.len() as u32).to_le_bytes()).await?;
        self.stream.write_all(&payload).await?;
        // tokio AsyncWrite::flush flushes the write buffer
        self.stream.flush().await?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await?;
        let len = u32::from_le_bytes(len_buf) as usize;

        let mut resp_buf = vec![0u8; len];
        self.stream.read_exact(&mut resp_buf).await?;

        let resp: Response = postcard::from_bytes(&resp_buf)?;
        Ok(resp)
    }

    async fn proc_set_rm(&mut self, req: Request) -> Result<()> {
        match self.send_command(&req).await? {
            Response::Ok => Ok(()),
            Response::KeyNotFound => Err(KvsError::KeyNotFound),
            Response::Error(msg) => Err(KvsError::ServerError(msg)),
            _ => Err(KvsError::UnexpectedResponse),
        }
    }

    /// Set the value of a string key in the server.
    pub async fn set(&mut self, key: String, value: String) -> Result<()> {
        let req = Request::Set {
            key,
            value,
        };
        self.proc_set_rm(req).await?;
        Ok(())
    }

    /// Remove a string key in the server.
    pub async fn remove(&mut self, key: String) -> Result<()> {
        let req = Request::Rm { key };
        self.proc_set_rm(req).await?;
        Ok(())
    }

    /// Get the value of a given key from the server.
    pub async fn get(&mut self, key: String) -> Result<Option<String>> {
        let req = Request::Get { key };
        match self.send_command(&req).await? {
            Response::Value(v) => Ok(Some(v)),
            Response::KeyNotFound => Ok(None),
            Response::Error(msg) => Err(KvsError::ServerError(msg)),
            _ => Err(KvsError::UnexpectedResponse),
        }
    }
}
