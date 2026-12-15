use std::net::{SocketAddr, TcpStream};
use crate::common::{Request, Response};
use std::io::{Read, Write};
use crate::error::{Result, KvsError};

/// Key value store client
#[derive(Debug)]
pub struct KvsClient {
    stream: TcpStream,
}

impl KvsClient {
    /// Connect to `addr` to access `KvsServer`.
    pub fn connect(addr: SocketAddr) -> Result<Self> {
        let stream = TcpStream::connect(addr)?;
        Ok(Self { stream })
    }

    fn send_command(&mut self, cmd: &Request) -> Result<Response> {
        let payload = postcard::to_allocvec(cmd)?;

        self.stream.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.stream.write_all(&payload)?;
        self.stream.flush()?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;

        let mut resp_buf = vec![0u8; len];
        self.stream.read_exact(&mut resp_buf)?;

        let resp: Response = postcard::from_bytes(&resp_buf)?;
        Ok(resp)
    }

    fn proc_set_rm(&mut self, req: Request) -> Result<()> {
        match self.send_command(&req)? {
            Response::Ok => Ok(()),
            Response::KeyNotFound => Err(KvsError::KeyNotFound),
            Response::Error(msg) => Err(KvsError::ServerError(msg)),
            _ => Err(KvsError::UnexpectedResponse),
        }
    }

    /// Set the value of a string key in the server.
    pub fn set(&mut self, key: String, value: String) -> Result<()> {
        let req = Request::Set {
            key: key.to_string(),
            value: value.to_string(),
        };
        self.proc_set_rm(req)?;
        Ok(())
    }

    /// Remove a string key in the server.
    pub fn remove(&mut self, key: String) -> Result<()> {
        let req = Request::Rm { key: key.to_string() };
        self.proc_set_rm(req)?;
        Ok(())
    }

    /// Get the value of a given key from the server.
    pub fn get(&mut self, key: String) -> Result<Option<String>> {
        let req = Request::Get { key: key.to_string() };
        match self.send_command(&req)? {
            Response::Value(v) => Ok(Some(v)),
            Response::KeyNotFound => Ok(None),
            Response::Error(msg) => Err(KvsError::ServerError(msg)),
            _ => Err(KvsError::UnexpectedResponse),
        }
    }    
}