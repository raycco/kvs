use std::io;
use std::net::SocketAddr;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::common::{Request, Response};
use crate::error::{Result, KvsError};
use futures::lock::{Mutex, OwnedMutexGuard, OwnedMutexLockFuture};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

#[derive(Debug)]
pub struct KvsClientInner {
    stream: TcpStream,
}

/// Key value store client (async version with tokio)
#[derive(Debug, Clone)]
pub struct KvsClient {
    inner: Arc<Mutex<KvsClientInner>>,
}

// -----------------------------------------------------------------------------
// ConnectFuture
// -----------------------------------------------------------------------------
pub enum ConnectFuture {
    Connecting(Pin<Box<dyn Future<Output = io::Result<TcpStream>> + Send>>),
    Done,
}

impl Future for ConnectFuture {
    type Output = Result<KvsClient>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut *self {
            ConnectFuture::Connecting(f) => {
                let stream = match f.as_mut().poll(cx) {
                    Poll::Ready(res) => res?,
                    Poll::Pending => return Poll::Pending,
                };
                *self = ConnectFuture::Done;
                Poll::Ready(Ok(KvsClient {
                    inner: Arc::new(Mutex::new(KvsClientInner { stream })),
                }))
            }
            ConnectFuture::Done => panic!("poll after complete"),
        }
    }
}

// -----------------------------------------------------------------------------
// SendCommandFuture
// 不再带生命周期，Owned 锁持有 Arc
// -----------------------------------------------------------------------------
pub enum SendCommandFuture {
    AcquireLock(OwnedMutexLockFuture<KvsClientInner>, Request),
    WriteLen {
        guard: Option<OwnedMutexGuard<KvsClientInner>>,
        payload: Vec<u8>,
        written: usize,
    },
    WritePayload {
        guard: Option<OwnedMutexGuard<KvsClientInner>>,
        payload: Vec<u8>,
        written: usize,
    },
    Flush {
        guard: Option<OwnedMutexGuard<KvsClientInner>>,
    },
    ReadLen {
        guard: Option<OwnedMutexGuard<KvsClientInner>>,
        buf: [u8; 4],
        filled: usize,
    },
    ReadBody {
        guard: Option<OwnedMutexGuard<KvsClientInner>>,
        buf: Vec<u8>,
        filled: usize,
    },
    Done(Result<Response>),
}

impl Future for SendCommandFuture {
    type Output = Result<Response>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            match &mut *self {
                SendCommandFuture::AcquireLock(lock_fut, req) => {
                    let guard = match Pin::new(lock_fut).poll(cx) {
                        Poll::Ready(g) => g,
                        Poll::Pending => return Poll::Pending,
                    };
                    let payload = postcard::to_allocvec(req)?;
                    *self = SendCommandFuture::WriteLen {
                        guard: Some(guard),
                        payload,
                        written: 0,
                    };
                }

                SendCommandFuture::WriteLen { guard, payload, written } => {
                    let g = guard.as_mut().unwrap();
                    let len_bytes = (payload.len() as u32).to_le_bytes();
                    let w = &len_bytes[*written..];
                    let n = match Pin::new(&mut g.stream).poll_write(cx, w) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => return Poll::Pending,
                    };
                    *written += n;
                    if *written == 4 {
                        *self = SendCommandFuture::WritePayload {
                            guard: guard.take(),
                            payload: std::mem::take(payload),
                            written: 0,
                        };
                    }
                }

                SendCommandFuture::WritePayload { guard, payload, written } => {
                    let g = guard.as_mut().unwrap();
                    let w = &payload[*written..];
                    let n = match Pin::new(&mut g.stream).poll_write(cx, w) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => return Poll::Pending,
                    };
                    *written += n;
                    if *written == payload.len() {
                        *self = SendCommandFuture::Flush {
                            guard: guard.take(),
                        };
                    }
                }

                SendCommandFuture::Flush { guard } => {
                    let g = guard.as_mut().unwrap();
                    match Pin::new(&mut g.stream).poll_flush(cx) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => return Poll::Pending,
                    }
                    *self = SendCommandFuture::ReadLen {
                        guard: guard.take(),
                        buf: [0u8; 4],
                        filled: 0,
                    };
                }

                SendCommandFuture::ReadLen { guard, buf, filled } => {
                    let g = guard.as_mut().unwrap();
                    let mut rb = ReadBuf::new(&mut buf[*filled..]);
                    match Pin::new(&mut g.stream).poll_read(cx, &mut rb) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => return Poll::Pending,
                    }
                    *filled += rb.filled().len();
                    if *filled == 4 {
                        let len = u32::from_le_bytes(*buf) as usize;
                        *self = SendCommandFuture::ReadBody {
                            guard: guard.take(),
                            buf: vec![0u8; len],
                            filled: 0,
                        };
                    }
                }

                SendCommandFuture::ReadBody { guard, buf, filled } => {
                    let g = guard.as_mut().unwrap();
                    let mut rb = ReadBuf::new(&mut buf[*filled..]);
                    match Pin::new(&mut g.stream).poll_read(cx, &mut rb) {
                        Poll::Ready(r) => r?,
                        Poll::Pending => return Poll::Pending,
                    }
                    *filled += rb.filled().len();
                    if *filled == buf.len() {
                        let resp: Response = postcard::from_bytes(buf)?;
                        *self = SendCommandFuture::Done(Ok(resp));
                    }
                }

                SendCommandFuture::Done(res) => {
                    let out = std::mem::replace(res, Err(KvsError::UnexpectedResponse));
                    return Poll::Ready(out);
                }
            }
        }
    }
}

// -----------------------------------------------------------------------------
// ProcSetRmFuture
// -----------------------------------------------------------------------------
pub enum ProcSetRmFuture {
    Send(SendCommandFuture),
    Done,
}

impl Future for ProcSetRmFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut *self {
            ProcSetRmFuture::Send(f) => {
                let resp = match Pin::new(f).poll(cx) {
                    Poll::Ready(r) => r?,
                    Poll::Pending => return Poll::Pending,
                };
                let out = match resp {
                    Response::Ok => Ok(()),
                    Response::KeyNotFound => Err(KvsError::KeyNotFound),
                    Response::Error(msg) => Err(KvsError::ServerError(msg)),
                    _ => Err(KvsError::UnexpectedResponse),
                };
                *self = ProcSetRmFuture::Done;
                Poll::Ready(out)
            }
            ProcSetRmFuture::Done => panic!("poll after complete"),
        }
    }
}

// -----------------------------------------------------------------------------
// ClientGetFuture
// -----------------------------------------------------------------------------
pub enum ClientGetFuture {
    Send(SendCommandFuture),
    Done,
}

impl Future for ClientGetFuture {
    type Output = Result<Option<String>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut *self {
            ClientGetFuture::Send(f) => {
                let resp = match Pin::new(f).poll(cx) {
                    Poll::Ready(r) => r?,
                    Poll::Pending => return Poll::Pending,
                };
                let out = match resp {
                    Response::Value(v) => Ok(Some(v)),
                    Response::KeyNotFound => Ok(None),
                    Response::Error(msg) => Err(KvsError::ServerError(msg)),
                    _ => Err(KvsError::UnexpectedResponse),
                };
                *self = ClientGetFuture::Done;
                Poll::Ready(out)
            }
            ClientGetFuture::Done => panic!("poll after complete"),
        }
    }
}

// -----------------------------------------------------------------------------
// KvsClient public API
// -----------------------------------------------------------------------------
impl KvsClient {
    /// Connect to `addr` to access `KvsServer`.
    pub fn connect(addr: SocketAddr) -> ConnectFuture {
        ConnectFuture::Connecting(Box::pin(TcpStream::connect(addr)))
    }

    fn send_command(&self, cmd: Request) -> SendCommandFuture {
        let inner = self.inner.clone();
        SendCommandFuture::AcquireLock(inner.lock_owned(), cmd)
    }

    fn proc_set_rm(&self, req: Request) -> ProcSetRmFuture {
        ProcSetRmFuture::Send(self.send_command(req))
    }

    /// Set the value of a string key in the server.
    pub fn set(&self, key: String, value: String) -> ProcSetRmFuture {
        self.proc_set_rm(Request::Set { key, value })
    }

    /// Remove a string key in the server.
    pub fn remove(&self, key: String) -> ProcSetRmFuture {
        self.proc_set_rm(Request::Rm { key })
    }

    /// Get the value of a given key from the server.
    pub fn get(&self, key: String) -> ClientGetFuture {
        ClientGetFuture::Send(self.send_command(Request::Get { key }))
    }
}




