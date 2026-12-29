use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::io::{Read, Write, ErrorKind};

use log::{debug, error, info, warn};
use mio::{Interest, Poll, Token, Waker};
use mio::net::{TcpListener as MioTcpListener, TcpStream as MioTcpStream};
use tokio::sync::oneshot;

use crate::error::{Result, KvsError};
use crate::common::{Request, Response, StopHandle};
use crate::engines::KvsEngine;
use crate::threadpool::ThreadPool;

const LISTENER_TOKEN: Token = Token(0);
const WAKER_TOKEN: Token = Token(1);

#[derive(Debug)]
enum ConnState {
    ReadLen { buf: [u8; 4], pos: usize },
    ReadPayload { len: usize, buf: Vec<u8>, pos: usize },
    WaitResult { rx: oneshot::Receiver<Response> },
    WriteResp { out: Vec<u8>, pos: usize },
}

#[derive(Debug)]
enum Action {
    Continue,
    SwitchState(ConnState),
    Close,
}

struct Connection {
    stream: MioTcpStream,
    state: ConnState,
}

/// The server of a key value store.
pub struct KvsServer<E: KvsEngine, P: ThreadPool> {
    stop: Arc<AtomicBool>,
    engine: E,
    _pool: P,
    addr: SocketAddr,
    tokio_rt: tokio::runtime::Runtime,
}

impl<E: KvsEngine + Clone + Send + Sync + 'static, P: ThreadPool> KvsServer<E, P> {
    /// Create a `KvsServer` with a given storage engine.
    pub fn new(addr: SocketAddr, engine: E, pool: P) -> Result<(Self, StopHandle)> {
        let should_stop = Arc::new(AtomicBool::new(false));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;

        Ok((
            Self {
                stop: should_stop.clone(),
                engine,
                _pool: pool,
                addr,
                tokio_rt: rt,
            },
            StopHandle { should_stop },
        ))
    }

    /// Run the server listening on the given address
    pub fn run(&mut self) -> Result<()> {
        let mut poll = Poll::new()?;
        let waker = Arc::new(Waker::new(poll.registry(), WAKER_TOKEN)?);

        let mut listener = MioTcpListener::bind(self.addr)?;
        poll.registry().register(&mut listener, LISTENER_TOKEN, Interest::READABLE)?;

        let mut conns: HashMap<Token, Connection> = HashMap::new();
        let mut next_token: usize = 2;
        let stop_flag = self.stop.clone();
        let engine = self.engine.clone();
        let tokio_rt = &self.tokio_rt;

        let mut events = mio::Events::with_capacity(1024);

        while !stop_flag.load(Ordering::Relaxed) {
            poll.poll(&mut events, Some(std::time::Duration::from_millis(100)))?;

            for event in events.iter() {
                if event.token() == LISTENER_TOKEN {
                    Self::accept_new_connection(
                        poll.registry(),
                        &mut listener,
                        &mut conns,
                        &mut next_token,
                    )?;
                    continue;
                }

                if event.token() == WAKER_TOKEN {
                    for (token, conn) in conns.iter_mut() {
                        if let ConnState::WaitResult { rx } = &mut conn.state {
                            match rx.try_recv() {
                                Ok(resp) => {
                                    info!("response: {:?}", resp);
                                    let out = postcard::to_allocvec(&resp)?;
                                    let mut write_buf = Vec::new();
                                    write_buf.extend_from_slice(&((out.len() as u32).to_le_bytes()));
                                    write_buf.extend_from_slice(&out);
                                    conn.state = ConnState::WriteResp {
                                        out: write_buf,
                                        pos: 0,
                                    };
                                    if let Err(e) = poll.registry().reregister(
                                        &mut conn.stream,
                                        *token,
                                        Interest::WRITABLE,
                                    ) {
                                        error!("reregister write ready: {}", e);
                                    }
                                }
                                Err(oneshot::error::TryRecvError::Empty) => {}
                                Err(oneshot::error::TryRecvError::Closed) => {
                                    error!("oneshot closed, task dropped");
                                    conn.state = ConnState::ReadLen { buf: [0u8; 4], pos: 0 };
                                }
                            }
                        }
                    }
                    continue;
                }

                let token = event.token();
                let conn = match conns.get_mut(&token) {
                    Some(c) => c,
                    None => continue,
                };

                if event.is_error() || event.is_read_closed() || event.is_write_closed() {
                    warn!("connection closed, token {:?}", token);
                    conns.remove(&token);
                    continue;
                }

                let action = match &mut conn.state {
                    ConnState::ReadLen { buf, pos } => {
                        Self::process_read_len(&mut conn.stream, buf, pos)?
                    }
                    ConnState::ReadPayload { len, buf, pos } => {
                        Self::process_read_payload(&mut conn.stream, len, buf, pos, engine.clone(), waker.clone(), tokio_rt)?
                    }
                    ConnState::WaitResult { .. } => Action::Continue,
                    ConnState::WriteResp { out, pos } => {
                        Self::process_write_resp(&mut conn.stream, out, pos)?
                    }
                };

                match action {
                    Action::Continue => {}
                    Action::SwitchState(new_state) => {
                        match &new_state {
                            ConnState::WriteResp { .. } => {
                                conn.state = new_state;
                                poll.registry().reregister(&mut conn.stream, token, Interest::WRITABLE)?;
                                continue;
                            }
                            ConnState::WaitResult { .. } => {
                                conn.state = new_state;
                            }
                            _ => {
                                conn.state = new_state;
                            }
                        }
                    }
                    Action::Close => {
                        conns.remove(&token);
                        continue;
                    }
                }

                poll.registry().reregister(&mut conn.stream, token, Interest::READABLE)?;
            }
        }
        Ok(())
    }

    fn accept_new_connection(
        registry: &mio::Registry,
        listener: &mut MioTcpListener,
        conns: &mut HashMap<Token, Connection>,
        next_token: &mut usize,
    ) -> Result<()> {
        loop {
            match listener.accept() {
                Ok((mut stream, _addr)) => {
                    let token = Token(*next_token);
                    *next_token += 1;
                    registry.register(&mut stream, token, Interest::READABLE)?;
                    conns.insert(token, Connection {
                        stream,
                        state: ConnState::ReadLen { buf: [0u8; 4], pos: 0 },
                    });
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => {
                    error!("accept error: {}", e);
                    break;
                }
            }
        }
        Ok(())
    }

    fn process_read_len(
        stream: &mut MioTcpStream,
        buf: &mut [u8; 4],
        pos: &mut usize,
    ) -> Result<Action> {
        match stream.read(&mut buf[*pos..]) {
            Ok(0) => Ok(Action::Close),
            Ok(n) => {
                *pos += n;
                if *pos == 4 {
                    let len = u32::from_le_bytes(*buf) as usize;
                    Ok(Action::SwitchState(ConnState::ReadPayload {
                        len,
                        buf: vec![0u8; len],
                        pos: 0,
                    }))
                } else {
                    Ok(Action::Continue)
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(Action::Continue),
            Err(e) => Err(e.into()),
        }
    }

    fn process_read_payload(
        stream: &mut MioTcpStream,
        _len: &usize,
        buf: &mut Vec<u8>,
        pos: &mut usize,
        engine: E,
        waker: Arc<Waker>,
        tokio_rt: &tokio::runtime::Runtime,
    ) -> Result<Action> {
        match stream.read(&mut buf[*pos..]) {
            Ok(0) => Ok(Action::Close),
            Ok(n) => {
                *pos += n;
                if *pos == buf.len() {
                    let req: Request = match postcard::from_bytes(buf) {
                        Ok(r) => r,
                        Err(e) => {
                            error!("deserialize request: {}", e);
                            return Ok(Action::Close);
                        }
                    };
                    info!("request: {:?}", req);

                    let (tx, rx) = oneshot::channel();
                    tokio_rt.spawn(async move {
                        let resp = match req {
                            Request::Set { key, value } => match engine.set(key, value).await {
                                Ok(_) => Response::Ok,
                                Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                                Err(KvsError::Io(e)) => Response::Error(format!("io: {}", e)),
                                Err(KvsError::Postcard(e)) => Response::Error(format!("postcard: {}", e)),
                                Err(KvsError::ServerError(s)) => Response::Error(s),
                                Err(_) => Response::Error("unexpected error".to_string()),
                            },
                            Request::Get { key } => match engine.get(key).await {
                                Ok(Some(v)) => Response::Value(v),
                                Ok(None) => Response::KeyNotFound,
                                Err(e) => Response::Error(e.to_string()),
                            },
                            Request::Rm { key } => match engine.remove(key).await {
                                Ok(_) => Response::Ok,
                                Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                                Err(e) => Response::Error(e.to_string()),
                            },
                        };
                        let _ = tx.send(resp);
                        let _ = waker.wake();
                    });
                    Ok(Action::SwitchState(ConnState::WaitResult { rx }))
                } else {
                    Ok(Action::Continue)
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(Action::Continue),
            Err(e) => Err(e.into()),
        }
    }

    fn process_write_resp(
        stream: &mut MioTcpStream,
        out: &mut [u8],
        pos: &mut usize,
    ) -> Result<Action> {
        match stream.write(&out[*pos..]) {
            Ok(0) => Ok(Action::Close),
            Ok(n) => {
                debug!("process_write_resp {} {}",n , out.len());
                *pos += n;
                if *pos == out.len() {
                    Ok(Action::SwitchState(ConnState::ReadLen {
                        buf: [0u8; 4],
                        pos: 0,
                    }))
                } else {
                    Ok(Action::Continue)
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(Action::Continue),
            Err(e) => Err(e.into()),
        }
    }
}
