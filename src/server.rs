use log::{debug, error, info};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};
use oneshot::Receiver;
use crossbeam_queue::SegQueue;
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::common::{Request, Response, StopHandle};
use crate::engines::KvsEngine;
use crate::error::{KvsError, Result};
use crate::threadpool::ThreadPool;

const LISTENER_TOKEN: Token = Token(0);
const WAKE_TOKEN: Token = Token(65535);

#[derive(Debug)]
enum ConnState {
    ReadLen,
    ReadPayload { len: usize, buf: Vec<u8> },
    Processing { rx: Receiver<Response> },
    WriteResp { data: Vec<u8>, pos: usize },
}

struct Conn<E: KvsEngine> {
    stream: TcpStream,
    state: ConnState,
    engine: E
}

impl<E: KvsEngine> Conn<E> {
    fn new(stream: TcpStream, engine: E) -> Result<Self> {
        Ok(Self {
            stream,
            state: ConnState::ReadLen,
            engine
        })
    }
}

/// The server of a key value store.
pub struct KvsServer<E: KvsEngine, P: ThreadPool> {
    stop: Arc<AtomicBool>,
    listener: TcpListener,
    engine: E,
    pool: P,
}

impl<E: KvsEngine, P: ThreadPool> KvsServer<E, P> {
    /// Create a `KvsServer` with a given storage engine.
    pub fn new(addr: SocketAddr, engine: E, pool: P) -> Result<(Self, StopHandle)> {
        let listener = TcpListener::bind(addr)?;
        let should_stop = Arc::new(AtomicBool::new(false));

        let server = Self {
            engine,
            pool,
            listener,
            stop: should_stop.clone(),
        };
        let stop_handle = StopHandle { should_stop };
        Ok((server, stop_handle))
    }

    /// Run the server listening on the given address
    pub fn run(&mut self) -> Result<()> {
        let stop_flag = self.stop.clone();
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(1024);

        let registry = poll.registry();
        registry.register(&mut self.listener, LISTENER_TOKEN, Interest::READABLE)?;
        let waker = Arc::new(Waker::new(registry, WAKE_TOKEN)?);

        // 待检查的连接 token 队列
        let pending = Arc::new(SegQueue::<Token>::new());

        let mut conns: HashMap<Token, Conn<E>> = HashMap::new();
        let mut next_token: usize = 1;
        let engine = self.engine.clone();

        while !stop_flag.load(Ordering::SeqCst) {
            poll.poll(&mut events, Some(std::time::Duration::from_millis(100)))?;

            for event in events.iter() {
                if stop_flag.load(Ordering::SeqCst) {
                    break;
                }
                match event.token() {
                    LISTENER_TOKEN => {
                        Self::accept_new_connection(
                            &self.listener,
                            poll.registry(),
                            &mut conns,
                            &mut next_token,
                            engine.clone()
                        )?;
                    }
                    WAKE_TOKEN => {
                        debug!("wake from worker");
                    }
                    token => {
                        let close = match conns.get_mut(&token) {
                            Some(conn) => Self::dispatch_event(
                                conn,
                                event,
                                &self.pool,
                                poll.registry(),
                                token,
                                waker.clone(),
                                pending.clone(),
                            )
                            .unwrap_or_else(|e| {
                                error!("conn {} error: {}", token.0, e);
                                true
                            }),
                            None => false,
                        };
                        if close {
                            conns.remove(&token);
                        }
                    }
                }
            }

            // 只处理队列里标记为待检查的连接
            let registry = poll.registry();
            let mut to_close = Vec::new();
            while let Some(token) = pending.pop() {
                if let Some(conn) = conns.get_mut(&token) {
                    if let Err(e) = Self::check_processing_result(conn, registry, token) {
                        error!("check processing err: {}", e);
                        to_close.push(token);
                    }
                }
            }
            for t in to_close {
                conns.remove(&t);
            }
        }
        Ok(())
    }

    fn accept_new_connection(
        listener: &TcpListener,
        registry: &mio::Registry,
        conns: &mut HashMap<Token, Conn<E>>,
        next_token: &mut usize,
        engine: E
    ) -> Result<()> {
        loop {
            match listener.accept() {
                Ok((stream, _addr)) => {
                    let token = Token(*next_token);
                    *next_token += 1;
                    let mut conn = Conn::new(stream, engine.clone())?;
                    registry.register(&mut conn.stream, token, Interest::READABLE)?;
                    conns.insert(token, conn);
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

    fn dispatch_event(
        conn: &mut Conn<E>,
        event: &mio::event::Event,
        pool: &P,
        registry: &mio::Registry,
        token: Token,
        waker: Arc<Waker>,
        pending: Arc<SegQueue<Token>>,
    ) -> Result<bool> {
        if event.is_readable() {
            if Self::read_frame(conn, pool, token, waker, pending)? {
                return Ok(true);
            }
        }
        if event.is_writable() {
            if Self::write_response(conn, registry, token)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn read_frame(
        conn: &mut Conn<E>,
        pool: &P,
        token: Token,
        waker: Arc<Waker>,
        pending: Arc<SegQueue<Token>>,
    ) -> Result<bool> {
        loop {
            match conn.state {
                ConnState::ReadLen => {
                    let eof = Self::read_length_header(conn)?;
                    if eof {
                        return Ok(true);
                    }
                }
                ConnState::ReadPayload { .. } => {
                    let eof = Self::read_payload_body(
                            conn, pool, token, 
                            Arc::clone(&waker), 
                            Arc::clone(&pending)
                        )?;
                    if eof {
                        return Ok(true);
                    }
                }
                ConnState::Processing { .. } | ConnState::WriteResp { .. } => break,
            }
        }
        Ok(false)
    }

    fn read_length_header(conn: &mut Conn<E>) -> Result<bool> {
        let mut buf = [0u8; 4];
        match conn.stream.read(&mut buf) {
            Ok(0) => return Ok(true),
            Ok(n) if n < 4 => {
                return Err(KvsError::Io(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "partial length header",
                )));
            }
            Ok(_) => {
                let len = u32::from_le_bytes(buf) as usize;
                conn.state = ConnState::ReadPayload {
                    len,
                    buf: Vec::with_capacity(len),
                };
                Ok(false)
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(KvsError::Io(e)),
        }
    }

    fn read_payload_body(
        conn: &mut Conn<E>,
        pool: &P,
        token: Token,
        waker: Arc<Waker>,
        pending: Arc<SegQueue<Token>>,
    ) -> Result<bool> {
        let (len, buf) = match &mut conn.state {
            ConnState::ReadPayload { len, buf } => (len, buf),
            _ => unreachable!("read_payload_body called in wrong state"),
        };

        let need = *len - buf.len();
        let mut tmp = vec![0u8; need];
        match conn.stream.read(&mut tmp) {
            Ok(0) => return Ok(true),
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if buf.len() == *len {
                    let req: Request = postcard::from_bytes(buf)?;
                    info!("kvs server handle request: {:?}", req);
                    let (tx, rx) = oneshot::channel();
                    let engine = conn.engine.clone();

                    pool.spawn(move || {
                        let resp = match req {
                            Request::Set { key, value } => match engine.set(key, value) {
                                Ok(_) => Response::Ok,
                                Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                                Err(KvsError::Io(e)) => Response::Error(format!("io: {}", e)),
                                Err(KvsError::Postcard(e)) => Response::Error(format!("postcard: {}", e)),
                                Err(KvsError::ServerError(s)) => Response::Error(s),
                                Err(_) => Response::Error("unexpected error".to_string()),
                            },
                            Request::Get { key } => match engine.get(key) {
                                Ok(Some(v)) => Response::Value(v),
                                Ok(None) => Response::KeyNotFound,
                                Err(e) => Response::Error(format!("get err: {}", e)),
                            },
                            Request::Rm { key } => match engine.remove(key) {
                                Ok(_) => Response::Ok,
                                Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                                Err(e) => Response::Error(format!("remove err: {}", e)),
                            },
                        };
                        if tx.send(resp).is_err() {
                            error!("oneshot send failed, receiver gone");
                        }
                        pending.push(token);
                        if let Err(e) = waker.wake() {
                            error!("waker wake failed: {}", e);
                        }
                    });
                    conn.state = ConnState::Processing { rx };
                }
                Ok(false)
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(KvsError::Io(e)),
        }
    }

    fn check_processing_result(
        conn: &mut Conn<E>,
        registry: &mio::Registry,
        token: Token,
    ) -> Result<()> {
        let rx = match &mut conn.state {
            ConnState::Processing { rx } => {
                rx
            }
            _ => return Ok(()),
        };
        match rx.try_recv() {
            Ok(resp) => {
                info!("response ready: {:?}", resp);
                let mut payload = postcard::to_allocvec(&resp)?;
                let mut head = (payload.len() as u32).to_le_bytes().to_vec();
                head.append(&mut payload);
                conn.state = ConnState::WriteResp { data: head, pos: 0 };

                registry.reregister(
                    &mut conn.stream,
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )?;
                Ok(())
            }
            Err(oneshot::TryRecvError::Empty) => {
                info!("response empty, will retry later");
                // 还没好，再次压回队列等待下一次唤醒
                Ok(())
            }
            Err(oneshot::TryRecvError::Disconnected) => Err(KvsError::Io(std::io::Error::new(
                ErrorKind::BrokenPipe,
                "worker dropped sender",
            ))),
        }
    }

    fn write_response(conn: &mut Conn<E>, registry: &mio::Registry, token: Token) -> Result<bool> {
        let (data, pos) = match &mut conn.state {
            ConnState::WriteResp { data, pos } => (data, pos),
            _ => return Ok(false),
        };
        while *pos < data.len() {
            match conn.stream.write(&data[*pos..]) {
                Ok(0) => return Ok(true),
                Ok(n) => *pos += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(KvsError::Io(e)),
            }
        }
        if *pos == data.len() {
            conn.state = ConnState::ReadLen;
            registry.reregister(&mut conn.stream, token, Interest::READABLE)?;
        }
        Ok(false)
    }
}
