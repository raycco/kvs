use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;
use log::{error, info};

use crate::error::{Result, KvsError};
use crate::common::{Request, Response, StopHandle};
use crate::engines::KvsEngine;
use crate::threadpool::ThreadPool;
use std::io::{ErrorKind, Read, Write};

/// The server of a key value store.
pub struct KvsServer<E: KvsEngine, P: ThreadPool> {
    stop: Arc<AtomicBool>,
    listener: TcpListener,
    engine: E,
    pool: P,
}

impl <E: KvsEngine, P: ThreadPool> KvsServer<E, P> {
    /// Create a `KvsServer` with a given storage engine.
    pub fn new(addr: SocketAddr, engine: E, pool: P) -> Result<(Self, StopHandle)> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true).expect("set nonblocking");
        let should_stop = Arc::new(AtomicBool::new(false));

        let server = Self {
            engine,
            pool,
            listener,
            stop: should_stop.clone(),
        };
        let stop_handle = StopHandle {should_stop};
        Ok((server, stop_handle))
    }

    /// Run the server listening on the given address
    pub fn run(&mut self) -> Result<()> {
        let stop_flag = self.stop.clone();

        while !stop_flag.load(Ordering::Relaxed) {
            match self.listener.accept() {
                Ok((stream, _addr)) => {
                    let engine = self.engine.clone();
                    let stop = self.stop.clone();
                    self.pool.spawn(move || {
                        if let Err(e) = Self::handle_connection(engine, stream, stop) {
                            error!("handle connection error: {}", e);
                        }
                    });
                    /*self.pool.spawn(move || {
                        let engine = engine;
                        let stream = stream;
                        let panic_result = catch_unwind(AssertUnwindSafe(move || {
                            if let Err(e) = Self::handle_connection(engine, stream, stop) {
                                error!("[server] handle_connection error: {}", e);
                            }
                        }));

                        if let Err(panic_err) = panic_result {
                            error!("[server] worker panicked while handling connection: {:?}", panic_err);
                        }
                    });*/
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    // 无连接，小 sleep 轮询停止标记
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(e) => {
                    if !stop_flag.load(Ordering::Relaxed) {
                        error!("accept error: {}", e);
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    fn handle_connection(engine: E, mut stream: TcpStream, stop: Arc<AtomicBool>) -> Result<()> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;

        let mut cmd_buf = vec![0u8; len];
        stream.read_exact(&mut cmd_buf)?;
        let req: Request = postcard::from_bytes(&cmd_buf)?;

        info!("kvs server handle connection request: {:?}", req);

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
                Err(e) => Response::Error(e.to_string()),
            },
            Request::Rm { key } => match engine.remove(key) {
                Ok(_) => Response::Ok,
                Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                Err(e) => Response::Error(e.to_string()),
            },
        };

        info!("kvs server handle connection response: {:?}", resp);

        let out = postcard::to_allocvec(&resp)?;
        stream.write_all(&(out.len() as u32).to_le_bytes())?;
        stream.write_all(&out)?;
        stream.flush()?;

        //let _ = stream.shutdown(Shutdown::Write);
        Ok(())
        /*loop {
            if stop.load(Ordering::Relaxed) {
                break;
            }

            let mut len_buf = [0u8; 4];
            match stream.read_exact(&mut len_buf) {
                Ok(_) => { }
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                    // 客户端正常关闭连接，长连接结束
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {
                    continue;
                }
                Err(e) => return Err(KvsError::Io(e)),
            }
            let len = u32::from_le_bytes(len_buf) as usize;

            let mut cmd_buf = vec![0u8; len];
            stream.read_exact(&mut cmd_buf)?;
            let req: Request = postcard::from_bytes(&cmd_buf)?;

            info!("kvs server handle connection request: {:?}", req);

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
                    Err(e) => Response::Error(e.to_string()),
                },
                Request::Rm { key } => match engine.remove(key) {
                    Ok(_) => Response::Ok,
                    Err(KvsError::KeyNotFound) => Response::KeyNotFound,
                    Err(e) => Response::Error(e.to_string()),
                },
            };

            info!("kvs server handle connection response: {:?}", resp);

            let out = postcard::to_allocvec(&resp)?;
            stream.write_all(&(out.len() as u32).to_le_bytes())?;
            stream.write_all(&out)?;
            stream.flush()?;
            // 删掉 shutdown！这里不能关写端，否则长连接断了
            // let _ = stream.shutdown(Shutdown::Write);
        }
        Ok(())*/
    }
}