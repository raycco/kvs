use std::net::{SocketAddr, TcpListener, TcpStream};
use log::{error, info};

use crate::error::{Result, KvsError};
use crate::common::{Request, Response};
use crate::engines::KvsEngine;
use crate::threadpool::{ThreadPool, SharedQueueThreadPool};
use std::io::{Read, Write};
use num_cpus;

/// The server of a key value store.
pub struct KvsServer<E: KvsEngine> {
    listener: TcpListener,
    engine: E,
    pool: SharedQueueThreadPool,
}

impl <E: KvsEngine> KvsServer<E> {
    /// Create a `KvsServer` with a given storage engine.
    pub fn new(addr: SocketAddr, engine: E) -> Result<Self> {
        let listener = TcpListener::bind(addr)?;
        let pool = SharedQueueThreadPool::new(num_cpus::get() as u32)?;
        Ok(Self { listener, engine, pool })
    }

    /// Run the server listening on the given address
    pub fn run(&mut self) -> Result<()> {
        for stream in self.listener.incoming() {
            match stream {
                Ok(stream) => {
                    // 这里利用 Clone：每个连接 clone 一份 engine
                    let engine = self.engine.clone();
                    self.pool.spawn(move || {
                        if let Err(e) = Self::handle_connection(&engine, stream) {
                            error!("connection error: {}", e);
                        }
                    });
                }
                Err(e) => error!("accept error: {}", e),
            }
        }
        Ok(())
    }

    fn handle_connection(engine: &E, mut stream: TcpStream) -> Result<()> {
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
                _ => Response::Error("unexpected response".to_string())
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
        Ok(())
    }
}