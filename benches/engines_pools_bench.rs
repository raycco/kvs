use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use futures::executor::block_on;
use log::{LevelFilter, error, info, warn};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::time::Instant;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use crossbeam_utils::sync::WaitGroup;

use kvs::{ClientPool, KvsEngine, KvsError, KvsStore, SledStore};
use kvs::{KvsServer, KvsClient};
use kvs::threadpool::{ThreadPool, SharedQueueThreadPool, RayonThreadPool};
use kvs::Result;
use kvs::StopHandle;

const FIXED_VAL: &str = "abcdefghijklmnopqrstuvwxyz0123456789";
const KV_COUNT: u32 = 1000;
const THREAD_COUNT_MAX: usize = 128;

/// 获取要测试的线程数序列：1,2,4,8,... 直到 2*cores
fn thread_counts() -> Vec<usize> {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let thread_min = 1;
    let thread_max = 2 * cores;
    let mut vec_threads = Vec::new();
    let mut thread = thread_min;
    while thread <= thread_max {
        vec_threads.push(thread);
        thread *= 2;
    }
    vec_threads
}

/// 找一个空闲端口，启动 server，返回地址
fn start_server<E, P, FE, FP>(
    n_threads: usize,
    engine_factory: FE,
    pool_factory: FP,
) -> Result<(SocketAddr, std::thread::JoinHandle<()>, StopHandle)>
where
    E: KvsEngine + Send + 'static,
    P: ThreadPool + Send + 'static,
    FE: FnOnce(&Path, usize) -> Result<E>,
    FP: FnOnce(usize) -> Result<P>,
{
    // 先 bind :0 拿到一个空闲端口，拿到地址
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind temp listener to pick free port");
    let server_addr = listener.local_addr().expect("get local addr");
    // 立刻 drop，释放这个端口，留给 KvsServer 自己去 bind
    drop(listener);

    let pool = pool_factory(n_threads)?;
    let temp_dir = TempDir::new().expect("create temp dir");
    let store = engine_factory(temp_dir.path(), num_cpus::get() as usize)?;
    let (mut server, stop_handle) = KvsServer::new(server_addr, store, pool)?;

    let thread_handle = thread::spawn(move || {
        let _temp_keep = temp_dir;
        if let Err(e) = server.run() {
            error!("server run error: {:?}", e);
        }
    });
    Ok((server_addr, thread_handle, stop_handle))
}

/// 固定一批 key，保证每次迭代完全一样
fn fixed_keys() -> Vec<String> {
    (0..KV_COUNT).map(|i| format!("fixed_key_{:06}", i)).collect()
}

/// 等待服务端监听就绪，超时返回错误
async fn wait_server_ready(addr: SocketAddr, timeout: Duration) -> Result<()> {
    let start = Instant::now();
    while start.elapsed() < timeout {
        match TcpStream::connect(addr).await {
            Ok(_stream) => {
                // 连上就可以，这条探测连接直接丢弃
                return Ok(());
            }
            Err(e) => {
                // 只有连接被拒绝才重试；其他错误直接返回
                //if let Some(io_err) = e.downcast::<std::io::Error>() {
                    if e.kind() == std::io::ErrorKind::ConnectionRefused {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                //}
                return Err(KvsError::from(e));
            }
        }
    }
    Err(KvsError::Io(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("server at {addr} did not become ready in {timeout:?}"),
    )))
}

fn write_kvs<P: ThreadPool>(
    tpool: &P,
    addr: SocketAddr,
    keys: Vec<String>,
    rt: Arc<tokio::runtime::Runtime>,
    cpool: Arc<ClientPool>,
) -> Result<()> {
    let wg = WaitGroup::new();

    for k in &keys {
        let k = k.clone();
        let wg = wg.clone(); // +1
        let cpool = cpool.clone();
        let rt = rt.clone();
        tpool.spawn(move || {
            // 在这个线程本地新建 runtime
            /*let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build() {
                Ok(r) => r,
                Err(e) => {
                    error!("build runtime failed: {}", e);
                    return;
                }
            };
            let res = rt.block_on(async {
                let client = KvsClient::connect(addr).await?;
                client.set(k, FIXED_VAL.to_string()).await?;
                Ok::<(), KvsError>(())
            });*/
            let res = rt.block_on(async {
                let client = cpool.take().await?;
                let set_res = client.set(k.clone(), FIXED_VAL.to_string()).await;
                if set_res.is_ok() {
                    warn!("set success, {}", k.clone());
                    cpool.put(client).await;
                } else {
                    error!("set failed, discard connection");
                }
                Ok::<(), KvsError>(())
            });
            if let Err(e) = res {
                error!("task err: {}", e);
            }
            drop(wg); // -1
        });
    }

    wg.wait();
    Ok(())
}

fn bench_write<E, P, FE, FP>(
    c: &mut Criterion,
    name: &str,
    engine_factory: FE,
    pool_factory: FP,
)
where
    E: KvsEngine + Send + 'static,
    P: ThreadPool + Send + 'static,
    FE: Fn(&Path, usize) -> Result<E> + Clone,
    FP: Fn(usize) -> Result<P> + Clone,
{
    let thread_counts = thread_counts();
    let keys = fixed_keys();

    for &n in &thread_counts {
        c.bench_with_input(
            BenchmarkId::new(name, n),
            &n,
            |b, &n_threads| {
                let (addr, handle, stop) = start_server(
                    n_threads,
                    engine_factory.clone(),
                    pool_factory.clone(),
                )
                .expect("start server failed");

                let tpool = SharedQueueThreadPool::new(THREAD_COUNT_MAX).expect("create thread pool");
                let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap());
                rt.block_on(wait_server_ready(addr, Duration::from_secs(3)))
                    .expect("server wait ready timeout");
                let cpool = Arc::new(rt.block_on(ClientPool::new(addr, 32)).expect("msg"));
                b.iter(|| {
                    write_kvs(&tpool, addr.clone(), keys.clone(), rt.clone(), cpool.clone()).unwrap();
                });
                rt.block_on(cpool.destroy());
                stop.stop();
                handle.join().expect("server thread join panic");
            },
        );
    }
}

fn bench_read<E, P, FE, FP>(
    c: &mut Criterion,
    name: &str,
    engine_factory: FE,
    pool_factory: FP,
)
where
    E: KvsEngine + Send + Sync + 'static,
    P: ThreadPool + Send + 'static,
    FE: Fn(&Path, usize) -> Result<E> + Clone,
    FP: Fn(usize) -> Result<P> + Clone,
{
    let thread_counts = thread_counts();
    let keys = fixed_keys();
    let fixed_val = FIXED_VAL.to_string();

    for &n in &thread_counts {
        c.bench_with_input(
            BenchmarkId::new(name, n),
            &n,
            |b, &_n_threads| {
                let (addr, handle, stop) = start_server(
                    n,
                    engine_factory.clone(),
                    pool_factory.clone(),
                )
                .expect("start server failed");

                let tpool = SharedQueueThreadPool::new(THREAD_COUNT_MAX)
                    .expect("create thread pool");

                let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap());
                rt.block_on(wait_server_ready(addr, Duration::from_secs(3)))
                    .expect("server wait ready timeout");
                let cpool = Arc::new(rt.block_on(ClientPool::new(addr, 32)).expect("msg"));
                write_kvs(&tpool, addr.clone(), keys.clone(), rt.clone(), cpool.clone()).unwrap();

                // 提前建好一个 tokio runtime，给每一轮迭代复用
                //let rt = Runtime::new().unwrap();
                b.iter(|| {
                    // 在这个线程本地新建 runtime
                    let wg = WaitGroup::new();
                    for k in &keys {
                        let k = k.clone();
                        let server_addr = addr.clone();
                        let expected = fixed_val.clone();
                        let wg = wg.clone();
                        let cpool = cpool.clone();
                        let rt = rt.clone();
                        tpool.spawn(move || {
                            /*let rt = match tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build() {
                                    Ok(r) => r,
                                    Err(e) => {
                                        error!("build runtime failed: {}", e);
                                        return;
                                    }
                                };
                            let res = rt.block_on(async {
                                let client = KvsClient::connect(server_addr).await?;
                                let val = client.get(k).await?;
                                assert_eq!(val, Some(expected));
                                Ok::<(), KvsError>(())
                            });
                            if let Err(e) = res {
                                error!("read failed: {}", e);
                            }*/
                            let res = rt.block_on(async {
                                let client = cpool.take().await?;
                                let val = client.get(k.clone()).await;
                                if val.is_ok() {
                                    warn!("get success, {}", k.clone());
                                    cpool.put(client).await;
                                    assert_eq!(val.unwrap(), Some(expected));
                                } else {
                                    error!("get failed, discard connection");
                                }
                                Ok::<(), KvsError>(())
                            });
                            if let Err(e) = res {
                                error!("task err: {}", e);
                            }
                            drop(wg); // -1
                        });
                    }
                    wg.wait();
                    /*rt.block_on(async {
                        let mut tasks = Vec::new();
                        for k in &keys {
                            let k = k.clone();
                            let server_addr = addr.clone();
                            let expected = fixed_val.clone();

                            let jh = tokio::spawn(async move {
                                let client = KvsClient::connect(server_addr).await.expect("connect client");
                                let val = client.get(k).await.expect("client get");
                                assert_eq!(val, Some(expected));
                            });
                            tasks.push(jh);
                        }

                        for jh in tasks {
                            jh.await.expect("client task panic");
                        }
                    })*/
                });

                rt.block_on(cpool.destroy());
                stop.stop();
                handle.join().expect("server thread join panic");
            },
        );
    }
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "kvs_shared_write",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_shared_read",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_shared_write",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_shared_read",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// KvsStore + RayonQueueThreadPool
fn bench_kvs_rayon_write(c: &mut Criterion) {
    bench_write(
        c,
        "kvs_rayon_write",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| RayonThreadPool::new(sz),
    );
}

// KvsStore + RayonQueueThreadPool
fn bench_kvs_rayon_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_rayon_read",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| RayonThreadPool::new(sz),
    );
}

// SledStore + RayonQueueThreadPool
fn bench_sled_rayon_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_rayon_write",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| RayonThreadPool::new(sz),
    );
}

// SledStore + RayonQueueThreadPool
fn bench_sled_rayon_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_rayon_read",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads),
        |sz| RayonThreadPool::new(sz),
    );
}

fn all_benches(c: &mut Criterion) {
    env_logger::builder().filter_level(LevelFilter::Error).init();
    bench_kvs_shared_write(c);
    bench_kvs_shared_read(c);
    bench_sled_shared_write(c);
    bench_sled_shared_read(c);
    bench_kvs_rayon_write(c);
    bench_kvs_rayon_read(c);
    bench_sled_rayon_write(c);
    bench_sled_rayon_read(c);
}

criterion_group!(benches, all_benches);
criterion_main!(benches);