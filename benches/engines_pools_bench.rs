use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use log::{LevelFilter, error};
use tempfile::TempDir;
use std::net::SocketAddr;
use std::path::Path;
use std::thread;
use std::time::Duration;
use crossbeam_utils::sync::WaitGroup;

use kvs::{ClientGuard, ClientPool, KvsEngine, KvsStore, SledStore};
use kvs::{KvsServer, KvsClient};
use kvs::threadpool::{ThreadPool, SharedQueueThreadPool, RayonThreadPool};
use kvs::Result;
use kvs::StopHandle;

const FIXED_VAL: &str = "abcdefghijklmnopqrstuvwxyz0123456789";
const KV_COUNT: u32 = 1000;
const THREAD_COUNT_MAX: usize = 128;
const CONN_COUNT_MAX: usize = 128;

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
    FE: FnOnce(&Path) -> Result<E>,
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
    let store = engine_factory(temp_dir.path())?;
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

fn write_kvs<P: ThreadPool>(
    tpool: &P,
    addr: SocketAddr,
    keys: Vec<String>,
    cpool: ClientPool
) -> Result<()> {
    let wg = WaitGroup::new();

    for k in &keys {
        let k = k.clone();
        let wg = wg.clone(); // +1
        let cpool = cpool.clone();

        tpool.spawn(move || {
            let mut guard = ClientGuard::new(cpool.clone(), cpool.get().expect("client take"));
            let client = guard.client();
            /*let mut cli = match KvsClient::connect(addr) {
                Ok(c) => c,
                Err(e) => {
                    error!("write connect failed: {}", e);
                    return;
                }
            };*/
            if let Err(e) = client.set(k, FIXED_VAL.to_string()) {
                error!("write set failed: {}", e);
                guard.discard();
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
    FE: Fn(&Path) -> Result<E> + Clone,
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
                let cpool = ClientPool::new(addr, CONN_COUNT_MAX, Duration::from_secs(30));
                b.iter(|| {
                    write_kvs(&tpool, addr.clone(), keys.clone(), cpool.clone()).unwrap();
                });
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
    E: KvsEngine + Send + 'static,
    P: ThreadPool + Send + 'static,
    FE: Fn(&Path) -> Result<E> + Clone,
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
                let cpool = ClientPool::new(addr, CONN_COUNT_MAX, Duration::from_secs(30));
                write_kvs(&tpool, addr.clone(), keys.clone(), cpool.clone()).unwrap();
                
                b.iter(|| {
                    let wg = WaitGroup::new();
                    for k in &keys {
                        let k = k.clone();
                        let wg = wg.clone();
                        let server_addr = addr.clone();
                        tpool.spawn(move || {
                            let mut client = KvsClient::connect(server_addr).expect("connect client");
                            let val = client.get(k).expect("cmd get");
                            assert_eq!(val, Some(FIXED_VAL.to_string()));
                            drop(wg);
                        });
                    }
                    wg.wait();
                });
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
        |path| KvsStore::open(path),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_shared_read",
        |path| KvsStore::open(path),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_shared_write",
        |path| SledStore::open(path),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_shared_read",
        |path| SledStore::open(path),
        |sz| SharedQueueThreadPool::new(sz),
    );
}

// KvsStore + RayonQueueThreadPool
fn bench_kvs_rayon_write(c: &mut Criterion) {
    bench_write(
        c,
        "kvs_rayon_write",
        |path| KvsStore::open(path),
        |sz| RayonThreadPool::new(sz),
    );
}

// KvsStore + RayonQueueThreadPool
fn bench_kvs_rayon_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_rayon_read",
        |path| KvsStore::open(path),
        |sz| RayonThreadPool::new(sz),
    );
}

// SledStore + RayonQueueThreadPool
fn bench_sled_rayon_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_rayon_write",
        |path| SledStore::open(path),
        |sz| RayonThreadPool::new(sz),
    );
}

// SledStore + RayonQueueThreadPool
fn bench_sled_rayon_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_rayon_read",
        |path| SledStore::open(path),
        |sz| RayonThreadPool::new(sz),
    );
}

fn all_benches(c: &mut Criterion) {
    env_logger::builder().filter_level(LevelFilter::Warn).init();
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