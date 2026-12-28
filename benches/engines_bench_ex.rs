use criterion::{Criterion, criterion_group, criterion_main};
use log::{LevelFilter, Record, error};
use std::io::Write;
use tempfile::TempDir;
use tokio::runtime::Runtime;
use std::path::Path;
use std::thread;
use std::time::SystemTime;
use crossbeam_utils::sync::WaitGroup;

use kvs::{KvsEngine, KvsError, KvsStore, SledStore};
use kvs::threadpool::{ThreadPool, SharedQueueThreadPool};
use kvs::Result;

const FIXED_VAL: &str = "abcdefghijklmnopqrstuvwxyz0123456789";
const KV_COUNT: u32 = 1000;
const THREAD_COUNT_MAX: usize = 8;

/// 固定一批 key，保证每次迭代完全一样
fn fixed_keys() -> Vec<String> {
    (0..KV_COUNT).map(|i| format!("fixed_key_{:06}", i)).collect()
}

fn write_kvs<E: KvsEngine, P: ThreadPool>(
    tpool: &P,
    store: E,
    keys: Vec<String>
) -> Result<()> {
    let wg = WaitGroup::new();

    for k in &keys {
        let k = k.clone();
        let wg = wg.clone(); // +1
        let store = store.clone();
        tpool.spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build() {
                Ok(r) => r,
                Err(e) => {
                    error!("build runtime failed: {}", e);
                    return;
                }
            };
            let res = rt.block_on(async {
                store.set(k, FIXED_VAL.to_string()).await?;
                Ok::<(), KvsError>(())
            });
            if let Err(e) = res {
                error!("write failed: {}", e);
            }
            drop(wg); // -1
        });
    }

    wg.wait();
    Ok(())
}

fn bench_write<E, FE>(
    c: &mut Criterion,
    name: &str,
    engine_factory: FE,
)
where
    E: KvsEngine + Send + 'static,
    FE: Fn(&Path, usize) -> Result<E> + Clone,
{
    let keys = fixed_keys();
    c.bench_function(
        name,
        |b| {
            let temp_dir = TempDir::new().expect("create temp dir");
            let store = engine_factory(temp_dir.path(), num_cpus::get() as usize).expect("create store");

            let tpool = SharedQueueThreadPool::new(THREAD_COUNT_MAX).expect("create thread pool");
            b.iter(|| {
                write_kvs(&tpool, store.clone(), keys.clone()).unwrap();
            });
        },
    );
}

fn bench_read<E, FE>(
    c: &mut Criterion,
    name: &str,
    engine_factory: FE,
)
where
    E: KvsEngine + Send + 'static,
    FE: Fn(&Path, usize) -> Result<E> + Clone,
{
    let keys = fixed_keys();
    let fixed_val = FIXED_VAL.to_string();

    c.bench_function(
        name,
        |b| {
            let temp_dir = TempDir::new().expect("create temp dir");
            let store = engine_factory(temp_dir.path(), num_cpus::get() as usize).expect("create store");

            let tpool = SharedQueueThreadPool::new(THREAD_COUNT_MAX).expect("create thread pool");
            write_kvs(&tpool, store.clone(), keys.clone()).unwrap();

            // 提前建好一个 tokio runtime，给每一轮迭代复用
            let rt = Runtime::new().unwrap();
            b.iter(|| {
                
                rt.block_on(async {
                    let mut tasks = Vec::new();
                    for k in &keys {
                        let k = k.clone();
                        let expected = fixed_val.clone();
                        let store = store.clone();
                        let jh = tokio::spawn(async move {
                            let val = store.get(k).await.expect("store get");
                            assert_eq!(val, Some(expected));
                        });
                        tasks.push(jh);
                    }

                    for jh in tasks {
                        jh.await.expect("store task panic");
                    }
                })
            });
        },
    );
    
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "kvs_shared_write",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads)
    );
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_shared_read",
        |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads)
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_shared_write",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads)
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_shared_read",
        |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads)
    );
}

fn format_log(buf: &mut env_logger::fmt::Formatter, record: &Record<'_>) -> std::io::Result<()> {
    let tid = thread::current().id();
    let file = record.file().unwrap_or("?");
    let filename = Path::new(file)
        .file_name()
        .and_then(|os| os.to_str())
        .unwrap_or("?");
    let line = record.line().unwrap_or(0);
    let now = SystemTime::now();
    let dt = chrono::DateTime::<chrono::Utc>::from(now);

    writeln!(
        buf,
        "[{} {:?} {} {}:{}] {}",
        dt.format("%Y-%m-%dT%H:%M:%S%.3fZ"), // %.3f 毫秒,
        tid,
        record.level(),
        filename,
        line,
        record.args()
    )
}

fn all_benches(c: &mut Criterion) {
    env_logger::builder()
        .format(format_log)
        .filter_level(LevelFilter::Error)
        .init();
    bench_kvs_shared_write(c);
    bench_kvs_shared_read(c);
    bench_sled_shared_write(c);
    bench_sled_shared_read(c);
}

criterion_group!(benches, all_benches);
criterion_main!(benches);