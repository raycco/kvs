use criterion::{Criterion, criterion_group, criterion_main};
use log::{LevelFilter, error};
use tempfile::TempDir;
use std::path::Path;
use crossbeam_utils::sync::WaitGroup;

use kvs::{KvsEngine, KvsStore, SledStore};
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
            /*let res = clipool.take();
            if let Ok(mut client) = res {
                error!("1 {k}");
                let ok = client.set(k.clone(), FIXED_VAL.to_string()).is_ok();
                error!("2 {k}");
                if ok {
                    clipool.put(client);
                }
            }*/
            if let Err(e) = store.set(k, FIXED_VAL.to_string()) {
                error!("write set failed: {}", e);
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
    FE: Fn(&Path) -> Result<E> + Clone,
{
    let keys = fixed_keys();
    c.bench_function(
        name,
        |b| {
            let temp_dir = TempDir::new().expect("create temp dir");
            let store = engine_factory(temp_dir.path()).expect("create store");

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
    FE: Fn(&Path) -> Result<E> + Clone,
{
    let keys = fixed_keys();

    c.bench_function(
        name,
        |b| {
            let temp_dir = TempDir::new().expect("create temp dir");
            let store = engine_factory(temp_dir.path()).expect("create store");

            let tpool = SharedQueueThreadPool::new(THREAD_COUNT_MAX).expect("create thread pool");
            write_kvs(&tpool, store.clone(), keys.clone()).unwrap();

            b.iter(|| {
                let wg = WaitGroup::new();
                for k in &keys {
                    let k = k.clone();
                    let wg = wg.clone();
                    let store = store.clone();
                    tpool.spawn(move || {
                        let val = store.get(k).expect("client get");
                        assert_eq!(val, Some(FIXED_VAL.to_string()));
                        drop(wg);
                    });
                }
                wg.wait();
            });
        },
    );
    
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "kvs_shared_write",
        |path| KvsStore::open(path)
    );
}

// KvsStore + SharedQueueThreadPool
fn bench_kvs_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "kvs_shared_read",
        |path| KvsStore::open(path)
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_write(c: &mut Criterion) {
    bench_write(
        c,
        "sled_shared_write",
        |path| SledStore::open(path)
    );
}

// SledStore + SharedQueueThreadPool
fn bench_sled_shared_read(c: &mut Criterion) {
    bench_read(
        c,
        "sled_shared_read",
        |path| SledStore::open(path)
    );
}

fn all_benches(c: &mut Criterion) {
    env_logger::builder().filter_level(LevelFilter::Warn).init();
    bench_kvs_shared_write(c);
    bench_kvs_shared_read(c);
    bench_sled_shared_write(c);
    bench_sled_shared_read(c);
}

criterion_group!(benches, all_benches);
criterion_main!(benches);