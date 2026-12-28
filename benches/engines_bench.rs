use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use futures::executor::block_on;
use kvs::threadpool::SharedQueueThreadPool;
use rand::RngExt;
use tempfile::TempDir;
use std::path::Path;

use kvs::{KvsEngine, KvsStore, SledStore};
use kvs::Result;

const WRITE_COUNT: usize = 100;
const READ_COUNT: usize = 500;
const MIN_LEN: usize = 1;
const MAX_LEN: usize = 100_000;

/// 生成随机字符串，长度范围 [min, max]
fn random_string(min: usize, max: usize) -> String {
    let mut rng = rand::rng();
    let len = rng.random_range(min..=max);
    (0..len).map(|_| rng.random::<char>()).collect()
}

/// 通用写 benchmark：写 count 条，key/value 长度 [1,100000]
fn bench_write<E, F>(c: &mut Criterion, name: &str, open: F)
where
    E: KvsEngine,
    F: Fn(&Path, usize) -> Result<E> + Clone,
{
    c.bench_function(name, |b| {
        b.iter_with_setup(
            || {
                let dir = TempDir::new().unwrap();
                let store = open(dir.path(), num_cpus::get() as usize).unwrap();
                (dir, store)
            },
            |(_dir, store)| {
                for _ in 0..WRITE_COUNT {
                    let k = random_string(MIN_LEN, MAX_LEN);
                    let v = random_string(MIN_LEN, MAX_LEN);
                    block_on(store.set(k, v)).unwrap();
                }
            },
        )
    });
}

/// 通用读 benchmark：预先写入 1000 条，循环随机读取
fn bench_read<E, F>(c: &mut Criterion, name: &str, open: F)
where
    E: KvsEngine,
    F: Fn(&Path, usize) -> Result<E> + Clone,
{
    c.bench_function(name, |b| {
        let dir = TempDir::new().unwrap();
        let store = open(dir.path(), num_cpus::get() as usize).unwrap();
        let mut keys = Vec::with_capacity(READ_COUNT);
        for _ in 0..READ_COUNT {
            let k = random_string(MIN_LEN, MAX_LEN);
            let v = random_string(MIN_LEN, MAX_LEN);
            block_on(store.set(k.clone(), v)).unwrap();
            keys.push(k);
        }

        b.iter_batched(
            // setup：计时外，生成这一批要传给 get 的 String
            || {
                let mut rng = rand::rng();
                (0..READ_COUNT)
                    .map(|_| {
                        let idx = rng.random_range(0..keys.len());
                        keys[idx].clone()
                    })
                    .collect::<Vec<String>>()
            },
            // routine：计时内，只跑 get，move 进去，不再 clone
            |batch| {
                for k in batch {
                    block_on(store.get(k)).unwrap();
                }
            },
            BatchSize::SmallInput,
        );
    });
}

fn all_benches(c: &mut Criterion) {
    bench_write(c, "kvs_write",|path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads));
    bench_write(c, "sled_write", |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads));
    bench_read(c, "kvs_read", |path, threads| KvsStore::<SharedQueueThreadPool>::open(path, threads));
    bench_read(c, "sled_read", |path, threads| SledStore::<SharedQueueThreadPool>::open(path, threads));
}

criterion_group!(benches, all_benches);
criterion_main!(benches);