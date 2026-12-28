
//! This module provides various thread pools. All thread pools should implement
//! the `ThreadPool` trait.

use crate::error::Result;

/// Trait for a thread pool.
pub trait ThreadPool: Clone + Send + Sync + 'static {
    /// 创建池，参数 threads 代表目标线程数
    fn new(threads: usize) -> Result<Self>
    where Self: Sized;

    /// 提交任务，每次在 Naive 版本里直接 spawn 新线程
    fn spawn<F>(&self, job: F)
    where
        F: FnOnce() + Send + 'static;
}

mod naive;
mod rayon;
mod share;

pub use self::naive::NaiveThreadPool;
pub use self::rayon::RayonThreadPool;
pub use self::share::SharedQueueThreadPool;