
use crate::threadpool::ThreadPool;
use crate::error::Result;
use std::thread;

///
#[derive(Clone)]
pub struct NaiveThreadPool;

impl ThreadPool for NaiveThreadPool {
    fn new(threads: usize) -> Result<Self>
    where Self: Sized {
        // 入参 threads 题目说明：本版本不使用
        Ok(NaiveThreadPool)
    }

    fn spawn<F>(&self, job: F)
    where
        F: FnOnce() + Send + 'static {
        thread::spawn(job);
    }
}