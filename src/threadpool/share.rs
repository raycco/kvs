
use crate::threadpool::ThreadPool;
use crate::error::Result;
use std::thread;
use crossbeam_channel::{unbounded, Receiver, Sender};
use log::error;
use std::panic;

///
type Job = Box<dyn FnOnce() + Send + 'static>;

///
#[derive(Clone)]
pub struct SharedQueueThreadPool {
    sender: Sender<Job>,
}

impl SharedQueueThreadPool {
    /// 启动一条被监控的 worker
    fn spawn_worker(receiver: Receiver<Job>) {
        // 外层：捕获 worker 自身的 panic，用来兜底重建
        let rx = receiver.clone();
        let handle = thread::spawn(move || {
            while let Ok(job) = rx.recv() {
                let result = panic::catch_unwind(panic::AssertUnwindSafe(job));
                if let Err(e) = result {
                    error!("A task panicked: {:?}", e);
                    // 任务炸了，worker 继续循环，取下一个任务
                }
            }
            // 通道关闭，正常退出，不重建
        });

        // 监控 worker：如果 worker 线程 panic 结束，新建一个补上
        thread::spawn(move || {
            if let Err(_) = handle.join() {
                error!("Worker thread panicked, starting replacement worker");
                Self::spawn_worker(receiver);
            }
        });
    }
}

impl ThreadPool for SharedQueueThreadPool {
    fn new(threads: usize) -> Result<Self> {
        assert!(threads > 0);
        let (sender, receiver) = unbounded::<Job>();

        for _ in 0..threads {
            Self::spawn_worker(receiver.clone());
        }

        Ok(Self { sender })
    }

    fn spawn<F>(&self, job: F)
    where
        F: FnOnce() + Send + 'static {
        let job: Job = Box::new(job);
        self.sender.send(job).unwrap();
    }
}
