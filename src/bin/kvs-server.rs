use clap::Parser;
use kvs::threadpool::{RayonThreadPool, SharedQueueThreadPool, ThreadPool};
use log::{Record, error, info};
use std::io::Write;
use std::env::current_dir;
use std::time::SystemTime;
use std::{fs, thread};
use std::net::SocketAddr;
use std::path::Path;
use num_cpus;
use kvs::*;

#[derive(Debug, Parser)]
#[command(
    name = "kvs-server",
    version = env!("CARGO_PKG_VERSION"),
    author = env!("CARGO_PKG_AUTHORS"),
    about = env!("CARGO_PKG_DESCRIPTION"),
    disable_help_subcommand = true,
    propagate_version = false
)]
struct Cli {
    #[arg(long)]
    addr: Option<String>,
    #[arg(long)]
    engine: Option<String>,
}

const ENGINE_MARK_FILE: &str = ".engine";
const DEFAULT_ADDR: &str = "127.0.0.1:4000";

#[derive(Debug, PartialEq, Eq)]
enum EngineKind {
    Kvs,
    Sled,
}

impl EngineKind {
    fn from_str(s: &str) -> Option<Self> {
        match s {
            "kvs" => Some(Self::Kvs),
            "sled" => Some(Self::Sled),
            _ => None,
        }
    }
    fn as_str(&self) -> &'static str {
        match self {
            EngineKind::Kvs => "kvs",
            EngineKind::Sled => "sled",
        }
    }
}

/// 读取已经保存的引擎标记；不存在返回 None
fn get_existing_engine() -> Result<Option<EngineKind>> {
    let p = Path::new(ENGINE_MARK_FILE);
    if !p.exists() {
        return Ok(None);
    }
    let content = fs::read_to_string(p)?;
    let kind = EngineKind::from_str(content.trim())
        .ok_or(KvsError::InvalidEngineMark)?;
    Ok(Some(kind))
}

fn save_engine_mark(kind: &EngineKind) -> Result<()> {
    fs::write(ENGINE_MARK_FILE, kind.as_str())?;
    Ok(())
}

fn run_with<E: KvsEngine>(engine: E, addr: SocketAddr) -> Result<()> {
    let pool = RayonThreadPool::new(num_cpus::get() as usize)?;
    // 创建 KvsServer
    let mut server = KvsServer::new(addr, engine, pool)?;
    info!("kvs server listening on {}", addr);

    // 开始运行
    server.0.run()?;
    Ok(())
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

fn main() -> Result<()> {
    env_logger::builder()
        .format(format_log)
        .filter_level(log::LevelFilter::Info)
        .init();
    let cli = Cli::parse();

    // 解析地址
    let addr_str = cli.addr.as_deref().unwrap_or(DEFAULT_ADDR);
    let addr: SocketAddr = addr_str.parse()?;

    // 已有数据里的引擎
    let existing_engine = get_existing_engine()?;

    // 确定最终引擎
    let selected_engine = match (cli.engine, existing_engine) {
        (Some(name), Some(exist)) => {
            let req = EngineKind::from_str(&name)
                .ok_or(KvsError::InvalidEngineName(name))?;
            if req != exist {
                error!("error: data was persisted with engine {}, cannot use {}", exist.as_str(), req.as_str());
                return Err(KvsError::EngineMismatch(exist.as_str().to_string(),req.as_str().to_string()));
            }
            req
        }
        (Some(name), None) => {
            let req = EngineKind::from_str(&name)
                .ok_or(KvsError::InvalidEngineName(name))?;
            save_engine_mark(&req)?;
            req
        }
        (None, Some(exist)) => exist,
        (None, None) => {
            let default = EngineKind::Kvs;
            save_engine_mark(&default)?;
            default
        }
    };

    info!("kvs-server {}", env!("CARGO_PKG_VERSION"));
    info!("start server, engine: {}, addr: {}", selected_engine.as_str(), addr);

    match selected_engine {
        EngineKind::Kvs => run_with(KvsStore::<SharedQueueThreadPool>::open(
            current_dir()?, num_cpus::get() as usize)?, addr)?,
        EngineKind::Sled => run_with(SledStore::<SharedQueueThreadPool>::open(
            current_dir()?, num_cpus::get() as usize)?,addr)?,
    };

    Ok(())
}