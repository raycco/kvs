#![allow(unused)]

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use arc_swap::ArcSwap;
use crossbeam_skiplist::SkipMap;
use log::{error, info, warn};
use rustix::io::pread;
use serde::{Deserialize, Serialize};
use serde_json::Deserializer;
use crate::error::{KvsError, Result};
use unsigned_varint::{encode, decode};
use bincode::{serialize, deserialize};
use serde_cbor;
use postcard;

const COMPACTION_THRESHOLD: u64 = 1024 * 1024;
const SEGMENT_MAX_SIZE: u64 = 256 * 1024;
const DEFAULT_SEGMENT_ID: u64 = 1;

const WAL_FILE_PREFIX: &str = "wal_";
const WAL_FILE_SUFFIX: &str = ".log";

/// The `KvStore` stores string key/value pairs.
///
/// Key/value pairs are persisted to disk in log files. Log files are named after
/// monotonically increasing generation numbers with a `log` extension name.
/// A `BTreeMap` in memory stores the keys and the value locations for fast query.
///
/// ```rust
/// # use kvs::{KvStore, Result};
/// # fn try_main() -> Result<()> {
/// use std::env::current_dir;
/// let mut store = KvStore::open(current_dir()?)?;
/// store.set("key".to_owned(), "value".to_owned())?;
/// let val = store.get("key".to_owned())?;
/// assert_eq!(val, Some("value".to_owned()));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct KvStore {
    path: PathBuf,
    segments: Arc<ArcSwap<Vec<Segment>>>,
    active: Arc<ArcSwap<Active>>,
    compacting: Arc<AtomicBool>,
    rotating: Arc<AtomicBool>
}

impl KvStore {
    /// Creates a `KvStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        std::fs::create_dir_all(&path)?;

        let ids = scan_segment_ids(&path)?;
        let mut segments = Vec::new();
        let mut next_id = DEFAULT_SEGMENT_ID;

        if !ids.is_empty() {
            for &id in &ids {
                let seg = Segment::new(&path, id)?;
                segments.push(seg);
            }
            next_id = *ids.last().unwrap() + 1;
        }

        let active: Arc<Active>;
        let frozen: Vec<Segment>;
        if let Some(last) = segments.pop() {
            let a = Active::new(&path, last.id)?;
            active = Arc::new(a);
            frozen = segments;
        } else {
            active = Arc::new(Active::new(&path, next_id)?);
            frozen = Vec::new();
        }

        Ok(Self {
            path,
            segments: Arc::new(ArcSwap::new(Arc::new(frozen))),
            active: Arc::new(ArcSwap::new(active)),
            compacting: Arc::new(AtomicBool::new(false)),
            rotating: Arc::new(AtomicBool::new(false))
        })
    }

    /// Sets the value of a string key to a string.
    ///
    /// If the key already exists, the previous value will be overwritten.
    pub fn set(&self, key: String, value: String) -> Result<()> {
        let cmd = Command::Set { key: key.clone(), value };
        self.write_command(key, cmd)?;
        Ok(())
    }

    ///
    pub fn remove(&self, key: String) -> Result<()> {
        if self.get(key.clone())?.is_none() {
            return Err(KvsError::KeyNotFound);
        }
        let cmd = Command::Rm { key: key.clone() };
        let active = self.active.load_full();
        self.write_command(key, cmd)?;
        Ok(())
    }

    fn write_command(&self, key: String, cmd: Command) -> Result<()> {
        let active = loop {
            let active = self.active.load_full();
            match active.write_cmd(key.clone(), cmd.clone()) {
                Ok(()) => break active,
                Err(KvsError::SegmentFrozen) => {
                    continue;
                }
                Err(e) => return Err(e),
            }
        };

        let size = active.size.load(Ordering::SeqCst);
        if size > SEGMENT_MAX_SIZE {
            if self.rotating.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                let next_active_id = active.id + 1;
                self.rotate_active(next_active_id)?;
                self.rotating.store(false, Ordering::SeqCst);
            }
        }

        // compact 触发，compact 内部会再替换一次冻结列表
        let total_uncompacted: u64 = self.segments.load_full().iter().map(|s| s.size).sum();
        if total_uncompacted > COMPACTION_THRESHOLD {
            if self.compacting.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                self.compact()?;
                self.compacting.store(false, Ordering::SeqCst);
            }
        }
        Ok(())
    }

    /// Gets the string value of a given string key.
    ///
    /// Returns `None` if the given key does not exist.
    /// 读路径：全程无锁
    pub fn get(&self, key: String) -> Result<Option<String>> {
        let active = self.active.load_full();
        // 优先内存缓存
        if let Some(entry) = active.cache.get(&key) {
            return Ok(Some(entry.value().clone()));
        }
        if let Some(entry) = active.index.get(&key) {
            let offset = *entry.value();
            return active.read_from_offset(offset);
        }

        // 无锁拿到冻结段快照
        let frozen = self.segments.load_full();
        // 倒序查找，新的冻结段在前
        for seg in frozen.iter().rev() {
            if let Some(&off) = seg.index.get(&key) {
                return seg.read_from_offset(off);
            }
        }
        Ok(None)
    }

    fn rotate_active(&self, new_active_id: u64) -> Result<()> {
        let active = self.active.load_full();
        active.freeze_and_wait();
        let segment = Segment::new(&self.path, active.id)?;

        // 生成新版本冻结列表
        let old_segments = self.segments.load_full();
        let mut new_segments = (*old_segments).clone();
        new_segments.push(segment);
        self.segments.store(Arc::new(new_segments));

        // 新 active
        let new_active = Arc::new(Active::new(&self.path, new_active_id)?);
        self.active.store(new_active);
        Ok(())
    }

    fn compact(&self) -> Result<()> {
        if self.segments.load_full().is_empty() {
            return Ok(());
        }

        let compact_seg_id = self.active.load_full().id + 1;
        let next_active_id = compact_seg_id + 1;

        self.rotate_active(next_active_id)?;

        let segments = self.segments.load_full();

        // 合并：保留最新一条记录
        let mut view = HashMap::new();
        for seg in segments.iter().rev() {
            for (k, &off) in &seg.index {
                view.entry(k.clone()).or_insert((seg.id, off));
            }
        }

        // 写到一个新的 segment
        let compact_active = Active::new(&self.path, compact_seg_id)?;
        for (key, (_seg_id, offset)) in view {
            let val = segments
                .iter()
                .find(|s| s.id == _seg_id)
                .unwrap()
                .read_from_offset(offset)?;
            if let Some(v) = val {
                let cmd = Command::Set { key: key.clone(), value: v };
                compact_active.write_cmd(key, cmd)?;
            }
        }

        // 把这个新 segment 转为冻结段，旧的全部丢弃
        let compacted_segment = Segment::new(&self.path, compact_seg_id)?;

        // 删除旧文件（best effort）
        for seg in segments.iter() {
            let _ = std::fs::remove_file(&seg.path);
        }

        // 冻结列表只保留合并后的段
        self.segments.store(Arc::new(vec![compacted_segment]));
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
enum Command {
    Set { key: String, value: String },
    Rm { key: String },
}

/// 用 pread 模拟顺序 Read，从 base_offset 开始读
struct PreadReader<'a> {
    fd: &'a OwnedFd,
    base_offset: u64,
    cur: u64,
}

impl<'a> PreadReader<'a> {
    fn new(fd: &'a OwnedFd, base_offset: u64) -> Self {
        Self {
            fd,
            base_offset,
            cur: 0,
        }
    }
}

impl<'a> Read for PreadReader<'a> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let abs = self.base_offset + self.cur;
        let n = pread(self.fd, buf, abs)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        self.cur += n as u64;
        Ok(n)
    }
}


struct BufPreadReader<'a> {
    fd: &'a OwnedFd,
    base_offset: u64,
    cur: u64,
    buf: [u8; 4096],
    filled: usize,
    pos: usize,
}

impl<'a> BufPreadReader<'a> {
    fn new(fd: &'a OwnedFd, base_offset: u64) -> Self {
        Self {
            fd,
            base_offset,
            cur: 0,
            buf: [0u8; 4096],
            filled: 0,
            pos: 0,
        }
    }
}

impl<'a> Read for BufPreadReader<'a> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.filled {
            // 预读一块
            let abs = self.base_offset + self.cur;
            let n = pread(self.fd, &mut self.buf, abs)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
            if n == 0 {
                return Ok(0);
            }
            self.filled = n;
            self.pos = 0;
        }
        let avail = &self.buf[self.pos..self.filled];
        let take = avail.len().min(out.len());
        out[..take].copy_from_slice(&avail[..take]);
        self.pos += take;
        self.cur += take as u64;
        Ok(take)
    }
}

#[derive(Debug, Clone)]
struct Segment {
    id: u64,
    path: PathBuf,
    index: HashMap<String, u64>, // key -> offset
    size: u64,
    fd: Arc<OwnedFd>,
}

impl Segment {
    fn new(dir: &Path, seg_id: u64) -> Result<Self> {
        let path = dir.join(format!("{}{}{}", WAL_FILE_PREFIX, seg_id, WAL_FILE_SUFFIX));
        let mut file = OpenOptions::new().read(true).open(&path)?;
        let index = replay_log_ex(&mut file)?;
        let size = file.stream_position()?;
        let fd = Arc::new(file.into());
        Ok(Segment {
            id: seg_id,
            path,
            index,
            size,
            fd,
        })
    }

    fn read_from_segment(&self, offset: u64) -> Result<Option<String>> {
        let mut pr = BufPreadReader::new(&self.fd, offset);
        let reader = Deserializer::from_reader(&mut pr);
        let mut stream = reader.into_iter::<Command>();
        if let Some(cmd) = stream.next() {
            match cmd? {
                Command::Set { value, .. } => Ok(Some(value)),
                Command::Rm { .. } => Ok(None),
            }
        } else {
            Err(KvsError::UnexpectedCommandType)
        }
    }

    fn read_from_offset(&self, offset: u64) -> Result<Option<String>> {
        let mut pr = BufPreadReader::new(&self.fd, offset);
        let cmd = read_command_varint(&mut pr)?
            .ok_or(KvsError::UnexpectedCommandType)?;
        match cmd {
            Command::Set { value, .. } => Ok(Some(value)),
            Command::Rm { .. } => Ok(None),
        }
    }
}

#[derive(Debug)]
struct Active {
    id: u64,
    path: PathBuf,
    writer: Mutex<File>,
    rfd: OwnedFd,
    index: SkipMap<String, u64>,
    cache: SkipMap<String, String>,
    size: Arc<AtomicU64>,
    rotating: Arc<AtomicBool>,
    inflight: Mutex<u64>,
    cv: Condvar,
}

impl Active {
    fn new(dir: &Path, seg_id: u64) -> Result<Self> {
        let path = dir.join(format!("{}{}{}", WAL_FILE_PREFIX, seg_id, WAL_FILE_SUFFIX));
        let mut writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path.clone())?;
        writer.seek(SeekFrom::End(0))?;

        let mut reader = OpenOptions::new()
            .read(true)
            .open(&path.clone())?;

        let index = SkipMap::new();
        let map = replay_log_ex(&mut reader)?;
        for (k, off) in map {
            index.insert(k, off);
            // 恢复时不预填 value_cache，冷启动回退到读文件
        }
        let rfd = reader.into();

        Ok(Self {
            id: seg_id,
            path,
            writer: Mutex::new(writer),
            rfd,
            index,
            cache: SkipMap::new(),
            size: Arc::new(AtomicU64::new(0)),
            rotating: Arc::new(AtomicBool::new(false)),
            inflight: Mutex::new(0),
            cv: Condvar::new(),
        })
    }

    fn write_cmd(&self, key: String, cmd: Command) -> Result<()> {
        if self.rotating.load(Ordering::SeqCst) {
            return Err(KvsError::SegmentFrozen);
        }

        // 计数 +1
        {
            let mut guard = self.inflight.lock().unwrap();
            *guard += 1;
        }

        let mut writer: std::sync::MutexGuard<'_, File> = self.writer.lock().unwrap();
        let offset = writer.stream_position()?;
        write_command_varint(&mut *writer, &cmd)?;
        writer.flush()?;
        let end = writer.stream_position()?;

        match cmd {
            Command::Set { value, .. } => {
                self.index.insert(key.clone(), offset);
                self.cache.insert(key, value);
            }
            Command::Rm { .. } => {
                self.index.remove(&key);
                self.cache.remove(&key);
            }
        }
        self.size.store(end, Ordering::SeqCst);

        // 计数 -1，通知等待者
        {
            let mut guard = self.inflight.lock().unwrap();
            *guard -= 1;
            self.cv.notify_one();
        }
        Ok(())
    }

    fn read_from_offset(&self, offset: u64) -> Result<Option<String>> {
        let mut pr = BufPreadReader::new(&self.rfd, offset);
        let cmd = read_command_varint(&mut pr)?
            .ok_or(KvsError::UnexpectedCommandType)?;
        match cmd {
            Command::Set { value, .. } => Ok(Some(value)),
            Command::Rm { .. } => Ok(None),
        }
    }

    fn freeze_and_wait(&self) {
        self.rotating.store(true, Ordering::SeqCst);
        let mut guard = self.inflight.lock().unwrap();
        while *guard > 0 {
            guard = self.cv.wait(guard).unwrap();
        }
    }
}

fn replay_log_ex(file: &mut File) -> Result<HashMap<String, u64>> {
    file.seek(SeekFrom::Start(0))?;
    let mut index = HashMap::new();
    let mut start = 0u64;
    while let Some(cmd) = read_command_varint(file)? {
        let end = file.stream_position()?;
        match cmd {
            Command::Set { key, .. } => {
                index.insert(key, start);
            }
            Command::Rm { key } => {
                index.remove(&key);
            }
        }
        start = end;
    }
    Ok(index)
}

fn scan_segment_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    if !dir.exists() {
        return Ok(ids);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let fname = entry.file_name();
        let fname_str = fname.to_string_lossy();
        if let Some(name) = fname_str.strip_prefix(WAL_FILE_PREFIX) {
            if let Some(num_str) = name.strip_suffix(WAL_FILE_SUFFIX) {
                if let Ok(id) = num_str.parse::<u64>() {
                    ids.push(id);
                }
            }
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

// Serialize Command：varint len + payload
fn write_command_varint<W: Write>(w: &mut W, cmd: &Command) -> Result<()> {
    // let payload = serialize(cmd)?;
    // let payload = serde_cbor::to_vec(cmd)?;
    let payload = postcard::to_allocvec(cmd)?;
    let mut buf = [0u8; 10];
    let len_enc = encode::u64(payload.len() as u64, &mut buf);
    w.write_all(len_enc)?;
    w.write_all(&payload)?;
    Ok(())
}

// Deserialize Command: varint len + payload
fn read_command_varint<R: Read>(r: &mut R) -> Result<Option<Command>> {
    let mut len_buf = [0u8; 1];
    let mut varint_acc = Vec::new();

    loop {
        match r.read_exact(&mut len_buf) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
            Ok(_) => {}
        }
        varint_acc.push(len_buf[0]);
        if len_buf[0] & 0x80 == 0 {
            break;
        }
    }

    let (len, _n) = decode::u64(&varint_acc)
        .map_err(|_| KvsError::UnexpectedCommandType)?;
    let mut payload = vec![0u8; len as usize];
    r.read_exact(&mut payload)?;
    // let cmd = deserialize(&payload)?;
    // serde_cbor::from_slice(&payload)?;
    let cmd = postcard::from_bytes(&payload)?;
    Ok(Some(cmd))
}
