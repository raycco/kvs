#![allow(unused)]

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use log::info;
use serde::{Deserialize, Serialize};
use serde_json::Deserializer;
use crate::error::{KvsError, Result};
use unsigned_varint::{encode, decode};
use bincode::{serialize, deserialize};
use std::os::unix::io::{AsRawFd, RawFd};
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
    inner: Arc<RwLock<Inner>>,
}

#[derive(Debug)]
struct Inner {
    active: Segment,
    segments: Vec<Segment>,
    uncompacted: u64,
}

impl KvStore {
    /// Creates a `KvStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        std::fs::create_dir_all(&path)?;

        let ids = scan_segment_ids(&path)?;
        let mut segments = Vec::new();
        let mut next_id = DEFAULT_SEGMENT_ID;
        let mut uncompacted = 0;

        if !ids.is_empty() {
            for &id in &ids {
                let seg = create_segment(&path, id)?;
                uncompacted += seg.size;
                segments.push(seg);
            }
            next_id = *ids.last().unwrap() + 1;
        }

        let active = if let Some(last) = segments.pop() {
            last
        } else {
            create_segment(&path, next_id)?
        };

        uncompacted += active.size;

        let inner = Arc::new(RwLock::new(Inner {active, segments, uncompacted}));

        Ok(KvStore {
            path,
            inner
        })
    }

    /// Sets the value of a string key to a string.
    ///
    /// If the key already exists, the previous value will be overwritten.
    pub fn set(&self, key: String, value: String) -> Result<()> {
        let cmd = Command::Set { key: key.clone(), value: value };
        self.write_cmd(key, cmd)?;
        Ok(())
    }

    /// Remove a given key.
    pub fn remove(&self, key: String) -> Result<()> {
        if self.get(key.clone())?.is_none() {
            return Err(KvsError::KeyNotFound);
        }

        let cmd = Command::Rm { key: key.clone() };
        self.write_cmd(key, cmd)?;
        Ok(())
    }

    fn write_cmd(&self, key: String, cmd: Command) -> Result<()> {
        let mut guard = self.inner.write().unwrap();

        let offset;
        let end;
        {
            let mut f_guard = guard.active.file.lock().unwrap();
            let f = &mut *f_guard;
            offset = f.stream_position()?;
            //let json = serde_json::to_string(&cmd)?;
            //write!(self.active.file, "{}", json)?;
            write_command_varint(f, &cmd)?;
            f.flush()?;
            end = f.stream_position()?;
        } // f_guard 在这里释放，文件锁释放

        if let Command::Set{..} = cmd {
            guard.active.index.insert(key, offset);
        } else {
            guard.active.index.remove(&key);
        }

        guard.active.size = end;
        guard.uncompacted += end - offset;
        let uncompacted = guard.uncompacted;
        let current_id = guard.active.id;

        drop(guard);
        if end > SEGMENT_MAX_SIZE {
            let new_id = current_id + 1;
            self.rotate_active(new_id)?;
        }

        if uncompacted > COMPACTION_THRESHOLD {
            self.compact()?;
        }
        Ok(())
    }

    fn rotate_active(&self, new_id: u64) -> Result<()> {
        let mut guard = self.inner.write().unwrap();
        let new_seg = create_segment(&self.path, new_id)?;
        let old_seg = std::mem::replace(&mut guard.active, new_seg);
        guard.segments.push(old_seg);
        Ok(())
    }

    /// Gets the string value of a given string key.
    ///
    /// Returns `None` if the given key does not exist.
    pub fn get(&self, key: String) -> Result<Option<String>> {
        let mut guard = self.inner.read().unwrap();

        if let Some(&offset) = guard.active.index.get(&key) {
            return guard.active.read_from_segment_ex(offset);
        }

        // Reverses an iterator's direction.
        for seg in guard.segments.iter().rev() {
            if let Some(&offset) = seg.index.get(&key) {
                return seg.read_from_segment_ex(offset);
            }
        }
        Ok(None)
    }

    /// Clears stale entries in the log.
    pub fn compact(&self) -> Result<()> {

        if self.inner.read().unwrap().segments.is_empty() {
            return Ok(());
        }

        let compaction_seg_id = self.inner.read().unwrap().active.id + 1;
        let next_active_id = compaction_seg_id + 1;

        self.rotate_active(next_active_id)?;

        let mut guard = self.inner.write().unwrap();

        let mut view: HashMap<String, (u64, u64)> = HashMap::new();
        let mut seen = HashSet::new();

        // Reverses an iterator's direction.
        for seg in guard.segments.iter_mut().rev() {
            for (k, &off) in &seg.index {
                if !seen.contains(k) {
                    seen.insert(k.clone());
                    view.insert(k.clone(), (seg.id, off));
                }
            }
        }

        let mut compaction_seg = create_segment(&self.path, compaction_seg_id)?;

        for (key, (seg_id, offset)) in view {
            let seg = guard
                .segments
                .iter_mut()
                .find(|s| s.id == seg_id)
                .unwrap();
            // Remove no need to write
            if let Some(val) = seg.read_from_segment_ex(offset)? {
                let cmd = Command::Set { key: key.clone(), value: val.clone() };
                let mut f_guard = compaction_seg.file.lock().unwrap();
                let f = &mut *f_guard; // 解引用，拿到 &mut File
                let off = f.stream_position()?;
                //let json = serde_json::to_string(&cmd)?;
                //write!(compaction_seg.file, "{}", json)?;
                write_command_varint(f, &cmd)?;
                f.flush()?;
                compaction_seg.index.insert(key.clone(), off);
                compaction_seg.size = f.stream_position()?;
            }
        }

        for seg in &guard.segments {
            let path = self.path.join(format!("{}{}{}", WAL_FILE_PREFIX, seg.id, WAL_FILE_SUFFIX));
            let _ = std::fs::remove_file(path);
        }

        guard.uncompacted = 0;

        guard.segments.clear();
        guard.segments.push(compaction_seg);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum Command {
    Set { key: String, value: String },
    Rm { key: String },
}

#[derive(Debug)]
struct Segment {
    // segment id
    id: u64,
    file: Mutex<File>,
    // key -> offset
    index: HashMap<String, u64>,
    size: u64,
}

impl Segment {

    fn read_from_segment(&self, offset: u64) -> Result<Option<String>> {
        let mut f_guard = self.file.lock().unwrap();
        let f = &mut *f_guard; // 解引用，拿到 &mut File
        f.seek(SeekFrom::Start(offset))?;
        let reader = Deserializer::from_reader(f);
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

    fn read_from_segment_ex(&self, offset: u64) -> Result<Option<String>> {
        let mut f_guard = self.file.lock().unwrap();
        let f = &mut *f_guard; // 解引用，拿到 &mut File
        f.seek(SeekFrom::Start(offset))?;
        let cmd = read_command_varint(f)?
                .ok_or(KvsError::UnexpectedCommandType)?;
        match cmd {
            Command::Set { value, .. } => Ok(Some(value)),
            Command::Rm { .. } => Ok(None),
        }
    }
}

fn replay_log(file: &mut File) -> Result<HashMap<String, u64>> {
    file.seek(SeekFrom::Start(0))?;
    let de = Deserializer::from_reader(file);
    let mut stream = de.into_iter::<Command>();
    let mut index = HashMap::new();
    let mut start = stream.byte_offset();
    while let Some(cmd) = stream.next() {
        let end = stream.byte_offset();
        match cmd? {
            Command::Set { key, .. } => {
                index.insert(key, start as u64);
            }
            Command::Rm { key } => {
                index.remove(&key);
            }
        }
        start = end;
    }
    Ok(index)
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

/// new segment
fn create_segment(dir: &Path, seg_id: u64) -> Result<Segment> {
    let path = dir.join(format!("{}{}{}", WAL_FILE_PREFIX, seg_id, WAL_FILE_SUFFIX));
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&path)?;
    // let index = replay_log(&mut file)?;
    let index = replay_log_ex(&mut file)?;
    let size = file.stream_position()?;
    Ok(Segment {
        id: seg_id,
        file: Mutex::new(file),
        index,
        size,
    })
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
        if let Some(suffix) = fname_str.strip_prefix(WAL_FILE_PREFIX) {
            if let Some(num_str) = suffix.strip_suffix(WAL_FILE_SUFFIX) {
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