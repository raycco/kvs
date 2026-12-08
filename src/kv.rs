use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{SeekFrom, Write, Seek};
use std::path::PathBuf;
use serde::{Deserialize, Serialize};
use serde_json::Deserializer;
use crate::error::{KvsError, Result};

/// The `KvStore` stores string key/value pairs.
///
/// Key/value pairs are stored in a `HashMap` in memory and not persisted to disk.
///
/// Example:
///
/// ```rust
/// # use kvs::KvStore;
/// let mut store = KvStore::new();
/// store.set("key".to_owned(), "value".to_owned());
/// let val = store.get("key".to_owned());
/// assert_eq!(val, Some("value".to_owned()));
/// ```
pub struct KvStore {
    // key -> offset
    index: HashMap<String, u64>,
    log_file: File,
}

impl KvStore {
    /// Creates a `KvStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<KvStore> {
        let p = path.into().join("kvs.log");
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(p)?;
        let mut last_offset = file.seek(SeekFrom::Start(0))?;

        let mut index = HashMap::new();
        // replay log
        let mut stream = Deserializer::from_reader(&mut file).into_iter::<Command>();

        while let Some(cmd) = stream.next() {
            let offset = stream.byte_offset() as u64;
            match cmd? {
                Command::Set { key, .. } => {
                    index.insert(key, last_offset);
                }
                Command::Rm { key } => {
                    index.remove(&key);
                }
            }
            last_offset = offset;
        }
        Ok(KvStore {
            index,
            log_file: file,
        })
    }

    /// Sets the value of a string key to a string.
    ///
    /// If the key already exists, the previous value will be overwritten.
    pub fn set(&mut self, key: String, value: String) -> Result<()>{
        let cmd = Command::Set {
            key: key.clone(),
            value: value.clone(),
        };
        let s = serde_json::to_string(&cmd)?;
        let offset = self.log_file.stream_position()?;
        write!(self.log_file, "{}", s)?;
        self.log_file.flush()?;
        self.index.insert(key, offset);
        Ok(())
    }

    /// Gets the string value of a given string key.
    ///
    /// Returns `None` if the given key does not exist.
    pub fn get(&mut self, key: String) -> Result<Option<String>> {
        let &offset = match self.index.get(&key) {
            Some(o) => o,
            None => return Ok(None),
        };

        self.log_file.seek(SeekFrom::Start(offset))?;
        let mut stream = Deserializer::from_reader(&mut self.log_file).into_iter::<Command>();
        if let Some(cmd) = stream.next() {
            match cmd? {
                Command::Set { value, .. } => Ok(Some(value)),
                _ => Ok(None),
            }
        } else {
            Err(KvsError::UnexpectedCommandType)
        }
    }

    /// Remove a given key.
    pub fn remove(&mut self, key: String) -> Result<()>{
        if !self.index.contains_key(&key) {
            return Err(KvsError::KeyNotFound);
        }
        let cmd = Command::Rm { key: key.clone() };
        let s = serde_json::to_string(&cmd)?;
        write!(self.log_file, "{}", s)?;
        self.log_file.flush()?;
        self.index.remove(&key);
        Ok(())
    }
}


#[derive(Debug, Serialize, Deserialize)]
enum Command {
    Set { key: String, value: String },
    Rm { key: String },
}
