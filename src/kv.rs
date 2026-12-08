use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Write};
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
    map: HashMap<String, String>,
    log_file: File,
}

impl KvStore {
    /// Creates a `KvStore`.
    pub fn open(path: impl Into<PathBuf>) -> Result<KvStore> {
        let p = path.into().join("kvs.log");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(p)?;
        let mut map = HashMap::new();
        let reader = BufReader::new(&file);
        // replay log
        let stream = Deserializer::from_reader(reader).into_iter::<Command>();

        for entry in stream {
            let cmd = entry?;
            match cmd {
                Command::Set { key, value } => {
                    map.insert(key, value);
                }
                Command::Rm { key } => {
                    map.remove(&key);
                }
            }
        }
        Ok(KvStore {
            map,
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
        write!(self.log_file, "{}", s)?;
        self.log_file.flush()?;
        self.map.insert(key, value);
        Ok(())
    }

    /// Gets the string value of a given string key.
    ///
    /// Returns `None` if the given key does not exist.
    pub fn get(&self, key: String) -> Result<Option<String>> {
        Ok(self.map.get(&key).cloned())
    }

    /// Remove a given key.
    pub fn remove(&mut self, key: String) -> Result<()>{
        if !self.map.contains_key(&key) {
            return Err(KvsError::KeyNotFound);
        }
        let cmd = Command::Rm { key: key.clone() };
        let s = serde_json::to_string(&cmd)?;
        write!(self.log_file, "{}", s)?;
        self.log_file.flush()?;
        self.map.remove(&key);
        Ok(())
    }
}


#[derive(Debug, Serialize, Deserialize)]
enum Command {
    Set { key: String, value: String },
    Rm { key: String },
}
