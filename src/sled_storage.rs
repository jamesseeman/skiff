//! [`Storage`] on sled.
//!
//! Everything lives in one sled tree so a log append, truncation or snapshot
//! install is a single atomic [`sled::Batch`]: a crash can't leave a snapshot
//! paired with a log it doesn't belong to.
//!
//! Key layout (format version 1):
//!
//! | key                     | value                      |
//! |-------------------------|----------------------------|
//! | `m/version`             | `u32` BE, currently 1      |
//! | `m/hard_state`          | bincode [`HardState`]      |
//! | `m/snapshot_meta`       | bincode [`SnapshotMeta`]   |
//! | `m/node_id`             | `u64` BE                   |
//! | `s/data`                | snapshot bytes             |
//! | `l/` + `u64` BE index   | bincode [`Entry`]          |

use std::path::Path;

use crate::raft::{Entry, HardState, Index, Snapshot, SnapshotMeta, Storage, StorageError, Term};

const TREE: &str = "skiff_raft";
const FORMAT_VERSION: u32 = 1;
const KEY_VERSION: &[u8] = b"m/version";
const KEY_HARD_STATE: &[u8] = b"m/hard_state";
const KEY_SNAPSHOT_META: &[u8] = b"m/snapshot_meta";
const KEY_NODE_ID: &[u8] = b"m/node_id";
const KEY_SNAPSHOT_DATA: &[u8] = b"s/data";
const LOG_PREFIX: &[u8] = b"l/";

fn log_key(index: Index) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[..2].copy_from_slice(LOG_PREFIX);
    key[2..].copy_from_slice(&index.to_be_bytes());
    key
}

fn index_of(key: &[u8]) -> Result<Index, StorageError> {
    let bytes: [u8; 8] = key
        .get(2..)
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| StorageError::new("malformed log key"))?;
    Ok(Index::from_be_bytes(bytes))
}

fn err(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StorageError {
    StorageError::new(e)
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, StorageError> {
    bincode::serialize(value).map_err(err)
}

fn decode<T: for<'de> serde::Deserialize<'de>>(bytes: &[u8]) -> Result<T, StorageError> {
    bincode::deserialize(bytes).map_err(err)
}

/// Raft storage in a sled database.
#[derive(Debug, Clone)]
pub struct SledStorage {
    db: sled::Db,
    tree: sled::Tree,
    /// Cached so the hot path doesn't decode it on every call.
    snapshot_meta: SnapshotMeta,
}

impl SledStorage {
    /// Open (or create) the database in `dir`.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let db = sled::open(dir).map_err(err)?;
        Self::from_db(db)
    }

    /// Use an already-open sled database. Raft state goes in its own tree,
    /// so the database can be shared with application data.
    pub fn from_db(db: sled::Db) -> Result<Self, StorageError> {
        let tree = db.open_tree(TREE).map_err(err)?;
        match tree.get(KEY_VERSION).map_err(err)? {
            Some(v) => {
                let version = u32::from_be_bytes(
                    v.as_ref()
                        .try_into()
                        .map_err(|_| err("malformed format version"))?,
                );
                if version != FORMAT_VERSION {
                    return Err(err(format!(
                        "unsupported storage format version {version} (expected {FORMAT_VERSION})"
                    )));
                }
            }
            None => {
                tree.insert(KEY_VERSION, &FORMAT_VERSION.to_be_bytes())
                    .map_err(err)?;
            }
        }
        let snapshot_meta = match tree.get(KEY_SNAPSHOT_META).map_err(err)? {
            Some(bytes) => decode(&bytes)?,
            None => SnapshotMeta::default(),
        };
        Ok(Self {
            db,
            tree,
            snapshot_meta,
        })
    }

    /// This node's id: read from disk, or generated (random, non-zero) and
    /// persisted on first use.
    pub fn node_id(&self) -> Result<u64, StorageError> {
        if let Some(bytes) = self.tree.get(KEY_NODE_ID).map_err(err)? {
            let bytes: [u8; 8] = bytes
                .as_ref()
                .try_into()
                .map_err(|_| err("malformed node id"))?;
            return Ok(u64::from_be_bytes(bytes));
        }
        let id = loop {
            let id: u64 = rand::random();
            if id != 0 {
                break id;
            }
        };
        self.tree
            .insert(KEY_NODE_ID, &id.to_be_bytes())
            .map_err(err)?;
        self.db.flush().map_err(err)?;
        Ok(id)
    }

    /// Whether this store has never held any Raft state.
    pub fn is_empty(&self) -> Result<bool, StorageError> {
        Ok(self.hard_state()? == HardState::default()
            && self.snapshot_meta.index == 0
            && self.last_index()? == 0)
    }
}

impl Storage for SledStorage {
    fn hard_state(&self) -> Result<HardState, StorageError> {
        match self.tree.get(KEY_HARD_STATE).map_err(err)? {
            Some(bytes) => decode(&bytes),
            None => Ok(HardState::default()),
        }
    }

    fn set_hard_state(&mut self, hard_state: HardState) -> Result<(), StorageError> {
        self.tree
            .insert(KEY_HARD_STATE, encode(&hard_state)?)
            .map_err(err)?;
        Ok(())
    }

    fn snapshot_meta(&self) -> Result<SnapshotMeta, StorageError> {
        Ok(self.snapshot_meta.clone())
    }

    fn snapshot(&self) -> Result<Option<Snapshot>, StorageError> {
        if self.snapshot_meta.index == 0 {
            return Ok(None);
        }
        let data = self
            .tree
            .get(KEY_SNAPSHOT_DATA)
            .map_err(err)?
            .ok_or_else(|| err("snapshot metadata without data"))?;
        Ok(Some(Snapshot {
            meta: self.snapshot_meta.clone(),
            data: data.to_vec(),
        }))
    }

    fn last_index(&self) -> Result<Index, StorageError> {
        match self.tree.scan_prefix(LOG_PREFIX).keys().next_back() {
            Some(key) => index_of(&key.map_err(err)?),
            None => Ok(self.snapshot_meta.index),
        }
    }

    fn term(&self, index: Index) -> Result<Option<Term>, StorageError> {
        if index == self.snapshot_meta.index {
            return Ok(Some(self.snapshot_meta.term));
        }
        if index < self.snapshot_meta.index {
            return Ok(None);
        }
        match self.tree.get(log_key(index)).map_err(err)? {
            Some(bytes) => Ok(Some(decode::<Entry>(&bytes)?.term)),
            None => Ok(None),
        }
    }

    fn entries(&self, lo: Index, hi: Index, max: usize) -> Result<Vec<Entry>, StorageError> {
        if lo > hi {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for item in self
            .tree
            .range(log_key(lo)..=log_key(hi))
            .values()
            .take(max)
        {
            out.push(decode::<Entry>(&item.map_err(err)?)?);
        }
        Ok(out)
    }

    fn append(&mut self, entries: &[Entry]) -> Result<(), StorageError> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        if first.index <= self.snapshot_meta.index {
            return Err(err(format!(
                "append at {} would overwrite snapshot at {}",
                first.index, self.snapshot_meta.index
            )));
        }
        let last = self.last_index()?;
        if first.index > last + 1 {
            return Err(err(format!(
                "append at {} leaves a gap after {last}",
                first.index
            )));
        }
        let mut batch = sled::Batch::default();
        if first.index <= last {
            for key in self.tree.range(log_key(first.index)..).keys() {
                let key = key.map_err(err)?;
                if !key.starts_with(LOG_PREFIX) {
                    break;
                }
                batch.remove(key);
            }
        }
        for entry in entries {
            batch.insert(&log_key(entry.index)[..], encode(entry)?);
        }
        self.tree.apply_batch(batch).map_err(err)
    }

    fn install_snapshot(&mut self, snapshot: Snapshot) -> Result<(), StorageError> {
        let mut batch = sled::Batch::default();
        for key in self.tree.scan_prefix(LOG_PREFIX).keys() {
            batch.remove(key.map_err(err)?);
        }
        batch.insert(KEY_SNAPSHOT_META, encode(&snapshot.meta)?);
        batch.insert(KEY_SNAPSHOT_DATA, snapshot.data);
        self.tree.apply_batch(batch).map_err(err)?;
        self.snapshot_meta = snapshot.meta;
        Ok(())
    }

    fn compact(&mut self, snapshot: Snapshot) -> Result<(), StorageError> {
        let index = snapshot.meta.index;
        if index <= self.snapshot_meta.index {
            return Ok(());
        }
        let mut batch = sled::Batch::default();
        for key in self.tree.range(log_key(0)..=log_key(index)).keys() {
            batch.remove(key.map_err(err)?);
        }
        batch.insert(KEY_SNAPSHOT_META, encode(&snapshot.meta)?);
        batch.insert(KEY_SNAPSHOT_DATA, snapshot.data);
        self.tree.apply_batch(batch).map_err(err)?;
        self.snapshot_meta = snapshot.meta;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        self.db.flush().map_err(err)?;
        Ok(())
    }
}
