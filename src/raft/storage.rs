use super::types::{Entry, HardState, Index, Snapshot, SnapshotMeta, Term};

/// A storage failure. The core treats these as fatal: it stops and surfaces
/// the error rather than continue with state it can't trust.
#[derive(Debug, thiserror::Error)]
#[error("storage error: {0}")]
pub struct StorageError(#[source] pub Box<dyn std::error::Error + Send + Sync>);

impl StorageError {
    pub fn new(err: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(err.into())
    }
}

/// Durable Raft state: hard state, the log, and the latest snapshot.
///
/// Writes may be buffered; nothing is considered durable until [`sync`]
/// returns. The core calls `sync` before it releases any message or
/// committed entry that depends on earlier writes, so an implementation
/// may batch freely between syncs.
///
/// The log holds the contiguous range `snapshot_meta().index + 1 ..=
/// last_index()`. Index `snapshot_meta().index` is still addressable through
/// [`term`] (it answers the snapshot's term).
///
/// [`sync`]: Storage::sync
/// [`term`]: Storage::term
pub trait Storage {
    fn hard_state(&self) -> Result<HardState, StorageError>;
    fn set_hard_state(&mut self, hard_state: HardState) -> Result<(), StorageError>;

    /// Metadata of the latest snapshot; all-zero when there is none.
    fn snapshot_meta(&self) -> Result<SnapshotMeta, StorageError>;
    /// The latest snapshot, or `None` when there is none.
    fn snapshot(&self) -> Result<Option<Snapshot>, StorageError>;

    /// Index of the last entry, or the snapshot index if the log is empty.
    fn last_index(&self) -> Result<Index, StorageError>;
    /// Term of the entry at `index`. `None` if `index` is beyond the log or
    /// before the snapshot.
    fn term(&self, index: Index) -> Result<Option<Term>, StorageError>;
    /// Entries in `lo..=hi`, at most `max` of them. `lo` must be above the
    /// snapshot index.
    fn entries(&self, lo: Index, hi: Index, max: usize) -> Result<Vec<Entry>, StorageError>;

    /// Append contiguous entries. Any existing entries at or after
    /// `entries[0].index` are discarded first. `entries[0].index` is at most
    /// `last_index() + 1`.
    fn append(&mut self, entries: &[Entry]) -> Result<(), StorageError>;

    /// Replace everything with a snapshot received from the leader: the log
    /// is discarded and the snapshot becomes the new base.
    fn install_snapshot(&mut self, snapshot: Snapshot) -> Result<(), StorageError>;
    /// Store a snapshot taken locally and drop log entries up to and
    /// including its index. Entries after it are kept.
    fn compact(&mut self, snapshot: Snapshot) -> Result<(), StorageError>;

    /// Make every earlier write durable.
    fn sync(&mut self) -> Result<(), StorageError>;
}

#[derive(Debug, Clone, Default)]
struct MemState {
    hard_state: HardState,
    snapshot: Option<Snapshot>,
    /// `entries[i].index == snapshot_index + 1 + i`.
    entries: Vec<Entry>,
}

impl MemState {
    fn snapshot_index(&self) -> Index {
        self.snapshot.as_ref().map_or(0, |s| s.meta.index)
    }

    fn position(&self, index: Index) -> Option<usize> {
        let base = self.snapshot_index();
        if index <= base {
            return None;
        }
        let pos = usize::try_from(index - base - 1).ok()?;
        (pos < self.entries.len()).then_some(pos)
    }
}

/// In-memory [`Storage`] that models durability.
///
/// Writes land in a volatile layer; [`sync`](Storage::sync) copies them to a
/// durable layer, and [`discard_unsynced`](MemStorage::discard_unsynced)
/// throws away everything written since the last sync, which is what a crash
/// does to a real disk. Deterministic simulation tests rely on this to catch
/// a missing sync.
#[derive(Debug, Clone, Default)]
pub struct MemStorage {
    current: MemState,
    durable: MemState,
    /// Lowest log index modified since the last sync.
    dirty_from: Option<Index>,
    /// The snapshot (and therefore the whole log layout) changed.
    snapshot_dirty: bool,
}

impl MemStorage {
    pub fn new() -> Self {
        Self::default()
    }

    /// Simulate a crash: lose every write since the last sync.
    pub fn discard_unsynced(&mut self) {
        self.current = self.durable.clone();
        self.dirty_from = None;
        self.snapshot_dirty = false;
    }

    fn mark_dirty(&mut self, index: Index) {
        self.dirty_from = Some(self.dirty_from.map_or(index, |d| d.min(index)));
    }
}

impl Storage for MemStorage {
    fn hard_state(&self) -> Result<HardState, StorageError> {
        Ok(self.current.hard_state)
    }

    fn set_hard_state(&mut self, hard_state: HardState) -> Result<(), StorageError> {
        self.current.hard_state = hard_state;
        Ok(())
    }

    fn snapshot_meta(&self) -> Result<SnapshotMeta, StorageError> {
        Ok(self
            .current
            .snapshot
            .as_ref()
            .map(|s| s.meta.clone())
            .unwrap_or_default())
    }

    fn snapshot(&self) -> Result<Option<Snapshot>, StorageError> {
        Ok(self.current.snapshot.clone())
    }

    fn last_index(&self) -> Result<Index, StorageError> {
        Ok(self.current.snapshot_index() + self.current.entries.len() as Index)
    }

    fn term(&self, index: Index) -> Result<Option<Term>, StorageError> {
        if let Some(s) = &self.current.snapshot {
            if index == s.meta.index {
                return Ok(Some(s.meta.term));
            }
        } else if index == 0 {
            return Ok(Some(0));
        }
        Ok(self
            .current
            .position(index)
            .map(|p| self.current.entries[p].term))
    }

    fn entries(&self, lo: Index, hi: Index, max: usize) -> Result<Vec<Entry>, StorageError> {
        let Some(start) = self.current.position(lo) else {
            return Ok(Vec::new());
        };
        let end = match self.current.position(hi) {
            Some(p) => p + 1,
            None => self.current.entries.len(),
        };
        let end = end.min(start.saturating_add(max));
        Ok(self.current.entries[start..end].to_vec())
    }

    fn append(&mut self, entries: &[Entry]) -> Result<(), StorageError> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        let base = self.current.snapshot_index();
        if first.index <= base {
            return Err(StorageError::new(format!(
                "append at {} would overwrite snapshot at {base}",
                first.index
            )));
        }
        let keep = usize::try_from(first.index - base - 1).map_err(StorageError::new)?;
        if keep > self.current.entries.len() {
            return Err(StorageError::new(format!(
                "append at {} leaves a gap after {}",
                first.index,
                base + self.current.entries.len() as Index
            )));
        }
        self.current.entries.truncate(keep);
        self.current.entries.extend_from_slice(entries);
        self.mark_dirty(first.index);
        Ok(())
    }

    fn install_snapshot(&mut self, snapshot: Snapshot) -> Result<(), StorageError> {
        self.current.entries.clear();
        self.current.snapshot = Some(snapshot);
        self.snapshot_dirty = true;
        Ok(())
    }

    fn compact(&mut self, snapshot: Snapshot) -> Result<(), StorageError> {
        let index = snapshot.meta.index;
        let base = self.current.snapshot_index();
        if index <= base {
            return Ok(());
        }
        let drop = usize::try_from(index - base)
            .map_err(StorageError::new)?
            .min(self.current.entries.len());
        self.current.entries.drain(..drop);
        self.current.snapshot = Some(snapshot);
        self.snapshot_dirty = true;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        self.durable.hard_state = self.current.hard_state;
        if self.snapshot_dirty {
            self.durable.snapshot = self.current.snapshot.clone();
            self.durable.entries = self.current.entries.clone();
        } else if let Some(from) = self.dirty_from {
            // Same snapshot base in both layers, so positions line up.
            let base = self.current.snapshot_index();
            let keep = usize::try_from(from.saturating_sub(base + 1)).map_err(StorageError::new)?;
            self.durable.entries.truncate(keep);
            self.durable
                .entries
                .extend_from_slice(self.current.entries.get(keep..).unwrap_or_default());
        }
        self.dirty_from = None;
        self.snapshot_dirty = false;
        Ok(())
    }
}
