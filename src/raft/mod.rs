//! The sans-IO Raft core.
//!
//! [`Raft`] implements the protocol and nothing else: it never touches the
//! network or a clock, and storage sits behind the [`Storage`] trait. An
//! embedding application drives it with ticks, messages and proposals, and
//! carries out the [`Ready`] it returns. This is what makes deterministic
//! simulation testing possible: a test harness can run many nodes in one
//! thread, deliver, delay, drop and duplicate messages at will, crash nodes
//! (see [`MemStorage::discard_unsynced`]) and replay any failure from a seed.
//!
//! ```
//! use skiff_rs::raft::{Config, MemStorage, Membership, Raft, Role};
//!
//! let mut node = Raft::new(1, Config::default(), MemStorage::new(), 42).unwrap();
//! node.bootstrap(Membership::single(1, "127.0.0.1:9400")).unwrap();
//! while node.role() != Role::Leader {
//!     node.tick().unwrap();
//! }
//! let (index, _term) = node.propose(b"hello".to_vec()).unwrap();
//! let ready = node.take_ready().unwrap();
//! assert!(ready.committed.iter().any(|e| e.index == index));
//! ```

mod core;
mod storage;
mod types;

pub use self::core::{Config, Error, Raft, ReadState, Ready, Role};
pub use self::storage::{MemStorage, Storage, StorageError};
pub use self::types::{
    ConfChange, ConfChangeError, Entry, EntryKind, Envelope, HardState, Index, Membership, Message,
    NodeId, Snapshot, SnapshotMeta, Term, WIRE_VERSION, WireError,
};
