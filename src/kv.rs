//! The hierarchical key-value state machine served by [`Skiff`](crate::Skiff).
//!
//! Keys use `/` as a separator. Everything before the last `/` is the key's
//! *prefix* (`"users/alice"` has prefix `"users"`; `"foo"` has the empty
//! root prefix). Values are opaque bytes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Version byte in front of every encoded command and snapshot.
const FORMAT_VERSION: u8 = 1;

/// A write, as stored in the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvCommand {
    Insert { key: String, value: Vec<u8> },
    Delete { key: String },
}

/// A change notification for subscribers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvEvent {
    Insert { key: String, value: Vec<u8> },
    Delete { key: String },
}

impl KvEvent {
    pub fn key(&self) -> &str {
        match self {
            KvEvent::Insert { key, .. } | KvEvent::Delete { key } => key,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum KvFormatError {
    #[error("empty payload")]
    Empty,
    #[error("unsupported format version {0}")]
    Version(u8),
    #[error("malformed payload")]
    Decode(#[from] bincode::Error),
}

fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    let mut out = vec![FORMAT_VERSION];
    // bincode only fails on I/O errors (a Vec writer has none) or on types
    // it can't represent (none here).
    if let Err(e) = bincode::serialize_into(&mut out, value) {
        unreachable!("bincode serialization into a Vec failed: {e}");
    }
    out
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, KvFormatError> {
    let (version, payload) = bytes.split_first().ok_or(KvFormatError::Empty)?;
    if *version != FORMAT_VERSION {
        return Err(KvFormatError::Version(*version));
    }
    Ok(bincode::deserialize(payload)?)
}

impl KvCommand {
    pub fn encode(&self) -> Vec<u8> {
        encode(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, KvFormatError> {
        decode(bytes)
    }
}

/// Split a key into (prefix, leaf).
fn split(key: &str) -> (&str, &str) {
    key.rsplit_once('/').unwrap_or(("", key))
}

/// The prefix of `key`: everything before its last `/`.
pub fn key_prefix(key: &str) -> &str {
    split(key).0
}

/// Does `prefix` (a key's prefix) fall under the subscription or listing
/// prefix `filter`? Matching is by whole path segments: `"parent/"` matches
/// `"parent"` and `"parent/child"` but not `"parents"`.
pub fn prefix_matches(filter: &str, prefix: &str) -> bool {
    let filter = filter.trim_end_matches('/');
    filter.is_empty()
        || prefix == filter
        || prefix
            .strip_prefix(filter)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvStore {
    /// Non-root prefixes in the order they were first used.
    prefixes: Vec<String>,
    /// prefix ("" for the root) -> leaf -> value.
    trees: BTreeMap<String, BTreeMap<String, Vec<u8>>>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, command: KvCommand) -> KvEvent {
        match command {
            KvCommand::Insert { key, value } => {
                let (prefix, leaf) = split(&key);
                if !prefix.is_empty() && !self.trees.contains_key(prefix) {
                    self.prefixes.push(prefix.to_string());
                }
                self.trees
                    .entry(prefix.to_string())
                    .or_default()
                    .insert(leaf.to_string(), value.clone());
                KvEvent::Insert { key, value }
            }
            KvCommand::Delete { key } => {
                let (prefix, leaf) = split(&key);
                if let Some(tree) = self.trees.get_mut(prefix) {
                    tree.remove(leaf);
                    if tree.is_empty() {
                        self.trees.remove(prefix);
                        self.prefixes.retain(|p| p != prefix);
                    }
                }
                KvEvent::Delete { key }
            }
        }
    }

    pub fn get(&self, key: &str) -> Option<&[u8]> {
        let (prefix, leaf) = split(key);
        self.trees.get(prefix)?.get(leaf).map(Vec::as_slice)
    }

    /// Non-root prefixes, in the order they were first used.
    pub fn prefixes(&self) -> &[String] {
        &self.prefixes
    }

    /// Keys under `prefix`. The empty prefix (or `"/"`) lists root keys
    /// first, then every prefixed key; any other prefix lists the keys of
    /// matching prefixes. Prefixes come in first-use order, keys sorted
    /// within each.
    pub fn list_keys(&self, prefix: &str) -> Vec<String> {
        let mut keys = Vec::new();
        let root = prefix.trim_end_matches('/').is_empty();
        if root {
            if let Some(tree) = self.trees.get("") {
                keys.extend(tree.keys().cloned());
            }
        }
        for p in &self.prefixes {
            if prefix_matches(prefix, p) {
                if let Some(tree) = self.trees.get(p) {
                    keys.extend(tree.keys().map(|k| format!("{p}/{k}")));
                }
            }
        }
        keys
    }

    pub fn snapshot(&self) -> Vec<u8> {
        encode(self)
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, KvFormatError> {
        decode(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn insert(kv: &mut KvStore, key: &str) {
        kv.apply(KvCommand::Insert {
            key: key.into(),
            value: b"v".to_vec(),
        });
    }

    #[test]
    fn listing_and_prefixes_match_v01_semantics() {
        let mut kv = KvStore::new();
        for k in [
            "foo",
            "parent/foo",
            "parent/child/foo",
            "grandparent/parent/foo",
        ] {
            insert(&mut kv, k);
        }
        assert_eq!(
            kv.list_keys(""),
            [
                "foo",
                "parent/foo",
                "parent/child/foo",
                "grandparent/parent/foo"
            ]
        );
        assert_eq!(kv.list_keys("parent/"), ["parent/foo", "parent/child/foo"]);
        assert_eq!(
            kv.prefixes(),
            ["parent", "parent/child", "grandparent/parent"]
        );

        kv.apply(KvCommand::Delete {
            key: "parent/child/foo".into(),
        });
        assert_eq!(kv.prefixes(), ["parent", "grandparent/parent"]);
    }

    #[test]
    fn prefixes_match_whole_segments() {
        let mut kv = KvStore::new();
        insert(&mut kv, "parent/a");
        insert(&mut kv, "parents/b");
        assert_eq!(kv.list_keys("parent"), ["parent/a"]);
        assert!(prefix_matches("", "anything"));
        assert!(!prefix_matches("par", "parent"));
    }

    #[test]
    fn snapshot_round_trips() {
        let mut kv = KvStore::new();
        insert(&mut kv, "a/b");
        let restored = KvStore::restore(&kv.snapshot()).unwrap();
        assert_eq!(restored, kv);
    }
}
