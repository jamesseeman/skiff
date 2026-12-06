//! Conformance tests run against every `Storage` implementation.

use skiff_rs::{
    SledStorage,
    raft::{
        Entry, EntryKind, HardState, Index, MemStorage, Membership, Snapshot, SnapshotMeta,
        Storage, Term,
    },
};

fn entry(index: Index, term: Term) -> Entry {
    Entry {
        index,
        term,
        kind: EntryKind::Normal(index.to_le_bytes().to_vec()),
    }
}

fn snapshot(index: Index, term: Term) -> Snapshot {
    Snapshot {
        meta: SnapshotMeta {
            index,
            term,
            membership: Membership::single(1, "a"),
        },
        data: vec![index as u8; 3],
    }
}

fn conformance(mut s: impl Storage) {
    // Empty store.
    assert_eq!(s.hard_state().unwrap(), HardState::default());
    assert_eq!(s.last_index().unwrap(), 0);
    assert_eq!(s.term(0).unwrap(), Some(0));
    assert_eq!(s.term(1).unwrap(), None);
    assert!(s.snapshot().unwrap().is_none());

    // Hard state.
    let hs = HardState {
        term: 3,
        voted_for: Some(2),
    };
    s.set_hard_state(hs).unwrap();
    assert_eq!(s.hard_state().unwrap(), hs);

    // Append, read back, bounded reads.
    s.append(&(1..=5).map(|i| entry(i, 1)).collect::<Vec<_>>())
        .unwrap();
    assert_eq!(s.last_index().unwrap(), 5);
    assert_eq!(s.term(5).unwrap(), Some(1));
    assert_eq!(s.term(6).unwrap(), None);
    let got = s.entries(2, 4, 10).unwrap();
    assert_eq!(got.iter().map(|e| e.index).collect::<Vec<_>>(), [2, 3, 4]);
    assert_eq!(s.entries(2, 5, 2).unwrap().len(), 2);
    assert_eq!(s.entries(1, 5, usize::MAX).unwrap().len(), 5);

    // Appending over a suffix truncates it.
    s.append(&[entry(4, 2)]).unwrap();
    assert_eq!(s.last_index().unwrap(), 4);
    assert_eq!(s.term(4).unwrap(), Some(2));
    assert_eq!(s.term(5).unwrap(), None);

    // A gap is refused.
    assert!(s.append(&[entry(9, 2)]).is_err());

    // Compaction keeps the suffix.
    s.append(&[entry(5, 2), entry(6, 2)]).unwrap();
    s.compact(snapshot(4, 2)).unwrap();
    assert_eq!(s.snapshot_meta().unwrap().index, 4);
    assert_eq!(s.term(4).unwrap(), Some(2));
    assert_eq!(s.term(3).unwrap(), None);
    assert_eq!(s.last_index().unwrap(), 6);
    assert_eq!(s.entries(5, 6, 10).unwrap().len(), 2);
    assert_eq!(s.snapshot().unwrap().unwrap().data, vec![4u8; 3]);
    // Writing below the snapshot is refused.
    assert!(s.append(&[entry(4, 3)]).is_err());

    // Installing a snapshot discards the log.
    s.install_snapshot(snapshot(10, 3)).unwrap();
    assert_eq!(s.last_index().unwrap(), 10);
    assert_eq!(s.term(10).unwrap(), Some(3));
    assert_eq!(s.term(6).unwrap(), None);
    assert!(s.entries(11, 20, 10).unwrap().is_empty());
    s.append(&[entry(11, 3)]).unwrap();
    assert_eq!(s.last_index().unwrap(), 11);
    s.sync().unwrap();
}

#[test]
fn mem_storage_conforms() {
    conformance(MemStorage::new());
}

#[test]
fn sled_storage_conforms() {
    let dir = std::env::temp_dir().join(format!("skiff-storage-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    conformance(SledStorage::open(&dir).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sled_storage_survives_reopen() {
    let dir = std::env::temp_dir().join(format!("skiff-storage-reopen-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let id = {
        let mut s = SledStorage::open(&dir).unwrap();
        s.set_hard_state(HardState {
            term: 7,
            voted_for: Some(1),
        })
        .unwrap();
        s.append(&[entry(1, 7), entry(2, 7)]).unwrap();
        s.compact(snapshot(1, 7)).unwrap();
        s.sync().unwrap();
        s.node_id().unwrap()
    };
    let s = SledStorage::open(&dir).unwrap();
    assert_eq!(s.node_id().unwrap(), id);
    assert_eq!(s.hard_state().unwrap().term, 7);
    assert_eq!(s.snapshot_meta().unwrap().index, 1);
    assert_eq!(s.last_index().unwrap(), 2);
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mem_storage_loses_only_unsynced_writes() {
    let mut s = MemStorage::new();
    s.append(&[entry(1, 1), entry(2, 1)]).unwrap();
    s.sync().unwrap();
    s.append(&[entry(2, 2), entry(3, 2)]).unwrap();
    s.set_hard_state(HardState {
        term: 2,
        voted_for: None,
    })
    .unwrap();
    s.discard_unsynced();
    assert_eq!(s.last_index().unwrap(), 2);
    assert_eq!(s.term(2).unwrap(), Some(1));
    assert_eq!(s.hard_state().unwrap(), HardState::default());
}
