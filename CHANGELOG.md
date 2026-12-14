# Changelog

## 0.2.0

A rewrite around a sans-IO Raft core. It fixes several safety bugs in 0.1, and the wire protocol and on-disk format both change.

### Breaking changes

- **Wire protocol.** The protobuf package is now `skiff.v2` and Raft traffic is a single versioned `Raft` RPC. 0.1 and 0.2 nodes and clients cannot talk to each other; a mismatch fails with "unimplemented".
- **On-disk format.** 0.2 can't read a 0.1 data directory. Start 0.2 nodes with fresh directories and copy data across with a client.
- **Node ids are `u64`** (`raft::NodeId`) instead of `Uuid`. This affects `Skiff::get_id`, `ElectionState::Follower` and `get_cluster`.
- **`ElectionState::Follower(Option<NodeId>)`**: `None` replaces `Uuid::nil()` for "no leader yet".
- **`Skiff::get_cluster`** returns `HashMap<NodeId, SocketAddr>` and includes learners.
- **`Client::remove_node(id)`** no longer takes an address.
- **`Error`** is `#[non_exhaustive]` and variants carry their causes. `RPCCallFailed` became `Rpc(Box<tonic::Status>)`, `SledError` became `Storage(StorageError)`, and so on.
- **Edition 2024**, MSRV 1.85.
- The `uuid` dependency is gone. tokio, tonic, prost and sled are optional, behind the default `node` feature.

Source compatible: `Builder` (`set_dir`, `bind`, `port`, `join_cluster`, `build`), `Skiff::start`, `shutdown`, `wait_for_leader`, `is_leader_elected`, `get_election_state`, `get_address`, and `Client` (`new`, `with_port`, `connect`, `get`, `insert`, `remove`, `get_prefixes`, `list_keys`, `watch`), plus `Subscriber::recv`.

### Fixed (safety)

- The leader now persists its own log entries. In 0.1 only followers wrote them to disk.
- A candidate persists its term and self-vote before requesting votes.
- A new leader no longer clears its vote, which let two leaders win the same term.
- Raft state has one owner (the driver task) instead of being read and written under separate lock acquisitions across `.await` points. Concurrent RPCs can no longer interleave, for example two vote requests both being granted.
- A follower's commit index is bounded by the last entry the leader's message verified, not by the follower's own last index.
- Candidates and leaders step down when a reply carries a higher term. A rejected AppendEntries no longer underflows `next_index`.
- The vote up-to-date check compares last term first, then index.
- A new leader appends a no-op so entries from earlier terms commit.
- Reads are linearizable (read-index) instead of served by a possibly deposed leader.
- Heartbeats no longer go to peers one after another with a 300 ms timeout each, so one dead peer no longer causes election churn.
- Bootstrap and join no longer assign random UUIDs to peer addresses or append configuration entries on the joining node.

### Added

- `skiff_rs::raft`: the sans-IO core (`Raft`, `Storage`, `MemStorage`, messages and types), usable without tokio, tonic or sled.
- Pre-vote and check-quorum leases.
- Learners with automatic promotion; `Client::add_node`.
- Snapshots and log compaction (`Builder::snapshot_threshold`), including snapshot install for lagging followers.
- `Raft::report_snapshot(peer, delivered)` and `Config::snapshot_timeout_ticks`. The leader keeps heartbeating a follower while its snapshot is in flight, so that follower still counts toward check-quorum and doesn't start elections, and it sends a fresh snapshot only when the transport reports a failure or the timeout expires. Previously it re-sent the snapshot every check-quorum period; transfers slower than an election timeout then never finished (parallel copies split the bandwidth), and with another voter down the leader stepped down. Found by arcaneum's quinn spike.
- `Builder::tick_interval`, `timeouts` and `request_timeout`.
- `Skiff::status` and `membership`.
- `Subscriber::next_event`, which also reports deletes.
- `SledStorage`, usable on its own (feature `sled`).
- A deterministic simulation suite and scripted scenario tests.

### Changed

- Prefix listing and watches match whole path segments: `"parent/"` no longer matches `"parents/x"`.
- A subscriber that falls more than 1024 events behind is disconnected instead of blocking the node.
