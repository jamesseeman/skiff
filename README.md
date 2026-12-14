# skiff

[![Crates.io](https://img.shields.io/crates/v/skiff-rs.svg)](https://crates.io/crates/skiff-rs)
[![docs.rs](https://docs.rs/skiff-rs/badge.svg)](https://docs.rs/skiff-rs)
[![CI](https://github.com/jamesseeman/skiff/actions/workflows/ci.yml/badge.svg)](https://github.com/jamesseeman/skiff/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An embeddable [Raft](https://raft.github.io/) consensus library for Rust, in two layers:

- **`skiff_rs::raft`**: a sans-IO Raft core. It never touches the network or a clock, and its storage sits behind a trait. Drive it from any runtime over any transport, and test it under deterministic simulation.
- **`Skiff` and `Client`** (feature `node`, on by default): a ready-made replicated key-value node built on the core, with [sled](https://github.com/spacejam/sled) storage and a gRPC transport ([tonic](https://github.com/hyperium/tonic)).

Upgrading from 0.1? See [CHANGELOG.md](CHANGELOG.md).

## Features

- Leader election with pre-vote and check-quorum leases, so a partitioned or removed node can't disrupt a healthy leader
- Log replication with majority commit, conflict hints and per-peer flow control
- Durable hard state and log: nothing that depends on a write is sent before it is synced
- Membership changes one server at a time, with learners that are promoted automatically once they catch up
- Snapshots and log compaction; lagging followers catch up from a snapshot
- Linearizable reads through read-index
- Requests forwarded from followers to the leader, so clients can connect to any node
- Watching a prefix for changes (inserts and deletes)

## Installation

```toml
[dependencies]
skiff-rs = "0.2"
tokio = { version = "1", features = ["full"] }
```

> **Note:** the `node` feature needs `protoc` at build time.
> On Debian/Ubuntu: `sudo apt install protobuf-compiler`
> On macOS: `brew install protobuf`
>
> The core alone needs neither protoc nor tokio:
> `skiff-rs = { version = "0.2", default-features = false }`.

## Quick start

```rust
use skiff_rs::{Builder, Client};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Build and start a single-node cluster.
    let node = Builder::new()
        .set_dir("/tmp/my-skiff-node")
        .bind("127.0.0.1".parse()?)
        .build()?;

    let node_ref = node.clone();
    tokio::spawn(async move { node_ref.start().await });

    // Block until a leader is elected before connecting a client.
    node.wait_for_leader(std::time::Duration::from_secs(2)).await?;

    // Connect a client and perform some operations.
    let mut client = Client::new(vec!["127.0.0.1".parse()?]);
    client.connect().await?;

    client.insert("greeting", "hello world").await?;
    let value: Option<String> = client.get("greeting").await?;
    println!("{:?}", value); // Some("hello world")

    Ok(())
}
```

## Multi-node cluster

A node whose data directory is empty and which has no peers bootstraps a new cluster. A node given peers through `join_cluster` asks them to add it instead. It joins as a learner and becomes a voter once it has caught up. A node that already has state on disk ignores both settings and rejoins on its own.

```rust
use skiff_rs::Builder;
use std::time::Duration;

// Node 1 bootstraps a new single-node cluster.
let node1 = Builder::new()
    .set_dir("/tmp/node1")
    .bind("127.0.0.1".parse()?)
    .build()?;

// Node 2 joins the cluster through node 1.
let node2 = Builder::new()
    .set_dir("/tmp/node2")
    .bind("127.0.0.2".parse()?)
    .join_cluster(vec!["127.0.0.1".parse()?])
    .build()?;

let node1_ref = node1.clone();
tokio::spawn(async move { node1_ref.start().await });
node1.wait_for_leader(Duration::from_secs(2)).await?;

tokio::spawn(async move { node2.start().await });
```

Timing is configurable with `tick_interval` and `timeouts`. Clusters spread across a WAN want longer election timeouts.

## Hierarchical keys

Keys use `/` as a path separator:

```rust
client.insert("users/alice", alice_data).await?;
client.insert("users/bob", bob_data).await?;

// Keys under "users/"
let keys = client.list_keys("users/").await?;

// Prefixes in use
let prefixes = client.get_prefixes().await?; // ["users"]
```

Prefixes match whole path segments: `"users/"` matches `"users/alice"` and `"users/admins/carol"` but not `"users2/dave"`.

## Change subscriptions

```rust
let mut sub = client.watch("users/").await?;
loop {
    // Inserts only; use `sub.next_event()` to see deletes too.
    let (key, value): (String, MyType) = sub.recv().await?;
    println!("updated: {} = {:?}", key, value);
}
```

## Using the core directly

`skiff_rs::raft::Raft` is a plain state machine. Feed it ticks, messages and proposals, then carry out what `take_ready` returns:

```rust
use skiff_rs::raft::{Config, MemStorage, Membership, Raft, Role};

let mut node = Raft::new(1, Config::default(), MemStorage::new(), 42)?;
node.bootstrap(Membership::single(1, "10.0.0.1:9400"))?;
while node.role() != Role::Leader {
    node.tick()?;
}
node.propose(b"hello".to_vec())?;

let ready = node.take_ready()?; // storage is synced before this returns
for message in ready.messages { /* send message.message to message.to */ }
for entry in ready.committed { /* apply to your state machine */ }
```

Implement `raft::Storage` for your own persistence. `SledStorage` (feature `sled`) and `MemStorage` are provided. `MemStorage::discard_unsynced` simulates a crash for tests.

## Shutdown

Call `shutdown()` (or drop the `start()` future) to stop a node. The sled database lock is released once its driver task exits.

```rust
node.shutdown();
drop(node);
```

## Architecture

The `node` feature runs one tokio task, the **driver**, which owns the Raft core, its storage and the key-value state machine. gRPC handlers send it commands over a channel, so Raft state is never shared or locked. Each peer gets its own sender task and ordered queue, so a slow or dead peer delays nobody else. Raft messages travel as one-way gRPC calls carrying a versioned envelope.

Persistent state lives in a single sled tree, so every log append, truncation and snapshot install is one atomic batch:

| Key | Contents |
|-----|----------|
| `m/version` | storage format version |
| `m/hard_state` | current term, vote |
| `m/snapshot_meta` | snapshot index, term, membership |
| `m/node_id` | this node's id |
| `s/data` | snapshot of the key-value state |
| `l/<index>` | log entries |

The key-value state is rebuilt from the snapshot plus the committed log after a restart.

## Testing

```sh
cargo test                                            # everything
cargo test --no-default-features --test simulation    # just the core, no protoc needed
SKIFF_SIM_SEEDS=2000 cargo test --release --test simulation
SKIFF_SIM_SEED=1234 cargo test --test simulation      # replay one seed
```

The simulation runs whole clusters in one thread under a seeded RNG. It delays, reorders, drops and duplicates messages, partitions the network, crashes nodes (losing unsynced writes) and restarts them, skews their clocks, and changes membership and compacts logs along the way. After every step it checks election safety, state-machine safety, durability of acknowledged writes and read linearizability, and it finishes each run with a liveness check. `tests/scenarios.rs` scripts the cases random search reaches only rarely, such as the figure-8 commit rule and vote durability across a crash.

## Status

v0.2: the on-disk format and wire protocol are versioned but not yet stable. Not yet implemented: peer authentication and TLS, leadership transfer, and chunked snapshot transfer (a snapshot travels as one message).
