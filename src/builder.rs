use std::{net::Ipv4Addr, path::PathBuf, time::Duration};

use crate::{Skiff, error::Error, node::NodeOptions, raft};

/// Builder for a [`Skiff`] node.
///
/// # Defaults
///
/// | Setting             | Default              |
/// |---------------------|----------------------|
/// | Bind address        | `127.0.0.1`          |
/// | Port                | `9400`               |
/// | Data dir            | `/tmp/skiff`         |
/// | Peers               | none: a new cluster  |
/// | Tick                | 25 ms                |
/// | Heartbeat           | every 3 ticks        |
/// | Election timeout    | 10–20 ticks          |
/// | Snapshot threshold  | every 1000 entries   |
/// | Request timeout     | 5 s                  |
#[derive(Debug, Clone)]
pub struct Builder {
    bind_address: Ipv4Addr,
    port: u16,
    data_dir: PathBuf,
    // Empty: bootstrap a new cluster (on first start). Otherwise join
    // through these peers (on first start).
    peers: Vec<Ipv4Addr>,
    tick: Duration,
    raft: raft::Config,
    snapshot_threshold: u64,
    request_timeout: Duration,
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

impl Builder {
    pub fn new() -> Self {
        Self {
            bind_address: Ipv4Addr::new(127, 0, 0, 1),
            port: 9400,
            data_dir: PathBuf::from("/tmp/skiff"),
            peers: Vec::new(),
            tick: Duration::from_millis(25),
            raft: raft::Config::default(),
            snapshot_threshold: 1000,
            request_timeout: Duration::from_secs(5),
        }
    }

    /// Directory for the sled database. Created if missing. Reusing it across
    /// restarts keeps the node's identity, log and data.
    pub fn set_dir(mut self, dir: &str) -> Self {
        self.data_dir = PathBuf::from(dir);
        self
    }

    /// IPv4 address to bind the gRPC listener to; also the address this node
    /// advertises to its peers.
    pub fn bind(mut self, address: Ipv4Addr) -> Self {
        self.bind_address = address;
        self
    }

    /// Port for inter-node and client traffic. Peers given to
    /// [`join_cluster`](Builder::join_cluster) are assumed to use the same port.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Join an existing cluster through these peers. Only used when the data
    /// directory is empty; a node that has state rejoins on its own. Without
    /// peers, a node with an empty data directory bootstraps a new
    /// single-node cluster.
    ///
    /// The node joins as a learner and is promoted to voter once caught up.
    ///
    /// ```no_run
    /// use skiff_rs::Builder;
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let node1 = Builder::new()
    ///     .set_dir("/tmp/node1")
    ///     .bind("127.0.0.1".parse()?)
    ///     .build()?;
    ///
    /// let node2 = Builder::new()
    ///     .set_dir("/tmp/node2")
    ///     .bind("127.0.0.2".parse()?)
    ///     .join_cluster(vec!["127.0.0.1".parse()?])
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn join_cluster(mut self, peers: Vec<Ipv4Addr>) -> Self {
        self.peers = peers;
        self
    }

    /// Length of one Raft tick. Heartbeat and election timeouts are
    /// multiples of it.
    pub fn tick_interval(mut self, tick: Duration) -> Self {
        self.tick = tick;
        self
    }

    /// Heartbeat interval and base election timeout, in ticks. Nodes far
    /// apart (across a WAN) want a larger election timeout.
    pub fn timeouts(mut self, heartbeat_ticks: u32, election_ticks: u32) -> Self {
        self.raft.heartbeat_ticks = heartbeat_ticks;
        self.raft.election_ticks = election_ticks;
        self
    }

    /// Take a snapshot and compact the log every this many applied entries.
    pub fn snapshot_threshold(mut self, entries: u64) -> Self {
        self.snapshot_threshold = entries;
        self
    }

    /// How long a request waits for the cluster before failing.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Open (or create) the data directory and build the node. Run it with
    /// [`Skiff::start`].
    pub fn build(self) -> Result<Skiff, Error> {
        Skiff::new(NodeOptions {
            address: self.bind_address,
            port: self.port,
            data_dir: self.data_dir,
            peers: self.peers,
            tick: self.tick,
            raft: self.raft,
            snapshot_threshold: self.snapshot_threshold,
            request_timeout: self.request_timeout,
        })
    }
}
