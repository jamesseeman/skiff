//! The ready-made key-value node: the sans-IO core driven by a tokio task,
//! with sled storage and a tonic/gRPC transport.
//!
//! One task (the driver) owns the [`Raft`] core, its storage and the
//! [`KvStore`]. Everything else (gRPC handlers, the cluster-join task, the
//! public [`Skiff`] handle) talks to it over a channel, so Raft state is never
//! shared or locked. Outgoing Raft messages go to one sender task per peer,
//! so a slow or dead peer delays nobody else.

// tonic's generated code (and handlers matching its signatures) return
// `Result<_, tonic::Status>`, which clippy considers large.
#![allow(clippy::result_large_err)]

pub(crate) mod proto {
    tonic::include_proto!("skiff.v2");
}

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::{
    Request, Response, Status,
    metadata::{MetadataMap, MetadataValue},
    transport::{Channel, Endpoint},
};
use tracing::{debug, error, info, trace, warn};

use self::proto::{
    DeleteReply, DeleteRequest, Empty, GetReply, GetRequest, InsertReply, InsertRequest,
    ListKeysReply, ListKeysRequest, PrefixReply, RaftMessage, ServerReply, ServerRequest,
    SubscribeReply, SubscribeRequest, skiff_client::SkiffClient, skiff_server::SkiffServer,
};
use crate::{
    error::Error,
    kv::{KvCommand, KvEvent, KvStore, key_prefix, prefix_matches},
    raft::{
        self, ConfChange, ConfChangeError, EntryKind, Envelope, Index, Membership, NodeId, Raft,
        Role, Storage, StorageError, Term,
    },
    sled_storage::SledStorage,
};

/// Metadata key marking a request a follower already forwarded to the leader.
/// A forwarded request is never forwarded again, so a stale leader hint can't
/// bounce a request around the cluster.
const FORWARDED: &str = "x-skiff-forwarded";
const PEER_QUEUE: usize = 1024;
const SUBSCRIBER_QUEUE: usize = 1024;
const COMMAND_QUEUE: usize = 1024;
const RAFT_RPC_TIMEOUT: Duration = Duration::from_millis(500);
const CONNECT_TIMEOUT: Duration = Duration::from_millis(300);

/// The node's role, as reported by [`Skiff::get_election_state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionState {
    /// Campaigning (pre-vote or vote).
    Candidate,
    /// The leader; accepts writes.
    Leader,
    /// Following the given leader, or `None` while no leader is known.
    Follower(Option<NodeId>),
}

/// A point-in-time view of a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub id: NodeId,
    pub role: Role,
    pub term: Term,
    pub leader: Option<NodeId>,
    pub leader_address: Option<String>,
    pub membership: Membership,
    pub commit_index: Index,
    pub applied_index: Index,
    /// Last index covered by the node's snapshot; `0` if it has none.
    pub snapshot_index: Index,
}

pub(crate) struct NodeOptions {
    pub address: Ipv4Addr,
    pub port: u16,
    pub data_dir: PathBuf,
    pub peers: Vec<Ipv4Addr>,
    pub tick: Duration,
    pub raft: raft::Config,
    pub snapshot_threshold: u64,
    pub request_timeout: Duration,
}

/// A node in a skiff cluster.
///
/// Build one with [`Builder`](crate::Builder), then run [`start`](Skiff::start)
/// (usually in a spawned task). Cloning is cheap; clones share the node.
///
/// ```no_run
/// use skiff_rs::{Builder, Client};
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // Build and start a single-node cluster.
///     let node = Builder::new()
///         .set_dir("/tmp/my-skiff-node")
///         .bind("127.0.0.1".parse()?)
///         .build()?;
///
///     let node_ref = node.clone();
///     tokio::spawn(async move { node_ref.start().await });
///
///     // Block until a leader is elected before connecting a client.
///     node.wait_for_leader(std::time::Duration::from_secs(2)).await?;
///
///     let mut client = Client::new(vec!["127.0.0.1".parse()?]);
///     client.connect().await?;
///
///     client.insert("greeting", "hello world").await?;
///     let value: Option<String> = client.get("greeting").await?;
///     println!("{:?}", value);
///
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct Skiff {
    inner: Arc<Inner>,
}

struct Inner {
    id: NodeId,
    address: Ipv4Addr,
    port: u16,
    advertise: String,
    peers: Vec<Ipv4Addr>,
    needs_join: bool,
    request_timeout: Duration,
    commands: mpsc::Sender<Command>,
    status: watch::Receiver<NodeStatus>,
    shutdown: watch::Sender<bool>,
    driver: Mutex<Option<Driver>>,
    forward: Mutex<HashMap<String, SkiffClient<Channel>>>,
}

impl fmt::Debug for Skiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Skiff")
            .field("id", &self.inner.id)
            .field("advertise", &self.inner.advertise)
            .finish_non_exhaustive()
    }
}

impl Skiff {
    pub(crate) fn new(options: NodeOptions) -> Result<Self, Error> {
        std::fs::create_dir_all(&options.data_dir).map_err(Error::DataDirectoryCreateFailed)?;
        let store = SledStorage::open(&options.data_dir)?;
        let id = store.node_id()?;
        let empty = store.is_empty()?;
        let snapshot = store.snapshot()?;
        let advertise = format!("{}:{}", options.address, options.port);

        let mut raft = Raft::new(id, options.raft, store, rand::random())?;
        let needs_join = empty && !options.peers.is_empty();
        if empty && options.peers.is_empty() {
            info!(id, %advertise, "bootstrapping a new cluster");
            raft.bootstrap(Membership::single(id, advertise.clone()))?;
            raft.take_ready()?;
        }
        let kv = match snapshot {
            Some(s) => KvStore::restore(&s.data).map_err(StorageError::new)?,
            None => KvStore::new(),
        };

        let (commands, command_rx) = mpsc::channel(COMMAND_QUEUE);
        let (status_tx, status) = watch::channel(status_of(&raft, None));
        let (shutdown, _) = watch::channel(false);
        let driver = Driver {
            raft,
            kv,
            commands: command_rx,
            status: status_tx,
            transport: PeerTransport::new(advertise.clone()),
            tick: options.tick,
            snapshot_threshold: options.snapshot_threshold.max(1),
            pending: BTreeMap::new(),
            conf_queue: VecDeque::new(),
            next_ctx: 1,
            reads: HashMap::new(),
            reads_awaiting_apply: Vec::new(),
            subscribers: Vec::new(),
            was_leader: false,
        };

        Ok(Self {
            inner: Arc::new(Inner {
                id,
                address: options.address,
                port: options.port,
                advertise,
                peers: options.peers,
                needs_join,
                request_timeout: options.request_timeout,
                commands,
                status,
                shutdown,
                driver: Mutex::new(Some(driver)),
                forward: Mutex::new(HashMap::new()),
            }),
        })
    }

    /// The node's id: generated on first start and persisted.
    pub fn get_id(&self) -> NodeId {
        self.inner.id
    }

    /// The IPv4 address this node binds to.
    pub fn get_address(&self) -> Ipv4Addr {
        self.inner.address
    }

    /// Run the node: start the Raft driver, join the cluster if this is a
    /// fresh node with peers, and serve gRPC until [`shutdown`](Skiff::shutdown)
    /// is called or this future is dropped.
    pub async fn start(self) -> Result<(), Error> {
        let driver = self
            .inner
            .driver
            .lock()
            .map_err(|_| Error::AlreadyStarted)?
            .take()
            .ok_or(Error::AlreadyStarted)?;
        // Dropping this future (an aborted task, say) stops the node too.
        let _stop = StopOnDrop(self.inner.shutdown.clone());

        tokio::spawn(driver.run(self.inner.shutdown.subscribe()));
        if self.inner.needs_join {
            tokio::spawn(join_cluster(self.clone()));
        }

        let mut shutdown = self.inner.shutdown.subscribe();
        let bind = SocketAddr::new(self.inner.address.into(), self.inner.port);
        tonic::transport::Server::builder()
            .add_service(SkiffServer::new(Service { node: self.clone() }))
            .serve_with_shutdown(bind, async move {
                let _ = shutdown.wait_for(|stop| *stop).await;
            })
            .await?;
        Ok(())
    }

    /// Stop the driver and the gRPC server. The sled database is released
    /// once the driver task exits.
    pub fn shutdown(&self) {
        let _ = self.inner.shutdown.send(true);
    }

    /// A snapshot of the node's Raft state.
    pub fn status(&self) -> NodeStatus {
        self.inner.status.borrow().clone()
    }

    pub async fn get_election_state(&self) -> ElectionState {
        let status = self.status();
        match status.role {
            Role::Leader => ElectionState::Leader,
            Role::Candidate | Role::PreCandidate => ElectionState::Candidate,
            Role::Follower => ElectionState::Follower(status.leader),
        }
    }

    /// Whether this node is the leader or follows a known leader.
    pub async fn is_leader_elected(&self) -> bool {
        let status = self.status();
        status.role == Role::Leader || status.leader.is_some()
    }

    /// Wait until [`is_leader_elected`](Skiff::is_leader_elected) holds.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<(), Error> {
        let mut status = self.inner.status.clone();
        tokio::time::timeout(timeout, async {
            status
                .wait_for(|s| s.role == Role::Leader || s.leader.is_some())
                .await
                .map(|_| ())
        })
        .await
        .map_err(|_| Error::LeaderElectionTimeout)?
        .map_err(|_| Error::Shutdown)
    }

    /// The membership this node currently sees.
    pub fn membership(&self) -> Membership {
        self.status().membership
    }

    /// Every member (voters and learners) and its address.
    pub async fn get_cluster(&self) -> Result<HashMap<NodeId, SocketAddr>, Error> {
        self.membership()
            .members()
            .map(|(id, addr)| {
                addr.parse()
                    .map(|a| (id, a))
                    .map_err(|_| Error::InvalidAddress(addr.to_string()))
            })
            .collect()
    }

    async fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T, Error>>) -> Command,
    ) -> Result<T, Error> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .commands
            .send(command(tx))
            .await
            .map_err(|_| Error::Shutdown)?;
        match tokio::time::timeout(self.inner.request_timeout, rx).await {
            Err(_) => Err(Error::Timeout),
            Ok(Err(_)) => Err(Error::Shutdown),
            Ok(Ok(result)) => result,
        }
    }

    /// A client for the leader, if this node knows one.
    fn leader_client(&self) -> Option<SkiffClient<Channel>> {
        let address = self.status().leader_address?;
        let mut cache = self.inner.forward.lock().ok()?;
        if let Some(client) = cache.get(&address) {
            return Some(client.clone());
        }
        let client = SkiffClient::new(lazy_channel(&address).ok()?);
        cache.insert(address, client.clone());
        Some(client)
    }
}

struct StopOnDrop(watch::Sender<bool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

fn lazy_channel(address: &str) -> Result<Channel, tonic::transport::Error> {
    Ok(Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true)
        .connect_lazy())
}

fn status_of(raft: &Raft<SledStorage>, known: Option<&HashMap<NodeId, String>>) -> NodeStatus {
    let membership = raft.membership().clone();
    let leader = raft.leader();
    let leader_address = leader.and_then(|l| {
        membership
            .address(l)
            .map(str::to_string)
            .or_else(|| known.and_then(|k| k.get(&l).cloned()))
    });
    NodeStatus {
        id: raft.id(),
        role: raft.role(),
        term: raft.term(),
        leader,
        leader_address,
        membership,
        commit_index: raft.commit_index(),
        applied_index: raft.applied_index(),
        snapshot_index: raft.snapshot_index(),
    }
}

/// Ask the peers given at build time to add this node, retrying until one
/// accepts or the node shuts down.
async fn join_cluster(node: Skiff) {
    let request = ServerRequest {
        id: node.inner.id,
        address: node.inner.advertise.clone(),
    };
    let mut shutdown = node.inner.shutdown.subscribe();
    for attempt in 0u32.. {
        for peer in &node.inner.peers {
            let address = format!("{peer}:{}", node.inner.port);
            let Ok(channel) = lazy_channel(&address) else {
                continue;
            };
            let mut req = Request::new(request.clone());
            req.set_timeout(node.inner.request_timeout);
            match SkiffClient::new(channel).add_server(req).await {
                Ok(reply) if reply.get_ref().success => {
                    info!(id = node.inner.id, %address, "joined cluster");
                    return;
                }
                Ok(_) => debug!(%address, "join refused"),
                Err(status) => debug!(%address, %status, "join attempt failed"),
            }
        }
        if attempt > 0 && attempt % 50 == 0 {
            warn!(
                id = node.inner.id,
                attempt, "still unable to join the cluster"
            );
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            _ = shutdown.wait_for(|stop| *stop) => return,
        }
    }
}

// ----- driver ----------------------------------------------------------------

enum Query {
    Get(String),
    Prefixes,
    ListKeys(String),
}

enum QueryResult {
    Value(Option<Vec<u8>>),
    Strings(Vec<String>),
}

type Reply<T> = oneshot::Sender<Result<T, Error>>;

enum Command {
    Raft {
        envelope: Envelope,
        from_address: String,
    },
    Write {
        command: KvCommand,
        reply: Reply<()>,
    },
    Read {
        query: Query,
        reply: Reply<QueryResult>,
    },
    ConfChange {
        change: ConfChange,
        reply: Reply<()>,
    },
    Subscribe {
        prefix: String,
        events: mpsc::Sender<KvEvent>,
    },
}

struct Driver {
    raft: Raft<SledStorage>,
    kv: KvStore,
    commands: mpsc::Receiver<Command>,
    status: watch::Sender<NodeStatus>,
    transport: PeerTransport,
    tick: Duration,
    snapshot_threshold: u64,
    /// Proposals awaiting their entry: index -> (term, reply).
    pending: BTreeMap<Index, (Term, Reply<()>)>,
    /// Membership changes not yet proposed (one runs at a time).
    conf_queue: VecDeque<(ConfChange, Reply<()>)>,
    next_ctx: u64,
    /// Reads awaiting leadership confirmation: ctx -> query.
    reads: HashMap<u64, (Query, Reply<QueryResult>)>,
    /// Confirmed reads awaiting the state machine: (index, query).
    reads_awaiting_apply: Vec<(Index, Query, Reply<QueryResult>)>,
    subscribers: Vec<(String, mpsc::Sender<KvEvent>)>,
    was_leader: bool,
}

impl Driver {
    async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(self.tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let step = tokio::select! {
                _ = ticker.tick() => self.raft.tick().map_err(Error::from),
                command = self.commands.recv() => match command {
                    Some(command) => self.handle_batch(command),
                    None => break,
                },
                _ = shutdown.wait_for(|stop| *stop) => break,
            };
            if let Err(e) = step.and_then(|()| self.process()) {
                error!(id = self.raft.id(), error = %e, "raft driver failed; stopping node");
                break;
            }
        }
        debug!(id = self.raft.id(), "driver stopped");
        // Dropping the driver drops every pending reply sender (callers see
        // Error::Shutdown) and releases the sled database.
    }

    fn handle_batch(&mut self, first: Command) -> Result<(), Error> {
        self.handle(first)?;
        for _ in 0..256 {
            match self.commands.try_recv() {
                Ok(command) => self.handle(command)?,
                Err(_) => break,
            }
        }
        Ok(())
    }

    fn handle(&mut self, command: Command) -> Result<(), Error> {
        match command {
            Command::Raft {
                envelope,
                from_address,
            } => {
                if envelope.to != self.raft.id() {
                    trace!(to = envelope.to, "dropping misaddressed message");
                    return Ok(());
                }
                self.transport.learn(envelope.from, from_address);
                self.raft.step(envelope.from, envelope.message)?;
            }
            Command::Write { command, reply } => match self.raft.propose(command.encode()) {
                Ok((index, term)) => {
                    self.pending.insert(index, (term, reply));
                }
                Err(raft::Error::NotLeader { .. }) => {
                    let _ = reply.send(Err(Error::NoLeader));
                }
                Err(e) => return Err(e.into()),
            },
            Command::Read { query, reply } => {
                let ctx = self.next_ctx;
                self.next_ctx += 1;
                match self.raft.read_index(ctx) {
                    Ok(()) => {
                        self.reads.insert(ctx, (query, reply));
                    }
                    Err(raft::Error::NotLeader { .. }) => {
                        let _ = reply.send(Err(Error::NoLeader));
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            Command::ConfChange { change, reply } => {
                if self.raft.role() == Role::Leader {
                    self.conf_queue.push_back((change, reply));
                } else {
                    let _ = reply.send(Err(Error::NoLeader));
                }
            }
            Command::Subscribe { prefix, events } => self.subscribers.push((prefix, events)),
        }
        Ok(())
    }

    fn propose_queued_conf_changes(&mut self) -> Result<(), Error> {
        while let Some((change, _)) = self.conf_queue.front() {
            let result = self.raft.propose_conf_change(change.clone());
            match result {
                Err(
                    raft::Error::ConfChangeInProgress
                    | raft::Error::LeaderNotReady
                    | raft::Error::NotLeader { .. },
                ) => return Ok(()),
                Err(raft::Error::ConfChange(e)) => {
                    let Some((_, reply)) = self.conf_queue.pop_front() else {
                        break;
                    };
                    let _ = reply.send(Err(match e {
                        ConfChangeError::UnknownNode(id) => Error::PeerNotFound(id),
                        other => Error::Raft(raft::Error::ConfChange(other)),
                    }));
                }
                Err(e) => return Err(e.into()),
                Ok(None) => {
                    let Some((_, reply)) = self.conf_queue.pop_front() else {
                        break;
                    };
                    let _ = reply.send(Ok(()));
                }
                Ok(Some((index, term))) => {
                    let Some((_, reply)) = self.conf_queue.pop_front() else {
                        break;
                    };
                    self.pending.insert(index, (term, reply));
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Carry out everything the core produced.
    fn process(&mut self) -> Result<(), Error> {
        self.propose_queued_conf_changes()?;
        let ready = self.raft.take_ready()?;

        self.transport.update(self.raft.membership());
        for envelope in ready.messages {
            self.transport.send(envelope);
        }

        if let Some(snapshot) = ready.snapshot {
            self.kv = KvStore::restore(&snapshot.data).map_err(StorageError::new)?;
            // Anything we proposed at or below the snapshot was decided
            // elsewhere; we can't tell which way.
            let later = self.pending.split_off(&(snapshot.meta.index + 1));
            for (_, (_, reply)) in std::mem::replace(&mut self.pending, later) {
                let _ = reply.send(Err(Error::LeadershipLost));
            }
        }

        for entry in ready.committed {
            if let EntryKind::Normal(data) = &entry.kind {
                match KvCommand::decode(data) {
                    Ok(command) => {
                        let event = self.kv.apply(command);
                        self.notify(&event);
                    }
                    Err(e) => warn!(index = entry.index, error = %e, "skipping undecodable entry"),
                }
            }
            if let Some((term, reply)) = self.pending.remove(&entry.index) {
                let outcome = if term == entry.term {
                    Ok(())
                } else {
                    Err(Error::LeadershipLost)
                };
                let _ = reply.send(outcome);
            }
        }

        let applied = self.raft.applied_index();
        for read in ready.reads {
            if let Some((query, reply)) = self.reads.remove(&read.ctx) {
                self.reads_awaiting_apply.push((read.index, query, reply));
            }
        }
        let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.reads_awaiting_apply)
            .into_iter()
            .partition(|(index, _, _)| *index <= applied);
        self.reads_awaiting_apply = later;
        for (_, query, reply) in now {
            let _ = reply.send(Ok(self.query(query)));
        }
        for ctx in ready.aborted_reads {
            if let Some((_, reply)) = self.reads.remove(&ctx) {
                let _ = reply.send(Err(Error::LeadershipLost));
            }
        }

        let is_leader = self.raft.role() == Role::Leader;
        if self.was_leader && !is_leader {
            info!(
                id = self.raft.id(),
                "lost leadership; failing in-flight requests"
            );
            for (_, (_, reply)) in std::mem::take(&mut self.pending) {
                let _ = reply.send(Err(Error::LeadershipLost));
            }
            for (_, reply) in std::mem::take(&mut self.conf_queue) {
                let _ = reply.send(Err(Error::LeadershipLost));
            }
            for (_, (_, reply)) in std::mem::take(&mut self.reads) {
                let _ = reply.send(Err(Error::LeadershipLost));
            }
        }
        self.was_leader = is_leader;

        if applied >= self.raft.snapshot_index() + self.snapshot_threshold {
            self.raft.compact(applied, self.kv.snapshot())?;
        }

        let status = status_of(&self.raft, Some(&self.transport.addresses));
        self.status.send_if_modified(|current| {
            let changed = *current != status;
            if changed {
                *current = status;
            }
            changed
        });
        Ok(())
    }

    fn query(&self, query: Query) -> QueryResult {
        match query {
            Query::Get(key) => QueryResult::Value(self.kv.get(&key).map(<[u8]>::to_vec)),
            Query::Prefixes => QueryResult::Strings(self.kv.prefixes().to_vec()),
            Query::ListKeys(prefix) => QueryResult::Strings(self.kv.list_keys(&prefix)),
        }
    }

    fn notify(&mut self, event: &KvEvent) {
        let prefix = key_prefix(event.key());
        self.subscribers.retain(|(filter, events)| {
            if !prefix_matches(filter, prefix) {
                return !events.is_closed();
            }
            match events.try_send(event.clone()) {
                Ok(()) => true,
                // A subscriber that can't keep up is disconnected rather
                // than silently missing events.
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(%filter, "subscriber fell behind; closing its stream");
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        });
    }
}

// ----- transport -------------------------------------------------------------

/// Delivers Raft messages, one sender task (and ordered queue) per peer.
struct PeerTransport {
    advertise: String,
    addresses: HashMap<NodeId, String>,
    peers: HashMap<NodeId, (String, mpsc::Sender<Vec<u8>>)>,
}

impl PeerTransport {
    fn new(advertise: String) -> Self {
        Self {
            advertise,
            addresses: HashMap::new(),
            peers: HashMap::new(),
        }
    }

    fn learn(&mut self, id: NodeId, address: String) {
        if !address.is_empty() {
            self.addresses.insert(id, address);
        }
    }

    fn update(&mut self, membership: &Membership) {
        for (id, address) in membership.members() {
            if self.addresses.get(&id).map(String::as_str) != Some(address) {
                self.addresses.insert(id, address.to_string());
            }
        }
    }

    fn send(&mut self, envelope: Envelope) {
        let to = envelope.to;
        let Some(address) = self.addresses.get(&to) else {
            trace!(to, "no address for peer; dropping message");
            return;
        };
        let stale = self
            .peers
            .get(&to)
            .is_none_or(|(a, tx)| a != address || tx.is_closed());
        if stale {
            let (tx, rx) = mpsc::channel(PEER_QUEUE);
            tokio::spawn(peer_sender(address.clone(), self.advertise.clone(), rx));
            self.peers.insert(to, (address.clone(), tx));
        }
        if let Some((_, tx)) = self.peers.get(&to) {
            // A full queue means the peer is unreachable or slow; Raft
            // tolerates the loss and will retransmit.
            let _ = tx.try_send(envelope.encode());
        }
    }
}

async fn peer_sender(address: String, from_address: String, mut queue: mpsc::Receiver<Vec<u8>>) {
    let mut client = match lazy_channel(&address) {
        Ok(channel) => SkiffClient::new(channel),
        Err(e) => {
            warn!(%address, error = %e, "invalid peer address");
            return;
        }
    };
    while let Some(envelope) = queue.recv().await {
        let mut request = Request::new(RaftMessage {
            envelope,
            from_address: from_address.clone(),
        });
        request.set_timeout(RAFT_RPC_TIMEOUT);
        if let Err(status) = client.raft(request).await {
            trace!(%address, %status, "raft message not delivered");
            // Whatever queued up behind the failure is stale by now.
            while queue.try_recv().is_ok() {}
        }
    }
}

// ----- gRPC service ----------------------------------------------------------

struct Service {
    node: Skiff,
}

enum Route {
    Local,
    Forward(SkiffClient<Channel>),
}

fn to_status(error: Error) -> Status {
    match error {
        Error::NoLeader | Error::Shutdown => Status::unavailable(error.to_string()),
        Error::LeadershipLost => Status::aborted(error.to_string()),
        Error::Timeout => Status::deadline_exceeded(error.to_string()),
        Error::PeerNotFound(_) => Status::not_found(error.to_string()),
        Error::Raft(raft::Error::ConfChange(_)) => Status::invalid_argument(error.to_string()),
        Error::Rpc(status) => *status,
        other => Status::internal(other.to_string()),
    }
}

fn forwarded<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert(FORWARDED, MetadataValue::from_static("1"));
    request
}

impl Service {
    fn route(&self, metadata: &MetadataMap) -> Result<Route, Status> {
        if self.node.status().role == Role::Leader {
            return Ok(Route::Local);
        }
        if metadata.contains_key(FORWARDED) {
            return Err(Status::unavailable("not the leader"));
        }
        self.node
            .leader_client()
            .map(Route::Forward)
            .ok_or_else(|| Status::unavailable("no known leader"))
    }

    async fn read(&self, query: Query) -> Result<QueryResult, Status> {
        self.node
            .request(|reply| Command::Read { query, reply })
            .await
            .map_err(to_status)
    }

    async fn write(&self, command: KvCommand) -> Result<(), Status> {
        self.node
            .request(|reply| Command::Write { command, reply })
            .await
            .map_err(to_status)
    }

    async fn conf_change(&self, change: ConfChange) -> Result<(), Status> {
        self.node
            .request(|reply| Command::ConfChange { change, reply })
            .await
            .map_err(to_status)
    }
}

fn strings(result: QueryResult) -> Result<Vec<String>, Status> {
    match result {
        QueryResult::Strings(s) => Ok(s),
        QueryResult::Value(_) => Err(Status::internal("unexpected query result")),
    }
}

#[tonic::async_trait]
impl proto::skiff_server::Skiff for Service {
    type SubscribeStream = Pin<Box<dyn Stream<Item = Result<SubscribeReply, Status>> + Send>>;

    async fn raft(&self, request: Request<RaftMessage>) -> Result<Response<Empty>, Status> {
        let message = request.into_inner();
        let envelope = Envelope::decode(&message.envelope)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        self.node
            .inner
            .commands
            .send(Command::Raft {
                envelope,
                from_address: message.from_address,
            })
            .await
            .map_err(|_| Status::unavailable("node shut down"))?;
        Ok(Response::new(Empty {}))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.get(forwarded(request.into_inner())).await,
            Route::Local => match self.read(Query::Get(request.into_inner().key)).await? {
                QueryResult::Value(value) => Ok(Response::new(GetReply { value })),
                QueryResult::Strings(_) => Err(Status::internal("unexpected query result")),
            },
        }
    }

    async fn insert(
        &self,
        request: Request<InsertRequest>,
    ) -> Result<Response<InsertReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.insert(forwarded(request.into_inner())).await,
            Route::Local => {
                let InsertRequest { key, value } = request.into_inner();
                self.write(KvCommand::Insert { key, value }).await?;
                Ok(Response::new(InsertReply { success: true }))
            }
        }
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.delete(forwarded(request.into_inner())).await,
            Route::Local => {
                let key = request.into_inner().key;
                self.write(KvCommand::Delete { key }).await?;
                Ok(Response::new(DeleteReply { success: true }))
            }
        }
    }

    async fn get_prefixes(&self, request: Request<Empty>) -> Result<Response<PrefixReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.get_prefixes(forwarded(Empty {})).await,
            Route::Local => {
                let prefixes = strings(self.read(Query::Prefixes).await?)?;
                Ok(Response::new(PrefixReply { prefixes }))
            }
        }
    }

    async fn list_keys(
        &self,
        request: Request<ListKeysRequest>,
    ) -> Result<Response<ListKeysReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.list_keys(forwarded(request.into_inner())).await,
            Route::Local => {
                let prefix = request.into_inner().prefix;
                let keys = strings(self.read(Query::ListKeys(prefix)).await?)?;
                Ok(Response::new(ListKeysReply { keys }))
            }
        }
    }

    /// Served locally: events are emitted as this node applies entries, so a
    /// subscriber on a follower sees changes once the follower has them.
    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let prefix = request.into_inner().prefix;
        let (events, receiver) = mpsc::channel(SUBSCRIBER_QUEUE);
        self.node
            .inner
            .commands
            .send(Command::Subscribe { prefix, events })
            .await
            .map_err(|_| Status::unavailable("node shut down"))?;
        let stream = ReceiverStream::new(receiver).map(|event| {
            Ok(match event {
                KvEvent::Insert { key, value } => SubscribeReply {
                    key,
                    action: proto::Action::Insert as i32,
                    value: Some(value),
                },
                KvEvent::Delete { key } => SubscribeReply {
                    key,
                    action: proto::Action::Delete as i32,
                    value: None,
                },
            })
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn add_server(
        &self,
        request: Request<ServerRequest>,
    ) -> Result<Response<ServerReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => leader.add_server(forwarded(request.into_inner())).await,
            Route::Local => {
                let ServerRequest { id, address } = request.into_inner();
                if address.parse::<SocketAddr>().is_err() {
                    return Err(Status::invalid_argument(format!(
                        "invalid address {address:?}"
                    )));
                }
                self.conf_change(ConfChange::AddLearner {
                    id,
                    address,
                    auto_promote: true,
                })
                .await?;
                Ok(Response::new(ServerReply { success: true }))
            }
        }
    }

    async fn remove_server(
        &self,
        request: Request<ServerRequest>,
    ) -> Result<Response<ServerReply>, Status> {
        match self.route(request.metadata())? {
            Route::Forward(mut leader) => {
                leader.remove_server(forwarded(request.into_inner())).await
            }
            Route::Local => {
                self.conf_change(ConfChange::Remove(request.into_inner().id))
                    .await?;
                Ok(Response::new(ServerReply { success: true }))
            }
        }
    }
}
