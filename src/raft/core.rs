use std::collections::{BTreeMap, VecDeque};

use rand::{Rng, SeedableRng, rngs::StdRng};
use tracing::{debug, info, trace, warn};

use super::{
    storage::{Storage, StorageError},
    types::{
        ConfChange, ConfChangeError, Entry, EntryKind, Envelope, HardState, Index, Membership,
        Message, NodeId, Snapshot, SnapshotMeta, Term,
    },
};

/// Timing and batching knobs. Times are in ticks: the embedding application
/// decides how long a tick is by how often it calls [`Raft::tick`].
#[derive(Debug, Clone)]
pub struct Config {
    /// Leader sends heartbeats every this many ticks.
    pub heartbeat_ticks: u32,
    /// Base election timeout. Each node draws its actual timeout uniformly
    /// from `election_ticks..2 * election_ticks`. A leader steps down if it
    /// hasn't heard from a quorum within `election_ticks`.
    pub election_ticks: u32,
    /// Upper bound on entries carried by one AppendEntries message.
    pub max_entries_per_message: usize,
    /// How long the leader waits for a snapshot it sent to be answered
    /// before sending a fresh one. Transports that know a transfer's outcome
    /// should report it with [`Raft::report_snapshot`] instead of relying on
    /// this; it must comfortably exceed the time to transfer a snapshot.
    pub snapshot_timeout_ticks: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            heartbeat_ticks: 3,
            election_ticks: 10,
            max_entries_per_message: 256,
            snapshot_timeout_ticks: 100,
        }
    }
}

impl Config {
    fn validate(&self) -> Result<(), Error> {
        if self.heartbeat_ticks == 0 {
            return Err(Error::Config("heartbeat_ticks must be at least 1"));
        }
        if self.election_ticks <= self.heartbeat_ticks {
            return Err(Error::Config("election_ticks must exceed heartbeat_ticks"));
        }
        if self.max_entries_per_message == 0 {
            return Err(Error::Config("max_entries_per_message must be at least 1"));
        }
        if self.snapshot_timeout_ticks <= self.election_ticks {
            return Err(Error::Config(
                "snapshot_timeout_ticks must exceed election_ticks",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    /// Running a pre-vote: asking whether an election could succeed before
    /// disturbing anyone's term.
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("invalid config: {0}")]
    Config(&'static str),
    #[error("not the leader")]
    NotLeader { leader: Option<NodeId> },
    #[error("a membership change is already in progress")]
    ConfChangeInProgress,
    #[error("the leader has not yet committed an entry in its term")]
    LeaderNotReady,
    #[error(transparent)]
    ConfChange(#[from] ConfChangeError),
    #[error("storage is already initialized")]
    AlreadyInitialized,
    #[error("cannot compact to {index}: only {applied} has been applied")]
    CompactBeyondApplied { index: Index, applied: Index },
    #[error("raft state is inconsistent: {0}")]
    Corrupt(String),
}

/// A read-index read that is safe to serve once the state machine has
/// applied `index`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadState {
    pub ctx: u64,
    pub index: Index,
}

/// Everything the core wants done since the last [`Raft::take_ready`].
///
/// By the time this is returned, every write it depends on has been synced
/// to storage. Apply in order: restore `snapshot` (if any), apply
/// `committed`, then serve `reads` whose index has been applied. `messages`
/// may be sent in any order and may be lost.
#[derive(Debug, Default)]
pub struct Ready {
    pub messages: Vec<Envelope>,
    pub snapshot: Option<Snapshot>,
    pub committed: Vec<Entry>,
    pub reads: Vec<ReadState>,
    /// Reads that will never complete here because this node stopped being
    /// leader. The caller should retry them elsewhere.
    pub aborted_reads: Vec<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProgressState {
    /// Unknown match point: one AppendEntries in flight at a time.
    Probe,
    /// Known match point: send optimistically.
    Replicate,
    /// A snapshot is in flight.
    Snapshot,
}

#[derive(Debug, Clone)]
struct Progress {
    matched: Index,
    next: Index,
    state: ProgressState,
    probe_sent: bool,
    /// Highest heartbeat sequence this peer has answered in the current term.
    acked_seq: u64,
    /// Answered anything since the last check-quorum.
    recent_active: bool,
    /// Snapshot state: index of the snapshot in flight, and ticks since it
    /// was sent.
    pending_snapshot: Index,
    snapshot_elapsed: u32,
}

impl Progress {
    fn new(next: Index) -> Self {
        Self {
            matched: 0,
            next,
            state: ProgressState::Probe,
            probe_sent: false,
            acked_seq: 0,
            recent_active: true,
            pending_snapshot: 0,
            snapshot_elapsed: 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct PendingRead {
    ctx: u64,
    index: Index,
    seq: u64,
}

enum VoteResult {
    Won,
    Lost,
    Pending,
}

/// A sans-IO Raft node.
///
/// The core performs no network I/O and reads no clock. The caller feeds it
/// time ([`tick`](Raft::tick)), messages ([`step`](Raft::step)) and requests
/// ([`propose`](Raft::propose), [`propose_conf_change`](Raft::propose_conf_change),
/// [`read_index`](Raft::read_index)), then collects the results with
/// [`take_ready`](Raft::take_ready). Storage writes happen synchronously in
/// those calls; `take_ready` syncs them before releasing anything that depends
/// on them. Randomness comes from a caller-supplied seed, so a run is fully
/// reproducible.
///
/// Implemented: leader election with pre-vote and check-quorum leases,
/// log replication with conflict hints, single-server membership changes with
/// learners and automatic promotion, snapshots and log compaction, and
/// read-index linearizable reads.
pub struct Raft<S: Storage> {
    id: NodeId,
    config: Config,
    store: S,
    rng: StdRng,

    role: Role,
    term: Term,
    voted_for: Option<NodeId>,
    leader: Option<NodeId>,

    commit: Index,
    /// Highest index handed to the application through `take_ready`.
    applied: Index,
    last_index: Index,
    last_term: Term,
    snapshot_index: Index,
    /// Membership history still reachable: the snapshot's, then every config
    /// entry in the log, ascending. Never empty. The last one is in effect.
    configs: Vec<(Index, Membership)>,

    election_elapsed: u32,
    randomized_election_timeout: u32,
    heartbeat_elapsed: u32,

    votes: BTreeMap<NodeId, bool>,
    progress: BTreeMap<NodeId, Progress>,

    seq: u64,
    pending_reads: VecDeque<PendingRead>,
    /// Reads received before this leader committed an entry in its term.
    deferred_reads: Vec<u64>,

    messages: Vec<Envelope>,
    must_sync: bool,
    restore: Option<Snapshot>,
    ready_reads: Vec<ReadState>,
    aborted_reads: Vec<u64>,
}

impl<S: Storage> std::fmt::Debug for Raft<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Raft")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("term", &self.term)
            .field("leader", &self.leader)
            .field("commit", &self.commit)
            .field("last_index", &self.last_index)
            .field("snapshot_index", &self.snapshot_index)
            .field("progress", &self.progress)
            .finish_non_exhaustive()
    }
}

impl<S: Storage> Raft<S> {
    /// Load a node from `store`. A fresh store yields a node with no
    /// membership; call [`bootstrap`](Raft::bootstrap) on exactly one node of
    /// a new cluster (or the same membership on all of its initial members),
    /// or let a leader add it.
    pub fn new(id: NodeId, config: Config, store: S, seed: u64) -> Result<Self, Error> {
        if id == 0 {
            return Err(Error::Config("node id 0 is reserved"));
        }
        config.validate()?;

        let HardState { term, voted_for } = store.hard_state()?;
        let meta = store.snapshot_meta()?;
        let last_index = store.last_index()?;
        let last_term = store
            .term(last_index)?
            .ok_or_else(|| Error::Corrupt(format!("no term for last index {last_index}")))?;

        let mut configs = vec![(meta.index, meta.membership.clone())];
        let mut lo = meta.index + 1;
        while lo <= last_index {
            let batch = store.entries(lo, last_index, 1024)?;
            let Some(last) = batch.last() else {
                return Err(Error::Corrupt(format!("log has a hole at {lo}")));
            };
            lo = last.index + 1;
            for entry in batch {
                if let EntryKind::Config(m) = entry.kind {
                    configs.push((entry.index, m));
                }
            }
        }

        let mut raft = Self {
            id,
            config,
            store,
            rng: StdRng::seed_from_u64(seed),
            role: Role::Follower,
            term,
            voted_for,
            leader: None,
            commit: meta.index,
            applied: meta.index,
            last_index,
            last_term,
            snapshot_index: meta.index,
            configs,
            election_elapsed: 0,
            randomized_election_timeout: 0,
            heartbeat_elapsed: 0,
            votes: BTreeMap::new(),
            progress: BTreeMap::new(),
            seq: 0,
            pending_reads: VecDeque::new(),
            deferred_reads: Vec::new(),
            messages: Vec::new(),
            must_sync: false,
            restore: None,
            ready_reads: Vec::new(),
            aborted_reads: Vec::new(),
        };
        raft.reset_election_timer();
        Ok(raft)
    }

    /// Initialize an empty store with `membership` as the first log entry.
    pub fn bootstrap(&mut self, membership: Membership) -> Result<(), Error> {
        if self.last_index != 0 || self.term != 0 || self.snapshot_index != 0 {
            return Err(Error::AlreadyInitialized);
        }
        if membership.voters.is_empty() {
            return Err(Error::Config("bootstrap membership has no voters"));
        }
        self.store_append(vec![Entry {
            index: 1,
            term: 0,
            kind: EntryKind::Config(membership),
        }])
    }

    // ----- accessors ---------------------------------------------------------

    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> Term {
        self.term
    }
    /// The leader of the current term, if known.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn commit_index(&self) -> Index {
        self.commit
    }
    /// Highest index handed out through [`take_ready`](Raft::take_ready).
    pub fn applied_index(&self) -> Index {
        self.applied
    }
    pub fn last_index(&self) -> Index {
        self.last_index
    }
    pub fn snapshot_index(&self) -> Index {
        self.snapshot_index
    }
    /// The membership in effect: the latest one in the log, committed or not.
    pub fn membership(&self) -> &Membership {
        // `configs` is never empty: `new` seeds it and every mutation keeps
        // the snapshot's entry.
        &self.configs[self.configs.len() - 1].1
    }
    /// Whether a membership change is appended but not yet committed.
    pub fn has_pending_conf_change(&self) -> bool {
        self.configs[self.configs.len() - 1].0 > self.commit
    }
    pub fn store(&self) -> &S {
        &self.store
    }
    pub fn into_store(self) -> S {
        self.store
    }

    // ----- inputs ------------------------------------------------------------

    /// Advance logical time by one tick.
    pub fn tick(&mut self) -> Result<(), Error> {
        self.election_elapsed = self.election_elapsed.saturating_add(1);
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.election_elapsed >= self.config.election_ticks {
                self.election_elapsed = 0;
                if !self.check_quorum() {
                    info!(
                        id = self.id,
                        term = self.term,
                        "lost contact with quorum, stepping down"
                    );
                    return self.become_follower(self.term, None);
                }
            }
            let timeout = self.config.snapshot_timeout_ticks;
            for p in self.progress.values_mut() {
                if p.state == ProgressState::Snapshot {
                    p.snapshot_elapsed += 1;
                    if p.snapshot_elapsed >= timeout {
                        // Never answered and never reported: try again.
                        p.state = ProgressState::Probe;
                        p.probe_sent = false;
                    }
                }
            }
            if self.heartbeat_elapsed >= self.config.heartbeat_ticks {
                self.heartbeat_elapsed = 0;
                self.broadcast_append(true)?;
            }
        } else if self.election_elapsed >= self.randomized_election_timeout
            && self.membership().is_voter(self.id)
        {
            self.start_pre_vote()?;
        }
        Ok(())
    }

    /// Handle a message from `from`.
    pub fn step(&mut self, from: NodeId, msg: Message) -> Result<(), Error> {
        if from == self.id || from == 0 {
            return Ok(());
        }
        let msg_term = msg.term();
        if msg_term > self.term {
            match &msg {
                // Pre-votes carry a speculative term; nobody adopts it.
                Message::PreVote { .. } | Message::PreVoteResponse { granted: true, .. } => {}
                // A node that has heard from a live leader recently ignores
                // vote requests outright, so a partitioned or removed node
                // can't depose a healthy leader by inflating its term.
                Message::RequestVote { .. } if self.in_lease() => {
                    debug!(
                        id = self.id,
                        from, "ignoring vote request inside leader lease"
                    );
                    return Ok(());
                }
                Message::AppendEntries { .. } | Message::InstallSnapshot { .. } => {
                    self.become_follower(msg_term, Some(from))?
                }
                _ => self.become_follower(msg_term, None)?,
            }
        } else if msg_term < self.term {
            // Answer stale requests with our term so a stale leader or
            // candidate learns it is behind. Stale responses are dropped.
            let term = self.term;
            match msg {
                Message::AppendEntries {
                    prev_log_index,
                    seq,
                    ..
                } => self.send(
                    from,
                    Message::AppendEntriesResponse {
                        term,
                        success: false,
                        index: 0,
                        prev_log_index,
                        seq,
                    },
                ),
                Message::InstallSnapshot { seq, .. } => self.send(
                    from,
                    Message::InstallSnapshotResponse {
                        term,
                        index: 0,
                        seq,
                    },
                ),
                Message::PreVote { .. } => self.send(
                    from,
                    Message::PreVoteResponse {
                        term,
                        granted: false,
                    },
                ),
                Message::RequestVote { .. } => self.send(
                    from,
                    Message::RequestVoteResponse {
                        term,
                        granted: false,
                    },
                ),
                _ => {}
            }
            return Ok(());
        }

        match msg {
            Message::PreVote {
                term,
                last_log_index,
                last_log_term,
            } => {
                let granted = term > self.term
                    && !self.in_lease()
                    && self.log_up_to_date(last_log_index, last_log_term);
                trace!(id = self.id, from, granted, "pre-vote");
                let term = if granted { term } else { self.term };
                self.send(from, Message::PreVoteResponse { term, granted });
            }
            Message::PreVoteResponse { term, granted } => {
                let current = (granted && term == self.term + 1) || (!granted && term == self.term);
                if self.role == Role::PreCandidate && current {
                    self.record_vote(from, granted)?;
                }
            }
            Message::RequestVote {
                last_log_index,
                last_log_term,
                ..
            } => {
                let can_vote = self.voted_for == Some(from)
                    || (self.voted_for.is_none() && self.leader.is_none());
                let granted = can_vote && self.log_up_to_date(last_log_index, last_log_term);
                if granted {
                    if self.voted_for != Some(from) {
                        self.set_hard_state(self.term, Some(from))?;
                    }
                    self.election_elapsed = 0;
                }
                debug!(
                    id = self.id,
                    from,
                    term = self.term,
                    granted,
                    "vote request"
                );
                let term = self.term;
                self.send(from, Message::RequestVoteResponse { term, granted });
            }
            Message::RequestVoteResponse { granted, .. } => {
                if self.role == Role::Candidate {
                    self.record_vote(from, granted)?;
                }
            }
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                seq,
                ..
            } => {
                if self.role == Role::Leader {
                    // Election safety makes this impossible; refuse rather
                    // than corrupt the log if it ever happens.
                    warn!(
                        id = self.id,
                        from,
                        term = self.term,
                        "second leader in term"
                    );
                    return Ok(());
                }
                if self.role != Role::Follower || self.leader != Some(from) {
                    self.become_follower(self.term, Some(from))?;
                }
                self.election_elapsed = 0;
                self.handle_append(
                    from,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    seq,
                )?;
            }
            Message::AppendEntriesResponse {
                success,
                index,
                prev_log_index,
                seq,
                ..
            } => {
                if self.role == Role::Leader {
                    self.handle_append_response(from, success, index, prev_log_index, seq)?;
                }
            }
            Message::InstallSnapshot { snapshot, seq, .. } => {
                if self.role == Role::Leader {
                    warn!(
                        id = self.id,
                        from,
                        term = self.term,
                        "second leader in term"
                    );
                    return Ok(());
                }
                if self.role != Role::Follower || self.leader != Some(from) {
                    self.become_follower(self.term, Some(from))?;
                }
                self.election_elapsed = 0;
                self.handle_snapshot(from, snapshot, seq)?;
            }
            Message::InstallSnapshotResponse { index, seq, .. } => {
                if self.role == Role::Leader {
                    self.handle_snapshot_response(from, index, seq)?;
                }
            }
        }
        Ok(())
    }

    /// Append application data. Returns the entry's index and term; it has
    /// been applied iff a later [`Ready::committed`] carries an entry with
    /// that index *and* term.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<(Index, Term), Error> {
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader: self.leader,
            });
        }
        let at = self.append_local(EntryKind::Normal(data))?;
        self.broadcast_append(false)?;
        Ok(at)
    }

    /// Propose a membership change. `Ok(None)` means it is already in effect.
    /// Only one change may be uncommitted at a time.
    pub fn propose_conf_change(
        &mut self,
        change: ConfChange,
    ) -> Result<Option<(Index, Term)>, Error> {
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader: self.leader,
            });
        }
        if self.has_pending_conf_change() {
            return Err(Error::ConfChangeInProgress);
        }
        // A leader must commit an entry of its own term before changing
        // membership, or an uncommitted change from an earlier term could be
        // overwritten while this one commits under a different majority.
        if self.term_at(self.commit)? != Some(self.term) {
            return Err(Error::LeaderNotReady);
        }
        let Some(next) = self.membership().apply(&change)? else {
            return Ok(None);
        };
        info!(id = self.id, ?change, "proposing membership change");
        for (id, _) in next.members() {
            if id != self.id && !self.progress.contains_key(&id) {
                self.progress.insert(id, Progress::new(self.last_index + 1));
            }
        }
        // A removed node keeps receiving the log until its removal commits,
        // so it learns it was removed and stops campaigning.
        let current = self.membership().clone();
        self.progress
            .retain(|id, _| next.contains(*id) || current.contains(*id));
        let at = self.append_local(EntryKind::Config(next))?;
        self.broadcast_append(false)?;
        Ok(Some(at))
    }

    /// Start a linearizable read. When the leader has confirmed it still
    /// holds a quorum, `ctx` comes back in [`Ready::reads`] with the index the
    /// state machine must reach before the read is served.
    pub fn read_index(&mut self, ctx: u64) -> Result<(), Error> {
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader: self.leader,
            });
        }
        if self.term_at(self.commit)? != Some(self.term) {
            self.deferred_reads.push(ctx);
            return Ok(());
        }
        self.seq += 1;
        self.pending_reads.push_back(PendingRead {
            ctx,
            index: self.commit,
            seq: self.seq,
        });
        self.advance_reads();
        if !self.pending_reads.is_empty() {
            self.broadcast_append(true)?;
        }
        Ok(())
    }

    /// Replace the log up to `index` with a snapshot of the state machine as
    /// of `index`. `index` must already have been applied.
    pub fn compact(&mut self, index: Index, data: Vec<u8>) -> Result<(), Error> {
        if index <= self.snapshot_index {
            return Ok(());
        }
        if index > self.applied {
            return Err(Error::CompactBeyondApplied {
                index,
                applied: self.applied,
            });
        }
        let term = self
            .term_at(index)?
            .ok_or_else(|| Error::Corrupt(format!("no term for applied index {index}")))?;
        let membership = self.config_at(index).clone();
        self.store.compact(Snapshot {
            meta: SnapshotMeta {
                index,
                term,
                membership: membership.clone(),
            },
            data,
        })?;
        self.snapshot_index = index;
        self.configs.retain(|(i, _)| *i > index);
        self.configs.insert(0, (index, membership));
        self.must_sync = true;
        debug!(id = self.id, index, "compacted log");
        Ok(())
    }

    /// Report the outcome of sending a snapshot to `peer`, for transports
    /// that know it. `delivered: false` (the transfer failed or was
    /// abandoned) makes the leader send a fresh snapshot instead of waiting
    /// for [`Config::snapshot_timeout_ticks`]. `delivered: true` keeps waiting
    /// for the peer's answer.
    pub fn report_snapshot(&mut self, peer: NodeId, delivered: bool) {
        if let Some(pr) = self.progress.get_mut(&peer)
            && pr.state == ProgressState::Snapshot
            && !delivered
        {
            debug!(id = self.id, peer, "snapshot transfer failed");
            pr.state = ProgressState::Probe;
            pr.probe_sent = false;
        }
    }

    /// Sync pending writes and collect outputs.
    pub fn take_ready(&mut self) -> Result<Ready, Error> {
        if self.must_sync {
            self.store.sync()?;
            self.must_sync = false;
        }
        let snapshot = self.restore.take();
        let mut committed = Vec::new();
        let mut lo = self.applied + 1;
        while lo <= self.commit {
            let batch = self.store.entries(lo, self.commit, usize::MAX)?;
            let Some(last) = batch.last() else {
                return Err(Error::Corrupt(format!("committed entry {lo} is missing")));
            };
            lo = last.index + 1;
            committed.extend(batch);
        }
        self.applied = self.commit;
        Ok(Ready {
            messages: std::mem::take(&mut self.messages),
            snapshot,
            committed,
            reads: std::mem::take(&mut self.ready_reads),
            aborted_reads: std::mem::take(&mut self.aborted_reads),
        })
    }

    // ----- elections ---------------------------------------------------------

    fn in_lease(&self) -> bool {
        self.leader.is_some() && self.election_elapsed < self.config.election_ticks
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        let base = self.config.election_ticks;
        self.randomized_election_timeout = self.rng.gen_range(base..2 * base);
    }

    fn log_up_to_date(&self, last_log_index: Index, last_log_term: Term) -> bool {
        last_log_term > self.last_term
            || (last_log_term == self.last_term && last_log_index >= self.last_index)
    }

    fn start_pre_vote(&mut self) -> Result<(), Error> {
        debug!(id = self.id, term = self.term, "starting pre-vote");
        self.role = Role::PreCandidate;
        self.leader = None;
        self.reset_election_timer();
        self.votes.clear();
        self.votes.insert(self.id, true);
        if let VoteResult::Won = self.tally() {
            return self.start_election();
        }
        let msg = Message::PreVote {
            term: self.term + 1,
            last_log_index: self.last_index,
            last_log_term: self.last_term,
        };
        self.send_to_voters(msg);
        Ok(())
    }

    fn start_election(&mut self) -> Result<(), Error> {
        self.role = Role::Candidate;
        self.leader = None;
        self.reset_election_timer();
        // Persisted (and synced in take_ready) before any RequestVote leaves.
        self.set_hard_state(self.term + 1, Some(self.id))?;
        info!(id = self.id, term = self.term, "starting election");
        self.votes.clear();
        self.votes.insert(self.id, true);
        if let VoteResult::Won = self.tally() {
            return self.become_leader();
        }
        let msg = Message::RequestVote {
            term: self.term,
            last_log_index: self.last_index,
            last_log_term: self.last_term,
        };
        self.send_to_voters(msg);
        Ok(())
    }

    fn record_vote(&mut self, from: NodeId, granted: bool) -> Result<(), Error> {
        if !self.membership().is_voter(from) {
            return Ok(());
        }
        self.votes.insert(from, granted);
        match self.tally() {
            VoteResult::Won if self.role == Role::PreCandidate => self.start_election(),
            VoteResult::Won => self.become_leader(),
            VoteResult::Lost => self.become_follower(self.term, None),
            VoteResult::Pending => Ok(()),
        }
    }

    fn tally(&self) -> VoteResult {
        let m = self.membership();
        let (mut granted, mut rejected) = (0, 0);
        for (id, vote) in &self.votes {
            if m.is_voter(*id) {
                if *vote {
                    granted += 1;
                } else {
                    rejected += 1;
                }
            }
        }
        if granted >= m.quorum() {
            VoteResult::Won
        } else if rejected > m.voters.len() - m.quorum() {
            VoteResult::Lost
        } else {
            VoteResult::Pending
        }
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) -> Result<(), Error> {
        if term > self.term {
            self.set_hard_state(term, None)?;
        }
        if self.role == Role::Leader {
            self.aborted_reads
                .extend(self.pending_reads.drain(..).map(|r| r.ctx));
            self.aborted_reads.append(&mut self.deferred_reads);
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.reset_election_timer();
        self.votes.clear();
        self.progress.clear();
        Ok(())
    }

    fn become_leader(&mut self) -> Result<(), Error> {
        info!(id = self.id, term = self.term, "became leader");
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.votes.clear();
        let next = self.last_index + 1;
        let peers: Vec<NodeId> = self
            .membership()
            .members()
            .map(|(id, _)| id)
            .filter(|id| *id != self.id)
            .collect();
        self.progress = peers
            .into_iter()
            .map(|id| (id, Progress::new(next)))
            .collect();
        self.append_local(EntryKind::Noop)?;
        self.broadcast_append(false)
    }

    /// Leader: did a quorum of voters answer since the last check? Resets the
    /// activity flags for the next period.
    fn check_quorum(&mut self) -> bool {
        let active = {
            let m = self.membership();
            m.voters
                .keys()
                .filter(|v| **v == self.id || self.progress.get(v).is_some_and(|p| p.recent_active))
                .count()
                >= m.quorum()
        };
        for p in self.progress.values_mut() {
            p.recent_active = false;
        }
        active
    }

    // ----- replication -------------------------------------------------------

    fn append_local(&mut self, kind: EntryKind) -> Result<(Index, Term), Error> {
        let at = (self.last_index + 1, self.term);
        self.store_append(vec![Entry {
            index: at.0,
            term: at.1,
            kind,
        }])?;
        self.maybe_commit()?;
        Ok(at)
    }

    fn broadcast_append(&mut self, heartbeat: bool) -> Result<(), Error> {
        let peers: Vec<NodeId> = self.progress.keys().copied().collect();
        for peer in peers {
            self.send_append(peer, heartbeat)?;
        }
        Ok(())
    }

    fn send_append(&mut self, to: NodeId, heartbeat: bool) -> Result<(), Error> {
        let Some(pr) = self.progress.get(&to) else {
            return Ok(());
        };
        match pr.state {
            // A snapshot is in flight: no entries, but keep heartbeating so
            // the peer counts toward check-quorum, keeps its election timer
            // quiet and acks read-index rounds. `prev_log_index` 0 always
            // matches and `leader_commit` 0 moves nothing, so this can't
            // truncate or commit anything on the peer.
            ProgressState::Snapshot if heartbeat => {
                let msg = Message::AppendEntries {
                    term: self.term,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: Vec::new(),
                    leader_commit: 0,
                    seq: self.seq,
                };
                self.send(to, msg);
                return Ok(());
            }
            ProgressState::Snapshot => return Ok(()),
            ProgressState::Probe if pr.probe_sent && !heartbeat => return Ok(()),
            _ => {}
        }
        let next = pr.next.clamp(1, self.last_index + 1);
        let prev = next - 1;
        if prev < self.snapshot_index {
            return self.send_snapshot(to);
        }
        let Some(prev_term) = self.term_at(prev)? else {
            return self.send_snapshot(to);
        };
        let entries = if next <= self.last_index {
            self.store
                .entries(next, self.last_index, self.config.max_entries_per_message)?
        } else {
            Vec::new()
        };
        if let Some(pr) = self.progress.get_mut(&to) {
            match pr.state {
                ProgressState::Replicate => {
                    if let Some(last) = entries.last() {
                        pr.next = last.index + 1;
                    }
                }
                ProgressState::Probe => pr.probe_sent = true,
                ProgressState::Snapshot => {}
            }
        }
        let msg = Message::AppendEntries {
            term: self.term,
            prev_log_index: prev,
            prev_log_term: prev_term,
            entries,
            leader_commit: self.commit,
            seq: self.seq,
        };
        self.send(to, msg);
        Ok(())
    }

    fn send_snapshot(&mut self, to: NodeId) -> Result<(), Error> {
        let Some(snapshot) = self.store.snapshot()? else {
            return Err(Error::Corrupt(format!(
                "peer {to} needs entries before {} but there is no snapshot",
                self.snapshot_index
            )));
        };
        if let Some(pr) = self.progress.get_mut(&to) {
            pr.state = ProgressState::Snapshot;
            pr.next = snapshot.meta.index + 1;
            pr.probe_sent = false;
            pr.pending_snapshot = snapshot.meta.index;
            pr.snapshot_elapsed = 0;
        }
        debug!(
            id = self.id,
            to,
            index = snapshot.meta.index,
            "sending snapshot"
        );
        let msg = Message::InstallSnapshot {
            term: self.term,
            snapshot,
            seq: self.seq,
        };
        self.send(to, msg);
        Ok(())
    }

    fn handle_append(
        &mut self,
        leader: NodeId,
        prev_log_index: Index,
        prev_log_term: Term,
        mut entries: Vec<Entry>,
        leader_commit: Index,
        seq: u64,
    ) -> Result<(), Error> {
        let contiguous = entries
            .iter()
            .enumerate()
            .all(|(i, e)| e.index == prev_log_index + 1 + i as Index);
        if !contiguous {
            warn!(
                id = self.id,
                leader, "dropping non-contiguous AppendEntries"
            );
            return Ok(());
        }
        let term = self.term;
        let claimed_last = prev_log_index + entries.len() as Index;

        let prev = prev_log_index;
        if prev < self.commit {
            // Everything up to our commit index is committed, so it matches
            // the leader's log; skip it instead of checking terms we may have
            // compacted away.
            let skip = (self.commit - prev).min(entries.len() as Index) as usize;
            entries.drain(..skip);
        } else if self.term_at(prev)? != Some(prev_log_term) {
            let hint = if prev > self.last_index {
                self.last_index
            } else {
                // Skip back over the whole conflicting term in one round trip.
                let conflict_term = self.term_at(prev)?;
                let mut hint = prev - 1;
                while hint > self.commit && self.term_at(hint)? == conflict_term {
                    hint -= 1;
                }
                hint
            };
            trace!(id = self.id, prev, hint, "rejecting AppendEntries");
            self.send(
                leader,
                Message::AppendEntriesResponse {
                    term,
                    success: false,
                    index: hint,
                    prev_log_index,
                    seq,
                },
            );
            return Ok(());
        }

        let mut first_new = None;
        for (i, e) in entries.iter().enumerate() {
            if e.index > self.last_index || self.term_at(e.index)? != Some(e.term) {
                first_new = Some(i);
                break;
            }
        }
        if let Some(i) = first_new {
            let fresh = entries.split_off(i);
            if fresh[0].index <= self.commit {
                return Err(Error::Corrupt(format!(
                    "leader {leader} tried to overwrite committed entry {}",
                    fresh[0].index
                )));
            }
            self.store_append(fresh)?;
        }

        // Our log now matches the leader's through `matched`. Raft's rule is
        // min(leader_commit, index of last new entry): never past what this
        // message verified, even if stale entries follow it in our log.
        let matched = claimed_last.max(self.commit);
        let new_commit = leader_commit.min(matched);
        if new_commit > self.commit {
            self.commit = new_commit;
        }
        self.send(
            leader,
            Message::AppendEntriesResponse {
                term,
                success: true,
                index: matched,
                prev_log_index,
                seq,
            },
        );
        Ok(())
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        success: bool,
        index: Index,
        prev_log_index: Index,
        seq: u64,
    ) -> Result<(), Error> {
        let Some(pr) = self.progress.get_mut(&from) else {
            return Ok(());
        };
        pr.recent_active = true;
        pr.acked_seq = pr.acked_seq.max(seq);

        if success && pr.state == ProgressState::Snapshot && index < pr.pending_snapshot {
            // A heartbeat answer while the snapshot is still in flight.
            pr.matched = pr.matched.max(index);
            self.advance_reads();
            return Ok(());
        }
        if success {
            pr.matched = pr.matched.max(index);
            pr.next = pr.next.max(index + 1);
            pr.state = ProgressState::Replicate;
            pr.probe_sent = false;
            self.advance_reads();
            if self.maybe_commit()? {
                self.broadcast_append(false)?;
            }
            self.maybe_promote()?;
            let behind = self
                .progress
                .get(&from)
                .is_some_and(|pr| pr.next <= self.last_index);
            if self.role == Role::Leader && behind {
                self.send_append(from, false)?;
            }
        } else {
            let stale = pr.state == ProgressState::Snapshot || prev_log_index < pr.matched;
            if !stale {
                pr.next = prev_log_index.min(index + 1).max(pr.matched + 1);
                pr.state = ProgressState::Probe;
                pr.probe_sent = false;
            }
            self.advance_reads();
            if !stale {
                self.send_append(from, false)?;
            }
        }
        Ok(())
    }

    fn handle_snapshot(
        &mut self,
        leader: NodeId,
        snapshot: Snapshot,
        seq: u64,
    ) -> Result<(), Error> {
        let term = self.term;
        let meta = snapshot.meta.clone();
        if meta.index <= self.commit {
            let index = self.commit;
            self.send(
                leader,
                Message::InstallSnapshotResponse { term, index, seq },
            );
            return Ok(());
        }
        if self.term_at(meta.index)? == Some(meta.term) {
            // Our log already contains the snapshot's last entry, so whatever
            // follows it matches the leader too and may already have been
            // acknowledged. Keep that suffix; discarding it would move this
            // node's match point backwards under the leader's feet.
            debug!(
                id = self.id,
                index = meta.index,
                "installing snapshot, keeping log suffix"
            );
            self.store.compact(snapshot.clone())?;
            self.configs.retain(|(i, _)| *i > meta.index);
            self.configs.insert(0, (meta.index, meta.membership));
        } else {
            info!(id = self.id, index = meta.index, "installing snapshot");
            self.store.install_snapshot(snapshot.clone())?;
            self.last_index = meta.index;
            self.last_term = meta.term;
            self.configs = vec![(meta.index, meta.membership)];
        }
        self.snapshot_index = meta.index;
        self.commit = meta.index;
        self.applied = meta.index;
        self.restore = Some(snapshot);
        self.must_sync = true;
        self.send(
            leader,
            Message::InstallSnapshotResponse {
                term,
                index: meta.index,
                seq,
            },
        );
        Ok(())
    }

    fn handle_snapshot_response(
        &mut self,
        from: NodeId,
        index: Index,
        seq: u64,
    ) -> Result<(), Error> {
        let Some(pr) = self.progress.get_mut(&from) else {
            return Ok(());
        };
        pr.recent_active = true;
        pr.acked_seq = pr.acked_seq.max(seq);
        if pr.state == ProgressState::Snapshot || index > pr.matched {
            pr.matched = pr.matched.max(index);
            pr.next = pr.matched + 1;
            pr.state = ProgressState::Probe;
            pr.probe_sent = false;
        }
        self.advance_reads();
        if self.maybe_commit()? {
            self.broadcast_append(false)?;
        }
        self.maybe_promote()?;
        if self.role == Role::Leader {
            self.send_append(from, false)?;
        }
        Ok(())
    }

    /// Leader: advance the commit index to the highest entry of the current
    /// term stored on a quorum of voters.
    fn maybe_commit(&mut self) -> Result<bool, Error> {
        if self.role != Role::Leader {
            return Ok(false);
        }
        let candidate = {
            let m = self.membership();
            if m.voters.is_empty() {
                return Ok(false);
            }
            let mut matched: Vec<Index> = m
                .voters
                .keys()
                .map(|v| {
                    if *v == self.id {
                        self.last_index
                    } else {
                        self.progress.get(v).map_or(0, |p| p.matched)
                    }
                })
                .collect();
            matched.sort_unstable_by(|a, b| b.cmp(a));
            matched[m.quorum() - 1]
        };
        if candidate > self.commit && self.term_at(candidate)? == Some(self.term) {
            self.commit = candidate;
            self.after_commit_advanced()?;
            return Ok(true);
        }
        Ok(false)
    }

    fn after_commit_advanced(&mut self) -> Result<(), Error> {
        if self.role != Role::Leader {
            return Ok(());
        }
        if !self.has_pending_conf_change() {
            let m = self.membership().clone();
            self.progress.retain(|id, _| m.contains(*id));
            if !m.is_voter(self.id) {
                info!(id = self.id, "removed from the voters, stepping down");
                return self.become_follower(self.term, None);
            }
        }
        if !self.deferred_reads.is_empty() && self.term_at(self.commit)? == Some(self.term) {
            self.seq += 1;
            let (index, seq) = (self.commit, self.seq);
            for ctx in std::mem::take(&mut self.deferred_reads) {
                self.pending_reads
                    .push_back(PendingRead { ctx, index, seq });
            }
            self.advance_reads();
            if !self.pending_reads.is_empty() {
                self.broadcast_append(true)?;
            }
        }
        self.maybe_promote()
    }

    /// Leader: promote one caught-up auto-promote learner, if no other
    /// membership change is in flight.
    fn maybe_promote(&mut self) -> Result<(), Error> {
        if self.role != Role::Leader || self.has_pending_conf_change() {
            return Ok(());
        }
        let candidate = self
            .membership()
            .auto_promote
            .iter()
            .find(|id| {
                self.progress
                    .get(id)
                    .is_some_and(|p| p.matched >= self.commit)
            })
            .copied();
        let Some(id) = candidate else {
            return Ok(());
        };
        match self.propose_conf_change(ConfChange::Promote(id)) {
            Ok(_) | Err(Error::LeaderNotReady) | Err(Error::ConfChangeInProgress) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Leader: release reads whose heartbeat round a quorum has answered.
    fn advance_reads(&mut self) {
        loop {
            let ready = {
                let Some(read) = self.pending_reads.front() else {
                    return;
                };
                let m = self.membership();
                let acks = m
                    .voters
                    .keys()
                    .filter(|v| {
                        **v == self.id
                            || self
                                .progress
                                .get(v)
                                .is_some_and(|p| p.acked_seq >= read.seq)
                    })
                    .count();
                acks >= m.quorum()
            };
            if !ready {
                return;
            }
            if let Some(read) = self.pending_reads.pop_front() {
                self.ready_reads.push(ReadState {
                    ctx: read.ctx,
                    index: read.index,
                });
            }
        }
    }

    // ----- storage helpers ---------------------------------------------------

    fn term_at(&self, index: Index) -> Result<Option<Term>, Error> {
        if index == self.last_index {
            return Ok(Some(self.last_term));
        }
        Ok(self.store.term(index)?)
    }

    fn config_at(&self, index: Index) -> &Membership {
        self.configs
            .iter()
            .rev()
            .find(|(i, _)| *i <= index)
            .map_or(&self.configs[0].1, |(_, m)| m)
    }

    fn store_append(&mut self, entries: Vec<Entry>) -> Result<(), Error> {
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return Ok(());
        };
        let (first_index, last_index, last_term) = (first.index, last.index, last.term);
        if first_index <= self.last_index {
            // Overwriting a suffix: forget any membership it introduced.
            self.configs.retain(|(i, _)| *i < first_index);
            if self.configs.is_empty() {
                return Err(Error::Corrupt(format!(
                    "truncation at {first_index} reaches the snapshot"
                )));
            }
        }
        self.store.append(&entries)?;
        for entry in entries {
            if let EntryKind::Config(m) = entry.kind {
                self.configs.push((entry.index, m));
            }
        }
        self.last_index = last_index;
        self.last_term = last_term;
        self.must_sync = true;
        Ok(())
    }

    fn set_hard_state(&mut self, term: Term, voted_for: Option<NodeId>) -> Result<(), Error> {
        self.term = term;
        self.voted_for = voted_for;
        self.store.set_hard_state(HardState { term, voted_for })?;
        self.must_sync = true;
        Ok(())
    }

    fn send(&mut self, to: NodeId, message: Message) {
        self.messages.push(Envelope {
            from: self.id,
            to,
            message,
        });
    }

    fn send_to_voters(&mut self, message: Message) {
        let voters: Vec<NodeId> = self
            .membership()
            .voters
            .keys()
            .copied()
            .filter(|id| *id != self.id)
            .collect();
        for to in voters {
            self.send(to, message.clone());
        }
    }
}
