use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// Identifies a node. Assigned by the embedding application; must be unique
/// within a cluster and stable across restarts. `0` is not a valid id.
pub type NodeId = u64;
/// A Raft term.
pub type Term = u64;
/// A position in the replicated log. Index `0` is the empty-log sentinel; the
/// first real entry has index `1`.
pub type Index = u64;

/// Version of the [`Envelope`] wire encoding produced by [`Envelope::encode`].
///
/// Bump it whenever [`Message`] or anything it contains changes shape. Nodes
/// reject envelopes whose version they don't speak instead of misdecoding them.
pub const WIRE_VERSION: u32 = 1;

/// Cluster membership: who votes and who only replicates.
///
/// Addresses are opaque strings to the core; the transport interprets them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Membership {
    /// Members that vote in elections and count toward commit quorums.
    pub voters: BTreeMap<NodeId, String>,
    /// Members that receive the log but neither vote nor count toward quorums.
    pub learners: BTreeMap<NodeId, String>,
    /// Learners the leader promotes to voter automatically once caught up.
    pub auto_promote: BTreeSet<NodeId>,
}

impl Membership {
    /// A single-voter membership, as used to bootstrap a new cluster.
    pub fn single(id: NodeId, address: impl Into<String>) -> Self {
        let mut voters = BTreeMap::new();
        voters.insert(id, address.into());
        Self {
            voters,
            ..Self::default()
        }
    }

    pub fn is_voter(&self, id: NodeId) -> bool {
        self.voters.contains_key(&id)
    }

    pub fn is_learner(&self, id: NodeId) -> bool {
        self.learners.contains_key(&id)
    }

    pub fn contains(&self, id: NodeId) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }

    pub fn address(&self, id: NodeId) -> Option<&str> {
        self.voters
            .get(&id)
            .or_else(|| self.learners.get(&id))
            .map(String::as_str)
    }

    /// All members, voters first.
    pub fn members(&self) -> impl Iterator<Item = (NodeId, &str)> {
        self.voters
            .iter()
            .chain(self.learners.iter())
            .map(|(id, addr)| (*id, addr.as_str()))
    }

    /// Votes needed for a majority of the voters.
    pub fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// Apply a change, returning the new membership, `Ok(None)` if the
    /// change is already in effect, or an error if it is invalid.
    pub(crate) fn apply(&self, change: &ConfChange) -> Result<Option<Membership>, ConfChangeError> {
        let mut next = self.clone();
        match change {
            ConfChange::AddLearner {
                id,
                address,
                auto_promote,
            } => {
                if *id == 0 {
                    return Err(ConfChangeError::InvalidId);
                }
                if self.contains(*id) {
                    return Ok(None);
                }
                next.learners.insert(*id, address.clone());
                if *auto_promote {
                    next.auto_promote.insert(*id);
                }
            }
            ConfChange::Promote(id) => {
                if self.is_voter(*id) {
                    return Ok(None);
                }
                let Some(address) = next.learners.remove(id) else {
                    return Err(ConfChangeError::UnknownNode(*id));
                };
                next.auto_promote.remove(id);
                next.voters.insert(*id, address);
            }
            ConfChange::Remove(id) => {
                if !self.contains(*id) {
                    return Err(ConfChangeError::UnknownNode(*id));
                }
                next.voters.remove(id);
                next.learners.remove(id);
                next.auto_promote.remove(id);
                if next.voters.is_empty() {
                    return Err(ConfChangeError::LastVoter);
                }
            }
        }
        Ok(Some(next))
    }
}

/// A single-server membership change, proposed with
/// [`Raft::propose_conf_change`](super::Raft::propose_conf_change).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChange {
    /// Add a non-voting member. With `auto_promote`, the leader promotes it to
    /// voter once its log has caught up with the commit index.
    AddLearner {
        id: NodeId,
        address: String,
        auto_promote: bool,
    },
    /// Turn a learner into a voter.
    Promote(NodeId),
    /// Remove a voter or learner.
    Remove(NodeId),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfChangeError {
    #[error("node {0} is not a member")]
    UnknownNode(NodeId),
    #[error("cannot remove the last voter")]
    LastVoter,
    #[error("0 is not a valid node id")]
    InvalidId,
}

/// The payload of a log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    /// Appended by every new leader so entries from earlier terms can commit.
    Noop,
    /// Application data, opaque to the core.
    Normal(Vec<u8>),
    /// A new membership. Takes effect as soon as it is appended to a log, not
    /// when it commits (the single-server change rule).
    Config(Membership),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub index: Index,
    pub term: Term,
    pub kind: EntryKind,
}

/// State that must be durable before a node sends any message that depends
/// on it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    /// Last log index the snapshot covers. `0` means "no snapshot".
    pub index: Index,
    /// Term of the entry at `index`.
    pub term: Term,
    /// Membership in effect at `index`.
    pub membership: Membership,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    /// State-machine contents, opaque to the core.
    pub data: Vec<u8>,
}

/// A Raft protocol message. Every message carries the sender's term.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// Asks whether the receiver *would* vote for the sender in `term`,
    /// without anyone changing state. `term` is the sender's term + 1.
    PreVote {
        term: Term,
        last_log_index: Index,
        last_log_term: Term,
    },
    /// `term` is the requested term when granted, the responder's term when not.
    PreVoteResponse {
        term: Term,
        granted: bool,
    },
    RequestVote {
        term: Term,
        last_log_index: Index,
        last_log_term: Term,
    },
    RequestVoteResponse {
        term: Term,
        granted: bool,
    },
    AppendEntries {
        term: Term,
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
        /// Echoed in the response; lets the leader confirm it still holds a
        /// quorum for read-index reads.
        seq: u64,
    },
    AppendEntriesResponse {
        term: Term,
        success: bool,
        /// On success, the last index known to match the leader's log. On
        /// rejection, a hint: the leader can resume probing at `hint + 1`.
        index: Index,
        /// The `prev_log_index` of the request this answers.
        prev_log_index: Index,
        seq: u64,
    },
    InstallSnapshot {
        term: Term,
        snapshot: Snapshot,
        seq: u64,
    },
    InstallSnapshotResponse {
        term: Term,
        /// The last index known to match the leader's log.
        index: Index,
        seq: u64,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::PreVote { term, .. }
            | Message::PreVoteResponse { term, .. }
            | Message::RequestVote { term, .. }
            | Message::RequestVoteResponse { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::AppendEntriesResponse { term, .. }
            | Message::InstallSnapshot { term, .. }
            | Message::InstallSnapshotResponse { term, .. } => *term,
        }
    }
}

/// A message with its routing information.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
}

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("envelope too short")]
    Truncated,
    #[error("unsupported wire version {0} (this build speaks {WIRE_VERSION})")]
    Version(u32),
    #[error("malformed envelope")]
    Decode(#[source] bincode::Error),
}

impl Envelope {
    /// Encode as `[u32 BE version][bincode payload]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = WIRE_VERSION.to_be_bytes().to_vec();
        // bincode only fails on I/O errors (a Vec writer has none) or on
        // types it can't represent (none here), so this cannot happen.
        if let Err(e) = bincode::serialize_into(&mut out, self) {
            unreachable!("bincode serialization into a Vec failed: {e}");
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let (version, payload) = bytes.split_first_chunk::<4>().ok_or(WireError::Truncated)?;
        let version = u32::from_be_bytes(*version);
        if version != WIRE_VERSION {
            return Err(WireError::Version(version));
        }
        bincode::deserialize(payload).map_err(WireError::Decode)
    }
}
