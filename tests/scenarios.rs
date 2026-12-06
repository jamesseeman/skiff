//! Scripted message-by-message scenarios for rules the randomized simulation
//! reaches only rarely.

use std::collections::BTreeMap;

use skiff_rs::raft::{Config, Envelope, MemStorage, Membership, Message, NodeId, Raft, Role};

struct Net {
    nodes: BTreeMap<NodeId, Raft<MemStorage>>,
    queue: Vec<Envelope>,
}

impl Net {
    fn new(n: u64, config: Config) -> Self {
        let membership = Membership {
            voters: (1..=n).map(|id| (id, String::new())).collect(),
            ..Membership::default()
        };
        let nodes = (1..=n)
            .map(|id| {
                let mut raft = Raft::new(id, config.clone(), MemStorage::new(), id).unwrap();
                raft.bootstrap(membership.clone()).unwrap();
                (id, raft)
            })
            .collect();
        Self {
            nodes,
            queue: Vec::new(),
        }
    }

    fn node(&mut self, id: NodeId) -> &mut Raft<MemStorage> {
        self.nodes.get_mut(&id).unwrap()
    }

    fn flush(&mut self) {
        for raft in self.nodes.values_mut() {
            let ready = raft.take_ready().unwrap();
            self.queue.extend(ready.messages);
        }
    }

    /// Deliver queued messages one at a time, in order, while `allow` says so
    /// (others are dropped), calling `check` after each delivery.
    fn run(&mut self, allow: impl Fn(&Envelope) -> bool, mut check: impl FnMut(&mut Self)) {
        loop {
            self.flush();
            if self.queue.is_empty() {
                return;
            }
            let env = self.queue.remove(0);
            if allow(&env) {
                self.node(env.to).step(env.from, env.message).unwrap();
                check(self);
            }
        }
    }

    /// Tick `ticking` nodes until `id` leads, delivering what `allow` permits
    /// one message at a time. Returns the moment `id` becomes leader, with
    /// its first messages still queued.
    fn elect(&mut self, id: NodeId, ticking: &[NodeId], allow: impl Fn(&Envelope) -> bool) {
        for _ in 0..1000 {
            for t in ticking {
                self.node(*t).tick().unwrap();
            }
            loop {
                if self.nodes[&id].role() == Role::Leader {
                    self.flush();
                    return;
                }
                self.flush();
                if self.queue.is_empty() {
                    break;
                }
                let env = self.queue.remove(0);
                if allow(&env) {
                    self.node(env.to).step(env.from, env.message).unwrap();
                }
            }
        }
        panic!("node {id} never became leader");
    }

    /// Tick `id` until it starts a pre-vote, without delivering anything.
    fn tick_until_pre_candidate(&mut self, id: NodeId) {
        for _ in 0..1000 {
            self.node(id).tick().unwrap();
            if self.nodes[&id].role() == Role::PreCandidate {
                return;
            }
        }
        panic!("node {id} never timed out");
    }

    /// Deliver the first queued message from `from` to `to`.
    fn deliver(&mut self, from: NodeId, to: NodeId) -> Message {
        self.flush();
        let pos = self
            .queue
            .iter()
            .position(|e| e.from == from && e.to == to)
            .unwrap_or_else(|| panic!("no message from {from} to {to}"));
        let env = self.queue.remove(pos);
        self.node(to).step(from, env.message.clone()).unwrap();
        env.message
    }
}

/// Raft §5.4.2 (figure 8): a leader may only commit an entry from an earlier
/// term indirectly, by committing one from its own term. Counting replicas of
/// the old entry is unsafe, because a node holding a conflicting entry from a
/// later term could still win an election and overwrite it.
#[test]
fn leader_never_commits_earlier_term_entry_by_counting_replicas() {
    // One entry per message, so a follower can hold the old entry without
    // yet holding the new leader's no-op.
    let config = Config {
        max_entries_per_message: 1,
        ..Config::default()
    };
    let mut net = Net::new(3, config);
    net.elect(1, &[1], |_| true);
    net.run(|_| true, |_| {});

    // Node 1 (term 1) appends X at index 3 and gets it to node 2 only.
    let (x_index, x_term) = net.node(1).propose(b"x".to_vec()).unwrap();
    net.run(|e| e.from == 1 && e.to == 2, |_| {});
    assert_eq!(net.nodes[&2].last_index(), x_index);
    assert_eq!(net.nodes[&3].last_index(), x_index - 1);

    // Node 1 disappears. Node 2 wins term 2 with node 3's vote and appends
    // its no-op at index 4; X is from an earlier term.
    let between_2_and_3 = |e: &Envelope| e.from != 1 && e.to != 1;
    net.elect(2, &[2, 3], between_2_and_3);
    assert!(net.nodes[&2].term() > x_term);

    // While node 2 brings node 3 up to date, X sits on a majority (2 and 3)
    // before the no-op does. Node 2 must not commit X until node 3 also
    // holds an entry from node 2's term.
    net.run(between_2_and_3, |net| {
        let leader = &net.nodes[&2];
        if leader.commit_index() >= x_index {
            let follower = &net.nodes[&3];
            let has_current_term_entry = follower.last_index() > x_index;
            assert!(
                has_current_term_entry,
                "leader committed index {x_index} (term {x_term}) by counting replicas"
            );
        }
    });
    assert!(
        net.nodes[&2].commit_index() > x_index,
        "both entries commit eventually"
    );
}

/// A granted vote is durable before the response leaves, so a voter that
/// crashes and restarts cannot vote for a second candidate in the same term.
#[test]
fn vote_survives_crash_within_term() {
    let mut net = Net::new(3, Config::default());

    // Nodes 1 and 2 both pass pre-vote through node 3 and become candidates
    // in the same term.
    net.tick_until_pre_candidate(1);
    net.tick_until_pre_candidate(2);
    net.deliver(1, 3);
    net.deliver(2, 3);
    net.deliver(3, 1);
    net.deliver(3, 2);
    assert_eq!(net.nodes[&1].role(), Role::Candidate);
    assert_eq!(net.nodes[&2].role(), Role::Candidate);
    assert_eq!(net.nodes[&1].term(), net.nodes[&2].term());

    // Node 3 votes for node 1.
    net.deliver(1, 3);
    let answer = net.deliver(3, 1);
    assert!(matches!(
        answer,
        Message::RequestVoteResponse { granted: true, .. }
    ));

    // Node 3 crashes and restarts.
    let mut disk = net.nodes.remove(&3).unwrap().into_store();
    disk.discard_unsynced();
    net.nodes
        .insert(3, Raft::new(3, Config::default(), disk, 99).unwrap());

    // Node 2's request in the same term must be refused.
    net.deliver(2, 3);
    let answer = net.deliver(3, 2);
    assert!(
        matches!(answer, Message::RequestVoteResponse { granted: false, .. }),
        "node 3 voted twice in one term"
    );
}

/// A peer that is receiving a snapshot still gets heartbeats: it keeps
/// counting toward the leader's quorum, stays quiet instead of starting
/// elections, and the leader doesn't pile up fresh copies of the snapshot
/// while the first is in flight. Before this, a transfer slower than an
/// election timeout was re-sent every check-quorum period, so on a slow link
/// none ever finished, and with another voter down the leader stepped down.
#[test]
fn snapshotting_peer_keeps_quorum_and_gets_one_snapshot() {
    use std::cell::Cell;

    let config = Config::default();
    let mut net = Net::new(3, config.clone());
    net.elect(1, &[1], |_| true);
    net.run(|_| true, |_| {});

    // Commit entries without node 3, then compact past them so node 3 can
    // only catch up from a snapshot.
    for i in 0..5u8 {
        net.node(1).propose(vec![i]).unwrap();
    }
    net.run(|e| e.from != 3 && e.to != 3, |_| {});
    let applied = net.nodes[&1].applied_index();
    net.node(1).compact(applied, Vec::new()).unwrap();

    // Node 2 goes down. Node 3 is reachable, but its snapshot is "in
    // flight" for five election timeouts: never delivered, never reported.
    let snapshots = Cell::new(0);
    for _ in 0..config.election_ticks * 5 {
        net.node(1).tick().unwrap();
        net.node(3).tick().unwrap();
        net.run(
            |e| {
                if matches!(e.message, Message::InstallSnapshot { .. }) {
                    snapshots.set(snapshots.get() + 1);
                    return false;
                }
                e.from != 2 && e.to != 2
            },
            |net| {
                assert_eq!(
                    net.nodes[&3].role(),
                    Role::Follower,
                    "node 3 started an election"
                );
            },
        );
    }
    assert_eq!(net.nodes[&1].role(), Role::Leader, "leader lost its quorum");
    assert_eq!(
        snapshots.get(),
        1,
        "leader re-sent the snapshot while one was in flight"
    );

    // A reported failure gets a fresh snapshot right away.
    net.node(1).report_snapshot(3, false);
    for _ in 0..config.heartbeat_ticks {
        net.node(1).tick().unwrap();
    }
    net.run(|e| e.from != 2 && e.to != 2, |_| {});
    assert_eq!(net.nodes[&3].applied_index(), net.nodes[&1].applied_index());
}
