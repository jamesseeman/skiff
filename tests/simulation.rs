//! Deterministic simulation of the sans-IO Raft core.
//!
//! Many nodes run in one thread under a seeded RNG. The network delays,
//! reorders, drops and duplicates messages and partitions the cluster; nodes
//! crash (losing every write since their last sync) and restart; their clocks
//! run at different rates; membership changes and log compaction happen
//! while all of that is going on. After every step the harness checks:
//!
//! - election safety: at most one leader per term;
//! - state machine safety: every node applies the same entry at each index,
//!   in order, with no gaps;
//! - durability: an entry acknowledged to a client is never lost;
//! - linearizable reads: a read-index read is never older than a write
//!   acknowledged before the read started.
//!
//! Each seed then heals all faults and checks liveness: the cluster elects a
//! leader and commits a fresh entry on every member.
//!
//! A failure prints its seed. Reproduce with `SKIFF_SIM_SEED=<seed>`; run more
//! seeds with `SKIFF_SIM_SEEDS=<n>`.

use std::collections::{BTreeMap, BTreeSet};

use rand::{Rng, SeedableRng, rngs::StdRng};
use skiff_rs::raft::{
    ConfChange, Config, EntryKind, Envelope, Index, MemStorage, Membership, Message, NodeId, Raft,
    Role, Storage, Term,
};

type Check = Result<(), String>;

fn config() -> Config {
    Config {
        heartbeat_ticks: 2,
        election_ticks: 10,
        max_entries_per_message: 8,
        snapshot_timeout_ticks: 40,
    }
}

#[derive(Debug, Clone, Copy)]
struct Faults {
    drop: f64,
    duplicate: f64,
    max_delay: u64,
    crash: f64,
    restart: f64,
    partition: f64,
    heal: f64,
    propose: f64,
    read: f64,
    conf_change: f64,
    compact_every: Index,
}

impl Faults {
    fn chaos() -> Self {
        Self {
            drop: 0.05,
            duplicate: 0.02,
            max_delay: 6,
            crash: 0.003,
            restart: 0.02,
            partition: 0.004,
            heal: 0.01,
            propose: 0.3,
            read: 0.1,
            conf_change: 0.004,
            compact_every: 25,
        }
    }

    /// Frequent crashes and partitions, so elections happen constantly.
    fn storm() -> Self {
        Self {
            crash: 0.03,
            restart: 0.08,
            partition: 0.03,
            heal: 0.05,
            conf_change: 0.0,
            ..Self::chaos()
        }
    }

    fn calm() -> Self {
        Self {
            drop: 0.0,
            duplicate: 0.0,
            max_delay: 2,
            crash: 0.0,
            restart: 0.0,
            partition: 0.0,
            heal: 0.0,
            propose: 0.0,
            read: 0.0,
            conf_change: 0.0,
            compact_every: 25,
        }
    }
}

struct Node {
    raft: Option<Raft<MemStorage>>,
    /// Durable state while crashed.
    disk: Option<MemStorage>,
    /// Applied normal values, in order: the state machine.
    sm: Vec<(Index, u64)>,
    sm_applied: Index,
    tick_probability: f64,
    /// Proposals made while this node was leader: index -> (term, value).
    proposals: BTreeMap<Index, (Term, u64)>,
}

struct Sim {
    seed: u64,
    rng: StdRng,
    now: u64,
    faults: Faults,
    nodes: BTreeMap<NodeId, Node>,
    inflight: Vec<(u64, Envelope)>,
    /// One side of a partition; `None` when the network is whole.
    partition: Option<BTreeSet<NodeId>>,
    /// Every entry applied anywhere, by index.
    applied: BTreeMap<Index, (Term, EntryKind)>,
    leaders: BTreeMap<Term, NodeId>,
    next_value: u64,
    next_id: NodeId,
    /// Highest index acknowledged to a client (applied at its proposer with
    /// the proposed term).
    acked: Index,
    /// Outstanding reads: ctx -> minimum index the read must observe.
    reads: BTreeMap<u64, Index>,
    next_ctx: u64,
}

fn decode_value(data: &[u8]) -> u64 {
    u64::from_le_bytes(data.try_into().unwrap_or([0; 8]))
}

impl Sim {
    fn new(seed: u64, voters: u64, faults: Faults) -> Self {
        let mut rng = StdRng::seed_from_u64(seed);
        let membership = Membership {
            voters: (1..=voters).map(|id| (id, format!("node-{id}"))).collect(),
            ..Membership::default()
        };
        let mut nodes = BTreeMap::new();
        for id in 1..=voters {
            let mut raft = Raft::new(id, config(), MemStorage::new(), rng.r#gen()).unwrap();
            raft.bootstrap(membership.clone()).unwrap();
            nodes.insert(id, Node::new(raft, rng.gen_range(0.6..=1.0)));
        }
        Self {
            seed,
            rng,
            now: 0,
            faults,
            nodes,
            inflight: Vec::new(),
            partition: None,
            applied: BTreeMap::new(),
            leaders: BTreeMap::new(),
            next_value: 1,
            next_id: voters + 1,
            acked: 0,
            reads: BTreeMap::new(),
            next_ctx: 1,
        }
    }

    fn fail(&self, what: String) -> String {
        format!("seed {} step {}: {what}", self.seed, self.now)
    }

    fn connected(&self, a: NodeId, b: NodeId) -> bool {
        match &self.partition {
            None => true,
            Some(side) => side.contains(&a) == side.contains(&b),
        }
    }

    fn leader(&self) -> Option<NodeId> {
        // Several nodes may believe they lead (in different terms); the one
        // with the highest term is the real one.
        self.nodes
            .iter()
            .filter_map(|(id, n)| n.raft.as_ref().map(|r| (id, r)))
            .filter(|(_, r)| r.role() == Role::Leader)
            .max_by_key(|(_, r)| r.term())
            .map(|(id, _)| *id)
    }

    fn step(&mut self) -> Check {
        self.now += 1;

        // Deliver due messages.
        let now = self.now;
        let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.inflight)
            .into_iter()
            .partition(|(at, _)| *at <= now);
        self.inflight = later;
        for (_, env) in due {
            if !self.connected(env.from, env.to) {
                continue;
            }
            if let Some(raft) = self.nodes.get_mut(&env.to).and_then(|n| n.raft.as_mut()) {
                raft.step(env.from, env.message)
                    .map_err(|e| format!("step failed: {e}"))?;
            }
        }

        // Ticks, with per-node clock rates.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in &ids {
            let p = self.nodes[id].tick_probability;
            if self.rng.gen_bool(p) {
                if let Some(raft) = self.nodes.get_mut(id).and_then(|n| n.raft.as_mut()) {
                    raft.tick().map_err(|e| format!("tick failed: {e}"))?;
                }
            }
        }

        self.client_activity()?;
        self.faults()?;

        for id in ids {
            self.process_ready(id)?;
        }
        self.check_leaders()
    }

    fn client_activity(&mut self) -> Check {
        let Some(leader) = self.leader() else {
            return Ok(());
        };
        if self.rng.gen_bool(self.faults.propose) {
            let value = self.next_value;
            self.next_value += 1;
            let node = self.nodes.get_mut(&leader).unwrap();
            let raft = node.raft.as_mut().unwrap();
            let (index, term) = raft
                .propose(value.to_le_bytes().to_vec())
                .map_err(|e| format!("propose failed: {e}"))?;
            node.proposals.insert(index, (term, value));
        }
        if self.rng.gen_bool(self.faults.read) {
            let ctx = self.next_ctx;
            self.next_ctx += 1;
            let raft = self.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap();
            raft.read_index(ctx)
                .map_err(|e| format!("read_index failed: {e}"))?;
            self.reads.insert(ctx, self.acked);
        }
        if self.rng.gen_bool(self.faults.conf_change) {
            self.conf_change(leader)?;
        }
        Ok(())
    }

    fn conf_change(&mut self, leader: NodeId) -> Check {
        let membership = self.nodes[&leader]
            .raft
            .as_ref()
            .unwrap()
            .membership()
            .clone();
        let add = membership.voters.len() < 3 || (self.nodes.len() < 7 && self.rng.gen_bool(0.5));
        let change = if add {
            let id = self.next_id;
            self.next_id += 1;
            let raft = Raft::new(id, config(), MemStorage::new(), self.rng.r#gen()).unwrap();
            let rate = self.rng.gen_range(0.6..=1.0);
            self.nodes.insert(id, Node::new(raft, rate));
            ConfChange::AddLearner {
                id,
                address: format!("node-{id}"),
                auto_promote: true,
            }
        } else {
            let members: Vec<NodeId> = membership.members().map(|(id, _)| id).collect();
            ConfChange::Remove(members[self.rng.gen_range(0..members.len())])
        };
        let raft = self.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap();
        match raft.propose_conf_change(change) {
            Ok(_)
            | Err(skiff_rs::raft::Error::ConfChangeInProgress)
            | Err(skiff_rs::raft::Error::LeaderNotReady)
            | Err(skiff_rs::raft::Error::ConfChange(_)) => Ok(()),
            Err(e) => Err(format!("conf change failed: {e}")),
        }
    }

    fn faults(&mut self) -> Check {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        if self.rng.gen_bool(self.faults.crash) {
            let up: Vec<NodeId> = ids
                .iter()
                .copied()
                .filter(|id| self.nodes[id].raft.is_some())
                .collect();
            if !up.is_empty() {
                let id = up[self.rng.gen_range(0..up.len())];
                self.crash(id);
            }
        }
        if self.rng.gen_bool(self.faults.restart) {
            let down: Vec<NodeId> = ids
                .iter()
                .copied()
                .filter(|id| self.nodes[id].raft.is_none())
                .collect();
            if !down.is_empty() {
                let id = down[self.rng.gen_range(0..down.len())];
                self.restart(id)?;
            }
        }
        if self.partition.is_none() && self.rng.gen_bool(self.faults.partition) {
            let side: BTreeSet<NodeId> = ids
                .iter()
                .copied()
                .filter(|_| self.rng.gen_bool(0.5))
                .collect();
            self.partition = Some(side);
        } else if self.partition.is_some() && self.rng.gen_bool(self.faults.heal) {
            self.partition = None;
        }
        Ok(())
    }

    fn crash(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        let Some(raft) = node.raft.take() else {
            return;
        };
        let mut disk = raft.into_store();
        disk.discard_unsynced();
        node.disk = Some(disk);
        node.sm.clear();
        node.sm_applied = 0;
        node.proposals.clear();
    }

    fn restart(&mut self, id: NodeId) -> Check {
        let seed = self.rng.r#gen();
        let node = self.nodes.get_mut(&id).unwrap();
        let Some(disk) = node.disk.take() else {
            return Ok(());
        };
        let snapshot = disk.snapshot().unwrap();
        let raft = Raft::new(id, config(), disk, seed).map_err(|e| format!("restart: {e}"))?;
        if let Some(s) = snapshot {
            node.sm = bincode::deserialize(&s.data).unwrap();
            node.sm_applied = s.meta.index;
        }
        node.raft = Some(raft);
        Ok(())
    }

    fn process_ready(&mut self, id: NodeId) -> Check {
        let Some(raft) = self.nodes.get_mut(&id).and_then(|n| n.raft.as_mut()) else {
            return Ok(());
        };
        let ready = raft
            .take_ready()
            .map_err(|e| format!("node {id}: take_ready failed: {e}"))?;

        let mut failed_snapshots = Vec::new();
        for env in ready.messages {
            if self.rng.gen_bool(self.faults.drop) {
                // Half the time the transport notices a lost snapshot and
                // reports it; otherwise the leader's timeout has to recover.
                if matches!(env.message, Message::InstallSnapshot { .. }) && self.rng.gen_bool(0.5)
                {
                    failed_snapshots.push(env.to);
                }
                continue;
            }
            let at = self.now + 1 + self.rng.gen_range(0..=self.faults.max_delay);
            if self.rng.gen_bool(self.faults.duplicate) {
                let again = at + self.rng.gen_range(0..=self.faults.max_delay);
                self.inflight.push((again, env.clone()));
            }
            self.inflight.push((at, env));
        }

        if let Some(raft) = self.nodes.get_mut(&id).and_then(|n| n.raft.as_mut()) {
            for peer in failed_snapshots {
                raft.report_snapshot(peer, false);
            }
        }
        let (seed, now) = (self.seed, self.now);
        let fail = |what: String| format!("seed {seed} step {now}: {what}");
        let node = self.nodes.get_mut(&id).unwrap();
        if let Some(snapshot) = ready.snapshot {
            node.sm = bincode::deserialize(&snapshot.data).unwrap();
            node.sm_applied = snapshot.meta.index;
        }
        let mut acked = self.acked;
        for entry in ready.committed {
            if entry.index != node.sm_applied + 1 {
                return Err(fail(format!(
                    "node {id} applied {} after {}",
                    entry.index, node.sm_applied
                )));
            }
            node.sm_applied = entry.index;
            match self.applied.get(&entry.index) {
                Some((term, kind)) if (*term, kind) != (entry.term, &entry.kind) => {
                    return Err(fail(format!(
                        "node {id} applied {:?} at {} but another node applied term {term} {kind:?}",
                        entry.kind, entry.index
                    )));
                }
                Some(_) => {}
                None => {
                    self.applied
                        .insert(entry.index, (entry.term, entry.kind.clone()));
                }
            }
            if let EntryKind::Normal(data) = &entry.kind {
                node.sm.push((entry.index, decode_value(data)));
            }
            if let Some((term, _)) = node.proposals.remove(&entry.index) {
                if term == entry.term {
                    acked = acked.max(entry.index);
                }
            }
        }
        self.acked = acked;

        for read in ready.reads {
            let Some(min) = self.reads.remove(&read.ctx) else {
                return Err(fail(format!("unknown read {}", read.ctx)));
            };
            if read.index < min {
                return Err(fail(format!(
                    "stale read on node {id}: read index {} but {min} was acknowledged before the read",
                    read.index
                )));
            }
        }
        for ctx in ready.aborted_reads {
            self.reads.remove(&ctx);
        }

        // Compact once enough has been applied.
        let raft = node.raft.as_mut().unwrap();
        if self.faults.compact_every > 0
            && raft.applied_index() >= raft.snapshot_index() + self.faults.compact_every
        {
            let index = node.sm_applied;
            let data = bincode::serialize(&node.sm).unwrap();
            raft.compact(index, data)
                .map_err(|e| format!("node {id}: compact failed: {e}"))?;
        }
        Ok(())
    }

    fn check_leaders(&mut self) -> Check {
        for (id, node) in &self.nodes {
            let Some(raft) = &node.raft else { continue };
            if raft.role() == Role::Leader {
                let term = raft.term();
                match self.leaders.get(&term) {
                    Some(other) if other != id => {
                        return Err(
                            self.fail(format!("two leaders in term {term}: {other} and {id}"))
                        );
                    }
                    Some(_) => {}
                    None => {
                        self.leaders.insert(term, *id);
                    }
                }
            }
        }
        Ok(())
    }

    /// Remove every fault, then require a leader and a fresh commit on every
    /// member of the final membership.
    fn check_liveness(&mut self) -> Check {
        self.faults = Faults::calm();
        self.partition = None;
        let down: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|(_, n)| n.raft.is_none())
            .map(|(id, _)| *id)
            .collect();
        for id in down {
            self.restart(id)?;
        }

        let mut target = None;
        for _ in 0..3000 {
            self.step()?;
            let Some(leader) = self.leader() else {
                continue;
            };
            let raft = self.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap();
            let Some((index, term)) = target else {
                if let Ok(at) = raft.propose(u64::MAX.to_le_bytes().to_vec()) {
                    target = Some(at);
                }
                continue;
            };
            let members: Vec<NodeId> = raft.membership().members().map(|(id, _)| id).collect();
            let leader_term = raft.term();
            let done = members.iter().all(|id| {
                self.nodes[id].sm_applied >= index
                    && self.applied.get(&index).is_some_and(|(t, _)| *t == term)
            });
            if done {
                return Ok(());
            }
            if leader_term != term {
                target = None;
            }
        }
        let state: Vec<String> = self
            .nodes
            .iter()
            .map(|(id, n)| match &n.raft {
                Some(r) => format!(
                    "{id}: {:?} term {} commit {} last {} applied {} members {:?}\n    {r:?}",
                    r.role(),
                    r.term(),
                    r.commit_index(),
                    r.last_index(),
                    n.sm_applied,
                    r.membership().members().map(|(i, _)| i).collect::<Vec<_>>()
                ),
                None => format!("{id}: down"),
            })
            .collect();
        Err(self.fail(format!("cluster did not recover:\n{}", state.join("\n"))))
    }
}

impl Node {
    fn new(raft: Raft<MemStorage>, tick_probability: f64) -> Self {
        Self {
            raft: Some(raft),
            disk: None,
            sm: Vec::new(),
            sm_applied: 0,
            tick_probability,
            proposals: BTreeMap::new(),
        }
    }
}

fn run_seed(seed: u64, voters: u64, steps: u64) -> Check {
    run_seed_with(seed, voters, steps, Faults::chaos())
}

fn run_seed_with(seed: u64, voters: u64, steps: u64, faults: Faults) -> Check {
    let mut sim = Sim::new(seed, voters, faults);
    for _ in 0..steps {
        sim.step()?;
    }
    sim.check_liveness()?;
    if sim.acked == 0 {
        return Err(sim.fail("no write was ever acknowledged".into()));
    }
    Ok(())
}

fn seeds() -> Vec<u64> {
    if let Ok(seed) = std::env::var("SKIFF_SIM_SEED") {
        return vec![seed.parse().expect("SKIFF_SIM_SEED must be a number")];
    }
    let n = std::env::var("SKIFF_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(48);
    (0..n).collect()
}

#[test]
fn chaos_three_voters() {
    for seed in seeds() {
        if let Err(e) = run_seed(seed, 3, 2500) {
            panic!("{e}");
        }
    }
}

#[test]
fn chaos_five_voters() {
    for seed in seeds() {
        if let Err(e) = run_seed(seed.wrapping_add(1_000_000), 5, 2500) {
            panic!("{e}");
        }
    }
}

#[test]
fn storm_five_voters() {
    for seed in seeds() {
        if let Err(e) = run_seed_with(seed.wrapping_add(2_000_000), 5, 2500, Faults::storm()) {
            panic!("{e}");
        }
    }
}

#[test]
fn single_voter_commits_and_survives_restart() {
    let mut sim = Sim::new(7, 1, Faults::calm());
    for _ in 0..200 {
        sim.step().unwrap();
    }
    let leader = sim.leader().expect("single node elects itself");
    let raft = sim.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap();
    let (index, _) = raft.propose(5u64.to_le_bytes().to_vec()).unwrap();
    sim.step().unwrap();
    assert!(sim.nodes[&leader].sm.contains(&(index, 5)));

    sim.crash(leader);
    sim.restart(leader).unwrap();
    for _ in 0..200 {
        sim.step().unwrap();
    }
    assert!(
        sim.nodes[&leader].sm.contains(&(index, 5)),
        "write survives restart"
    );
}

/// A leader cut off from the majority must not serve a read once the
/// majority has elected a new leader and committed a write.
#[test]
fn deposed_leader_does_not_serve_stale_reads() {
    let mut sim = Sim::new(11, 3, Faults::calm());
    for _ in 0..300 {
        sim.step().unwrap();
    }
    let old = sim.leader().unwrap();
    sim.partition = Some([old].into_iter().collect());

    // The old leader still thinks it leads for a while; start a read there.
    let raft = sim.nodes.get_mut(&old).unwrap().raft.as_mut().unwrap();
    raft.read_index(999).unwrap();
    sim.reads.insert(999, Index::MAX);

    // Majority side elects a new leader and commits.
    for _ in 0..300 {
        sim.step().unwrap();
    }
    let new = sim.leader().unwrap();
    assert_ne!(new, old);
    assert!(
        !sim.reads.contains_key(&999),
        "the read was aborted when the old leader stepped down"
    );
}

/// Snapshots reach a follower that fell behind the compacted log.
#[test]
fn lagging_follower_catches_up_from_snapshot() {
    let mut faults = Faults::calm();
    faults.compact_every = 10;
    let mut sim = Sim::new(21, 3, faults);
    for _ in 0..200 {
        sim.step().unwrap();
    }
    let leader = sim.leader().unwrap();
    let lagging = *sim.nodes.keys().find(|id| **id != leader).unwrap();
    sim.crash(lagging);
    for _ in 0..100 {
        let raft = sim.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap();
        let value = sim.next_value;
        sim.next_value += 1;
        raft.propose(value.to_le_bytes().to_vec()).unwrap();
        sim.step().unwrap();
    }
    let snapshot_index = sim.nodes[&leader].raft.as_ref().unwrap().snapshot_index();
    assert!(snapshot_index > 50, "leader compacted its log");

    sim.restart(lagging).unwrap();
    for _ in 0..300 {
        sim.step().unwrap();
    }
    let leader_applied = sim.nodes[&leader].sm_applied;
    assert_eq!(sim.nodes[&lagging].sm_applied, leader_applied);
    assert_eq!(sim.nodes[&lagging].sm, sim.nodes[&leader].sm);
}
