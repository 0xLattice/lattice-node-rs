//! Body fetch/connect scheduling, ported from BodyPipeline.swift.
use lattice_block_tree::{
    ChainTree, ConnectJob, CrossChainEvidenceRequirement, fork_choice_prefers_block,
};
use std::collections::{BTreeMap, BTreeSet};
/// Blocks connected in one job, whose writes wait for the disk together.
pub const CONNECT_BATCH: usize = 32;
/// The wait after a body's first failed fetch; each further one doubles it,
/// up to the cap. Milliseconds.
pub const BODY_RETRY_BASE: i64 = 1_000;
pub const BODY_RETRY_CAP: i64 = 60_000;
/// The wait after `attempts` failed fetches.
pub(super) fn retry_wait(attempts: u32, base: i64, cap: i64) -> i64 {
    let multiplier = 1i64 << attempts.saturating_sub(1).min(20);
    base.max(0).saturating_mul(multiplier).min(cap.max(0))
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parked {
    pub not_before: i64,
    pub attempts: u32,
}
#[derive(Debug, Clone, Default)]
pub struct BodyPipeline {
    pub requested: BTreeSet<String>,
    pub arrived: BTreeSet<String>,
    /// The run being connected, in parent order.
    pub connecting: Vec<String>,
    pub parked: BTreeMap<String, Parked>,
    pub awaiting_parent: BTreeMap<String, CrossChainEvidenceRequirement>,
    /// Requested bodies woken while their fetch ran: one that then ends
    /// unavailable is asked for again at once.
    woken: BTreeSet<String>,
}
#[derive(Debug, Clone)]
pub enum BodyEffect {
    Fetch(String),
    Cancel(String),
    /// Blocks each built on the one before.
    Connect(Vec<ConnectJob>),
}
pub(super) fn by_weight(tree: &ChainTree, mut hashes: Vec<String>) -> Vec<String> {
    hashes.sort_by(|a, b| {
        tree.subtree_work(b)
            .cmp(&tree.subtree_work(a))
            .then_with(|| {
                if a == b {
                    std::cmp::Ordering::Equal
                } else if fork_choice_prefers_block(a, b) {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            })
    });
    hashes
}
pub fn best_window(tree: &ChainTree, count: usize) -> Vec<String> {
    let start = tree
        .executed_prefix()
        .and_then(|prefix| tree.height(prefix))
        .map(|height| height as usize + 1)
        .unwrap_or(0);
    tree.canonical_path()
        .iter()
        .skip(start)
        .take(count)
        .cloned()
        .collect()
}

pub fn fork_children(tree: &ChainTree) -> Vec<String> {
    let mut wanted = vec![];
    let mut candidates = tree
        .executed_prefix()
        .map(|p| tree.children(p))
        .unwrap_or_else(|| tree.genesis_roots());
    loop {
        let children = by_weight(
            tree,
            candidates
                .into_iter()
                .filter(|h| tree.is_executed(h) || !tree.is_excluded_root(h))
                .collect(),
        );
        wanted.extend(
            children
                .iter()
                .take_while(|h| !tree.is_executed(h))
                .cloned(),
        );
        let Some(executed) = children.iter().find(|h| tree.is_executed(h)) else {
            return wanted;
        };
        candidates = tree.children(executed);
    }
}
pub fn body_window(tree: &ChainTree, count: usize) -> Vec<String> {
    let mut result = fork_children(tree);
    for h in best_window(tree, count) {
        if !result.contains(&h) {
            result.push(h)
        }
    }
    result
}
pub fn next_to_connect(tree: &ChainTree, count: usize) -> Vec<String> {
    connectable(tree, &body_window(tree, count))
        .cloned()
        .collect()
}
/// The blocks of `window` whose parent is executed.
pub fn connectable<'a>(
    tree: &'a ChainTree,
    window: &'a [String],
) -> impl Iterator<Item = &'a String> {
    window
        .iter()
        .filter(|h| tree.parent(h).is_none_or(|p| tree.is_executed(p)))
}
pub fn connect_distances(tree: &ChainTree, count: usize) -> BTreeMap<String, u64> {
    let window = body_window(tree, count);
    let held: BTreeSet<_> = window.iter().map(String::as_str).collect();
    let mut result = BTreeMap::new();
    for hash in &window {
        let mut at = hash.as_str();
        let mut seen = BTreeSet::new();
        while let Some(parent) = tree.parent(at) {
            if !seen.insert(parent) || !held.contains(parent) || tree.is_executed(parent) {
                break;
            }
            at = parent;
        }
        let distance = tree.height(hash).unwrap_or(0).saturating_sub(
            tree.height(at)
                .unwrap_or_else(|| tree.height(hash).unwrap_or(0)),
        );
        result.insert(hash.clone(), distance);
    }
    result
}
impl BodyPipeline {
    /// Whether the next two blocks after the executed prefix on the best chain
    /// have their bodies here, waiting on nothing but their connects. While
    /// they do the level is syncing and is not mined: work on its tip extends
    /// a chain it is about to leave. One block arriving leaves it mined.
    pub fn holds_backlog(&self, tree: &ChainTree) -> bool {
        let next = best_window(tree, 2);
        next.len() == 2
            && next.iter().all(|cid| {
                !self.parked.contains_key(cid)
                    && (self.connecting.contains(cid)
                        || self.arrived.contains(cid) && !self.awaiting_parent.contains_key(cid))
            })
    }
    pub fn next_retry(&self, now: i64) -> Option<i64> {
        self.parked
            .values()
            .map(|p| p.not_before)
            .filter(|t| *t > now)
            .min()
    }
    pub fn body_fetched(&mut self, tree: &ChainTree, cid: &str) {
        self.woken.remove(cid);
        if self.requested.remove(cid) {
            self.arrived.insert(cid.into());
            self.wake_parent(tree, cid);
        }
    }
    /// Whoever built on a block held its body, so a block that is weighed or
    /// arrives ends its parent's wait. A hint, never a verdict.
    pub fn wake_parent(&mut self, tree: &ChainTree, cid: &str) {
        if let Some(parent) = tree.parent(cid) {
            self.end_wait(parent);
        }
    }
    /// A peer that may hold this level's content connected: every waiting
    /// body is asked for again at once.
    pub fn provider_joined(&mut self) {
        let waiting: BTreeSet<_> = self.parked.keys().chain(&self.requested).cloned().collect();
        for cid in waiting {
            self.end_wait(&cid);
        }
    }
    /// The attempts are kept, so a body that fails again waits as long as it
    /// would have.
    fn end_wait(&mut self, cid: &str) {
        if self.requested.contains(cid) {
            self.woken.insert(cid.into());
        }
        if let Some(parked) = self.parked.get_mut(cid) {
            parked.not_before = 0;
        }
    }
    pub fn parent_facts_present(&mut self, blocks: &[String]) {
        for cid in blocks {
            self.awaiting_parent.remove(cid);
        }
    }
    /// Availability failure only: no invalidity fact and no peer blame. The
    /// body is no longer requested, so it is asked for again after the wait.
    pub fn park_unavailable(&mut self, cid: &str, now: i64, base: i64, cap: i64) {
        self.requested.remove(cid);
        self.connecting.retain(|c| c != cid);
        self.arrived.remove(cid);
        let attempts = self
            .parked
            .get(cid)
            .map(|p| p.attempts)
            .unwrap_or(0)
            .saturating_add(1);
        self.parked.insert(
            cid.into(),
            Parked {
                not_before: now.saturating_add(retry_wait(attempts, base, cap)),
                attempts,
            },
        );
        if self.woken.remove(cid) {
            self.end_wait(cid);
        }
    }
    pub fn await_parent(&mut self, cid: String, requirement: CrossChainEvidenceRequirement) {
        self.connecting.retain(|c| *c != cid);
        self.awaiting_parent.insert(cid, requirement);
    }
    pub fn completed(&mut self, cid: &str) {
        self.connecting.retain(|c| c != cid);
        self.arrived.remove(cid);
        self.awaiting_parent.remove(cid);
    }
    /// Blocks of a run that ended before them: their bodies are still here.
    pub fn not_connected(&mut self, blocks: &[String]) {
        self.connecting.retain(|cid| !blocks.contains(cid));
    }
    /// The first ready block of the window, then the ready ones built on it.
    /// The window lists a fork's children heaviest first.
    fn next_run(&self, tree: &ChainTree, window: &[String], batch: usize) -> Vec<String> {
        let ready: Vec<_> = window
            .iter()
            .filter(|cid| self.arrived.contains(*cid) && !self.awaiting_parent.contains_key(*cid))
            .collect();
        let Some(first) = ready.iter().find(|cid| {
            tree.parent(cid)
                .is_none_or(|p| tree.has_executed_ancestry(p))
        }) else {
            return vec![];
        };
        let mut next = BTreeMap::new();
        for cid in &ready {
            if let Some(parent) = tree.parent(cid) {
                next.entry(parent).or_insert(*cid);
            }
        }
        let mut run = vec![(*first).clone()];
        while run.len() < batch
            && let Some(child) = next.get(run[run.len() - 1].as_str())
        {
            run.push((*child).clone());
        }
        run
    }
    pub fn schedule(
        &mut self,
        tree: &ChainTree,
        count: usize,
        batch: usize,
        now: i64,
    ) -> Vec<BodyEffect> {
        let window = body_window(tree, count);
        let wanted: BTreeSet<_> = window.iter().cloned().collect();
        let mut effects: Vec<_> = self
            .requested
            .difference(&wanted)
            .cloned()
            .map(BodyEffect::Cancel)
            .collect();
        self.requested.retain(|cid| wanted.contains(cid));
        self.woken.retain(|cid| wanted.contains(cid));
        self.arrived.retain(|cid| wanted.contains(cid));
        self.parked.retain(|cid, _| wanted.contains(cid));
        self.awaiting_parent.retain(|cid, _| wanted.contains(cid));
        for cid in &window {
            if !self.requested.contains(cid)
                && !self.arrived.contains(cid)
                && self.parked.get(cid).is_none_or(|p| p.not_before <= now)
            {
                self.requested.insert(cid.clone());
                effects.push(BodyEffect::Fetch(cid.clone()));
            }
        }
        if self.connecting.is_empty() {
            let run = self.next_run(tree, &window, batch.max(1));
            let jobs: Vec<_> = run
                .iter()
                .map_while(|cid| tree.connect_job(cid, None))
                .collect();
            if !jobs.is_empty() && jobs.len() == run.len() {
                self.connecting = run;
                effects.push(BodyEffect::Connect(jobs));
            }
        }
        effects
    }
}
