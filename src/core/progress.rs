//! What a chain's sync holds and what its tip waits on (ChainProgress.swift),
//! and whether it has caught up (ChainSelection.swift).
use super::body::{
    BODY_RETRY_BASE, BODY_RETRY_CAP, BodyPipeline, by_weight, connectable, retry_wait,
};
use super::stream::HeaderSync;
use lattice_block_tree::{ChainTree, CrossChainEvidenceRequirement};
use std::collections::BTreeSet;

/// Every value of `blocked_on`.
pub const REASONS: [&str; 8] = [
    "atTip",
    "headers",
    "proofs",
    "parent",
    "bodies",
    "bodiesUnavailable",
    "execution",
    "stalled",
];

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    /// Headers received and not yet weighed.
    pub pending_headers: usize,
    /// Child-chain headers waiting for a proof that weighs them.
    pub headers_awaiting_proof: usize,
    pub body_window: usize,
    pub bodies_requested: usize,
    /// Blocks of the window whose last fetch failed.
    pub bodies_unavailable: usize,
    /// Those whose fetch failed at least once.
    pub bodies_parked: usize,
    pub awaiting_parent_facts: usize,
    pub jobs_queued: usize,
    /// When the executed tip last moved, in unix seconds; the first after a
    /// start counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tip_advanced_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seconds_since_tip_advanced: Option<f64>,
    pub blocked_on: &'static str,
    pub headers_synced: bool,
    pub synced: bool,
}

/// One-way while the process runs, never persisted.
#[derive(Debug, Clone, Copy, Default)]
pub struct Latches {
    /// A peer's whole log has been weighed.
    pub headers_synced: bool,
    /// And the chain has caught up.
    pub synced: bool,
}

/// The parts of a chain's core its progress is read from.
pub struct Progress<'a> {
    pub tree: &'a ChainTree,
    pub sync: &'a HeaderSync,
    pub bodies: &'a BodyPipeline,
    pub pending_headers: usize,
    pub headers_awaiting_proof: usize,
}
impl Progress<'_> {
    /// `tip` is the executed tip, empty before there is one, and `window` the
    /// chain's body window. Also why the block after the tip waits, when its
    /// last fetch or connect failed.
    pub fn status(&self, tip: &str, window: &[String]) -> (SyncStatus, Option<String>) {
        let next: Vec<_> = connectable(self.tree, window).collect();
        let after_tip = next
            .iter()
            .find(|cid| self.tree.parent(cid).unwrap_or("") == tip)
            .copied();
        let status = SyncStatus {
            pending_headers: self.pending_headers,
            headers_awaiting_proof: self.headers_awaiting_proof,
            body_window: window.len(),
            bodies_requested: self.bodies.requested.len(),
            bodies_unavailable: window.iter().filter(|cid| self.unavailable(cid)).count(),
            bodies_parked: self.bodies.parked.len(),
            awaiting_parent_facts: self
                .bodies
                .awaiting_parent
                .keys()
                .filter(|cid| self.awaits_parent(cid))
                .count(),
            blocked_on: if tip != self.tree.canonical_tip() {
                after_tip
                    .or(next.first().copied())
                    .map_or("stalled", |cid| self.waits_on(cid))
            } else if self.headers_awaiting_proof > 0 {
                "proofs"
            } else if self.pending_headers > 0 {
                "headers"
            } else {
                "atTip"
            },
            ..Default::default()
        };
        let waiting = after_tip.and_then(|cid| {
            let why = if self.unavailable(cid) {
                "not obtained from any peer"
            } else if self.bodies.awaiting_parent.contains_key(cid) {
                "not connected: crossChainEvidenceRequired"
            } else {
                return None;
            };
            Some(format!("body of {cid}: {why}"))
        });
        (status, waiting)
    }
    fn held(&self, cid: &str) -> bool {
        self.bodies.arrived.contains(cid) || self.bodies.connecting.iter().any(|c| c == cid)
    }
    fn unavailable(&self, cid: &str) -> bool {
        self.bodies.parked.contains_key(cid) && !self.held(cid)
    }
    /// It needs a block of the parent chain, not a proof of its own work.
    fn awaits_parent(&self, cid: &str) -> bool {
        matches!(
            self.bodies.awaiting_parent.get(cid),
            Some(CrossChainEvidenceRequirement::ParentStateContinuity(_))
        )
    }
    fn waits_on(&self, cid: &str) -> &'static str {
        if self.awaits_parent(cid) {
            "parent"
        } else if self.bodies.awaiting_parent.contains_key(cid) {
            "proofs"
        } else if self.held(cid) {
            "execution"
        } else if self.bodies.parked.contains_key(cid) {
            "bodiesUnavailable"
        } else if self.bodies.requested.contains(cid) {
            "bodies"
        } else {
            "stalled"
        }
    }
    /// The latches, as this chain leaves them now. Only the log of a peer
    /// that runs this chain counts: any other answers with an empty log of no
    /// id. A body no peer has had for long does not hold `synced` back.
    pub fn latched(&self, before: Latches, tip: &str, parent_caught_up: bool) -> Latches {
        if before.synced {
            return before;
        }
        let read = self.sync.peers.iter().any(|(peer, state)| {
            state.read_to_end
                && !state.more
                && state.holes.is_empty()
                && self
                    .sync
                    .cursors
                    .get(&peer.key)
                    .is_some_and(|c| !c.log_id.is_empty())
        });
        if !read || self.tree.canonical_tip().is_empty() {
            return before;
        }
        Latches {
            headers_synced: true,
            synced: self.caught_up(tip, parent_caught_up),
        }
    }
    /// Whether the executed tip is the best tip, or the heaviest whose bodies
    /// can be had.
    pub fn caught_up(&self, tip: &str, parent_caught_up: bool) -> bool {
        !tip.is_empty()
            && (tip == self.tree.canonical_tip()
                || tip == self.heaviest_obtainable_tip(parent_caught_up))
    }
    /// A block that cannot be executed here for now: no peer has had its body
    /// until the retry reached its longest wait, or it needs a parent fact
    /// that a parent which has caught up does not have.
    fn unobtainable(&self, cid: &str, parent_caught_up: bool) -> bool {
        if self.tree.is_executed(cid) {
            return false;
        }
        parent_caught_up && self.awaits_parent(cid)
            || !self.bodies.requested.contains(cid)
                && !self.bodies.arrived.contains(cid)
                && self.bodies.parked.get(cid).is_some_and(|p| {
                    retry_wait(p.attempts, BODY_RETRY_BASE, BODY_RETRY_CAP) >= BODY_RETRY_CAP
                })
    }
    /// Fork choice's tip with every such block, and all built on it, left out.
    fn heaviest_obtainable_tip(&self, parent_caught_up: bool) -> String {
        let path = self.tree.canonical_path();
        let missing: BTreeSet<_> = self
            .bodies
            .parked
            .keys()
            .chain(self.bodies.awaiting_parent.keys())
            .filter(|cid| self.unobtainable(cid, parent_caught_up))
            .filter_map(|cid| self.tree.height(cid).map(|h| (h as usize, cid)))
            .filter(|(height, cid)| path.get(*height) == Some(*cid))
            .collect();
        let Some((lowest, _)) = missing.first() else {
            return self.tree.canonical_tip().to_owned();
        };
        let preferred = |blocks: Vec<String>| {
            let had = blocks
                .into_iter()
                .filter(|cid| {
                    !self.unobtainable(cid, parent_caught_up)
                        && (self.tree.is_executed(cid) || !self.tree.is_excluded_root(cid))
                })
                .collect();
            by_weight(self.tree, had).into_iter().next()
        };
        let start = lowest.checked_sub(1).map(|height| path[height].clone());
        let Some(mut tip) = start.or_else(|| preferred(self.tree.genesis_roots())) else {
            return String::new();
        };
        while let Some(next) = preferred(self.tree.children(&tip)) {
            tip = next;
        }
        tip
    }
}
