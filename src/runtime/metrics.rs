//! Pinned Swift NodeMetrics Prometheus exposition (operator surface only).
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4";
use crate::core::progress::{REASONS, SyncStatus};
pub struct Chain<'a> {
    pub path: &'a str,
    pub validated_height: Option<u64>,
    pub weighed_height: Option<u64>,
    pub sync: &'a SyncStatus,
}
pub struct Sample<'a> {
    /// Every hosted chain.
    pub chains: Vec<Chain<'a>>,
    pub peers: usize,
    pub mempool_transactions: u64,
    pub process_start_time: f64,
}
fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
pub fn render(sample: &Sample<'_>) -> String {
    let label = |path: &str| format!("chain=\"{}\"", escape(path));
    let chain = label("Nexus");
    // One gauge with a value for each hosted chain.
    let each = |value: &dyn Fn(&SyncStatus) -> String| -> Vec<_> {
        let chains = sample.chains.iter();
        chains.map(|c| (label(c.path), value(c.sync))).collect()
    };
    let mut output = String::new();
    let mut family = |name: &str, help: &str, values: Vec<(String, String)>| {
        output.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
        for (labels, value) in values {
            output.push_str(&format!("{name}{{{labels}}} {value}\n"));
        }
    };
    family(
        "lattice_chain_tip_height",
        "Main-chain tip height by tier (validated, weighed); absent while awaiting genesis.",
        sample
            .chains
            .iter()
            .flat_map(|c| {
                [
                    ("validated", c.validated_height),
                    ("weighed", c.weighed_height),
                ]
                .into_iter()
                .filter_map(|(tier, height)| {
                    let labels = format!("{},tier=\"{tier}\"", label(c.path));
                    Some((labels, height?.to_string()))
                })
            })
            .collect(),
    );
    family(
        "lattice_overlay_peers",
        "Authenticated hosted-tree overlay peers; in-process parent/child links are not counted.",
        vec![(chain.clone(), sample.peers.to_string())],
    );
    family(
        "lattice_mempool_transactions",
        "Transactions in the mempool.",
        vec![(chain.clone(), sample.mempool_transactions.to_string())],
    );
    family(
        "lattice_chain_tip_advanced_timestamp_seconds",
        "When each hosted chain's executed tip last moved, in unix seconds; with tip heights below the weighed tip, an old one is a stall.",
        sample
            .chains
            .iter()
            .filter_map(|c| Some((label(c.path), c.sync.tip_advanced_at?.to_string())))
            .collect(),
    );
    family(
        "lattice_chain_blocked_on",
        "What each hosted chain's executed tip waits on: every reason (atTip, headers, proofs, parent, bodies, bodiesUnavailable, execution, stalled), 1 for the current one and 0 for the rest.",
        sample
            .chains
            .iter()
            .flat_map(|c| {
                REASONS.map(|on| {
                    let current = u8::from(on == c.sync.blocked_on);
                    (
                        format!("{},on=\"{on}\"", label(c.path)),
                        current.to_string(),
                    )
                })
            })
            .collect(),
    );
    family(
        "lattice_chain_synced",
        "Whether each hosted chain has caught up since the process started (1).",
        each(&|sync| u8::from(sync.synced).to_string()),
    );
    family(
        "lattice_chain_headers_synced",
        "Whether each hosted chain has weighed a peer's whole log since the process started (1).",
        each(&|sync| u8::from(sync.headers_synced).to_string()),
    );
    family(
        "lattice_chain_jobs_queued",
        "Each hosted chain's jobs waiting for a worker.",
        each(&|sync| sync.jobs_queued.to_string()),
    );
    family(
        "process_start_time_seconds",
        "Start time of the process since unix epoch in seconds.",
        vec![(chain, sample.process_start_time.to_string())],
    );
    output
}
