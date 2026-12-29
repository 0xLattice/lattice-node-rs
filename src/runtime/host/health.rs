//! Immutable read snapshots: HTTP never enters the command queue or replays the
//! journal. Publication follows completed actor work and durable recovery.
use super::*;
use crate::core::{body::connectable, progress::SyncStatus, work::TemplateError};
use lattice_block_tree::ChainTree;
use std::sync::RwLock;

/// What one chain answers: `/health`, and the `sync` of `/status`.
#[derive(Clone, Default)]
struct Published {
    health: Value,
    sync: SyncStatus,
}
/// What this process has seen of a hosted chain.
#[derive(Default)]
pub(super) struct Seen {
    synced: bool,
    tip: String,
    tip_advanced_at: Option<f64>,
    /// Caught up as its last step left it: what its children ask of it.
    caught_up: bool,
}
type Windows = BTreeMap<Vec<String>, Vec<String>>;
#[derive(Clone, Default)]
pub(super) struct PublishedHealth(
    Arc<RwLock<BTreeMap<String, Published>>>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<tokio::sync::watch::Sender<String>>,
);
impl PublishedHealth {
    pub(super) fn read(&self, route: &str) -> (u16, Value) {
        let query = route.split_once('?').map_or("", |(_, q)| q);
        let path = form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "chainPath")
            .map_or_else(|| "Nexus".into(), |(_, value)| value.into_owned());
        // Deliberately exact: an unhosted path, even with retained facts, is 404.
        match self.0.read().unwrap().get(&path).cloned() {
            Some(chain) => (200, chain.health),
            None => (404, json!({"error":{"message":"unknownChain"}})),
        }
    }
}
fn snapshot(
    tree: &ChainTree,
    tip: &str,
    path: &[String],
    genesis: &str,
    count: usize,
    bytes: usize,
) -> Value {
    let mut value = json!({
        "phase":if tip.is_empty() {"awaitingGenesis"} else {"active"},
        "chainPath":path,"nexusGenesisCID":genesis,
        "mempoolCount":count,"mempoolBytes":bytes
    });
    if !tip.is_empty() {
        value["height"] = json!(tree.height(tip).unwrap_or(0).to_string());
        value["tipCID"] = json!(tip);
    }
    if let Some(height) = tree.height(tree.canonical_tip()) {
        value["bestHeaderHeight"] = json!(height.to_string());
    }
    value
}
impl Host {
    /// Why no template is built now.
    pub(super) fn template_refusal(&self) -> Option<TemplateError> {
        if self.chain.holds_backlog() {
            Some(TemplateError::Executing)
        } else if !self.mining.state().template_request_available() {
            Some(TemplateError::Busy)
        } else {
            None
        }
    }
    /// The digest a template built now would carry. Selection runs only when
    /// a tip, a pool, or what is mined changes.
    pub(super) fn template_digest(&mut self) -> String {
        use crate::runtime::merged_template::{DigestLevel, merged_template_digest};
        let mined = !self.chain.holds_backlog();
        let unmined = self.unmined_children();
        let root = self.mining.state();
        let mut key = format!("{mined}/{}/{}", root.tip_cid(), root.mempool().version());
        let mut levels = vec![];
        for path in self.levels.ordered() {
            if !mined || unmined.contains(&path) {
                continue;
            }
            let tree = self.levels.get(&path).unwrap().tree();
            let tip = tree.heaviest_executed_tip(&BTreeSet::new());
            let tip = if tree.is_executed(&tip) {
                tip
            } else {
                String::new()
            };
            let weighed = !tree.canonical_tip().is_empty();
            let pool = self.child_mining.get(&path).map(|m| m.core.state());
            let version = pool.map_or(0, |s| s.mempool().version());
            key += &format!("\n{}:{tip}/{weighed}/{version}", path.join("/"));
            levels.push((path, tip, weighed, pool));
        }
        if key != self.digest.0 {
            let next: Vec<_> = levels
                .iter()
                .map(|(.., pool)| pool.map(|s| s.next_block()).unwrap_or_default())
                .collect();
            let (tip, own) = if mined {
                (root.tip_cid(), root.next_block())
            } else {
                ("", vec![])
            };
            let levels = levels
                .iter()
                .zip(&next)
                .map(|((path, tip, weighed, _), transactions)| DigestLevel {
                    path,
                    tip,
                    weighed: *weighed,
                    transactions,
                })
                .collect();
            self.digest = (key, merged_template_digest(tip, &own, levels));
        }
        self.digest.1.clone()
    }
    /// Whether the chain has caught up since the start. Until then a peer's
    /// transaction is ignored: its verdict would be read on a tip about to move.
    pub(super) fn takes_peer_transactions(&self, path: &[String]) -> bool {
        self.seen.get(path).is_some_and(|seen| seen.synced)
    }
    pub(super) fn tips(&self) -> Vec<String> {
        self.seen.values().map(|seen| seen.tip.clone()).collect()
    }
    /// Every hosted chain's body window.
    pub(super) fn body_windows(&self) -> Windows {
        let mut windows = Windows::from([(vec!["Nexus".into()], self.chain.body_window())]);
        for path in self.levels.ordered() {
            let window = self.levels.get(&path).unwrap().body_window();
            windows.insert(path, window);
        }
        windows
    }
    /// Blocks that can connect next are fetched first, and fetched bodies are
    /// kept in the order their connects need them.
    pub(super) fn order_acquisitions(&mut self, windows: &Windows) {
        let mut next = BTreeSet::new();
        let mut distances = BTreeMap::new();
        for (path, window) in windows {
            let tree = match self.levels.get(path) {
                Some(level) => level.tree(),
                None => self.chain.tree(),
            };
            next.extend(connectable(tree, window).cloned());
            for (distance, cid) in window.iter().enumerate() {
                distances
                    .entry(cid.clone())
                    .and_modify(|d: &mut usize| *d = (*d).min(distance))
                    .or_insert(distance);
            }
        }
        self.network.prioritize_acquisitions(next);
        self.content_cache.lock().unwrap().order(distances);
    }
    /// This chain's jobs waiting for a worker.
    fn jobs_queued(&self, path: &[String]) -> usize {
        self.queue
            .iter()
            .filter(|work| match work {
                Work::RootConnect(_) | Work::Mining(_) => path.len() == 1,
                Work::ChildConnect(of, _) | Work::ChildMining(of, _) => of == path,
                _ => false,
            })
            .count()
    }
    /// Moves the chain's latches and tip time, and returns what it answers.
    fn observe(&mut self, path: &[String], window: &[String]) -> Published {
        let level = self.levels.get(path);
        let (progress, pool) = match level {
            Some(level) => (
                level.progress(),
                self.child_mining.get(path).map(|m| m.core.state()),
            ),
            None => (self.chain.progress(), Some(self.mining.state())),
        };
        // A root has no parent to wait for.
        let parent = self.seen.get(&path[..path.len() - 1]);
        let parent_caught_up = parent.is_none_or(|p| p.synced && p.caught_up);
        let tip = progress.tree.heaviest_executed_tip(&BTreeSet::new());
        let (mut sync, waiting) = progress.status(&tip, window);
        let before = self.seen.get(path);
        let synced = progress.synced(before.is_some_and(|b| b.synced), &tip, parent_caught_up);
        let caught_up = synced && progress.caught_up(&tip, parent_caught_up);
        let tip_advanced_at = match before {
            Some(seen) if seen.tip == tip => seen.tip_advanced_at,
            _ => (!tip.is_empty()).then(|| now() as f64 / 1000.),
        };
        sync.jobs_queued = self.jobs_queued(path);
        sync.tip_advanced_at = tip_advanced_at;
        sync.synced = synced;
        let mut health = snapshot(
            progress.tree,
            &tip,
            path,
            &self.genesis,
            pool.map_or(0, |p| p.mempool().count()),
            pool.map_or(0, |p| p.mempool().byte_count()),
        );
        if let Some(waiting) = waiting {
            health["waiting"] = json!(waiting);
        }
        self.seen.insert(
            path.to_vec(),
            Seen {
                synced,
                tip,
                tip_advanced_at,
                caught_up,
            },
        );
        Published { health, sync }
    }
    pub(super) fn publish_health(&mut self, windows: &Windows) {
        let digest = self.template_digest();
        self.health.2.send_if_modified(|published| {
            let changed = *published != digest;
            *published = digest;
            changed
        });
        self.seen.retain(|path, _| windows.contains_key(path));
        // A path sorts after its parent, whose latches it reads.
        let values = windows
            .iter()
            .map(|(path, window)| (path.join("/"), self.observe(path, window)))
            .collect();
        // Compute first; readers hold this lock only to clone a small DTO.
        *self.health.0.write().unwrap() = values;
        self.health.1.store(
            self.network.peers().len(),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    /// `/status`: what the chain's last step published, and this process.
    pub(super) fn status(&self, path: &[String]) -> Option<Value> {
        let Published { health, mut sync } = self
            .health
            .0
            .read()
            .unwrap()
            .get(&path.join("/"))
            .cloned()?;
        sync.seconds_since_tip_advanced = sync
            .tip_advanced_at
            .map(|at| (now() as f64 / 1000. - at).max(0.));
        let mut value = health;
        value["version"] = json!(crate::VERSION);
        value["startedAt"] = json!(self.started_at);
        value["sync"] = json!(sync);
        Some(value)
    }
    pub(super) fn root_status(&mut self) -> Value {
        let mut value = self.status(&["Nexus".into()]).unwrap_or_default();
        value["templateDigest"] = json!(self.template_digest());
        value["revision"] = json!(self.chain.tree().current_revision().to_string());
        value
    }
}

impl HostHandle {
    /// The template digest now, then each new one, until the node stops. A
    /// slow reader skips to the latest.
    pub fn mining_events(&self) -> futures_util::stream::BoxStream<'static, String> {
        let digests = self.health.2.subscribe();
        let commands = self.commands.clone();
        Box::pin(futures_util::stream::unfold(
            (digests, commands, true),
            |(mut digests, commands, first)| async move {
                if !first {
                    tokio::select! {
                        changed = digests.changed() => changed.ok()?,
                        _ = commands.closed() => return None,
                    }
                }
                let digest = digests.borrow_and_update().clone();
                Some((digest, (digests, commands, false)))
            },
        ))
    }
    /// Root operator metrics from published state, never the actor mailbox.
    pub fn metrics(&self, process_start_time: f64) -> String {
        let values = self.health.0.read().unwrap();
        let height = |chain: &Published, field: &str| chain.health[field].as_str()?.parse().ok();
        super::super::metrics::render(&super::super::metrics::Sample {
            chains: values
                .iter()
                .map(|(path, chain)| super::super::metrics::Chain {
                    path,
                    validated_height: height(chain, "height"),
                    weighed_height: height(chain, "bestHeaderHeight"),
                    sync: &chain.sync,
                })
                .collect(),
            peers: self.health.1.load(std::sync::atomic::Ordering::Relaxed),
            mempool_transactions: values
                .get("Nexus")
                .and_then(|chain| chain.health["mempoolCount"].as_u64())
                .unwrap_or(0),
            process_start_time,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lattice_block_tree::{BlockImportBatch, ChainBlockFact, ChainFact, ChainWorkFact};
    use lattice_primitives::{ChainRuntimeContext, StateDiff};
    fn cid(name: &str) -> String {
        lattice_cashew::cid_for_bytes(0x71, name.as_bytes())
    }
    // Trusted journal fixtures exercise selection, not network admission.
    fn batch(
        name: &str,
        parent: Option<&str>,
        height: u64,
        work: u64,
        executed: bool,
    ) -> Vec<BlockImportBatch> {
        let hash = cid(name);
        let facts = vec![
            ChainFact::Block(Box::new(ChainBlockFact {
                block_hash: hash.clone(),
                parent_block_hash: parent.map(cid),
                block_height: height,
                post_state_cid: cid(&format!("post/{name}")),
                prev_state_cid: parent
                    .map(|p| cid(&format!("post/{p}")))
                    .unwrap_or_else(|| cid("empty")),
                parent_state_cid: Some(cid("parent-state")),
                spec_cid: cid("spec"),
                target: "ff".into(),
                next_target: "ff".into(),
                timestamp: height as i64,
                state_diff: StateDiff::default(),
                child_commitments: None,
            })),
            ChainFact::Work(ChainWorkFact {
                block_hash: hash.clone(),
                contribution: serde_json::from_value(
                    json!({"id":cid(&format!("grind/{name}")),"work":format!("{work:064x}")}),
                )
                .unwrap(),
            }),
        ];
        let mut batches = vec![serde_json::from_value(json!({"facts":facts})).unwrap()];
        if executed {
            batches.push(BlockImportBatch::validation(hash));
        }
        batches
    }
    #[test]
    fn snapshot_uses_executed_selection_and_canonical_header_height() {
        let path = vec!["Nexus".into()];
        let batches = [
            batch("g", None, 0, 1, true),
            batch("a", Some("g"), 1, 10, true),
            batch("a2", Some("a"), 2, 1, true),
            batch("b", Some("g"), 1, 100, false),
        ]
        .concat();
        let tree = ChainTree::restore(
            &batches,
            0,
            ChainRuntimeContext::new(path.clone(), Some(&cid("g"))).unwrap(),
        )
        .unwrap();
        assert_eq!(tree.canonical_tip(), cid("b"));
        let tip = tree.heaviest_executed_tip(&BTreeSet::new());
        let value = snapshot(&tree, &tip, &path, &cid("g"), 3, 99);
        assert_eq!(value["tipCID"], cid("a2"));
        assert_eq!(value["height"], "2");
        assert_eq!(value["bestHeaderHeight"], "1");
        assert_eq!(value["mempoolCount"], 3);
        assert!(value.get("templateDigest").is_none());
        assert!(value.get("revision").is_none());
    }
    #[test]
    fn exact_hosted_scopes_are_independent_of_actor_capacity() {
        let path = vec!["Nexus".into(), "Alpha".into()];
        let empty = ChainTree::empty(ChainRuntimeContext::new(path.clone(), None).unwrap());
        let value = snapshot(&empty, "", &path, &cid("g"), 0, 0);
        assert_eq!(value["phase"], "awaitingGenesis");
        assert!(value.get("height").is_none());
        assert!(value.get("tipCID").is_none());
        assert!(value.get("bestHeaderHeight").is_none());
        let published = PublishedHealth::default();
        published.0.write().unwrap().insert(
            "Nexus/Alpha".into(),
            Published {
                health: value.clone(),
                ..Default::default()
            },
        );
        let (commands, _unpolled_actor) = mpsc::channel(1);
        commands.try_send(Command::Shutdown).unwrap();
        let handle = HostHandle {
            commands,
            health: published.clone(),
            storage: Default::default(),
            client_reads: Arc::new(tokio::sync::Semaphore::new(1)),
        };
        assert_eq!(
            handle.health("/health?chainPath=Nexus%2FAlpha"),
            (200, value)
        );
        let metrics = handle.metrics(123.5);
        assert!(metrics.contains("process_start_time_seconds{chain=\"Nexus\"} 123.5"));
        assert!(!metrics.contains("lattice_chain_tip_height{"));
        for path in ["Nexus//Alpha", "Nexus/Alpha/", "Nexus/Beta", ""] {
            assert_eq!(handle.health(&format!("/health?chainPath={path}")).0, 404);
        }
        published.0.write().unwrap().clear();
        assert_eq!(handle.health("/health?chainPath=Nexus/Alpha").0, 404);
    }
}
