//! Worker-owned dependency leases with an on-disk reachability frontier.
use super::*;
use lattice_cashew::{
    ContentSource, SerializedVolume,
    cbor::{self, CborValue},
};
use lattice_primitives::{Block, BlockHeader};
use lattice_volume_broker::{DiskReadSnapshot, RetainedRootBroker};
use std::sync::Arc;

pub(crate) struct ConnectionContent {
    snapshot: Arc<DiskReadSnapshot>,
    lease: ContentLease,
}
/// The retained content alone. A snapshot is an open read transaction, and
/// while one is open the database's log cannot be reused.
pub(crate) struct ContentLease {
    state_jobs: Mutex<BTreeSet<String>>,
    read_job: String,
    original_jobs: Vec<String>,
    unwritten: Mutex<Unwritten>,
    storage: Arc<NodeStorage>,
}
/// What a preservation has yet to write: written together, as each commit
/// waits for the disk, and before it takes much memory.
#[derive(Default)]
struct Unwritten {
    volumes: BTreeMap<String, SerializedVolume>,
    jobs: BTreeMap<String, BTreeSet<String>>,
    /// Those the store itself supplied, whole.
    stored: BTreeSet<String>,
    bytes: usize,
}
impl Unwritten {
    const LIMIT: usize = 8 << 20;
    fn add(
        &mut self,
        storage: &NodeStorage,
        job: &str,
        volumes: impl IntoIterator<Item = SerializedVolume>,
    ) -> Result<(), StoreError> {
        let roots = self.jobs.entry(job.into()).or_default();
        for volume in volumes {
            roots.insert(volume.root.clone());
            if !self.volumes.contains_key(&volume.root) {
                self.bytes += volume.entries.values().map(Vec::len).sum::<usize>();
                self.volumes.insert(volume.root.clone(), volume);
            }
        }
        if self.bytes > Self::LIMIT {
            self.write(storage)?;
        }
        Ok(())
    }
    fn write(&mut self, storage: &NodeStorage) -> Result<(), StoreError> {
        let Self {
            volumes,
            jobs,
            stored,
            ..
        } = std::mem::take(self);
        if volumes.is_empty() {
            return Ok(());
        }
        storage.cache_batch(&volumes.into_values().collect::<Vec<_>>(), &jobs, &stored)
    }
}
struct StateWalk<'a> {
    db: &'a Connection,
    source: &'a Sources<'a>,
    unwritten: &'a mut Unwritten,
    /// What was fetched and is not come upon yet.
    unreached: &'a mut BTreeSet<String>,
    /// Whether kept state is gone through too.
    whole: bool,
    /// Whether this is for what a first time did not reach.
    again: bool,
}
struct Sources<'a> {
    snapshot: &'a DiskReadSnapshot,
    /// In the order of their roots.
    volumes: &'a [SerializedVolume],
    entries: BTreeMap<&'a str, &'a [u8]>,
    failure: Mutex<Option<lattice_volume_broker::Error>>,
}
impl ContentSource for Sources<'_> {
    fn fetch(&self, cid: &str) -> Result<Vec<u8>, lattice_cashew::Error> {
        if let Some(bytes) = self.entries.get(cid) {
            return Ok(bytes.to_vec());
        }
        self.snapshot
            .fetch_data(&[cid.to_owned()].into_iter().collect())
            .map_err(|e| {
                *self.failure.lock().unwrap() = Some(e);
                lattice_cashew::Error::MissingContent(cid.into())
            })?
            .remove(cid)
            .ok_or_else(|| lattice_cashew::Error::MissingContent(cid.into()))
    }
}
impl Sources<'_> {
    fn check(&self) -> Result<(), StoreError> {
        match self.failure.lock().unwrap().take() {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }
}
impl ConnectionContent {
    pub(crate) fn new(
        snapshot: impl Into<Arc<DiskReadSnapshot>>,
        storage: Arc<NodeStorage>,
        cid: &str,
        original_jobs: Vec<String>,
    ) -> Self {
        Self {
            snapshot: snapshot.into(),
            lease: ContentLease {
                state_jobs: Mutex::new(BTreeSet::new()),
                read_job: format!("connection-read-{cid}"),
                original_jobs,
                unwritten: Mutex::default(),
                storage,
            },
        }
    }
    pub(crate) fn into_lease(self) -> ContentLease {
        self.lease
    }
    /// Takes over the pins of a body it was given.
    pub(crate) fn own(&mut self, jobs: Vec<String>) {
        self.lease.original_jobs.extend(jobs);
    }
    pub(crate) fn snapshot(&self) -> &DiskReadSnapshot {
        &self.snapshot
    }
    #[cfg(test)]
    pub(crate) fn preserve(&self, header: &BlockHeader) -> Result<(), StoreError> {
        self.preserve_acquired(header, &[], &BTreeMap::new())
    }
    /// The block itself, which a child of it is connected against.
    pub(crate) fn preserve_block(&self, cid: &str) -> Result<(), StoreError> {
        if let Some(volume) = self.snapshot.fetch_volume(cid)? {
            self.lease
                .storage
                .cache_volumes(&self.lease.read_job, &[volume])?;
        }
        Ok(())
    }
    pub(crate) fn preserve_acquired(
        &self,
        header: &BlockHeader,
        acquired: &[SerializedVolume],
        reads: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), StoreError> {
        self.gather(header, acquired, reads, &reads.keys().cloned().collect())?;
        self.write_gathered()
    }
    /// Leases all that was gathered, in one write.
    pub(crate) fn write_gathered(&self) -> Result<(), StoreError> {
        self.lease
            .unwritten
            .lock()
            .unwrap()
            .write(&self.lease.storage)
    }
    /// Of the state it leaves out what is kept for good, with all below it.
    /// Unless some of what was `fetched` is then not reached: that may be what
    /// was missing below, so all of the state is gone through.
    pub(crate) fn gather(
        &self,
        header: &BlockHeader,
        acquired: &[SerializedVolume],
        reads: &BTreeMap<String, Vec<u8>>,
        fetched: &BTreeSet<String>,
    ) -> Result<(), StoreError> {
        let mut owned = acquired.to_vec();
        owned.extend(lattice_cashew::volume::serialize_recursive(header, &())?);
        owned.sort_by(|a, b| a.root.cmp(&b.root));
        let source = Sources {
            snapshot: &self.snapshot,
            volumes: &owned,
            failure: Mutex::new(None),
            entries: reads
                .iter()
                .map(|(c, b)| (c.as_str(), b.as_slice()))
                .chain(
                    owned
                        .iter()
                        .flat_map(|v| v.entries.iter().map(|(c, b)| (c.as_str(), b.as_slice()))),
                )
                .collect(),
        };
        self.lease
            .storage
            .record_serving_bundle(&header.raw_cid, &source);
        let db = Connection::open("")?;
        db.execute_batch("PRAGMA temp_store=FILE; PRAGMA cache_size=-1024; PRAGMA journal_mode=OFF; CREATE TABLE frontier(root TEXT PRIMARY KEY,done INTEGER NOT NULL DEFAULT 0); CREATE INDEX ready ON frontier(done,root); CREATE TABLE states(state TEXT,root TEXT,header BLOB,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(state,root)); CREATE INDEX state_ready ON states(state,done,root); CREATE INDEX state_root ON states(root,done);")?;
        let mut unwritten = self.lease.unwritten.lock().unwrap();
        let mut unreached = fetched.clone();
        let mut walk = StateWalk {
            db: &db,
            source: &source,
            unwritten: &mut unwritten,
            unreached: &mut unreached,
            whole: self.lease.storage.retention_policy().state != StateRetention::All,
            again: false,
        };
        if let Some(block) = header.node.as_deref() {
            self.preserve_states(&mut walk, block)?;
        }
        db.prepare_cached("INSERT INTO frontier(root) VALUES(?1)")?
            .execute([&header.raw_cid])?;
        let mut blocks = vec![];
        loop {
            let root: Option<String> = db
                .prepare_cached("SELECT root FROM frontier WHERE done=0 ORDER BY root LIMIT 1")?
                .query_row([], |r| r.get(0))
                .optional()?;
            let Some(root) = root else {
                break;
            };
            db.prepare_cached("UPDATE frontier SET done=1 WHERE root=?1")?
                .execute([&root])?;
            let volume = match self.snapshot.fetch_volume(&root)? {
                Some(volume) => {
                    walk.unwritten.stored.insert(root.clone());
                    Some(volume)
                }
                None => match owned.binary_search_by(|v| v.root.cmp(&root)) {
                    Ok(index) => Some(owned[index].clone()),
                    Err(_) => match self.snapshot.fetch_covering_volume(&root)? {
                        Some(volume) => Some(volume),
                        None => owned
                            .iter()
                            .find(|v| v.entries.contains_key(&root))
                            .cloned()
                            .or_else(|| leaf_read_volume(&root, reads)),
                    },
                },
            };
            let Some(volume) = volume else {
                continue;
            };
            volume.validate()?;
            // Child bodies are anticipatory dependencies. Malformed/unavailable
            // child data cannot change the already-authenticated root verdict.
            for (cid, bytes) in &volume.entries {
                walk.unreached.remove(cid);
                if let Ok(block) = cbor::decode::<Block>(bytes) {
                    self.lease.storage.record_serving_bundle(cid, &source);
                    self.preserve_states(&mut walk, &block)?;
                    blocks.push(block);
                }
            }
            for cid in references(&volume)? {
                db.prepare_cached("INSERT OR IGNORE INTO frontier(root) VALUES(?1)")?
                    .execute([&cid])?;
            }
            walk.unwritten
                .add(&self.lease.storage, &self.lease.read_job, [volume])?;
        }
        if !walk.whole && !walk.unreached.is_empty() {
            (walk.whole, walk.again) = (true, true);
            db.prepare_cached("DELETE FROM states")?.execute([])?;
            for block in header.node.as_deref().into_iter().chain(&blocks) {
                self.preserve_states(&mut walk, block)?;
            }
        }
        Ok(())
    }
    /// The state a block leaves, which is its chain's once it is admitted, and
    /// those it reads.
    fn preserve_states(&self, walk: &mut StateWalk<'_>, block: &Block) -> Result<(), StoreError> {
        self.preserve_state(walk, &block.post_state)?;
        for state in [&block.prev_state, &block.parent_state] {
            let job = self.state_job(state);
            // The same lease holds it already, as the state another leaves.
            if walk.again || !self.lease.state_jobs.lock().unwrap().contains(&job) {
                self.walk_state(walk, "", state, &self.lease.read_job)?;
            }
        }
        Ok(())
    }
    fn state_job(&self, state: &lattice_primitives::LatticeStateHeader) -> String {
        format!("connection-state:{}:{}", state.raw_cid, self.lease.read_job)
    }
    fn preserve_state(
        &self,
        walk: &mut StateWalk<'_>,
        state: &lattice_primitives::LatticeStateHeader,
    ) -> Result<(), StoreError> {
        let job = self.state_job(state);
        if !self.lease.state_jobs.lock().unwrap().insert(job.clone()) && !walk.again {
            return Ok(());
        }
        self.walk_state(walk, &state.raw_cid, state, &job)
    }
    /// Leases what is held of `state` for `job`. What one `group` has gone
    /// through it does not go through again; the unnamed one, for states only
    /// read, leaves out what any has.
    fn walk_state(
        &self,
        walk: &mut StateWalk<'_>,
        group: &str,
        state: &lattice_primitives::LatticeStateHeader,
        job: &str,
    ) -> Result<(), StoreError> {
        use super::retention::StateHeader;
        let StateWalk {
            db,
            source,
            unwritten,
            unreached,
            whole,
            ..
        } = walk;
        let first = StateHeader::State(state.clone());
        db.prepare_cached("INSERT OR IGNORE INTO states(state,root,header) VALUES(?1,?2,?3)")?
            .execute(params![group, first.cid(), serde_json::to_vec(&first)?])?;
        loop {
            let next: Option<(String, Vec<u8>)> = db.prepare_cached("SELECT root,header FROM states WHERE state=?1 AND done=0 ORDER BY root LIMIT 1")?.query_row([group], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
            let Some((cid, bytes)) = next else {
                break;
            };
            let walked = group.is_empty()
                && db
                    .prepare_cached("SELECT 1 FROM states WHERE root=?1 AND done=1")?
                    .exists([&cid])?;
            db.prepare_cached("UPDATE states SET done=1 WHERE state=?1 AND root=?2")?
                .execute(params![group, cid])?;
            if walked || !*whole && self.lease.storage.is_kept(&cid)? {
                continue;
            }
            let node: StateHeader = serde_json::from_slice(&bytes)?;
            // Each typed state edge is an independent Volume. Resolving one
            // node recreates its exact boundary even when only a containing
            // complete Volume supplied the raw bytes. Missing nodes stay absent.
            let materialized = node.materialize(*source);
            source.check()?;
            let Ok(mut volumes) = materialized else {
                continue;
            };
            for volume in &mut volumes {
                for cid in volume.entries.keys() {
                    unreached.remove(cid);
                }
                if let Some(existing) = self.snapshot.fetch_volume(&volume.root)? {
                    unwritten.stored.insert(volume.root.clone());
                    *volume = existing;
                } else if let Ok(at) = source
                    .volumes
                    .binary_search_by(|v| v.root.cmp(&volume.root))
                {
                    *volume = source.volumes[at].clone();
                }
            }
            let children = node.children(*source);
            source.check()?;
            let Ok(children) = children else {
                continue;
            };
            unwritten.add(&self.lease.storage, job, volumes)?;
            for child in children {
                db.prepare_cached(
                    "INSERT OR IGNORE INTO states(state,root,header) VALUES(?1,?2,?3)",
                )?
                .execute(params![
                    group,
                    child.cid(),
                    serde_json::to_vec(&child)?
                ])?;
            }
        }
        Ok(())
    }
}
impl Drop for ContentLease {
    fn drop(&mut self) {
        let jobs = self
            .original_jobs
            .iter()
            .chain(std::iter::once(&self.read_job))
            .chain(self.state_jobs.get_mut().unwrap().iter());
        let _ = self.storage.release_cached_jobs(jobs.map(String::as_str));
    }
}
impl NodeStorage {
    /// Adopt only the post-state of an actually admitted execution. Worker
    /// preparation never grants child facts or promotes speculative child state.
    pub(super) fn promote_connection_state(
        &self,
        state: &str,
        block_cid: &str,
        path: &[String],
    ) -> Result<(), StoreError> {
        let scopes = self.retention_scopes();
        let target = match self.retention_policy().state {
            StateRetention::All => scopes.chain.clone(),
            StateRetention::Tip => scopes.executed(path),
            StateRetention::None => scopes.state(path),
        };
        self.copy_connection_state(state, &target)?;
        self.copy_state_scope(&scopes.prepared(state, block_cid, path), &target)
    }
    /// Whether the chain's scope holds it, which nothing leaves while all state
    /// is kept. What it held of a state was all that there was to hold.
    fn is_kept(&self, root: &str) -> Result<bool, StoreError> {
        let root = BTreeSet::from([root.to_owned()]);
        Ok(self
            .broker
            .not_retained(&self.retention_scopes().chain, &root)?
            .is_empty())
    }
    /// The roots `promote_connection_state` takes over.
    pub(super) fn connection_state(
        &self,
        state: &str,
        block_cid: &str,
        path: &[String],
    ) -> Result<BTreeSet<String>, StoreError> {
        let scopes = self.retention_scopes();
        let mut roots = self
            .broker
            .retained_roots(&scopes.prepared(state, block_cid, path))?;
        let prefix = format!("{}:fetch:connection-state:{state}:", scopes.chain);
        for scope in self.broker.retained_scopes(&prefix)? {
            roots.extend(self.broker.retained_roots(&scope)?);
        }
        Ok(roots)
    }
    /// Preserve a prepared child candidate as read content only. This does not
    /// advance execution state or grant admission authority.
    pub(crate) fn retain_prepared_state(
        &self,
        state: &str,
        block_cid: &str,
        path: &[String],
    ) -> Result<(), StoreError> {
        path_key(path)?;
        let _turn = self.turn.lock().unwrap();
        let scopes = self.retention_scopes();
        let target = if self.retention_policy().state == StateRetention::All {
            scopes.chain.clone()
        } else {
            scopes.reads(block_cid, path)
        };
        self.copy_connection_state(state, &target)?;
        if self.retention_policy().state != StateRetention::All {
            self.copy_connection_state(state, &scopes.prepared(state, block_cid, path))?;
        }
        Ok(())
    }
    pub(super) fn copy_state_scope(&self, source: &str, target: &str) -> Result<(), StoreError> {
        let mut after = String::new();
        loop {
            let roots = self.broker.retained_roots_page(source, &after, 256)?;
            let Some(last) = roots.last().cloned() else {
                break;
            };
            self.broker.merge_retained_roots(target, &roots)?;
            self.retained_again(target, &roots);
            after = last;
        }
        Ok(())
    }
    pub(super) fn release_prepared_states(
        &self,
        cid: &str,
        path: &[String],
    ) -> Result<(), StoreError> {
        for scope in self
            .broker
            .retained_scopes(&self.retention_scopes().prepared_block_prefix(cid, path))?
        {
            let mut after = String::new();
            loop {
                let roots = self.broker.retained_roots_page(&scope, &after, 256)?;
                let Some(last) = roots.last().cloned() else {
                    break;
                };
                self.release_after_fact_commit(&scope, &roots)?;
                after = last;
            }
        }
        Ok(())
    }
    fn copy_connection_state(&self, state: &str, target: &str) -> Result<(), StoreError> {
        let prefix = format!(
            "{}:fetch:connection-state:{state}:",
            self.retention_scopes().chain
        );
        let mut after = String::new();
        loop {
            let roots = self
                .broker
                .retained_prefix_roots_page(&prefix, &after, 256)?;
            let Some(last) = roots.last().cloned() else {
                break;
            };
            self.broker.merge_retained_roots(target, &roots)?;
            self.retained_again(target, &roots);
            after = last;
        }
        Ok(())
    }
}

/// Header links are canonical {rawCID: ...} wrappers. Complete Volume manifests
/// already contain their ordinary links; only external boundaries are queued.
/// Block predecessors are excluded so this does not walk chain history, and
/// its states, which are gone through on their own.
fn references(volume: &SerializedVolume) -> Result<BTreeSet<String>, StoreError> {
    fn walk(value: &CborValue, refs: &mut BTreeSet<String>) {
        match value {
            CborValue::Map(entries) => {
                let block = ["height", "transactions", "postState", "spec"]
                    .iter()
                    .all(|name| {
                        entries
                            .iter()
                            .any(|(key, _)| matches!(key,CborValue::Text(key) if key == name))
                    });
                for (key, value) in entries {
                    if matches!(key,CborValue::Text(key) if block && ["parent", "parentState", "prevState", "postState"].contains(&key.as_str()))
                    {
                        continue;
                    }
                    if matches!(key,CborValue::Text(key) if key == "rawCID" || key == "moduleCID") {
                        if let CborValue::Text(cid) = value
                            && lattice_cashew::canonical_cid(cid).is_ok()
                        {
                            refs.insert(cid.clone());
                        }
                    } else {
                        walk(value, refs);
                    }
                }
            }
            CborValue::Array(entries) => {
                for value in entries {
                    walk(value, refs);
                }
            }
            _ => {}
        }
    }
    let mut refs = BTreeSet::new();
    for bytes in volume.entries.values() {
        // Opaque policy modules have no typed DAG links. Authenticated CBOR
        // volumes are canonical; decoding does not consult untrusted I/O.
        if let Ok(value) = cbor::decode_value(bytes) {
            walk(&value, &mut refs);
        }
    }
    refs.retain(|cid| !volume.entries.contains_key(cid));
    Ok(refs)
}

// Cache entries have no completeness manifest. Only known leaf DAG types may
// be rebuilt as exact boundaries; never promote an arbitrary singleton entry.
fn leaf_read_volume(root: &str, reads: &BTreeMap<String, Vec<u8>>) -> Option<SerializedVolume> {
    let bytes = reads.get(root)?;
    let volume = if let Ok(node) = cbor::decode::<lattice_primitives::ChainSpec>(bytes) {
        lattice_cashew::volume::serialize_boundary(&lattice_cashew::Volume::new(node).ok()?, &())
            .ok()?
    } else if let Ok(node) = cbor::decode::<lattice_primitives::WasmPolicyModule>(bytes) {
        lattice_cashew::volume::serialize_boundary(&lattice_cashew::Volume::new(node).ok()?, &())
            .ok()?
    } else {
        return None;
    };
    (volume.root == root).then_some(volume)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lattice_cashew::{Volume, volume::serialize_recursive};
    fn execution_block(
        lazy: &lattice_primitives::LatticeStateHeader,
        storage: &NodeStorage,
    ) -> Block {
        let rows: serde_json::Value = serde_json::from_str(include_str!(
            "../../../lattice-rs/crates/lattice-validation/tests/genesis-swift.json"
        ))
        .unwrap();
        let entries: BTreeMap<String, Vec<u8>> =
            serde_json::from_value(rows[0]["entries"].clone()).unwrap();
        let verified = lattice_validation::validate_root_genesis(
            &BlockHeader::from_cid(rows[0]["cid"].as_str().unwrap()).unwrap(),
            &entries,
            i64::MAX,
        )
        .unwrap();
        let mut block = verified.header().node.as_deref().unwrap().clone();
        // Exercise the real persistence hook with an unresolved output;
        // its ordinary serialization deliberately omits every state Volume.
        block.post_state = lazy.resolve(storage, None).unwrap();
        block.transactions =
            lattice_cashew::Header::new(lattice_cashew::MerkleDictionary::default()).unwrap();
        block.children = lattice_cashew::Header::new(BTreeMap::new()).unwrap();
        block
    }
    #[test]
    fn kept_content_that_was_damaged_is_repaired_by_a_block_that_fetches_it() {
        let rows: serde_json::Value = serde_json::from_str(include_str!(
            "../../../lattice-rs/crates/lattice-validation/tests/genesis-swift.json"
        ))
        .unwrap();
        let entries: BTreeMap<String, Vec<u8>> =
            serde_json::from_value(rows[0]["entries"].clone()).unwrap();
        let header = BlockHeader::from_cid(rows[0]["cid"].as_str().unwrap()).unwrap();
        let genesis =
            lattice_validation::validate_root_genesis(&header, &entries, i64::MAX).unwrap();
        let volumes = serialize_recursive(genesis.header(), &()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(NodeStorage::open(dir.path(), "genesis", "chain").unwrap());
        let kept = volumes.iter().map(|v| v.root.clone()).collect();
        storage
            .broker
            .store_retained(&volumes, &BTreeMap::from([("chain".into(), kept)]))
            .unwrap();
        let root = &genesis.header().0.raw_cid;
        Connection::open(dir.path().join("volumes.db"))
            .unwrap()
            .execute("UPDATE cas_data SET data=x'00' WHERE cid=?1", [root])
            .unwrap();
        assert!(storage.fetch_volume(root).is_none());
        let content = ConnectionContent::new(
            storage.preflight_snapshot().unwrap(),
            storage.clone(),
            "worker",
            vec![],
        );
        // The block refers to it; a peer supplied it.
        content
            .preserve_acquired(genesis.header(), &volumes, &entries)
            .unwrap();
        drop(content);
        assert!(storage.fetch_volume(root).is_some());
    }
    #[test]
    fn state_members_without_boundary_manifests_are_restored_and_adopted_per_level() {
        for (policy, swept, fail, prepared, switch) in [
            StateRetention::All,
            StateRetention::Tip,
            StateRetention::None,
        ]
        .into_iter()
        .flat_map(|p| {
            [
                (p, false, false, false, false),
                (p, true, false, false, false),
                (p, true, true, false, false),
                (p, true, false, true, false),
                (p, true, false, true, true),
            ]
        }) {
            let dir = tempfile::tempdir().unwrap();
            let storage = Arc::new(
                NodeStorage::open_with_retention(
                    dir.path(),
                    "genesis",
                    "chain",
                    RetentionPolicy {
                        state: policy,
                        bodies: BodyRetention::None,
                    },
                )
                .unwrap(),
            );
            let mut state = lattice_primitives::LatticeState::empty().unwrap();
            let mut accounts = lattice_primitives::AccountState::default();
            let mut deposits = lattice_primitives::DepositState::default();
            let mut general = lattice_primitives::GeneralState::default();
            let mut receipts = lattice_primitives::ReceiptState::default();
            for i in 0..100 {
                let key = format!("entry-{i:03}");
                accounts = accounts.inserting(&key, i).unwrap();
                deposits = deposits.inserting(&key, i + 1000).unwrap();
                general = general.inserting(&key, format!("value-{i}")).unwrap();
                receipts = receipts.inserting(&key, format!("receipt-{i}")).unwrap();
            }
            state.account_state = Volume::new(accounts).unwrap();
            state.deposit_state = Volume::new(deposits).unwrap();
            state.general_state = Volume::new(general).unwrap();
            state.receipt_state = Volume::new(receipts).unwrap();
            let state = Volume::new(state).unwrap();
            let volumes = serialize_recursive(&state, &()).unwrap();
            let roots: Vec<_> = volumes.iter().map(|v| v.root.clone()).collect();
            assert!(
                roots.len() > 256,
                "fixture must cross promotion page boundary"
            );
            // These bytes are readable as members of one complete containing
            // Volume, but the child state boundary manifests do not exist.
            let mut entries: BTreeMap<_, _> = volumes.into_iter().flat_map(|v| v.entries).collect();
            let envelope = Volume::new("containing-volume".to_owned()).unwrap();
            entries.extend(
                serialize_recursive(&envelope, &())
                    .unwrap()
                    .into_iter()
                    .flat_map(|v| v.entries),
            );
            let container = SerializedVolume::new(&envelope.raw_cid, entries);
            storage.cache_volumes("container", &[container]).unwrap();
            let snapshot = storage.preflight_snapshot().unwrap();
            let member = state.node.as_ref().unwrap().account_state.raw_cid.clone();
            assert!(snapshot.fetch_volume(&member).unwrap().is_none());
            assert!(
                snapshot
                    .fetch_data(&[member.clone()].into_iter().collect())
                    .unwrap()
                    .contains_key(&member)
            );
            let content = ConnectionContent::new(snapshot, storage.clone(), "worker", vec![]);
            if swept {
                storage.release_cached_volumes("container").unwrap();
                storage.sweep().unwrap();
                assert!(storage.fetch_volume(&state.raw_cid).is_none());
            }
            let db = Connection::open("").unwrap();
            db.execute_batch("CREATE TABLE states(state TEXT,root TEXT,header BLOB,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(state,root));").unwrap();
            let source = Sources {
                snapshot: content.snapshot(),
                volumes: &[],
                failure: Mutex::new(None),
                entries: BTreeMap::new(),
            };
            let lazy = lattice_primitives::LatticeStateHeader::from_cid(&state.raw_cid).unwrap();
            let mut unwritten = Unwritten::default();
            let mut walk = StateWalk {
                db: &db,
                source: &source,
                unwritten: &mut unwritten,
                unreached: &mut BTreeSet::new(),
                whole: policy != StateRetention::All,
                again: false,
            };
            content.preserve_state(&mut walk, &lazy).unwrap();
            unwritten.write(&storage).unwrap();
            storage.sweep().unwrap();
            for root in &roots {
                assert!(storage.fetch_volume(root).is_some());
            }
            if prepared {
                let path = vec!["Nexus".into(), "child".into()];
                let block = execution_block(&lazy, storage.as_ref());
                let cid = lattice_primitives::content_id(&block).unwrap();
                storage
                    .retain_prepared_state(&state.raw_cid, &cid, &path)
                    .unwrap();
                let scopes = storage.retention_scopes();
                assert!(
                    storage
                        .broker
                        .retained_roots(&scopes.executed(&path))
                        .unwrap()
                        .is_empty()
                );
                assert!(
                    storage
                        .broker
                        .retained_roots(&scopes.state(&path))
                        .unwrap()
                        .is_empty()
                );
                drop(content);
                storage.release_cached_volumes("container").unwrap();
                storage.sweep().unwrap();
                for root in &roots {
                    assert!(storage.fetch_volume(root).is_some());
                }
                if switch {
                    drop(storage);
                    let reopened = NodeStorage::open_with_retention(
                        dir.path(),
                        "genesis",
                        "chain",
                        RetentionPolicy {
                            state: StateRetention::All,
                            bodies: BodyRetention::None,
                        },
                    )
                    .unwrap();
                    reopened.reconcile_read_scopes(StateRetention::All).unwrap();
                    reopened.sweep().unwrap();
                    for root in &roots {
                        assert!(
                            reopened.fetch_volume(root).is_some(),
                            "policy switch {policy:?}: {root}"
                        );
                    }
                    assert!(
                        reopened
                            .broker
                            .retained_scopes(&scopes.prepared_prefix())
                            .unwrap()
                            .is_empty()
                    );
                    assert!(
                        reopened
                            .broker
                            .retained_scopes(&scopes.reads_prefix())
                            .unwrap()
                            .is_empty()
                    );
                    continue;
                }
                let output =
                    serialize_recursive(&Volume::new(block.clone()).unwrap(), &()).unwrap();
                let level = NodeFactBatch {
                    proofs: vec![],
                    path: path.clone(),
                    facts: vec![],
                    headers: vec![],
                    volume_roots: vec![],
                    cursors: BTreeMap::new(),
                };
                storage
                    .atomic_fact_turn(|| {
                        storage.persist_executed_block(level, &output, &block, "delayed-candidate")
                    })
                    .unwrap();
                storage.release_block_reads(policy, &cid, &path).unwrap();
                storage.sweep().unwrap();
                for root in &roots {
                    assert!(
                        storage.fetch_volume(root).is_some(),
                        "delayed {policy:?}: {root}"
                    );
                }
                continue;
            }
            // A child execution adopts its own post-state, independent of root
            // post-state and temporary body/read dependency ownership.
            let block = execution_block(&lazy, storage.as_ref());
            let header = Volume::new(block.clone()).unwrap();
            let output = serialize_recursive(&header, &()).unwrap();
            let level = NodeFactBatch {
                proofs: vec![],
                path: vec!["Nexus".into(), "child".into()],
                facts: vec![],
                headers: vec![],
                volume_roots: vec![],
                cursors: BTreeMap::from([(
                    "peer".into(),
                    StreamCursor {
                        log_id: "retention-test".into(),
                        position: 1,
                    },
                )]),
            };
            let result = storage.atomic_fact_turn(|| {
                storage.persist_executed_block(level, &output, &block, "retention-test")?;
                if fail {
                    return Err(StoreError::Corrupt(
                        "injected late fact-turn failure".into(),
                    ));
                }
                Ok(())
            });
            assert_eq!(
                result.is_err(),
                fail,
                "{policy:?}, swept={swept}: {result:?}"
            );
            assert_eq!(
                storage
                    .journal()
                    .chain_cursors(&["Nexus".into(), "child".into()])
                    .unwrap()
                    .is_empty(),
                fail
            );
            drop(content);
            storage.release_cached_volumes("container").unwrap();
            storage.sweep().unwrap();
            for root in &roots {
                assert!(storage.fetch_volume(root).is_some(), "{policy:?}: {root}");
            }
        }
    }
    #[test]
    fn state_fetched_from_below_what_is_kept_is_kept_with_the_block() {
        for state in [StateRetention::All, StateRetention::Tip] {
            let mut accounts = lattice_primitives::AccountState::default();
            for i in 0..200 {
                let key = lattice_cashew::cid_for_bytes(0x71, format!("{i}").as_bytes());
                accounts = accounts.inserting(&key, i).unwrap();
            }
            let mut full = lattice_primitives::LatticeState::empty().unwrap();
            full.account_state = Volume::new(accounts).unwrap();
            let full = Volume::new(full).unwrap();
            let mut volumes = serialize_recursive(&full, &()).unwrap();
            let dir = tempfile::tempdir().unwrap();
            let bodies = BodyRetention::All;
            let retention = RetentionPolicy { state, bodies };
            let storage =
                NodeStorage::open_with_retention(dir.path(), "genesis", "chain", retention);
            let storage = Arc::new(storage.unwrap());
            storage.cache_volumes("whole", &volumes).unwrap();
            let header = changing_one_account(&full.raw_cid, &storage);
            // One leaf the block does not change is missing below what is kept.
            let post = header.node.as_deref().unwrap().post_state.raw_cid.clone();
            let changed = serialize_recursive(&header, &()).unwrap();
            let parents: String = volumes
                .iter()
                .flat_map(|v| references(v).unwrap())
                .collect();
            let leaf = volumes
                .iter()
                .position(|v| {
                    references(v).unwrap().is_empty()
                        && parents.matches(&v.root).count() == 1
                        && changed.iter().all(|c| c.root != v.root)
                })
                .unwrap();
            let missing = volumes.remove(leaf);
            let roots = volumes.iter().map(|v| v.root.clone()).collect();
            let kept = BTreeMap::from([("chain".to_owned(), roots)]);
            storage.broker.store_retained(&volumes, &kept).unwrap();
            storage.release_cached_volumes("whole").unwrap();
            storage.sweep().unwrap();
            assert!(storage.fetch_volume(&missing.root).is_none());

            let snapshot = storage.preflight_snapshot().unwrap();
            let content = ConnectionContent::new(snapshot, storage.clone(), "worker", vec![]);
            content
                .preserve_acquired(&header, std::slice::from_ref(&missing), &missing.entries)
                .unwrap();
            let level = NodeFactBatch {
                proofs: vec![],
                path: vec!["Nexus".into(), "child".into()],
                facts: vec![],
                headers: vec![],
                volume_roots: vec![],
                cursors: BTreeMap::new(),
            };
            let block = header.node.as_deref().unwrap();
            storage
                .atomic_fact_turn(|| storage.persist_executed_block(level, &changed, block, "log"))
                .unwrap();
            drop(content);
            storage.sweep().unwrap();
            assert!(storage.fetch_volume(&missing.root).is_some(), "{state:?}");
            // And all the rest of the state the block leaves.
            let left = lattice_primitives::LatticeStateHeader::from_cid(&post).unwrap();
            let mut walk = vec![super::super::retention::StateHeader::State(left)];
            while let Some(node) = walk.pop() {
                assert!(storage.fetch_volume(node.cid()).is_some(), "{state:?}");
                walk.extend(node.children(storage.as_ref()).unwrap());
            }
        }
    }
    /// cargo test --release state_walk_cost -- --ignored --nocapture
    #[test]
    #[ignore]
    fn state_walk_cost() {
        for size in [1_000, 8_000] {
            let mut accounts = lattice_primitives::AccountState::default();
            for i in 0..size {
                let key = lattice_cashew::cid_for_bytes(0x71, format!("{i}").as_bytes());
                accounts = accounts.inserting(&key, i).unwrap();
            }
            let mut state = lattice_primitives::LatticeState::empty().unwrap();
            state.account_state = Volume::new(accounts).unwrap();
            let before = Volume::new(state).unwrap();
            let volumes = serialize_recursive(&before, &()).unwrap();
            for policy in [StateRetention::All, StateRetention::Tip] {
                let dir = tempfile::tempdir().unwrap();
                let bodies = BodyRetention::All;
                let retention = RetentionPolicy {
                    state: policy,
                    bodies,
                };
                let storage =
                    NodeStorage::open_with_retention(dir.path(), "genesis", "chain", retention);
                let storage = Arc::new(storage.unwrap());
                let roots = volumes.iter().map(|v| v.root.clone()).collect();
                let scope = match policy {
                    StateRetention::All => "chain".to_owned(),
                    _ => storage.retention_scopes().state(&["Nexus".into()]),
                };
                let kept = BTreeMap::from([(scope, roots)]);
                storage.broker.store_retained(&volumes, &kept).unwrap();
                let start = std::time::Instant::now();
                let content = ConnectionContent::new(
                    storage.preflight_snapshot().unwrap(),
                    storage.clone(),
                    "worker",
                    vec![],
                );
                content
                    .preserve(&changing_one_account(&before.raw_cid, &storage))
                    .unwrap();
                eprintln!("{policy:?} {size} accounts: {:?}", start.elapsed());
            }
        }
    }
    /// As execution leaves it: only what it touched of the state is loaded.
    fn changing_one_account(before: &str, storage: &NodeStorage) -> BlockHeader {
        let lazy = lattice_primitives::LatticeStateHeader::from_cid(before).unwrap();
        let mut block = execution_block(&lazy, storage);
        let mut state = block.post_state.node.as_deref().unwrap().clone();
        let accounts = state.account_state.resolve(storage, None).unwrap();
        let key = lattice_cashew::cid_for_bytes(0x71, b"new");
        let accounts = accounts.node.as_deref().unwrap();
        let accounts = accounts.resolve_key(&key, storage).unwrap();
        state.account_state = Volume::new(accounts.inserting(&key, 1).unwrap()).unwrap();
        block.prev_state = lazy;
        block.post_state = Volume::new(state).unwrap();
        Volume::new(block).unwrap()
    }
}
