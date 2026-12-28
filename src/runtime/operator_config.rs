//! The settings of a node started from a host's root, read and changed while
//! it runs.
//!
//! The files are what is wanted: the node reads them at its start, at each
//! reload and after each change made here, and then hosts the chains they
//! name. Every other key waits for the next start, and is listed until then.
//! A change is refused, and nothing is written, unless the node would start
//! from what it makes.
use super::{creation, host::HostHandle};
use crate::config::{
    BASE_NAME, FILE_NAME, HostedTree, Layer, Layout, MergedConfig, NEXUS, Topology, remove_durably,
    valid_fragment_name, write_durably,
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::Mutex;

/// The hosted chains a start from these settings would take, once every
/// check of a start passes.
pub type Plan = Box<dyn Fn(&Topology) -> anyhow::Result<Value> + Send + Sync>;

/// Why a request changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Invalid(String),
    NotFound(String),
    /// It is there already, and otherwise.
    Exists(String),
    /// The fragment is not the version the client read.
    Changed(String),
    /// The file could not be written.
    Failed(String),
}
/// What a change must hold to.
#[derive(Debug, Clone, Default)]
pub struct Precondition {
    /// It comes from another machine, and so may name no file on this one.
    pub remote: bool,
    /// Which version of the fragment it is for; without one, any.
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
}

struct State {
    wanted: MergedConfig,
    /// The hosted chains the host last took, whole.
    applied: Option<Value>,
    /// Why a chain that is wanted does not run.
    chain_errors: BTreeMap<String, String>,
    /// Why the last reload was not used.
    reload_error: Option<String>,
    /// Why there is no listener for other machines, where one is wanted.
    listen_error: Option<String>,
}
pub struct OperatorConfig {
    layout: Layout,
    started: Topology,
    plan: Plan,
    host: HostHandle,
    /// Held through a change, so that changes are made one at a time.
    state: Mutex<State>,
}
impl OperatorConfig {
    pub fn new(layout: Layout, started: MergedConfig, plan: Plan, host: HostHandle) -> Arc<Self> {
        Arc::new(Self {
            layout,
            started: started.topology.clone(),
            plan,
            host,
            state: Mutex::new(State {
                wanted: started,
                applied: None,
                chain_errors: BTreeMap::new(),
                reload_error: None,
                listen_error: None,
            }),
        })
    }
    /// Hosts what the settings read at the start name.
    pub async fn start(&self) {
        self.converge(&mut *self.state.lock().await).await;
    }

    /// The listener for other machines could not be opened.
    pub async fn not_listening(&self, why: String) {
        self.state.lock().await.listen_error = Some(why);
    }
    pub async fn current(&self) -> Value {
        self.describe(&*self.state.lock().await).await
    }
    /// The chains that run, and the chains wanted.
    pub async fn hosted(&self) -> Value {
        let wanted = self.state.lock().await.wanted.tree.children();
        json!({"chains": self.running().await, "configured": wanted})
    }
    /// A layer's file as it is, and its version.
    pub fn fragment(&self, name: &str) -> Result<(Vec<u8>, String), Refusal> {
        let file = match name {
            BASE_NAME => self.layout.root.join(FILE_NAME),
            _ => self.file(name)?,
        };
        let bytes = std::fs::read(file).map_err(|_| no_fragment(name))?;
        let version = version(&bytes);
        Ok((bytes, version))
    }
    /// Replaces a fragment. The change is made whole even if its client goes
    /// away meanwhile.
    pub async fn put(
        self: &Arc<Self>,
        name: String,
        bytes: Vec<u8>,
        condition: Precondition,
    ) -> Result<Value, Refusal> {
        if !valid_fragment_name(&name) {
            return Err(Refusal::Invalid(if name == BASE_NAME {
                format!("{FILE_NAME} is not written here; a fragment is")
            } else {
                "a fragment's name is lowercase letters, digits, ., _ and -, starting with a letter or digit".into()
            }));
        }
        let layer = Layer::parse(&name, &bytes).map_err(invalid)?;
        self.change(name, Some((layer, bytes)), condition).await
    }
    pub async fn delete(
        self: &Arc<Self>,
        name: String,
        condition: Precondition,
    ) -> Result<Value, Refusal> {
        self.change(name, None, condition).await
    }
    async fn change(
        self: &Arc<Self>,
        name: String,
        new: Option<(Layer, Vec<u8>)>,
        condition: Precondition,
    ) -> Result<Value, Refusal> {
        let config = self.clone();
        let change = async move {
            let mut state = config.state.lock().await;
            let file = config.file(&name)?;
            let current = std::fs::read(&file).ok().map(|bytes| version(&bytes));
            if new.is_none() && current.is_none() {
                return Err(no_fragment(&name));
            }
            condition.holds(&name, current.as_deref())?;
            let (layer, bytes) = new.unzip();
            let wanted = MergedConfig::with(&config.layout.root, &name, layer)
                .and_then(|merged| (config.plan)(&merged.topology).map(|_| merged))
                .map_err(invalid)?;
            if condition.remote
                && wanted.topology.operator_tokens != state.wanted.topology.operator_tokens
            {
                return Err(Refusal::Invalid(
                    "operatorTokens names a file: it is set beside the node".into(),
                ));
            }
            match bytes {
                Some(bytes) => write_durably(&file, &bytes),
                None => remove_durably(&file),
            }
            .map_err(|error| Refusal::Failed(format!("{}: {error}", file.display())))?;
            state.wanted = wanted;
            state.reload_error = None;
            config.converge(&mut state).await;
            Ok(config.describe(&state).await)
        };
        tokio::spawn(change)
            .await
            .map_err(|error| Refusal::Failed(error.to_string()))?
    }
    /// Creates a child chain, without hosting it.
    pub async fn create(self: &Arc<Self>, chain: Value) -> Result<Value, Refusal> {
        let config = self.clone();
        let change = async move {
            let _alone = config.state.lock().await;
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            let now = now.unwrap_or_default().as_millis() as i64;
            let holds_blocks = |path: &[String]| config.host.holds_blocks(path);
            creation::create(&config.layout, &chain, holds_blocks, now)
        };
        let created = tokio::spawn(change).await;
        match created.map_err(|error| Refusal::Failed(error.to_string()))? {
            Ok(created) => Ok(created),
            Err(creation::Refusal::Invalid(why)) => Err(Refusal::Invalid(why)),
            Err(creation::Refusal::Exists(why)) => Err(Refusal::Exists(why)),
            Err(creation::Refusal::Failed(why)) => Err(Refusal::Failed(why)),
        }
    }
    pub fn layout(&self) -> &Layout {
        &self.layout
    }
    /// Whether the files as they are now would start the node: one that
    /// cannot start is out of this API's reach.
    pub fn check_restart(&self) -> anyhow::Result<()> {
        let merged = MergedConfig::load(&self.layout.root)?;
        (self.plan)(&merged.topology).map(drop)
    }
    /// Reads every file again. What does not check is not used, and is
    /// reported until something does.
    pub async fn reload(&self) {
        let mut state = self.state.lock().await;
        let read = MergedConfig::load(&self.layout.root)
            .and_then(|merged| (self.plan)(&merged.topology).map(|_| merged));
        match read {
            Ok(wanted) => {
                state.wanted = wanted;
                state.reload_error = None;
                self.converge(&mut state).await;
                crate::log::say("lattice-node: configuration read again");
            }
            Err(error) => {
                crate::log::say(&format!(
                    "lattice-node: configuration not read again: {error:#}"
                ));
                state.reload_error = Some(format!("reload: {error:#}"));
            }
        }
    }

    fn file(&self, name: &str) -> Result<PathBuf, Refusal> {
        if !valid_fragment_name(name) {
            return Err(no_fragment(name));
        }
        Ok(self.layout.fragment(name))
    }
    async fn running(&self) -> Vec<String> {
        let answer = self.host.request("/hosted-chains", json!({})).await;
        let chains = answer.map(|(_, mut value)| value["chains"].take());
        serde_json::from_value(chains.unwrap_or_default()).unwrap_or_default()
    }
    /// Hosts the chains wanted, unless they are what the host last took.
    async fn converge(&self, state: &mut State) {
        let wanted = state.wanted.tree.children();
        let mut reason = None;
        match (self.plan)(&state.wanted.topology) {
            Ok(hosting) if state.applied.as_ref() == Some(&hosting) => {}
            Ok(hosting) => {
                // Unknown until it answers: it may still do what it was too
                // busy to answer for.
                state.applied = None;
                let answer = self
                    .host
                    .request("POST /hosted-chains", hosting.clone())
                    .await;
                match answer {
                    Ok((200, _)) => state.applied = Some(hosting),
                    Ok((_, answer)) => {
                        reason = answer["error"]["message"].as_str().map(str::to_owned);
                    }
                    Err(error) => reason = Some(error.to_string()),
                }
            }
            Err(error) => reason = Some(format!("{error:#}")),
        }
        let running = self.running().await;
        let reason = reason.unwrap_or_else(|| "did not start".into());
        state.chain_errors = wanted
            .into_iter()
            .filter(|chain| !running.contains(chain))
            .map(|chain| (chain, reason.clone()))
            .collect();
        for (chain, error) in &state.chain_errors {
            crate::log::say(&format!("lattice-node: {chain} is not hosted: {error}"));
        }
    }
    async fn describe(&self, state: &State) -> Value {
        let running = self.running().await;
        json!({
            "spec": state.wanted.topology,
            "fragments": state.wanted.layers,
            "status": {
                "chains": chains(&state.wanted.tree, &running, &state.chain_errors),
                "pendingRestart": waiting(&self.started, &state.wanted.topology),
                "errors": state.reload_error.iter().chain(&state.listen_error).collect::<Vec<_>>(),
                "inert": state.wanted.inert,
            }
        })
    }
}
/// What `current` answers, for a node that does not run.
pub fn stopped(settings: &MergedConfig) -> Value {
    json!({
        "spec": settings.topology,
        "fragments": settings.layers,
        "status": {"chains": chains(&settings.tree, &[], &BTreeMap::new()),
            "pendingRestart": [], "errors": [], "inert": settings.inert}
    })
}
impl Precondition {
    fn holds(&self, name: &str, current: Option<&str>) -> Result<(), Refusal> {
        if let Some(wanted) = &self.if_match
            && !wanted
                .split(',')
                .map(str::trim)
                .any(|tag| current.is_some_and(|current| tag == "*" || tag == current))
        {
            return Err(Refusal::Changed(format!(
                "{name} changed since it was read (If-Match); read it again"
            )));
        }
        if self.if_none_match.as_deref().map(str::trim) == Some("*") && current.is_some() {
            return Err(Refusal::Changed(format!(
                "{name} was created since it was read (If-None-Match); read it again"
            )));
        }
        Ok(())
    }
}
fn invalid(error: anyhow::Error) -> Refusal {
    Refusal::Invalid(format!("{error:#}"))
}
fn no_fragment(name: &str) -> Refusal {
    Refusal::NotFound(format!("no fragment {name}"))
}
/// A file's entity tag: the SHA-256 of its bytes.
fn version(bytes: &[u8]) -> String {
    format!("\"{}\"", hex::encode(Sha256::digest(bytes)))
}
/// Each chain wanted, then any that runs and is not.
fn chains(tree: &HostedTree, running: &[String], errors: &BTreeMap<String, String>) -> Vec<Value> {
    let mut rows = vec![];
    for chain in &tree.chains[1..] {
        let runs = running.contains(&chain.path);
        let mut row = json!({"path": chain.path, "from": chain.listed_by,
            "actual": if runs { "hosted" } else { "notHosted" }});
        if chain.listed_by.is_empty() {
            row["impliedBy"] = json!(chain.implied_by);
        }
        if let Some(error) = errors.get(&chain.path).filter(|_| !runs) {
            row["error"] = json!(error);
        }
        rows.push(row);
    }
    for path in running.iter().filter(|path| tree.get(path).is_none()) {
        rows.push(json!({"path": path, "from": [], "actual": "hosted",
            "error": "no layer lists it or a chain under it, and it did not stop"}));
    }
    rows
}
/// The keys that differ from what the node started with and that only a
/// start applies: all but the hosted chains and their peers.
fn waiting(started: &Topology, wanted: &Topology) -> Vec<String> {
    let keys = |settings: &Topology| -> Map<String, Value> {
        let mut settings = settings.clone();
        settings.hosted_chains = None;
        if let Some(peers) = &mut settings.peers {
            peers.0.retain(|chain, _| chain == NEXUS);
            if peers.0.is_empty() {
                settings.peers = None;
            }
        }
        match serde_json::to_value(settings) {
            Ok(Value::Object(keys)) => keys,
            _ => Map::new(),
        }
    };
    let (started, wanted) = (keys(started), keys(wanted));
    let all: BTreeSet<_> = started.keys().chain(wanted.keys()).collect();
    all.into_iter()
        .filter(|key| started.get(*key) != wanted.get(*key))
        .cloned()
        .collect()
}
