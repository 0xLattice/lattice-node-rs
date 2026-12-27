//! Root platform host: bounded command ingress, durable core execution and Ivy I/O.
mod acquire;
mod discovery;
mod fetches;
mod operator;
pub use discovery::DiscoveryConfig;
mod child_author;
mod read_endpoints;
pub use read_endpoints::ReadEndpointConfig;
mod child_connections;
mod child_mining;
mod children;
mod configuration;
mod connections;
mod health;
mod preflight;
mod proofs;
mod reads;
mod retention;
mod templates;
mod validation;
use super::network::{Network, NetworkEvent};
pub use crate::core::finality::FinalityWindows;
use crate::{
    core::{
        body::BodyEffect,
        chain::{ChainEffects, RootChainCore, WireDispatch},
        headers::HeaderEffect,
        mining::*,
        stream::{StreamConfig, SyncEffect},
        sync::*,
        wire,
    },
    storage::NodeStorage,
};
use anyhow::Context as _;
use lattice_cashew::{Header, SerializedVolume, Volume};
use lattice_primitives::{Block, Transaction, UInt256, content_id};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::{mpsc, oneshot};
pub struct HostConfig {
    pub directory: PathBuf,
    pub genesis_cid: String,
    pub bootstrap_volumes: Vec<SerializedVolume>,
    pub signing_key: ed25519_dalek::SigningKey,
    pub listen: SocketAddr,
    pub min_relay_fee: u64,
    pub seeds: Vec<ivy_core::PeerEndpoint>,
}
#[derive(Clone)]
pub struct HostHandle {
    health: health::PublishedHealth,
    commands: mpsc::Sender<Command>,
    /// Not kept open by a handle: a stopped node lets its folder go.
    storage: std::sync::Weak<NodeStorage>,
    client_reads: Arc<tokio::sync::Semaphore>,
}
/// Client reads of content at a time, each a thread hashing what it read.
const CLIENT_READS: usize = 2;
pub struct RunningHost {
    pub handle: HostHandle,
    pub overlay_addr: SocketAddr,
    pub websocket_addr: Option<SocketAddr>,
    pub public_key: String,
    pub task: tokio::task::JoinHandle<anyhow::Result<()>>,
}
#[cfg(test)]
type HostInspection = std::sync::Mutex<Box<dyn FnOnce(&mut Host) + Send>>;
enum Command {
    #[cfg(test)]
    Inspect(HostInspection),
    Request(String, Value, oneshot::Sender<(u16, Value)>),
    Shutdown,
}
impl HostHandle {
    pub fn health(&self, route: &str) -> (u16, Value) {
        self.health.read(route)
    }
    pub async fn request(&self, route: &str, body: Value) -> anyhow::Result<(u16, Value)> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::Request(route.into(), body, tx))
            .await?;
        Ok(tokio::time::timeout(std::time::Duration::from_secs(60), rx).await??)
    }
    pub async fn volume(&self, cid: &str) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(self
            .volumes(vec![cid.into()], usize::MAX)
            .await?
            .pop()
            .flatten())
    }
    /// The archives of these Volumes, in order, None for one not held; fewer
    /// than asked for once one is too large, or takes them past `maximum`.
    /// Read off the host's loop.
    pub async fn volumes(
        &self,
        cids: Vec<String>,
        maximum: usize,
    ) -> anyhow::Result<Vec<Option<Vec<u8>>>> {
        let permit = self.client_reads.clone().acquire_owned().await?;
        let storage = self.storage.upgrade().context("node stopped")?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let reads = storage.client_reads()?;
            let mut archives = Vec::new();
            let mut size = 0usize;
            for cid in cids {
                let Some(volume) = reads.fetch_volume(&cid)? else {
                    archives.push(None);
                    continue;
                };
                let Some(archive) = operator::archive(volume) else {
                    break;
                };
                size = size.saturating_add(archive.len());
                if size > maximum {
                    break;
                }
                archives.push(Some(archive));
            }
            Ok(archives)
        })
        .await?
    }
    pub async fn shutdown(&self) {
        let _ = self.commands.send(Command::Shutdown).await;
    }
}
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn error(message: impl ToString) -> (u16, Value) {
    let message = message.to_string();
    let status = match message.as_str() {
        "busy" | "executing" => 503,
        "full" => 429,
        _ => 400,
    };
    (status, json!({"error":{"message":message}}))
}
enum Fetch {
    Worker(
        oneshot::Sender<acquire::Answer>,
        Arc<std::sync::atomic::AtomicBool>,
    ),
    Body(String),
    Index(PeerId, String),
    Transaction(PeerId, String),
    Operator(String),
    ChildBody(Vec<String>, String),
    ChildIndex(Vec<String>, PeerId, String),
}
enum Work {
    ReadEndpoints(u64, Vec<String>),
    Chain(ChainEffects),
    RootConnect(Vec<lattice_block_tree::ConnectJob>),
    ChildConnect(Vec<String>, lattice_block_tree::ConnectJob),
    Child(Vec<String>, ChainEffects),
    ChildMining(Vec<String>, Box<MiningEffect>),
    HostLevels(u64, configuration::HostedConfiguration),
    OperatorFetch(u64, String),
    Mining(Box<MiningEffect>),
}
struct MinedReply {
    id: u64,
    cid: String,
    children: Vec<(String, String)>,
    /// The answer, when it does not wait for the root block to execute.
    settled: Option<&'static str>,
}
/// Content this node no longer holds, rather than a store it cannot read.
fn missing_content(error: &anyhow::Error) -> bool {
    use lattice_cashew::Error::MissingContent;
    matches!(
        error.downcast_ref::<lattice_cashew::Error>(),
        Some(MissingContent(_))
    ) || matches!(
        error.downcast_ref::<crate::storage::StoreError>(),
        Some(crate::storage::StoreError::Content(MissingContent(_)))
    ) || matches!(
        error.downcast_ref::<lattice_validation::BlockContentError>(),
        Some(lattice_validation::BlockContentError::Content(
            MissingContent(_)
        ))
    )
}
struct Host {
    acquisitions: mpsc::Receiver<acquire::Request>,
    content_cache: Arc<std::sync::Mutex<super::content_cache::ContentCache>>,
    acquisition_requests: mpsc::Sender<acquire::Request>,
    template_acquisitions:
        BTreeMap<u64, (TemplateJob, std::sync::Weak<std::sync::atomic::AtomicBool>)>,
    active_child_connections: BTreeSet<(Vec<String>, String)>,
    preflights: preflight::Preflights,
    health: health::PublishedHealth,
    read_endpoint_config: ReadEndpointConfig,
    finality: FinalityWindows,
    chain: RootChainCore,
    levels: crate::core::levels::HostedLevels,
    child_mining: BTreeMap<Vec<String>, child_mining::ChildMining>,
    child_settings: BTreeMap<Vec<String>, configuration::ChildSettings>,
    child_served: BTreeMap<u64, (Vec<String>, PeerId, u64)>,
    mining: DurableMiningCore,
    storage: Arc<NodeStorage>,
    network: Network,
    genesis: String,
    /// When this node started, in unix seconds.
    started_at: f64,
    /// The published template digest and what it was computed from.
    digest: (String, String),
    ledger: super::serving::ServingLedger,
    last_ledger_save: std::time::Instant,
    fetches: BTreeMap<u64, Fetch>,
    served: BTreeMap<u64, (PeerId, u64)>,
    replies: BTreeMap<u64, oneshot::Sender<(u16, Value)>>,
    child_build_replies: BTreeMap<u64, Vec<String>>,
    template_content: BTreeMap<String, Arc<crate::storage::ContentLease>>,
    submitted_template_content: BTreeMap<u64, Arc<crate::storage::ContentLease>>,
    queued_template_content: BTreeMap<String, Arc<crate::storage::ContentLease>>,
    next: u64,
    queue: VecDeque<Work>,
    mined_replies: Vec<MinedReply>,
    transient: Vec<String>,
    connection_pins: BTreeMap<String, Vec<String>>,
    completed_connection_content: Vec<crate::storage::ConnectionContent>,
    active_connections: BTreeSet<String>,
    needs_fetch: BTreeSet<String>,
    executed_children: BTreeSet<String>,
    discovery: discovery::Discovery,
}
pub async fn start(config: HostConfig) -> anyhow::Result<RunningHost> {
    start_with_retention(config, crate::storage::RetentionPolicy::default()).await
}
pub async fn start_with_retention(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
) -> anyhow::Result<RunningHost> {
    start_with_policies(config, retention, DiscoveryConfig::default()).await
}
pub async fn start_with_policies(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
) -> anyhow::Result<RunningHost> {
    start_with_read_endpoints(
        config,
        retention,
        discovery_config,
        ReadEndpointConfig::default(),
    )
    .await
}
pub async fn start_with_read_endpoints(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
    read_endpoint_config: ReadEndpointConfig,
) -> anyhow::Result<RunningHost> {
    start_inner(
        config,
        retention,
        discovery_config,
        read_endpoint_config,
        None,
        FinalityWindows::default(),
        super::network::OverlayConfig::default(),
    )
    .await
}
/// Parse the initial operator hosting configuration before opening the node, so
/// child-only discovery and peer books are initialized before maintenance runs.
pub async fn start_with_hosted_configuration(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
    read_endpoint_config: ReadEndpointConfig,
    hosting: Value,
) -> anyhow::Result<RunningHost> {
    start_with_hosted_finality_configuration(
        config,
        retention,
        discovery_config,
        read_endpoint_config,
        hosting,
        FinalityWindows::default(),
    )
    .await
}
/// As above, with node-local finality defaults and per-chain overrides.
pub async fn start_with_hosted_finality_configuration(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
    read_endpoint_config: ReadEndpointConfig,
    hosting: Value,
    finality: FinalityWindows,
) -> anyhow::Result<RunningHost> {
    start_with_hosted_overlay_configuration(
        config,
        retention,
        discovery_config,
        read_endpoint_config,
        hosting,
        finality,
        super::network::OverlayConfig::default(),
    )
    .await
}
/// Start the hosted tree with configured browser listeners and advertised address.
pub async fn start_with_hosted_overlay_configuration(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
    read_endpoint_config: ReadEndpointConfig,
    hosting: Value,
    finality: FinalityWindows,
    overlay: super::network::OverlayConfig,
) -> anyhow::Result<RunningHost> {
    let hosting = configuration::parse(&hosting)?;
    start_inner(
        config,
        retention,
        discovery_config,
        read_endpoint_config,
        Some(hosting),
        finality,
        overlay,
    )
    .await
}
async fn start_inner(
    config: HostConfig,
    retention: crate::storage::RetentionPolicy,
    discovery_config: DiscoveryConfig,
    read_endpoint_config: ReadEndpointConfig,
    initial_hosting: Option<configuration::HostedConfiguration>,
    finality: FinalityWindows,
    overlay: super::network::OverlayConfig,
) -> anyhow::Result<RunningHost> {
    read_endpoint_config.validate()?;
    discovery_config.validate()?;
    let storage = Arc::new(NodeStorage::open_with_retention(
        &config.directory,
        &config.genesis_cid,
        "node",
        retention,
    )?);
    storage.reconcile_cached_volumes()?;
    storage.cache_volumes("bootstrap", &config.bootstrap_volumes)?;
    // Every chain starts from the empty state, which a genesis only names.
    storage.cache_volumes(
        "empty-state",
        &lattice_cashew::volume::serialize_recursive(
            &Volume::new(lattice_primitives::LatticeState::empty()?)?,
            &(),
        )?,
    )?;
    let header = Volume(Header::from_cid(&config.genesis_cid)?);
    let genesis = lattice_validation::validate_root_genesis(&header, storage.as_ref(), now())?;
    let mut chain = RootChainCore::open(
        storage.clone(),
        &genesis,
        &format!("{}-{}", now(), std::process::id()),
        StreamConfig::default(),
        64,
    )?;
    chain.set_finality_window(finality.window(&["Nexus".into()]));
    storage.release_cached_volumes("bootstrap")?;
    let state = MiningState::new(
        chain.tree().executed_prefix().unwrap().into(),
        Some(genesis.spec().0.node.as_deref().unwrap().clone()),
        MiningConfig {
            mempool: crate::core::mempool::MempoolLimits {
                min_relay_fee: config.min_relay_fee,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    let (mining, restored) =
        DurableMiningCore::restore(state, storage.clone(), &["Nexus".into()], now())?;
    let ledger = super::serving::ServingLedger::open(&config.directory)?;
    let content_cache = Arc::new(std::sync::Mutex::new(
        super::content_cache::ContentCache::new(overlay.resources.max_acquisition_bytes / 4),
    ));
    let mut network = Network::bind_with_overlay(
        config.listen,
        config.signing_key,
        config.genesis_cid.clone(),
        storage.clone(),
        ledger.tally(),
        config.seeds.clone(),
        overlay,
    )
    .await?;
    network.configure_read_endpoints(
        read_endpoint_config.clone(),
        config.seeds.iter().map(|s| s.public_key.clone()),
    )?;
    let initial_paths: Vec<_> = std::iter::once(vec!["Nexus".into()])
        .chain(
            initial_hosting
                .iter()
                .flat_map(|hosting| hosting.children.keys().cloned()),
        )
        .collect();
    let child_seeds = initial_hosting.as_ref().is_some_and(|hosting| {
        hosting
            .children
            .values()
            .any(|settings| !settings.peers.is_empty())
    });
    let discovery = discovery::Discovery::new(
        &config.directory,
        network.public_key.clone(),
        config.seeds.clone(),
        discovery_config,
        &initial_paths,
        child_seeds,
    );
    let executed_children = storage
        .journal()
        .executed_child_directories(&["Nexus".into()])?;
    let overlay_addr = network.address;
    let websocket_addr = network.websocket_address;
    let public_key = network.public_key.clone();
    let (commands, input) = mpsc::channel(128);
    let health = health::PublishedHealth::default();
    let (acquisition_requests, acquisitions) = mpsc::channel(16);
    let mut host = Host {
        acquisition_requests,
        acquisitions,
        content_cache,
        active_child_connections: BTreeSet::new(),
        template_acquisitions: BTreeMap::new(),
        preflights: preflight::Preflights::default(),
        health: health.clone(),
        read_endpoint_config,
        finality,
        chain,
        levels: Default::default(),
        child_settings: Default::default(),
        child_mining: Default::default(),
        child_served: Default::default(),
        mining,
        storage,
        network,
        genesis: config.genesis_cid,
        started_at: now() as f64 / 1000.,
        digest: Default::default(),
        ledger,
        last_ledger_save: std::time::Instant::now(),
        fetches: BTreeMap::new(),
        served: BTreeMap::new(),
        replies: BTreeMap::new(),
        child_build_replies: BTreeMap::new(),
        template_content: BTreeMap::new(),
        submitted_template_content: BTreeMap::new(),
        queued_template_content: BTreeMap::new(),
        next: 1,
        mined_replies: vec![],
        transient: vec![],
        connection_pins: Default::default(),
        completed_connection_content: vec![],
        active_connections: Default::default(),
        needs_fetch: BTreeSet::new(),
        executed_children,
        discovery,
        queue: restored
            .into_iter()
            .map(|effect| Work::Mining(Box::new(effect)))
            .collect(),
    };
    if let Some(hosting) = initial_hosting
        && let Err(error) = host.configure_children(hosting).await
    {
        host.network.stop().await;
        return Err(error);
    }
    host.publish_health();
    let handle = HostHandle {
        health,
        commands,
        storage: Arc::downgrade(&host.storage),
        client_reads: Arc::new(tokio::sync::Semaphore::new(CLIENT_READS)),
    };
    let task = tokio::spawn(host.run(input));
    Ok(RunningHost {
        handle,
        overlay_addr,
        websocket_addr,
        public_key,
        task,
    })
}
impl Host {
    fn id(&mut self) -> anyhow::Result<u64> {
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("host IDs exhausted"))?;
        Ok(id)
    }
    fn enqueue(&mut self, effects: Vec<MiningEffect>) {
        self.queue.extend(
            effects
                .into_iter()
                .map(|effect| Work::Mining(Box::new(effect))),
        );
    }
    fn event(&mut self, event: MiningEvent) -> anyhow::Result<()> {
        let effects = self.mining.step(event, now())?;
        self.enqueue(effects);
        Ok(())
    }
    fn reply(&mut self, id: u64, value: (u16, Value)) {
        self.child_build_replies.remove(&id);
        self.submitted_template_content.remove(&id);
        if let Some(reply) = self.replies.remove(&id) {
            let _ = reply.send(value);
        }
    }
    fn block(&self, cid: &str) -> anyhow::Result<Block> {
        Ok(Header::<Block>::from_cid(cid)?
            .resolve(self.storage.as_ref(), None)?
            .node
            .as_deref()
            .unwrap()
            .clone())
    }
    fn transactions(&self, cid: &str) -> anyhow::Result<Vec<Transaction>> {
        Ok(lattice_validation::resolve_transaction_content(
            &self.block(cid)?,
            self.storage.as_ref(),
            i64::MAX,
        )?
        .transactions)
    }
    /// Those of a block the chain left; none when its body is no longer held.
    fn returned_transactions(&self, cid: &str) -> anyhow::Result<Vec<Transaction>> {
        match self.transactions(cid) {
            Err(error) if missing_content(&error) => Ok(vec![]),
            transactions => transactions,
        }
    }
    fn tip_changed(&mut self) -> anyhow::Result<()> {
        let tip = self
            .chain
            .tree()
            .executed_prefix()
            .unwrap_or(&self.genesis)
            .to_owned();
        let old = self.mining.state().tip_cid().to_owned();
        if tip == old {
            return Ok(());
        }
        let mut old_path = BTreeSet::new();
        let mut at = Some(old.as_str());
        while let Some(cid) = at {
            old_path.insert(cid.to_owned());
            at = self.chain.tree().parent(cid);
        }
        let mut entered = vec![];
        let mut at = tip.clone();
        while !old_path.contains(&at) {
            entered.push(at.clone());
            let Some(parent) = self.chain.tree().parent(&at) else {
                break;
            };
            at = parent.into();
        }
        let common = at;
        let mut left = vec![];
        let mut at = old;
        while at != common {
            left.push(at.clone());
            let Some(parent) = self.chain.tree().parent(&at) else {
                break;
            };
            at = parent.into();
        }
        let mut confirmed = BTreeSet::new();
        for cid in entered {
            for tx in self.transactions(&cid)? {
                confirmed.insert(content_id(&tx)?);
            }
        }
        let mut returned = vec![];
        for cid in left.iter().rev() {
            returned.extend(
                self.transactions(cid)?
                    .into_iter()
                    .filter(|tx| content_id(tx).is_ok_and(|cid| !confirmed.contains(&cid))),
            );
        }
        self.event(MiningEvent::TipMoved(TipMove {
            tip_cid: tip,
            confirmed,
            returned,
            left,
        }))
    }
    async fn run(mut self, mut input: mpsc::Receiver<Command>) -> anyhow::Result<()> {
        let mut timer = tokio::time::interval(std::time::Duration::from_millis(250));
        loop {
            self.cancel_abandoned_fetches().await?;
            self.cancel_abandoned_templates();
            self.drain().await?;
            let mut next = self.chain.acquisition_frontier();
            for path in self.levels.ordered() {
                next.extend(self.levels.get(&path).unwrap().acquisition_frontier());
            }
            self.network.prioritize_acquisitions(next);
            let mut distances = self.chain.body_distances();
            for path in self.levels.ordered() {
                if let Some(core) = self.levels.get(&path) {
                    for (cid, distance) in core.body_distances() {
                        distances
                            .entry(cid)
                            .and_modify(|d| *d = (*d).min(distance))
                            .or_insert(distance);
                    }
                }
            }
            self.content_cache.lock().unwrap().order(distances);
            self.publish_health();
            self.maintain_retention();
            self.maintain_discovery().await?;
            tokio::select! {
             Some(request)=self.acquisitions.recv()=>self.acquire_dependency(request).await?,
             completion=self.preflights.next(), if self.preflights.active()=>{
                match completion? {
                    preflight::Completion::Template(done)=>self.complete_template(*done)?,
                    preflight::Completion::Connection(done)=>self.complete_connection(done)?,
                    preflight::Completion::ChildConnection(done)=>self.complete_child_connection(*done)?,
                    preflight::Completion::Root(done)=>{
                        let effects=self.mining.complete_preflight(done,now())?;
                        self.enqueue(effects);
                    },
                    preflight::Completion::Child(path,done)=>{
                        if self.child_mining.contains_key(&path) {
                            let effects=self.child_mining.get_mut(&path).unwrap().core.complete_preflight(done,now())?;
                            self.enqueue_child_mining(&path,effects);
                        }
                    }
                }
             },
             command=input.recv()=>match command {#[cfg(test)] Some(Command::Inspect(inspect))=>inspect.into_inner().unwrap()(&mut self),Some(Command::Request(route,body,reply))=>{self.api(route,body,reply)?},Some(Command::Shutdown)|None=>{let _=self.ledger.save();self.network.stop().await;return Ok(())}},
             event=self.network.next()=>match event?{Some(event)=>self.network_event(event).await?,None=>return Err(anyhow::anyhow!("Ivy stopped"))},
             _=timer.tick()=>{if self.last_ledger_save.elapsed()>=std::time::Duration::from_secs(30){let _=self.ledger.save();self.last_ledger_save=std::time::Instant::now();}self.network.tick().await?;self.tick_fact_turn()?;}
            }
        }
    }
    async fn network_event(&mut self, event: NetworkEvent) -> anyhow::Result<()> {
        match event {
            NetworkEvent::ReadEndpoints(id, path, endpoints) => {
                let response = self.read_endpoint_result(&path, endpoints);
                self.reply(id, response);
            }
            NetworkEvent::Dialed(endpoint, paths, result) => {
                self.discovery.dialed(endpoint, &paths, result, now())
            }
            NetworkEvent::Ready(peer) => {
                let effects = self.chain.peer_ready(peer.clone(), now());
                self.child_peer_changed(&peer);
                self.queue.push_back(Work::Chain(effects));
            }
            NetworkEvent::HostingChanged(peer) => self.child_peer_changed(&peer),
            NetworkEvent::Closed(peer) => {
                self.discovery.session_lost(now());
                self.chain.peer_closed(&peer);
                for path in self.levels.ordered() {
                    self.levels.get_mut(&path).unwrap().peer_closed(&peer);
                }
            }
            NetworkEvent::Message(peer, topic, bytes) => {
                if topic == super::handshake::TRANSACTION_AVAILABLE {
                    if let Ok(value) = wire::decode_json_value(&bytes)
                        && let Some(cid) = value
                            .get("volumeRootCID")
                            .and_then(Value::as_str)
                            .filter(|cid| lattice_cashew::canonical_cid(cid).is_ok())
                    {
                        let cid = cid.to_owned();
                        let id = self.id()?;
                        self.fetches
                            .insert(id, Fetch::Transaction(peer.clone(), cid.clone()));
                        self.network.fetch(id, cid, false, Some(&peer)).await?;
                    }
                } else {
                    match self.chain.received_wire(&peer, &topic, &bytes, now()) {
                        Ok(WireDispatch::Applied(effects)) => {
                            self.queue.push_back(Work::Chain(effects))
                        }
                        Ok(WireDispatch::OtherLevel { path, message }) => {
                            if self.levels.get(&path).is_some() {
                                self.child_message(&path, &peer, message)?;
                                return Ok(());
                            }
                            let response = match message {
                                SyncMessage::GetStream { request_id, .. } => {
                                    Some(SyncMessage::Stream(StreamPage {
                                        request_id,
                                        log_id: String::new(),
                                        entries: vec![],
                                        has_more: false,
                                    }))
                                }
                                SyncMessage::GetData { request_id, .. }
                                | SyncMessage::GetAncestors { request_id, .. } => {
                                    Some(SyncMessage::Headers(HeadersResponse {
                                        request_id,
                                        entries: vec![],
                                        has_more: false,
                                    }))
                                }
                                _ => None,
                            };
                            if let Some(response) = response {
                                let (topic, bytes) = wire::encode(&response, &path)?;
                                self.network.send(peer, topic.into(), bytes, 0).await?;
                            }
                        }
                        Ok(WireDispatch::UnknownTopic) => {}
                        Err(crate::core::chain::CoreWireError::Decode(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            NetworkEvent::Sent(id, ok) => {
                if let Some((path, peer, token)) = self.child_served.remove(&id)
                    && ok
                    && let Some(core) = self.levels.get_mut(&path)
                {
                    let effects = core.headers_served(&peer, token, now());
                    self.queue.push_back(Work::Child(path, effects));
                }
                if let Some((peer, token)) = self.served.remove(&id)
                    && ok
                {
                    let effects = self.chain.headers_served(&peer, token, now());
                    self.queue.push_back(Work::Chain(effects));
                }
            }
            NetworkEvent::FetchBusy(id) => {
                if matches!(self.fetches.get(&id), Some(Fetch::Operator(_))) {
                    self.fetches.remove(&id);
                    self.reply(id, (503, json!({"error":{"message":"busy"}})));
                } else {
                    // Reuse the ordinary unavailable-content transition without
                    // creating a consensus refusal or discarding a pending job.
                    self.network.requeue_unavailable(id);
                }
            }
            NetworkEvent::Fetched(id, volumes, _reservation) => {
                if let Some(fetch) = self.fetches.remove(&id) {
                    if let Fetch::Worker(reply, _) = fetch {
                        let _ = reply.send(acquire::Answer {
                            volumes: volumes.unwrap_or_default(),
                            reservation: _reservation,
                        });
                        return Ok(());
                    }
                    if let Fetch::Operator(root) = fetch {
                        use base64::Engine;
                        let volume = volumes.and_then(|vs| vs.into_iter().find(|v| v.root == root));
                        let response = match volume {
                            Some(v) => (
                                200,
                                json!({"cid":v.root,"entries":v.entries.into_iter().map(|(cid,bytes)|(cid,base64::engine::general_purpose::STANDARD.encode(bytes))).collect::<BTreeMap<_,_>>()}),
                            ),
                            None => (404, json!({"error":{"message":"notServed"}})),
                        };
                        self.reply(id, response);
                        return Ok(());
                    }

                    if let Some(volumes) = &volumes {
                        if let Fetch::Body(cid) | Fetch::ChildBody(_, cid) = &fetch {
                            self.content_cache
                                .lock()
                                .unwrap()
                                .body(cid.clone(), volumes);
                        }
                        let scope = format!("network-{id}");
                        self.storage.cache_volumes(&scope, volumes)?;
                        if let Fetch::Body(cid) = &fetch {
                            self.connection_pins
                                .entry(cid.clone())
                                .or_default()
                                .push(scope);
                        } else if let Fetch::ChildBody(path, cid) = &fetch {
                            self.connection_pins
                                .entry(format!("{}:{cid}", path.join("/")))
                                .or_default()
                                .push(scope);
                        } else {
                            self.transient.push(scope);
                        }
                    }
                    match fetch {
                        Fetch::Operator(_) | Fetch::Worker(..) => unreachable!(),
                        Fetch::ChildBody(path, cid) => {
                            if let Some(core) = self.levels.get_mut(&path) {
                                let effects = if volumes.is_some() {
                                    core.body_arrived(&cid, now())
                                } else {
                                    core.body_unavailable(&cid, now())
                                };
                                self.queue.push_back(Work::Child(path, effects));
                            }
                        }
                        Fetch::ChildIndex(path, peer, cid) => {
                            if self.levels.get(&path).is_some() {
                                let bytes = volumes
                                    .as_ref()
                                    .and_then(|vs| vs.iter().find_map(|v| v.entries.get(&cid)));
                                let storage = self.storage.clone();
                                storage.atomic_fact_turn(|| -> anyhow::Result<()> {
                                    let effects =
                                        self.levels.get_mut(&path).unwrap().child_index_fetched(
                                            &peer,
                                            &cid,
                                            bytes.map(Vec::as_slice),
                                            now(),
                                        )?;
                                    self.queue.push_back(Work::Child(path, effects));
                                    self.wake_children()?;
                                    Ok(())
                                })?;
                            }
                        }
                        Fetch::Body(cid) => {
                            let effects = if volumes.is_some() {
                                self.chain.body_arrived(&cid, now())
                            } else {
                                self.chain.body_unavailable(&cid, now())
                            };
                            self.queue.push_back(Work::Chain(effects));
                        }
                        Fetch::Index(peer, cid) => {
                            let bytes = volumes
                                .as_ref()
                                .and_then(|vs| vs.iter().find_map(|v| v.entries.get(&cid)));
                            let effects = self.chain.child_index_fetched(
                                &peer,
                                &cid,
                                bytes.map(Vec::as_slice),
                                now(),
                            )?;
                            self.queue.push_back(Work::Chain(effects));
                        }
                        Fetch::Transaction(peer, cid) => {
                            if volumes.is_some()
                                && let Ok(header) = Header::<Transaction>::from_cid(&cid)
                                    .and_then(|h| h.resolve(self.storage.as_ref(), None))
                            {
                                let mut tx = header.node.as_deref().unwrap().clone();
                                if let Ok(body) = tx.body.resolve(self.storage.as_ref(), None) {
                                    tx.body = body;
                                    self.receive_transaction(tx, TransactionOrigin::Peer(peer))?;
                                }
                            }
                        }
                    }
                }
            }
        };
        Ok(())
    }
    async fn drain(&mut self) -> anyhow::Result<()> {
        let mut deferred_preflights = VecDeque::new();
        let mut deferred_connections = VecDeque::new();
        while let Some(work) = self.queue.pop_front() {
            match work {
                Work::RootConnect(jobs) => deferred_connections.push_back(Work::RootConnect(jobs)),
                Work::ChildConnect(path, job) => {
                    deferred_connections.push_back(Work::ChildConnect(path, job))
                }
                Work::ReadEndpoints(id, path) => {
                    self.network.lookup_read_endpoints(id, path).await?
                }
                Work::ChildMining(path, effect) => {
                    if let MiningEffect::Preflight(job) = effect.as_ref() {
                        if self
                            .child_mining
                            .get(&path)
                            .is_none_or(|m| !m.core.state().preflight_wanted(job))
                        {
                            continue;
                        }
                        deferred_preflights.push_back(Work::ChildMining(path, effect));
                        continue;
                    }
                    self.child_mining_effect(path, *effect).await?;
                }
                Work::HostLevels(id, paths) => {
                    let response = match self.configure_children(paths).await {
                        Ok(()) => (
                            200,
                            json!({"chains":self.levels.ordered().iter().map(|p|p.join("/")).collect::<Vec<_>>()}),
                        ),
                        Err(e) => error(e),
                    };
                    self.reply(id, response);
                }
                Work::Child(path, effects) => self.child_effects(path, effects).await?,
                Work::OperatorFetch(id, cid) => {
                    if self.fetches.contains_key(&id) {
                        self.network.retrieve(id, cid).await?;
                    }
                }
                Work::Chain(effects) => {
                    for effect in effects.sync {
                        match effect {
                            SyncEffect::Send(peer, message) => {
                                let (topic, bytes) = wire::encode(&message, &["Nexus".into()])?;
                                self.network.send(peer, topic.into(), bytes, 0).await?;
                            }
                            SyncEffect::DisconnectStalled(peer) => {
                                self.network.disconnect(&peer).await?
                            }
                            SyncEffect::ServeHeaders {
                                peer,
                                token,
                                request_id,
                                cids,
                                has_more,
                            } => {
                                let mut entries = vec![];
                                for cid in cids {
                                    if let Some((block, children)) =
                                        self.storage.journal().header(&cid)?
                                    {
                                        entries.push(HeaderEntry {
                                            block,
                                            children: Some(children),
                                            proofs: vec![],
                                            spec: None,
                                        });
                                    }
                                }
                                let mut response = HeadersResponse {
                                    request_id,
                                    entries,
                                    has_more,
                                };
                                let (topic, bytes) = loop {
                                    match wire::encode(
                                        &SyncMessage::Headers(response.clone()),
                                        &["Nexus".into()],
                                    ) {
                                        Ok(value) => break value,
                                        Err(wire::WireError::Oversized)
                                            if !response.entries.is_empty() =>
                                        {
                                            response.entries.pop();
                                            response.has_more = true;
                                        }
                                        Err(error) => return Err(error.into()),
                                    }
                                };
                                let id = self.id()?;
                                self.served.insert(id, (peer.clone(), token));
                                self.network.send(peer, topic.into(), bytes, id).await?;
                            }
                        }
                    }
                    for effect in effects.headers {
                        match effect {
                            HeaderEffect::DisconnectInvalidProof(peer) => {
                                self.network.disconnect_invalid_proof(&peer).await?
                            }
                            HeaderEffect::FetchChildIndex { peer, cid } => {
                                let id = self.id()?;
                                self.fetches
                                    .insert(id, Fetch::Index(peer.clone(), cid.clone()));
                                self.network.fetch(id, cid, false, Some(&peer)).await?;
                            }
                        }
                    }
                    for effect in effects.bodies {
                        match effect {
                            BodyEffect::Fetch(cid) => {
                                if !self.needs_fetch.contains(&cid)
                                    && self.storage.fetch_volume(&cid).is_some()
                                {
                                    let effects = self.chain.body_arrived(&cid, now());
                                    self.queue.push_back(Work::Chain(effects));
                                } else {
                                    let id = self.id()?;
                                    self.fetches.insert(id, Fetch::Body(cid.clone()));
                                    self.network.fetch_body(id, cid, 0, None).await?;
                                }
                            }
                            BodyEffect::Cancel(cid) => {
                                let ids: Vec<_> = self
                                    .fetches
                                    .iter()
                                    .filter_map(|(id, f)| {
                                        matches!(f,Fetch::Body(root) if root==&cid).then_some(*id)
                                    })
                                    .collect();
                                for id in ids {
                                    self.fetches.remove(&id);
                                    self.network.cancel_fetch(id).await?;
                                }
                                self.needs_fetch.remove(&cid);
                            }
                            BodyEffect::Connect(jobs) => {
                                deferred_connections.push_back(Work::RootConnect(jobs));
                            }
                        }
                    }
                }
                Work::Mining(effect) => match *effect {
                    MiningEffect::Preflight(job) => {
                        if !self.mining.state().preflight_wanted(&job) {
                            continue;
                        }
                        deferred_preflights
                            .push_back(Work::Mining(Box::new(MiningEffect::Preflight(job))));
                    }
                    MiningEffect::BuildTemplate(job) => {
                        if self.mining.state().template_job_pending(&job) {
                            deferred_preflights.push_back(Work::Mining(Box::new(
                                MiningEffect::BuildTemplate(job),
                            )));
                        }
                    }
                    MiningEffect::TemplateIssued(id, t) => {
                        if let Some(path) = self.child_build_replies.remove(&id) {
                            self.complete_child_build(id, path, t.block)?;
                        } else {
                            self.reply(id,(200,json!({"workID":t.work_id,"block":t.block,"searchTarget":t.search_target,"targets":t.targets,"chainPath":["Nexus"],"expiresInMilliseconds":30000,"templateDigest":t.digest,"chains":t.chains.iter().map(|c|json!({"chainPath":c.chain_path,"target":c.target,"height":c.height.to_string(),"rewardRecipient":c.reward_recipient})).collect::<Vec<_>>()})));
                        }
                    }
                    MiningEffect::TemplateRefused(id, error)
                    | MiningEffect::WorkRefused(id, error) => self.reply(id, error_fn(error)),
                    MiningEffect::TransactionRefused(id, e) => self.reply(id, error_fn(e)),
                    MiningEffect::TransactionAdmitted {
                        reply_id,
                        cid,
                        count,
                        bytes,
                    } => self.reply(
                        reply_id,
                        (
                            200,
                            json!({"transactionCID":cid,"mempoolCount":count,"mempoolBytes":bytes}),
                        ),
                    ),
                    MiningEffect::AnnounceTransaction(cid) => {
                        let bytes = serde_json::to_vec(&json!({"volumeRootCID":cid}))?;
                        for peer in self.network.peers() {
                            self.network
                                .send(
                                    peer,
                                    super::handshake::TRANSACTION_AVAILABLE.into(),
                                    bytes.clone(),
                                    0,
                                )
                                .await?;
                        }
                    }
                    MiningEffect::Mined(id, block) => {
                        let cid = content_id(&block)?;
                        let content = self.submitted_template_content.remove(&id);
                        let header = Volume::new(block.clone())?;
                        let volumes = lattice_cashew::volume::serialize_recursive(&header, &())?;
                        let scope = format!("mined-{cid}");
                        self.storage.cache_volumes(&scope, &volumes)?;
                        self.connection_pins
                            .entry(cid.clone())
                            .or_default()
                            .push(scope);
                        let children = block
                            .children
                            .resolve(self.storage.as_ref(), None)?
                            .node
                            .as_deref()
                            .unwrap()
                            .clone();
                        let storage = self.storage.clone();
                        // A hash that misses the root's own target may still
                        // meet a child's: then only the children are weighed.
                        let mut settled = None;
                        let child_proofs = storage.atomic_fact_turn(|| -> anyhow::Result<_> {
                            if !block.has_valid_pow() {
                                settled = Some("childOnly");
                            } else if self.chain.tree().contains(&cid) {
                                settled = Some("duplicate");
                            } else {
                                match self.chain.admit_header(&block, &children, now()) {
                                    Ok(effects) => self.queue.push_back(Work::Chain(effects)),
                                    Err(crate::storage::StoreError::Admission(_)) => {
                                        settled = Some("invalid")
                                    }
                                    Err(error) => return Err(error.into()),
                                }
                            }
                            self.mined_children(&block)
                        })?;
                        if settled.is_none()
                            && let Some(content) = content
                        {
                            self.queued_template_content.insert(cid.clone(), content);
                        }
                        // Reply is deferred until the queued body import crosses the journal barrier.
                        self.mined_replies.push(MinedReply {
                            id,
                            cid,
                            children: child_proofs,
                            settled,
                        });
                    }
                    MiningEffect::ReturnTransactions { left, carried } => {
                        for cid in left {
                            for tx in self.returned_transactions(&cid)? {
                                if !carried.contains(&content_id(&tx)?) {
                                    self.event(MiningEvent::TransactionReceived(
                                        tx,
                                        TransactionOrigin::Returned,
                                    ))?;
                                }
                            }
                        }
                    }
                    MiningEffect::PoolChanged(_) => {
                        unreachable!("durable mining consumes pool deltas")
                    }
                },
            }
        }
        for MinedReply {
            id,
            cid,
            children,
            settled,
        } in std::mem::take(&mut self.mined_replies)
        {
            let executed = self.chain.tree().is_executed(&cid);
            // Swift answers held side headers that the body window will not
            // execute. This acknowledges weighing, not a validation verdict.
            let side = self.chain.tree().contains(&cid)
                && !self.chain.tree().is_canonical(&cid)
                && !crate::core::body::fork_children(self.chain.tree()).contains(&cid);
            let accepted = executed || (side && !self.chain.tree().is_excluded_root(&cid));
            if settled.is_none() && !accepted && !self.chain.tree().is_excluded_root(&cid) {
                if self.replies.contains_key(&id) {
                    self.mined_replies.push(MinedReply {
                        id,
                        cid,
                        children,
                        settled,
                    });
                }
                continue;
            }
            let accepted = accepted && settled.is_none();
            let disposition = if let Some(settled) = settled {
                settled
            } else if self.chain.tree().executed_prefix() == Some(cid.as_str()) {
                "canonicalized"
            } else if accepted {
                "acceptedSide"
            } else {
                "invalid"
            };
            let mut durable_children = vec![];
            for (directory, child_cid) in children {
                let path = vec!["Nexus".into(), directory.clone()];
                let proofs = self.storage.journal().saved_proofs(
                    &path,
                    std::slice::from_ref(&child_cid),
                    None,
                )?;
                if proofs
                    .get(&child_cid)
                    .is_some_and(|ps| ps.iter().any(|p| p.root_cid == cid))
                {
                    durable_children.push(json!({"directory":directory,"childCID":child_cid}));
                }
            }
            self.reply(id,(200,json!({"accepted":accepted,"disposition":disposition,"tipCID":self.chain.tree().executed_prefix(),"durableChildProofs":durable_children})));
        }
        // Dequeue checks again whether each still has anything to decide: a
        // later effect of this drain can have moved the tip.
        deferred_preflights
            .make_contiguous()
            .sort_by_key(|work| !preflight::awaited(work));
        // Execute current reducer/connection work before scheduling mining CPU
        // jobs, as Swift nextJob prefers its execution queue. Preparation is
        // delayed too, so stale work consumes neither a worker nor a WAL lease.
        // Swift's execution queue wins the next free worker over mining.
        // Existing mining workers finish normally; cancellation cannot preempt
        // blocking work or release its immutable content lease early.
        while !self.preflights.full() {
            let Some(job) = deferred_connections.pop_front() else {
                break;
            };
            match job {
                Work::RootConnect(jobs) => {
                    if let Some(task) = self.prepare_connection(jobs)? {
                        self.preflights.start_connection(task);
                    }
                }
                Work::ChildConnect(path, job) => {
                    if let Some(task) = self.prepare_child_connection(path, job)? {
                        self.preflights.start_child_connection(task);
                    }
                }
                _ => unreachable!(),
            }
        }
        self.queue.extend(deferred_connections);
        while !self.preflights.full() {
            let Some(work) = deferred_preflights.pop_front() else {
                break;
            };
            match work {
                Work::Mining(effect) => match *effect {
                    MiningEffect::Preflight(job) => {
                        if let Some(task) = self
                            .mining
                            .prepare_root_preflight(&job, self.chain.tree())?
                        {
                            self.preflights.start(task);
                        }
                    }
                    MiningEffect::BuildTemplate(job) => {
                        if let Some(task) = self.prepare_template(job)? {
                            self.preflights.start_template(task);
                        }
                    }
                    _ => unreachable!("only mining CPU jobs are deferred"),
                },
                Work::ChildMining(path, effect) => self.child_mining_effect(path, *effect).await?,
                _ => unreachable!("only mining CPU jobs are deferred"),
            }
        }
        self.queue.extend(deferred_preflights);
        self.release_unused_connection_pins()?;
        for scope in std::mem::take(&mut self.transient) {
            self.storage.release_cached_volumes(&scope)?;
        }
        self.completed_connection_content.clear();
        Ok(())
    }
    fn api(
        &mut self,
        route: String,
        body: Value,
        reply: oneshot::Sender<(u16, Value)>,
    ) -> anyhow::Result<()> {
        match self.endpoint_path(&route) {
            Ok(Some(path)) => {
                if self.replies.len() >= 128 {
                    let _ = reply.send((503, json!({"error":{"message":"busy"}})));
                } else if path.len() > 2 && self.levels.get(&path[..path.len() - 1]).is_none() {
                    let _ = reply.send((404, json!({"error":{"message":"unknownChain"}})));
                } else {
                    let id = self.id()?;
                    self.replies.insert(id, reply);
                    self.queue.push_back(Work::ReadEndpoints(id, path));
                }
                return Ok(());
            }
            Err(e) => {
                let _ = reply.send(error(e));
                return Ok(());
            }
            Ok(None) => {}
        }
        if route == "/child-blocks/build" {
            return self.request_child_build(&body, reply);
        }
        if let Some(response) = self.child_author(&route, &body)? {
            let _ = reply.send(response);
            return Ok(());
        }
        if route == "POST /sweep" {
            self.maintain_retention();
            let response = match self.storage.sweep() {
                Ok(removed) => (200, json!({"removed":removed})),
                Err(e) => error(e),
            };
            let _ = reply.send(response);
            return Ok(());
        }
        let route = if let Some(query) = route.strip_prefix("/status?") {
            let chain = form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "chainPath")
                .map(|(_, value)| value.into_owned());
            if chain.as_deref().is_none_or(|path| path == "Nexus") {
                "/status".to_owned()
            } else {
                route
            }
        } else {
            route
        };
        if route == "POST /hosted-chains" {
            let paths = configuration::parse(&body);
            match paths {
                Ok(paths) => {
                    if self.replies.len() >= 128 {
                        let _ = reply.send((503, json!({"error":{"message":"busy"}})));
                    } else {
                        let id = self.id()?;
                        self.replies.insert(id, reply);
                        self.queue.push_back(Work::HostLevels(id, paths));
                    }
                }
                Err(e) => {
                    let _ = reply.send(error(e));
                }
            }
            return Ok(());
        }
        if let Some(response) = self.read(&route) {
            let _ = reply.send(response);
            return Ok(());
        }
        if let Some(cid) = route.strip_prefix("/fetch/") {
            if lattice_cashew::canonical_cid(cid).is_err() {
                let _ = reply.send(error("invalidCID"));
                return Ok(());
            }
            if self.replies.len() >= 128 {
                let _ = reply.send((503, json!({"error":{"message":"busy"}})));
                return Ok(());
            }
            let id = self.id()?;
            self.replies.insert(id, reply);
            self.fetches.insert(id, Fetch::Operator(cid.into()));
            self.queue.push_back(Work::OperatorFetch(id, cid.into()));
            return Ok(());
        }
        if let Some(response) = self.operator(&route, &body)? {
            let _ = reply.send(response);
            return Ok(());
        }
        if let Some(peer) = route.strip_prefix("/serving-credit/") {
            let response = match self.ledger.standing(peer) {
                Ok(standing) => (200, json!({"peer":peer,"standing":standing})),
                Err(e) => error(e),
            };
            let _ = reply.send(response);
            return Ok(());
        }
        if route == "/serving-credit" {
            let response = match body
                .get("peer")
                .and_then(Value::as_str)
                .zip(body.get("bytes").and_then(Value::as_i64))
            {
                Some((peer, bytes)) => match self.ledger.credit(peer, bytes) {
                    Ok(standing) => (200, json!({"peer":peer,"standing":standing})),
                    Err(super::serving::ServingError::NotSaved) => {
                        (503, json!({"error":{"message":"notSaved"}}))
                    }
                    Err(e) => error(e),
                },
                None => error("invalid serving credit request"),
            };
            let _ = reply.send(response);
            return Ok(());
        }
        if route == "/status" {
            let digest = self.template_digest();
            let tip = self.mining.state().tip_cid();
            let _=reply.send((200,json!({"phase":"active","chainPath":["Nexus"],"nexusGenesisCID":self.genesis,"tipCID":tip,"height":self.chain.tree().height(tip).unwrap_or(0).to_string(),"revision":self.chain.tree().current_revision().to_string(),"mempoolCount":self.mining.state().mempool().count(),"mempoolBytes":self.mining.state().mempool().byte_count(),"templateDigest":digest,"version":env!("CARGO_PKG_VERSION"),"startedAt":self.started_at,"bestHeaderHeight":self.chain.tree().height(self.chain.tree().canonical_tip()).unwrap_or(0).to_string()})));
            return Ok(());
        }
        if self.replies.len() >= 128 {
            let _ = reply.send((503, json!({"error":{"message":"busy"}})));
            return Ok(());
        }
        if route == "/mining/templates"
            && let Some(refusal) = self.template_refusal()
        {
            let _ = reply.send(error(refusal));
            return Ok(());
        }
        let id = self.id()?;
        let event: Result<MiningEvent, String> = match route.as_str() {
            "/mining/templates" => parse_template(&body, &self.levels.ordered())
                .map(|request| MiningEvent::TemplateRequested(id, Box::new(request))),
            "/mining/work" => body
                .get("workID")
                .and_then(Value::as_str)
                .zip(body.get("nonce").and_then(Value::as_u64))
                .filter(|(id, _)| !id.is_empty() && id.len() <= 1024)
                .map(|(work_id, nonce)| MiningEvent::SubmitWork {
                    reply_id: id,
                    work_id: work_id.into(),
                    nonce,
                })
                .ok_or("invalidWorkID".into()),
            "/transactions" => body
                .get("transaction")
                .cloned()
                .ok_or("missing transaction".into())
                .and_then(super::transaction::decode)
                .map(|tx| MiningEvent::TransactionReceived(tx, TransactionOrigin::Submitted(id))),
            _ => Err("unknown route".into()),
        };
        match event {
            Ok(event) => {
                if let MiningEvent::SubmitWork { work_id, .. } = &event
                    && let Some(content) = self.template_content.get(work_id)
                {
                    self.submitted_template_content.insert(id, content.clone());
                }
                self.replies.insert(id, reply);
                match event {
                    MiningEvent::TransactionReceived(tx, origin) => {
                        self.receive_transaction(tx, origin)?
                    }
                    other => self.event(other)?,
                };
            }
            Err(message) => {
                let _ = reply.send(error(message));
            }
        }
        Ok(())
    }
}
fn error_fn(cause: impl ToString) -> (u16, Value) {
    error(cause.to_string())
}
/// A miner's plan: each entry names a distinct chain of this node's tree.
fn parse_template(body: &Value, hosted: &[Vec<String>]) -> Result<TemplateRequest, String> {
    if !body.is_object() {
        return Err("invalid template request".into());
    }
    if body.get("rewards").is_some() {
        return Err("rewards was replaced by recipients".into());
    }
    if body.get("mode").is_some() {
        return Err("mining template modes do not exist".into());
    }
    let entries = |field: &str, refusal: &str| match body.get(field) {
        None | Some(Value::Null) => Ok(vec![]),
        Some(value) => value.as_array().cloned().ok_or(refusal.to_owned()),
    };
    let chain = |value: Option<&Value>| {
        let path: Vec<String> = serde_json::from_value(value?.clone()).ok()?;
        let (root, below) = path.split_first()?;
        (root == "Nexus" && below.iter().all(|d| lattice_primitives::child_directory(d)))
            .then_some(path)
    };
    let mut request = TemplateRequest::default();
    const EXCLUSION: &str = "invalidExclusion";
    for entry in entries("exclude", EXCLUSION)? {
        let path = chain(Some(&entry))
            .filter(|p| p.len() > 1)
            .ok_or(EXCLUSION)?;
        if !request.exclude.insert(path) {
            return Err(EXCLUSION.into());
        }
    }
    // A block carries its descendants, so a chain is left out with its subtree.
    if hosted.iter().any(|path| {
        !request.exclude.contains(path)
            && (2..path.len()).any(|depth| request.exclude.contains(&path[..depth]))
    }) {
        return Err("excludedAncestor".into());
    }
    const RECIPIENT: &str = "invalidRecipientPlan";
    for entry in entries("recipients", RECIPIENT)? {
        let path = chain(entry.get("chainPath")).ok_or(RECIPIENT)?;
        let address = entry
            .get("address")
            .and_then(Value::as_str)
            .filter(|a| lattice_primitives::standard_cid(a))
            .ok_or(RECIPIENT)?
            .to_owned();
        let repeated = if path.len() == 1 {
            request.reward_recipient.replace(address)
        } else {
            request.child_recipients.insert(path, address)
        };
        if repeated.is_some() {
            return Err(RECIPIENT.into());
        }
    }
    const WORK: &str = "invalidMinimumWork";
    let mut seen = BTreeSet::new();
    for entry in entries("minimumWork", WORK)? {
        let path = chain(entry.get("chainPath")).ok_or(WORK)?;
        let work: UInt256 = entry
            .get("work")
            .and_then(|w| serde_json::from_value(w.clone()).ok())
            .filter(|w| super::template::minimum_work_target(*w).is_some())
            .ok_or(WORK)?;
        if !seen.insert(path.clone()) {
            return Err(WORK.into());
        }
        // A filter binds only chains the template builds.
        if path.len() == 1 || hosted.contains(&path) && !request.exclude.contains(&path) {
            request.minimum_work.insert(path, work);
        }
    }
    Ok(request)
}

#[cfg(test)]
mod plan_tests {
    use super::*;
    #[test]
    fn a_miners_plan_names_each_chain_once() {
        let path = |p: &str| p.split('/').map(str::to_owned).collect::<Vec<_>>();
        let hosted = [path("Nexus/A"), path("Nexus/A/B"), path("Nexus/C")];
        let parse = |body: Value| parse_template(&body, &hosted);
        let to = lattice_cashew::cid_for_bytes(0x71, b"miner");
        let pay = |p: &str| json!({"chainPath":path(p),"address":to});
        let floor = |p: &str| json!({"chainPath":path(p),"work":format!("{:064x}",16)});

        let plan = parse(json!({
            "recipients":[pay("Nexus"),pay("Nexus/Unhosted")],
            "exclude":[path("Nexus/C")],
            "minimumWork":[floor("Nexus"),floor("Nexus/C"),floor("Nexus/Unhosted")]
        }))
        .unwrap();
        assert_eq!(plan.reward_recipient, Some(to.clone()));
        assert!(plan.child_recipients.contains_key(&path("Nexus/Unhosted")));
        assert!(plan.exclude.contains(&path("Nexus/C")));
        assert_eq!(
            plan.minimum_work.keys().collect::<Vec<_>>(),
            [&path("Nexus")],
            "a floor binds only what the template builds"
        );
        for (body, refusal) in [
            (json!({"exclude":[["Nexus"]]}), "invalidExclusion"),
            (
                json!({"exclude":[path("Nexus/C"),path("Nexus/C")]}),
                "invalidExclusion",
            ),
            (json!({"exclude":[path("Nexus/A")]}), "excludedAncestor"),
            (
                json!({"recipients":[pay("Nexus"),pay("Nexus")]}),
                "invalidRecipientPlan",
            ),
            (
                json!({"recipients":[{"chainPath":["Nexus"],"address":"me"}]}),
                "invalidRecipientPlan",
            ),
            (
                json!({"minimumWork":[floor("Nexus"),floor("Nexus")]}),
                "invalidMinimumWork",
            ),
            (
                json!({"minimumWork":[{"chainPath":["Nexus"],"work":"0"}]}),
                "invalidMinimumWork",
            ),
        ] {
            assert_eq!(parse(body).unwrap_err(), refusal);
        }
    }
}
