//! Root node process entry point. Configuration paths are relative to the JSON file.
use anyhow::{Context, bail};
use ivy_core::PeerEndpoint;
use lattice_cashew::SerializedVolume;
use lattice_node::config::{
    Layout, MergedConfig, NEXUS, Topology, operator_address, peer_endpoint,
};
use lattice_node::runtime::{
    api::{self, Cookie, RpcBackend, RpcFuture},
    connections::{self, raise_open_files},
    host::{
        DiscoveryConfig, FinalityWindows, HostConfig, HostHandle,
        start_with_hosted_overlay_configuration,
    },
    lifecycle::{EXIT_RESTART, Ending, Lifecycle, perform_requested_wipe},
    nexus,
    operator_config::OperatorConfig,
    tokens::Tokens,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Config {
    directory: PathBuf,
    #[serde(default)]
    serving_max_concurrent: Option<usize>,
    #[serde(default)]
    serving_max_in_flight_volume_bytes: Option<usize>,
    #[serde(default)]
    max_acquisition_bytes: Option<usize>,
    #[serde(default)]
    state: lattice_node::storage::StateRetention,
    #[serde(default)]
    block_bodies: lattice_node::storage::BodyRetention,
    /// The public Nexus chain, unless another is named.
    #[serde(default)]
    genesis_cid: Option<String>,
    #[serde(default)]
    finality_window: Option<u64>,
    #[serde(default)]
    finality_windows: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    bootstrap_files: Vec<PathBuf>,
    identity_key: PathBuf,
    #[serde(default = "relay_fee_default")]
    min_relay_fee: u64,
    #[serde(default = "overlay_default")]
    listen: SocketAddr,
    #[serde(default)]
    web_socket_port: Option<u16>,
    #[serde(default)]
    external_address: Option<std::net::IpAddr>,
    #[serde(default = "rpc_default")]
    rpc: SocketAddr,
    #[serde(default)]
    cookie_file: Option<PathBuf>,
    #[serde(default)]
    public_read: Option<SocketAddr>,
    #[serde(default)]
    public_read_url: Option<String>,
    #[serde(default)]
    public_submit: bool,
    #[serde(default = "public_fetches_default")]
    public_read_fetches: usize,
    #[serde(default)]
    public_read_rates: lattice_node::runtime::public_rate::RateLimits,
    #[serde(default)]
    allowed_origins: BTreeSet<String>,
    /// A listener for operators on other machines, `address:port`, with the
    /// file of its tokens.
    #[serde(default)]
    operator_listen: Option<String>,
    #[serde(default)]
    operator_tokens: Option<PathBuf>,
    #[serde(default)]
    operator_allowed_origins: BTreeSet<String>,
    /// With none of these three, the public chain's own seeds; an empty list
    /// means no peers.
    #[serde(default)]
    seeds: Option<Vec<Seed>>,
    #[serde(default)]
    seed_peers: Option<Vec<Seed>>,
    #[serde(default)]
    fixed_seed_peers: Option<Vec<Seed>>,
    #[serde(default)]
    host_chain: Vec<String>,
    #[serde(default)]
    premine_to: Vec<String>,
    #[serde(default)]
    genesis_transactions: Vec<String>,
    #[serde(default)]
    chain_peer: Vec<String>,
    #[serde(default)]
    policy_module: Vec<PathBuf>,
    #[serde(default = "peer_search_default")]
    peer_search_interval: f64,
    #[serde(default = "peer_target_default")]
    peer_target: usize,
    #[serde(default = "peers_before_seeds_default")]
    peers_before_seeds: usize,
    #[serde(default = "announce_lifetime_default")]
    announce_lifetime: u64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Seed {
    public_key: String,
    host: String,
    port: u16,
}
/// Tells a process manager not to start it again as it is: sysexits' EX_CONFIG.
const EXIT_CONFIGURATION: u8 = 78;
const LAST_ANSWERS: std::time::Duration = std::time::Duration::from_secs(5);
impl Config {
    /// What a host's settings stand for.
    fn of_host(layout: &Layout, settings: &Topology) -> anyhow::Result<Self> {
        let settings = settings.clone();
        let mut config: Self = serde_json::from_value(serde_json::json!({
            "directory": layout.storage(), "identityKey": layout.identity(),
        }))?;
        let hosting = layout.hosting(&settings)?;
        config.host_chain = hosting.host_chain;
        config.premine_to = hosting.premine_to;
        config.genesis_transactions = hosting.genesis_transactions;
        config.chain_peer = hosting.chain_peer;
        config.policy_module = hosting.policy_module;
        config.listen.set_port(settings.listen);
        config.rpc.set_port(settings.rpc);
        config.web_socket_port = settings.web_socket;
        config.external_address = settings.external_address.map(|a| a.parse()).transpose()?;
        config.public_read = settings
            .public_read
            .map(|port| SocketAddr::from(([0, 0, 0, 0], port)));
        config.public_read_url = settings.public_read_url;
        config.public_submit = settings.public_submit.unwrap_or(config.public_submit);
        config.public_read_fetches = settings
            .public_read_fetches
            .unwrap_or(config.public_read_fetches);
        let rates = &mut config.public_read_rates;
        rates.listener = settings.public_read_max_rate.unwrap_or(rates.listener);
        rates.submit = settings.public_submit_rate.unwrap_or(rates.submit);
        config.allowed_origins = settings.rpc_allowed_origins.into_iter().flatten().collect();
        config.operator_listen = settings.operator_listen;
        config.operator_tokens = settings.operator_tokens.map(PathBuf::from);
        config.operator_allowed_origins = settings
            .operator_allowed_origins
            .into_iter()
            .flatten()
            .collect();
        config.min_relay_fee = settings.min_relay_fee.unwrap_or(config.min_relay_fee);
        config.serving_max_concurrent = settings.serving_max_concurrent;
        config.serving_max_in_flight_volume_bytes = settings.serving_max_in_flight_volume_bytes;
        config.max_acquisition_bytes = settings
            .max_acquisition_bytes
            .map(usize::try_from)
            .transpose()?;
        if let Some(state) = settings.state {
            config.state = serde_json::from_value(state.into())?;
        }
        if let Some(bodies) = settings.block_bodies {
            config.block_bodies = serde_json::from_value(bodies.into())?;
        }
        config.finality_window = settings.finality_window;
        config.finality_windows = settings.finality_windows.unwrap_or_default();
        config.announce_lifetime = settings
            .announce_lifetime
            .unwrap_or(config.announce_lifetime);
        config.seeds = settings
            .peers
            .and_then(|mut peers| peers.0.remove(NEXUS))
            .map(|list| {
                let seed = |peer: &String| {
                    let peer = peer_endpoint(peer).context("invalid peer")?;
                    Ok(Seed {
                        public_key: peer.public_key,
                        host: peer.host,
                        port: peer.port,
                    })
                };
                list.iter().map(seed).collect::<anyhow::Result<_>>()
            })
            .transpose()?;
        Ok(config)
    }
    /// The public chain's own seeds, when nothing says otherwise.
    fn default_peers(&self) -> bool {
        self.genesis_cid
            .as_deref()
            .is_none_or(|cid| cid == nexus::GENESIS_CID)
            && self.seeds.is_none()
            && self.seed_peers.is_none()
            && self.fixed_seed_peers.is_none()
    }
    /// What the node hosts, listens on and declines, once every check of a
    /// start passes. `base` is what the settings' paths are relative to.
    fn plan(&self, base: &Path) -> anyhow::Result<Plan> {
        if !self.rpc.ip().is_loopback() {
            bail!("operator RPC must bind a loopback address");
        }
        if self.default_peers()
            && std::env::var("LATTICE_FORBID_DEFAULT_PEERS").is_ok_and(|v| v == "1")
        {
            bail!("LATTICE_FORBID_DEFAULT_PEERS is set: name peers, or none with an empty list");
        }
        if self.public_submit && self.public_read.is_none() {
            bail!("publicSubmit requires publicRead");
        }
        self.public_read_rates
            .validate()
            .map_err(anyhow::Error::msg)?;
        let assignment_path = |entry: String| match entry.split_once('=') {
            Some((chain, file)) => {
                format!("{}={}", chain, resolve(base, Path::new(file)).display())
            }
            None => entry,
        };
        let hosting = serde_json::json!({
            "hostChain": self.host_chain.iter().cloned().map(assignment_path).collect::<Vec<_>>(),
            "premineTo": self.premine_to,
            "genesisTransactions": self.genesis_transactions.iter().cloned().map(assignment_path).collect::<Vec<_>>(),
            "chainPeer": self.chain_peer,
            "policyModule": self.policy_module.iter().map(|p|resolve(base,p)).collect::<Vec<_>>()
        });
        let mut taken: Vec<_> = [Some(self.listen), Some(self.rpc), self.public_read]
            .into_iter()
            .flatten()
            .map(|address| address.port())
            .collect();
        let operator = match (&self.operator_listen, &self.operator_tokens) {
            (Some(listen), Some(file)) => {
                let address = operator_address(listen)?;
                if taken.contains(&address.1) {
                    bail!("operatorListen must use a port of its own");
                }
                taken.push(address.1);
                Some((address, Tokens::load(&resolve(base, file))?))
            }
            (None, None) if self.operator_allowed_origins.is_empty() => None,
            (None, None) => bail!("operatorAllowedOrigins requires operatorListen"),
            _ => bail!("operatorListen and operatorTokens go together"),
        };
        let mut overlay = overlay_config(self.web_socket_port, &taken, self.external_address)?;
        let finality = FinalityWindows::new(self.finality_window, self.finality_windows.clone())?;
        if let Some(value) = self.serving_max_concurrent {
            overlay.resources.serving_max_concurrent = value;
        }
        if let Some(value) = self.serving_max_in_flight_volume_bytes {
            overlay.resources.serving_max_in_flight_volume_bytes = value;
        }
        if let Some(value) = self.max_acquisition_bytes {
            overlay.resources.max_acquisition_bytes = value;
        }
        overlay.resources.validate()?;
        lattice_node::runtime::host::check_hosting(&hosting)?;
        Ok(Plan {
            hosting,
            overlay,
            finality,
            operator,
        })
    }
}
/// See `Config::plan`.
struct Plan {
    hosting: Value,
    overlay: lattice_node::runtime::network::OverlayConfig,
    finality: FinalityWindows,
    /// The remote operator listener's address and tokens.
    operator: Option<((String, u16), Tokens)>,
}
fn overlay_config(
    port: Option<u16>,
    taken: &[u16],
    external_address: Option<std::net::IpAddr>,
) -> anyhow::Result<lattice_node::runtime::network::OverlayConfig> {
    use lattice_node::runtime::network::{OverlayConfig, WebSocketListener};
    let bind = |port| SocketAddr::from(([0, 0, 0, 0], port));
    let websocket = match port {
        Some(0) => WebSocketListener::Off,
        Some(port) => {
            if taken.contains(&port) {
                bail!("webSocketPort must differ from the other ports");
            }
            WebSocketListener::Required(bind(port))
        }
        None if taken.contains(&4002) => WebSocketListener::Off,
        None => WebSocketListener::IfAvailable(bind(4002)),
    };
    Ok(OverlayConfig {
        resources: Default::default(),
        websocket,
        external_address,
    })
}
fn public_fetches_default() -> usize {
    4
}
fn peer_search_default() -> f64 {
    DiscoveryConfig::default().peer_search_interval
}
fn peer_target_default() -> usize {
    DiscoveryConfig::default().peer_target
}
fn peers_before_seeds_default() -> usize {
    DiscoveryConfig::default().peers_before_seeds
}
fn announce_lifetime_default() -> u64 {
    DiscoveryConfig::default().announce_lifetime
}
fn relay_fee_default() -> u64 {
    1
}
fn overlay_default() -> SocketAddr {
    "0.0.0.0:4001".parse().unwrap()
}
fn rpc_default() -> SocketAddr {
    "127.0.0.1:8080".parse().unwrap()
}
fn resolve(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_owned()
    } else {
        base.join(path)
    }
}
fn read_bounded(path: &Path, limit: usize) -> anyhow::Result<Vec<u8>> {
    let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        bail!("{} exceeds size limit", path.display());
    }
    Ok(bytes)
}
struct Backend(
    HostHandle,
    f64,
    Arc<Lifecycle>,
    Option<Arc<OperatorConfig>>,
    PathBuf,
    Option<Arc<Tokens>>,
);
impl RpcBackend for Backend {
    fn tokens(&self) -> Option<Arc<Tokens>> {
        self.5.clone()
    }
    fn config(&self) -> Option<Arc<OperatorConfig>> {
        self.3.clone()
    }
    fn metrics(&self) -> Option<String> {
        Some(self.0.metrics(self.1))
    }
    fn mining_events(&self) -> Option<futures_util::stream::BoxStream<'static, String>> {
        Some(self.0.mining_events())
    }
    fn lifecycle(&self) -> Option<Arc<Lifecycle>> {
        Some(self.2.clone())
    }
    fn storage(&self) -> Option<PathBuf> {
        Some(self.4.clone())
    }
    fn health(&self, route: String) -> RpcFuture {
        let value = self.0.health(&route);
        Box::pin(async move { Ok(value) })
    }
    fn remote_volume(&self, cid: String) -> lattice_node::runtime::api::VolumeFuture {
        let handle = self.0.clone();
        Box::pin(async move {
            let (status, value) = handle
                .request(&format!("/fetch/{cid}"), serde_json::json!({}))
                .await?;
            match status {
                200 => Ok(lattice_node::runtime::public_fetch::decode_rpc_archive(
                    &cid, &value,
                )),
                404 => Ok(None),
                _ => Err(anyhow::anyhow!("volume retrieval busy")),
            }
        })
    }

    fn volume(&self, cid: String) -> lattice_node::runtime::api::VolumeFuture {
        let handle = self.0.clone();
        Box::pin(async move { handle.volume(&cid).await })
    }
    fn volumes(
        &self,
        cids: Vec<String>,
        maximum: usize,
    ) -> lattice_node::runtime::api::VolumesFuture {
        let handle = self.0.clone();
        Box::pin(async move { handle.volumes(cids, maximum).await })
    }

    fn request(&self, route: String, body: Value) -> RpcFuture {
        let handle = self.0.clone();
        Box::pin(async move { handle.request(&route, body).await })
    }
}
async fn stop_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {r=tokio::signal::ctrl_c()=>r?,_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
    }
    Ok(())
}
/// A state may be as deep as the keys written to it make it, and going through
/// it takes stack for each level. Threads take memory only for what they use.
const STACK: usize = 64 << 20;
fn main() -> anyhow::Result<ExitCode> {
    let node = || {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(STACK)
            .build()
            .expect("starting the runtime")
            .block_on(serve())
    };
    let main = std::thread::Builder::new().stack_size(STACK).spawn(node);
    let ended = main.expect("starting the node's thread").join();
    ended.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}
async fn serve() -> anyhow::Result<ExitCode> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let root = match args.as_slice() {
        [flag, root] if flag == "--root" => Some(root.as_str()),
        [one] => one.strip_prefix("--root="),
        _ => None,
    };
    // Asked for by a service manager. One that comes before the node can
    // reload is kept until it can; uncaught, it would end the process.
    let reload = Arc::new(tokio::sync::Notify::new());
    #[cfg(unix)]
    if root.is_some() {
        use tokio::signal::unix::{SignalKind, signal};
        let mut hangups = signal(SignalKind::hangup())?;
        let reload = reload.clone();
        tokio::spawn(async move {
            while hangups.recv().await.is_some() {
                reload.notify_one();
            }
        });
    }
    let mut configured = false;
    match (run(&args, root, &mut configured, reload).await, root) {
        (Err(error), Some(root)) if !configured => {
            lattice_node::log::say(&format!("lattice-node: {root}: {error:#}"));
            Ok(ExitCode::from(EXIT_CONFIGURATION))
        }
        (ended, _) => ended,
    }
}
/// `configured` once the settings are known to be ones it can start from.
async fn run(
    args: &[String],
    root: Option<&str>,
    configured: &mut bool,
    reload: Arc<tokio::sync::Notify>,
) -> anyhow::Result<ExitCode> {
    let process_start_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs_f64();
    if args == ["--help"] || args == ["-h"] {
        println!(
            "Usage: lattice-node --root PATH | --config PATH\n\n--root takes every setting from lattice.json and config.d under PATH.\n--config takes them from one file. See docs/CONFIGURATION.md."
        );
        return Ok(ExitCode::SUCCESS);
    }
    let open_files = raise_open_files();
    let mut owned = None;
    let (config, base) = match (root, args) {
        (Some(root), _) => {
            let layout = Layout::new(std::fs::canonicalize(root)?);
            let merged = MergedConfig::load(&layout.root)?;
            for note in &merged.inert {
                lattice_node::log::say(&format!("lattice-node: configuration: {note}"));
            }
            let config = Config::of_host(&layout, &merged.topology)?;
            let base = layout.root.clone();
            owned = Some((layout, merged));
            (config, base)
        }
        (None, [flag, path]) if flag == "--config" => {
            let path = std::fs::canonicalize(path).context("config file not found")?;
            let config = serde_json::from_slice::<Config>(&read_bounded(&path, 1 << 20)?)
                .context("invalid node config")?;
            let base = path.parent().context("config has no parent")?;
            (config, base.to_owned())
        }
        _ => bail!("usage: lattice-node --root PATH | --config PATH"),
    };
    let base = base.as_path();
    let plan = config.plan(base)?;
    let default_peers = config.default_peers();
    let genesis_cid = config
        .genesis_cid
        .unwrap_or_else(|| nexus::GENESIS_CID.into());
    lattice_cashew::canonical_cid(&genesis_cid).context("invalid genesis CID")?;
    let public = genesis_cid == nexus::GENESIS_CID;
    let directory = resolve(base, &config.directory);
    let mut volumes: Vec<SerializedVolume> = Vec::new();
    for file in config.bootstrap_files {
        let mut batch: Vec<SerializedVolume> =
            serde_json::from_slice(&read_bounded(&resolve(base, &file), 64 << 20)?)
                .context("invalid bootstrap volumes")?;
        volumes.append(&mut batch);
    }
    if public && volumes.is_empty() {
        volumes = nexus::genesis_volumes()?;
    }
    let endpoint = |s: Seed| -> anyhow::Result<PeerEndpoint> {
        if s.host.is_empty()
            || s.port == 0
            || s.public_key.len() != 64
            || hex::decode(&s.public_key).map_or(true, |k| k.len() != 32)
        {
            bail!("invalid seed endpoint");
        }
        Ok(PeerEndpoint {
            public_key: s.public_key,
            host: s.host,
            port: s.port,
        })
    };
    let seeds = config
        .seeds
        .unwrap_or_default()
        .into_iter()
        .map(endpoint)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let seed_peers = config
        .seed_peers
        .unwrap_or_default()
        .into_iter()
        .map(endpoint)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let fixed_seed_peers = config
        .fixed_seed_peers
        .unwrap_or_default()
        .into_iter()
        .map(endpoint)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let (seed_peers, fixed_seed_peers) = if default_peers {
        let [named, fixed] = nexus::seeds();
        (named, fixed)
    } else {
        (seed_peers, fixed_seed_peers)
    };
    let serving_in_flight_bytes = plan.overlay.resources.serving_max_in_flight_volume_bytes;
    *configured = true;
    if let Some((layout, _)) = &owned {
        perform_requested_wipe(layout)?;
    }
    let key = lattice_node::identity::load_or_create(&resolve(base, &config.identity_key))?;
    let mut host = start_with_hosted_overlay_configuration(
        HostConfig {
            directory: directory.clone(),
            genesis_cid,
            bootstrap_volumes: volumes,
            signing_key: key,
            listen: config.listen,
            min_relay_fee: config.min_relay_fee,
            seeds,
        },
        lattice_node::storage::RetentionPolicy {
            state: config.state,
            bodies: config.block_bodies,
        },
        DiscoveryConfig {
            peer_search_interval: config.peer_search_interval,
            peer_target: config.peer_target,
            peers_before_seeds: config.peers_before_seeds,
            announce_lifetime: config.announce_lifetime,
            seed_peers,
            fixed_seed_peers,
        },
        lattice_node::runtime::host::ReadEndpointConfig {
            public_read_url: config.public_read_url,
            public_submit: config.public_submit,
        },
        // A host's chains start once it runs: one that cannot is reported,
        // and does not stop the others.
        match owned {
            Some(_) => serde_json::json!({"hostChain": []}),
            None => plan.hosting,
        },
        plan.finality,
        plan.overlay,
    )
    .await?;
    let owned = match owned {
        Some((layout, merged)) => {
            let at = layout.clone();
            let plan = move |settings: &Topology| {
                Ok(Config::of_host(&at, settings)?.plan(&at.root)?.hosting)
            };
            let config = OperatorConfig::new(layout, merged, Box::new(plan), host.handle.clone());
            config.start().await;
            // They may have been changed until the storage was locked.
            config.reload().await;
            let reloaded = config.clone();
            tokio::spawn(async move {
                loop {
                    reload.notified().await;
                    if reloaded.reload().await {
                        lattice_node::log::say("lattice-node: configuration read again");
                    }
                }
            });
            Some(config)
        }
        None => None,
    };
    let setup = async {
        let public_listener = match config.public_read {
            Some(address) => Some(
                tokio::net::TcpListener::bind(address)
                    .await
                    .with_context(|| format!("publicRead: {address}"))?,
            ),
            None => None,
        };
        let operator = match plan.operator {
            Some(((host, port), tokens)) => {
                // Its address may be a network's that is not up, and may have
                // come from another machine: the node runs without it.
                let listener = match tokio::net::TcpListener::bind((host.as_str(), port)).await {
                    Ok(listener) => Some(listener),
                    Err(error) => {
                        let why = format!("operatorListen: {host}:{port}: {error}");
                        lattice_node::log::say(&format!("lattice-node: {why}"));
                        if let Some(config) = &owned {
                            config.not_listening(why).await;
                        }
                        None
                    }
                };
                (listener, Some(Arc::new(tokens)))
            }
            None => (None, None),
        };
        let listener = tokio::net::TcpListener::bind(config.rpc)
            .await
            .with_context(|| format!("rpc: {}", config.rpc))?;
        let address = listener.local_addr()?;
        let cookie_path = config
            .cookie_file
            .map(|p| resolve(base, &p))
            .unwrap_or_else(|| directory.join(lattice_node::config::COOKIE));
        let cookie = Arc::new(Cookie::create(&cookie_path, config.allowed_origins)?);
        // For whoever is beside the node: its port may be any.
        let record = directory.join(lattice_node::config::RPC_ADDRESS);
        lattice_node::config::write_durably(&record, format!("http://{address}\n").as_bytes())?;
        Ok::<_, anyhow::Error>((listener, address, cookie, public_listener, operator))
    }
    .await;
    let (listener, address, cookie, public_listener, operator) = match setup {
        Ok(v) => v,
        Err(error) => {
            let _ = host.handle.shutdown().await;
            let _ = host.task.await;
            return Err(error);
        }
    };
    let lifecycle = Arc::new(Lifecycle::default());
    let backend = |config, tokens| {
        Arc::new(Backend(
            host.handle.clone(),
            process_start_time,
            lifecycle.clone(),
            config,
            directory.clone(),
            tokens,
        ))
    };
    let (operator_listener, tokens) = operator;
    let operators = backend(owned, tokens.clone());
    let local = api::router(operators.clone(), cookie.clone());
    // At most 3/8 of the files: the rest are for the chains, the peers and
    // whoever is beside the node.
    let mut outside = vec![];
    let (mut public_address, mut operator_address) = (None, None);
    if let (Some(listener), Some(tokens)) = (operator_listener, tokens) {
        operator_address = Some(listener.local_addr()?.to_string());
        let origins = config.operator_allowed_origins;
        let app = api::remote_router(operators, tokens, origins);
        outside.push((listener, app, 64.min(open_files / 8)));
    }
    if let Some(listener) = public_listener {
        public_address = Some(listener.local_addr()?.to_string());
        let app = lattice_node::runtime::public_api::router_with_fetch_budget(
            backend(None, None),
            config.public_read_rates,
            config.public_submit,
            config.public_read_fetches,
            serving_in_flight_bytes,
        )?;
        outside.push((listener, app, 512.min(open_files / 4)));
    }
    let (stop, _) = tokio::sync::watch::channel(false);
    let mut servers = tokio::task::JoinSet::new();
    let stopped = || {
        let mut stopped = stop.subscribe();
        async move {
            let _ = stopped.wait_for(|stopped| *stopped).await;
        }
    };
    let serving = axum::serve(listener, local).with_graceful_shutdown(stopped());
    servers.spawn(serving.into_future());
    for (listener, app, bound) in outside {
        servers.spawn(connections::serve(listener, app, bound, stopped()));
    }
    lattice_node::log::say(&format!(
        "lattice-node {}: peers at {}, operator API at {address}",
        lattice_node::VERSION,
        host.overlay_addr
    ));
    println!(
        "{}",
        serde_json::json!({"event":"ready","rpc":address.to_string(),"overlay":host.overlay_addr.to_string(),"webSocket":host.websocket_addr.map(|a| a.to_string()),"publicKey":host.public_key,"publicRead":public_address,"operator":operator_address})
    );
    enum End {
        Signal(anyhow::Result<()>),
        Host(Result<anyhow::Result<()>, tokio::task::JoinError>),
        Http(Result<std::io::Result<()>, tokio::task::JoinError>),
    }
    let end = tokio::select! {r=stop_signal()=>End::Signal(r),_=lifecycle.begun()=>End::Signal(Ok(())),r=&mut host.task=>End::Host(r),Some(r)=servers.join_next()=>End::Http(r)};
    // However it ends, nothing asked for from here on is taken.
    let _ = lifecycle.ask(Ending::Stop, || Ok(()));
    let _ = stop.send(true);
    let _ = host.handle.shutdown().await;
    if !matches!(&end, End::Host(_)) {
        host.task.await??;
    }
    // Answers on their way are sent. A client that stalls holds up no more.
    let answered = async {
        while let Some(ended) = servers.join_next().await {
            ended??;
        }
        anyhow::Ok(())
    };
    if let Ok(answered) = tokio::time::timeout(LAST_ANSWERS, answered).await {
        answered?;
    }
    drop(cookie);
    let _ = std::fs::remove_file(directory.join(lattice_node::config::RPC_ADDRESS));
    match end {
        End::Signal(r) => r?,
        End::Host(r) => r??,
        End::Http(r) => r??,
    }
    Ok(match lifecycle.asked() {
        Some(Ending::Restart) => ExitCode::from(EXIT_RESTART),
        _ => ExitCode::SUCCESS,
    })
}

#[cfg(test)]
mod overlay_tests {
    use super::*;
    use lattice_node::runtime::network::WebSocketListener;
    #[test]
    fn browser_listener_default_off_required_and_public_read_collision() {
        assert!(matches!(overlay_config(None, &[], None).unwrap().websocket,
            WebSocketListener::IfAvailable(address) if address.port() == 4002));
        assert!(matches!(
            overlay_config(Some(0), &[], None).unwrap().websocket,
            WebSocketListener::Off
        ));
        let public = &[4002];
        assert!(matches!(
            overlay_config(None, public, None).unwrap().websocket,
            WebSocketListener::Off
        ));
        assert!(overlay_config(Some(4002), public, None).is_err());
        let external = Some("2001:db8::7".parse().unwrap());
        let options = overlay_config(Some(4003), public, external).unwrap();
        assert_eq!(options.external_address, external);
        assert!(
            matches!(options.websocket, WebSocketListener::Required(address) if address.port() == 4003)
        );
    }
}
