//! A host's settings: one JSON object, `lattice.json` in the root merged with
//! the fragments of `config.d/`. The keys, their checks and the merge rules
//! are the Swift node's, so one root's settings mean the same to both.
mod fragments;
mod layout;
mod replace;
mod tree;
pub use fragments::{BASE_NAME, FRAGMENTS_DIRECTORY, Layer, MergedConfig, valid_fragment_name};
pub use layout::{Hosting, Layout};
pub(crate) use replace::replace;
pub use replace::{remove_durably, write_durably};
pub use tree::{ChainSettings, HostedChain, HostedTree};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const FILE_NAME: &str = "lattice.json";
pub const NEXUS: &str = "Nexus";
/// Mining settings a `lattice.json` once held; the miner reads its own file.
pub const RETIRED_MINING_KEY: &str = "mine";
const MAX_ANNOUNCE_LIFETIME: u64 = 86_400;
const MIN_ACQUISITION_BYTES: u64 = 64 * 1024 * 1024;

/// Peers by chain path. An array is Nexus's list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "PeersJson", into = "PeersJson")]
pub struct ChainPeers(pub BTreeMap<String, Vec<String>>);
#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum PeersJson {
    Nexus(Vec<String>),
    ByChain(BTreeMap<String, Vec<String>>),
}
impl From<PeersJson> for ChainPeers {
    fn from(value: PeersJson) -> Self {
        match value {
            PeersJson::Nexus(list) => Self([(NEXUS.into(), list)].into()),
            PeersJson::ByChain(map) => Self(map),
        }
    }
}
impl From<ChainPeers> for PeersJson {
    fn from(ChainPeers(mut map): ChainPeers) -> Self {
        match (map.len(), map.remove(NEXUS)) {
            (1, Some(list)) => Self::Nexus(list),
            (_, Some(list)) => {
                map.insert(NEXUS.into(), list);
                Self::ByChain(map)
            }
            (_, None) => Self::ByChain(map),
        }
    }
}

macro_rules! topology {
    ($($(#[$meta:meta])* $name:ident: $type:ty,)*) => {
        /// The settings, each absent when nothing sets it.
        #[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        pub struct Topology {
            pub listen: u16,
            pub rpc: u16,
            $($(#[$meta])*
            #[serde(default, skip_serializing_if = "Option::is_none")]
            pub $name: Option<$type>,)*
        }
    };
}
topology! {
    web_socket: u16,
    peers: ChainPeers,
    public_read: u16,
    external_address: String,
    /// This and the next are accepted and ignored: no limit is per client.
    public_read_rate: f64,
    public_read_expensive_rate: f64,
    public_read_max_rate: f64,
    public_read_fetches: usize,
    #[serde(rename = "publicReadURL")]
    public_read_url: String,
    #[serde(rename = "webSocketURL")]
    web_socket_url: String,
    public_submit: bool,
    public_submit_rate: f64,
    min_relay_fee: u64,
    serving_max_concurrent: usize,
    serving_max_in_flight_volume_bytes: usize,
    max_acquisition_bytes: u64,
    block_bodies: String,
    state: String,
    state_window: u64,
    state_windows: BTreeMap<String, u64>,
    finality_window: u64,
    finality_windows: BTreeMap<String, u64>,
    announce_lifetime: u64,
    connect_batch: u64,
    hosted_chains: Vec<String>,
    rpc_allowed_origins: Vec<String>,
    operator_listen: String,
    operator_tokens: String,
    operator_allowed_origins: Vec<String>,
}

/// Whether `path` is a chain's path, written as every reader writes it.
pub fn is_chain_path(path: &str) -> bool {
    let parts: Vec<_> = path.split('/').map(str::to_owned).collect();
    let genesis = (parts.len() == 1).then_some(crate::runtime::nexus::GENESIS_CID);
    lattice_primitives::ChainRuntimeContext::new(parts, genesis).is_ok()
}
fn is_child_path(path: &str) -> bool {
    path != NEXUS && is_chain_path(path)
}

/// `public-key@host:port`, a bracketed IPv6 host unbracketed.
pub fn peer_endpoint(value: &str) -> Option<ivy_core::PeerEndpoint> {
    let (key, address) = value.split_once('@')?;
    let (host, port) = host_port(address)?;
    (key.len() == 64 && hex::decode(key).is_ok()).then(|| ivy_core::PeerEndpoint {
        public_key: key.into(),
        host,
        port,
    })
}
fn host_port(value: &str) -> Option<(String, u16)> {
    let (host, port) = value.rsplit_once(':')?;
    let port = port.parse().ok().filter(|port| *port != 0)?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    (!host.is_empty()).then(|| (host.into(), port))
}

impl Topology {
    /// The object's settings, refusing a key this node does not know.
    fn read(mut object: Map<String, Value>) -> Result<Self> {
        object.remove(RETIRED_MINING_KEY);
        Ok(serde_json::from_value(Value::Object(object))?)
    }

    fn validate(&self) -> Result<()> {
        let mut listed = BTreeSet::from([NEXUS]);
        for child in self.hosted_chains.iter().flatten() {
            let parent = child.rsplit_once('/').map(|(parent, _)| parent);
            ensure!(
                is_child_path(child)
                    && parent.is_some_and(|parent| listed.contains(parent))
                    && listed.insert(child),
                "hosted chain {child} is not a new Nexus-rooted path listed after its parent"
            );
        }
        for (chain, list) in self.peers.iter().flat_map(|peers| &peers.0) {
            ensure!(
                listed.contains(chain.as_str()),
                "peers are listed for {chain}, which is not a hosted chain"
            );
            if let Some(peer) = list.iter().find(|peer| peer_endpoint(peer).is_none()) {
                bail!("peer {peer} for {chain} is not public-key@host:port");
            }
        }
        if let Some(bodies) = &self.block_bodies {
            ensure!(
                ["all", "none"].contains(&bodies.as_str()),
                "blockBodies is all or none, not {bodies}"
            );
        }
        if let Some(state) = &self.state {
            ensure!(
                ["all", "recent", "tip", "none"].contains(&state.as_str()),
                "state is all, recent or none, not {state}"
            );
        }
        if let Some(seconds) = self.announce_lifetime {
            ensure!(
                (1..=MAX_ANNOUNCE_LIFETIME).contains(&seconds),
                "announceLifetime is 1 to {MAX_ANNOUNCE_LIFETIME} seconds"
            );
        }
        ensure!(
            self.connect_batch != Some(0),
            "connectBatch is at least 1 block"
        );
        let mut ports = BTreeSet::new();
        for port in [Some(self.listen), Some(self.rpc), self.public_read]
            .into_iter()
            .flatten()
        {
            ensure!(
                port != 0 && ports.insert(port),
                "port {port} is zero or used twice"
            );
        }
        if let Some(port) = self.web_socket.filter(|port| *port != 0) {
            ensure!(ports.insert(port), "port {port} is used twice");
        }
        for (name, rate) in [
            ("publicReadRate", self.public_read_rate),
            ("publicReadExpensiveRate", self.public_read_expensive_rate),
            ("publicReadMaxRate", self.public_read_max_rate),
            ("publicSubmitRate", self.public_submit_rate),
        ] {
            ensure!(
                rate.is_none_or(|rate| rate.is_finite() && rate >= 0.),
                "{name} must be finite and nonnegative"
            );
        }
        ensure!(
            self.operator_listen.is_some() == self.operator_tokens.is_some(),
            "operatorListen and operatorTokens go together"
        );
        if let Some(listen) = &self.operator_listen {
            let (_, port) = host_port(listen)
                .filter(|(host, _)| {
                    host == "localhost" || host.parse::<std::net::IpAddr>().is_ok()
                })
                .context("operatorListen must be address:port, the address an IPv4 or IPv6 literal ([::1]:8090) or localhost")?;
            ensure!(
                !ports.contains(&port),
                "operatorListen must use a port of its own, not one of listen, rpc, publicRead or webSocket"
            );
        }
        ensure!(
            self.operator_allowed_origins.is_none() || self.operator_listen.is_some(),
            "operatorAllowedOrigins requires operatorListen"
        );
        if let Some(address) = &self.external_address {
            ensure!(
                address.parse::<std::net::IpAddr>().is_ok(),
                "externalAddress must be an IP address"
            );
        }
        if let Some(url) = &self.public_read_url {
            ensure!(
                crate::core::read_endpoints::valid_url(url),
                "publicReadURL must be an absolute http(s) URL with a host and no credentials, query or fragment"
            );
        }
        if let Some(url) = &self.web_socket_url {
            let host = ["ws://", "wss://"].iter().find_map(|s| url.strip_prefix(s));
            ensure!(
                url.len() <= 256
                    && url.bytes().all(|b| (0x21..=0x7e).contains(&b))
                    && host.is_some_and(|host| !host.is_empty() && !host.starts_with('/')),
                "webSocketURL must be a ws:// or wss:// URL of at most 256 printable ASCII bytes"
            );
            ensure!(
                self.web_socket.is_some_and(|port| port != 0),
                "webSocketURL needs the WebSocket listener: set webSocket to its port"
            );
        }
        ensure!(
            self.max_acquisition_bytes
                .is_none_or(|bytes| bytes >= MIN_ACQUISITION_BYTES),
            "maxAcquisitionBytes must be at least {MIN_ACQUISITION_BYTES}, the bytes one block's fetch may hold"
        );
        ensure!(
            self.serving_max_concurrent != Some(0)
                && self.serving_max_in_flight_volume_bytes != Some(0),
            "servingMaxConcurrent and servingMaxInFlightVolumeBytes must be positive"
        );
        ensure!(
            self.public_submit != Some(true) || self.public_read.is_some(),
            "publicSubmit requires publicRead"
        );
        Ok(())
    }

    /// The settings that check but that this node does not act on.
    fn unsupported(&self) -> Vec<String> {
        [
            (
                self.state_windows.is_some()
                    || self.state_window.is_some_and(|blocks| blocks != 1)
                    || (self.state.as_deref() == Some("recent") && self.state_window.is_none()),
                "state windows: with state recent this node keeps the state of each chain's tip only",
            ),
            (
                self.connect_batch.is_some_and(|blocks| blocks != 1),
                "connectBatch: this node commits each block by itself",
            ),
            (
                self.web_socket_url.is_some(),
                "webSocketURL: this node does not advertise one",
            ),
            (
                self.operator_listen.is_some(),
                "operatorListen: this node has no remote operator listener",
            ),
            (
                self.public_read_rate.is_some() || self.public_read_expensive_rate.is_some(),
                "publicReadRate, publicReadExpensiveRate: no limit is per client",
            ),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .map(|(_, note)| note.to_owned())
        .collect()
    }
}
#[cfg(test)]
mod tests;
