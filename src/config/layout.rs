//! Where a host's files are, under its root: the Swift node's places.
use super::{NEXUS, Topology};
use anyhow::{Context, Result};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    path::{Path, PathBuf},
};

/// The hosted chains and the files kept for them, as the host reads them.
#[derive(Clone, Debug, Default)]
pub struct Hosting {
    pub host_chain: Vec<String>,
    pub premine_to: Vec<String>,
    pub genesis_transactions: Vec<String>,
    pub chain_peer: Vec<String>,
    pub policy_module: Vec<PathBuf>,
}
/// What no chain created here ends in: `A.genesis.json` holds the genesis
/// transactions of `A`.
pub const GENESIS: &str = ".genesis";
/// Files of a running node in its storage.
pub const RPC_ADDRESS: &str = ".rpc-address";
pub const COOKIE: &str = ".cookie";
#[derive(Clone, Debug)]
pub struct Layout {
    pub root: PathBuf,
}
impl Layout {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
    pub fn storage(&self) -> PathBuf {
        self.root.join("chains").join(NEXUS)
    }
    /// Outside the storage, so that wiping one keeps the other.
    /// Where a node that runs says its operator API is, as a URL.
    pub fn rpc_address(&self) -> PathBuf {
        self.storage().join(RPC_ADDRESS)
    }
    pub fn cookie(&self) -> PathBuf {
        self.storage().join(COOKIE)
    }
    pub fn identity(&self) -> PathBuf {
        self.root.join("identity").join(format!("{NEXUS}.key"))
    }
    /// Outside the storage it asks to wipe.
    pub fn wipe_request(&self) -> PathBuf {
        self.root.join("run").join("wipe-requested")
    }
    pub fn fragment(&self, name: &str) -> PathBuf {
        self.root
            .join(super::FRAGMENTS_DIRECTORY)
            .join(format!("{name}.json"))
    }
    /// The names under `specs/`. A file is looked for among them, not asked
    /// for: some disks would answer with one that differs in case.
    pub fn spec_names(&self) -> Result<BTreeSet<OsString>> {
        match std::fs::read_dir(self.root.join("specs")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
            specs => Ok(specs?
                .map(|file| Ok(file?.file_name()))
                .collect::<std::io::Result<_>>()?),
        }
    }
    /// A file kept for a chain created here, by its kind.
    pub fn spec_file(&self, chain: &str, suffix: &str) -> PathBuf {
        let name: String = chain
            .bytes()
            .map(|byte| match byte {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'_' | b'-' => {
                    char::from(byte).to_string()
                }
                _ => format!("%{byte:02X}"),
            })
            .collect();
        self.root.join("specs").join(name + suffix)
    }
    /// The hosted chains with the files kept for them under `specs/`. A chain
    /// created here has its spec, and with it its premine recipient, genesis
    /// transactions and policy modules; any other is its path alone.
    pub fn hosting(&self, topology: &Topology) -> Result<Hosting> {
        let text = |path: &Path| path.to_string_lossy().into_owned();
        let mut hosting = Hosting::default();
        let names = self.spec_names()?;
        for chain in topology.hosted_chains.iter().flatten() {
            let spec = self.spec_file(chain, ".json");
            if names.contains(spec.file_name().unwrap_or_default()) && !chain.ends_with(GENESIS) {
                hosting.host_chain.push(format!("{chain}={}", text(&spec)));
                let recipient = self.spec_file(chain, ".premine-to");
                if recipient.try_exists()? {
                    let recipient =
                        std::fs::read_to_string(&recipient).with_context(|| text(&recipient))?;
                    if !recipient.trim().is_empty() {
                        hosting
                            .premine_to
                            .push(format!("{chain}={}", recipient.trim()));
                    }
                }
                let transactions = self.spec_file(chain, ".genesis.json");
                if transactions.try_exists()? {
                    hosting
                        .genesis_transactions
                        .push(format!("{chain}={}", text(&transactions)));
                }
            } else {
                hosting.host_chain.push(chain.clone());
            }
            let policies = self.spec_file(chain, ".policies");
            if policies.try_exists()? {
                let mut files = std::fs::read_dir(&policies)?
                    .map(|entry| Ok(entry?.path()))
                    .collect::<Result<Vec<_>>>()?;
                files.sort();
                hosting.policy_module.extend(files);
            }
            for peer in topology.peers.iter().flat_map(|p| p.0.get(chain)).flatten() {
                hosting.chain_peer.push(format!("{chain}={peer}"));
            }
        }
        Ok(hosting)
    }
}
