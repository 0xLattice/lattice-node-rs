//! The chains a host runs: every chain a layer lists, with its ancestors.
use super::NEXUS;
use std::collections::BTreeMap;

/// A chain's settings, merged across the layers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChainSettings {
    pub peers: Option<Vec<String>>,
    pub state_window: Option<u64>,
    pub finality_window: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostedChain {
    pub path: String,
    /// The layers that list it, in merge order; empty when it is implied.
    pub listed_by: Vec<String>,
    /// When no layer lists it: the listed chains under it, which keep it.
    pub implied_by: Vec<String>,
    pub settings: ChainSettings,
}
/// A child runs only under its parent, so a listed chain's ancestors are
/// hosted too. A chain stops once no layer lists it or any chain under it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostedTree {
    /// Nexus first, then every child after its parent.
    pub chains: Vec<HostedChain>,
}
impl HostedTree {
    pub(super) fn new(
        mut listed_by: BTreeMap<String, Vec<String>>,
        settings: &BTreeMap<String, ChainSettings>,
    ) -> Self {
        let order = |path: &String| (path.matches('/').count(), path.clone());
        let mut listed: Vec<_> = listed_by.keys().cloned().collect();
        listed.sort_by_key(order);
        let mut implied: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for path in &listed {
            let mut at = path.as_str();
            while let Some((parent, _)) = at.rsplit_once('/').filter(|(p, _)| *p != NEXUS) {
                if !listed_by.contains_key(parent) {
                    implied.entry(parent.into()).or_default().push(path.clone());
                }
                at = parent;
            }
        }
        let mut paths: Vec<_> = listed.into_iter().chain(implied.keys().cloned()).collect();
        paths.sort_by_key(order);
        paths.insert(0, NEXUS.into());
        let chains = paths
            .into_iter()
            .map(|path| HostedChain {
                listed_by: listed_by.remove(&path).unwrap_or_default(),
                implied_by: implied.remove(&path).unwrap_or_default(),
                settings: settings.get(&path).cloned().unwrap_or_default(),
                path,
            })
            .collect();
        Self { chains }
    }
    pub fn get(&self, path: &str) -> Option<&HostedChain> {
        self.chains.iter().find(|chain| chain.path == path)
    }
    /// The child chains, each after its parent.
    pub fn children(&self) -> Vec<String> {
        self.chains[1..].iter().map(|c| c.path.clone()).collect()
    }
    /// One value of every chain that sets it, by path.
    pub(super) fn each<T>(
        &self,
        value: impl Fn(&ChainSettings) -> Option<T>,
    ) -> Option<BTreeMap<String, T>> {
        let values: BTreeMap<_, _> = self
            .chains
            .iter()
            .filter_map(|chain| Some((chain.path.clone(), value(&chain.settings)?)))
            .collect();
        (!values.is_empty()).then_some(values)
    }
}
