//! The layers of a configuration, as systemd's drop-ins are: `lattice.json`
//! first, then each `config.d/<name>.json` in name order, so that several
//! tools can each own one file.
//!
//! Per key, the later layer's value wins. The hosted chains, each chain's
//! peers and the allowed origins are the union of every layer's; per-chain
//! windows are the later layer's, chain by chain. A null is no value. A
//! setting for a chain that is not hosted is left out and reported.
use super::*;
use std::{
    io::Read,
    path::{Path, PathBuf},
};

pub const FRAGMENTS_DIRECTORY: &str = "config.d";
/// `lattice.json`'s name as a layer; no fragment takes it.
pub const BASE_NAME: &str = "lattice";
const MAX_FILE: u64 = 1024 * 1024;
const UNION_LISTS: [&str; 2] = ["rpcAllowedOrigins", "operatorAllowedOrigins"];
const CHAIN_KEYS: [&str; 5] = [
    "hostedChains",
    "peers",
    "stateWindows",
    "finalityWindows",
    RETIRED_MINING_KEY,
];

/// One file of the configuration.
#[derive(Clone, Debug)]
pub struct Layer {
    pub name: String,
    pub object: Map<String, Value>,
}
impl Layer {
    pub fn parse(name: &str, bytes: &[u8]) -> Result<Self> {
        let object = text(bytes)
            .and_then(|text| Ok(serde_json::from_str(&text)?))
            .with_context(|| format!("{} must contain one JSON object", file_of(name)))?;
        Ok(Self {
            name: name.into(),
            object,
        })
    }
    fn read(name: &str, path: &Path) -> Result<Self> {
        let mut bytes = vec![];
        let read = std::fs::File::open(path)
            .and_then(|file| file.take(MAX_FILE + 1).read_to_end(&mut bytes));
        read.with_context(|| format!("{} cannot be read", path.display()))?;
        ensure!(
            bytes.len() as u64 <= MAX_FILE,
            "{} is over 1 MiB",
            path.display()
        );
        Self::parse(name, &bytes)
    }
    /// The hosted chains it lists, and its other settings, each checked.
    fn check(&self) -> Result<(Vec<String>, Topology)> {
        let mut chains = vec![];
        match self.object.get("hostedChains") {
            None | Some(Value::Null) => {}
            Some(Value::Array(entries)) => {
                for entry in entries {
                    let path = entry
                        .as_str()
                        .context("a hostedChains entry is a chain path")?;
                    ensure!(is_child_path(path), "{path} is not a child chain's path");
                    chains.push(path.to_owned());
                }
            }
            Some(_) => bail!("hostedChains is a list of chain paths"),
        }
        let mut object = self.object.clone();
        object.remove("hostedChains");
        object.retain(|_, value| !value.is_null());
        // Another layer may set these two.
        for port in ["listen", "rpc"] {
            object.entry(port).or_insert(1.into());
        }
        let settings = Topology::read(object)?;
        let named = [
            (
                "peers",
                settings
                    .peers
                    .as_ref()
                    .map(|p| p.0.keys().collect::<Vec<_>>()),
            ),
            (
                "stateWindows",
                settings.state_windows.as_ref().map(|m| m.keys().collect()),
            ),
            (
                "finalityWindows",
                settings
                    .finality_windows
                    .as_ref()
                    .map(|m| m.keys().collect()),
            ),
        ];
        for (key, chains) in named {
            if let Some(chain) = chains.iter().flatten().find(|chain| !is_chain_path(chain)) {
                bail!("{key} names {chain}, which is not a chain path");
            }
        }
        Ok((chains, settings))
    }
}
/// UTF-8, or what Windows PowerShell writes: a byte order mark, or UTF-16.
fn text(bytes: &[u8]) -> Result<String> {
    let wide = |unit: fn([u8; 2]) -> u16| {
        let (units, _) = bytes[2..].as_chunks();
        String::from_utf16(&units.iter().map(|b| unit(*b)).collect::<Vec<_>>())
    };
    Ok(match bytes {
        [0xff, 0xfe, ..] => wide(u16::from_le_bytes)?,
        [0xfe, 0xff, ..] => wide(u16::from_be_bytes)?,
        [0xef, 0xbb, 0xbf, rest @ ..] => String::from_utf8(rest.to_vec())?,
        _ => String::from_utf8(bytes.to_vec())?,
    })
}
fn file_of(layer: &str) -> String {
    match layer {
        BASE_NAME => FILE_NAME.into(),
        name => format!("{FRAGMENTS_DIRECTORY}/{name}.json"),
    }
}
/// Lowercase letters, digits, `.`, `_` and `-`, the first a letter or digit.
pub fn valid_fragment_name(name: &str) -> bool {
    let plain = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    name != BASE_NAME
        && name.len() <= 64
        && name.bytes().next().is_some_and(plain)
        && name.bytes().all(|b| plain(b) || b"._-".contains(&b))
}

/// The configuration every layer makes together.
#[derive(Clone, Debug)]
pub struct MergedConfig {
    /// Checked, with what does not apply left out.
    pub topology: Topology,
    pub tree: HostedTree,
    /// What is set and does not apply, and why.
    pub inert: Vec<String>,
    /// The layers merged, in order.
    pub layers: Vec<String>,
}
impl MergedConfig {
    pub fn load(root: &Path) -> Result<Self> {
        Self::read(root, None)
    }
    /// What the files would make with `layer` in the place of the fragment
    /// `name`, or without that fragment.
    pub fn with(root: &Path, name: &str, layer: Option<Layer>) -> Result<Self> {
        Self::read(root, Some((name, layer)))
    }
    fn read(root: &Path, change: Option<(&str, Option<Layer>)>) -> Result<Self> {
        let (layers, ignored) = Self::layers(root, change)?;
        let mut merged = Self::merge(&layers)?;
        merged.inert.extend(ignored.iter().map(|file| {
            format!("{FRAGMENTS_DIRECTORY}/{file} is not read: a fragment is <name>.json, the name lowercase letters, digits, ., _ and -")
        }));
        Ok(merged)
    }
    /// The layers under `root`, and the files of `config.d` that are not one.
    fn layers(
        root: &Path,
        change: Option<(&str, Option<Layer>)>,
    ) -> Result<(Vec<Layer>, Vec<String>)> {
        let mut layers = vec![];
        let base = root.join(FILE_NAME);
        if base.try_exists()? {
            layers.push(Layer::read(BASE_NAME, &base)?);
        }
        let directory: PathBuf = root.join(FRAGMENTS_DIRECTORY);
        let mut files = match std::fs::read_dir(&directory) {
            Ok(entries) => entries
                .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
                .collect::<Result<Vec<_>>>()?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => vec![],
            Err(error) => return Err(error).context(directory.display().to_string()),
        };
        files.sort();
        let (changed, layer) = change.unzip();
        layers.extend(layer.flatten());
        let mut ignored = vec![];
        for file in files {
            match file
                .strip_suffix(".json")
                .filter(|n| valid_fragment_name(n))
            {
                Some(name) if changed == Some(name) => {}
                Some(name) => layers.push(Layer::read(name, &directory.join(&file))?),
                None if file.starts_with('.') => {}
                None => ignored.push(file),
            }
        }
        // `lattice.json` first, then by name.
        layers.sort_by(|a, b| {
            let key = |layer: &Layer| (layer.name != BASE_NAME, layer.name.clone());
            key(a).cmp(&key(b))
        });
        ensure!(
            !layers.is_empty(),
            "no {FILE_NAME} and no {FRAGMENTS_DIRECTORY} in {}",
            root.display()
        );
        Ok((layers, ignored))
    }
    pub fn merge(layers: &[Layer]) -> Result<Self> {
        let names: Vec<_> = layers.iter().map(|layer| layer.name.clone()).collect();
        let mut merged = Map::new();
        let mut listed_by: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut settings: BTreeMap<String, ChainSettings> = BTreeMap::new();
        for layer in layers {
            let (chains, own) = layer.check().with_context(|| file_of(&layer.name))?;
            for chain in chains {
                add(listed_by.entry(chain).or_default(), [layer.name.clone()]);
            }
            for (chain, list) in own.peers.unwrap_or_default().0 {
                let settings = settings.entry(chain).or_default();
                add(settings.peers.get_or_insert_default(), list);
            }
            for (chain, window) in own.state_windows.unwrap_or_default() {
                settings.entry(chain).or_default().state_window = Some(window);
            }
            for (chain, window) in own.finality_windows.unwrap_or_default() {
                settings.entry(chain).or_default().finality_window = Some(window);
            }
            for (key, value) in &layer.object {
                if CHAIN_KEYS.contains(&key.as_str()) || value.is_null() {
                    continue;
                }
                match (merged.get_mut(key), value) {
                    (Some(Value::Array(all)), Value::Array(more))
                        if UNION_LISTS.contains(&key.as_str()) =>
                    {
                        add(all, more.iter().cloned());
                    }
                    _ => {
                        merged.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        // Wrong wherever it is, inert or not.
        ensure!(
            merged.get("stateWindow").and_then(Value::as_u64) != Some(0)
                && settings.values().all(|chain| chain.state_window != Some(0)),
            "a state window is at least 1 block"
        );
        let mut inert = vec![];
        let state = merged.get("state").and_then(Value::as_str).unwrap_or("all");
        if !["recent", "tip"].contains(&state) {
            let why = format!("state is {state}, not recent");
            if settings.values().any(|chain| chain.state_window.is_some()) {
                inert.push(format!("stateWindows: {why}"));
                settings.values_mut().for_each(|c| c.state_window = None);
            }
            if merged.remove("stateWindow").is_some() {
                inert.push(format!("stateWindow: {why}"));
            }
        }
        let tree = HostedTree::new(listed_by, &settings);
        for (chain, set) in settings.iter().filter(|(c, _)| tree.get(c).is_none()) {
            for (key, set) in [
                ("peers", set.peers.is_some()),
                ("stateWindows", set.state_window.is_some()),
                ("finalityWindows", set.finality_window.is_some()),
            ] {
                if set {
                    inert.push(format!("{key} for {chain}: not hosted"));
                }
            }
        }
        for key in ["listen", "rpc"] {
            ensure!(
                merged.contains_key(key),
                "no layer sets {key} ({})",
                names.join(", ")
            );
        }
        let checked = || -> Result<Topology> {
            let mut topology = Topology::read(merged)?;
            topology.hosted_chains = Some(tree.children()).filter(|chains| !chains.is_empty());
            topology.peers = tree.each(|chain| chain.peers.clone()).map(ChainPeers);
            topology.state_windows = tree.each(|chain| chain.state_window);
            topology.finality_windows = tree.each(|chain| chain.finality_window);
            topology.validate()?;
            Ok(topology)
        };
        let topology = checked().with_context(|| {
            format!(
                "the merged configuration ({}) does not check",
                names.join(", ")
            )
        })?;
        inert.extend(topology.unsupported());
        if layers
            .iter()
            .any(|l| l.object.contains_key(RETIRED_MINING_KEY))
        {
            inert.push(format!(
                "{RETIRED_MINING_KEY}: the miner has its own settings"
            ));
        }
        Ok(Self {
            topology,
            tree,
            inert,
            layers: names,
        })
    }
}
fn add<T: PartialEq>(all: &mut Vec<T>, more: impl IntoIterator<Item = T>) {
    for item in more {
        if !all.contains(&item) {
            all.push(item);
        }
    }
}
