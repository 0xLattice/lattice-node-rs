//! Creating a child chain, once: what fixes its genesis is checked and kept
//! under the host's `specs/`. Hosting its path then mines it from there; a
//! hosted path without these files is synced from its peers.
use super::hosted_config::check_premine;
use crate::config::{
    GENESIS, Layout, MergedConfig, NEXUS, is_chain_path, remove_durably, write_durably,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use lattice_primitives::{ChainSpec, WasmPolicyModule, content_id};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// Why no chain was created.
#[derive(Debug)]
pub enum Refusal {
    Invalid(String),
    /// It is there already: created with something else, or synced.
    Exists(String),
    Failed(String),
}
fn invalid(why: impl std::fmt::Display) -> Refusal {
    Refusal::Invalid(why.to_string())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Chain {
    path: String,
    spec: ChainSpec,
    premine_to: Option<String>,
    /// Each what `POST /transactions` takes.
    genesis_transactions: Option<Vec<Value>>,
    policy_modules: Option<Vec<String>>,
}
/// Creates the chain `request` describes; `created` is false where exactly
/// this one was before. `holds_blocks` says whether the node's storage has
/// blocks of a chain.
pub fn create(
    layout: &Layout,
    request: &Value,
    holds_blocks: impl FnOnce(&[String]) -> anyhow::Result<bool>,
    now: i64,
) -> Result<Value, Refusal> {
    let chain = Chain::deserialize(request).map_err(invalid)?;
    let Chain { path, spec, .. } = &chain;
    let premine_to = chain.premine_to.as_deref();
    if path == NEXUS || !is_chain_path(path) {
        return Err(invalid(format!("{path} is not a child chain's path")));
    }
    if path.to_ascii_lowercase().ends_with(GENESIS) {
        return Err(invalid(format!(
            "{path}: a chain created here does not end in {GENESIS}"
        )));
    }
    if !spec.is_valid() {
        return Err(invalid(format!("{path}: the spec is not valid")));
    }
    if (spec.premine_amount() > 0) != premine_to.is_some_and(|to| !to.is_empty()) {
        return Err(invalid(format!(
            "{path}: premineTo names the account of the spec's premine: with one it is needed, without one there is none"
        )));
    }
    let answer = |created| Ok(json!({"path": path, "created": created}));
    let files = [".json", ".premine-to", ".genesis.json"];
    let [spec_file, premine_file, genesis_file] = files.map(|kind| layout.spec_file(path, kind));
    let names = layout
        .spec_names()
        .map_err(|why| Refusal::Failed(format!("{why:#}")))?;
    let name = spec_file.file_name().unwrap_or_default();
    if names
        .iter()
        .any(|other| other != name && other.eq_ignore_ascii_case(name))
    {
        return Err(Refusal::Exists(format!(
            "a chain was created whose path differs from {path} in case only: some disks keep one file for both"
        )));
    }
    if let Some(bytes) = read(&spec_file)? {
        // A policy module is named by its content in the spec.
        let same_spec = serde_json::from_slice::<ChainSpec>(&bytes).is_ok_and(|was| was == *spec);
        let premine = read(&premine_file)?.map(|to| String::from_utf8_lossy(&to).trim().to_owned());
        let genesis: Option<Vec<Value>> = match read(&genesis_file)? {
            Some(bytes) => serde_json::from_slice(&bytes).ok(),
            None => None,
        };
        if same_spec && premine.as_deref() == premine_to && genesis == chain.genesis_transactions {
            return answer(false);
        }
        return Err(Refusal::Exists(format!(
            "{path} was created with another spec, premine recipient or genesis transactions; a chain is created once"
        )));
    }
    // A spec for a chain followed without one would mine a rival genesis.
    let names: Vec<_> = path.split('/').map(str::to_owned).collect();
    let followed = MergedConfig::load(&layout.root).map_err(|why| invalid(format!("{why:#}")))?;
    // Not a list of transactions, it is another chain's spec.
    if let Some(bytes) = read(&genesis_file)?
        && serde_json::from_slice::<Vec<Value>>(&bytes).is_err()
    {
        return Err(Refusal::Exists(format!(
            "{} is not of a chain {path}",
            genesis_file.display()
        )));
    }
    let held = || {
        holds_blocks(&names).map_err(|why| {
            Refusal::Failed(format!("{path}: whether it is held is not known: {why:#}"))
        })
    };
    if followed.tree.get(path).is_some() || held()? {
        return Err(Refusal::Exists(format!(
            "{path} is followed here without a spec, synced from its peers; it takes none"
        )));
    }
    let mut modules = BTreeMap::new();
    for module in chain.policy_modules.iter().flatten() {
        let bytes = STANDARD.decode(module).map_err(invalid)?;
        let module = WasmPolicyModule {
            bytes: bytes.clone(),
        };
        let cid = content_id(&module).map_err(invalid)?;
        let mut named = false;
        for policy in spec.wasm_policies.iter().filter(|p| p.module_cid == cid) {
            named = true;
            lattice_wasm::WasmPolicy::new(&bytes, policy.abi_version, &policy.entrypoint)
                .map_err(|why| invalid(format!("module {cid}: {}: {why}", policy.entrypoint)))?;
        }
        if !named {
            return Err(invalid(format!("the spec does not name module {cid}")));
        }
        modules.insert(cid, bytes);
    }
    let missing =
        |policy: &&lattice_primitives::WasmPolicyRef| !modules.contains_key(&policy.module_cid);
    if let Some(policy) = spec.wasm_policies.iter().find(missing) {
        return Err(invalid(format!(
            "the spec names module {}: send it in policyModules",
            policy.module_cid
        )));
    }
    let transactions = chain
        .genesis_transactions
        .iter()
        .flatten()
        .map(|sent| {
            let transaction = sent.get("transaction").cloned().unwrap_or_default();
            super::transaction::decode(transaction).map_err(invalid)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let code: Vec<_> = modules.values().cloned().collect();
    check_premine(spec, premine_to, &transactions, &names, &code, now)
        .map_err(|why| invalid(format!("{path}: {why}")))?;

    let failed =
        |file: &Path, why: std::io::Error| Refusal::Failed(format!("{}: {why}", file.display()));
    let genesis = chain
        .genesis_transactions
        .as_ref()
        .map(serde_json::to_vec_pretty);
    let genesis = genesis.transpose().map_err(invalid)?;
    for (file, bytes) in [
        (&premine_file, premine_to.map(|to| to.as_bytes().to_vec())),
        (&genesis_file, genesis),
    ] {
        // One of a creation cut short is not this one's.
        let written = match bytes {
            Some(bytes) => write_durably(file, &bytes),
            None if file.exists() => remove_durably(file),
            None => Ok(()),
        };
        written.map_err(|why| failed(file, why))?;
    }
    let policies = layout.spec_file(path, ".policies");
    for (cid, bytes) in modules {
        let file = policies.join(format!("{cid}.wasm"));
        write_durably(&file, &bytes).map_err(|why| failed(&file, why))?;
    }
    // Last: with it the chain is created, and all it needs is there.
    let bytes = serde_json::to_vec_pretty(spec).map_err(invalid)?;
    write_durably(&spec_file, &bytes).map_err(|why| failed(&spec_file, why))?;
    answer(true)
}
fn read(file: &Path) -> Result<Option<Vec<u8>>, Refusal> {
    match std::fs::read(file) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(why) if why.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(why) => Err(Refusal::Failed(format!("{}: {why}", file.display()))),
    }
}
