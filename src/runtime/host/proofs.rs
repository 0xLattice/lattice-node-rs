//! CID-authenticated dictionary witnesses anchored to this host's executed tip.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use lattice_cashew::{ContentSource, VolumeMerkleDictionary};
use lattice_primitives::{DepositKey, ReceiptKey};
use std::cell::RefCell;
struct Collector<'a> {
    source: &'a NodeStorage,
    entries: RefCell<BTreeMap<String, Vec<u8>>>,
}
impl ContentSource for Collector<'_> {
    fn fetch(&self, cid: &str) -> Result<Vec<u8>, lattice_cashew::Error> {
        let bytes = self.source.fetch(cid)?;
        let mut entries = self.entries.borrow_mut();
        if bytes.len() > 4 * 1024 * 1024
            || entries
                .values()
                .map(Vec::len)
                .sum::<usize>()
                .saturating_add(bytes.len())
                > 64 * 1024 * 1024
        {
            return Err(lattice_cashew::Error::Source(
                "proof exceeds local budget".into(),
            ));
        }
        entries.insert(cid.into(), bytes.clone());
        Ok(bytes)
    }
}
fn deposit_key(key: &str) -> Option<DepositKey> {
    let parts: Vec<_> = key.split('/').filter(|s| !s.is_empty()).collect();
    if parts.len() < 3 || parts[0].is_empty() {
        return None;
    }
    Some(DepositKey {
        demander: parts[0].into(),
        amount_demanded: parts[1].parse().ok()?,
        nonce: parts[2].parse().ok()?,
    })
}
/// A read of what a chain's tip state holds. A page of it takes many reads of the
/// disk, so it runs beside the host, on the graph as it was.
pub(super) struct DictionaryRead {
    storage: Arc<NodeStorage>,
    graph: lattice_block_tree::ChainTree,
    tip: String,
    chain_path: Vec<String>,
    path: String,
    query: BTreeMap<String, String>,
}
impl Host {
    /// Such a read, unless the route is another. None for a chain not hosted.
    pub(super) fn dictionary_read(&self, route: &str) -> Option<Option<DictionaryRead>> {
        let (path, query) = route.split_once('?').unwrap_or((route, ""));
        if !matches!(
            path,
            "/api/deposits" | "/api/deposit-state" | "/api/receipt-state"
        ) {
            return None;
        }
        let query = reads::parameters(query);
        let requested = query.get("chainPath").map_or("Nexus", String::as_str);
        let mut chain_path = requested
            .split('/')
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if path == "/api/receipt-state" {
            chain_path.pop();
        }
        let (graph, tip) = if chain_path == ["Nexus"] {
            (self.chain.tree(), self.mining.state().tip_cid())
        } else {
            let hosted = self
                .levels
                .get(&chain_path)
                .zip(self.child_mining.get(&chain_path));
            let Some((core, mining)) = hosted else {
                return Some(None);
            };
            (core.tree(), mining.core.state().tip_cid())
        };
        Some(Some(DictionaryRead {
            storage: self.storage.clone(),
            graph: graph.clone(),
            tip: tip.into(),
            path: path.into(),
            chain_path,
            query,
        }))
    }
}
impl DictionaryRead {
    pub(super) fn answer(&self) -> anyhow::Result<Option<Value>> {
        let (graph, tip, q) = (&self.graph, self.tip.as_str(), &self.query);
        let chain_path = &self.chain_path;
        let block = self.storage.block(tip)?;
        let state = block.post_state.0.resolve(self.storage.as_ref(), None)?;
        let state = state.node.as_ref().unwrap();
        match self.path.as_str() {
            "/api/deposit-state" => {
                let key = q
                    .get("key")
                    .filter(|k| deposit_key(k).is_some())
                    .ok_or_else(|| anyhow::anyhow!("invalid deposit key"))?;
                let (proof, values) = self.dictionary_proof::<u64>(
                    &block,
                    "deposits",
                    &state.deposit_state,
                    std::slice::from_ref(key),
                )?;
                let value = values.get(key).cloned().flatten();
                let mut response = json!({"exists":value.is_some(),"key":key,"chain":chain_path.join("/"),"proof":proof});
                if let Some(value) = value {
                    response["value"] = json!(value);
                }
                Ok(Some(response))
            }
            "/api/receipt-state" => {
                let destination = q
                    .get("chainPath")
                    .ok_or_else(|| anyhow::anyhow!("missing chain path"))?;
                let parts: Vec<String> = destination.split('/').map(str::to_owned).collect();
                if parts.len() != chain_path.len() + 1
                    || parts[..parts.len() - 1] != chain_path[..]
                    || lattice_primitives::ChainRuntimeContext::new(parts.clone(), None).is_err()
                {
                    return Ok(None);
                }
                let key = ReceiptKey {
                    directory: parts.last().unwrap().clone(),
                    demander: q
                        .get("demander")
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("missing demander"))?
                        .clone(),
                    amount_demanded: q
                        .get("amount")
                        .ok_or_else(|| anyhow::anyhow!("missing amount"))?
                        .parse()?,
                    nonce: q
                        .get("nonce")
                        .ok_or_else(|| anyhow::anyhow!("missing nonce"))?
                        .parse()?,
                };
                let (proof, values) = self.dictionary_proof::<String>(
                    &block,
                    "receipts",
                    &state.receipt_state,
                    &[key.storage_key()],
                )?;
                let value = values.get(&key.storage_key()).cloned().flatten();
                let mut response = json!({"exists":value.is_some(),"directory":key.directory,"chainPath":parts,"key":key.to_string(),"proof":proof});
                if let Some(value) = value {
                    response["withdrawer"] = json!(value);
                }
                Ok(Some(response))
            }
            "/api/deposits" => {
                let limit = reads::limit(q, 100, 100)?;
                let after = q.get("after").map(String::as_str);
                let root = state.deposit_state.0.resolve(self.storage.as_ref(), None)?;
                let scanned = root.node.as_ref().unwrap().bounded_keys_and_values(
                    after,
                    limit + 1,
                    self.storage.as_ref(),
                )?;
                let more = scanned.len() > limit;
                let entries: Vec<_> = scanned.into_iter().take(limit).collect();
                let keys = entries.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>();
                let (proof, _) =
                    self.dictionary_proof::<u64>(&block, "deposits", &state.deposit_state, &keys)?;
                let listed: Vec<_> = entries
                    .iter()
                    .filter(|(_, amount)| *amount > 0)
                    .filter_map(|(raw, amount)| Some((raw.as_str(), amount, deposit_key(raw)?)))
                    .collect();
                let keys = listed.iter().map(|(raw, ..)| *raw).collect();
                let placed = self.deposit_inclusions(keys, block.height, graph, tip);
                let mut deposits = vec![];
                for (raw, amount, key) in listed {
                    let mut row = json!({"key":raw,"demander":key.demander,"amountDemanded":key.amount_demanded.to_string(),"nonce":key.nonce.to_string(),"amountDeposited":amount.to_string()});
                    if let Some(height) = placed.get(raw)
                        && let Some(cid) = graph.ancestor_at(tip, *height)
                    {
                        row["blockHeight"] = json!(height.to_string());
                        row["blockHash"] = json!(cid);
                    }
                    deposits.push(row);
                }
                let mut response = json!({"count":deposits.len(),"deposits":deposits,"chain":chain_path.join("/"),"proof":proof});
                if more && let Some((key, _)) = entries.last() {
                    response["next"] = json!(key);
                }
                Ok(Some(response))
            }
            _ => Ok(None),
        }
    }
    fn dictionary_proof<V: Clone + serde::Serialize + serde::de::DeserializeOwned + ToString>(
        &self,
        block: &Block,
        kind: &str,
        dictionary: &Volume<VolumeMerkleDictionary<V>>,
        keys: &[String],
    ) -> anyhow::Result<(Value, BTreeMap<String, Option<String>>)> {
        let collector = Collector {
            source: self.storage.as_ref(),
            entries: RefCell::new(BTreeMap::new()),
        };
        let _ = block.post_state.0.resolve(&collector, None)?;
        let root = dictionary.0.resolve(&collector, None)?;
        let mut tree = root.node.as_ref().unwrap().as_ref().clone();
        let mut values = BTreeMap::new();
        let mut claims = vec![];
        for key in keys {
            tree = tree.resolve_key(key, &collector)?;
            let value = tree.get(key)?.map(ToString::to_string);
            let mut claim = json!({"key":key});
            if let Some(value) = &value {
                claim["value"] = json!(value);
            }
            claims.push(claim);
            values.insert(key.clone(), value);
        }
        let cid = content_id(block)?;
        let block_bytes = self.storage.fetch(&cid)?;
        let witness = collector
            .entries
            .into_inner()
            .into_iter()
            .map(|(cid, data)| json!({"cid":cid,"data":STANDARD.encode(data)}))
            .collect::<Vec<_>>();
        Ok((
            json!({"blockHash":cid,"blockHeight":block.height,"block":{"cid":cid,"data":STANDARD.encode(block_bytes)},"stateRoot":block.post_state.0.raw_cid,"dictionary":kind,"dictionaryRoot":dictionary.0.raw_cid,"claims":claims,"witness":witness}),
            values,
        ))
    }
    /// The height that first holds each of `keys`, all held at `tip`. A deposit's
    /// key is never removed, so each height read halves the range of every key
    /// still sought in it. One that this node cannot place is left out.
    fn deposit_inclusions<'a>(
        &self,
        keys: Vec<&'a str>,
        tip_height: u64,
        graph: &lattice_block_tree::ChainTree,
        tip: &str,
    ) -> BTreeMap<&'a str, u64> {
        let mut placed = BTreeMap::new();
        let mut ranges = vec![(0, tip_height, keys)];
        while let Some((low, high, keys)) = ranges.pop() {
            if keys.is_empty() {
                continue;
            }
            if low == high {
                placed.extend(keys.into_iter().map(|key| (key, high)));
                continue;
            }
            let middle = low + (high - low) / 2;
            let split = || -> anyhow::Result<(Vec<&'a str>, Vec<&'a str>)> {
                let cid = graph
                    .ancestor_at(tip, middle)
                    .ok_or_else(|| anyhow::anyhow!("no block at {middle}"))?;
                let block = self.storage.block(cid)?;
                let state = block.post_state.0.resolve(self.storage.as_ref(), None)?;
                let deposits = &state.node.as_ref().unwrap().deposit_state.0;
                let deposits = deposits.resolve(self.storage.as_ref(), None)?;
                let mut tree = deposits.node.as_deref().unwrap().clone();
                let (mut present, mut absent) = (vec![], vec![]);
                for key in &keys {
                    tree = tree.resolve_key(key, self.storage.as_ref())?;
                    if tree.get(key)?.is_some() {
                        present.push(*key);
                    } else {
                        absent.push(*key);
                    }
                }
                Ok((present, absent))
            };
            if let Ok((present, absent)) = split() {
                ranges.push((low, middle, present));
                ranges.push((middle + 1, high, absent));
            }
        }
        placed
    }
}
