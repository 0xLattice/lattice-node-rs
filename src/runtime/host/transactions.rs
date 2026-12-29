//! The transactions peers announce, each fetched from the peer that did.
use super::*;

/// How many are fetched at once. They wait for no block's fetch and none for
/// them: a peer may announce what it never sends.
const AT_ONCE: usize = 64;
const REMEMBERED: usize = 4096;

#[derive(Default)]
pub(super) struct TransactionFetches {
    fetching: BTreeSet<String>,
    /// Those that came, not fetched again until a hosted chain moves, as only
    /// then may a refused one be taken. The oldest leave first.
    came: BTreeSet<String>,
    order: VecDeque<String>,
    tips: Vec<String>,
}
impl TransactionFetches {
    /// Whether to fetch it now, given the tips of the hosted chains.
    fn start(&mut self, cid: &str, tips: Vec<String>) -> bool {
        if self.tips != tips {
            self.tips = tips;
            self.came.clear();
            self.order.clear();
        }
        self.fetching.len() < AT_ONCE
            && !self.came.contains(cid)
            && self.fetching.insert(cid.into())
    }
    /// One that did not come may be had from the next peer that announces it.
    pub(super) fn ended(&mut self, cid: &str, came: bool) {
        self.fetching.remove(cid);
        if came && self.came.insert(cid.into()) {
            self.order.push_back(cid.into());
            if self.order.len() > REMEMBERED {
                let oldest = self.order.pop_front().expect("it is not empty");
                self.came.remove(&oldest);
            }
        }
    }
}
impl Host {
    pub(super) async fn transaction_announced(
        &mut self,
        peer: PeerId,
        bytes: &[u8],
    ) -> anyhow::Result<()> {
        // Which chain it is for is known once it is fetched.
        if !self
            .seen
            .keys()
            .any(|path| self.takes_peer_transactions(path))
        {
            return Ok(());
        }
        let Ok(value) = wire::decode_json_value(bytes) else {
            return Ok(());
        };
        let Some(cid) = value["volumeRootCID"]
            .as_str()
            .filter(|cid| lattice_cashew::canonical_cid(cid).is_ok())
        else {
            return Ok(());
        };
        let held = |core: &DurableMiningCore| {
            core.state().is_pending(cid) || core.state().mempool().contains(cid)
        };
        if held(&self.mining)
            || self.child_mining.values().any(|child| held(&child.core))
            || !self.announced.start(cid, self.tips())
        {
            return Ok(());
        }
        // One larger than a block fits in none.
        let largest = std::iter::once(&self.mining)
            .chain(self.child_mining.values().map(|child| &child.core))
            .filter_map(|core| core.state().spec())
            .filter_map(|spec| usize::try_from(spec.max_block_size).ok())
            .max()
            .unwrap_or(0)
            .min(super::super::acquisition::SESSION_BYTES);
        let id = self.id()?;
        self.fetches
            .insert(id, Fetch::Transaction(peer.clone(), cid.into()));
        self.network
            .fetch_transaction(id, cid.into(), &peer, largest)
            .await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn announcements_are_bounded_and_one_not_sent_is_had_from_another() {
        let mut fetches = TransactionFetches::default();
        let mut start = |cid: &str, tip: &str| fetches.start(cid, vec![tip.into()]);
        assert!(start("a", "1") && !start("a", "1"));
        for n in 1..AT_ONCE {
            assert!(start(&n.to_string(), "1"));
        }
        assert!(!start("b", "1"));
        fetches.ended("a", false);
        assert!(fetches.start("a", vec!["1".into()]));
        fetches.ended("a", true);
        assert!(!fetches.start("a", vec!["1".into()]));
        assert!(fetches.start("a", vec!["2".into()]));
    }
}
