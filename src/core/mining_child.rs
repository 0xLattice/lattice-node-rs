//! What a child level's mining core does beyond the root's.
use super::*;
impl DurableMiningCore {
    /// A child's withdrawals are proven against its parent's executed state,
    /// read when the job starts.
    pub fn prepare_child_preflight(
        &self,
        job: &PreflightJob,
        tree: &lattice_block_tree::ChainTree,
        parent: &lattice_block_tree::ChainTree,
    ) -> Result<Option<PreflightTask>, crate::storage::StoreError> {
        let parent_tip = parent.heaviest_executed_tip(&BTreeSet::new());
        let parent_state = parent
            .has_executed_ancestry(&parent_tip)
            .then(|| parent.header_snapshot(&parent_tip))
            .flatten()
            .map(|s| {
                lattice_cashew::Header::from_cid(&s.post_state_cid).map(lattice_cashew::Volume)
            })
            .transpose()?;
        self.prepare_preflight(job, tree, parent_state)
    }
    /// A child can select a different genesis branch with a different spec.
    /// Publish its new limits and tip together only after pool deltas persist.
    pub fn move_tip_with_spec(
        &mut self,
        movement: TipMove,
        spec: ChainSpec,
        now: i64,
    ) -> Result<Vec<MiningEffect>, crate::storage::StoreError> {
        let mut next = self.state.clone();
        next.set_spec(Some(spec));
        let effects = next.step(MiningEvent::TipMoved(movement), now);
        for effect in &effects {
            if let MiningEffect::PoolChanged(delta) = effect {
                self.storage.persist_pool_delta(delta)?;
            }
        }
        self.state = next;
        Ok(effects
            .into_iter()
            .filter(|e| !matches!(e, MiningEffect::PoolChanged(_)))
            .collect())
    }
}
