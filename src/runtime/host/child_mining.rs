use super::*;
pub(super) struct ChildMining {
    pub core: DurableMiningCore,
    parent_tip: String,
}
impl Host {
    pub(super) fn refresh_child_mining(&mut self) -> anyhow::Result<()> {
        for path in self.levels.ordered() {
            let tree = self.levels.get(&path).unwrap().tree();
            let tip = tree.heaviest_executed_tip(&BTreeSet::new());
            if !tree.has_executed_ancestry(&tip) {
                continue;
            }
            let parent = self.child_parent(&path)?;
            let parent_tip = parent.heaviest_executed_tip(&BTreeSet::new());
            let old = match self.child_mining.get(&path) {
                Some(mining)
                    if mining.core.state().tip_cid() == tip && mining.parent_tip == parent_tip =>
                {
                    continue;
                }
                mining => mining.map(|m| m.core.state().tip_cid().to_owned()),
            };
            // Every block carries its chain's spec.
            let Some(spec) = tree
                .header_snapshot(&tip)
                .and_then(|block| tree.held_spec(&block.spec_cid))
                .cloned()
            else {
                continue;
            };
            if let Some(old) = old {
                let moved = self.tip_move(tree, &old, tip)?;
                let mining = self.child_mining.get_mut(&path).unwrap();
                let effects = mining.core.move_tip_with_spec(moved, spec, now())?;
                mining.parent_tip = parent_tip;
                self.enqueue_child_mining(&path, effects);
            } else {
                let state = MiningState::new(
                    tip,
                    Some(spec),
                    MiningConfig {
                        mempool: crate::core::mempool::MempoolLimits {
                            min_relay_fee: self.mining.state().mempool().limits().min_relay_fee,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                );
                let (core, effects) =
                    DurableMiningCore::restore_level(state, self.storage.clone(), &path, now())?;
                self.child_mining
                    .insert(path.clone(), ChildMining { core, parent_tip });
                self.enqueue_child_mining(&path, effects);
            }
        }
        Ok(())
    }
    pub(super) fn enqueue_child_mining(&mut self, path: &[String], effects: Vec<MiningEffect>) {
        self.queue.extend(
            effects
                .into_iter()
                .map(|e| Work::ChildMining(path.to_vec(), Box::new(e))),
        );
    }
    pub(super) fn receive_transaction(
        &mut self,
        tx: Transaction,
        origin: TransactionOrigin,
    ) -> anyhow::Result<()> {
        let path = tx
            .body
            .node
            .as_ref()
            .map(|b| b.chain_path.clone())
            .unwrap_or_default();
        if matches!(origin, TransactionOrigin::Peer(_)) && !self.takes_peer_transactions(&path) {
            return Ok(());
        }
        if path == ["Nexus"] {
            return self.event(MiningEvent::TransactionReceived(tx, origin));
        }
        if let Some(mining) = self.child_mining.get_mut(&path) {
            let effects = mining
                .core
                .step(MiningEvent::TransactionReceived(tx, origin), now())?;
            self.enqueue_child_mining(&path, effects);
        } else if let TransactionOrigin::Submitted(id) | TransactionOrigin::Local(id) = origin {
            self.reply(id, error("chain is not ready for transaction submission"));
        }
        Ok(())
    }
    pub(super) async fn child_mining_effect(
        &mut self,
        path: Vec<String>,
        effect: MiningEffect,
    ) -> anyhow::Result<()> {
        if !self.child_mining.contains_key(&path) {
            return Ok(());
        }
        match effect {
            MiningEffect::Preflight(job) => {
                let parent = self.child_parent(&path)?;
                let tree = self.levels.get(&path).unwrap().tree();
                let mining = self.child_mining.get_mut(&path).unwrap();
                if let Some(task) = mining.core.prepare_child_preflight(&job, tree, &parent)? {
                    self.preflights.start_child(path, task);
                }
            }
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
            MiningEffect::TransactionRefused(id, e) => self.reply(id, error_fn(e)),
            MiningEffect::AnnounceTransaction(cid) => {
                let bytes = serde_json::to_vec(&json!({"volumeRootCID":cid}))?;
                for peer in self.network.peers_hosting(&path) {
                    self.network
                        .send(
                            peer,
                            super::super::handshake::TRANSACTION_AVAILABLE.into(),
                            bytes.clone(),
                            0,
                        )
                        .await?;
                }
            }
            MiningEffect::ReturnTransactions { left, carried } => {
                for cid in left {
                    for tx in self.held_transactions(&cid)? {
                        if !carried.contains(&content_id(&tx)?) {
                            self.receive_transaction(tx, TransactionOrigin::Returned)?;
                        }
                    }
                }
            }
            // Child work is currently requested through the merged root template.
            MiningEffect::TemplateRefused(id, e) | MiningEffect::WorkRefused(id, e) => {
                self.reply(id, error_fn(e))
            }
            MiningEffect::BuildTemplate(_)
            | MiningEffect::TemplateIssued(_, _)
            | MiningEffect::Mined(_, _)
            | MiningEffect::PoolChanged(_) => anyhow::bail!("unexpected child mining effect"),
        }
        Ok(())
    }
}

impl Host {
    pub(super) fn child_policy_refused(
        &mut self,
        refused: &BTreeMap<Vec<String>, Vec<String>>,
        tips: &BTreeMap<Vec<String>, String>,
    ) -> anyhow::Result<()> {
        for (path, cids) in refused {
            if let Some(mining) = self.child_mining.get_mut(path)
                && let Some(tip) = tips.get(path)
            {
                let effects = mining.core.step(
                    MiningEvent::PolicyRefused {
                        tip_cid: tip.clone(),
                        cids: cids.clone(),
                    },
                    now(),
                )?;
                self.enqueue_child_mining(path, effects);
            }
        }
        Ok(())
    }
}
