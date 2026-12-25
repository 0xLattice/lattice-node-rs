//! Bounded externally-issued work; checking a submitted nonce is not admission.
use lattice_primitives::{Block, UInt256};
use std::collections::{BTreeMap, VecDeque};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateChain {
    pub chain_path: Vec<String>,
    pub target: UInt256,
    pub height: u64,
    pub reward_recipient: Option<String>,
}
#[derive(Debug, Clone)]
pub struct WorkTemplate {
    pub work_id: String,
    pub block: Block,
    pub search_target: UInt256,
    pub targets: Vec<UInt256>,
    pub tip_cid: String,
    pub pool_version: u64,
    pub digest: String,
    pub chains: Vec<TemplateChain>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TemplateError {
    #[error("unknownWork")]
    UnknownWork,
    #[error("missesSearchTarget")]
    MissesSearchTarget,
    #[error("buildFailed")]
    BuildFailed,
    #[error("busy")]
    Busy,
    /// The level has a backlog of blocks to execute first: it is syncing.
    #[error("executing")]
    Executing,
}
/// The work cache for external miners. Work never expires on a clock or with
/// the tip: arrivals are memoryless, and work on an old tip is still work on
/// that tip, its solution a side block. `capacity` is the only bound,
/// least recently issued first out.
#[derive(Debug, Clone)]
pub struct WorkTemplateBook {
    capacity: usize,
    templates: BTreeMap<String, WorkTemplate>,
    order: VecDeque<String>,
}
impl WorkTemplateBook {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            capacity,
            templates: BTreeMap::new(),
            order: VecDeque::new(),
        }
    }
    pub fn count(&self) -> usize {
        self.templates.len()
    }
    pub fn template(&self, id: &str) -> Option<&WorkTemplate> {
        self.templates.get(id)
    }
    /// The most recently issued work, newest first.
    pub fn recent(&self) -> impl Iterator<Item = &WorkTemplate> {
        self.order.iter().rev().map(|id| &self.templates[id])
    }
    /// Issue `template`, or the one already issued under its ID.
    pub fn issue(&mut self, template: WorkTemplate) -> WorkTemplate {
        self.order.retain(|id| *id != template.work_id);
        self.order.push_back(template.work_id.clone());
        if let Some(existing) = self.templates.get(&template.work_id) {
            return existing.clone();
        }
        self.templates
            .insert(template.work_id.clone(), template.clone());
        while self.order.len() > self.capacity {
            self.templates.remove(&self.order.pop_front().unwrap());
        }
        template
    }
    pub fn discard(&mut self, id: &str) {
        self.templates.remove(id);
        self.order.retain(|key| key != id);
    }
    pub fn submission(&self, id: &str, nonce: u64) -> Result<Block, TemplateError> {
        let template = self.templates.get(id).ok_or(TemplateError::UnknownWork)?;
        let mut candidate = template.block.clone();
        candidate.nonce = nonce;
        if template.search_target == UInt256([0; 32])
            || candidate.pow_hash() > template.search_target.0
        {
            return Err(TemplateError::MissesSearchTarget);
        }
        Ok(candidate)
    }
}
