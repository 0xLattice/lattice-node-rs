use lattice_cashew::{Header, MerkleDictionary, Volume};
use lattice_node::core::work::*;
use lattice_primitives::*;
use std::collections::BTreeMap;
fn root() -> Block {
    let empty = Volume::new(LatticeState::empty().unwrap()).unwrap();
    Block {
        version: 1,
        parent: None,
        transactions: Header::new(MerkleDictionary::default()).unwrap(),
        target: UInt256([255; 32]),
        next_target: UInt256([255; 32]),
        spec: Volume::new(ChainSpec {
            max_number_of_transactions_per_block: 100,
            max_state_growth: 100_000,
            max_block_size: 1_000_000,
            premine: 0,
            target_block_time: 1000,
            initial_reward: 1024,
            halving_interval: 210_000,
            half_life: 120,
            wasm_policies: vec![],
        })
        .unwrap(),
        parent_state: empty.clone(),
        prev_state: empty.clone(),
        post_state: empty,
        children: Header::new(BTreeMap::new()).unwrap(),
        height: 0,
        timestamp: 1000,
        reward_recipient: None,
        nonce: 0,
    }
}
fn template(id: &str) -> WorkTemplate {
    WorkTemplate {
        work_id: id.into(),
        block: root(),
        search_target: UInt256([255; 32]),
        targets: vec![],
        tip_cid: "tip".into(),
        pool_version: 0,
        digest: String::new(),
        chains: vec![],
    }
}
#[test]
fn work_is_kept_until_newer_work_needs_its_place() {
    let mut book = WorkTemplateBook::new(2);
    book.issue(template("a"));
    book.issue(template("b"));
    book.issue(template("a"));
    book.issue(template("c"));
    assert_eq!(
        book.submission("b", 123).unwrap_err(),
        TemplateError::UnknownWork,
        "the least recently issued goes first"
    );
    assert_eq!(book.submission("a", 123).unwrap().nonce, 123);
    let mut zero = template("zero");
    zero.search_target = UInt256([0; 32]);
    book.issue(zero);
    assert_eq!(
        book.submission("zero", 0).unwrap_err(),
        TemplateError::MissesSearchTarget
    );
}
