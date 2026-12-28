//! What a chain says it waits on, and when it says it has caught up.
use lattice_block_tree::{
    BlockImportBatch, ChainTree, CrossChainEvidenceRequirement, ParentStateContinuityLink,
};
use lattice_node::core::{
    body::{BODY_RETRY_BASE, BODY_RETRY_CAP, BodyPipeline, body_window},
    progress::Progress,
    stream::*,
    sync::*,
};
use lattice_primitives::ChainRuntimeContext;
fn cid(s: &str) -> String {
    lattice_cashew::cid_for_bytes(0x71, s.as_bytes())
}
fn batch(name: &str, parent: Option<&str>, height: u64, work: u64) -> BlockImportBatch {
    serde_json::from_value(serde_json::json!({"facts":[
        {"block":{"_0":{"blockHash":cid(name),"parentBlockHash":parent.map(cid),"blockHeight":height,"postStateCID":cid("post"),"prevStateCID":cid("prev"),"parentStateCID":cid("parent"),"specCID":cid("spec"),"target":"ff","nextTarget":"ff","timestamp":height,"stateDiff":{"replaced":{},"created":{}}}}},
        {"work":{"_0":{"blockHash":cid(name),"contribution":{"id":cid(&format!("grind/{name}")),"work":format!("0x{work:x}")}}}}
    ]}))
    .unwrap()
}
/// `a` with `c` on it is the best chain; its sibling `b` is executed.
fn fork() -> ChainTree {
    ChainTree::restore(
        &[
            batch("r", None, 0, 1),
            BlockImportBatch::validation(cid("r")),
            batch("a", Some("r"), 1, 2),
            batch("b", Some("r"), 1, 1),
            BlockImportBatch::validation(cid("b")),
            batch("c", Some("a"), 2, 3),
        ],
        0,
        ChainRuntimeContext::new(vec!["Nexus".into()], Some(&cid("r"))).unwrap(),
    )
    .unwrap()
}
fn sync() -> HeaderSync {
    let log = WeighLog::restoring("own", vec![]).unwrap();
    HeaderSync::new(log, Default::default(), StreamConfig::default())
}
fn progress<'a>(
    tree: &'a ChainTree,
    sync: &'a HeaderSync,
    bodies: &'a BodyPipeline,
) -> Progress<'a> {
    Progress {
        tree,
        sync,
        bodies,
        pending_headers: 0,
        headers_awaiting_proof: 0,
    }
}
fn blocked_on(tree: &ChainTree, bodies: &BodyPipeline, tip: &str) -> &'static str {
    let window = body_window(tree, 8);
    progress(tree, &sync(), bodies)
        .status(&cid(tip), &window)
        .0
        .blocked_on
}
#[test]
fn a_chain_behind_names_the_state_of_its_next_block() {
    let tree = fork();
    let mut bodies = BodyPipeline::default();
    assert_eq!(blocked_on(&tree, &bodies, "b"), "stalled");
    bodies.schedule(&tree, 8, 1, 0);
    assert_eq!(blocked_on(&tree, &bodies, "b"), "bodies");
    bodies.park_unavailable(&cid("a"), 0, 100, 500);
    assert_eq!(blocked_on(&tree, &bodies, "b"), "bodiesUnavailable");
    bodies.schedule(&tree, 8, 1, 100);
    bodies.body_fetched(&tree, &cid("a"));
    assert_eq!(blocked_on(&tree, &bodies, "b"), "execution");
}
#[test]
fn a_chain_at_its_best_header_names_what_is_still_being_weighed() {
    let (tree, sync, bodies) = (fork(), sync(), BodyPipeline::default());
    let at_tip = |pending, proofs| {
        let mut progress = progress(&tree, &sync, &bodies);
        progress.pending_headers = pending;
        progress.headers_awaiting_proof = proofs;
        progress.status(&cid("c"), &[]).0.blocked_on
    };
    assert_eq!(at_tip(0, 0), "atTip");
    assert_eq!(at_tip(1, 0), "headers");
    assert_eq!(at_tip(1, 1), "proofs");
}
#[test]
fn a_missing_parent_block_and_a_missing_proof_are_told_apart() {
    let (tree, sync) = (fork(), sync());
    let window = body_window(&tree, 8);
    let link = ParentStateContinuityLink::new(vec!["Nexus".into()], cid("from"), cid("to"));
    let proof = CrossChainEvidenceRequirement::ChildProof {
        chain_path: vec!["Nexus".into(), "Alpha".into()],
        child_cid: cid("a"),
    };
    for (need, on, facts, with_parent) in [
        (
            CrossChainEvidenceRequirement::ParentStateContinuity(link),
            "parent",
            1,
            true,
        ),
        // A proof still on its way holds the chain back however far its
        // parent is.
        (proof, "proofs", 0, false),
    ] {
        let mut bodies = BodyPipeline::default();
        bodies.await_parent(cid("a"), need);
        let progress = progress(&tree, &sync, &bodies);
        let status = progress.status(&cid("b"), &window).0;
        assert_eq!(
            (status.blocked_on, status.awaiting_parent_facts),
            (on, facts)
        );
        assert!(!progress.caught_up(&cid("b"), false), "{on}");
        assert_eq!(progress.caught_up(&cid("b"), true), with_parent, "{on}");
    }
}
#[test]
fn a_body_no_peer_has_stops_holding_the_chain_back_once_its_wait_is_longest() {
    let (tree, sync) = (fork(), sync());
    let mut bodies = BodyPipeline::default();
    let mut failures = 0;
    while !progress(&tree, &sync, &bodies).caught_up(&cid("b"), true) {
        bodies.park_unavailable(&cid("a"), 0, BODY_RETRY_BASE, BODY_RETRY_CAP);
        failures += 1;
        assert!(failures < 20);
    }
    assert_eq!(failures, 7, "1 s doubled up to 60 s");
    let progress = progress(&tree, &sync, &bodies);
    assert!(!progress.caught_up(&cid("r"), true), "`b` can still be had");
    assert!(!progress.caught_up("", true));
}
#[test]
fn only_a_whole_log_of_a_peer_that_runs_the_chain_counts() {
    let (tree, bodies) = (fork(), BodyPipeline::default());
    let read = |log: &str, has_more: bool, holes: bool| {
        let mut sync = sync();
        let peer = PeerId {
            key: "peer".into(),
            session: 1,
        };
        let asked = sync.peer_ready(peer.clone(), 0);
        let Some(SyncEffect::Send(_, SyncMessage::GetStream { request_id, .. })) =
            asked.effects.first()
        else {
            panic!("the peer's log is asked for");
        };
        let page = StreamPage {
            request_id: *request_id,
            log_id: log.into(),
            entries: vec![StreamEntry {
                position: 1,
                entry: LogEntry::header(cid("c")),
            }],
            has_more,
        };
        sync.receive_page(&peer, page, 0, |_| !holes, |_| true);
        sync.latch_headers_synced(&tree, &mut SyncTurn::default());
        let progress = progress(&tree, &sync, &bodies);
        assert!(!progress.synced(false, &cid("b"), true), "behind");
        let at_tip = progress.synced(false, &cid("c"), true);
        assert_eq!(at_tip, sync.headers_synced());
        at_tip
    };
    assert!(read("log", false, false));
    assert!(!read("log", true, false), "more follows");
    assert!(!read("log", false, true), "an entry is not weighed yet");
    assert!(
        !read("", false, false),
        "a peer that does not run the chain"
    );
}
