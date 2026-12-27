use lattice_block_tree::{BlockImportBatch, ChainTree};
use lattice_node::core::body::*;
use lattice_primitives::ChainRuntimeContext;
fn cid(s: &str) -> String {
    lattice_cashew::cid_for_bytes(0x71, s.as_bytes())
}
fn batch(name: &str, parent: Option<&str>, height: u64, qty: u64) -> BlockImportBatch {
    serde_json::from_value(serde_json::json!({"facts":[{"block":{"_0":{"blockHash":cid(name),"parentBlockHash":parent.map(cid),"blockHeight":height,"postStateCID":cid("post"),"prevStateCID":cid("prev"),"parentStateCID":cid("parent"),"specCID":cid("spec"),"target":"ff","nextTarget":"ff","timestamp":height,"stateDiff":{"replaced":{},"created":{}}}}},{"work":{"_0":{"blockHash":cid(name),"contribution":{"id":cid(&format!("grind/{name}")),"work":format!("0x{qty:x}")}}}}]})).unwrap()
}
fn tree() -> ChainTree {
    ChainTree::restore(
        &[
            batch("r", None, 0, 1),
            batch("a", Some("r"), 1, 2),
            batch("b", Some("r"), 1, 1),
            batch("c", Some("a"), 2, 3),
        ],
        0,
        ChainRuntimeContext::new(vec!["Nexus".into()], Some(&cid("r"))).unwrap(),
    )
    .unwrap()
}
#[test]
fn unexecuted_root_window_connects_in_parent_order() {
    let mut tree = tree();
    assert_eq!(best_window(&tree, 2), vec![cid("r"), cid("a")]);
    assert_eq!(next_to_connect(&tree, 4), vec![cid("r")]);
    let mut pipeline = BodyPipeline::default();
    let effects = pipeline.schedule(&tree, 4, 1, 0);
    assert!(
        effects
            .iter()
            .any(|e| matches!(e,BodyEffect::Fetch(c) if c==&cid("r")))
    );
    pipeline.body_fetched(&tree, &cid("c"));
    assert!(
        !pipeline
            .schedule(&tree, 4, 1, 1)
            .iter()
            .any(|e| matches!(e, BodyEffect::Connect(_)))
    );
    pipeline.body_fetched(&tree, &cid("r"));
    let jobs = pipeline.schedule(&tree, 4, 1, 2);
    assert!(
        jobs.iter()
            .any(|e| matches!(e,BodyEffect::Connect(jobs) if jobs[0].block_hash()==cid("r")))
    );
    pipeline.completed(&cid("r"));
    tree.replay(&BlockImportBatch::validation(cid("r")))
        .unwrap();
    let windows = body_window(&tree, 1);
    assert!(windows.contains(&cid("a")) && windows.contains(&cid("b")));
    assert_eq!(connect_distances(&tree, 4)[&cid("c")], 1);
}
#[test]
fn a_run_follows_the_heaviest_ready_blocks_up_to_its_size() {
    let tree = tree();
    let run = |size: usize, here: &[&str]| {
        let mut pipeline = BodyPipeline::default();
        pipeline.schedule(&tree, 4, size, 0);
        for name in here {
            pipeline.body_fetched(&tree, &cid(name));
        }
        pipeline
            .schedule(&tree, 4, size, 1)
            .into_iter()
            .find_map(|e| match e {
                BodyEffect::Connect(jobs) => Some(
                    jobs.iter()
                        .map(|job| job.block_hash().to_owned())
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            })
    };
    assert_eq!(
        run(4, &["r", "a", "c"]),
        Some(vec![cid("r"), cid("a"), cid("c")])
    );
    assert_eq!(run(2, &["r", "a", "c"]), Some(vec![cid("r"), cid("a")]));
    assert_eq!(run(4, &["r", "c"]), Some(vec![cid("r")]));
    assert_eq!(run(4, &["a", "c"]), None);
}
#[test]
fn availability_retry_is_not_an_invalidity_verdict() {
    let tree = tree();
    let mut pipeline = BodyPipeline::default();
    pipeline.schedule(&tree, 4, 1, 0);
    pipeline.body_fetched(&tree, &cid("r"));
    pipeline.schedule(&tree, 4, 1, 1);
    pipeline.park_unavailable(&cid("r"), 2, 100, 500);
    assert!(
        !pipeline
            .schedule(&tree, 4, 1, 101)
            .iter()
            .any(|e| matches!(e,BodyEffect::Fetch(c) if c==&cid("r")))
    );
    assert!(
        pipeline
            .schedule(&tree, 4, 1, 102)
            .iter()
            .any(|e| matches!(e,BodyEffect::Fetch(c) if c==&cid("r")))
    );
    assert!(!tree.is_excluded_root(&cid("r")));
    assert_eq!(pipeline.next_retry(2), Some(102));
}

fn asks(pipeline: &mut BodyPipeline, tree: &ChainTree, now: i64) -> bool {
    pipeline
        .schedule(tree, 4, 1, now)
        .iter()
        .any(|e| matches!(e, BodyEffect::Fetch(c) if c == &cid("r")))
}
/// A node started before any peer connects fails its first downloads. It asks
/// again after a wait, and at once when a peer connects.
#[test]
fn a_failed_download_is_asked_for_again() {
    let tree = tree();
    let mut pipeline = BodyPipeline::default();
    assert!(asks(&mut pipeline, &tree, 0));
    pipeline.park_unavailable(&cid("r"), 0, 100, 500);
    assert!(!asks(&mut pipeline, &tree, 99));
    assert!(asks(&mut pipeline, &tree, 100));
    pipeline.park_unavailable(&cid("r"), 100, 100, 500);
    assert!(!asks(&mut pipeline, &tree, 101));
    pipeline.provider_joined();
    assert!(asks(&mut pipeline, &tree, 101));
    // A peer that joins while the download runs counts too.
    pipeline.provider_joined();
    pipeline.park_unavailable(&cid("r"), 102, 100, 500);
    assert!(asks(&mut pipeline, &tree, 102));
}
