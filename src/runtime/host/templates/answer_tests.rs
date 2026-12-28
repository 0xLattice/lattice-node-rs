//! What a miner is answered when the chain has moved, or the root was missed.
use super::tests::{fixture_row_with_retention, inspect};
use super::*;
use crate::storage::{BodyRetention, RetentionPolicy, StateRetention};
use tokio::time::{Duration, timeout};

async fn template(handle: &HostHandle, request: Value) -> (Value, Block) {
    let (code, issued) = handle.request("/mining/templates", request).await.unwrap();
    assert_eq!(code, 200, "{issued}");
    let id = issued["workID"].as_str().unwrap().to_owned();
    let block = inspect(handle, move |host| {
        host.mining
            .state()
            .templates()
            .template(&id)
            .unwrap()
            .block
            .clone()
    })
    .await;
    (issued, block)
}
/// The first nonce whose block `suits`.
fn search(block: &mut Block, suits: impl Fn(&Block) -> bool) {
    block.nonce = (0..1_000_000)
        .find(|nonce| {
            block.nonce = *nonce;
            suits(block)
        })
        .unwrap();
}
async fn submit(handle: &HostHandle, issued: &Value, block: &Block) -> Value {
    let request = json!({"workID":issued["workID"],"nonce":block.nonce});
    timeout(
        Duration::from_secs(10),
        handle.request("/mining/work", request),
    )
    .await
    .expect("the submission is not answered")
    .unwrap()
    .1
}
fn paying(owner: &[u8]) -> Value {
    json!({"recipients":[{"chainPath":["Nexus"],"address":lattice_cashew::cid_for_bytes(0x71, owner)}]})
}

#[tokio::test(flavor = "current_thread")]
async fn work_on_a_tip_the_chain_left_still_becomes_the_chain() {
    for state in [
        StateRetention::All,
        StateRetention::Tip,
        StateRetention::None,
    ] {
        for bodies in [BodyRetention::All, BodyRetention::None] {
            let policy = RetentionPolicy { state, bodies };
            let (_dir, running) = fixture_row_with_retention(0, policy).await;
            let handle = &running.handle;
            let (issued, mut block) = template(handle, paying(b"zero")).await;
            search(&mut block, Block::has_valid_pow);
            submit(handle, &issued, &block).await;

            let (first, mut one) = template(handle, paying(b"one")).await;
            let (second, mut two) = template(handle, paying(b"two")).await;
            search(&mut one, Block::has_valid_pow);
            let rival = content_id(&one).unwrap();
            search(&mut two, |block| {
                block.has_valid_pow()
                    && lattice_block_tree::fork_choice_prefers_block(
                        &content_id(block).unwrap(),
                        &rival,
                    )
            });
            assert_eq!(
                submit(handle, &first, &one).await["disposition"],
                "canonicalized"
            );
            assert_eq!(
                submit(handle, &second, &two).await["disposition"],
                "canonicalized"
            );
            let (_, next) = template(handle, json!({"recipients":[]})).await;
            assert_eq!(next.height, 3);
            handle.shutdown().await;
            running.task.await.unwrap().unwrap();
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_build_whose_tip_is_no_longer_held_is_refused() {
    let policy = RetentionPolicy {
        state: StateRetention::Tip,
        bodies: BodyRetention::None,
    };
    let (_dir, running) = fixture_row_with_retention(0, policy).await;
    let handle = &running.handle;
    for _ in 0..2 {
        let (issued, mut block) = template(handle, json!({"recipients":[]})).await;
        // It waits for a free worker while the tip moves.
        let (build, answer) = inspect(handle, |host| {
            let (tx, rx) = oneshot::channel();
            host.api("/mining/templates".into(), json!({"recipients":[]}), tx)
                .unwrap();
            let at = host.queue.iter().position(|work| {
                matches!(work,
                Work::Mining(effect) if matches!(effect.as_ref(), MiningEffect::BuildTemplate(_)))
            });
            (host.queue.remove(at.unwrap()).unwrap(), rx)
        })
        .await;
        search(&mut block, Block::has_valid_pow);
        assert_eq!(submit(handle, &issued, &block).await["accepted"], true);
        inspect(handle, move |host| host.queue.push_back(build)).await;
        // Answered either way, and the node goes on.
        timeout(Duration::from_secs(10), answer)
            .await
            .unwrap()
            .unwrap();
    }
    handle.shutdown().await;
    running.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_nonce_that_only_meets_a_child_mines_the_child() {
    let (dir, running) = fixture_row_with_retention(9, RetentionPolicy::default()).await;
    let handle = &running.handle;
    let spec = dir.path().join("spec.json");
    std::fs::write(
        &spec,
        json!({"maxNumberOfTransactionsPerBlock":1000,"maxStateGrowth":100000,"maxBlockSize":1000000,
            "premine":1,"targetBlockTime":1000,"initialReward":10,"halvingInterval":1000,"halfLife":120,
            "wasmPolicies":[]})
        .to_string(),
    )
    .unwrap();
    let owner = inspect(handle, |host| host.genesis.clone()).await;
    // Blocks this fast make the root harder than a new child.
    for _ in 0..40 {
        let (issued, mut block) = template(handle, json!({"recipients":[]})).await;
        search(&mut block, Block::has_valid_pow);
        assert_eq!(submit(handle, &issued, &block).await["accepted"], true);
    }
    let hosted = json!({"hostChain":[format!("Nexus/Alpha={}", spec.display())],
        "premineTo":[format!("Nexus/Alpha={owner}")]});
    assert_eq!(
        handle
            .request("POST /hosted-chains", hosted)
            .await
            .unwrap()
            .0,
        200
    );
    let (issued, mut block) = template(handle, json!({"recipients":[]})).await;
    let target: UInt256 = serde_json::from_value(issued["searchTarget"].clone()).unwrap();
    search(&mut block, |block| {
        !block.has_valid_pow() && block.pow_hash() <= target.0
    });
    let answer = submit(handle, &issued, &block).await;
    assert_eq!(answer["disposition"], "childOnly", "{answer}");
    assert_eq!(answer["accepted"], false);
    let height = || async {
        handle
            .request("/status?chainPath=Nexus%2FAlpha", Value::Null)
            .await
            .unwrap()
            .1["height"]
            .clone()
    };
    timeout(Duration::from_secs(10), async {
        while height().await != "0" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the child block is not executed");
    assert_eq!(
        template(handle, json!({"recipients":[]})).await.1.height,
        41
    );
    handle.shutdown().await;
    running.task.await.unwrap().unwrap();
}
/// A peer's proof of more work on a block the child left takes the child back
/// to it, though this node let its body go. If its state went too, the child
/// is left out of the work, and the root is still mined.
#[tokio::test(flavor = "current_thread")]
async fn a_child_moves_between_siblings_whose_bodies_are_not_kept() {
    for state in [StateRetention::All, StateRetention::Tip] {
        child_moves_back(state).await;
    }
}
async fn child_moves_back(state: StateRetention) {
    let (dir, running) = fixture_row_with_retention(
        9,
        RetentionPolicy {
            state,
            bodies: BodyRetention::None,
        },
    )
    .await;
    let handle = &running.handle;
    let spec = dir.path().join("spec.json");
    std::fs::write(
        &spec,
        json!({"maxNumberOfTransactionsPerBlock":1000,"maxStateGrowth":100000,"maxBlockSize":1000000,
            "premine":1,"targetBlockTime":1000,"initialReward":10,"halvingInterval":1000,"halfLife":120,
            "wasmPolicies":[]})
        .to_string(),
    )
    .unwrap();
    let owner = inspect(handle, |host| host.genesis.clone()).await;
    // Blocks this fast make the root harder than a new child.
    for _ in 0..40 {
        let (issued, mut block) = template(handle, json!({"recipients":[]})).await;
        search(&mut block, Block::has_valid_pow);
        submit(handle, &issued, &block).await;
    }
    let hosted = json!({"hostChain":[format!("Nexus/Alpha={}", spec.display())],
        "premineTo":[format!("Nexus/Alpha={owner}")]});
    let (code, answer) = handle.request("POST /hosted-chains", hosted).await.unwrap();
    assert_eq!(code, 200, "{answer}");
    let child = || async {
        let route = "/status?chainPath=Nexus%2FAlpha";
        let status = handle.request(route, Value::Null).await.unwrap().1;
        status["tipCID"].as_str().map(str::to_owned)
    };
    // Works on `issued` until the child's tip changes, a new nonce each time,
    // none of them good enough for the root, which would retire the work.
    let work = |issued: Value, mut block: Block, from: u64| async move {
        let before = child().await;
        let target: UInt256 = serde_json::from_value(issued["searchTarget"].clone()).unwrap();
        let mut nonce = from;
        for _ in 0..40 {
            loop {
                nonce += 1;
                block.nonce = nonce;
                if !block.has_valid_pow() && block.pow_hash() <= target.0 {
                    break;
                }
            }
            submit(handle, &issued, &block).await;
            for _ in 0..10 {
                let now = child().await;
                if now != before {
                    return (now, nonce);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        panic!("the child's tip never moved from {before:?}");
    };
    let (issued, block) = template(handle, json!({"recipients":[]})).await;
    work(issued, block, 0).await;
    // Each sibling pays its own miner, so their states differ.
    let paying_child = |owner: &[u8]| {
        let address = lattice_cashew::cid_for_bytes(0x71, owner);
        json!({"recipients":[{"chainPath":["Nexus","Alpha"],"address":address}]})
    };
    let first = template(handle, paying_child(b"one")).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let second = template(handle, paying_child(b"another")).await;
    let (one, _) = work(first.0.clone(), first.1.clone(), 0).await;
    let (two, _) = work(second.0, second.1, 0).await;
    assert_ne!(one, two);
    let left = one.clone().unwrap();
    let held = inspect(handle, move |host| {
        // The issued work holds it too.
        host.template_content.clear();
        host.storage.sweep().unwrap();
        host.storage.fetch_volume(&left).is_some()
    })
    .await;
    assert!(!held, "the body is still here");
    inspect(handle, move |host| {
        let path = ["Nexus".to_owned(), "Alpha".to_owned()];
        let mut carrier = first.1;
        let children = carrier.children.node.as_deref().unwrap().clone();
        let child = children["Alpha"].0.node.as_deref().unwrap().clone();
        for _ in 0..8 {
            let from = carrier.nonce + 1;
            carrier.nonce = (from..)
                .find(|nonce| {
                    carrier.nonce = *nonce;
                    carrier.pow_hash() <= child.target.0
                })
                .unwrap();
            let cid = content_id(&carrier).unwrap();
            let source = BTreeMap::from([
                (cid.clone(), lattice_cashew::cbor::encode(&carrier).unwrap()),
                (
                    carrier.children.raw_cid.clone(),
                    lattice_cashew::cbor::encode(&children).unwrap(),
                ),
                (
                    children["Alpha"].0.raw_cid.clone(),
                    lattice_cashew::cbor::encode(&child).unwrap(),
                ),
            ]);
            let proof =
                lattice_block_tree::ChildBlockProof::generate(&cid, "Alpha", &source).unwrap();
            let grandchildren = child.children.node.as_deref().unwrap();
            let level = host.levels.get_mut(&path).unwrap();
            let effects = level
                .admit_header(&child, grandchildren, None, &proof, now())
                .unwrap();
            host.queue.push_back(Work::Child(path.to_vec(), effects));
        }
    })
    .await;
    timeout(Duration::from_secs(5), async {
        while child().await != one {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the child does not go back");
    // Every read follows it in the same step.
    let route = "/api/chain/info?chainPath=Nexus%2FAlpha";
    let (_, info) = handle.request(route, Value::Null).await.unwrap();
    assert_eq!(info["tipCID"].as_str(), one.as_deref());
    // It is mined on: its next block is the one after.
    let (issued, mut next) = template(handle, json!({"recipients":[]})).await;
    if state == StateRetention::Tip {
        assert!(!next.children.node.as_deref().unwrap().contains_key("Alpha"));
        search(&mut next, Block::has_valid_pow);
        let mined = submit(handle, &issued, &next).await;
        assert_eq!(mined["disposition"], "canonicalized", "{mined}");
        handle.shutdown().await;
        running.task.await.unwrap().unwrap();
        return;
    }
    let children = next.children.node.as_deref().unwrap();
    let child = children["Alpha"].0.node.as_deref().unwrap();
    let parent = child.parent.as_ref().map(|v| v.0.raw_cid.clone());
    assert_eq!(parent, one);
    let built = content_id(child).unwrap();
    assert_eq!(work(issued, next, 0).await.0, Some(built));
    handle.shutdown().await;
    running.task.await.unwrap().unwrap();
}
