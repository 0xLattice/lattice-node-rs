//! Blocks connected in one run, through the actor.
use super::tests::{block, block_paying, config, inspect};
use super::*;
use crate::storage::{BodyRetention, RetentionPolicy, StateRetention};
use std::time::Duration;

fn mine(block: &mut Block) {
    block.nonce = (0..100000)
        .find(|nonce| {
            block.nonce = *nonce;
            block.has_valid_pow()
        })
        .unwrap();
}
/// A chain another node mined.
async fn chain(count: usize) -> Vec<Block> {
    chain_paying(count, json!([])).await
}
async fn chain_paying(count: usize, recipients: Value) -> Vec<Block> {
    let dir = tempfile::tempdir().unwrap();
    let author = start(config(dir.path())).await.unwrap();
    let mut blocks = vec![];
    for _ in 0..count {
        let (template, block) = block_paying(&author.handle, recipients.clone()).await;
        let (_, mined) = author
            .handle
            .request(
                "/mining/work",
                json!({"workID":template["workID"],"nonce":block.nonce}),
            )
            .await
            .unwrap();
        assert_eq!(mined["accepted"], true, "{mined}");
        blocks.push(block);
    }
    author.handle.shutdown().await;
    author.task.await.unwrap().unwrap();
    blocks
}
/// The header, and the body unless it is missing.
fn deliver(host: &mut Host, block: &Block, body: bool) {
    let mut volumes =
        lattice_cashew::volume::serialize_recursive(&Volume::new(block.clone()).unwrap(), &())
            .unwrap();
    volumes.retain(|_| body);
    let cid = content_id(block).unwrap();
    host.storage.cache_volumes(&cid, &volumes).unwrap();
    host.connection_pins
        .entry(cid.clone())
        .or_default()
        .push(cid);
    host.chain
        .admit_header(block, block.children.node.as_deref().unwrap(), now())
        .unwrap();
}
/// The first last, so that all are ready when it is.
fn arrive(host: &mut Host, blocks: &[Block]) {
    for block in blocks.iter().rev() {
        let effects = host.chain.body_arrived(&content_id(block).unwrap(), now());
        host.queue.push_back(Work::Chain(effects));
    }
}
async fn until(
    running: &RunningHost,
    what: &str,
    holds: impl Fn(&mut Host) -> bool + Clone + Send + 'static,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !inspect(&running.handle, holds.clone()).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}
async fn stop(running: RunningHost) {
    running.handle.shutdown().await;
    running.task.await.unwrap().unwrap();
}
fn ids(blocks: &[Block]) -> Vec<String> {
    blocks.iter().map(|b| content_id(b).unwrap()).collect()
}

/// The third has a state its execution does not give.
#[tokio::test(flavor = "current_thread")]
async fn blocks_before_an_invalid_one_are_executed_and_recovered() {
    let mut blocks = chain(4).await;
    let wrong = lattice_cashew::cid_for_bytes(0x71, b"not the state");
    blocks[2].post_state = Volume(Header::from_cid(&wrong).unwrap());
    mine(&mut blocks[2]);
    blocks[3].parent = Some(Volume(
        Header::from_cid(content_id(&blocks[2]).unwrap()).unwrap(),
    ));
    blocks[3].prev_state = blocks[2].post_state.clone();
    mine(&mut blocks[3]);
    let cids = ids(&blocks);
    let dir = tempfile::tempdir().unwrap();
    let running = start(config(dir.path())).await.unwrap();
    inspect(&running.handle, move |host| {
        for block in &blocks {
            deliver(host, block, true);
        }
        arrive(host, &blocks);
    })
    .await;
    let bad = cids[2].clone();
    until(&running, "the invalid block is not excluded", move |host| {
        host.chain.tree().is_excluded_root(&bad)
    })
    .await;
    stop(running).await;
    let mut restart = config(dir.path());
    restart.bootstrap_volumes.clear();
    let running = start(restart).await.unwrap();
    inspect(&running.handle, move |host| {
        let tree = host.chain.tree();
        assert_eq!(tree.executed_prefix(), Some(cids[1].as_str()));
        assert!(tree.is_executed(&cids[0]));
        assert!(!tree.is_executed(&cids[2]) && !tree.is_executed(&cids[3]));
    })
    .await;
    // It mines on the last valid one, whose state it can read.
    let (_, next) = block(&running.handle).await;
    assert_eq!(next.height, 3);
    stop(running).await;
}
#[tokio::test(flavor = "current_thread")]
async fn blocks_after_a_missing_one_connect_once_it_is_here() {
    let blocks = chain(5).await;
    let cids = ids(&blocks);
    let dir = tempfile::tempdir().unwrap();
    let running = start(config(dir.path())).await.unwrap();
    let sent = blocks.clone();
    inspect(&running.handle, move |host| {
        for (n, block) in sent.iter().enumerate() {
            deliver(host, block, n != 2);
        }
        arrive(host, &sent);
    })
    .await;
    let third = cids[2].clone();
    until(
        &running,
        "the missing block is not asked for",
        move |host| host.needs_fetch.contains(&third),
    )
    .await;
    let held = cids.clone();
    inspect(&running.handle, move |host| {
        let tree = host.chain.tree();
        assert!(tree.is_executed(&held[1]) && !tree.is_excluded_root(&held[2]));
        host.storage.sweep().unwrap();
        for cid in &held[3..] {
            assert!(
                host.storage.fetch_volume(cid).is_some(),
                "its body was let go"
            );
        }
        // The whole body comes from a peer.
        host.chain.peer_ready(
            PeerId {
                key: "peer".into(),
                session: 1,
            },
            now(),
        );
        deliver(host, &blocks[2], true);
        arrive(host, &blocks[2..3]);
    })
    .await;
    until(&running, "the rest is not connected", move |host| {
        host.chain.tree().is_executed(&cids[4])
    })
    .await;
    stop(running).await;
}
/// A reorg or a failed fetch takes blocks from the pipeline while they run.
#[tokio::test(flavor = "current_thread")]
async fn a_run_whose_blocks_were_given_up_meanwhile_leaves_nothing_stuck() {
    let blocks = chain(5).await;
    for lost in [vec![0, 1, 2, 3], vec![0], vec![1, 2], vec![3]] {
        let dir = tempfile::tempdir().unwrap();
        let running = start(config(dir.path())).await.unwrap();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let (sent, given_up) = (blocks.clone(), lost.clone());
        inspect(&running.handle, move |host| {
            for block in &sent {
                deliver(host, block, true);
            }
            let mut jobs = None;
            for block in sent[..4].iter().rev() {
                let effects = host.chain.body_arrived(&content_id(block).unwrap(), now());
                for effect in effects.bodies {
                    if let BodyEffect::Connect(run) = effect {
                        jobs = Some(run);
                    }
                }
            }
            let run = host.prepare_connection(jobs.unwrap()).unwrap().unwrap();
            assert_eq!(run.blocks.len(), 4);
            host.preflights.spawn(move || {
                let done = run.run();
                gate.recv().unwrap();
                done.map(preflight::Completion::Connection)
            });
            for n in given_up {
                let cid = content_id(&sent[n]).unwrap();
                let effects = host.chain.body_unavailable(&cid, now());
                host.queue.push_back(Work::Chain(effects));
            }
        })
        .await;
        let (sent, again) = (blocks.clone(), lost.clone());
        inspect(&running.handle, move |host| {
            host.chain.peer_ready(
                PeerId {
                    key: "peer".into(),
                    session: 1,
                },
                now(),
            );
            for n in again.into_iter().chain([4]) {
                arrive(host, &sent[n..=n]);
            }
        })
        .await;
        release.send(()).unwrap();
        let last = content_id(&blocks[4]).unwrap();
        until(
            &running,
            &format!("stuck after losing {lost:?}"),
            move |host| host.chain.tree().is_executed(&last) && host.active_connections.is_empty(),
        )
        .await;
        stop(running).await;
    }
}
/// Two chains of two blocks from the same genesis, the one fork choice
/// prefers at equal work first. Each pays its own miner, so their states differ.
async fn two_chains() -> (Vec<Block>, Vec<Block>) {
    let pay = |owner: &[u8]| {
        let address = lattice_cashew::cid_for_bytes(0x71, owner);
        json!([{"chainPath":["Nexus"],"address":address}])
    };
    let (a, b) = (
        chain_paying(2, pay(b"one")).await,
        chain_paying(2, pay(b"other")).await,
    );
    assert_ne!(a[0].post_state.0.raw_cid, b[0].post_state.0.raw_cid);
    if lattice_block_tree::fork_choice_prefers_block(&ids(&a)[0], &ids(&b)[0]) {
        (a, b)
    } else {
        (b, a)
    }
}
/// The block the node mines on, which is also the tip it answers.
async fn mined_on(running: &RunningHost) -> String {
    let (_, next) = block(&running.handle).await;
    let parent = next.parent.unwrap().0.raw_cid;
    for route in ["/status", "/api/chain/info"] {
        let (_, answer) = running.handle.request(route, Value::Null).await.unwrap();
        assert_eq!(answer["tipCID"], parent, "{route}");
        assert_eq!(answer["height"], (next.height - 1).to_string(), "{route}");
    }
    parent
}
#[tokio::test(flavor = "current_thread")]
async fn it_mines_on_the_block_it_has_while_a_heavier_ones_body_is_missing() {
    let (heavier, held) = two_chains().await;
    let (wanted, have) = (ids(&heavier), ids(&held));
    let dir = tempfile::tempdir().unwrap();
    let running = start(config(dir.path())).await.unwrap();
    let (first, sent) = (held[0].clone(), heavier.clone());
    inspect(&running.handle, move |host| {
        for block in &sent {
            deliver(host, block, false);
        }
        deliver(host, &first, true);
        arrive(host, &[first]);
    })
    .await;
    let executed = have[0].clone();
    until(&running, "the held block is not executed", move |host| {
        host.chain.tree().is_executed(&executed)
    })
    .await;
    assert_eq!(mined_on(&running).await, have[0]);
    inspect(&running.handle, move |host| {
        for block in &heavier {
            deliver(host, block, true);
        }
        arrive(host, &heavier);
    })
    .await;
    let executed = wanted[1].clone();
    until(&running, "the heavier chain is not executed", move |host| {
        host.chain.tree().is_executed(&executed)
    })
    .await;
    assert_eq!(mined_on(&running).await, wanted[1]);
    stop(running).await;
}
#[tokio::test(flavor = "current_thread")]
async fn a_header_that_makes_an_executed_branch_heavier_moves_what_it_mines_on() {
    let (preferred, other) = two_chains().await;
    let (first, second) = (ids(&preferred)[0].clone(), ids(&other)[0].clone());
    for (state, bodies) in [
        (StateRetention::All, BodyRetention::All),
        (StateRetention::All, BodyRetention::None),
        (StateRetention::Tip, BodyRetention::All),
        (StateRetention::Tip, BodyRetention::None),
        (StateRetention::None, BodyRetention::None),
    ] {
        let policy = RetentionPolicy { state, bodies };
        let dir = tempfile::tempdir().unwrap();
        let running = start_with_retention(config(dir.path()), policy)
            .await
            .unwrap();
        for (block, cid) in [(&other[0], &second), (&preferred[0], &first)] {
            let (block, cid) = (Block::clone(block), cid.clone());
            inspect(&running.handle, move |host| {
                deliver(host, &block, true);
                arrive(host, &[block]);
            })
            .await;
            until(&running, "a block is not executed", move |host| {
                host.chain.tree().is_executed(&cid)
            })
            .await;
        }
        assert_eq!(mined_on(&running).await, first);
        let header = other[1].clone();
        inspect(&running.handle, move |host| {
            // What the policy lets go is gone from the disk too.
            host.storage.sweep().unwrap();
            deliver(host, &header, false);
        })
        .await;
        let handle = &running.handle;
        let route = "/mining/templates";
        let (code, answer) = handle
            .request(route, json!({"recipients":[]}))
            .await
            .unwrap();
        if state != StateRetention::All {
            // The state it needs is gone, and no peer has it.
            assert_eq!(code, 400, "{policy:?}");
            assert_eq!(answer["error"]["message"], "buildFailed", "{policy:?}");
            stop(running).await;
            continue;
        }
        assert_eq!(mined_on(&running).await, second, "{policy:?}");
        // Work it hands out is work it can execute.
        let (issued, next) = block(handle).await;
        let work = json!({"workID":issued["workID"],"nonce":next.nonce});
        let mined = tokio::time::timeout(
            Duration::from_secs(10),
            handle.request("/mining/work", work),
        )
        .await
        .unwrap_or_else(|_| panic!("{policy:?}: the block is not executed"))
        .unwrap()
        .1;
        assert_eq!(mined["disposition"], "canonicalized", "{policy:?} {mined}");
        stop(running).await;
    }
}
