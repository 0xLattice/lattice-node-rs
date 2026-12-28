//! What an operator reads about a chain that cannot follow its best header,
//! and about the same chain once it can.
use lattice_cashew::{Header, Volume};
use lattice_node::{
    core::{sync::*, wire},
    runtime::{
        host::{HostConfig, HostHandle, start},
        network::{Network, NetworkEvent},
    },
    storage::NodeStorage,
};
use lattice_primitives::{Block, content_id};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

async fn status(handle: &HostHandle) -> Value {
    handle.request("/status", Value::Null).await.unwrap().1
}
fn endpoint(key: &str, port: u16) -> ivy_core::PeerEndpoint {
    ivy_core::PeerEndpoint {
        public_key: key.into(),
        host: "127.0.0.1".into(),
        port,
    }
}
#[tokio::test]
async fn status_says_what_the_tip_waits_on_and_when_the_chain_has_caught_up() {
    let rows: Value = serde_json::from_str(include_str!(
        "../../lattice-rs/crates/lattice-validation/tests/genesis-swift.json"
    ))
    .unwrap();
    let entries: BTreeMap<String, Vec<u8>> =
        serde_json::from_value(rows[0]["entries"].clone()).unwrap();
    let genesis = rows[0]["cid"].as_str().unwrap().to_owned();
    let verified = lattice_validation::validate_root_genesis(
        &Volume(Header::from_cid(&genesis).unwrap()),
        &entries,
        i64::MAX,
    )
    .unwrap();
    let volumes = lattice_cashew::volume::serialize_recursive(verified.header(), &()).unwrap();
    let (miner_dir, follower_dir, peer_dir) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let config = |directory: &std::path::Path, key: u8, seeds| HostConfig {
        directory: directory.into(),
        genesis_cid: genesis.clone(),
        bootstrap_volumes: volumes.clone(),
        signing_key: ed25519_dalek::SigningKey::from_bytes(&[key; 32]),
        listen: "127.0.0.1:0".parse().unwrap(),
        min_relay_fee: 1,
        seeds,
    };
    let miner = start(config(miner_dir.path(), 61, vec![])).await.unwrap();
    let (_, template) = miner
        .handle
        .request("/mining/templates", json!({"recipients":[]}))
        .await
        .unwrap();
    let mut block: Block = serde_json::from_value(template["block"].clone()).unwrap();
    while !block.has_valid_pow() {
        block.nonce += 1;
    }
    let (_, mined) = miner
        .handle
        .request(
            "/mining/work",
            json!({"workID":template["workID"],"nonce":block.nonce}),
        )
        .await
        .unwrap();
    let tip = content_id(&block).unwrap();
    assert_eq!(mined["tipCID"], tip, "{mined}");
    // It read no peer's log: it cannot know that it has caught up.
    let alone = status(&miner.handle).await;
    assert_eq!(alone["sync"]["blockedOn"], "atTip");
    assert_eq!(alone["sync"]["headersSynced"], false);
    assert_eq!(alone["sync"]["synced"], false);
    miner.handle.shutdown().await;
    miner.task.await.unwrap().unwrap();

    // A peer that has the block's header and will not give its body.
    let follower = start(config(follower_dir.path(), 62, vec![]))
        .await
        .unwrap();
    let started = status(&follower.handle).await["sync"]["tipAdvancedAt"].clone();
    assert!(started.is_f64());
    let storage = Arc::new(NodeStorage::open(peer_dir.path(), &genesis, "peer").unwrap());
    let mut peer = Network::bind(
        "127.0.0.1:0".parse().unwrap(),
        ed25519_dalek::SigningKey::from_bytes(&[63; 32]),
        genesis.clone(),
        storage,
    )
    .await
    .unwrap();
    peer.connect(endpoint(&follower.public_key, follower.overlay_addr.port()))
        .await
        .unwrap();
    let behind = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                event = peer.next() => if let NetworkEvent::Message(id, topic, bytes) = event.unwrap().unwrap()
                    && let Some((path, message)) = wire::decode(&topic, &bytes).unwrap()
                {
                    let reply = match message {
                        SyncMessage::GetStream { request_id, .. } => SyncMessage::Stream(StreamPage {
                            request_id,
                            log_id: "withholding-peer".into(),
                            entries: vec![StreamEntry { position: 1, entry: LogEntry::header(&tip) }],
                            has_more: false,
                        }),
                        SyncMessage::GetData { request_id, .. } => SyncMessage::Headers(HeadersResponse {
                            request_id,
                            entries: vec![HeaderEntry {
                                block: block.clone(),
                                children: Some(BTreeMap::new()),
                                proofs: vec![],
                                spec: None,
                            }],
                            has_more: false,
                        }),
                        _ => continue,
                    };
                    let (topic, bytes) = wire::encode(&reply, &path).unwrap();
                    peer.send(id, topic.into(), bytes, 0).await.unwrap();
                },
                _ = tokio::time::sleep(Duration::from_millis(20)) => {
                    peer.tick().await.unwrap();
                    let status = status(&follower.handle).await;
                    if status["sync"]["blockedOn"] == "bodiesUnavailable" {
                        break status;
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        (&behind["height"], &behind["bestHeaderHeight"]),
        (&json!("0"), &json!("1"))
    );
    let waiting = format!("body of {tip}: not obtained from any peer");
    assert_eq!(behind["waiting"], waiting);
    assert_eq!(follower.handle.health("/health").1["waiting"], waiting);
    let sync = &behind["sync"];
    assert_eq!(
        sync["headersSynced"], true,
        "it weighed the peer's whole log"
    );
    assert_eq!(sync["synced"], false);
    assert_eq!(sync["bodiesUnavailable"], 1);
    assert_eq!(sync["tipAdvancedAt"], started, "its tip has not moved");
    let metrics = follower.handle.metrics(0.);
    for line in [
        "lattice_chain_blocked_on{chain=\"Nexus\",on=\"bodiesUnavailable\"} 1",
        "lattice_chain_blocked_on{chain=\"Nexus\",on=\"atTip\"} 0",
        "lattice_chain_headers_synced{chain=\"Nexus\"} 1",
        "lattice_chain_synced{chain=\"Nexus\"} 0",
        &format!("lattice_chain_tip_advanced_timestamp_seconds{{chain=\"Nexus\"}} {started}"),
    ] {
        assert!(metrics.contains(line), "{line}\n{metrics}");
    }

    // The miner comes back with the body.
    let seed = endpoint(&follower.public_key, follower.overlay_addr.port());
    let miner = start(config(miner_dir.path(), 61, vec![seed]))
        .await
        .unwrap();
    let caught_up = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let status = status(&follower.handle).await;
            if status["sync"]["synced"] == true {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(caught_up["tipCID"], tip);
    assert_eq!(caught_up["sync"]["blockedOn"], "atTip");
    assert!(caught_up.get("waiting").is_none());
    assert!(caught_up["sync"]["tipAdvancedAt"].as_f64() > started.as_f64());
    for host in [miner, follower] {
        host.handle.shutdown().await;
        host.task.await.unwrap().unwrap();
    }
    peer.stop().await;
}
