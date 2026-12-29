//! What a node does for its peers before and after it has read one's whole
//! log, as a peer that takes its time to answer sees it.
use lattice_cashew::{Header, Volume};
use lattice_node::{
    core::{sync::*, wire},
    runtime::{
        handshake::TRANSACTION_AVAILABLE,
        host::{HostConfig, RunningHost, start},
        network::{Network, NetworkEvent},
    },
    storage::NodeStorage,
};
use lattice_primitives::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

fn nexus() -> Vec<String> {
    vec!["Nexus".into()]
}
fn alpha() -> Vec<String> {
    vec!["Nexus".into(), "Alpha".into()]
}
struct Fixture {
    node: RunningHost,
    peer: Network,
    storage: Arc<NodeStorage>,
    id: Option<PeerId>,
    /// What the node sent, in order, and is not taken yet.
    inbox: Vec<(Vec<String>, SyncMessage)>,
    dirs: [tempfile::TempDir; 2],
}
impl Fixture {
    async fn new(children: &[Vec<String>]) -> Self {
        let rows: Value = serde_json::from_str(include_str!(
            "../../lattice-rs/crates/lattice-validation/tests/genesis-swift.json"
        ))
        .unwrap();
        // Its state is not empty: a child chain cannot start from an empty one.
        let row = &rows[9];
        let entries: BTreeMap<String, Vec<u8>> =
            serde_json::from_value(row["entries"].clone()).unwrap();
        let genesis = row["cid"].as_str().unwrap().to_owned();
        let verified = lattice_validation::validate_root_genesis(
            &Volume(Header::from_cid(&genesis).unwrap()),
            &entries,
            i64::MAX,
        )
        .unwrap();
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let node = start(HostConfig {
            directory: dirs[0].path().into(),
            genesis_cid: genesis.clone(),
            bootstrap_volumes: lattice_cashew::volume::serialize_recursive(verified.header(), &())
                .unwrap(),
            signing_key: ed25519_dalek::SigningKey::from_bytes(&[71; 32]),
            listen: "127.0.0.1:0".parse().unwrap(),
            min_relay_fee: 1,
            seeds: vec![],
        })
        .await
        .unwrap();
        let hosted: Vec<_> = children.iter().map(|path| path.join("/")).collect();
        let (code, answer) = node
            .handle
            .request("POST /hosted-chains", json!({"hostChain":hosted}))
            .await
            .unwrap();
        assert_eq!(code, 200, "{answer}");
        let storage = Arc::new(NodeStorage::open(dirs[1].path(), &genesis, "peer").unwrap());
        let mut peer = Network::bind(
            "127.0.0.1:0".parse().unwrap(),
            ed25519_dalek::SigningKey::from_bytes(&[72; 32]),
            genesis,
            storage.clone(),
        )
        .await
        .unwrap();
        peer.set_hosted(children).await.unwrap();
        peer.connect(ivy_core::PeerEndpoint {
            public_key: node.public_key.clone(),
            host: "127.0.0.1".into(),
            port: node.overlay_addr.port(),
        })
        .await
        .unwrap();
        Self {
            node,
            peer,
            storage,
            id: None,
            inbox: vec![],
            dirs,
        }
    }
    /// Lets both sides run for a while.
    async fn run(&mut self, time: Duration) {
        let end = tokio::time::Instant::now() + time;
        while tokio::time::Instant::now() < end {
            tokio::select! {
                event = self.peer.next() => match event.unwrap().unwrap() {
                    NetworkEvent::Ready(id) => self.id = Some(id),
                    NetworkEvent::Message(_, topic, bytes) => {
                        self.inbox.extend(wire::decode(&topic, &bytes).unwrap());
                    }
                    NetworkEvent::Closed(_) => panic!("the node left"),
                    _ => {}
                },
                _ = tokio::time::sleep(Duration::from_millis(10)) => self.peer.tick().await.unwrap(),
            }
        }
    }
    /// Waits for the first message `pick` takes.
    async fn wait<T>(
        &mut self,
        what: &str,
        pick: impl Fn(&[String], &SyncMessage) -> Option<T>,
    ) -> T {
        for _ in 0..500 {
            let found = self
                .inbox
                .iter()
                .enumerate()
                .find_map(|(at, (path, message))| pick(path, message).map(|value| (at, value)));
            if let Some((at, value)) = found {
                self.inbox.remove(at);
                return value;
            }
            self.run(Duration::from_millis(10)).await;
        }
        panic!("{what}: {:?}", self.inbox);
    }
    /// The node's request for this peer's log.
    async fn asked_for_log(&mut self, chain: &[String]) -> u64 {
        self.wait("the log is not asked for", |path, message| match message {
            SyncMessage::GetStream { request_id, .. } if path == chain => Some(*request_id),
            _ => None,
        })
        .await
    }
    fn asked(&self, chain: &[String]) -> bool {
        self.inbox.iter().any(|(path, message)| {
            path == chain && matches!(message, SyncMessage::GetStream { .. })
        })
    }
    /// The blocks the node pushed unasked.
    fn pushed(&self) -> Vec<String> {
        self.pushed_on(&nexus())
    }
    fn pushed_on(&self, chain: &[String]) -> Vec<String> {
        self.inbox
            .iter()
            .filter(|(path, _)| path == chain)
            .filter_map(|(_, message)| match message {
                SyncMessage::Stream(page) if page.request_id == 0 => Some(&page.entries),
                _ => None,
            })
            .flatten()
            .map(|e| e.entry.block.clone())
            .collect()
    }
    async fn send(&mut self, chain: &[String], message: SyncMessage) {
        let (topic, bytes) = wire::encode(&message, chain).unwrap();
        let id = self.id.clone().unwrap();
        self.peer.send(id, topic.into(), bytes, 0).await.unwrap();
    }
    async fn send_log(&mut self, request_id: u64, blocks: &[(u64, &str)], has_more: bool) {
        let entries = blocks
            .iter()
            .map(|(position, cid)| StreamEntry {
                position: *position,
                entry: LogEntry::header(*cid),
            })
            .collect();
        let page = StreamPage {
            request_id,
            log_id: "slow-peer".into(),
            entries,
            has_more,
        };
        self.send(&nexus(), SyncMessage::Stream(page)).await;
    }
    /// Reads the node's log to its end, which subscribes to what follows.
    async fn subscribe(&mut self, chain: &[String]) {
        let ask = SyncMessage::GetStream {
            request_id: 7,
            log_id: None,
            after: 0,
            own: "slow-peer".into(),
        };
        self.send(chain, ask).await;
        self.wait("the node's log is not answered", |path, message| {
            matches!(message, SyncMessage::Stream(page) if path == chain && page.request_id == 7)
                .then_some(())
        })
        .await;
    }
    async fn template(&self, recipients: Value) -> (Value, Block) {
        let (code, template) = self
            .node
            .handle
            .request("/mining/templates", json!({"recipients":recipients}))
            .await
            .unwrap();
        assert_eq!(code, 200, "{template}");
        let block = serde_json::from_value(template["block"].clone()).unwrap();
        (template["workID"].clone(), block)
    }
    async fn mine(&self, work: &Value, block: &Block) {
        let (_, mined) = self
            .node
            .handle
            .request("/mining/work", json!({"workID":work,"nonce":block.nonce}))
            .await
            .unwrap();
        assert_eq!(mined["disposition"], "canonicalized", "{mined}");
    }
    async fn status(&self, chain: &str) -> Value {
        let route = format!("/status?chainPath={chain}");
        self.node
            .handle
            .request(&route, Value::Null)
            .await
            .unwrap()
            .1
    }
    async fn stop(mut self) {
        self.peer.stop().await;
        self.node.handle.shutdown().await;
        self.node.task.await.unwrap().unwrap();
    }
}
fn next_valid(block: &mut Block) {
    block.nonce += 1;
    while !block.has_valid_pow() {
        block.nonce += 1;
    }
}

#[tokio::test]
async fn a_child_chain_is_read_once_a_whole_log_of_its_parent_is() {
    let mut on = Fixture::new(&[alpha()]).await;
    let request = on.asked_for_log(&nexus()).await;
    // It answers for the child meanwhile, or its peers would drop it.
    on.subscribe(&alpha()).await;
    on.run(Duration::from_millis(600)).await;
    assert!(!on.asked(&alpha()), "read before its parent");
    let status = on.status("Nexus%2FAlpha").await;
    assert_eq!(status["sync"]["blockedOn"], "parent", "{status}");
    on.send_log(request, &[], false).await;
    on.asked_for_log(&alpha()).await;
    let status = on.status("Nexus%2FAlpha").await;
    assert_ne!(status["sync"]["blockedOn"], "parent", "{status}");
    on.stop().await;
}

#[tokio::test]
async fn history_is_not_relayed_and_what_follows_is() {
    let mut on = Fixture::new(&[]).await;
    let request = on.asked_for_log(&nexus()).await;
    on.subscribe(&nexus()).await;
    let (work, mut mined) = on.template(json!([])).await;
    let mut old = mined.clone();
    next_valid(&mut mined);
    old.nonce = mined.nonce;
    next_valid(&mut old);
    let (mined_cid, old_cid) = (content_id(&mined).unwrap(), content_id(&old).unwrap());
    on.mine(&work, &mined).await;
    on.run(Duration::from_millis(200)).await;
    assert_eq!(on.pushed(), [mined_cid], "its own block is new to all");
    on.inbox.clear();

    on.send_log(request, &[(1, &old_cid)], true).await;
    let request = on
        .wait("the header is not asked for", |_, message| match message {
            SyncMessage::GetData { request_id, .. } => Some(*request_id),
            _ => None,
        })
        .await;
    let entries = vec![HeaderEntry {
        block: old,
        children: Some(BTreeMap::new()),
        proofs: vec![],
        spec: None,
    }];
    let headers = HeadersResponse {
        request_id: request,
        entries,
        has_more: false,
    };
    on.send(&nexus(), SyncMessage::Headers(headers)).await;
    let request = on.asked_for_log(&nexus()).await;
    on.run(Duration::from_millis(300)).await;
    assert_eq!(on.pushed(), [""; 0], "it is still reading history");
    // The end of the log: a subscriber learns that it lacks something.
    on.send_log(request, &[], false).await;
    on.run(Duration::from_millis(300)).await;
    assert_eq!(on.pushed(), [old_cid]);
    on.stop().await;
}

/// The node finds the work of such a block in two ways: by the proof it mined,
/// and from the parent block that carries it.
#[tokio::test]
async fn a_child_block_mined_here_is_relayed_before_any_log_is_read() {
    let mut on = Fixture::new(&[alpha()]).await;
    let spec = on.dirs[0].path().join("spec.json");
    let written = json!({"maxNumberOfTransactionsPerBlock":1000,"maxStateGrowth":100000,
        "maxBlockSize":1000000,"premine":0,"targetBlockTime":1000,"initialReward":10,
        "halvingInterval":1000,"halfLife":120,"wasmPolicies":[]});
    std::fs::write(&spec, written.to_string()).unwrap();
    let hosted = json!({"hostChain":[format!("Nexus/Alpha={}", spec.display())]});
    let handle = on.node.handle.clone();
    let (code, answer) = handle.request("POST /hosted-chains", hosted).await.unwrap();
    assert_eq!(code, 200, "{answer}");
    on.asked_for_log(&nexus()).await;
    on.subscribe(&alpha()).await;
    let (work, mut block) = on.template(json!([])).await;
    next_valid(&mut block);
    on.mine(&work, &block).await;
    on.run(Duration::from_millis(300)).await;
    let child = on.status("Nexus%2FAlpha").await["tipCID"].clone();
    let child = child.as_str().expect("it executed").to_owned();
    assert_eq!(
        on.pushed_on(&alpha()),
        [child.clone(), child.clone()],
        "block and proof"
    );
    on.stop().await;
}

#[tokio::test]
async fn a_peers_transaction_is_taken_once_the_chain_has_caught_up() {
    let mut on = Fixture::new(&[]).await;
    let request = on.asked_for_log(&nexus()).await;
    let (key, public) = crypto::generate_key_pair();
    let owner = crypto::create_address(&public).unwrap();
    let (work, mut block) = on
        .template(json!([{"chainPath":["Nexus"],"address":owner}]))
        .await;
    next_valid(&mut block);
    on.mine(&work, &block).await;
    let body = TransactionBody {
        account_actions: vec![AccountAction {
            owner: owner.clone(),
            delta: -10,
        }],
        actions: vec![],
        deposit_actions: vec![],
        receipt_actions: vec![],
        withdrawal_actions: vec![],
        signers: vec![owner],
        nonce: 0,
        chain_path: nexus(),
    };
    let signature = crypto::sign(&body.signing_preimage().unwrap(), &key).unwrap();
    let transaction = Volume::new(Transaction::new(
        BTreeMap::from([(public, signature)]),
        Header::new(body).unwrap(),
    ))
    .unwrap();
    let volumes = lattice_cashew::volume::serialize_recursive(&transaction, &()).unwrap();
    on.storage.cache_volumes("transaction", &volumes).unwrap();
    let announce = serde_json::to_vec(&json!({"volumeRootCID":transaction.0.raw_cid})).unwrap();
    let id = on.id.clone().unwrap();
    let topic = TRANSACTION_AVAILABLE;
    on.peer
        .send(id.clone(), topic.into(), announce.clone(), 0)
        .await
        .unwrap();
    on.run(Duration::from_millis(500)).await;
    assert_eq!(on.status("Nexus").await["mempoolCount"], 0);

    on.send_log(request, &[], false).await;
    on.run(Duration::from_millis(100)).await;
    assert_eq!(on.status("Nexus").await["sync"]["synced"], true);
    on.peer.send(id, topic.into(), announce, 0).await.unwrap();
    for _ in 0..100 {
        on.run(Duration::from_millis(20)).await;
        if on.status("Nexus").await["mempoolCount"] == 1 {
            on.stop().await;
            return;
        }
    }
    panic!("not taken: {}", on.status("Nexus").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_announced_and_never_sent_hold_up_no_other_fetch() {
    let mut on = Fixture::new(&[]).await;
    let request = on.asked_for_log(&nexus()).await;
    on.send_log(request, &[], false).await;
    on.run(Duration::from_millis(300)).await;
    let status = on.status("Nexus").await;
    assert_eq!(status["sync"]["synced"], true);

    let genesis = status["nexusGenesisCID"].as_str().unwrap();
    let storage = Arc::new(
        NodeStorage::open(on.dirs[1].path().join("other").as_path(), genesis, "peer").unwrap(),
    );
    let wanted = Volume::new(WasmPolicyModule { bytes: vec![7; 50] }).unwrap();
    let volumes = lattice_cashew::volume::serialize_recursive(&wanted, &()).unwrap();
    storage.cache_volumes("wanted", &volumes).unwrap();
    let mut other = Network::bind(
        "127.0.0.1:0".parse().unwrap(),
        ed25519_dalek::SigningKey::from_bytes(&[73; 32]),
        genesis.to_owned(),
        storage,
    )
    .await
    .unwrap();
    other
        .connect(ivy_core::PeerEndpoint {
            public_key: on.node.public_key.clone(),
            host: "127.0.0.1".into(),
            port: on.node.overlay_addr.port(),
        })
        .await
        .unwrap();
    let (ready, is_ready) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn(async move {
        let mut ready = Some(ready);
        loop {
            if let Some(NetworkEvent::Ready(_)) = other.next().await.unwrap() {
                let _ = ready.take().map(|ready| ready.send(()));
            }
        }
    });
    is_ready.await.unwrap();

    let id = on.id.clone().unwrap();
    for n in 0..200 {
        let cid = lattice_cashew::cid_for_bytes(0x71, format!("none {n}").as_bytes());
        let announce = serde_json::to_vec(&json!({"volumeRootCID":cid})).unwrap();
        let topic = TRANSACTION_AVAILABLE.into();
        on.peer.send(id.clone(), topic, announce, 0).await.unwrap();
    }
    // They are sent, and then this peer answers nothing.
    let _ = tokio::time::timeout(Duration::from_millis(1), on.peer.next()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let route = format!("/fetch/{}", wanted.0.raw_cid);
    let fetched = on.node.handle.request(&route, Value::Null);
    let (code, answer) = tokio::time::timeout(Duration::from_secs(5), fetched)
        .await
        .expect("it waits for the peer that is silent")
        .unwrap();
    assert_eq!(code, 200, "{answer}");
    serving.abort();
    on.stop().await;
}
