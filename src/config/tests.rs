//! The Swift node's rules, case by case (its ConfigFragmentsTests).
use super::*;

const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
fn peer(host: &str) -> String {
    format!("{KEY}@{host}:4001")
}
fn merge(layers: &[(&str, Value)]) -> Result<MergedConfig> {
    let layers: Vec<_> = layers
        .iter()
        .map(|(name, object)| Layer::parse(name, object.to_string().as_bytes()))
        .collect::<Result<_>>()?;
    MergedConfig::merge(&layers)
}
use serde_json::json;

#[test]
fn three_tools_each_own_a_file() {
    let merged = merge(&[
        ("deploy", json!({"listen":4001,"rpc":8080,"publicRead":8081,"externalAddress":"192.0.2.10",
            "peers":{"Nexus":[peer("ams.example")]},"minRelayFee":1,
            "hostedChains":["Nexus/testnet","Nexus/testnet/names"],"rpcAllowedOrigins":["https://a"]})),
        ("hostmarket", json!({"hostedChains":["Nexus/testnet/blog","Nexus/testnet/shop"]})),
        ("operator", json!({"minRelayFee":3,"hostedChains":["Nexus/testnet/turnup"],
            "peers":{"Nexus":[peer("ams.example"),peer("b.example")],"Nexus/testnet/turnup":[peer("10.0.0.7")]},
            "rpcAllowedOrigins":["https://b"],"finalityWindows":{"Nexus/testnet/blog":500}})),
    ])
    .unwrap();
    let settings = &merged.topology;
    assert_eq!(merged.layers, ["deploy", "hostmarket", "operator"]);
    assert_eq!(settings.min_relay_fee, Some(3), "the later layer's");
    assert_eq!(
        settings.hosted_chains.as_deref().unwrap(),
        ["", "/blog", "/names", "/shop", "/turnup"].map(|c| format!("Nexus/testnet{c}")),
        "the union, parent first"
    );
    assert_eq!(
        settings.peers.as_ref().unwrap().0,
        BTreeMap::from([
            (NEXUS.into(), vec![peer("ams.example"), peer("b.example")]),
            ("Nexus/testnet/turnup".into(), vec![peer("10.0.0.7")]),
        ])
    );
    let origins = settings.rpc_allowed_origins.as_deref().unwrap();
    assert_eq!(origins, ["https://a", "https://b"]);
    let windows = settings.finality_windows.as_ref().unwrap();
    assert_eq!(windows["Nexus/testnet/blog"], 500);
    let shop = merged.tree.get("Nexus/testnet/shop").unwrap();
    assert_eq!(shop.listed_by, ["hostmarket"]);
    assert_eq!(merged.inert, [""; 0]);
}
#[test]
fn a_listed_chain_hosts_its_ancestors() {
    let merged = merge(&[
        (
            "lattice",
            json!({"listen":4001,"rpc":8080,"hostedChains":["Nexus/A/B/C"]}),
        ),
        (
            "operator",
            json!({"hostedChains":["Nexus/A/B"],"peers":{"Nexus/A":[peer("a.example")]}}),
        ),
    ])
    .unwrap();
    assert_eq!(
        merged.tree.children(),
        ["Nexus/A", "Nexus/A/B", "Nexus/A/B/C"]
    );
    let implied = merged.tree.get("Nexus/A").unwrap();
    assert!(implied.listed_by.is_empty());
    assert_eq!(implied.implied_by, ["Nexus/A/B", "Nexus/A/B/C"]);
    assert_eq!(implied.settings.peers, Some(vec![peer("a.example")]));
    assert!(merged.tree.get("Nexus/A/B").unwrap().implied_by.is_empty());
}
#[test]
fn an_empty_list_of_peers_is_not_none() {
    let peers = |object| merge(&[("lattice", object)]).unwrap().topology.peers;
    let none = peers(json!({"listen":4001,"rpc":8080,"peers":[]})).unwrap();
    assert_eq!(none.0[NEXUS], [""; 0]);
    assert_eq!(peers(json!({"listen":4001,"rpc":8080})), None);
}
#[test]
fn what_does_not_apply_is_left_out_and_reported() {
    let merged = merge(&[
        ("lattice", json!({"listen":4001,"rpc":8080,"stateWindow":5,"minRelayFee":2,"mine":{"any":1}})),
        ("operator", json!({"minRelayFee":null,"peers":{"Nexus/C":[peer("a.example")]},"finalityWindows":{"Nexus/C":4}})),
    ])
    .unwrap();
    assert_eq!(merged.topology.min_relay_fee, Some(2), "a null is no value");
    assert_eq!(merged.topology.peers, None);
    assert_eq!(merged.topology.finality_windows, None);
    assert_eq!(merged.topology.state_window, None);
    assert_eq!(merged.inert.len(), 4, "{:?}", merged.inert);
    // Read by the Swift node, and without effect here.
    let merged = merge(&[(
        "lattice",
        json!({"listen":4001,"rpc":8080,"webSocket":4002,
        "webSocketURL":"wss://node.example/ivy","state":"recent","stateWindow":64,"connectBatch":32,
        "operatorListen":"[::1]:8090","operatorTokens":"tokens.json"}),
    )])
    .unwrap();
    assert_eq!(merged.inert.len(), 4, "{:?}", merged.inert);
}
#[test]
fn what_is_wrong_is_refused_and_names_its_file() {
    let base = || ("lattice", json!({"listen":4001,"rpc":8080}));
    for (object, says) in [
        (json!({"unknown":1}), "config.d/deploy.json"),
        (json!({"minRelayFee":"x"}), "config.d/deploy.json"),
        (json!({"hostedChains":[3]}), "config.d/deploy.json"),
        (json!({"hostedChains":["Nexus"]}), "config.d/deploy.json"),
        (json!({"peers":{"Alpha":[]}}), "config.d/deploy.json"),
        (
            json!({"finalityWindows":{"Nexus/":5}}),
            "config.d/deploy.json",
        ),
        (json!({"rpc":4001}), "used twice"),
        (json!({"peers":["not a peer"]}), "public-key@host:port"),
        (json!({"stateWindow":0}), "at least 1 block"),
        (json!({"state":"some"}), "all, recent or none"),
        (json!({"publicSubmit":true}), "requires publicRead"),
        (json!({"publicReadMaxRate":-1}), "nonnegative"),
        (json!({"announceLifetime":86401}), "announceLifetime"),
        (
            json!({"webSocketURL":"wss://node.example"}),
            "set webSocket",
        ),
        (json!({"operatorListen":"127.0.0.1:8090"}), "go together"),
        (
            json!({"publicReadURL":"https://u@node.example"}),
            "publicReadURL",
        ),
    ] {
        let error = merge(&[base(), ("deploy", object.clone())]).expect_err(&object.to_string());
        assert!(format!("{error:#}").contains(says), "{object}: {error:#}");
    }
    let error = merge(&[("deploy", json!({"listen":4001}))]).unwrap_err();
    assert!(format!("{error:#}").contains("no layer sets rpc"));
}
#[test]
fn fragments_are_read_in_name_order_and_other_files_reported() {
    let root = tempfile::tempdir().unwrap();
    assert!(MergedConfig::load(root.path()).is_err(), "nothing to read");
    let fragments = root.path().join(FRAGMENTS_DIRECTORY);
    std::fs::create_dir(&fragments).unwrap();
    for (file, text) in [
        ("operator.json", r#"{"minRelayFee":3}"#),
        (
            "deploy.json",
            r#"{"listen":4001,"rpc":8080,"minRelayFee":1}"#,
        ),
        ("50-hostmarket.json", r#"{"minRelayFee":2}"#),
        ("operator.json.bak", "not json"),
        ("Upper.json", "{}"),
        (".hidden", "not json"),
    ] {
        std::fs::write(fragments.join(file), text).unwrap();
    }
    let merged = MergedConfig::load(root.path()).unwrap();
    assert_eq!(merged.layers, ["50-hostmarket", "deploy", "operator"]);
    assert_eq!(merged.topology.min_relay_fee, Some(3));
    assert_eq!(merged.inert.len(), 2, "{:?}", merged.inert);
    // As Windows PowerShell saves a file.
    let object = r#"{"minRelayFee":9}"#;
    let wide = object.encode_utf16().flat_map(u16::to_le_bytes);
    let marked = [b"\xef\xbb\xbf", object.as_bytes()].concat();
    for bytes in [marked, [0xff, 0xfe].into_iter().chain(wide).collect()] {
        std::fs::write(fragments.join("operator.json"), bytes).unwrap();
        let merged = MergedConfig::load(root.path()).unwrap();
        assert_eq!(merged.topology.min_relay_fee, Some(9));
    }
    std::fs::write(root.path().join(FILE_NAME), "broken").unwrap();
    let error = format!("{:#}", MergedConfig::load(root.path()).unwrap_err());
    assert!(error.contains(FILE_NAME), "{error}");
}
