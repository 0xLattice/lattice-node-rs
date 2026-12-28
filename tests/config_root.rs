//! `lattice-node --root`: a node started from a host's `lattice.json`.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Output, Stdio},
    sync::{
        Mutex,
        atomic::{AtomicU16, Ordering},
    },
};

/// Held to start a node and to try a port: on macOS a node started meanwhile
/// would inherit the socket the port is tried with, and keep the port.
static SPAWNING: Mutex<()> = Mutex::new(());

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn node(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lattice-node"));
    command.arg("--root").arg(root).stdout(Stdio::piped());
    command
}
/// The node with what it says once it is ready.
fn start(root: &Path) -> (Process, Value) {
    let mut child = {
        let _alone = SPAWNING.lock().unwrap();
        node(root).spawn().unwrap()
    };
    let mut line = String::new();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let process = Process(child);
    out.read_line(&mut line).unwrap();
    let ready = serde_json::from_str(&line).expect("the node says it is ready");
    (process, ready)
}
/// A start that must fail.
fn refused(root: &Path) -> (i32, String) {
    let child = {
        let _alone = SPAWNING.lock().unwrap();
        node(root).stderr(Stdio::piped()).spawn().unwrap()
    };
    let Output { status, stderr, .. } = child.wait_with_output().unwrap();
    let said = String::from_utf8(stderr).unwrap();
    (status.code().unwrap(), said)
}
/// A request with `headers` as written, and its answer: status, headers, body.
fn call(
    root: &Path,
    address: &str,
    request: &str,
    headers: &str,
    body: &str,
) -> (u16, String, Value) {
    let cookie = std::fs::read_to_string(root.join("chains/Nexus/.cookie")).unwrap();
    let login = format!(
        "Authorization: Basic {}\r\n{headers}",
        STANDARD.encode(cookie)
    );
    send(address, request, &login, body)
}
fn send(address: &str, request: &str, headers: &str, body: &str) -> (u16, String, Value) {
    let response = answer(address, request, headers, body);
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers.split(' ').nth(1).unwrap().parse().unwrap();
    (status, headers.into(), serde_json::from_str(body).unwrap())
}
fn answer(address: &str, request: &str, headers: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    let length = body.len();
    write!(stream, "{request} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {length}\r\n{headers}\r\n{body}").unwrap();
    let mut response = Vec::new();
    // What is refused without reading its body may be cut off once answered.
    if let Err(error) = stream.read_to_end(&mut response) {
        assert!(!response.is_empty(), "{error}");
    }
    String::from_utf8(response).unwrap()
}
fn get(root: &Path, address: &str, path: &str) -> Value {
    let (status, _, body) = call(root, address, &format!("GET {path}"), "", "");
    assert_eq!(status, 200, "{body}");
    body
}
/// Below those a system gives to whoever asks for any, which another test
/// could have by the time the node listens.
fn free_ports() -> [u16; 3] {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let _alone = SPAWNING.lock().unwrap();
    let first = 20_000 + (std::process::id() % 120) as u16 * 100;
    [(); 3].map(|()| {
        loop {
            let port = first + NEXT.fetch_add(1, Ordering::Relaxed);
            if TcpListener::bind(("0.0.0.0", port)).is_ok() {
                break port;
            }
        }
    })
}
fn write(root: &Path, file: &str, object: Value) {
    let path = root.join(file);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, object.to_string()).unwrap();
}

#[test]
fn a_node_starts_from_a_hosts_settings() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, read] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,"minRelayFee":2}),
    );
    write(
        root,
        "config.d/operator.json",
        json!({"publicRead":read,"minRelayFee":7,
        "hostedChains":["Nexus/Alpha"],"finalityWindows":{"Nexus/Alpha":500}}),
    );
    let (process, ready) = start(root);
    let port = |name: &str| {
        ready[name]
            .as_str()
            .unwrap()
            .rsplit_once(':')
            .unwrap()
            .1
            .to_owned()
    };
    assert_eq!(port("overlay"), listen.to_string());
    assert_eq!(port("rpc"), rpc.to_string());
    assert_eq!(port("publicRead"), read.to_string());
    let address = ready["rpc"].as_str().unwrap();
    let nexus = get(root, address, "/api/chain/info");
    assert_eq!(nexus["minRelayFee"], "7", "the later file's: {nexus}");
    let alpha = get(root, address, "/api/chain/info?chainPath=Nexus%2FAlpha");
    assert_eq!(alpha["finalityWindow"], "500", "{alpha}");
    drop(process);
    // The identity is the root's, not the storage's.
    std::fs::remove_dir_all(root.join("chains")).unwrap();
    let (_process, again) = start(root);
    assert_eq!(again["publicKey"], ready["publicKey"]);
}
#[test]
fn a_configuration_that_does_not_check_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (code, said) = refused(dir.path());
    assert_eq!(code, 78, "{said}");
    write(
        dir.path(),
        "lattice.json",
        json!({"listen":4001,"rpc":4001}),
    );
    let (code, said) = refused(dir.path());
    assert_eq!(code, 78, "{said}");
    assert!(said.contains("port 4001 is zero or used twice"), "{said}");
    // Nor one whose files for a chain are broken.
    write(
        dir.path(),
        "lattice.json",
        json!({"listen":4001,"rpc":8080,"peers":[],"hostedChains":["Nexus/Alpha"]}),
    );
    write(
        dir.path(),
        "specs/Nexus%2FAlpha.json",
        json!({"not":"a spec"}),
    );
    let (code, said) = refused(dir.path());
    assert_eq!(code, 78, "{said}");
    assert!(!dir.path().join("chains").exists());
}
/// The two keep their storage in the same place, each in its own form.
#[test]
fn the_swift_nodes_storage_is_refused_and_left_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let [listen, rpc, _] = free_ports();
    write(
        dir.path(),
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0}),
    );
    let storage = dir.path().join("chains/Nexus");
    std::fs::create_dir_all(&storage).unwrap();
    let state = storage.join("state.db");
    let db = rusqlite::Connection::open(&state).unwrap();
    db.execute_batch("CREATE TABLE node_metadata(singleton INTEGER PRIMARY KEY,schema_epoch INTEGER,nexus_genesis_cid TEXT);
        INSERT INTO node_metadata VALUES(1,56,'x'); CREATE TABLE blocks(cid TEXT);").unwrap();
    drop(db);
    let before = std::fs::read(&state).unwrap();
    let (code, said) = refused(dir.path());
    assert_ne!(code, 0);
    assert!(said.contains("left as it is"), "{said}");
    assert_eq!(std::fs::read(&state).unwrap(), before);
    assert!(!storage.join("volumes.db").exists());
}
fn hosted(root: &Path, address: &str) -> Value {
    get(root, address, "/hosted-chains")
}
#[test]
fn settings_change_while_the_node_runs() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,"hostedChains":["Nexus/Alpha"]}),
    );
    let (process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    let operator = "/config/fragments/operator";
    let put = |headers: &str, body: Value| {
        call(
            root,
            address,
            &format!("PUT {operator}"),
            headers,
            &body.to_string(),
        )
    };

    // A chain runs at once; a relay fee waits, and is said to.
    let (status, _, config) = put(
        "If-None-Match: *\r\n",
        json!({"hostedChains":["Nexus/Beta/Gamma"],"minRelayFee":5}),
    );
    assert_eq!(status, 200, "{config}");
    assert_eq!(config["fragments"], json!(["lattice", "operator"]));
    assert_eq!(config["spec"]["minRelayFee"], 5);
    assert_eq!(config["status"]["pendingRestart"], json!(["minRelayFee"]));
    assert_eq!(
        config["status"]["chains"],
        json!([
        {"path":"Nexus/Alpha","from":["lattice"],"actual":"hosted"},
        {"path":"Nexus/Beta","from":[],"impliedBy":["Nexus/Beta/Gamma"],"actual":"hosted"},
        {"path":"Nexus/Beta/Gamma","from":["operator"],"actual":"hosted"}])
    );
    assert_eq!(get(root, address, "/config"), config);
    let all = json!(["Nexus/Alpha", "Nexus/Beta", "Nexus/Beta/Gamma"]);
    assert_eq!(
        hosted(root, address),
        json!({"chains":all,"configured":all})
    );

    // Refused, with nothing written.
    write(root, "specs/Nexus%2FBroken.json", json!({"not":"a spec"}));
    let (_, headers, before) = call(root, address, &format!("GET {operator}"), "", "");
    let version = headers
        .lines()
        .find_map(|line| line.strip_prefix("etag: "))
        .unwrap();
    for (headers, body, status) in [
        ("", json!({"unknown":1}), 400),
        ("", json!({"rpc":listen}), 400),
        ("", json!({"hostedChains":["Nexus/Broken"]}), 400),
        ("If-None-Match: *\r\n", json!({}), 412),
        ("If-Match: \"other\"\r\n", json!({}), 412),
    ] {
        let (answered, _, said) = put(headers, body);
        assert_eq!(answered, status, "{said}");
    }
    assert_eq!(get(root, address, operator), before);
    assert_eq!(get(root, address, "/config"), config);
    let (status, _, _) = call(
        root,
        address,
        "POST /hosted-chains",
        "",
        r#"{"hostChain":[]}"#,
    );
    assert_eq!(status, 409, "the files say what is hosted");

    // For the version read: once, since it is then another.
    let same = format!("If-Match: {version}\r\n");
    let edit = json!({"hostedChains":["Nexus/Beta"]});
    let (status, _, config) = put(&same, edit.clone());
    assert_eq!(status, 200, "{config}");
    assert_eq!(config["status"]["pendingRestart"], json!([]));
    assert_eq!(
        hosted(root, address)["chains"],
        json!(["Nexus/Alpha", "Nexus/Beta"])
    );
    assert_eq!(put(&same, edit).0, 412);

    // Kept over a restart, and gone once removed.
    drop(process);
    let (_process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    assert_eq!(
        hosted(root, address)["chains"],
        json!(["Nexus/Alpha", "Nexus/Beta"])
    );
    let delete = || call(root, address, &format!("DELETE {operator}"), "", "");
    let (status, _, config) = delete();
    assert_eq!(status, 200, "{config}");
    assert_eq!(hosted(root, address)["chains"], json!(["Nexus/Alpha"]));
    assert_eq!(delete().0, 404);
}
/// A service manager's reload is a hangup.
#[cfg(unix)]
#[test]
fn files_edited_by_hand_are_read_at_a_reload() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    let settings = |chains: Value| json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,"hostedChains":chains});
    write(root, "lattice.json", settings(json!([])));
    let (process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    let id = process.0.id().to_string();
    let reload_until = |done: &dyn Fn(&Value) -> bool| {
        assert!(
            Command::new("kill")
                .args(["-HUP", &id])
                .status()
                .unwrap()
                .success()
        );
        for _ in 0..100 {
            let config = get(root, address, "/config");
            if done(&config) {
                return config;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("{}", get(root, address, "/config"));
    };
    write(root, "lattice.json", settings(json!(["Nexus/Alpha"])));
    reload_until(&|config| config["status"]["chains"][0]["actual"] == "hosted");
    // One that does not check changes nothing, and is reported until fixed.
    std::fs::write(root.join("lattice.json"), "broken").unwrap();
    let config = reload_until(&|config| config["status"]["errors"] != json!([]));
    assert_eq!(config["spec"]["hostedChains"], json!(["Nexus/Alpha"]));
    assert_eq!(hosted(root, address)["chains"], json!(["Nexus/Alpha"]));
    write(root, "lattice.json", settings(json!([])));
    reload_until(&|config| config["status"]["errors"] == json!([]));
    assert_eq!(hosted(root, address)["chains"], json!([]));
}
/// The `lattice` command changes the files of a stopped node under its lock,
/// and looks at the lock to know whether one runs.
#[test]
fn a_change_made_while_the_node_starts_is_not_missed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    let settings = |fee: u64, chains: Value| {
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,
        "minRelayFee":fee,"hostedChains":chains})
    };
    write(root, "lattice.json", settings(5, json!([])));
    // The first start of a program just built may take a second by itself.
    let bin = env!("CARGO_BIN_EXE_lattice-node");
    assert!(
        Command::new(bin)
            .arg("--help")
            .output()
            .unwrap()
            .status
            .success()
    );
    let held = lattice_node::storage::StorageDirectoryLock::acquire(root.join("chains/Nexus"));
    let (_process, ready) = std::thread::scope(|scope| {
        let node = scope.spawn(|| start(root));
        // Long enough to have read the first.
        std::thread::sleep(std::time::Duration::from_secs(1));
        write(root, "lattice.json", settings(9, json!(["Nexus/Alpha"])));
        drop(held.unwrap());
        node.join().unwrap()
    });
    let address = ready["rpc"].as_str().unwrap();
    let status = get(root, address, "/config")["status"].take();
    // A slow start read it only then.
    let used = get(root, address, "/api/fees")["minRelayFee"] == "9";
    let waits = status["pendingRestart"] == json!(["minRelayFee"]);
    assert!(used || waits, "{status}");
    assert_eq!(hosted(root, address)["chains"], json!(["Nexus/Alpha"]));
}
/// The node and its other chains run on, and it says which chain and why.
#[test]
fn a_chain_that_cannot_start_does_not_stop_the_node() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,
        "hostedChains":["Nexus/Alpha/Child","Nexus/Beta"]}),
    );
    drop(start(root));
    let journal = || rusqlite::Connection::open(root.join("chains/Nexus/state.db")).unwrap();
    journal().execute_batch("INSERT INTO admission_batches(chain_path,payload,volume_roots) VALUES('Nexus/Alpha',x'00',x'00')").unwrap();
    let (process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    assert_eq!(hosted(root, address)["chains"], json!(["Nexus/Beta"]));
    let cookie = std::fs::read_to_string(root.join("chains/Nexus/.cookie")).unwrap();
    let login = format!("Authorization: Basic {}\r\n", STANDARD.encode(cookie));
    let log = answer(address, "GET /logs?tail=2", &login, "");
    let (_, said) = log.split_once("\r\n\r\n").unwrap();
    assert!(
        said.lines().count() == 2 && said.contains("Nexus/Alpha/Child is not hosted"),
        "{log}"
    );
    assert!(answer(address, "GET /logs?tail=0", &login, "").starts_with("HTTP/1.1 400"));
    let config = get(root, address, "/config");
    let chains = config["status"]["chains"].as_array().unwrap();
    let alpha = chains.iter().find(|c| c["path"] == "Nexus/Alpha").unwrap();
    assert_eq!(alpha["actual"], "notHosted");
    let why = alpha["error"].as_str().unwrap();
    assert!(
        !why.contains("parent"),
        "its own fault, not its child's: {why}"
    );
    drop(process);
    journal()
        .execute_batch("DELETE FROM admission_batches WHERE payload=x'00'")
        .unwrap();
    let (_process, ready) = start(root);
    let chains = hosted(root, ready["rpc"].as_str().unwrap());
    assert_eq!(chains["chains"], chains["configured"]);
}
/// Also a seed that comes while it runs, on a node with no peers of its own.
#[test]
fn a_chains_seed_makes_the_node_remember_peers() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [ports, more] = [(); 2].map(|()| free_ports());
    let settings = |[listen, rpc, _]: [u16; 3]| json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,"hostedChains":["Nexus/Alpha","Nexus/Broken"]});
    write(dirs[0].path(), "lattice.json", settings(ports));
    write(dirs[1].path(), "lattice.json", settings(more));
    let (_seed, seed) = start(dirs[1].path());
    let root = dirs[0].path();
    drop(start(root));
    let journal = rusqlite::Connection::open(root.join("chains/Nexus/state.db")).unwrap();
    journal.execute_batch("INSERT INTO admission_batches(chain_path,payload,volume_roots) VALUES('Nexus/Broken',x'00',x'00')").unwrap();
    drop(journal);
    let memory = root.join("chains/Nexus/peers.json");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let known = json!({"publicKey":"b".repeat(64),"host":"192.0.2.1","port":4001,"lastSeen":now.as_millis() as u64,"failures":0});
    write(
        root,
        "chains/Nexus/peers.json",
        json!({"version":2,"chains":{"Nexus/Broken":[known]}}),
    );
    let (_process, ready) = start(root);
    let peer = format!(
        "{}@127.0.0.1:{}",
        seed["publicKey"].as_str().unwrap(),
        more[0]
    );
    let body = json!({"peers":{"Nexus/Alpha":[peer]}}).to_string();
    let address = ready["rpc"].as_str().unwrap();
    let (status, _, config) = call(root, address, "PUT /config/fragments/operator", "", &body);
    assert_eq!(status, 200, "{config}");
    // Written once that peer is reached, with a chain that did not start.
    let remembered = (0..200).find_map(|_| {
        std::thread::sleep(std::time::Duration::from_millis(50));
        let book: Value = serde_json::from_slice(&std::fs::read(&memory).ok()?).ok()?;
        (book["chains"]["Nexus/Alpha"].as_array()?.len() == 1).then_some(book)
    });
    let remembered = remembered.expect("the peer is remembered");
    assert_eq!(remembered["chains"]["Nexus/Broken"][0]["host"], "192.0.2.1");
}
fn ends(process: &mut Process) -> i32 {
    for _ in 0..200 {
        if let Some(status) = process.0.try_wait().unwrap() {
            return status.code().unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    panic!("the node runs on");
}
#[test]
fn a_restart_or_a_wipe_ends_the_node_for_its_manager_to_start_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    let settings = json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0});
    write(root, "lattice.json", settings.clone());
    let (mut process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    let post = |route: &str| {
        let (status, _, answer) = call(root, address, &format!("POST {route}"), "", "");
        (status, answer)
    };
    let disk = get(root, address, "/disk");
    let stores = disk["stores"].as_array().unwrap();
    assert!(
        stores
            .iter()
            .any(|s| s["name"] == "state.db" && s["bytes"].as_u64() > Some(0)),
        "{disk}"
    );
    let total: u64 = stores.iter().map(|s| s["bytes"].as_u64().unwrap()).sum();
    assert_eq!(disk["totalBytes"], total);

    // Not into settings it would not come back from.
    std::fs::write(root.join("lattice.json"), "broken").unwrap();
    assert_eq!(post("/restart").0, 409);
    assert_eq!(post("/wipe").0, 409);
    write(root, "lattice.json", settings);
    // A client that never finishes its request does not hold it up.
    let mut stalled = TcpStream::connect(address).unwrap();
    write!(stalled, "GET /health HTTP/1.1\r\nHost: l").unwrap();
    assert_eq!(post("/restart"), (202, json!({"restarting":true})));
    assert_eq!(post("/wipe").0, 409, "one is under way");
    assert_eq!(ends(&mut process), 75);
    let kept = root.join("chains/Nexus/kept");
    std::fs::write(&kept, "").unwrap();
    let (mut process, again) = start(root);
    assert!(kept.exists(), "a restart, or a wipe refused, wipes nothing");

    assert_eq!(
        post("/wipe"),
        (202, json!({"restarting":true,"wiping":true}))
    );
    assert_eq!(ends(&mut process), 75);
    assert!(kept.exists(), "not before the next start");
    // As on a disk of its own.
    #[cfg(unix)]
    let foreign = {
        use std::os::unix::fs::PermissionsExt;
        let foreign = root.join("chains/Nexus/lost+found");
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("file"), "").unwrap();
        let allow = move |mode| {
            std::fs::set_permissions(&foreign, PermissionsExt::from_mode(mode)).unwrap()
        };
        allow(0o000);
        allow
    };
    let (mut process, wiped) = start(root);
    assert!(!kept.exists());
    #[cfg(unix)]
    foreign(0o700);
    assert_eq!(wiped["publicKey"], again["publicKey"], "the identity stays");
    // Once.
    std::fs::write(&kept, "").unwrap();
    assert_eq!(post("/stop").0, 202);
    assert_eq!(ends(&mut process), 0);
    let _process = start(root);
    assert!(kept.exists());
}
/// Nothing of a refused wipe may be left for the next start to find.
#[cfg(unix)]
#[test]
fn a_wipe_that_could_not_be_recorded_wipes_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0}),
    );
    let (_process, ready) = start(root);
    let run = root.join("run");
    std::fs::create_dir_all(&run).unwrap();
    // Written, and then not synced: its directory cannot be read.
    std::fs::set_permissions(&run, PermissionsExt::from_mode(0o300)).unwrap();
    let (status, _, answer) = call(root, ready["rpc"].as_str().unwrap(), "POST /wipe", "", "");
    std::fs::set_permissions(&run, PermissionsExt::from_mode(0o700)).unwrap();
    assert_eq!(status, 500, "{answer}");
    assert!(!run.join("wipe-requested").exists());
}
#[test]
fn another_machine_reaches_the_node_with_a_token_and_only_as_far_as_it_goes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, remote] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,
        "operatorListen":format!("127.0.0.1:{remote}"),"operatorTokens":"tokens.json",
        "operatorAllowedOrigins":["https://dash.example"]}),
    );
    let (process, ready) = start(root);
    let local = ready["rpc"].as_str().unwrap().to_owned();
    let remote = ready["operator"].as_str().unwrap().to_owned();
    let make = |wanted: Value| {
        let (status, _, answer) = call(root, &local, "POST /tokens", "", &wanted.to_string());
        (
            status,
            answer["token"].as_str().unwrap_or_default().to_owned(),
        )
    };
    let ask = |token: &str, request: &str, body: &str| {
        send(
            &remote,
            request,
            &format!("Authorization: Bearer {token}\r\n"),
            body,
        )
        .0
    };

    let (status, admin) = make(json!({"name":"ops","role":"admin"}));
    assert_eq!(status, 200);
    let (_, read) = make(json!({"name":"dash","role":"read"}));
    let (_, seller) = make(json!({"name":"seller","routes":["PUT /config/fragments/market"]}));
    assert_eq!(make(json!({"name":"ops","role":"read"})).0, 409);
    for wrong in [
        json!({"name":"a"}),
        json!({"name":"a","role":"owner"}),
        json!({"name":"a","role":"read","routes":[]}),
        json!({"name":"a/b","role":"read"}),
        json!({"name":"a","routes":["config"]}),
    ] {
        assert_eq!(make(wrong.clone()).0, 400, "{wrong}");
    }

    // Neither listener takes the other's credential.
    let cookie = std::fs::read_to_string(root.join("chains/Nexus/.cookie")).unwrap();
    let secret = cookie.split_once(':').unwrap().1;
    assert_eq!(ask(secret, "GET /status", ""), 401);
    assert_eq!(call(root, &remote, "GET /status", "", "").0, 401);
    assert_eq!(send(&remote, "GET /health", "", "").0, 401);
    let bearer = format!("Authorization: Bearer {admin}\r\n");
    assert_eq!(send(&local, "GET /status", &bearer, "").0, 401);

    assert_eq!(ask(&read, "GET /health", ""), 200);
    assert_eq!(ask(&read, "GET /config", ""), 200);
    assert_eq!(ask(&read, "GET /tokens", ""), 403);
    assert_eq!(ask(&read, "POST /stop", ""), 403);
    assert_eq!(
        ask(
            &seller,
            "PUT /config/fragments/market",
            r#"{"minRelayFee":3}"#
        ),
        200
    );
    assert_eq!(
        ask(
            &seller,
            "PUT /config/fragments/other",
            r#"{"minRelayFee":3}"#
        ),
        403
    );
    assert_eq!(ask(&seller, "GET /config", ""), 403);
    let who = send(
        &remote,
        "GET /whoami",
        &format!("Authorization: Bearer {seller}\r\n"),
        "",
    )
    .2;
    assert_eq!(
        who,
        json!({"name":"seller","routes":["PUT /config/fragments/market"]})
    );

    // It names no file on the node's disk, whoever asks.
    let elsewhere = r#"{"operatorTokens":"other.json"}"#;
    assert_eq!(ask(&admin, "PUT /config/fragments/market", elsewhere), 400);
    let origin = |origin: &str| {
        let headers = format!("{bearer}Origin: {origin}\r\n");
        send(&remote, "GET /status", &headers, "")
    };
    assert_eq!(origin("https://evil.example").0, 403);
    let (status, headers, _) = origin("https://dash.example");
    assert!(status == 200 && headers.contains("access-control-allow-origin"));

    // A request under way when its token goes does nothing, and what the
    // token opened ends.
    let (_, going) = make(json!({"name":"going","role":"admin"}));
    let open = |request: &str, length: usize| {
        let mut stream = TcpStream::connect(&remote).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        write!(stream, "{request} HTTP/1.1\r\nHost: l\r\nConnection: close\r\nAuthorization: Bearer {going}\r\nContent-Length: {length}\r\n\r\n").unwrap();
        stream
    };
    let mut events = open("GET /mining/events", 0);
    let mut first = [0; 1];
    events.read_exact(&mut first).unwrap();
    let late = r#"{"name":"late","role":"admin"}"#;
    let mut making = open("POST /tokens", late.len());
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert_eq!(ask(&admin, "DELETE /tokens/going", ""), 200);
    making.write_all(late.as_bytes()).unwrap();
    let mut answer = String::new();
    making.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    assert_eq!(ask(&admin, "DELETE /tokens/late", ""), 404);
    events.read_to_string(&mut answer).expect("the stream ends");

    assert_eq!(ask(&admin, "DELETE /tokens/dash", ""), 200);
    assert_eq!(
        ask(&read, "GET /status", ""),
        401,
        "from the next request on"
    );
    let file = root.join("tokens.json");
    let held = std::fs::read_to_string(&file).unwrap();
    assert!(!held.contains(&admin) && !held.contains("dash"), "{held}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }

    drop(process);
    let (process, _) = start(root);
    assert_eq!(ask(&admin, "GET /status", ""), 200, "kept over a restart");
    drop(process);
    // Without its address the node runs all the same, and says so.
    let taken = TcpListener::bind(&remote).unwrap();
    let (process, ready) = start(root);
    assert_eq!(ready["operator"], Value::Null);
    let status = get(root, &local, "/config")["status"].take();
    assert!(
        status["errors"][0].as_str().unwrap().contains(&remote),
        "{status}"
    );
    drop((process, taken));
    std::fs::write(&file, r#"["a-secret-put-here"]"#).unwrap();
    let (status, said) = refused(root);
    assert!(!said.contains("a-secret"), "{said}");
    assert!(
        status == 78 && said.contains("tokens.json"),
        "{status} {said}"
    );
}
#[test]
fn a_child_chain_is_created_once_and_mined_when_it_is_hosted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let [listen, rpc, _] = free_ports();
    write(
        root,
        "lattice.json",
        json!({"listen":listen,"rpc":rpc,"peers":[],"webSocket":0,
        "hostedChains":["Nexus/Synced"]}),
    );
    let (process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap().to_owned();
    let spec = json!({"maxNumberOfTransactionsPerBlock":100,"maxStateGrowth":100000,"maxBlockSize":1000000,
        "premine":0,"targetBlockTime":1000,"initialReward":1024,"halvingInterval":10000,"halfLife":100,
        "wasmPolicies":[]});
    let create = |chain: Value| {
        let (status, _, answer) = call(root, &address, "POST /chains", "", &chain.to_string());
        (status, answer)
    };
    let alpha = json!({"path":"Nexus/Alpha","spec":spec});
    // Of a creation cut short: not this chain's.
    write(root, "specs/Nexus%2FAlpha.premine-to", json!("someone"));
    assert_eq!(
        create(alpha.clone()),
        (200, json!({"path":"Nexus/Alpha","created":true}))
    );
    assert_eq!(
        create(alpha.clone()),
        (200, json!({"path":"Nexus/Alpha","created":false}))
    );
    assert_eq!(
        hosted(root, &address)["configured"],
        json!(["Nexus/Synced"]),
        "not hosted by it"
    );

    let mut other = spec.clone();
    other["initialReward"] = json!(2048);
    assert_eq!(create(json!({"path":"Nexus/Alpha","spec":other})).0, 409);
    assert_eq!(
        create(json!({"path":"Nexus/Synced","spec":spec})).0,
        409,
        "a rival genesis"
    );
    let cased = json!({"path":"Nexus/ALPHA","spec":spec});
    assert_eq!(create(cased).0, 409, "one file for both on some disks");
    let mut premine = spec.clone();
    premine["premine"] = json!(5);
    let mut policy = spec.clone();
    policy["wasmPolicies"] = json!([{"moduleCID":"bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
        "abiVersion":1,"scope":"transaction","entrypoint":"validate"}]);
    for wrong in [
        json!({"path":"Nexus/Beta"}),
        json!({"path":"Nexus/Alpha.genesis","spec":spec}),
        json!({"path":"Nexus","spec":spec}),
        json!({"path":"Nexus//Beta","spec":spec}),
        json!({"path":"Nexus/Beta","spec":premine}),
        json!({"path":"Nexus/Beta","spec":spec,"premineTo":"someone"}),
        json!({"path":"Nexus/Beta","spec":policy}),
        json!({"path":"Nexus/Beta","spec":spec,"genesisTransactions":[{}]}),
    ] {
        assert_eq!(create(wrong.clone()).0, 400, "{wrong}");
    }
    let kept: Vec<_> = std::fs::read_dir(root.join("specs"))
        .unwrap()
        .map(|f| f.unwrap().file_name())
        .collect();
    assert_eq!(kept, ["Nexus%2FAlpha.json"], "nothing of what was refused");

    // One followed from its peers never takes the spec of another.
    let host = json!({"hostedChains":["Nexus/Alpha","Nexus/alpha"]}).to_string();
    let (status, _, config) = call(root, &address, "PUT /config/fragments/operator", "", &host);
    assert_eq!(status, 200, "{config}");
    let mined = |address: &str| {
        let (_, _, work) = call(root, address, "POST /mining/templates", "", "{}");
        let chains = work["chains"].as_array().unwrap();
        let of = |name| {
            chains
                .iter()
                .any(|c| c["chainPath"] == json!(["Nexus", name]))
        };
        assert!(!of("alpha"), "a rival genesis");
        of("Alpha")
    };
    assert!(mined(&address), "its genesis is offered to miners");
    drop(process);
    let journal = rusqlite::Connection::open(root.join("chains/Nexus/state.db")).unwrap();
    journal.execute_batch("INSERT INTO accepted_blocks(chain_path,block_cid,admission_seq) VALUES('Nexus/Held','block',0)").unwrap();
    drop(journal);
    let (_process, ready) = start(root);
    let address = ready["rpc"].as_str().unwrap();
    assert!(mined(address), "also after a restart");
    let held = json!({"path":"Nexus/Held","spec":spec}).to_string();
    let (status, _, why) = call(root, address, "POST /chains", "", &held);
    assert_eq!(status, 409, "unhosted, with its blocks still here: {why}");
}
