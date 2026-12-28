//! `lattice-node --root`: a node started from a host's `lattice.json`.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Output, Stdio},
};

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
    let mut child = node(root).spawn().unwrap();
    let mut line = String::new();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let process = Process(child);
    out.read_line(&mut line).unwrap();
    let ready = serde_json::from_str(&line).expect("the node says it is ready");
    (process, ready)
}
/// A start that must fail.
fn refused(root: &Path) -> (i32, String) {
    let Output { status, stderr, .. } = node(root).stderr(Stdio::piped()).output().unwrap();
    let said = String::from_utf8(stderr).unwrap();
    (status.code().unwrap(), said)
}
fn get(address: &str, path: &str, cookie: &str) -> Value {
    let mut stream = TcpStream::connect(address).unwrap();
    let auth = STANDARD.encode(cookie);
    write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Basic {auth}\r\n\r\n").unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}
fn free_ports() -> [u16; 3] {
    let held = [(); 3].map(|()| TcpListener::bind("0.0.0.0:0").unwrap());
    held.map(|listener| listener.local_addr().unwrap().port())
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
    let cookie = std::fs::read_to_string(root.join("chains/Nexus/.cookie")).unwrap();
    let nexus = get(address, "/api/chain/info", &cookie);
    assert_eq!(nexus["minRelayFee"], "7", "the later file's: {nexus}");
    let alpha = get(address, "/api/chain/info?chainPath=Nexus%2FAlpha", &cookie);
    assert_eq!(alpha["finalityWindow"], "500", "{alpha}");
    #[cfg(unix)]
    {
        // A service manager's reload does not end it.
        let id = process.0.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-HUP", &id])
                .status()
                .unwrap()
                .success()
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        get(address, "/status", &cookie);
    }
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
