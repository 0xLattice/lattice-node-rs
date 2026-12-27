use lattice_node::private_file;
use std::io::Write;

#[test]
fn a_private_file_is_its_owners_alone_and_never_replaces_one() {
    let folder = tempfile::tempdir().unwrap();
    #[cfg(windows)]
    icacls(folder.path(), &["/grant", "*S-1-1-0:(OI)(CI)F"]);
    let path = folder.path().join("key");
    let mut file = private_file::create(&path).unwrap();
    file.write_all(b"secret").unwrap();
    drop(file);
    assert_eq!(std::fs::read(&path).unwrap(), b"secret");
    assert!(private_file::create(&path).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"secret");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    #[cfg(windows)]
    {
        // The folder lets everyone in; a file made the usual way shows it.
        let shared = folder.path().join("shared");
        std::fs::write(&shared, b"").unwrap();
        assert!(icacls(&shared, &[]).contains("Everyone"));
        let access = icacls(&path, &[]);
        assert!(!access.contains("Everyone"), "{access}");
        assert!(!access.contains("(I)"), "{access}");
    }
    // It can be moved into place and removed, as the login is.
    let moved = folder.path().join("moved");
    std::fs::rename(&path, &moved).unwrap();
    assert_eq!(std::fs::read(&moved).unwrap(), b"secret");
    std::fs::remove_file(&moved).unwrap();
}

#[cfg(windows)]
fn icacls(path: &std::path::Path, arguments: &[&str]) -> String {
    let output = std::process::Command::new("icacls")
        .arg(path)
        .args(arguments)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).into_owned()
}
