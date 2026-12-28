//! A stop, a restart or a wipe asked for through the operator API. The node
//! stops as on a signal and never starts itself: whatever runs it does, on
//! the exit status of a restart. A wipe happens at that start, before the
//! storage is opened.
use crate::config::{Layout, remove_durably, write_durably};
use crate::storage::{LOCK_FILE, StorageDirectoryLock};
use anyhow::Context;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

/// Asks a process manager to start the node again: sysexits' EX_TEMPFAIL.
pub const EXIT_RESTART: u8 = 75;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ending {
    Stop,
    Restart,
}
#[derive(Default)]
pub struct Lifecycle {
    asked: Mutex<Option<Ending>>,
    begin: Arc<Notify>,
}
impl Lifecycle {
    /// Asks for the node's end, and says whether this was the first to: the
    /// first stands. `prepare` runs only for the first, before it is one.
    pub fn ask(
        &self,
        ending: Ending,
        prepare: impl FnOnce() -> std::io::Result<()>,
    ) -> std::io::Result<bool> {
        let mut asked = self.asked.lock().unwrap();
        if asked.is_some() {
            return Ok(false);
        }
        prepare()?;
        *asked = Some(ending);
        let begin = self.begin.clone();
        // Once the answer to whoever asked is on its way.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            begin.notify_one();
        });
        Ok(true)
    }
    pub fn asked(&self) -> Option<Ending> {
        *self.asked.lock().unwrap()
    }
    pub async fn begun(&self) {
        self.begin.notified().await;
    }
}

pub fn request_wipe(layout: &Layout) -> std::io::Result<()> {
    let request = layout.wipe_request();
    write_durably(&request, b"").inspect_err(|_| {
        // It may be there all the same, and would wipe unasked.
        let _ = std::fs::remove_file(&request);
    })
}
/// Wipes the storage of a node that does not run. Nothing is asked for where
/// one does; one cut short is done again at the next start.
pub fn wipe_stopped(layout: &Layout) -> anyhow::Result<()> {
    let _lock = StorageDirectoryLock::acquire_soon(layout.storage())?;
    request_wipe(layout)?;
    clear(layout)
}
/// Wipes the storage if that was asked for; the identity and the settings
/// stay. One cut short is done again at the next start.
pub fn perform_requested_wipe(layout: &Layout) -> anyhow::Result<()> {
    if !layout.wipe_request().try_exists()? {
        return Ok(());
    }
    let storage = layout.storage();
    let _lock = StorageDirectoryLock::acquire_soon(&storage)
        .with_context(|| format!("a wipe was asked for: {}", storage.display()))?;
    clear(layout)
}
/// The caller holds the storage lock.
fn clear(layout: &Layout) -> anyhow::Result<()> {
    let storage = layout.storage();
    for entry in std::fs::read_dir(&storage)? {
        let entry = entry?;
        if entry.file_name() == LOCK_FILE {
            continue;
        }
        let path = entry.path();
        if !entry.file_type()?.is_dir() {
            std::fs::remove_file(&path).with_context(|| path.display().to_string())?;
        } else if let Err(error) = std::fs::remove_dir_all(&path) {
            // Not the node's, whose storage is files: a disk's own
            // lost+found, say.
            crate::log::say(&format!(
                "lattice-node: not wiped: {}: {error}",
                path.display()
            ));
        }
    }
    remove_durably(&layout.wipe_request())?;
    crate::log::say(&format!(
        "lattice-node: storage wiped as asked ({}); the identity and the settings are kept",
        storage.display()
    ));
    Ok(())
}

/// Bytes on disk of each entry of the storage, and what is free beside it.
pub fn disk_usage(storage: &std::path::Path) -> std::io::Result<serde_json::Value> {
    fn size(path: &std::path::Path) -> u64 {
        // A file may go while it is counted.
        let Ok(data) = std::fs::symlink_metadata(path) else {
            return 0;
        };
        if data.is_dir() {
            let entries = std::fs::read_dir(path).into_iter().flatten().flatten();
            return entries.map(|entry| size(&entry.path())).sum();
        }
        #[cfg(unix)]
        return std::os::unix::fs::MetadataExt::blocks(&data) * 512;
        #[cfg(not(unix))]
        data.len()
    }
    let mut stores: Vec<_> = std::fs::read_dir(storage)?
        .flatten()
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, size(&entry.path()))
        })
        .collect();
    stores.sort();
    let total: u64 = stores.iter().map(|(_, bytes)| bytes).sum();
    let mut usage = serde_json::json!({
        "storage": storage,
        "stores": stores.iter().map(|(name, bytes)| serde_json::json!({"name": name, "bytes": bytes})).collect::<Vec<_>>(),
        "totalBytes": total,
    });
    if let Ok(free) = fs2::available_space(storage) {
        usage["freeBytes"] = free.into();
    }
    Ok(usage)
}
