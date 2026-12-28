//! Files replaced whole, and on disk before the call returns.
use std::{io, io::Write, path::Path};

/// Writes a file of the host's settings, making its directory if need be.
pub fn write_durably(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write(path, bytes, |staged| {
        let file = std::fs::File::create(staged)?;
        // One kept from other users stays so.
        #[cfg(unix)]
        if let Ok(old) = std::fs::metadata(path) {
            file.set_permissions(old.permissions())?;
        }
        Ok(file)
    })
}
/// The same for a file only its owner may read, whatever it was before.
pub fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write(path, bytes, |staged| {
        // Left by a crash, it may be anyone's to read.
        if let Err(error) = std::fs::remove_file(staged)
            && error.kind() != io::ErrorKind::NotFound
        {
            return Err(error);
        }
        crate::private_file::create(staged)
    })
}
fn write(
    path: &Path,
    bytes: &[u8],
    create: impl FnOnce(&Path) -> io::Result<std::fs::File>,
) -> io::Result<()> {
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(directory)?;
    // Hidden, so that one left by a crash is not taken for a fragment.
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let staged = directory.join(format!(".{name}.new"));
    let mut file = create(&staged)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    replace(&staged, path)
}
pub fn remove_durably(path: &Path) -> io::Result<()> {
    std::fs::remove_file(path)?;
    #[cfg(not(windows))]
    std::fs::File::open(path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()?;
    Ok(())
}

/// Persists the directory entry, once the caller has synced and closed `source`.
#[cfg(not(windows))]
pub(crate) fn replace(source: &Path, destination: &Path) -> io::Result<()> {
    std::fs::rename(source, destination)?;
    std::fs::File::open(destination.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()
}

#[cfg(windows)]
pub(crate) fn replace(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    // canonicalize supplies absolute verbatim paths, including long/Unicode
    // paths. The new name may not exist yet; canonicalize its parent.
    let source = std::fs::canonicalize(source)?;
    let parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let filename = destination.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the destination needs a filename",
        )
    })?;
    let destination = std::fs::canonicalize(parent)?.join(filename);
    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // No COPY_ALLOWED: temporary and destination files are siblings. Unlike
    // opening a directory with std::fs::File, this supports Windows persistence.
    // https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexw
    // SAFETY: both buffers are live, NUL-terminated absolute filesystem paths.
    let moved = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if moved == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
