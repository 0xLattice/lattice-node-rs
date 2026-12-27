//! Files only their owner may read: the identity, the login and keys.
use std::{
    fs::{File, OpenOptions},
    io,
    path::Path,
};

/// Makes a file to write, private before anything is in it. One already there
/// is left as it is, and is an error.
pub fn create(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        options.open(path)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{Foundation::GENERIC_WRITE, Storage::FileSystem::WRITE_DAC};
        // Shared with nobody while it still has its folder's access.
        options.access_mode(GENERIC_WRITE | WRITE_DAC).share_mode(0);
        let file = options.open(path)?;
        if let Err(error) = windows::restrict(&file) {
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        Ok(file)
    }
}

#[cfg(windows)]
mod windows {
    use std::{fs::File, io, os::windows::io::AsRawHandle, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, HANDLE, LocalFree},
        Security::{
            Authorization::{
                ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
                SDDL_REVISION_1,
            },
            DACL_SECURITY_INFORMATION, GetTokenInformation, PSECURITY_DESCRIPTOR,
            SetKernelObjectSecurity, TOKEN_QUERY, TOKEN_USER, TokenUser,
        },
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };

    fn check(result: i32) -> io::Result<()> {
        if result == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// Full access for this user, the system and administrators, and nothing
    /// from the folder. The user is named: a file an administrator makes may
    /// belong to the administrators.
    pub(super) fn restrict(file: &File) -> io::Result<()> {
        let access: Vec<u16> = format!("D:P(A;;FA;;;{})(A;;FA;;;SY)(A;;FA;;;BA)", user()?)
            .encode_utf16()
            .chain(Some(0))
            .collect();
        let mut descriptor: PSECURITY_DESCRIPTOR = null_mut();
        // SAFETY: the text is NUL-terminated, the handle is open with
        // WRITE_DAC, and the descriptor is freed once, after its use.
        unsafe {
            check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
                access.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                null_mut(),
            ))?;
            let set = check(SetKernelObjectSecurity(
                file.as_raw_handle(),
                DACL_SECURITY_INFORMATION,
                descriptor,
            ));
            LocalFree(descriptor);
            set
        }
    }

    /// The security identifier of the user this process runs as.
    fn user() -> io::Result<String> {
        // Aligned, and larger than any TOKEN_USER with its identifier.
        let mut buffer = [0u64; 32];
        let mut length = 0;
        let mut token: HANDLE = null_mut();
        let mut text = null_mut();
        // SAFETY: the buffer is aligned for TOKEN_USER and its size is given;
        // the text is NUL-terminated, and freed once, after its copy.
        unsafe {
            check(OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_QUERY,
                &mut token,
            ))?;
            let read = check(GetTokenInformation(
                token,
                TokenUser,
                buffer.as_mut_ptr().cast(),
                size_of_val(&buffer) as u32,
                &mut length,
            ));
            CloseHandle(token);
            read?;
            let user = &*buffer.as_ptr().cast::<TOKEN_USER>();
            check(ConvertSidToStringSidW(user.User.Sid, &mut text))?;
            let length = (0..).take_while(|&n| *text.add(n) != 0).count();
            let sid = String::from_utf16_lossy(std::slice::from_raw_parts(text, length));
            LocalFree(text.cast());
            Ok(sid)
        }
    }
}
