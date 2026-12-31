use std::fs::{File, OpenOptions};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::error::StoreError;
use crate::evidence::same_opened_file;

pub struct RootFileLock {
    file: File,
}

impl RootFileLock {
    pub fn acquire(path: &Path) -> Result<Self, StoreError> {
        Self::acquire_timeout(path, Duration::from_secs(30))
    }

    pub fn acquire_timeout(path: &Path, timeout: Duration) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let deadline = Instant::now() + timeout;
        let file = open_lock_file(path)?;
        loop {
            match try_lock(&file) {
                Ok(true) => {
                    if !same_opened_file(path, &file)? {
                        unlock(&file)?;
                        return Err(StoreError::storage(format!(
                            "Data root lock has been replaced: {}",
                            path.display()
                        )));
                    }
                    return Ok(Self { file });
                }
                Ok(false) => pause(deadline)?,
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for RootFileLock {
    fn drop(&mut self) {
        let _ = unlock(&self.file);
    }
}

fn pause(deadline: Instant) -> Result<(), StoreError> {
    if Instant::now() >= deadline {
        return Err(StoreError::LockBusy);
    }
    std::thread::sleep(Duration::from_millis(50));
    Ok(())
}

#[cfg(unix)]
fn open_lock_file(path: &Path) -> Result<File, StoreError> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o644)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| {
            StoreError::storage(format!(
                "Could not open the data root lock {}: {error}",
                path.display()
            ))
        })
}

#[cfg(windows)]
fn open_lock_file(path: &Path) -> Result<File, StoreError> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 0x00000001;
    const FILE_SHARE_WRITE: u32 = 0x00000002;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .open(path)
        .map_err(|error| {
            StoreError::storage(format!(
                "Could not open the data root lock {}: {error}",
                path.display()
            ))
        })
}

#[cfg(unix)]
fn try_lock(file: &File) -> Result<bool, StoreError> {
    use std::os::unix::io::AsRawFd;
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(code)
            if code == libc::EAGAIN
                || code == libc::EWOULDBLOCK
                || code == libc::EINTR
                || code == libc::EACCES =>
        {
            Ok(false)
        }
        _ => Err(StoreError::storage(format!(
            "Could not acquire the data root lock: {error}"
        ))),
    }
}

#[cfg(unix)]
fn unlock(file: &File) -> Result<(), StoreError> {
    use std::os::unix::io::AsRawFd;
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().into())
    }
}

#[cfg(windows)]
fn try_lock(file: &File) -> Result<bool, StoreError> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;
    let mut overlapped = unsafe { std::mem::zeroed::<OVERLAPPED>() };
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as _,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Ok(false)
    } else {
        Err(StoreError::storage(format!(
            "Could not acquire the data root lock: {error}"
        )))
    }
}

#[cfg(windows)]
fn unlock(file: &File) -> Result<(), StoreError> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
    use windows_sys::Win32::System::IO::OVERLAPPED;
    let mut overlapped = unsafe { std::mem::zeroed::<OVERLAPPED>() };
    let ok = unsafe { UnlockFileEx(file.as_raw_handle() as _, 0, 1, 0, &mut overlapped) };
    if ok != 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().into())
    }
}
