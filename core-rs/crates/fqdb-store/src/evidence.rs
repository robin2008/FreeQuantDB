use std::fs;
use std::path::{Path, PathBuf};

use crate::error::StoreError;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileStamp {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

pub fn checked(root: &Path, relative: &str) -> Result<PathBuf, StoreError> {
    if relative.is_empty() || relative.contains('\\') || relative.contains(':') {
        return Err(StoreError::invalid("无效的本地文件路径。"));
    }
    let mut path = root.to_path_buf();
    for part in relative.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(StoreError::invalid("无效的本地文件路径。"));
        }
        path = path.join(part);
        if is_link_or_reparse(&path)? {
            return Err(StoreError::invalid("不能删除链接或重解析点中的本地文件。"));
        }
    }
    Ok(path)
}

pub fn stamp(path: &Path) -> Result<Option<FileStamp>, StoreError> {
    match metadata_nofollow(path) {
        Ok(meta) => {
            if !meta.is_regular {
                return Err(StoreError::invalid("本地删除只支持普通文件。"));
            }
            Ok(Some(meta.stamp))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub fn directory_identity(path: &Path) -> Result<(u64, u64), StoreError> {
    let meta = metadata_nofollow(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            StoreError::storage(error)
        } else {
            StoreError::from(error)
        }
    })?;
    if !meta.is_directory {
        return Err(StoreError::storage(format!(
            "Expected data directory: {}",
            path.display()
        )));
    }
    Ok((meta.stamp.dev, meta.stamp.ino))
}

pub fn is_directory_nofollow(path: &Path) -> Result<bool, StoreError> {
    match metadata_nofollow(path) {
        Ok(meta) => Ok(meta.is_directory && !meta.is_reparse),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub fn exists_nofollow(path: &Path) -> bool {
    metadata_nofollow(path).is_ok()
}

struct Meta {
    stamp: FileStamp,
    is_regular: bool,
    is_directory: bool,
    is_reparse: bool,
}

fn is_link_or_reparse(path: &Path) -> Result<bool, StoreError> {
    match metadata_nofollow(path) {
        Ok(meta) => Ok(meta.is_reparse),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(unix)]
fn metadata_nofollow(path: &Path) -> std::io::Result<Meta> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path)?;
    let mode = meta.mode();
    let file_type = mode & 0o170000;
    Ok(Meta {
        stamp: FileStamp {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime_ns: meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
            ctime_ns: meta.ctime() * 1_000_000_000 + meta.ctime_nsec(),
        },
        is_regular: file_type == 0o100000,
        is_directory: file_type == 0o040000,
        is_reparse: meta.file_type().is_symlink(),
    })
}

#[cfg(windows)]
fn metadata_nofollow(path: &Path) -> std::io::Result<Meta> {
    windows_meta(path)
}

#[cfg(windows)]
fn windows_meta(path: &Path) -> std::io::Result<Meta> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        OPEN_EXISTING,
    };

    const FILETIME_UNIX_EPOCH: u64 = 116_444_736_000_000_000;
    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }
    let mut info = unsafe { std::mem::zeroed::<BY_HANDLE_FILE_INFORMATION>() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    unsafe { CloseHandle(handle) };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let attributes = info.dwFileAttributes;
    let reparse = attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0;
    let directory = attributes & FILE_ATTRIBUTE_DIRECTORY != 0;
    let index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    let size = ((info.nFileSizeHigh as u64) << 32) | info.nFileSizeLow as u64;
    Ok(Meta {
        stamp: FileStamp {
            dev: info.dwVolumeSerialNumber as u64,
            ino: index,
            size,
            mtime_ns: filetime_nanos(info.ftLastWriteTime, FILETIME_UNIX_EPOCH),
            ctime_ns: filetime_nanos(info.ftCreationTime, FILETIME_UNIX_EPOCH),
        },
        is_regular: !directory && !reparse,
        is_directory: directory && !reparse,
        is_reparse: reparse,
    })
}

#[cfg(windows)]
fn filetime_nanos(time: windows_sys::Win32::Foundation::FILETIME, epoch: u64) -> i64 {
    let ticks = ((time.dwHighDateTime as u64) << 32) | time.dwLowDateTime as u64;
    ticks.saturating_sub(epoch) as i64 * 100
}

pub fn same_opened_file(path: &Path, file: &fs::File) -> Result<bool, StoreError> {
    let path_meta = match metadata_nofollow(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if !path_meta.is_regular {
        return Ok(false);
    }
    let opened = same_file::Handle::from_file(file.try_clone()?)?;
    let current = same_file::Handle::from_path(path)?;
    Ok(opened == current)
}
