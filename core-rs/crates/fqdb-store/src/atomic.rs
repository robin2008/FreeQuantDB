use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::error::StoreError;

pub fn write_atomic(path: &Path, bytes: &[u8], immutable: bool) -> Result<(), StoreError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = tempfile_in(path)?;
    let write_result: std::io::Result<()> = (|| {
        let mut file = OpenOptions::new().write(true).open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        if immutable {
            fs::hard_link(&temporary, path)?;
        } else {
            fs::rename(&temporary, path)?;
        }
        if let Some(parent) = path.parent() {
            sync_directory(parent)?;
        }
        Ok(())
    })();
    let _ = fs::remove_file(&temporary);
    match write_result {
        Ok(()) => Ok(()),
        Err(error) if immutable && error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        fs::File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

pub fn sync_parent(path: &Path) -> Result<(), StoreError> {
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

fn tempfile_in(path: &Path) -> Result<std::path::PathBuf, StoreError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    for attempt in 0..32 {
        let candidate = parent.join(format!(
            ".fqdb-write-{}-{}-{}",
            std::process::id(),
            attempt,
            now_nanos()
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(_) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(StoreError::storage(
        "Could not create a temporary write file",
    ))
}

fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0)
}

pub fn create_immutable(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_atomic(path, bytes, true)
}
