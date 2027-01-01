use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::error::{fail, Result};

pub fn checked(root: &Path, relative: &str) -> Result<PathBuf> {
    if relative.is_empty()
        || relative.starts_with('/')
        || relative.contains('\\')
        || relative
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return fail(format!("Invalid catalog path {relative}"));
    }
    let mut path = root.to_path_buf();
    for part in relative.split('/') {
        path.push(part);
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if meta.file_type().is_symlink() {
                return fail(format!("Catalog path follows a symbolic link: {relative}"));
            }
        }
    }
    let normalized = normalize(&path);
    let root_norm = normalize(root);
    if !normalized.starts_with(&root_norm) {
        return fail(format!("Catalog path escapes the data root: {relative}"));
    }
    Ok(path)
}

pub fn readable(root: &Path, relative: &str) -> Result<PathBuf> {
    let path = checked(root, relative)?;
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_file() {
        return Err(std::io::Error::new(std::io::ErrorKind::NotFound, relative).into());
    }
    Ok(path)
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub fn stamp_file(path: &Path) -> Option<(u64, i64)> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    let mtime = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos() as i64)
        .unwrap_or(0);
    Some((meta.len(), mtime))
}
