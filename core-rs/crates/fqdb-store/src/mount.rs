use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::error::StoreError;

pub fn check_configured(root: &Path) -> Result<(), StoreError> {
    if !cfg!(target_os = "linux") {
        return Ok(());
    }
    let configured = match fs::read_to_string("/etc/fstab") {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if let Some(expected) = configured_mount(root, &configured) {
        if expected.parent().is_some() {
            let mounts = fs::read_to_string("/proc/self/mountinfo")?;
            check_active(&expected, &mounts)?;
        }
    }
    Ok(())
}

pub fn identity(root: &Path, device: u64) -> Result<Value, StoreError> {
    if !cfg!(target_os = "linux") {
        return Ok(Value::Null);
    }
    let major = ((device >> 8) & 0xfff) | ((device >> 32) & 0xfffff000);
    let minor = (device & 255) | ((device >> 12) & 0xffffff00);
    let id = format!("{major}:{minor}");
    let mounts = fs::read_to_string("/proc/self/mountinfo")?;
    let mut best: Option<PathBuf> = None;
    let mut selected = None;
    for line in mounts.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<&str> = left.splitn(6, ' ').collect();
        if fields.len() < 6 || fields[2] != id {
            continue;
        }
        let mount = PathBuf::from(decoded(fields[4]));
        if root.starts_with(&mount)
            && best
                .as_ref()
                .map(|current| mount.components().count() > current.components().count())
                .unwrap_or(true)
        {
            best = Some(mount.clone());
            selected = Some(json!({
                "location": mount.to_string_lossy(),
                "root": decoded(fields[3]),
                "filesystem": right.split(' ').next().unwrap_or(""),
            }));
        }
    }
    selected.ok_or_else(|| {
        StoreError::storage(format!(
            "Cannot identify mounted storage for {}",
            root.display()
        ))
    })
}

fn configured_mount(root: &Path, lines: &str) -> Option<PathBuf> {
    let mut expected = None;
    for line in lines.lines() {
        let body = line.split('#').next().unwrap_or("").trim();
        let fields: Vec<&str> = body.split_whitespace().collect();
        if fields.len() < 4 || !fields[1].starts_with('/') {
            continue;
        }
        let mount = PathBuf::from(decoded(fields[1]));
        if root.starts_with(&mount)
            && expected
                .as_ref()
                .map(|current: &PathBuf| mount.components().count() > current.components().count())
                .unwrap_or(true)
        {
            expected = Some(mount);
        }
    }
    expected
}

fn check_active(expected: &Path, lines: &str) -> Result<(), StoreError> {
    for line in lines.lines() {
        let fields: Vec<&str> = line.splitn(6, ' ').collect();
        if fields.len() >= 6 && expected == Path::new(&decoded(fields[4])) {
            return Ok(());
        }
    }
    Err(StoreError::storage(format!(
        "the configured mount {} is not mounted",
        expected.display()
    )))
}

fn decoded(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len() {
            let octal = &value[index + 1..index + 4];
            if octal.chars().all(|ch| ('0'..='7').contains(&ch)) {
                if let Ok(code) = u8::from_str_radix(octal, 8) {
                    out.push(code as char);
                    index += 4;
                    continue;
                }
            }
        }
        out.push(bytes[index] as char);
        index += 1;
    }
    out
}
