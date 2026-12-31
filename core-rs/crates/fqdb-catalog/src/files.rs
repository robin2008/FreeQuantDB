use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::json::{decode_object, sha256_hex, MAX_CATALOG};
use crate::manifest;
use crate::paths::checked;

pub const CHANGING: &str = "磁力目录正在更新，请稍后刷新。";

pub fn read_json(root: &Path, relative: &str) -> Result<Map<String, Value>> {
    let path = checked(root, relative)?;
    let bytes = read_bounded(&path)?;
    decode_object(&bytes)
}

fn read_bounded(path: &Path) -> Result<Vec<u8>> {
    use std::io::Read;
    let file = fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take((MAX_CATALOG + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_CATALOG {
        return fail("Catalog descriptor exceeds the supported size");
    }
    Ok(bytes)
}

pub fn optional_json(root: &Path, relative: &str) -> Result<Option<Map<String, Value>>> {
    match read_json(root, relative) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.is_missing() => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn records(root: &Path) -> Result<Map<String, Value>> {
    Ok(optional_json(root, ".state/catalog/sync.json")?
        .and_then(|value| value.get("files").and_then(Value::as_object).cloned())
        .unwrap_or_default())
}

pub fn raw_index(root: &Path, path: &str) -> Result<Map<String, Value>> {
    let raw = read_json(root, &format!("catalog/{path}"))?;
    let mut result = manifest::dataset(path, Some(&Value::Object(raw.clone())))?;
    for (key, value) in raw {
        if key != "labels" {
            result.insert(key, value);
        }
    }
    result.remove("labels");
    Ok(result)
}

pub fn package_file(root: &Path, path: &str) -> Result<Map<String, Value>> {
    let raw = read_json(root, &format!("catalog/{path}"))?;
    let mut result = Map::new();
    result.insert("magnet".into(), Value::Null);
    for (key, value) in raw.clone() {
        result.insert(key, value);
    }
    let parsed = manifest::parse_package(path, Some(&Value::Object(raw)), false, false)?;
    for (key, value) in parsed {
        result.insert(key, value);
    }
    Ok(result)
}

pub fn label_rows(
    root: &Path,
    rows: Vec<Map<String, Value>>,
    primary: Option<&str>,
) -> Result<Vec<Value>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let synced = records(root)?;
    let mut locals = Vec::new();
    let mut labels: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for row in &rows {
        let path = row.get("path").and_then(Value::as_str).unwrap_or("");
        let record = synced.get(path).and_then(Value::as_object);
        if let Some(seen) = record
            .and_then(|item| item.get("catalog_labels"))
            .and_then(Value::as_object)
        {
            let normalized = stored_labels(seen);
            if !normalized.is_empty() {
                labels.insert(path.to_string(), normalized);
            } else if primary.is_some_and(|source| {
                record
                    .and_then(|item| item.get("source"))
                    .and_then(Value::as_str)
                    == Some(source)
            }) {
                locals.push(row.clone());
            }
        } else if record.and_then(|item| item.get("source")).is_none()
            || primary.is_some_and(|source| {
                record
                    .and_then(|item| item.get("source"))
                    .and_then(Value::as_str)
                    == Some(source)
            })
        {
            locals.push(row.clone());
        }
    }
    if !locals.is_empty() {
        if let Some(defaults) = optional_json(root, "catalog/labels.json")? {
            let flat = manifest::normalize_labels(Some(&Value::Object(defaults)))?;
            for row in &locals {
                let scope = row.get("scope").and_then(Value::as_str).unwrap_or("");
                let path = row.get("path").and_then(Value::as_str).unwrap_or("");
                let mut translated = Map::new();
                for part in scope.split('/') {
                    if let Some(label) = flat.get(part) {
                        translated.insert(part.to_string(), json!(label));
                    }
                }
                if !translated.is_empty() {
                    labels.insert(path.to_string(), translated);
                }
            }
        }
    }
    let mut result = Vec::new();
    for row in rows {
        let path = row
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if let Some(translated) = labels.get(&path) {
            let mut view = row;
            view.insert("labels".into(), Value::Object(translated.clone()));
            result.push(Value::Object(view));
        } else {
            result.push(Value::Object(row));
        }
    }
    Ok(result)
}

fn stored_labels(seen: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for (key, value) in seen {
        if manifest::segment(key) {
            if let Some(label) = value.as_str().filter(|text| !text.trim().is_empty()) {
                out.insert(key.clone(), json!(label));
            }
        }
    }
    out
}

pub fn digest_path(root: &Path, relative: &str) -> Result<Option<String>> {
    let path = checked(root, relative)?;
    match read_bounded(&path) {
        Ok(bytes) => Ok(Some(sha256_hex(&bytes))),
        Err(error) if error.is_missing() => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn source_of(root: &Path, path: &str) -> Result<Value> {
    let synced = records(root)?;
    let Some(record) = synced.get(path).and_then(Value::as_object) else {
        return Ok(Value::Null);
    };
    let Some(source) = record.get("source").and_then(Value::as_str) else {
        return Ok(Value::Null);
    };
    let current = digest_path(root, &format!("catalog/{path}"))?;
    if current.as_deref() == record.get("digest").and_then(Value::as_str) {
        Ok(json!(source))
    } else {
        Ok(Value::Null)
    }
}

pub fn journal_present(root: &Path) -> bool {
    root.join(".state/catalog/transaction.json").exists()
}
