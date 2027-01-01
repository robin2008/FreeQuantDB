use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::json::MAX_CATALOG;
use base64::Engine;
use fqdb_store::{sync_parent, write_atomic, RootFileLock};
use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::json::decode_journal;
use crate::paths::checked;

pub struct CatalogLock {
    _lock: RootFileLock,
}

pub fn lock(root: &Path) -> Result<CatalogLock> {
    let path = checked(root, ".state/catalog/lock")?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let held = RootFileLock::acquire(&path)?;
    recover(root)?;
    Ok(CatalogLock { _lock: held })
}

pub fn recover(root: &Path) -> Result<()> {
    let journal = checked(root, ".state/catalog/transaction.json")?;
    if !journal.exists() {
        return Ok(());
    }
    let body = decode_journal(&fs::read(&journal)?)?;
    if let Some(Value::Object(files)) = body.get("files") {
        for (name, value) in files {
            let target = checked(root, &format!("catalog/{name}"))?;
            if value.is_null() {
                remove_file(&target)?;
            } else if let Some(text) = value.as_str() {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .map_err(crate::error::CatalogError::new)?;
                if bytes.len() > MAX_CATALOG {
                    return fail("Catalog descriptor exceeds the supported size");
                }
                if let Some(parent) = target.parent() {
                    fqdb_store::create_dir_all_durable(parent)?;
                }
                write_atomic(&target, &bytes, false)?;
            }
        }
    }
    if body.get("restore_sync").and_then(Value::as_bool) == Some(true) {
        let sync = checked(root, ".state/catalog/sync.json")?;
        match body.get("sync") {
            Some(Value::String(text)) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .map_err(crate::error::CatalogError::new)?;
                if bytes.len() > MAX_CATALOG * 16 {
                    return fail("Missing or oversized catalog journal");
                }
                write_atomic(&sync, &bytes, false)?;
            }
            _ => {
                remove_file(&sync)?;
            }
        }
    }
    fs::remove_file(&journal)?;
    sync_parent(&journal)?;
    Ok(())
}

pub fn apply(
    root: &Path,
    contents: &BTreeMap<String, Option<Vec<u8>>>,
    records: Option<&Map<String, Value>>,
) -> Result<()> {
    if contents.is_empty() && records.is_none() {
        return Ok(());
    }
    let state = checked(root, ".state/catalog")?;
    fs::create_dir_all(&state)?;
    let journal_path = state.join("transaction.json");
    if journal_path.exists() {
        return fail("Catalog journal requires recovery");
    }
    let mut files = Map::new();
    for name in contents.keys() {
        let target = checked(root, &format!("catalog/{name}"))?;
        if target.exists() {
            let bytes = read_bounded(&target, MAX_CATALOG)?;
            files.insert(
                name.clone(),
                json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
            );
        } else {
            files.insert(name.clone(), Value::Null);
        }
    }
    let sync_path = state.join("sync.json");
    let sync_backup = if records.is_some() && sync_path.exists() {
        Some(
            base64::engine::general_purpose::STANDARD
                .encode(read_bounded(&sync_path, MAX_CATALOG * 16)?),
        )
    } else {
        None
    };
    let journal = json!({
        "files": files,
        "restore_sync": records.is_some(),
        "sync": sync_backup,
    });
    write_atomic(&journal_path, &serde_json::to_vec(&journal)?, true)?;
    let commit = (|| {
        for (name, bytes) in contents {
            let target = checked(root, &format!("catalog/{name}"))?;
            match bytes {
                Some(payload) => {
                    if let Some(parent) = target.parent() {
                        fqdb_store::create_dir_all_durable(parent)?;
                    }
                    write_atomic(&target, payload, false)?;
                }
                None => {
                    remove_file(&target)?;
                }
            }
        }
        if let Some(records) = records {
            write_atomic(
                &sync_path,
                &serde_json::to_vec(&json!({"files": records}))?,
                false,
            )?;
        }
        fs::remove_file(&journal_path)?;
        sync_parent(&journal_path)?;
        Ok(())
    })();
    if commit.is_err() {
        recover(root)?;
    }
    commit
}

fn read_bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    let file = fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take((limit + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return fail("Catalog descriptor exceeds the supported size");
    }
    Ok(bytes)
}

fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => fqdb_store::sync_parent(path).map_err(Into::into),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn interrupted_catalog_write_recovers_previous_files() {
        let root = tempfile::tempdir().unwrap();
        let catalog = root.path().join("catalog/demo");
        fs::create_dir_all(&catalog).unwrap();
        fs::write(catalog.join("index.json"), br#"{"schema_version":6}"#).unwrap();
        let state = root.path().join(".state/catalog");
        fs::create_dir_all(&state).unwrap();
        let journal = json!({
            "files": {
                "demo/index.json": base64::engine::general_purpose::STANDARD.encode(br#"{"schema_version":6}"#),
                "demo/2005/2005.parquet.json": null
            },
            "restore_sync": true,
            "sync": base64::engine::general_purpose::STANDARD.encode(br#"{"files":{}}"#)
        });
        fs::write(
            state.join("transaction.json"),
            serde_json::to_vec(&journal).unwrap(),
        )
        .unwrap();
        fs::write(catalog.join("index.json"), br#"{"schema_version":0}"#).unwrap();
        fs::create_dir_all(catalog.join("2005")).unwrap();
        fs::write(catalog.join("2005/2005.parquet.json"), b"partial").unwrap();
        fs::write(state.join("sync.json"), br#"{"files":{"partial":true}}"#).unwrap();

        recover(root.path()).unwrap();

        assert_eq!(
            fs::read(catalog.join("index.json")).unwrap(),
            br#"{"schema_version":6}"#
        );
        assert!(!catalog.join("2005/2005.parquet.json").exists());
        assert_eq!(
            fs::read(state.join("sync.json")).unwrap(),
            br#"{"files":{}}"#
        );
        assert!(!state.join("transaction.json").exists());
    }

    #[test]
    fn successful_apply_leaves_no_journal_and_replaces_the_descriptor() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir_all(root.path().join("catalog/demo")).unwrap();
        fs::write(
            root.path().join("catalog/demo/index.json"),
            br#"{"schema_version":6,"name":"old"}"#,
        )
        .unwrap();
        let mut changes = BTreeMap::new();
        changes.insert(
            "demo/index.json".into(),
            Some(br#"{"schema_version":6,"name":"new"}"#.to_vec()),
        );
        apply(root.path(), &changes, None).unwrap();
        assert_eq!(
            fs::read(root.path().join("catalog/demo/index.json")).unwrap(),
            br#"{"schema_version":6,"name":"new"}"#
        );
        assert!(!root.path().join(".state/catalog/transaction.json").exists());
    }
}
