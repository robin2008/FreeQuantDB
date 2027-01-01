use std::fs;
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::files::{self, CHANGING};
use crate::inspect::inspect_package;
use crate::manifest;
use crate::paths::checked;
use crate::transaction;

pub fn scan(args: &Map<String, Value>) -> Result<Value> {
    let root = Path::new(args.get("root").and_then(Value::as_str).unwrap_or(""));
    let readonly = args
        .get("readonly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !readonly {
        if args.get("_locked").and_then(Value::as_bool) == Some(true) {
            return scan_inner(root, args);
        }
        let _lock = transaction::lock(root)?;
        return scan_inner(root, args);
    }
    let before = catalog_stamp(root)?;
    let value = scan_inner(root, args)?;
    if catalog_stamp(root)? != before {
        return fail(CHANGING);
    }
    Ok(value)
}

fn scan_inner(root: &Path, args: &Map<String, Value>) -> Result<Value> {
    let path = args.get("path").and_then(Value::as_str);
    let scope = if let Some(path) = path {
        Some(manifest::scope_of_package(path)?)
    } else {
        args.get("scope")
            .and_then(Value::as_str)
            .map(|scope| manifest::validate_scope(Some(&json!(scope))))
            .transpose()?
    };
    let file_stat = args
        .get("include_file_stat")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let deep = args.get("deep").and_then(Value::as_bool).unwrap_or(false);
    let readonly = args
        .get("readonly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut indexes = Vec::new();
    let mut packages = Vec::new();
    if let Some(path) = path {
        packages.push(path.to_string());
    } else {
        discover(root, scope.as_deref(), &mut indexes, &mut packages)?;
    }
    if let Some(scope) = &scope {
        indexes = vec![format!("{scope}/index.json")];
    }
    indexes.sort();
    packages.sort();
    let mut issues = Vec::new();
    let mut rows = Vec::new();
    for name in &indexes {
        if name == "index.json" {
            continue;
        }
        match files::raw_index(root, name) {
            Ok(row) => rows.push(row),
            Err(error) => issues.push(issue(name, "dataset_descriptor", &error)),
        }
    }
    let datasets = files::label_rows(root, rows, args.get("primary").and_then(Value::as_str))?;
    let mut groups: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for name in &packages {
        match manifest::scope_of_package(name) {
            Ok(owner) => groups.entry(owner).or_default().push(name.clone()),
            Err(error) => issues.push(issue(name, "package_descriptor", &error)),
        }
    }
    let mut inspected = Vec::new();
    for dataset in &datasets {
        let scope = dataset.get("scope").and_then(Value::as_str).unwrap_or("");
        for name in groups.get(scope).cloned().unwrap_or_default() {
            match files::package_file(root, &name) {
                Ok(descriptor) => {
                    let dataset_map = dataset.as_object().cloned().unwrap_or_default();
                    match inspect_package(
                        root,
                        &dataset_map,
                        &descriptor,
                        file_stat,
                        deep,
                        readonly,
                    ) {
                        Ok(row) => {
                            if let Some(Value::Array(found)) = row.get("issues") {
                                issues.extend(found.iter().cloned());
                            }
                            inspected.push(Value::Object(row));
                        }
                        Err(error) => issues.push(issue(&name, "package_descriptor", &error)),
                    }
                }
                Err(error) => issues.push(issue(&name, "package_descriptor", &error)),
            }
        }
    }
    Ok(json!({
        "datasets": datasets,
        "packages": inspected,
        "issues": issues,
        "errors": issues,
    }))
}

pub fn discover(
    root: &Path,
    scope: Option<&str>,
    indexes: &mut Vec<String>,
    packages: &mut Vec<String>,
) -> Result<()> {
    let catalog = checked(root, "catalog")?;
    let start = if let Some(scope) = scope {
        checked(&catalog, scope)?
    } else {
        catalog.clone()
    };
    let mut pending = vec![start];
    while let Some(dir) = pending.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let meta = fs::symlink_metadata(&path)?;
            let relative = path
                .strip_prefix(&catalog)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if meta.is_dir() {
                pending.push(path);
            }
            if name == "index.json" {
                indexes.push(relative);
            } else if name.ends_with(".parquet.json") && package_owned_by(root, scope, &relative) {
                packages.push(relative);
            }
        }
    }
    Ok(())
}

fn package_owned_by(root: &Path, scope: Option<&str>, relative: &str) -> bool {
    let Ok(owner) = manifest::scope_of_package(relative) else {
        return true;
    };
    let Some(scope) = scope else {
        return true;
    };
    if owner != scope {
        return false;
    }
    let tail = relative
        .strip_prefix(&format!("{scope}/"))
        .unwrap_or(relative);
    let mut prefix = scope.to_string();
    for part in tail
        .split('/')
        .rev()
        .skip(1)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        prefix.push('/');
        prefix.push_str(part);
        if root
            .join("catalog")
            .join(&prefix)
            .join("index.json")
            .is_file()
        {
            return false;
        }
    }
    true
}

fn issue(path: &str, kind: &str, message: impl std::fmt::Display) -> Value {
    let message = message.to_string();
    json!({"path": path, "kind": kind, "error": message, "message": message})
}

pub fn read_stable(root: &Path, read: impl FnOnce() -> Result<Value>) -> Result<Value> {
    let before = catalog_stamp(root)?;
    let value = read()?;
    if catalog_stamp(root)? != before {
        return fail(CHANGING);
    }
    Ok(json!({"value": value}))
}

fn catalog_stamp(root: &Path) -> Result<Option<(u64, i64)>> {
    if files::journal_present(root) {
        return fail(CHANGING);
    }
    let state = root.join(".state/catalog");
    match fs::symlink_metadata(&state) {
        Ok(meta) => {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|duration| duration.as_nanos() as i64)
                .unwrap_or(0);
            Ok(Some((meta.len(), mtime)))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
