//! Catalog v6 validation, multi-source sync, local scan, and SQLite adoption.

mod adopt;
mod edits;
mod error;
mod files;
mod inspect;
mod json;
mod location;
mod magnet;
mod manifest;
mod paths;
mod scan;
mod sync;
mod transaction;

use std::path::Path;

use serde_json::{json, Map, Value};

pub use error::CatalogError;

pub fn handle(operation: &str, args: &Value) -> Option<Result<Value, CatalogError>> {
    let args = args.as_object().cloned().unwrap_or_default();
    let result = match operation {
        "manifest.scope" => {
            manifest::validate_scope(args.get("scope")).map(|scope| json!({"scope": scope}))
        }
        "manifest.path" => {
            let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
            let period = args.get("period").and_then(Value::as_str).unwrap_or("");
            manifest::package_path(scope, period).map(Value::String)
        }
        "manifest.bounds" => manifest::bounds(args.get("period")).and_then(|period| {
            if args.get("kind").and_then(Value::as_str) != Some(period.kind) {
                return Err(CatalogError::new("Invalid market package period"));
            }
            Ok(json!([period.start.to_string(), period.end.to_string()]))
        }),
        "manifest.identity" => {
            manifest::identity_tuple(args.get("path").and_then(Value::as_str).unwrap_or(""))
        }
        "manifest.labels" => {
            manifest::normalize_labels(args.get("payload")).map(|labels| json!(labels))
        }
        "manifest.dataset" => manifest::dataset(
            args.get("path").and_then(Value::as_str).unwrap_or(""),
            args.get("payload"),
        )
        .map(Value::Object),
        "manifest.packages" => Ok(Value::Array(package_decisions(&args))),
        "manifest.root" => manifest::root(args.get("payload")).map(|_| json!(true)),
        "manifest.rollup" => manifest::rollup(
            args.get("period").and_then(Value::as_str).unwrap_or(""),
            args.get("recipe"),
        )
        .map(|_| json!(true)),
        "torrent.parse_magnet" => magnet::parse(args.get("uri"))
            .map(|(normalized, identity)| json!({"normalized": normalized, "identity": identity})),
        "catalog.location" => {
            location::root(args.get("source").and_then(Value::as_str).unwrap_or(""))
                .map(Value::String)
        }
        "catalog.scan_files" => scan::scan(&args).map(|value| json!({"value": value})),
        "catalog.read_index" => read_index(&args),
        "catalog.read_indexes" => read_indexes(&args),
        "catalog.read_range" => read_range(&args),
        "catalog.read_package" => read_package(&args),
        "catalog.read_source" => read_source(&args),
        "catalog.read_scope" => read_scope(&args),
        "catalog.component_record" => read_component(&args),
        "catalog.test_mirror" => sync::test_mirror(&args),
        "catalog.sync_mirror" => sync::sync_mirror(&args),
        "catalog.refresh" => refresh(&args),
        "catalog.write_index" => edits::write_index(&args),
        "catalog.write_package" => edits::write_package(&args),
        "catalog.write_publication" => edits::write_publication(&args),
        "catalog.import_files" => edits::import_files(&args),
        "catalog.days" | "catalog.entries" | "catalog.range" | "catalog.resolve"
        | "catalog.rows" | "catalog.schema" => {
            Err(CatalogError::new("Invalid management operation"))
        }
        "storage.task_list" => Ok(json!([])),
        "network.read_public_config" => read_public_config(&args),
        "inventory.active" => inventory_active(&args),
        "file.digest_batch" => {
            let root = Path::new(args.get("root").and_then(Value::as_str).unwrap_or(""));
            let paths = args
                .get("paths")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            adopt::digest_batch(root, &paths)
        }
        "package.verify_hashes" => {
            let root = Path::new(args.get("root").and_then(Value::as_str).unwrap_or(""));
            let descriptors = args
                .get("descriptors")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            adopt::verify_hashes(root, &descriptors)
        }
        "package.adopt_batch" => adopt::adopt_all(Path::new(
            args.get("root").and_then(Value::as_str).unwrap_or(""),
        )),
        _ => return None,
    };
    Some(result)
}

fn package_decisions(args: &Map<String, Value>) -> Vec<Value> {
    args.get("items")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| {
                    let path = item.get("path").and_then(Value::as_str).unwrap_or("");
                    let strict = item.get("strict").and_then(Value::as_bool).unwrap_or(true);
                    let required = item
                        .get("required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    match manifest::parse_package(path, item.get("payload"), strict, required) {
                        Ok(result) => json!({"result": result}),
                        Err(error) => json!({"error": error.to_string()}),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn root_of(args: &Map<String, Value>) -> &Path {
    Path::new(args.get("root").and_then(Value::as_str).unwrap_or(""))
}

fn read_index(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
    scan::read_stable(root, || {
        let path = format!(
            "{}/index.json",
            manifest::validate_scope(Some(&json!(scope)))?
        );
        let row = match files::raw_index(root, &path) {
            Ok(row) => row,
            Err(error) if error.is_missing() => return Ok(Value::Null),
            Err(error) => return Err(error),
        };
        let labeled =
            files::label_rows(root, vec![row], args.get("primary").and_then(Value::as_str))?;
        Ok(labeled.into_iter().next().unwrap_or(Value::Null))
    })
}

fn read_indexes(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    scan::read_stable(root, || {
        let mut indexes = Vec::new();
        let mut packages = Vec::new();
        scan::discover(root, None, &mut indexes, &mut packages)?;
        indexes.sort();
        let mut rows = Vec::new();
        for name in indexes {
            if name == "index.json" {
                continue;
            }
            if let Ok(row) = files::raw_index(root, &name) {
                rows.push(row);
            }
        }
        Ok(Value::Array(files::label_rows(
            root,
            rows,
            args.get("primary").and_then(Value::as_str),
        )?))
    })
}

fn read_package(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let path = args.get("path").and_then(Value::as_str).unwrap_or("");
    scan::read_stable(root, || {
        let scope = manifest::scope_of_package(path)?;
        files::raw_index(root, &format!("{scope}/index.json"))
            .map_err(|_| CatalogError::new(format!("No visible catalog package: {path}")))?;
        Ok(Value::Object(files::package_file(root, path)?))
    })
}

fn read_source(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
    scan::read_stable(root, || {
        files::source_of(root, &format!("{scope}/index.json"))
    })
}

fn read_scope(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let value = read_index(args)?;
    if value.get("value").is_some_and(Value::is_null) {
        let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
        return Err(CatalogError::new(format!("数据集目录中没有 {scope}")));
    }
    Ok(value)
}

fn read_component(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let path = args.get("path").and_then(Value::as_str).unwrap_or("");
    scan::read_stable(root, || {
        Ok(files::records(root)?
            .get(path)
            .cloned()
            .unwrap_or(Value::Null))
    })
}

fn read_range(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
    scan::read_stable(root, || {
        let index = match files::raw_index(root, &format!("{scope}/index.json")) {
            Ok(row) => {
                files::label_rows(root, vec![row], args.get("primary").and_then(Value::as_str))?
                    .into_iter()
                    .next()
            }
            Err(error) if error.is_missing() => None,
            Err(error) => return Err(error),
        };
        let mut packages = Vec::new();
        let provided = index
            .as_ref()
            .and_then(|row| row.get("provided_range"))
            .and_then(Value::as_object)
            .is_some_and(|range| !range.is_empty());
        let mut latest = index.as_ref().and_then(declared_latest);
        if index.is_some() {
            let mut indexes = Vec::new();
            let mut paths = Vec::new();
            scan::discover(root, Some(scope), &mut indexes, &mut paths)?;
            paths.sort();
            let start = args.get("start").and_then(Value::as_str);
            let end = args.get("end").and_then(Value::as_str);
            let target = match (start, end) {
                (Some(start), Some(end)) => Some(if start >= end { start } else { end }),
                (Some(start), None) => Some(start),
                (None, Some(end)) => Some(end),
                (None, None) => None,
            };
            let mut selected = Vec::new();
            let mut outside = Vec::new();
            for path in paths {
                if filename_overlaps(&path, start, end) {
                    selected.push(path);
                } else if !provided
                    && target.is_some_and(|limit| latest.as_deref().unwrap_or("") < limit)
                {
                    if let Some(period_end) = filename_period_end(&path) {
                        outside.push((period_end, path));
                    }
                }
            }
            outside.sort_by(|left, right| right.cmp(left));
            for path in selected {
                match files::package_file(root, &path) {
                    Ok(row) => {
                        latest = max_latest(latest, &row);
                        if period_overlaps(&row, start, end) {
                            packages.push(Value::Object(row));
                        }
                    }
                    Err(error) if error.is_missing() => {}
                    Err(error) => return Err(error),
                }
            }
            for (period_end, path) in outside {
                if latest.as_deref().unwrap_or("") >= target.unwrap_or("")
                    || latest.as_deref().unwrap_or("") >= period_end.as_str()
                {
                    break;
                }
                match files::package_file(root, &path) {
                    Ok(row) => latest = max_latest(latest, &row),
                    Err(error) if error.is_missing() => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(json!([index, packages, latest]))
    })
}

fn refresh(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let root = root_of(args);
    let settings = fqdb_store::read_settings(&root.join(".state/config.json")).unwrap_or(json!({}));
    let sources = settings
        .get("sources")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let requested = args
        .get("source")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    let source = requested
        .map(str::to_string)
        .or_else(|| sources.first().and_then(Value::as_str).map(str::to_string))
        .unwrap_or_else(location::default_source);
    let default_source = args
        .get("default_source")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .unwrap_or_else(location::default_source);
    let canonical = location::root(&source)?;
    let mut sync_args = args.clone();
    sync_args.insert("source".into(), json!(canonical));
    sync_args.insert(
        "default_source".into(),
        json!(location::root(&default_source)?),
    );
    sync_args.insert("base".into(), json!(canonical));
    let result = sync::sync_mirror(&sync_args)?;
    adopt::adopt_all(root).map_err(|error| {
        CatalogError::new(format!(
            "Catalog synchronization committed, but local adoption failed: {error}"
        ))
    })?;
    Ok(result)
}

fn declared_latest(index: &Value) -> Option<String> {
    if let Some(end) = index
        .get("provided_range")
        .and_then(|range| range.get("end_date"))
        .and_then(Value::as_str)
    {
        return Some(end.to_string());
    }
    index
        .get("period_states")
        .and_then(Value::as_object)
        .and_then(|states| {
            states
                .keys()
                .filter_map(|key| manifest::bounds_str(key).ok())
                .map(|period| period.end.to_string())
                .max()
        })
}

fn filename_period_end(path: &str) -> Option<String> {
    let name = path.rsplit('/').next()?;
    let period = name.strip_suffix(".parquet.json")?;
    manifest::bounds_str(period)
        .ok()
        .map(|bounds| bounds.end.to_string())
}

fn max_latest(latest: Option<String>, row: &Map<String, Value>) -> Option<String> {
    let Some(days) = row.get("daily_rows").and_then(Value::as_object) else {
        return latest;
    };
    let Some(day) = days.keys().max() else {
        return latest;
    };
    Some(match latest {
        Some(current) if current.as_str() >= day.as_str() => current,
        _ => day.clone(),
    })
}

fn filename_overlaps(path: &str, start: Option<&str>, end: Option<&str>) -> bool {
    let Some(name) = path.rsplit('/').next() else {
        return true;
    };
    let Some(period) = name.strip_suffix(".parquet.json") else {
        return true;
    };
    let Ok(bounds) = manifest::bounds_str(period) else {
        return true;
    };
    if let Some(start) = start {
        if bounds.end.to_string().as_str() < start {
            return false;
        }
    }
    if let Some(end) = end {
        if bounds.start.to_string().as_str() > end {
            return false;
        }
    }
    true
}

fn period_overlaps(row: &Map<String, Value>, start: Option<&str>, end: Option<&str>) -> bool {
    let period = row.get("period").and_then(Value::as_str).unwrap_or("");
    let Ok(bounds) = manifest::bounds_str(period) else {
        return false;
    };
    if let Some(start) = start {
        if bounds.end.to_string().as_str() < start {
            return false;
        }
    }
    if let Some(end) = end {
        if bounds.start.to_string().as_str() > end {
            return false;
        }
    }
    true
}

pub fn save_source(root: &Path, body: &Value) -> Result<Value, CatalogError> {
    let path = root.join(".state/config.json");
    let _lock = fqdb_store::RootFileLock::acquire(&root.join(".state/config.json.lock"))?;
    let mut settings = fqdb_store::read_settings(&path).unwrap_or(json!({}));
    let mut sources: Vec<String> = settings
        .get("sources")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if sources.is_empty() {
        sources.push(location::default_source());
    }
    let source = body
        .get("source")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| CatalogError::new("A catalog source address is required"))?
        .to_string();
    if let Some(previous) = body.get("previous").and_then(Value::as_str) {
        let Some(index) = sources.iter().position(|item| item == previous) else {
            return Err(CatalogError::new("The catalog source no longer exists"));
        };
        sources[index] = source.clone();
    } else if !sources.iter().any(|item| item == &source) {
        sources.push(source.clone());
    }
    if body.get("make_default").and_then(Value::as_bool) == Some(true) {
        if let Some(index) = sources.iter().position(|item| item == &source) {
            let item = sources.remove(index);
            sources.insert(0, item);
        }
    }
    settings["sources"] = json!(sources);
    fqdb_store::write_settings(&path, &json!({"sources": sources}))?;
    Ok(json!({"sources": sources}))
}

pub fn adopt_root(root: &Path) -> Result<Value, CatalogError> {
    adopt::adopt_all(root)
}

pub fn adopt_root_until(
    root: &Path,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<Value, CatalogError> {
    adopt::adopt_all_until(root, Some(stop))
}

fn read_public_config(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let directory = Path::new(args.get("directory").and_then(Value::as_str).unwrap_or(""));
    let path = if directory.file_name().and_then(|name| name.to_str()) == Some(".state") {
        directory
            .parent()
            .unwrap_or(directory)
            .join("catalog/easytier.json")
    } else {
        directory.join("easytier.json")
    };
    let fallback = Some(path.clone());
    let bytes = std::fs::read(&path).or_else(|_| {
        fallback
            .as_ref()
            .map(std::fs::read)
            .unwrap_or_else(|| Err(std::io::Error::from(std::io::ErrorKind::NotFound)))
    })?;
    let value: Value = serde_json::from_slice(&bytes).map_err(CatalogError::new)?;
    Ok(value)
}

fn inventory_active(args: &Map<String, Value>) -> Result<Value, CatalogError> {
    let path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let connection = rusqlite::Connection::open(path).map_err(CatalogError::new)?;
    let mut statement = connection
        .prepare(
            "SELECT scope, day, hash, verified_at, mtime_ns, size FROM active ORDER BY scope, day",
        )
        .map_err(CatalogError::new)?;
    let rows = statement
        .query_map([], |row| {
            Ok(json!({
                "scope": row.get::<_, String>(0)?,
                "day": row.get::<_, String>(1)?,
                "hash": row.get::<_, String>(2)?,
                "verified_at": row.get::<_, Option<String>>(3)?,
                "mtime_ns": row.get::<_, Option<i64>>(4)?,
                "size": row.get::<_, Option<i64>>(5)?,
            }))
        })
        .map_err(CatalogError::new)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(CatalogError::new)?);
    }
    Ok(Value::Array(out))
}
