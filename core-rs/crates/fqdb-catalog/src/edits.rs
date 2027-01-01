use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::files;
use crate::json::{decode_object, MAX_CATALOG};
use crate::manifest;
use crate::paths::checked;
use crate::scan;
use crate::transaction;

pub fn write_index(args: &Map<String, Value>) -> Result<Value> {
    edit(args, |root| {
        let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
        let index = args.get("index").cloned().unwrap_or(Value::Null);
        write_documents(
            root,
            &BTreeMap::from([(format!("{scope}/index.json"), index)]),
        )?;
        Ok(json!({"done": true}))
    })
}

pub fn write_package(args: &Map<String, Value>) -> Result<Value> {
    edit(args, |root| {
        let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
        let period = args.get("period").and_then(Value::as_str).unwrap_or("");
        let package = args.get("package").cloned().unwrap_or(Value::Null);
        if !checked(root, &format!("catalog/{scope}/index.json"))?.is_file() {
            return fail("A dataset index is required before writing its package");
        }
        let path = manifest::package_path(scope, period)?;
        write_documents(root, &BTreeMap::from([(path, package)]))?;
        Ok(json!({"done": true}))
    })
}

pub fn write_publication(args: &Map<String, Value>) -> Result<Value> {
    edit(args, |root| {
        let scope = args.get("scope").and_then(Value::as_str).unwrap_or("");
        let period = args.get("period").and_then(Value::as_str).unwrap_or("");
        let proposal = args.get("index").cloned().unwrap_or(json!({}));
        let package = args.get("package").cloned().unwrap_or(Value::Null);
        let index_path = format!("{scope}/index.json");
        let previous = match files::raw_index(root, &index_path) {
            Ok(value) => value,
            Err(error) if error.is_missing() => Map::new(),
            Err(error) => return Err(error),
        };
        let mut merged = Map::new();
        merged.insert("name".into(), json!(scope));
        for key in ["name", "kind", "period_states", "provided_range"] {
            if let Some(value) = previous.get(key) {
                merged.insert(key.to_string(), value.clone());
            }
        }
        if let Some(object) = proposal.as_object() {
            for (key, value) in object {
                merged.insert(key.clone(), value.clone());
            }
        }
        let path = manifest::package_path(scope, period)?;
        write_documents(
            root,
            &BTreeMap::from([(index_path, Value::Object(merged)), (path, package)]),
        )?;
        Ok(json!({"done": true}))
    })
}

pub fn import_files(args: &Map<String, Value>) -> Result<Value> {
    edit(args, |root| {
        let source = PathBuf::from(args.get("source").and_then(Value::as_str).unwrap_or(""));
        let relative = args.get("relative").and_then(Value::as_str);
        let imported = import_local(root, &source, relative)?;
        let mut request = args.clone();
        request.insert("changed".into(), json!(imported));
        request.insert("readonly".into(), json!(false));
        request.insert("_locked".into(), json!(true));
        let mut scanned = scan::scan(&request)?;
        scanned["imported"] = json!(imported);
        Ok(json!({"value": scanned}))
    })
}

fn edit(args: &Map<String, Value>, action: impl FnOnce(&Path) -> Result<Value>) -> Result<Value> {
    let root = PathBuf::from(args.get("root").and_then(Value::as_str).unwrap_or(""));
    let _lock = transaction::lock(&root)?;
    action(&root)
}

fn write_documents(root: &Path, docs: &BTreeMap<String, Value>) -> Result<()> {
    let mut changes = BTreeMap::new();
    for (path, document) in docs {
        if path.ends_with("/index.json") {
            manifest::dataset(path, Some(document))?;
        } else {
            manifest::parse_package(path, Some(document), true, false)?;
        }
        let bytes = serde_json::to_vec_pretty(document)?;
        let target = checked(root, &format!("catalog/{path}"))?;
        let same = fs::read(&target).ok().as_deref() == Some(bytes.as_slice());
        if !same {
            changes.insert(path.clone(), Some(bytes));
        }
    }
    let previous = files::records(root)?;
    let records = manual_records(&previous, docs.keys().cloned().collect());
    transaction::apply(
        root,
        &changes,
        if previous == records {
            None
        } else {
            Some(&records)
        },
    )
}

fn import_local(root: &Path, source: &Path, relative: Option<&str>) -> Result<Vec<String>> {
    let source = source
        .canonicalize()
        .unwrap_or_else(|_| source.to_path_buf());
    if source.is_file() {
        let name = source
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("");
        if name == "labels.json" || name == "easytier.json" {
            let bytes = fs::read(&source)?;
            let decoded = decode_object(&bytes)?;
            if name == "labels.json" {
                manifest::normalize_labels(Some(&Value::Object(decoded)))?;
            } else {
                validate_easytier(&decoded)?;
            }
            let previous = files::records(root)?;
            let mut records = previous.clone();
            records.insert(name.into(), json!({"manual": true, "hidden": false}));
            let mut changes = BTreeMap::new();
            changes.insert(name.to_string(), Some(bytes));
            transaction::apply(root, &changes, Some(&records))?;
            return Ok(vec![name.to_string()]);
        }
    }
    let discovered = discover_import(root, &source, relative)?;
    let mut changes = BTreeMap::new();
    let mut descriptors = Vec::new();
    for (name, path) in &discovered {
        let bytes = {
            use std::io::Read;
            let file = fs::File::open(path)?;
            let mut bytes = Vec::new();
            file.take((MAX_CATALOG + 1) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() > MAX_CATALOG {
                return fail("Catalog descriptor exceeds the supported size");
            }
            bytes
        };
        let decoded = decode_object(&bytes)?;
        if name.ends_with("/index.json") {
            manifest::dataset(name, Some(&Value::Object(decoded)))?;
        } else {
            manifest::parse_package(name, Some(&Value::Object(decoded)), true, false)?;
            let scope = manifest::scope_of_package(name)?;
            let parent = format!("{scope}/index.json");
            let parent_ready = discovered.contains_key(&parent)
                || checked(root, &format!("catalog/{parent}"))?.is_file();
            if !parent_ready {
                return fail(format!(
                    "Import dataset index {parent} before its package {name}"
                ));
            }
        }
        let visible = checked(root, &format!("catalog/{name}"))?;
        if fs::read(&visible).ok().as_deref() != Some(bytes.as_slice()) {
            changes.insert(name.clone(), Some(bytes));
        }
        descriptors.push(name.clone());
    }
    let previous = files::records(root)?;
    let mut records = manual_records(&previous, descriptors.clone());
    if descriptors.len() == 1 && descriptors[0].ends_with("/index.json") {
        if let Some(record) = records
            .get_mut(&descriptors[0])
            .and_then(Value::as_object_mut)
        {
            record.insert("catalog_labels".into(), Value::Null);
        }
    }
    let label_root = if source.is_dir() {
        if source.join("catalog").is_dir() {
            source.join("catalog")
        } else {
            source.to_path_buf()
        }
    } else {
        source.parent().unwrap_or(source.as_path()).to_path_buf()
    };
    let root_index = source.file_name().and_then(|name| name.to_str()) == Some("index.json")
        && decode_object(&fs::read(&source).unwrap_or_default())
            .map(|value| value.contains_key("datasets"))
            .unwrap_or(false);
    if source.is_dir() || root_index {
        let flat = if label_root.join("labels.json").is_file() {
            let labels = fs::read(label_root.join("labels.json"))?;
            let decoded = decode_object(&labels).map_err(|error| {
                crate::error::CatalogError::new(format!("labels.json: {}", error))
            })?;
            manifest::normalize_labels(Some(&Value::Object(decoded))).map_err(|error| {
                crate::error::CatalogError::new(format!("labels.json: {}", error))
            })?
        } else {
            Default::default()
        };
        if true {
            for name in &descriptors {
                if name.ends_with("/index.json") {
                    let scope = name.strip_suffix("/index.json").unwrap_or(name);
                    let mut translated = Map::new();
                    for part in scope.split('/') {
                        if let Some(label) = flat.get(part) {
                            translated.insert(part.to_string(), json!(label));
                        }
                    }
                    let mut record = records
                        .get(name)
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    record.insert("catalog_labels".into(), Value::Object(translated));
                    record.entry("digest").or_insert(Value::Null);
                    record.insert("hidden".into(), json!(false));
                    records.insert(name.clone(), Value::Object(record));
                }
            }
        }
    }
    transaction::apply(
        root,
        &changes,
        if previous == records {
            None
        } else {
            Some(&records)
        },
    )?;
    let mut imported = descriptors;
    imported.sort();
    Ok(imported)
}

fn discover_import(
    root: &Path,
    source: &Path,
    relative: Option<&str>,
) -> Result<BTreeMap<String, PathBuf>> {
    let mut found = BTreeMap::new();
    if source.is_dir() {
        let base = if source.join("catalog").is_dir() {
            source.join("catalog")
        } else {
            source.to_path_buf()
        };
        if base.join("index.json").is_file() {
            let raw = decode_object(&fs::read(base.join("index.json"))?)?;
            if raw.contains_key("datasets") {
                manifest::root(Some(&Value::Object(raw.clone())))?;
                for key in ["datasets", "packages"] {
                    for path in raw.get(key).and_then(Value::as_array).into_iter().flatten() {
                        if let Some(name) = path.as_str() {
                            found.insert(name.to_string(), base.join(name));
                        }
                    }
                }
                return Ok(found);
            }
        }
        for entry in walk(&base)? {
            let name = entry
                .strip_prefix(&base)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let leaf = entry
                .file_name()
                .and_then(|value| value.to_str())
                .unwrap_or("");
            if leaf == "index.json" || leaf.ends_with(".parquet.json") {
                found.insert(name, entry);
            }
        }
        return Ok(found);
    }
    if let Some(relative) = relative {
        found.insert(relative.to_string(), source.to_path_buf());
        return Ok(found);
    }
    let bytes = fs::read(source)?;
    if source.file_name().and_then(|name| name.to_str()) == Some("index.json") {
        if let Ok(raw) = decode_object(&bytes) {
            if raw.contains_key("datasets") {
                manifest::root(Some(&Value::Object(raw.clone())))?;
                let parent = source.parent().unwrap_or(source);
                for key in ["datasets", "packages"] {
                    for path in raw.get(key).and_then(Value::as_array).into_iter().flatten() {
                        if let Some(name) = path.as_str() {
                            found.insert(name.to_string(), parent.join(name));
                        }
                    }
                }
                return Ok(found);
            }
        }
    }
    let components: Vec<_> = source.components().collect();
    let mut marker = None;
    let mut data_match = None;
    let mut fallback = None;
    for length in 3..=components.len().min(manifest::MAX_SCOPE_DEPTH + 3) {
        let name = components[components.len() - length..]
            .iter()
            .map(|part| part.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        let decoded = match decode_object(&bytes) {
            Ok(value) => value,
            Err(_) => continue,
        };
        let parsed = if name.ends_with("/index.json") {
            manifest::dataset(&name, Some(&Value::Object(decoded.clone()))).ok()
        } else {
            manifest::parse_package(&name, Some(&Value::Object(decoded.clone())), true, false).ok()
        };
        let Some(parsed) = parsed else {
            continue;
        };
        let mut paths = BTreeMap::new();
        paths.insert(name.clone(), source.to_path_buf());
        let mut base = source.to_path_buf();
        for _ in 0..length {
            base.pop();
        }
        let local_exists;
        let mut local_data = false;
        if !name.ends_with("/index.json") {
            let scope = parsed.get("scope").and_then(Value::as_str).unwrap_or("");
            let index = format!("{scope}/index.json");
            local_exists = checked(root, &format!("catalog/{index}"))?.is_file();
            if base.join(&index).is_file() && !local_exists {
                paths.insert(index, base.join(format!("{scope}/index.json")));
            }
            if let Some(file) = parsed.get("file").and_then(Value::as_str) {
                local_data = checked(root, file)
                    .map(|path| path.is_file())
                    .unwrap_or(false);
            }
        } else {
            local_exists = checked(root, &format!("catalog/{name}"))?.is_file();
        }
        if local_exists {
            return Ok(paths);
        }
        let root_marker = base.join("labels.json").is_file()
            || base.file_name().and_then(|value| value.to_str()) == Some("catalog")
            || base.join("index.json").is_file();
        if root_marker && marker.is_none() {
            marker = Some(paths.clone());
        }
        if local_data && data_match.is_none() {
            data_match = Some(paths.clone());
        }
        if fallback.is_none() {
            fallback = Some(paths);
        }
    }
    marker.or(data_match).or(fallback).ok_or_else(|| {
        crate::error::CatalogError::new(
            "Supply the canonical catalog-relative path for this descriptor",
        )
    })
}

fn walk(root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                return fail("Catalog import cannot follow symbolic links");
            }
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() {
                out.push(path);
            }
        }
    }
    Ok(out)
}

pub(crate) fn validate_easytier(config: &Map<String, Value>) -> Result<()> {
    let allowed = [
        "schema_version",
        "bootstrap",
        "network_name",
        "network_secret",
        "ipv4_subnet",
    ];
    if config.keys().any(|key| !allowed.contains(&key.as_str()))
        || config.get("schema_version").and_then(Value::as_i64) != Some(1)
        || !config.contains_key("bootstrap")
    {
        return fail("公共组网配置的版本或字段有误。");
    }
    if (config.contains_key("network_secret") || config.contains_key("ipv4_subnet"))
        && !(config.contains_key("network_name")
            && config.contains_key("network_secret")
            && config.contains_key("ipv4_subnet"))
    {
        return fail("公开网络配置必须同时包含网络名、公开口令和 IPv4 子网。");
    }
    let Some(Value::Array(rows)) = config.get("bootstrap") else {
        return fail("至少需要一个组网入口。");
    };
    for key in ["network_name", "network_secret"] {
        if let Some(value) = config.get(key) {
            if !single_line_text(value) {
                return fail("公开网络名称和口令必须是单行文本。");
            }
        }
    }
    if let Some(subnet) = config.get("ipv4_subnet") {
        validate_public_subnet(subnet)?;
    }
    for row in rows {
        let text = row.as_str().unwrap_or("");
        let Some((scheme, rest)) = text.split_once("://") else {
            return fail("组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。");
        };
        if !matches!(scheme, "tcp" | "udp" | "wss") {
            return fail("组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。");
        }
        let (host, port) = rest
            .rsplit_once(':')
            .map(|(host, port)| (host, port.parse::<u16>().ok()))
            .unwrap_or((rest, if scheme == "wss" { Some(443) } else { None }));
        if host.is_empty()
            || !host
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-'))
            || !matches!(port, Some(1..=65535))
        {
            return fail("组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。");
        }
    }
    Ok(())
}

fn validate_public_subnet(value: &Value) -> Result<()> {
    let text = value.as_str().unwrap_or("");
    let Some((address, prefix)) = text.split_once('/') else {
        return fail("公开网络需要有效的 IPv4 子网。");
    };
    let Ok(prefix) = prefix.parse::<u32>() else {
        return fail("公开网络需要有效的 IPv4 子网。");
    };
    let parts: Vec<_> = address.split('.').collect();
    if parts.len() != 4 || !(16..=24).contains(&prefix) {
        return fail("公开网络需要 /16 至 /24 的私有 IPv4 子网，并避开隔离 NAT 网段。");
    }
    let mut octets = [0u8; 4];
    for (index, part) in parts.iter().enumerate() {
        let Ok(octet) = part.parse::<u8>() else {
            return fail("公开网络需要有效的 IPv4 子网。");
        };
        if part != &octet.to_string() {
            return fail("公开网络需要有效的 IPv4 子网。");
        }
        octets[index] = octet;
    }
    let value = u32::from_be_bytes(octets);
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    if value & mask != value {
        return fail("公开网络需要有效的 IPv4 子网。");
    }
    let private = (value & 0xff00_0000 == 0x0a00_0000)
        || (value & 0xfff0_0000 == 0xac10_0000)
        || (value & 0xffff_0000 == 0xc0a8_0000);
    let nat = value <= 0x0a00_02ff && (value | !mask) >= 0x0a00_0200;
    if !private || nat {
        return fail("公开网络需要 /16 至 /24 的私有 IPv4 子网，并避开隔离 NAT 网段。");
    }
    Ok(())
}

fn single_line_text(value: &Value) -> bool {
    let Some(text) = value.as_str() else {
        return false;
    };
    if text.trim().is_empty() {
        return false;
    }
    text.chars()
        .all(|ch| ch == ' ' || (!ch.is_control() && !ch.is_whitespace() && !ch.is_ascii_control()))
}

fn manual_records(previous: &Map<String, Value>, paths: Vec<String>) -> Map<String, Value> {
    let mut records = previous.clone();
    for path in paths {
        let mut record = records
            .get(&path)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        record.entry("digest").or_insert(Value::Null);
        record.insert("hidden".into(), json!(false));
        records.insert(path, Value::Object(record));
    }
    records
}

#[cfg(test)]
mod tests {
    use super::validate_easytier;
    use serde_json::json;

    #[test]
    fn easytier_network_fields_must_be_single_line_text() {
        let invalid = json!({
            "schema_version": 1,
            "bootstrap": ["tcp://127.0.0.1:11010"],
            "network_name": 42,
            "network_secret": "secret",
            "ipv4_subnet": "10.20.0.0/16"
        });
        assert!(validate_easytier(invalid.as_object().unwrap()).is_err());
        let valid = json!({
            "schema_version": 1,
            "bootstrap": ["tcp://127.0.0.1:11010"],
            "network_name": "desk",
            "network_secret": "secret",
            "ipv4_subnet": "10.20.0.0/16"
        });
        assert!(validate_easytier(valid.as_object().unwrap()).is_ok());
    }
}
