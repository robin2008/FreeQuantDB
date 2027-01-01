use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fqdb_store::RootFileLock;
use serde_json::{json, Map, Value};

use crate::error::{fail, CatalogError, Result};
use crate::files;
use crate::json::{decode_object, sha256_hex, MAX_CATALOG};
use crate::location;
use crate::manifest;
use crate::paths::checked;
use crate::scan;
use crate::transaction;

const COMPONENTS: [&str; 4] = ["index.json", "labels.json", "easytier.json", "README.md"];
const SIBLINGS: [&str; 3] = ["schema.json", "state.json", "README.md"];

pub fn test_mirror(args: &Map<String, Value>) -> Result<Value> {
    let root = PathBuf::from(args.get("root").and_then(Value::as_str).unwrap_or(""));
    let source = args
        .get("base")
        .or_else(|| args.get("source"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let snapshot = fetch_index(&root, source, args)?;
    let mut summary = json!({"datasets": snapshot.datasets, "packages": snapshot.packages});
    if snapshot.via_archive {
        summary["transport"] = json!("github_archive");
    }
    Ok(json!({"value": summary}))
}

pub fn sync_mirror(args: &Map<String, Value>) -> Result<Value> {
    let root = PathBuf::from(args.get("root").and_then(Value::as_str).unwrap_or(""));
    let source = location::root(args.get("source").and_then(Value::as_str).unwrap_or(""))?;
    let default_source = args
        .get("default_source")
        .and_then(Value::as_str)
        .map(location::root)
        .transpose()?
        .unwrap_or_else(|| {
            location::root(&location::default_source())
                .unwrap_or_else(|_| location::default_source())
        });
    let base = args
        .get("base")
        .and_then(Value::as_str)
        .unwrap_or(&source)
        .to_string();
    let lock_path = checked(&root, ".state/catalog/sync.lock")?;
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let _sync = RootFileLock::acquire(&lock_path)?;
    let work = tempfile_dir()?;
    let result = (|| {
        let mut transport = args.clone();
        transport.insert("base".into(), json!(base));
        let snapshot = fetch(&root, &base, &transport, true, source == default_source)?;
        stage(&work, &snapshot)?;
        let _catalog = transaction::lock(&root)?;
        let changes = apply(&root, &work, &source, source == default_source, &snapshot)?;
        let mut scanned = scan::scan(&json!({
            "root": root.to_string_lossy(),
            "primary": default_source,
            "changed": changes.added.iter().chain(changes.updated.iter()).cloned().collect::<Vec<_>>(),
            "_locked": true,
        }).as_object().cloned().unwrap())?;
        scanned["source"] = json!(source);
        scanned["added"] = json!(changes.added);
        scanned["updated"] = json!(changes.updated);
        scanned["removed"] = json!(changes.removed);
        scanned["hidden"] = json!(changes.hidden);
        if snapshot.via_archive {
            scanned["transport"] = json!("github_archive");
        }
        Ok(json!({"value": scanned}))
    })();
    let _ = fs::remove_dir_all(&work);
    result
}

struct Snapshot {
    datasets: usize,
    packages: usize,
    via_archive: bool,
    files: BTreeMap<String, Vec<u8>>,
}

fn fetch_index(root: &Path, source: &str, args: &Map<String, Value>) -> Result<Snapshot> {
    let read = |reader: &Reader| -> Result<Snapshot> {
        let manifest = reader
            .read("index.json", false)?
            .ok_or_else(|| CatalogError::new("Cannot read catalog object index.json"))?;
        let root_index = decode_object(&manifest)
            .map_err(|error| CatalogError::new(format!("Catalog index: {}", error)))?;
        manifest::root(Some(&Value::Object(root_index.clone())))
            .map_err(|error| CatalogError::new(format!("Catalog index: {}", error)))?;
        Ok(Snapshot {
            datasets: string_list(&root_index, "datasets").len(),
            packages: string_list(&root_index, "packages").len(),
            via_archive: matches!(reader, Reader::Archive { .. }),
            files: BTreeMap::new(),
        })
    };
    let reader = Reader::open(root, source, false)?;
    match read(&reader) {
        Ok(snapshot) => Ok(snapshot),
        Err(error) if error.is_transport() => {
            let archive = args
                .get("archive")
                .and_then(Value::as_str)
                .map(|url| {
                    (
                        url.to_string(),
                        args.get("prefix")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )
                })
                .or_else(|| location::github_archive(source));
            let Some((url, prefix)) = archive else {
                return Err(error);
            };
            let bytes = http_get(&url, None)?.0;
            read(&Reader::Archive {
                entries: archive_index(&bytes, &prefix)?,
                bytes,
                prefix,
                inflated: std::sync::atomic::AtomicUsize::new(0),
            })
        }
        Err(error) => Err(error),
    }
}

fn fetch(
    root: &Path,
    source: &str,
    args: &Map<String, Value>,
    cache: bool,
    primary: bool,
) -> Result<Snapshot> {
    match fetch_once(root, source, cache, false, primary) {
        Ok(snapshot) => Ok(snapshot),
        Err(error) if error.is_transport() => {
            let archive = args
                .get("archive")
                .and_then(Value::as_str)
                .map(|url| {
                    (
                        url.to_string(),
                        args.get("prefix")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )
                })
                .or_else(|| location::github_archive(source));
            let Some((url, prefix)) = archive else {
                return Err(error);
            };
            match fetch_archive(root, &url, &prefix, cache, primary) {
                Ok(snapshot) => Ok(snapshot),
                Err(fallback) => fail(format!(
                    "{}. GitHub archive fallback failed: {}",
                    error, fallback
                )),
            }
        }
        Err(error) => Err(error),
    }
}

fn fetch_once(
    root: &Path,
    source: &str,
    cache: bool,
    via_archive: bool,
    primary: bool,
) -> Result<Snapshot> {
    let reader = Reader::open(root, source, cache)?;
    snapshot_from(&reader, via_archive, primary)
}

fn fetch_archive(
    root: &Path,
    url: &str,
    prefix: &str,
    _cache: bool,
    primary: bool,
) -> Result<Snapshot> {
    let bytes = http_get(url, None)?.0;
    let reader = Reader::Archive {
        entries: archive_index(&bytes, prefix)?,
        bytes,
        prefix: prefix.to_string(),
        inflated: std::sync::atomic::AtomicUsize::new(0),
    };
    let _ = root;
    snapshot_from(&reader, true, primary)
}

enum Reader {
    Local(PathBuf),
    Http {
        base: String,
        cache: Option<PathBuf>,
    },
    Archive {
        bytes: Vec<u8>,
        entries: HashMap<String, usize>,
        prefix: String,
        inflated: std::sync::atomic::AtomicUsize,
    },
}

impl Reader {
    fn open(root: &Path, source: &str, cache: bool) -> Result<Self> {
        if source.starts_with("http://") || source.starts_with("https://") {
            let cache = if cache {
                let dir = checked(root, ".state/catalog/http")?;
                fs::create_dir_all(&dir)?;
                Some(dir)
            } else {
                None
            };
            Ok(Self::Http {
                base: source.trim_end_matches('/').to_string(),
                cache,
            })
        } else {
            Ok(Self::Local(PathBuf::from(source)))
        }
    }

    fn read(&self, name: &str, optional: bool) -> Result<Option<Vec<u8>>> {
        match self {
            Self::Local(root) => {
                let path = checked(root, name)?;
                match fs::read(&path) {
                    Ok(bytes) => {
                        if bytes.len() > MAX_CATALOG {
                            return fail("Catalog object exceeds size limit");
                        }
                        Ok(Some(bytes))
                    }
                    Err(error) if optional && error.kind() == std::io::ErrorKind::NotFound => {
                        Ok(None)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => fail(format!(
                        "Cannot read catalog object {name}: No such file or directory"
                    )),
                    Err(error) => fail(format!("Cannot read catalog object {name}: {error}")),
                }
            }
            Self::Http { base, cache } => http_object(base, name, optional, cache.as_deref()),
            Self::Archive {
                bytes,
                entries,
                prefix,
                inflated,
            } => archive_lookup(bytes, entries, prefix, name, optional, inflated),
        }
    }
}

fn snapshot_from(reader: &Reader, via_archive: bool, primary: bool) -> Result<Snapshot> {
    let manifest_bytes = reader
        .read("index.json", false)?
        .ok_or_else(|| CatalogError::new("Cannot read catalog object index.json"))?;
    let root_index = decode_object(&manifest_bytes)
        .map_err(|error| CatalogError::new(format!("Catalog index: {}", error)))?;
    manifest::root(Some(&Value::Object(root_index.clone())))
        .map_err(|error| CatalogError::new(format!("Catalog index: {}", error)))?;
    let datasets = string_list(&root_index, "datasets");
    let packages = string_list(&root_index, "packages");
    let mut files = BTreeMap::new();
    files.insert("index.json".into(), manifest_bytes);
    if let Some(labels) = reader.read("labels.json", true)? {
        let decoded = decode_object(&labels)
            .map_err(|error| CatalogError::new(format!("labels.json: {}", error)))?;
        manifest::normalize_labels(Some(&Value::Object(decoded)))
            .map_err(|error| CatalogError::new(format!("labels.json: {}", error)))?;
        files.insert("labels.json".into(), labels);
    }
    if primary {
        for name in ["easytier.json", "README.md"] {
            if let Some(bytes) = reader.read(name, true)? {
                files.insert(name.into(), bytes);
            }
        }
    }
    for name in &datasets {
        let bytes = reader
            .read(name, false)?
            .ok_or_else(|| CatalogError::new(format!("Cannot read catalog object {name}")))?;
        let decoded = decode_object(&bytes)
            .map_err(|error| CatalogError::new(format!("{name}: {}", error)))?;
        manifest::dataset(name, Some(&Value::Object(decoded)))
            .map_err(|error| CatalogError::new(format!("{name}: {}", error)))?;
        files.insert(name.clone(), bytes);
        let prefix = name.strip_suffix("index.json").unwrap_or(name);
        for sibling in SIBLINGS {
            let sibling_name = format!("{prefix}{sibling}");
            if let Some(bytes) = reader.read(&sibling_name, true)? {
                files.insert(sibling_name, bytes);
            }
        }
    }
    let identities = Mutex::new(BTreeSet::new());
    for chunk in packages.chunks(4) {
        let fetched = std::thread::scope(|scope| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|name| {
                    scope.spawn(move || {
                        let bytes = reader.read(name, false)?.ok_or_else(|| {
                            CatalogError::new(format!("Cannot read catalog object {name}"))
                        })?;
                        let decoded = decode_object(&bytes)
                            .map_err(|error| CatalogError::new(format!("{name}: {}", error)))?;
                        let parsed = manifest::parse_package(
                            name,
                            Some(&Value::Object(decoded)),
                            false,
                            true,
                        )
                        .map_err(|error| CatalogError::new(format!("{name}: {}", error)))?;
                        let identity = parsed
                            .get("info_hash")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        Ok((name.clone(), bytes, identity))
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|_| fail("Catalog fetch thread failed"))
                })
                .collect::<Vec<_>>()
        });
        for item in fetched {
            let (name, bytes, identity) = item?;
            if !identities.lock().unwrap().insert(identity) {
                return fail(format!(
                    "Multiple package paths use one magnet identity: {name}"
                ));
            }
            files.insert(name, bytes);
        }
    }
    Ok(Snapshot {
        datasets: datasets.len(),
        packages: packages.len(),
        via_archive,
        files,
    })
}

fn string_list(map: &Map<String, Value>, key: &str) -> Vec<String> {
    map.get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn http_object(
    base: &str,
    name: &str,
    optional: bool,
    cache: Option<&Path>,
) -> Result<Option<Vec<u8>>> {
    let url = format!("{base}/{name}");
    let cache_path = cache.map(|dir| dir.join(sha256_hex(url.as_bytes())));
    let etag = cache_path.as_ref().and_then(|path| cached_etag(path));
    match http_get(&url, etag.as_deref()) {
        Ok((bytes, new_etag, not_modified)) => {
            if not_modified {
                if let Some(path) = &cache_path {
                    if let Some(saved) = cached_body(path) {
                        return Ok(Some(saved));
                    }
                }
            }
            if let (Some(path), Some(tag)) = (&cache_path, new_etag) {
                let record = json!({"etag": tag, "payload": base64_encode(&bytes)});
                let _ = fs::write(path, serde_json::to_vec(&record).unwrap_or_default());
            }
            Ok(Some(bytes))
        }
        Err(error) if optional && error.http_status() == Some(404) => Ok(None),
        Err(error) if error.is_transport() => Err(CatalogError::transport(format!(
            "Cannot read catalog object {name}: {error}"
        ))),
        Err(error) => fail(format!("Cannot read catalog object {name}: {error}")),
    }
}

fn http_get(url: &str, etag: Option<&str>) -> Result<(Vec<u8>, Option<String>, bool)> {
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(30))
        .build();
    let mut request = agent.get(url);
    if let Some(etag) = etag {
        request = request.set("If-None-Match", etag);
    }
    match request.call() {
        Ok(response) => {
            if response.status() == 304 {
                return Ok((Vec::new(), etag.map(str::to_string), true));
            }
            let tag = response.header("ETag").map(str::to_string);
            let mut bytes = Vec::new();
            response
                .into_reader()
                .take((MAX_CATALOG + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(|error| {
                    CatalogError::transport(format!(
                        "Cannot read catalog object: connection {error}"
                    ))
                })?;
            if bytes.len() > MAX_CATALOG {
                return fail("Catalog object exceeds size limit");
            }
            Ok((bytes, tag, false))
        }
        Err(ureq::Error::Status(code, _)) => Err(crate::error::CatalogError::http(
            code,
            format!("Catalog mirror HTTP {code}"),
        )),
        Err(error) => Err(crate::error::CatalogError::transport(format!(
            "connection {error}"
        ))),
    }
}

fn cached_etag(path: &Path) -> Option<String> {
    let value: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    value
        .get("etag")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn cached_body(path: &Path) -> Option<Vec<u8>> {
    let value: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    let text = value.get("payload")?.as_str()?;
    base64_decode(text)
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(text).ok()
}

const MAX_ARCHIVE_INFLATED: usize = MAX_CATALOG * 8;

fn archive_index(bytes: &[u8], prefix: &str) -> Result<HashMap<String, usize>> {
    let cursor = std::io::Cursor::new(bytes);
    let mut archive = zip::ZipArchive::new(cursor).map_err(CatalogError::new)?;
    let mut entries = HashMap::new();
    for index in 0..archive.len() {
        let file = archive.by_index(index).map_err(CatalogError::new)?;
        let entry = file.name().replace('\\', "/");
        if entry.contains("..") || entry.ends_with('/') {
            continue;
        }
        if !prefix.is_empty() && !entry.starts_with(prefix) {
            continue;
        }
        entries.insert(entry, index);
    }
    Ok(entries)
}

fn archive_lookup(
    bytes: &[u8],
    entries: &HashMap<String, usize>,
    prefix: &str,
    name: &str,
    optional: bool,
    inflated: &std::sync::atomic::AtomicUsize,
) -> Result<Option<Vec<u8>>> {
    let target = format!("{prefix}{name}");
    let Some(index) = entries.get(&target).copied() else {
        if optional {
            return Ok(None);
        }
        return fail(format!(
            "Cannot read catalog object {name}: No such file or directory"
        ));
    };
    let cursor = std::io::Cursor::new(bytes);
    let mut archive = zip::ZipArchive::new(cursor).map_err(CatalogError::new)?;
    let file = archive.by_index(index).map_err(CatalogError::new)?;
    let mut out = Vec::new();
    file.take((MAX_CATALOG + 1) as u64)
        .read_to_end(&mut out)
        .map_err(CatalogError::new)?;
    if out.len() > MAX_CATALOG {
        return fail("Catalog object exceeds size limit");
    }
    let total = inflated.fetch_add(out.len(), std::sync::atomic::Ordering::SeqCst) + out.len();
    if total > MAX_ARCHIVE_INFLATED {
        return fail("Catalog archive exceeds the decompressed size limit");
    }
    Ok(Some(out))
}

fn stage(work: &Path, snapshot: &Snapshot) -> Result<()> {
    for (name, bytes) in &snapshot.files {
        let target = work.join(name);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(target, bytes)?;
    }
    Ok(())
}

struct Changes {
    added: Vec<String>,
    updated: Vec<String>,
    removed: Vec<String>,
    hidden: Vec<String>,
}

fn apply(
    root: &Path,
    work: &Path,
    source: &str,
    primary: bool,
    snapshot: &Snapshot,
) -> Result<Changes> {
    let before = files::records(root)?;
    let mut available = BTreeMap::new();
    let mut names: BTreeSet<String> = before.keys().cloned().collect();
    names.extend(snapshot.files.keys().cloned());
    for name in &names {
        if COMPONENTS.contains(&name.as_str()) {
            continue;
        }
        available.insert(
            name.clone(),
            files::digest_path(root, &format!("catalog/{name}"))?,
        );
    }
    let remote: BTreeMap<String, String> = snapshot
        .files
        .iter()
        .filter(|(name, _)| !COMPONENTS.contains(&name.as_str()) || name.as_str() == "index.json")
        .filter(|(name, _)| name.as_str() != "index.json")
        .map(|(name, bytes)| (name.clone(), sha256_hex(bytes)))
        .collect();
    let mut recorded = before.clone();
    for name in COMPONENTS {
        recorded.remove(name);
    }
    let plan = merge(source, &available, &remote, &recorded)?;
    let removed = retire(root, work, &remote, &plan.candidates)?;
    let mut writes = BTreeMap::new();
    for name in plan.added.iter().chain(plan.updated.iter()) {
        writes.insert(name.clone(), Some(fs::read(work.join(name))?));
    }
    for name in &removed {
        writes.insert(name.clone(), None);
    }
    let mut records = plan.records;
    for name in &removed {
        records.remove(name);
    }
    for name in COMPONENTS {
        if let Some(previous) = before.get(name) {
            records.insert(name.to_string(), previous.clone());
        }
    }
    if primary {
        apply_root_files(
            root,
            work,
            source,
            snapshot,
            &before,
            &mut records,
            &mut writes,
        )?;
    } else {
        let flat = snapshot
            .files
            .get("labels.json")
            .and_then(|labels| decode_object(labels).ok())
            .and_then(|decoded| manifest::normalize_labels(Some(&Value::Object(decoded))).ok())
            .unwrap_or_default();
        for name in snapshot
            .files
            .keys()
            .filter(|name| name.ends_with("/index.json"))
        {
            let scope = name.strip_suffix("/index.json").unwrap_or(name);
            let mut translated = Map::new();
            for part in scope.split('/') {
                if let Some(label) = flat.get(part) {
                    translated.insert(part.to_string(), json!(label));
                }
            }
            if let Some(record) = records.get_mut(name).and_then(Value::as_object_mut) {
                if record.get("source").and_then(Value::as_str) != Some(source) {
                    continue;
                }
                if translated.is_empty() {
                    record.remove("catalog_labels");
                } else {
                    record.insert("catalog_labels".into(), Value::Object(translated));
                }
            }
        }
    }
    let hidden = records
        .iter()
        .filter(|(_, record)| record.get("hidden").and_then(Value::as_bool) == Some(true))
        .map(|(name, _)| name.clone())
        .collect();
    transaction::apply(root, &writes, Some(&records))?;
    Ok(Changes {
        added: plan.added,
        updated: plan.updated,
        removed,
        hidden,
    })
}

struct Plan {
    records: Map<String, Value>,
    added: Vec<String>,
    updated: Vec<String>,
    candidates: BTreeSet<String>,
}

fn merge(
    source: &str,
    available: &BTreeMap<String, Option<String>>,
    remote: &BTreeMap<String, String>,
    recorded: &Map<String, Value>,
) -> Result<Plan> {
    let mut records = Map::new();
    for (name, record) in recorded {
        let mut item = record.as_object().cloned().unwrap_or_default();
        item.insert(
            "hidden".into(),
            json!(available
                .get(name)
                .and_then(|value| value.as_ref())
                .is_none()),
        );
        records.insert(name.clone(), Value::Object(item));
    }
    let mut added = Vec::new();
    let mut updated = Vec::new();
    for (path, digest) in remote {
        let current = available.get(path).and_then(|value| value.clone());
        let record = records
            .get(path)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if record.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if path.ends_with(".parquet.json") {
            let parent = format!("{}/index.json", manifest::scope_of_package(path)?);
            if records
                .get(&parent)
                .and_then(|value| value.get("hidden"))
                .and_then(Value::as_bool)
                == Some(true)
            {
                continue;
            }
        }
        if current.is_some()
            && (record.is_empty()
                || current.as_deref() != record.get("digest").and_then(Value::as_str))
        {
            if record.is_empty() {
                records.insert(path.clone(), json!({"digest": null, "hidden": false}));
            }
            continue;
        }
        let matches = current.as_deref() == Some(digest.as_str());
        if !matches {
            if let Some(owner) = record.get("source").and_then(Value::as_str) {
                if owner != source {
                    return fail(format!("Catalog source conflict: {path}"));
                }
            }
            if current.is_none() {
                added.push(path.clone());
            } else {
                updated.push(path.clone());
            }
        }
        let owner = if matches {
            record
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or(source)
        } else {
            source
        };
        let mut next = json!({"digest": digest, "hidden": false, "source": owner});
        if matches {
            if let Some(labels) = record.get("catalog_labels") {
                next["catalog_labels"] = labels.clone();
            }
        }
        records.insert(path.clone(), next);
    }
    let mut candidates = BTreeSet::new();
    for (path, record) in &records {
        if !remote.contains_key(path)
            && record.get("source").and_then(Value::as_str) == Some(source)
            && available.get(path).and_then(|value| value.as_deref())
                == record.get("digest").and_then(Value::as_str)
        {
            candidates.insert(path.clone());
        }
    }
    added.sort();
    updated.sort();
    Ok(Plan {
        records,
        added,
        updated,
        candidates,
    })
}

fn retire(
    root: &Path,
    work: &Path,
    remote: &BTreeMap<String, String>,
    candidates: &BTreeSet<String>,
) -> Result<Vec<String>> {
    let mut removed = BTreeSet::new();
    for name in candidates {
        if name.ends_with("/index.json") {
            continue;
        }
        if SIBLINGS
            .iter()
            .any(|sibling| name.ends_with(&format!("/{sibling}")))
        {
            removed.insert(name.clone());
            continue;
        }
        let parent = format!("{}/index.json", manifest::scope_of_package(name)?);
        if remote.contains_key(&parent) {
            let parent_json = decode_object(&fs::read(work.join(&parent))?)?;
            if let Some(bounds) = parent_json.get("provided_range").and_then(Value::as_object) {
                if !archived(remote, name)? {
                    if let Ok(published) = files::package_file(root, name) {
                        let start = published
                            .get("start_date")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let end = published
                            .get("end_date")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let range_start = bounds
                            .get("start_date")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let range_end =
                            bounds.get("end_date").and_then(Value::as_str).unwrap_or("");
                        if end >= range_start && start <= range_end {
                            continue;
                        }
                    }
                }
            }
        }
        removed.insert(name.clone());
    }
    for name in candidates {
        if name.ends_with("/index.json") {
            let scope = name.strip_suffix("/index.json").unwrap_or(name);
            let children = list_packages(root, scope)?;
            if children.iter().all(|child| removed.contains(child)) {
                removed.insert(name.clone());
            }
        }
    }
    Ok(removed.into_iter().collect())
}

fn archived(remote: &BTreeMap<String, String>, name: &str) -> Result<bool> {
    let scope = manifest::scope_of_package(name)?;
    let period = name
        .rsplit('/')
        .next()
        .unwrap()
        .trim_end_matches(".parquet.json");
    let mut length = 4;
    while length < period.len() {
        let parent = manifest::package_path(&scope, &period[..length])?;
        if remote.contains_key(&parent) {
            return Ok(true);
        }
        length += 2;
    }
    Ok(false)
}

fn list_packages(root: &Path, scope: &str) -> Result<Vec<String>> {
    let mut indexes = Vec::new();
    let mut packages = Vec::new();
    crate::scan::discover(root, Some(scope), &mut indexes, &mut packages)?;
    Ok(packages)
}

fn apply_root_files(
    root: &Path,
    work: &Path,
    source: &str,
    snapshot: &Snapshot,
    before: &Map<String, Value>,
    records: &mut Map<String, Value>,
    writes: &mut BTreeMap<String, Option<Vec<u8>>>,
) -> Result<()> {
    for name in COMPONENTS {
        let record = before.get(name).and_then(Value::as_object);
        if record
            .and_then(|item| item.get("manual"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            continue;
        }
        let desired = snapshot.files.get(name);
        let local = files::digest_path(root, &format!("catalog/{name}"))?;
        if desired.is_none() {
            if name == "labels.json"
                && local.is_some()
                && local.as_deref()
                    == record
                        .and_then(|item| item.get("digest"))
                        .and_then(Value::as_str)
            {
                writes.insert(name.into(), None);
                records.remove(name);
            }
            continue;
        }
        let desired_digest = sha256_hex(desired.unwrap());
        if local.is_some()
            && local.as_deref() != Some(desired_digest.as_str())
            && (record.is_none()
                || local.as_deref()
                    != record
                        .and_then(|item| item.get("digest"))
                        .and_then(Value::as_str))
        {
            continue;
        }
        if local.as_deref() != Some(desired_digest.as_str()) {
            let bytes = fs::read(work.join(name))?;
            if name == "easytier.json" {
                let decoded = decode_object(&bytes)
                    .map_err(|error| CatalogError::new(format!("easytier.json: {error}")))?;
                crate::edits::validate_easytier(&decoded)?;
            }
            writes.insert(name.into(), Some(bytes));
        }
        records.insert(
            name.into(),
            json!({"digest": desired_digest, "source": source, "hidden": false}),
        );
    }
    Ok(())
}

fn tempfile_dir() -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!(
        "fqdb-mirror-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

// silence unused import warning if Arc is unused
#[allow(dead_code)]
fn _arc() -> Arc<()> {
    Arc::new(())
}

#[cfg(test)]
mod tests {
    use super::{archive_index, archive_lookup};
    use std::io::{Cursor, Write};
    use std::sync::atomic::AtomicUsize;
    use zip::write::FileOptions;
    use zip::ZipWriter;

    #[test]
    fn archive_index_skips_members_outside_the_prefix() {
        let mut bytes = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut bytes);
            let options = FileOptions::default();
            writer
                .start_file("repo-main/catalog/index.json", options)
                .unwrap();
            writer.write_all(br#"{"schema_version":6}"#).unwrap();
            writer.start_file("other/readme.txt", options).unwrap();
            writer.write_all(&[b'x'; 1024]).unwrap();
            writer.finish().unwrap();
        }
        let payload = bytes.into_inner();
        let entries = archive_index(&payload, "repo-main/catalog/").unwrap();
        assert!(entries.contains_key("repo-main/catalog/index.json"));
        assert!(!entries.contains_key("other/readme.txt"));
        let inflated = AtomicUsize::new(0);
        let body = archive_lookup(
            &payload,
            &entries,
            "repo-main/catalog/",
            "index.json",
            false,
            &inflated,
        )
        .unwrap()
        .unwrap();
        assert_eq!(body, br#"{"schema_version":6}"#);
    }
}
