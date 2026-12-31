use std::collections::BTreeSet;
use std::fs;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::atomic::write_atomic;
use crate::error::StoreError;
use crate::evidence::stamp;

const DEFAULTS_JSON: &str = include_str!("root-settings.json");

pub fn defaults() -> Value {
    serde_json::from_str(DEFAULTS_JSON).expect("root-settings.json")
}

pub fn default_document() -> Result<Vec<u8>, StoreError> {
    Ok(serde_json::to_vec(&defaults())?)
}

pub fn read_at(path: &Path) -> Result<Value, StoreError> {
    if stamp(path)?.is_none() {
        return Ok(defaults());
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(defaults()),
        Err(error) => return Err(error.into()),
    };
    merge_settings(&decode(&bytes)?, &Value::Object(Map::new()))
}

pub fn write_at(path: &Path, updates: &Value) -> Result<Value, StoreError> {
    let saved = read_document(path)?;
    let values = merge_settings(&saved, updates)?;
    write_atomic(path, &serde_json::to_vec(&values)?, false)?;
    Ok(values)
}

pub fn remember(args: &Value) -> Result<Value, StoreError> {
    let path = Path::new(required_str(args, "path")?).to_path_buf();
    let path = absolutize(&path);
    let root = required_str(args, "root")?;
    let alias = required_str(args, "alias")?;
    let identity = args.get("identity").cloned().unwrap_or(Value::Null);
    let mut document = read_document(&path)?;
    if let Some(selected) = document.get("data_dir") {
        match selected.as_str() {
            Some(name) if Path::new(name).is_absolute() => {}
            Some(_) => return Err(StoreError::invalid("data_dir must be an absolute path")),
            None if selected.is_null() => {}
            None => return Err(StoreError::invalid("data_dir must be an absolute path")),
        }
    }
    let mut roots = object_or_empty(document.get("data_roots"))?;
    let mut aliases = object_or_empty(document.get("data_aliases"))?;
    if let Some(existing) = roots.get(root) {
        if existing != &identity {
            return Ok(json!({"status": "different_storage"}));
        }
    }
    if alias != root {
        let recorded = aliases.get(alias).and_then(Value::as_str).unwrap_or(root);
        if recorded != root {
            return Ok(json!({"status": "different_alias"}));
        }
    }
    roots.insert(root.to_string(), identity);
    let object = document
        .as_object_mut()
        .ok_or_else(|| StoreError::invalid("Expected a settings object"))?;
    object.insert("schema_version".into(), json!(1));
    object.insert("data_roots".into(), Value::Object(roots));
    if alias != root {
        aliases.insert(alias.to_string(), json!(root));
        object.insert("data_aliases".into(), Value::Object(aliases));
    }
    if args.get("select").and_then(Value::as_bool) == Some(true) {
        object.insert("data_dir".into(), json!(root));
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    write_atomic(&path, &serde_json::to_vec(&document)?, false)?;
    Ok(json!({"status": "ok"}))
}

fn read_document(path: &Path) -> Result<Value, StoreError> {
    match fs::read(path) {
        Ok(bytes) => decode(&bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Value::Object(Map::new())),
        Err(error) => Err(error.into()),
    }
}

fn decode(bytes: &[u8]) -> Result<Value, StoreError> {
    let value: Value = serde_json::from_slice(bytes).map_err(StoreError::storage)?;
    if !value.is_object() {
        return Err(StoreError::storage("Expected a settings object"));
    }
    Ok(value)
}

fn merge_settings(saved: &Value, updates: &Value) -> Result<Value, StoreError> {
    let defaults = defaults();
    let default_object = defaults.as_object().unwrap();
    let mut result = default_object.clone();
    if let Some(saved) = saved.as_object() {
        for key in default_object.keys() {
            if let Some(value) = saved.get(key) {
                result.insert(key.clone(), value.clone());
            }
        }
    }
    let updates = updates.as_object().cloned().unwrap_or_default();
    if updates.is_empty() {
        return Ok(Value::Object(result));
    }
    let mut unknown = BTreeSet::new();
    for key in updates.keys() {
        if !default_object.contains_key(key) {
            unknown.insert(key.clone());
        }
    }
    if !unknown.is_empty() {
        let listed = unknown
            .iter()
            .map(|key| format!("'{key}'"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(StoreError::invalid(format!("Unknown settings: [{listed}]")));
    }
    for key in [
        "max_active",
        "connections_limit",
        "peer_timeout",
        "retry_interval",
    ] {
        check_integer(&updates, key, 1)?;
    }
    for key in [
        "upload_limit",
        "download_limit",
        "max_retries",
        "hot_set_size",
    ] {
        check_integer(&updates, key, 0)?;
    }
    for key in [
        "discovery",
        "provider",
        "auto_seed",
        "easytier_public_enabled",
        "auto_upgrade",
        "ssh_use_agent",
    ] {
        if let Some(value) = updates.get(key) {
            if !value.is_boolean() {
                return Err(StoreError::invalid(format!("{key} must be boolean")));
            }
        }
    }
    if let Some(value) = updates.get("execution_mode") {
        if !matches!(value.as_str(), Some("local" | "ssh")) {
            return Err(StoreError::invalid(
                "execution_mode must be 'local' or 'ssh'",
            ));
        }
    }
    if updates.contains_key("ssh_port") {
        check_integer(&updates, "ssh_port", 1)?;
        if updates["ssh_port"].as_i64().unwrap_or(0) > 65535 {
            return Err(StoreError::invalid("ssh_port must be 1..65535"));
        }
    }
    if updates.contains_key("io_concurrency") {
        check_integer(&updates, "io_concurrency", 1)?;
        if updates["io_concurrency"].as_i64().unwrap_or(0) > 8 {
            return Err(StoreError::invalid("io_concurrency must be 1..8"));
        }
    }
    for key in [
        "ssh_host",
        "ssh_user",
        "ssh_key_path",
        "remote_root",
        "worker_path",
        "worker_java_path",
    ] {
        if let Some(value) = updates.get(key) {
            let text = value.as_str().unwrap_or("");
            if !value.is_string() || text.len() > 512 || text.chars().any(|ch| ch.is_control()) {
                return Err(StoreError::invalid(format!(
                    "{key} must be a string without control characters (<= 512 chars)"
                )));
            }
        }
    }
    if let Some(value) = updates.get("upgrade_channel") {
        if !matches!(value.as_str(), Some("stable" | "beta")) {
            return Err(StoreError::invalid(
                "upgrade_channel must be 'stable' or 'beta'",
            ));
        }
    }
    if let Some(value) = updates.get("network_profile") {
        if !matches!(value.as_str(), Some("home" | "server")) {
            return Err(StoreError::invalid(
                "network_profile must be 'home' or 'server'",
            ));
        }
    }
    if let Some(value) = updates.get("easytier_profile_id") {
        let id = value.as_str().unwrap_or("");
        if id != "public"
            && !(id.len() == 32
                && id
                    .chars()
                    .all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase()))
        {
            return Err(StoreError::invalid("EasyTier 组网配置编号无效。"));
        }
    }
    for (key, value) in &updates {
        result.insert(key.clone(), value.clone());
    }
    if let Some(listen) = updates.get("listen") {
        result.insert("listen".into(), json!(parse_listen(listen)?));
    }
    if let Some(nodes) = updates.get("peer_nodes") {
        result.insert("peer_nodes".into(), normalize_nodes(nodes)?);
    }
    Ok(Value::Object(result))
}

fn check_integer(updates: &Map<String, Value>, key: &str, minimum: i64) -> Result<(), StoreError> {
    let Some(value) = updates.get(key) else {
        return Ok(());
    };
    let number = value.as_i64().or_else(|| value.as_u64().map(|n| n as i64));
    match number {
        Some(n) if n >= minimum && value.is_number() && value.as_f64() == Some(n as f64) => Ok(()),
        _ => Err(StoreError::invalid(format!(
            "{key}{}",
            if minimum == 0 {
                " must be a nonnegative integer"
            } else {
                " must be a positive integer"
            }
        ))),
    }
}

fn parse_listen(value: &Value) -> Result<String, StoreError> {
    let text = value.as_str().ok_or_else(|| {
        StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
    })?;
    if let Some(rest) = text.strip_prefix('[') {
        let (ip, port) = rest.split_once("]:").ok_or_else(|| {
            StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
        })?;
        let address: Ipv6Addr = ip.parse().map_err(|_| {
            StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
        })?;
        let port: u16 = port.parse().map_err(|_| {
            StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
        })?;
        return Ok(format!("[{address}]:{port}"));
    }
    let (ip, port) = text.rsplit_once(':').ok_or_else(|| {
        StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
    })?;
    let address: Ipv4Addr = ip.parse().map_err(|_| {
        StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
    })?;
    let port: u16 = port.parse().map_err(|_| {
        StoreError::invalid("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535")
    })?;
    Ok(format!("{address}:{port}"))
}

fn normalize_nodes(value: &Value) -> Result<Value, StoreError> {
    let rows = value
        .as_array()
        .ok_or_else(|| StoreError::invalid("Peer nodes must be a list of node records"))?;
    let mut seen = BTreeSet::new();
    let mut normalized = Vec::new();
    for row in rows {
        let object = row
            .as_object()
            .ok_or_else(|| StoreError::invalid("Invalid peer node fields"))?;
        let keys: BTreeSet<_> = object.keys().cloned().collect();
        let expected: BTreeSet<_> = ["ip", "port", "enabled", "note"]
            .into_iter()
            .map(str::to_string)
            .collect();
        if keys != expected {
            return Err(StoreError::invalid("Invalid peer node fields"));
        }
        let port = object
            .get("port")
            .and_then(Value::as_i64)
            .ok_or_else(|| StoreError::invalid("Peer port must be 1..65535"))?;
        if !(1..=65535).contains(&port) {
            return Err(StoreError::invalid("Peer port must be 1..65535"));
        }
        if !object
            .get("enabled")
            .map(Value::is_boolean)
            .unwrap_or(false)
        {
            return Err(StoreError::invalid("Peer enabled must be a boolean"));
        }
        let note = object.get("note").and_then(Value::as_str).ok_or_else(|| {
            StoreError::invalid("Peer note must be a string of at most 240 characters")
        })?;
        if note.chars().count() > 240 {
            return Err(StoreError::invalid(
                "Peer note must be a string of at most 240 characters",
            ));
        }
        let ip = object.get("ip").and_then(Value::as_str).ok_or_else(|| {
            StoreError::invalid(
                "Target must be an IPv4 or IPv6 address, not a host name or network",
            )
        })?;
        if !seen.insert((ip.to_string(), port)) {
            return Err(StoreError::invalid("Duplicate peer node"));
        }
        normalized.push(json!({
            "ip": ip,
            "port": port,
            "note": note,
            "enabled": object.get("enabled").cloned().unwrap_or(Value::Bool(false)),
        }));
    }
    Ok(Value::Array(normalized))
}

fn object_or_empty(value: Option<&Value>) -> Result<Map<String, Value>, StoreError> {
    match value {
        None => Ok(Map::new()),
        Some(Value::Object(map)) => Ok(map.clone()),
        Some(_) => Err(StoreError::invalid("Expected a settings object")),
    }
}

fn required_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, StoreError> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::invalid(format!("Invalid {key}")))
}

fn absolutize(path: &Path) -> std::path::PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| Path::new(".").to_path_buf())
            .join(path)
    }
}
