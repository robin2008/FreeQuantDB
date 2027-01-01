use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fqdb_store::initialize_sqlite;
use rusqlite::{Connection, OptionalExtension};
use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::files;
use crate::manifest;
use crate::paths::{checked, readable, stamp_file};
use crate::scan;

pub fn adopt_all(root: &Path) -> Result<Value> {
    adopt_all_until(root, None)
}

pub fn adopt_all_until(root: &Path, stop: Option<&AtomicBool>) -> Result<Value> {
    wait_for_test_delay(root, stop);
    initialize_sqlite(
        root.join(".state/state/index.sqlite3")
            .to_str()
            .unwrap_or(""),
    )?;
    let scanned = scan::scan(
        json!({"root": root.to_string_lossy(), "readonly": true})
            .as_object()
            .unwrap(),
    )?;
    let mut adopted = 0;
    let mut skipped = 0;
    let mut missing = 0;
    if let Some(packages) = scanned.get("packages").and_then(Value::as_array) {
        for package in packages {
            if stop.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
                break;
            }
            match adopt_one(root, package)? {
                "adopted" => adopted += 1,
                "missing" => missing += 1,
                _ => skipped += 1,
            }
        }
    }
    Ok(json!({"adopted": adopted, "missing": missing, "skipped": skipped}))
}

fn adopt_one(root: &Path, package: &Value) -> Result<&'static str> {
    let descriptor = package.as_object().cloned().unwrap_or_default();
    let scope = descriptor
        .get("scope")
        .and_then(Value::as_str)
        .unwrap_or("");
    let period = descriptor
        .get("period")
        .and_then(Value::as_str)
        .unwrap_or("");
    let file = descriptor.get("file").and_then(Value::as_str).unwrap_or("");
    let bounds = manifest::bounds_str(period)?;
    let day = if bounds.kind == "day" {
        bounds.start.to_string()
    } else {
        format!("{}:{period}", bounds.kind)
    };
    let path = match readable(root, file) {
        Ok(path) => path,
        Err(_) => {
            invalidate_active(root, scope, &day)?;
            return Ok("missing");
        }
    };
    if stamp_file(&path).is_none() {
        invalidate_active(root, scope, &day)?;
        return Ok("missing");
    };
    let magnet = descriptor
        .get("magnet")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    let sha = descriptor
        .get("sha256")
        .and_then(Value::as_str)
        .map(|text| text.to_ascii_lowercase());
    if magnet.is_none() && sha.is_none() {
        return Ok("skipped");
    }
    if magnet.is_some() && sha.is_none() {
        // Magnet parsing stays syntactic. Without a payload digest or torrent
        // metadata, the package cannot be newly recorded as verified. An
        // already published identity stays in place.
        let _ = crate::magnet::parse_uri(magnet.unwrap())?;
        return Ok("skipped");
    }
    let current_digest = file_sha256(&path)?;
    let storage_hint = if let Some(magnet) = magnet {
        crate::magnet::parse_uri(magnet)?.1
    } else {
        format!("sha256-{current_digest}")
    };
    if let Some(expected) = &sha {
        if expected != &current_digest {
            invalidate_active_hash(root, scope, &day, Some(&storage_hint))?;
            return Ok("invalid");
        }
    }
    if cache_valid(root, scope, &day, &storage_hint, sha.as_deref(), &path)? {
        return Ok("adopted");
    }
    let history = checked(
        root,
        &format!(
            ".state/history/{storage_hint}/{}",
            path.file_name().unwrap().to_string_lossy()
        ),
    )?;
    if let Some(parent) = history.parent() {
        fs::create_dir_all(parent)?;
    }
    if history.exists() {
        let history_digest = file_sha256(&history)?;
        if history_digest != current_digest {
            fs::remove_file(&history)?;
        }
    }
    if !history.exists() && fs::hard_link(&path, &history).is_err() {
        fs::copy(&path, &history)?;
    }
    if !history.is_file() {
        return fail("Adopted package history file was not installed");
    }
    if file_sha256(&history)? != current_digest {
        return fail("Adopted package history file does not match the local payload");
    }
    let digest = current_digest;
    let Some((size, mtime)) = stamp_file(&history) else {
        invalidate_active(root, scope, &day)?;
        return Ok("missing");
    };
    let (storage, info_hash, local_hash) = if let Some(magnet) = magnet {
        let identity = crate::magnet::parse_uri(magnet)?.1;
        (identity.clone(), Some(identity), None)
    } else {
        let local = format!("sha256-{digest}");
        (local.clone(), None, Some(local))
    };
    let mut body = Map::new();
    body.insert("scope".into(), json!(scope));
    body.insert("period".into(), json!(period));
    body.insert("period_kind".into(), json!(bounds.kind));
    body.insert("trading_date".into(), json!(bounds.start.to_string()));
    body.insert("start_date".into(), json!(bounds.start.to_string()));
    body.insert("end_date".into(), json!(bounds.end.to_string()));
    body.insert("file".into(), json!(file));
    body.insert(
        "magnet".into(),
        magnet.map(|text| json!(text)).unwrap_or(Value::Null),
    );
    body.insert(
        "info_hash".into(),
        info_hash.map(|text| json!(text)).unwrap_or(Value::Null),
    );
    if let Some(local) = local_hash {
        body.insert("local_hash".into(), json!(local));
    }
    body.insert("size".into(), json!(size));
    body.insert(
        "sha256".into(),
        if magnet.is_some() {
            Value::Null
        } else {
            json!(digest)
        },
    );
    body.insert("schema_version".into(), json!(2));
    body.insert("format_version".into(), json!(2));
    let db = root.join(".state/state/index.sqlite3");
    let mut connection = Connection::open(db)?;
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let slot = version_slot(&transaction, scope, &day, &storage)?;
    body.insert("version".into(), json!(slot.abs()));
    let activate = should_activate(&transaction, scope, &day, slot)?;
    transaction.execute(
        "INSERT INTO entries(hash,scope,day,version,body) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(hash) DO UPDATE SET scope=excluded.scope, day=excluded.day, version=excluded.version, body=excluded.body",
        rusqlite::params![storage, scope, day, slot, serde_json::to_string(&body)?],
    )?;
    if activate {
        transaction.execute(
            "INSERT INTO active(scope,day,hash,verified_at,mtime_ns,size) VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(scope,day) DO UPDATE SET hash=excluded.hash, verified_at=excluded.verified_at, mtime_ns=excluded.mtime_ns, size=excluded.size",
            rusqlite::params![scope, day, storage, "adopted", mtime, size as i64],
        )?;
    }
    transaction.execute(
        "INSERT INTO verified_versions(hash,verified_at,mtime_ns,size,sha256) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(hash) DO UPDATE SET verified_at=excluded.verified_at, mtime_ns=excluded.mtime_ns, size=excluded.size, sha256=excluded.sha256",
        rusqlite::params![storage, "adopted", mtime, size as i64, digest],
    )?;
    transaction.commit()?;
    let _ = files::CHANGING;
    Ok("adopted")
}

fn file_sha256(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .fold(String::new(), |mut out, byte| {
            use std::fmt::Write;
            let _ = write!(out, "{byte:02x}");
            out
        }))
}

fn cache_valid(
    root: &Path,
    scope: &str,
    day: &str,
    hash: &str,
    expected_sha: Option<&str>,
    path: &Path,
) -> Result<bool> {
    let db = root.join(".state/state/index.sqlite3");
    if !db.exists() {
        return Ok(false);
    }
    let Some((size, mtime)) = stamp_file(path) else {
        return Ok(false);
    };
    let connection = Connection::open(db)?;
    let active: Option<(String, i64, i64)> = connection
        .query_row(
            "SELECT hash, size, mtime_ns FROM active WHERE scope=?1 AND day=?2",
            rusqlite::params![scope, day],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((active_hash, active_size, active_mtime)) = active else {
        return Ok(false);
    };
    if active_hash != hash || active_size != size as i64 || active_mtime != mtime {
        return Ok(false);
    }
    if let Some(expected) = expected_sha {
        let stored: Option<String> = connection
            .query_row(
                "SELECT sha256 FROM verified_versions WHERE hash=?1",
                [hash],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != Some(expected) {
            return Ok(false);
        }
    }
    let history = root
        .join(".state/history")
        .join(hash)
        .join(path.file_name().unwrap_or_default());
    Ok(stamp_file(&history) == Some((size, mtime)))
}

fn should_activate(
    connection: &rusqlite::Transaction<'_>,
    scope: &str,
    day: &str,
    slot: i64,
) -> Result<bool> {
    let current: Option<i64> = connection
        .query_row(
            "SELECT entries.version FROM active JOIN entries ON entries.hash=active.hash
             WHERE active.scope=?1 AND active.day=?2",
            rusqlite::params![scope, day],
            |row| row.get(0),
        )
        .optional()?;
    Ok(current.is_none_or(|previous| compare_slot(previous, slot) <= 0))
}

fn compare_slot(left: i64, right: i64) -> i64 {
    match left.abs().cmp(&right.abs()) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Greater => 1,
        std::cmp::Ordering::Equal => (left < 0) as i64 - (right < 0) as i64,
    }
}

fn version_slot(
    connection: &rusqlite::Transaction<'_>,
    scope: &str,
    day: &str,
    hash: &str,
) -> Result<i64> {
    let existing: Option<i64> = connection
        .query_row("SELECT version FROM entries WHERE hash=?1", [hash], |row| {
            row.get(0)
        })
        .optional()?;
    if let Some(slot) = existing {
        return Ok(slot);
    }
    let latest: i64 = connection.query_row(
        "SELECT COALESCE(MAX(ABS(version)), 0) FROM entries WHERE scope=?1 AND day=?2",
        rusqlite::params![scope, day],
        |row| row.get(0),
    )?;
    Ok(-(latest + 1))
}

fn invalidate_active(root: &Path, scope: &str, day: &str) -> Result<()> {
    invalidate_active_hash(root, scope, day, None)
}

fn invalidate_active_hash(root: &Path, scope: &str, day: &str, hash: Option<&str>) -> Result<()> {
    let db = root.join(".state/state/index.sqlite3");
    if !db.exists() {
        return Ok(());
    }
    let connection = Connection::open(db)?;
    match hash {
        Some(hash) => {
            connection.execute(
                "DELETE FROM active WHERE scope=?1 AND day=?2 AND hash=?3",
                rusqlite::params![scope, day, hash],
            )?;
        }
        None => {
            connection.execute(
                "DELETE FROM active WHERE scope=?1 AND day=?2",
                rusqlite::params![scope, day],
            )?;
        }
    }
    Ok(())
}

pub fn digest_batch(root: &Path, paths: &[String]) -> Result<Value> {
    let mut results = Vec::new();
    let mut bytes_read = 0u64;
    for relative in paths {
        match readable(root, relative) {
            Ok(path) => {
                let digest = file_sha256(&path)?;
                let size = fs::metadata(&path)?.len();
                bytes_read += size;
                results.push(
                    json!({"path": relative, "status": "ok", "sha256": digest, "bytes_read": size}),
                );
            }
            Err(_) => results.push(json!({"path": relative, "status": "missing"})),
        }
    }
    Ok(json!({"results": results, "bytes_read": bytes_read}))
}

fn wait_for_test_delay(root: &Path, stop: Option<&AtomicBool>) {
    let marker = root.join(".state/catalog/adopt-delay");
    if !marker.is_file() {
        return;
    }
    for _ in 0..600 {
        if stop.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

pub fn verify_hashes(root: &Path, descriptors: &[String]) -> Result<Value> {
    let mut results = Vec::new();
    for descriptor in descriptors {
        let package = files::package_file(root, descriptor)?;
        let file = package.get("file").and_then(Value::as_str).unwrap_or("");
        let expected = package.get("sha256").and_then(Value::as_str);
        match readable(root, file) {
            Ok(path) => {
                let actual = file_sha256(&path)?;
                let status = match expected {
                    Some(expected) if expected.eq_ignore_ascii_case(&actual) => "ok",
                    Some(_) => "mismatch",
                    None => "unavailable",
                };
                results.push(json!({"descriptor": descriptor, "status": status, "sha256": actual, "method": "sha256"}));
            }
            Err(_) => results.push(json!({"descriptor": descriptor, "status": "missing"})),
        }
    }
    Ok(json!({"results": results}))
}
