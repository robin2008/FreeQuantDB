use std::fs;
use std::path::Path;

use fqdb_store::initialize_sqlite;
use rusqlite::Connection;
use serde_json::{json, Map, Value};

use crate::error::Result;
use crate::files;
use crate::manifest;
use crate::paths::{checked, readable, stamp_file};
use crate::scan;

pub fn adopt_all(root: &Path) -> Result<Value> {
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
        Err(_) => return Ok("missing"),
    };
    let Some((size, mtime)) = stamp_file(&path) else {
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
    let digest = file_sha256(&path)?;
    if let Some(expected) = &sha {
        if expected != &digest {
            return Ok("invalid");
        }
    }
    let (storage, info_hash, local_hash) = if let Some(magnet) = magnet {
        let identity = crate::magnet::parse_uri(magnet)?.1;
        (identity.clone(), Some(identity), None)
    } else {
        let local = format!("sha256-{digest}");
        (local.clone(), None, Some(local))
    };
    let history = checked(
        root,
        &format!(
            ".state/history/{storage}/{}",
            path.file_name().unwrap().to_string_lossy()
        ),
    )?;
    if let Some(parent) = history.parent() {
        fs::create_dir_all(parent)?;
    }
    if !history.exists() {
        let _ = fs::hard_link(&path, &history);
    }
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
    body.insert("version".into(), json!(1));
    let db = root.join(".state/state/index.sqlite3");
    let connection = Connection::open(db)?;
    connection.execute(
        "INSERT INTO entries(hash,scope,day,version,body) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(hash) DO UPDATE SET scope=excluded.scope, day=excluded.day, version=excluded.version, body=excluded.body",
        rusqlite::params![storage, scope, day, -1, serde_json::to_string(&body)?],
    )?;
    connection.execute(
        "INSERT INTO active(scope,day,hash,verified_at,mtime_ns,size) VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(scope,day) DO UPDATE SET hash=excluded.hash, verified_at=excluded.verified_at, mtime_ns=excluded.mtime_ns, size=excluded.size",
        rusqlite::params![scope, day, storage, "adopted", mtime, size as i64],
    )?;
    connection.execute(
        "INSERT INTO verified_versions(hash,verified_at,mtime_ns,size,sha256) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(hash) DO UPDATE SET verified_at=excluded.verified_at, mtime_ns=excluded.mtime_ns, size=excluded.size, sha256=excluded.sha256",
        rusqlite::params![storage, "adopted", mtime, size as i64, digest],
    )?;
    let _ = files::CHANGING;
    Ok("adopted")
}

fn file_sha256(path: &Path) -> Result<String> {
    let bytes = fs::read(path)?;
    Ok(crate::json::sha256_hex(&bytes))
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
                    None => "ok",
                };
                results.push(json!({"descriptor": descriptor, "status": status, "sha256": actual, "method": "sha256"}));
            }
            Err(_) => results.push(json!({"descriptor": descriptor, "status": "missing"})),
        }
    }
    Ok(json!({"results": results}))
}
