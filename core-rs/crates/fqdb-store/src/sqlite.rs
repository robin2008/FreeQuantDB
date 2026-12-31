use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OpenFlags};

use crate::error::StoreError;

pub const SCHEMA_VERSION: i32 = 2;

const V2_SCHEMA_SQL: &[&str] = &[
    "PRAGMA journal_mode=WAL",
    "CREATE TABLE IF NOT EXISTS dataset_patterns(id TEXT PRIMARY KEY, rules TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(scope,day,version))",
    "CREATE TABLE IF NOT EXISTS active(scope TEXT NOT NULL, day TEXT NOT NULL, hash TEXT NOT NULL, verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(scope,day))",
    "CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,body TEXT NOT NULL,status TEXT,reason TEXT,progress REAL DEFAULT 0,attempts INTEGER DEFAULT 0,updated_at TEXT,next_retry REAL DEFAULT 0,metrics TEXT DEFAULT '{}')",
    "CREATE TABLE IF NOT EXISTS hidden_task_history(id TEXT PRIMARY KEY)",
    "CREATE INDEX IF NOT EXISTS active_hash ON active(hash)",
    "CREATE INDEX IF NOT EXISTS tasks_updated_id ON tasks(updated_at DESC,id)",
    "CREATE INDEX IF NOT EXISTS tasks_retry ON tasks(status,next_retry)",
    "CREATE INDEX IF NOT EXISTS tasks_status_id ON tasks(status,id)",
    "CREATE TABLE IF NOT EXISTS reports(id INTEGER PRIMARY KEY,created_at TEXT,body TEXT)",
    "CREATE TABLE IF NOT EXISTS local_removals(id TEXT PRIMARY KEY)",
    "CREATE TABLE IF NOT EXISTS verified_versions(hash TEXT PRIMARY KEY,verified_at TEXT,mtime_ns INTEGER,size INTEGER,sha256 TEXT)",
    "CREATE TABLE IF NOT EXISTS bt_verified_versions(hash TEXT PRIMARY KEY)",
    "CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY,body TEXT,next_run REAL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS subscription_packages(id TEXT PRIMARY KEY,body TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS entries_scope ON entries(scope,day)",
];

pub fn initialize(filename: &str) -> Result<bool, StoreError> {
    if filename.is_empty() {
        return Err(StoreError::invalid("Invalid database path"));
    }
    let path = absolutize(Path::new(filename));
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut legacy_reason = None;
    if path.is_file() && fs::metadata(&path)?.len() > 0 {
        let connection = open(&path)?;
        let version = pragma_int(&connection, "PRAGMA user_version")?;
        if version > SCHEMA_VERSION {
            return Err(StoreError::invalid(format!(
                "Unsupported index.sqlite3 schema version {version} (supported: {SCHEMA_VERSION})"
            )));
        }
        if version == SCHEMA_VERSION {
            create_v2_schema(&connection)?;
            return Ok(true);
        }
        if has_user_tables(&connection)? {
            legacy_reason = detect_incompatible_legacy_state(&connection)?;
        }
        if legacy_reason.is_none() {
            create_v2_schema(&connection)?;
            connection.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
            return Ok(true);
        }
        let _ = connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
    }

    if let Some(reason) = legacy_reason {
        let backup = backup_legacy_database(&path)?;
        eprintln!(
            "[fqdb] Unsupported legacy index.sqlite3 ({reason}); backed up to {} and rebuilding v{SCHEMA_VERSION} runtime index (raw data files and BT metadata are preserved).",
            backup.file_name().and_then(|name| name.to_str()).unwrap_or("index.sqlite3.legacy.bak")
        );
    }

    let connection = open(&path)?;
    create_v2_schema(&connection)?;
    connection.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
    Ok(true)
}

fn open(path: &Path) -> Result<Connection, StoreError> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
    )?;
    connection.busy_timeout(std::time::Duration::from_secs(30))?;
    Ok(connection)
}

fn create_v2_schema(connection: &Connection) -> Result<(), StoreError> {
    for sql in V2_SCHEMA_SQL {
        connection.execute_batch(sql)?;
    }
    Ok(())
}

fn backup_legacy_database(path: &Path) -> Result<PathBuf, StoreError> {
    let stamp = backup_stamp();
    let base = format!(
        "{}.legacy-{stamp}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("index.sqlite3")
    );
    let mut backup = path.with_file_name(format!("{base}.bak"));
    let mut suffix = 1;
    while backup.exists() {
        backup = path.with_file_name(format!("{base}-{suffix}.bak"));
        suffix += 1;
    }
    if fs::rename(path, &backup).is_err() {
        fs::rename(path, &backup)?;
    }
    let wal = path.with_file_name(format!(
        "{}-wal",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("index.sqlite3")
    ));
    let shm = path.with_file_name(format!(
        "{}-shm",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("index.sqlite3")
    ));
    let _ = fs::remove_file(wal);
    let _ = fs::remove_file(shm);
    Ok(backup)
}

fn detect_incompatible_legacy_state(connection: &Connection) -> Result<Option<String>, StoreError> {
    if has_table(connection, "entries")? {
        if !has_column(connection, "entries", "scope")?
            || has_column(connection, "entries", "dataset")?
            || has_column(connection, "entries", "frequency")?
        {
            return Ok(Some("legacy entries table columns".into()));
        }
        if has_any_row(
            connection,
            "SELECT 1 FROM entries WHERE NOT json_valid(body) OR json_extract(body,'$.scope') IS NULL OR trim(CAST(json_extract(body,'$.scope') AS TEXT))='' OR json_type(body,'$.dataset') IS NOT NULL OR json_type(body,'$.frequency') IS NOT NULL LIMIT 1",
        )? {
            return Ok(Some("legacy entries JSON payload".into()));
        }
    }
    if has_table(connection, "active")?
        && (!has_column(connection, "active", "scope")?
            || has_column(connection, "active", "dataset")?
            || has_column(connection, "active", "frequency")?)
    {
        return Ok(Some("legacy active table columns".into()));
    }
    if has_table(connection, "verified_versions")?
        && !has_column(connection, "verified_versions", "sha256")?
    {
        return Ok(Some("legacy verified_versions table columns".into()));
    }
    if has_table(connection, "datasets")?
        && has_any_row(
            connection,
            "SELECT 1 FROM datasets WHERE NOT json_valid(body) OR (json_type(body,'$.frequencies')='array' AND json_type(body,'$.market_contract') IS NULL) LIMIT 1",
        )?
    {
        return Ok(Some("legacy parent dataset registry".into()));
    }
    if has_table(connection, "subscriptions")?
        && has_any_row(
            connection,
            "SELECT 1 FROM subscriptions WHERE body IS NOT NULL AND (NOT json_valid(body) OR json_type(body,'$.dataset') IS NOT NULL OR json_type(body,'$.frequency') IS NOT NULL OR (id<>'catalog' AND (json_extract(body,'$.scope') IS NULL OR trim(CAST(json_extract(body,'$.scope') AS TEXT))=''))) LIMIT 1",
        )?
    {
        return Ok(Some("legacy subscription payload".into()));
    }
    if has_table(connection, "tasks")?
        && has_any_row(
            connection,
            "SELECT 1 FROM tasks WHERE NOT json_valid(body) OR (json_type(body,'$.entry')='object' AND (json_extract(body,'$.entry.scope') IS NULL OR trim(CAST(json_extract(body,'$.entry.scope') AS TEXT))='' OR json_type(body,'$.entry.dataset') IS NOT NULL OR json_type(body,'$.entry.frequency') IS NOT NULL)) LIMIT 1",
        )?
    {
        return Ok(Some("legacy task payload".into()));
    }
    if has_table(connection, "dataset_patterns")?
        && has_any_row(
            connection,
            "SELECT 1 FROM dataset_patterns WHERE NOT json_valid(rules) OR json_type(rules)<>'object' LIMIT 1",
        )?
    {
        return Ok(Some("legacy dataset_patterns payload".into()));
    }
    if has_table(connection, "subscription_packages")?
        && has_any_row(
            connection,
            "SELECT 1 FROM subscription_packages WHERE NOT json_valid(body) OR json_type(body)<>'object' LIMIT 1",
        )?
    {
        return Ok(Some("legacy subscription_packages payload".into()));
    }
    Ok(None)
}

fn pragma_int(connection: &Connection, sql: &str) -> Result<i32, StoreError> {
    let mut statement = connection.prepare(sql)?;
    let mut rows = statement.query([])?;
    if let Some(row) = rows.next()? {
        Ok(row.get(0)?)
    } else {
        Ok(0)
    }
}

fn has_user_tables(connection: &Connection) -> Result<bool, StoreError> {
    has_any_row(
        connection,
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1",
    )
}

fn has_table(connection: &Connection, table: &str) -> Result<bool, StoreError> {
    let mut statement =
        connection.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1")?;
    let mut rows = statement.query([table])?;
    Ok(rows.next()?.is_some())
}

fn has_any_row(connection: &Connection, sql: &str) -> Result<bool, StoreError> {
    let mut statement = connection.prepare(sql)?;
    let mut rows = statement.query([])?;
    Ok(rows.next()?.is_some())
}

fn has_column(connection: &Connection, table: &str, column: &str) -> Result<bool, StoreError> {
    let mut statement = connection.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn backup_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    // Match Java BACKUP_STAMP: yyyyMMdd'T'HHmmss'Z' in UTC.
    let datetime = time_utc(secs);
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        datetime.0, datetime.1, datetime.2, datetime.3, datetime.4, datetime.5
    )
}

fn time_utc(secs: u64) -> (i32, u32, u32, u32, u32, u32) {
    // Civil date from Unix seconds, UTC.
    let days = (secs / 86400) as i64;
    let tod = (secs % 86400) as u32;
    let hour = tod / 3600;
    let minute = (tod % 3600) / 60;
    let second = tod % 60;
    let (year, month, day) = civil_from_days(days);
    (year, month, day, hour, minute, second)
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year as i32, m as u32, d as u32)
}

fn absolutize(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    normalize(&absolute)
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}
