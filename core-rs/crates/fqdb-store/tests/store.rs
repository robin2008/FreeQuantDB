use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use fqdb_store::{handle_management, initialize_sqlite, RootFileLock, WorkerRoot};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn sqlite_rebuilds_legacy_database_and_preserves_sidecars() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let state = root.join(".state/state");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(root.join("catalog")).unwrap();
    fs::create_dir_all(root.join("data")).unwrap();
    let parquet = root.join("data/keep.parquet");
    let catalog = root.join("catalog/keep.json");
    let btmeta = state.join("keep.btmeta");
    let fastresume = state.join("ffffffffffffffffffffffffffffffffffffffff.fastresume");
    fs::write(&parquet, b"parquet").unwrap();
    fs::write(&catalog, b"catalog").unwrap();
    fs::write(&btmeta, b"btmeta").unwrap();
    fs::write(&fastresume, b"fastresume").unwrap();

    let db = state.join("index.sqlite3");
    {
        let connection = rusqlite::Connection::open(&db).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT, version INTEGER, body TEXT NOT NULL);
                 INSERT INTO entries VALUES('aa', 'cn/stock/base', '1d', '2025-01-02', 1, '{\"dataset\":\"cn/stock/base\"}');",
            )
            .unwrap();
    }

    initialize_sqlite(db.to_str().unwrap()).unwrap();
    let backups: Vec<_> = fs::read_dir(&state)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with("index.sqlite3.legacy-") && name.ends_with(".bak")
        })
        .collect();
    assert_eq!(backups.len(), 1);
    let connection = rusqlite::Connection::open(&db).unwrap();
    let version: i32 = connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 2);
    let mut columns = connection.prepare("PRAGMA table_info(entries)").unwrap();
    let names: Vec<String> = columns
        .query_map([], |row| row.get(1))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert!(names.contains(&"scope".to_string()));
    assert!(!names.contains(&"dataset".to_string()));
    assert_eq!(fs::read(&parquet).unwrap(), b"parquet");
    assert_eq!(fs::read(&catalog).unwrap(), b"catalog");
    assert_eq!(fs::read(&btmeta).unwrap(), b"btmeta");
    assert_eq!(fs::read(&fastresume).unwrap(), b"fastresume");
}

#[test]
fn sqlite_rejects_future_schema_without_backup() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("index.sqlite3");
    {
        let connection = rusqlite::Connection::open(&db).unwrap();
        connection
            .execute_batch(
                "PRAGMA user_version = 99; CREATE TABLE future_only(id INTEGER PRIMARY KEY);",
            )
            .unwrap();
    }
    let error = initialize_sqlite(db.to_str().unwrap()).unwrap_err();
    assert!(error
        .to_string()
        .contains("Unsupported index.sqlite3 schema version 99"));
    assert!(fs::read_dir(dir.path()).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains(".legacy-")));
}

#[test]
fn root_lock_excludes_a_second_holder() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("service.lock");
    let first = RootFileLock::acquire(&path).unwrap();
    let busy = RootFileLock::acquire_timeout(&path, Duration::from_millis(200));
    assert!(matches!(busy, Err(fqdb_store::StoreError::LockBusy)));
    drop(first);
    RootFileLock::acquire_timeout(&path, Duration::from_secs(1)).unwrap();
}

#[test]
fn root_lock_excludes_python_filelock() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("service.lock");
    let _held = RootFileLock::acquire(&path).unwrap();
    let python = std::env::var("FQDB_TEST_PYTHON").unwrap_or_else(|_| {
        let venv = Path::new("/workspace/.venvs/FQDB/bin/python");
        if venv.is_file() {
            venv.display().to_string()
        } else {
            "python3".into()
        }
    });
    let script = format!(
        "from filelock import FileLock, Timeout\nlock = FileLock(r'{}', timeout=0.2)\ntry:\n    lock.acquire()\n    raise SystemExit(2)\nexcept Timeout:\n    raise SystemExit(0)\n",
        path.display()
    );
    let output = Command::new(&python)
        .arg("-c")
        .arg(script)
        .output()
        .expect("python filelock probe");
    assert!(
        output.status.success(),
        "python filelock probe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn root_ensure_writes_canonical_layout_and_identity() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("data-root");
    let registry = dir.path().join("user-config.json");
    let opened = handle_management(
        "root.open",
        &json!({
            "registry": registry,
            "cwd": dir.path(),
            "default": root,
            "explicit": root,
            "process": null,
            "environment": null
        }),
    )
    .unwrap();
    let ensured = handle_management("root.ensure", &json!({"state": opened})).unwrap();
    assert_eq!(ensured["layout"], "canonical");
    let layout: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(".state/layout.json")).unwrap()).unwrap();
    assert_eq!(layout, json!({"schema_version": 3, "mode": "canonical"}));
    let token: String =
        serde_json::from_slice(&fs::read(root.join(".state/root-id.json")).unwrap()).unwrap();
    assert_eq!(token.len(), 32);
    WorkerRoot::new(&root).unwrap();
}
