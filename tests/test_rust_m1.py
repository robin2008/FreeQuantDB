"""M1 checks that exercise the optional Rust backend without changing the Java default."""

from __future__ import annotations

import json
import sqlite3
import subprocess

import pytest
from filelock import FileLock, Timeout

from fqdb.backend.spring import _command, manage, selected_backend
from fqdb.config import Config
from fqdb.util import FQDBError


pytestmark = pytest.mark.skipif(
    selected_backend() != "rust",
    reason="Set FQDB_BACKEND=rust to run the M1 Rust process and store checks.",
)


def test_unimplemented_management_operation_returns_contract_error():
    with pytest.raises(FQDBError, match="Invalid management operation"):
        manage("catalog.entries", {})


def test_root_ensure_and_legacy_sqlite_initialize(empty_data_root):
    root = empty_data_root / "SYNTHETIC-rust-root"
    Config(root).ensure()
    layout = json.loads((root / ".state/layout.json").read_text())
    assert layout == {"schema_version": 3, "mode": "canonical"}
    token = json.loads((root / ".state/root-id.json").read_text())
    assert len(token) == 32

    db = root / ".state/state/index.sqlite3"
    parquet = root / "data/keep.parquet"
    catalog = root / "catalog/keep.json"
    btmeta = root / ".state/state/keep.btmeta"
    fastresume = root / ".state/state" / f"{'f' * 40}.fastresume"
    parquet.write_bytes(b"parquet")
    catalog.write_bytes(b"catalog")
    btmeta.write_bytes(b"btmeta")
    fastresume.write_bytes(b"fastresume")

    with sqlite3.connect(db) as conn:
        conn.executescript(
            """
            CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT,
                version INTEGER, body TEXT NOT NULL);
            INSERT INTO entries VALUES('aa', 'cn/stock/base', '1d', '2025-01-02', 1, '{"dataset":"cn/stock/base"}');
            """
        )
    assert manage("registry.initialize", {"path": str(db)}) is True
    backups = list(db.parent.glob("index.sqlite3.legacy-*.bak"))
    assert len(backups) == 1
    with sqlite3.connect(db) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 2
    assert parquet.read_bytes() == b"parquet"
    assert catalog.read_bytes() == b"catalog"
    assert btmeta.read_bytes() == b"btmeta"
    assert fastresume.read_bytes() == b"fastresume"


def test_root_lock_excludes_python_filelock(tmp_path):
    lock_path = tmp_path / "service.lock"
    holder = subprocess.Popen(
        [*_command(), "--hold-lock", str(lock_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "held"
        with pytest.raises(Timeout):
            FileLock(lock_path, timeout=0.3).acquire()
    finally:
        if holder.stdin:
            holder.stdin.close()
        holder.kill()
        holder.wait(timeout=5)
