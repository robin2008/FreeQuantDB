"""Java and Rust rebuild the same SQLite active index for one local package."""

from datetime import date
import hashlib
import json
import os
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.config import Config


SCOPE = "cn/stock/base/1d"
DAY = "2005-01-04"
PERIOD = "2005"


def _write_fixture(root: Path) -> None:
    Config(root)
    data = root / "data" / SCOPE / "2005" / "2005.parquet"
    data.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": [date.fromisoformat(DAY)] * 2,
                "close": [1.0, 2.0],
            }
        ),
        data,
    )
    digest = hashlib.sha256(data.read_bytes()).hexdigest()
    catalog = root / "catalog" / SCOPE
    catalog.mkdir(parents=True, exist_ok=True)
    (catalog / "index.json").write_text(
        json.dumps(
            {
                "schema_version": 6,
                "name": "Synthetic stock bars",
                "fields": ["instrument", "trading_date", "close"],
                "instrument_column": "instrument",
                "time_column": "trading_date",
            }
        ),
        encoding="utf-8",
    )
    (catalog / "2005").mkdir(parents=True, exist_ok=True)
    (catalog / "2005" / "2005.parquet.json").write_text(
        json.dumps(
            {
                "start_date": "2005-01-01",
                "end_date": "2005-12-31",
                "rows": 2,
                "instruments": 2,
                "data_days": 1,
                "size_bytes": data.stat().st_size,
                "daily_rows": {DAY: 2},
                "sha256": digest,
            }
        ),
        encoding="utf-8",
    )


def _adopt(backend: str, root: Path) -> None:
    from fqdb.backend import spring
    from fqdb.config import Config
    from workbench_http import Resident

    previous = os.environ.get("FQDB_BACKEND")
    spring.core.close()
    spring.core.after_fork()
    os.environ["FQDB_BACKEND"] = backend
    owner = Resident(Config(root))
    try:
        owner.client.ensure()
    finally:
        owner.close()
        spring.core.close()
        spring.core.after_fork()
        if previous is None:
            os.environ.pop("FQDB_BACKEND", None)
        else:
            os.environ["FQDB_BACKEND"] = previous


def _index(root: Path) -> dict:
    db = root / ".state/state/index.sqlite3"
    connection = sqlite3.connect(db)
    try:
        active = connection.execute(
            "SELECT scope, day, hash, size FROM active ORDER BY scope, day"
        ).fetchall()
        entries = connection.execute(
            "SELECT hash, scope, day, version FROM entries ORDER BY hash"
        ).fetchall()
    finally:
        connection.close()
    parquet = root / "data" / SCOPE / "2005" / "2005.parquet"
    return {
        "active": active,
        "entries": entries,
        "parquet": hashlib.sha256(parquet.read_bytes()).hexdigest(),
        "btmeta": sorted(path.name for path in root.rglob("*.btmeta")),
        "fastresume": sorted(path.name for path in root.rglob("*.fastresume")),
    }


def test_java_and_rust_adoption_rebuild_the_same_sqlite_index(tmp_path):
    java_root = tmp_path / "java"
    rust_root = tmp_path / "rust"
    _write_fixture(java_root)
    _write_fixture(rust_root)
    before = hashlib.sha256((java_root / "data" / SCOPE / "2005" / "2005.parquet").read_bytes()).hexdigest()
    _adopt("java", java_root)
    _adopt("rust", rust_root)
    java_index = _index(java_root)
    rust_index = _index(rust_root)
    assert java_index["parquet"] == before
    assert rust_index["parquet"] == before
    assert java_index["btmeta"] == rust_index["btmeta"] == []
    assert java_index["fastresume"] == rust_index["fastresume"] == []
    assert java_index["active"] == rust_index["active"]
    assert java_index["entries"] == rust_index["entries"]
    assert java_index["active"]
