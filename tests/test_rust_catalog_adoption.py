"""Java and Rust rebuild the same SQLite active index for one local package."""

from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.backend.spring import selected_backend
from fqdb.config import Config


pytestmark = pytest.mark.skipif(
    selected_backend() != "rust",
    reason="Set FQDB_BACKEND=rust to run the Java/Rust catalog adoption checks.",
)

SCOPE = "cn/stock/base/1d"
DAY = "2005-01-04"
PERIOD = "2005"


def _reset_core() -> None:
    from fqdb.backend import spring

    spring.core.close()
    spring.core.after_fork()


@pytest.fixture
def use_backend(monkeypatch):
    def _use(backend: str) -> None:
        _reset_core()
        monkeypatch.setenv("FQDB_BACKEND", backend)

    yield _use
    _reset_core()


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


def _adopt(use_backend, backend: str, root: Path) -> None:
    from workbench_http import Resident

    use_backend(backend)
    owner = Resident(Config(root))
    try:
        owner.client.ensure()
    finally:
        owner.close()
        _reset_core()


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


def test_java_and_rust_adoption_rebuild_the_same_sqlite_index(tmp_path, use_backend):
    java_root = tmp_path / "java"
    rust_root = tmp_path / "rust"
    _write_fixture(java_root)
    _write_fixture(rust_root)
    before = hashlib.sha256((java_root / "data" / SCOPE / "2005" / "2005.parquet").read_bytes()).hexdigest()
    _adopt(use_backend, "java", java_root)
    _adopt(use_backend, "rust", rust_root)
    java_index = _index(java_root)
    rust_index = _index(rust_root)
    assert java_index["parquet"] == before
    assert rust_index["parquet"] == before
    assert java_index["btmeta"] == rust_index["btmeta"] == []
    assert java_index["fastresume"] == rust_index["fastresume"] == []
    assert java_index["active"] == rust_index["active"]
    assert java_index["entries"] == rust_index["entries"]
    assert java_index["active"]


def _rust(use_backend, operation, **args):
    from fqdb.backend import spring

    use_backend("rust")
    try:
        return spring.manage(operation, args)
    finally:
        _reset_core()


def test_rust_scan_reads_zstd_and_timestamp_columns(tmp_path, use_backend):
    root = tmp_path / "scan"
    Config(root)
    data = root / "data" / SCOPE / "2005" / "2005.parquet"
    data.parent.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": pa.array(
                    [datetime.fromisoformat(DAY), datetime.fromisoformat(DAY)],
                    type=pa.timestamp("us"),
                ),
                "close": [1.0, 2.0],
            }
        ),
        data,
        compression="zstd",
    )
    catalog = root / "catalog" / SCOPE
    (catalog / "2005").mkdir(parents=True)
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
                "sha256": hashlib.sha256(data.read_bytes()).hexdigest(),
            }
        ),
        encoding="utf-8",
    )
    scanned = _rust(use_backend, "catalog.scan_files", root=str(root), readonly=True)["value"]
    package = scanned["packages"][0]
    assert package["local_status"] == "available"
    assert package["observed"]["data_days"] == 1
    assert package["coverage_status"] == "verified"


def test_rust_range_and_child_scope_filters(tmp_path, use_backend):
    root = tmp_path / "range"
    Config(root)
    parent = root / "catalog" / SCOPE
    child = parent / "child"
    (parent / "2005").mkdir(parents=True)
    (parent / "2006").mkdir(parents=True)
    (child / "2005").mkdir(parents=True)
    body = {
        "schema_version": 6,
        "name": "Synthetic stock bars",
        "fields": ["instrument", "trading_date", "close"],
        "instrument_column": "instrument",
        "time_column": "trading_date",
    }
    (parent / "index.json").write_text(json.dumps(body), encoding="utf-8")
    (child / "index.json").write_text(json.dumps(body), encoding="utf-8")
    package = {
        "start_date": "2005-01-01",
        "end_date": "2005-12-31",
        "rows": 1,
        "data_days": 1,
        "size_bytes": 1,
        "daily_rows": {DAY: 1},
    }
    (parent / "2005" / "2005.parquet.json").write_text(json.dumps(package), encoding="utf-8")
    (parent / "2006" / "2006.parquet.json").write_text(
        json.dumps(
            {
                **package,
                "start_date": "2006-01-01",
                "end_date": "2006-12-31",
                "daily_rows": {"2006-01-04": 1},
            }
        ),
        encoding="utf-8",
    )
    (child / "2005" / "2005.parquet.json").write_text(json.dumps(package), encoding="utf-8")
    ranged = _rust(
        use_backend,
        "catalog.read_range",
        root=str(root),
        scope=SCOPE,
        start="2005-01-01",
        end="2005-12-31",
    )["value"]
    assert [row["path"] for row in ranged[1]] == [f"{SCOPE}/2005/2005.parquet.json"]
    scanned = _rust(use_backend, "catalog.scan_files", root=str(root), scope=SCOPE, readonly=True)["value"]
    assert [row["path"] for row in scanned["packages"]] == [
        f"{SCOPE}/2005/2005.parquet.json",
        f"{SCOPE}/2006/2006.parquet.json",
    ]


def test_magnet_only_package_is_not_marked_verified(tmp_path, use_backend):
    root = tmp_path / "magnet"
    _write_fixture(root)
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body.pop("sha256")
    body["magnet"] = "magnet:?xt=urn:btih:" + "ab" * 20
    descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "rust", root)
    assert _index(root)["active"] == []
    verified = _rust(
        use_backend,
        "package.verify_hashes",
        root=str(root),
        descriptors=[f"{SCOPE}/2005/2005.parquet.json"],
    )
    assert verified["results"][0]["status"] == "unavailable"


def test_replacement_content_gets_a_new_version_slot(tmp_path, use_backend):
    java_root = tmp_path / "java"
    rust_root = tmp_path / "rust"
    _write_fixture(java_root)
    _write_fixture(rust_root)
    _adopt(use_backend, "java", java_root)
    _adopt(use_backend, "rust", rust_root)
    for root in (java_root, rust_root):
        data = root / "data" / SCOPE / "2005" / "2005.parquet"
        pq.write_table(
            pa.table(
                {
                    "instrument": ["synthetic-a", "synthetic-b"],
                    "trading_date": [date.fromisoformat(DAY)] * 2,
                    "close": [3.0, 4.0],
                }
            ),
            data,
        )
        descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
        body = json.loads(descriptor.read_text(encoding="utf-8"))
        body["sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
        body["size_bytes"] = data.stat().st_size
        descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "java", java_root)
    _adopt(use_backend, "rust", rust_root)
    java_index = _index(java_root)
    rust_index = _index(rust_root)
    assert java_index["active"] == rust_index["active"]
    assert java_index["entries"] == rust_index["entries"]
    assert len({row[3] for row in rust_index["entries"]}) == 2


def test_readoption_is_idempotent_and_keeps_the_same_slot(tmp_path, use_backend):
    java_root = tmp_path / "java"
    rust_root = tmp_path / "rust"
    _write_fixture(java_root)
    _write_fixture(rust_root)
    _adopt(use_backend, "java", java_root)
    _adopt(use_backend, "rust", rust_root)
    first_java = _index(java_root)
    first_rust = _index(rust_root)
    _adopt(use_backend, "java", java_root)
    _adopt(use_backend, "rust", rust_root)
    assert _index(java_root) == first_java
    assert _index(rust_root) == first_rust
    assert first_java["entries"] == first_rust["entries"]


def test_ordinary_update_keeps_the_previous_history_file(tmp_path, use_backend):
    root = tmp_path / "update"
    _write_fixture(root)
    _adopt(use_backend, "rust", root)
    before = _index(root)
    data = root / "data" / SCOPE / "2005" / "2005.parquet"
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": [date.fromisoformat(DAY)] * 2,
                "close": [8.0, 9.0],
            }
        ),
        data,
    )
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body["sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    body["size_bytes"] = data.stat().st_size
    descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "rust", root)
    after = _index(root)
    assert after["active"][0][2] != before["active"][0][2]
    assert len(after["entries"]) == 2
    old_hash = before["active"][0][2]
    assert (root / ".state/history" / old_hash / "2005.parquet").exists()
    assert data.exists()


def test_magnet_only_refresh_does_not_drop_an_adopted_package(tmp_path, use_backend):
    root = tmp_path / "published"
    _write_fixture(root)
    _adopt(use_backend, "rust", root)
    before = _index(root)
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body.pop("sha256")
    body["magnet"] = "magnet:?xt=urn:btih:" + "ab" * 20
    descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "rust", root)
    assert _index(root)["active"] == before["active"]
    assert (root / "data" / SCOPE / "2005" / "2005.parquet").exists()


def test_failed_verification_invalidates_the_active_row(tmp_path, use_backend):
    root = tmp_path / "invalid"
    _write_fixture(root)
    _adopt(use_backend, "rust", root)
    assert _index(root)["active"]
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body["sha256"] = "0" * 64
    descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "rust", root)
    assert _index(root)["active"] == []
