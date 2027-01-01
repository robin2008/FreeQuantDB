"""Java and Rust rebuild the same SQLite active index for one local package."""

from datetime import date, datetime
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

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
        verified = connection.execute(
            "SELECT hash, verified_at, mtime_ns, size, sha256 FROM verified_versions ORDER BY hash"
        ).fetchall()
    finally:
        connection.close()
    parquet = root / "data" / SCOPE / "2005" / "2005.parquet"
    return {
        "active": active,
        "entries": entries,
        "verified": verified,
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
                    [
                        datetime.fromisoformat("2005-01-04T01:00:00"),
                        datetime.fromisoformat("2005-01-04T23:00:00"),
                    ],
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
    scanned = _rust(use_backend, "catalog.scan_files", root=str(root), readonly=False)["value"]
    package = scanned["packages"][0]
    assert package["local_status"] == "available"
    assert package["observed"]["data_days"] == 1
    index = json.loads((catalog / "index.json").read_text(encoding="utf-8"))
    index["archive_timezone"] = "Asia/Shanghai"
    (catalog / "index.json").write_text(json.dumps(index), encoding="utf-8")
    rescanned = _rust(use_backend, "catalog.scan_files", root=str(root), readonly=True)["value"]
    assert rescanned["packages"][0]["observed"]["data_days"] == 2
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
        "provided_range": {"start_date": "2005-01-01", "end_date": "2005-12-31"},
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
    scanned = _rust(use_backend, "catalog.scan_files", root=str(root), scope=SCOPE, readonly=True)["value"]
    assert [row["path"] for row in scanned["packages"]] == [
        f"{SCOPE}/2005/2005.parquet.json",
        f"{SCOPE}/2006/2006.parquet.json",
    ]
    (parent / "2006" / "2006.parquet.json").write_text("{", encoding="utf-8")
    ranged = _rust(
        use_backend,
        "catalog.read_range",
        root=str(root),
        scope=SCOPE,
        start="2005-01-01",
        end="2005-12-31",
    )["value"]
    assert [row["path"] for row in ranged[1]] == [f"{SCOPE}/2005/2005.parquet.json"]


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
    replacement = data.with_suffix(".parquet.next")
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": [date.fromisoformat(DAY)] * 2,
                "close": [8.0, 9.0],
            }
        ),
        replacement,
    )
    os.replace(replacement, data)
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
    history = root / ".state/history" / old_hash / "2005.parquet"
    assert history.exists()
    assert hashlib.sha256(history.read_bytes()).hexdigest() == before["verified"][0][4]
    assert data.exists()


def test_rejected_payload_keeps_the_previous_history(tmp_path, use_backend):
    root = tmp_path / "rejected"
    _write_fixture(root)
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body["magnet"] = "magnet:?xt=urn:btih:" + "cd" * 20
    descriptor.write_text(json.dumps(body), encoding="utf-8")
    _adopt(use_backend, "rust", root)
    before = _index(root)
    identity = before["active"][0][2]
    history = root / ".state/history" / identity / "2005.parquet"
    original = hashlib.sha256(history.read_bytes()).hexdigest()
    data = root / "data" / SCOPE / "2005" / "2005.parquet"
    replacement = data.with_suffix(".parquet.next")
    replacement.write_bytes(data.read_bytes() + b"changed")
    os.replace(replacement, data)
    _adopt(use_backend, "rust", root)
    assert history.exists()
    assert hashlib.sha256(history.read_bytes()).hexdigest() == original


def test_concurrent_scans_keep_the_newer_package_active(tmp_path, use_backend):
    root = tmp_path / "concurrent"
    _write_fixture(root)
    _adopt(use_backend, "rust", root)
    data = root / "data" / SCOPE / "2005" / "2005.parquet"
    replacement = data.with_suffix(".parquet.next")
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": [date.fromisoformat(DAY)] * 2,
                "close": [3.0, 4.0],
            }
        ),
        replacement,
    )
    os.replace(replacement, data)
    descriptor = root / "catalog" / SCOPE / "2005" / "2005.parquet.json"
    body = json.loads(descriptor.read_text(encoding="utf-8"))
    body["sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    body["size_bytes"] = data.stat().st_size
    descriptor.write_text(json.dumps(body), encoding="utf-8")

    script = (
        "from fqdb.backend import spring\n"
        f"spring.manage('package.adopt_batch', {{'root': {str(root)!r}}})\n"
    )

    def _adopt_process():
        env = os.environ.copy()
        env["FQDB_BACKEND"] = "rust"
        env["FQDB_AUTOSTART"] = "0"
        completed = __import__("subprocess").run(
            [__import__("sys").executable, "-c", script],
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
        assert completed.returncode == 0, completed.stderr

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: _adopt_process(), range(2)))
    active = _index(root)["active"][0][2]
    assert active == "sha256-" + body["sha256"]


def test_slow_startup_adoption_still_serves_health(tmp_path, use_backend):
    from workbench_http import Resident

    root = tmp_path / "slow"
    _write_fixture(root)
    delay = root / ".state/catalog"
    delay.mkdir(parents=True, exist_ok=True)
    (delay / "adopt-delay").write_text("1", encoding="utf-8")
    use_backend("rust")
    started = time.monotonic()
    owner = Resident(Config(root))
    try:
        endpoint = owner.client.ensure()
        assert endpoint["url"]
        assert time.monotonic() - started < 20
    finally:
        owner.close()
        _reset_core()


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


def test_catalog_location_rejects_a_missing_hostname(use_backend):
    with pytest.raises(Exception):
        _rust(use_backend, "catalog.location", source="https://:443/index.json")
    located = _rust(use_backend, "catalog.location", source="https://[::1]/catalog/index.json")
    assert located in ("https://[::1]/catalog", {"value": "https://[::1]/catalog"})


def test_easytier_import_rejects_non_text_network_name(tmp_path, use_backend):
    root = tmp_path / "easytier"
    Config(root)
    source = tmp_path / "easytier.json"
    source.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "bootstrap": ["tcp://127.0.0.1:11010"],
                "network_name": 42,
                "network_secret": "secret",
                "ipv4_subnet": "10.20.0.0/16",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(Exception):
        _rust(
            use_backend,
            "catalog.import_files",
            root=str(root),
            source=str(source),
        )
    assert not (root / "catalog" / "easytier.json").exists()
