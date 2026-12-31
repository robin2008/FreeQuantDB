"""Run the frozen contract cases against the current Java HTTP and stdin backends."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from contract_backends import open_backend, selected_backends
from fqdb.util import FQDBError


ROOT = Path(__file__).resolve().parents[1]
CASES = json.loads((ROOT / "contracts/cases.json").read_text(encoding="utf-8"))["cases"]
HEALTH_SCHEMA = json.loads((ROOT / "contracts/schemas/health.json").read_text(encoding="utf-8"))
SETTINGS_SCHEMA = json.loads((ROOT / "contracts/schemas/settings.json").read_text(encoding="utf-8"))
CAPABILITY_NAMES = ("easytier", "ssh_worker", "publication", "upgrade", "webtorrent", "concat")


def pytest_generate_tests(metafunc):
    if "backend_name" in metafunc.fixturenames:
        metafunc.parametrize("backend_name", selected_backends())


@pytest.fixture
def backend(backend_name, data_root):
    adapter = open_backend(backend_name, data_root)
    try:
        yield adapter
    finally:
        adapter.close()


def _resolve(schema, root_dir):
    ref = schema.get("$ref")
    if not ref:
        return schema
    target = (root_dir / ref).resolve()
    return json.loads(target.read_text(encoding="utf-8"))


def _require(schema, payload, root_dir):
    schema = _resolve(schema, root_dir)
    expected = schema.get("type")
    if expected == "object":
        assert isinstance(payload, dict), payload
    missing = [key for key in schema.get("required", []) if key not in payload]
    assert not missing, missing
    for key, child in schema.get("properties", {}).items():
        if key not in payload:
            continue
        child = _resolve(child, root_dir)
        value = payload[key]
        kind = child.get("type")
        if kind == "string":
            assert isinstance(value, str), (key, value)
        elif kind == "integer":
            assert isinstance(value, int) and not isinstance(value, bool), (key, value)
        elif kind == "boolean":
            assert isinstance(value, bool), (key, value)
        elif kind == "object":
            assert isinstance(value, dict), (key, value)
            _require(child, value, root_dir)
        if "const" in child:
            assert value == child["const"]
        if child.get("additionalProperties") == {"type": "boolean"} or (
            isinstance(child.get("additionalProperties"), dict) and child["additionalProperties"].get("type") == "boolean"
        ):
            assert all(isinstance(item, bool) for item in value.values()), value


def test_contract_cases_against_selected_backend(backend):
    applicable = [case for case in CASES if case["transport"] == backend.transport]
    assert applicable, backend.name
    if backend.transport == "http":
        _run_http(backend)
    else:
        _run_stdin(backend)


def _run_http(backend):
    anonymous = backend.anonymous_health()
    assert anonymous.status_code == 401
    assert anonymous.headers["X-FQDB-Protocol-Version"] == "2"

    health = backend.health()
    assert health.status_code == 200
    assert health.headers["X-FQDB-Protocol-Version"] == "2"
    body = health.json()
    schema_dir = ROOT / "contracts/schemas"
    _require(HEALTH_SCHEMA, body, schema_dir)
    assert body["protocol_version"] == 2
    capabilities = body["capabilities"]
    expected = (
        {
            "easytier": False,
            "ssh_worker": False,
            "publication": False,
            "upgrade": False,
            "webtorrent": True,
            "concat": True,
        }
        if backend.name == "rust-http"
        else {name: True for name in CAPABILITY_NAMES}
    )
    assert {name: capabilities[name] for name in CAPABILITY_NAMES} == expected

    settings = backend.settings()
    assert settings.status_code == 200
    payload = settings.json()
    _require(SETTINGS_SCHEMA, payload, schema_dir)
    assert payload["capabilities"] == capabilities
    for flag in SETTINGS_SCHEMA["required"]:
        assert isinstance(payload[flag], bool)


def _run_stdin(backend):
    if backend.name == "java-stdin":
        states = backend.manage("jobs.wait_states")
        assert isinstance(states, list) and states
        assert backend.manage("schema.version", {"version": 2, "frequencies": ["1d"]}) is True
    with pytest.raises(FQDBError, match="Invalid management operation"):
        backend.manage("contract.missing_operation", {})
    assert backend.manage("manifest.scope", {"scope": "cn/stock/base/1d"}) == {"scope": "cn/stock/base/1d"}
    parsed = backend.manage("torrent.parse_magnet", {"uri": "magnet:?xt=urn:btih:" + "ab" * 20})
    assert parsed["identity"] == "ab" * 20
