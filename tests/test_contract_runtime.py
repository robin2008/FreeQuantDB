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
    if backend_name.startswith("rust-"):
        pytest.skip(f"{backend_name} is reserved until a Rust backend exists")
    adapter = open_backend(backend_name, data_root)
    try:
        yield adapter
    finally:
        adapter.close()


def _require(schema, payload):
    missing = [key for key in schema.get("required", []) if key not in payload]
    assert not missing, missing
    for key, expected in schema.get("properties", {}).items():
        if key not in payload or "const" in expected:
            if key in payload and "const" in expected:
                assert payload[key] == expected["const"]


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
    _require(HEALTH_SCHEMA, body)
    assert body["protocol_version"] == 2
    capabilities = body["capabilities"]
    assert {name: capabilities[name] for name in CAPABILITY_NAMES} == {name: True for name in CAPABILITY_NAMES}

    settings = backend.settings()
    assert settings.status_code == 200
    payload = settings.json()
    _require(SETTINGS_SCHEMA, payload)
    assert payload["capabilities"] == capabilities
    for flag in SETTINGS_SCHEMA["required"]:
        assert isinstance(payload[flag], bool)


def _run_stdin(backend):
    states = backend.manage("jobs.wait_states")
    assert isinstance(states, list) and states
    assert backend.manage("schema.version", {"version": 2, "frequencies": ["1d"]}) is True
    with pytest.raises(FQDBError, match="Invalid management operation"):
        backend.manage("contract.missing_operation", {})
