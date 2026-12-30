"""Validate the frozen Phase 0 contract files against the current Java and Python sources."""

from __future__ import annotations

import json
from pathlib import Path
import re

import fqdb
from fqdb.catalog.magnet_manifest import SCHEMA_VERSION as CATALOG_SCHEMA
from fqdb.ai.mcp import PROTOCOL_VERSION as MCP_PROTOCOL


ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"


def _load(name):
    return json.loads((CONTRACTS / name).read_text(encoding="utf-8"))


def _java_operations():
    found = []
    for path in (ROOT / "backend/src/main/java").rglob("*.java"):
        found.extend(re.findall(r'@SdkOperation\("([^"]+)"\)', path.read_text(encoding="utf-8")))
    return sorted(set(found))


def _python_consumers():
    operations = set()
    prefixes = set()
    for path in (ROOT / "python/src/fqdb").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        operations.update(re.findall(r'(?:manage|wait_native_job)\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_storage\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_read_catalog\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_write\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_native_file\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_native\(\s*"([^"]+)"', text))
        operations.update(re.findall(r'_batch\(\s*"([^"]+)"', text))
        if '"root." + operation' in text:
            prefixes.add("root.")
        if '"easytier." + action' in text:
            prefixes.add("easytier.")
        if '"easytier.connection_" + action' in text:
            prefixes.add("easytier.connection_")
        if '"easytier.profile_" + operation' in text:
            prefixes.add("easytier.profile_")
    operations = {name for name in operations if not name.endswith((".", "_"))}
    java = set(_java_operations())
    for name in java:
        if any(name.startswith(prefix) for prefix in prefixes):
            operations.add(name)
    return sorted(operations)


def test_versions_manifest_matches_the_six_live_systems():
    versions = {item["id"]: item["value"] for item in _load("versions.json")["systems"]}
    assert versions == {
        "application": fqdb.__version__,
        "catalog_schema": CATALOG_SCHEMA,
        "wire_protocol": fqdb.PROTOCOL_VERSION,
        "sqlite_user_version": 2,
        "data_root_layout": 3,
        "mcp_stdio": MCP_PROTOCOL,
    }
    assert fqdb.PROTOCOL_VERSION == 2
    assert 'protocol_version=2' in (ROOT / "backend/src/main/resources/fqdb-build.properties").read_text(encoding="utf-8")


def test_http_inventory_matches_gateway_routes_and_actions():
    inventory = _load("http-routes.json")
    source = (ROOT / "backend/src/main/java/org/freequantdb/interfaces/http/GatewayHttp.java").read_text(encoding="utf-8")
    for route in ("/api/health", "/api/console/settings", "/api/status", "/api/query"):
        assert route in inventory["get"] or route in inventory["post"]
        assert f'path.equals("{route}")' in source or route == "/api/console/settings"
    assert 'name.equals("settings")' in source
    declared = set(inventory["actions"])
    action_source = source[source.index("private Object action("):]
    source_actions = set(re.findall(r'case "([a-z0-9_]+)" ->', action_source))
    source_actions.update(re.findall(r'@PostMapping\("/api/action/([a-z0-9_]+)"\)', source))
    source_actions.update({
        "gateway_open", "gateway_heartbeat", "gateway_close",
        "storage_list", "storage_switch", "storage_choose", "storage_open",
    })
    missing = source_actions - declared
    extra = declared - source_actions
    assert not missing, missing
    assert not extra, extra
    assert inventory["protocol_version"] == 2
    assert inventory["request_body_limit_bytes"] == 2 * 1024 * 1024


def test_sdk_operation_inventory_matches_java_and_python_consumers():
    inventory = _load("sdk-operations.json")
    java = _java_operations()
    consumers = _python_consumers()
    assert inventory["java_sdk_operations"] == java
    assert inventory["consumer_closure"] == consumers
    deferred = [name for name in consumers if name.startswith(("easytier.", "network.", "overlay.", "publication."))]
    assert inventory["deferred_consumers"] == deferred
    assert inventory["phase1_required"] == [name for name in consumers if name not in deferred]
    assert set(inventory["java_internal"]) == set(java) - set(consumers)


def test_contract_schemas_and_cases_are_present():
    for name in (
        "http-openapi.json",
        "schemas/health.json",
        "schemas/settings.json",
        "schemas/capabilities.json",
        "schemas/stdin-protocol.json",
        "data-root.json",
        "errors.json",
        "cases.json",
    ):
        payload = _load(name)
        assert payload
    capabilities = _load("schemas/capabilities.json")["properties"]
    assert set(capabilities) >= {"easytier", "ssh_worker", "publication", "upgrade", "webtorrent", "concat"}
    error = _load("errors.json")["capability_unavailable"]
    assert error["body"]["error"] == "capability_unavailable"
    backends = _load("cases.json")["backends"]
    assert backends[:2] == ["java-http", "java-stdin"]
    assert "rust-http" in backends and "rust-stdin" in backends
    layout = _load("data-root.json")
    assert layout["locks"][0]["path"] == ".state/state/service.lock"
    assert layout["identity"]["path"] == ".state/root-id.json"
    assert layout["sqlite"]["user_version"] == 2
