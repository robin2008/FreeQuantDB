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
        operations.update(re.findall(r'codec\.call\(\s*"([^"]+)"', text))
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


def _java_int(path, pattern):
    match = re.search(pattern, (ROOT / path).read_text(encoding="utf-8"))
    assert match, path
    return int(match.group(1))


def _gateway_routes(source):
    get = set(re.findall(r'path\.equals\("([^"]+)"\)', source)) - {"/api/console/plan", "/api/query"}
    get.update({"/static/{path}", "/api/gateway/{session_id}"})
    get.update("/api/console/" + name for name in ("layout", "features", "settings"))
    console = source[source.index("private Reply console("):source.index("private Object action(")]
    for group in re.findall(r'case ((?:"[a-z0-9_]+"(?:, )?)+) ->', console):
        get.update("/api/console/" + name for name in re.findall(r'"([a-z0-9_]+)"', group))
    post = {"/api/action/{name}", "/api/console/plan", "/api/query"}
    return get, post


def _resolve(schema, root):
    ref = schema.get("$ref")
    if not ref:
        return schema
    assert ref.startswith("#/$defs/"), ref
    return root["$defs"][ref.split("/")[-1]]


def _validate(schema, payload, root):
    schema = _resolve(schema, root)
    if "oneOf" in schema:
        errors = []
        for option in schema["oneOf"]:
            try:
                _validate(option, payload, root)
                return
            except AssertionError as error:
                errors.append(str(error))
        raise AssertionError(errors)
    expected = schema.get("type")
    if expected == "object":
        assert isinstance(payload, dict), payload
        missing = [key for key in schema.get("required", []) if key not in payload]
        assert not missing, missing
        if schema.get("additionalProperties") is False:
            extra = set(payload) - set(schema.get("properties", {}))
            assert not extra, extra
        for key, child in schema.get("properties", {}).items():
            if key in payload:
                _validate(child, payload[key], root)
    elif expected == "string":
        assert isinstance(payload, str), payload
        if "minLength" in schema:
            assert len(payload) >= schema["minLength"]
        if "pattern" in schema:
            assert re.fullmatch(schema["pattern"], payload), payload
    elif expected == "integer":
        assert isinstance(payload, int) and not isinstance(payload, bool), payload
    if "const" in schema:
        assert payload == schema["const"]
    if "enum" in schema:
        assert payload in schema["enum"]


def test_versions_manifest_matches_the_six_live_systems():
    versions = {item["id"]: item["value"] for item in _load("versions.json")["systems"]}
    sqlite_version = _java_int(
        "backend/src/main/java/org/freequantdb/infrastructure/sqlite/SqliteAccess.java",
        r"SCHEMA_VERSION = (\d+)",
    )
    layout_version = _java_int(
        "backend/src/main/java/org/freequantdb/modules/settings/service/RootDirectories.java",
        r'"schema_version", (\d+)',
    )
    assert versions == {
        "application": fqdb.__version__,
        "catalog_schema": CATALOG_SCHEMA,
        "wire_protocol": fqdb.PROTOCOL_VERSION,
        "sqlite_user_version": sqlite_version,
        "data_root_layout": layout_version,
        "mcp_stdio": MCP_PROTOCOL,
    }
    assert fqdb.PROTOCOL_VERSION == 2
    assert "protocol_version=2" in (ROOT / "backend/src/main/resources/fqdb-build.properties").read_text(encoding="utf-8")


def test_http_inventory_matches_gateway_routes_and_actions():
    inventory = _load("http-routes.json")
    source = (ROOT / "backend/src/main/java/org/freequantdb/interfaces/http/GatewayHttp.java").read_text(encoding="utf-8")
    get_routes, post_routes = _gateway_routes(source)
    assert set(inventory["get"]) == get_routes
    assert set(inventory["post"]) == post_routes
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
    assert "publication.run" in inventory["deferred_consumers"]
    assert "publication.encode" in inventory["deferred_consumers"]
    assert "publication.run" not in inventory["java_internal"]
    assert "publication.encode" not in inventory["java_internal"]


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
    openapi = _load("http-openapi.json")
    assert openapi["paths"]["/api/gateway/{session_id}"]["get"]["parameters"][0]["name"] == "session_id"
    assert openapi["paths"]["/api/query"]["post"]["requestBody"]["required"] is True
    assert openapi["paths"]["/api/console/plan"]["post"]["requestBody"]["required"] is True
    assert openapi["components"]["securitySchemes"]["cookie"]["name"] == "fqdb_8787"
    assert openapi["components"]["schemas"]["Health"]["properties"]["capabilities"]["$ref"] == "#/components/schemas/Capabilities"
    assert openapi["paths"]["/healthz"]["get"]["security"] == []
    assert "401" not in openapi["paths"]["/healthz"]["get"]["responses"]
    assert "401" in openapi["paths"]["/api/health"]["get"]["responses"]
    stdin = _load("schemas/stdin-protocol.json")
    _validate(stdin, {"kind": "management", "operation": "jobs.wait_states", "args": {}}, stdin)
    _validate(stdin, {"generation": "g", "today": "2026-12-30"}, stdin)
    _validate(stdin, {"operation": "publication.codec", "args": {"callback": "abc"}}, stdin)
    _validate(stdin, {"result": ["queued"]}, stdin)
    _validate(stdin, {"error": "Invalid management operation"}, stdin)
    _validate(stdin, {"status": 200, "value": {}}, stdin)
    _validate(stdin, {"id": "!1", "payload": {"operation": "publication.codec", "args": {}}}, stdin)
    for invalid in (
        {},
        {"kind": "management", "operation": 123, "args": []},
        {"id": "1"},
        {"id": "1", "payload": {"kind": "management", "operation": 123, "args": []}},
        {"id": "!1", "payload": None},
    ):
        try:
            _validate(stdin, invalid, stdin)
        except AssertionError:
            continue
        raise AssertionError(invalid)
