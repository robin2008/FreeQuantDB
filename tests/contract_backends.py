"""Parameterized contract backends. Java adapters ship now; Rust names are reserved."""

from __future__ import annotations

import os

import httpx

from fqdb.backend.spring import manage, selected_backend
from fqdb.config import Config
from workbench_http import Resident


IMPLEMENTED = ("java-http", "java-stdin", "rust-http", "rust-stdin")
RESERVED = ()


def selected_backends():
    raw = os.environ.get("FQDB_CONTRACT_BACKENDS", "java-http,java-stdin")
    names = [item.strip() for item in raw.split(",") if item.strip()]
    unknown = [name for name in names if name not in IMPLEMENTED + RESERVED]
    if unknown:
        raise ValueError(f"Unknown contract backends: {unknown}")
    return names


class JavaHttpBackend:
    name = "java-http"
    transport = "http"

    def __init__(self, root):
        self.owner = Resident(Config(root))
        self.client = self.owner.client

    def endpoint(self):
        return self.client.ensure()

    def health(self):
        endpoint = self.endpoint()
        with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=10) as http:
            response = http.get("/api/health", headers={"Authorization": "Bearer " + endpoint["token"]})
            return response

    def settings(self):
        endpoint = self.endpoint()
        with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=10) as http:
            return http.get("/api/console/settings", headers={"Authorization": "Bearer " + endpoint["token"]})

    def anonymous_health(self):
        endpoint = self.endpoint()
        with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=10) as http:
            return http.get("/api/health")

    def close(self):
        self.owner.close()
        if getattr(self, "_restore_runtime", False):
            _restore_runtime()


class JavaStdinBackend:
    name = "java-stdin"
    transport = "stdin"

    def __init__(self, root):
        self.root = root

    def manage(self, operation, args=None):
        return manage(operation, args or {})

    def close(self):
        # Restore the process-wide backend after a contract case. Reset the
        # CoreProcess so later tests do not inherit a stopped or foreign runtime.
        if getattr(self, "_restore_runtime", False):
            _restore_runtime()


_UNSET = object()
_PREVIOUS_BACKEND = _UNSET


def _reset_core():
    from fqdb.backend import spring

    spring.core.close()
    spring.core.after_fork()


def _select_runtime(name):
    global _PREVIOUS_BACKEND

    desired = "rust" if name in {"rust-http", "rust-stdin"} else "java"
    if _PREVIOUS_BACKEND is _UNSET:
        _PREVIOUS_BACKEND = os.environ.get("FQDB_BACKEND", _UNSET)
    if selected_backend() != desired:
        _reset_core()
    os.environ["FQDB_BACKEND"] = desired


def _restore_runtime():
    global _PREVIOUS_BACKEND

    _reset_core()
    if _PREVIOUS_BACKEND is _UNSET:
        os.environ.pop("FQDB_BACKEND", None)
    else:
        os.environ["FQDB_BACKEND"] = _PREVIOUS_BACKEND
    _PREVIOUS_BACKEND = _UNSET


def open_backend(name, root):
    _select_runtime(name)
    if name == "java-http":
        backend = JavaHttpBackend(root)
    elif name == "rust-http":
        backend = JavaHttpBackend(root)
        backend.name = "rust-http"
    elif name == "java-stdin":
        backend = JavaStdinBackend(root)
    elif name == "rust-stdin":
        backend = JavaStdinBackend(root)
        backend.name = "rust-stdin"
    else:
        raise NotImplementedError(f"{name} is reserved for a later backend")
    backend._restore_runtime = True
    return backend
