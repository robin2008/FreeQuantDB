"""Parameterized contract backends. Java adapters ship now; Rust names are reserved."""

from __future__ import annotations

import os

import httpx

from fqdb.backend.spring import manage
from fqdb.config import Config
from workbench_http import Resident


IMPLEMENTED = ("java-http", "java-stdin", "rust-http")
RESERVED = ("rust-stdin",)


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


class JavaStdinBackend:
    name = "java-stdin"
    transport = "stdin"

    def __init__(self, root):
        self.root = root

    def manage(self, operation, args=None):
        return manage(operation, args or {})

    def close(self):
        # The SDK owns one process-wide CoreProcess. Closing it would mark the
        # interpreter as stopping and break later tests in the same session.
        return


def open_backend(name, root):
    if name == "java-http":
        return JavaHttpBackend(root)
    if name == "rust-http":
        os.environ["FQDB_BACKEND"] = "rust"
        backend = JavaHttpBackend(root)
        backend.name = "rust-http"
        return backend
    if name == "java-stdin":
        return JavaStdinBackend(root)
    raise NotImplementedError(f"{name} is reserved for a later backend")
