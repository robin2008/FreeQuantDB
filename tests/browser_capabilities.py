"""Workbench hides deferred entries and skips their actions when a capability is explicitly false."""

import json
import os
from pathlib import Path
import re
import sys

# Collection happens before fixtures rewrite HOME. Capture the platform cache then,
# and keep any explicit PLAYWRIGHT_BROWSERS_PATH override.
if not os.environ.get("PLAYWRIGHT_BROWSERS_PATH"):
    if sys.platform == "darwin":
        cache = Path.home() / "Library/Caches/ms-playwright"
    elif sys.platform == "win32":
        cache = Path.home() / "AppData/Local/ms-playwright"
    else:
        cache = Path.home() / ".cache/ms-playwright"
    os.environ["PLAYWRIGHT_BROWSERS_PATH"] = str(cache)

from playwright.sync_api import expect, sync_playwright

os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.service.client import Client
from gateway_helpers import loopback_config


FALSE_CAPABILITIES = {
    "easytier": False,
    "ssh_worker": False,
    "publication": False,
    "upgrade": False,
    "webtorrent": True,
    "concat": True,
}


def _inject(route, overrides):
    response = route.fetch()
    payload = response.json()
    capabilities = dict(payload.get("capabilities") or {})
    capabilities.update(overrides)
    payload["capabilities"] = capabilities
    headers = {key: value for key, value in response.headers.items() if key.lower() != "content-encoding"}
    route.fulfill(status=response.status, headers=headers, body=json.dumps(payload), content_type="application/json")


def test_false_capabilities_hide_entries_and_skip_deferred_actions(data_root):
    client = Client(loopback_config(data_root).root)
    url = client.start_gateway()
    called = []
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE") or None)
            page = browser.new_page()
            page.on("request", lambda request: called.append(request.url))
            page.route("**/api/health", lambda route: _inject(route, FALSE_CAPABILITIES))
            page.route("**/api/console/settings", lambda route: _inject(route, FALSE_CAPABILITIES))
            page.goto(url)
            expect(page.locator("#connection")).to_be_visible()
            expect(page.locator("#connection")).not_to_have_attribute("title", re.compile("查看版本与更新"))
            page.locator("#connection").click()
            expect(page.locator("#upgrade-dialog")).to_be_hidden()

            page.goto(url.split("?")[0] + "#/settings?tab=easytier")
            expect(page.locator("#settings-tabs")).to_be_visible()
            expect(page.locator('[data-settings-tab="easytier"]')).to_have_count(0)
            expect(page.locator('[data-settings-tab="transfer"]')).to_be_visible()

            page.locator('[data-settings-tab="storage"]').click()
            expect(page.locator("#storage-form")).to_be_visible()
            expect(page.locator("#execution-settings")).to_be_hidden()
            browser.close()
    finally:
        client.call("shutdown")

    joined = "\n".join(called)
    assert "/api/action/easytier_" not in joined
    assert "/api/action/execution_test" not in joined
    assert "/api/action/execution_install_worker" not in joined
    assert "/api/action/upgrade_check" not in joined
    assert "/api/console/upgrade" not in joined


def test_upgrade_false_closes_a_dialog_opened_before_capabilities_arrive(data_root):
    client = Client(loopback_config(data_root).root)
    url = client.start_gateway()
    pending = []
    called = []
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE") or None)
            page = browser.new_page()
            page.on("request", lambda request: called.append(request.url))

            def delay_health(route):
                pending.append(route)

            page.route("**/api/health", delay_health)
            with page.expect_request(lambda request: "/api/health" in request.url):
                page.goto(url)
            expect(page.locator("#connection")).to_be_visible()
            assert pending, "health request should be pending before the click"
            page.locator("#connection").click()
            expect(page.locator("#upgrade-dialog")).to_be_visible()
            _inject(pending.pop(), FALSE_CAPABILITIES)
            expect(page.locator("#upgrade-dialog")).to_be_hidden()
            expect(page.locator("#connection")).not_to_have_attribute("title", re.compile("查看版本与更新"))
            before = sum(1 for item in called if "/api/console/upgrade" in item)
            page.locator("#connection").click()
            expect(page.locator("#upgrade-dialog")).to_be_hidden()
            after = sum(1 for item in called if "/api/console/upgrade" in item)
            assert after == before
            browser.close()
    finally:
        client.call("shutdown")


def test_missing_capabilities_keep_easytier_tab(data_root):
    client = Client(loopback_config(data_root).root)
    url = client.start_gateway()
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE") or None)
            page = browser.new_page()

            def strip(route):
                response = route.fetch()
                payload = response.json()
                payload.pop("capabilities", None)
                headers = {key: value for key, value in response.headers.items() if key.lower() != "content-encoding"}
                route.fulfill(status=response.status, headers=headers, body=json.dumps(payload), content_type="application/json")

            page.route("**/api/console/settings", strip)
            page.route("**/api/health", strip)
            page.goto(url)
            expect(page.locator("#connection")).to_have_attribute("title", re.compile("查看版本与更新"))
            page.locator("#connection").click()
            expect(page.locator("#upgrade-dialog")).to_be_visible()
            page.locator("#close-upgrade").click()
            page.goto(url.split("?")[0] + "#/settings")
            expect(page.locator('[data-settings-tab="easytier"]')).to_be_visible()
            browser.close()
    finally:
        client.call("shutdown")
