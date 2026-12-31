"""Capability helper semantics: missing fields keep today's behavior."""

import json
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]


def test_capability_helper_hides_only_explicit_false():
    script = """
import { capabilityEnabled } from './frontend/vue-workbench.js';
const cases = [
  [capabilityEnabled({}, 'easytier'), true],
  [capabilityEnabled({capabilities: {}}, 'easytier'), true],
  [capabilityEnabled({capabilities: {easytier: true}}, 'easytier'), true],
  [capabilityEnabled({capabilities: {easytier: false}}, 'easytier'), false],
];
if (cases.some(([actual, expected]) => actual !== expected)) {
  console.error(JSON.stringify(cases));
  process.exit(1);
}
"""
    completed = subprocess.run(
        ["node", "--input-type=module", "-e", script],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout
    json.loads((ROOT / "contracts/schemas/capabilities.json").read_text(encoding="utf-8"))
