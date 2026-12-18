"""The real daemon helper must never mutate a pre-existing resource.

Docker is an executable fake: no real daemon is contacted. A partial run failure
models Docker creating the container (cidfile written) before startup fails.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
OWNED = "a" * 64
FOREIGN = "b" * 64


class DaemonOwnership(unittest.TestCase):
    def run_helper(self, mode):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            fake = base / "docker"
            fake.write_text("#!" + sys.executable + " -B\n" + r'''import json, os, sys
from pathlib import Path
a = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write(json.dumps(a) + "\n")
mode = os.environ["FAKE_MODE"]
if a[0] == "ps":
    if mode == "existing": print("b" * 64)
    sys.exit(1 if mode == "ps-failure" else 0)
if a[0] == "run":
    if mode == "partial-setup" and "--cidfile" in a:
        Path(a[a.index("--cidfile") + 1]).write_text("a" * 64)
    sys.stderr.write("controlled setup failure\n")
    sys.exit(1)
if a[0] in ("unpause", "rm"): sys.exit(0)
sys.exit(99)
''')
            fake.chmod(0o755)
            calls = base / "calls.jsonl"
            env = dict(os.environ, PATH=str(base) + os.pathsep + os.environ["PATH"],
                       FAKE_CALLS=str(calls), FAKE_MODE=mode)
            p = subprocess.run([sys.executable, "-B", str(ROOT / "tests/integration/air01_daemon_faults.py"),
                                "--out", str(base / "output")], env=env, capture_output=True,
                               text=True, timeout=20)
            self.assertNotEqual(p.returncode, 0)
            commands = [json.loads(line) for line in calls.read_text().splitlines()]
            return p, commands

    def test_refusal_does_not_modify_existing_daemon(self):
        p, calls = self.run_helper("existing")
        self.assertIn("refusing to reuse", p.stderr)
        self.assertEqual([a[0] for a in calls], ["ps"])

    def test_failure_before_creation_cleans_up_nothing(self):
        _, calls = self.run_helper("create-failure")
        self.assertEqual([a[0] for a in calls], ["ps", "run"])

    def test_partial_setup_cleans_only_exact_created_id(self):
        _, calls = self.run_helper("partial-setup")
        mutations = [a for a in calls if a[0] in ("unpause", "rm")]
        self.assertEqual(mutations, [["unpause", OWNED], ["rm", "-f", "-v", OWNED]])
        self.assertTrue(all(FOREIGN not in a for a in calls))

    def test_failed_ownership_precheck_never_creates_or_cleans(self):
        _, calls = self.run_helper("ps-failure")
        self.assertEqual([a[0] for a in calls], ["ps"])
