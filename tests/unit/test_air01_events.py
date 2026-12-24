"""E8 must measure signal grace, reject early kill and require a terminal event."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "integration/air01_events.py"


class SignalGrace(unittest.TestCase):
    def check_events(self, kill_at=34, include_die=True):
        rows = [("start", 0, {}), ("kill", 14, {"signal": "15"}),
                ("kill", kill_at, {"signal": "9"})]
        if include_die:
            rows.append(("die", kill_at + 0.1, {"exitCode": "137"}))
        events = [dict(Action=action, timeNano=int(t * 1e9),
                       Actor={"Attributes": {"name": "probe", **attrs}}) for action, t, attrs in rows]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.jsonl"
            path.write_text("".join(json.dumps(e) + "\n" for e in events))
            return subprocess.run([sys.executable, "-B", str(SCRIPT), "grace", str(path), "probe", "20", "55"],
                                  capture_output=True, text=True).returncode

    def test_accepts_full_grace_even_with_lifetime_below_old_floor(self):
        self.assertEqual(self.check_events(), 0)

    def test_rejects_early_force_kill(self):
        self.assertNotEqual(self.check_events(kill_at=33.9), 0)

    def test_requires_confirmed_terminal_event(self):
        self.assertNotEqual(self.check_events(include_die=False), 0)

    def test_rejects_excessive_container_lifetime(self):
        self.assertNotEqual(self.check_events(kill_at=56), 0)
