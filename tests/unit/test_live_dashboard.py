"""Dashboard Live: JSON, datasource và ngưỡng STALE khớp với phần còn lại của repo.

Các truy vấn được chạy thật trên PostgreSQL trong tests/integration/test_station_live.py.
"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = json.loads(
    (ROOT / "infra/grafana/dashboards/citibike-live.json").read_text(encoding="utf-8"))
VIEW = (ROOT / "infra/postgres/live_map.sql").read_text(encoding="utf-8")
README = (ROOT / "docs/grafana-live/README.md").read_text(encoding="utf-8")


def walk(node):
    yield node
    for child in (node.values() if isinstance(node, dict)
                  else node if isinstance(node, list) else ()):
        yield from walk(child)


def one(pattern, text):
    found = set(re.findall(pattern, text))
    assert len(found) == 1, (pattern, found)
    return int(found.pop())


class TestLiveDashboard(unittest.TestCase):
    def test_every_datasource_is_provisioned(self):
        provisioned = dict(re.findall(
            r"uid: (\S+)\n\s+type: (\S+)",
            (ROOT / "infra/grafana/datasources.yml").read_text(encoding="utf-8")))
        used = [node["datasource"] for node in walk(DASHBOARD)
                if isinstance(node, dict) and "datasource" in node]
        self.assertTrue(used)
        for datasource in used:
            self.assertEqual(provisioned.get(datasource["uid"]), datasource["type"])

    def test_panels_are_unique_and_query_the_view(self):
        ids = [panel["id"] for panel in DASHBOARD["panels"]]
        self.assertEqual(len(ids), len(set(ids)))
        for panel in DASHBOARD["panels"]:
            if panel["type"] == "text":
                continue
            with self.subTest(panel["title"]):
                self.assertEqual(len(panel["targets"]), 1)
                self.assertIn("public.station_live", panel["targets"][0]["rawSql"])

    def test_stale_threshold_is_the_same_everywhere(self):
        consumer = (ROOT / "serving/latest_state_consumer.py").read_text(encoding="utf-8")
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        threshold = one(r"make_interval\(secs => (\d+)\) AS stale_after", VIEW)
        self.assertEqual(threshold, one(r'"STALE_AFTER_SECONDS", "(\d+)"', consumer))
        self.assertEqual(threshold, one(r"STALE_AFTER_SECONDS:-(\d+)", compose))
        # Mọi "<n> giây" người dùng đọc trên dashboard là ngưỡng này.
        texts = [node["description"] for node in walk(DASHBOARD)
                 if isinstance(node, dict) and "description" in node]
        shown = re.findall(r"(\d+) giây", " ".join(texts))
        self.assertTrue(shown)
        self.assertEqual(set(shown), {str(threshold)})
        self.assertNotRegex(README, r"\b180\b|\b3 phút")

    def test_every_timestamp_shows_full_new_york_date_and_time(self):
        formats = []
        for panel in DASHBOARD["panels"]:
            for target in panel.get("targets", []):
                query = target["rawSql"]
                for column in ("last_reported", "collected_at"):
                    # Cột thời gian chỉ được dùng bên trong to_char(... New York).
                    formatted = re.findall(
                        r"to_char\(\s*(?:max\()?" + column + r"\)? AT TIME ZONE "
                        r"'America/New_York',\s*'([^']+)'\s*\)", query)
                    self.assertEqual(len(formatted), query.count(column), panel["title"])
                    formats += formatted
        self.assertEqual(formats, ["DD/MM/YYYY HH24:MI:SS"] * 3)
        self.assertEqual(DASHBOARD["timezone"], "America/New_York")


if __name__ == "__main__":
    unittest.main()
