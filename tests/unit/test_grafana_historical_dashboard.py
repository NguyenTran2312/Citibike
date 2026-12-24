"""Historical dashboard JSON: the settings that fail silently in Grafana.

trino-datasource 1.5.2 (types.ts, datasource.ts) reads the SQL from `rawSQL` and
drops a target without it before any request: the panel is blank and nothing is
logged. `format` is a numeric enum: 0 time series, 1 table, 2 logs.
"""
import json
import pathlib
import re
import unittest

GRAFANA = pathlib.Path(__file__).parents[2] / "infra/grafana"
DASHBOARD = GRAFANA / "dashboards/citibike-historical.json"
TIME_SERIES, TABLE = 0, 1
FORMAT_BY_PANEL_TYPE = {"timeseries": TIME_SERIES, "stat": TABLE, "table": TABLE}
# One definition of a counted trip: OK, or only its end time is uncertain (docs/contracts.md 1.2, D3).
COUNT_RULE = "(trip_validity = 'OK' OR (trip_validity = 'UNCERTAIN' AND started_tz_status = 'OK'))"
# start_date/start_hour are New York wall-clock values without a zone.
START_HOUR = "CAST(start_date AS timestamp) + start_hour * INTERVAL '1' HOUR"
WHOLE_TABLE = "(whole table)"
TIME_COLUMN = {3: START_HOUR, 4: "date_trunc('day', CAST(start_date AS timestamp))"}  # by panel id


def provisioned_datasources():
    """{uid: type} from datasources.yml (regex: PyYAML is not a direct dependency)."""
    text = (GRAFANA / "datasources.yml").read_text(encoding="utf-8")
    found = {}
    for block in re.split(r"(?m)^  - ", text)[1:]:
        fields = dict(re.findall(r"(?m)^(?:    )?(uid|type): (\S+)", block))
        found[fields["uid"]] = fields["type"]
    return found


class HistoricalDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
        cls.panels = cls.dashboard["panels"]
        cls.targets = [(p, t) for p in cls.panels for t in p["targets"]]

    def test_every_panel_has_a_query(self):
        self.assertEqual(sorted(p["id"] for p in self.panels), [1, 2, 3, 4, 5, 6])
        for panel in self.panels:
            with self.subTest(panel=panel["id"]):
                self.assertTrue(panel["targets"])
                self.assertFalse([t for t in panel["targets"] if t.get("hide")])

    def test_sql_is_in_the_field_the_plugin_reads(self):
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                self.assertTrue(target.get("rawSQL", "").strip())
                self.assertNotIn("rawSql", target)

    def test_format_is_the_plugin_enum_value_for_the_panel_type(self):
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                self.assertIs(type(target.get("format")), int)
                self.assertEqual(target["format"], FORMAT_BY_PANEL_TYPE[panel["type"]])

    def test_timezone_shows_new_york_values_unshifted(self):
        self.assertEqual(self.dashboard.get("timezone"), "utc")
        self.assertIn("New York", self.dashboard.get("description", ""))

    def test_datasources_are_provisioned(self):
        provisioned = provisioned_datasources()
        for panel in self.panels:
            with self.subTest(panel=panel["id"]):
                source = panel["datasource"]
                self.assertEqual(provisioned.get(source["uid"]), source["type"])
                self.assertEqual(source["type"], "trino-datasource")

    def test_queries_read_silver_trips_only(self):
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                tables = re.findall(r"(?i)\b(?:from|join)\s+(\S+)", target.get("rawSQL", ""))
                self.assertEqual(tables, ["iceberg.silver.trips"])

    def test_one_count_rule_everywhere(self):
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                sql = target.get("rawSQL", "")
                self.assertEqual(sql.count(COUNT_RULE), 1)
                self.assertNotRegex(sql.replace(COUNT_RULE, ""), r"trip_validity\s*(=|<>|IN)|tz_status")

    def test_time_axis_is_the_local_start(self):
        for panel, target in self.targets:
            if panel["type"] == "timeseries":
                with self.subTest(panel=panel["id"]):
                    self.assertTrue(target.get("rawSQL", "").startswith(
                        f"SELECT {TIME_COLUMN[panel['id']]} AS time, count(*) AS trips FROM "))

    def test_approximate_counts_are_labelled(self):
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                self.assertEqual("approx_" in target.get("rawSQL", ""), "estimate" in panel["title"])

    def test_time_filter_is_on_the_local_start_hour(self):
        """Every panel follows the time range, or says in its title that it does not."""
        for panel, target in self.targets:
            with self.subTest(panel=panel["id"]):
                sql = target.get("rawSQL", "")
                if WHOLE_TABLE in panel["title"]:
                    self.assertNotIn("WHERE", sql)
                    in_range = f"count_if({COUNT_RULE} AND $__timeFilter({START_HOUR})) AS counted_in_range"
                    self.assertEqual(in_range in sql, panel["id"] == 6)
                else:
                    self.assertIn(f"WHERE {COUNT_RULE} AND $__timeFilter({START_HOUR})", sql)


if __name__ == "__main__":
    unittest.main()
