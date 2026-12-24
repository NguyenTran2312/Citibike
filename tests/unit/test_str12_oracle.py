"""Negative controls for full-content streaming reconciliation (no services)."""
import copy
import json
import unittest
from datetime import datetime, timedelta, timezone

from tests.integration.str12_oracle import expected_silver, instant, reconcile


class StreamingOracleTest(unittest.TestCase):
    def setUp(self):
        payload = {"station_id": "s", "poll_id": "p", "collected_at": "2026-11-20T00:00:00Z",
                   "last_updated": 1795132800, "last_reported": 1795132770,
                   "num_bikes_available": 3, "num_docks_available": 8,
                   "is_installed": True, "is_renting": True, "is_returning": False,
                   "schema_version": 1, "vehicle_types_available": [{"vehicle_type_id": "1", "count": 3}]}
        self.events = [{"topic": "fixture", "partition": 1, "offset": n, "key": "s",
                        "raw": json.dumps(payload), "valid": True, "timestamp_ms": 1795132800000}
                       for n in range(2)]
        self.bronze = [{"kafka_topic": e["topic"], "kafka_partition": e["partition"],
                        "kafka_offset": e["offset"], "kafka_key": e["key"],
                        "kafka_timestamp": instant(e["timestamp_ms"] / 1000),
                        "raw_value": e["raw"], "dq_is_valid": e["valid"]} for e in self.events]
        clock = datetime.now(timezone.utc)
        for n, row in enumerate(self.bronze):
            row.update(station_id="s", poll_id="p", collected_at=payload["collected_at"],
                       dq_error_type=None, dq_error_message=None,
                       ingested_at=(clock + timedelta(seconds=n)).isoformat())
        # Literal expected business result, independent of expected_silver().
        self.silver = [{**payload, "collected_at": "2026-11-20T00:00:00Z",
                        "last_updated": instant(payload["last_updated"]),
                        "last_reported": instant(payload["last_reported"]),
                        "kafka_partition": 1, "kafka_offset": 0,
                        "bronze_ingested_at": clock.isoformat()}]

    def check(self, bronze=None, silver=None):
        return reconcile(self.events, self.bronze if bronze is None else bronze,
                         self.silver if silver is None else silver, "status")

    def test_valid_repeated_source_is_two_bronze_one_silver(self):
        result = self.check()
        self.assertEqual((result["produced"], result["silver_rows"], result["duplicate_occurrences"]),
                         (2, 1, 1))

    def test_missing_record_is_rejected(self):
        with self.assertRaisesRegex(AssertionError, "Bronze"):
            self.check(bronze=self.bronze[:-1])
        with self.assertRaisesRegex(AssertionError, "Silver"):
            self.check(silver=[])

    def test_equal_count_duplicate_replacing_offset_is_rejected(self):
        with self.assertRaisesRegex(AssertionError, "Bronze"):
            self.check(bronze=[self.bronze[0], self.bronze[0]])

    def test_duplicate_business_row_is_rejected(self):
        with self.assertRaisesRegex(AssertionError, "Silver"):
            self.check(silver=self.silver * 2)

    def test_malformed_materialized_clock_is_rejected(self):
        rows = copy.deepcopy(self.bronze)
        rows[0]["collected_at"] = "CORRUPTED"
        with self.assertRaises(AssertionError):
            self.check(bronze=rows)

    def test_changed_nested_content_with_equal_count_is_rejected(self):
        rows = copy.deepcopy(self.silver)
        rows[0]["vehicle_types_available"][0]["count"] = 99
        with self.assertRaisesRegex(AssertionError, "Silver"):
            self.check(silver=rows)

    def test_wrong_source_lineage_or_clock_is_rejected(self):
        for column, value in (("kafka_offset", 1), ("collected_at", "2026-11-21T00:00:00Z")):
            with self.subTest(column=column):
                rows = copy.deepcopy(self.silver)
                rows[0][column] = value
                with self.assertRaisesRegex(AssertionError, "Silver"):
                    self.check(silver=rows)

    def test_information_fields_and_invalid_occurrences_are_accounted(self):
        event = copy.deepcopy(self.events[0])
        event["raw"] = json.dumps({"station_id": "i", "poll_id": "ip", "name": "Name",
                                  "lat": 40.7, "lon": -73.9, "collected_at": "2026-11-20T00:00:00Z",
                                  "last_updated": 1795132800, "rental_uris": {"web": "https://fixture.invalid"}})
        rows = expected_silver([event], "information")
        self.assertEqual(rows[0]["rental_uris"],
                         {"android": None, "ios": None, "web": "https://fixture.invalid"})
        self.assertIsNone(rows[0]["capacity"])
        event["valid"] = False
        self.assertEqual(expected_silver([event], "information"), [])

    def test_complete_information_row_is_independently_specified(self):
        clock = datetime.now(timezone.utc).isoformat()
        message = {"station_id": "i", "poll_id": "ip", "name": "Name", "lat": 40.7, "lon": -73.9,
                   "short_name": None, "capacity": None, "region_id": None,
                   "is_virtual_station": None, "is_charging": True,
                   "collected_at": "2026-11-20T00:00:00Z", "last_updated": 1795132800,
                   "rental_uris": {"web": "https://fixture.invalid"}}
        event = {**self.events[0], "raw": json.dumps(message), "key": "i"}
        bronze = [{**self.bronze[0], "kafka_key": "i", "raw_value": event["raw"], "station_id": "i", "poll_id": "ip",
                   "collected_at": "2026-11-20T00:00:00Z", "ingested_at": clock}]
        # No expected_silver()/production function builds this expected row.
        silver = [{"station_id": "i", "poll_id": "ip", "name": "Name", "lat": 40.7, "lon": -73.9,
                   "short_name": None, "capacity": None, "region_id": None,
                   "is_virtual_station": None, "is_charging": True,
                   "collected_at": "2026-11-20T00:00:00Z", "last_updated": "2026-11-20T00:00:00Z",
                   "rental_uris": {"android": None, "ios": None, "web": "https://fixture.invalid"},
                   "kafka_partition": 1, "kafka_offset": 0, "bronze_ingested_at": clock}]
        self.assertEqual(reconcile([event], bronze, silver, "information")["status"], "PASS")
