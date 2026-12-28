"""PR63 F1: raw-bound completeness, not population heuristics."""
import io
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock

from models.station_mapping import IncompletePollError, prepare_poll_proof, proof_for_poll

STAMP = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)


def raw(ids, poll="p1", stamp=STAMP):
    return json.dumps({"poll_id": poll, "collected_at": stamp.isoformat(),
                       "payload": {"data": {"stations": [{"station_id": s} for s in ids]}}}).encode()


def prove(ids, seen=None, **changes):
    expected = [str(i) for i in ids]
    arguments = dict(raw_bytes=raw(expected), snapshot_id=123, poll_id="p1",
                     collected_at=STAMP, observed=[(s, STAMP) for s in (expected if seen is None else seen)],
                     raw_key="fixture/raw.json")
    arguments.update(changes)
    return proof_for_poll(**arguments)


class StationMappingProofTest(unittest.TestCase):
    def test_complete_inventory_including_real_population_reduction(self):
        for count in (100, 95, 80):
            p = prove(range(count))
            self.assertEqual(len(p["station_ids"]), count)
            self.assertEqual(p["snapshot_id"], "123")

    def test_partial_90_to_99_percent_is_not_complete(self):
        for count in (90, 95, 99):
            with self.subTest(count=count), self.assertRaises(IncompletePollError):
                prove(range(100), [str(i) for i in range(count)])

    def test_same_count_wrong_or_duplicate_station_ids(self):
        for ids in (["0", "1", "WRONG"], ["0", "1", "1"]):
            with self.assertRaises(IncompletePollError):
                prove(range(3), ids)

    def test_raw_poll_and_timestamp_must_match(self):
        for payload in (raw(["0"], poll="other"), raw(["0"], stamp=STAMP.replace(day=2))):
            with self.assertRaises(IncompletePollError):
                prove(range(1), raw_bytes=payload)

    def test_observed_timestamp_must_match(self):
        with self.assertRaises(IncompletePollError):
            prove(range(1), observed=[("0", STAMP.replace(day=2))])

    def test_empty_duplicate_blank_and_malformed_raw_inventory(self):
        for payload in (raw([]), raw(["x", "x"]), raw([" "]), b"{}", b"broken"):
            with self.subTest(payload=payload), self.assertRaises(IncompletePollError):
                prove(range(1), raw_bytes=payload)

    def test_proof_is_bound_to_snapshot_and_safe_poll_path(self):
        for changes in ({"snapshot_id": -1}, {"snapshot_id": 0}, {"snapshot_id": "1;DROP"},
                        {"poll_id": "../other"}, {"snapshot_id": 2**63}):
            with self.assertRaises(IncompletePollError):
                prove(range(1), **changes)

    def test_id_matching_is_case_sensitive_and_not_numeric(self):
        ids = ["G1", "g1", "5000.1", "5000.10", "quoted'id"]
        p = proof_for_poll(raw(ids), 123, "p1", STAMP,
                           [(s, STAMP) for s in reversed(ids)], "fixture/raw.json")
        self.assertEqual(p["station_ids"], sorted(ids))

    def connection(self, observed):
        cursor = Mock()
        cursor.fetchall.side_effect = [[(123,)], [("p1", STAMP.isoformat())], observed]
        connection = Mock()
        connection.cursor.return_value = cursor
        return connection, cursor

    def test_prepare_pins_queries_and_reads_the_exact_archived_poll(self):
        connection, cursor = self.connection([("0", STAMP.isoformat())])
        s3 = Mock()
        body = io.BytesIO(raw(["0"]))
        s3.get_object.return_value = {"Body": body}
        p = prepare_poll_proof(connection, s3)
        s3.get_object.assert_called_once_with(
            Bucket="raw", Key="gbfs/station_information/date=2026-12-01/p1/raw.json")
        self.assertEqual(p["poll_id"], "p1")
        self.assertTrue(body.closed)
        self.assertTrue(all("FOR VERSION AS OF 123" in c.args[0]
                            for c in cursor.execute.call_args_list[1:]))
        cursor.close.assert_called_once()

    def test_missing_raw_refuses_without_searching_for_an_older_poll(self):
        connection, cursor = self.connection([])
        s3 = Mock()
        s3.get_object.side_effect = OSError("missing raw")
        with self.assertRaises(OSError):
            prepare_poll_proof(connection, s3)
        self.assertEqual(cursor.execute.call_count, 2)
        cursor.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
