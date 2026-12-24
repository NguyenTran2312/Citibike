"""Bounded BAT-12 fixture capture on real Spark/REST/S3, or compare captures.

spark-submit tests/integration/bat12_check.py
python3 tests/integration/bat12_check.py compare before.log after.log [--same-publication]

Read-only. Refuses inputs other than the 17-record Silver fixture before collect.
No production/full-scale dataset should be collected by this test utility.
"""
import json
import sys

PREFIX = "BAT12_EVIDENCE="


def capture():
    from pyspark.sql import functions as F
    from batch.jobs import trips_silver as job
    from tests.batch.quality_oracle import reconcile
    from tests.batch.silver_fixtures import FULL_AUDIT, FULL_AUDIT_SOURCES, FULL_SILVER_IDS

    spark = job.create_spark_session("bat12-fixture-check")
    try:
        state, code = job.status_report(spark)
        assert code == 0 and state["state"] == "COMPLETE", state
        bronze_id = state["silver"]["bronze_snapshot_id"]
        assert bronze_id and bronze_id == state["audit"]["bronze_snapshot_id"], state
        bronze = spark.sql(f"SELECT * FROM {job.BRONZE} VERSION AS OF {int(bronze_id)}")
        assert bronze.count() == 17, "This checker accepts only the 17-record BAT-12 fixture"
        frames = [bronze]
        for key, table in (("silver", job.SILVER), ("audit", job.AUDIT)):
            frames.append(spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(state[key]['snapshot_id'])}"))
        records = [[r.asDict() for r in df.collect()] for df in frames]
        report = reconcile(*records, source_positions=FULL_AUDIT_SOURCES)
        assert report == dict(bronze_records=17, silver_rows=8, clean_duplicate_records=1,
                              conflict_records=7, conflict_ride_ids=3, rejected_without_ride_id=1), report
        assert sorted(r["ride_id"] for r in records[1]) == FULL_SILVER_IDS
        assert sorted((r["ride_id"], r["source_month"], r["source_file"], r["row_number"],
                       r["conflict_fields"]) for r in records[2]) == FULL_AUDIT
        content = {}
        for key, frame, ignored in (("silver", frames[1], "silver_processed_at"),
                                     ("audit", frames[2], "detected_at")):
            cols = [F.unix_micros(c).alias(c) if c.endswith("_utc") else F.col(c)
                    for c in frame.columns if c != ignored]
            content[key] = sorted([r.asDict() for r in frame.select(*cols).collect()],
                                  key=lambda r: json.dumps(r, default=str, sort_keys=True))
        print(PREFIX + json.dumps(dict(publication=state, reconciliation=report, content=content),
                                  default=str, sort_keys=True), flush=True)
    finally:
        spark.stop()


def compare(before_path, after_path, same_publication=False):
    from pathlib import Path

    def read(path):
        lines = [line[len(PREFIX):] for line in Path(path).read_text().splitlines()
                 if line.startswith(PREFIX)]
        assert len(lines) == 1, "Expected exactly one capture in " + path
        return json.loads(lines[0])

    before, after = read(before_path), read(after_path)
    assert before["content"] == after["content"], "Silver/audit business content changed on replay"
    assert before["reconciliation"] == after["reconciliation"], "Reconciliation changed on replay"
    for data in (before, after):
        state = data["publication"]
        assert state["state"] == "COMPLETE"
        assert state["silver"]["run_id"] == state["audit"]["run_id"]
    if same_publication:
        assert before["publication"] == after["publication"], "Failed run changed a publication snapshot"
    else:
        assert before["publication"]["silver"]["run_id"] != after["publication"]["silver"]["run_id"], \
            "Expected distinct publications, not the same captured run twice"
    print("BAT12_COMPARE=PASS: business keys, hashes, values, lineage, audit occurrences and counts unchanged")


if __name__ == "__main__":
    if len(sys.argv) in (4, 5) and sys.argv[1] == "compare":
        if len(sys.argv) == 5 and sys.argv[4] != "--same-publication":
            sys.exit(__doc__)
        compare(sys.argv[2], sys.argv[3], same_publication=len(sys.argv) == 5)
    elif len(sys.argv) == 1:
        capture()
    else:
        sys.exit(__doc__)
